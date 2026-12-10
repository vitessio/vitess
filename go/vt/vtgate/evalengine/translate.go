/*
Copyright 2023 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package evalengine

import (
	"slices"
	"strings"
	"sync"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/operators/predicates"
)

var (
	ErrTranslateExprNotSupported = "expr cannot be translated, not supported"
	ErrEvaluatedExprNotSupported = "expr cannot be evaluated, not supported"
)

func (ast *astCompiler) translateComparisonExpr(op sqlparser.ComparisonExprOperator, left, right sqlparser.Expr) (IR, error) {
	untyped, late := len(ast.untyped), len(ast.late)
	l, err := ast.translateExpr(left)
	if err != nil {
		return nil, err
	}
	var r IR
	var bounds []int
	if list, ok := right.(sqlparser.ValTuple); ok && (op == sqlparser.InOp || op == sqlparser.NotInOp) {
		r, bounds, err = ast.translateList(list, untyped)
	} else {
		r, err = ast.translateExpr(right)
	}
	if err != nil {
		return nil, err
	}
	ir, err := ast.translateComparisonExpr2(op, l, r)
	in, ok := ir.(*InExpr)
	if !ok {
		return ir, err
	}
	leaves := ast.takeLate(late)
	if in.PrefixJSON != inJSONNo {
		for k := range in.cmpOperandCount() {
			if !in.lateOperand(k) {
				continue
			}
			// Only a composite operand needs its declared class resolved
			// during evaluation.
			operand := in.cmpOperand(k)
			composite := compositeIR(operand)
			if composite && in.declared == nil {
				in.declared = &declaredClasses{leaves: leaves}
			}
			if bounds == nil {
				continue
			}
			// Evaluation reads the declared type of a composite, from the
			// columns under it, and of a list element that is a column and
			// NULL.
			switch {
			case composite:
				if slices.ContainsFunc(ast.untyped[bounds[k]:bounds[k+1]], untypedColumn) {
					ast.fields = true
				}
			case k > 0:
				if _, column := operand.(*Column); column {
					ast.fields = true
				}
			}
		}
	}
	return ir, err
}

// translateList translates the written list of an IN whose left operand has
// its untyped leaves from position left. The untyped leaves of operand k of
// that IN, the left operand being operand 0, lie between bounds[k] and
// bounds[k+1].
func (ast *astCompiler) translateList(list sqlparser.ValTuple, left int) (IR, []int, error) {
	var exprs TupleExpr
	bounds := make([]int, 1, len(list)+2)
	bounds[0] = left
	for _, expr := range list {
		bounds = append(bounds, len(ast.untyped))
		convertedExpr, err := ast.translateExpr(expr)
		if err != nil {
			return nil, nil, err
		}
		exprs = append(exprs, convertedExpr)
	}
	return exprs, append(bounds, len(ast.untyped)), nil
}

// addUntyped records a leaf whose type is known only at evaluation time and
// returns its position in untyped.
func (ast *astCompiler) addUntyped(leaf typedIR) int {
	ast.untyped = append(ast.untyped, leaf)
	ast.late = append(ast.late, leaf)
	return len(ast.untyped) - 1
}

// takeLate cuts late off at position from and returns the leaves behind it.
func (ast *astCompiler) takeLate(from int) []typedIR {
	leaves := slices.Clone(ast.late[from:])
	ast.late = ast.late[:from]
	return leaves
}

// untypedColumn reports whether an untyped leaf is a column, whose declared
// type only the fields of a result carry.
func untypedColumn(leaf typedIR) bool {
	_, ok := leaf.(*Column)
	return ok
}

func (ast *astCompiler) translateComparisonExpr2(op sqlparser.ComparisonExprOperator, left, right IR) (IR, error) {
	binaryExpr := BinaryExpr{
		Left:  left,
		Right: right,
	}

	if op == sqlparser.InOp || op == sqlparser.NotInOp {
		in := &InExpr{
			BinaryExpr: binaryExpr,
			Negate:     op == sqlparser.NotInOp,
		}
		tuple, ok := right.(TupleExpr)
		if !ok {
			if ast.staticCmpClass(left) == classJSON {
				in.PrefixJSON = inJSONYes
			}
			return in, nil
		}
		// MySQL's type scan inspects the RHS elements in order and stops
		// after the first one that is not constant for one execution: a
		// JSON element behind that stopper never selects JSON comparison.
		in.JSONScanRHS = len(tuple)
		for idx, el := range tuple {
			if col, ok := el.(*Column); !el.constForExecution() && !(ok && col.pushed) {
				in.JSONScanRHS = idx + 1
				break
			}
		}
		in.PrefixJSON = inJSONNo
		var late []int
		for k, op := range append([]IR{left}, tuple[:in.JSONScanRHS]...) {
			switch ast.staticCmpClass(op) {
			case classJSON:
				in.PrefixJSON = inJSONYes
			case classUnknown:
				if in.PrefixJSON == inJSONNo {
					in.PrefixJSON = inJSONUnknown
				}
				late = append(late, k)
			}
			if in.PrefixJSON == inJSONYes {
				break
			}
		}
		if in.PrefixJSON == inJSONUnknown {
			in.JSONScanLate = late
		}
		if in.PrefixJSON != inJSONYes {
			// In an IN that does not compare as JSON, a JSON element compares as
			// the WHEN operand of a simple CASE.
			for idx, el := range tuple {
				tuple[idx] = jsonText(el)
			}
		}
		return in, nil
	}

	switch op {
	case sqlparser.EqualOp:
		return &ComparisonExpr{binaryExpr, compareEQ{}}, nil
	case sqlparser.NotEqualOp:
		return &ComparisonExpr{binaryExpr, compareNE{}}, nil
	case sqlparser.LessThanOp:
		return &ComparisonExpr{binaryExpr, compareLT{}}, nil
	case sqlparser.LessEqualOp:
		return &ComparisonExpr{binaryExpr, compareLE{}}, nil
	case sqlparser.GreaterThanOp:
		return &ComparisonExpr{binaryExpr, compareGT{}}, nil
	case sqlparser.GreaterEqualOp:
		return &ComparisonExpr{binaryExpr, compareGE{}}, nil
	case sqlparser.NullSafeEqualOp:
		return &ComparisonExpr{binaryExpr, compareNullSafeEQ{}}, nil
	case sqlparser.LikeOp:
		return &LikeExpr{BinaryExpr: binaryExpr}, nil
	case sqlparser.NotLikeOp:
		return &LikeExpr{BinaryExpr: binaryExpr, Negate: true}, nil
	case sqlparser.RegexpOp, sqlparser.NotRegexpOp:
		return &builtinRegexpLike{
			Arguments: []IR{left, right},
			Method:    "REGEXP_LIKE",
			Negate:    op == sqlparser.NotRegexpOp,
		}, nil
	default:
		return nil, vterrors.New(vtrpcpb.Code_UNIMPLEMENTED, op.ToString())
	}
}

func (ast *astCompiler) translateLogicalNot(node *sqlparser.NotExpr) (IR, error) {
	inner, err := ast.translateExpr(node.Expr)
	if err != nil {
		return nil, err
	}
	return &NotExpr{UnaryExpr{inner}}, nil
}

func (ast *astCompiler) translateLogicalExpr(node sqlparser.Expr) (IR, error) {
	var left, right sqlparser.Expr

	var logic opLogical
	switch n := node.(type) {
	case *sqlparser.AndExpr:
		left = n.Left
		right = n.Right
		logic = opLogicalAnd{}
	case *sqlparser.OrExpr:
		left = n.Left
		right = n.Right
		logic = opLogicalOr{}
	case *sqlparser.XorExpr:
		left = n.Left
		right = n.Right
		logic = opLogicalXor{}
	default:
		panic("unexpected logical operator")
	}

	l, err := ast.translateExpr(left)
	if err != nil {
		return nil, err
	}

	r, err := ast.translateExpr(right)
	if err != nil {
		return nil, err
	}

	return &LogicalExpr{
		Left:  l,
		Right: r,
		op:    logic,
	}, nil
}

func (ast *astCompiler) translateIntervalExpr(needle sqlparser.Expr, haystack []sqlparser.Expr) (IR, error) {
	exprs := make([]IR, 0, len(haystack)+1)

	expr, err := ast.translateExpr(needle)
	if err != nil {
		return nil, err
	}

	exprs = append(exprs, expr)
	for _, e := range haystack {
		expr, err := ast.translateExpr(e)
		if err != nil {
			return nil, err
		}
		exprs = append(exprs, expr)
	}

	return &IntervalExpr{
		CallExpr{
			Arguments: exprs,
			Method:    "INTERVAL",
		},
	}, nil
}

func (ast *astCompiler) translateIsExpr(left sqlparser.Expr, op sqlparser.IsExprOperator) (IR, error) {
	expr, err := ast.translateExpr(left)
	if err != nil {
		return nil, err
	}

	var check func(e eval) bool
	switch op {
	case sqlparser.IsNullOp:
		check = func(e eval) bool { return e == nil }
	case sqlparser.IsNotNullOp:
		check = func(e eval) bool { return e != nil }
	case sqlparser.IsTrueOp:
		check = func(e eval) bool { return evalIsTruthy(e) == boolTrue }
	case sqlparser.IsNotTrueOp:
		check = func(e eval) bool { return evalIsTruthy(e) != boolTrue }
	case sqlparser.IsFalseOp:
		check = func(e eval) bool { return evalIsTruthy(e) == boolFalse }
	case sqlparser.IsNotFalseOp:
		check = func(e eval) bool { return evalIsTruthy(e) != boolFalse }
	}

	return &IsExpr{
		UnaryExpr: UnaryExpr{expr},
		Op:        op,
		Check:     check,
	}, nil
}

func (ast *astCompiler) translateBindVar(arg *sqlparser.Argument) (IR, error) {
	bvar := NewBindVar(arg.Name, NewType(arg.Type, ast.cfg.Collation))

	if !bvar.typed() {
		bvar.dynamicTypeOffset = ast.addUntyped(bvar)
	}
	return bvar, nil
}

func (ast *astCompiler) translateColOffset(col *sqlparser.Offset) (IR, error) {
	var typ Type
	if ast.cfg.ResolveType != nil {
		typ, _ = ast.cfg.ResolveType(col.Original)
	}
	if typ.Valid() && typ.collation == collations.Unknown {
		typ.collation = ast.cfg.Collation
	}

	column := NewColumn(col.V, typ, col.Original)
	constant := ast.pushedConstant(col.Original)
	column.pushed = constant != nil
	column.boolean = isBoolean(constant)
	if !column.typed() {
		column.dynamicTypeOffset = ast.addUntyped(column)
	}
	return column, nil
}

// pushedConstant translates the expression that a planner offset reads when it
// is constant for one execution, as the constants an aggregation pushes into
// its input are to MySQL.
func (ast *astCompiler) pushedConstant(original sqlparser.Expr) IR {
	if !sqlparser.IsConstant(original) {
		return nil
	}
	sub := astCompiler{cfg: &Config{
		Collation:   ast.cfg.Collation,
		Environment: ast.cfg.Environment,
	}}
	ir, err := sub.translateExpr(original)
	if err != nil || !ir.constForExecution() {
		return nil
	}
	return ir
}

func (ast *astCompiler) translateColName(colname *sqlparser.ColName) (IR, error) {
	if ast.cfg.ResolveColumn == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "cannot lookup column '%s' (column access not supported here)", sqlparser.String(colname))
	}
	idx, err := ast.cfg.ResolveColumn(colname)
	if err != nil {
		return nil, err
	}
	var typ Type
	if ast.cfg.ResolveType != nil {
		typ, _ = ast.cfg.ResolveType(colname)
	}
	if typ.Valid() && typ.collation == collations.Unknown {
		typ.collation = ast.cfg.Collation
	}

	column := NewColumn(idx, typ, colname)

	if !column.typed() {
		column.dynamicTypeOffset = ast.addUntyped(column)
	}
	return column, nil
}

func translateLiteral(lit *sqlparser.Literal, collation collations.ID) (*Literal, error) {
	switch lit.Type {
	case sqlparser.IntVal:
		return NewLiteralIntegralFromBytes(lit.Bytes())
	case sqlparser.FloatVal:
		return NewLiteralFloatFromBytes(lit.Bytes())
	case sqlparser.DecimalVal:
		return NewLiteralDecimalFromBytes(lit.Bytes())
	case sqlparser.StrVal:
		return NewLiteralString(lit.Bytes(), typedCoercionCollation(sqltypes.VarChar, collation)), nil
	case sqlparser.HexNum:
		return NewLiteralBinaryFromHexNum(lit.Bytes())
	case sqlparser.HexVal:
		return NewLiteralBinaryFromHex(lit.Bytes())
	case sqlparser.BitNum:
		return NewLiteralBinaryFromBit(lit.Bytes())
	case sqlparser.DateVal:
		return NewLiteralDateFromBytes(lit.Bytes())
	case sqlparser.TimeVal:
		return NewLiteralTimeFromBytes(lit.Bytes())
	case sqlparser.TimestampVal:
		return NewLiteralDatetimeFromBytes(lit.Bytes())
	default:
		return nil, translateExprNotSupported(lit)
	}
}

func (ast *astCompiler) translateBinaryExpr(binary *sqlparser.BinaryExpr) (IR, error) {
	left, err := ast.translateExpr(binary.Left)
	if err != nil {
		return nil, err
	}
	right, err := ast.translateExpr(binary.Right)
	if err != nil {
		return nil, err
	}
	binaryExpr := BinaryExpr{
		Left:  left,
		Right: right,
	}

	switch binary.Operator {
	case sqlparser.PlusOp:
		return &ArithmeticExpr{BinaryExpr: binaryExpr, Op: &opArithAdd{}}, nil
	case sqlparser.MinusOp:
		return &ArithmeticExpr{BinaryExpr: binaryExpr, Op: &opArithSub{}}, nil
	case sqlparser.MultOp:
		return &ArithmeticExpr{BinaryExpr: binaryExpr, Op: &opArithMul{}}, nil
	case sqlparser.DivOp:
		return &ArithmeticExpr{BinaryExpr: binaryExpr, Op: &opArithDiv{}}, nil
	case sqlparser.IntDivOp:
		return &ArithmeticExpr{BinaryExpr: binaryExpr, Op: &opArithIntDiv{}}, nil
	case sqlparser.ModOp:
		return &ArithmeticExpr{BinaryExpr: binaryExpr, Op: &opArithMod{}}, nil
	case sqlparser.BitAndOp:
		return &BitwiseExpr{BinaryExpr: binaryExpr, Op: &opBitAnd{}}, nil
	case sqlparser.BitOrOp:
		return &BitwiseExpr{BinaryExpr: binaryExpr, Op: &opBitOr{}}, nil
	case sqlparser.BitXorOp:
		return &BitwiseExpr{BinaryExpr: binaryExpr, Op: &opBitXor{}}, nil
	case sqlparser.ShiftLeftOp:
		return &BitwiseExpr{BinaryExpr: binaryExpr, Op: &opBitShl{}}, nil
	case sqlparser.ShiftRightOp:
		return &BitwiseExpr{BinaryExpr: binaryExpr, Op: &opBitShr{}}, nil
	default:
		return nil, translateExprNotSupported(binary)
	}
}

func (ast *astCompiler) translateTuple(tuple sqlparser.ValTuple) (IR, error) {
	var exprs TupleExpr
	for _, expr := range tuple {
		convertedExpr, err := ast.translateExpr(expr)
		if err != nil {
			return nil, err
		}
		exprs = append(exprs, convertedExpr)
	}
	return exprs, nil
}

func (ast *astCompiler) translateCollateExpr(collate *sqlparser.CollateExpr) (IR, error) {
	expr, err := ast.translateExpr(collate.Expr)
	if err != nil {
		return nil, err
	}
	coll := ast.cfg.Environment.CollationEnv().LookupByName(collate.Collation)
	if coll == collations.Unknown {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "Unknown collation: '%s'", collate.Collation)
	}
	ast.collates++
	return &CollateExpr{
		UnaryExpr: UnaryExpr{expr},
		TypedCollation: collations.TypedCollation{
			Collation:    coll,
			Coercibility: collations.CoerceExplicit,
			Repertoire:   collations.RepertoireUnicode,
		},
		CollationEnv: ast.cfg.Environment.CollationEnv(),
	}, nil
}

func (ast *astCompiler) translateIntroducerExpr(introduced *sqlparser.IntroducerExpr) (IR, error) {
	expr, err := ast.translateExpr(introduced.Expr)
	if err != nil {
		return nil, err
	}

	var collation collations.ID
	if strings.ToLower(introduced.CharacterSet) == "_binary" {
		collation = collations.CollationBinaryID
	} else {
		defaultCollation := ast.cfg.Environment.CollationEnv().DefaultCollationForCharset(introduced.CharacterSet[1:])
		if defaultCollation == collations.Unknown {
			panic("unknown character set: " + introduced.CharacterSet)
		}
		collation = defaultCollation
	}

	switch lit := expr.(type) {
	case *Literal:
		switch collation {
		case collations.CollationBinaryID:
			lit.inner = evalToBinary(lit.inner)
		default:
			lit.inner, err = introducerCast(lit.inner, collation)
			if err != nil {
				return nil, err
			}
		}
		return expr, nil
	case *BindVariable:
		if lit.Type == sqltypes.Tuple {
			panic("parser allowed introducer before tuple")
		}

		return &IntroducerExpr{
			UnaryExpr: UnaryExpr{expr},
			TypedCollation: collations.TypedCollation{
				Collation:    collation,
				Coercibility: collations.CoerceExplicit,
				Repertoire:   collations.RepertoireUnicode,
			},
			CollationEnv: ast.cfg.Environment.CollationEnv(),
		}, nil
	default:
		panic("character set introducers are only supported for literals and arguments")
	}
}

func (ast *astCompiler) translateIntegral(lit *sqlparser.Literal) (int, bool, error) {
	if lit == nil {
		return 0, false, nil
	}
	literal, err := translateLiteral(lit, ast.cfg.Collation)
	if err != nil {
		return 0, false, err
	}
	return int(evalToInt64(literal.inner).toUint64().u), true, nil
}

func (ast *astCompiler) translateUnaryExpr(unary *sqlparser.UnaryExpr) (IR, error) {
	expr, err := ast.translateExpr(unary.Expr)
	if err != nil {
		return nil, err
	}

	switch unary.Operator {
	case sqlparser.UMinusOp:
		return &NegateExpr{UnaryExpr: UnaryExpr{expr}}, nil
	case sqlparser.BangOp:
		return &NotExpr{UnaryExpr{expr}}, nil
	case sqlparser.TildaOp:
		return &BitwiseNotExpr{UnaryExpr: UnaryExpr{expr}}, nil
	case sqlparser.NStringOp:
		return &ConvertExpr{UnaryExpr: UnaryExpr{expr}, Type: "NCHAR", Collation: collations.CollationUtf8mb3ID, CollationEnv: ast.cfg.Environment.CollationEnv()}, nil
	default:
		return nil, translateExprNotSupported(unary)
	}
}

func (ast *astCompiler) translateCaseExpr(node *sqlparser.CaseExpr) (IR, error) {
	var err error
	var result CaseExpr

	if node.Else != nil {
		result.Else, err = ast.translateExpr(node.Else)
		if err != nil {
			return nil, err
		}
	}

	var cmpbase IR
	var collatedBase bool
	var baseDeclared *declaredClasses
	if node.Expr != nil {
		collates, late := ast.collates, len(ast.late)
		cmpbase, err = ast.translateExpr(node.Expr)
		if err != nil {
			return nil, err
		}
		collatedBase = ast.collates != collates
		baseDeclared = &declaredClasses{leaves: ast.takeLate(late)}
		cmpbase = jsonText(cmpbase)
	}

	for _, when := range node.Whens {
		var cond, val IR

		collates, late := ast.collates, len(ast.late)
		cond, err = ast.translateExpr(when.Cond)
		if err != nil {
			return nil, err
		}
		if cmpbase != nil {
			op := compareCaseEQ{collatedBase: collatedBase, collatedWhen: ast.collates != collates}
			cond = ast.translateCaseComparison(cmpbase, jsonText(cond), op, baseDeclared, ast.takeLate(late))
		}

		val, err = ast.translateExpr(when.Val)
		if err != nil {
			return nil, err
		}

		result.cases = append(result.cases, WhenThen{
			when: cond,
			then: val,
		})
	}

	return &result, nil
}

// translateCaseComparison compares the base operand of a simple CASE with one
// of its WHEN operands. A composite operand that can meet a JSON value
// compares in the class it declares, which evaluation reads from the columns
// under it.
func (ast *astCompiler) translateCaseComparison(cmpbase, cond IR, op compareCaseEQ, base *declaredClasses, whenLeaves []typedIR) IR {
	declaredBase := compositeIR(cmpbase) && ast.mayHoldJSON(cond)
	declaredWhen := compositeIR(cond) && ast.mayHoldJSON(cmpbase)
	if declaredBase || declaredWhen {
		op.declaredBase = base
		if compositeIR(cond) {
			op.declaredWhen = &declaredClasses{leaves: whenLeaves}
		}
	}
	if declaredBase && slices.ContainsFunc(base.leaves, untypedColumn) || declaredWhen && slices.ContainsFunc(whenLeaves, untypedColumn) {
		ast.fields = true
	}
	return &ComparisonExpr{Left: cmpbase, Right: cond, Op: op}
}

// jsonText wraps every COALESCE and IFNULL that op takes its value from,
// directly or through the branches of a CASE, an IF or a NULLIF.
func jsonText(op IR) IR {
	switch op := op.(type) {
	case *builtinCoalesce:
		return &jsonTextExpr{UnaryExpr{op}}
	case *CaseExpr:
		if op.ifNull {
			return &jsonTextExpr{UnaryExpr{op}}
		}
		// A NULLIF also compares the argument that it returns.
		text := &CaseExpr{cases: slices.Clone(op.cases), Else: jsonText(op.Else)}
		for i := range text.cases {
			text.cases[i].then = jsonText(text.cases[i].then)
		}
		return text
	}
	return op
}

// mayHoldJSON reports whether an operand can evaluate to a JSON value: its
// class is JSON or resolves only at evaluation time, or it declares a string
// and returns its argument.
func (ast *astCompiler) mayHoldJSON(op IR) bool {
	class := ast.staticCmpClass(op)
	return class == classJSON || class == classUnknown || class == classString && returnsArgument(op)
}

// staticCmpClass resolves the comparison class of an operand at translation
// time, before constant folding, by compiling it into a throwaway compiler;
// classUnknown when the type resolves only at evaluation time.
func (ast *astCompiler) staticCmpClass(op IR) cmpClass {
	if lit, ok := op.(*Literal); ok {
		if lit.inner == nil {
			return classNull
		}
		return classFromType(lit.inner.SQLType())
	}
	// Compiling evaluates constant subexpressions, which assumes their
	// cardinality was already validated.
	if ast.cardExpr(op) != nil {
		return classUnknown
	}
	if ast.probed == nil {
		ast.probed = make(map[IR]probedType)
	}
	comp := compiler{
		collation: ast.cfg.Collation,
		env:       ast.cfg.Environment,
		sqlmode:   ast.cfg.SQLMode,
		probe:     ast.probed,
	}
	typ, err := op.compile(&comp)
	if err != nil {
		return classUnknown
	}
	return classFromType(typ.Type)
}

// constantBound reports whether a BETWEEN bound is a constant to MySQL when
// its bind variables are read as the literals they were normalized from;
// NOW() and friends are not constant.
func (ast *astCompiler) constantBound(bound sqlparser.Expr, ir IR) bool {
	if ir.constant() {
		return true
	}
	if !ir.constForExecution() {
		return false
	}
	literals := sqlparser.CopyOnRewrite(bound, nil, func(cursor *sqlparser.CopyOnWriteCursor) {
		if _, ok := cursor.Node().(*sqlparser.Argument); ok {
			cursor.Replace(sqlparser.NewStrLiteral(""))
		}
	}, nil).(sqlparser.Expr)
	sub := astCompiler{cfg: &Config{
		Collation:   ast.cfg.Collation,
		Environment: ast.cfg.Environment,
		SQLMode:     ast.cfg.SQLMode,
	}}
	ir, err := sub.translateExpr(literals)
	return err == nil && ir.constant()
}

// pushedBound reads a BETWEEN bound that is a planner offset over a pushed
// constant as that constant, which is what MySQL compares when the predicate
// is pushed down.
func (ast *astCompiler) pushedBound(bound sqlparser.Expr, ir IR) (sqlparser.Expr, IR) {
	if offset, ok := bound.(*sqlparser.Offset); ok {
		if pushed := ast.pushedConstant(offset.Original); pushed != nil {
			return offset.Original, pushed
		}
	}
	return bound, ir
}

// literalBound reports whether a BETWEEN bound is a literal, or the bind
// variable a literal was normalized into.
func literalBound(bound sqlparser.Expr) bool {
	if introduced, ok := bound.(*sqlparser.IntroducerExpr); ok {
		bound = introduced.Expr
	}
	switch bound.(type) {
	case *sqlparser.Literal, *sqlparser.Argument:
		return true
	}
	return false
}

func (ast *astCompiler) translateBetweenExpr(node *sqlparser.BetweenExpr) (IR, error) {
	// BETWEEN is not lowered to `x >= a AND x <= b`: MySQL decides the
	// comparison domain across all three operands when JSON participates.
	var untyped, late [4]int
	untyped[0], late[0] = len(ast.untyped), len(ast.late)
	left, err := ast.translateExpr(node.Left)
	if err != nil {
		return nil, err
	}
	untyped[1], late[1] = len(ast.untyped), len(ast.late)
	from, err := ast.translateExpr(node.From)
	if err != nil {
		return nil, err
	}
	untyped[2], late[2] = len(ast.untyped), len(ast.late)
	// Like MySQL, rewrite BETWEEN with bounds that are the same constant
	// into an equality before any domain is selected: the same expression,
	// or two literals of the same kind and value however each is written. A
	// bind variable counts as the literal it was normalized from, so a pair
	// with one is compared on every execution; NOW() and friends are not
	// constant. A row operand is left for the cardinality check to reject.
	rewrite := node.IsBetween && ast.cardinality(left) == 1
	fromBound, fromConst := ast.pushedBound(node.From, from)
	toBound, _ := ast.pushedBound(node.To, nil)
	if rewrite && sqlparser.Equals.Expr(fromBound, toBound) && ast.constantBound(fromBound, fromConst) {
		return ast.translateComparisonExpr2(sqlparser.EqualOp, left, from)
	}
	to, err := ast.translateExpr(node.To)
	if err != nil {
		return nil, err
	}
	untyped[3], late[3] = len(ast.untyped), len(ast.late)
	var sameBounds bool
	if rewrite && literalBound(fromBound) && literalBound(toBound) {
		fromLit, fromOK := from.(*Literal)
		toLit, toOK := to.(*Literal)
		switch {
		case !fromOK || !toOK:
			sameBounds = true
		case sameLiteral(fromLit.inner, toLit.inner):
			return ast.translateComparisonExpr2(sqlparser.EqualOp, left, from)
		}
	}
	between := ast.newBetweenExpr(left, from, to, !node.IsBetween)
	between.SameBounds = sameBounds
	// Only a composite operand needs its declared class resolved during
	// evaluation, from the types of the untyped leaves under it.
	var leaves []typedIR
	var declared bool
	for k := range between.cmpOperandCount() {
		if !between.lateOperand(k) {
			continue
		}
		under := ast.untyped[untyped[k]:untyped[k+1]]
		composite := compositeIR(between.cmpOperand(k))
		if composite {
			declared = true
			leaves = append(leaves, ast.late[late[k]:late[k+1]]...)
		}
		// Evaluation reads the declared type of a composite and of a
		// bound that is NULL.
		if (composite || k > 0) && slices.ContainsFunc(under, untypedColumn) {
			ast.fields = true
		}
	}
	if declared {
		between.declared = &declaredClasses{leaves: leaves}
	}
	ast.late = ast.late[:late[0]]
	return between, nil
}

// coercibleIntroducer makes an operand that is a character set introducer
// over a bind variable as coercible as the literal that normalization took
// it from, for a comparison that aggregates one collation across its
// operands.
func coercibleIntroducer(operand IR) {
	if introduced, ok := operand.(*IntroducerExpr); ok {
		introduced.TypedCollation.Coercibility = collations.CoerceCoercible
	}
}

func (ast *astCompiler) newBetweenExpr(left, from, to IR, negate bool) *BetweenExpr {
	coercibleIntroducer(left)
	coercibleIntroducer(from)
	coercibleIntroducer(to)
	return &BetweenExpr{
		Left:   left,
		From:   from,
		To:     to,
		Negate: negate,
		StaticClasses: [3]cmpClass{
			ast.staticCmpClass(left),
			ast.staticCmpClass(from),
			ast.staticCmpClass(to),
		},
	}
}

func translateExprNotSupported(e sqlparser.Expr) error {
	return vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "%s: %s", ErrTranslateExprNotSupported, sqlparser.String(e))
}

func (ast *astCompiler) translateExpr(e sqlparser.Expr) (IR, error) {
	switch node := e.(type) {
	case sqlparser.BoolVal:
		return NewLiteralBool(bool(node)), nil
	case *sqlparser.ColName:
		return ast.translateColName(node)
	case *sqlparser.Offset:
		return ast.translateColOffset(node)
	case *sqlparser.ComparisonExpr:
		return ast.translateComparisonExpr(node.Operator, node.Left, node.Right)
	case *sqlparser.Argument:
		return ast.translateBindVar(node)
	case sqlparser.ListArg:
		return NewBindVarTuple(string(node), ast.cfg.Collation), nil
	case *sqlparser.Literal:
		return translateLiteral(node, ast.cfg.Collation)
	case *sqlparser.AndExpr:
		return ast.translateLogicalExpr(node)
	case *sqlparser.OrExpr:
		return ast.translateLogicalExpr(node)
	case *sqlparser.XorExpr:
		return ast.translateLogicalExpr(node)
	case *sqlparser.NotExpr:
		return ast.translateLogicalNot(node)
	case *sqlparser.BinaryExpr:
		return ast.translateBinaryExpr(node)
	case sqlparser.ValTuple:
		return ast.translateTuple(node)
	case *sqlparser.NullVal:
		return NullExpr, nil
	case *sqlparser.CollateExpr:
		return ast.translateCollateExpr(node)
	case *sqlparser.IntroducerExpr:
		return ast.translateIntroducerExpr(node)
	case *sqlparser.IntervalFuncExpr:
		return ast.translateIntervalExpr(node.Expr, node.Exprs)
	case *sqlparser.IsExpr:
		return ast.translateIsExpr(node.Left, node.Right)
	case sqlparser.Callable:
		return ast.translateCallable(node)
	case *sqlparser.UnaryExpr:
		return ast.translateUnaryExpr(node)
	case *sqlparser.CastExpr:
		return ast.translateConvertExpr(node.Expr, node.Type)
	case *sqlparser.CaseExpr:
		return ast.translateCaseExpr(node)
	case *sqlparser.BetweenExpr:
		return ast.translateBetweenExpr(node)
	case *predicates.JoinPredicate:
		return ast.translateExpr(node.Current())
	default:
		return nil, translateExprNotSupported(e)
	}
}

type astCompiler struct {
	cfg     *Config
	untyped []typedIR
	// late holds the untyped leaves that no BETWEEN, IN or simple CASE
	// comparison translated so far has under it. Such a comparison returns
	// an integer whatever its operands are, so the class that an operand
	// around it declares does not depend on them.
	late []typedIR
	// probed and cardChecked remember the type probe and the cardinality
	// check of every comparison node that nesting would otherwise repeat
	// once per level.
	probed      map[IR]probedType
	cardChecked map[IR]bool
	// collates counts the COLLATE clauses translated so far: a simple CASE
	// reads from it whether an operand was written with one.
	collates int
	// fields is set when evaluation reads the declared type of a column.
	fields bool
}

type (
	ColumnResolver func(name *sqlparser.ColName) (int, error)
	TypeResolver   func(expr sqlparser.Expr) (Type, bool)
)

type Config struct {
	ResolveColumn ColumnResolver
	ResolveType   TypeResolver

	Collation         collations.ID
	NoConstantFolding bool
	NoCompilation     bool
	SQLMode           SQLMode
	Environment       *vtenv.Environment
}

func Translate(e sqlparser.Expr, cfg *Config) (Expr, error) {
	ast := astCompiler{cfg: cfg}

	expr, err := ast.translateExpr(e)
	if err != nil {
		return nil, err
	}

	if err := ast.cardExpr(expr); err != nil {
		return nil, err
	}

	if !cfg.NoConstantFolding {
		staticEnv := EmptyExpressionEnv(cfg.Environment)
		expr, err = simplifyExpr(staticEnv, expr)
		if err != nil {
			return nil, err
		}
	}

	if expr, ok := expr.(Expr); ok {
		return expr, nil
	}

	if len(ast.untyped) == 0 && !cfg.NoCompilation {
		comp := compiler{collation: cfg.Collation, env: cfg.Environment, sqlmode: cfg.SQLMode}
		return comp.compile(expr)
	}

	return &UntypedExpr{
		env:       cfg.Environment,
		ir:        expr,
		collation: cfg.Collation,
		fields:    ast.fields,
		needTypes: ast.untyped,
	}, nil
}

// typedExpr is a lazily compiled expression from an UntypedExpr. This expression
// can only be compiled when it's evaluated with a fixed set of user-supplied types.
// These static types are stored in the types slice so the next time the expression
// is evaluated with the same set of types, we can match this typedExpr and not have
// to compile it again.
type typedExpr struct {
	once     sync.Once
	types    []ctype
	compiled *CompiledExpr
	err      error
}

func (typed *typedExpr) compile(env *vtenv.Environment, expr IR, collation collations.ID, sqlmode SQLMode) (*CompiledExpr, error) {
	typed.once.Do(func() {
		comp := compiler{
			env:          env,
			collation:    collation,
			dynamicTypes: typed.types,
			sqlmode:      sqlmode,
		}
		typed.compiled, typed.err = comp.compile(expr)
	})
	return typed.compiled, typed.err
}

type typedIR interface {
	IR
	typeof(env *ExpressionEnv) (ctype, error)
}

// UntypedExpr is a translated expression that cannot be compiled ahead of time because it
// contains dynamic types.
type UntypedExpr struct {
	env *vtenv.Environment
	// ir is the translated IR for the expression
	ir IR
	// collation is the default collation for the translated expression
	collation collations.ID
	// fields is set when evaluation reads the declared type of a column
	fields bool
	// needTypes are the IR nodes in ir that could not be typed ahead of time: these must
	// necessarily be either Column or BindVariable nodes, as all other nodes can always
	// be statically typed. The dynamicTypeOffset field on each node is the offset of
	// the node in this slice.
	needTypes []typedIR

	mu sync.Mutex
	// typed contains the lazily compiled versions of ir for every type set
	typed []*typedExpr
}

var _ Expr = (*UntypedExpr)(nil)

func (u *UntypedExpr) IR() IR {
	return u.ir
}

// ReadsFields reports whether evaluation reads the declared type of a column,
// which only the fields of a result carry.
func (u *UntypedExpr) ReadsFields() bool {
	return u.fields
}

func (u *UntypedExpr) eval(env *ExpressionEnv) (eval, error) {
	return u.ir.eval(env)
}

func (u *UntypedExpr) loadTypedExpression(env *ExpressionEnv) (*typedExpr, error) {
	dynamicTypes := make([]ctype, 0, len(u.needTypes))
	for _, expr := range u.needTypes {
		typ, err := expr.typeof(env)
		if err != nil {
			return nil, err
		}
		dynamicTypes = append(dynamicTypes, typ)
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	for _, typed := range u.typed {
		if slices.EqualFunc(typed.types, dynamicTypes, func(a, b ctype) bool {
			return a.equal(b)
		}) {
			return typed, nil
		}
	}
	typed := &typedExpr{types: dynamicTypes}
	u.typed = append(u.typed, typed)
	return typed, nil
}

func (u *UntypedExpr) Compile(env *ExpressionEnv) (*CompiledExpr, error) {
	typed, err := u.loadTypedExpression(env)
	if err != nil {
		return nil, err
	}
	return typed.compile(u.env, u.ir, u.collation, env.sqlmode)
}

func (u *UntypedExpr) typeof(env *ExpressionEnv) (ctype, error) {
	compiled, err := u.Compile(env)
	if err != nil {
		return ctype{}, err
	}
	return compiled.typeof(env)
}

func (u *UntypedExpr) IsExpr() {}

func (u *UntypedExpr) Format(buf *sqlparser.TrackedBuffer) {
	u.ir.format(buf)
}

func (u *UntypedExpr) FormatFast(buf *sqlparser.TrackedBuffer) {
	u.ir.format(buf)
}

type FieldResolver []*querypb.Field

func (fields FieldResolver) Column(col *sqlparser.ColName) (int, error) {
	name := col.CompliantName()
	for i, f := range fields {
		if f.Name == name {
			return i, nil
		}
	}
	return 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unknown column: %q", sqlparser.String(col))
}

func (fields FieldResolver) Type(expr sqlparser.Expr) (Type, bool) {
	switch expr := expr.(type) {
	case *sqlparser.ColName:
		name := expr.CompliantName()
		for _, f := range fields {
			if f.Name == name {
				return NewType(f.Type, collations.ID(f.Charset)), true
			}
		}
	}
	return Type{}, false
}
