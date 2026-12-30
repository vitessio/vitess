/*
Copyright 2026 The Vitess Authors.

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

package planbuilder

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine/opcode"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/operators"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
)

// This file guards vtgate-evaluated consumers of a cross-shard JSON aggregation
// merge (json_arrayagg_merge, json_objectagg_merge). Ordinary comparisons, IN
// and NULLIF over merged JSON agree with MySQL and stay supported, and so does
// simple CASE under the text rule below, since MySQL never evaluates it with
// the JSON comparator. BETWEEN is rejected: MySQL never evaluates it with the
// JSON comparator either, and the evalengine does. GREATEST/LEAST are rejected
// as a conservative policy (MySQL evaluates them with warning 1235 and
// different result metadata), as is a merged document as the condition of IF
// or of a searched CASE, which MySQL tests as a number.
//
// A merged document able to carry MySQL scalar subtypes (binary, bit, decimal,
// temporal) is subtype-lossy: the shard protocol's JSON text serialization
// erases those subtypes. Such a document may only be returned, extracted from,
// embedded in a JSON array or object, converted to JSON, null-tested,
// truth-tested by IS, NOT, AND, OR and XOR, or passed through COALESCE, IFNULL
// and the results of IF and CASE. Every other operation over it is rejected by
// default, since it reads the scalar as a number, a temporal value or text,
// and so are the vtgate operators that compare it, aggregate it or copy it
// into another shard query.
//
// Operations that consume the document's text serialization (LIKE/REGEXP
// matching, the REGEXP_* functions, JSON_UNQUOTE, CAST/CONVERT to a character
// or binary type, COLLATE, a JSON_OBJECT member name, GROUP_CONCAT, and every
// function that coerces its argument to text, such as LOWER, CONCAT,
// SUBSTRING, HEX or the LENGTH family) are rejected when the merged document
// can contain a double or a JSON object, or is subtype-lossy: the evalengine
// re-serializes such a document with exponent notation for doubles from 1e15
// (MySQL keeps one with a fraction in fixed notation), lexicographic object
// key order (MySQL orders keys by length, then bytes) and float-formatted
// numbers, so the operation's result can differ from MySQL. A UNION that
// converts such a document to text is rejected for the same reason, and so is
// any operation without a rule of its own. Other generic function calls fail
// closed; only COALESCE, IFNULL, IF and ISNULL are exempt. JSON_KEYS is
// rejected over a document that can contain an object, since vtgate lists
// object members in a different order. JSON_EXTRACT is not: vtgate sees a
// normalized path only as a bind variable when it plans, extraction by key is
// order-independent, and a wildcard path inherits the key-order divergence any
// JSON value evaluated at vtgate already has. Provenance is resolved through
// output offsets, and unknown provenance never silently degrades to
// independent.

type outputRisk uint8

const (
	// riskIndependent: the value does not depend on a vtgate JSON merge.
	riskIndependent outputRisk = iota
	// riskMergedJSON: the value is (or contains) a vtgate JSON merge result.
	riskMergedJSON
	// riskDoubleMergedJSON: as riskMergedJSON, and the merged document can
	// contain a double, which the evalengine re-serializes in exponent form
	// from 1e15 where MySQL keeps one with a fraction in fixed notation
	// (#21208).
	riskDoubleMergedJSON
	// riskObjectCapableMergedJSON: as riskMergedJSON, and the merged document
	// can contain a JSON object, whose keys the evalengine re-serializes in
	// lexicographic rather than MySQL's length-then-bytes order.
	riskObjectCapableMergedJSON
	// riskSubtypeLossyMergedJSON: as riskMergedJSON, and the document can
	// carry values whose MySQL JSON scalar subtype was erased in transit.
	riskSubtypeLossyMergedJSON
	// riskUnknown: the mapping could not be proved; never treated as independent.
	riskUnknown
)

// mergedJSON reports whether the risk denotes a proved merge dependency.
func (r outputRisk) mergedJSON() bool {
	return r == riskMergedJSON || r == riskDoubleMergedJSON || r == riskObjectCapableMergedJSON || r == riskSubtypeLossyMergedJSON
}

func combineRisk(a, b outputRisk) outputRisk {
	switch {
	case a == riskUnknown || b == riskUnknown:
		return riskUnknown
	case a == riskSubtypeLossyMergedJSON || b == riskSubtypeLossyMergedJSON:
		return riskSubtypeLossyMergedJSON
	case a == riskObjectCapableMergedJSON || b == riskObjectCapableMergedJSON:
		return riskObjectCapableMergedJSON
	case a == riskDoubleMergedJSON || b == riskDoubleMergedJSON:
		return riskDoubleMergedJSON
	case a == riskMergedJSON || b == riskMergedJSON:
		return riskMergedJSON
	default:
		return riskIndependent
	}
}

type (
	outputRiskKey struct {
		op     operators.Operator
		offset int
	}

	outputRiskResolver struct {
		ctx      *plancontext.PlanningContext
		memo     map[outputRiskKey]outputRisk
		visiting map[outputRiskKey]bool
	}
)

func newOutputRiskResolver(ctx *plancontext.PlanningContext) *outputRiskResolver {
	return &outputRiskResolver{
		ctx:      ctx,
		memo:     map[outputRiskKey]outputRisk{},
		visiting: map[outputRiskKey]bool{},
	}
}

func (r *outputRiskResolver) riskForOutput(op operators.Operator, offset int) outputRisk {
	key := outputRiskKey{op: op, offset: offset}
	if risk, ok := r.memo[key]; ok {
		return risk
	}
	if r.visiting[key] {
		return riskUnknown
	}
	r.visiting[key] = true
	risk := r.computeRiskForOutput(op, offset)
	delete(r.visiting, key)
	r.memo[key] = risk
	return risk
}

func (r *outputRiskResolver) computeRiskForOutput(op operators.Operator, offset int) outputRisk {
	switch node := op.(type) {
	case *operators.Route:
		// A Route boundary: the value was produced by MySQL, not by a
		// vtgate JSON merge.
		return riskIndependent
	case *operators.Aggregator:
		return r.aggregatorRisk(node, offset)
	case *operators.Projection:
		return r.projectionRisk(node, offset)
	case *operators.Filter, *operators.Limit, *operators.Distinct, *operators.Ordering:
		// Pass-through operators: column layouts mirror their input.
		return r.riskForOutput(op.Inputs()[0], offset)
	case *operators.Union:
		// Union output columns are positionally aligned across every source,
		// so an output offset combines the risk of that offset in each source.
		risk := riskIndependent
		for _, src := range node.Sources {
			risk = combineRisk(risk, r.riskForOutput(src, offset))
		}
		return risk
	default:
		// Unmapped operators fail closed: an unproved mapping must not be
		// treated as independent.
		return riskUnknown
	}
}

func (r *outputRiskResolver) aggregatorRisk(agg *operators.Aggregator, offset int) outputRisk {
	if offset < 0 || offset >= len(agg.Columns) {
		return riskUnknown
	}
	for _, a := range agg.Aggregations {
		if a.ColOffset != offset {
			continue
		}
		switch a.OpCode {
		case opcode.AggregateJSONArrayMerge, opcode.AggregateJSONObjectMerge:
			if aggregateValueMayLoseJSONSubtype(r.ctx, a) {
				return riskSubtypeLossyMergedJSON
			}
			if a.OpCode == opcode.AggregateJSONObjectMerge {
				// The merged document is an object. A json_arrayagg whose
				// elements could be objects (JSON or unknown value type) is
				// already subtype-lossy above.
				return riskObjectCapableMergedJSON
			}
			if aggregateValueIsDouble(r.ctx, a) {
				return riskDoubleMergedJSON
			}
			return riskMergedJSON
		case opcode.AggregateMin, opcode.AggregateMax, opcode.AggregateAnyValue:
			// Value-preserving: the output is one of the input values.
			return r.riskForOutput(agg.Inputs()[0], offset)
		case opcode.AggregateConstant,
			opcode.AggregateCount, opcode.AggregateCountStar, opcode.AggregateCountDistinct,
			opcode.AggregateSum, opcode.AggregateSumDistinct, opcode.AggregateAvg,
			opcode.AggregateGroupConcat, opcode.AggregateGtid:
			// Type-changing: the output is never a JSON document.
			return riskIndependent
		default:
			return riskUnknown
		}
	}
	// Grouping and passthrough columns mirror the input column layout.
	return r.riskForOutput(agg.Inputs()[0], offset)
}

func (r *outputRiskResolver) projectionRisk(p *operators.Projection, offset int) outputRisk {
	ap, err := p.GetAliasedProjections()
	if err != nil || offset < 0 || offset >= len(ap) {
		return riskUnknown
	}
	pe := ap[offset]
	if off, ok := pe.Info.(operators.Offset); ok {
		return r.riskForOutput(p.Inputs()[0], int(off))
	}
	return r.riskForExpr(p.Inputs()[0], pe.EvalExpr)
}

// riskForExpr combines the risk of every input offset the expression reads;
// Offset.Original is display-only and never used for provenance. A null test,
// truth test or comparison yields an integer rather than the document, so the
// offsets below one carry no risk into its result.
func (r *outputRiskResolver) riskForExpr(source operators.Operator, expr sqlparser.Expr) outputRisk {
	risk := riskIndependent
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		switch node := node.(type) {
		case *sqlparser.Offset:
			risk = combineRisk(risk, r.riskForOutput(source, node.V))
		case *sqlparser.IsExpr, *sqlparser.ComparisonExpr, *sqlparser.BetweenExpr,
			*sqlparser.NotExpr, *sqlparser.AndExpr, *sqlparser.OrExpr, *sqlparser.XorExpr:
			return false, nil
		case *sqlparser.FuncExpr:
			if node.Name.EqualString("isnull") {
				return false, nil
			}
		}
		return true, nil
	}, expr)
	return risk
}

// aggregateValueMayLoseJSONSubtype reports whether the merged documents of a
// JSON aggregation can contain values whose MySQL JSON scalar subtype is
// erased when the shard partials cross the query protocol as JSON text.
func aggregateValueMayLoseJSONSubtype(ctx *plancontext.PlanningContext, aggr operators.Aggr) bool {
	valueExpr, ok := jsonAggregateValueArgument(aggr)
	if !ok {
		return true
	}
	typ, found := ctx.TypeForExpr(valueExpr)
	if !found || !typ.Valid() {
		return true
	}
	t := typ.Type()
	switch {
	case t == sqltypes.TypeJSON:
		// A JSON document can already contain opaque internal values.
		return true
	case sqltypes.IsBinary(t), t == sqltypes.Bit, sqltypes.IsDateOrTime(t):
		return true
	case t == sqltypes.HexNum, t == sqltypes.HexVal, t == sqltypes.BitNum:
		// Hexadecimal and bit literals are binary strings.
		return true
	case sqltypes.IsText(t) && typ.Collation() == collations.CollationBinaryID:
		// A string function over a binary argument returns a binary string.
		return true
	case t == sqltypes.Decimal:
		// MySQL keeps DECIMAL values inside an aggregated JSON document as an
		// opaque decimal subtype, which the text round trip erases.
		return true
	case sqltypes.IsNumber(t), sqltypes.IsText(t), sqltypes.IsEnum(t), sqltypes.IsSet(t), t == sqltypes.Null:
		return false
	default:
		return true
	}
}

// aggregateValueIsDouble reports whether the members of the merged documents
// of a JSON aggregation are FLOAT or DOUBLE values.
func aggregateValueIsDouble(ctx *plancontext.PlanningContext, aggr operators.Aggr) bool {
	valueExpr, ok := jsonAggregateValueArgument(aggr)
	if !ok {
		return false
	}
	typ, found := ctx.TypeForExpr(valueExpr)
	return found && sqltypes.IsFloat(typ.Type())
}

// jsonAggregateValueArgument returns the expression whose values become the
// members of the merged JSON document. For JSON_OBJECTAGG the key argument is
// converted to a member name and cannot retain a JSON scalar subtype.
func jsonAggregateValueArgument(aggr operators.Aggr) (sqlparser.Expr, bool) {
	switch fn := aggr.Func.(type) {
	case *sqlparser.JSONArrayAgg:
		return fn.Expr, true
	case *sqlparser.JSONObjectAgg:
		return fn.Value, true
	default:
		return nil, false
	}
}

type candidateAnalysis struct {
	risk      outputRisk
	sqlType   querypb.Type
	typeKnown bool
}

func (c candidateAnalysis) dependsOnMerge() bool {
	return c.risk.mergedJSON()
}

func (c candidateAnalysis) subtypeLossy() bool {
	return c.risk == riskSubtypeLossyMergedJSON
}

func (c candidateAnalysis) isJSON() bool {
	return c.typeKnown && c.sqlType == querypb.Type_JSON
}

// mergedJSONOperand: a proved merge dependency that is JSON or of
// unresolvable type (fail closed).
func (c candidateAnalysis) mergedJSONOperand() bool {
	return c.dependsOnMerge() && (!c.typeKnown || c.isJSON())
}

// unknownMergeProvenance: an unproved dependency mapping with a JSON or
// unresolvable type; must not silently pass the restricted operations.
func (c candidateAnalysis) unknownMergeProvenance() bool {
	return c.risk == riskUnknown && (!c.typeKnown || c.isJSON())
}

// lossyJSONOperand: a proved subtype-lossy merge dependency that is JSON or
// of unresolvable type.
func (c candidateAnalysis) lossyJSONOperand() bool {
	return c.subtypeLossy() && (!c.typeKnown || c.isJSON())
}

// textDivergentJSONOperand: a proved merge dependency whose text
// serialization at vtgate can differ from MySQL's bytes — the merged document
// can contain a double (exponent instead of fixed notation), a JSON object
// (lexicographic instead of length-then-bytes key order) or is subtype-lossy
// (numbers reformat through float parsing) — and that is JSON or of
// unresolvable type.
func (c candidateAnalysis) textDivergentJSONOperand() bool {
	return (c.risk == riskDoubleMergedJSON && (!c.typeKnown || c.isJSON())) || c.memberOrderDivergentJSONOperand()
}

// memberOrderDivergentJSONOperand: a proved merge dependency that can contain
// a JSON object, and that is JSON or of unresolvable type.
func (c candidateAnalysis) memberOrderDivergentJSONOperand() bool {
	return (c.risk == riskObjectCapableMergedJSON || c.risk == riskSubtypeLossyMergedJSON) &&
		(!c.typeKnown || c.isJSON())
}

type jsonWrapperKind uint8

const (
	wrapperUnclassified jsonWrapperKind = iota
	wrapperReturnsJSON
	wrapperReturnsText
)

// classifyKnownJSONWrapper recognizes the small set of expression forms whose
// result type is known even when the generic type resolver cannot type them;
// anything unrecognized stays unclassified.
func classifyKnownJSONWrapper(expr sqlparser.Expr) jsonWrapperKind {
	switch e := expr.(type) {
	case *sqlparser.JSONExtractExpr, *sqlparser.JSONObjectExpr, *sqlparser.JSONArrayExpr:
		return wrapperReturnsJSON
	case *sqlparser.JSONUnquoteExpr:
		return wrapperReturnsText
	case *sqlparser.CastExpr:
		return classifyConvertType(e.Type)
	case *sqlparser.ConvertExpr:
		return classifyConvertType(e.Type)
	default:
		return wrapperUnclassified
	}
}

func classifyConvertType(typ *sqlparser.ConvertType) jsonWrapperKind {
	if typ == nil {
		return wrapperUnclassified
	}
	switch strings.ToLower(typ.Type) {
	case "json":
		return wrapperReturnsJSON
	case "char", "nchar", "binary":
		return wrapperReturnsText
	default:
		return wrapperUnclassified
	}
}

type mergedJSONValidator struct {
	ctx      *plancontext.PlanningContext
	source   operators.Operator
	resolver *outputRiskResolver
}

// validateMergedJSONComparisons fails planning when a vtgate-evaluated
// expression consumes a merged JSON aggregate through an operation where the
// result could differ from MySQL. Expressions must be in offset-rewritten
// form: provenance is resolved through the Offset nodes.
func validateMergedJSONComparisons(ctx *plancontext.PlanningContext, source operators.Operator, exprs ...sqlparser.Expr) error {
	if !sourceHasMergedJSONAgg(source) {
		return nil
	}
	v := &mergedJSONValidator{
		ctx:      ctx,
		source:   source,
		resolver: newOutputRiskResolver(ctx),
	}
	for _, expr := range exprs {
		if expr == nil {
			continue
		}
		if err := v.validateExpr(expr); err != nil {
			return err
		}
	}
	return nil
}

// sourceHasMergedJSONAgg is a cheap pre-gate: queries without a vtgate JSON
// merge skip validation entirely. The walk stops at Route boundaries, where
// a JSON aggregation is executed by MySQL.
func sourceHasMergedJSONAgg(op operators.Operator) bool {
	if _, isRoute := op.(*operators.Route); isRoute {
		return false
	}
	if agg, ok := op.(*operators.Aggregator); ok {
		if slices.ContainsFunc(agg.Aggregations, func(a operators.Aggr) bool {
			return a.OpCode == opcode.AggregateJSONArrayMerge || a.OpCode == opcode.AggregateJSONObjectMerge
		}) {
			return true
		}
	}
	return slices.ContainsFunc(op.Inputs(), sourceHasMergedJSONAgg)
}

func (v *mergedJSONValidator) candidate(expr sqlparser.Expr) candidateAnalysis {
	risk := v.resolver.riskForExpr(v.source, expr)

	if off, ok := expr.(*sqlparser.Offset); ok {
		if risk.mergedJSON() {
			// A merge-derived offset carries a JSON value: merge outputs are
			// JSON, and the risk-propagating aggregates preserve their inputs.
			return candidateAnalysis{risk: risk, sqlType: querypb.Type_JSON, typeKnown: true}
		}
		if typ, found := v.ctx.TypeForExpr(off.Original); found && typ.Valid() {
			return candidateAnalysis{risk: risk, sqlType: typ.Type(), typeKnown: true}
		}
		return candidateAnalysis{risk: risk}
	}

	if semantics.ValidAsMapKey(expr) {
		if typ, found := v.ctx.TypeForExpr(expr); found && typ.Valid() && typ.Type() != sqltypes.Unknown {
			return candidateAnalysis{risk: risk, sqlType: typ.Type(), typeKnown: true}
		}
	}

	switch classifyKnownJSONWrapper(expr) {
	case wrapperReturnsJSON:
		return candidateAnalysis{risk: risk, sqlType: querypb.Type_JSON, typeKnown: true}
	case wrapperReturnsText:
		return candidateAnalysis{risk: risk, sqlType: querypb.Type_VARCHAR, typeKnown: true}
	default:
		return candidateAnalysis{risk: risk}
	}
}

func (v *mergedJSONValidator) validateExpr(expr sqlparser.Expr) error {
	return sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		var err error
		switch node := node.(type) {
		case *sqlparser.ComparisonExpr:
			switch node.Operator {
			case sqlparser.LikeOp, sqlparser.NotLikeOp, sqlparser.RegexpOp, sqlparser.NotRegexpOp:
				// String matching consumes the text serialization of a JSON
				// operand, which the evalengine reproduces byte-identically
				// to MySQL only for merged documents that cannot contain an
				// object and are not subtype-lossy.
				err = v.rejectTextSerialization(strings.ToUpper(node.Operator.ToString()),
					[]sqlparser.Expr{node.Left, node.Right}, node)
			case sqlparser.InOp, sqlparser.NotInOp:
				err = v.validateIn(node)
			default:
				err = v.validateOrdinaryComparison(node.Operator.ToString(), node.Left, node.Right, node)
			}
		case *sqlparser.BetweenExpr:
			err = v.validateBetween(node)
		case *sqlparser.CaseExpr:
			err = v.validateCase(node)
		case *sqlparser.RegexpLikeExpr:
			err = v.rejectTextSerialization("REGEXP_LIKE", []sqlparser.Expr{node.Expr, node.Pattern}, node)
		case *sqlparser.RegexpInstrExpr:
			err = v.rejectTextSerialization("REGEXP_INSTR",
				[]sqlparser.Expr{node.Expr, node.Pattern, node.Position, node.Occurrence, node.ReturnOption}, node)
		case *sqlparser.RegexpSubstrExpr:
			err = v.rejectTextSerialization("REGEXP_SUBSTR",
				[]sqlparser.Expr{node.Expr, node.Pattern, node.Position, node.Occurrence}, node)
		case *sqlparser.RegexpReplaceExpr:
			err = v.rejectTextSerialization("REGEXP_REPLACE",
				[]sqlparser.Expr{node.Expr, node.Pattern, node.Repl, node.Position, node.Occurrence}, node)
		case *sqlparser.JSONUnquoteExpr:
			err = v.rejectTextSerialization("JSON_UNQUOTE", []sqlparser.Expr{node.JSONValue}, node)
		case *sqlparser.JSONKeysExpr:
			err = v.rejectMemberOrder("JSON_KEYS", node.JSONDoc, node)
		case *sqlparser.JSONObjectExpr:
			// A member name is its key operand's text; a member value is
			// embedded as it is.
			keys := make([]sqlparser.Expr, 0, len(node.Params))
			for _, param := range node.Params {
				keys = append(keys, param.Key)
			}
			err = v.rejectTextSerialization("JSON_OBJECT", keys, node)
		case *sqlparser.CastExpr:
			err = v.validateConversion("CAST", node.Type, node.Expr, node)
		case *sqlparser.ConvertExpr:
			err = v.validateConversion("CONVERT", node.Type, node.Expr, node)
		case *sqlparser.ConvertUsingExpr:
			err = v.rejectTextSerialization("CONVERT", []sqlparser.Expr{node.Expr}, node)
		case *sqlparser.CollateExpr:
			err = v.rejectTextSerialization("COLLATE", []sqlparser.Expr{node.Expr}, node)
		case *sqlparser.SubstrExpr:
			err = v.rejectTextSerialization("SUBSTRING", []sqlparser.Expr{node.Name, node.From, node.To}, node)
		case *sqlparser.TrimFuncExpr:
			err = v.rejectTextSerialization("TRIM", []sqlparser.Expr{node.StringArg, node.TrimArg}, node)
		case *sqlparser.LocateExpr:
			err = v.rejectTextSerialization("LOCATE", []sqlparser.Expr{node.SubStr, node.Str, node.Pos}, node)
		case *sqlparser.InsertExpr:
			err = v.rejectTextSerialization("INSERT", []sqlparser.Expr{node.Str, node.Pos, node.Len, node.NewStr}, node)
		case *sqlparser.WeightStringFuncExpr:
			err = v.rejectTextSerialization("WEIGHT_STRING", []sqlparser.Expr{node.Expr}, node)
		case *sqlparser.JSONExtractExpr, *sqlparser.JSONRemoveExpr, *sqlparser.JSONArrayExpr,
			*sqlparser.IsExpr, *sqlparser.NotExpr, *sqlparser.AndExpr, *sqlparser.OrExpr, *sqlparser.XorExpr:
			// The operand is returned in part, embedded, null-tested or
			// truth-tested as MySQL does, whatever scalar subtype it lost.
		case sqlparser.ValTuple:
			// The comparison a row belongs to validates its elements.
		case *sqlparser.BinaryExpr:
			err = v.rejectRestricted(node.Operator.ToString(), []sqlparser.Expr{node.Left, node.Right}, node)
		case *sqlparser.UnaryExpr:
			// ! is a truth test; the other operators read a number.
			if node.Operator != sqlparser.BangOp {
				err = v.rejectRestricted(node.Operator.ToString(), []sqlparser.Expr{node.Expr}, node)
			}
		case *sqlparser.FuncExpr:
			switch node.Name.Lowered() {
			case "nullif":
				if len(node.Exprs) == 2 {
					err = v.validateOrdinaryComparison("NULLIF", node.Exprs[0], node.Exprs[1], node)
				}
			case "greatest", "least":
				err = v.validateGreatestLeast(node)
			case "if":
				// The condition is truth-tested; the results are returned.
				if len(node.Exprs) > 0 {
					err = v.rejectTruthTest("IF", node.Exprs[0], node)
				}
			case "coalesce", "ifnull", "isnull":
				// The operand is returned or null-tested, never serialized.
			default:
				// Every other function consumes a JSON argument through its
				// text serialization (CONCAT, HEX, MD5, STRCMP, the LENGTH family,
				// ...); functions unknown here fail closed.
				err = v.rejectTextSerialization(strings.ToUpper(node.Name.Lowered()), node.Exprs, node)
			}
		case sqlparser.Expr:
			// An operation without a rule above fails closed: it may read its
			// operand as a number, as a temporal value or as text.
			op, operands := valueConsumerName(node), directOperands(node)
			if err = v.rejectRestricted(op, operands, node); err == nil {
				err = v.rejectTextSerialization(op, operands, node)
			}
		}
		// Always keep descending: nested restricted operations inside the
		// operands of an already-validated node must still be discovered.
		return true, err
	}, expr)
}

// directOperands returns the operand expressions of a node: the first
// expression on every path below it.
func directOperands(node sqlparser.Expr) []sqlparser.Expr {
	var operands []sqlparser.Expr
	root := true
	_ = sqlparser.Walk(func(child sqlparser.SQLNode) (bool, error) {
		if root {
			root = false
			return true, nil
		}
		if operand, ok := child.(sqlparser.Expr); ok {
			operands = append(operands, operand)
			return false, nil
		}
		return true, nil
	}, node)
	return operands
}

// valueConsumerName names, for diagnostics, an operation that falls under the
// default rule.
func valueConsumerName(node sqlparser.Expr) string {
	switch node := node.(type) {
	case *sqlparser.IntervalDateExpr:
		return strings.ToUpper(node.FnName())
	case *sqlparser.IntervalFuncExpr:
		return "INTERVAL"
	case *sqlparser.CharExpr:
		return "CHAR"
	default:
		return "the expression"
	}
}

// validateConversion checks CAST and CONVERT. A conversion to a character or
// binary type consumes the operand's text, and one to JSON returns the operand.
// Any other conversion reads the scalar the document holds, whose subtype the
// shard protocol may have erased: MySQL converts a JSON date to a DATE and to
// the number 0, where the string vtgate received converts to NULL and to its
// leading digits.
func (v *mergedJSONValidator) validateConversion(op string, typ *sqlparser.ConvertType, operand, node sqlparser.Expr) error {
	switch classifyConvertType(typ) {
	case wrapperReturnsText:
		return v.rejectTextSerialization(op, []sqlparser.Expr{operand}, node)
	case wrapperReturnsJSON:
		return nil
	default:
		return v.rejectRestricted(op, []sqlparser.Expr{operand}, node)
	}
}

// validateIn checks IN and NOT IN: the evalengine reproduces MySQL's
// comparison-domain aggregation, so only subtype-lossy merged operands and
// unproved provenance reject.
func (v *mergedJSONValidator) validateIn(node *sqlparser.ComparisonExpr) error {
	op := "IN"
	if node.Operator == sqlparser.NotInOp {
		op = "NOT IN"
	}
	candidates := []sqlparser.Expr{node.Left}
	if tuple, ok := node.Right.(sqlparser.ValTuple); ok {
		candidates = append(candidates, tuple...)
	} else {
		// A list bind variable has no merge provenance of its own; the left
		// operand decides.
		candidates = append(candidates, node.Right)
	}
	return v.rejectRestricted(op, candidates, node)
}

// validateBetween rejects BETWEEN and NOT BETWEEN over a merged JSON operand.
// MySQL compares a JSON operand by its text unless a numeric operand selects
// DOUBLE comparison, where the evalengine evaluates BETWEEN as two ordinary
// comparisons, which use the JSON comparator.
func (v *mergedJSONValidator) validateBetween(node *sqlparser.BetweenExpr) error {
	op := "BETWEEN"
	if !node.IsBetween {
		op = "NOT BETWEEN"
	}
	for _, operand := range []sqlparser.Expr{node.Left, node.From, node.To} {
		c := v.candidate(operand)
		if c.mergedJSONOperand() {
			return vterrors.VT12001(fmt.Sprintf(
				"%s over a vtgate-merged JSON aggregate is not yet supported (MySQL never compares its operands as JSON): %s",
				op, sqlparser.String(printableExpr(node))))
		}
		if c.unknownMergeProvenance() {
			return v.unknownProvenanceError(op, node)
		}
	}
	return nil
}

// validateCase checks the comparison domain of a simple CASE (the base operand
// and every WHEN value). MySQL compares a JSON operand with a JSON or string
// operand by its text, and the text-consumer policy applies to every operand
// rather than tell those pairs apart.
// Searched CASE has no comparison domain; it truth-tests its conditions.
func (v *mergedJSONValidator) validateCase(node *sqlparser.CaseExpr) error {
	if node.Expr == nil {
		for _, when := range node.Whens {
			if err := v.rejectTruthTest("searched CASE", when.Cond, node); err != nil {
				return err
			}
		}
		return nil
	}
	candidates := []sqlparser.Expr{node.Expr}
	for _, when := range node.Whens {
		candidates = append(candidates, when.Cond)
	}
	if err := v.rejectRestricted("simple CASE", candidates, node); err != nil {
		return err
	}
	return v.rejectTextSerialization("simple CASE", candidates, node)
}

// rejectTruthTest rejects a merged JSON operand as the condition of IF or of a
// searched CASE. MySQL tests the number the JSON value converts to, so a JSON
// null, false, string, array or object selects the false branch, where the
// evalengine tests the JSON value itself and selects the true branch for all
// but a zero.
func (v *mergedJSONValidator) rejectTruthTest(op string, condition sqlparser.Expr, node sqlparser.Expr) error {
	c := v.candidate(condition)
	if c.mergedJSONOperand() {
		return vterrors.VT12001(fmt.Sprintf(
			"%s with a vtgate-merged JSON aggregate as its condition is not yet supported (MySQL tests the number the JSON value converts to): %s",
			op, sqlparser.String(printableExpr(node))))
	}
	if c.unknownMergeProvenance() {
		return v.unknownProvenanceError(op, node)
	}
	return nil
}

func (v *mergedJSONValidator) validateGreatestLeast(node *sqlparser.FuncExpr) error {
	op := "GREATEST"
	if node.Name.Lowered() == "least" {
		op = "LEAST"
	}
	for _, arg := range node.Exprs {
		c := v.candidate(arg)
		if c.mergedJSONOperand() {
			return vterrors.VT12001(fmt.Sprintf(
				"%s over a vtgate-merged JSON aggregate is not yet supported (MySQL evaluates it with warning 1235 and different result metadata): %s",
				op, sqlparser.String(printableExpr(node))))
		}
		if c.unknownMergeProvenance() {
			return v.unknownProvenanceError(op, node)
		}
	}
	return nil
}

// validateOrdinaryComparison allows ordinary comparisons and NULLIF, where
// the evalengine agrees with MySQL: only subtype-lossy merged operands and
// unproved provenance reject.
func (v *mergedJSONValidator) validateOrdinaryComparison(op string, left, right sqlparser.Expr, node sqlparser.Expr) error {
	for _, expr := range []sqlparser.Expr{left, right} {
		c := v.candidate(expr)
		if c.lossyJSONOperand() {
			return vterrors.VT12001(
				"comparison consumes a vtgate-merged JSON aggregate whose MySQL binary, bit, decimal, or temporal scalar subtype is not preserved across shard serialization: " +
					sqlparser.String(printableExpr(node)))
		}
		if c.unknownMergeProvenance() {
			return v.unknownProvenanceError(op, node)
		}
	}
	return nil
}

// rejectRestricted applies the shared policy for subtype-lossy operands to
// the comparison domain of IN/NOT IN and simple CASE, and to the operands of
// every operation that reads a JSON scalar's value: subtype-lossy merged
// operands and unproved provenance reject.
func (v *mergedJSONValidator) rejectRestricted(op string, candidates []sqlparser.Expr, node sqlparser.Expr) error {
	for _, expr := range candidates {
		c := v.candidate(expr)
		if c.lossyJSONOperand() {
			return vterrors.VT12001(fmt.Sprintf(
				"%s consumes a vtgate-merged JSON aggregate whose MySQL binary, bit, decimal, or temporal scalar subtype is not preserved across shard serialization: %s",
				op, sqlparser.String(printableExpr(node))))
		}
		if c.unknownMergeProvenance() {
			return v.unknownProvenanceError(op, node)
		}
	}
	return nil
}

// rejectTextSerialization applies the shared text-consumer policy of
// LIKE/REGEXP matching, the REGEXP_* functions, JSON_UNQUOTE, CAST/CONVERT to a
// character or binary type, COLLATE, a JSON_OBJECT member name, simple CASE
// and every function that coerces its argument to text: the evalengine
// serializes a JSON operand with exponent notation for doubles from 1e15 and
// lexicographic object key order (MySQL orders keys by length, then bytes),
// and reformats numbers whose scalar subtype the shard protocol erased, so
// merged operands able to contain a double or an object, or subtype-lossy,
// reject, as does unproved provenance. A nil candidate is an omitted optional
// argument.
func (v *mergedJSONValidator) rejectTextSerialization(op string, candidates []sqlparser.Expr, node sqlparser.Expr) error {
	for _, expr := range candidates {
		if expr == nil {
			continue
		}
		c := v.candidate(expr)
		if c.textDivergentJSONOperand() {
			return vterrors.VT12001(fmt.Sprintf(
				"%s consumes a vtgate-merged JSON aggregate whose text serialization can differ from MySQL's (object key order, number formatting): %s",
				op, sqlparser.String(printableExpr(node))))
		}
		if c.unknownMergeProvenance() {
			return v.unknownProvenanceError(op, node)
		}
	}
	return nil
}

// rejectMemberOrder rejects operations whose result lists object members in
// document order, which vtgate keeps lexicographic.
func (v *mergedJSONValidator) rejectMemberOrder(op string, doc sqlparser.Expr, node sqlparser.Expr) error {
	c := v.candidate(doc)
	if c.memberOrderDivergentJSONOperand() {
		return vterrors.VT12001(fmt.Sprintf(
			"%s lists the members of a vtgate-merged JSON aggregate in a different order than MySQL (object key order): %s",
			op, sqlparser.String(printableExpr(node))))
	}
	if c.unknownMergeProvenance() {
		return v.unknownProvenanceError(op, node)
	}
	return nil
}

func (v *mergedJSONValidator) unknownProvenanceError(op string, node sqlparser.Expr) error {
	return vterrors.VT12001(fmt.Sprintf(
		"cannot establish whether the JSON operand of %s depends on a vtgate-merged JSON aggregate: %s",
		op, sqlparser.String(printableExpr(node))))
}

// validateAggregatorOverMergedJSON guards vtgate aggregations and vtgate
// grouping over a merged JSON column. Only an aggregation that counts its
// input or returns it unread takes a subtype-lossy column: every other one
// compares the values or reads them as numbers. GROUP_CONCAT reads its input
// as text.
func validateAggregatorOverMergedJSON(ctx *plancontext.PlanningContext, agg *operators.Aggregator) error {
	input := agg.Inputs()[0]
	if !sourceHasMergedJSONAgg(input) {
		return nil
	}
	resolver := newOutputRiskResolver(ctx)
	for _, a := range agg.Aggregations {
		validate := validateOperatorInputOverMergedJSON
		switch a.OpCode {
		case opcode.AggregateGroupConcat:
			validate = validateOperatorTextInputOverMergedJSON
		case opcode.AggregateCount, opcode.AggregateCountStar, opcode.AggregateAnyValue:
			if !a.Distinct {
				continue
			}
		}
		err := validate(resolver, input, a.ColOffset, strings.ToUpper(opcode.AggregateName[a.OpCode]), a.Original.Expr)
		if err != nil {
			return err
		}
	}
	for _, g := range agg.Grouping {
		if err := validateOperatorInputOverMergedJSON(resolver, input, g.ColOffset, "GROUP BY", g.Inner); err != nil {
			return err
		}
	}
	return nil
}

// validateDistinctOverMergedJSON guards the vtgate Distinct primitive (also
// reached by UNION DISTINCT): it compares its input rows column by column.
func validateDistinctOverMergedJSON(ctx *plancontext.PlanningContext, op *operators.Distinct) error {
	if !sourceHasMergedJSONAgg(op.Source) {
		return nil
	}
	resolver := newOutputRiskResolver(ctx)
	cols := op.Source.GetColumns(ctx)
	for _, cc := range op.Columns {
		if err := validateOperatorInputOverMergedJSON(resolver, op.Source, cc.Col, "DISTINCT", printableColumn(cols, cc.Col)); err != nil {
			return err
		}
	}
	return nil
}

// validateOrderingOverMergedJSON guards the vtgate MemorySort primitive: it
// compares its input rows on the ordering columns.
func validateOrderingOverMergedJSON(ctx *plancontext.PlanningContext, op *operators.Ordering) error {
	if !sourceHasMergedJSONAgg(op.Source) {
		return nil
	}
	resolver := newOutputRiskResolver(ctx)
	for idx, order := range op.Order {
		if err := validateOperatorInputOverMergedJSON(resolver, op.Source, op.Offset[idx], "ORDER BY", order.Inner.Expr); err != nil {
			return err
		}
	}
	return nil
}

// validateHashJoinOverMergedJSON guards the vtgate HashJoin primitive: it
// hashes and compares the join key of each side.
func validateHashJoinOverMergedJSON(ctx *plancontext.PlanningContext, op *operators.HashJoin) error {
	resolver := newOutputRiskResolver(ctx)
	if sourceHasMergedJSONAgg(op.LHS) {
		if err := validateOperatorInputOverMergedJSON(resolver, op.LHS, op.LHSKeys[0], "join comparison", op.JoinComparisons[0].LHS); err != nil {
			return err
		}
	}
	if sourceHasMergedJSONAgg(op.RHS) {
		if err := validateOperatorInputOverMergedJSON(resolver, op.RHS, op.RHSKeys[0], "join comparison", op.JoinComparisons[0].RHS); err != nil {
			return err
		}
	}
	return nil
}

// validateSubQueryPulloutOverMergedJSON guards subquery pullouts that consume
// the subquery's value in the outer query via a bind variable: the value is
// consumed by MySQL after subtype erasure. EXISTS variants do not consume the
// value and are exempt.
func validateSubQueryPulloutOverMergedJSON(ctx *plancontext.PlanningContext, op *operators.SubQuery) error {
	var opName string
	switch op.FilterType {
	case opcode.PulloutValue:
		opName = "scalar subquery"
	case opcode.PulloutIn:
		opName = "IN subquery"
	case opcode.PulloutNotIn:
		opName = "NOT IN subquery"
	default:
		return nil
	}
	if !sourceHasMergedJSONAgg(op.Subquery) {
		return nil
	}
	resolver := newOutputRiskResolver(ctx)
	for offset := range op.RowColumns() {
		if err := validateOperatorInputOverMergedJSON(resolver, op.Subquery, offset, opName, op.Original); err != nil {
			return err
		}
	}
	return nil
}

// validateJoinBindVarsOverMergedJSON guards the values an ApplyJoin or
// SemiJoin copies into the other side's shard queries as bind variables:
// a merged JSON document crosses back into MySQL after subtype erasure.
func validateJoinBindVarsOverMergedJSON(ctx *plancontext.PlanningContext, source operators.Operator, vars map[string]int) error {
	if len(vars) == 0 || !sourceHasMergedJSONAgg(source) {
		return nil
	}
	resolver := newOutputRiskResolver(ctx)
	cols := source.GetColumns(ctx)
	for _, name := range slices.Sorted(maps.Keys(vars)) {
		if err := validateOperatorInputOverMergedJSON(resolver, source, vars[name], "join bind variable", printableColumn(cols, vars[name])); err != nil {
			return err
		}
	}
	return nil
}

// validateOperatorInputOverMergedJSON checks one input column a vtgate
// operator consumes by comparing values: a subtype-lossy merged JSON input is
// rejected, and unproved provenance fails closed.
func validateOperatorInputOverMergedJSON(resolver *outputRiskResolver, source operators.Operator, offset int, op string, printable sqlparser.Expr) error {
	switch resolver.riskForOutput(source, offset) {
	case riskSubtypeLossyMergedJSON:
		return vterrors.VT12001(fmt.Sprintf(
			"%s consumes a vtgate-merged JSON aggregate whose MySQL binary, bit, decimal, or temporal scalar subtype is not preserved across shard serialization: %s",
			op, sqlparser.String(printable)))
	case riskUnknown:
		return vterrors.VT12001(fmt.Sprintf(
			"cannot establish whether the input of %s depends on a vtgate-merged JSON aggregate: %s",
			op, sqlparser.String(printable)))
	}
	return nil
}

// validateOperatorTextInputOverMergedJSON checks one input column a vtgate
// operator consumes as text: on top of the inputs that
// validateOperatorInputOverMergedJSON rejects, so is a merged JSON input whose
// text serialization at vtgate can differ from MySQL's.
func validateOperatorTextInputOverMergedJSON(resolver *outputRiskResolver, source operators.Operator, offset int, op string, printable sqlparser.Expr) error {
	switch resolver.riskForOutput(source, offset) {
	case riskDoubleMergedJSON, riskObjectCapableMergedJSON:
		return vterrors.VT12001(fmt.Sprintf(
			"%s consumes a vtgate-merged JSON aggregate whose text serialization can differ from MySQL's (object key order, number formatting): %s",
			op, sqlparser.String(printable)))
	}
	return validateOperatorInputOverMergedJSON(resolver, source, offset, op, printable)
}

// validateUnionOverMergedJSON guards the vtgate Concatenate primitive, which
// converts a JSON column to text when another source returns a non-JSON value
// in the same position: the conversion re-serializes a merged document.
func validateUnionOverMergedJSON(ctx *plancontext.PlanningContext, op *operators.Union) error {
	if !slices.ContainsFunc(op.Sources, sourceHasMergedJSONAgg) {
		return nil
	}
	resolver := newOutputRiskResolver(ctx)
	for offset, col := range op.GetColumns(ctx) {
		divergent, converted := false, false
		for _, src := range op.Sources {
			switch resolver.riskForOutput(src, offset) {
			case riskDoubleMergedJSON, riskObjectCapableMergedJSON, riskSubtypeLossyMergedJSON:
				divergent = true
			case riskMergedJSON:
			default:
				converted = converted || !unionSourceKeepsJSON(ctx, src, offset)
			}
		}
		if divergent && converted {
			return vterrors.VT12001("UNION converts a vtgate-merged JSON aggregate to text, and its text serialization can differ from MySQL's (object key order, number formatting): " + sqlparser.String(col.Expr))
		}
	}
	return nil
}

// unionSourceKeepsJSON reports whether a UNION source is known to return JSON
// or NULL in a column, next to which a JSON column stays JSON.
func unionSourceKeepsJSON(ctx *plancontext.PlanningContext, source operators.Operator, offset int) bool {
	cols := source.GetColumns(ctx)
	if offset >= len(cols) {
		return false
	}
	typ, found := ctx.TypeForExpr(cols[offset].Expr)
	return found && (typ.Type() == sqltypes.TypeJSON || typ.Type() == sqltypes.Null)
}

// validateInsertSelectOverMergedJSON guards the rows an INSERT ... SELECT
// copies into the insert's shard queries as bind variables: a merged JSON
// document crosses back into MySQL after subtype erasure.
func validateInsertSelectOverMergedJSON(ctx *plancontext.PlanningContext, source operators.Operator) error {
	if !sourceHasMergedJSONAgg(source) {
		return nil
	}
	resolver := newOutputRiskResolver(ctx)
	for offset, col := range source.GetColumns(ctx) {
		if err := validateOperatorInputOverMergedJSON(resolver, source, offset, "INSERT ... SELECT", col.Expr); err != nil {
			return err
		}
	}
	return nil
}

// printableColumn returns a display-only expression for an input column
// offset, falling back to the bare offset when the column list does not cover
// it.
func printableColumn(cols []*sqlparser.AliasedExpr, offset int) sqlparser.Expr {
	if offset >= 0 && offset < len(cols) {
		return cols[offset].Expr
	}
	return sqlparser.NewIntLiteral(strconv.Itoa(offset))
}

// printableExpr rewrites Offset nodes back to their original expressions for
// diagnostics. The result is display-only and must never be fed back into
// provenance or type analysis.
func printableExpr(expr sqlparser.Expr) sqlparser.Expr {
	rewritten := sqlparser.CopyOnRewrite(expr, nil, func(cursor *sqlparser.CopyOnWriteCursor) {
		if off, ok := cursor.Node().(*sqlparser.Offset); ok && off.Original != nil {
			cursor.Replace(sqlparser.CloneExpr(off.Original))
		}
	}, nil)
	if e, ok := rewritten.(sqlparser.Expr); ok {
		return e
	}
	return expr
}
