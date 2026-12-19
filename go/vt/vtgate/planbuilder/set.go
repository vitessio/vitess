/*
Copyright 2020 The Vitess Authors.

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
	"strconv"
	"strings"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/sysvars"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/vindexes"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

type (
	planFunc = func(expr *sqlparser.SetExpr, vschema plancontext.VSchema, ec *expressionConverter) (engine.SetOp, error)

	setting struct {
		name         string
		boolean      bool
		defaultValue evalengine.Expr

		// this allows identifiers (a.k.a. ColName) from the AST to be handled as if they are strings.
		// SET transaction_mode = two_pc => SET transaction_mode = 'two_pc'
		identifierAsString bool
		supportSetVar      bool
		storageCase        sysvars.StorageCase
	}
)

func buildSetPlan(stmt *sqlparser.Set, vschema plancontext.VSchema) (*planResult, error) {
	var setOps []engine.SetOp
	var err error

	ec := &expressionConverter{
		env:       vschema.Environment(),
		collation: vschema.ConnCollation(),
	}

	for _, expr := range stmt.Exprs {
		// AST struct has been prepared before getting here, so no scope here means that
		// we have a UDV. If the original query didn't explicitly specify the scope, it
		// would have been explicitly set to sqlparser.SessionStr before reaching this
		// phase of planning
		switch expr.Var.Scope {
		case sqlparser.GlobalScope:
			if vschema.IsSystemVariableDenied(expr.Var.Name.Lowered()) {
				return nil, vterrors.VT12001(fmt.Sprintf("system setting: %s", expr.Var.Name))
			}
			setOp, err := planSysVarCheckIgnore(expr, vschema, true)
			if err != nil {
				return nil, err
			}
			setOps = append(setOps, setOp)
		case sqlparser.VariableScope:
			evalExpr, err := ec.convert(expr.Expr /*boolean*/, false /*identifierAsString*/, false)
			if err != nil {
				return nil, err
			}
			setOp := &engine.UserDefinedVariable{
				Name: expr.Var.Name.Lowered(),
				Expr: evalExpr,
			}
			setOps = append(setOps, setOp)
		case sqlparser.NextTxScope, sqlparser.SessionScope:
			planFunc, err := sysvarPlanningFuncs.Get(vschema, expr)
			if err != nil {
				return nil, err
			}
			setOp, err := planFunc(expr, vschema, ec)
			if err != nil {
				return nil, err
			}
			setOps = append(setOps, setOp)
			if expr.Var.Scope == sqlparser.NextTxScope {
				// This is to keep the backward compatibility.
				// 'transaction_isolation' was added as a reserved connection system variable, so it used to change the setting at session level already.
				// logging warning now to
				vschema.PlannerWarning("converted 'next transaction' scope to 'session' scope")
			}
		case sqlparser.VitessMetadataScope:
			if err := rejectQualifiedIdentifier(expr); err != nil {
				return nil, err
			}
			value, err := getValueFor(expr)
			if err != nil {
				return nil, err
			}
			val, ok := value.(string)
			if !ok {
				return nil, vterrors.VT03009(expr.Var.Name, value)
			}

			setOps = append(setOps,
				&engine.VitessMetadata{Name: expr.Var.Name.Lowered(), Value: val})
		default:
			return nil, vterrors.VT13001(fmt.Sprintf("undefined set type: %v", expr.Var.Scope.ToString()))
		}
	}

	input, err := ec.source(vschema)
	if err != nil {
		return nil, err
	}

	return newPlanResult(&engine.Set{
		Ops:   setOps,
		Input: input,
	}), nil
}

func buildSetOpReadOnly(setting) planFunc {
	return func(expr *sqlparser.SetExpr, schema plancontext.VSchema, _ *expressionConverter) (engine.SetOp, error) {
		// MySQL rejects a qualified value as the wrong argument type before it reports a
		// read-only variable
		if err := rejectQualifiedIdentifier(expr); err != nil {
			return nil, err
		}
		return nil, vterrors.VT03010(expr.Var.Name)
	}
}

func buildNotSupported(setting) planFunc {
	return func(expr *sqlparser.SetExpr, schema plancontext.VSchema, _ *expressionConverter) (engine.SetOp, error) {
		return nil, vterrors.VT12001(fmt.Sprintf("system setting: %s", expr.Var.Name))
	}
}

func buildSetOpIgnore(s setting) planFunc {
	return func(expr *sqlparser.SetExpr, vschema plancontext.VSchema, _ *expressionConverter) (engine.SetOp, error) {
		value, err := extractValue(expr, s.boolean)
		if err != nil {
			return nil, err
		}
		return &engine.SysVarIgnore{
			Name: expr.Var.Name.Lowered(),
			Expr: value,
		}, nil
	}
}

func buildSetOpCheckAndIgnore(s setting) planFunc {
	return func(expr *sqlparser.SetExpr, schema plancontext.VSchema, _ *expressionConverter) (engine.SetOp, error) {
		return planSysVarCheckIgnore(expr, schema, s.boolean)
	}
}

func planSysVarCheckIgnore(expr *sqlparser.SetExpr, schema plancontext.VSchema, boolean bool) (engine.SetOp, error) {
	// The check query prints the name as is. Global variables are not planned from the
	// sysvars table, so for them nothing else has checked it.
	name := expr.Var.Name.Lowered()
	if !isSysVarName(name) {
		return nil, vterrors.VT05006(sqlparser.String(expr))
	}
	keyspace, dest, err := resolveDestination(schema)
	if err != nil {
		return nil, err
	}
	value, err := extractValue(expr, boolean)
	if err != nil {
		return nil, err
	}

	return &engine.SysVarCheckAndIgnore{
		Name:              name,
		Keyspace:          keyspace,
		TargetDestination: dest,
		Expr:              value,
	}, nil
}

// validateSQLModePlan wraps sql_mode's planFunc with plan-time validation of constant
// values: literals and constant expressions (e.g. CONCAT over literals) are evaluated and
// validated the way MySQL validates a SET sql_mode, and modes the Vitess parser cannot
// support are rejected (see sqlmode.Validate). Non-constant expressions are validated at
// execution time, once their value is known.
func validateSQLModePlan(inner planFunc) planFunc {
	return func(expr *sqlparser.SetExpr, vschema plancontext.VSchema, ec *expressionConverter) (engine.SetOp, error) {
		if colName, ok := expr.Expr.(*sqlparser.ColName); ok {
			// MySQL accepts an unquoted mode name as the equivalent string: a constant,
			// judged here like its quoted spelling. A qualified name is never a mode name.
			if err := rejectQualifiedIdentifier(expr); err != nil {
				return nil, err
			}
			if _, err := sqlmode.Validate(sqltypes.NewVarChar(colName.Name.String())); err != nil {
				return nil, err
			}
			return inner(expr, vschema, ec)
		}
		evalExpr, err := evalengine.Translate(expr.Expr, &evalengine.Config{
			Collation:   vschema.ConnCollation(),
			Environment: vschema.Environment(),
		})
		if err == nil {
			if lit, ok := evalExpr.(*evalengine.Literal); ok {
				if res, err := evalengine.EmptyExpressionEnv(vschema.Environment()).Evaluate(lit); err == nil {
					if _, err := sqlmode.Validate(res.Value(vschema.ConnCollation())); err != nil {
						return nil, err
					}
				}
			}
		}
		return inner(expr, vschema, ec)
	}
}

// validateConnectionCharsetPlan wraps the planFunc of a connection character set
// variable with a plan-time check of a constant value: a character set or collation
// that Vitess cannot parse and escape safely is refused (see
// collations.IsConnectionCharsetName), as VTTablet refuses it, rather than answered
// with OK. NULL, which only turns result conversion off, and non-constant values,
// whose character set cannot be judged here, are left to the wrapped planFunc.
func validateConnectionCharsetPlan(inner planFunc) planFunc {
	return func(expr *sqlparser.SetExpr, vschema plancontext.VSchema, ec *expressionConverter) (engine.SetOp, error) {
		var safe bool
		switch value := expr.Expr.(type) {
		case *sqlparser.Literal:
			switch value.Type {
			case sqlparser.StrVal:
				safe = collations.IsConnectionCharsetName(value.Val)
			case sqlparser.IntVal:
				// MySQL also accepts a collation ID, and refuses 0 and an ID it
				// does not define.
				id, err := strconv.ParseUint(value.Val, 10, 16)
				if err == nil && id != 0 {
					_, safe = vschema.Environment().CollationEnv().ConnectionCharset(collations.ID(id))
				}
			default:
				return inner(expr, vschema, ec)
			}
		case *sqlparser.ColName:
			if !value.Qualifier.IsEmpty() {
				return inner(expr, vschema, ec)
			}
			safe = collations.IsConnectionCharsetName(value.Name.String())
		default:
			return inner(expr, vschema, ec)
		}
		if !safe {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unsupported connection character set %s for %s: use utf8mb4", sqlparser.String(expr.Expr), expr.Var.Name.Lowered())
		}
		return inner(expr, vschema, ec)
	}
}

func buildSetOpReservedConn(s setting) planFunc {
	return func(expr *sqlparser.SetExpr, vschema plancontext.VSchema, _ *expressionConverter) (engine.SetOp, error) {
		if !vschema.SysVarSetEnabled() {
			return planSysVarCheckIgnore(expr, vschema, s.boolean)
		}
		ks, err := vschema.AnyKeyspace()
		if err != nil {
			return nil, err
		}
		value, err := extractValue(expr, s.boolean)
		if err != nil {
			return nil, err
		}

		value = provideAppliedCase(value, s.storageCase)

		return &engine.SysVarReservedConn{
			Name:              expr.Var.Name.Lowered(),
			Keyspace:          ks,
			TargetDestination: vschema.ShardDestination(),
			Expr:              value,
			SupportSetVar:     s.supportSetVar,
			Value:             localSetValue(expr, s, vschema),
		}, nil
	}
}

// localSetValue returns the value of a SET that vtgate can evaluate the way
// MySQL evaluates the probe's select: a string or integer or decimal
// literal, a boolean, or a bind argument. The probe never stores NULL, so
// NULL keeps the probe. sql_mode is checked on a
// shard. In a reserved session, a list of flags merges into the variable's
// current value unless it starts over with the default command, so only such
// a list is evaluated.
func localSetValue(expr *sqlparser.SetExpr, s setting, vschema plancontext.VSchema) evalengine.Expr {
	name := expr.Var.Name.Lowered()
	if name == sysvars.SQLMode.Name {
		return nil
	}
	flags := sysvars.IsFlags(name)
	node := expr.Expr
	switch value := node.(type) {
	case *sqlparser.Literal:
		switch value.Type {
		case sqlparser.StrVal:
			if s.boolean {
				switch strings.ToLower(value.Val) {
				case "on":
					node = sqlparser.NewIntLiteral("1")
				case "off":
					node = sqlparser.NewIntLiteral("0")
				}
				break
			}
			if flags && !hasDefaultFlag(value.Val) {
				return nil
			}
			node = sqlparser.NewStrLiteral(provideAppliedCase(value.Val, s.storageCase))
		case sqlparser.IntVal, sqlparser.DecimalVal:
			if flags {
				return nil
			}
		default:
			return nil
		}
	case sqlparser.BoolVal:
		if flags {
			return nil
		}
	case *sqlparser.Argument:
		// the probe applies the storage case to the SQL text, not the value
		if flags || s.storageCase != sysvars.SCSame {
			return nil
		}
	default:
		return nil
	}
	evalExpr, err := evalengine.Translate(node, &evalengine.Config{
		Collation:   vschema.ConnCollation(),
		Environment: vschema.Environment(),
	})
	if err != nil {
		return nil
	}
	return evalExpr
}

func hasDefaultFlag(list string) bool {
	for flag := range strings.SplitSeq(list, ",") {
		if strings.EqualFold(strings.TrimSpace(flag), "default") {
			return true
		}
	}
	return false
}

func provideAppliedCase(value string, storageCase sysvars.StorageCase) string {
	switch storageCase {
	case sysvars.SCUpper:
		return strings.ToUpper(value)
	case sysvars.SCLower:
		return strings.ToLower(value)
	}
	return value
}

const defaultNotSupportedErrFmt = "DEFAULT for @@%s"

func buildSetOpVitessAware(s setting) planFunc {
	return func(astExpr *sqlparser.SetExpr, vschema plancontext.VSchema, ec *expressionConverter) (engine.SetOp, error) {
		var err error
		var runtimeExpr evalengine.Expr

		_, isDefault := astExpr.Expr.(*sqlparser.Default)
		if isDefault {
			if s.defaultValue == nil {
				return nil, vterrors.VT12001(fmt.Sprintf(defaultNotSupportedErrFmt, astExpr.Var.Name))
			}
			runtimeExpr = s.defaultValue
		} else {
			if err := rejectQualifiedIdentifier(astExpr); err != nil {
				return nil, err
			}
			runtimeExpr, err = ec.convert(astExpr.Expr, s.boolean, s.identifierAsString)
			if err != nil {
				return nil, err
			}
		}

		return &engine.SysVarSetAware{
			Name: astExpr.Var.Name.Lowered(),
			Expr: runtimeExpr,
		}, nil
	}
}

func resolveDestination(vschema plancontext.VSchema) (*vindexes.Keyspace, key.ShardDestination, error) {
	keyspace, err := vschema.AnyKeyspace()
	if err != nil {
		return nil, nil, err
	}

	dest := vschema.ShardDestination()
	if dest == nil {
		dest = key.DestinationAnyShard{}
	}
	return keyspace, dest, nil
}

// isSysVarName reports whether name can be the name of a MySQL system variable: one
// identifier, or two joined by a dot, as in the component variable validate_password.length
// or the key cache variable hot$cache.key_buffer_size. Each identifier is letters, digits,
// underscores and dollar signs. A back-tick quoted name can hold any other character, which
// MySQL rejects as an unknown system variable. The caller passes the lowercased name.
func isSysVarName(name string) bool {
	prefix, suffix, dotted := strings.Cut(name, ".")
	if dotted && !isSysVarIdent(suffix) {
		return false
	}
	return isSysVarIdent(prefix)
}

func isSysVarIdent(ident string) bool {
	if ident == "" {
		return false
	}
	for i := 0; i < len(ident); i++ {
		c := ident[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '$') {
			return false
		}
	}
	return true
}

func extractValue(expr *sqlparser.SetExpr, boolean bool) (string, error) {
	switch node := expr.Expr.(type) {
	case *sqlparser.Literal:
		if node.Type == sqlparser.StrVal && boolean {
			switch strings.ToLower(node.Val) {
			case "on":
				return "1", nil
			case "off":
				return "0", nil
			}
		}
	case *sqlparser.ColName:
		if err := rejectQualifiedIdentifier(expr); err != nil {
			return "", err
		}
		// this is a little of a hack. it's used when the setting is not a normal expression, but rather
		// an enumeration, such as utf8mb3, utf8mb4, etc
		switch node.Name.Lowered() {
		case "on":
			return "1", nil
		case "off":
			return "0", nil
		}
		// the identifier's own text, not its formatted form: formatting backticks a
		// name that is a keyword in the Vitess grammar, and MySQL would take the
		// backticks as part of the string value.
		return sqlparser.String(sqlparser.NewStrLiteral(node.Name.String())), nil

	case *sqlparser.Default:
		return "", vterrors.VT12001(defaultNotSupportedErrFmt, expr.Var.Name)
	}

	return sqlparser.String(expr.Expr), nil
}

// rejectQualifiedIdentifier rejects a qualified identifier such as `a.b` as the value of a
// system variable. MySQL accepts only a bare identifier there, which it treats as the string
// of its name, and rejects a qualified one with error 1232.
func rejectQualifiedIdentifier(expr *sqlparser.SetExpr) error {
	if col, ok := expr.Expr.(*sqlparser.ColName); ok && !col.Qualifier.IsEmpty() {
		return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongTypeForVar, "Incorrect argument type to variable '%s'", expr.Var.Name.Lowered())
	}
	return nil
}

func getValueFor(expr *sqlparser.SetExpr) (any, error) {
	switch expr := expr.Expr.(type) {
	case *sqlparser.Literal:
		switch expr.Type {
		case sqlparser.StrVal:
			return strings.ToLower(expr.Val), nil
		case sqlparser.IntVal:
			num, err := strconv.ParseInt(expr.Val, 0, 64)
			if err != nil {
				return nil, err
			}
			return num, nil
		case sqlparser.FloatVal, sqlparser.DecimalVal:
			num, err := strconv.ParseFloat(expr.Val, 64)
			if err != nil {
				return nil, err
			}
			return num, nil
		default:
			return nil, vterrors.VT03011(sqlparser.String(expr))
		}
	case sqlparser.BoolVal:
		var val int64
		if expr {
			val = 1
		}
		return val, nil
	case *sqlparser.NullVal:
		return nil, nil
	case *sqlparser.ColName:
		return expr.Name.String(), nil
	case *sqlparser.Default:
		return "default", nil
	default:
		return nil, vterrors.VT03012(sqlparser.String(expr))
	}
}
