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
	"errors"
	"strings"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/charset"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/mysql/icuregex"
	icuerrors "vitess.io/vitess/go/mysql/icuregex/errors"
	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

func regexpFlags(m eval, flags icuregex.RegexpFlag, f string) (icuregex.RegexpFlag, error) {
	switch m := m.(type) {
	case *evalBytes:
		for _, b := range m.bytes {
			switch b {
			case 'c':
				flags &= ^icuregex.CaseInsensitive
			case 'i':
				flags |= icuregex.CaseInsensitive
			case 'm':
				flags |= icuregex.Multiline
			case 'n':
				flags |= icuregex.DotAll
			case 'u':
				flags |= icuregex.UnixLines
			default:
				return flags, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongArguments, "Incorrect arguments to %s.", f)
			}
		}
	default:
		return flags, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongArguments, "Incorrect arguments to %s.", f)
	}

	return flags, nil
}

func occurrence(e *evalInt64, min int64) int64 {
	if e.i < min {
		return min
	}
	return e.i
}

func returnOption(val *evalInt64, f string) (int64, error) {
	switch val.i {
	case 0, 1:
		// Valid return options.
		return val.i, nil
	}
	return 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongArguments, "Incorrect arguments to %s: return_option must be 1 or 0.", f)
}

func positionInstr(val *evalInt64, limit int64) (int64, error) {
	pos := val.i
	if pos < 1 || pos > limit {
		return 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpIndexOutOfBounds, "Index out of bounds in regular expression search.")
	}
	return pos, nil
}

func position(val *evalInt64, limit int64, f string) (int64, error) {
	pos := val.i
	if pos < 1 {
		return 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongParametersToNativeFct, "Incorrect parameters in the call to native function '%s'", f)
	}
	if pos-1 > limit {
		return 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpIndexOutOfBounds, "Index out of bounds in regular expression search.")
	}
	return pos, nil
}

func evalRegexpCollation(env *collations.Environment, input, pat eval, f string) (eval, eval, collations.TypedCollation, icuregex.RegexpFlag, error) {
	var typedCol collations.TypedCollation
	var err error

	if inputBytes, ok := input.(*evalBytes); ok {
		if patBytes, ok := pat.(*evalBytes); ok {
			inputCol := inputBytes.col.Collation
			patCol := patBytes.col.Collation
			if (inputCol == collations.CollationBinaryID && patCol != collations.CollationBinaryID) ||
				(inputCol != collations.CollationBinaryID && patCol == collations.CollationBinaryID) {
				inputColName := env.LookupName(inputCol)
				patColName := env.LookupName(patCol)
				return nil, nil, typedCol, 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.CharacterSetMismatch, "Character set '%s' cannot be used in conjunction with '%s' in call to %s.", inputColName, patColName, f)
			}
		}
	}

	input, pat, typedCol, err = mergeAndCoerceCollations(input, pat, env)
	if err != nil {
		return nil, nil, collations.TypedCollation{}, 0, err
	}

	var flags icuregex.RegexpFlag
	collation := env.LookupName(typedCol.Collation)
	if strings.Contains(collation, "_ci") {
		flags |= icuregex.CaseInsensitive
	}

	return input, pat, typedCol, flags, nil
}

func compileRegexpCollation(env *collations.Environment, input, pat ctype, f string) (collations.TypedCollation, icuregex.RegexpFlag, error) {
	var merged collations.TypedCollation
	var err error

	if input.isTextual() && pat.isTextual() {
		inputCol := input.Col.Collation
		patCol := pat.Col.Collation
		if (inputCol == collations.CollationBinaryID && patCol != collations.CollationBinaryID) ||
			(inputCol != collations.CollationBinaryID && patCol == collations.CollationBinaryID) {
			inputColName := env.LookupName(inputCol)
			patColName := env.LookupName(patCol)
			return input.Col, 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.CharacterSetMismatch, "Character set '%s' cannot be used in conjunction with '%s' in call to %s.", inputColName, patColName, f)
		}
	}

	if input.Col.Collation != pat.Col.Collation {
		merged, _, _, err = mergeCollations(input.Col, pat.Col, input.Type, pat.Type, env)
	} else {
		merged = input.Col
	}
	if err != nil {
		return input.Col, 0, err
	}

	var flags icuregex.RegexpFlag
	if strings.Contains(env.LookupName(merged.Collation), "_ci") {
		flags |= icuregex.CaseInsensitive
	}
	return merged, flags, nil
}

func compileRegex(pat eval, c colldata.Charset, flags icuregex.RegexpFlag) (*icuregex.Pattern, error) {
	patRunes := charset.Expand(nil, pat.ToRawBytes(), c)

	if len(patRunes) == 0 {
		return nil, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpIllegalArgument, "Illegal argument to a regular expression.")
	}

	regexp, err := icuregex.Compile(patRunes, flags)
	if err == nil {
		return regexp, nil
	}

	if errors.Is(err, icuerrors.ErrUnsupported) {
		err = vterrors.NewError(vtrpcpb.Code_UNIMPLEMENTED, vterrors.RegexpUnimplemented, err.Error())
	} else if errors.Is(err, icuerrors.ErrIllegalArgument) {
		err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpIllegalArgument, err.Error())
	} else if compileErr, ok := errors.AsType[*icuregex.CompileError](err); ok {
		switch compileErr.Code {
		case icuregex.InternalError:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpInternal, compileErr.Error())
		case icuregex.RuleSyntax:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpRuleSyntax, compileErr.Error())
		case icuregex.BadEscapeSequence:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpBadEscapeSequence, compileErr.Error())
		case icuregex.PropertySyntax:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpRuleSyntax, compileErr.Error())
		case icuregex.Unimplemented:
			err = vterrors.NewError(vtrpcpb.Code_UNIMPLEMENTED, vterrors.RegexpUnimplemented, compileErr.Error())
		case icuregex.MismatchedParen:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpMismatchParen, compileErr.Error())
		case icuregex.BadInterval:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpBadInterval, compileErr.Error())
		case icuregex.MaxLtMin:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpMaxLtMin, compileErr.Error())
		case icuregex.InvalidBackRef:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpInvalidBackRef, compileErr.Error())
		case icuregex.InvalidFlag:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpInvalidFlag, compileErr.Error())
		case icuregex.LookBehindLimit:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpLookBehindLimit, compileErr.Error())
		case icuregex.MissingCloseBracket:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpMissingCloseBracket, compileErr.Error())
		case icuregex.InvalidRange:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpInvalidRange, compileErr.Error())
		case icuregex.PatternTooBig:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpPatternTooBig, compileErr.Error())
		case icuregex.InvalidCaptureGroupName:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpInvalidCaptureGroup, compileErr.Error())
		default:
			err = vterrors.NewError(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.RegexpInternal, compileErr.Error())
		}
	}

	return nil, err
}

var errNonConstantRegexp = errors.New("non-constant regexp")

func compileConstantRegex(c *compiler, args TupleExpr, pat, mt int, cs collations.TypedCollation, flags icuregex.RegexpFlag, f string) (*icuregex.Pattern, error) {
	pattern := args[pat]
	if !pattern.constant() {
		return nil, errNonConstantRegexp
	}
	var err error
	staticEnv := EmptyExpressionEnv(c.env)
	pattern, err = simplifyExpr(staticEnv, pattern)
	if err != nil {
		return nil, err
	}

	if len(args) > mt {
		fl := args[mt]
		if !fl.constant() {
			return nil, errNonConstantRegexp
		}
		fl, err = simplifyExpr(staticEnv, fl)
		if err != nil {
			return nil, err
		}
		flags, err = regexpFlags(fl.(*Literal).inner, flags, f)
		if err != nil {
			return nil, err
		}
	}

	if pattern.(*Literal).inner == nil {
		return nil, errNonConstantRegexp
	}

	innerPat, err := evalToVarchar(pattern.(*Literal).inner, cs.Collation, true)
	if err != nil {
		return nil, err
	}

	return compileRegex(innerPat, colldata.Lookup(cs.Collation).Charset(), flags)
}

// resultCollation returns the collation to use for the result of a regexp.
// This falls back to latin1_swedish if the input collation is binary. This
// seems to be a side effect of how MySQL also works. Probably due to how it
// is using ICU and converting there.
func resultCollation(in collations.TypedCollation) collations.TypedCollation {
	if in.Collation == collationBinary.Collation {
		return collationRegexpFallback
	}
	return in
}

// compileRegexpNullCheck emits the NULL check of the arguments of a regexp
// function. They are checked only after all the arguments have been evaluated,
// so that the return option (argument ret, or -1), the match type (argument mt)
// and the pattern can be checked first like MySQL does; see
// Fn_REGEXP_NULLCHECK. p is the pattern compiled ahead of time, if any.
func compileRegexpNullCheck(c *compiler, args []ctype, p *icuregex.Pattern, merged collations.TypedCollation, flags icuregex.RegexpFlag, mt, ret int, f string) *jump {
	for _, arg := range args {
		if arg.nullable() {
			j := c.asm.jumpFrom()
			c.asm.Fn_REGEXP_NULLCHECK(j, p == nil, merged.Collation, flags, mt, ret, len(args)-1, f)
			return j
		}
	}
	return nil
}

// regexpNullArg returns the result of a regexp function when an argument
// other than the match type is NULL: NULL, unless the match type is invalid or
// the pattern does not compile, because MySQL checks both before it looks at
// the other arguments. input is nil when the subject itself is NULL, and pat
// when the pattern is.
func regexpNullArg(env *collations.Environment, input, pat, mt eval, f string) (eval, error) {
	if pat == nil {
		if mt != nil {
			_, err := regexpFlags(mt, 0, f)
			return nil, err
		}
		return nil, nil
	}
	if input == nil {
		input = pat
	}
	_, pat, typedCol, flags, err := evalRegexpCollation(env, input, pat, f)
	if err != nil {
		return nil, err
	}
	if mt != nil {
		flags, err = regexpFlags(mt, flags, f)
		if err != nil {
			return nil, err
		}
	}
	_, err = compileRegex(pat, colldata.Lookup(typedCol.Collation).Charset(), flags)
	return nil, err
}

// evalRegexpArg evaluates the pattern of a regexp function, or the replacement
// of REGEXP_REPLACE. MySQL evaluates the match type (argument mt) before them
// and returns NULL when it is NULL, so an error in them is NULL in that case.
func evalRegexpArg(env *ExpressionEnv, args TupleExpr, i, mt int) (eval, error) {
	arg, err := args[i].eval(env)
	if err != nil && len(args) > mt {
		if matchType, mtErr := args[mt].eval(env); mtErr == nil && matchType == nil {
			return nil, nil
		}
	}
	return arg, err
}

// compileRegexpArg compiles an argument that evalRegexpArg evaluates. The match
// type is not on the stack yet when the argument fails, so the interpreter
// decides on the result then.
func compileRegexpArg(c *compiler, args TupleExpr, i, mt int) (ctype, error) {
	start := len(c.asm.ins)
	arg, err := args[i].compile(c)
	if err == nil && len(args) > mt {
		c.asm.deoptimizeOnError(start)
	}
	return arg, err
}

type builtinRegexpLike struct {
	CallExpr
	Negate bool
}

func (r *builtinRegexpLike) eval(env *ExpressionEnv) (eval, error) {
	input, err := r.Arguments[0].eval(env)
	if err != nil {
		return nil, err
	}

	pat, err := evalRegexpArg(env, r.Arguments, 1, 2)
	if err != nil {
		return nil, err
	}

	var typedCol collations.TypedCollation
	var flags icuregex.RegexpFlag
	if input != nil && pat != nil {
		input, pat, typedCol, flags, err = evalRegexpCollation(env.collationEnv, input, pat, "regexp_like")
		if err != nil {
			return nil, err
		}
	}

	var mt eval
	if len(r.Arguments) > 2 {
		mt, err = r.Arguments[2].eval(env)
		if err != nil || mt == nil {
			return nil, err
		}
	}

	if input == nil || pat == nil {
		return regexpNullArg(env.collationEnv, input, pat, mt, "regexp_like")
	}

	collation := colldata.Lookup(typedCol.Collation)
	if mt != nil {
		flags, err = regexpFlags(mt, flags, "regexp_like")
		if err != nil {
			return nil, err
		}
	}

	regexp, err := compileRegex(pat, collation.Charset(), flags)
	if err != nil {
		return nil, err
	}

	inputRunes := charset.Expand(nil, input.ToRawBytes(), collation.Charset())
	m := icuregex.NewMatcher(regexp)
	m.Reset(inputRunes)

	ok, err := m.Find()
	if err != nil {
		return nil, err
	}
	if r.Negate {
		ok = !ok
	}
	return newEvalBool(ok), nil
}

func (r *builtinRegexpLike) compileSlow(c *compiler, input, pat, fl ctype, merged collations.TypedCollation, flags icuregex.RegexpFlag, skips ...*jump) (ctype, error) {
	if !pat.isTextual() || pat.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments)-1, sqltypes.VarChar, merged.Collation)
	}

	c.asm.Fn_REGEXP_LIKE_slow(r.Negate, colldata.Lookup(merged.Collation).Charset(), flags, len(r.Arguments)-1)
	c.asm.jumpDestination(skips...)
	return ctype{Type: sqltypes.Int64, Col: collationNumeric, Flag: input.Flag | pat.Flag | fl.Flag | flagIsBoolean}, nil
}

func (r *builtinRegexpLike) compile(c *compiler) (ctype, error) {
	input, err := r.Arguments[0].compile(c)
	if err != nil {
		return ctype{}, err
	}

	pat, err := compileRegexpArg(c, r.Arguments, 1, 2)
	if err != nil {
		return ctype{}, err
	}

	var f ctype

	if len(r.Arguments) > 2 {
		f, err = r.Arguments[2].compile(c)
		if err != nil {
			return ctype{}, err
		}
	}

	merged, flags, err := compileRegexpCollation(c.env.CollationEnv(), input, pat, "regexp_like")
	if err != nil {
		return ctype{}, err
	}
	// We optimize for the case where the pattern is a constant. If not,
	// we fall back to the slow path.
	p, err := compileConstantRegex(c, r.Arguments, 1, 2, merged, flags, "regexp_like")
	skips := []*jump{compileRegexpNullCheck(c, []ctype{input, pat, f}[:len(r.Arguments)], p, merged, flags, 2, -1, "regexp_like")}

	if !input.isTextual() || input.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments), sqltypes.VarChar, merged.Collation)
	}

	if err != nil {
		return r.compileSlow(c, input, pat, f, merged, flags, skips...)
	}

	c.asm.Fn_REGEXP_LIKE(icuregex.NewMatcher(p), r.Negate, colldata.Lookup(merged.Collation).Charset(), len(r.Arguments)-1)
	c.asm.jumpDestination(skips...)

	return ctype{Type: sqltypes.Int64, Col: collationNumeric, Flag: input.Flag | pat.Flag | f.Flag | flagIsBoolean}, nil
}

var _ IR = (*builtinRegexpLike)(nil)

type builtinRegexpInstr struct {
	CallExpr
}

func (r *builtinRegexpInstr) eval(env *ExpressionEnv) (eval, error) {
	input, err := r.Arguments[0].eval(env)
	if err != nil {
		return nil, err
	}
	hasNull := input == nil

	pat, err := evalRegexpArg(env, r.Arguments, 1, 5)
	if err != nil {
		return nil, err
	}

	var typedCol collations.TypedCollation
	var flags icuregex.RegexpFlag
	if input != nil && pat != nil {
		input, pat, typedCol, flags, err = evalRegexpCollation(env.collationEnv, input, pat, "regexp_instr")
		if err != nil {
			return nil, err
		}
	}

	var posExpr eval
	if len(r.Arguments) > 2 {
		posExpr, err = r.Arguments[2].eval(env)
		if err != nil {
			return nil, err
		}
		hasNull = hasNull || posExpr == nil
	}

	var occExpr eval
	if len(r.Arguments) > 3 {
		occExpr, err = r.Arguments[3].eval(env)
		if err != nil {
			return nil, err
		}
		hasNull = hasNull || occExpr == nil
	}

	var retExpr eval
	if len(r.Arguments) > 4 {
		retExpr, err = r.Arguments[4].eval(env)
		if err != nil {
			return nil, err
		}
		hasNull = hasNull || retExpr == nil
	}

	var mtExpr eval
	if len(r.Arguments) > 5 {
		mtExpr, err = r.Arguments[5].eval(env)
		if err != nil {
			return nil, err
		}
	}

	// MySQL checks the return option before anything else.
	returnOpt := int64(0)
	if retExpr != nil {
		returnOpt, err = returnOption(evalToInt64(retExpr), "regexp_instr")
		if err != nil {
			return nil, err
		}
	}

	if len(r.Arguments) > 5 && mtExpr == nil {
		return nil, nil
	}

	if hasNull || pat == nil {
		return regexpNullArg(env.collationEnv, input, pat, mtExpr, "regexp_instr")
	}

	collation := colldata.Lookup(typedCol.Collation)

	pos := int64(1)
	occ := int64(1)

	if mtExpr != nil {
		flags, err = regexpFlags(mtExpr, flags, "regexp_instr")
		if err != nil {
			return nil, err
		}
	}

	regexp, err := compileRegex(pat, collation.Charset(), flags)
	if err != nil {
		return nil, err
	}

	inputRunes := charset.Expand(nil, input.ToRawBytes(), collation.Charset())
	if len(inputRunes) == 0 {
		return newEvalInt64(0), nil
	}

	if posExpr != nil {
		pos, err = positionInstr(evalToInt64(posExpr), int64(len(inputRunes)))
		if err != nil {
			return nil, err
		}
	}

	if occExpr != nil {
		occ = occurrence(evalToInt64(occExpr), occ)
	}

	m := icuregex.NewMatcher(regexp)
	m.Reset(inputRunes[pos-1:])

	found := false
	for i := int64(0); i < occ; i++ {
		found, err = m.Find()
		if err != nil {
			return nil, err
		}
		if !found {
			break
		}
	}
	if !found {
		return newEvalInt64(0), nil
	}
	if returnOpt == 0 {
		return newEvalInt64(int64(m.Start()) + pos), nil
	}
	return newEvalInt64(int64(m.End()) + pos), nil
}

func (r *builtinRegexpInstr) compileSlow(c *compiler, input, pat, pos, occ, returnOption, matchType ctype, merged collations.TypedCollation, flags icuregex.RegexpFlag, skips ...*jump) (ctype, error) {
	if !pat.isTextual() || pat.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments)-1, sqltypes.VarChar, merged.Collation)
	}

	c.asm.Fn_REGEXP_INSTR_slow(colldata.Lookup(merged.Collation).Charset(), flags, len(r.Arguments)-1)
	c.asm.jumpDestination(skips...)
	return ctype{Type: sqltypes.Int64, Col: collationNumeric, Flag: input.Flag | pat.Flag | pos.Flag | occ.Flag | returnOption.Flag | matchType.Flag}, nil
}

func (r *builtinRegexpInstr) compile(c *compiler) (ctype, error) {
	input, err := r.Arguments[0].compile(c)
	if err != nil {
		return ctype{}, err
	}

	pat, err := compileRegexpArg(c, r.Arguments, 1, 5)
	if err != nil {
		return ctype{}, err
	}

	var pos ctype
	if len(r.Arguments) > 2 {
		pos, err = r.Arguments[2].compile(c)
		if err != nil {
			return ctype{}, err
		}
		j := c.compileNullCheckOffset(pos, 1)
		_ = c.compileToInt64(pos, 1)
		c.asm.jumpDestination(j)
	}

	var occ ctype
	if len(r.Arguments) > 3 {
		occ, err = r.Arguments[3].compile(c)
		if err != nil {
			return ctype{}, err
		}
		j := c.compileNullCheckOffset(occ, 1)
		_ = c.compileToInt64(occ, 1)
		c.asm.jumpDestination(j)
	}

	var returnOpt ctype
	if len(r.Arguments) > 4 {
		returnOpt, err = r.Arguments[4].compile(c)
		if err != nil {
			return ctype{}, err
		}
		j := c.compileNullCheckOffset(returnOpt, 1)
		_ = c.compileToInt64(returnOpt, 1)
		c.asm.jumpDestination(j)
	}

	var matchType ctype
	if len(r.Arguments) > 5 {
		matchType, err = r.Arguments[5].compile(c)
		if err != nil {
			return ctype{}, err
		}
		if !matchType.isTextual() {
			j := c.compileNullCheckOffset(matchType, 1)
			c.asm.Convert_xb(1, sqltypes.VarBinary, nil)
			c.asm.jumpDestination(j)
		}
	}

	merged, flags, err := compileRegexpCollation(c.env.CollationEnv(), input, pat, "regexp_instr")
	if err != nil {
		return ctype{}, err
	}
	// We optimize for the case where the pattern is a constant. If not,
	// we fall back to the slow path.
	p, err := compileConstantRegex(c, r.Arguments, 1, 5, merged, flags, "regexp_instr")
	skips := []*jump{compileRegexpNullCheck(c, []ctype{input, pat, pos, occ, returnOpt, matchType}[:len(r.Arguments)], p, merged, flags, 5, 4, "regexp_instr")}

	if !input.isTextual() || input.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments), sqltypes.VarChar, merged.Collation)
	}

	if err != nil {
		return r.compileSlow(c, input, pat, pos, occ, returnOpt, matchType, merged, flags, skips...)
	}

	c.asm.Fn_REGEXP_INSTR(icuregex.NewMatcher(p), colldata.Lookup(merged.Collation).Charset(), len(r.Arguments)-1)
	c.asm.jumpDestination(skips...)

	return ctype{Type: sqltypes.Int64, Col: collationNumeric, Flag: input.Flag | pat.Flag | flagIsBoolean}, nil
}

var _ IR = (*builtinRegexpInstr)(nil)

type builtinRegexpSubstr struct {
	CallExpr
}

func (r *builtinRegexpSubstr) eval(env *ExpressionEnv) (eval, error) {
	input, err := r.Arguments[0].eval(env)
	if err != nil {
		return nil, err
	}
	hasNull := input == nil

	pat, err := evalRegexpArg(env, r.Arguments, 1, 4)
	if err != nil {
		return nil, err
	}

	var typedCol collations.TypedCollation
	var flags icuregex.RegexpFlag
	if input != nil && pat != nil {
		input, pat, typedCol, flags, err = evalRegexpCollation(env.collationEnv, input, pat, "regexp_substr")
		if err != nil {
			return nil, err
		}
	}

	var posExpr eval
	// For some reason this gets checked before NULL checks of the other values
	if len(r.Arguments) > 2 {
		posExpr, err = r.Arguments[2].eval(env)
		if err != nil {
			return nil, err
		}
		hasNull = hasNull || posExpr == nil
	}

	var occExpr eval
	if len(r.Arguments) > 3 {
		occExpr, err = r.Arguments[3].eval(env)
		if err != nil {
			return nil, err
		}
		hasNull = hasNull || occExpr == nil
	}

	var mtExpr eval
	if len(r.Arguments) > 4 {
		mtExpr, err = r.Arguments[4].eval(env)
		if err != nil || mtExpr == nil {
			return nil, err
		}
	}

	if hasNull || pat == nil {
		return regexpNullArg(env.collationEnv, input, pat, mtExpr, "regexp_substr")
	}

	collation := colldata.Lookup(typedCol.Collation)
	pos := int64(1)
	occ := int64(1)
	inputRunes := charset.Expand(nil, input.ToRawBytes(), collation.Charset())

	if posExpr != nil {
		pos, err = position(evalToInt64(posExpr), int64(len(inputRunes)), "regexp_substr")
		if err != nil {
			return nil, err
		}
	}

	if occExpr != nil {
		occ = occurrence(evalToInt64(occExpr), occ)
	}

	if mtExpr != nil {
		flags, err = regexpFlags(mtExpr, flags, "regexp_substr")
		if err != nil {
			return nil, err
		}
	}

	regexp, err := compileRegex(pat, collation.Charset(), flags)
	if err != nil {
		return nil, err
	}

	m := icuregex.NewMatcher(regexp)
	m.Reset(inputRunes[pos-1:])

	found := false
	for i := int64(0); i < occ; i++ {
		found, err = m.Find()
		if err != nil {
			return nil, err
		}
		if !found {
			break
		}
	}
	if !found {
		return nil, nil
	}
	out := inputRunes[int64(m.Start())+pos-1 : int64(m.End())+pos-1]
	b := charset.Collapse(nil, out, collation.Charset())
	return newEvalText(b, resultCollation(typedCol)), nil
}

func (r *builtinRegexpSubstr) compileSlow(c *compiler, input, pat, pos, occ, matchType ctype, merged collations.TypedCollation, flags icuregex.RegexpFlag, skips ...*jump) (ctype, error) {
	if !pat.isTextual() || pat.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments)-1, sqltypes.VarChar, merged.Collation)
	}

	c.asm.Fn_REGEXP_SUBSTR_slow(merged, flags, len(r.Arguments)-1)
	c.asm.jumpDestination(skips...)
	return ctype{Type: sqltypes.Int64, Col: collationNumeric, Flag: input.Flag | pat.Flag | pos.Flag | occ.Flag | matchType.Flag}, nil
}

func (r *builtinRegexpSubstr) compile(c *compiler) (ctype, error) {
	input, err := r.Arguments[0].compile(c)
	if err != nil {
		return ctype{}, err
	}

	pat, err := compileRegexpArg(c, r.Arguments, 1, 4)
	if err != nil {
		return ctype{}, err
	}

	var pos ctype
	if len(r.Arguments) > 2 {
		pos, err = r.Arguments[2].compile(c)
		if err != nil {
			return ctype{}, err
		}
		j := c.compileNullCheckOffset(pos, 1)
		_ = c.compileToInt64(pos, 1)
		c.asm.jumpDestination(j)
	}

	var occ ctype
	if len(r.Arguments) > 3 {
		occ, err = r.Arguments[3].compile(c)
		if err != nil {
			return ctype{}, err
		}
		j := c.compileNullCheckOffset(occ, 1)
		_ = c.compileToInt64(occ, 1)
		c.asm.jumpDestination(j)
	}

	var matchType ctype
	if len(r.Arguments) > 4 {
		matchType, err = r.Arguments[4].compile(c)
		if err != nil {
			return ctype{}, err
		}
		if !matchType.isTextual() {
			j := c.compileNullCheckOffset(matchType, 1)
			c.asm.Convert_xb(1, sqltypes.VarBinary, nil)
			c.asm.jumpDestination(j)
		}
	}

	merged, flags, err := compileRegexpCollation(c.env.CollationEnv(), input, pat, "regexp_substr")
	if err != nil {
		return ctype{}, err
	}
	// We optimize for the case where the pattern is a constant. If not,
	// we fall back to the slow path.
	p, err := compileConstantRegex(c, r.Arguments, 1, 4, merged, flags, "regexp_substr")
	skips := []*jump{compileRegexpNullCheck(c, []ctype{input, pat, pos, occ, matchType}[:len(r.Arguments)], p, merged, flags, 4, -1, "regexp_substr")}

	if !input.isTextual() || input.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments), sqltypes.VarChar, merged.Collation)
	}

	if err != nil {
		return r.compileSlow(c, input, pat, pos, occ, matchType, merged, flags, skips...)
	}

	c.asm.Fn_REGEXP_SUBSTR(icuregex.NewMatcher(p), merged, len(r.Arguments)-1)
	c.asm.jumpDestination(skips...)

	return ctype{Type: sqltypes.Int64, Col: collationNumeric, Flag: input.Flag | pat.Flag | pos.Flag | occ.Flag | matchType.Flag}, nil
}

var _ IR = (*builtinRegexpSubstr)(nil)

type builtinRegexpReplace struct {
	CallExpr
}

func regexpReplace(m *icuregex.Matcher, inputRunes, replRunes []rune, pos, occ int64, c colldata.Charset) ([]byte, bool, error) {
	// MySQL replaces nothing in an empty subject, also when the pattern matches it
	if len(inputRunes) == 0 {
		return nil, false, nil
	}

	var err error
	found := false
	if occ > 0 {
		for range occ {
			found, err = m.Find()
			if err != nil {
				return nil, false, err
			}
			if !found {
				break
			}
		}
		if !found {
			return nil, false, nil
		}

		out := append(inputRunes[:int64(m.Start())+pos-1], replRunes...)
		out = append(out, inputRunes[int64(m.End())+pos-1:]...)
		return charset.Collapse(nil, out, c), true, nil
	}

	found, err = m.Find()
	if err != nil {
		return nil, false, err
	}

	if !found {
		return nil, false, nil
	}

	start := int64(m.Start()) + pos - 1
	out := append(inputRunes[:start], replRunes...)
	end := int64(m.End()) + pos - 1
	for {
		found, err = m.Find()
		if err != nil {
			return nil, false, err
		}
		if !found {
			break
		}
		nextStart := int64(m.Start()) + pos - 1
		out = append(out, inputRunes[end:nextStart]...)
		out = append(out, replRunes...)
		end = int64(m.End()) + pos - 1
	}

	out = append(out, inputRunes[end:]...)
	return charset.Collapse(nil, out, c), true, nil
}

func (r *builtinRegexpReplace) eval(env *ExpressionEnv) (eval, error) {
	input, err := r.Arguments[0].eval(env)
	if err != nil {
		return nil, err
	}
	hasNull := input == nil

	pat, err := evalRegexpArg(env, r.Arguments, 1, 5)
	if err != nil {
		return nil, err
	}

	replArg, err := evalRegexpArg(env, r.Arguments, 2, 5)
	if err != nil {
		return nil, err
	}
	hasNull = hasNull || replArg == nil

	var typedCol collations.TypedCollation
	var flags icuregex.RegexpFlag
	if input != nil && pat != nil {
		input, pat, typedCol, flags, err = evalRegexpCollation(env.collationEnv, input, pat, "regexp_replace")
		if err != nil {
			return nil, err
		}
	}

	var posExpr eval
	// For some reason this gets checked before NULL checks of the other values
	if len(r.Arguments) > 3 {
		posExpr, err = r.Arguments[3].eval(env)
		if err != nil {
			return nil, err
		}
		hasNull = hasNull || posExpr == nil
	}

	var occExpr eval
	if len(r.Arguments) > 4 {
		occExpr, err = r.Arguments[4].eval(env)
		if err != nil {
			return nil, err
		}
		hasNull = hasNull || occExpr == nil
	}

	var mtExpr eval
	if len(r.Arguments) > 5 {
		mtExpr, err = r.Arguments[5].eval(env)
		if err != nil || mtExpr == nil {
			return nil, err
		}
	}

	if hasNull || pat == nil {
		return regexpNullArg(env.collationEnv, input, pat, mtExpr, "regexp_replace")
	}

	collation := colldata.Lookup(typedCol.Collation)

	repl, ok := replArg.(*evalBytes)
	if !ok {
		repl, err = evalToVarchar(replArg, typedCol.Collation, true)
		if err != nil {
			return nil, err
		}
	}
	pos := int64(1)
	occ := int64(0)
	inputRunes := charset.Expand(nil, input.ToRawBytes(), collation.Charset())
	replRunes := charset.Expand(nil, repl.ToRawBytes(), colldata.Lookup(repl.col.Collation).Charset())

	if posExpr != nil {
		pos, err = position(evalToInt64(posExpr), int64(len(inputRunes)), "regexp_replace")
		if err != nil {
			return nil, err
		}
	}

	if occExpr != nil {
		occ = occurrence(evalToInt64(occExpr), occ)
	}

	if mtExpr != nil {
		flags, err = regexpFlags(mtExpr, flags, "regexp_replace")
		if err != nil {
			return nil, err
		}
	}

	regexp, err := compileRegex(pat, collation.Charset(), flags)
	if err != nil {
		return nil, err
	}

	m := icuregex.NewMatcher(regexp)
	m.Reset(inputRunes[pos-1:])

	bytes, replaced, err := regexpReplace(m, inputRunes, replRunes, pos, occ, collation.Charset())
	if err != nil {
		return nil, err
	}
	if !replaced {
		return newEvalRaw(sqltypes.Text, input.ToRawBytes(), resultCollation(typedCol)), nil
	}
	return newEvalRaw(sqltypes.Text, bytes, resultCollation(typedCol)), nil
}

func (r *builtinRegexpReplace) compileSlow(c *compiler, input, pat, repl, pos, occ, matchType ctype, merged collations.TypedCollation, flags icuregex.RegexpFlag, skips ...*jump) (ctype, error) {
	if !pat.isTextual() || pat.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments)-1, sqltypes.VarChar, merged.Collation)
	}

	c.asm.Fn_REGEXP_REPLACE_slow(merged, flags, len(r.Arguments)-1)
	c.asm.jumpDestination(skips...)
	return ctype{Type: sqltypes.Int64, Col: collationNumeric, Flag: input.Flag | pat.Flag | repl.Flag | pos.Flag | occ.Flag | matchType.Flag}, nil
}

func (r *builtinRegexpReplace) compile(c *compiler) (ctype, error) {
	input, err := r.Arguments[0].compile(c)
	if err != nil {
		return ctype{}, err
	}

	pat, err := compileRegexpArg(c, r.Arguments, 1, 5)
	if err != nil {
		return ctype{}, err
	}

	repl, err := compileRegexpArg(c, r.Arguments, 2, 5)
	if err != nil {
		return ctype{}, err
	}

	var pos ctype
	if len(r.Arguments) > 3 {
		pos, err = r.Arguments[3].compile(c)
		if err != nil {
			return ctype{}, err
		}
		j := c.compileNullCheckOffset(pos, 1)
		_ = c.compileToInt64(pos, 1)
		c.asm.jumpDestination(j)
	}

	var occ ctype
	if len(r.Arguments) > 4 {
		occ, err = r.Arguments[4].compile(c)
		if err != nil {
			return ctype{}, err
		}
		j := c.compileNullCheckOffset(occ, 1)
		_ = c.compileToInt64(occ, 1)
		c.asm.jumpDestination(j)
	}

	var matchType ctype
	if len(r.Arguments) > 5 {
		matchType, err = r.Arguments[5].compile(c)
		if err != nil {
			return ctype{}, err
		}
		if !matchType.isTextual() {
			j := c.compileNullCheckOffset(matchType, 1)
			c.asm.Convert_xb(1, sqltypes.VarBinary, nil)
			c.asm.jumpDestination(j)
		}
	}

	merged, flags, err := compileRegexpCollation(c.env.CollationEnv(), input, pat, "regexp_replace")
	if err != nil {
		return ctype{}, err
	}
	// We optimize for the case where the pattern is a constant. If not,
	// we fall back to the slow path.
	p, err := compileConstantRegex(c, r.Arguments, 1, 5, merged, flags, "regexp_replace")
	skips := []*jump{compileRegexpNullCheck(c, []ctype{input, pat, repl, pos, occ, matchType}[:len(r.Arguments)], p, merged, flags, 5, -1, "regexp_replace")}

	if !input.isTextual() || input.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments), sqltypes.VarChar, merged.Collation)
	}

	if !repl.isTextual() || repl.Col.Collation != merged.Collation {
		c.asm.Convert_xce(len(r.Arguments)-2, sqltypes.VarChar, merged.Collation)
	}

	if err != nil {
		return r.compileSlow(c, input, pat, repl, pos, occ, matchType, merged, flags, skips...)
	}

	c.asm.Fn_REGEXP_REPLACE(icuregex.NewMatcher(p), merged, len(r.Arguments)-1)
	c.asm.jumpDestination(skips...)

	return ctype{Type: sqltypes.Int64, Col: collationNumeric, Flag: input.Flag | pat.Flag | repl.Flag | pos.Flag | occ.Flag | matchType.Flag}, nil
}

var _ IR = (*builtinRegexpReplace)(nil)
