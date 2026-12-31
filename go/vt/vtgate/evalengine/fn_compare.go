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
	"bytes"
	"slices"
	"time"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/charset"
	"vitess.io/vitess/go/mysql/collations/colldata"
	datetime2 "vitess.io/vitess/go/mysql/datetime"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

type (
	builtinCoalesce struct {
		CallExpr
	}

	multiComparisonFunc func(env *ExpressionEnv, args []eval, cmp, prec int) (eval, error)

	builtinMultiComparison struct {
		CallExpr
		cmp  int
		prec int
	}
)

var (
	_ IR = (*builtinBitCount)(nil)
	_ IR = (*builtinMultiComparison)(nil)
)

func (b *builtinCoalesce) eval(env *ExpressionEnv) (eval, error) {
	args, err := b.args(env)
	if err != nil {
		return nil, err
	}
	for _, arg := range args {
		if arg != nil {
			return arg, nil
		}
	}
	return nil, nil
}

func (b *builtinCoalesce) compile(c *compiler) (ctype, error) {
	return b.compileCoalesce(c, true)
}

func (b *builtinCoalesce) compileCoalesce(c *compiler, read bool) (ctype, error) {
	var (
		ta typeAggregation
		ca collationAggregation
	)

	f := flagNullable
	kinds := make([]evalKind, 0, len(b.Arguments))
	for _, arg := range b.Arguments {
		var tt ctype
		var err error
		if read {
			tt, err = arg.compile(c)
		} else {
			tt, err = c.compileUnread(arg)
		}
		if err != nil {
			return ctype{}, err
		}
		if !tt.nullable() {
			f = 0
		}
		kinds = append(kinds, kindOf(tt.Type))
		ta.add(tt.Type, tt.Flag, tt.Size, tt.Scale)
		if err := ca.add(tt.Col, c.env.CollationEnv()); err != nil {
			return ctype{}, err
		}
	}

	ct := ctype{Type: ta.result(), Flag: f, Col: ca.result()}
	args := len(b.Arguments)
	c.asm.adjustStack(-(args - 1))
	if read {
		if ct.Type == sqltypes.VarChar && ta.char+ta.binary+ta.json == 0 && c.collation != collations.Unknown {
			// Numbers and dates have no character set: the string that they
			// combine to has the one of the connection.
			ct.Col = typedCoercionCollation(sqltypes.VarChar, c.collation)
		}
		kind := kindOf(ct.Type)
		convert := make([]bool, args)
		for i, k := range kinds {
			convert[i] = k != kind
		}
		if slices.Contains(convert, true) {
			// The instruction that reads the result is compiled for its type,
			// which a selected argument of another kind has to be converted to.
			tt := ct.Type
			if tt == sqltypes.Blob {
				// evalCoerce has no conversion to a BLOB.
				tt = sqltypes.VarChar
			}
			c.asm.emit(func(env *ExpressionEnv) int {
				for i, sp := 0, env.vm.sp-args; i < args; i++ {
					if arg := env.vm.stack[sp+i]; arg != nil {
						// Bytes stay as they are, whatever the argument declares: a string keeps its own
						// type and collation, and a VECTOR does not count for the type of the result.
						if _, raw := arg.(*evalBytes); convert[i] && !raw {
							// Nothing is converted to a temporal type, so no conversion
							// here takes a size or the time.
							arg, env.vm.err = evalCoerce(arg, tt, 0, 0, ct.Col.Collation, time.Time{}, false)
						}
						env.vm.stack[sp] = arg
						break
					}
				}
				env.vm.sp -= args - 1
				return 1
			}, "COALESCE (SP-%d) ... (SP-1), %s", args, tt)
			return ct, nil
		}
	}
	c.asm.emit(func(env *ExpressionEnv) int {
		for sp := env.vm.sp - args; sp < env.vm.sp; sp++ {
			if env.vm.stack[sp] != nil {
				env.vm.stack[env.vm.sp-args] = env.vm.stack[sp]
				break
			}
		}
		env.vm.sp -= args - 1
		return 1
	}, "COALESCE (SP-%d) ... (SP-1)", args)

	return ct, nil
}

// evalKind is the kind of value that the compiled program holds for a type:
// an instruction compiled for one kind cannot read another.
type evalKind int8

const (
	kindBytes evalKind = iota
	kindInt64
	kindUint64
	kindFloat
	kindDecimal
	kindTemporal
	kindJSON
	kindEnum
	kindSet
)

func kindOf(tt sqltypes.Type) evalKind {
	switch {
	case sqltypes.IsSigned(tt):
		return kindInt64
	case sqltypes.IsUnsigned(tt):
		return kindUint64
	case sqltypes.IsFloat(tt):
		return kindFloat
	case sqltypes.IsDecimal(tt):
		return kindDecimal
	case sqltypes.IsDateOrTime(tt):
		return kindTemporal
	case tt == sqltypes.TypeJSON:
		return kindJSON
	case tt == sqltypes.Enum:
		return kindEnum
	case tt == sqltypes.Set:
		return kindSet
	default:
		return kindBytes
	}
}

func (call *builtinMultiComparison) getMultiComparisonFunc(args []eval) multiComparisonFunc {
	var (
		integersI int
		integersU int
		floats    int
		decimals  int
		text      int
		binary    int
		temporal  int
		datetime  int
		timestamp int
		date      int
		time      int
		json      int
	)

	/*
		If any argument is NULL, the result is NULL. No comparison is needed.
		If all arguments are integer-valued, they are compared as integers.
		If at least one argument is double precision, they are compared as double-precision values. Otherwise, if at least one argument is a DECIMAL value, they are compared as DECIMAL values.
		If the arguments comprise a mix of numbers and strings, they are compared as strings.
		If any argument is a nonbinary (character) string, the arguments are compared as nonbinary strings.
		In all other cases, the arguments are compared as binary strings.
	*/

	for _, arg := range args {
		if arg == nil {
			return func(_ *ExpressionEnv, _ []eval, _, _ int) (eval, error) {
				return nil, nil
			}
		}

		switch arg := arg.(type) {
		case *evalInt64:
			integersI++
		case *evalUint64:
			integersU++
		case *evalFloat:
			floats++
			call.prec = datetime2.DefaultPrecision
		case *evalDecimal:
			decimals++
			call.prec = max(call.prec, int(arg.length))
		case *evalBytes:
			switch arg.SQLType() {
			case sqltypes.Text, sqltypes.VarChar:
				text++
				call.prec = max(call.prec, datetime2.DefaultPrecision)
			case sqltypes.Blob, sqltypes.Binary, sqltypes.VarBinary:
				binary++
				if !arg.isHexOrBitLiteral() {
					call.prec = max(call.prec, datetime2.DefaultPrecision)
				}
			case sqltypes.Geometry:
				return func(_ *ExpressionEnv, _ []eval, _, _ int) (eval, error) {
					return nil, vterrors.Errorf(vtrpc.Code_INTERNAL, "unsupported argument of geometry type for GREATEST/LEAST")
				}
			}
		case *evalSet:
			text++
		case *evalEnum:
			text++
		case *evalTemporal:
			temporal++
			call.prec = max(call.prec, int(arg.prec))
			switch arg.SQLType() {
			case sqltypes.Datetime:
				datetime++
			case sqltypes.Timestamp:
				timestamp++
			case sqltypes.Date:
				date++
			case sqltypes.Time:
				time++
			}
		case *evalJSON:
			json++
		}
	}

	if temporal == len(args) {
		switch {
		case datetime > 0:
			return compareAllTemporal(func(env *ExpressionEnv, arg eval, prec int) *evalTemporal {
				return evalToDateTime(arg, prec, env.now, env.sqlmode.AllowZeroDate())
			})
		case timestamp > 0:
			return compareAllTemporal(func(env *ExpressionEnv, arg eval, prec int) *evalTemporal {
				return evalToTimestamp(arg, prec, env.now, env.sqlmode.AllowZeroDate())
			})
		case date > 0 && time > 0:
			// When all types are temporal, we convert the case
			// of having a date and time all to datetime.
			// This is contrary to the case where we have a non-temporal
			// type in the list, since MySQL doesn't do that.
			return compareAllTemporal(func(env *ExpressionEnv, arg eval, prec int) *evalTemporal {
				return evalToDateTime(arg, prec, env.now, env.sqlmode.AllowZeroDate())
			})
		case date > 0:
			return compareAllTemporal(func(env *ExpressionEnv, arg eval, _ int) *evalTemporal {
				return evalToDate(arg, env.now, env.sqlmode.AllowZeroDate())
			})
		case time > 0:
			return compareAllTemporal(func(_ *ExpressionEnv, arg eval, prec int) *evalTemporal {
				return evalToTime(arg, prec)
			})
		}
	}

	switch {
	case datetime > 0:
		return compareAllTemporalAsString(func(env *ExpressionEnv, arg eval, prec int) *evalTemporal {
			return evalToDateTime(arg, prec, env.now, env.sqlmode.AllowZeroDate())
		})
	case timestamp > 0:
		return compareAllTemporalAsString(func(env *ExpressionEnv, arg eval, prec int) *evalTemporal {
			return evalToTimestamp(arg, prec, env.now, env.sqlmode.AllowZeroDate())
		})
	case date > 0:
		return compareAllTemporalAsString(func(env *ExpressionEnv, arg eval, _ int) *evalTemporal {
			return evalToDate(arg, env.now, env.sqlmode.AllowZeroDate())
		})
	case time > 0:
		// So for time, there's actually no conversion and
		// internal comparisons as time. So we don't pass it
		// a conversion function.
		return compareAllTemporalAsString(nil)
	}

	if integersI+integersU == len(args) {
		if integersI == len(args) {
			return compareAllInteger_i
		}
		if integersU == len(args) {
			return compareAllInteger_u
		}
		return compareAllDecimal
	}
	if binary > 0 || text > 0 {
		if text > 0 {
			return compareAllText
		}
		if binary > 0 {
			return compareAllBinary
		}
	} else {
		if floats > 0 {
			return compareAllFloat
		}
		if decimals > 0 {
			return compareAllDecimal
		}
		if json > 0 {
			return compareAllText
		}
	}
	panic("unexpected argument type")
}

func compareAllTemporal(f func(env *ExpressionEnv, arg eval, prec int) *evalTemporal) multiComparisonFunc {
	return func(env *ExpressionEnv, args []eval, cmp, prec int) (eval, error) {
		var x *evalTemporal
		for _, arg := range args {
			conv := f(env, arg, prec)
			if x == nil {
				x = conv
				continue
			}
			if (cmp < 0) == (conv.compare(x) < 0) {
				x = conv
			}
		}
		return x, nil
	}
}

func compareAllTemporalAsString(f func(env *ExpressionEnv, arg eval, prec int) *evalTemporal) multiComparisonFunc {
	return func(env *ExpressionEnv, args []eval, cmp, prec int) (eval, error) {
		validArgs := make([]*evalTemporal, 0, len(args))
		var ca collationAggregation
		for _, arg := range args {
			if err := ca.add(evalCollation(arg), env.collationEnv); err != nil {
				return nil, err
			}
			if f != nil {
				conv := f(env, arg, prec)
				validArgs = append(validArgs, conv)
			}
		}
		tc := ca.result()
		if tc.Coercibility == collations.CoerceNumeric {
			tc = typedCoercionCollation(sqltypes.VarChar, env.collationEnv.DefaultConnectionCharset())
		}
		if f != nil {
			idx := compareTemporalInternal(validArgs, cmp)
			if idx >= 0 {
				arg := args[idx]
				if _, ok := arg.(*evalTemporal); ok {
					arg = validArgs[idx]
				}
				return evalToVarchar(arg, tc.Collation, false)
			}
		}
		txt, err := compareAllText(env, args, cmp, prec)
		if err != nil {
			return nil, err
		}
		return evalToVarchar(txt, tc.Collation, false)
	}
}

func compareTemporalInternal(args []*evalTemporal, cmp int) int {
	if cmp < 0 {
		// If we have any failed conversions and want to have the smallest value,
		// we can't find that so we return -1 to indicate that.
		// This will result in a fallback to do a string comparison.
		for _, arg := range args {
			if arg == nil {
				return -1
			}
		}
	}

	x := 0
	for i, arg := range args[1:] {
		if arg == nil {
			continue
		}
		if (cmp < 0) == (compareTemporal(args, i+1, x) < 0) {
			x = i + 1
		}
	}
	return x
}

func compareTemporal(args []*evalTemporal, idx1, idx2 int) int {
	if idx1 < 0 {
		return 1
	}
	if idx2 < 0 {
		return -1
	}
	return args[idx1].compare(args[idx2])
}

func compareAllInteger_u(_ *ExpressionEnv, args []eval, cmp, _ int) (eval, error) {
	x := args[0].(*evalUint64)
	for _, arg := range args[1:] {
		y := arg.(*evalUint64)
		if (cmp < 0) == (y.u < x.u) {
			x = y
		}
	}
	return x, nil
}

func compareAllInteger_i(_ *ExpressionEnv, args []eval, cmp, _ int) (eval, error) {
	x := args[0].(*evalInt64)
	for _, arg := range args[1:] {
		y := arg.(*evalInt64)
		if (cmp < 0) == (y.i < x.i) {
			x = y
		}
	}
	return x, nil
}

func compareAllFloat(_ *ExpressionEnv, args []eval, cmp, _ int) (eval, error) {
	candidateF, ok := evalToFloat(args[0])
	if !ok {
		return nil, errDecimalOutOfRange
	}

	for _, arg := range args[1:] {
		thisF, ok := evalToFloat(arg)
		if !ok {
			return nil, errDecimalOutOfRange
		}
		if (cmp < 0) == (thisF.f < candidateF.f) {
			candidateF = thisF
		}
	}
	return candidateF, nil
}

func evalDecimalPrecision(e eval) int32 {
	if d, ok := e.(*evalDecimal); ok {
		return d.length
	}
	return 0
}

func compareAllDecimal(_ *ExpressionEnv, args []eval, cmp, _ int) (eval, error) {
	decExtreme := evalToDecimal(args[0], 0, 0).dec
	precExtreme := evalDecimalPrecision(args[0])

	for _, arg := range args[1:] {
		d := evalToDecimal(arg, 0, 0).dec
		if (cmp < 0) == (d.Cmp(decExtreme) < 0) {
			decExtreme = d
		}
		p := evalDecimalPrecision(arg)
		if p > precExtreme {
			precExtreme = p
		}
	}
	return newEvalDecimalWithPrec(decExtreme, precExtreme), nil
}

func compareAllText(env *ExpressionEnv, args []eval, cmp, _ int) (eval, error) {
	charsets := make([]charset.Charset, 0, len(args))
	var ca collationAggregation
	for _, arg := range args {
		col := evalCollation(arg)
		if err := ca.add(col, env.collationEnv); err != nil {
			return nil, err
		}
		charsets = append(charsets, colldata.Lookup(col.Collation).Charset())
	}

	tc := ca.result()
	col := colldata.Lookup(tc.Collation)
	cs := col.Charset()

	b1, err := charset.Convert(nil, cs, args[0].ToRawBytes(), charsets[0])
	if err != nil {
		return nil, err
	}

	for i, arg := range args[1:] {
		b2, err := charset.Convert(nil, cs, arg.ToRawBytes(), charsets[i+1])
		if err != nil {
			return nil, err
		}
		if (cmp < 0) == (col.Collate(b2, b1, false) < 0) {
			b1 = b2
		}
	}

	return newEvalText(b1, tc), nil
}

func compareAllBinary(_ *ExpressionEnv, args []eval, cmp, _ int) (eval, error) {
	candidateB := args[0].ToRawBytes()

	for _, arg := range args[1:] {
		thisB := arg.ToRawBytes()
		if (cmp < 0) == (bytes.Compare(thisB, candidateB) < 0) {
			candidateB = thisB
		}
	}

	return newEvalBinary(candidateB), nil
}

func (call *builtinMultiComparison) eval(env *ExpressionEnv) (eval, error) {
	args, err := call.args(env)
	if err != nil {
		return nil, err
	}
	return call.getMultiComparisonFunc(args)(env, args, call.cmp, call.prec)
}

func (call *builtinMultiComparison) compile_c(c *compiler, args []ctype, jumps []*jump) (ctype, error) {
	var ca collationAggregation
	var f typeFlag
	for _, arg := range args {
		f |= nullableFlags(arg.Flag)
		if err := ca.add(arg.Col, c.env.CollationEnv()); err != nil {
			return ctype{}, err
		}
	}

	tc := ca.result()
	c.asm.Fn_MULTICMP_c(len(args), call.cmp < 0, tc)
	c.asm.jumpDestination(jumps...)
	return ctype{Type: sqltypes.VarChar, Flag: f, Col: tc}, nil
}

func (call *builtinMultiComparison) compile_d(c *compiler, args []ctype, jumps []*jump) (ctype, error) {
	var f typeFlag
	var size int32
	var scale int32
	for i, tt := range args {
		f |= nullableFlags(tt.Flag)
		size = max(size, tt.Size)
		scale = max(scale, tt.Scale)
		c.compileToDecimal(tt, len(args)-i)
	}
	c.asm.Fn_MULTICMP_d(len(args), call.cmp < 0)
	c.asm.jumpDestination(jumps...)
	return ctype{Type: sqltypes.Decimal, Flag: f, Col: collationNumeric, Size: size, Scale: scale}, nil
}

func (call *builtinMultiComparison) compile(c *compiler) (ctype, error) {
	var (
		signed    int
		unsigned  int
		floats    int
		decimals  int
		temporal  int
		date      int
		datetime  int
		timestamp int
		time      int
		text      int
		binary    int
		json      int
		args      []ctype
		nullable  bool
		prec      int
	)

	/*
		If any argument is NULL, the result is NULL. No comparison is needed.
		If all arguments are integer-valued, they are compared as integers.
		If at least one argument is double precision, they are compared as double-precision values. Otherwise, if at least one argument is a DECIMAL value, they are compared as DECIMAL values.
		If the arguments comprise a mix of numbers and strings, they are compared as strings.
		If any argument is a nonbinary (character) string, the arguments are compared as nonbinary strings.
		In all other cases, the arguments are compared as binary strings.
	*/

	jumps := make([]*jump, 0, len(call.Arguments))
	for i, expr := range call.Arguments {
		tt, err := expr.compile(c)
		if err != nil {
			return ctype{}, err
		}

		if tt.nullable() {
			jumps = append(jumps, c.compileNullCheckArg(tt, i))
		}

		args = append(args, tt)

		nullable = nullable || tt.nullable()
		switch tt.Type {
		case sqltypes.Int64:
			signed++
		case sqltypes.Uint64:
			unsigned++
		case sqltypes.Float64:
			floats++
			prec = max(prec, datetime2.DefaultPrecision)
		case sqltypes.Decimal:
			decimals++
			prec = max(prec, int(tt.Scale))
		case sqltypes.Text, sqltypes.VarChar:
			text++
			prec = max(prec, datetime2.DefaultPrecision)
		case sqltypes.Blob, sqltypes.Binary, sqltypes.VarBinary:
			binary++
			if !tt.isHexOrBitLiteral() {
				prec = max(prec, datetime2.DefaultPrecision)
			}
		case sqltypes.Date:
			temporal++
			date++
			prec = max(prec, int(tt.Size))
		case sqltypes.Datetime:
			temporal++
			datetime++
			prec = max(prec, int(tt.Size))
		case sqltypes.Timestamp:
			temporal++
			timestamp++
			prec = max(prec, int(tt.Size))
		case sqltypes.Time:
			temporal++
			time++
			prec = max(prec, int(tt.Size))
		case sqltypes.Set, sqltypes.Enum:
			text++
		case sqltypes.TypeJSON:
			json++
		case sqltypes.Geometry:
			return ctype{}, vterrors.Errorf(vtrpc.Code_INTERNAL, "unsupported argument of geometry type for GREATEST/LEAST")
		case sqltypes.Null:
			nullable = true
		default:
			panic("unexpected argument type")
		}
	}

	var f typeFlag
	if nullable {
		f |= flagNullable
	}
	if temporal == len(args) {
		var typ sqltypes.Type
		switch {
		case datetime > 0:
			typ = sqltypes.Datetime
		case timestamp > 0:
			typ = sqltypes.Timestamp
		case date > 0 && time > 0:
			// When all types are temporal, we convert the case
			// of having a date and time all to datetime.
			// This is contrary to the case where we have a non-temporal
			// type in the list, since MySQL doesn't do that.
			typ = sqltypes.Datetime
		case date > 0:
			typ = sqltypes.Date
		case time > 0:
			typ = sqltypes.Time
		}
		for i, tt := range args {
			if tt.Type != typ || int(tt.Size) != prec {
				c.compileToTemporal(tt, typ, len(args)-i, prec)
			}
		}
		c.asm.Fn_MULTICMP_temporal(len(args), call.cmp < 0)
		c.asm.jumpDestination(jumps...)
		return ctype{Type: typ, Flag: f, Col: collationBinary}, nil
	} else if temporal > 0 {
		var ca collationAggregation
		for _, arg := range args {
			if err := ca.add(arg.Col, c.env.CollationEnv()); err != nil {
				return ctype{}, err
			}
		}

		tc := ca.result()
		if tc.Coercibility == collations.CoerceNumeric {
			tc = typedCoercionCollation(sqltypes.VarChar, c.collation)
		}
		switch {
		case datetime > 0:
			c.asm.Fn_MULTICMP_temporal_fallback(compareAllTemporalAsString(func(env *ExpressionEnv, arg eval, prec int) *evalTemporal {
				return evalToDateTime(arg, prec, env.now, env.sqlmode.AllowZeroDate())
			}), len(args), call.cmp, prec)
		case timestamp > 0:
			c.asm.Fn_MULTICMP_temporal_fallback(compareAllTemporalAsString(func(env *ExpressionEnv, arg eval, prec int) *evalTemporal {
				return evalToTimestamp(arg, prec, env.now, env.sqlmode.AllowZeroDate())
			}), len(args), call.cmp, prec)
		case date > 0:
			c.asm.Fn_MULTICMP_temporal_fallback(compareAllTemporalAsString(func(env *ExpressionEnv, arg eval, prec int) *evalTemporal {
				return evalToDate(arg, env.now, env.sqlmode.AllowZeroDate())
			}), len(args), call.cmp, prec)
		case time > 0:
			c.asm.Fn_MULTICMP_temporal_fallback(compareAllTemporalAsString(nil), len(args), call.cmp, prec)
		}
		c.asm.jumpDestination(jumps...)
		return ctype{Type: sqltypes.VarChar, Flag: f, Col: tc}, nil
	}
	if signed+unsigned == len(args) {
		if signed == len(args) {
			c.asm.Fn_MULTICMP_i(len(args), call.cmp < 0)
			c.asm.jumpDestination(jumps...)
			return ctype{Type: sqltypes.Int64, Flag: f, Col: collationNumeric}, nil
		}
		if unsigned == len(args) {
			c.asm.Fn_MULTICMP_u(len(args), call.cmp < 0)
			c.asm.jumpDestination(jumps...)
			return ctype{Type: sqltypes.Uint64, Flag: f, Col: collationNumeric}, nil
		}
		return call.compile_d(c, args, jumps)
	}
	if binary > 0 || text > 0 {
		if text > 0 {
			return call.compile_c(c, args, jumps)
		}
		c.asm.Fn_MULTICMP_b(len(args), call.cmp < 0)
		c.asm.jumpDestination(jumps...)
		return ctype{Type: sqltypes.VarBinary, Flag: f, Col: collationBinary}, nil
	} else {
		if floats > 0 {
			for i, tt := range args {
				c.compileToFloat(tt, len(args)-i)
			}
			c.asm.Fn_MULTICMP_f(len(args), call.cmp < 0)
			c.asm.jumpDestination(jumps...)
			return ctype{Type: sqltypes.Float64, Flag: f, Col: collationNumeric}, nil
		}
		if decimals > 0 {
			return call.compile_d(c, args, jumps)
		}
		if json > 0 {
			c.asm.Fn_MULTICMP_c(len(args), call.cmp < 0, collationJSON)
			c.asm.jumpDestination(jumps...)
			return ctype{Type: sqltypes.Text, Flag: f, Col: collationJSON}, nil
		}

		// The next case only gets hit if we already know at least one of the inputs
		// is a static NULL typed value. That means we already have removed all items
		// from the stack at this point and the top is a NULL to return.
		if nullable {
			c.asm.adjustStack(-len(args) + 1)
			c.asm.jumpDestination(jumps...)
			return ctype{Type: sqltypes.Null, Flag: f, Col: collationBinary}, nil
		}
	}
	return ctype{}, vterrors.Errorf(vtrpc.Code_INTERNAL, "unexpected argument for GREATEST/LEAST")
}
