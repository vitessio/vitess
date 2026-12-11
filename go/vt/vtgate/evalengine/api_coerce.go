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
	"fmt"
	"math"
	"math/bits"
	"strconv"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/decimal"
	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

func CoerceTo(value sqltypes.Value, typ Type, sqlmode SQLMode) (sqltypes.Value, error) {
	cast, err := valueToEvalCast(value, value.Type(), typ.collation, typ.values, sqlmode)
	if err != nil {
		return sqltypes.Value{}, err
	}
	return evalToSQLValueWithType(cast, typ), nil
}

// CastToIntegral converts a number, or text that holds one, to the integral type typ the way MySQL
// does when it stores the value in a column of that type, so 1.5 becomes 2. A value that MySQL
// rejects in strict mode, which vttablet enforces by default, is an error. Any other value, such as
// a BIT, an ENUM or a DATE, and any value for a YEAR, is unsupported, as MySQL converts it by rules
// of its own.
func CastToIntegral(value sqltypes.Value, typ sqltypes.Type) (sqltypes.Value, error) {
	// A decimal keeps integers exact, where a float64 would round them above 2^53.
	var dec decimal.Decimal
	var err error
	switch {
	case typ == sqltypes.Year:
		// MySQL stores '0' as 2000, '0000' as 0 and 70.4 as 1970
		return sqltypes.Value{}, vterrors.VT12001(fmt.Sprintf("converting %s to YEAR", value.Type()))
	case value.IsIntegral(), value.IsDecimal():
		dec, err = decimal.NewFromMySQL(value.Raw())
	case value.IsFloat():
		var f float64
		f, err = value.ToFloat64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return sqltypes.Value{}, outOfRangeError(value, typ)
		}
		// MySQL rounds a double half to even, and a decimal or a string half away from zero
		dec = decimal.NewFromFloat(math.RoundToEven(f))
	case value.IsText(), value.IsBinary():
		dec, err = decimal.NewFromString(value.RawStr())
	default:
		name, _ := integralName(typ)
		return sqltypes.Value{}, vterrors.VT12001(fmt.Sprintf("converting %s to %s", value.Type(), name))
	}
	if err != nil {
		return sqltypes.Value{}, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "Incorrect integer value: '%s'", sanitizeErrorValue(value.Raw()))
	}

	dec = dec.Round(0)
	_, size := integralName(typ)
	if sqltypes.IsUnsigned(typ) {
		u, ok := dec.Uint64()
		if !ok || dec.Sign() < 0 || bits.Len64(u) > size {
			return sqltypes.Value{}, outOfRangeError(value, typ)
		}
		return sqltypes.MakeTrusted(typ, strconv.AppendUint(nil, u, 10)), nil
	}
	i, ok := dec.Int64()
	if !ok || (size < 64 && (i < -1<<(size-1) || i >= 1<<(size-1))) {
		return sqltypes.Value{}, outOfRangeError(value, typ)
	}
	return sqltypes.MakeTrusted(typ, strconv.AppendInt(nil, i, 10)), nil
}

// integralName returns the name and the size in bits of an integral type.
func integralName(typ sqltypes.Type) (string, int) {
	switch typ {
	case sqltypes.Int8, sqltypes.Uint8:
		return "TINYINT", 8
	case sqltypes.Int16, sqltypes.Uint16:
		return "SMALLINT", 16
	case sqltypes.Int24, sqltypes.Uint24:
		return "MEDIUMINT", 24
	case sqltypes.Int32, sqltypes.Uint32:
		return "INT", 32
	}
	return "BIGINT", 64
}

func outOfRangeError(value sqltypes.Value, typ sqltypes.Type) error {
	name, _ := integralName(typ)
	if sqltypes.IsUnsigned(typ) {
		name += " UNSIGNED"
	}
	return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.DataOutOfRange, "%s value is out of range in '%s'", name, sanitizeErrorValue(value.Raw()))
}

// CoerceTypes takes two input types, and decides how they should be coerced before compared
func CoerceTypes(v1, v2 Type, collationEnv *collations.Environment) (out Type, err error) {
	if v1.Equal(&v2) {
		return v1, nil
	}
	if sqltypes.IsNull(v1.Type()) || sqltypes.IsNull(v2.Type()) {
		return NewType(sqltypes.Null, collations.CollationBinaryID), nil
	}

	out = Type{
		init:     true,
		nullable: v1.Nullable() || v2.Nullable(),
	}

	switch {
	case sqltypes.IsTextOrBinary(v1.Type()) && sqltypes.IsTextOrBinary(v2.Type()):
		mergedCollation, _, _, ferr := mergeCollations(typedCoercionCollation(v1.Type(), v1.Collation()), typedCoercionCollation(v2.Type(), v2.Collation()), v1.Type(), v2.Type(), collationEnv)
		if ferr != nil {
			return Type{}, ferr
		}
		out.collation = mergedCollation.Collation
		out.typ = sqltypes.VarChar
		return

	case sqltypes.IsDateOrTime(v1.Type()):
		out.collation = collations.CollationBinaryID
		out.typ = v1.Type()
		return

	case sqltypes.IsDateOrTime(v2.Type()):
		out.collation = collations.CollationBinaryID
		out.typ = v2.Type()
		return

	case sqltypes.IsNumber(v1.Type()) || sqltypes.IsNumber(v2.Type()):
		out.collation = collations.CollationBinaryID
		switch {
		case sqltypes.IsTextOrBinary(v1.Type()) || sqltypes.IsFloat(v1.Type()) || sqltypes.IsDecimal(v1.Type()) ||
			sqltypes.IsTextOrBinary(v2.Type()) || sqltypes.IsFloat(v2.Type()) || sqltypes.IsDecimal(v2.Type()):
			out.typ = sqltypes.Float64
			return
		case sqltypes.IsSigned(v1.Type()):
			switch {
			case sqltypes.IsUnsigned(v2.Type()):
				out.typ = sqltypes.Uint64
				return
			case sqltypes.IsSigned(v2.Type()):
				out.typ = sqltypes.Int64
				return
			default:
				return Type{}, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "cannot coerce SIGNED into %v", v2.Type())
			}
		case sqltypes.IsUnsigned(v1.Type()):
			switch {
			case sqltypes.IsSigned(v2.Type()) || sqltypes.IsUnsigned(v2.Type()):
				out.typ = sqltypes.Uint64
				return
			default:
				return Type{}, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "cannot coerce UNSIGNED into %v", v2.Type())
			}
		}
	}

	return Type{}, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "cannot coerce %v into %v", v1.Type(), v2.Type())
}
