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
	"math"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/mysql/decimal"
	"vitess.io/vitess/go/mysql/fastparse"
	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vthash"
)

// HashCode is a type alias to the code easier to read
type HashCode = uint64

// NullsafeHashcode returns an int64 hashcode that is guaranteed to be the same
// for two values that are considered equal by `NullsafeCompare`.
func NullsafeHashcode(v sqltypes.Value, collation collations.ID, coerceType sqltypes.Type, sqlmode SQLMode, values *EnumSetValues) (HashCode, error) {
	e, err := valueToEvalCast(v, coerceType, collation, values, sqlmode)
	if err != nil {
		return 0, err
	}
	if e == nil {
		return HashCode(math.MaxUint64), nil
	}

	h := vthash.New()
	switch e := e.(type) {
	case *evalBytes:
		if collation == collations.Unknown {
			return 0, UnsupportedCollationHashError
		}
		e.col.Collation = collation
		e.Hash(&h)
	case hashable:
		e.Hash(&h)
	default:
		return 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "cannot hash %s object", coerceType)
	}
	return h.Sum64(), nil
}

const (
	hashPrefixNil              = 0x0000
	hashPrefixFloat            = 0xAAAA
	hashPrefixIntegralNegative = 0xBBB1
	hashPrefixIntegralPositive = 0xBBB0
	hashPrefixBytes            = 0xCCCC
	hashPrefixDate             = 0xCCC0
	hashPrefixDecimal          = 0xDDDD
	hashPrefixRawBytes         = 0xEEEE
)

var ErrHashCoercionIsNotExact = vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "cannot coerce into target type without losing precision")

// NullsafeHashcode128 returns a 128-bit hashcode that is guaranteed to be the same
// for two values that are considered equal by `NullsafeCompare`.
// This can be used to avoid having to do comparison checks after a hash,
// since we consider the 128 bits of entropy enough to guarantee uniqueness.
func NullsafeHashcode128(hash *vthash.Hasher, v sqltypes.Value, collation collations.ID, coerceTo sqltypes.Type, sqlmode SQLMode, values *EnumSetValues) error {
	switch {
	case v.IsNull(), sqltypes.IsNull(coerceTo):
		hash.Write16(hashPrefixNil)
	case sqltypes.IsFloat(coerceTo):
		var f float64
		var err error

		switch {
		case v.IsSigned():
			var ival int64
			ival, err = v.ToInt64()
			f = float64(ival)
		case v.IsUnsigned():
			var uval uint64
			uval, err = v.ToUint64()
			f = float64(uval)
		case v.IsFloat() || v.IsDecimal():
			f, err = v.ToFloat64()
		case v.IsText(), v.IsBinary():
			f, _ = fastparse.ParseFloat64(v.RawStr())
		default:
			return nullsafeHashcode128Default(hash, v, collation, coerceTo, sqlmode, values)
		}
		if err != nil {
			return err
		}
		hash.Write16(hashPrefixFloat)
		hash.Write64(math.Float64bits(f))

	case sqltypes.IsSigned(coerceTo):
		var i int64
		var err error
		var neg bool

		switch {
		case v.IsSigned():
			i, err = v.ToInt64()
			neg = i < 0
		case v.IsUnsigned():
			var uval uint64
			uval, err = v.ToUint64()
			i = int64(uval)
		case v.IsFloat():
			var fval float64
			fval, err = v.ToFloat64()
			if fval != math.Trunc(fval) {
				return ErrHashCoercionIsNotExact
			}
			i = int64(fval)
			neg = i < 0
		case v.IsText(), v.IsBinary():
			i, err = fastparse.ParseInt64(v.RawStr(), 10)
			if err != nil {
				fval, _ := fastparse.ParseFloat64(v.RawStr())
				if fval != math.Trunc(fval) {
					return ErrHashCoercionIsNotExact
				}
				i, err = int64(fval), nil
			}
			neg = i < 0
		default:
			return nullsafeHashcode128Default(hash, v, collation, coerceTo, sqlmode, values)
		}
		if err != nil {
			return err
		}
		if neg {
			hash.Write16(hashPrefixIntegralNegative)
		} else {
			hash.Write16(hashPrefixIntegralPositive)
		}
		hash.Write64(uint64(i))

	case sqltypes.IsUnsigned(coerceTo):
		var u uint64
		var err error
		var neg bool
		switch {
		case v.IsSigned():
			var ival int64
			ival, err = v.ToInt64()
			neg = ival < 0
			u = uint64(ival)
		case v.IsUnsigned():
			u, err = v.ToUint64()
		case v.IsFloat():
			var fval float64
			fval, err = v.ToFloat64()
			if fval != math.Trunc(fval) || fval < 0 {
				return ErrHashCoercionIsNotExact
			}
			neg = fval < 0
			u = uint64(fval)
		case v.IsText(), v.IsBinary():
			u, err = fastparse.ParseUint64(v.RawStr(), 10)
			if err != nil {
				fval, _ := fastparse.ParseFloat64(v.RawStr())
				if fval != math.Trunc(fval) || fval < 0 {
					return ErrHashCoercionIsNotExact
				}
				neg = fval < 0
				u, err = uint64(fval), nil
			}
		default:
			return nullsafeHashcode128Default(hash, v, collation, coerceTo, sqlmode, values)
		}
		if err != nil {
			return err
		}
		if neg {
			hash.Write16(hashPrefixIntegralNegative)
		} else {
			hash.Write16(hashPrefixIntegralPositive)
		}
		hash.Write64(u)

	case sqltypes.IsBinary(coerceTo):
		hash.Write16(hashPrefixBytes)
		colldata.Lookup(collations.CollationBinaryID).Hash(hash, v.Raw(), 0)

	case sqltypes.IsText(coerceTo):
		coll := colldata.Lookup(collation)
		if coll == nil {
			return UnsupportedCollationHashError
		}
		hash.Write16(hashPrefixBytes)
		coll.Hash(hash, v.Raw(), 0)

	case sqltypes.IsDecimal(coerceTo):
		var dec decimal.Decimal
		switch {
		case v.IsIntegral() || v.IsDecimal():
			var err error
			dec, err = decimal.NewFromMySQL(v.Raw())
			if err != nil {
				return err
			}
		case v.IsFloat():
			fval, err := v.ToFloat64()
			if err != nil {
				return err
			}
			dec = decimal.NewFromFloat(fval)
		case v.IsText() || v.IsBinary():
			fval, _ := fastparse.ParseFloat64(v.RawStr())
			dec = decimal.NewFromFloat(fval)
		default:
			return nullsafeHashcode128Default(hash, v, collation, coerceTo, sqlmode, values)
		}
		hash.Write16(hashPrefixDecimal)
		dec.Hash(hash)
	default:
		return nullsafeHashcode128Default(hash, v, collation, coerceTo, sqlmode, values)
	}
	return nil
}

// DistinctHashcode128 is NullsafeHashcode128 for DISTINCT and UNION. It also hashes values of an
// unknown type, as decimals, as dates, in their collation or by their bytes, and BIT, GEOMETRY and
// VECTOR values by their bytes.
func DistinctHashcode128(hash *vthash.Hasher, v sqltypes.Value, collation collations.ID, coerceTo sqltypes.Type, sqlmode SQLMode, values *EnumSetValues) error {
	switch {
	case v.IsNull():
		hash.Write16(hashPrefixNil)
	case coerceTo == sqltypes.Unknown && sqltypes.IsNumber(v.Type()):
		// sqltypes.Unknown would take the float path, which loses precision above 2^53
		return NullsafeHashcode128(hash, v, collation, sqltypes.Decimal, sqlmode, values)
	case coerceTo == sqltypes.Unknown && !sqltypes.IsText(v.Type()):
		// only text needs a collation, or the weight string that the caller has instead. For a MIN or
		// MAX that VTGate computes, which is never text, that one can be of another row.
		if sqltypes.IsDateOrTime(v.Type()) {
			// 10:00:00 and 10:00:00.000 are equal, and so are a DATE and a DATETIME at midnight
			if e, err := valueToEval(v, collationBinary, nil); err == nil {
				e.(*evalTemporal).Hash(hash)
				return nil
			}
		}
		HashRawBytes128(hash, v)
	case coerceTo == sqltypes.Unknown:
		coll := colldata.Lookup(collation)
		if coll == nil {
			return UnsupportedCollationHashError
		}
		hash.Write16(hashPrefixBytes)
		coll.Hash(hash, v.Raw(), 0)
	case coerceTo == sqltypes.Bit, coerceTo == sqltypes.Geometry, coerceTo == sqltypes.Vector:
		hash.Write16(hashPrefixBytes)
		colldata.Lookup(collations.CollationBinaryID).Hash(hash, v.Raw(), 0)
	default:
		return NullsafeHashcode128(hash, v, collation, coerceTo, sqlmode, values)
	}
	return nil
}

// HashRawBytes128 hashes a value by its bytes, with its own prefix so that it never matches
// a weight string.
func HashRawBytes128(hash *vthash.Hasher, v sqltypes.Value) {
	if v.IsNull() {
		hash.Write16(hashPrefixNil)
		return
	}
	hash.Write16(hashPrefixRawBytes)
	colldata.Lookup(collations.CollationBinaryID).Hash(hash, v.Raw(), 0)
}

func nullsafeHashcode128Default(hash *vthash.Hasher, v sqltypes.Value, collation collations.ID, coerceTo sqltypes.Type, sqlmode SQLMode, values *EnumSetValues) error {
	// Slow path to handle all other types. This uses the generic
	// logic for value casting to ensure we match MySQL here.
	e, err := valueToEvalCast(v, coerceTo, collation, values, sqlmode)
	if err != nil {
		return err
	}
	switch e := e.(type) {
	case nil:
		hash.Write16(hashPrefixNil)
		return nil
	case hashable:
		e.Hash(hash)
		return nil
	}
	return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected type %v", coerceTo)
}
