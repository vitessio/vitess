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
	"cmp"
	"math"
	"strings"

	"vitess.io/vitess/go/hack"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/mysql/datetime"
	"vitess.io/vitess/go/mysql/decimal"
	"vitess.io/vitess/go/mysql/json"
	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

func compareNumeric(left, right eval) (int, error) {
	// Equalize the types the same way MySQL does
	// https://dev.mysql.com/doc/refman/8.0/en/type-conversion.html
	switch l := left.(type) {
	case *evalInt64:
		switch right.(type) {
		case *evalUint64:
			if l.i < 0 {
				return -1, nil
			}
			left = newEvalUint64(uint64(l.i))
		case *evalFloat:
			left = newEvalFloat(float64(l.i))
		case *evalDecimal:
			left = newEvalDecimalWithPrec(decimal.NewFromInt(l.i), 0)
		}
	case *evalUint64:
		switch r := right.(type) {
		case *evalInt64:
			if r.i < 0 {
				return 1, nil
			}
			right = newEvalUint64(uint64(r.i))
		case *evalFloat:
			left = newEvalFloat(float64(l.u))
		case *evalDecimal:
			left = newEvalDecimalWithPrec(decimal.NewFromUint(l.u), 0)
		}
	case *evalFloat:
		switch r := right.(type) {
		case *evalInt64:
			right = newEvalFloat(float64(r.i))
		case *evalUint64:
			if l.f < 0 {
				return -1, nil
			}
			right = newEvalFloat(float64(r.u))
		case *evalDecimal:
			f, ok := r.dec.Float64()
			if !ok {
				return 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.DataOutOfRange, "DECIMAL value is out of range")
			}
			right = newEvalFloat(f)
		}
	case *evalDecimal:
		switch r := right.(type) {
		case *evalInt64:
			right = newEvalDecimalWithPrec(decimal.NewFromInt(r.i), 0)
		case *evalUint64:
			right = newEvalDecimalWithPrec(decimal.NewFromUint(r.u), 0)
		case *evalFloat:
			f, ok := l.dec.Float64()
			if !ok {
				return 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.DataOutOfRange, "DECIMAL value is out of range")
			}
			left = newEvalFloat(f)
		}
	}

	// Both values are of the same type.
	switch l := left.(type) {
	case *evalInt64:
		i1, i2 := l.i, right.(*evalInt64).i
		switch {
		case i1 == i2:
			return 0, nil
		case i1 < i2:
			return -1, nil
		}
	case *evalUint64:
		u1, u2 := l.u, right.(*evalUint64).u
		switch {
		case u1 == u2:
			return 0, nil
		case u1 < u2:
			return -1, nil
		}
	case *evalFloat:
		f1, f2 := l.f, right.(*evalFloat).f
		switch {
		case f1 == f2:
			return 0, nil
		case f1 < f2:
			return -1, nil
		}
	case *evalDecimal:
		return l.dec.Cmp(right.(*evalDecimal).dec), nil
	}
	return 1, nil
}

func compareDates(l, r *evalTemporal) int {
	return l.dt.Compare(r.dt)
}

func compareEnums(l, r *evalEnum) int {
	if l.value == -1 || r.value == -1 {
		// If the values are equal normally the strings
		// are equal too. In case we didn't find the proper
		// value in the enum we return the string comparison.
		// This is not always correct, but a best effort and still
		// works for the cases where we only care about
		// equality.
		return strings.Compare(l.string, r.string)
	}
	if l.value == r.value {
		return 0
	}
	if l.value < r.value {
		return -1
	}
	return 1
}

func compareSets(l, r *evalSet) int {
	if l.set == r.set {
		if l.set == 0 && (len(l.string) != 0 || len(r.string) != 0) {
			// In this case we didn't have the proper values passed
			// in when creating the evalSet. We can't compare the set
			// values then, but fall back to string comparison to at
			// least compare something and to handle equality checks.
			return strings.Compare(l.string, r.string)
		}
		return 0
	}
	if l.set < r.set {
		return -1
	}
	return 1
}

func compareDateAndString(l, r eval) int {
	if tt, ok := l.(*evalTemporal); ok {
		return tt.dt.Compare(toDateBestEffort(r))
	}
	if tt, ok := r.(*evalTemporal); ok {
		return toDateBestEffort(l).Compare(tt.dt)
	}
	panic("unreachable")
}

// More on string collations coercibility on MySQL documentation:
//   - https://dev.mysql.com/doc/refman/8.0/en/charset-collation-coercibility.html
func compareStrings(l, r eval, env *collations.Environment) (int, error) {
	l, r, col, err := mergeAndCoerceCollations(l, r, env)
	if err != nil {
		return 0, err
	}
	collation := colldata.Lookup(col.Collation)
	if collation == nil {
		return 0, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "cannot compare strings, collation is unknown or unsupported (collation ID: %d)", col.Collation)
	}
	return collation.Collate(l.ToRawBytes(), r.ToRawBytes(), false), nil
}

// evalJSONToText returns the serialized text form of a JSON value, and any
// other value unchanged.
func evalJSONToText(e eval) eval {
	if j, ok := e.(*evalJSON); ok {
		return newEvalText(j.ToRawBytes(), collationJSON)
	}
	return e
}

// evalJSONScalarText returns a JSON string or boolean as its serialized text,
// and any other value unchanged. The text stays a JSON value, so that the
// comparison still finds a JSON operand in the pair and a CASE around the
// COALESCE does not convert it.
func evalJSONScalarText(e eval) eval {
	if j, ok := e.(*evalJSON); ok && (j.Type() == json.TypeString || j.Type() == json.TypeBoolean) {
		return newEvalRaw(sqltypes.TypeJSON, j.ToRawBytes(), collationJSON)
	}
	return e
}

// evalIsBinaryString reports whether e is a string in the binary collation.
func evalIsBinaryString(e eval) bool {
	b, ok := e.(*evalBytes)
	return ok && b.col.Collation == collations.CollationBinaryID
}

// evalCaseJSONText returns an operand of a simple CASE comparison in which a
// JSON value participates as text. The collation of a string decides that
// comparison only when the operand was written with a COLLATE clause: a
// character set introducer that normalization moved onto a bind variable
// would otherwise count as an explicit collation.
func evalCaseJSONText(e eval, collated bool) eval {
	if b, ok := e.(*evalBytes); ok && b.SQLType() == sqltypes.TypeJSON {
		// The text of a JSON value that a COALESCE handed on.
		return newEvalText(b.bytes, collationJSON)
	}
	if b, ok := e.(*evalBytes); ok && !collated && b.col.Coercibility < collations.CoerceCoercible {
		col := b.col
		col.Coercibility = collations.CoerceCoercible
		return b.withCollation(col)
	}
	return evalJSONToText(e)
}

// evalCompareCaseJSON compares a (base, WHEN) pair of a simple CASE in which
// a JSON value participates. MySQL never uses the JSON comparator here and
// takes the comparison from the base: a temporal base reads the serialized
// text of the JSON value as a value of its own type, a JSON or textual base
// compares as strings on the serialized text forms with a JSON, textual or
// temporal WHEN, and any other pair compares as DOUBLE. bc and wc are the
// classes that the operands declare: a function that returns one of its
// arguments can return a number where it declares a string.
func evalCompareCaseJSON(base, when eval, bc, wc cmpClass, op compareCaseEQ, collationEnv *collations.Environment) (int, error) {
	if evalDoubleOutOfRange(base) || evalDoubleOutOfRange(when) {
		return 0, errDoubleOutOfRange
	}
	switch {
	case bc.dateLike():
		if base.SQLType() == sqltypes.Time {
			// Where a DATETIME is declared, MySQL adds the current date to
			// a TIME, which has none of its own to compare.
			return 1, nil
		}
		return compareDateAndString(base, when), nil
	case bc == classTime:
		t, _, state := datetime.ParseTime(hack.String(when.ToRawBytes()), -1)
		if state != datetime.TimeOK {
			return 1, nil
		}
		return base.(*evalTemporal).dt.Time.Compare(t), nil
	case (bc == classJSON || bc.textual()) && (wc == classJSON || wc.textual() || wc == classTime || wc.dateLike()):
		// The text of a JSON value keeps an escape as it was written until
		// the string is read.
		for _, e := range [...]eval{base, when} {
			if j, ok := e.(*evalJSON); ok {
				j.Resolve()
			}
		}
		if evalIsBinaryString(base) || evalIsBinaryString(when) {
			// A binary string wins over the JSON text, as a binary column
			// does in MySQL: the bytes compare and nothing is converted.
			return bytes.Compare(base.ToRawBytes(), when.ToRawBytes()), nil
		}
		return compareStrings(evalCaseJSONText(base, op.collatedBase), evalCaseJSONText(when, op.collatedWhen), collationEnv)
	}
	return compareNumeric(evalCaseJSONNumber(base), evalCaseJSONNumber(when))
}

// evalCaseJSONNumber returns the DOUBLE of an operand of a simple CASE
// comparison in which a JSON value participates: a BIT column holds the bytes
// of its number.
func evalCaseJSONNumber(e eval) *evalFloat {
	if b, ok := e.(*evalBytes); ok && b.SQLType() == sqltypes.Bit {
		e, _ = b.toNumericHex()
	}
	f, _ := evalToFloat(e)
	return f
}

func compareJSON(l, r eval) (int, error) {
	lj, err := argToJSON(l)
	if err != nil {
		return 0, err
	}

	rj, err := argToJSON(r)
	if err != nil {
		return 0, err
	}

	return compareJSONValue(lj, rj)
}

// compareJSONValue compares two JSON values.
// See https://dev.mysql.com/doc/refman/8.0/en/json.html#json-comparison for all the rules.
func compareJSONValue(lj, rj *json.Value) (int, error) {
	cmp := int(lj.Type()) - int(rj.Type())
	if cmp != 0 {
		return cmp, nil
	}

	switch lj.Type() {
	case json.TypeNull:
		return 0, nil
	case json.TypeNumber:
		if n, ok := compareJSONNumbersNative(lj, rj); ok {
			return n, nil
		}
		ld, ok := lj.NumericValue()
		if !ok {
			return 0, errJSONNumberOutOfRange(lj)
		}
		rd, ok := rj.NumericValue()
		if !ok {
			return 0, errJSONNumberOutOfRange(rj)
		}
		return ld.Cmp(rd), nil
	case json.TypeString:
		// MySQL compares the strings' UTF-8 bytes, which orders them by code
		// point as utf8mb4_bin does and never pads; the escaped JSON text
		// would order "\n" after " " because the backslash sorts above a
		// space. These are the bytes the hash fingerprints too.
		ls, _ := lj.StringBytes()
		rs, _ := rj.StringBytes()
		return bytes.Compare(ls, rs), nil
	case json.TypeBlob, json.TypeBit, json.TypeOpaque:
		return bytes.Compare(lj.ToUnencodedBytes(), rj.ToUnencodedBytes()), nil
	case json.TypeBoolean:
		if lj == rj {
			return 0, nil
		}
		if lj == json.ValueFalse {
			return -1, nil
		}
		return 1, nil
	case json.TypeDate:
		ld, _ := lj.Date()
		rd, _ := rj.Date()
		return ld.Compare(rd), nil
	case json.TypeDateTime:
		ld, _ := lj.DateTime()
		rd, _ := rj.DateTime()
		return ld.Compare(rd), nil
	case json.TypeTime:
		ld, _ := lj.Time()
		rd, _ := rj.Time()
		return ld.Compare(rd), nil
	case json.TypeArray:
		la, _ := lj.Array()
		ra, _ := rj.Array()
		until := min(len(la), len(ra))
		for i := range until {
			cmp, err := compareJSONValue(la[i], ra[i])
			if err != nil {
				return 0, err
			}
			if cmp != 0 {
				return cmp, nil
			}
		}
		return len(la) - len(ra), nil
	case json.TypeObject:
		// These rules are not documented but this is the so far
		// best effort reverse engineered implementation based on
		// what MySQL returns in our tests.
		lo, _ := lj.Object()
		ro, _ := rj.Object()

		if lo.Len() != ro.Len() {
			return lo.Len() - ro.Len(), nil
		}

		rks := ro.Keys()
		lks := lo.Keys()

		for i := range lks {
			if lks[i] < rks[i] {
				return -1, nil
			}
			if lks[i] > rks[i] {
				return 1, nil
			}
		}

		for i := range lks {
			cmp, err := compareJSONValue(lo.Get(lks[i]), ro.Get(rks[i]))
			if err != nil {
				return 0, err
			}
			if cmp != 0 {
				return cmp, nil
			}
		}
		return 0, nil
	}

	return cmp, nil
}

// errJSONNumberOutOfRange reports a number with no finite value to compare
// by, naming the form it is stored in as the conversion to JSON does.
func errJSONNumberOutOfRange(v *json.Value) error {
	if v.NumberType() == json.NumberTypeFloat {
		return errDoubleOutOfRange
	}
	return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.DataOutOfRange, "DECIMAL value is out of range")
}

// compareJSONNumbersNative compares two numbers of the same kind without a
// decimal: two integers of one signedness, or two finite doubles, compare
// exactly as themselves. Any other pairing, and a double with no finite value,
// is left to NumericValue.
func compareJSONNumbersNative(lj, rj *json.Value) (int, bool) {
	lt, rt := lj.NumberType(), rj.NumberType()
	if lt != rt {
		return 0, false
	}
	switch lt {
	case json.NumberTypeSigned:
		l, lok := lj.Int64()
		r, rok := rj.Int64()
		return cmp.Compare(l, r), lok && rok
	case json.NumberTypeUnsigned:
		l, lok := lj.Uint64()
		r, rok := rj.Uint64()
		return cmp.Compare(l, r), lok && rok
	case json.NumberTypeFloat:
		l, lok := lj.Float64()
		r, rok := rj.Float64()
		if !lok || !rok || math.IsNaN(l) || math.IsNaN(r) || math.IsInf(l, 0) || math.IsInf(r, 0) {
			return 0, false
		}
		return cmp.Compare(l, r), true
	}
	return 0, false
}
