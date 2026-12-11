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

package rowhash

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

var utf8mb4CI = collations.MySQL8().DefaultConnectionCharset()

func mustHasher(t *testing.T, mode Mode, cols ...Column) *Hasher {
	t.Helper()
	h, err := New(cols, mode)
	require.NoError(t, err)
	return h
}

func mustHash(t *testing.T, h *Hasher, row ...sqltypes.Value) Sum {
	t.Helper()
	s, err := h.Hash(row)
	require.NoError(t, err)
	return s
}

func TestSumArithmetic(t *testing.T) {
	maxLo := Sum{Hi: 0, Lo: math.MaxUint64}
	one := Sum{Lo: 1}
	assert.Equal(t, Sum{Hi: 1, Lo: 0}, maxLo.Add(one), "carry into Hi")
	assert.Equal(t, maxLo, Sum{Hi: 1}.Sub(one), "borrow from Hi")
	allOnes := Sum{Hi: math.MaxUint64, Lo: math.MaxUint64}
	assert.True(t, allOnes.Add(one).IsZero(), "wraps modulo 2^128")
	assert.Equal(t, allOnes, Sum{}.Sub(one))

	a := Sum{Hi: 0x0123456789abcdef, Lo: 0xfedcba9876543210}
	b := Sum{Hi: 0xdeadbeefdeadbeef, Lo: 0xfeedfacecafebeef}
	assert.Equal(t, a, a.Add(b).Sub(b))
	assert.Equal(t, a.Add(b), b.Add(a))
	assert.Equal(t, "0123456789abcdeffedcba9876543210", a.String())
}

// TestFloatRenderings checks that each way MySQL and Vitess print a float hashes
// alike: the SELECT form, the row image form, and for FLOAT the SELECT of
// CAST(c AS DOUBLE) that SelectExprs reads it through.
func TestFloatRenderings(t *testing.T) {
	f32 := mustHasher(t, ModeExact, Column{Name: "f", Type: sqltypes.Float32})
	f64 := mustHasher(t, ModeExact, Column{Name: "d", Type: sqltypes.Float64})
	cases := []struct {
		h     *Hasher
		forms []string
	}{
		{f32, []string{"1.5", "1.5E+00"}},
		{f32, []string{"0.10000000149011612", "1E-01"}},
		{f32, []string{"3.4028234663852886e38", "3.4028235E+38"}},
		{f32, []string{"16777216", "1.6777216E+07"}},
		{f32, []string{"1.401298464324817e-45", "1E-45"}},
		{f32, []string{"123456.7890625", "1.2345679E+05"}},
		{f64, []string{"0.1", "1E-01"}},
		{f64, []string{"1.7976931348623157e308", "1.7976931348623157E+308"}},
		{f64, []string{"5e-324", "5E-324"}},
		{f64, []string{"0.00000000025", "2.5E-10"}},
	}
	for _, tc := range cases {
		typ := tc.h.Columns()[0].Type
		want := mustHash(t, tc.h, sqltypes.MakeTrusted(typ, []byte(tc.forms[0])))
		for _, form := range tc.forms[1:] {
			got := mustHash(t, tc.h, sqltypes.MakeTrusted(typ, []byte(form)))
			assert.Equalf(t, want, got, "%v %q vs %q", typ, tc.forms[0], form)
		}
	}
	// The lossy SELECT text of a FLOAT is a different value, which is why
	// SelectExprs reads FLOAT as DOUBLE.
	assert.NotEqual(t,
		mustHash(t, f32, sqltypes.MakeTrusted(sqltypes.Float32, []byte("3.40282e38"))),
		mustHash(t, f32, sqltypes.MakeTrusted(sqltypes.Float32, []byte("3.4028235E+38"))))
}

func TestModes(t *testing.T) {
	col := Column{Name: "c", Type: sqltypes.VarChar, Collation: utf8mb4CI}
	exact := mustHasher(t, ModeExact, col)
	collated := mustHasher(t, ModeCollated, col)
	a := sqltypes.NewVarChar("a")
	upperA := sqltypes.NewVarChar("A")

	assert.NotEqual(t, mustHash(t, exact, a), mustHash(t, exact, upperA), "exact mode tells case apart")
	assert.Equal(t, mustHash(t, collated, a), mustHash(t, collated, upperA), "a case-insensitive collation doesn't")

	f := Column{Name: "f", Type: sqltypes.Float64}
	zero := sqltypes.MakeTrusted(sqltypes.Float64, []byte("0"))
	negZero := sqltypes.MakeTrusted(sqltypes.Float64, []byte("-0"))
	assert.NotEqual(t, mustHash(t, mustHasher(t, ModeExact, f), zero), mustHash(t, mustHasher(t, ModeExact, f), negZero))
	assert.Equal(t, mustHash(t, mustHasher(t, ModeCollated, f), zero), mustHash(t, mustHasher(t, ModeCollated, f), negZero))
}

func TestColumnsAreFramed(t *testing.T) {
	h := mustHasher(t, ModeExact,
		Column{Name: "a", Type: sqltypes.VarBinary},
		Column{Name: "b", Type: sqltypes.VarBinary})
	assert.NotEqual(t,
		mustHash(t, h, sqltypes.NewVarBinary("ab"), sqltypes.NewVarBinary("c")),
		mustHash(t, h, sqltypes.NewVarBinary("a"), sqltypes.NewVarBinary("bc")))
	assert.NotEqual(t,
		mustHash(t, h, sqltypes.NULL, sqltypes.NewVarBinary("x")),
		mustHash(t, h, sqltypes.NewVarBinary("x"), sqltypes.NULL), "column order matters")
	assert.NotEqual(t,
		mustHash(t, h, sqltypes.NULL, sqltypes.NULL),
		mustHash(t, h, sqltypes.NewVarBinary(""), sqltypes.NewVarBinary("")), "NULL is not the empty string")
}

func TestValueTypeTagIgnored(t *testing.T) {
	// A value is hashed by its column's type, whatever its own tag says.
	h := mustHasher(t, ModeExact, Column{Name: "i", Type: sqltypes.Int32})
	assert.Equal(t,
		mustHash(t, h, sqltypes.NewInt32(42)),
		mustHash(t, h, sqltypes.MakeTrusted(sqltypes.VarBinary, []byte("42"))))

	j := mustHasher(t, ModeExact, Column{Name: "j", Type: sqltypes.TypeJSON})
	assert.Equal(t,
		mustHash(t, j, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1, "b": [1.0, "x"]}`))),
		mustHash(t, j, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"b":[1,"x"],"a":1}`))),
		"JSON hashes by value")
}

func TestZeroDateIsNotNull(t *testing.T) {
	h := mustHasher(t, ModeExact, Column{Name: "d", Type: sqltypes.Datetime})
	assert.NotEqual(t,
		mustHash(t, h, sqltypes.MakeTrusted(sqltypes.Datetime, []byte("0000-00-00 00:00:00"))),
		mustHash(t, h, sqltypes.NULL))
}

func TestRefusals(t *testing.T) {
	for _, typ := range []querypb.Type{sqltypes.Geometry, sqltypes.Vector, sqltypes.Expression, sqltypes.Tuple} {
		_, err := New([]Column{{Name: "x", Type: typ}}, ModeExact)
		require.Errorf(t, err, "%v must be refused", typ)
		assert.False(t, Supported(typ))
	}
	_, err := New([]Column{{Name: "x", Type: sqltypes.VarChar}}, ModeCollated)
	require.Error(t, err, "collated text needs a collation")
	_, err = New(nil, Mode(9))
	require.Error(t, err)

	h := mustHasher(t, ModeExact, Column{Name: "x", Type: sqltypes.Int64})
	_, err = h.Hash(nil)
	require.Error(t, err, "wrong number of values")
	_, err = h.Hash([]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Int64, []byte("nope"))})
	require.Error(t, err, "unparseable values are errors, not silent zeroes")
}

func TestSelectExprs(t *testing.T) {
	h := mustHasher(t, ModeExact,
		Column{Name: "id", Type: sqltypes.Int64},
		Column{Name: "f", Type: sqltypes.Float32},
		Column{Name: "select", Type: sqltypes.Float64})
	assert.Equal(t, []string{"id", "cast(f as double) as f", "`select`"}, h.SelectExprs())
}
