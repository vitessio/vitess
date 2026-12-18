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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/json"
	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vthash"
)

func TestHashCodes(t *testing.T) {
	cases := []struct {
		static, dynamic sqltypes.Value
		equal           bool
		err             error
	}{
		{sqltypes.NewFloat64(-1), sqltypes.NewVarChar("-1"), true, nil},
		{sqltypes.NewDecimal("-1"), sqltypes.NewVarChar("-1"), true, nil},
		{sqltypes.NewDate("2000-01-01"), sqltypes.NewInt64(20000101), true, nil},
		{sqltypes.NewDatetime("2000-01-01 11:22:33"), sqltypes.NewInt64(20000101112233), true, nil},
		{sqltypes.NewTime("11:22:33"), sqltypes.NewInt64(112233), true, nil},
		{sqltypes.NewInt64(20000101), sqltypes.NewDate("2000-01-01"), true, nil},
		{sqltypes.NewInt64(20000101112233), sqltypes.NewDatetime("2000-01-01 11:22:33"), true, nil},
		{sqltypes.NewInt64(112233), sqltypes.NewTime("11:22:33"), true, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"1": "foo", "2": "bar"}`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"2": "bar", "1": "foo"}`)), true, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"1": "foo", "2": "bar"}`)), sqltypes.NewVarChar(`{"2": "bar", "1": "foo"}`), false, nil},
		{sqltypes.NewVarChar(`{"2": "bar", "1": "foo"}`), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"1": "foo", "2": "bar"}`)), false, nil},
		// JSON arrays and objects with the same cardinality but different contents must not collide.
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[2]`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"b": 1}`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 2}`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[[1, 2], {"a": [3]}]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[[1, 2], {"a": [4]}]`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[[1, 2], {"a": [3]}]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[[1, 2], {"a": [3]}]`)), true, nil},
		// Numerically equal JSON numbers hash the same, nested or not.
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1.0`)), true, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1, 2.50]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1.0, 2.5]`)), true, nil},
		// JSON scalars of different types never compare equal.
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`false`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`null`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"ab"`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"ab"`)), true, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"ab"`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"AB"`)), false, nil},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("%v %s %v", tc.static, equality(tc.equal).Operator(), tc.dynamic), func(t *testing.T) {
			cmp, err := NullsafeCompare(tc.static, tc.dynamic, collations.MySQL8(), collations.CollationUtf8mb4ID, nil)
			require.NoError(t, err)
			require.Equalf(t, tc.equal, cmp == 0, "got %v %s %v (expected %s)", tc.static, equality(cmp == 0).Operator(), tc.dynamic, equality(tc.equal))

			h1, err := NullsafeHashcode(tc.static, collations.CollationUtf8mb4ID, tc.static.Type(), 0, nil)
			require.NoError(t, err)

			h2, err := NullsafeHashcode(tc.dynamic, collations.CollationUtf8mb4ID, tc.static.Type(), 0, nil)
			require.ErrorIs(t, err, tc.err)

			assert.Equalf(t, tc.equal, h1 == h2, "HASH(%v) %s HASH(%v) (expected %s)", tc.static, equality(h1 == h2).Operator(), tc.dynamic, equality(tc.equal))
		})
	}
}

// The following test tries to produce lots of different values and compares them both using hash code and compare,
// to make sure that these two methods agree on what values are equal
func TestHashCodesRandom(t *testing.T) {
	tested := 0
	equal := 0
	collation := collations.MySQL8().LookupByName("utf8mb4_general_ci")
	endTime := time.Now().Add(1 * time.Second)
	for time.Now().Before(endTime) {
		tested++
		v1, v2 := sqltypes.TestRandomValues()
		cmp, err := NullsafeCompare(v1, v2, collations.MySQL8(), collation, nil)
		require.NoErrorf(t, err, "%s compared with %s", v1.String(), v2.String())
		typ, err := coerceTo(v1.Type(), v2.Type())
		require.NoError(t, err)

		hash1, err := NullsafeHashcode(v1, collation, typ, 0, nil)
		require.NoError(t, err)
		hash2, err := NullsafeHashcode(v2, collation, typ, 0, nil)
		require.NoError(t, err)
		if cmp == 0 {
			equal++
			require.Equalf(t, hash1, hash2, "values %s and %s are considered equal but produce different hash codes: %d & %d (%v)", v1.String(), v2.String(), hash1, hash2, typ)
		}
	}
	t.Logf("tested %d values, with %d equalities found\n", tested, equal)
}

// TestEnumSetHashing exercises hashing for ENUM and SET values. We intentionally
// pass a limited EnumSetValues list to simulate a vschema that doesn't include
// all possible values. When hashing, known values should hash based on their
// ordinal/bitset, while unknown values fall back to hashing their raw string
// under the binary collation. We assert that known and unknown hashes differ.
func TestEnumSetHashing(t *testing.T) {
	vals := EnumSetValues{"a", "b"}
	// ENUM hashing: known vs unknown
	hA, err := NullsafeHashcode(sqltypes.MakeTrusted(sqltypes.Enum, []byte("a")), collations.CollationBinaryID, sqltypes.Enum, 0, &vals)
	require.NoError(t, err)
	hC, err := NullsafeHashcode(sqltypes.MakeTrusted(sqltypes.Enum, []byte("c")), collations.CollationBinaryID, sqltypes.Enum, 0, &vals)
	require.NoError(t, err)
	assert.NotEqual(t, hA, hC)
	// SET hashing: known vs unknown
	hSetA, err := NullsafeHashcode(sqltypes.MakeTrusted(sqltypes.Set, []byte("a")), collations.CollationBinaryID, sqltypes.Set, 0, &vals)
	require.NoError(t, err)
	hSetC, err := NullsafeHashcode(sqltypes.MakeTrusted(sqltypes.Set, []byte("c")), collations.CollationBinaryID, sqltypes.Set, 0, &vals)
	require.NoError(t, err)
	assert.NotEqual(t, hSetA, hSetC)
}

func parseJSON(t *testing.T, doc string) *json.Value {
	t.Helper()

	var p json.Parser
	v, err := p.ParseBytes([]byte(doc))
	require.NoError(t, err)
	return v
}

// parseStoredJSON reads doc as text MySQL printed from a stored document.
func parseStoredJSON(t *testing.T, doc string) *json.Value {
	t.Helper()

	var p json.Parser
	v, err := p.ParseStored([]byte(doc))
	require.NoError(t, err)
	return v
}

func hashJSON(v *json.Value) vthash.Hash {
	hasher := vthash.New()
	v.Hash(&hasher)
	return hasher.Sum128()
}

// TestJSONHashMatchesComparison pins the invariant that every consumer of a JSON
// hash relies on: the compiled IN table, the DISTINCT probe table and the hash
// join probe table all treat a hash hit as equality without comparing the
// candidate, so two documents may share a hash only when they compare equal.
func TestJSONHashMatchesComparison(t *testing.T) {
	documents := []struct {
		name  string
		value *json.Value
	}{
		{`[1]`, parseJSON(t, `[1]`)},
		{`[2]`, parseJSON(t, `[2]`)},
		{`[1,2]`, parseJSON(t, `[1, 2]`)},
		{`[2,1]`, parseJSON(t, `[2, 1]`)},
		{`[]`, parseJSON(t, `[]`)},
		{`[[]]`, parseJSON(t, `[[]]`)},
		// Element payloads that spell out the tags framing their neighbours.
		{"array of empty and tagged string", parseJSON(t, "[\"\", \"X\x02\x00Y\"]")},
		{"array of tagged string and Y", parseJSON(t, "[\"\x02\x00X\", \"Y\"]")},
		{`{"a":1}`, parseJSON(t, `{"a": 1}`)},
		{`{"b":1}`, parseJSON(t, `{"b": 1}`)},
		{`{"a":2}`, parseJSON(t, `{"a": 2}`)},
		{`{"a":[1]}`, parseJSON(t, `{"a": [1]}`)},
		{`{"a":[2]}`, parseJSON(t, `{"a": [2]}`)},
		{`{"a":1,"b":2}`, parseJSON(t, `{"a": 1, "b": 2}`)},
		{`{"b":2,"a":1}`, parseJSON(t, `{"b": 2, "a": 1}`)},
		{`{"a":"b"}`, parseJSON(t, `{"a": "b"}`)},
		{`{"ab":""}`, parseJSON(t, `{"ab": ""}`)},
		{`1`, parseJSON(t, `1`)},
		{`1.0`, parseJSON(t, `1.0`)},
		{`1e0`, parseJSON(t, `1e0`)},
		{`2`, parseJSON(t, `2`)},
		// A number is fingerprinted by the form it is stored in. The first is
		// an integer and the next two are one double with its value; the
		// fourth stayed an integer and keeps the digit no double can hold,
		// which the fifth lost on becoming one.
		{"9007199254740992", parseJSON(t, `9007199254740992`)},
		{"9007199254740992.0", parseJSON(t, `9007199254740992.0`)},
		{"9007199254740992.1", parseJSON(t, `9007199254740992.1`)},
		{"9007199254740993", parseJSON(t, `9007199254740993`)},
		{"9007199254740993.0", parseJSON(t, `9007199254740993.0`)},
		// Printed from a stored document, a spelling no double prints is a
		// decimal that keeps its digits.
		{"stored 9007199254740993.0", parseStoredJSON(t, `9007199254740993.0`)},
		{"stored 9007199254740992.0", parseStoredJSON(t, `9007199254740992.0`)},
		{"stored 1.500", parseStoredJSON(t, `1.500`)},
		{"stored 99999999999999999999", parseStoredJSON(t, `99999999999999999999`)},
		{"stored 1e20", parseStoredJSON(t, `1e20`)},
		{"1e27", parseJSON(t, `1e27`)},
		{"1e27 written out", parseJSON(t, `1000000000000000000000000000`)},
		// Integral spellings canonicalise on a different code path to the rest,
		// so the two have to agree on every value they both accept.
		{"7", json.NewNumber("7", json.NumberTypeSigned)},
		{"7.0", json.NewNumber("7.0", json.NumberTypeFloat)},
		{"007", json.NewNumber("007", json.NumberTypeSigned)},
		{"-7", json.NewNumber("-7", json.NumberTypeSigned)},
		{"-7.0", json.NewNumber("-7.0", json.NumberTypeFloat)},
		{"-0", json.NewNumber("-0", json.NumberTypeSigned)},
		{"0", json.NewNumber("0", json.NumberTypeSigned)},
		{`"a"`, parseJSON(t, `"a"`)},
		{`"b"`, parseJSON(t, `"b"`)},
		{`"a "`, parseJSON(t, `"a "`)},
		{`"\n"`, parseJSON(t, `"\n"`)},
		{`" "`, parseJSON(t, `" "`)},
		// Both compare and hash by their bytes; escaping would print the two
		// alike, since it replaces every invalid byte with U+FFFD.
		{"string \\xff", json.NewString("\xff")},
		{"string \\xfe", json.NewString("\xfe")},
		{`true`, parseJSON(t, `true`)},
		{`false`, parseJSON(t, `false`)},
		{`null`, parseJSON(t, `null`)},
		{"date 2020-01-01", json.NewDate("2020-01-01")},
		{"datetime 2020-01-01 00:00:00", json.NewDateTime("2020-01-01 00:00:00")},
		{"datetime 2020-01-01 00:00:00.000000", json.NewDateTime("2020-01-01 00:00:00.000000")},
		{"time 00:00:00", json.NewTime("00:00:00")},
		{"time -00:00:00", json.NewTime("-00:00:00")},
		{"time 10:00:00", json.NewTime("10:00:00")},
		{`bit "x"`, json.NewBit("x")},
		{`blob "x"`, json.NewBlob("x")},
		{`opaque "x"`, json.NewOpaqueValue("x")},
	}

	for _, lhs := range documents {
		for _, rhs := range documents {
			t.Run(lhs.name+" vs "+rhs.name, func(t *testing.T) {
				sameHash := hashJSON(lhs.value) == hashJSON(rhs.value)

				cmp, err := compareJSONValue(lhs.value, rhs.value)
				require.NoError(t, err)

				require.Equalf(t, cmp == 0, sameHash,
					"%s and %s compare as %s but hash as %s",
					lhs.name, rhs.name, equality(cmp == 0), equality(sameHash))
			})
		}
	}
}

// TestJSONHashIgnoresLazyUnescaping checks that a JSON string hashes the same
// whether or not it has already been unescaped. Parsing leaves a string in a raw
// kind and Type() rewrites it in place on first use, so two equal strings can
// reach the hasher in different internal states.
func TestJSONHashIgnoresLazyUnescaping(t *testing.T) {
	plain := parseJSON(t, `"ab"`)
	escaped := parseJSON(t, `"\u0061b"`)

	normalized := parseJSON(t, `"ab"`)
	require.Equal(t, json.TypeString, normalized.Type())

	require.Equal(t, hashJSON(normalized), hashJSON(plain))
	require.Equal(t, hashJSON(normalized), hashJSON(escaped))
}

type equality bool

func (e equality) Operator() string {
	if e {
		return "="
	}
	return "!="
}

func (e equality) String() string {
	if e {
		return "equal"
	}
	return "not equal"
}

func TestHashCodes128(t *testing.T) {
	cases := []struct {
		static, dynamic sqltypes.Value
		equal           bool
		err             error
	}{
		{sqltypes.NewInt64(-1), sqltypes.NewUint64(^uint64(0)), false, nil},
		{sqltypes.NewUint64(^uint64(0)), sqltypes.NewInt64(-1), false, nil},
		{sqltypes.NewInt64(-1), sqltypes.NewVarChar("-1"), true, nil},
		{sqltypes.NewVarChar("-1"), sqltypes.NewInt64(-1), true, nil},
		{sqltypes.NewInt64(23), sqltypes.NewFloat64(23.0), true, nil},
		{sqltypes.NewInt64(23), sqltypes.NewFloat64(23.1), false, ErrHashCoercionIsNotExact},
		{sqltypes.NewUint64(^uint64(0)), sqltypes.NewFloat64(-1.0), false, ErrHashCoercionIsNotExact},
		{sqltypes.NewUint64(42), sqltypes.NewFloat64(42.0), true, nil},
		{sqltypes.NewDate("2000-01-01"), sqltypes.NewInt64(20000101), true, nil},
		{sqltypes.NewDatetime("2000-01-01 11:22:33"), sqltypes.NewInt64(20000101112233), true, nil},
		{sqltypes.NewTime("11:22:33"), sqltypes.NewInt64(112233), true, nil},
		{sqltypes.NewInt64(20000101), sqltypes.NewDate("2000-01-01"), true, nil},
		{sqltypes.NewInt64(20000101112233), sqltypes.NewDatetime("2000-01-01 11:22:33"), true, nil},
		{sqltypes.NewInt64(112233), sqltypes.NewTime("11:22:33"), true, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"1": "foo", "2": "bar"}`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"2": "bar", "1": "foo"}`)), true, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"1": "foo", "2": "bar"}`)), sqltypes.NewVarChar(`{"2": "bar", "1": "foo"}`), false, nil},
		{sqltypes.NewVarChar(`{"2": "bar", "1": "foo"}`), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"1": "foo", "2": "bar"}`)), false, nil},
		// JSON arrays and objects with the same cardinality but different contents must not collide.
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[2]`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"b": 1}`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 2}`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[[1, 2], {"a": [3]}]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[[1, 2], {"a": [4]}]`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[[1, 2], {"a": [3]}]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[[1, 2], {"a": [3]}]`)), true, nil},
		// Numerically equal JSON numbers hash the same, nested or not.
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1.0`)), true, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1, 2.50]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1.0, 2.5]`)), true, nil},
		// JSON scalars of different types never compare equal.
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`false`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`null`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), false, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"ab"`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"ab"`)), true, nil},
		{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"ab"`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"AB"`)), false, nil},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("%v %s %v", tc.static, equality(tc.equal).Operator(), tc.dynamic), func(t *testing.T) {
			cmp, err := NullsafeCompare(tc.static, tc.dynamic, collations.MySQL8(), collations.CollationUtf8mb4ID, nil)
			require.NoError(t, err)
			require.Equalf(t, tc.equal, cmp == 0, "got %v %s %v (expected %s)", tc.static, equality(cmp == 0).Operator(), tc.dynamic, equality(tc.equal))

			hasher1 := vthash.New()
			err = NullsafeHashcode128(&hasher1, tc.static, collations.CollationUtf8mb4ID, tc.static.Type(), 0, nil)
			require.NoError(t, err)

			hasher2 := vthash.New()
			err = NullsafeHashcode128(&hasher2, tc.dynamic, collations.CollationUtf8mb4ID, tc.static.Type(), 0, nil)
			require.ErrorIs(t, err, tc.err)

			h1 := hasher1.Sum128()
			h2 := hasher2.Sum128()
			assert.Equalf(t, tc.equal, h1 == h2, "HASH(%v) %s HASH(%v) (expected %s)", tc.static, equality(h1 == h2).Operator(), tc.dynamic, equality(tc.equal))
		})
	}
}

// TestDistinctHashcode128UnknownType checks that text and binary values of an unknown type
// aren't hashed as numbers, which would make them all equal.
func TestDistinctHashcode128UnknownType(t *testing.T) {
	hash := func(value sqltypes.Value, collation collations.ID) (vthash.Hash, error) {
		hasher := vthash.New()
		err := DistinctHashcode128(&hasher, value, collation, sqltypes.Unknown, 0, nil)
		return hasher.Sum128(), err
	}

	// with a collation, the bytes are compared in it
	alice, err := hash(sqltypes.NewVarChar("alice"), collations.CollationUtf8mb4ID)
	require.NoError(t, err)
	bob, err := hash(sqltypes.NewVarChar("bob"), collations.CollationUtf8mb4ID)
	require.NoError(t, err)
	assert.NotEqual(t, alice, bob)
	upper, err := hash(sqltypes.NewVarChar("ALICE"), collations.CollationUtf8mb4ID)
	require.NoError(t, err)
	assert.Equal(t, alice, upper)

	// without one, the caller has to use a weight string for text
	_, err = hash(sqltypes.NewVarChar("alice"), collations.Unknown)
	require.ErrorIs(t, err, UnsupportedCollationHashError)

	// any other type that isn't a number is compared by its bytes, with or without a collation
	for _, typ := range []sqltypes.Type{
		sqltypes.VarBinary, sqltypes.Blob, sqltypes.Enum, sqltypes.Set, sqltypes.TypeJSON,
		sqltypes.Bit, sqltypes.Geometry, sqltypes.Vector,
		sqltypes.Date, sqltypes.Datetime, sqltypes.Timestamp, sqltypes.Time,
	} {
		x, err := hash(sqltypes.MakeTrusted(typ, []byte("X")), collations.Unknown)
		require.NoError(t, err, typ.String())
		y, err := hash(sqltypes.MakeTrusted(typ, []byte("Y")), collations.Unknown)
		require.NoError(t, err, typ.String())
		assert.NotEqual(t, x, y, typ.String())
		again, err := hash(sqltypes.MakeTrusted(typ, []byte("X")), collations.CollationUtf8mb4ID)
		require.NoError(t, err, typ.String())
		assert.Equal(t, x, again, typ.String())
	}

	// except for dates, where the precision doesn't matter, and a DATE is a DATETIME at midnight
	for _, values := range [][2]sqltypes.Value{
		{sqltypes.NewTime("10:00:00"), sqltypes.NewTime("10:00:00.000")},
		{sqltypes.NewDatetime("2023-01-01 10:00:00"), sqltypes.NewTimestamp("2023-01-01 10:00:00.000000")},
		{sqltypes.NewDate("2023-01-01"), sqltypes.NewDatetime("2023-01-01 00:00:00")},
	} {
		a, err := hash(values[0], collations.Unknown)
		require.NoError(t, err)
		b, err := hash(values[1], collations.Unknown)
		require.NoError(t, err)
		assert.Equal(t, a, b, values[0].String())
	}
	// and a zero date isn't NULL
	zero, err := hash(sqltypes.NewDate("0000-00-00"), collations.Unknown)
	require.NoError(t, err)
	null, err := hash(sqltypes.NULL, collations.Unknown)
	require.NoError(t, err)
	assert.NotEqual(t, null, zero)

	// decimals above 2^53 aren't rounded together either
	dec, err := hash(sqltypes.NewDecimal("9007199254740992.00"), collations.CollationBinaryID)
	require.NoError(t, err)
	decNext, err := hash(sqltypes.NewDecimal("9007199254740993.00"), collations.CollationBinaryID)
	require.NoError(t, err)
	assert.NotEqual(t, dec, decNext)

	// and numbers of different types with the same value are equal
	intTwo, err := hash(sqltypes.NewInt64(2), collations.CollationBinaryID)
	require.NoError(t, err)
	for _, value := range []sqltypes.Value{sqltypes.NewDecimal("2.0"), sqltypes.NewFloat64(2)} {
		two, err := hash(value, collations.CollationBinaryID)
		require.NoError(t, err)
		assert.Equal(t, intTwo, two, value.Type().String())
	}

	// numbers are still hashed
	_, err = hash(sqltypes.NewInt64(1), collations.CollationBinaryID)
	require.NoError(t, err)

	// integers above 2^53 aren't rounded together, as they would be as floats
	big, err := hash(sqltypes.NewInt64(9007199254740992), collations.CollationBinaryID)
	require.NoError(t, err)
	bigger, err := hash(sqltypes.NewInt64(9007199254740993), collations.CollationBinaryID)
	require.NoError(t, err)
	assert.NotEqual(t, big, bigger)
	ubig, err := hash(sqltypes.NewUint64(18446744073709551614), collations.CollationBinaryID)
	require.NoError(t, err)
	ubigger, err := hash(sqltypes.NewUint64(18446744073709551615), collations.CollationBinaryID)
	require.NoError(t, err)
	assert.NotEqual(t, ubig, ubigger)

	// but a signed and an unsigned integer with the same value are equal
	signed, err := hash(sqltypes.NewInt64(5), collations.CollationBinaryID)
	require.NoError(t, err)
	unsigned, err := hash(sqltypes.NewUint64(5), collations.CollationBinaryID)
	require.NoError(t, err)
	assert.Equal(t, signed, unsigned)
}

// TestDistinctHashcode128BytesTypes checks that BIT, GEOMETRY and VECTOR values are compared by their bytes,
// instead of failing because they can't be coerced.
func TestDistinctHashcode128BytesTypes(t *testing.T) {
	for _, typ := range []sqltypes.Type{sqltypes.Bit, sqltypes.Geometry, sqltypes.Vector} {
		t.Run(typ.String(), func(t *testing.T) {
			hash := func(raw string) vthash.Hash {
				hasher := vthash.New()
				value := sqltypes.MakeTrusted(typ, []byte(raw))
				require.NoError(t, DistinctHashcode128(&hasher, value, collations.CollationBinaryID, typ, 0, nil))
				return hasher.Sum128()
			}
			one := hash("\x01")
			assert.Equal(t, one, hash("\x01"))
			assert.NotEqual(t, one, hash("\x02"))
		})
	}
}

// TestHashRawBytes128 checks that a value compared by its bytes never matches a weight string
// with the same bytes.
func TestHashRawBytes128(t *testing.T) {
	raw := func(value sqltypes.Value) vthash.Hash {
		hasher := vthash.New()
		HashRawBytes128(&hasher, value)
		return hasher.Sum128()
	}
	weightString := vthash.New()
	require.NoError(t, NullsafeHashcode128(&weightString, sqltypes.NewVarBinary("\x1c\x47"), collations.CollationBinaryID, sqltypes.VarBinary, 0, nil))

	assert.NotEqual(t, weightString.Sum128(), raw(sqltypes.NewVarChar("\x1c\x47")))
	assert.Equal(t, raw(sqltypes.NewVarChar("a")), raw(sqltypes.NewVarBinary("a")))
	assert.NotEqual(t, raw(sqltypes.NewVarChar("a")), raw(sqltypes.NewVarChar("A")))
	assert.NotEqual(t, raw(sqltypes.NULL), raw(sqltypes.NewVarChar("")))
}

// The following test tries to produce lots of different values and compares them both using hash code and compare,
// to make sure that these two methods agree on what values are equal
func TestHashCodesRandom128(t *testing.T) {
	tested := 0
	equal := 0
	collation := collations.MySQL8().LookupByName("utf8mb4_general_ci")
	endTime := time.Now().Add(1 * time.Second)
	for time.Now().Before(endTime) {
		tested++
		v1, v2 := sqltypes.TestRandomValues()
		cmp, err := NullsafeCompare(v1, v2, collations.MySQL8(), collation, nil)
		require.NoErrorf(t, err, "%s compared with %s", v1.String(), v2.String())
		typ, err := coerceTo(v1.Type(), v2.Type())
		require.NoError(t, err)

		hasher1 := vthash.New()
		err = NullsafeHashcode128(&hasher1, v1, collation, typ, 0, nil)
		require.NoError(t, err)
		hasher2 := vthash.New()
		err = NullsafeHashcode128(&hasher2, v2, collation, typ, 0, nil)
		require.NoError(t, err)
		if cmp == 0 {
			equal++
			hash1 := hasher1.Sum128()
			hash2 := hasher2.Sum128()
			require.Equalf(t, hash1, hash2, "values %s and %s are considered equal but produce different hash codes: %x & %x (%v)", v1.String(), v2.String(), hash1, hash2, typ)
		}
	}
	t.Logf("tested %d values, with %d equalities found\n", tested, equal)
}

// coerceTo takes two input types, and decides how they should be coerced before compared
func coerceTo(v1, v2 sqltypes.Type) (sqltypes.Type, error) {
	if v1 == v2 {
		return v1, nil
	}
	if sqltypes.IsNull(v1) || sqltypes.IsNull(v2) {
		return sqltypes.Null, nil
	}
	if sqltypes.IsTextOrBinary(v1) && sqltypes.IsTextOrBinary(v2) {
		return sqltypes.VarChar, nil
	}
	if sqltypes.IsDateOrTime(v1) {
		return v1, nil
	}
	if sqltypes.IsDateOrTime(v2) {
		return v2, nil
	}

	if sqltypes.IsNumber(v1) || sqltypes.IsNumber(v2) {
		switch {
		case sqltypes.IsTextOrBinary(v1) || sqltypes.IsTextOrBinary(v2):
			return sqltypes.Float64, nil
		case sqltypes.IsFloat(v2) || v2 == sqltypes.Decimal || sqltypes.IsFloat(v1) || v1 == sqltypes.Decimal:
			return sqltypes.Float64, nil
		case sqltypes.IsSigned(v1):
			switch {
			case sqltypes.IsUnsigned(v2):
				return sqltypes.Uint64, nil
			case sqltypes.IsSigned(v2):
				return sqltypes.Int64, nil
			default:
				return 0, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "types does not support hashcode yet: %v vs %v", v1, v2)
			}
		case sqltypes.IsUnsigned(v1):
			switch {
			case sqltypes.IsSigned(v2) || sqltypes.IsUnsigned(v2):
				return sqltypes.Uint64, nil
			default:
				return 0, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "types does not support hashcode yet: %v vs %v", v1, v2)
			}
		}
	}
	return 0, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "types does not support hashcode yet: %v vs %v", v1, v2)
}
