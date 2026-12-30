/*
Copyright 2019 The Vitess Authors.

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

package vindexes

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
)

var hashTest SingleColumn

func init() {
	hv, err := CreateVindex("hash", "nn", map[string]string{})
	unknownParams := hv.(ParamValidating).UnknownParams()
	if len(unknownParams) > 0 {
		panic("hash test init: expected 0 unknown params")
	}
	if err != nil {
		panic(err)
	}
	hashTest = hv.(SingleColumn)
}

func hashCreateVindexTestCase(
	testName string,
	vindexParams map[string]string,
	expectErr error,
	expectUnknownParams []string,
) createVindexTestCase {
	return createVindexTestCase{
		testName: testName,

		vindexType:   "hash",
		vindexName:   "hash",
		vindexParams: vindexParams,

		expectCost:          1,
		expectErr:           expectErr,
		expectIsUnique:      true,
		expectNeedsVCursor:  false,
		expectString:        "hash",
		expectUnknownParams: expectUnknownParams,
	}
}

func TestHashCreateVindex(t *testing.T) {
	cases := []createVindexTestCase{
		hashCreateVindexTestCase(
			"no params",
			nil,
			nil,
			nil,
		),
		hashCreateVindexTestCase(
			"empty params",
			map[string]string{},
			nil,
			nil,
		),
		hashCreateVindexTestCase(
			"unknown params",
			map[string]string{"hello": "world"},
			nil,
			[]string{"hello"},
		),
	}

	testCreateVindexes(t, cases)
}

func TestHashMap(t *testing.T) {
	got, err := hashTest.Map(t.Context(), nil, []sqltypes.Value{
		sqltypes.NewInt64(1),
		sqltypes.NewInt64(2),
		sqltypes.NewInt64(3),
		sqltypes.NULL,
		sqltypes.NewInt64(4),
		sqltypes.NewInt64(5),
		sqltypes.NewInt64(6),
		sqltypes.NewInt64(0),
		sqltypes.NewInt64(-1),
		sqltypes.NewUint64(18446744073709551615), // 2^64 - 1
		sqltypes.NewInt64(9223372036854775807),   // 2^63 - 1
		sqltypes.NewUint64(9223372036854775807),  // 2^63 - 1
		sqltypes.NewInt64(-9223372036854775808),  // - 2^63
	})
	require.NoError(t, err)
	want := []key.ShardDestination{
		key.DestinationKeyspaceID([]byte("\x16k@\xb4J\xbaK\xd6")),
		key.DestinationKeyspaceID([]byte("\x06\xe7\xea\"Βp\x8f")),
		key.DestinationKeyspaceID([]byte("N\xb1\x90ɢ\xfa\x16\x9c")),
		key.DestinationNone{},
		key.DestinationKeyspaceID([]byte("\xd2\xfd\x88g\xd5\r-\xfe")),
		key.DestinationKeyspaceID([]byte("p\xbb\x02<\x81\f\xa8z")),
		key.DestinationKeyspaceID([]byte("\xf0\x98H\n\xc4ľq")),
		key.DestinationKeyspaceID([]byte("\x8c\xa6M\xe9\xc1\xb1#\xa7")),
		key.DestinationKeyspaceID([]byte("5UP\xb2\x15\x0e$Q")),
		key.DestinationKeyspaceID([]byte("5UP\xb2\x15\x0e$Q")),
		key.DestinationKeyspaceID([]byte("\xf7}H\xaaݡ\xf1\xbb")),
		key.DestinationKeyspaceID([]byte("\xf7}H\xaaݡ\xf1\xbb")),
		key.DestinationKeyspaceID([]byte("\x95\xf8\xa5\xe5\xdd1\xd9\x00")),
	}
	for i, v := range got {
		assert.Equalf(t, want[i].String(), v.String(), "Map() %d: %#v, want %#v", i, v, want[i])
	}
}

func TestHashVerify(t *testing.T) {
	ids := []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2)}
	ksids := [][]byte{[]byte("\x16k@\xb4J\xbaK\xd6"), []byte("\x16k@\xb4J\xbaK\xd6")}
	got, err := hashTest.Verify(t.Context(), nil, ids, ksids)
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false}, got, "binaryMD5.Verify")

	// Failure test
	_, err = hashTest.Verify(t.Context(), nil, []sqltypes.Value{sqltypes.NewVarBinary("aa")}, [][]byte{nil})
	require.EqualError(t, err, "cannot parse uint64 from \"aa\"")
}

func TestHashReverseMap(t *testing.T) {
	got, err := hashTest.(Reversible).ReverseMap(nil, [][]byte{
		[]byte("\x16k@\xb4J\xbaK\xd6"),
		[]byte("\x06\xe7\xea\"Βp\x8f"),
		[]byte("N\xb1\x90ɢ\xfa\x16\x9c"),
		[]byte("\xd2\xfd\x88g\xd5\r-\xfe"),
		[]byte("p\xbb\x02<\x81\f\xa8z"),
		[]byte("\xf0\x98H\n\xc4ľq"),
		[]byte("\x8c\xa6M\xe9\xc1\xb1#\xa7"),
		[]byte("5UP\xb2\x15\x0e$Q"),
		[]byte("5UP\xb2\x15\x0e$Q"),
		[]byte("\xf7}H\xaaݡ\xf1\xbb"),
		[]byte("\xf7}H\xaaݡ\xf1\xbb"),
		[]byte("\x95\xf8\xa5\xe5\xdd1\xd9\x00"),
	})
	require.NoError(t, err)
	neg1 := int64(-1)
	negmax := int64(-9223372036854775808)
	want := []sqltypes.Value{
		sqltypes.NewUint64(uint64(1)),
		sqltypes.NewUint64(2),
		sqltypes.NewUint64(3),
		sqltypes.NewUint64(4),
		sqltypes.NewUint64(5),
		sqltypes.NewUint64(6),
		sqltypes.NewUint64(0),
		sqltypes.NewUint64(uint64(neg1)),
		sqltypes.NewUint64(18446744073709551615), // 2^64 - 1
		sqltypes.NewUint64(9223372036854775807),  // 2^63 - 1
		sqltypes.NewUint64(9223372036854775807),  // 2^63 - 1
		sqltypes.NewUint64(uint64(negmax)),       // - 2^63
	}
	assert.Equal(t, want, got, "ReverseMap()")
}

func TestHashReverseMapNeg(t *testing.T) {
	_, err := hashTest.(Reversible).ReverseMap(nil, [][]byte{[]byte("\x16k@\xb4J\xbaK\xd6\x16k@\xb4J\xbaK\xd6")})
	require.EqualError(t, err, "invalid keyspace id: 166b40b44aba4bd6166b40b44aba4bd6")
}

// A numeric vindex key given as a DECIMAL, as text or as an integral
// FLOAT must map to the same shard as the integer itself, since MySQL
// compares them equal to the integer column. Only hash accepts a
// negative key; the other vindexes refuse it, as they did before, so a
// negative key in any form maps to no shard there. Non-integral and
// out-of-range keys map to no shard.
func TestNumericVindexesIntegralKey(t *testing.T) {
	cases := map[string]map[string]string{
		"hash":               {},
		"numeric":            {},
		"reverse_bits":       {},
		"numeric_static_map": {"json": `{"1": 2}`},
	}
	equivalent := []struct {
		key      sqltypes.Value
		want     sqltypes.Value
		negative bool
	}{
		{sqltypes.NewDecimal("1.00"), sqltypes.NewInt64(1), false},
		{sqltypes.NewDecimal("-13.0"), sqltypes.NewInt64(-13), true},
		{sqltypes.NewVarChar("-13"), sqltypes.NewInt64(-13), true},
		{sqltypes.NewVarChar("1.00"), sqltypes.NewInt64(1), false},
		{sqltypes.NewVarChar("1.00e2"), sqltypes.NewInt64(100), false},
		{sqltypes.NewVarChar("100e-2"), sqltypes.NewInt64(1), false},
		{sqltypes.NewVarChar("1e3"), sqltypes.NewInt64(1000), false},
		{sqltypes.NewDecimal("0.00"), sqltypes.NewInt64(0), false},
		// 1<<60 prints in exponent form as text; the float value itself
		// is the integer 1152921504606846976.
		{sqltypes.NewFloat64(1 << 60), sqltypes.NewInt64(1152921504606846976), false},
		{sqltypes.NewFloat64(-13), sqltypes.NewInt64(-13), true},
		{sqltypes.NewFloat64(2e15), sqltypes.NewInt64(2000000000000000), false},
		// MySQL prints a DOUBLE(20,0) value without an exponent, so the
		// FLOAT key text can be an integer that is not the float64 it
		// parses to; it must route by the printed integer, as on main.
		{sqltypes.MakeTrusted(sqltypes.Float64, []byte("1152921504606847000")), sqltypes.NewUint64(1152921504606847000), false},
		{sqltypes.NewVarChar("+1"), sqltypes.NewInt64(1), false},
		{sqltypes.NewDecimal("18446744073709551615.00"), sqltypes.NewUint64(18446744073709551615), false},
		{sqltypes.NewDecimal("-9223372036854775808.00"), sqltypes.NewInt64(-9223372036854775808), true},
	}
	for name, params := range cases {
		vindex, err := CreateVindex(name, name, params)
		require.NoError(t, err, name)
		single := vindex.(SingleColumn)
		for _, tc := range equivalent {
			got, err := single.Map(t.Context(), nil, []sqltypes.Value{tc.key})
			require.NoError(t, err, name)
			want, err := single.Map(t.Context(), nil, []sqltypes.Value{tc.want})
			require.NoError(t, err, name)
			assert.Equalf(t, want[0].String(), got[0].String(), "%s Map(%v)", name, tc.key)
			if tc.negative && name != "hash" {
				assert.Equalf(t, key.DestinationNone{}.String(), got[0].String(), "%s Map(%v)", name, tc.key)
				continue
			}

			ksid, ok := want[0].(key.DestinationKeyspaceID)
			require.True(t, ok, name)
			verified, err := single.Verify(t.Context(), nil, []sqltypes.Value{tc.key}, [][]byte{[]byte(ksid)})
			require.NoError(t, err, name)
			assert.Equalf(t, []bool{true}, verified, "%s Verify(%v)", name, tc.key)
		}
		for _, badKey := range []sqltypes.Value{
			sqltypes.NewDecimal("1.5"),
			sqltypes.NewVarChar("-13.5"),
			sqltypes.NewFloat64(1.5),
			sqltypes.NewFloat64(1 << 64),
			sqltypes.NewFloat64(-1e19),
			sqltypes.NewDecimal("18446744073709551616.00"),
			sqltypes.NewDecimal("-9223372036854775809.00"),
			// Extreme exponents must be rejected, not overflow the
			// shift arithmetic into a panic or a huge allocation.
			sqltypes.NewVarChar("1e-9223372036854775808"),
			sqltypes.NewVarChar("1e9223372036854775807"),
			sqltypes.NewVarChar("1.0e-9223372036854775808"),
			sqltypes.NewVarChar("-1e9223372036854775807"),
			// Only spaces and tabs are skipped before a number, as in
			// ToCastUint64; other leading whitespace is not the integer.
			sqltypes.NewVarChar("\u00a01"),
			sqltypes.NewVarChar("\n1"),
		} {
			got, err := single.Map(t.Context(), nil, []sqltypes.Value{badKey})
			require.NoError(t, err, name)
			assert.Equalf(t, key.DestinationNone{}.String(), got[0].String(), "%s Map(%v)", name, badKey)
		}
	}

	region, err := CreateVindex("region_experimental", "region", map[string]string{"region_bytes": "1"})
	require.NoError(t, err)
	multi := region.(MultiColumn)
	got, err := multi.Map(t.Context(), nil, [][]sqltypes.Value{{sqltypes.NewDecimal("1.00"), sqltypes.NewVarChar("13")}})
	require.NoError(t, err)
	want, err := multi.Map(t.Context(), nil, [][]sqltypes.Value{{sqltypes.NewInt64(1), sqltypes.NewInt64(13)}})
	require.NoError(t, err)
	assert.Equal(t, want[0].String(), got[0].String())

	// The second column accepts the same equivalent forms.
	got, err = multi.Map(t.Context(), nil, [][]sqltypes.Value{{sqltypes.NewInt64(1), sqltypes.NewVarChar("13.00")}})
	require.NoError(t, err)
	assert.Equal(t, want[0].String(), got[0].String())

	// The region vindexes refuse negative keys like the other non-hash
	// vindexes, in the region column as well as the hashed column.
	for _, row := range [][]sqltypes.Value{
		{sqltypes.NewDecimal("1.00"), sqltypes.NewVarChar("-13")},
		{sqltypes.NewInt64(-1), sqltypes.NewInt64(13)},
	} {
		got, err = multi.Map(t.Context(), nil, [][]sqltypes.Value{row})
		require.NoError(t, err)
		assert.Equal(t, key.DestinationNone{}.String(), got[0].String())
	}

	// region_json hashes its first column the same way and refuses
	// negative keys there.
	regionMap := filepath.Join(t.TempDir(), "region_map.json")
	require.NoError(t, os.WriteFile(regionMap, []byte(`{"us": 1}`), 0o644))
	regionJSON, err := CreateVindex("region_json", "region_json", map[string]string{
		"region_bytes": "1",
		"region_map":   regionMap,
	})
	require.NoError(t, err)
	multiJSON := regionJSON.(MultiColumn)
	got, err = multiJSON.Map(t.Context(), nil, [][]sqltypes.Value{{sqltypes.NewDecimal("13.00"), sqltypes.NewVarChar("us")}})
	require.NoError(t, err)
	want, err = multiJSON.Map(t.Context(), nil, [][]sqltypes.Value{{sqltypes.NewInt64(13), sqltypes.NewVarChar("us")}})
	require.NoError(t, err)
	assert.Equal(t, want[0].String(), got[0].String())
	got, err = multiJSON.Map(t.Context(), nil, [][]sqltypes.Value{{sqltypes.NewInt64(-13), sqltypes.NewVarChar("us")}})
	require.NoError(t, err)
	assert.Equal(t, key.DestinationNone{}.String(), got[0].String())
}
