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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// createVindex creates the "numeric_static_map" vindex object which is used by
// each test.
func createVindex() (SingleColumn, error) {
	m := make(map[string]string)
	m["json_path"] = "testdata/numeric_static_map_test.json"
	vindex, err := CreateVindex("numeric_static_map", "numericStaticMap", m)
	if err != nil {
		panic(err)
	}
	return vindex.(SingleColumn), nil
}

func numericStaticMapCreateVindexTestCase(
	testName string,
	vindexParams map[string]string,
	expectErr error,
	expectUnknownParams []string,
) createVindexTestCase {
	return createVindexTestCase{
		testName: testName,

		vindexType:   "numeric_static_map",
		vindexName:   "numeric_static_map",
		vindexParams: vindexParams,

		expectCost:          1,
		expectErr:           expectErr,
		expectIsUnique:      true,
		expectNeedsVCursor:  false,
		expectString:        "numeric_static_map",
		expectUnknownParams: expectUnknownParams,
	}
}

func TestNumericStaticMapCreateVindex(t *testing.T) {
	cases := []createVindexTestCase{
		numericStaticMapCreateVindexTestCase(
			"no params invalid, require either json_path or json",
			nil,
			vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "NumericStaticMap: Could not find either `json_path` or `json` params in vschema"),
			nil,
		),
		numericStaticMapCreateVindexTestCase(
			"empty params invalid, require either json_path or json",
			map[string]string{},
			vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "NumericStaticMap: Could not find either `json_path` or `json` params in vschema"),
			nil,
		),
		numericStaticMapCreateVindexTestCase(
			"json_path and json mutually exclusive",
			map[string]string{
				"json":      "{}",
				"json_path": "/path/to/map.json",
			},
			vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "NumericStaticMap: Found both `json` and `json_path` params in vschema"),
			nil,
		),
		numericStaticMapCreateVindexTestCase(
			"json_path must exist",
			map[string]string{
				"json_path": "/path/to/map.json",
			},
			errors.New("open /path/to/map.json: no such file or directory"),
			nil,
		),
		numericStaticMapCreateVindexTestCase(
			"json ok",
			map[string]string{
				"json": "{}",
			},
			nil,
			nil,
		),
		numericStaticMapCreateVindexTestCase(
			"json must be valid syntax",
			map[string]string{
				"json": "{]",
			},
			errors.New("invalid character ']' looking for beginning of object key string"),
			nil,
		),
		numericStaticMapCreateVindexTestCase(
			"fallback_type ok",
			map[string]string{
				"json":          "{}",
				"fallback_type": "binary",
			},
			nil,
			nil,
		),
		numericStaticMapCreateVindexTestCase(
			"fallback_type must be valid vindex type",
			map[string]string{
				"json":          "{}",
				"fallback_type": "not_found",
			},
			vterrors.Errorf(vtrpc.Code_NOT_FOUND, "vindexType %q not found", "not_found"),
			nil,
		),
		numericStaticMapCreateVindexTestCase(
			"unknown params",
			map[string]string{
				"json":  "{}",
				"hello": "world",
			},
			nil,
			[]string{"hello"},
		),
	}

	testCreateVindexes(t, cases)
}

func TestNumericStaticMapMap(t *testing.T) {
	numericStaticMap, err := createVindex()
	require.NoError(t, err)
	got, err := numericStaticMap.Map(t.Context(), nil, []sqltypes.Value{
		sqltypes.NewInt64(1),
		sqltypes.NewInt64(2),
		sqltypes.NewInt64(3),
		sqltypes.NewFloat64(1.1),
		sqltypes.NewInt64(4),
		sqltypes.NewInt64(5),
		sqltypes.NewInt64(6),
		sqltypes.NewInt64(7),
		sqltypes.NewInt64(8),
		sqltypes.NULL,
	})
	require.NoError(t, err)

	// in the third slice, we expect 2 instead of 3 as numeric_static_map_test.json
	// has 3 mapped to 2
	want := []key.ShardDestination{
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x01")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x02")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x02")),
		key.DestinationNone{},
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x04")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x05")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x06")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x07")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x08")),
		key.DestinationNone{},
	}
	assert.Equal(t, want, got, "Map()")
}

func TestNumericStaticMapVerify(t *testing.T) {
	numericStaticMap, err := createVindex()
	require.NoError(t, err)
	got, err := numericStaticMap.Verify(t.Context(), nil, []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2)}, [][]byte{[]byte("\x00\x00\x00\x00\x00\x00\x00\x01"), []byte("\x00\x00\x00\x00\x00\x00\x00\x01")})
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false}, got, "lhu.Verify(match)")

	// Failure test
	_, err = numericStaticMap.Verify(t.Context(), nil, []sqltypes.Value{sqltypes.NewVarBinary("aa")}, [][]byte{nil})
	require.EqualError(t, err, "cannot parse uint64 from \"aa\"")
}

func TestNumericStaticMapWithJsonVdx(t *testing.T) {
	withFallbackVdx, err := CreateVindex(
		"numeric_static_map",
		t.Name(),
		map[string]string{
			"json": "{\"1\":2,\"3\":4,\"5\":6}",
		},
	)

	require.NoError(t, err)
	require.Empty(t, withFallbackVdx.(ParamValidating).UnknownParams())
	assert.Equal(t, 1, withFallbackVdx.Cost())
	assert.Equal(t, t.Name(), withFallbackVdx.String())
	assert.True(t, withFallbackVdx.IsUnique())
	assert.False(t, withFallbackVdx.NeedsVCursor())

	// Bad format tests
	_, err = CreateVindex(
		"numeric_static_map",
		t.Name(),
		map[string]string{
			"json": "{\"1\":2,\"3\":4,\"5\":6:8,\"10\":11}",
		},
	)
	require.EqualError(t, err, "invalid character ':' after object key:value pair")

	// Letters in key or value not allowed
	_, err = CreateVindex(
		"numeric_static_map",
		t.Name(),
		map[string]string{"json": "{\"1\":a}"},
	)
	require.EqualError(t, err, "invalid character 'a' looking for beginning of value")
	_, err = CreateVindex(
		"numeric_static_map",
		t.Name(),
		map[string]string{"json": "{\"a\":1}"},
	)
	require.EqualError(t, err, "strconv.ParseUint: parsing \"a\": invalid syntax")
}

// Test mapping of vindex, both for specified map keys and underlying xxhash
func TestNumericStaticMapWithFallback(t *testing.T) {
	mapWithFallbackVdx, err := CreateVindex(
		"numeric_static_map",
		t.Name(),
		map[string]string{
			"json":          "{\"1\":2,\"3\":4,\"4\":5,\"5\":6,\"6\":7,\"7\":8,\"8\":9,\"10\":18446744073709551615}",
			"fallback_type": "xxhash",
		},
	)
	require.NoError(t, err)
	require.Empty(t, mapWithFallbackVdx.(ParamValidating).UnknownParams())
	singleCol := mapWithFallbackVdx.(SingleColumn)
	got, err := singleCol.Map(t.Context(), nil, []sqltypes.Value{
		sqltypes.NewInt64(1),
		sqltypes.NewInt64(2),
		sqltypes.NewInt64(3),
		sqltypes.NewFloat64(1.1),
		sqltypes.NewVarChar("test1"),
		sqltypes.NewInt64(4),
		sqltypes.NewInt64(5),
		sqltypes.NewInt64(6),
		sqltypes.NewInt64(7),
		sqltypes.NewInt64(8),
		sqltypes.NewInt64(10),
		sqltypes.NULL,
	})
	require.NoError(t, err)

	want := []key.ShardDestination{
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x02")),
		key.DestinationKeyspaceID([]byte("\x8b\x59\x80\x16\x62\xb5\x21\x60")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x04")),
		key.DestinationNone{},
		key.DestinationNone{}, // strings do not map
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x05")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x06")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x07")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x08")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x09")),
		key.DestinationKeyspaceID([]byte("\xff\xff\xff\xff\xff\xff\xff\xff")),
		key.DestinationNone{},
	}
	assert.Equal(t, want, got, "Map()")
}

func TestNumericStaticMapWithFallbackVerify(t *testing.T) {
	mapWithFallbackVdx, err := CreateVindex(
		"numeric_static_map",
		t.Name(),
		map[string]string{
			"json":          "{\"1\":2,\"3\":4,\"4\":5,\"5\":6,\"6\":7,\"7\":8,\"8\":9,\"10\":18446744073709551615}",
			"fallback_type": "xxhash",
		},
	)
	require.NoError(t, err)
	require.Empty(t, mapWithFallbackVdx.(ParamValidating).UnknownParams())
	singleCol := mapWithFallbackVdx.(SingleColumn)
	got, err := singleCol.Verify(t.Context(), nil, []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2), sqltypes.NewInt64(11), sqltypes.NewInt64(10)}, [][]byte{[]byte("\x00\x00\x00\x00\x00\x00\x00\x02"), []byte("\x8b\x59\x80\x16\x62\xb5\x21\x60"), []byte("\xff\xff\xff\xff\xff\xff\xff\xff"), []byte("\xff\xff\xff\xff\xff\xff\xff\xff")})
	require.NoError(t, err)
	assert.Equal(t, []bool{true, true, false, true}, got, "Verify(match)")

	// Failure test
	_, err = singleCol.Verify(t.Context(), nil, []sqltypes.Value{sqltypes.NewVarBinary("aa")}, [][]byte{nil})
	require.EqualError(t, err, "cannot parse uint64 from \"aa\"")
}

// On a lookup miss, equivalent forms of the same integer must route
// identically through byte-based fallbacks (xxhash, binary), not hash
// their original text ("2" vs "2.00").
func TestNumericStaticMapFallbackEquivalentKeys(t *testing.T) {
	for _, fallback := range []string{"xxhash", "binary"} {
		vindex, err := CreateVindex(
			"numeric_static_map",
			t.Name(),
			map[string]string{
				"json":          `{"1":2}`,
				"fallback_type": fallback,
			},
		)
		require.NoError(t, err, fallback)
		singleCol := vindex.(SingleColumn)
		for _, tc := range []struct {
			key  sqltypes.Value
			want sqltypes.Value
		}{
			{sqltypes.NewDecimal("2.00"), sqltypes.NewInt64(2)},
			{sqltypes.NewVarChar("2.00"), sqltypes.NewInt64(2)},
			{sqltypes.NewFloat64(2), sqltypes.NewInt64(2)},
			{sqltypes.NewDecimal("18446744073709551615.00"), sqltypes.NewUint64(18446744073709551615)},
		} {
			got, err := singleCol.Map(t.Context(), nil, []sqltypes.Value{tc.key})
			require.NoError(t, err, fallback)
			want, err := singleCol.Map(t.Context(), nil, []sqltypes.Value{tc.want})
			require.NoError(t, err, fallback)
			assert.Equalf(t, want[0].String(), got[0].String(), "%s fallback Map(%v)", fallback, tc.key)

			ksid, ok := want[0].(key.DestinationKeyspaceID)
			require.True(t, ok, fallback)
			verified, err := singleCol.Verify(t.Context(), nil, []sqltypes.Value{tc.key}, [][]byte{[]byte(ksid)})
			require.NoError(t, err, fallback)
			assert.Equalf(t, []bool{true}, verified, "%s fallback Verify(%v)", fallback, tc.key)
		}

		// Text keys the legacy conversion already accepted keep the
		// keyspace ID they have always had ("02" hashes as "02", not
		// as 2), so existing rows stay reachable and resharding
		// filters using this mapping still copy them.
		for _, legacy := range []sqltypes.Value{
			sqltypes.NewVarChar("02"),
			sqltypes.NewVarChar(" 2"),
		} {
			got, err := singleCol.Map(t.Context(), nil, []sqltypes.Value{legacy})
			require.NoError(t, err, fallback)
			var wantKsid []byte
			switch fallback {
			case "binary":
				wantKsid = []byte(legacy.ToString())
			case "xxhash":
				xxhash, err := CreateVindex("xxhash", t.Name(), nil)
				require.NoError(t, err)
				dest, err := xxhash.(SingleColumn).Map(t.Context(), nil, []sqltypes.Value{legacy})
				require.NoError(t, err)
				wantKsid = []byte(dest[0].(key.DestinationKeyspaceID))
			}
			assert.Equalf(t, key.DestinationKeyspaceID(wantKsid).String(), got[0].String(), "%s fallback Map(%v)", fallback, legacy)
		}

		// Negative keys are refused, as before, in every form.
		for _, negative := range []sqltypes.Value{
			sqltypes.NewInt64(-13),
			sqltypes.NewDecimal("-13.00"),
			sqltypes.NewVarChar("-13"),
		} {
			got, err := singleCol.Map(t.Context(), nil, []sqltypes.Value{negative})
			require.NoError(t, err, fallback)
			assert.Equalf(t, key.DestinationNone{}.String(), got[0].String(), "%s fallback Map(%v)", fallback, negative)
		}
	}
}
