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
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
)

type testVindex struct {
	allowUnknownParams bool
	knownParams        []string
	params             map[string]string
}

func (v *testVindex) Cost() int {
	return 0
}

func (v *testVindex) String() string {
	return ""
}

func (v *testVindex) IsUnique() bool {
	return false
}

func (v *testVindex) NeedsVCursor() bool {
	return false
}

func (v *testVindex) UnknownParams() []string {
	if v.allowUnknownParams {
		return nil
	}
	return FindUnknownParams(v.params, v.knownParams)
}

func init() {
	Register("allow_unknown_params", func(_ string, params map[string]string) (Vindex, error) {
		return &testVindex{
			allowUnknownParams: true,
			knownParams: []string{
				"option1",
				"option2",
			},
			params: params,
		}, nil
	})
	Register("warn_unknown_params", func(_ string, params map[string]string) (Vindex, error) {
		return &testVindex{
			allowUnknownParams: false,
			knownParams: []string{
				"option1",
				"option2",
			},
			params: params,
		}, nil
	})
}

func TestVindexMap(t *testing.T) {
	ge, err := createRegionVindex(t, "region_experimental", "f1,f2", 1)
	require.NoError(t, err)

	got, err := Map(t.Context(), ge, nil, [][]sqltypes.Value{{
		sqltypes.NewInt64(1), sqltypes.NewInt64(1),
	}})
	require.NoError(t, err)

	want := []key.ShardDestination{
		key.DestinationKeyspaceID([]byte("\x01\x16k@\xb4J\xbaK\xd6")),
	}
	assert.Equal(t, want, got)

	hash, err := CreateVindex("hash", "hash", nil)
	require.NoError(t, err)
	require.Empty(t, hash.(ParamValidating).UnknownParams())
	got, err = Map(t.Context(), hash, nil, [][]sqltypes.Value{{
		sqltypes.NewInt64(1),
	}})
	require.NoError(t, err)
	want = []key.ShardDestination{
		key.DestinationKeyspaceID([]byte("\x16k@\xb4J\xbaK\xd6")),
	}
	assert.Equal(t, want, got)
}

func TestVindexVerify(t *testing.T) {
	ge, err := createRegionVindex(t, "region_experimental", "f1,f2", 1)
	require.NoError(t, err)
	require.Empty(t, ge.(ParamValidating).UnknownParams())

	got, err := Verify(t.Context(), ge, nil, [][]sqltypes.Value{{
		sqltypes.NewInt64(1), sqltypes.NewInt64(1),
	}}, [][]byte{
		[]byte("\x01\x16k@\xb4J\xbaK\xd6"),
	})
	require.NoError(t, err)

	want := []bool{true}
	assert.Equal(t, want, got)

	hash, err := CreateVindex("hash", "hash", nil)
	require.Empty(t, hash.(ParamValidating).UnknownParams())
	require.NoError(t, err)
	got, err = Verify(t.Context(), hash, nil, [][]sqltypes.Value{{
		sqltypes.NewInt64(1),
	}}, [][]byte{
		[]byte("\x16k@\xb4J\xbaK\xd6"),
	})
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestCreateVindexAllowUnknownParams(t *testing.T) {
	vindex, err := CreateVindex(
		"allow_unknown_params",
		"allow_unknown_params",
		map[string]string{
			"option1": "value1",
			"option2": "value2",
			"option3": "value3",
			"option4": "value4",
		},
	)

	require.NotNil(t, vindex)
	require.NoError(t, err)
}

func TestCreateVindexWarnUnknownParams(t *testing.T) {
	vindex, err := CreateVindex(
		"warn_unknown_params",
		"warn_unknown_params",
		map[string]string{
			"option1": "value1",
			"option2": "value2",
			"option3": "value3",
			"option4": "value4",
		},
	)

	require.NotNil(t, vindex)
	require.NoError(t, err)

	unknownParams := vindex.(ParamValidating).UnknownParams()
	sort.Strings(unknownParams)
	require.Len(t, unknownParams, 2)
	require.Equal(t, []string{"option3", "option4"}, unknownParams)
}

func TestIntegralKey(t *testing.T) {
	cases := []struct {
		in   sqltypes.Value
		want sqltypes.Value
	}{
		{sqltypes.NewFloat64(2e15), sqltypes.NewInt64(2000000000000000)},
		{sqltypes.NewFloat64(-3e15), sqltypes.NewInt64(-3000000000000000)},
		// 2^60 is 1.152921504606847e18 as text
		{sqltypes.NewFloat64(1 << 60), sqltypes.NewInt64(1 << 60)},
		{sqltypes.NewFloat64(-(1 << 63)), sqltypes.NewInt64(-(1 << 63))},
		{sqltypes.NewFloat64(1 << 63), sqltypes.NewUint64(1 << 63)},
		{sqltypes.NewDecimal("13.00"), sqltypes.NewInt64(13)},
		{sqltypes.NewDecimal("-13.00"), sqltypes.NewInt64(-13)},
		{sqltypes.NewDecimal("18446744073709551615"), sqltypes.NewUint64(18446744073709551615)},
		// not integral or out of range: unchanged
		{sqltypes.NewFloat64(1.5), sqltypes.NewFloat64(1.5)},
		{sqltypes.NewFloat64(1 << 64), sqltypes.NewFloat64(1 << 64)},
		{sqltypes.NewFloat64(-(1 << 64)), sqltypes.NewFloat64(-(1 << 64))},
		{sqltypes.NewDecimal("13.5"), sqltypes.NewDecimal("13.5")},
		{sqltypes.NewDecimal("18446744073709551616"), sqltypes.NewDecimal("18446744073709551616")},
		{sqltypes.NewDecimal("-9223372036854775809"), sqltypes.NewDecimal("-9223372036854775809")},
		{sqltypes.NewVarChar("2e15"), sqltypes.NewVarChar("2e15")},
		{sqltypes.NewInt64(7), sqltypes.NewInt64(7)},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, integralKey(tc.in), tc.in.String())
	}
}

func TestNumericVindexesIntegralKey(t *testing.T) {
	// CASE and COALESCE can return an integer key as a DOUBLE or DECIMAL.
	// The vindexes that read the key as a number must map and verify it
	// like the integer.
	nsm, err := CreateVindex("numeric_static_map", "nsm", map[string]string{"json_path": "testdata/numeric_static_map_test.json"})
	require.NoError(t, err)
	vindexes := map[string]Vindex{"numeric_static_map": nsm}
	for _, name := range []string{"hash", "numeric", "reverse_bits"} {
		v, err := CreateVindex(name, name, nil)
		require.NoError(t, err)
		vindexes[name] = v
	}
	cases := []struct {
		key, integer sqltypes.Value
	}{
		{sqltypes.NewFloat64(2e15), sqltypes.NewInt64(2000000000000000)},
		{sqltypes.NewDecimal("13.00"), sqltypes.NewInt64(13)},
		// 2^60 is 1.152921504606847e18 as text
		{sqltypes.NewFloat64(1 << 60), sqltypes.NewInt64(1 << 60)},
	}
	for name, v := range vindexes {
		for _, tc := range cases {
			want, err := Map(t.Context(), v, nil, [][]sqltypes.Value{{tc.integer}})
			require.NoError(t, err)
			ksid, ok := want[0].(key.DestinationKeyspaceID)
			require.True(t, ok, "%s: %v has no keyspace id", name, tc.integer)

			got, err := Map(t.Context(), v, nil, [][]sqltypes.Value{{tc.key}})
			require.NoError(t, err)
			assert.Equal(t, want, got, "%s: Map(%v)", name, tc.key)

			verified, err := Verify(t.Context(), v, nil, [][]sqltypes.Value{{tc.key}}, [][]byte{ksid})
			require.NoError(t, err, "%s: Verify(%v)", name, tc.key)
			assert.Equal(t, []bool{true}, verified, "%s: Verify(%v)", name, tc.key)
		}
	}
}

func TestBinaryVindexKeepsDecimalText(t *testing.T) {
	// MySQL stores 13.00 in a VARCHAR column as '13.00', so a vindex that
	// hashes the key's text must not see 13.
	v, err := CreateVindex("binary_md5", "binary_md5", nil)
	require.NoError(t, err)
	keys := [][]sqltypes.Value{{sqltypes.NewDecimal("13.00")}, {sqltypes.NewVarChar("13.00")}, {sqltypes.NewInt64(13)}}
	got, err := Map(t.Context(), v, nil, keys)
	require.NoError(t, err)
	assert.Equal(t, got[1], got[0])
	assert.NotEqual(t, got[2], got[0])
}
