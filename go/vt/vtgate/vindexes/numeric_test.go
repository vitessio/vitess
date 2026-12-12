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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
)

var numeric SingleColumn

func init() {
	vindex, err := CreateVindex("numeric", "num", nil)
	if err != nil {
		panic(err)
	}
	numeric = vindex.(SingleColumn)
}

func numericCreateVindexTestCase(
	testName string,
	vindexParams map[string]string,
	expectErr error,
	expectUnknownParams []string,
) createVindexTestCase {
	return createVindexTestCase{
		testName: testName,

		vindexType:   "numeric",
		vindexName:   "numeric",
		vindexParams: vindexParams,

		expectCost:          0,
		expectErr:           expectErr,
		expectIsUnique:      true,
		expectNeedsVCursor:  false,
		expectString:        "numeric",
		expectUnknownParams: expectUnknownParams,
	}
}

func TestNumericCreateVindex(t *testing.T) {
	cases := []createVindexTestCase{
		numericCreateVindexTestCase(
			"no params",
			nil,
			nil,
			nil,
		),
		numericCreateVindexTestCase(
			"empty params",
			map[string]string{},
			nil,
			nil,
		),
		numericCreateVindexTestCase(
			"unknown params",
			map[string]string{"hello": "world"},
			nil,
			[]string{"hello"},
		),
	}

	testCreateVindexes(t, cases)
}

func TestNumericMap(t *testing.T) {
	got, err := numeric.Map(t.Context(), nil, []sqltypes.Value{
		sqltypes.NewInt64(1),
		sqltypes.NewInt64(2),
		sqltypes.NewInt64(3),
		sqltypes.NewFloat64(1.1),
		sqltypes.NewInt64(4),
		sqltypes.NewInt64(5),
		sqltypes.NewInt64(6),
		sqltypes.NewInt64(7),
		sqltypes.NewInt64(8),
		sqltypes.NewInt32(8),
		sqltypes.NULL,
	})
	require.NoError(t, err)
	want := []key.ShardDestination{
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x01")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x02")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x03")),
		key.DestinationNone{},
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x04")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x05")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x06")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x07")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x08")),
		key.DestinationKeyspaceID([]byte("\x00\x00\x00\x00\x00\x00\x00\x08")),
		key.DestinationNone{},
	}
	assert.Equal(t, want, got, "Map()")
}

func TestNumericVerify(t *testing.T) {
	got, err := numeric.Verify(t.Context(), nil, []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2)}, [][]byte{[]byte("\x00\x00\x00\x00\x00\x00\x00\x01"), []byte("\x00\x00\x00\x00\x00\x00\x00\x01")})
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false}, got, "lhu.Verify(match)")

	// Failure test
	_, err = numeric.Verify(t.Context(), nil, []sqltypes.Value{sqltypes.NewVarBinary("aa")}, [][]byte{nil})
	require.EqualError(t, err, "cannot parse uint64 from \"aa\"")
}

func TestNumericReverseMap(t *testing.T) {
	got, err := numeric.(Reversible).ReverseMap(nil, [][]byte{[]byte("\x00\x00\x00\x00\x00\x00\x00\x01")})
	require.NoError(t, err)
	assert.Equal(t, []sqltypes.Value{sqltypes.NewUint64(1)}, got, "ReverseMap()")
}

func TestNumericReverseMapBadData(t *testing.T) {
	_, err := numeric.(Reversible).ReverseMap(nil, [][]byte{[]byte("aa")})
	assert.EqualError(t, err, `Numeric.ReverseMap: length of keyspaceId is not 8: 2`, "numeric.Map")
}

func TestNumericRangeMap(t *testing.T) {
	sequential := numeric.(Sequential)
	for _, tc := range []struct {
		start sqltypes.Value
		end   sqltypes.Value
		want  string
	}{
		// Ordinary intervals keep their key range, including
		// intervals wholly below zero, whose bit patterns are
		// contiguous at the top of the keyspace.
		{sqltypes.NewInt64(1), sqltypes.NewInt64(10), "DestinationKeyRange(0000000000000001-000000000000000a)"},
		{sqltypes.NewInt64(-10), sqltypes.NewInt64(-1), "DestinationKeyRange(fffffffffffffff6-ffffffffffffffff)"},
		// An interval crossing zero hashes to a reversed key range
		// that intersects no shard, so it must scatter instead of
		// silently omitting rows. Equal bounds scatter too, since
		// their key range would be empty.
		{sqltypes.NewInt64(-1), sqltypes.NewInt64(10), "DestinationAllShards()"},
		{sqltypes.NewDecimal("-1.00"), sqltypes.NewDecimal("10.00"), "DestinationAllShards()"},
		{sqltypes.NewInt64(5), sqltypes.NewInt64(5), "DestinationAllShards()"},
	} {
		got, err := sequential.RangeMap(t.Context(), nil, tc.start, tc.end)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equalf(t, tc.want, got[0].String(), "RangeMap(%v, %v)", tc.start, tc.end)
	}
}
