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

package checksum

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
)

func testValue(t *testing.T) *value {
	t.Helper()
	// As a SELECT with character_set_results=binary reports them.
	cols := []column{
		{Name: "id", Type: sqltypes.Int64, pk: true, covered: true},
		{Name: "v", Type: sqltypes.VarBinary, covered: true},
		{Name: "b", Type: sqltypes.Blob, covered: false},
	}
	v, err := newValue("t", cols, CoveragePartial, func() {})
	require.NoError(t, err)
	return v
}

// TestBindMapsByName binds a stream whose columns are in another order than
// the seed's, and checks a row hashes as the seed would hash it.
func TestBindMapsByName(t *testing.T) {
	v := testValue(t)
	fields := []*querypb.Field{
		{Name: "B", Type: sqltypes.Text},
		{Name: "v", Type: sqltypes.VarChar},
		{Name: "id", Type: sqltypes.Int64},
	}
	require.NoError(t, v.Bind(fields))
	row := sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewVarChar("blob"), sqltypes.NewVarChar("x"), sqltypes.NewInt64(7)})
	require.NoError(t, v.OnRow(&binlogdatapb.RowChange{After: row}))
	require.NoError(t, v.CommitPending())

	want, err := v.hasher.Hash([]sqltypes.Value{sqltypes.NewInt64(7), sqltypes.NewVarBinary("x")})
	require.NoError(t, err)
	snap := v.Snapshot().(Snapshot)
	assert.Equal(t, want.String(), snap.Sum)
	assert.EqualValues(t, 1, snap.Rows)
	assert.Equal(t, []string{"b"}, snap.ExcludedColumns)

	// Deleting the row brings the sum back to zero.
	require.NoError(t, v.OnRow(&binlogdatapb.RowChange{Before: row}))
	require.NoError(t, v.CommitPending())
	assert.Equal(t, rowhash.Sum{}.String(), v.Snapshot().(Snapshot).Sum)
}

func TestBindRefuses(t *testing.T) {
	for name, fields := range map[string][]*querypb.Field{
		"a column fewer": {{Name: "id", Type: sqltypes.Int64}, {Name: "v", Type: sqltypes.VarChar}},
		"a column renamed": {
			{Name: "id", Type: sqltypes.Int64}, {Name: "w", Type: sqltypes.VarChar}, {Name: "b", Type: sqltypes.Blob},
		},
		"a covered column's type changed": {
			{Name: "id", Type: sqltypes.Float64}, {Name: "v", Type: sqltypes.VarChar}, {Name: "b", Type: sqltypes.Blob},
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, testValue(t).Bind(fields))
		})
	}
	// An excluded column's type doesn't matter.
	require.NoError(t, testValue(t).Bind([]*querypb.Field{
		{Name: "id", Type: sqltypes.Int64}, {Name: "v", Type: sqltypes.VarChar}, {Name: "b", Type: sqltypes.Int32},
	}))
}

// TestOnRowNeedsCoveredColumns checks a row image that lacks a covered
// column is refused, and one that lacks only an excluded column is taken.
func TestOnRowNeedsCoveredColumns(t *testing.T) {
	v := testValue(t)
	require.NoError(t, v.Bind([]*querypb.Field{
		{Name: "id", Type: sqltypes.Int64}, {Name: "v", Type: sqltypes.VarChar}, {Name: "b", Type: sqltypes.Blob},
	}))
	row := sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewVarChar("x"), sqltypes.NULL})
	bits := func(set ...int) *binlogdatapb.RowChange_Bitmap {
		var b byte
		for _, i := range set {
			b |= 1 << i
		}
		return &binlogdatapb.RowChange_Bitmap{Count: 3, Cols: []byte{b}}
	}
	require.NoError(t, v.OnRow(&binlogdatapb.RowChange{Before: row, BeforeDataColumns: bits(0, 1)}))
	require.Error(t, v.OnRow(&binlogdatapb.RowChange{Before: row, BeforeDataColumns: bits(0, 2)}))
	// An after image may leave out a column the update didn't change.
	require.NoError(t, v.OnRow(&binlogdatapb.RowChange{Before: row, After: row, AfterDataColumns: bits(0)}))
	require.Error(t, v.OnRow(&binlogdatapb.RowChange{After: row, AfterDataColumns: bits(0)}))
	v.DiscardPending()
}
