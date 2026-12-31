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

package vreplication

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/cespare/xxhash/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/capabilities"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/sqlparser"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
)

// testWritesetHash mirrors production hash logic for test assertions.
func testWritesetHash(tableName string, vals ...sqltypes.Value) uint64 {
	var d xxhash.Digest
	writesetDigestInit(&d, tableName)
	for _, v := range vals {
		writesetDigestAddValue(&d, v)
	}
	return d.Sum64()
}

func TestBuildTxnWritesetSinglePK(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	row := &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}
	change := &binlogdatapb.RowChange{After: row}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.NoError(t, err)
	expected := testWritesetHash("t1", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("1")))
	require.Equal(t, []uint64{expected}, keys)
}

func TestBuildTxnWritesetUsesBeforeAndAfter(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	beforeRow := &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}
	afterRow := &querypb.Row{Values: []byte("2"), Lengths: []int64{1}}
	change := &binlogdatapb.RowChange{Before: beforeRow, After: afterRow}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.NoError(t, err)
	require.Len(t, keys, 2)
	h1 := testWritesetHash("t1", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("1")))
	h2 := testWritesetHash("t1", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("2")))
	assert.ElementsMatch(t, []uint64{h1, h2}, keys)
}

func BenchmarkBuildTxnWriteset_NoFKRefsAvoidsPlanWideCanonicalization(b *testing.B) {
	const tableCount = 256
	tablePlans := make(map[string]*TablePlan, tableCount)
	for i := range tableCount {
		name := fmt.Sprintf("t%d", i)
		tablePlans[name] = &TablePlan{
			TargetName: name,
			Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
			PKIndices:  []bool{true},
		}
	}
	row := &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}
	events := []*binlogdatapb.VEvent{{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t0",
			RowChanges: []*binlogdatapb.RowChange{{After: row}},
		},
	}}

	b.ReportAllocs()
	for b.Loop() {
		keys, err := buildTxnWriteset(tablePlans, nil, nil, events)
		if err != nil {
			b.Fatal(err)
		}
		if len(keys) != 1 {
			b.Fatalf("unexpected key count: %d", len(keys))
		}
	}
}

func BenchmarkWritesetDigestAddFieldValue_TextAllocations(b *testing.B) {
	collationID := uint32(collations.MySQL8().LookupByName("utf8mb4_general_ci"))
	field := &querypb.Field{Name: "email", Type: querypb.Type_VARCHAR, Charset: collationID}
	value := sqltypes.NewVarChar("user@example.com   ")

	b.ReportAllocs()
	for b.Loop() {
		var d xxhash.Digest
		writesetDigestInit(&d, "emails")
		if err := writesetDigestAddFieldValue(&d, field, value); err != nil {
			b.Fatal(err)
		}
		_ = d.Sum64()
	}
}

func TestBuildTxnWritesetRejectsPartialRowImageWithoutFKRefs(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "a", Type: querypb.Type_INT64},
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "b", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{false, true, false},
	}
	change := &binlogdatapb.RowChange{
		After: &querypb.Row{Values: []byte("23"), Lengths: []int64{1, 1}},
		DataColumns: &binlogdatapb.RowChange_Bitmap{
			Count: 3,
			Cols:  []byte{0x06},
		},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.Error(t, err)
	require.Contains(t, err.Error(), "partial row image")
	require.Nil(t, keys)
	assert.NotEqual(t, []uint64{testWritesetHash("t1", sqltypes.NewInt64(3))}, keys)
}

// TestWritesetDigestAddValueDistinguishesTypesAcrossByteBoundary pins the
// invariant that the writeset type discriminator distinguishes types whose
// values modulo-256 collide. querypb.Type is a 16-bit enum and the encoding
// MUST not silently lose the high byte — otherwise two rows with conflicting
// PK values but distinct types would hash to the same key, letting truly
// conflicting transactions run in parallel and corrupt downstream apply.
func TestWritesetDigestAddValueDistinguishesTypesAcrossByteBoundary(t *testing.T) {
	// Two synthetic types whose low bytes are identical: 1 and 1+256.
	// All current named querypb.Type values stay below the collision
	// threshold, but the encoding must defend against future additions.
	v1 := sqltypes.MakeTrusted(querypb.Type(1), []byte{0x42})
	v2 := sqltypes.MakeTrusted(querypb.Type(1+256), []byte{0x42})

	var d1, d2 xxhash.Digest
	writesetDigestInit(&d1, "t")
	writesetDigestInit(&d2, "t")
	writesetDigestAddValue(&d1, v1)
	writesetDigestAddValue(&d2, v2)

	require.NotEqual(t, d1.Sum64(), d2.Sum64(), "writeset digest must distinguish types whose low byte collides")
}

// TestBuildTxnWritesetRejectsSparseAfterImageOnRelevantPKColumn covers an
// AFTER image that carries a -1 (omitted) length in a PK column without
// publishing a DataColumns bitmap. Before the fix, only BEFORE images were
// scanned for negative relevant lengths, so this case fell through to
// MakeRowTrusted and silently hashed the PK as a NULL/zero value — making the
// row collide with any other row whose AFTER image was similarly sparse.
func TestBuildTxnWritesetRejectsSparseAfterImageOnRelevantPKColumn(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "name", Type: querypb.Type_VARCHAR},
		},
		PKIndices: []bool{true, false},
	}
	// AFTER image omits the PK column (length=-1) but does not publish a
	// DataColumns bitmap — only the "name" value is present.
	change := &binlogdatapb.RowChange{
		After: &querypb.Row{Values: []byte("john"), Lengths: []int64{-1, 4}},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.Error(t, err)
	require.Contains(t, err.Error(), "partial row image")
	require.Nil(t, keys)
}

// TestBuildTxnWritesetRejectsRowImageWithExtraLengths covers the case where the
// row image carries more length entries than the plan has fields. This can
// happen if the table plan cache is stale relative to a schema that dropped a
// column. The writeset builder must fail closed instead of indexing into
// plan.Fields out of bounds (which would nil-deref in MakeRowTrusted).
func TestBuildTxnWritesetRejectsRowImageWithExtraLengths(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true},
	}
	// Row has 2 length entries, but plan only knows 1 field.
	change := &binlogdatapb.RowChange{
		After: &querypb.Row{Values: []byte("12"), Lengths: []int64{1, 1}},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.Error(t, err)
	require.Contains(t, err.Error(), "partial row image")
	require.Nil(t, keys)
}

func TestBuildTxnWritesetAllowsBeforeImageWithNullValue(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "nullable_col", Type: querypb.Type_VARCHAR},
		},
		PKIndices: []bool{true, false},
	}
	change := &binlogdatapb.RowChange{
		Before: &querypb.Row{Values: []byte("1"), Lengths: []int64{1, -1}},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.NoError(t, err)
	expected := testWritesetHash("t1", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("1")))
	require.Equal(t, []uint64{expected}, keys)
}

// TestBuildTxnWritesetRejectsSparseBeforeImageOnRelevantFKColumn pins the
// fail-closed boundary: a -1 length on a NOT NULL FK column cannot be a
// legitimate NULL, so it must mean the column was omitted from the image, and
// the txn must be forced onto the serial path.
func TestBuildTxnWritesetRejectsSparseBeforeImageOnRelevantFKColumn(t *testing.T) {
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_id", Type: querypb.Type_INT64, Flags: uint32(querypb.MySqlFlag_NOT_NULL_FLAG)},
			{Name: "val", Type: querypb.Type_VARCHAR},
		},
		PKIndices: []bool{true, false, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}
	change := &binlogdatapb.RowChange{
		Before: &querypb.Row{
			Lengths: []int64{1, -1, 3},
			Values:  []byte("5aaa"),
		},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(
		map[string]*TablePlan{"child": childPlan},
		fkRefs,
		buildParentFKRefs(fkRefs),
		[]*binlogdatapb.VEvent{vevent},
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "partial row image")
	require.Nil(t, keys)
}

// TestBuildTxnWritesetAllowsNullNullableFKColumn covers a NULL value in a
// nullable FK column of a full row image: the -1 length there is a legitimate
// NULL, not a partial image, and a NULL FK is unenforced by MySQL so it
// creates no dependency edge. Forcing serialization for it would push every
// transaction touching a NULL FK onto the serial path, and nullable FKs are
// common in the schemas this feature targets.
func TestBuildTxnWritesetAllowsNullNullableFKColumn(t *testing.T) {
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64, Flags: uint32(querypb.MySqlFlag_NOT_NULL_FLAG)},
			{Name: "parent_id", Type: querypb.Type_INT64},
			{Name: "val", Type: querypb.Type_VARCHAR},
		},
		PKIndices: []bool{true, false, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}
	// Full row image: parent_id is NULL, not omitted.
	change := &binlogdatapb.RowChange{
		After: &querypb.Row{
			Lengths: []int64{1, -1, 3},
			Values:  []byte("5aaa"),
		},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(
		map[string]*TablePlan{"child": childPlan},
		fkRefs,
		buildParentFKRefs(fkRefs),
		[]*binlogdatapb.VEvent{vevent},
	)
	require.NoError(t, err)
	// The identity key only: a NULL FK references nothing, so no FK edge.
	expected := testWritesetHash("child", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("5")))
	require.Equal(t, []uint64{expected}, keys)
}

// TestBuildTxnWritesetAllowsNullableFKNullInBeforeImage covers an UPDATE that
// sets a previously NULL nullable FK: the before image's NULL emits no FK
// edge, while the after image's value still conflicts with the parent row.
func TestBuildTxnWritesetAllowsNullableFKNullInBeforeImage(t *testing.T) {
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64, Flags: uint32(querypb.MySqlFlag_NOT_NULL_FLAG)},
			{Name: "parent_id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}
	change := &binlogdatapb.RowChange{
		Before: &querypb.Row{Lengths: []int64{1, -1}, Values: []byte("5")},
		After:  &querypb.Row{Lengths: []int64{1, 2}, Values: []byte("542")},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(
		map[string]*TablePlan{"child": childPlan},
		fkRefs,
		buildParentFKRefs(fkRefs),
		[]*binlogdatapb.VEvent{vevent},
	)
	require.NoError(t, err)
	childPKHash := testWritesetHash("child", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("5")))
	parentFKHash := testWritesetHash("parent", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("42")))
	assert.ElementsMatch(t, []uint64{childPKHash, parentFKHash}, keys)
}

// TestBuildTxnWritesetAllowsNullNullableParentReferencedColumn covers the
// parent side of the same rule: a NULL in a nullable referenced column (a
// nullable unique key) cannot be matched by any child FK, so it emits no
// parent-side FK edge and must not force serialization.
func TestBuildTxnWritesetAllowsNullNullableParentReferencedColumn(t *testing.T) {
	parentPlan := &TablePlan{
		TargetName: "parent",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64, Flags: uint32(querypb.MySqlFlag_NOT_NULL_FLAG)},
			{Name: "alt_id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_alt_id"}, ReferencedColumnNames: []string{"alt_id"}}},
	}
	// Full row image on the parent: alt_id is NULL, not omitted.
	change := &binlogdatapb.RowChange{
		After: &querypb.Row{Lengths: []int64{2, -1}, Values: []byte("42")},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "parent", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(
		map[string]*TablePlan{"parent": parentPlan},
		fkRefs,
		buildParentFKRefs(fkRefs),
		[]*binlogdatapb.VEvent{vevent},
	)
	require.NoError(t, err)
	// The identity key only: no child FK can reference a NULL unique value.
	expected := testWritesetHash("parent", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("42")))
	require.Equal(t, []uint64{expected}, keys)
}

func TestBuildTxnWritesetAllowsCaseOnlyFKColumnNameMismatch(t *testing.T) {
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "ID", Type: querypb.Type_INT64},
			{Name: "PARENT_ID", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}
	change := &binlogdatapb.RowChange{
		After: &querypb.Row{Values: []byte("12"), Lengths: []int64{1, 1}},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(
		map[string]*TablePlan{"child": childPlan},
		fkRefs,
		buildParentFKRefs(fkRefs),
		[]*binlogdatapb.VEvent{vevent},
	)
	require.NoError(t, err)
	require.Len(t, keys, 2)
}

func TestBuildTxnWritesetAllowsMixedCaseFKColumnNameMismatch(t *testing.T) {
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "ID", Type: querypb.Type_INT64},
			{Name: "PARENT_ID", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"Parent_ID"}, ReferencedColumnNames: []string{"ID"}}},
	}
	change := &binlogdatapb.RowChange{
		After: &querypb.Row{Values: []byte("12"), Lengths: []int64{1, 1}},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(
		map[string]*TablePlan{"child": childPlan},
		fkRefs,
		buildParentFKRefs(fkRefs),
		[]*binlogdatapb.VEvent{vevent},
	)
	require.NoError(t, err)
	require.Len(t, keys, 2)
}

func TestBuildTxnWritesetAllowsFullRowImageWithNullValue(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "nullable_col", Type: querypb.Type_VARCHAR},
		},
		PKIndices: []bool{true, false},
	}
	change := &binlogdatapb.RowChange{
		After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1, -1}},
	}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.NoError(t, err)
	expected := testWritesetHash("t1", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("1")))
	require.Equal(t, []uint64{expected}, keys)
}

// TestBuildTxnWritesetNoPK pins that a table plan with no usable identity
// (no PK columns and no identity columns) fails closed instead of silently
// contributing zero keys. Silent no-keys would be a correctness hole: in a
// transaction that also touches keyed tables, the writeset would be
// non-empty, the scheduler would use writeset-only conflict detection, and
// this table's rows would race with no conflict tracking at all.
// buildColInfoMap's PK -> PK-equivalent -> all-columns fallback should make
// this unreachable for real tables, but the writeset builder must not rely
// on that staying true.
func TestBuildTxnWritesetNoPK(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{false},
	}
	row := &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}
	change := &binlogdatapb.RowChange{After: row}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no usable writeset identity")
	require.Nil(t, keys)
	// The error must route the transaction to the serial path, not fail the
	// workflow: over-serialization is safe, a bricked workflow is not.
	require.True(t, writesetErrorForcesSerialization(err))
}

func TestBuildTxnWritesetFailsClosedWithoutUsableIdentity(t *testing.T) {
	plan := &TablePlan{
		TargetName:      "t1",
		Fields:          []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		IdentityColumns: []string{"id"},
	}
	row := &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}
	change := &binlogdatapb.RowChange{After: row}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no usable writeset identity")
	require.Nil(t, keys)
	require.True(t, writesetErrorForcesSerialization(err), "missing identity must serialize the txn, not fail the workflow")
}

// TestBuildTxnWritesetUnknownCollationForcesSerialization covers a streamed
// text field whose collation the hasher does not know: no faithful digest
// exists, but serial row application does not need one, so the error must
// route the transaction to the serial path rather than fail the workflow.
func TestBuildTxnWritesetUnknownCollationForcesSerialization(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		// A collation ID the hasher's registry does not know.
		Fields:    []*querypb.Field{{Name: "id", Type: querypb.Type_VARCHAR, Charset: 9999}},
		PKIndices: []bool{true},
	}
	row := &querypb.Row{Values: []byte("a"), Lengths: []int64{1}}
	change := &binlogdatapb.RowChange{After: row}
	rowEvent := &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown collation")
	require.Nil(t, keys)
	require.True(t, writesetErrorForcesSerialization(err), "an unknown streamed collation must serialize the txn, not fail the workflow")
}

func TestWritesetKeysForChangeMissingPlan(t *testing.T) {
	keySet := map[uint64]struct{}{}
	err := writesetKeysForChange(nil, "t1", nil, nil, keySet)
	require.NoError(t, err)
	require.Empty(t, keySet)
}

func TestWritesetKeysForChangeMultiplePK(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "name", Type: querypb.Type_VARCHAR},
		},
		PKIndices: []bool{true, true},
	}
	row := &querypb.Row{Values: []byte("1foo"), Lengths: []int64{1, 3}}
	afterVals := sqltypes.MakeRowTrusted(plan.Fields, row)
	keySet := map[uint64]struct{}{}
	err := writesetKeysForChange(plan, "t1", nil, afterVals, keySet)
	require.NoError(t, err)
	require.Len(t, keySet, 1)
	expected := testWritesetHash("t1",
		sqltypes.MakeTrusted(querypb.Type_INT64, []byte("1")),
		sqltypes.MakeTrusted(querypb.Type_VARCHAR, []byte("foo")),
	)
	_, ok := keySet[expected]
	require.True(t, ok)
}

func TestWritesetKeysForChangeCompositeBinaryPKValuesDoNotAlias(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id1", Type: querypb.Type_VARBINARY},
			{Name: "id2", Type: querypb.Type_VARBINARY},
		},
		PKIndices: []bool{true, true},
	}
	valueType := querypb.Type_VARBINARY
	typeByte := byte(valueType)
	firstTuple := []sqltypes.Value{
		sqltypes.MakeTrusted(querypb.Type_VARBINARY, []byte{'a'}),
		sqltypes.MakeTrusted(querypb.Type_VARBINARY, []byte{'x', ',', typeByte, 'y'}),
	}
	secondTuple := []sqltypes.Value{
		sqltypes.MakeTrusted(querypb.Type_VARBINARY, []byte{'a', ',', typeByte, 'x'}),
		sqltypes.MakeTrusted(querypb.Type_VARBINARY, []byte{'y'}),
	}
	keySet := map[uint64]struct{}{}

	require.NoError(t, writesetKeysForChange(plan, "t1", nil, firstTuple, keySet))
	require.NoError(t, writesetKeysForChange(plan, "t1", nil, secondTuple, keySet))
	require.Len(t, keySet, 2)
}

func TestWritesetKeysForChangeUsesMakeRowTrusted(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	row := &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}
	afterVals := sqltypes.MakeRowTrusted(plan.Fields, row)
	keySet := map[uint64]struct{}{}
	err := writesetKeysForChange(plan, "t1", nil, afterVals, keySet)
	require.NoError(t, err)
	require.Len(t, keySet, 1)
	expected := testWritesetHash("t1", sqltypes.MakeRowTrusted(plan.Fields, row)[0])
	_, ok := keySet[expected]
	require.True(t, ok)
}

type stubDBClient struct {
	result *sqltypes.Result
	err    error
	// fkRules and fkRulesErr are what the query for foreign keys' referential
	// rules returns.
	fkRules    *sqltypes.Result
	fkRulesErr error
}

func (s *stubDBClient) DBName() string  { return "db" }
func (s *stubDBClient) Connect() error  { return nil }
func (s *stubDBClient) Begin() error    { return nil }
func (s *stubDBClient) Commit() error   { return nil }
func (s *stubDBClient) Rollback() error { return nil }
func (s *stubDBClient) Close()          {}
func (s *stubDBClient) IsClosed() bool  { return false }
func (s *stubDBClient) ExecuteFetch(query string, maxrows int) (*sqltypes.Result, error) {
	if strings.Contains(query, "information_schema.REFERENTIAL_CONSTRAINTS") {
		return s.fkRules, s.fkRulesErr
	}
	if s.err != nil {
		return nil, s.err
	}
	return s.result, nil
}

func (s *stubDBClient) ExecuteFetchMulti(query string, maxrows int) ([]*sqltypes.Result, error) {
	if s.err != nil {
		return nil, s.err
	}
	return []*sqltypes.Result{s.result}, nil
}

func (s *stubDBClient) SupportsCapability(capability capabilities.FlavorCapability) (bool, error) {
	return false, nil
}

func TestWritesetKeysForChangePKOutOfRange(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "other", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true, true},
	}
	row := &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}
	afterVals := sqltypes.MakeRowTrusted(plan.Fields[:1], row)
	keySet := map[uint64]struct{}{}
	err := writesetKeysForChange(plan, "t1", nil, afterVals, keySet)
	require.Error(t, err)
}

func TestQueryFKRefs(t *testing.T) {
	stats := binlogplayer.NewStats()
	stats.VReplicationLagGauges.Stop()
	t.Cleanup(stats.Stop)

	qr := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"TABLE_NAME|CONSTRAINT_NAME|COLUMN_NAME|REFERENCED_TABLE_NAME|REFERENCED_COLUMN_NAME|CHILD_DATA_TYPE|CHILD_CHARACTER_SET_NAME|CHILD_COLLATION_NAME|CHILD_COLUMN_TYPE|PARENT_DATA_TYPE|PARENT_CHARACTER_SET_NAME|PARENT_COLLATION_NAME|PARENT_COLUMN_TYPE|COLLATION_ID",
			"varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|int64",
		),
		"child|fk_child_parent|parent_id|parent|id|int|||int|int|||int|0",
		// One column pair that hashes apart flags the whole constraint.
		"child|fk_child_parent|parent_id2|parent|id2|datetime|||datetime(3)|datetime|||datetime(6)|0",
		"other|fk_other_parent|parent_id|parent|id|int|||int|int|||int|0",
		// The rules only have its name on another table. That must not drop the
		// constraint itself, or give it that table's rules.
		"unread|fk_unread_parent|parent_id|parent|id|int|||int|int|||int|0",
	)
	fkRules := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("TABLE_NAME|CONSTRAINT_NAME|DELETE_RULE|UPDATE_RULE", "varchar|varchar|varchar|varchar"),
		"child|fk_child_parent|cascade|NO ACTION",
		"other|fk_other_parent|NO ACTION|RESTRICT",
		"other|fk_unread_parent|NO ACTION|NO ACTION",
	)
	client := newVDBClient(&stubDBClient{result: qr, fkRules: fkRules}, stats, 100)
	refs, err := queryFKRefs(client, "db")
	require.NoError(t, err)
	require.Len(t, refs, 3)
	require.Len(t, refs["child"], 1)
	require.Equal(t, "parent", refs["child"][0].ParentTable)
	require.Equal(t, []string{"parent_id", "parent_id2"}, refs["child"][0].ChildColumnNames)
	require.Equal(t, []string{"id", "id2"}, refs["child"][0].ReferencedColumnNames)
	require.Equal(t, "CASCADE", refs["child"][0].DeleteRule)
	require.Equal(t, "NO ACTION", refs["child"][0].UpdateRule)
	require.Equal(t, "NO ACTION", refs["other"][0].DeleteRule)
	require.Equal(t, "RESTRICT", refs["other"][0].UpdateRule)
	require.Len(t, refs["unread"], 1)
	require.Empty(t, refs["unread"][0].DeleteRule)
	require.Empty(t, refs["unread"][0].UpdateRule)
	require.True(t, refs["child"][0].HashIncompatible)
	require.False(t, refs["other"][0].HashIncompatible)
}

func TestBuildCascadeUnsafeTables(t *testing.T) {
	edge := func(parent, deleteRule, updateRule string) fkConstraintRef {
		return fkConstraintRef{
			ParentTable:           parent,
			ChildColumnNames:      []string{"fk"},
			ReferencedColumnNames: []string{"id"},
			DeleteRule:            deleteRule,
			UpdateRule:            updateRule,
		}
	}
	tcases := []struct {
		name     string
		fkRefs   map[string][]fkConstraintRef
		triggers map[string]string
		want     []string
		// wantReasons is why tables serialize when it isn't only a foreign key.
		wantReasons map[string]string
	}{
		{
			name: "no FKs or triggers",
		},
		{
			// A trigger can touch any row. Its table serializes with everything,
			// so b and c don't have to, whichever of them it writes to.
			name: "a trigger marks its table only",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "NO ACTION", "RESTRICT")},
			},
			triggers:    map[string]string{"a": "a_ad, a_ai"},
			want:        []string{"a"},
			wantReasons: map[string]string{"a": writesetReasonTriggers + "a_ad, a_ai"},
		},
		{
			name: "a table with a cascade and a trigger has both reasons",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "CASCADE", "NO ACTION")},
			},
			triggers: map[string]string{"a": "a_ad", "c": "c_bu"},
			want:     []string{"a", "c"},
			wantReasons: map[string]string{
				"a": writesetReasonCascadeUnsafe + "; " + writesetReasonTriggers + "a_ad",
				"c": writesetReasonTriggers + "c_bu",
			},
		},
		{
			// b references a with CASCADE: the child/parent FK writeset keys
			// only cover child rows under the SAME parent value. The cascade
			// implicitly deletes (or rewrites, for SET NULL) b rows whose PK
			// and unique-secondary values never appear in a's row events, so
			// a later child txn under a different parent can claim a freed
			// value with no shared writeset key — an order-dependent
			// duplicate-key failure. The parent must force-serialize.
			name: "single-level cascade marks the parent",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "CASCADE", "NO ACTION")},
			},
			want: []string{"a"},
		},
		{
			// c -> b -> a, both edges CASCADE: both cascading parents are
			// unsafe — a's cascade also reaches c transitively, and each
			// parent's direct cascade frees child PK/unique values invisible
			// to its writeset.
			name: "two-level cascade marks both parents",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "CASCADE", "NO ACTION")},
				"c": {edge("b", "CASCADE", "NO ACTION")},
			},
			want: []string{"a", "b"},
		},
		{
			// The grandchild edge's rule doesn't matter: even RESTRICT makes
			// InnoDB inspect/lock c when the cascade deletes b rows.
			name: "cascade into a child that has a RESTRICT child",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "CASCADE", "NO ACTION")},
				"c": {edge("b", "RESTRICT", "RESTRICT")},
			},
			want: []string{"a"},
		},
		{
			name: "restrict-only chain stays parallel",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "NO ACTION", "RESTRICT")},
				"c": {edge("b", "RESTRICT", "NO ACTION")},
			},
		},
		{
			name: "set null on the mid edge is treated like cascade",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "SET NULL", "NO ACTION")},
				"c": {edge("b", "NO ACTION", "NO ACTION")},
			},
			want: []string{"a"},
		},
		{
			name: "cascade on update only marks the parent",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "NO ACTION", "CASCADE")},
			},
			want: []string{"a"},
		},
		{
			// Unreadable rules fail closed.
			name: "unknown rule is treated as cascading",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "", "")},
				"c": {edge("b", "NO ACTION", "NO ACTION")},
			},
			want: []string{"a"},
		},
		{
			// The FK keys of a hash-incompatible constraint cannot be trusted
			// to conflict, so both of its tables serialize, whatever the rules.
			name: "hash-incompatible FK marks the child and the parent",
			fkRefs: map[string][]fkConstraintRef{
				"b": {func() fkConstraintRef {
					ref := edge("a", "NO ACTION", "NO ACTION")
					ref.HashIncompatible = true
					return ref
				}()},
				"c": {edge("b", "RESTRICT", "NO ACTION")},
			},
			want: []string{"a", "b"},
		},
		{
			name: "three-level cascade marks every cascading parent",
			fkRefs: map[string][]fkConstraintRef{
				"b": {edge("a", "CASCADE", "NO ACTION")},
				"c": {edge("b", "CASCADE", "NO ACTION")},
				"d": {edge("c", "CASCADE", "NO ACTION")},
			},
			want: []string{"a", "b", "c"},
		},
	}
	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			got := buildCascadeUnsafeTables(tcase.fkRefs, tcase.triggers)
			require.Len(t, got, len(tcase.want))
			for _, table := range tcase.want {
				wantReason, ok := tcase.wantReasons[table]
				if !ok {
					wantReason = writesetReasonCascadeUnsafe
				}
				assert.Equal(t, wantReason, got[table], table)
			}
		})
	}
}

func TestQueryFKRefsError(t *testing.T) {
	stats := binlogplayer.NewStats()
	stats.VReplicationLagGauges.Stop()
	t.Cleanup(stats.Stop)

	client := newVDBClient(&stubDBClient{err: assert.AnError}, stats, 100)
	refs, err := queryFKRefs(client, "db")
	require.Error(t, err)
	require.Nil(t, refs)

	// Reading the referential rules fails after the foreign keys were read.
	fkRow := make([]sqltypes.Value, 14)
	client = newVDBClient(&stubDBClient{
		result:     &sqltypes.Result{Rows: [][]sqltypes.Value{fkRow}},
		fkRulesErr: assert.AnError,
	}, stats, 100)
	refs, err = queryFKRefs(client, "db")
	require.EqualError(t, err, "queryFKRules: "+assert.AnError.Error())
	require.Nil(t, refs)
}

// TestLoadCrossTableDependenciesTriggerError checks that a failure to read the
// triggers is returned, and doesn't replace the metadata read before.
func TestLoadCrossTableDependenciesTriggerError(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	oldRefs := map[string][]fkConstraintRef{"child": {{ParentTable: "parent"}}}
	oldUnsafe := map[string]string{"parent": writesetReasonCascadeUnsafe}
	vp.fkRefs = oldRefs
	vp.cascadeUnsafeTables = oldUnsafe
	mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
	vp.vr.mysqld = &stubMysqld{triggersErr: assert.AnError}

	err := vp.loadCrossTableDependencies(t.Context())
	require.EqualError(t, err, "queryTriggers: "+assert.AnError.Error())
	assert.Equal(t, oldRefs, vp.fkRefs)
	assert.Equal(t, oldUnsafe, vp.cascadeUnsafeTables)
}

// TestRefreshTriggers checks that reading the triggers again replaces the ones
// known before, keeps the tables that a foreign key makes unsafe, and changes
// nothing when the read fails.
func TestRefreshTriggers(t *testing.T) {
	triggerRows := func(rows ...string) *sqltypes.Result {
		return sqltypes.MakeTestResult(sqltypes.MakeTestFields("table_name|names", "varchar|varchar"), rows...)
	}
	const oldTrigger, newTrigger = writesetReasonTriggers + "old_bi", writesetReasonTriggers + "new_bi"
	testCases := []struct {
		name            string
		mysqld          *stubMysqld
		wantUnsafe      map[string]string
		wantHasTriggers bool
	}{{
		name:            "trigger added and another dropped",
		mysqld:          &stubMysqld{triggers: triggerRows("t_new|new_bi")},
		wantUnsafe:      map[string]string{"parent": writesetReasonCascadeUnsafe, "t_new": newTrigger},
		wantHasTriggers: true,
	}, {
		name:       "last trigger dropped",
		mysqld:     &stubMysqld{},
		wantUnsafe: map[string]string{"parent": writesetReasonCascadeUnsafe},
	}, {
		name:            "read fails",
		mysqld:          &stubMysqld{triggersErr: assert.AnError},
		wantUnsafe:      map[string]string{"parent": writesetReasonCascadeUnsafe, "t_old": oldTrigger},
		wantHasTriggers: true,
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			vp, _ := testVPlayer(t)
			vp.fkRefs = map[string][]fkConstraintRef{"child": {{ParentTable: "parent", DeleteRule: "CASCADE"}}}
			vp.cascadeUnsafeTables = map[string]string{"parent": writesetReasonCascadeUnsafe, "t_old": oldTrigger}
			vp.targetHasTriggers = true
			vp.vr.mysqld = tc.mysqld

			vp.refreshTriggers(t.Context())
			assert.Equal(t, tc.wantUnsafe, vp.cascadeUnsafeTables)
			assert.Equal(t, tc.wantHasTriggers, vp.targetHasTriggers)
		})
	}
}

type maxRowsAssertingDBClient struct {
	result      *sqltypes.Result
	err         error
	assertQuery func(query string)
	assertRows  func(maxrows int) error
}

func (m *maxRowsAssertingDBClient) DBName() string  { return "db" }
func (m *maxRowsAssertingDBClient) Connect() error  { return nil }
func (m *maxRowsAssertingDBClient) Begin() error    { return nil }
func (m *maxRowsAssertingDBClient) Commit() error   { return nil }
func (m *maxRowsAssertingDBClient) Rollback() error { return nil }
func (m *maxRowsAssertingDBClient) Close()          {}
func (m *maxRowsAssertingDBClient) IsClosed() bool  { return false }
func (m *maxRowsAssertingDBClient) ExecuteFetch(query string, maxrows int) (*sqltypes.Result, error) {
	if m.assertQuery != nil {
		m.assertQuery(query)
	}
	if m.assertRows != nil {
		if err := m.assertRows(maxrows); err != nil {
			return nil, err
		}
	}
	if m.err != nil {
		return nil, m.err
	}
	return m.result, nil
}

func (m *maxRowsAssertingDBClient) ExecuteFetchMulti(query string, maxrows int) ([]*sqltypes.Result, error) {
	qr, err := m.ExecuteFetch(query, maxrows)
	if err != nil {
		return nil, err
	}
	return []*sqltypes.Result{qr}, nil
}

func (m *maxRowsAssertingDBClient) SupportsCapability(capability capabilities.FlavorCapability) (bool, error) {
	return false, nil
}

func TestQueryFKRefsFetchesAllRows(t *testing.T) {
	stats := binlogplayer.NewStats()
	stats.VReplicationLagGauges.Stop()
	t.Cleanup(stats.Stop)

	qr := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"TABLE_NAME|CONSTRAINT_NAME|COLUMN_NAME|REFERENCED_TABLE_NAME|REFERENCED_COLUMN_NAME|CHILD_DATA_TYPE|CHILD_CHARACTER_SET_NAME|CHILD_COLLATION_NAME|CHILD_COLUMN_TYPE|PARENT_DATA_TYPE|PARENT_CHARACTER_SET_NAME|PARENT_COLLATION_NAME|PARENT_COLUMN_TYPE|COLLATION_ID",
			"varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|varchar|int64",
		),
		"child|fk_child_parent|parent_id|parent|id|int|||int|int|||int|0",
	)
	var fkRulesQueries int
	client := newVDBClient(&maxRowsAssertingDBClient{
		result: qr,
		assertQuery: func(query string) {
			if strings.Contains(query, "FROM information_schema.REFERENTIAL_CONSTRAINTS") {
				fkRulesQueries++
				// Another database can have a foreign key with the same names.
				require.Contains(t, query, "WHERE CONSTRAINT_SCHEMA = 'db'")
				return
			}
			require.NotContains(t, query, "REFERENTIAL_CONSTRAINTS")
			require.Contains(t, query, "JOIN information_schema.COLUMNS child_cols")
			require.Contains(t, query, "JOIN information_schema.COLUMNS parent_cols")
			require.NotContains(t, query, "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA")
		},
		assertRows: func(maxrows int) error {
			if maxrows != -1 {
				return fmt.Errorf("expected fetch-all maxrows, got %d", maxrows)
			}
			return nil
		},
	}, stats, 100)

	refs, err := queryFKRefs(client, "db")
	require.NoError(t, err)
	require.Len(t, refs["child"], 1)
	require.Equal(t, "parent", refs["child"][0].ParentTable)
	require.Equal(t, []string{"parent_id"}, refs["child"][0].ChildColumnNames)
	require.Equal(t, []string{"id"}, refs["child"][0].ReferencedColumnNames)
	require.Equal(t, 1, fkRulesQueries)
}

// partialPlansDBClient records the most partial plans that MySQL considered
// for any of its queries.
type partialPlansDBClient struct {
	*realDBClient
	partialPlansMax int
}

func (dbc *partialPlansDBClient) ExecuteFetch(query string, maxrows int) (*sqltypes.Result, error) {
	qr, err := dbc.realDBClient.ExecuteFetch(query, maxrows)
	if err != nil {
		return nil, err
	}
	status, err := dbc.realDBClient.ExecuteFetch("show session status like 'Last_query_partial_plans'", 1)
	if err != nil {
		return nil, err
	}
	if len(status.Rows) != 1 {
		return nil, fmt.Errorf("got %d rows for Last_query_partial_plans, want 1", len(status.Rows))
	}
	partialPlans, err := strconv.Atoi(status.Rows[0][1].ToString())
	if err != nil {
		return nil, err
	}
	dbc.partialPlansMax = max(dbc.partialPlansMax, partialPlans)
	return qr, nil
}

// TestQueryFKRefsFlagsHashIncompatibleFKColumnDefinitions checks, against the
// real information_schema, which FK column pairs that MySQL accepts are
// flagged HashIncompatible: a pair hashes alike only if every pair of values
// the FK check treats as equal gets the same writeset digest. queryFKRefs
// reads every FK in the database, so none of them may fail it. It also checks
// the referential rules, and that MySQL plans the queries quickly, because the
// stream waits for them.
func TestQueryFKRefsFlagsHashIncompatibleFKColumnDefinitions(t *testing.T) {
	type tcase struct {
		name             string
		childType        string
		parentType       string
		hashIncompatible bool
	}
	tcases := []tcase{
		{name: "boolean to tinyint", childType: "tinyint(1)", parentType: "tinyint"},
		{name: "zerofill", childType: "int unsigned", parentType: "int unsigned zerofill"},
		{name: "varbinary lengths", childType: "varbinary(16)", parentType: "varbinary(32)"},
		{name: "char to varchar, pad space", childType: "char(16) collate utf8mb4_general_ci", parentType: "varchar(32) collate utf8mb4_general_ci"},
		{name: "enum same members", childType: "enum('x','y')", parentType: "enum('x','y')"},
		// The FK check matches child 'y' (index 1) to parent 'x' (index 1).
		{name: "enum member order", childType: "enum('y','x')", parentType: "enum('x','y')", hashIncompatible: true},
		// The FK check matches child 'A' to parent 'a' (the same index).
		{name: "enum member case", childType: "enum('A','B')", parentType: "enum('a','b')", hashIncompatible: true},
		{name: "set member case", childType: "set('X','Y')", parentType: "set('x','y')", hashIncompatible: true},
		{name: "datetime precision", childType: "datetime(3)", parentType: "datetime(6)", hashIncompatible: true},
		{name: "binary to varbinary", childType: "binary(16)", parentType: "varbinary(16)", hashIncompatible: true},
		{name: "decimal sign", childType: "decimal(10,2)", parentType: "decimal(10,2) unsigned", hashIncompatible: true},
	}
	// MySQL 5.7 has no NO PAD collations.
	if env.DBMajorVersion >= 8 {
		tcases = append(tcases,
			tcase{name: "varchar lengths", childType: "varchar(16) collate utf8mb4_0900_ai_ci", parentType: "varchar(32) collate utf8mb4_0900_ai_ci"},
			// Under NO PAD the FK check matches a char child 'a' to a
			// varchar parent 'a ', and a varchar child 'a' plus padding to a
			// char parent 'a', while the digest keeps trailing spaces.
			tcase{name: "char to varchar, no pad", childType: "char(16) collate utf8mb4_0900_ai_ci", parentType: "varchar(32) collate utf8mb4_0900_ai_ci", hashIncompatible: true},
			tcase{name: "varchar to char, no pad", childType: "varchar(32) collate utf8mb4_0900_ai_ci", parentType: "char(16) collate utf8mb4_0900_ai_ci", hashIncompatible: true},
		)
	}
	var creates, drops []string
	for i, tcase := range tcases {
		parent, child := fmt.Sprintf("fk_hash_p%d", i), fmt.Sprintf("fk_hash_c%d", i)
		creates = append(creates,
			fmt.Sprintf("create table %s.%s (id %s primary key)", vrepldb, parent, tcase.parentType),
			fmt.Sprintf("create table %s.%s (id int primary key, pid %s, foreign key (pid) references %s(id) "+
				"on delete cascade on update restrict)", vrepldb, child, tcase.childType, parent),
		)
		drops = append(drops, "drop table if exists "+vrepldb+"."+child, "drop table if exists "+vrepldb+"."+parent)
	}
	execStatements(t, creates)
	t.Cleanup(func() { execStatements(t, drops) })

	db := &partialPlansDBClient{realDBClient: &realDBClient{nolog: true}}
	require.NoError(t, db.Connect())
	t.Cleanup(db.Close)
	stats := binlogplayer.NewStats()
	stats.VReplicationLagGauges.Stop()
	t.Cleanup(stats.Stop)

	refs, err := queryFKRefs(newVDBClient(db, stats, 100), vrepldb)
	require.NoError(t, err)
	// With the rules joined in, MySQL 8.0 and 8.4 consider hundreds of thousands
	// of partial plans for these tables, and a few thousand without.
	assert.Less(t, db.partialPlansMax, 50_000, "MySQL must not search long for a join order")
	for i, tcase := range tcases {
		childRefs := refs[fmt.Sprintf("fk_hash_c%d", i)]
		require.Len(t, childRefs, 1, tcase.name)
		assert.Equal(t, tcase.hashIncompatible, childRefs[0].HashIncompatible, tcase.name)
		assert.Equal(t, "CASCADE", childRefs[0].DeleteRule, tcase.name)
		assert.Equal(t, "RESTRICT", childRefs[0].UpdateRule, tcase.name)
	}
}

func TestBuildTxnWritesetMissingTablePlan(t *testing.T) {
	rowEvent := &binlogdatapb.RowEvent{
		TableName: "missing",
		RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}},
		}},
	}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(map[string]*TablePlan{}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.Error(t, err)
	require.Nil(t, keys)
}

func TestBuildTxnWritesetNoRows(t *testing.T) {
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_BEGIN}
	keys, err := buildTxnWriteset(map[string]*TablePlan{}, nil, nil, []*binlogdatapb.VEvent{vevent})
	require.NoError(t, err)
	require.Nil(t, keys)
}

func TestWritesetKeysForFKRefMissingColumn(t *testing.T) {
	ref := &fkConstraintRef{ParentTable: "parent", ChildColumnNames: []string{"missing"}, ReferencedColumnNames: []string{"id"}}
	fieldIdx := map[string]int{"id": 0}
	vals := []sqltypes.Value{sqltypes.NewInt64(1)}
	keySet := map[uint64]struct{}{}
	// When an FK column is missing from the streamed fields, the function
	// should return an error (fail closed) instead of silently dropping the edge.
	err := writesetKeysForFKRef(ref, []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, fieldIdx, nil, vals, keySet)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not in streamed fields")
	require.Empty(t, keySet)
}

func TestWritesetKeysForFKRef(t *testing.T) {
	// Child table has columns: id (PK), parent_id (FK -> parent.id)
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	ref := &fkConstraintRef{
		ParentTable:      "parent",
		ChildColumnNames: []string{"parent_id"},
	}
	// child row: id=5, parent_id=42
	row := &querypb.Row{Values: []byte("542"), Lengths: []int64{1, 2}}
	afterVals := sqltypes.MakeRowTrusted(childPlan.Fields, row)
	// Build fieldIdx once per table, as buildTxnWriteset now does.
	fieldIdx := make(map[string]int, len(childPlan.Fields))
	for i, f := range childPlan.Fields {
		fieldIdx[f.Name] = i
	}
	keySet := map[uint64]struct{}{}
	writesetKeysForFKRef(ref, childPlan.Fields, fieldIdx, nil, afterVals, keySet)
	require.Len(t, keySet, 1)
	expected := testWritesetHash("parent", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("42")))
	_, ok := keySet[expected]
	require.True(t, ok)

	// An update of the FK column must emit keys for both the old and the new
	// referenced value.
	keySet = map[uint64]struct{}{}
	beforeVals := sqltypes.MakeRowTrusted(childPlan.Fields, row)
	afterVals = sqltypes.MakeRowTrusted(childPlan.Fields, &querypb.Row{Values: []byte("543"), Lengths: []int64{1, 2}})
	require.NoError(t, writesetKeysForFKRef(ref, childPlan.Fields, fieldIdx, beforeVals, afterVals, keySet))
	assert.Equal(t, map[uint64]struct{}{
		testWritesetHash("parent", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("42"))): {},
		testWritesetHash("parent", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("43"))): {},
	}, keySet)
}

func TestBuildTxnWritesetWithFKRefs(t *testing.T) {
	// Parent table: parent(id PK)
	parentPlan := &TablePlan{
		TargetName: "parent",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	// Child table: child(id PK, parent_id FK -> parent.id)
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {
			{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}},
		},
	}
	parentRefs := buildParentFKRefs(fkRefs)
	tablePlans := map[string]*TablePlan{
		"parent": parentPlan,
		"child":  childPlan,
	}

	// Parent insert: id=42
	parentRow := &querypb.Row{Values: []byte("42"), Lengths: []int64{2}}
	parentChange := &binlogdatapb.RowChange{After: parentRow}
	parentEvent := &binlogdatapb.VEvent{
		Type:     binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "parent", RowChanges: []*binlogdatapb.RowChange{parentChange}},
	}

	// Child insert: id=5, parent_id=42
	childRow := &querypb.Row{Values: []byte("542"), Lengths: []int64{1, 2}}
	childChange := &binlogdatapb.RowChange{After: childRow}
	childEvent := &binlogdatapb.VEvent{
		Type:     binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{childChange}},
	}

	// Build writeset for parent txn
	parentKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{parentEvent})
	require.NoError(t, err)
	parentHash := testWritesetHash("parent", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("42")))
	require.Equal(t, []uint64{parentHash}, parentKeys)

	// Build writeset for child txn — should have both child PK hash and parent FK ref hash
	childKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{childEvent})
	require.NoError(t, err)
	require.Len(t, childKeys, 2)
	childPKHash := testWritesetHash("child", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("5")))
	assert.ElementsMatch(t, []uint64{childPKHash, parentHash}, childKeys)

	// The parent hash appears in both writesets — this creates a conflict
	// that forces serialization, preventing FK constraint violations.
	parentKeySet := map[uint64]struct{}{}
	for _, k := range parentKeys {
		parentKeySet[k] = struct{}{}
	}
	conflict := false
	for _, k := range childKeys {
		if _, ok := parentKeySet[k]; ok {
			conflict = true
			break
		}
	}
	require.True(t, conflict, "parent and child writesets should conflict on parent hash")
}

// TestBuildTxnWritesetWithFKRefsToNonPKParentColumn pins that a parent row
// emits FK keys for the columns the child references, not just for its own
// PK, so that a child referencing a UNIQUE non-PK parent column conflicts
// with an update of that column.
func TestBuildTxnWritesetWithFKRefsToNonPKParentColumn(t *testing.T) {
	// Parent table: parent(id PK, code UNIQUE); child(id PK, parent_code FK -> parent.code)
	parentPlan := &TablePlan{
		TargetName: "parent",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "code", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_code", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {
			{ParentTable: "parent", ChildColumnNames: []string{"parent_code"}, ReferencedColumnNames: []string{"code"}},
		},
	}
	parentRefs := buildParentFKRefs(fkRefs)
	tablePlans := map[string]*TablePlan{"parent": parentPlan, "child": childPlan}

	// Parent update: id=1, code 10 -> 11.
	parentEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "parent", RowChanges: []*binlogdatapb.RowChange{{
			Before: &querypb.Row{Values: []byte("110"), Lengths: []int64{1, 2}},
			After:  &querypb.Row{Values: []byte("111"), Lengths: []int64{1, 2}},
		}}},
	}
	// Child insert: id=5, parent_code=11.
	childEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("511"), Lengths: []int64{1, 2}},
		}}},
	}

	int64Val := func(v string) sqltypes.Value { return sqltypes.MakeTrusted(querypb.Type_INT64, []byte(v)) }
	parentKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{parentEvent})
	require.NoError(t, err)
	assert.ElementsMatch(t, []uint64{
		testWritesetHash("parent", int64Val("1")),
		testWritesetHash("parent", int64Val("10")),
		testWritesetHash("parent", int64Val("11")),
	}, parentKeys)

	childKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{childEvent})
	require.NoError(t, err)
	assert.ElementsMatch(t, []uint64{
		testWritesetHash("child", int64Val("5")),
		testWritesetHash("parent", int64Val("11")),
	}, childKeys)

	assert.Contains(t, parentKeys, testWritesetHash("parent", int64Val("11")), "parent update and child insert must share a key")
}

func TestBuildTxnWritesetWithCompositeParentFKRefsUsesIdentityColumnOrder(t *testing.T) {
	parentPlan := &TablePlan{
		TargetName:      "parent",
		Fields:          []*querypb.Field{{Name: "b", Type: querypb.Type_INT64}, {Name: "a", Type: querypb.Type_INT64}},
		IdentityColumns: []string{"a", "b"},
		PKIndices:       []bool{true, true},
	}
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_a", Type: querypb.Type_INT64},
			{Name: "parent_b", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {
			{ParentTable: "parent", ChildColumnNames: []string{"parent_a", "parent_b"}, ReferencedColumnNames: []string{"a", "b"}},
		},
	}
	parentRefs := buildParentFKRefs(fkRefs)
	tablePlans := map[string]*TablePlan{
		"parent": parentPlan,
		"child":  childPlan,
	}

	parentEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "parent", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("12"), Lengths: []int64{1, 1}},
		}}},
	}
	childEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("921"), Lengths: []int64{1, 1, 1}},
		}}},
	}

	parentKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{parentEvent})
	require.NoError(t, err)
	parentHash := testWritesetHash(
		"parent",
		sqltypes.MakeTrusted(querypb.Type_INT64, []byte("2")),
		sqltypes.MakeTrusted(querypb.Type_INT64, []byte("1")),
	)
	require.Equal(t, []uint64{parentHash}, parentKeys)

	childKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{childEvent})
	require.NoError(t, err)
	require.Len(t, childKeys, 2)
	childPKHash := testWritesetHash("child", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("9")))
	assert.ElementsMatch(t, []uint64{childPKHash, parentHash}, childKeys)

	parentKeySet := map[uint64]struct{}{parentHash: {}}
	conflict := false
	for _, k := range childKeys {
		if _, ok := parentKeySet[k]; ok {
			conflict = true
			break
		}
	}
	require.True(t, conflict, "parent and child writesets should conflict on the parent identity hash")
}

func TestBuildTxnWritesetWithRenamedTableFKRefsUsesTargetTableNames(t *testing.T) {
	parentPlan := &TablePlan{
		TargetName: "parent",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {
			{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}},
		},
	}
	parentRefs := buildParentFKRefs(fkRefs)
	tablePlans := map[string]*TablePlan{
		"parent_src": parentPlan,
		"child_src":  childPlan,
	}

	parentRow := &querypb.Row{Values: []byte("42"), Lengths: []int64{2}}
	parentEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "parent_src",
			RowChanges: []*binlogdatapb.RowChange{{After: parentRow}},
		},
	}
	childRow := &querypb.Row{Values: []byte("542"), Lengths: []int64{1, 2}}
	childEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "child_src",
			RowChanges: []*binlogdatapb.RowChange{{After: childRow}},
		},
	}

	parentKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{parentEvent})
	require.NoError(t, err)
	parentHash := testWritesetHash("parent", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("42")))
	require.Equal(t, []uint64{parentHash}, parentKeys)

	childKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{childEvent})
	require.NoError(t, err)
	require.Len(t, childKeys, 2)
	childPKHash := testWritesetHash("child", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("5")))
	assert.ElementsMatch(t, []uint64{childPKHash, parentHash}, childKeys)

	parentKeySet := map[uint64]struct{}{}
	for _, k := range parentKeys {
		parentKeySet[k] = struct{}{}
	}
	conflict := false
	for _, k := range childKeys {
		if _, ok := parentKeySet[k]; ok {
			conflict = true
			break
		}
	}
	require.True(t, conflict, "renamed parent and child writesets should still conflict on target parent hash")
}

func TestBuildTxnWritesetWithMixedCaseFKRefsUsesTargetTableNames(t *testing.T) {
	parentPlan := &TablePlan{
		TargetName: "Parent",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	childPlan := &TablePlan{
		TargetName: "Child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {
			{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}},
		},
	}
	parentRefs := buildParentFKRefs(fkRefs)
	tablePlans := map[string]*TablePlan{
		"parent_src": parentPlan,
		"child_src":  childPlan,
	}

	parentRow := &querypb.Row{Values: []byte("42"), Lengths: []int64{2}}
	parentEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "parent_src",
			RowChanges: []*binlogdatapb.RowChange{{After: parentRow}},
		},
	}
	childRow := &querypb.Row{Values: []byte("542"), Lengths: []int64{1, 2}}
	childEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "child_src",
			RowChanges: []*binlogdatapb.RowChange{{After: childRow}},
		},
	}

	parentKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{parentEvent})
	require.NoError(t, err)
	parentHash := testWritesetHash("Parent", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("42")))
	require.Equal(t, []uint64{parentHash}, parentKeys)

	childKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{childEvent})
	require.NoError(t, err)
	require.Len(t, childKeys, 2)
	childPKHash := testWritesetHash("Child", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("5")))
	assert.ElementsMatch(t, []uint64{childPKHash, parentHash}, childKeys)

	parentKeySet := map[uint64]struct{}{parentHash: {}}
	conflict := false
	for _, k := range childKeys {
		if _, ok := parentKeySet[k]; ok {
			conflict = true
			break
		}
	}
	require.True(t, conflict, "mixed-case FK metadata should still conflict on the target parent hash")
}

func TestBuildTxnWritesetTextPrimaryKeyUsesCollationEquality(t *testing.T) {
	collationID := uint32(collations.MySQL8().LookupByName("utf8mb4_0900_ai_ci"))
	require.NotZero(t, collationID)

	plan := &TablePlan{
		TargetName: "emails",
		Fields: []*querypb.Field{{
			Name:    "email",
			Type:    querypb.Type_VARCHAR,
			Charset: collationID,
		}},
		PKIndices: []bool{true},
	}

	upperEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "emails", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("A"), Lengths: []int64{1}},
		}}},
	}
	lowerEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "emails", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("a"), Lengths: []int64{1}},
		}}},
	}

	upperKeys, err := buildTxnWriteset(map[string]*TablePlan{"emails": plan}, nil, nil, []*binlogdatapb.VEvent{upperEvent})
	require.NoError(t, err)
	lowerKeys, err := buildTxnWriteset(map[string]*TablePlan{"emails": plan}, nil, nil, []*binlogdatapb.VEvent{lowerEvent})
	require.NoError(t, err)
	require.Equal(t, upperKeys, lowerKeys, "text primary keys that compare equal under MySQL collation rules must hash identically")
}

// TestBuildTxnWritesetPadSpaceTextPrimaryKeyUsesTrailingSpaceEquality pins
// that key values MySQL considers equal hash identically, and that values it
// considers different do not. Under PAD SPACE, MySQL compares as if the shorter
// value were padded with spaces, so any trailing codepoint that weighs like a
// space (e.g. U+00A0 under the legacy UCA collations, verified against MySQL
// 8.4 with a unique index) or that is ignorable does not make a value
// different. A missed equality lets conflicting transactions run concurrently.
func TestBuildTxnWritesetPadSpaceTextPrimaryKeyUsesTrailingSpaceEquality(t *testing.T) {
	keysFor := func(t *testing.T, fieldType querypb.Type, collationName, value string) []uint64 {
		t.Helper()
		var charset uint32
		if collationName != "" {
			charset = uint32(collations.MySQL8().LookupByName(collationName))
			require.NotZero(t, charset, collationName)
		}
		plan := &TablePlan{
			TargetName: "emails",
			Fields:     []*querypb.Field{{Name: "email", Type: fieldType, Charset: charset}},
			PKIndices:  []bool{true},
		}
		event := &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{TableName: "emails", RowChanges: []*binlogdatapb.RowChange{{
				After: &querypb.Row{Values: []byte(value), Lengths: []int64{int64(len(value))}},
			}}},
		}
		keys, err := buildTxnWriteset(map[string]*TablePlan{"emails": plan}, nil, nil, []*binlogdatapb.VEvent{event})
		require.NoError(t, err)
		return keys
	}

	tests := []struct {
		name      string
		fieldType querypb.Type
		collation string
		a, b      string
		equal     bool
	}{
		{name: "trailing space", fieldType: querypb.Type_VARCHAR, collation: "utf8mb4_general_ci", a: "a", b: "a ", equal: true},
		{name: "trailing no-break space under unicode_ci", fieldType: querypb.Type_VARCHAR, collation: "utf8mb4_unicode_ci", a: "a", b: "a\u00a0", equal: true},
		{name: "trailing ideographic space under unicode_ci", fieldType: querypb.Type_VARCHAR, collation: "utf8mb4_unicode_ci", a: "a", b: "a\u3000", equal: true},
		{name: "trailing en quad under unicode_520_ci", fieldType: querypb.Type_VARCHAR, collation: "utf8mb4_unicode_520_ci", a: "a", b: "a\u2000", equal: true},
		{name: "trailing no-break space under utf8mb3 unicode_ci", fieldType: querypb.Type_VARCHAR, collation: "utf8mb3_unicode_ci", a: "a", b: "a\u00a0", equal: true},
		{name: "space followed by an ignorable", fieldType: querypb.Type_VARCHAR, collation: "utf8mb4_unicode_ci", a: "a", b: "a \u200b", equal: true},
		{name: "trailing 0xA0 under cp1250", fieldType: querypb.Type_VARCHAR, collation: "cp1250_general_ci", a: "a", b: "a\xa0", equal: true},
		{name: "different values", fieldType: querypb.Type_VARCHAR, collation: "utf8mb4_unicode_ci", a: "a", b: "ab"},
		// MySQL reports the binary types for text columns with a _bin collation.
		{name: "trailing space under utf8mb4_bin", fieldType: querypb.Type_VARBINARY, collation: "utf8mb4_bin", a: "a", b: "a  ", equal: true},
		{name: "trailing space under utf16_bin", fieldType: querypb.Type_VARBINARY, collation: "utf16_bin", a: "\x00a", b: "\x00a\x00 ", equal: true},
		{name: "case under utf8mb4_bin", fieldType: querypb.Type_VARBINARY, collation: "utf8mb4_bin", a: "a", b: "A"},
		{name: "trailing space in a binary column", fieldType: querypb.Type_VARBINARY, collation: "binary", a: "a", b: "a "},
		{name: "no-break space inside the value", fieldType: querypb.Type_VARCHAR, collation: "utf8mb4_unicode_ci", a: "a\u00a0b", b: "ab"},
		{name: "NO PAD keeps a trailing space significant", fieldType: querypb.Type_VARCHAR, collation: "utf8mb4_0900_ai_ci", a: "a", b: "a "},
		{name: "negative zero double", fieldType: querypb.Type_FLOAT64, a: "0E+00", b: "-0E+00", equal: true},
		{name: "negative zero float", fieldType: querypb.Type_FLOAT32, a: "0", b: "-0", equal: true},
		{name: "opposite nonzero doubles", fieldType: querypb.Type_FLOAT64, a: "1E+00", b: "-1E+00"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := keysFor(t, tc.fieldType, tc.collation, tc.a)
			b := keysFor(t, tc.fieldType, tc.collation, tc.b)
			if tc.equal {
				require.Equal(t, a, b, "key values MySQL considers equal must hash identically")
			} else {
				require.NotEqual(t, a, b, "key values MySQL considers different must not hash identically")
			}
		})
	}

	// Get the field types from MySQL, as it reports a binary type for text with
	// a _bin collation. The collation is Unknown for those that Vitess doesn't
	// know, as in a streamed field.
	t.Run("trailing space under every _bin collation", func(t *testing.T) {
		qr, err := env.Mysqld.FetchSuperQuery(t.Context(),
			"select character_set_name, collation_name from information_schema.collations "+
				"where collation_name like '%\\_bin'")
		require.NoError(t, err)
		require.NotEmpty(t, qr.Rows)
		unknown := 0
		for _, row := range qr.Rows {
			charset, name := row[0].ToString(), row[1].ToString()
			text := fmt.Sprintf("convert('a' using %s) collate %s", charset, name)
			values, err := env.Mysqld.FetchSuperQuery(t.Context(), fmt.Sprintf(
				"select %s, cast(convert('a' using %s) as binary), "+
					"cast(convert('a  ' using %s) as binary)", text, charset, charset))
			require.NoError(t, err)
			field := &querypb.Field{
				Name:    "email",
				Type:    values.Fields[0].Type,
				Charset: uint32(collations.MySQL8().LookupByName(name)),
			}
			if field.Charset == 0 {
				unknown++
			}
			var a, b xxhash.Digest
			a.Reset()
			b.Reset()
			require.NoError(t, writesetDigestAddFieldValue(&a, field,
				sqltypes.MakeTrusted(field.Type, values.Rows[0][1].Raw())))
			require.NoError(t, writesetDigestAddFieldValue(&b, field,
				sqltypes.MakeTrusted(field.Type, values.Rows[0][2].Raw())))
			assert.Equal(t, a.Sum64(), b.Sum64(), "%s, type %v", name, field.Type)
		}
		assert.Positive(t, unknown)
	})

	t.Run("value without a field", func(t *testing.T) {
		var a, b xxhash.Digest
		a.Reset()
		b.Reset()
		require.NoError(t, writesetDigestAddFieldValue(&a, nil, sqltypes.NewVarBinary("a")))
		require.NoError(t, writesetDigestAddFieldValue(&b, nil, sqltypes.NewVarBinary("a ")))
		require.NotEqual(t, a.Sum64(), b.Sum64())
	})

	// collationUsesPadSpace decides whether trailing spaces are significant,
	// both here and in fkColumnsHashAlike, so a wrong entry lets conflicting
	// transactions apply at the same time. Check it against MySQL's own pad
	// attribute for every collation that both know.
	t.Run("pad attribute matches MySQL", func(t *testing.T) {
		if env.DBMajorVersion < 8 {
			t.Skip("MySQL 5.7's information_schema.COLLATIONS has no PAD_ATTRIBUTE column")
		}
		qr, err := env.Mysqld.FetchSuperQuery(t.Context(),
			"select id, collation_name, pad_attribute from information_schema.collations")
		require.NoError(t, err)
		checked := 0
		for _, row := range qr.Rows {
			id, err := row[0].ToCastInt64()
			require.NoError(t, err)
			// writesetDigestAddFieldValue fails closed on a collation that
			// Vitess does not know, so collationUsesPadSpace never sees it.
			collation := colldata.Lookup(collations.ID(id))
			if collation == nil {
				continue
			}
			checked++
			assert.Equal(t, row[2].ToString() == "PAD SPACE", collationUsesPadSpace(collation),
				"collation %s is %s in MySQL", row[1].ToString(), row[2].ToString())
		}
		assert.Positive(t, checked)
	})
}

func TestBuildTxnWritesetWithStringFKRefsUsesCollationEqualityAcrossCompatibleTypes(t *testing.T) {
	collationID := uint32(collations.MySQL8().LookupByName("utf8mb4_0900_ai_ci"))
	require.NotZero(t, collationID)

	parentPlan := &TablePlan{
		TargetName: "parent",
		Fields: []*querypb.Field{{
			Name:    "email",
			Type:    querypb.Type_CHAR,
			Charset: collationID,
		}},
		PKIndices: []bool{true},
	}
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_email", Type: querypb.Type_VARCHAR, Charset: collationID},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_email"}, ReferencedColumnNames: []string{"email"}}},
	}
	parentRefs := buildParentFKRefs(fkRefs)
	tablePlans := map[string]*TablePlan{
		"parent": parentPlan,
		"child":  childPlan,
	}

	parentEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "parent", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("A"), Lengths: []int64{1}},
		}}},
	}
	childEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("1a"), Lengths: []int64{1, 1}},
		}}},
	}

	parentKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{parentEvent})
	require.NoError(t, err)
	childKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{childEvent})
	require.NoError(t, err)

	parentKeySet := map[uint64]struct{}{}
	for _, k := range parentKeys {
		parentKeySet[k] = struct{}{}
	}
	conflict := false
	for _, k := range childKeys {
		if _, ok := parentKeySet[k]; ok {
			conflict = true
			break
		}
	}
	require.True(t, conflict, "compatible string FK values that compare equal under MySQL collation rules must conflict")
}

func TestBuildTxnWritesetWithPadSpaceStringFKRefsUsesTrailingSpaceEqualityAcrossCompatibleTypes(t *testing.T) {
	collationID := uint32(collations.MySQL8().LookupByName("utf8mb4_general_ci"))
	require.NotZero(t, collationID)

	parentPlan := &TablePlan{
		TargetName: "parent",
		Fields: []*querypb.Field{{
			Name:    "email",
			Type:    querypb.Type_CHAR,
			Charset: collationID,
		}},
		PKIndices: []bool{true},
	}
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_email", Type: querypb.Type_VARCHAR, Charset: collationID},
		},
		PKIndices: []bool{true, false},
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_email"}, ReferencedColumnNames: []string{"email"}}},
	}
	parentRefs := buildParentFKRefs(fkRefs)
	tablePlans := map[string]*TablePlan{
		"parent": parentPlan,
		"child":  childPlan,
	}

	parentEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "parent", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("A"), Lengths: []int64{1}},
		}}},
	}
	childEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("1a "), Lengths: []int64{1, 2}},
		}}},
	}

	parentKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{parentEvent})
	require.NoError(t, err)
	childKeys, err := buildTxnWriteset(tablePlans, fkRefs, parentRefs, []*binlogdatapb.VEvent{childEvent})
	require.NoError(t, err)

	parentKeySet := map[uint64]struct{}{}
	for _, k := range parentKeys {
		parentKeySet[k] = struct{}{}
	}
	conflict := false
	for _, k := range childKeys {
		if _, ok := parentKeySet[k]; ok {
			conflict = true
			break
		}
	}
	require.True(t, conflict, "compatible PAD SPACE string FK values that compare equal under MySQL rules must conflict")
}

func TestBuildTxnWritesetExpressionPlanIsMarkedUnsupported(t *testing.T) {
	vttablet.InitVReplicationConfigDefaults()
	vr := &vreplicator{workflowConfig: vttablet.DefaultVReplicationConfig}
	plan, err := vr.buildReplicatorPlan(
		getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select a + b as c1, c as c2 from t1",
		}}}),
		map[string][]*ColumnInfo{"t1": {{Name: "c1", IsPK: true}, {Name: "c2"}}},
		nil,
		binlogplayer.NewStats(),
		collations.MySQL8(),
		sqlparser.NewTestParser(),
	)
	require.NoError(t, err)

	tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{
		TableName: "t1",
		Fields: []*querypb.Field{
			{Name: "a", Type: querypb.Type_INT64},
			{Name: "b", Type: querypb.Type_INT64},
			{Name: "c", Type: querypb.Type_INT64},
		},
	})
	require.NoError(t, err)
	assert.True(t, tplan.HasUnsupportedWritesetMapping)
	assert.Equal(t, writesetReasonColumnMapping, tplan.UnsupportedWritesetMappingReason)
}

func TestBuildTxnWritesetAliasedFKColumnPlanIsMarkedUnsupported(t *testing.T) {
	vttablet.InitVReplicationConfigDefaults()
	vr := &vreplicator{workflowConfig: vttablet.DefaultVReplicationConfig}
	plan, err := vr.buildReplicatorPlan(
		getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
			Match:  "child",
			Filter: "select id, parent_id as pid from child",
		}}}),
		map[string][]*ColumnInfo{"child": {{Name: "id", IsPK: true}, {Name: "pid"}}},
		nil,
		binlogplayer.NewStats(),
		collations.MySQL8(),
		sqlparser.NewTestParser(),
	)
	require.NoError(t, err)

	tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{
		TableName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_id", Type: querypb.Type_INT64},
		},
	})
	require.NoError(t, err)
	assert.True(t, tplan.HasUnsupportedWritesetMapping)
	assert.Equal(t, writesetReasonColumnMapping, tplan.UnsupportedWritesetMappingReason)
}

func TestBuildTxnWritesetMatchingAliasExpressionPlanIsMarkedUnsupported(t *testing.T) {
	testCases := []struct {
		name     string
		filter   string
		colInfos []*ColumnInfo
		fields   []*querypb.Field
	}{{
		name:     "function",
		filter:   "select lower(email) as email from t1",
		colInfos: []*ColumnInfo{{Name: "email", IsPK: true}},
		fields:   []*querypb.Field{{Name: "email", Type: querypb.Type_VARCHAR}},
	}, {
		// The streamed value is the row's contribution to the target's
		// total, not the value a unique key on the target enforces.
		name:     "aggregate",
		filter:   "select grp, sum(amount) as amount from t1 group by grp",
		colInfos: []*ColumnInfo{{Name: "grp", IsPK: true}, {Name: "amount"}},
		fields:   []*querypb.Field{{Name: "grp", Type: querypb.Type_INT64}, {Name: "amount", Type: querypb.Type_INT64}},
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			vttablet.InitVReplicationConfigDefaults()
			vr := &vreplicator{workflowConfig: vttablet.DefaultVReplicationConfig}
			plan, err := vr.buildReplicatorPlan(
				getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: tc.filter,
				}}}),
				map[string][]*ColumnInfo{"t1": tc.colInfos},
				nil,
				binlogplayer.NewStats(),
				collations.MySQL8(),
				sqlparser.NewTestParser(),
			)
			require.NoError(t, err)

			tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{
				TableName: "t1",
				Fields:    tc.fields,
			})
			require.NoError(t, err)
			assert.True(t, tplan.HasUnsupportedWritesetMapping)
			assert.Equal(t, writesetReasonColumnMapping, tplan.UnsupportedWritesetMappingReason)
		})
	}
}

func TestBuildTxnWritesetBacktickedDirectColumnPlanStaysSupported(t *testing.T) {
	vttablet.InitVReplicationConfigDefaults()
	vr := &vreplicator{workflowConfig: vttablet.DefaultVReplicationConfig}
	plan, err := vr.buildReplicatorPlan(
		getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select id, email from t1",
		}}}),
		map[string][]*ColumnInfo{"t1": {{Name: "id", IsPK: true}, {Name: "email"}}},
		nil,
		binlogplayer.NewStats(),
		collations.MySQL8(),
		sqlparser.NewTestParser(),
	)
	require.NoError(t, err)

	tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{
		TableName: "t1",
		Fields: []*querypb.Field{
			{Name: "`id`", Type: querypb.Type_INT64},
			{Name: "`email`", Type: querypb.Type_VARCHAR},
		},
	})
	require.NoError(t, err)
	assert.False(t, tplan.HasUnsupportedWritesetMapping)
	assert.Empty(t, tplan.UnsupportedWritesetMappingReason)
	require.Len(t, tplan.Fields, 2)
	assert.Equal(t, "id", tplan.Fields[0].Name)
	assert.Equal(t, "email", tplan.Fields[1].Name)
}

// TestBuildTxnWritesetSelectStarGeneratedColumnIsMarkedUnsupported covers a
// select * plan whose target table has a generated column: the DML builders
// skip generated columns and the target recomputes them, so the streamed slot
// carries values the target does not enforce. Hashing them could miss real
// conflicts (a generated unique or FK member), so the plan must be marked
// unsupported — and the select * branch must compute the flag at all.
func TestBuildTxnWritesetSelectStarGeneratedColumnIsMarkedUnsupported(t *testing.T) {
	vttablet.InitVReplicationConfigDefaults()
	vr := &vreplicator{workflowConfig: vttablet.DefaultVReplicationConfig}
	plan, err := vr.buildReplicatorPlan(
		getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
			Match: "t1",
		}}}),
		map[string][]*ColumnInfo{"t1": {
			{Name: "id", IsPK: true},
			{Name: "val", IsGenerated: true},
		}},
		nil,
		binlogplayer.NewStats(),
		collations.MySQL8(),
		sqlparser.NewTestParser(),
	)
	require.NoError(t, err)

	tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{
		TableName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "val", Type: querypb.Type_VARCHAR},
		},
	})
	require.NoError(t, err)
	assert.True(t, tplan.HasUnsupportedWritesetMapping)
	assert.Equal(t, writesetReasonGeneratedColumn, tplan.UnsupportedWritesetMappingReason)
}

// TestBuildTxnWritesetSelectStarPlanStaysSupported guards the flip side: a
// plain select * plan with no generated columns and matching collations must
// stay writeset-supported.
func TestBuildTxnWritesetSelectStarPlanStaysSupported(t *testing.T) {
	vttablet.InitVReplicationConfigDefaults()
	vr := &vreplicator{workflowConfig: vttablet.DefaultVReplicationConfig}
	plan, err := vr.buildReplicatorPlan(
		getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
			Match: "t1",
		}}}),
		map[string][]*ColumnInfo{"t1": {
			{Name: "id", IsPK: true},
			{Name: "val"},
		}},
		nil,
		binlogplayer.NewStats(),
		collations.MySQL8(),
		sqlparser.NewTestParser(),
	)
	require.NoError(t, err)

	tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{
		TableName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "val", Type: querypb.Type_VARCHAR},
		},
	})
	require.NoError(t, err)
	assert.False(t, tplan.HasUnsupportedWritesetMapping)
	assert.Empty(t, tplan.UnsupportedWritesetMappingReason)
}

// TestBuildTxnWritesetIdentityCollationMismatch covers a text identity column
// whose streamed collation (used by the writeset hasher) differs from the
// collation the target enforces: values the target considers equal (e.g. case
// variants under a target _ci collation) could hash apart, so the plan must
// be marked unsupported. Matching collations must stay supported, and a
// mismatch on a non-identity column must not flip the flag — it is recorded
// for the unique-key and FK checks instead.
func TestBuildTxnWritesetIdentityCollationMismatch(t *testing.T) {
	vttablet.InitVReplicationConfigDefaults()
	generalCI := uint32(collations.MySQL8().LookupByName("utf8mb4_general_ci"))
	buildPlan := func(t *testing.T, colInfos []*ColumnInfo, fields []*querypb.Field) *TablePlan {
		vr := &vreplicator{workflowConfig: vttablet.DefaultVReplicationConfig}
		plan, err := vr.buildReplicatorPlan(
			getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
				Match: "t1",
			}}}),
			map[string][]*ColumnInfo{"t1": colInfos},
			nil,
			binlogplayer.NewStats(),
			collations.MySQL8(),
			sqlparser.NewTestParser(),
		)
		require.NoError(t, err)
		tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{TableName: "t1", Fields: fields})
		require.NoError(t, err)
		return tplan
	}

	t.Run("identity mismatch is marked unsupported", func(t *testing.T) {
		tplan := buildPlan(t,
			[]*ColumnInfo{{Name: "id", IsPK: true, Collation: "utf8mb4_0900_ai_ci"}},
			[]*querypb.Field{{Name: "id", Type: querypb.Type_VARCHAR, Charset: generalCI}},
		)
		assert.True(t, tplan.HasUnsupportedWritesetMapping)
		assert.Equal(t, writesetReasonIdentityCollation, tplan.UnsupportedWritesetMappingReason)
	})
	t.Run("matching collation stays supported", func(t *testing.T) {
		tplan := buildPlan(t,
			[]*ColumnInfo{{Name: "id", IsPK: true, Collation: "utf8mb4_general_ci"}},
			[]*querypb.Field{{Name: "id", Type: querypb.Type_VARCHAR, Charset: generalCI}},
		)
		assert.False(t, tplan.HasUnsupportedWritesetMapping)
	})
	t.Run("non-identity mismatch is recorded but stays supported", func(t *testing.T) {
		tplan := buildPlan(t,
			[]*ColumnInfo{
				{Name: "id", IsPK: true},
				{Name: "email", Collation: "utf8mb4_0900_ai_ci"},
			},
			[]*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
				{Name: "email", Type: querypb.Type_VARCHAR, Charset: generalCI},
			},
		)
		assert.False(t, tplan.HasUnsupportedWritesetMapping)
		assert.Contains(t, tplan.WritesetCollationMismatchColumns, "email")
	})
}

// TestBuildTxnWritesetIdentityTypeMismatch covers an identity column whose
// streamed column type (whose raw value bytes the writeset hasher digests)
// differs from the type the target enforces: the target can normalize
// streamed-distinct values to the same stored value (e.g. a DECIMAL scale
// reduction rounding 1.234 and 1.231 both to 1.23), so target-conflicting
// transactions could hash apart and the plan must be marked unsupported.
// Matching types stay supported, a non-identity mismatch is recorded for the
// unique-key and FK checks without flipping the flag, and a side with no
// recorded type cannot be judged and is left alone.
func TestBuildTxnWritesetIdentityTypeMismatch(t *testing.T) {
	vttablet.InitVReplicationConfigDefaults()
	buildPlan := func(t *testing.T, colInfos []*ColumnInfo, fields []*querypb.Field) *TablePlan {
		vr := &vreplicator{workflowConfig: vttablet.DefaultVReplicationConfig}
		plan, err := vr.buildReplicatorPlan(
			getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
				Match: "t1",
			}}}),
			map[string][]*ColumnInfo{"t1": colInfos},
			nil,
			binlogplayer.NewStats(),
			collations.MySQL8(),
			sqlparser.NewTestParser(),
		)
		require.NoError(t, err)
		tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{TableName: "t1", Fields: fields})
		require.NoError(t, err)
		return tplan
	}
	t.Run("identity type mismatch is unsupported", func(t *testing.T) {
		tplan := buildPlan(t,
			[]*ColumnInfo{{Name: "id", IsPK: true, ColumnType: "decimal(10,2)"}},
			[]*querypb.Field{{Name: "id", Type: querypb.Type_DECIMAL, ColumnType: "decimal(10,3)"}},
		)
		assert.True(t, tplan.HasUnsupportedWritesetMapping)
		assert.Equal(t, writesetReasonIdentityType, tplan.UnsupportedWritesetMappingReason)
		assert.Contains(t, tplan.WritesetTypeMismatchColumns, "id")
	})
	t.Run("matching type stays supported", func(t *testing.T) {
		tplan := buildPlan(t,
			[]*ColumnInfo{{Name: "id", IsPK: true, ColumnType: "decimal(10,2)"}},
			[]*querypb.Field{{Name: "id", Type: querypb.Type_DECIMAL, ColumnType: "decimal(10,2)"}},
		)
		assert.False(t, tplan.HasUnsupportedWritesetMapping)
		assert.NotContains(t, tplan.WritesetTypeMismatchColumns, "id")
	})
	t.Run("non-identity type mismatch is recorded but stays supported", func(t *testing.T) {
		tplan := buildPlan(t,
			[]*ColumnInfo{
				{Name: "id", IsPK: true, ColumnType: "bigint"},
				{Name: "val", ColumnType: "decimal(10,2)"},
			},
			[]*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64, ColumnType: "bigint"},
				{Name: "val", Type: querypb.Type_DECIMAL, ColumnType: "decimal(10,3)"},
			},
		)
		assert.False(t, tplan.HasUnsupportedWritesetMapping)
		assert.Contains(t, tplan.WritesetTypeMismatchColumns, "val")
	})
	t.Run("integer and year display widths are ignored", func(t *testing.T) {
		// MySQL 5.7 reports bigint(20) and year(4) where 8.0 reports bigint
		// and year.
		tplan := buildPlan(t,
			[]*ColumnInfo{
				{Name: "id", IsPK: true, ColumnType: "bigint"},
				{Name: "val", ColumnType: "int unsigned"},
				{Name: "yr", ColumnType: "year"},
			},
			[]*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64, ColumnType: "BIGINT(20)"},
				{Name: "val", Type: querypb.Type_UINT32, ColumnType: "int(10) unsigned"},
				{Name: "yr", Type: querypb.Type_YEAR, ColumnType: "year(4)"},
			},
		)
		assert.False(t, tplan.HasUnsupportedWritesetMapping)
		assert.Empty(t, tplan.WritesetTypeMismatchColumns)
	})
	t.Run("differences other than a display width are still recorded", func(t *testing.T) {
		// A different integer type, signedness, or a string length.
		tplan := buildPlan(t,
			[]*ColumnInfo{
				{Name: "id", IsPK: true, ColumnType: "bigint"},
				{Name: "val", ColumnType: "int unsigned"},
				{Name: "name", ColumnType: "varchar(32)"},
			},
			[]*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32, ColumnType: "int(11)"},
				{Name: "val", Type: querypb.Type_INT32, ColumnType: "int(11)"},
				{Name: "name", Type: querypb.Type_VARCHAR, ColumnType: "varchar(64)"},
			},
		)
		assert.True(t, tplan.HasUnsupportedWritesetMapping)
		assert.Equal(t, writesetReasonIdentityType, tplan.UnsupportedWritesetMappingReason)
		assert.Contains(t, tplan.WritesetTypeMismatchColumns, "id")
		assert.Contains(t, tplan.WritesetTypeMismatchColumns, "val")
		assert.Contains(t, tplan.WritesetTypeMismatchColumns, "name")
	})
	t.Run("missing type info is not judged", func(t *testing.T) {
		tplan := buildPlan(t,
			[]*ColumnInfo{{Name: "id", IsPK: true, ColumnType: "decimal(10,2)"}},
			[]*querypb.Field{{Name: "id", Type: querypb.Type_DECIMAL}},
		)
		assert.False(t, tplan.HasUnsupportedWritesetMapping)
		assert.NotContains(t, tplan.WritesetTypeMismatchColumns, "id")
	})
}

// TestBuildTxnWritesetFKTypeMismatchForcesSerialization covers FK-joined
// columns whose streamed and target column types differ: the target enforces
// the FK match over normalized target values while the hasher digests the
// streamed bytes, so the child/parent conflict edge cannot be trusted and
// the transaction must be forced onto the serial path.
func TestBuildTxnWritesetFKTypeMismatchForcesSerialization(t *testing.T) {
	newPlans := func(childMismatch, parentMismatch map[string]struct{}) map[string]*TablePlan {
		return map[string]*TablePlan{
			"parent": {
				TargetName: "parent",
				Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_VARCHAR}},
				PKIndices:  []bool{true},

				WritesetTypeMismatchColumns: parentMismatch,
			},
			"child": {
				TargetName: "child",
				Fields: []*querypb.Field{
					{Name: "id", Type: querypb.Type_INT64},
					{Name: "parent_id", Type: querypb.Type_VARCHAR},
				},
				PKIndices: []bool{true, false},

				WritesetTypeMismatchColumns: childMismatch,
			},
		}
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}
	childEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("542"), Lengths: []int64{1, 2}},
		}}},
	}

	t.Run("child column type mismatch forces serialization", func(t *testing.T) {
		keys, err := buildTxnWriteset(
			newPlans(map[string]struct{}{"parent_id": {}}, nil),
			fkRefs,
			buildParentFKRefs(fkRefs),
			[]*binlogdatapb.VEvent{childEvent},
		)
		require.Error(t, err)
		require.ErrorContains(t, err, "streamed type")
		require.Nil(t, keys)
		require.True(t, writesetErrorForcesSerialization(err),
			"an FK column type mismatch must serialize the txn, not fail the workflow")
	})
	t.Run("parent referenced column type mismatch forces serialization", func(t *testing.T) {
		keys, err := buildTxnWriteset(
			newPlans(nil, map[string]struct{}{"id": {}}),
			fkRefs,
			buildParentFKRefs(fkRefs),
			[]*binlogdatapb.VEvent{childEvent},
		)
		require.Error(t, err)
		require.ErrorContains(t, err, "streamed type")
		require.Nil(t, keys)
		require.True(t, writesetErrorForcesSerialization(err),
			"an FK column type mismatch must serialize the txn, not fail the workflow")
	})
}

// TestBuildTxnWritesetFKCollationMismatchForcesSerialization covers FK-joined
// columns whose streamed and target collations differ: the child/parent hash
// equality the scheduler relies on no longer matches the equality the target
// enforces, so the transaction must be forced onto the serial path.
func TestBuildTxnWritesetFKCollationMismatchForcesSerialization(t *testing.T) {
	newPlans := func(childMismatch, parentMismatch map[string]struct{}) map[string]*TablePlan {
		return map[string]*TablePlan{
			"parent": {
				TargetName: "parent",
				Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_VARCHAR}},
				PKIndices:  []bool{true},

				WritesetCollationMismatchColumns: parentMismatch,
			},
			"child": {
				TargetName: "child",
				Fields: []*querypb.Field{
					{Name: "id", Type: querypb.Type_INT64},
					{Name: "parent_id", Type: querypb.Type_VARCHAR},
				},
				PKIndices: []bool{true, false},

				WritesetCollationMismatchColumns: childMismatch,
			},
		}
	}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}
	childEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{{
			After: &querypb.Row{Values: []byte("542"), Lengths: []int64{1, 2}},
		}}},
	}

	t.Run("child column mismatch forces serialization", func(t *testing.T) {
		keys, err := buildTxnWriteset(
			newPlans(map[string]struct{}{"parent_id": {}}, nil),
			fkRefs,
			buildParentFKRefs(fkRefs),
			[]*binlogdatapb.VEvent{childEvent},
		)
		require.Error(t, err)
		require.ErrorContains(t, err, "collation")
		require.Nil(t, keys)
		require.True(t, writesetErrorForcesSerialization(err),
			"an FK collation mismatch must serialize the txn, not fail the workflow")
	})
	t.Run("parent referenced column mismatch forces serialization", func(t *testing.T) {
		keys, err := buildTxnWriteset(
			newPlans(nil, map[string]struct{}{"id": {}}),
			fkRefs,
			buildParentFKRefs(fkRefs),
			[]*binlogdatapb.VEvent{childEvent},
		)
		require.Error(t, err)
		require.ErrorContains(t, err, "collation")
		require.Nil(t, keys)
		require.True(t, writesetErrorForcesSerialization(err),
			"an FK collation mismatch must serialize the txn, not fail the workflow")
	})
	t.Run("no mismatch stays parallel", func(t *testing.T) {
		keys, err := buildTxnWriteset(
			newPlans(nil, nil),
			fkRefs,
			buildParentFKRefs(fkRefs),
			[]*binlogdatapb.VEvent{childEvent},
		)
		require.NoError(t, err)
		require.Len(t, keys, 2)
	})
}

// keySetsIntersect reports whether two writeset key slices share any key.
func keySetsIntersect(a, b []uint64) bool {
	set := make(map[uint64]struct{}, len(a))
	for _, k := range a {
		set[k] = struct{}{}
	}
	for _, k := range b {
		if _, ok := set[k]; ok {
			return true
		}
	}
	return false
}

// uniqueKeyRowEvent builds a single-change ROW event for an (id, email) table.
func uniqueKeyRowEvent(id, email string) *binlogdatapb.VEvent {
	values := append([]byte(id), []byte(email)...)
	row := &querypb.Row{Values: values, Lengths: []int64{int64(len(id)), int64(len(email))}}
	return &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: row}},
		},
	}
}

// uniqueKeyPlan builds an (id PK, email) table plan with a hashable unique
// secondary on email.
func uniqueKeyPlan() *TablePlan {
	return &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "email", Type: querypb.Type_VARCHAR},
		},
		PKIndices:        []bool{true, false},
		IdentityColumns:  []string{"id"},
		UniqueKeyColumns: [][]string{{"email"}},
	}
}

// TestBuildTxnWritesetUniqueKeySameValueDifferentIdentityConflicts pins the
// core MySQL-WRITESET behavior: two changes on DIFFERENT identities but the
// SAME unique secondary value must produce intersecting writesets (so they
// serialize), while different unique values must stay disjoint.
func TestBuildTxnWritesetUniqueKeySameValueDifferentIdentityConflicts(t *testing.T) {
	plan := uniqueKeyPlan()
	plans := map[string]*TablePlan{"t1": plan}

	// id=1 and id=2 both claim email "a@x".
	sameValueA, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{uniqueKeyRowEvent("1", "a@x")})
	require.NoError(t, err)
	sameValueB, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{uniqueKeyRowEvent("2", "a@x")})
	require.NoError(t, err)
	require.True(t, keySetsIntersect(sameValueA, sameValueB),
		"changes on different identities sharing a unique value must conflict")

	// id=2 with a different email "b@x" must not conflict with id=1/"a@x".
	differentValue, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{uniqueKeyRowEvent("2", "b@x")})
	require.NoError(t, err)
	require.False(t, keySetsIntersect(sameValueA, differentValue),
		"changes with different unique values must not conflict")
}

// TestBuildTxnWritesetUniqueKeyUpdateEmitsBothImages pins that an UPDATE moving
// a unique value emits keys for BOTH the before holder and the after holder, so
// it conflicts with both the txn freeing the old value and the txn claiming the
// new one.
func TestBuildTxnWritesetUniqueKeyUpdateEmitsBothImages(t *testing.T) {
	plan := uniqueKeyPlan()
	plans := map[string]*TablePlan{"t1": plan}

	// UPDATE id=1 moving email from "old@x" to "new@x".
	beforeRow := &querypb.Row{Values: []byte("1old@x"), Lengths: []int64{1, 5}}
	afterRow := &querypb.Row{Values: []byte("1new@x"), Lengths: []int64{1, 5}}
	updateEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{Before: beforeRow, After: afterRow}},
		},
	}
	updateKeys, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{updateEvent})
	require.NoError(t, err)

	// A concurrent txn claiming the freed "old@x" value (different identity).
	oldHolder, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{uniqueKeyRowEvent("7", "old@x")})
	require.NoError(t, err)
	// A concurrent txn that already holds the "new@x" value (different identity).
	newHolder, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{uniqueKeyRowEvent("8", "new@x")})
	require.NoError(t, err)

	require.True(t, keySetsIntersect(updateKeys, oldHolder),
		"the UPDATE must conflict with a txn claiming the freed before-image value")
	require.True(t, keySetsIntersect(updateKeys, newHolder),
		"the UPDATE must conflict with a txn holding the after-image value")
}

// TestBuildTxnWritesetUniqueKeyNullEmitsNoKey pins that a NULL unique value
// emits no unique-key key (two NULL rows do not conflict, since MySQL unique
// indexes permit multiple NULLs) while the PK key is still emitted.
func TestBuildTxnWritesetUniqueKeyNullEmitsNoKey(t *testing.T) {
	plan := uniqueKeyPlan()
	plans := map[string]*TablePlan{"t1": plan}

	// id=1 with NULL email, id=2 with NULL email: -1 length encodes NULL.
	nullRowA := &querypb.Row{Values: []byte("1"), Lengths: []int64{1, -1}}
	nullRowB := &querypb.Row{Values: []byte("2"), Lengths: []int64{1, -1}}
	eventA := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: nullRowA}},
		},
	}
	eventB := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: nullRowB}},
		},
	}

	keysA, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{eventA})
	require.NoError(t, err)
	keysB, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{eventB})
	require.NoError(t, err)

	// Only the PK key is emitted (one key each), and the two NULL-email rows
	// on different identities do not conflict.
	require.Len(t, keysA, 1, "NULL unique value must emit no unique-key key, only the PK key")
	require.Len(t, keysB, 1)
	require.False(t, keySetsIntersect(keysA, keysB),
		"two NULL unique values on different identities must not conflict")

	// Sanity: the single emitted key is the PK key.
	pkKeyA := testWritesetHash("t1", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("1")))
	require.Equal(t, []uint64{pkKeyA}, keysA)
}

// TestBuildTxnWritesetUniqueKeyCaseInsensitiveCollationConflicts pins that two
// unique values differing only by case under a case-insensitive collation hash
// to the same unique key and therefore conflict.
func TestBuildTxnWritesetUniqueKeyCaseInsensitiveCollationConflicts(t *testing.T) {
	collationID := uint32(collations.MySQL8().LookupByName("utf8mb4_general_ci"))
	require.NotZero(t, collationID)

	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "email", Type: querypb.Type_VARCHAR, Charset: collationID},
		},
		PKIndices:        []bool{true, false},
		IdentityColumns:  []string{"id"},
		UniqueKeyColumns: [][]string{{"email"}},
	}
	plans := map[string]*TablePlan{"t1": plan}

	// Different identities, unique values "A@X" vs "a@x".
	upperKeys, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{uniqueKeyRowEvent("1", "A@X")})
	require.NoError(t, err)
	lowerKeys, err := buildTxnWriteset(plans, nil, nil, []*binlogdatapb.VEvent{uniqueKeyRowEvent("2", "a@x")})
	require.NoError(t, err)

	require.True(t, keySetsIntersect(upperKeys, lowerKeys),
		"unique values equal under a case-insensitive collation must hash to the same unique key")
}

// TestBuildTxnWritesetUniqueKeyColumnMissingForcesSerialization pins that a
// unique-key column absent from the streamed fields produces a "not in streamed
// fields" error that routes the txn to the serial path.
func TestBuildTxnWritesetUniqueKeyColumnMissingForcesSerialization(t *testing.T) {
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "email", Type: querypb.Type_VARCHAR},
		},
		PKIndices:       []bool{true, false},
		IdentityColumns: []string{"id"},
		// The unique key references a column the stream never sends.
		UniqueKeyColumns: [][]string{{"missing_col"}},
	}

	_, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{uniqueKeyRowEvent("1", "a@x")})
	require.Error(t, err)
	require.Contains(t, err.Error(), "not in streamed fields")
	require.True(t, writesetErrorForcesSerialization(err),
		"a missing unique-key column must route the txn to the serial path")
}

// TestBuildTxnWritesetUniqueKeyOrdinalDiscriminatesIndexes pins that two
// different unique indexes with coincidentally equal values produce distinct
// keys: the index ordinal is folded into the digest, so equal values on
// different indexes do not over-serialize by colliding.
func TestBuildTxnWritesetUniqueKeyOrdinalDiscriminatesIndexes(t *testing.T) {
	// Two single-column unique secondaries (a, b), both INT64. A row with
	// a == b would, without the ordinal discriminator, hash both unique keys
	// to the same value.
	plan := &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "a", Type: querypb.Type_INT64},
			{Name: "b", Type: querypb.Type_INT64},
		},
		PKIndices:        []bool{true, false, false},
		IdentityColumns:  []string{"id"},
		UniqueKeyColumns: [][]string{{"a"}, {"b"}},
	}

	// id=1, a=7, b=7.
	row := &querypb.Row{Values: []byte("177"), Lengths: []int64{1, 1, 1}}
	event := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: row}},
		},
	}

	keys, err := buildTxnWriteset(map[string]*TablePlan{"t1": plan}, nil, nil, []*binlogdatapb.VEvent{event})
	require.NoError(t, err)
	// PK key + two distinct unique-key keys = 3 keys, none colliding despite
	// a == b.
	require.Len(t, keys, 3, "equal values on different unique indexes must produce distinct keys")
}

// TestBuildTxnWritesetFKStreamedMetadataMismatchSerializes pins the
// fail-closed path for target-only FKs whose SOURCE column metadata
// diverges: queryFKRefs validates the TARGET schema, but the digests hash
// the streamed (FIELD-event) metadata, so a child column streamed as INT64
// referencing a parent column streamed as VARCHAR would hash equal logical
// values to different keys and let the child/parent transactions reorder.
// Such transactions must serialize instead.
func TestBuildTxnWritesetFKStreamedMetadataMismatchSerializes(t *testing.T) {
	collationID := uint32(collations.MySQL8().LookupByName("utf8mb4_general_ci"))
	childPlan := &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	parentPlan := &TablePlan{
		TargetName: "parent",
		Fields: []*querypb.Field{
			// The parent's referenced column streams as text: hash-incompatible
			// with the child's INT64.
			{Name: "id", Type: querypb.Type_VARCHAR, Charset: collationID},
		},
		PKIndices: []bool{true},
	}
	tablePlans := map[string]*TablePlan{"child": childPlan, "parent": parentPlan}
	fkRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}

	row := &querypb.Row{Values: []byte("142"), Lengths: []int64{1, 2}}
	change := &binlogdatapb.RowChange{After: row}
	rowEvent := &binlogdatapb.RowEvent{TableName: "child", RowChanges: []*binlogdatapb.RowChange{change}}
	vevent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: rowEvent}

	keys, err := buildTxnWriteset(tablePlans, fkRefs, buildParentFKRefs(fkRefs), []*binlogdatapb.VEvent{vevent})
	require.Error(t, err)
	require.Contains(t, err.Error(), "streamed field metadata mismatch")
	require.Nil(t, keys)
	require.True(t, writesetErrorForcesSerialization(err), "metadata mismatch must serialize the txn, not fail the workflow")

	// Text columns with a _bin collation stream with the same binary type,
	// whatever their character set, so only the collation tells them apart.
	utf8Bin := uint32(collations.MySQL8().LookupByName("utf8mb4_bin"))
	latin1Bin := uint32(collations.MySQL8().LookupByName("latin1_bin"))
	parentPlan.Fields[0] = &querypb.Field{
		Name: "id", Type: querypb.Type_VARBINARY, Charset: utf8Bin,
	}
	for charset, wantErr := range map[uint32]bool{utf8Bin: false, latin1Bin: true} {
		childPlan.Fields[1] = &querypb.Field{
			Name: "parent_id", Type: querypb.Type_VARBINARY, Charset: charset,
		}
		_, err := buildTxnWriteset(
			tablePlans, fkRefs, buildParentFKRefs(fkRefs), []*binlogdatapb.VEvent{vevent})
		if wantErr {
			require.ErrorContains(t, err, "streamed field metadata mismatch")
		} else {
			require.NoError(t, err)
		}
	}
}

func (s *stubDBClient) SetMultiStatements(on bool) error { return nil }

func (m *maxRowsAssertingDBClient) SetMultiStatements(on bool) error { return nil }

func TestTxnTouchesExtraUniqueSecondary(t *testing.T) {
	plans := map[string]*TablePlan{
		"extra": {HasExtraUniqueSecondary: true},
		"plain": {},
		"nilp":  nil,
	}
	rowEvent := func(table string) *binlogdatapb.VEvent {
		return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: table}}
	}

	tests := []struct {
		name   string
		events []*binlogdatapb.VEvent
		want   bool
	}{
		{"no events", nil, false},
		{"plain table", []*binlogdatapb.VEvent{rowEvent("plain")}, false},
		{"missing plan", []*binlogdatapb.VEvent{rowEvent("unknown"), rowEvent("nilp")}, false},
		{"extra table", []*binlogdatapb.VEvent{rowEvent("extra")}, true},
		{"extra table after plain", []*binlogdatapb.VEvent{rowEvent("plain"), rowEvent("extra")}, true},
		{"non-row event on extra table", []*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_FIELD}}, false},
		{"row event without row data", []*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_ROW}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, txnTouchesExtraUniqueSecondary(tt.events, plans))
		})
	}
}
