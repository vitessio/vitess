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

package maintained

import (
	"context"
	"errors"
	"testing"
	"vitess.io/vitess/go/mysql/collations"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// keySum is a test value: the sum of its rows' keys, the first column. A row
// routed to the wrong chunk changes the sum.
type keySum struct {
	sum, pending int64
}

func (v *keySum) Bind([]*querypb.Field) error { return nil }

func (v *keySum) OnRow(rc *binlogdatapb.RowChange) error {
	key := func(r *querypb.Row) int64 {
		n, err := sqltypes.MakeRowTrusted(keyFields, r)[0].ToInt64()
		if err != nil {
			panic(err)
		}
		return n
	}
	if rc.Before != nil {
		v.pending -= key(rc.Before)
	}
	if rc.After != nil {
		v.pending += key(rc.After)
	}
	return nil
}

func (v *keySum) CommitPending() error { v.sum += v.pending; v.pending = 0; return nil }
func (v *keySum) DiscardPending()      { v.pending = 0 }
func (v *keySum) Truncate() error      { v.sum = 0; return nil }
func (v *keySum) Snapshot() any        { return v.sum }

type keySumMaintainer struct{}

func (keySumMaintainer) Kind() string { return rowCountKind }
func (keySumMaintainer) TabletTypes() []topodatapb.TabletType {
	return []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}
}

func (keySumMaintainer) Seed(context.Context, Spec, *SeedSource) (Value, error) {
	return nil, errors.New("not seeded from MySQL")
}

func (keySumMaintainer) Merge(into, from Value) error {
	into.(*keySum).sum += from.(*keySum).sum
	return nil
}

func keyRow(k int64) *querypb.Row {
	return sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewInt64(k), sqltypes.NewVarBinary("b")})
}

var keyFields = []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "b", Type: querypb.Type_BLOB}}

// keyTxn is a transaction at position n with the given row changes of t1.
func keyTxn(t *testing.T, n int, rcs ...*binlogdatapb.RowChange) []*binlogdatapb.VEvent {
	return []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_BEGIN},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t1", RowChanges: rcs}},
		gtidEv(t, n),
		{Type: binlogdatapb.VEventType_COMMIT},
	}
}

func ins(k int64) *binlogdatapb.RowChange { return &binlogdatapb.RowChange{After: keyRow(k)} }
func del(k int64) *binlogdatapb.RowChange { return &binlogdatapb.RowChange{Before: keyRow(k)} }
func upd(from, to int64) *binlogdatapb.RowChange {
	return &binlogdatapb.RowChange{Before: keyRow(from), After: keyRow(to)}
}

// restart starts a stream for in from the least of its positions, as the
// engine does after a chunk is installed.
func restart(t *testing.T, in *instance) *harness {
	h := newHarness(t, in)
	h.send(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "t1", Fields: keyFields}})
	return h
}

func copyStatus(in *instance) (State, Reason, *copyState) {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.state, in.reason, in.copy
}

// TestChunkedSeedRouting drives a chunked seed through three chunks, with
// row changes in the value's range, the chunk's, both, and neither, from
// streams restarted at the lesser position.
func TestChunkedSeedRouting(t *testing.T) {
	key := intChunkKey()
	in := newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
	// Keys 1..10 at position 5.
	gen, err := in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), key, intKey(10))
	require.NoError(t, err)
	h := restart(t, in)
	// Keys 3 and 10, the last read, are the value's; key 50 isn't read yet.
	h.send(keyTxn(t, 6, ins(3), ins(10), ins(50))...)

	// Keys 11..20 at position 6: already where the value is, so merged.
	require.NoError(t, in.addChunk(gen, &keySum{sum: 155}, gtidPos(t, 6), intKey(20), false))
	_, reason, c := copyStatus(in)
	require.NotNil(t, c)
	assert.Equal(t, ReasonCopying, reason)
	assert.Nil(t, c.chunk)
	assert.Equal(t, intKey(20), c.through)

	// Keys 21..60 at position 8, which holds 25, 30 and 50: the value is
	// behind, at 6, so the stream restarts there.
	require.NoError(t, in.addChunk(gen, &keySum{sum: 105}, gtidPos(t, 8), intKey(60), false))
	h = restart(t, in)
	// 20, the value's last key, is deleted where only the value lacks it.
	h.send(keyTxn(t, 7, ins(25), del(20))...)
	h.send(keyTxn(t, 8, ins(30))...)
	_, _, c = copyStatus(in)
	assert.Nil(t, c.chunk, "merged once both reached 8")
	assert.Equal(t, intKey(60), c.through)
	// 15 moves past what has been read: it leaves the value.
	h.send(keyTxn(t, 9, upd(15, 70))...)

	// The last chunk, keys above 60 at position 10, which holds 70, 99 and
	// 80. The value, at 9, still needs transaction 10, which moves 30, in
	// the value, to 80, in the chunk; the chunk already has it.
	require.NoError(t, in.addChunk(gen, &keySum{sum: 249}, gtidPos(t, 10), intKey(60), true))
	h = restart(t, in)
	h.send(keyTxn(t, 10, ins(99), upd(30, 80))...)
	state, reason, c := copyStatus(in)
	assert.Nil(t, c)
	require.Equal(t, StateServing, state, "%s", reason)
	n, pos := count(t, in)
	// At 10: 1..10, 3 and 10 (68), 11..20 without 15 and 20 (120), 25, 50,
	// 70, 80 and 99.
	assert.EqualValues(t, 68+120+25+50+70+80+99, n)
	assert.True(t, pos.Equal(gtidPos(t, 10)))
	require.NoError(t, in.waitChunkMerged(t.Context(), gen))

	// A later transaction applies normally.
	h.send(keyTxn(t, 11, ins(1000))...)
	n, _ = count(t, in)
	assert.EqualValues(t, 1512, n)
}

// TestChunkedSeedUnsplittable: a row that moves from the value to the chunk
// with an after image that needs its before image stops the seed, and the
// instance's later seeds read the table whole.
func TestChunkedSeedUnsplittable(t *testing.T) {
	in := newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
	gen, err := in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), intChunkKey(), intKey(10))
	require.NoError(t, err)
	// The chunk is ahead of the value, so not merged yet.
	require.NoError(t, in.addChunk(gen, &keySum{sum: 155}, gtidPos(t, 6), intKey(20), false))
	h := restart(t, in)
	rc := upd(5, 15)
	// NOBLOB: the after image leaves out the unchanged blob.
	rc.AfterDataColumns = &binlogdatapb.RowChange_Bitmap{Count: 2, Cols: []byte{0x01}}
	h.send(keyTxn(t, 6, rc)...)
	state, reason, c := copyStatus(in)
	assert.Equal(t, StateInvalid, state)
	assert.Equal(t, ReasonCopy, reason)
	assert.Nil(t, c)
	assert.True(t, in.wholeSeeds)
	var stopped *copyStoppedError
	require.ErrorAs(t, in.waitChunkMerged(t.Context(), gen), &stopped)

	// The same change within one part needs no split.
	in = newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
	_, err = in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), intChunkKey(), intKey(10))
	require.NoError(t, err)
	h = restart(t, in)
	rc = upd(5, 7)
	rc.AfterDataColumns = &binlogdatapb.RowChange_Bitmap{Count: 2, Cols: []byte{0x01}}
	h.send(keyTxn(t, 6, rc)...)
	_, reason, c = copyStatus(in)
	assert.Equal(t, ReasonCopying, reason)
	require.NotNil(t, c)
	assert.EqualValues(t, 57, in.value.Snapshot())
}

// TestChunkedSeedDDL: a DDL that changes the table's rows stops a chunked
// seed; one on another table advances both parts.
func TestChunkedSeedDDL(t *testing.T) {
	in := newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
	gen, err := in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), intChunkKey(), intKey(10))
	require.NoError(t, err)
	require.NoError(t, in.addChunk(gen, &keySum{sum: 155}, gtidPos(t, 6), intKey(20), false))
	h := restart(t, in)
	h.send(ddlEv(t, 6, "alter table t2 add column c int")...)
	_, reason, c := copyStatus(in)
	assert.Equal(t, ReasonCopying, reason)
	assert.Nil(t, c.chunk, "both at 6: merged")
	h.send(ddlEv(t, 7, "truncate table t1")...)
	state, reason, _ := copyStatus(in)
	assert.Equal(t, StateInvalid, state)
	assert.Equal(t, ReasonDDL, reason)
	assert.False(t, in.wholeSeeds)
}

func intKey(n int64) keyVal { return keyVal{v: sqltypes.NewInt64(n)} }

func intChunkKey() chunkKey {
	return chunkKey{name: "id", env: collations.MySQL8(), coll: collations.CollationBinaryID, unique: true}
}
