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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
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
	requireRestart(t)(in.addChunk(gen, &keySum{sum: 155}, gtidPos(t, 6), intKey(20), false, nil))
	_, reason, c := copyStatus(in)
	require.NotNil(t, c)
	assert.Equal(t, ReasonCopying, reason)
	assert.Nil(t, c.chunk)
	assert.Equal(t, intKey(20), c.through)

	// Keys 21..60 at position 8, which holds 25, 30 and 50: the value is
	// behind, at 6, so the stream restarts there.
	requireRestart(t)(in.addChunk(gen, &keySum{sum: 105}, gtidPos(t, 8), intKey(60), false, nil))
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
	requireRestart(t)(in.addChunk(gen, &keySum{sum: 249}, gtidPos(t, 10), intKey(60), true, nil))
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
	requireRestart(t)(in.addChunk(gen, &keySum{sum: 155}, gtidPos(t, 6), intKey(20), false, nil))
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
	requireRestart(t)(in.addChunk(gen, &keySum{sum: 155}, gtidPos(t, 6), intKey(20), false, nil))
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

// requireRestart checks an addChunk without a buffer: it restarts the
// stream.
func requireRestart(t *testing.T) func(bool, error) {
	return func(restarted bool, err error) {
		t.Helper()
		require.NoError(t, err)
		assert.True(t, restarted)
	}
}

// TestChunkedSeedBuffered drives a chunked seed whose chunks are brought up
// to date from their buffers, without restarting the stream: transactions
// before the chunk's snapshot are skipped, those after it replayed, rows
// above the chunk ignored, and a transaction open when the chunk is
// installed is finished by the stream.
func TestChunkedSeedBuffered(t *testing.T) {
	key := intChunkKey()
	in := newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
	// Keys 1..10 at position 5.
	gen, err := in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), key, intKey(10))
	require.NoError(t, err)
	h := restart(t, in)
	h.send(keyTxn(t, 6, ins(3), ins(50))...)

	// The next chunk's buffer starts at 6, before its snapshot at 8.
	in.startChunkBuffer(gen, newBufferBudget(1<<20))
	h.send(keyTxn(t, 7, ins(25))...)
	// 5 moves from the value to the chunk's range.
	h.send(keyTxn(t, 8, upd(5, 30))...)
	// After the snapshot: 70 is above the chunk.
	h.send(keyTxn(t, 9, ins(40), ins(70))...)
	// 45 moves from the chunk's range to the value.
	h.send(keyTxn(t, 10, upd(45, 8))...)

	// Keys 11..60 at 8: 11..20, 25, 30 and 50.
	restarted, err := in.addChunk(gen, &keySum{sum: 155 + 25 + 30 + 50}, gtidPos(t, 8), intKey(60), false, nil)
	require.NoError(t, err)
	assert.False(t, restarted)
	_, reason, c := copyStatus(in)
	require.NotNil(t, c, "%s", reason)
	assert.Nil(t, c.chunk, "brought to 10 and merged")
	assert.Equal(t, intKey(60), c.through)
	in.mu.Lock()
	n, pos := in.value.Snapshot().(int64), in.pos
	in.mu.Unlock()
	// The value: 1..10, +3, -5, +8. The chunk: 260, +40, -45.
	assert.EqualValues(t, 61+255, n)
	assert.True(t, pos.Equal(gtidPos(t, 10)))

	// The last chunk: its buffer starts at 10, and a transaction is open
	// when the chunk, read at 10, is installed.
	in.startChunkBuffer(gen, newBufferBudget(1<<20))
	txn := keyTxn(t, 11, ins(80), ins(9))
	h.send(txn[:2]...)
	restarted, err = in.addChunk(gen, &keySum{sum: 70}, gtidPos(t, 10), intKey(60), true, nil)
	require.NoError(t, err)
	assert.False(t, restarted)
	h.send(txn[2:]...)
	state, reason, c := copyStatus(in)
	assert.Nil(t, c)
	require.Equal(t, StateServing, state, "%s", reason)
	n, pos = count(t, in)
	assert.EqualValues(t, 316+70+80+9, n)
	assert.True(t, pos.Equal(gtidPos(t, 11)))
}

// TestChunkedSeedBufferFallsBack: a chunk restarts the stream when its
// buffer ran out of budget, by the row changes' encoding or by their number
// (each counts rowChangeOverhead too), held half of an update that can't be
// split, or started after the chunk's snapshot.
func TestChunkedSeedBufferFallsBack(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		snap  int
		txn   *binlogdatapb.RowChange
	}{
		{"limit", 10, 7, ins(25)},
		{"overhead", rowChangeOverhead, 7, ins(25)},
		{"partial", 1 << 20, 7, &binlogdatapb.RowChange{
			Before: keyRow(5), After: keyRow(30),
			AfterDataColumns: &binlogdatapb.RowChange_Bitmap{Count: 2, Cols: []byte{1}},
		}},
		{"late", 1 << 20, 5, ins(25)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
			gen, err := in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), intChunkKey(), intKey(10))
			require.NoError(t, err)
			h := restart(t, in)
			h.send(keyTxn(t, 6, ins(3))...)
			in.startChunkBuffer(gen, newBufferBudget(tc.limit))
			h.send(keyTxn(t, 7, tc.txn)...)
			h.send(keyTxn(t, 8, ins(40))...)
			restarted, err := in.addChunk(gen, &keySum{sum: 155}, gtidPos(t, tc.snap), intKey(60), false, nil)
			require.NoError(t, err)
			assert.True(t, restarted)
		})
	}
}

// TestLockFreeWaitProgress checks how long a lock-free chunk waits for the
// stream to pass its high position, 9: past the stall timeout while the
// stream delivers the rows of a large transaction, but no longer than that
// once it stops, and never past the wait.
func TestLockFreeWaitProgress(t *testing.T) {
	const stall = 100 * time.Millisecond
	cases := []struct {
		name string
		wait time.Duration
		// rows of transaction 8 arrive every 40 ms; commit says whether it
		// commits, and 9 follows.
		rows   int
		commit bool
		want   string
	}{
		{name: "progress", wait: 5 * time.Second, rows: 10, commit: true},
		{name: "stalled", wait: 5 * time.Second, want: "made no progress"},
		{name: "deadline", wait: 300 * time.Millisecond, rows: 20, want: "within 300ms"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
			gen, err := in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), intChunkKey(), intKey(10))
			require.NoError(t, err)
			h := restart(t, in)
			h.send(keyTxn(t, 6, ins(3))...)
			in.startChunkBuffer(gen, newBufferBudget(1<<20))
			h.send(keyTxn(t, 7, ins(25))...)

			type result struct {
				err  error
				took time.Duration
			}
			done := make(chan result, 1)
			low, high := gtidPos(t, 7), gtidPos(t, 9)
			go func() {
				start := time.Now()
				_, err := in.waitLockFreeWindow(t.Context(), gen, []string{"id"}, low, high, tc.wait, stall)
				done <- result{err, time.Since(start)}
			}()
			if tc.rows > 0 {
				h.send(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_BEGIN})
				for i := range tc.rows {
					time.Sleep(40 * time.Millisecond)
					h.send(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t1", RowChanges: []*binlogdatapb.RowChange{ins(int64(100 + i))}}})
				}
				if tc.commit {
					h.send(gtidEv(t, 8), &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT})
					h.send(keyTxn(t, 9, ins(200))...)
				}
			}
			r := <-done
			if tc.want == "" {
				require.NoError(t, r.err)
				assert.Greater(t, r.took, 2*stall, "it waited past the stall timeout while rows arrived")
				return
			}
			require.ErrorIs(t, r.err, errLockFreeUnusable)
			require.ErrorContains(t, r.err, tc.want)
			if tc.name == "stalled" {
				assert.Less(t, r.took, tc.wait/2, "a stalled stream doesn't hold the snapshot for the whole wait")
			}
		})
	}
}

// TestLockFreeChunk drives a lock-free chunk whose window, between its low
// position 7 and its high position 10, holds an update, a delete and an
// insert: the scan leaves those rows out, and the chunk gets their states at
// 7, so that it is exact at 7. Then the buffer brings it up to date, or, if
// the buffer ran out of budget after the window was read, the restarted
// stream does.
func TestLockFreeChunk(t *testing.T) {
	for _, overflow := range []bool{false, true} {
		name := "buffered"
		if overflow {
			name = "restart"
		}
		t.Run(name, func(t *testing.T) {
			in := newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
			// Keys 1..10 at 5.
			gen, err := in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), intChunkKey(), intKey(10))
			require.NoError(t, err)
			h := restart(t, in)
			h.send(keyTxn(t, 6, ins(3))...)
			in.startChunkBuffer(gen, newBufferBudget(1<<20))
			// At 7, the low position, the chunk's range holds 11..20, 25,
			// 30 and 40.
			h.send(keyTxn(t, 7, ins(25))...)
			// The harness takes each event's position, so a restarted
			// stream needs new events.
			txns := func() [][]*binlogdatapb.VEvent {
				return [][]*binlogdatapb.VEvent{
					keyTxn(t, 8, upd(30, 31)),
					keyTxn(t, 9, del(40)),
					keyTxn(t, 10, ins(45)),
					// After 10, the high position.
					keyTxn(t, 11, upd(31, 32)),
					keyTxn(t, 12, ins(50), ins(70)),
				}
			}
			for _, txn := range txns() {
				h.send(txn...)
			}

			w, err := in.waitLockFreeWindow(t.Context(), gen, []string{"id"}, gtidPos(t, 7), gtidPos(t, 10), time.Second, time.Second)
			require.NoError(t, err)
			assert.Len(t, w.touched, 4, "30, 31, 40 and 45")
			var base []int64
			for _, rc := range w.base {
				n, err := sqltypes.MakeRowTrusted(keyFields, rc.After)[0].ToInt64()
				require.NoError(t, err)
				base = append(base, n)
			}
			assert.Equal(t, []int64{30, 40}, base, "the rows that existed at 7")
			skip, err := w.skip()
			require.NoError(t, err)
			for k, want := range map[int64]bool{25: false, 30: true, 31: true, 40: true, 45: true, 50: false} {
				got, err := skip([]sqltypes.Value{sqltypes.NewInt64(k)})
				require.NoError(t, err)
				assert.Equal(t, want, got, "skip %d", k)
			}

			if overflow {
				in.mu.Lock()
				in.copy.buf.drop()
				in.mu.Unlock()
			}
			// The snapshot saw 8 and 9, say: 11..20, 25 and 31. The scan
			// leaves out 31.
			restarted, err := in.addChunk(gen, &keySum{sum: 155 + 25}, gtidPos(t, 7), intKey(60), false, w.base)
			require.NoError(t, err)
			assert.Equal(t, overflow, restarted)
			if overflow {
				// The new stream starts at 7.
				h = restart(t, in)
				for _, txn := range txns() {
					h.send(txn...)
				}
			}
			_, reason, c := copyStatus(in)
			require.NotNil(t, c, "%s", reason)
			assert.Nil(t, c.chunk, "brought to 12 and merged")
			in.mu.Lock()
			n, pos := in.value.Snapshot().(int64), in.pos
			in.mu.Unlock()
			// The value: 1..10, +3. The chunk at 12: 11..20, 25, 32, 45, 50.
			assert.EqualValues(t, 58+155+25+32+45+50, n)
			assert.True(t, pos.Equal(gtidPos(t, 12)))
		})
	}
}

// TestChunkBufferBudget: the chunk buffers of two seeds share one budget.
// The second runs out while the first holds most of it, and a failed
// chunk's buffer, once dropped, gives its memory back.
func TestChunkBufferBudget(t *testing.T) {
	one := ins(25).SizeVT() + rowChangeOverhead
	budget := newBufferBudget(3 * one)
	// Each seed is another instance; the test's events are all for t1.
	buffered := func(rows ...int64) (*instance, uint64) {
		in := newInstance(rowCountSpec{table: "t1"}, keySumMaintainer{}, "db", nil)
		gen, err := in.startCopy(&keySum{sum: 55}, gtidPos(t, 5), intChunkKey(), intKey(10))
		require.NoError(t, err)
		h := restart(t, in)
		in.startChunkBuffer(gen, budget)
		var rcs []*binlogdatapb.RowChange
		for _, r := range rows {
			rcs = append(rcs, ins(r))
		}
		h.send(keyTxn(t, 6, rcs...)...)
		return in, gen
	}
	unusable := func(in *instance) bool {
		in.mu.Lock()
		defer in.mu.Unlock()
		return in.copy.buf.unusable
	}

	a, genA := buffered(21, 22)
	assert.False(t, unusable(a))
	assert.EqualValues(t, 2*one, budget.used.Load())
	b, _ := buffered(31, 32)
	assert.True(t, unusable(b), "the second seed's buffer has only one row change's memory left")
	assert.EqualValues(t, 2*one, budget.used.Load(), "an unusable buffer holds nothing")

	a.dropChunkBuffer(genA)
	assert.EqualValues(t, 0, budget.used.Load())
	c, _ := buffered(41, 42, 43)
	assert.False(t, unusable(c))
	assert.EqualValues(t, 3*one, budget.used.Load())
}
