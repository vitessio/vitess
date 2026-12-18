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
	"fmt"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

// copyState is a chunked seed in progress (see chunk.go). The instance's
// value covers the rows whose key is at most through; the stream keeps those
// current and ignores row changes above.
type copyState struct {
	gen     uint64
	key     chunkKey
	through keyVal
	// keyIdx is the key column's index in the stream's fields, or -1
	// before the stream described them.
	keyIdx int
	// chunk is the newest chunk, until it reaches the value's position and
	// is merged into it.
	chunk *chunk
	// buf, while the next chunk is read, holds the row changes above
	// through, so that the chunk can be brought up to date without
	// restarting the stream (see chunkBuffer).
	buf *chunkBuffer
}

// chunkBuffer holds the row changes to rows above the copied range, from
// just before a chunk's snapshot is taken until the chunk is installed.
// The stream's position when it starts is at most the snapshot's, so it
// holds every transaction after the snapshot's position: addChunk replays
// those into the chunk, which then needn't restart the stream. Restarting
// the stream is costly on MySQL: to find a GTID position, it reads the
// binlog file that holds it from the start.
type chunkBuffer struct {
	// start is the instance's position when the buffer started.
	start replication.Position
	txns  []bufferedTxn
	// cur is the current transaction's row changes.
	cur []*binlogdatapb.RowChange
	// size estimates the row changes' memory (see rowChangeOverhead),
	// which the buffer has taken from budget.
	size   int
	budget *bufferBudget
	// unusable is set when the buffer can't bring a chunk up to date: it
	// ran out of budget, or holds half of a row change that can't be split.
	// Its chunk restarts the stream.
	unusable bool
}

type bufferedTxn struct {
	pos  replication.Position
	rows []*binlogdatapb.RowChange
}

// bufferBudget is the memory, in bytes, that the chunk buffers of all of an
// engine's seeds may hold together (Config.SeedChunkBuffer), so that seeds
// of many tables at once can't hold more than one seed may.
type bufferBudget struct {
	total int64
	used  atomic.Int64
}

func newBufferBudget(total int) *bufferBudget {
	return &bufferBudget{total: int64(total)}
}

// take reserves n bytes, and reports whether they were left.
func (b *bufferBudget) take(n int) bool {
	if b.used.Add(int64(n)) > b.total {
		b.used.Add(-int64(n))
		return false
	}
	return true
}

func (b *bufferBudget) give(n int) {
	b.used.Add(-int64(n))
}

// startChunkBuffer starts a buffer for the next chunk of the chunked seed
// gen, whose row changes take their memory from budget. Call it before the
// chunk's snapshot is taken.
func (in *instance) startChunkBuffer(gen uint64, budget *bufferBudget) {
	in.mu.Lock()
	defer in.mu.Unlock()
	c := in.copy
	if c == nil || c.gen != gen || c.chunk != nil || budget == nil || budget.total <= 0 {
		return
	}
	c.buf.release()
	c.buf = &chunkBuffer{start: in.pos, budget: budget}
}

// dropChunkBuffer frees the buffer of the chunked seed gen, whose chunk
// failed: the next try starts another.
func (in *instance) dropChunkBuffer(gen uint64) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if c := in.copy; c != nil && c.gen == gen {
		c.buf.release()
		c.buf = nil
	}
}

// chunkBufferStart returns where the chunked seed gen's buffer started, or
// a zero position if it has none.
func (in *instance) chunkBufferStart(gen uint64) replication.Position {
	in.mu.Lock()
	defer in.mu.Unlock()
	if c := in.copy; c != nil && c.gen == gen && c.buf != nil {
		return c.buf.start
	}
	return replication.Position{}
}

// rowChangeOverhead is about how much memory a buffered row change takes
// beyond its encoded size (SizeVT): the RowChange, its Rows, their lengths
// and values, and the buffer's pointer to it. A narrow row's encoding is
// a small part of its memory: an inserted row of a bigint, an int and a
// one-character varchar encodes to 26 bytes and takes 319 on the heap, so
// counting only the encoding let a 64 MB buffer hold several hundred MB.
const rowChangeOverhead = 256

func (b *chunkBuffer) add(rc *binlogdatapb.RowChange) {
	if b.unusable {
		return
	}
	n := rc.SizeVT() + rowChangeOverhead
	if !b.budget.take(n) {
		b.drop()
		return
	}
	b.size += n
	b.cur = append(b.cur, rc)
}

// drop makes the buffer unusable, and frees what it holds.
func (b *chunkBuffer) drop() {
	b.unusable, b.txns, b.cur = true, nil, nil
	b.release()
}

// release gives the buffer's memory back to its budget. A nil buffer has
// none.
func (b *chunkBuffer) release() {
	if b != nil && b.budget != nil {
		b.budget.give(b.size)
		b.size = 0
	}
}

// bufferLocked returns the instance's chunk buffer, or nil.
func (in *instance) bufferLocked() *chunkBuffer {
	if in.copy == nil {
		return nil
	}
	return in.copy.buf
}

// bufferPendingLocked reports whether the buffer holds row changes of an
// unfinished transaction.
func (in *instance) bufferPendingLocked() bool {
	b := in.bufferLocked()
	return b != nil && len(b.cur) > 0
}

// bufferCommitLocked ends the buffer's current transaction at pos.
func (in *instance) bufferCommitLocked(pos replication.Position) {
	if b := in.bufferLocked(); b != nil && len(b.cur) > 0 {
		b.txns = append(b.txns, bufferedTxn{pos: pos, rows: b.cur})
		b.cur = nil
	}
}

// bufferRestartLocked drops the buffer's unfinished transaction, which a
// restarted stream replays.
func (in *instance) bufferRestartLocked() {
	if b := in.bufferLocked(); b != nil {
		b.cur = nil
	}
}

// installBufferedLocked brings the new chunk up to date from the buffer,
// and reports whether it did. If not, the stream must restart for it.
func (in *instance) installBufferedLocked() bool {
	c := in.copy
	ch, b := c.chunk, c.buf
	c.buf = nil
	defer b.release()
	if b == nil || b.unusable || !ch.pos.AtLeast(b.start) {
		return false
	}
	replay := false
	switch {
	case in.pos.AtLeast(ch.pos):
		// The stream passed the snapshot: replay what came after it.
		replay = true
	case ch.pos.AtLeast(in.pos):
		// The stream hasn't reached the snapshot yet, and will bring the
		// chunk the transactions after it. The buffer holds none of those,
		// but maybe the start of the current transaction.
	default:
		return false
	}
	if in.bound {
		if err := ch.value.Bind(in.streamFields); err != nil {
			in.invalidateLocked(ReasonBind)
			return true
		}
		if !in.chunkBaseLocked() {
			return true
		}
	}
	if replay {
		for _, t := range b.txns {
			if ch.pos.AtLeast(t.pos) {
				// In the snapshot.
				continue
			}
			if !t.pos.AtLeast(ch.pos) {
				in.positionGapLocked()
				return true
			}
			for _, rc := range t.rows {
				if in.copyRowLocked(rc, in.replayRowLocked); in.copy == nil {
					return true
				}
			}
			if ch.pending {
				ch.pending = false
				if err := ch.value.CommitPending(); err != nil {
					in.invalidateLocked(ReasonRow)
					return true
				}
			}
			ch.pos = t.pos
		}
		// The buffer held every change above the copied range up to the
		// stream's position.
		ch.pos = in.pos
	}
	// The current transaction's changes so far; its commit decides whether
	// the chunk keeps them.
	for _, rc := range b.cur {
		if in.copyRowLocked(rc, in.replayRowLocked); in.copy == nil {
			return true
		}
	}
	return true
}

// chunk is a value of the rows whose key is in (copyState.through, through],
// or above copyState.through if last, kept current from its own position.
type chunk struct {
	value   Value
	pos     replication.Position
	through keyVal
	last    bool
	pending bool
	// base are the rows a lock-free snapshot left out, at their states at
	// pos, as row changes that insert them; the chunk gets them once it is
	// bound to the stream's fields (see lockfree.go).
	base []*binlogdatapb.RowChange
}

// copyStoppedError reports that a chunked seed stopped because its instance
// was invalidated, or stopped, while it ran.
type copyStoppedError struct {
	key    Key
	state  State
	reason Reason
}

func (e *copyStoppedError) Error() string {
	return fmt.Sprintf("the chunked seed of %s stopped: the instance is %s (%s)", e.key, e.state, e.reason)
}

func (in *instance) copyStoppedLocked() error {
	return &copyStoppedError{key: in.spec.Key(), state: in.state, reason: in.reason}
}

func (in *instance) chunkLocked() *chunk {
	if in.copy == nil {
		return nil
	}
	return in.copy.chunk
}

func (in *instance) chunkPendingLocked() bool {
	ch := in.chunkLocked()
	return ch != nil && ch.pending
}

// dropCopyLocked ends a chunked seed in progress, if there is one.
func (in *instance) dropCopyLocked() {
	if ch := in.chunkLocked(); ch != nil && ch.pending {
		ch.value.DiscardPending()
	}
	if in.copy != nil {
		in.copy.buf.release()
	}
	in.copy = nil
}

// startCopy installs the first chunk of a chunked seed, v at pos, which
// covers the rows whose key is at most through. It returns the seed's
// generation, for addChunk and waitChunkMerged.
func (in *instance) startCopy(v Value, pos replication.Position, key chunkKey, through keyVal) (uint64, error) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.state == StateStopped {
		return 0, in.copyStoppedLocked()
	}
	in.copyGen++
	if in.copy != nil {
		in.copy.buf.release()
	}
	in.value, in.pos = v, pos
	in.state, in.reason = StateSeeding, ReasonCopying
	in.copy = &copyState{gen: in.copyGen, key: key, through: through, keyIdx: -1}
	in.restartLocked()
	return in.copyGen, nil
}

// addChunk installs the next chunk of the chunked seed gen. Its buffer
// brings it up to date, if it can; if not, the stream restarts, from the
// lesser of the chunk's position and the value's, and addChunk reports that.
func (in *instance) addChunk(gen uint64, v Value, pos replication.Position, through keyVal, last bool, base []*binlogdatapb.RowChange) (restarted bool, err error) {
	in.mu.Lock()
	defer in.mu.Unlock()
	c := in.copy
	if c == nil || c.gen != gen {
		return false, in.copyStoppedLocked()
	}
	c.chunk = &chunk{value: v, pos: pos, through: through, last: last, base: base}
	if !in.installBufferedLocked() {
		c.keyIdx = -1
		in.restartLocked()
		restarted = true
	}
	if in.copy != nil {
		// On an idle table and shard, the chunk may already be at the
		// value's position, and no transaction would come to merge it.
		in.mergeChunkLocked()
	}
	return restarted, nil
}

// chunkBaseLocked inserts the rows a lock-free snapshot left out into the
// bound chunk, once. It reports false if that invalidated the instance.
func (in *instance) chunkBaseLocked() bool {
	ch := in.chunkLocked()
	if ch == nil || ch.base == nil {
		return true
	}
	base := ch.base
	ch.base = nil
	for _, rc := range base {
		if in.copyRowLocked(rc, in.replayRowLocked); in.copy == nil {
			return false
		}
	}
	if ch.pending {
		ch.pending = false
		if err := ch.value.CommitPending(); err != nil {
			in.invalidateLocked(ReasonRow)
			return false
		}
	}
	return true
}

// restartLocked starts a new epoch, so the engine restarts the stream for
// the instance, and wakes the engine.
func (in *instance) restartLocked() {
	// A transaction the old stream was in the middle of is replayed by the
	// new one.
	if in.pending {
		in.value.DiscardPending()
	}
	in.bufferRestartLocked()
	in.epoch++
	in.bound = false
	in.inTxn = false
	in.pending = false
	in.broadcastLocked()
	in.notify()
}

// waitChunkMerged returns once the chunked seed gen has no chunk waiting to
// be merged, or, if its last chunk was merged, once the instance serves. It
// returns a copyStoppedError if the instance was invalidated meanwhile.
func (in *instance) waitChunkMerged(ctx context.Context, gen uint64) error {
	for {
		in.mu.Lock()
		c := in.copy
		switch {
		case c == nil && in.servingLocked() && in.copyGen == gen:
			in.mu.Unlock()
			return nil
		case c == nil || c.gen != gen:
			err := in.copyStoppedLocked()
			in.mu.Unlock()
			return err
		case c.chunk == nil:
			in.mu.Unlock()
			return nil
		}
		ch := in.changed
		in.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// mergeChunkLocked merges the chunk into the value once both are at the same
// position, between transactions. After the last chunk, the instance serves.
func (in *instance) mergeChunkLocked() {
	ch := in.chunkLocked()
	if ch == nil || in.pending || ch.pending || !ch.pos.Equal(in.pos) {
		return
	}
	if err := in.maint.(ChunkMaintainer).Merge(in.value, ch.value); err != nil {
		in.lastErr = err.Error()
		if seedFailureReason(err) == ReasonUnsupported {
			// Such as more buckets than the cap, once merged.
			in.invalidateLocked(ReasonUnsupported)
		} else {
			in.invalidateLocked(ReasonCopy)
		}
		return
	}
	in.copy.through, in.copy.chunk = ch.through, nil
	if ch.last {
		in.copy.buf.release()
		in.copy = nil
		in.state, in.reason = StateServing, ReasonNone
		in.installedAt = time.Now()
		in.stats.seeded()
	}
	in.broadcastLocked()
}

// segment says which part of a chunked seed a key belongs to.
type segment int

const (
	segNone  segment = iota // not yet read: above the value and the chunk
	segValue                // the value
	segChunk                // the chunk
)

func (in *instance) segmentLocked(k keyVal) (segment, error) {
	c := in.copy
	if order, err := c.key.compare(k, c.through); err != nil || order <= 0 {
		return segValue, err
	}
	ch := c.chunk
	if ch == nil {
		return segNone, nil
	}
	if ch.last {
		return segChunk, nil
	}
	if order, err := c.key.compare(k, ch.through); err != nil || order <= 0 {
		return segChunk, err
	}
	return segNone, nil
}

// copyCompareFailedLocked invalidates the instance when Go can't compare a
// row change's key with a part's bounds. Its next seeds use one snapshot.
func (in *instance) copyCompareFailedLocked(err error) {
	in.lastErr = err.Error()
	in.invalidateLocked(ReasonCopy)
}

// imageKey returns the key of a row image, and whether the image holds it.
func (in *instance) imageKeyLocked(row *querypb.Row, present *binlogdatapb.RowChange_Bitmap) (keyVal, bool, error) {
	c := in.copy
	if present != nil && !bit(present, c.keyIdx) {
		return keyVal{}, false, nil
	}
	vals := sqltypes.MakeRowTrusted(in.streamFields, row)
	k, err := c.key.parse(vals[c.keyIdx])
	return k, true, err
}

// copyRowLocked sends a row change to the parts of a chunked seed that hold
// its rows, through apply: the before image's row to the part its key is
// in, the after image's to the part its key is in. A row change whose two
// rows are in different parts is split in two, if its after image stands
// alone.
func (in *instance) copyRowLocked(rc *binlogdatapb.RowChange, apply func(segment, *binlogdatapb.RowChange) bool) {
	c := in.copy
	if c.keyIdx < 0 {
		in.invalidateLocked(ReasonNoFields)
		return
	}
	var before, after segment
	var beforeKey keyVal
	if rc.Before != nil {
		k, ok, err := in.imageKeyLocked(rc.Before, rc.BeforeDataColumns)
		if err != nil || !ok {
			in.invalidateLocked(ReasonRowImage)
			return
		}
		if before, err = in.segmentLocked(k); err != nil {
			in.copyCompareFailedLocked(err)
			return
		}
		beforeKey = k
	}
	if rc.After != nil {
		k, ok, err := in.imageKeyLocked(rc.After, rc.AfterDataColumns)
		switch {
		case err != nil:
			in.invalidateLocked(ReasonRowImage)
			return
		case !ok:
			// A MINIMAL after image leaves out an unchanged key.
			if rc.Before == nil {
				in.invalidateLocked(ReasonRowImage)
				return
			}
			k = beforeKey
		}
		if after, err = in.segmentLocked(k); err != nil {
			in.copyCompareFailedLocked(err)
			return
		}
	}
	standalone := covered(rc.AfterDataColumns) && empty(rc.JsonPartialValues)
	switch {
	case rc.Before == nil:
		apply(after, rc)
	case rc.After == nil, before == after:
		apply(before, rc)
	case after != segNone && !standalone:
		// The after image needs the before image, which goes elsewhere.
		in.invalidateLocked(ReasonCopy)
	case !standalone:
		// The same, for a row the next chunk will hold: its buffer can't
		// bring it up to date.
		if b := in.bufferLocked(); b != nil {
			b.drop()
		}
		apply(before, &binlogdatapb.RowChange{Before: rc.Before, BeforeDataColumns: rc.BeforeDataColumns})
	default:
		if apply(before, &binlogdatapb.RowChange{Before: rc.Before, BeforeDataColumns: rc.BeforeDataColumns}) {
			apply(after, &binlogdatapb.RowChange{After: rc.After, AfterDataColumns: rc.AfterDataColumns})
		}
	}
}

// liveRowLocked applies a part of a row change from the stream: to the
// value, or the chunk, or the buffer for the next chunk.
func (in *instance) liveRowLocked(seg segment, part *binlogdatapb.RowChange) bool {
	switch seg {
	case segValue:
		return in.applyRowLocked(in.value, &in.pending, part)
	case segChunk:
		ch := in.copy.chunk
		return in.applyRowLocked(ch.value, &ch.pending, part)
	}
	if b := in.bufferLocked(); b != nil {
		b.add(part)
	}
	return true
}

// replayRowLocked applies a part of a buffered row change to the new chunk.
// The buffer only holds rows above the value's.
func (in *instance) replayRowLocked(seg segment, part *binlogdatapb.RowChange) bool {
	switch seg {
	case segValue:
		in.invalidateLocked(ReasonProtocol)
		return false
	case segChunk:
		ch := in.copy.chunk
		return in.applyRowLocked(ch.value, &ch.pending, part)
	}
	return true
}

// copyDDLLocked handles a DDL at pos during a chunked seed. A DDL that
// changes the table stops the seed, which starts again; any other advances
// both parts.
func (in *instance) copyDDLLocked(pos replication.Position, action ddlAction, reason Reason) {
	ch := in.chunkLocked()
	if in.pos.AtLeast(pos) && (ch == nil || ch.pos.AtLeast(pos)) {
		// Replayed.
		return
	}
	if action != ddlIgnore {
		if action == ddlTruncate {
			reason = ReasonDDL
		}
		in.invalidateLocked(reason)
		return
	}
	if ch != nil && !ch.pos.AtLeast(pos) {
		if !pos.AtLeast(ch.pos) {
			in.positionGapLocked()
			return
		}
		ch.pos = pos
	}
	if !in.pos.AtLeast(pos) {
		if !pos.AtLeast(in.pos) {
			in.positionGapLocked()
			return
		}
		in.advanceLocked(pos)
	}
	in.mergeChunkLocked()
}

// streamPositionsLocked returns the positions the stream must continue: the
// value's, and the chunk's if there is one.
func (in *instance) streamPositionsLocked() []replication.Position {
	if ch := in.chunkLocked(); ch != nil {
		return []replication.Position{in.pos, ch.pos}
	}
	return []replication.Position{in.pos}
}
