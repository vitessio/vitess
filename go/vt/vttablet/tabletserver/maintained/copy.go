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
}

// chunk is a value of the rows whose key is in (copyState.through, through],
// or above copyState.through if last, kept current from its own position.
type chunk struct {
	value   Value
	pos     replication.Position
	through keyVal
	last    bool
	pending bool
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
	in.value, in.pos = v, pos
	in.state, in.reason = StateSeeding, ReasonCopying
	in.copy = &copyState{gen: in.copyGen, key: key, through: through, keyIdx: -1}
	in.restartLocked()
	return in.copyGen, nil
}

// addChunk installs the next chunk of the chunked seed gen. The stream
// restarts, from the lesser of the chunk's position and the value's.
func (in *instance) addChunk(gen uint64, v Value, pos replication.Position, through keyVal, last bool) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	c := in.copy
	if c == nil || c.gen != gen {
		return in.copyStoppedLocked()
	}
	c.chunk = &chunk{value: v, pos: pos, through: through, last: last}
	c.keyIdx = -1
	in.restartLocked()
	// On an idle table and shard, the chunk may already be at the value's
	// position, and no transaction would come to merge it.
	in.mergeChunkLocked()
	return nil
}

// restartLocked starts a new epoch, so the engine restarts the stream for
// the instance, and wakes the engine.
func (in *instance) restartLocked() {
	// A transaction the old stream was in the middle of is replayed by the
	// new one.
	if in.pending {
		in.value.DiscardPending()
	}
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
// its rows: the before image's row to the part its key is in, the after
// image's to the part its key is in. A row change whose two rows are in
// different parts is split in two, if its after image stands alone.
func (in *instance) copyRowLocked(rc *binlogdatapb.RowChange) {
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
	apply := func(seg segment, part *binlogdatapb.RowChange) bool {
		switch seg {
		case segValue:
			return in.applyRowLocked(in.value, &in.pending, part)
		case segChunk:
			ch := c.chunk
			return in.applyRowLocked(ch.value, &ch.pending, part)
		}
		return true
	}
	switch {
	case rc.Before == nil:
		apply(after, rc)
	case rc.After == nil, before == after:
		apply(before, rc)
	case after != segNone && !(covered(rc.AfterDataColumns) && empty(rc.JsonPartialValues)):
		// The after image needs the before image, which goes elsewhere.
		in.invalidateLocked(ReasonCopy)
	default:
		if apply(before, &binlogdatapb.RowChange{Before: rc.Before, BeforeDataColumns: rc.BeforeDataColumns}) {
			apply(after, &binlogdatapb.RowChange{After: rc.After, AfterDataColumns: rc.AfterDataColumns})
		}
	}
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
