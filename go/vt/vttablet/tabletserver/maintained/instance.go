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
	"slices"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql/replication"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// State is an instance's lifecycle state.
type State int

const (
	// StateSeeding: the instance has no value yet, or is getting a new one.
	StateSeeding State = iota
	// StateServing: the value is exact as of the instance's position.
	StateServing
	// StateInvalid: the value can't be vouched for; a reseed is due.
	StateInvalid
	// StateStopped: the instance was removed or its engine closed.
	StateStopped
)

// String returns the state's name.
func (s State) String() string {
	switch s {
	case StateSeeding:
		return "seeding"
	case StateServing:
		return "serving"
	case StateInvalid:
		return "invalid"
	case StateStopped:
		return "stopped"
	}
	return "unknown"
}

// Capture is a value captured at a position.
type Capture struct {
	// Value is the Value's Snapshot.
	Value any
	// Position is the position Value reflects.
	Position replication.Position
}

type captureWaiter struct {
	target replication.Position
	ch     chan Capture // buffered, receives exactly one Capture
}

// instance is one maintained value. Its stream-side methods (begin, fields,
// row, commit, ddl, ...) are called only from a stream goroutine; all methods
// take mu, since readers call in from other goroutines.
//
// Each stream-side method takes the install epoch its stream started with, and
// does nothing if the instance has since been installed anew. A stream that
// is still running when a fresh seed is installed is ahead of the seed's
// position; were it to feed the new value, even an empty commit would move
// the position past transactions the value never saw.
type instance struct {
	// notify tells the engine the instance needs attention, such as a
	// reseed. It must not block.
	notify func()
	spec   Spec
	maint  Maintainer
	target ddlTarget
	// stats counts the instance's invalidations. It may be nil.
	stats *engineStats

	mu     sync.Mutex
	state  State
	reason Reason
	value  Value
	pos    replication.Position
	// changed is closed and replaced whenever pos or state changes, to wake
	// WaitPosition callers.
	changed  chan struct{}
	captures []*captureWaiter

	// Stream-side transaction state.
	bound   bool // a FIELD event was bound since the stream (re)started
	inTxn   bool
	pending bool // OnRow was called in the current transaction
	// applied is set whenever the position advances, and cleared by
	// takeApplied, so the engine can tell a stream that made progress from
	// one that failed straight away.
	applied bool
	// rows counts the row events the stream delivered, so that a lock-free
	// chunk waiting for a position can tell a stream that is working through
	// a large transaction from one that stalled.
	rows uint64

	// epoch counts installs; see installLocked.
	epoch uint64

	// copy is set while a chunked seed is in progress; see chunk.go.
	copy *copyState
	// copyGen counts chunked seeds, so a seed can tell that the instance
	// was invalidated, and seeded anew, under it.
	copyGen uint64
	// wholeSeeds is set once a chunked seed stopped with ReasonCopy: the
	// instance's later seeds each read the table from one snapshot.
	wholeSeeds bool
	// streamFields are the table's columns, as the stream last described
	// them.
	streamFields []*querypb.Field

	// Seed bookkeeping, set by the engine, also guarded by mu.
	seeding     bool
	seedCancel  context.CancelFunc
	failures    int
	nextAttempt time.Time
	lastErr     string
	// throttled is set while the instance's seed waits for the throttler.
	throttled bool

	// Refreshes (see refresh.go). refresh is the instance's refresh in
	// progress; refreshOf is set in a refresh, to the instance it
	// refreshes. refreshedAt is when the last refresh started or ended, and
	// lastRefresh its result.
	refresh     *instance
	refreshOf   *instance
	refreshedAt time.Time
	lastRefresh string
	// refreshNow asks for a refresh at once (Engine.Refresh).
	refreshNow bool

	// tryCheckpoint is set until the first seed after the engine opens or
	// the instance is added, which may continue from a checkpoint instead;
	// checkpointPos is the position of the last checkpoint written or read
	// (see checkpoint.go).
	tryCheckpoint bool
	checkpointPos replication.Position

	// installedAt is when the current value was installed. invalidatedAt
	// and servedFor record an invalidation of a serving value for the engine
	// to schedule the reseed (see Engine.scheduleReseedLocked), which clears
	// them; quickInvalidations counts invalidations in a row that came within
	// Config.StableAfter of their install.
	installedAt        time.Time
	invalidatedAt      time.Time
	servedFor          time.Duration
	quickInvalidations int
}

func newInstance(spec Spec, maint Maintainer, dbName string, notify func()) *instance {
	if notify == nil {
		notify = func() {}
	}
	return &instance{
		notify:  notify,
		spec:    spec,
		maint:   maint,
		target:  newDDLTarget(dbName, spec),
		state:   StateSeeding,
		reason:  ReasonSeeding,
		changed: make(chan struct{}),
	}
}

// broadcastLocked wakes position waiters.
func (in *instance) broadcastLocked() {
	close(in.changed)
	in.changed = make(chan struct{})
}

// invalidateLocked stops the instance serving until it is reseeded.
func (in *instance) invalidateLocked(r Reason) {
	if in.state == StateStopped {
		return
	}
	if in.state == StateServing {
		in.stats.invalidated(r)
		now := time.Now()
		in.invalidatedAt, in.servedFor = now, now.Sub(in.installedAt)
	}
	if in.value != nil && in.pending {
		in.value.DiscardPending()
	}
	if in.copy != nil && r == ReasonCopy {
		in.wholeSeeds = true
	}
	in.dropCopyLocked()
	in.state = StateInvalid
	in.reason = r
	in.value = nil
	in.pending = false
	in.inTxn = false
	in.failCapturesLocked()
	in.broadcastLocked()
	in.notify()
}

func (in *instance) invalidate(r Reason) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.invalidateLocked(r)
}

// invalidateAt invalidates the instance if it is still at epoch.
func (in *instance) invalidateAt(epoch uint64, r Reason) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.epoch == epoch {
		in.invalidateLocked(r)
	}
}

func (in *instance) stop(r Reason) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.invalidateLocked(r)
	in.state = StateStopped
}

// failCapturesLocked closes every pending capture without a value.
func (in *instance) failCapturesLocked() {
	for _, c := range in.captures {
		close(c.ch)
	}
	in.captures = nil
}

// installLocked makes a freshly seeded value current. Each install starts a
// new epoch, so the engine knows to stream from the new position even when
// the instance was already a member of the running stream.
func (in *instance) installLocked(v Value, pos replication.Position) bool {
	if in.state == StateStopped {
		return false
	}
	in.dropCopyLocked()
	in.value = v
	in.pos = pos
	in.installedAt = time.Now()
	in.state = StateServing
	in.reason = ReasonNone
	in.epoch++
	in.bound = false
	in.inTxn = false
	in.pending = false
	in.broadcastLocked()
	return true
}

func (in *instance) install(v Value, pos replication.Position) bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.installLocked(v, pos)
}

// servingLocked reports whether the instance has a value to serve.
func (in *instance) servingLocked() bool {
	return in.state == StateServing && in.value != nil
}

// streamingLocked reports whether the instance takes part in the stream: it
// serves, or a chunked seed has installed its first chunks.
func (in *instance) streamingLocked() bool {
	return in.value != nil && (in.state == StateServing || in.copy != nil)
}

// streamRestarted resets the transaction state when a stream (re)starts. A
// transaction cut off by the restart is replayed by the new stream.
func (in *instance) streamRestarted(epoch uint64) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.epoch != epoch {
		// A stream started before the value now installed.
		return
	}
	if in.value != nil && in.pending {
		in.value.DiscardPending()
	}
	if ch := in.chunkLocked(); ch != nil && ch.pending {
		ch.value.DiscardPending()
		ch.pending = false
	}
	in.bufferRestartLocked()
	in.pending = false
	in.inTxn = false
	in.bound = false
}

// takeApplied reports whether the position advanced since the last call.
func (in *instance) takeApplied() bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	a := in.applied
	in.applied = false
	return a
}

func (in *instance) begin(epoch uint64) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.epoch != epoch {
		// A stream started before the value now installed.
		return
	}
	if !in.streamingLocked() {
		return
	}
	if in.pending || in.chunkPendingLocked() || in.bufferPendingLocked() {
		// A BEGIN inside a transaction: the stream lost events.
		in.invalidateLocked(ReasonProtocol)
		return
	}
	in.inTxn = true
}

func (in *instance) fields(epoch uint64, fields []*querypb.Field) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.epoch != epoch {
		// A stream started before the value now installed.
		return
	}
	if !in.streamingLocked() {
		return
	}
	if err := in.value.Bind(fields); err != nil {
		in.invalidateLocked(ReasonBind)
		return
	}
	if c := in.copy; c != nil {
		c.keyIdx = slices.IndexFunc(fields, func(f *querypb.Field) bool { return strings.EqualFold(f.Name, c.key.name) })
		if c.keyIdx < 0 {
			in.invalidateLocked(ReasonBind)
			return
		}
		if ch := c.chunk; ch != nil {
			if err := ch.value.Bind(fields); err != nil {
				in.invalidateLocked(ReasonBind)
				return
			}
		}
	}
	in.streamFields = fields
	in.bound = true
	in.chunkBaseLocked()
}

func (in *instance) row(epoch uint64, rc *binlogdatapb.RowChange) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.epoch != epoch {
		// A stream started before the value now installed.
		return
	}
	if !in.streamingLocked() {
		return
	}
	in.rows++
	if !in.bound {
		in.invalidateLocked(ReasonNoFields)
		return
	}
	if !in.inTxn {
		in.invalidateLocked(ReasonProtocol)
		return
	}
	if in.copy != nil {
		in.copyRowLocked(rc, in.liveRowLocked)
		return
	}
	in.applyRowLocked(in.value, &in.pending, rc)
}

// applyRowLocked records rc as pending in v, and sets *pending. It reports
// whether it did; if not, it has invalidated the instance.
func (in *instance) applyRowLocked(v Value, pending *bool, rc *binlogdatapb.RowChange) bool {
	if err := v.OnRow(rc); err != nil {
		if errors.As(err, new(*rowImageError)) {
			in.invalidateLocked(ReasonRowImage)
		} else {
			in.invalidateLocked(ReasonRow)
		}
		return false
	}
	*pending = true
	return true
}

// commit ends a transaction whose position is pos.
func (in *instance) commit(epoch uint64, pos replication.Position) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.epoch != epoch {
		// A stream started before the value now installed.
		return
	}
	if !in.streamingLocked() {
		return
	}
	in.inTxn = false
	in.bufferCommitLocked(pos)
	if ch := in.chunkLocked(); ch != nil {
		switch {
		case ch.pos.AtLeast(pos):
			if ch.pending {
				ch.value.DiscardPending()
			}
		case pos.AtLeast(ch.pos):
			if ch.pending {
				if err := ch.value.CommitPending(); err != nil {
					ch.pending = false
					in.invalidateLocked(ReasonRow)
					return
				}
			}
			ch.pos = pos
		default:
			in.positionGapLocked()
			return
		}
		ch.pending = false
	}
	switch {
	case in.pos.AtLeast(pos):
		// Already in the value: a seed included it, or a restarted stream
		// replays it.
		if in.pending {
			in.value.DiscardPending()
		}
	case pos.AtLeast(in.pos):
		if in.pending {
			if err := in.value.CommitPending(); err != nil {
				in.pending = false
				in.invalidateLocked(ReasonRow)
				return
			}
		}
		in.advanceLocked(pos)
	default:
		in.positionGapLocked()
		return
	}
	in.pending = false
	in.mergeChunkLocked()
}

// ddl handles a DDL statement at pos. stmt is nil if it couldn't be parsed.
func (in *instance) ddl(epoch uint64, pos replication.Position, action ddlAction, reason Reason) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.epoch != epoch {
		// A stream started before the value now installed.
		return
	}
	if !in.streamingLocked() {
		return
	}
	if in.pending || in.chunkPendingLocked() || in.bufferPendingLocked() {
		in.invalidateLocked(ReasonProtocol)
		return
	}
	if in.copy != nil {
		in.copyDDLLocked(pos, action, reason)
		return
	}
	switch {
	case in.pos.AtLeast(pos):
		// A replayed DDL is already reflected; applying it again would, for
		// a TRUNCATE, empty a value that has rows inserted since.
		return
	case !pos.AtLeast(in.pos):
		in.positionGapLocked()
		return
	}
	switch action {
	case ddlIgnore:
	case ddlTruncate:
		if err := in.value.Truncate(); err != nil {
			in.invalidateLocked(ReasonRow)
			return
		}
	default:
		in.invalidateLocked(reason)
		return
	}
	in.advanceLocked(pos)
}

// other handles an event that only advances the position, such as a DDL on
// an unwatched table or a GRANT.
func (in *instance) other(epoch uint64, pos replication.Position) {
	in.ddl(epoch, pos, ddlIgnore, ReasonNone)
}

func (in *instance) positionGapLocked() {
	in.invalidateLocked(ReasonPositionGap)
}

// advanceLocked moves the position and fulfils captures it reaches.
func (in *instance) advanceLocked(pos replication.Position) {
	in.pos = pos
	in.applied = true
	if len(in.captures) > 0 {
		var snap any
		kept := in.captures[:0]
		for _, c := range in.captures {
			if !pos.AtLeast(c.target) {
				kept = append(kept, c)
				continue
			}
			if snap == nil {
				snap = in.value.Snapshot()
			}
			c.ch <- Capture{Value: snap, Position: pos}
		}
		in.captures = kept
	}
	in.broadcastLocked()
}

// errNotServing reports why the instance has no value.
func (in *instance) errNotServingLocked() error {
	return vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "%s is %s (%s)", in.spec.Key(), in.state, in.reason)
}

// appliedPosition returns the position the value reflects.
func (in *instance) appliedPosition() (replication.Position, error) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if !in.servingLocked() {
		return replication.Position{}, in.errNotServingLocked()
	}
	return in.pos, nil
}

// waitPosition returns once the value reflects target.
func (in *instance) waitPosition(ctx context.Context, target replication.Position) error {
	for {
		in.mu.Lock()
		if !in.servingLocked() {
			err := in.errNotServingLocked()
			in.mu.Unlock()
			return err
		}
		if in.pos.AtLeast(target) {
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

// captureAt returns the value at the first position that contains target.
// If the value already reflects target, it returns the current value, whose
// position may be past target: callers comparing captures must compare their
// positions too.
func (in *instance) captureAt(ctx context.Context, target replication.Position) (Capture, error) {
	in.mu.Lock()
	if !in.servingLocked() {
		err := in.errNotServingLocked()
		in.mu.Unlock()
		return Capture{}, err
	}
	if in.pos.AtLeast(target) {
		c := Capture{Value: in.value.Snapshot(), Position: in.pos}
		in.mu.Unlock()
		return c, nil
	}
	w := &captureWaiter{target: target, ch: make(chan Capture, 1)}
	in.captures = append(in.captures, w)
	in.mu.Unlock()

	select {
	case c, ok := <-w.ch:
		if !ok {
			in.mu.Lock()
			defer in.mu.Unlock()
			return Capture{}, in.errNotServingLocked()
		}
		return c, nil
	case <-ctx.Done():
		in.mu.Lock()
		defer in.mu.Unlock()
		for i, c := range in.captures {
			if c == w {
				in.captures = append(in.captures[:i], in.captures[i+1:]...)
				break
			}
		}
		// The capture may have been fulfilled while we took the lock.
		select {
		case c, ok := <-w.ch:
			if ok {
				return c, nil
			}
		default:
		}
		// Say where the instance got to: a replica whose replication has
		// stopped, or that has transactions the target lacks, shows here.
		return Capture{}, vterrors.Errorf(vterrors.Code(ctx.Err()), "%s did not reach %s before %v: it is at %s",
			in.spec.Key(), replication.EncodePosition(target), ctx.Err(), replication.EncodePosition(in.pos))
	}
}

// Status describes an instance for display.
type Status struct {
	Key      string `json:"key"`
	State    string `json:"state"`
	Reason   Reason `json:"reason,omitempty"`
	Position string `json:"position,omitempty"`
	Value    any    `json:"value,omitempty"`
	Failures int    `json:"seed_failures,omitempty"`
	LastErr  string `json:"last_seed_error,omitempty"`
	// QuickInvalidations counts the invalidations in a row that came within
	// Config.StableAfter of their seed.
	QuickInvalidations int `json:"quick_invalidations,omitempty"`
	// NextSeed is when the next seed may start, if that is in the future.
	NextSeed string `json:"next_seed,omitempty"`
	// Throttled is set while the instance's seed waits for the tablet
	// throttler.
	Throttled bool `json:"throttled,omitempty"`
	// CopiedThrough is, during a chunked seed, the last key of the chunks
	// merged so far.
	CopiedThrough string `json:"copied_through,omitempty"`
	// Refresh is the state of the instance's refresh in progress, if any,
	// and LastRefresh the last one's result (see refresh.go).
	Refresh     string `json:"refresh,omitempty"`
	LastRefresh string `json:"last_refresh,omitempty"`
}

func (in *instance) setThrottled(t bool) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.throttled = t
}

func (in *instance) status() Status {
	in.mu.Lock()
	defer in.mu.Unlock()
	s := Status{
		Key:      in.spec.Key().String(),
		State:    in.state.String(),
		Reason:   in.reason,
		Failures: in.failures,
		LastErr:  in.lastErr,

		QuickInvalidations: in.quickInvalidations,
		Throttled:          in.throttled,
	}
	if c := in.copy; c != nil {
		s.CopiedThrough = c.key.format(c.through)
	}
	s.LastRefresh = in.lastRefresh
	if r := in.refresh; r != nil {
		r.mu.Lock()
		s.Refresh = r.state.String()
		if r.reason != ReasonNone {
			s.Refresh += " (" + string(r.reason) + ")"
		}
		r.mu.Unlock()
	}
	if !in.servingLocked() && in.nextAttempt.After(time.Now()) {
		s.NextSeed = in.nextAttempt.UTC().Format(time.RFC3339)
	}
	if in.servingLocked() {
		s.Position = replication.EncodePosition(in.pos)
		s.Value = in.value.Snapshot()
	}
	return s
}
