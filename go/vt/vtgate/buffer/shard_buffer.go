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

package buffer

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/errorsanitizer"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// bufferState represents the different states a shardBuffer object can be in.
type bufferState int32

const (
	// stateIdle means no failover is currently in progress.
	stateIdle bufferState = iota
	// stateBuffering is the phase when a failover is in progress.
	stateBuffering
	// stateDraining is the phase when a failover ended and the queue is drained.
	stateDraining
)

func (s bufferState) String() string {
	switch s {
	case stateIdle:
		return "IDLE"
	case stateBuffering:
		return "BUFFERING"
	case stateDraining:
		return "DRAINING"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", s)
	}
}

// entry is created per buffered request.
type entry struct {
	// done will be closed by shardBuffer when the failover is over and the
	// request can be retried.
	// Any Go routine closing this channel must also remove the entry from the
	// ShardBuffer queue such that nobody else tries to close it.
	done chan struct{}

	// deadline is the time when the entry is out of the buffering window and it
	// must be canceled.
	deadline time.Time

	// err is set if the buffering failed e.g. when the entry was evicted.
	err error

	// switchCancelled is set when the buffering ended because the MoveTables
	// switch that started it was cancelled. It is written before done is
	// closed.
	switchCancelled bool

	// bufferCtx wraps the request ctx and is used to track the retry of a
	// request during the drain phase. Once the retry is done, the caller
	// must cancel this context (by calling bufferCancel).
	bufferCtx    context.Context
	bufferCancel func()
}

// shardBuffer buffers requests during a failover for a particular shard.
// The object will be reused across failovers. If no failover is currently in
// progress, the state is "IDLE".
//
// Note that this object is accessed concurrently by multiple threads:
// - vtgate request threads
// - discovery.HealthCheck listener execution thread
// - timeout thread (timeout_thread.go) to evict too old buffered requests
// - drain() thread
type shardBuffer struct {
	// Immutable fields set at construction.
	buf      *Buffer
	mode     bufferMode
	keyspace string
	shard    string

	// statsKey is used to update the stats variables.
	statsKey []string
	// statsKeyJoined is all elements of "statsKey" in one string, joined by ".".
	statsKeyJoined string
	logTooRecent   *logutil.ThrottledLogger

	// state tracks the shard's buffering lifecycle (idle/buffering/draining).
	// Read atomically on every query; written under mu during transitions.
	state atomic.Int32
	// moveTablesBuffering is set when the current or last buffering started
	// for a write to a table a MoveTables SwitchTraffic denied, rather than
	// for a failover. Such a buffering holds only the requests that hit a
	// denied table: the source primary keeps serving every other one. It is
	// written under mu before state, and read without mu after state.
	moveTablesBuffering atomic.Bool

	// mu guards the mutable fields below (queue, timers, timestamps).
	mu sync.RWMutex
	// queue is the list of buffered requests (ordered by arrival).
	queue []*entry
	// lastStart is the last time we saw the start of a failover.
	lastStart time.Time
	// lastEnd is the last time we saw the end of a failover.
	lastEnd time.Time
	// lastReparent is the last time we saw that the tablet alias of the PRIMARY
	// changed i.e. we definitely reparented to a different tablet.
	lastReparent time.Time
	// currentPrimary is tracked to determine when to update "lastReparent".
	currentPrimary *topodatapb.TabletAlias
	// timeoutThread will be set while a failover is in progress and the object is
	// in the BUFFERING state.
	timeoutThread *timeoutThread
	// wg tracks all pending Go routines. waitForShutdown() will use this field to
	// block on them.
	wg sync.WaitGroup
}

func newShardBufferHealthCheck(buf *Buffer, mode bufferMode, keyspace, shard string) *shardBuffer {
	statsKey := []string{keyspace, shard}
	initVariablesForShard(statsKey)

	return &shardBuffer{
		buf:            buf,
		mode:           mode,
		keyspace:       keyspace,
		shard:          shard,
		statsKey:       statsKey,
		statsKeyJoined: fmt.Sprintf("%s.%s", keyspace, shard),
		logTooRecent:   logutil.NewThrottledLogger(fmt.Sprintf("FailoverTooRecent-%v", topoproto.KeyspaceShardString(keyspace, shard)), 5*time.Second),
		// state defaults to stateIdle (zero value).
	}
}

func (sb *shardBuffer) timeNow() time.Time {
	return sb.buf.config.now()
}

// disabled returns true if neither buffering nor the dry-run mode is enabled.
func (sb *shardBuffer) disabled() bool {
	return sb.mode == bufferModeDisabled
}

func (sb *shardBuffer) waitForFailoverEnd(ctx context.Context, keyspace, shard string, kev *discovery.KeyspaceEventWatcher, err error) (RetryDoneFunc, bool, error) {
	// We assume if err != nil then it's always caused by a failover.
	// Other errors must be filtered at higher layers.
	failoverDetected := err != nil

	// Lock-free fast path: an atomic state read determines whether buffering
	// is possible. Most queries see idle state with no failover and return here.
	if !sb.shouldBuffer(failoverDetected) {
		return nil, false, nil
	}

	// Slow path: acquire lock for state transitions or to enqueue a request.
	sb.mu.Lock()
	// Do not start a new buffering cycle after Buffer.Shutdown() has begun.
	if sb.buf.stopped.Load() {
		sb.mu.Unlock()
		return nil, false, nil
	}
	// Re-check state because it could have changed in the meantime.
	if !sb.shouldBufferLocked(failoverDetected) {
		// Buffering no longer required. Return early.
		sb.mu.Unlock()
		return nil, false, nil
	}

	// Start buffering if failover is not detected yet.
	if bufferState(sb.state.Load()) == stateIdle {
		// Do not buffer if last failover is too recent. This is the case if:
		// a) buffering was stopped recently
		// OR
		// b) we did not buffer, but observed a reparent very recently
		now := sb.timeNow()
		minTimeBetweenFailovers := sb.buf.config.MinTimeBetweenFailovers

		// a) Buffering was stopped recently.
		// This can happen when we stop buffering while MySQL is not ready yet
		// (read-only mode is not cleared yet on the new primary).
		lastBufferingStopped := now.Sub(sb.lastEnd)
		if !sb.lastEnd.IsZero() && lastBufferingStopped < minTimeBetweenFailovers {
			sb.mu.Unlock()
			attrs := []slog.Attr{
				slog.String("keyspace", keyspace),
				slog.String("shard", shard),
				slog.Duration("time_since_last_failover", lastBufferingStopped),
				slog.Duration("buffer_min_time_between_failovers", minTimeBetweenFailovers),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			}
			if sb.mode == bufferModeDryRun {
				sb.logTooRecent.Info("Dry-run: Would NOT have started buffering because the last failover which triggered buffering is too recent (a failover was detected by the seen error)", attrs...)
			} else {
				sb.logTooRecent.Info("NOT starting buffering because the last failover which triggered buffering is too recent (a failover was detected by the seen error)", attrs...)
			}

			statsKeyWithReason := append(sb.statsKey, string(skippedLastFailoverTooRecent))
			requestsSkipped.Add(statsKeyWithReason, 1)
			return nil, false, nil
		}

		// b) The PRIMARY was reparented recently (but we did not buffer it.)
		// This can happen when we see the end of the reparent *before* the first
		// request failure caused by the reparent. This is possible if the QPS is
		// very low. If we do not skip buffering here, we would start buffering but
		// not stop because we already observed the promotion of the new primary.
		lastReparentAgo := now.Sub(sb.lastReparent)
		if !sb.lastReparent.IsZero() && lastReparentAgo < minTimeBetweenFailovers {
			sb.mu.Unlock()
			attrs := []slog.Attr{
				slog.String("keyspace", keyspace),
				slog.String("shard", shard),
				slog.Duration("time_since_last_reparent", lastReparentAgo),
				slog.Duration("buffer_min_time_between_failovers", minTimeBetweenFailovers),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			}
			if sb.mode == bufferModeDryRun {
				sb.logTooRecent.Info("Dry-run: Would NOT have started buffering because the last reparent is too recent (a failover was detected by the seen error)", attrs...)
			} else {
				sb.logTooRecent.Info("NOT starting buffering because the last reparent is too recent (a failover was detected by the seen error)", attrs...)
			}

			statsKeyWithReason := append(sb.statsKey, string(skippedLastReparentTooRecent))
			requestsSkipped.Add(statsKeyWithReason, 1)
			return nil, false, nil
		}

		// Try to start buffering. If we're unsuccessful, then we exit early.
		if !sb.startBufferingLocked(ctx, kev, err) {
			sb.mu.Unlock()
			return nil, false, nil
		}
	}

	if sb.mode == bufferModeDryRun {
		sb.mu.Unlock()
		// Dry-run. Do not actually buffer the request and return early.
		lastRequestsDryRunMax.Add(sb.statsKey, 1)
		requestsBufferedDryRun.Add(sb.statsKey, 1)
		return nil, false, nil
	}

	// Buffer request.
	entry, err := sb.bufferRequestLocked(ctx)
	sb.mu.Unlock()
	if err != nil {
		return nil, false, err
	}
	return sb.wait(ctx, entry)
}

// shouldBuffer returns true if the request may need buffering based on an
// atomic state read. This is the lock-free guard: when it returns false the
// caller can skip acquiring mu entirely.
func (sb *shardBuffer) shouldBuffer(failoverDetected bool) bool {
	switch s := bufferState(sb.state.Load()); {
	case s == stateBuffering:
		return failoverDetected || !sb.moveTablesBuffering.Load()
	case s == stateIdle && failoverDetected:
		return true
	default:
		return false
	}
}

// shouldBufferLocked is the authoritative check under mu. It re-reads state
// atomically (safe because writes also hold mu) and covers the full matrix.
func (sb *shardBuffer) shouldBufferLocked(failoverDetected bool) bool {
	switch s := bufferState(sb.state.Load()); {
	case s == stateIdle && !failoverDetected:
		// No failover in progress.
		return false
	case s == stateIdle && failoverDetected:
		// Not buffering yet, but new failover detected.
		return true
	case s == stateBuffering:
		// Failover in progress. A MoveTables switch holds only the
		// requests that hit a table it denied.
		return failoverDetected || !sb.moveTablesBuffering.Load()
	case s == stateDraining && !failoverDetected:
		// Draining. Non-failover related requests can pass through.
		return false
	case s == stateDraining && failoverDetected:
		// Possible race between request which saw failover-related error and the
		// end of the failover. Do not buffer and let vtgate retry immediately.
		return false
	}
	panic("BUG: All possible states must be covered by the switch expression above.")
}

func (sb *shardBuffer) startBufferingLocked(ctx context.Context, kev *discovery.KeyspaceEventWatcher, err error) bool {
	moveTables := IsErrorDueToMoveTables(err)
	if kev != nil {
		var marked bool
		if moveTables {
			// The source primary keeps serving through the switch, so its
			// health updates must not end this buffering.
			marked = kev.MarkShardMoveTablesSwitching(ctx, sb.keyspace, sb.shard,
				sb.buf.config.MaxFailoverDuration)
		} else {
			marked = kev.MarkShardNotServing(ctx, sb.keyspace, sb.shard, isErrorDueToReparenting(err))
		}
		if !marked {
			// We failed to mark the shard. Do not buffer the request.
			// This can happen if the keyspace has been deleted or if the keyspace even watcher
			// hasn't yet seen the shard. Keyspace event watcher might not stop buffering for this
			// request at all until it times out. It's better to not buffer this request.
			return false
		}
	}
	sb.moveTablesBuffering.Store(moveTables)
	// Reset monitoring data from previous failover.
	lastRequestsInFlightMax.Set(sb.statsKey, 0)
	lastRequestsDryRunMax.Set(sb.statsKey, 0)
	failoverDurationSumMs.Reset(sb.statsKey)

	sb.lastStart = sb.timeNow()
	sb.logErrorIfStateNotLocked(stateIdle)
	sb.state.Store(int32(stateBuffering))
	sb.queue = make([]*entry, 0)

	sb.timeoutThread = newTimeoutThread(sb, sb.buf.config.MaxFailoverDuration)
	sb.timeoutThread.start()
	starts.Add(sb.statsKey, 1)
	attrs := []slog.Attr{
		slog.String("keyspace", sb.keyspace),
		slog.String("shard", sb.shard),
		slog.Duration("buffer_window", sb.buf.config.Window),
		slog.Int("buffer_size", sb.buf.config.Size),
		slog.Duration("buffer_max_failover_duration", sb.buf.config.MaxFailoverDuration),
		slog.String("error", errorsanitizer.NormalizeError(err.Error())),
	}
	if sb.mode == bufferModeDryRun {
		log.Info("Dry-run: Would have started buffering (a failover was detected by the seen error)", attrs...)
	} else {
		log.Info("Starting buffering (a failover was detected by the seen error)", attrs...)
	}
	return true
}

// logErrorIfStateNotLocked logs an error if the current state is not "state".
// We do not panic/crash the process here because it is expected that a wrong
// state is less severe than (potentially) crash-looping all vtgates.
// Note: The prefix "Locked" is not related to the state. Instead, it stresses
// that "sb.mu" must be locked before calling the method.
func (sb *shardBuffer) logErrorIfStateNotLocked(state bufferState) {
	if current := bufferState(sb.state.Load()); current != state {
		log.Error("BUG: Buffer state is not the expected state",
			slog.String("expected_state", state.String()),
			slog.String("state", current.String()),
			slog.String("keyspace", sb.keyspace),
			slog.String("shard", sb.shard),
			slog.String("stack", string(debug.Stack())))
	}
}

// bufferRequest creates a new entry in the queue for a request which
// should be buffered.
// It returns *entry which can be used as input for shardBuffer.cancel(). This
// is useful for canceled RPCs (e.g. due to deadline exceeded) which want to
// give up their spot in the buffer. It also holds the "bufferCancel" function.
// If buffering fails e.g. due to a full buffer, an error is returned.
func (sb *shardBuffer) bufferRequestLocked(ctx context.Context) (*entry, error) {
	if !sb.buf.bufferSizeSema.TryAcquire(1) {
		// Buffer is full. Evict the oldest entry and buffer this request instead.
		if len(sb.queue) == 0 {
			// Overall buffer is full, but this shard's queue is empty. That means
			// there is at least one other shard failing over as well which consumes
			// the whole buffer.
			statsKeyWithReason := append(sb.statsKey, string(skippedBufferFull))
			requestsSkipped.Add(statsKeyWithReason, 1)
			return nil, bufferFullError
		}

		e := sb.queue[0]
		// Evict the entry. Do not release its slot in the buffer and reuse it for
		// this new request.
		// NOTE: We keep the lock to avoid racing with drain().
		// NOTE: We're not waiting until the request finishes and instead reuse its
		// slot immediately, i.e. the number of evicted requests + drained requests
		// can be bigger than the buffer size.
		sb.unblockAndWait(e, entryEvictedError, false /* releaseSlot */, false /* blockingWait */)
		sb.queue = sb.queue[1:]
		statsKeyWithReason := append(sb.statsKey, evictedBufferFull)
		requestsEvicted.Add(statsKeyWithReason, 1)
	}

	e := &entry{
		done:     make(chan struct{}),
		deadline: sb.timeNow().Add(sb.buf.config.Window),
	}
	e.bufferCtx, e.bufferCancel = context.WithCancel(ctx)
	sb.queue = append(sb.queue, e)

	if max := lastRequestsInFlightMax.Counts()[sb.statsKeyJoined]; max < int64(len(sb.queue)) {
		lastRequestsInFlightMax.Set(sb.statsKey, int64(len(sb.queue)))
	}
	requestsBuffered.Add(sb.statsKey, 1)

	if len(sb.queue) == 1 {
		sb.timeoutThread.notifyQueueNotEmpty()
	}
	return e, nil
}

// unblockAndWait unblocks a blocked request.
// If releaseSlot is true, the buffer semaphore will be decreased by 1 when
// the request retried and finished.
// If blockingWait is true, this call will block until the request retried and
// finished. This mode is used during the drain (to avoid flooding the primary)
// while the non-blocking mode is used when a) evicting a request (e.g. because
// the buffer is full or it exceeded the buffering window) or b) when the
// request was canceled from outside and we removed it.
func (sb *shardBuffer) unblockAndWait(e *entry, err error, releaseSlot, blockingWait bool) {
	// Set error such that the request will see it.
	e.err = err
	// Tell blocked request to stop waiting.
	close(e.done)

	if blockingWait {
		sb.waitForRequestFinish(e, releaseSlot, false /* async */)
	} else {
		sb.wg.Add(1)
		go sb.waitForRequestFinish(e, releaseSlot, true /* async */)
	}
}

func (sb *shardBuffer) waitForRequestFinish(e *entry, releaseSlot, async bool) {
	if async {
		defer sb.wg.Done()
	}

	// Wait for unblocked request to finish.
	<-e.bufferCtx.Done()

	// Release the slot to the buffer.
	// NOTE: We always wait for the request first, even if the calling code like
	// the buffer full eviction or the timeout thread does not block on us.
	// This way, the request's slot can only be reused after the request finished.
	if releaseSlot {
		sb.buf.bufferSizeSema.Release(1)
	}
}

// wait blocks while the request is buffered during the failover.
// See Buffer.WaitForFailoverEnd() for the API contract of the return values.
func (sb *shardBuffer) wait(ctx context.Context, e *entry) (RetryDoneFunc, bool, error) {
	select {
	case <-ctx.Done():
		sb.remove(e)
		return nil, false, vterrors.Errorf(vterrors.Code(contextCanceledError), "%v: %v", contextCanceledError, ctx.Err())
	case <-e.done:
		return e.bufferCancel, e.switchCancelled, e.err
	}
}

// oldestEntry returns the head of the queue or nil if the queue is empty.
func (sb *shardBuffer) oldestEntry() *entry {
	sb.mu.Lock()
	defer sb.mu.Unlock()

	if len(sb.queue) > 0 {
		return sb.queue[0]
	}
	return nil
}

// evictOldestEntry is used by timeoutThread to evict the head entry of the
// queue if it exceeded its buffering window.
func (sb *shardBuffer) evictOldestEntry(e *entry) {
	sb.mu.Lock()
	defer sb.mu.Unlock()

	if len(sb.queue) == 0 || e != sb.queue[0] {
		// Entry is already removed e.g. by remove(). Ignore it.
		return
	}

	// Evict the entry.
	//
	// NOTE: We're not waiting for the request to finish in order to unblock the
	// timeout thread as fast as possible. However, the slot of the evicted
	// request is only returned after it has finished i.e. the buffer may stay
	// full in the meantime. This is a design tradeoff to keep things simple and
	// avoid additional pressure on the primary tablet.
	sb.unblockAndWait(e, nil /* err */, true /* releaseSlot */, false /* blockingWait */)
	sb.queue = sb.queue[1:]
	statsKeyWithReason := append(sb.statsKey, evictedWindowExceeded)
	requestsEvicted.Add(statsKeyWithReason, 1)
}

// remove must be called when the request was canceled from outside and not
// internally.
func (sb *shardBuffer) remove(toRemove *entry) {
	sb.mu.Lock()
	defer sb.mu.Unlock()

	if sb.queue == nil {
		// Queue is cleared because we're already in the DRAIN phase.
		return
	}

	// If entry is still in the queue, delete it and cancel it internally.
	for i, e := range sb.queue {
		if e == toRemove {
			// Delete entry at index "i" from slice.
			sb.queue = append(sb.queue[:i], sb.queue[i+1:]...)

			// Cancel the entry's "bufferCtx".
			// The usual drain or eviction code would unblock the request and then
			// wait for the "bufferCtx" to be done.
			// But this code path is different because it's going to return an error
			// to the request and not the "e.bufferCancel" function i.e. the request
			// cannot cancel the "bufferCtx" itself.
			// Therefore, we call "e.bufferCancel". This also avoids that the
			// context's Go routine could leak.
			e.bufferCancel()
			// Release the buffer slot and close the "e.done" channel.
			// By closing "e.done", we finish it explicitly and timeoutThread will
			// find out about it as well.
			sb.unblockAndWait(e, nil /* err */, true /* releaseSlot */, false /* blockingWait */)

			// Track it as "ContextDone" eviction.
			statsKeyWithReason := append(sb.statsKey, string(evictedContextDone))
			requestsEvicted.Add(statsKeyWithReason, 1)
			return
		}
	}

	// Entry was already removed. Keep the queue as it is.
}

func (sb *shardBuffer) recordKeyspaceEvent(alias *topodatapb.TabletAlias, stillServing bool, keyspaceEvent *discovery.KeyspaceEvent) {
	sb.mu.Lock()
	defer sb.mu.Unlock()

	log.Debug("disruption in shard resolved",
		slog.String("keyspace", sb.keyspace),
		slog.String("shard", sb.shard),
		slog.Bool("serving", stillServing),
		slog.String("move_tables_state", fmt.Sprintf("%#v", keyspaceEvent.MoveTablesState)))

	if !topoproto.TabletAliasEqual(alias, sb.currentPrimary) {
		if sb.currentPrimary != nil {
			sb.lastReparent = sb.timeNow()
		}
		sb.currentPrimary = alias
	}
	var reason stopReason
	var msg string

	// heuristically determine the reason why vtgate is currently buffering
	moveTablesSwitched := keyspaceEvent.MoveTablesState.State == discovery.MoveTablesSwitched

	switch {
	case moveTablesSwitched:
		reason = stopMoveTablesSwitchingTraffic
		msg = stopMoveTablesSwitchingTrafficMessage
	case sb.moveTablesBuffering.Load() && stillServing && keyspaceEvent.MoveTablesState.Typ == discovery.MoveTablesNone:
		reason = stopMoveTablesSwitchCancelled
		msg = stopMoveTablesSwitchCancelledMessage
	case sb.moveTablesBuffering.Load() && stillServing && keyspaceEvent.MoveTablesState.State == discovery.MoveTablesSwitching:
		// The keyspace event watcher stopped holding the switch at the
		// maximum duration of the first buffering it held, which can have
		// started before this one.
		reason = stopMaxFailoverDurationExceeded
		msg = "stopping buffering because the MoveTables switch did not finish in time"
	case stillServing:
		reason = stopFailoverEndDetected
		msg = stopFailoverEndDetectedMessage
	default:
		reason = stopShardMissing
		msg = stopShardMissingMessage
	}
	sb.stopBufferingLocked(reason, msg)
}

func (sb *shardBuffer) stopBufferingDueToMaxDuration() {
	sb.mu.Lock()
	defer sb.mu.Unlock()

	sb.stopBufferingLocked(stopMaxFailoverDurationExceeded,
		fmt.Sprintf("stopping buffering because failover did not finish in time (%v)", sb.buf.config.MaxFailoverDuration))
}

func (sb *shardBuffer) stopBufferingLocked(reason stopReason, details string) {
	if bufferState(sb.state.Load()) != stateBuffering {
		return
	}

	// Stop buffering.
	sb.lastEnd = sb.timeNow()
	d := sb.lastEnd.Sub(sb.lastStart)

	statsKeyWithReason := append(sb.statsKey, string(reason))
	stops.Add(statsKeyWithReason, 1)

	lastFailoverDurationMs.Set(sb.statsKey, int64(d/time.Millisecond))
	failoverDurationSumMs.Add(sb.statsKey, int64(d/time.Millisecond))
	if sb.mode == bufferModeDryRun {
		utilDryRunMax := int64(
			float64(lastRequestsDryRunMax.Counts()[sb.statsKeyJoined]) / float64(sb.buf.config.Size) * 100.0)
		utilizationDryRunSum.Add(sb.statsKey, utilDryRunMax)
	} else {
		utilMax := int64(
			float64(lastRequestsInFlightMax.Counts()[sb.statsKeyJoined]) / float64(sb.buf.config.Size) * 100.0)
		utilizationSum.Add(sb.statsKey, utilMax)
	}

	sb.logErrorIfStateNotLocked(stateBuffering)
	sb.state.Store(int32(stateDraining))
	q := sb.queue
	// Clear the queue such that remove(), oldestEntry() and evictOldestEntry()
	// will not work on obsolete data.
	sb.queue = nil

	attrs := []slog.Attr{
		slog.String("keyspace", sb.keyspace),
		slog.String("shard", sb.shard),
		slog.Duration("duration", d),
		slog.String("reason", details),
		slog.Int("request_count", len(q)),
	}
	if sb.mode == bufferModeDryRun {
		log.Info("Dry-run: Would have stopped buffering. Draining buffered requests now.", attrs...)
	} else {
		log.Info("Stopping buffering. Draining buffered requests now.", attrs...)
	}

	var clientEntryError error
	if reason == stopShardMissing {
		clientEntryError = ShardMissingError
	}

	switchCancelled := reason == stopMoveTablesSwitchCancelled

	// Start the drain. (Use a new Go routine to release the lock.)
	sb.wg.Add(1)
	go sb.drain(q, clientEntryError, switchCancelled)
}

// parallelRangeIndex uses counter to return a unique idx value up to the
// passed max and ok will be set to false if the counter exceeds the max
func parallelRangeIndex(counter *atomic.Int64, max int) (idx int, ok bool) {
	next := counter.Add(1)
	if next-1 > int64(max) {
		return -1, false
	}
	// if this is a 32-bit platform, max won't exceed the 32-bit integer limit
	// so a cast from a too-large 64-bit int to a 32-bit int will never happen
	return int(next) - 1, true
}

func (sb *shardBuffer) drain(q []*entry, err error, switchCancelled bool) {
	defer sb.wg.Done()

	// stop must be called outside of the lock because the thread may access
	// shardBuffer as well e.g. to get the current oldest entry.
	sb.timeoutThread.stop()

	start := sb.timeNow()

	entryCount := len(q)
	parallelism := min(sb.buf.config.DrainConcurrency, entryCount)

	var wg sync.WaitGroup
	var rangeCounter atomic.Int64

	wg.Add(parallelism)
	for range parallelism {
		go func() {
			defer wg.Done()
			for {
				idx, ok := parallelRangeIndex(&rangeCounter, entryCount-1)
				if !ok {
					break
				}
				// Shared access to the q slice is concurrency-safe because each goroutine receives
				// a unique set of slice indices from parallelRangeIndex above and the slice remains
				// immutable for the lifetime of this operation.
				q[idx].switchCancelled = switchCancelled
				sb.unblockAndWait(q[idx], err, true /* releaseSlot */, true /* blockingWait */)
			}
		}()
	}

	wg.Wait()

	d := sb.timeNow().Sub(start)
	log.Info("Draining finished",
		slog.String("keyspace", sb.keyspace),
		slog.String("shard", sb.shard),
		slog.Duration("duration", d),
		slog.Int("request_count", len(q)))
	requestsDrained.Add(sb.statsKey, int64(len(q)))

	// Draining is done. Change state from "draining" to "idle".
	sb.mu.Lock()
	defer sb.mu.Unlock()
	sb.logErrorIfStateNotLocked(stateDraining)
	sb.state.Store(int32(stateIdle))
	sb.timeoutThread = nil
}

func (sb *shardBuffer) shutdown() {
	sb.mu.Lock()
	sb.stopBufferingLocked(stopShutdown, "shutdown")
	sb.mu.Unlock()
}

func (sb *shardBuffer) waitForShutdown() {
	sb.wg.Wait()
}

// sizeForTesting is used by the unit test only to find out the current number
// of buffered requests.
// TODO(mberlin): Remove this if we add a more general statistics reporting.
func (sb *shardBuffer) testGetSize() int {
	sb.mu.RLock()
	defer sb.mu.RUnlock()
	return len(sb.queue)
}

// stateForTesting is used by unit tests only to probe the current state.
func (sb *shardBuffer) testGetState() bufferState {
	return bufferState(sb.state.Load())
}
