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
	"context"
	"errors"
	"io"
	"sync"
)

// errSchedulerAbandonedPendingWork is returned by nextReady when the scheduler
// is closed with pending work that can never become ready because nothing is
// inflight to advance the scheduler's state (writeset, inflight* counters). Workers surface this to their caller so the controller
// retries the stream from the last saved position rather than silently
// treating the abandoned pending work as "stream finished cleanly".
var errSchedulerAbandonedPendingWork = errors.New("parallel apply scheduler closed with unreachable pending transactions")

// maxOutstandingTxnBytes caps the row data (as eventsSize measures it, like
// the relay log) of the transactions a parallel applier stream has scheduled
// but not yet committed. It matches the default of MySQL's
// replica_pending_jobs_size_max, which bounds the same queue for MySQL's
// multithreaded replica. It also caps, separately, the row data that a stream
// holds for a transaction that is still arriving: past it, the transaction is
// applied as it arrives (see applyOverBudgetEvents).
const maxOutstandingTxnBytes = 128 * 1024 * 1024

type applyTxn struct {
	// order is a monotonically increasing sequence number assigned by
	// scheduleLoop. The commitLoop commits transactions in strict order
	// so that the position saved to _vt.vreplication only moves forward.
	order int64
	// sequenceNumber is the source MySQL binlog sequence number from the
	// GTID event.
	sequenceNumber int64
	// commitParent is the source MySQL commit parent from the GTID event.
	commitParent int64
	// hasCommitMeta is true when the GTID event carried non-zero
	// sequenceNumber or commitParent. Transactions with and without
	// commit metadata are never run concurrently (safety boundary).
	hasCommitMeta bool
	// forceGlobal is true for transactions that must serialize with
	// everything: non-row-only transactions (DDL, FIELD, OTHER, JOURNAL)
	// and copy-phase transactions.
	forceGlobal bool
	// noConflict is true for position-only saves and certain pass-through
	// events (OTHER, ignored DDL). These bypass all conflict checking and
	// are always ready, preventing deadlocks where an earlier-order
	// position save is blocked by later-order inflight data transactions.
	noConflict bool
	// writeset holds xxhash digests of PK-based keys (e.g. hash of "table:pk1,pk2").
	// Using uint64 hashes instead of strings eliminates per-txn heap allocations
	// in the scheduler hot path, reducing GC pressure at high TPS.
	writeset []uint64
	// bytes is the size of the transaction's row data, counted against the
	// scheduler's maxOutstandingBytes from enqueue until markCommitted.
	bytes int64
	// payload carries the transaction's events and DB connection info.
	// Pooled via applyTxnPayloadPool to reduce allocations.
	payload *applyTxnPayload
	// done is a buffered channel (cap 1) used to synchronize the commitLoop
	// with the worker that applied this transaction. The commitLoop sends on
	// done after committing, unblocking the worker to reuse its DB connection.
	// Always freshly allocated by acquireApplyTxn; commitOnly transactions
	// carry one too but never use it (workers don't wait on them).
	done chan struct{}
}

type applyScheduler struct {
	// ctx is the parent context for the parallel applier. When cancelled,
	// all blocked nextReady/waitForIdle calls return immediately.
	ctx context.Context

	mu   sync.Mutex
	cond *sync.Cond
	// orderCond is a dedicated condition for the enqueue backpressure wait
	// (maxOutstandingOrders, maxOutstandingBytes). The shared cond's Signal
	// in markCommitted can land on an idle worker that consumes the wakeup
	// without re-signaling, leaving the scheduleLoop asleep until the
	// pipeline fully drains (the allDrained Broadcast backstop). A dedicated
	// cond makes the order-window wakeup deterministic.
	orderCond *sync.Cond

	// pending is the queue of transactions waiting to be dispatched to
	// workers. Entries are set to nil when consumed; pendingOff tracks
	// how far into the slice consumed entries extend, and the slice is
	// compacted when half its capacity is nil entries.
	pending      []*applyTxn
	pendingOff   int // offset into pending slice; entries before this index are consumed
	pendingCount int // number of live (non-nil) entries in pending
	// lastCommittedOrder is the highest transaction order number that
	// has been committed.
	lastCommittedOrder int64
	// dispatchPausedAfter, when non-zero, holds back every ordered
	// transaction with a greater order until that order has committed. It is
	// set when the transaction with that order aborts the later ones to
	// resolve a commit-order deadlock (see abortGen), so none of them can
	// take the locks it is about to retry.
	dispatchPausedAfter int64

	// Commit-order deadlock aborts. Transactions commit in source order, so a
	// later-ordered transaction that has applied, and waits for its turn to
	// commit, keeps its locks; an earlier one that needs one of them (e.g. a
	// gap lock InnoDB takes on a unique index even under READ COMMITTED)
	// waits for it, in a cycle InnoDB cannot see. Like MySQL's replica, which
	// rolls back the later transaction when the earlier one waits for it, the
	// earliest uncommitted transaction aborts every later uncommitted one when
	// its lock wait times out: each holder of such a transaction rolls it back
	// and applies it again once it is its turn to commit.
	//
	// abortGen counts the aborts, abortAfterOrder is the order of the
	// transaction that requested the latest one, and abortNotify is closed
	// (and replaced) by each abort. Only the earliest uncommitted transaction
	// requests aborts, so abortAfterOrder only grows, and an uncommitted
	// transaction other than the requester is covered by every abort since it
	// began applying iff it is by the latest.
	abortGen        int64
	abortAfterOrder int64
	abortNotify     chan struct{}
	// maxOutstandingOrders caps how many ordered transactions may exist ahead
	// of durable commit progress. Zero disables the cap.
	maxOutstandingOrders int64
	// maxOutstandingBytes caps outstandingBytes, the bytes of the enqueued
	// transactions that have not committed yet. scheduleItems does not
	// enqueue a transaction larger than the cap, but applies it as it arrives
	// instead; one would still be enqueued once nothing else is outstanding,
	// so that it cannot stall the pipeline. Zero disables the cap.
	maxOutstandingBytes int64
	outstandingBytes    int64

	// inflightWriteset maps writeset key hashes to reference counts.
	// A transaction is blocked if any of its writeset keys are present
	// in this map with count > 0.
	inflightWriteset map[uint64]int
	// inflightGlobal counts inflight forceGlobal transactions and
	// no-metadata-no-writeset transactions. When > 0, all non-noConflict
	// transactions are blocked.
	inflightGlobal int
	// inflightMissingMeta counts inflight transactions that lack commit
	// metadata. When > 0, hasCommitMeta transactions are blocked to
	// maintain the safety boundary between metadata modes.
	inflightMissingMeta int
	// inflightCommitMeta counts inflight transactions that have commit
	// metadata. When > 0, no-metadata transactions with writesets must
	// wait to prevent mixing metadata modes.
	inflightCommitMeta int
	// inflightNoConflict counts dispatched-but-uncommitted noConflict
	// transactions. They do not participate in conflict checking, but the
	// abandoned-pending-work check must not fire while one is in flight:
	// its markCommitted can release state that unblocks the pending head.
	inflightNoConflict int

	// closed is set by close() to signal that no more transactions will
	// be enqueued. nextReady checks this to return io.EOF instead of
	// blocking forever on cond.Wait after the scheduler is shut down.
	closed bool
}

// newApplyScheduler creates a scheduler and starts a background goroutine
// that broadcasts on cond when ctx is cancelled, unblocking any workers
// waiting in nextReady.
func newApplyScheduler(ctx context.Context) *applyScheduler {
	s := &applyScheduler{
		ctx:              ctx,
		inflightWriteset: make(map[uint64]int),
		abortNotify:      make(chan struct{}),
	}
	s.cond = sync.NewCond(&s.mu)
	s.orderCond = sync.NewCond(&s.mu)
	go func() {
		<-ctx.Done()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.cond.Broadcast()
		s.orderCond.Broadcast()
	}()
	return s
}

// enqueue adds a transaction to the pending queue and signals one waiting
// worker.
func (s *applyScheduler) enqueue(txn *applyTxn) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.closed {
		return io.EOF
	}
	for (s.maxOutstandingOrders > 0 && txn.order > 0 && txn.order-s.lastCommittedOrder > s.maxOutstandingOrders) ||
		(s.maxOutstandingBytes > 0 && s.outstandingBytes > 0 && s.outstandingBytes+txn.bytes > s.maxOutstandingBytes) {
		s.orderCond.Wait()
		if err := s.ctx.Err(); err != nil {
			return err
		}
		if s.closed {
			return io.EOF
		}
	}
	s.outstandingBytes += txn.bytes
	s.pending = append(s.pending, txn)
	s.pendingCount++
	// Signal wakes one worker. enqueue adds at most one transaction, so at
	// most one worker can dequeue it via popReadyLocked. This avoids the
	// thundering-herd effect of Broadcast which wakes all N workers.
	s.cond.Signal()
	return nil
}

// nextReady blocks until a transaction in the pending queue passes the
// readiness check, marks it inflight, removes it from the queue, and returns
// it to the calling worker. Returns io.EOF when the scheduler is closed and
// there is no pending work left to drain.
func (s *applyScheduler) nextReady(ctx context.Context) (*applyTxn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := s.ctx.Err(); err != nil {
			return nil, err
		}
		txn := s.popReadyLocked()
		if txn != nil {
			s.markInflightLocked(txn)
			// Pass the baton: one wakeup (e.g. a markCommitted that released
			// a multi-key writeset) can make several pending transactions
			// ready at once, but each waiter pops at most one. Signal the
			// next waiter while pending work remains so independent ready
			// transactions dispatch immediately instead of waiting for the
			// next commit event.
			if s.pendingCount > 0 {
				s.cond.Signal()
			}
			return txn, nil
		}
		// Check closed only after attempting to drain any queued work so
		// transactions already scheduled before shutdown still commit.
		if s.closed {
			if s.pendingCount == 0 {
				return nil, io.EOF
			}
			// A closed scheduler may still have blocked pending work that
			// becomes ready only after an inflight txn commits — in that
			// case we keep waiting so the blocked pending txns unblock.
			// But if nothing is inflight AND no pending txn is ready,
			// nothing will ever release writeset/inflight counters, so
			// workers would park forever.
			// Return a non-EOF error so the controller retries the stream
			// from the last saved position instead of silently abandoning
			// the pending work.
			if s.inflightGlobal == 0 && s.inflightMissingMeta == 0 && s.inflightCommitMeta == 0 && len(s.inflightWriteset) == 0 && s.inflightNoConflict == 0 {
				return nil, errSchedulerAbandonedPendingWork
			}
		}
		s.cond.Wait()
	}
}

// markCommitted releases the transaction's inflight state. Uses Broadcast
// when a global/missingMeta counter drops to zero (multiple txns may unblock),
// Signal otherwise.
func (s *applyScheduler) markCommitted(txn *applyTxn) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return err
	}
	// Release the transaction's bytes. Committing is the only way out of a
	// scheduler that can still enqueue: an aborted transaction stays
	// outstanding until it is applied again and commits, and a closed
	// scheduler, or one whose context is done, enqueues nothing more.
	// Zeroing the bytes keeps a repeated call from releasing them twice.
	if txn.bytes > 0 {
		s.outstandingBytes -= txn.bytes
		txn.bytes = 0
		// Wake the scheduleLoop if it is blocked on the byte budget.
		s.orderCond.Broadcast()
	}
	if txn.order > 0 && txn.order > s.lastCommittedOrder {
		s.lastCommittedOrder = txn.order
		// Wake the scheduleLoop if it is blocked on the order window, and
		// the transactions waiting for their turn; only commits advance
		// lastCommittedOrder, so this is the only wake site.
		s.orderCond.Broadcast()
		if s.dispatchPausedAfter > 0 && s.lastCommittedOrder >= s.dispatchPausedAfter {
			s.dispatchPausedAfter = 0
			// Every transaction held back by the pause may be ready now.
			defer s.cond.Broadcast()
		}
	}
	// Track pre-release state to decide between Signal and Broadcast.
	wasForceGlobal := txn.forceGlobal
	hadInflightGlobal := s.inflightGlobal > 0
	hadInflightMissingMeta := s.inflightMissingMeta > 0
	s.releaseInflightLocked(txn)
	// Use Broadcast when releasing a forceGlobal txn, when a global/
	// missingMeta counter drops to zero, or when all inflight work has
	// drained (so waitForIdle waiters are woken). Otherwise use Signal
	// to avoid thundering-herd wakeup of N workers when only one txn
	// can proceed.
	allDrained := s.inflightGlobal == 0 && s.inflightMissingMeta == 0 && s.inflightCommitMeta == 0 && len(s.inflightWriteset) == 0
	if wasForceGlobal ||
		(hadInflightGlobal && s.inflightGlobal == 0) ||
		(hadInflightMissingMeta && s.inflightMissingMeta == 0) ||
		allDrained {
		s.cond.Broadcast()
	} else {
		s.cond.Signal()
	}
	return nil
}

// isNext reports whether every transaction ordered before order has
// committed.
func (s *applyScheduler) isNext(order int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastCommittedOrder >= order-1
}

// waitForTurn blocks until every transaction ordered before order has
// committed, or ctx or the scheduler's context is done.
func (s *applyScheduler) waitForTurn(ctx context.Context, order int64) error {
	// orderCond is only woken by commits and the scheduler's own context, so
	// make the caller's context wake it too.
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.orderCond.Broadcast()
	})
	defer stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.lastCommittedOrder < order-1 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.ctx.Err(); err != nil {
			return err
		}
		s.orderCond.Wait()
	}
	return nil
}

// requestAbortAfter aborts every uncommitted transaction ordered after order
// (see abortGen) and pauses dispatch after order until it commits.
func (s *applyScheduler) requestAbortAfter(order int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.abortGen++
	s.abortAfterOrder = order
	if s.lastCommittedOrder < order {
		s.dispatchPausedAfter = order
	}
	close(s.abortNotify)
	s.abortNotify = make(chan struct{})
}

// abortState returns the current abort generation, to record when a
// transaction begins applying, and the channel the next abort closes.
func (s *applyScheduler) abortState() (gen int64, notify <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.abortGen, s.abortNotify
}

// abortedSince reports whether an abort since generation gen covers the
// transaction with the given order, which must still be uncommitted, along
// with the channel the next abort closes; reading both under one lock means
// an abort cannot fall between the check and the wait.
func (s *applyScheduler) abortedSince(gen, order int64) (bool, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.abortGen > gen && s.abortAfterOrder < order, s.abortNotify
}

// popReadyLocked scans the pending queue for the first dispatchable transaction.
// Once it encounters a blocked ordered transaction, it continues scanning only
// for later noConflict transactions. This preserves the deadlock protection for
// normal ordered work while still allowing position-only and OTHER/IGNORE stop
// transactions to bypass the blocked head and reach the commitLoop.
func (s *applyScheduler) popReadyLocked() *applyTxn {
	blockedOrdered := false
	for i := s.pendingOff; i < len(s.pending); i++ {
		txn := s.pending[i]
		if txn == nil {
			continue
		}
		if txn.noConflict {
			// noConflict transactions are always ready and don't affect
			// inflight counters, so we can safely skip past them when
			// looking for the next ready transaction.
			if s.isReadyLocked(txn) {
				s.removePendingLocked(i)
				return txn
			}
			continue
		}
		if blockedOrdered {
			continue
		}
		if s.dispatchPausedAfter > 0 && txn.order > s.dispatchPausedAfter {
			// Held back until the transaction that paused dispatch commits;
			// nothing ordered after it may go first.
			blockedOrdered = true
			continue
		}
		if s.isReadyLocked(txn) {
			s.removePendingLocked(i)
			return txn
		}
		// A non-noConflict transaction is not ready. We must NOT skip past it to
		// dispatch a later ordered transaction, because doing so could create a
		// deadlock: the later transaction's inflight state may prevent this
		// earlier transaction from ever becoming ready, while the commitLoop
		// (which requires strict ordering) waits for this earlier transaction to
		// be committed before it can commit the later one. Keep scanning only so
		// later noConflict transactions can bypass this blocked ordered head.
		blockedOrdered = true
	}
	return nil
}

// removePendingLocked removes the element at index i by setting it to nil and
// advancing pendingOff if it's the head element. This avoids O(n) memory shifts
// from append-based removal. The slice is compacted when half or more of its
// capacity is consumed by nil entries.
func (s *applyScheduler) removePendingLocked(i int) {
	s.pending[i] = nil
	s.pendingCount--
	// Advance the offset past any leading nils.
	for s.pendingOff < len(s.pending) && s.pending[s.pendingOff] == nil {
		s.pendingOff++
	}
	// Compact when the offset has consumed half or more of the slice.
	if s.pendingOff > 0 && s.pendingOff >= len(s.pending)/2 {
		n := copy(s.pending, s.pending[s.pendingOff:])
		// Clear trailing pointers so GC can collect them.
		for j := n; j < len(s.pending); j++ {
			s.pending[j] = nil
		}
		s.pending = s.pending[:n]
		s.pendingOff = 0
	}
	// Shrink capacity after bursts to prevent permanent memory retention.
	// If the backing array is >64 slots and >4x the live element count,
	// allocate a right-sized slice and copy.
	n := len(s.pending)
	if cap(s.pending) > 64 && cap(s.pending) > 4*n {
		shrunk := make([]*applyTxn, n, 2*n+1)
		copy(shrunk, s.pending)
		s.pending = shrunk
	}
}

// isReadyLocked checks whether a transaction can be dispatched to a worker
// based on its classification (noConflict, forceGlobal, hasCommitMeta) and
// the current inflight state. See the ready-check hierarchy in the PR docs.
func (s *applyScheduler) isReadyLocked(txn *applyTxn) bool {
	// noConflict transactions (e.g., position-only saves) are always ready.
	// They have no data conflicts and must not block or be blocked by other
	// transactions. This prevents deadlocks where forceGlobal position saves
	// (with earlier orders) are blocked by inflight data transactions (with
	// later orders), while the commitLoop waits for those earlier orders.
	if txn.noConflict {
		return true
	}
	if s.inflightGlobal > 0 {
		return false
	}
	if txn.forceGlobal {
		ready := s.inflightMissingMeta == 0 && s.inflightCommitMeta == 0 && len(s.inflightWriteset) == 0
		return ready
	}
	if txn.hasCommitMeta {
		if s.inflightMissingMeta > 0 {
			return false
		}
		for _, key := range txn.writeset {
			if s.inflightWriteset[key] > 0 {
				return false
			}
		}
		// When the transaction has a non-empty writeset, we use writeset-only
		// conflict detection and skip the commit-parent dependency. This is
		// critical because the source MySQL may use COMMIT_ORDER dependency
		// tracking, which produces a strict serial chain where every
		// transaction's commitParent equals the immediately prior sequence
		// number. With a valid writeset, the writeset conflict checks above
		// are sufficient for correctness — the same approach MySQL uses
		// internally with WRITESET dependency tracking.
		if len(txn.writeset) > 0 {
			return true
		}
		// With an empty writeset the transaction waits until nothing with
		// commit metadata is inflight. Nothing without it is (checked above),
		// and transactions are dispatched in order, so everything ordered
		// before it has committed by then, its commit parent included. It
		// does not compare its commit parent to the sequence numbers seen so
		// far: a source transaction without commit metadata (e.g. one that
		// ends in a Query COMMIT) never reports its sequence number, and the
		// numbers restart with every binlog file.
		return s.inflightCommitMeta == 0
	}
	if s.inflightCommitMeta > 0 {
		return false
	}
	if len(txn.writeset) == 0 {
		return s.inflightMissingMeta == 0 && len(s.inflightWriteset) == 0
	}
	for _, key := range txn.writeset {
		if s.inflightWriteset[key] > 0 {
			return false
		}
	}
	return true
}

// markInflightLocked increments the appropriate inflight counters and adds
// writeset keys to inflightWriteset. Must be called under s.mu.
func (s *applyScheduler) markInflightLocked(txn *applyTxn) {
	if txn.noConflict {
		s.inflightNoConflict++
		return
	}
	if txn.forceGlobal {
		s.inflightGlobal++
		return
	}
	if txn.hasCommitMeta {
		s.inflightCommitMeta++
		for _, key := range txn.writeset {
			s.inflightWriteset[key]++
		}
		return
	}
	if len(txn.writeset) == 0 {
		s.inflightGlobal++
		s.inflightMissingMeta++
		return
	}
	s.inflightMissingMeta++
	for _, key := range txn.writeset {
		s.inflightWriteset[key]++
	}
}

// releaseInflightLocked decrements the inflight counters and removes
// writeset keys. The inverse of markInflightLocked. Must be called under s.mu.
func (s *applyScheduler) releaseInflightLocked(txn *applyTxn) {
	if txn.noConflict {
		if s.inflightNoConflict > 0 {
			s.inflightNoConflict--
		}
		return
	}
	if txn.forceGlobal {
		if s.inflightGlobal > 0 {
			s.inflightGlobal--
		}
		return
	}
	if txn.hasCommitMeta {
		if s.inflightCommitMeta > 0 {
			s.inflightCommitMeta--
		}
		for _, key := range txn.writeset {
			count := s.inflightWriteset[key]
			if count <= 1 {
				delete(s.inflightWriteset, key)
			} else {
				s.inflightWriteset[key] = count - 1
			}
		}
		return
	}
	if len(txn.writeset) == 0 {
		if s.inflightGlobal > 0 {
			s.inflightGlobal--
		}
		if s.inflightMissingMeta > 0 {
			s.inflightMissingMeta--
		}
		return
	}
	if s.inflightMissingMeta > 0 {
		s.inflightMissingMeta--
	}
	for _, key := range txn.writeset {
		count := s.inflightWriteset[key]
		if count <= 1 {
			delete(s.inflightWriteset, key)
		} else {
			s.inflightWriteset[key] = count - 1
		}
	}
}

// idle reports whether the scheduler has no pending or inflight transactions
// of any class: everything enqueued so far has been durably committed. It is
// the non-blocking form of waitForIdle's predicate. scheduleItems uses it to
// gate out-of-band heartbeat writes: setting time_updated==time_heartbeat
// tells getVReplicationTrxLag that the stream is fully caught up, which is
// only true when no scheduled work remains uncommitted.
func (s *applyScheduler) idle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingCount == 0 && s.inflightGlobal == 0 && s.inflightMissingMeta == 0 &&
		s.inflightCommitMeta == 0 && len(s.inflightWriteset) == 0 && s.inflightNoConflict == 0
}

// waitForIdle blocks until there are no pending or inflight transactions of
// any class. scheduleLoop calls it as a barrier after a DDL fetch so that the
// DDL, its FK-metadata refresh, and any FIELD events for DDL-affected tables
// are fully applied before the next fetch snapshots plans/FK refs. The idle
// predicate must therefore cover every inflight counter — including
// inflightNoConflict (position-only saves, OTHER/IGNORE stops) and the
// inflightWriteset map — so the barrier cannot return while any dispatched
// transaction is still uncommitted. This mirrors the fully-drained predicate
// in nextReady's abandoned-work check.
func (s *applyScheduler) waitForIdle(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.ctx.Err(); err != nil {
			return err
		}
		if s.pendingCount == 0 && s.inflightGlobal == 0 && s.inflightMissingMeta == 0 &&
			s.inflightCommitMeta == 0 && len(s.inflightWriteset) == 0 && s.inflightNoConflict == 0 {
			return nil
		}
		s.cond.Wait()
	}
}

// close marks the scheduler as closed and broadcasts to wake blocked workers.
// Already-enqueued work remains available so callers can drain the scheduled
// prefix before observing io.EOF.
func (s *applyScheduler) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return err
	}
	s.closed = true
	s.cond.Broadcast()
	s.orderCond.Broadcast()
	return io.EOF
}
