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

package binlog

import (
	"context"
	"sync/atomic"
	"time"
)

// readAheadSlots is the event channel's capacity when read-ahead is on.
const readAheadSlots = 16

// readAheadFallbackPoll is how often a waiting reader checks for room on its
// own. The consumer normally wakes it sooner (see readAheadWaker); this only
// covers a missed wake-up. A variable for tests.
var readAheadFallbackPoll = time.Millisecond

// readAhead bounds the bytes of binlog events that the reader goroutine has
// queued in a buffered channel and the consumer has not received yet.
//
// The channel bounds the queue in events; readAhead bounds it in bytes,
// because one event can be as large as max_allowed_packet. It counts the
// queued bytes itself: a channel is FIFO, so of the events sent, all but the
// last len(ch) have been received.
//
// It is used by the reader goroutine only, so it needs no locking; the
// waker is the part shared with the consumer.
type readAhead struct {
	maxBytes int
	// sizes holds the size of each event that may still be queued, oldest
	// first; queuedBytes is their sum.
	sizes       []int
	queuedBytes int
	waker       *readAheadWaker
}

// readAheadWaker is shared by the reader goroutine and the consumer. The
// reader sets waiting while it waits for room; the consumer, after taking an
// event, checks waiting and only then signals wake.
type readAheadWaker struct {
	waiting atomic.Bool
	wake    chan struct{} // capacity 1
}

func newReadAheadWaker() *readAheadWaker {
	return &readAheadWaker{wake: make(chan struct{}, 1)}
}

// received is called by the consumer after it takes an event from the
// channel. It costs an atomic load unless the reader is waiting.
func (w *readAheadWaker) received() {
	if w.waiting.Load() {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

// update forgets the events the consumer has received, given how many are
// still queued (len of the channel). A stale, too large queued count only
// makes readAhead more conservative.
//
// The remaining sizes move to the front of the slice, so its backing array
// is reused: reslicing from the front would shrink its capacity, and a
// stream sending one event at a time would then allocate for every event.
// At most one channel's worth of sizes is ever queued, so the copy is short.
func (ra *readAhead) update(queued int) {
	gone := len(ra.sizes) - queued
	if gone <= 0 {
		return
	}
	for _, size := range ra.sizes[:gone] {
		ra.queuedBytes -= size
	}
	ra.sizes = ra.sizes[:copy(ra.sizes, ra.sizes[gone:])]
}

// fits reports whether an event of size bytes can be queued now. An empty
// queue always takes the next event, so an event larger than maxBytes is
// still streamed: alone.
func (ra *readAhead) fits(size int) bool {
	return len(ra.sizes) == 0 || ra.queuedBytes+size <= ra.maxBytes
}

// sent records that an event of size bytes was sent on the channel.
func (ra *readAhead) sent(size int) {
	ra.sizes = append(ra.sizes, size)
	ra.queuedBytes += size
}

// waitToFit waits until an event of size bytes fits, checking len(ch) via
// queued each time the consumer wakes it, or the fallback timer fires. It
// returns false if ctx is done first.
func (ra *readAhead) waitToFit(ctx context.Context, size int, queued func() int) bool {
	ra.update(queued())
	if ra.fits(size) {
		return true
	}
	w := ra.waker
	w.waiting.Store(true)
	defer w.waiting.Store(false)
	// Check again now that the consumer can see we are waiting: an event it
	// took before the Store sent no wake-up.
	ra.update(queued())
	if ra.fits(size) {
		return true
	}
	timer := time.NewTimer(readAheadFallbackPoll)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-w.wake:
		case <-timer.C:
			timer.Reset(readAheadFallbackPoll)
		}
		ra.update(queued())
		if ra.fits(size) {
			return true
		}
	}
}
