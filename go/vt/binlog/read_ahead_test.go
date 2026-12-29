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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadAheadAccounting(t *testing.T) {
	ra := &readAhead{maxBytes: 100, waker: newReadAheadWaker()}
	assert.True(t, ra.fits(1000), "an empty queue takes any event")
	ra.sent(60)
	ra.sent(30)
	assert.True(t, ra.fits(10))
	assert.False(t, ra.fits(11))

	ra.update(2) // nothing received yet
	assert.Equal(t, 90, ra.queuedBytes)
	ra.update(1) // the first (60) was received
	assert.Equal(t, 30, ra.queuedBytes)
	assert.True(t, ra.fits(70))
	ra.update(0)
	assert.Equal(t, 0, ra.queuedBytes)
	assert.Empty(t, ra.sizes)
}

// readAheadThroughChannel drives a buffered channel the way streamEvents
// does and checks that the queued bytes never pass maxBytes unless a single
// event alone does, and that every event arrives, in order. consume is
// called for each event received; wake says whether the consumer calls
// received() as it should.
func readAheadThroughChannel(t *testing.T, maxBytes int, sizes []int, wake bool, consume func()) {
	t.Helper()
	ch := make(chan []byte, readAheadSlots)
	w := newReadAheadWaker()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	go func() {
		ra := &readAhead{maxBytes: maxBytes, waker: w}
		defer close(ch)
		for _, size := range sizes {
			if !ra.waitToFit(ctx, size, func() int { return len(ch) }) {
				return
			}
			// What the consumer may see queued, including this event.
			if len(ra.sizes) > 0 {
				assert.LessOrEqual(t, ra.queuedBytes+size, maxBytes, "queued %v + %d", ra.sizes, size)
			}
			ch <- make([]byte, size)
			ra.sent(size)
		}
	}()
	var got []int
	for ev := range ch {
		if wake {
			w.received()
		}
		consume()
		got = append(got, len(ev))
	}
	require.Equal(t, sizes, got)
}

func TestReadAheadBoundsChannelBytes(t *testing.T) {
	sizes := []int{100, 100, 900, 50, 5000, 10, 10, 10, 400, 400, 400, 1, 2000, 3}
	t.Run("slow consumer", func(t *testing.T) {
		readAheadThroughChannel(t, 1000, sizes, true, func() { time.Sleep(time.Millisecond) })
	})
	var many []int
	for i := range 5000 {
		many = append(many, sizes[i%len(sizes)])
	}
	t.Run("fast consumer", func(t *testing.T) {
		readAheadThroughChannel(t, 1000, many, true, func() {})
	})
	// A consumer that never calls received() only makes the reader wait for
	// its fallback timer.
	t.Run("no wake-ups", func(t *testing.T) {
		readAheadThroughChannel(t, 1000, sizes, false, func() {})
	})
}

func TestReadAheadWaitStopsOnContext(t *testing.T) {
	ra := &readAhead{maxBytes: 10, waker: newReadAheadWaker()}
	ra.sent(10)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.False(t, ra.waitToFit(ctx, 5, func() int { return 1 }))
}

// TestReadAheadWakeIsPrompt checks that a waiting reader goes on as soon as
// the consumer takes an event and calls received(), with the fallback timer
// set so long that it never fires.
func TestReadAheadWakeIsPrompt(t *testing.T) {
	saved := readAheadFallbackPoll
	readAheadFallbackPoll = time.Hour
	defer func() { readAheadFallbackPoll = saved }()

	w := newReadAheadWaker()
	ra := &readAhead{maxBytes: 100, waker: w}
	ch := make(chan int, readAheadSlots)
	ch <- 100
	ra.sent(100)

	// If a check below fails, the reader must still end, and before
	// readAheadFallbackPoll is restored: cancel it and wait for it.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan bool, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		done <- ra.waitToFit(ctx, 100, func() int { return len(ch) })
	}()
	defer func() {
		cancel()
		<-exited
	}()
	require.Eventually(t, w.waiting.Load, 30*time.Second, 10*time.Microsecond)
	for range 100 {
		// Wake-ups the reader gets while the queue is still full are spent
		// on checks that find no room; it must keep waiting.
		w.received()
	}
	select {
	case <-done:
		t.Fatal("reader went on while the queue was full")
	case <-time.After(20 * time.Millisecond):
	}
	assert.True(t, w.waiting.Load())

	<-ch
	start := time.Now()
	w.received()
	select {
	case ok := <-done:
		assert.True(t, ok)
	case <-time.After(30 * time.Second):
		t.Fatal("reader not woken")
	}
	t.Logf("woken after %v", time.Since(start))
	assert.False(t, w.waiting.Load(), "waiting cleared after the wait")
}

func TestEventReceivedWithoutReadAhead(t *testing.T) {
	bc := &BinlogConnection{}
	bc.EventReceived() // no-op, no panic
	bc.EnableReadAhead(0)
	assert.Zero(t, bc.readAheadMaxBytes)
	assert.Nil(t, bc.readAheadWaker)
	bc.EnableReadAhead(262144)
	assert.Equal(t, 262144, bc.readAheadMaxBytes)
	require.NotNil(t, bc.readAheadWaker)
	bc.EventReceived()
}

// TestReadAheadNoSteadyAllocs checks that keeping track of the queued events
// does not allocate once the queue has grown: a caught-up stream sends and
// forgets one event at a time, for every event.
func TestReadAheadNoSteadyAllocs(t *testing.T) {
	ra := &readAhead{maxBytes: 1 << 20, waker: newReadAheadWaker()}
	for range readAheadSlots {
		ra.sent(1)
	}
	ra.update(0)
	oneAtATime := testing.AllocsPerRun(1000, func() {
		ra.sent(100)
		ra.update(0)
	})
	assert.Zero(t, oneAtATime, "allocations per event, one at a time")
	full := testing.AllocsPerRun(100, func() {
		for range readAheadSlots {
			ra.sent(100)
		}
		ra.update(readAheadSlots / 2)
		ra.update(0)
	})
	assert.Zero(t, full, "allocations per queue fill")
	assert.Zero(t, ra.queuedBytes)
}
