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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
)

func TestReadAheadCost(t *testing.T) {
	ra := newReadAhead(100)
	assert.EqualValues(t, 60, ra.cost(60))
	assert.EqualValues(t, 100, ra.cost(1000), "an event over the limit costs the whole queue")
	require.True(t, ra.acquire(t.Context(), 60))
	require.True(t, ra.acquire(t.Context(), 30))
	assert.True(t, ra.sem.TryAcquire(10))
	ra.sem.Release(10)
	assert.False(t, ra.sem.TryAcquire(11))
	ra.release(60)
	assert.True(t, ra.sem.TryAcquire(70))
	ra.sem.Release(70)
	ra.release(30)
	assert.True(t, ra.sem.TryAcquire(100), "all room freed")
}

// readAheadThroughChannel drives a buffered channel the way streamEvents
// does and checks that the queued bytes never pass maxBytes unless a single
// event alone does, and that every event arrives, in order. consume is
// called for each event received, before its room is freed.
func readAheadThroughChannel(t *testing.T, maxBytes int, sizes []int, consume func()) {
	t.Helper()
	ch := make(chan []byte, readAheadSlots)
	ra := newReadAhead(maxBytes)
	var queued atomic.Int64 // bytes sent and not yet freed
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	go func() {
		defer close(ch)
		for _, size := range sizes {
			if !ra.acquire(ctx, size) {
				return
			}
			// What the consumer may see queued, including this event.
			q := queued.Add(int64(size))
			if size <= maxBytes {
				assert.LessOrEqual(t, q, int64(maxBytes), "queued with a %d-byte event", size)
			} else {
				assert.Equal(t, int64(size), q, "a %d-byte event was not alone", size)
			}
			select {
			case ch <- make([]byte, size):
			case <-ctx.Done():
				return
			}
		}
	}()
	var got []int
	for ev := range ch {
		consume()
		got = append(got, len(ev))
		queued.Add(-int64(len(ev)))
		ra.release(len(ev))
	}
	require.Equal(t, sizes, got)
}

func TestReadAheadBoundsChannelBytes(t *testing.T) {
	sizes := []int{100, 100, 900, 50, 5000, 10, 10, 10, 400, 400, 400, 1, 2000, 3}
	t.Run("slow consumer", func(t *testing.T) {
		readAheadThroughChannel(t, 1000, sizes, func() { time.Sleep(time.Millisecond) })
	})
	var many []int
	for i := range 5000 {
		many = append(many, sizes[i%len(sizes)])
	}
	t.Run("fast consumer", func(t *testing.T) {
		readAheadThroughChannel(t, 1000, many, func() {})
	})
}

func TestReadAheadWaitStopsOnContext(t *testing.T) {
	ra := newReadAhead(10)
	require.True(t, ra.acquire(t.Context(), 10))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.False(t, ra.acquire(ctx, 5))
}

// TestReadAheadWaitsUntilReleased checks that a reader waiting for room
// stays blocked while the queue is full, and goes on as soon as the
// consumer frees enough room.
func TestReadAheadWaitsUntilReleased(t *testing.T) {
	ra := newReadAhead(100)
	require.True(t, ra.acquire(t.Context(), 100))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan bool, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		done <- ra.acquire(ctx, 50)
	}()
	defer func() {
		cancel()
		<-exited
	}()
	select {
	case <-done:
		t.Fatal("reader went on while the queue was full")
	case <-time.After(20 * time.Millisecond):
	}
	ra.release(100)
	select {
	case ok := <-done:
		assert.True(t, ok)
	case <-time.After(30 * time.Second):
		t.Fatal("reader not woken")
	}
}

func TestEventReceivedWithoutReadAhead(t *testing.T) {
	ev := mysql.NewInvalidEvent()
	bc := &BinlogConnection{}
	bc.EventReceived(ev) // no-op, no panic
	bc.EnableReadAhead(0)
	assert.Zero(t, bc.readAheadMaxBytes)
	bc.EnableReadAhead(262144)
	assert.Equal(t, 262144, bc.readAheadMaxBytes)
	assert.Nil(t, bc.readAhead, "set when a dump starts")
	bc.EventReceived(ev)
}

// TestReadAheadNoSteadyAllocs checks that bounding the queue does not
// allocate while the reader need not wait: a caught-up stream sends and
// frees one event at a time, for every event.
func TestReadAheadNoSteadyAllocs(t *testing.T) {
	ra := newReadAhead(1 << 20)
	ctx := t.Context()
	allocs := testing.AllocsPerRun(1000, func() {
		ra.acquire(ctx, 100)
		ra.release(100)
	})
	assert.Zero(t, allocs)
}
