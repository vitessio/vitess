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

	"golang.org/x/sync/semaphore"
)

// readAheadSlots is the event channel's capacity when read-ahead is on.
const readAheadSlots = 16

// readAhead bounds the bytes of binlog events that the reader goroutine has
// queued in a buffered channel and the consumer has not received yet.
//
// The channel bounds the queue in events; readAhead bounds it in bytes,
// because one event can be as large as max_allowed_packet. The reader
// acquires an event's cost before sending it, and the consumer releases the
// same cost after receiving it. The cost is the event's size, capped at
// maxBytes: an event larger than maxBytes waits for an empty queue and is
// then streamed alone.
type readAhead struct {
	maxBytes int64
	sem      *semaphore.Weighted
}

func newReadAhead(maxBytes int) *readAhead {
	return &readAhead{maxBytes: int64(maxBytes), sem: semaphore.NewWeighted(int64(maxBytes))}
}

func (ra *readAhead) cost(size int) int64 {
	return min(int64(size), ra.maxBytes)
}

// acquire waits until an event of size bytes fits in the queue. It returns
// false if ctx is done first.
func (ra *readAhead) acquire(ctx context.Context, size int) bool {
	return ra.sem.Acquire(ctx, ra.cost(size)) == nil
}

// release frees the room of a received event of size bytes.
func (ra *readAhead) release(size int) {
	ra.sem.Release(ra.cost(size))
}
