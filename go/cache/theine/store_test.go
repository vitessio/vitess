/*
Copyright 2023 The Vitess Authors.
Copyright 2023 Yiling-J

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

package theine

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cachedint int

func (ci cachedint) CachedSize(bool) int64 {
	return 1
}

type keyint int

func (k keyint) Hash() uint64 {
	return uint64(k)
}

func (k keyint) Hash2() (uint64, uint64) {
	return uint64(k), uint64(k) * 333
}

func TestProcessDeque(t *testing.T) {
	store := NewStore[keyint, cachedint](20000, false)

	evicted := map[keyint]cachedint{}
	store.OnRemoval = func(key keyint, value cachedint, reason RemoveReason) {
		if reason == EVICTED {
			evicted[key] = value
		}
	}
	_, index := store.index(123)
	shard := store.shards[index]
	shard.qsize = 10

	for i := range keyint(5) {
		entry := &Entry[keyint, cachedint]{key: i}
		entry.cost.Store(1)
		store.shards[index].deque.PushFront(entry)
		store.shards[index].qlen += 1
		store.shards[index].hashmap[i] = entry
	}

	// move 0,1,2 entries to slru
	store.Set(123, 123, 8, 0)
	require.Equal(t, 3, store.shards[index].deque.Len())
	var keys []keyint
	for store.shards[index].deque.Len() != 0 {
		e := store.shards[index].deque.PopBack()
		keys = append(keys, e.key)
	}
	require.Equal(t, []keyint{3, 4, 123}, keys)
}

// TestWritesDuringCloseDoNotPanic runs Set and Delete while the store is closed and
// reopened. Writers used to send on the closed write buffer and panic.
func TestWritesDuringCloseDoNotPanic(t *testing.T) {
	store := NewStore[keyint, cachedint](2000, false)
	t.Cleanup(store.Close)

	var panics atomic.Int64
	var next atomic.Int64
	write := func() {
		defer func() {
			if r := recover(); r != nil {
				panics.Add(1)
			}
		}()
		k := keyint(next.Add(1))
		store.Set(k, cachedint(k), 0, 0)
		store.Delete(k - 100)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					write()
				}
			}
		})
	}

	for range 20 {
		start := next.Load()
		assert.Eventually(t, func() bool {
			return next.Load() >= start+500
		}, 30*time.Second, time.Millisecond, "writers should make progress between closes")
		store.Close()
		store.EnsureOpen()
	}
	close(stop)
	wg.Wait()

	assert.Zero(t, panics.Load(), "writers should not panic while the store closes")
}

// TestSetOnClosedStoreIsIgnored checks that a Set while the store is closed doesn't
// leave an entry behind that the reopened store's policy never saw.
func TestSetOnClosedStoreIsIgnored(t *testing.T) {
	store := NewStore[keyint, cachedint](2000, false)
	t.Cleanup(store.Close)

	store.Close()
	assert.False(t, store.Set(1, 1, 0, 0))
	store.Delete(1)
	store.EnsureOpen()

	assert.Zero(t, store.Len())
	_, ok := store.Get(1, 0)
	assert.False(t, ok)
}

// TestOnRemovalCanCloseStore checks that an OnRemoval callback run by Set can close and
// reopen the store. Set used to run the callback while holding writeMu, so Close deadlocked.
func TestOnRemovalCanCloseStore(t *testing.T) {
	store := NewStore[keyint, cachedint](20000, false)

	var evicted atomic.Int64
	store.OnRemoval = func(keyint, cachedint, RemoveReason) {
		if evicted.Add(1) == 1 {
			store.Close()
			store.EnsureOpen()
		}
	}

	// Fill a shard's deque with entries from epoch 0, so the epoch 1 Set below
	// evicts them and calls OnRemoval.
	_, index := store.index(123)
	shard := store.shards[index]
	shard.qsize = 10
	for i := range keyint(5) {
		entry := &Entry[keyint, cachedint]{key: i}
		entry.cost.Store(1)
		shard.deque.PushFront(entry)
		shard.qlen += 1
		shard.hashmap[i] = entry
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		store.Set(123, 123, 8, 1)
	}()
	returned := assert.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond, "Set should return after OnRemoval closes the store")
	assert.Positive(t, evicted.Load())
	if returned {
		// Only close when Set returned; a deadlocked Set would block Close too.
		store.Close()
	}
}

// TestMaintenanceOnRemovalCanCloseStoreWithFullBuffer has the maintenance goroutine's
// OnRemoval callback close and reopen the store while writers are blocked on a full
// write buffer. Close used to wait for those writers, which waited for maintenance.
func TestMaintenanceOnRemovalCanCloseStoreWithFullBuffer(t *testing.T) {
	store := NewStore[keyint, cachedint](2000, false)

	callbackDone := make(chan struct{})
	var calls atomic.Int64
	store.OnRemoval = func(keyint, cachedint, RemoveReason) {
		if calls.Add(1) != 1 {
			return
		}
		defer close(callbackDone)
		// With only Sets, evictions come from the maintenance goroutine. Wait for the
		// writers to fill the buffer it drains, so they block while holding writeMu.
		buf := store.writebuf
		for deadline := time.Now().Add(5 * time.Second); len(buf) < cap(buf) && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
		store.Close()
		store.EnsureOpen()
	}

	var next atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					k := keyint(next.Add(1))
					store.Set(k, cachedint(k), 0, 0)
				}
			}
		})
	}

	returned := assert.Eventually(t, func() bool {
		select {
		case <-callbackDone:
			return true
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond, "OnRemoval should be able to close the store while writers are blocked")
	if returned {
		// Only clean up when the callback returned; otherwise the writers are deadlocked.
		close(stop)
		wg.Wait()
		store.Close()
	}
}

func TestDoorKeeperDynamicSize(t *testing.T) {
	store := NewStore[keyint, cachedint](200000, true)
	shard := store.shards[0]
	require.Equal(t, 512, shard.doorkeeper.Capacity)
	for i := range keyint(5000) {
		shard.set(i, &Entry[keyint, cachedint]{})
	}
	require.Greater(t, shard.doorkeeper.Capacity, 100000)
}
