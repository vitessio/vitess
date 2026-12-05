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
	"testing"
	"testing/synctest"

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
		store.shards[index].set(i, entry)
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

func TestDoorKeeperDynamicSize(t *testing.T) {
	store := NewStore[keyint, cachedint](200000, true)
	t.Cleanup(store.Close)
	shard := store.shards[0]
	require.Equal(t, 512, shard.doorkeeper.Capacity)
	for i := range keyint(5000) {
		shard.set(i, &Entry[keyint, cachedint]{})
	}
	require.Greater(t, shard.doorkeeper.Capacity, 100000)
}

func TestUsedCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewStore[keyint, cachedint](20000, false)
		t.Cleanup(func() {
			if store.open.Load() {
				store.Close()
			}
		})
		dequeCapacity := 20000 / 100 / int(store.shardCount) * int(store.shardCount)
		assert.Equal(t, dequeCapacity, store.DequeCapacity())
		assert.Equal(t, 20000-dequeCapacity, store.MainCapacity())
		assert.Zero(t, store.MainSize())
		assert.Zero(t, store.DequeSize())
		assert.Zero(t, store.UsedCapacity())
		require.True(t, store.Set(0, 1, 1, 0))
		assert.Equal(t, 1, store.DequeSize())
		for _, cost := range []int64{2, 1} {
			require.True(t, store.Set(0, 1, cost, 0))
			assert.Equal(t, int(cost), store.UsedCapacity())
			assert.Equal(t, int(cost), store.DequeSize())
		}
		func() {
			store.mlock.Lock()
			defer store.mlock.Unlock()
			require.True(t, store.Set(1, 2, 100, 0))
			assert.Equal(t, 101, store.UsedCapacity())
		}()
		synctest.Wait()
		assert.Equal(t, 101, store.UsedCapacity())
		for range MaxReadBuffSize {
			store.Get(1, 0)
		}
		assert.Equal(t, 100, store.MainSize())
		_, hit := store.Get(1, 1)
		assert.False(t, hit)
		assert.Equal(t, 101, store.UsedCapacity())
		for _, cost := range []int64{200, 50} {
			require.True(t, store.Set(1, 2, cost, 0))
			assert.Equal(t, 1+int(cost), store.UsedCapacity())
			synctest.Wait()
			assert.Equal(t, int(cost), store.MainSize())
		}
		store.Delete(1)
		assert.Equal(t, 1, store.UsedCapacity())
		synctest.Wait()
		assert.Equal(t, 1, store.UsedCapacity())
		assert.Zero(t, store.MainSize())
		require.False(t, store.Set(2, 3, 20001, 0))
		store.Close()
		assert.Zero(t, store.UsedCapacity())
	})
}

func TestUsedCapacityDequeRemoval(t *testing.T) {
	for name, epoch := range map[string]uint32{"frequency rejection": 0, "stale epoch": 1} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := NewStore[keyint, cachedint](20000, false)
				t.Cleanup(store.Close)
				shard := store.shards[0]
				cost := int64(shard.qsize)
				require.True(t, store.Set(0, 1, cost, 0))
				shard.hashmap[0].frequency.Store(0)
				store.policy.threshold.Store(2)
				require.True(t, store.Set(keyint(store.shardCount), 2, cost, epoch))
				assert.Equal(t, 1, store.Len())
				assert.Equal(t, int(cost), store.UsedCapacity())
				assert.Equal(t, int(cost), store.DequeSize())
			})
		})
	}
}

func TestUsedCapacityDoorkeeperRejection(t *testing.T) {
	store := NewStore[keyint, cachedint](200000, true)
	t.Cleanup(store.Close)
	cost := int64(store.shards[0].qsize) + 1
	require.False(t, store.Set(-1, 1, cost, 0))
	assert.Zero(t, store.UsedCapacity())
	require.True(t, store.Set(-1, 1, cost, 0))
	assert.Equal(t, int(cost), store.UsedCapacity())
}

func TestShardDeleteCost(t *testing.T) {
	shard := NewShard[keyint, cachedint](10, false)
	original := NewEntry[keyint, cachedint](1, 1, 2)
	replacement := NewEntry[keyint, cachedint](1, 1, 3)
	shard.set(1, original)
	require.True(t, shard.delete(original))
	assert.Zero(t, shard.usedCost)
	shard.set(1, replacement)
	assert.False(t, shard.delete(original))
	assert.Equal(t, 3, shard.usedCost)
	assert.True(t, shard.delete(replacement))
	assert.Zero(t, shard.usedCost)
}

func TestUsedCapacityMainEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewStore[keyint, cachedint](20000, false)
		t.Cleanup(store.Close)
		for key := range keyint(2) {
			require.True(t, store.Set(key, 1, 10000, 0))
			synctest.Wait()
			assert.Equal(t, 10000, store.UsedCapacity())
			assert.Equal(t, 10000, store.MainSize())
		}
		store.Delete(1)
		synctest.Wait()
		require.True(t, store.Set(2, 1, 20000, 0))
		synctest.Wait()
		assert.Zero(t, store.UsedCapacity())
	})
}

func TestCapacityConcurrentWithSet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewStore[keyint, cachedint](20000, false)
		t.Cleanup(store.Close)
		var workers sync.WaitGroup
		workers.Go(func() {
			for key := range keyint(1000) {
				store.Set(key, 1, 1, 0)
			}
		})
		workers.Go(func() {
			for range 1000 {
				store.UsedCapacity()
				store.MainSize()
				store.DequeSize()
			}
		})
		workers.Wait()
		synctest.Wait()
		assert.Equal(t, 1000, store.UsedCapacity())
	})
}
