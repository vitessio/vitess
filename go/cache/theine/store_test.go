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
	require.Equal(t, store.shards[index].deque.Len(), 3)
	var keys []keyint
	for store.shards[index].deque.Len() != 0 {
		e := store.shards[index].deque.PopBack()
		keys = append(keys, e.key)
	}
	require.Equal(t, []keyint{3, 4, 123}, keys)
}

// TestCloseResetsPolicy reproduces a vttablet plan cache that stayed at about one
// entry per shard after its query engine was closed and reopened: Close emptied the
// hashmaps but left the policy full of entries no lookup could reach, so new entries
// for the same hot keys were rejected in favor of their own stale copies.
func TestCloseResetsPolicy(t *testing.T) {
	// Large enough for every shard to have a window, even with 128 shards.
	const capacity = 20000
	store := NewStore[keyint, cachedint](capacity, false)
	t.Cleanup(store.Close)

	const hotKeys = capacity / 2
	nextCold := keyint(hotKeys)
	runRound := func() int {
		hits := 0
		for k := range keyint(hotKeys) {
			if _, ok := store.Get(k, 0); ok {
				hits++
			} else {
				store.Set(k, cachedint(k), 0, 0)
			}
		}
		for range capacity {
			if _, ok := store.Get(nextCold, 0); !ok {
				store.Set(nextCold, cachedint(nextCold), 0, 0)
			}
			nextCold++
		}
		return hits
	}
	warmHits := func() int {
		hits := 0
		for range 30 {
			hits = runRound()
		}
		return hits
	}

	before := warmHits()
	require.Greater(t, before, hotKeys*8/10, "hot keys should be cached before Close")
	require.NotZero(t, store.UsedCapacity(), "the windows should hold entries before Close")

	store.Close()
	require.Zero(t, store.UsedCapacity(), "Close should empty the windows")
	store.EnsureOpen()

	after := warmHits()
	require.Greater(t, after, hotKeys*8/10, "hot keys should be cached again after Close and EnsureOpen")
}

// TestCloseDetachesStaleEntries simulates reads and writes that picked up an entry
// before Close cleared the hashmaps but reached the policy only after EnsureOpen.
// Those operations must not touch the new policy, or its SLRU lists get corrupted.
func TestCloseDetachesStaleEntries(t *testing.T) {
	store := NewStore[keyint, cachedint](2000, false)
	t.Cleanup(store.Close)

	for k := range keyint(4000) {
		store.Set(k, cachedint(k), 0, 0)
	}

	var stale []*Entry[keyint, cachedint]
	require.Eventually(t, func() bool {
		// Read the keys a few times so that entries already in probation get promoted to protected.
		for range 3 {
			for k := range keyint(4000) {
				store.Get(k, 0)
			}
		}
		store.drainRead()

		store.mlock.Lock()
		defer store.mlock.Unlock()
		stale = stale[:0]
		for _, l := range []*List[keyint, cachedint]{store.policy.slru.probation, store.policy.slru.protected} {
			n := 0
			for e := l.Front(); e != nil && n < 5; e = e.Next() {
				stale = append(stale, e)
				n++
			}
		}
		return len(stale) == 10
	}, 30*time.Second, 10*time.Millisecond, "entries should reach both SLRU lists")

	store.Close()
	store.EnsureOpen()

	for _, e := range stale {
		h, _ := store.index(e.key)
		store.readbuf.Push(ReadBufItem[keyint, cachedint]{entry: e, hash: h})
	}
	store.drainRead()
	store.maintenanceItem(WriteBufItem[keyint, cachedint]{entry: stale[0], code: UPDATE, costChange: 5})
	store.maintenanceItem(WriteBufItem[keyint, cachedint]{entry: stale[1], code: NEW})

	store.mlock.Lock()
	defer store.mlock.Unlock()
	slru := store.policy.slru
	assert.Zero(t, slru.probation.Len())
	assert.Zero(t, slru.protected.Len())
	assert.Nil(t, slru.probation.Front())
	assert.Nil(t, slru.protected.Front())
}

// TestDelayedNewForDeletedEntryIsIgnored covers a Set whose NEW reaches the policy
// only after a Delete removed the entry from the hashmap and Close/EnsureOpen ran,
// with the Delete's REMOVE still pending. The deleted entry must not be admitted.
func TestDelayedNewForDeletedEntryIsIgnored(t *testing.T) {
	store := NewStore[keyint, cachedint](2000, false)
	t.Cleanup(store.Close)

	const key = keyint(1)
	store.Set(key, cachedint(key), 0, 0)
	_, index := store.index(key)
	shard := store.shards[index]
	shard.mu.Lock()
	entry, ok := shard.get(key)
	deleted := ok && shard.delete(entry)
	// Unlock before asserting: the store.Close cleanup takes this lock too.
	shard.mu.Unlock()
	require.True(t, ok)
	require.True(t, deleted)

	store.Close()
	store.EnsureOpen()

	store.maintenanceItem(WriteBufItem[keyint, cachedint]{entry: entry, code: NEW})

	store.mlock.Lock()
	defer store.mlock.Unlock()
	assert.Zero(t, store.policy.slru.probation.Len())
	assert.Nil(t, store.policy.slru.probation.Front())
}

func TestDoorKeeperDynamicSize(t *testing.T) {
	store := NewStore[keyint, cachedint](200000, true)
	shard := store.shards[0]
	require.True(t, shard.doorkeeper.Capacity == 512)
	for i := range keyint(5000) {
		shard.set(i, &Entry[keyint, cachedint]{})
	}
	require.True(t, shard.doorkeeper.Capacity > 100000)
}
