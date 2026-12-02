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

// TestCloseResetsPolicy reproduces a vttablet plan cache that stayed at about one
// entry per shard after its query engine was closed and reopened: Close emptied the
// hashmaps but left the policy full of entries no lookup could reach, so new entries
// for the same hot keys were rejected in favor of their own stale copies.
func TestCloseResetsPolicy(t *testing.T) {
	store := NewStore[keyint, cachedint](2000, false)
	t.Cleanup(store.Close)

	const hotKeys = 1000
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
		for range 2000 {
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

	store.Close()
	store.EnsureOpen()

	after := warmHits()
	require.Greater(t, after, hotKeys*8/10, "hot keys should be cached again after Close and EnsureOpen")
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
