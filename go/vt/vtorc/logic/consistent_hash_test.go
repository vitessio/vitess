/*
Copyright 2025 The Vitess Authors.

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

package logic

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/log/logtest"
)

// watchersFor returns the set of ring indices that watch the given
// keyspace/shard for a ring of ringSize with watchersPerShard watchers.
func watchersFor(keyspace, shard string, ringSize, watchersPerShard int) map[int]bool {
	watchers := make(map[int]bool)
	for idx := range ringSize {
		if isInRingSegment(keyspace, shard, idx, ringSize, watchersPerShard) {
			watchers[idx] = true
		}
	}
	return watchers
}

func TestRingWeight_Deterministic(t *testing.T) {
	want := ringWeight(3, "ks/0")
	for range 10 {
		assert.Equal(t, want, ringWeight(3, "ks/0"),
			"same (index, key) must produce the same weight")
	}
}

func TestRingWeight_VariesWithIndexAndKey(t *testing.T) {
	assert.NotEqual(t, ringWeight(0, "ks/0"), ringWeight(1, "ks/0"),
		"different indices should (almost always) differ")
	assert.NotEqual(t, ringWeight(0, "ks/0"), ringWeight(0, "ks/1"),
		"different keys should (almost always) differ")
}

// TestRingWeight_Pinned pins ringWeight to fixed values. Instances that compute
// weights differently disagree about which shards they own, which silently
// leaves shards unwatched, so a change to the hash function or to the
// "<index>#<keyspace>/<shard>" key layout has to fail here. The expected values
// were computed with an independent xxhash64 implementation.
func TestRingWeight_Pinned(t *testing.T) {
	tests := []struct {
		ringIndex     int
		keyspaceShard string
		want          uint64
	}{
		{ringIndex: 0, keyspaceShard: "ks/0", want: 0x9f8745d34cb8ba3a},
		{ringIndex: 3, keyspaceShard: "ks/0", want: 0x1ce1f35fe4ad9f74},
		{ringIndex: 1, keyspaceShard: "commerce/-80", want: 0xeb003a2a6fdc957f},
		{ringIndex: 7, keyspaceShard: "customer/80-", want: 0x1547abe0f6f1a706},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, ringWeight(tc.ringIndex, tc.keyspaceShard),
			"ringWeight(%d, %q)", tc.ringIndex, tc.keyspaceShard)
	}
}

func TestHigherRank(t *testing.T) {
	// Higher weight wins regardless of index.
	assert.True(t, higherRank(10, 5, 9, 0), "greater weight outranks")
	assert.False(t, higherRank(9, 0, 10, 5), "lesser weight does not outrank")
	// Equal weights break toward the lower index.
	assert.True(t, higherRank(7, 1, 7, 2), "tie: lower index outranks higher index")
	assert.False(t, higherRank(7, 2, 7, 1), "tie: higher index does not outrank lower index")
	assert.False(t, higherRank(7, 2, 7, 2), "identical candidate does not outrank itself")
}

// TestIsInRingSegment_NoOpWhenRingSizeAtOrBelowWatchers verifies that when the
// ring is no larger than the watcher count, every instance watches everything.
func TestIsInRingSegment_NoOpWhenRingSizeAtOrBelowWatchers(t *testing.T) {
	for _, watchersPerShard := range []int{1, 3} {
		for ringSize := 1; ringSize <= watchersPerShard; ringSize++ {
			for idx := 0; idx < ringSize; idx++ {
				assert.True(t, isInRingSegment("ks", "0", idx, ringSize, watchersPerShard),
					"ringSize=%d watchers=%d idx=%d must watch everything", ringSize, watchersPerShard, idx)
			}
		}
	}
}

func TestIsInRingSegment_Deterministic(t *testing.T) {
	want := isInRingSegment("mykeyspace", "0", 2, 8, 3)
	for range 10 {
		assert.Equal(t, want, isInRingSegment("mykeyspace", "0", 2, 8, 3),
			"repeated calls must return the same result")
	}
}

// TestIsInRingSegment_ExactlyKWatchersPerShard verifies that once the ring is
// larger than the watcher count, every shard is watched by exactly
// watchersPerShard instances.
func TestIsInRingSegment_ExactlyKWatchersPerShard(t *testing.T) {
	for _, watchersPerShard := range []int{1, 2, 3, 4} {
		for _, ringSize := range []int{watchersPerShard + 1, 8, 12} {
			for i := range 100 {
				ks := fmt.Sprintf("keyspace%d", i)
				watchers := watchersFor(ks, "0", ringSize, watchersPerShard)
				assert.Len(t, watchers, watchersPerShard,
					"ringSize=%d watchers=%d: shard %s/0 must have exactly %d watchers",
					ringSize, watchersPerShard, ks, watchersPerShard)
			}
		}
	}
}

// TestIsInRingSegment_PinnedWatcherSets pins the watcher set of a few shards.
// The sets are what every instance of a rolling upgrade must agree on, so they
// must not change from one release to the next. The expected values were
// computed with an independent xxhash64 implementation.
func TestIsInRingSegment_PinnedWatcherSets(t *testing.T) {
	tests := []struct {
		keyspace         string
		shard            string
		ringSize         int
		watchersPerShard int
		want             []int
	}{
		{keyspace: "ks", shard: "0", ringSize: 8, watchersPerShard: 3, want: []int{4, 5, 6}},
		{keyspace: "commerce", shard: "-80", ringSize: 8, watchersPerShard: 3, want: []int{0, 1, 4}},
		{keyspace: "commerce", shard: "80-", ringSize: 8, watchersPerShard: 3, want: []int{0, 5, 6}},
		{keyspace: "customer", shard: "0", ringSize: 8, watchersPerShard: 3, want: []int{0, 2, 3}},
		{keyspace: "ks", shard: "0", ringSize: 5, watchersPerShard: 2, want: []int{0, 4}},
		{keyspace: "commerce", shard: "-80", ringSize: 5, watchersPerShard: 2, want: []int{1, 4}},
		{keyspace: "ks", shard: "0", ringSize: 12, watchersPerShard: 1, want: []int{5}},
		{keyspace: "commerce", shard: "-80", ringSize: 12, watchersPerShard: 1, want: []int{1}},
	}
	for _, tc := range tests {
		got := slices.Sorted(maps.Keys(watchersFor(tc.keyspace, tc.shard, tc.ringSize, tc.watchersPerShard)))
		assert.Equal(t, tc.want, got, "watchers of %s/%s with ringSize=%d watchersPerShard=%d",
			tc.keyspace, tc.shard, tc.ringSize, tc.watchersPerShard)
	}
}

// TestIsInRingSegment_NoShardOrphaned verifies every shard keeps at least one
// watcher across a range of ring sizes.
func TestIsInRingSegment_NoShardOrphaned(t *testing.T) {
	const watchersPerShard = 3
	for _, ringSize := range []int{1, 4, 5, 10, 25} {
		for i := range 200 {
			ks := fmt.Sprintf("keyspace%d", i)
			assert.NotEmpty(t, watchersFor(ks, "0", ringSize, watchersPerShard),
				"ringSize=%d: shard %s/0 must have at least one watcher", ringSize, ks)
		}
	}
}

// TestIsInRingSegment_ResizePreservesCoverage is the core property: for rings
// of at least watchersPerShard instances, a resize of m instances keeps at
// least max(0, watchersPerShard-m) of a shard's watchers. For m=1 that is
// watchersPerShard-1. This is what rendezvous hashing buys over modulo, where
// nearly every shard would remap at once. It also documents the limit: once
// m >= watchersPerShard the old and new watcher sets can be disjoint.
//
// This bounds the overlap of the two watcher sets, not live coverage. Each
// instance restarts to adopt a new ring size, so whether a shard stays watched
// during a rollout also depends on the restart order; see isInRingSegment.
func TestIsInRingSegment_ResizePreservesCoverage(t *testing.T) {
	const (
		watchersPerShard = 3
		maxRingSize      = 40
		numKeyspaces     = 200
	)
	keyspaces := make([]string, numKeyspaces)
	for i := range keyspaces {
		keyspaces[i] = fmt.Sprintf("keyspace%d", i)
	}
	// A shard's watcher set depends only on the ring size, so compute each size's
	// sets once instead of once per (before, after) pair.
	watchers := make([][]map[int]bool, maxRingSize)
	for ringSize := watchersPerShard; ringSize < maxRingSize; ringSize++ {
		watchers[ringSize] = make([]map[int]bool, numKeyspaces)
		for i, ks := range keyspaces {
			watchers[ringSize][i] = watchersFor(ks, "0", ringSize, watchersPerShard)
		}
	}

	for before := watchersPerShard; before < maxRingSize; before++ {
		for after := watchersPerShard; after < maxRingSize; after++ {
			m := after - before
			if m < 0 {
				m = -m
			}
			wantShared := max(0, watchersPerShard-m)
			for i, ks := range keyspaces {
				beforeSet := watchers[before][i]
				afterSet := watchers[after][i]

				shared := 0
				for idx := range beforeSet {
					if afterSet[idx] {
						shared++
					}
				}
				assert.GreaterOrEqual(t, shared, wantShared,
					"resize %d->%d (m=%d) for %s/0 must retain >= %d watchers (before=%v after=%v)",
					before, after, m, ks, wantShared, beforeSet, afterSet)
			}
		}
	}
}

// TestIsInRingSegment_ReasonableDistribution verifies load is spread across
// instances without any instance carrying far more than its share.
func TestIsInRingSegment_ReasonableDistribution(t *testing.T) {
	const (
		ringSize         = 8
		watchersPerShard = 3
		numKeyspaces     = 1000
	)
	counts := make([]int, ringSize)
	for i := range numKeyspaces {
		ks := fmt.Sprintf("keyspace%d", i)
		for idx := range watchersFor(ks, "0", ringSize, watchersPerShard) {
			counts[idx]++
		}
	}
	// Each instance watches ~watchersPerShard/ringSize of the fleet.
	expected := numKeyspaces * watchersPerShard / ringSize
	for idx, count := range counts {
		assert.InDelta(t, expected, count, float64(expected)*0.3,
			"instance %d watches %d shards; expected ~%d +/-30%%", idx, count, expected)
	}
}

func TestValidateRingConfig(t *testing.T) {
	tests := []struct {
		name             string
		ringSize         int
		ringIndex        int
		watchersPerShard int
		wantErr          string
	}{
		{name: "valid disabled", ringSize: 1, ringIndex: 0, watchersPerShard: 3},
		{name: "valid disabled with the index unset", ringSize: 1, ringIndex: -1, watchersPerShard: 3},
		{name: "valid partitioned", ringSize: 8, ringIndex: 7, watchersPerShard: 3},
		{name: "ring size zero", ringSize: 0, ringIndex: 0, watchersPerShard: 3, wantErr: "--vtorc-ring-size must be >= 1"},
		{name: "index unset with the ring enabled", ringSize: 4, ringIndex: -1, watchersPerShard: 3, wantErr: "--vtorc-ring-index must be set when --vtorc-ring-size is greater than 1"},
		{name: "index negative", ringSize: 4, ringIndex: -2, watchersPerShard: 3, wantErr: "out of range"},
		{name: "index too large", ringSize: 4, ringIndex: 4, watchersPerShard: 3, wantErr: "out of range"},
		{name: "index too large with the ring disabled", ringSize: 1, ringIndex: 1, watchersPerShard: 3, wantErr: "out of range"},
		{name: "watchers zero", ringSize: 4, ringIndex: 0, watchersPerShard: 0, wantErr: "--vtorc-ring-watchers-per-shard must be >= 1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRingConfig(tc.ringSize, tc.ringIndex, tc.watchersPerShard)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestLogRingConfig checks the records logRingConfig emits for each ring
// configuration: none when the ring is disabled, one Info saying the ring has
// no partitioning effect when it is no larger than the watcher count, one Info
// with each instance's share of the fleet when it partitions, and an extra
// Warn about the missing redundancy when a single instance watches each shard.
func TestLogRingConfig(t *testing.T) {
	origSize, origIndex, origWatchers := ringSize, ringIndex, ringWatchersPerShard
	t.Cleanup(func() {
		ringSize, ringIndex, ringWatchersPerShard = origSize, origIndex, origWatchers
	})

	const (
		noPartitioningMsg = "VTOrc ring: no partitioning effect (ring-size <= watchers-per-shard), every instance watches every shard"
		noRedundancyMsg   = "VTOrc ring: --vtorc-ring-watchers-per-shard provides no redundancy; each shard is watched by a single instance, so any restart or failure of that instance leaves its shards unwatched until it is back, and a resize leaves the shards that change owner unwatched until their new watcher is running. Set it to >= 2 for high availability."
		partitionedMsg    = "VTOrc ring: each instance watches ~watchers_per_shard/ring_size of the fleet"
	)

	// wantLog is a record's level, message and attributes. The attributes are
	// the integers JSON decodes as float64.
	type wantLog struct {
		level string
		msg   string
		attrs map[string]any
	}
	tests := []struct {
		name             string
		ringSize         int
		ringIndex        int
		watchersPerShard int
		want             []wantLog
	}{
		{
			name: "disabled", ringSize: 1, ringIndex: 0, watchersPerShard: 3,
		},
		{
			name: "no partitioning effect", ringSize: 3, ringIndex: 0, watchersPerShard: 3,
			want: []wantLog{{"INFO", noPartitioningMsg, map[string]any{"ring_size": 3.0, "ring_index": 0.0, "watchers_per_shard": 3.0}}},
		},
		{
			name: "partitioned", ringSize: 8, ringIndex: 1, watchersPerShard: 3,
			want: []wantLog{{"INFO", partitionedMsg, map[string]any{"ring_size": 8.0, "ring_index": 1.0, "watchers_per_shard": 3.0}}},
		},
		{
			name: "partitioned with a single watcher", ringSize: 8, ringIndex: 0, watchersPerShard: 1,
			want: []wantLog{
				{"WARN", noRedundancyMsg, map[string]any{"watchers_per_shard": 1.0}},
				{"INFO", partitionedMsg, map[string]any{"ring_size": 8.0, "ring_index": 0.0, "watchers_per_shard": 1.0}},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ringSize, ringIndex, ringWatchersPerShard = tc.ringSize, tc.ringIndex, tc.watchersPerShard
			logs := logtest.Capture(t, slog.LevelInfo)

			logRingConfig()

			records := logs.Records(t)
			require.Len(t, records, len(tc.want), "logs:\n%s", logs.String())
			for i, want := range tc.want {
				wantRecord := map[string]any{"level": want.level, "msg": want.msg}
				maps.Copy(wantRecord, want.attrs)
				delete(records[i], "time")
				assert.Equal(t, wantRecord, records[i])
			}
		})
	}
}
