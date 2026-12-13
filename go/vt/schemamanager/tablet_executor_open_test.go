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

package schemamanager

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/logutil"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
)

// makeShardNames generates n contiguous hex shard names covering the full keyspace range.
func makeShardNames(n int) []string {
	if n == 1 {
		return []string{"-"}
	}
	width := 0x10000 / n
	shards := make([]string, n)
	for i := range n {
		start := i * width
		end := (i + 1) * width
		switch i {
		case 0:
			shards[i] = fmt.Sprintf("-%04x", end)
		case n - 1:
			shards[i] = fmt.Sprintf("%04x-", start)
		default:
			shards[i] = fmt.Sprintf("%04x-%04x", start, end)
		}
	}
	return shards
}

// setupKeyspaceShards creates keyspace, shards, primary tablets, and sets PrimaryAlias on each shard.
func setupKeyspaceShards(t *testing.T, ctx context.Context, ts *topo.Server, keyspace string, shardCells map[string]string) map[string]*topodatapb.Tablet {
	t.Helper()
	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{}))
	shardNames := slices.Sorted(maps.Keys(shardCells))

	primaries := make(map[string]*topodatapb.Tablet, len(shardNames))
	for i, shard := range shardNames {
		require.NoError(t, ts.CreateShard(ctx, keyspace, shard))
		cell := shardCells[shard]
		if cell == "" {
			continue
		}
		tablet := &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: cell,
				Uid:  uint32(i + 1),
			},
			Keyspace: keyspace,
			Shard:    shard,
		}
		require.NoError(t, ts.CreateTablet(ctx, tablet))
		_, err := ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
			si.PrimaryAlias = tablet.Alias
			return nil
		})
		require.NoError(t, err)
		primaries[shard] = tablet
	}
	return primaries
}

// TestTabletExecutorOpenBatchGlobalReadCount verifies Open batches global CellInfo reads and orders primaries by shard.
func TestTabletExecutorOpenBatchGlobalReadCount(t *testing.T) {
	ctx := t.Context()
	cells := []string{"zone1", "zone2", "zone3"}
	ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)
	t.Cleanup(ts.Close)

	shards := makeShardNames(16)
	shardCells := make(map[string]string, len(shards))
	for i, shard := range shards {
		shardCells[shard] = cells[i%len(cells)]
	}
	primaries := setupKeyspaceShards(t, ctx, ts, "ks", shardCells)
	factory.GetCallStats().ResetAll()

	executor := NewTabletExecutor("test", ts, newFakeTabletManagerClient(), logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
	require.NoError(t, executor.Open(ctx, "ks"))
	t.Cleanup(executor.Close)

	assert.False(t, executor.isClosed)
	assert.Equal(t, "ks", executor.keyspace)
	require.Len(t, executor.tablets, len(shards))

	expectedOrder := slices.Clone(shards)
	slices.Sort(expectedOrder)
	for i, shard := range expectedOrder {
		assert.Equal(t, shard, executor.tablets[i].Shard)
		assert.Equal(t, topoproto.TabletAliasString(primaries[shard].Alias), topoproto.TabletAliasString(executor.tablets[i].Alias))
	}

	counts := factory.GetCallStats().Counts()
	assert.EqualValues(t, 2, counts["List"], "calls: %v", counts)
	assert.EqualValues(t, len(shards), counts["Get"], "calls: %v", counts)
	assert.EqualValues(t, 0, counts["ListDir"], "calls: %v", counts)
}

// TestTabletExecutorOpenMissingPrimarySortedBeforeTabletReads verifies missing primaries fail in sorted shard order before reading tablets.
func TestTabletExecutorOpenMissingPrimarySortedBeforeTabletReads(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
	t.Cleanup(ts.Close)
	setupKeyspaceShards(t, ctx, ts, "ks", map[string]string{
		"-40":   "zone1",
		"40-80": "",
		"80-c0": "",
		"c0-":   "zone1",
	})
	factory.GetCallStats().ResetAll()

	executor := NewTabletExecutor("test", ts, newFakeTabletManagerClient(), logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
	err := executor.Open(ctx, "ks")
	require.EqualError(t, err, "shard: 40-80 does not have a primary")

	assert.True(t, executor.isClosed)
	assert.Nil(t, executor.tablets)
	assert.Empty(t, executor.keyspace)

	counts := factory.GetCallStats().Counts()
	assert.EqualValues(t, 1, counts["List"], "calls: %v", counts)
	assert.EqualValues(t, 0, counts["Get"], "calls: %v", counts)
}

// TestTabletExecutorOpenErrors verifies Open error wrapping and leaves executor state unchanged on failure.
func TestTabletExecutorOpenErrors(t *testing.T) {
	t.Run("missing keyspace wraps FindAllShardsInKeyspace error without mutating executor", func(t *testing.T) {
		ctx := t.Context()
		ts := memorytopo.NewServer(ctx, "zone1")
		t.Cleanup(ts.Close)

		executor := NewTabletExecutor("test", ts, newFakeTabletManagerClient(), logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
		err := executor.Open(ctx, "missing_ks")
		require.ErrorContains(t, err, "unable to get shards for keyspace: missing_ks")
		require.Error(t, errors.Unwrap(err))
		assert.True(t, executor.isClosed)
		assert.Nil(t, executor.tablets)
		assert.Empty(t, executor.keyspace)
	})

	t.Run("tablet read failure wraps alias and topo NoNode without mutating executor", func(t *testing.T) {
		ctx := t.Context()
		ts := memorytopo.NewServer(ctx, "zone1")
		t.Cleanup(ts.Close)
		primaries := setupKeyspaceShards(t, ctx, ts, "ks", map[string]string{
			"-40":   "zone1",
			"40-80": "zone1",
			"80-c0": "zone1",
			"c0-":   "zone1",
		})
		missingAlias := primaries["80-c0"].Alias
		require.NoError(t, ts.DeleteTablet(ctx, missingAlias))

		executor := NewTabletExecutor("test", ts, newFakeTabletManagerClient(), logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
		err := executor.Open(ctx, "ks")
		aliasStr := topoproto.TabletAliasString(missingAlias)
		require.ErrorContains(t, err, fmt.Sprintf("unable to get primary tablet info, keyspace: ks, error: tablet %s:", aliasStr))
		assert.True(t, topo.IsErrType(err, topo.NoNode))
		assert.True(t, executor.isClosed)
		assert.Nil(t, executor.tablets)
		assert.Empty(t, executor.keyspace)
	})

	t.Run("empty keyspace fails cleanly without mutating executor", func(t *testing.T) {
		ctx := t.Context()
		ts := memorytopo.NewServer(ctx, "zone1")
		t.Cleanup(ts.Close)
		require.NoError(t, ts.CreateKeyspace(ctx, "empty_ks", &topodatapb.Keyspace{}))

		executor := NewTabletExecutor("test", ts, newFakeTabletManagerClient(), logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
		err := executor.Open(ctx, "empty_ks")
		require.EqualError(t, err, "keyspace: empty_ks does not contain any primary tablets")
		assert.True(t, executor.isClosed)
		assert.Nil(t, executor.tablets)
		assert.Empty(t, executor.keyspace)
	})
}
