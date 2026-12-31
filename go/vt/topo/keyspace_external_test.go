/*
Copyright 2023 The Vitess Authors.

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

package topo_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

func TestServerFindAllShardsInKeyspace(t *testing.T) {
	const defaultKeyspace = "keyspace"
	tests := []struct {
		name     string
		shards   int
		keyspace string // If you want to override the default
		opt      *topo.FindAllShardsInKeyspaceOptions
	}{
		{
			name:   "negative concurrency",
			shards: 1,
			// Ensure this doesn't panic.
			opt: &topo.FindAllShardsInKeyspaceOptions{Concurrency: -1},
		},
		{
			name:   "unsharded",
			shards: 1,
			// Make sure the defaults apply as expected.
			opt: nil,
		},
		{
			name:   "sharded",
			shards: 32,
			opt:    &topo.FindAllShardsInKeyspaceOptions{Concurrency: 8},
		},
		{
			name:     "SQL escaped keyspace",
			shards:   32,
			keyspace: "`my-keyspace`",
			opt:      &topo.FindAllShardsInKeyspaceOptions{Concurrency: 8},
		},
	}

	for _, tt := range tests {
		keyspace := defaultKeyspace
		if tt.keyspace != "" {
			// Most calls such as CreateKeyspace will not accept invalid characters
			// in the value so we'll only use the original test case value in
			// FindAllShardsInKeyspace. This allows us to test and confirm that
			// FindAllShardsInKeyspace can handle SQL escaped or backtick'd names.
			keyspace, _ = sqlescape.UnescapeID(tt.keyspace)
		} else {
			tt.keyspace = defaultKeyspace
		}
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			ts := memorytopo.NewServer(ctx)
			defer ts.Close()

			// Create an ephemeral keyspace and generate shard records within
			// the keyspace to fetch later.
			require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{}))

			shards, err := key.GenerateShardRanges(tt.shards, 0)
			require.NoError(t, err)

			for _, s := range shards {
				require.NoError(t, ts.CreateShard(ctx, keyspace, s))
			}

			// Verify that we return a complete list of shards and that each
			// key range is present in the output.
			out, err := ts.FindAllShardsInKeyspace(ctx, tt.keyspace, tt.opt)
			require.NoError(t, err)
			require.Len(t, out, tt.shards)

			for _, s := range shards {
				assert.Containsf(t, out, s, "shard %q was not found", s)
			}
		})
	}
}

// TestKeyspaceWithoutShardsTopoError checks that an error from looking up a
// keyspace that has no shards is returned, and not reported as NoNode.
func TestKeyspaceWithoutShardsTopoError(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx)
	defer ts.Close()

	require.NoError(t, ts.CreateKeyspace(ctx, "ks", &topodatapb.Keyspace{}))
	factory.AddOperationError(memorytopo.Get, "keyspaces/ks/Keyspace", topo.NewError(topo.Timeout, "ks"))

	_, err := ts.FindAllShardsInKeyspace(ctx, "ks", nil)
	assert.True(t, topo.IsErrType(vterrors.RootCause(err), topo.Timeout), "FindAllShardsInKeyspace: %v", err)
	_, err = ts.GetShardNames(ctx, "ks")
	assert.True(t, topo.IsErrType(vterrors.RootCause(err), topo.Timeout), "GetShardNames: %v", err)
}

// TestServerFindAllShardsInKeyspaceNamedShards verifies that
// FindAllShardsInKeyspace returns the named shards that exist, and that a shard
// that is not named cannot make it fail.
func TestServerFindAllShardsInKeyspaceNamedShards(t *testing.T) {
	testCases := []struct {
		name string

		// noList is whether the topo cannot list records.
		noList bool
	}{
		{name: "list"},
		{name: "shard by shard", noList: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ts, factory := memorytopo.NewServerAndFactory(t.Context())
			t.Cleanup(ts.Close)
			if tc.noList {
				factory.AddOperationError(memorytopo.List, ".*", topo.NewError(topo.NoImplementation, "List"))
			}
			require.NoError(t, ts.CreateKeyspace(t.Context(), "ks", &topodatapb.Keyspace{}))
			for _, shard := range []string{"-40", "40-80", "80-"} {
				require.NoError(t, ts.CreateShard(t.Context(), "ks", shard))
			}
			conn, err := ts.ConnForCell(t.Context(), topo.GlobalCell)
			require.NoError(t, err)
			_, err = conn.Update(t.Context(), "keyspaces/ks/shards/40-80/Shard", []byte("corrupt"), nil)
			require.NoError(t, err)

			_, err = ts.FindAllShardsInKeyspace(t.Context(), "ks", nil)
			require.Error(t, err)

			shards, err := ts.FindAllShardsInKeyspace(t.Context(), "ks", &topo.FindAllShardsInKeyspaceOptions{
				Shards: []string{"80-", "-40", "-20"},
			})
			require.NoError(t, err)
			assert.ElementsMatch(t, []string{"-40", "80-"}, slices.Collect(maps.Keys(shards)))
		})
	}
}

func TestServerGetServingShards(t *testing.T) {
	keyspace := "ks1"
	errNoListImpl := topo.NewError(topo.NoImplementation, "don't be doing no listing round here")

	// This is needed because memorytopo doesn't implement locks using
	// keys in the topo. So we simulate the behavior of other topo server
	// implementations and how they implement TopoServer.LockShard().
	createSimulatedShardLock := func(ctx context.Context, ts *topo.Server, keyspace, shard string) error {
		conn, err := ts.ConnForCell(ctx, topo.GlobalCell)
		if err != nil {
			return err
		}
		lockKey := fmt.Sprintf("keyspaces/%s/shards/%s/locks/1234", keyspace, shard)
		_, err = conn.Create(ctx, lockKey, []byte("lock"))
		return err
	}

	tests := []struct {
		shards   int    // Number of shards to create
		err      string // Error message we expect, if any
		fallback bool   // Should we fallback to the shard by shard method
	}{
		{
			shards: 0,
			err:    keyspace + " has no serving shards",
		},
		{
			shards: 2,
		},
		{
			shards: 128,
		},
		{
			shards:   512,
			fallback: true,
		},
		{
			shards: 1024,
		},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d shards with fallback = %t", tt.shards, tt.fallback), func(t *testing.T) {
			ctx := t.Context()
			ts, factory := memorytopo.NewServerAndFactory(ctx)
			defer ts.Close()
			stats := factory.GetCallStats()
			require.NotNil(t, stats)

			if tt.fallback {
				factory.AddOperationError(memorytopo.List, ".*", errNoListImpl)
			}

			err := ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{})
			require.NoError(t, err)
			var shardNames []string
			if tt.shards > 0 {
				shardNames, err = key.GenerateShardRanges(tt.shards, 0)
				require.NoError(t, err)
				require.Len(t, shardNames, tt.shards)
				for _, shardName := range shardNames {
					err = ts.CreateShard(ctx, keyspace, shardName)
					require.NoError(t, err)
				}
				// A shard lock typically becomes a key in the topo like this:
				// /vitess/global/keyspaces/<keyspace>/shards/<shardname>/locks/XXXX
				// We want to confirm that this key is ignored when building
				// the results.
				err = createSimulatedShardLock(ctx, ts, keyspace, shardNames[0])
				require.NoError(t, err)
			}

			// Verify that we return a complete list of shards and that each
			// key range is present in the output.
			stats.ResetAll() // We only want the stats for GetServingShards
			shardInfos, err := ts.GetServingShards(ctx, keyspace)
			if tt.err != "" {
				require.EqualError(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			require.Len(t, shardInfos, tt.shards)
			for _, shardName := range shardNames {
				f := func(si *topo.ShardInfo) bool {
					return key.KeyRangeString(si.KeyRange) == shardName
				}
				require.True(t, slices.ContainsFunc(shardInfos, f), "shard %q was not found in the results",
					shardName)
			}

			// Now we check the stats based on the number of shards and whether or not
			// we should have had a List error and fell back to the shard by shard method.
			callcounts := stats.Counts()
			require.NotNil(t, callcounts)
			require.Equal(t, int64(1), callcounts["List"]) // We should always try
			switch {
			case tt.fallback: // We get the shards one by one from the list
				require.Equal(t, int64(1), callcounts["ListDir"])     // GetShardNames
				require.Equal(t, int64(tt.shards), callcounts["Get"]) // GetShard
			case tt.shards < 1: // We use a Get to check that the keyspace exists
				require.Equal(t, int64(0), callcounts["ListDir"])
				require.Equal(t, int64(1), callcounts["Get"])
			default: // We should not make any ListDir or Get calls
				require.Equal(t, int64(0), callcounts["ListDir"])
				require.Equal(t, int64(0), callcounts["Get"])
			}
		})
	}
}
