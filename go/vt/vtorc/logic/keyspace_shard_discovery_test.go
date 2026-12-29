/*
Copyright 2022 The Vitess Authors.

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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/reparenttestutil"
	vtorcconfig "vitess.io/vitess/go/vt/vtorc/config"
	"vitess.io/vitess/go/vt/vtorc/db"
	"vitess.io/vitess/go/vt/vtorc/inst"
)

var (
	keyspaceDurabilityNone = &topodatapb.Keyspace{
		KeyspaceType:     topodatapb.KeyspaceType_NORMAL,
		DurabilityPolicy: policy.DurabilityNone,
		VtorcState:       vtorcconfig.DefaultKeyspaceTopoConfig,
	}
	keyspaceDurabilitySemiSync = &topodatapb.Keyspace{
		KeyspaceType:     topodatapb.KeyspaceType_NORMAL,
		DurabilityPolicy: policy.DurabilitySemiSync,
		VtorcState:       vtorcconfig.DefaultKeyspaceTopoConfig,
	}
	keyspaceDurabilityTest = &topodatapb.Keyspace{
		KeyspaceType:     topodatapb.KeyspaceType_NORMAL,
		DurabilityPolicy: policy.DurabilityTest,
		VtorcState:       vtorcconfig.DefaultKeyspaceTopoConfig,
	}
	keyspaceSnapshot = &topodatapb.Keyspace{
		KeyspaceType: topodatapb.KeyspaceType_SNAPSHOT,
		VtorcState:   vtorcconfig.DefaultKeyspaceTopoConfig,
	}
)

func TestRefreshAllKeyspaces(t *testing.T) {
	// Store the old flags and restore on test completion
	oldTs := ts
	oldClustersToWatch := clustersToWatch
	defer func() {
		ts = oldTs
		clustersToWatch = oldClustersToWatch
	}()

	db.ClearVTOrcDatabase()
	defer func() {
		db.ClearVTOrcDatabase()
	}()

	ctx := t.Context()
	ts = memorytopo.NewServer(ctx, "zone1")
	keyspaceNames := []string{"ks1", "ks2", "ks3", "ks4"}
	keyspaces := []*topodatapb.Keyspace{keyspaceDurabilityNone, keyspaceDurabilitySemiSync, keyspaceSnapshot, keyspaceDurabilityTest}

	// Create 4 keyspaces
	for i, keyspace := range keyspaces {
		err := ts.CreateKeyspace(ctx, keyspaceNames[i], keyspace)
		require.NoError(t, err)
		for idx, shardName := range []string{"-80", "80-"} {
			err = ts.CreateShard(ctx, keyspaceNames[i], shardName)
			require.NoError(t, err)
			_, err = ts.UpdateShardFields(ctx, keyspaceNames[i], shardName, func(si *topo.ShardInfo) error {
				si.PrimaryAlias = &topodatapb.TabletAlias{
					Cell: fmt.Sprintf("zone_%v", keyspaceNames[i]),
					Uid:  uint32(100 + idx),
				}
				return nil
			})
			require.NoError(t, err)
		}
	}

	// Set clusters to watch to only watch ks1 and ks3
	onlyKs1and3 := []string{"ks1/-80", "ks3/-80", "ks3/80-"}
	clustersToWatch = onlyKs1and3
	err := initializeShardsToWatch()
	require.NoError(t, err)
	require.NoError(t, RefreshAllKeyspacesAndShards(t.Context()))

	// Verify that we only have ks1 and ks3 in vtorc's db.
	verifyKeyspaceInfo(t, "ks1", keyspaceDurabilityNone, "")
	verifyPrimaryAlias(t, "ks1", "-80", &topodatapb.TabletAlias{Cell: "zone_ks1", Uid: 100}, "")
	verifyKeyspaceInfo(t, "ks2", nil, "keyspace not found")
	verifyPrimaryAlias(t, "ks2", "80-", nil, "shard not found")
	verifyKeyspaceInfo(t, "ks3", keyspaceSnapshot, "")
	verifyPrimaryAlias(t, "ks3", "80-", &topodatapb.TabletAlias{Cell: "zone_ks3", Uid: 101}, "")
	verifyKeyspaceInfo(t, "ks4", nil, "keyspace not found")

	// Set clusters to watch to watch all keyspaces
	clustersToWatch = nil
	err = initializeShardsToWatch()
	require.NoError(t, err)
	// Change the durability policy of ks1
	reparenttestutil.SetKeyspaceDurability(ctx, t, ts, "ks1", policy.DurabilitySemiSync)
	require.NoError(t, RefreshAllKeyspacesAndShards(t.Context()))

	// Verify that all the keyspaces are correctly reloaded
	verifyKeyspaceInfo(t, "ks1", keyspaceDurabilitySemiSync, "")
	verifyPrimaryAlias(t, "ks1", "-80", &topodatapb.TabletAlias{Cell: "zone_ks1", Uid: 100}, "")
	verifyKeyspaceInfo(t, "ks2", keyspaceDurabilitySemiSync, "")
	verifyPrimaryAlias(t, "ks2", "80-", &topodatapb.TabletAlias{Cell: "zone_ks2", Uid: 101}, "")
	verifyKeyspaceInfo(t, "ks3", keyspaceSnapshot, "")
	verifyPrimaryAlias(t, "ks3", "80-", &topodatapb.TabletAlias{Cell: "zone_ks3", Uid: 101}, "")
	verifyKeyspaceInfo(t, "ks4", keyspaceDurabilityTest, "")
	verifyPrimaryAlias(t, "ks4", "80-", &topodatapb.TabletAlias{Cell: "zone_ks4", Uid: 101}, "")
}

func TestRefreshKeyspace(t *testing.T) {
	// Store the old flags and restore on test completion
	oldTs := ts
	defer func() {
		ts = oldTs
	}()

	defer func() {
		db.ClearVTOrcDatabase()
	}()

	tests := []struct {
		name           string
		keyspaceName   string
		keyspace       *topodatapb.Keyspace
		keyspaceWanted *topodatapb.Keyspace
		err            string
	}{
		{
			name:         "Success with keyspaceType and durability",
			keyspaceName: "ks1",
			keyspace: &topodatapb.Keyspace{
				KeyspaceType:     topodatapb.KeyspaceType_NORMAL,
				DurabilityPolicy: policy.DurabilitySemiSync,
			},
			keyspaceWanted: &topodatapb.Keyspace{
				KeyspaceType:     topodatapb.KeyspaceType_NORMAL,
				DurabilityPolicy: policy.DurabilitySemiSync,
				VtorcState:       vtorcconfig.DefaultKeyspaceTopoConfig,
			},
			err: "",
		}, {
			name:         "Success with keyspaceType and no durability",
			keyspaceName: "ks2",
			keyspace: &topodatapb.Keyspace{
				KeyspaceType: topodatapb.KeyspaceType_NORMAL,
			},
			keyspaceWanted: &topodatapb.Keyspace{
				KeyspaceType: topodatapb.KeyspaceType_NORMAL,
				VtorcState:   vtorcconfig.DefaultKeyspaceTopoConfig,
			},
			err: "",
		}, {
			name:         "Success with snapshot keyspaceType",
			keyspaceName: "ks3",
			keyspace: &topodatapb.Keyspace{
				KeyspaceType: topodatapb.KeyspaceType_SNAPSHOT,
			},
			keyspaceWanted: &topodatapb.Keyspace{
				KeyspaceType: topodatapb.KeyspaceType_SNAPSHOT,
				VtorcState:   vtorcconfig.DefaultKeyspaceTopoConfig,
			},
			err: "",
		}, {
			name:         "Success with fields that are not stored",
			keyspaceName: "ks4",
			keyspace: &topodatapb.Keyspace{
				KeyspaceType:     topodatapb.KeyspaceType_NORMAL,
				DurabilityPolicy: policy.DurabilityNone,
				BaseKeyspace:     "baseKeyspace",
			},
			keyspaceWanted: &topodatapb.Keyspace{
				KeyspaceType:     topodatapb.KeyspaceType_NORMAL,
				DurabilityPolicy: policy.DurabilityNone,
				VtorcState:       vtorcconfig.DefaultKeyspaceTopoConfig,
			},
			err: "",
		}, {
			name:           "No keyspace found",
			keyspaceName:   "ks5",
			keyspace:       nil,
			keyspaceWanted: nil,
			err:            "node doesn't exist: keyspaces/ks5/Keyspace",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.keyspaceWanted == nil {
				tt.keyspaceWanted = tt.keyspace
			}

			ctx := t.Context()

			ts = memorytopo.NewServer(ctx, "zone1")
			if tt.keyspace != nil {
				err := ts.CreateKeyspace(t.Context(), tt.keyspaceName, tt.keyspace)
				require.NoError(t, err)
			}

			err := refreshKeyspace(tt.keyspaceName)
			if tt.err != "" {
				require.EqualError(t, err, tt.err)
			} else {
				require.NoError(t, err)
				verifyKeyspaceInfo(t, tt.keyspaceName, tt.keyspaceWanted, "")
			}
		})
	}
}

// verifyKeyspaceInfo verifies that the keyspace information read from the vtorc database
// is the same as the one provided or reading it gives the same error as expected
func verifyKeyspaceInfo(t *testing.T, keyspaceName string, keyspace *topodatapb.Keyspace, errString string) {
	t.Helper()
	ksInfo, err := inst.ReadKeyspace(keyspaceName)
	if errString != "" {
		assert.EqualError(t, err, errString)
	} else {
		require.NoError(t, err)
		assert.Equal(t, keyspaceName, ksInfo.KeyspaceName())
		assert.True(t, topotools.KeyspaceEquality(keyspace, ksInfo.Keyspace))
	}
}

func TestRefreshShard(t *testing.T) {
	// Store the old flags and restore on test completion
	oldTs := ts
	defer func() {
		ts = oldTs
	}()

	defer func() {
		db.ClearVTOrcDatabase()
	}()

	tests := []struct {
		name               string
		keyspaceName       string
		shardName          string
		shard              *topodatapb.Shard
		primaryAliasWanted *topodatapb.TabletAlias
		err                string
	}{
		{
			name:         "Success with primaryAlias",
			keyspaceName: "ks1",
			shardName:    "0",
			shard: &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  302,
				},
			},
			primaryAliasWanted: &topodatapb.TabletAlias{Cell: "zone1", Uid: 302},
			err:                "",
		}, {
			name:               "Success with empty primaryAlias",
			keyspaceName:       "ks1",
			shardName:          "-80",
			shard:              &topodatapb.Shard{},
			primaryAliasWanted: nil,
			err:                "",
		}, {
			name:         "No shard found",
			keyspaceName: "ks2",
			shardName:    "-",
			err:          "node doesn't exist: keyspaces/ks2/shards/-/Shard",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			ts = memorytopo.NewServer(ctx, "zone1")
			if tt.shard != nil {
				_, err := ts.GetOrCreateShard(t.Context(), tt.keyspaceName, tt.shardName)
				require.NoError(t, err)
				_, err = ts.UpdateShardFields(t.Context(), tt.keyspaceName, tt.shardName, func(info *topo.ShardInfo) error {
					info.PrimaryAlias = tt.shard.PrimaryAlias
					return nil
				})
				require.NoError(t, err)
			}

			err := refreshShard(tt.keyspaceName, tt.shardName)
			if tt.err != "" {
				require.EqualError(t, err, tt.err)
			} else {
				require.NoError(t, err)
				verifyPrimaryAlias(t, tt.keyspaceName, tt.shardName, tt.primaryAliasWanted, "")
			}
		})
	}
}

// verifyPrimaryAlias verifies the correct primary alias is stored in the database for the given keyspace shard.
func verifyPrimaryAlias(t *testing.T, keyspaceName, shardName string, primaryAliasWanted *topodatapb.TabletAlias, errString string) {
	primaryAlias, _, err := inst.ReadShardPrimaryInformation(keyspaceName, shardName)
	if errString != "" {
		require.ErrorContains(t, err, errString)
		return
	}
	require.NoError(t, err)
	require.Equal(t, primaryAliasWanted, primaryAlias)
}

func TestRefreshAllShards(t *testing.T) {
	// Store the old flags and restore on test completion
	oldClustersToWatch := clustersToWatch
	oldTs := ts
	defer func() {
		clustersToWatch = oldClustersToWatch
		ts = oldTs
		db.ClearVTOrcDatabase()
	}()

	ctx := t.Context()
	ts = memorytopo.NewServer(ctx, "zone1")
	require.NoError(t, initializeShardsToWatch())
	require.NoError(t, ts.CreateKeyspace(ctx, "ks1", keyspaceDurabilityNone))
	shards := []string{"-40", "40-80", "80-c0", "c0-"}
	for _, shard := range shards {
		require.NoError(t, ts.CreateShard(ctx, "ks1", shard))
	}

	// test shard refresh
	require.NoError(t, refreshAllShards(ctx, "ks1"))
	shardNames, err := inst.ReadShardNames("ks1")
	require.NoError(t, err)
	require.Equal(t, []string{"-40", "40-80", "80-c0", "c0-"}, shardNames)

	// test topo shard delete propagates
	require.NoError(t, ts.DeleteShard(ctx, "ks1", "c0-"))
	require.NoError(t, refreshAllShards(ctx, "ks1"))
	shardNames, err = inst.ReadShardNames("ks1")
	require.NoError(t, err)
	require.Equal(t, []string{"-40", "40-80", "80-c0"}, shardNames)

	// test clustersToWatch filters what shards are saved
	clustersToWatch = []string{"ks1/-80"}
	require.NoError(t, initializeShardsToWatch())
	require.NoError(t, refreshAllShards(ctx, "ks1"))
	shardNames, err = inst.ReadShardNames("ks1")
	require.NoError(t, err)
	require.Equal(t, []string{"-40", "40-80"}, shardNames)
}

// TestRefreshAllShards_Ring tests that the consistent hash ring gates which
// shards are saved, that shards an instance does not watch are dropped from its
// database, and that the ring composes with `--clusters-to-watch` as an
// intersection.
//
// With a ring of 2 and one watcher per shard, ring index 1 is the only watcher
// of ks1's -40 and 40-80 shards and ring index 0 is the only watcher of its
// 80-c0 and c0- shards.
//
// With a ring of 3 and two watchers per shard, ring index 2 ranks second for
// ks1's -40 and c0- shards and last for its 40-80 and 80-c0 shards, so it is a
// watcher of -40 and c0- only. That ring distinguishes a second-ranked watcher
// from a non-watcher, which a ring with one watcher per shard cannot.
//
// These owners and ranks were computed with an independent xxhash64
// implementation.
func TestRefreshAllShards_Ring(t *testing.T) {
	oldClustersToWatch := clustersToWatch
	oldTs := ts
	t.Cleanup(func() {
		clustersToWatch = oldClustersToWatch
		ts = oldTs
		shardsToWatch = nil
		db.ClearVTOrcDatabase()
	})

	ctx := t.Context()
	ts = memorytopo.NewServer(ctx, "zone1")
	require.NoError(t, ts.CreateKeyspace(ctx, "ks1", keyspaceDurabilityNone))
	for _, shard := range []string{"-40", "40-80", "80-c0", "c0-"} {
		require.NoError(t, ts.CreateShard(ctx, "ks1", shard))
	}

	testCases := []struct {
		name             string
		ringSize         int
		ringIndex        int
		watchersPerShard int
		clusters         []string
		expectedSaved    []string
	}{
		{name: "ring disabled saves every shard", ringSize: 1, ringIndex: 0, watchersPerShard: 1, expectedSaved: []string{"-40", "40-80", "80-c0", "c0-"}},
		{name: "ring index 0 saves the shards it watches", ringSize: 2, ringIndex: 0, watchersPerShard: 1, expectedSaved: []string{"80-c0", "c0-"}},
		{name: "ring index 1 saves the shards it watches", ringSize: 2, ringIndex: 1, watchersPerShard: 1, expectedSaved: []string{"-40", "40-80"}},
		{name: "two watchers per shard saves where it ranks second and skips where it ranks last", ringSize: 3, ringIndex: 2, watchersPerShard: 2, expectedSaved: []string{"-40", "c0-"}},
		{name: "ring and clusters intersect", ringSize: 2, ringIndex: 0, watchersPerShard: 1, clusters: []string{"ks1/-80", "ks1/c0-"}, expectedSaved: []string{"c0-"}},
	}

	// The cases run in order against one database: every refresh deletes the
	// shards it does not save, so each case also checks that shards saved by
	// the previous configuration are dropped.
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			setRingConfig(t, tc.ringSize, tc.ringIndex, tc.watchersPerShard)
			clustersToWatch = tc.clusters
			require.NoError(t, initializeShardsToWatch())
			require.NoError(t, refreshAllShards(ctx, "ks1"))
			shardNames, err := inst.ReadShardNames("ks1")
			require.NoError(t, err)
			require.Equal(t, tc.expectedSaved, shardNames)
		})
	}
}
