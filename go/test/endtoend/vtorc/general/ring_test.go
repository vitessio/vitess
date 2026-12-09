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

package general

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/vtorc/utils"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"
	"vitess.io/vitess/go/vt/vtorc/logic"
)

// startRingVTOrc starts a single VTOrc with the given extra args (including its
// own --vtorc-ring-index) and registers it with the cluster so the shared
// teardown stops it.
func startRingVTOrc(t *testing.T, config cluster.VTOrcConfiguration, cell string, extraArgs []string) *cluster.VTOrcProcess {
	t.Helper()
	p := clusterInfo.ClusterInstance.NewVTOrcProcess(config, cell)
	p.ExtraArgs = extraArgs
	require.NoError(t, p.Setup())
	clusterInfo.ClusterInstance.VTOrcProcesses = append(clusterInfo.ClusterInstance.VTOrcProcesses, p)
	return p
}

// ringWatchedShards returns the keyspace/shards the given VTOrc watches, as
// published by its TabletsWatchedByShard var. The second return value is false
// if the var cannot be read, for example because the VTOrc is not running, so
// that an unreachable VTOrc is not mistaken for one that watches nothing.
func ringWatchedShards(vtorc *cluster.VTOrcProcess) (map[string]any, bool) {
	watched, ok := vtorc.GetVars()["TabletsWatchedByShard"].(map[string]any)
	return watched, ok
}

// requireWatchesNoShards fails the test unless the given VTOrc is reachable and
// watches no shards.
func requireWatchesNoShards(t *testing.T, vtorc *cluster.VTOrcProcess, msg string) {
	t.Helper()
	watched, ok := ringWatchedShards(vtorc)
	require.True(t, ok, "%s: VTOrc must be reachable and publish TabletsWatchedByShard", msg)
	require.Empty(t, watched, msg)
}

// ringRecoveryCount returns how many times the given VTOrc has attempted the
// given recovery for the shard, whether or not it succeeded. It fails the test
// if the RecoveriesCount var cannot be read, so that an unreachable VTOrc is not
// mistaken for one that attempted no recoveries.
func ringRecoveryCount(t *testing.T, vtorc *cluster.VTOrcProcess, recoveryName, keyspace, shard string) int {
	t.Helper()
	recoveries, ok := vtorc.GetVars()["RecoveriesCount"].(map[string]any)
	require.True(t, ok, "VTOrc must be reachable and publish RecoveriesCount")
	return utils.GetIntFromValue(recoveries[fmt.Sprintf("%s.%s.%s", recoveryName, keyspace, shard)])
}

// startRingVTOrcs starts one VTOrc per ring index of a ring of the given size
// and returns them in index order, once each is healthy and publishes the ring
// configuration it was started with.
func startRingVTOrcs(t *testing.T, config cluster.VTOrcConfiguration, size, watchersPerShard int) []*cluster.VTOrcProcess {
	t.Helper()
	vtorcs := make([]*cluster.VTOrcProcess, 0, size)
	for index := range size {
		// Small reparent timeouts keep the dead-primary recovery quick.
		vtorcs = append(vtorcs, startRingVTOrc(t, config, cluster.DefaultCell, []string{
			fmt.Sprintf("--vtorc-ring-size=%d", size),
			fmt.Sprintf("--vtorc-ring-index=%d", index),
			fmt.Sprintf("--vtorc-ring-watchers-per-shard=%d", watchersPerShard),
			"--remote-operation-timeout=10s",
			"--wait-replicas-timeout=5s",
		}))
	}

	for index, vtorc := range vtorcs {
		status, _ := utils.MakeAPICallRetry(t, vtorc, "/debug/health", func(code int, _ string) bool {
			return code != 200
		})
		require.Equal(t, 200, status)
		utils.CheckVarExists(t, vtorc, "VtorcRingSize")
		utils.CheckVarExists(t, vtorc, "VtorcRingIndex")
		utils.CheckVarExists(t, vtorc, "VtorcRingWatchersPerShard")
		require.Equal(t, size, utils.GetIntFromValue(vtorc.GetVars()["VtorcRingSize"]))
		require.Equal(t, index, utils.GetIntFromValue(vtorc.GetVars()["VtorcRingIndex"]))
		require.Equal(t, watchersPerShard, utils.GetIntFromValue(vtorc.GetVars()["VtorcRingWatchersPerShard"]))
	}
	return vtorcs
}

// setupRingTablets sets up the tablets but no VTOrcs (count 0); the ring tests
// start their own with distinct ring indices, which the shared setup cannot do.
// DurabilityNone so that killing the primary and leaving one replica + one
// rdonly still promotes cleanly. Under semi_sync the lone surviving rdonly
// would not ack the new primary, and these tests are about ring ownership of
// recovery, not durability semantics.
func setupRingTablets(t *testing.T, config cluster.VTOrcConfiguration) {
	t.Helper()
	utils.SetupVttabletsAndVTOrcs(t, clusterInfo, 2, 1, nil, config,
		map[string]int{cluster.DefaultCell: 0}, policy.DurabilityNone)
}

// waitForShardWatchers waits until exactly wantWatchers of the given VTOrcs
// watch the tablets of the shard, and the others watch none. It returns the
// watchers and the non-watchers.
func waitForShardWatchers(t *testing.T, vtorcs []*cluster.VTOrcProcess, shardKey string, wantWatchers int) (watchers, nonWatchers []*cluster.VTOrcProcess) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var watching, notWatching []*cluster.VTOrcProcess
		for _, vtorc := range vtorcs {
			watched, ok := ringWatchedShards(vtorc)
			if !assert.True(c, ok, "every instance must publish TabletsWatchedByShard") {
				return
			}
			if utils.GetIntFromValue(watched[shardKey]) > 0 {
				watching = append(watching, vtorc)
			} else {
				notWatching = append(notWatching, vtorc)
			}
		}
		if !assert.Len(c, watching, wantWatchers, "exactly %d instances must watch the shard's tablets", wantWatchers) {
			return
		}
		watchers, nonWatchers = watching, notWatching
	}, 30*time.Second, time.Second, "ring did not converge to %d watchers for the shard", wantWatchers)
	for _, nonWatcher := range nonWatchers {
		requireWatchesNoShards(t, nonWatcher, "non-watcher must watch no shards")
	}
	return watchers, nonWatchers
}

// killPrimary stops the primary's vttablet and MySQL. The tablet is removed
// from the package's shared tablet pool when the test ends, since later tests
// cannot reuse a tablet whose MySQL has stopped.
func killPrimary(t *testing.T, primary *cluster.Vttablet) {
	t.Helper()
	require.NoError(t, primary.VttabletProcess.TearDown())
	require.NoError(t, primary.MysqlctlProcess.Stop())
	t.Cleanup(func() { utils.PermanentlyRemoveVttablet(clusterInfo, primary) })
}

// requireNoShardActivity requires that the given VTOrc, which is not a watcher
// of the shard, still watches no shards and has attempted neither the initial
// election nor the dead primary recovery for it.
func requireNoShardActivity(t *testing.T, vtorc *cluster.VTOrcProcess, keyspace, shard string) {
	t.Helper()
	requireWatchesNoShards(t, vtorc, "non-watcher must still watch no shards")
	for _, recoveryName := range []string{logic.ElectNewPrimaryRecoveryName, logic.RecoverDeadPrimaryRecoveryName} {
		require.Zero(t, ringRecoveryCount(t, vtorc, recoveryName, keyspace, shard),
			"non-watcher must not attempt %s for a shard it does not watch", recoveryName)
	}
}

// TestConsistentHashRing brings up two VTOrcs that together form a ring of size
// 2 with a single watcher per shard, so exactly one of them owns the test shard
// under rendezvous hashing. It verifies that:
//   - the owner watches the shard's tablets and the non-owner watches none,
//   - only the owner elects the initial primary,
//   - when the primary is killed, only the owner recovers it and promotes a
//     replica, while the non-owner keeps watching nothing and attempts no
//     recovery.
//
// This exercises the partitioning itself: with the ring gating removed the
// non-owner would watch the shard and the coverage assertions would fail.
func TestConsistentHashRing(t *testing.T) {
	defer utils.PrintVTOrcLogsOnFailure(t, clusterInfo.ClusterInstance)

	config := cluster.VTOrcConfiguration{PreventCrossCellFailover: true}
	setupRingTablets(t, config)
	vtorcs := startRingVTOrcs(t, config, 2, 1)

	keyspace := &clusterInfo.ClusterInstance.Keyspaces[0]
	shard0 := &keyspace.Shards[0]
	shardKey := fmt.Sprintf("%s.%s", keyspace.Name, shard0.Name)

	// Exactly one instance should own (watch) the shard. Identify which.
	owners, nonOwners := waitForShardWatchers(t, vtorcs, shardKey, 1)
	owner, nonOwner := owners[0], nonOwners[0]

	// Only the owner elects the initial primary.
	curPrimary := utils.ShardPrimaryTablet(t, clusterInfo, keyspace, shard0)
	require.NotNil(t, curPrimary, "should have elected a primary")
	utils.WaitForSuccessfulRecoveryCount(t, owner, logic.ElectNewPrimaryRecoveryName, keyspace.Name, shard0.Name, 1)

	replica, rdonly := utils.FindReplicaAndRdonly(t, shard0, curPrimary)
	utils.CheckReplication(t, clusterInfo, curPrimary, []*cluster.Vttablet{replica, rdonly}, 30*time.Second)

	// Kill the primary; the owner must recover it and promote the replica.
	killPrimary(t, curPrimary)

	utils.CheckPrimaryTablet(t, clusterInfo, replica, true)
	utils.WaitForSuccessfulRecoveryCount(t, owner, logic.RecoverDeadPrimaryRecoveryName, keyspace.Name, shard0.Name, 1)

	// The non-owner never watched the shard, so it still watches nothing and
	// has attempted neither recovery.
	requireNoShardActivity(t, nonOwner, keyspace.Name, shard0.Name)
}

// TestConsistentHashRingWatcherDown brings up three VTOrcs that together form a
// ring of size 3 with two watchers per shard, so two of them watch the test
// shard and the third watches none. It verifies the redundancy that more than
// one watcher per shard provides: with one of the two watchers down, killing
// the primary still gets it recovered by the remaining watcher, while the
// instance that is not a watcher of the shard attempts no recovery.
func TestConsistentHashRingWatcherDown(t *testing.T) {
	defer utils.PrintVTOrcLogsOnFailure(t, clusterInfo.ClusterInstance)

	config := cluster.VTOrcConfiguration{PreventCrossCellFailover: true}
	setupRingTablets(t, config)
	vtorcs := startRingVTOrcs(t, config, 3, 2)

	keyspace := &clusterInfo.ClusterInstance.Keyspaces[0]
	shard0 := &keyspace.Shards[0]
	shardKey := fmt.Sprintf("%s.%s", keyspace.Name, shard0.Name)

	watchers, nonWatchers := waitForShardWatchers(t, vtorcs, shardKey, 2)
	downWatcher, liveWatcher, nonWatcher := watchers[0], watchers[1], nonWatchers[0]

	curPrimary := utils.ShardPrimaryTablet(t, clusterInfo, keyspace, shard0)
	require.NotNil(t, curPrimary, "should have elected a primary")

	replica, rdonly := utils.FindReplicaAndRdonly(t, shard0, curPrimary)
	utils.CheckReplication(t, clusterInfo, curPrimary, []*cluster.Vttablet{replica, rdonly}, 30*time.Second)

	// Take one of the two watchers down, then kill the primary. The remaining
	// watcher must recover the shard on its own.
	require.NoError(t, downWatcher.TearDown())
	_, reachable := ringWatchedShards(downWatcher)
	require.False(t, reachable, "the stopped watcher must be unreachable")
	killPrimary(t, curPrimary)

	utils.CheckPrimaryTablet(t, clusterInfo, replica, true)
	utils.WaitForSuccessfulRecoveryCount(t, liveWatcher, logic.RecoverDeadPrimaryRecoveryName, keyspace.Name, shard0.Name, 1)

	// The instance that does not watch the shard did not step in.
	requireNoShardActivity(t, nonWatcher, keyspace.Name, shard0.Name)
}
