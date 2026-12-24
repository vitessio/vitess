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

package logic

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/log/logtest"
	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vttimepb "vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtctl/grpcvtctldserver/testutil"
	"vitess.io/vitess/go/vt/vtorc/config"
	"vitess.io/vitess/go/vt/vtorc/db"
	"vitess.io/vitess/go/vt/vtorc/inst"
	"vitess.io/vitess/go/vt/vtorc/process"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
	"vitess.io/vitess/go/vt/vttablet/tmclienttest"
)

func TestWaitForLocksRelease(t *testing.T) {
	oldShutdownWaitTime := shutdownWaitTime
	// Restore initial values
	defer func() {
		shutdownWaitTime = oldShutdownWaitTime
	}()

	t.Run("No locks to wait for", func(t *testing.T) {
		// Initially when shardsLockCounter is zero, waitForLocksRelease should run immediately
		timeSpent := waitForLocksReleaseAndGetTimeWaitedFor()
		assert.Less(t, timeSpent, 1*time.Second, "waitForLocksRelease should run immediately if there are no locks to wait for")
	})

	t.Run("Timeout from shutdownWaitTime", func(t *testing.T) {
		// Increment shardsLockCounter to simulate locking of a shard
		shardsLockCounter.Add(1)
		defer func() {
			// Restore the initial value
			shardsLockCounter.Store(0)
		}()
		shutdownWaitTime = 200 * time.Millisecond
		timeSpent := waitForLocksReleaseAndGetTimeWaitedFor()
		assert.Greater(t, timeSpent, 100*time.Millisecond, "waitForLocksRelease should timeout after 200 milliseconds and not before")
		assert.Less(t, timeSpent, 300*time.Millisecond, "waitForLocksRelease should timeout after 200 milliseconds and not take any longer")
	})

	t.Run("Successful wait for locks release", func(t *testing.T) {
		// Increment shardsLockCounter to simulate locking of a shard
		shardsLockCounter.Add(1)
		shutdownWaitTime = 500 * time.Millisecond
		// Release the locks after 200 milliseconds
		go func() {
			time.Sleep(200 * time.Millisecond)
			shardsLockCounter.Store(0)
		}()
		timeSpent := waitForLocksReleaseAndGetTimeWaitedFor()
		assert.Greater(t, timeSpent, 100*time.Millisecond, "waitForLocksRelease should wait for the locks and not return early")
		assert.Less(t, timeSpent, 300*time.Millisecond, "waitForLocksRelease should be successful after 200 milliseconds as all the locks are released")
	})
}

func waitForLocksReleaseAndGetTimeWaitedFor() time.Duration {
	start := time.Now()
	waitForLocksRelease()
	return time.Since(start)
}

func TestRefreshAllInformation(t *testing.T) {
	// Store the old flags and restore on test completion
	oldTs := ts
	defer func() {
		ts = oldTs
	}()

	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()

	// Verify in the beginning, we have the first DiscoveredOnce field false.
	_, discoveredOnce := process.HealthTest()
	require.False(t, discoveredOnce)

	// Create a memory topo-server and create the keyspace and shard records
	ts = memorytopo.NewServer(t.Context(), cell1)
	_, err := ts.GetOrCreateShard(t.Context(), keyspace, shard)
	require.NoError(t, err)

	// Test error
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // cancel context to simulate timeout
	require.Error(t, refreshAllInformation(ctx))
	require.False(t, process.FirstDiscoveryCycleComplete.Load())
	_, discoveredOnce = process.HealthTest()
	require.False(t, discoveredOnce)

	// Test success
	ctx2 := t.Context()
	require.NoError(t, refreshAllInformation(ctx2))
	require.True(t, process.FirstDiscoveryCycleComplete.Load())
	_, discoveredOnce = process.HealthTest()
	require.True(t, discoveredOnce)
}

var (
	discoveryTMC         = &testutil.TabletManagerClient{}
	registerDiscoveryTMC sync.Once
)

// TestDiscoverInstanceLogs checks the level of the Discovered line, that the
// replica's last SQL error, which can quote row values, is under
// last_sql_error and never in a message, and that a tablet that was shut down,
// which has no instance and no error, is logged without instance fields or
// error attributes.
func TestDiscoverInstanceLogs(t *testing.T) {
	t.Cleanup(db.ClearVTOrcDatabase)
	inst.InitializeForgetAliasesCache()
	prevKeys := recentDiscoveryOperationKeys
	recentDiscoveryOperationKeys = cache.New(config.GetInstancePollTime(), time.Second)
	t.Cleanup(func() { recentDiscoveryOperationKeys = prevKeys })

	const protocol = "vtorc-discover-instance-test"
	registerDiscoveryTMC.Do(func() {
		tmclient.RegisterTabletManagerClientFactory(protocol, func() tmclient.TabletManagerClient { return discoveryTMC })
	})
	// Setting and resetting the protocol writes the flags that the timer of a
	// failed instance read reads. Wait for an earlier test's timer, and for
	// this test's before the reset.
	waitForLastAttemptedCheck()
	resetProtocol := tmclienttest.SetProtocol(t.Name(), protocol)
	inst.InitializeTMC()
	t.Cleanup(func() {
		waitForLastAttemptedCheck()
		resetProtocol()
		inst.InitializeTMC()
	})

	// The instance-is-nil line is logged once a minute per tablet, so the
	// shut down tablet gets a new UID on each run of the test.
	offset := newRunUIDOffset()
	saveTablet := func(uid uint32, shutdown bool) *topodatapb.Tablet {
		if shutdown {
			uid += offset
		}
		tablet := &topodatapb.Tablet{
			Alias:         &topodatapb.TabletAlias{Cell: "zone1", Uid: uid},
			Hostname:      "localhost",
			Keyspace:      "ks",
			Shard:         "0",
			Type:          topodatapb.TabletType_REPLICA,
			MysqlHostname: "localhost",
			MysqlPort:     6709,
		}
		if shutdown {
			tablet.TabletShutdownTime = &vttimepb.Time{Seconds: 1}
		}
		require.NoError(t, inst.SaveTablet(tablet))
		return tablet
	}
	discoveryTMC.FullStatusResult = &replicationdatapb.FullStatus{
		TabletType: topodatapb.TabletType_REPLICA,
		ReplicationStatus: &replicationdatapb.Status{
			LastSqlError: "Duplicate entry 'row-value-sentinel' for key 'PRIMARY'",
		},
	}
	require.NoError(t, inst.SaveShard(topo.NewShardInfo("ks", "0", &topodatapb.Shard{}, nil)))

	t.Run("discovered", func(t *testing.T) {
		tablet := saveTablet(100, false)
		logs := logtest.Capture(t, slog.LevelInfo)
		DiscoverInstance(tablet.Alias, true)

		record := logs.Record(t, "Discovered")
		assert.Equal(t, "INFO", record["level"])
		assert.Contains(t, record["last_sql_error"], "row-value-sentinel")
		for _, record := range logs.Records(t) {
			assert.NotContains(t, record["msg"], "row-value-sentinel")
		}
	})

	t.Run("shut down tablet", func(t *testing.T) {
		// VTOrc doesn't poll a tablet that was shut down: there is no
		// instance and no error.
		tablet := saveTablet(300, true)
		logs := logtest.Capture(t, slog.LevelInfo)
		DiscoverInstance(tablet.Alias, true)

		record := logs.Record(t, "Discovered")
		assert.Equal(t, topoproto.TabletAliasString(tablet.Alias), record["tablet"])
		assert.NotContains(t, record, "mysql_hostname")

		record = logs.Record(t, "DiscoverInstance: instance is nil")
		assert.Equal(t, topoproto.TabletAliasString(tablet.Alias), record["tablet"])
		assert.NotContains(t, record, "error")
		assert.NotContains(t, record, "error_code")
	})

	t.Run("routine poll demotes Discovered to DEBUG", func(t *testing.T) {
		infoTablet := saveTablet(401, false)
		infoLogs := logtest.Capture(t, slog.LevelInfo)
		DiscoverInstance(infoTablet.Alias, false)
		for _, record := range infoLogs.Records(t) {
			assert.NotEqual(t, "Discovered", record["msg"])
		}
		instance, found, err := inst.ReadInstance(infoTablet.Alias)
		require.NoError(t, err)
		require.True(t, found)
		assert.True(t, instance.IsLastCheckValid)

		debugTablet := saveTablet(402, false)
		debugLogs := logtest.Capture(t, slog.LevelDebug)
		DiscoverInstance(debugTablet.Alias, false)
		record := debugLogs.Record(t, "Discovered")
		assert.Equal(t, "DEBUG", record["level"])
		assert.Equal(t, false, record["force_discovery"])
		assert.Contains(t, record["last_sql_error"], "row-value-sentinel")
	})
}

// TestRefreshAllInformationMissingWatchedKeyspace checks that a keyspace in
// --clusters-to-watch that does not exist in the topology does not fail the
// refresh of the healthy watched keyspaces, so the first discovery cycle
// completes and the health check passes.
func TestRefreshAllInformationMissingWatchedKeyspace(t *testing.T) {
	oldTs := ts
	oldClustersToWatch := clustersToWatch
	oldShardsToWatch := shardsToWatch
	t.Cleanup(func() {
		ts = oldTs
		clustersToWatch = oldClustersToWatch
		shardsToWatch = oldShardsToWatch
		process.FirstDiscoveryCycleComplete.Store(false)
		db.ClearVTOrcDatabase()
	})
	db.ClearVTOrcDatabase()
	process.FirstDiscoveryCycleComplete.Store(false)

	// ks1 exists with shard "-"; ks2 is watched but was never created.
	ts = memorytopo.NewServer(t.Context(), cell1)
	require.NoError(t, ts.CreateKeyspace(t.Context(), "ks1", &topodatapb.Keyspace{}))
	require.NoError(t, ts.CreateShard(t.Context(), "ks1", "-"))
	clustersToWatch = []string{"ks1", "ks2"}
	require.NoError(t, initializeShardsToWatch())

	err := refreshAllInformation(t.Context())
	require.NoError(t, err, "a missing watched keyspace failed the whole refresh")
	assert.True(t, process.FirstDiscoveryCycleComplete.Load())
	health, discoveredOnce := process.HealthTest()
	assert.True(t, discoveredOnce)
	assert.True(t, health.Healthy)

	// The healthy watched keyspace and its shard are still refreshed.
	_, err = inst.ReadKeyspace("ks1")
	require.NoError(t, err)
	shards, err := inst.ReadShardNames("ks1")
	require.NoError(t, err)
	assert.Equal(t, []string{"-"}, shards)
}

// TestRefreshAllInformationTopoError checks that a topo error other than a
// missing keyspace still fails the refresh, so the first discovery cycle does
// not complete.
func TestRefreshAllInformationTopoError(t *testing.T) {
	tests := []struct {
		name string
		op   memorytopo.Operation
		path string
	}{
		{name: "reading the keyspace", op: memorytopo.Get, path: "keyspaces/ks2/Keyspace"},
		{name: "listing the shards", op: memorytopo.List, path: "keyspaces/ks2/shards"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldTs := ts
			oldClustersToWatch := clustersToWatch
			oldShardsToWatch := shardsToWatch
			t.Cleanup(func() {
				ts = oldTs
				clustersToWatch = oldClustersToWatch
				shardsToWatch = oldShardsToWatch
				process.FirstDiscoveryCycleComplete.Store(false)
				db.ClearVTOrcDatabase()
			})
			db.ClearVTOrcDatabase()
			process.FirstDiscoveryCycleComplete.Store(false)

			var factory *memorytopo.Factory
			ts, factory = memorytopo.NewServerAndFactory(t.Context(), cell1)
			for _, ks := range []string{"ks1", "ks2"} {
				require.NoError(t, ts.CreateKeyspace(t.Context(), ks, &topodatapb.Keyspace{}))
				require.NoError(t, ts.CreateShard(t.Context(), ks, "-"))
			}
			clustersToWatch = []string{"ks1", "ks2"}
			require.NoError(t, initializeShardsToWatch())
			factory.AddOperationError(tt.op, tt.path, topo.NewError(topo.Timeout, "ks2"))

			require.Error(t, refreshAllInformation(t.Context()))
			assert.False(t, process.FirstDiscoveryCycleComplete.Load())
		})
	}
}
