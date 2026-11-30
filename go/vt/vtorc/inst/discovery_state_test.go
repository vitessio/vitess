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

package inst

import (
	"database/sql"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtorc/db"
)

func TestRecordDiscovery(t *testing.T) {
	const lagThreshold int64 = 10

	ResetDiscoveryStateForTest()
	t.Cleanup(ResetDiscoveryStateForTest)
	InitializeForgetAliasesCache()

	newAlias := func(uid uint32) (*topodatapb.TabletAlias, string) {
		alias := &topodatapb.TabletAlias{Cell: "zone1", Uid: uid}
		return alias, topoproto.TabletAliasString(alias)
	}

	newBaseline := func(alias *topodatapb.TabletAlias) *Instance {
		return &Instance{
			InstanceAlias:                      alias,
			Hostname:                           "tablet-1",
			Port:                               3306,
			TabletType:                         topodatapb.TabletType_REPLICA,
			Cell:                               "zone1",
			ServerID:                           100,
			ServerUUID:                         "11111111-1111-1111-1111-111111111111",
			Version:                            "8.0.36",
			VersionComment:                     "MySQL Community Server",
			ReadOnly:                           true,
			BinlogFormat:                       "ROW",
			BinlogRowImage:                     "FULL",
			LogBinEnabled:                      true,
			LogReplicationUpdatesEnabled:       true,
			SourceHost:                         "primary-1",
			SourcePort:                         3306,
			SourceUUID:                         "22222222-2222-2222-2222-222222222222",
			ReplicaNetTimeout:                  60,
			HeartbeatInterval:                  1.5,
			ReplicationSQLThreadRuning:         true,
			ReplicationIOThreadRuning:          true,
			ReplicationSQLThreadState:          ReplicationThreadStateRunning,
			ReplicationIOThreadState:           ReplicationThreadStateRunning,
			HasReplicationFilters:              false,
			GTIDMode:                           "ON",
			SupportsOracleGTID:                 true,
			UsingOracleGTID:                    true,
			IsDetached:                         false,
			SecondsBehindPrimary:               sql.NullInt64{Int64: 1, Valid: true},
			ReplicationLagSeconds:              sql.NullInt64{Int64: 1, Valid: true},
			SQLDelay:                           0,
			ExecutedGtidSet:                    "22222222-2222-2222-2222-222222222222:1-100",
			GtidPurged:                         "22222222-2222-2222-2222-222222222222:1-10",
			GtidErrant:                         "",
			IsCoPrimary:                        false,
			HasReplicationCredentials:          true,
			SemiSyncEnforced:                   true,
			SemiSyncPrimaryEnabled:             false,
			SemiSyncReplicaEnabled:             true,
			SemiSyncPrimaryTimeout:             10000,
			SemiSyncPrimaryWaitForReplicaCount: 1,
			SemiSyncPrimaryStatus:              false,
			SemiSyncPrimaryClients:             0,
			SemiSyncReplicaStatus:              true,
			SemiSyncBlocked:                    false,
			LastSeenTimestamp:                  "2026-01-01 00:00:00",
			IsLastCheckValid:                   true,
			IsUpToDate:                         true,
			IsRecentlyChecked:                  true,
			SecondsSinceLastSeen:               sql.NullInt64{Int64: 5, Valid: true},
			AllowTLS:                           true,
			LastDiscoveryLatency:               10 * time.Millisecond,
			SelfBinlogCoordinates:              BinlogCoordinates{LogFile: "mysql-bin.000001", LogPos: 100},
			ReadBinlogCoordinates:              BinlogCoordinates{LogFile: "mysql-bin.000001", LogPos: 100},
			ExecBinlogCoordinates:              BinlogCoordinates{LogFile: "mysql-bin.000001", LogPos: 100},
			RelaylogCoordinates:                BinlogCoordinates{LogFile: "relay-bin.000001", LogPos: 100},
		}
	}

	t.Run("first discovery returns true and steady state returns false", func(t *testing.T) {
		t.Cleanup(ResetDiscoveryStateForTest)
		alias, aliasStr := newAlias(100)

		first := newBaseline(alias)
		assert.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

		curr := newBaseline(alias)
		curr.InstanceAlias = &topodatapb.TabletAlias{Cell: "zone1", Uid: 999}
		curr.FlavorName = "MySQL"
		curr.ExecutedGtidSet = "22222222-2222-2222-2222-222222222222:1-250"
		curr.GtidPurged = "22222222-2222-2222-2222-222222222222:1-50"
		curr.primaryExecutedGtidSet = "22222222-2222-2222-2222-222222222222:1-300"
		curr.SelfBinlogCoordinates = BinlogCoordinates{LogFile: "mysql-bin.000002", LogPos: 999}
		curr.ReadBinlogCoordinates = BinlogCoordinates{LogFile: "mysql-bin.000002", LogPos: 999}
		curr.ExecBinlogCoordinates = BinlogCoordinates{LogFile: "mysql-bin.000002", LogPos: 999}
		curr.RelaylogCoordinates = BinlogCoordinates{LogFile: "relay-bin.000002", LogPos: 999}
		curr.SemiSyncEnforced = false
		curr.LastDiscoveryLatency = 42 * time.Millisecond
		curr.LastSeenTimestamp = "2026-01-01 00:00:05"
		curr.IsLastCheckValid = false
		curr.IsUpToDate = false
		curr.IsRecentlyChecked = false
		curr.SecondsSinceLastSeen = sql.NullInt64{Int64: 0, Valid: true}
		curr.SecondsBehindPrimary = sql.NullInt64{Int64: 5, Valid: true}
		curr.ReplicationLagSeconds = sql.NullInt64{Int64: 5, Valid: true}
		curr.StalledDisk = true
		curr.Problems = []string{"not_recently_checked"}

		assert.False(t, RecordDiscovery(alias, aliasStr, curr, lagThreshold))
	})

	t.Run("lag threshold behavior", func(t *testing.T) {
		t.Run("jitter within threshold returns false", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(101)

			first := newBaseline(alias)
			first.SecondsBehindPrimary = sql.NullInt64{Int64: 0, Valid: true}
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			curr := newBaseline(alias)
			curr.SecondsBehindPrimary = sql.NullInt64{Int64: lagThreshold, Valid: true}
			assert.False(t, RecordDiscovery(alias, aliasStr, curr, lagThreshold))
		})

		t.Run("within SQLDelay tolerance returns false", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(102)

			first := newBaseline(alias)
			first.SQLDelay = 60
			first.SecondsBehindPrimary = sql.NullInt64{Int64: 60, Valid: true}
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			curr := newBaseline(alias)
			curr.SQLDelay = 60
			curr.SecondsBehindPrimary = sql.NullInt64{Int64: 60 + lagThreshold, Valid: true}
			assert.False(t, RecordDiscovery(alias, aliasStr, curr, lagThreshold))
		})

		t.Run("exceeding SQLDelay tolerance returns true", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(103)

			first := newBaseline(alias)
			first.SQLDelay = 60
			first.SecondsBehindPrimary = sql.NullInt64{Int64: 60, Valid: true}
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			curr := newBaseline(alias)
			curr.SQLDelay = 60
			curr.SecondsBehindPrimary = sql.NullInt64{Int64: 60 + lagThreshold + 1, Valid: true}
			assert.True(t, RecordDiscovery(alias, aliasStr, curr, lagThreshold))
		})

		t.Run("below SQLDelay beyond threshold returns true", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(104)

			first := newBaseline(alias)
			first.SQLDelay = 60
			first.SecondsBehindPrimary = sql.NullInt64{Int64: 60, Valid: true}
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			curr := newBaseline(alias)
			curr.SQLDelay = 60
			curr.SecondsBehindPrimary = sql.NullInt64{Int64: 60 - lagThreshold - 1, Valid: true}
			assert.True(t, RecordDiscovery(alias, aliasStr, curr, lagThreshold))
		})

		t.Run("delayed replica raw lag crossing threshold returns true", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(105)

			first := newBaseline(alias)
			first.SQLDelay = 60
			first.SecondsBehindPrimary = sql.NullInt64{Int64: lagThreshold - 1, Valid: true}
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			above := newBaseline(alias)
			above.SQLDelay = 60
			above.SecondsBehindPrimary = sql.NullInt64{Int64: lagThreshold + 1, Valid: true}
			assert.True(t, RecordDiscovery(alias, aliasStr, above, lagThreshold))
			assert.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))
		})

		t.Run("delayed replica raw lag staying above threshold returns false", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(106)

			first := newBaseline(alias)
			first.SQLDelay = 60
			first.SecondsBehindPrimary = sql.NullInt64{Int64: lagThreshold + 2, Valid: true}
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			curr := newBaseline(alias)
			curr.SQLDelay = 60
			curr.SecondsBehindPrimary = sql.NullInt64{Int64: lagThreshold + 5, Valid: true}
			assert.False(t, RecordDiscovery(alias, aliasStr, curr, lagThreshold))
		})

		t.Run("invalid lag ignores stale Int64 values", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(107)

			first := newBaseline(alias)
			first.SecondsBehindPrimary = sql.NullInt64{Int64: 0, Valid: false}
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			curr := newBaseline(alias)
			curr.SecondsBehindPrimary = sql.NullInt64{Int64: lagThreshold + 50, Valid: false}
			assert.False(t, RecordDiscovery(alias, aliasStr, curr, lagThreshold))
		})

		t.Run("steady lag above threshold stays quiet", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(108)

			first := newBaseline(alias)
			first.SecondsBehindPrimary = sql.NullInt64{Int64: 25, Valid: true}
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			curr := newBaseline(alias)
			curr.SecondsBehindPrimary = sql.NullInt64{Int64: 30, Valid: true}
			assert.False(t, RecordDiscovery(alias, aliasStr, curr, lagThreshold))
		})

		t.Run("dynamic threshold reload crossing current lag returns true", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(109)

			inst := newBaseline(alias)
			inst.SecondsBehindPrimary = sql.NullInt64{Int64: 8, Valid: true}
			require.True(t, RecordDiscovery(alias, aliasStr, inst, 10))
			assert.True(t, RecordDiscovery(alias, aliasStr, inst, 5))
			assert.False(t, RecordDiscovery(alias, aliasStr, inst, 5))
		})
	})

	t.Run("LastIOError reconnect counter normalization", func(t *testing.T) {
		t.Run("MySQL 8 attempt counter churn returns false", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(110)

			first := newBaseline(alias)
			first.LastIOError = `"Error connecting to source 'vt_repl@primary:3306'. This was attempt 3/100, with a delay of 60 seconds between attempts. Message: Can't connect to MySQL server on 'primary:3306' (111)"`
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			retry := newBaseline(alias)
			retry.LastIOError = `"Error connecting to source 'vt_repl@primary:3306'. This was attempt 4/100, with a delay of 60 seconds between attempts. Message: Can't connect to MySQL server on 'primary:3306' (111)"`
			assert.False(t, RecordDiscovery(alias, aliasStr, retry, lagThreshold))

			diffCode := newBaseline(alias)
			diffCode.LastIOError = `"Error connecting to source 'vt_repl@primary:3306'. This was attempt 5/100, with a delay of 60 seconds between attempts. Message: Can't connect to MySQL server on 'primary:3306' (110)"`
			assert.True(t, RecordDiscovery(alias, aliasStr, diffCode, lagThreshold))

			cleared := newBaseline(alias)
			cleared.LastIOError = ""
			assert.True(t, RecordDiscovery(alias, aliasStr, cleared, lagThreshold))
		})

		t.Run("legacy retries counter churn returns false", func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(111)

			first := newBaseline(alias)
			first.LastIOError = `"error connecting to master 'vt_repl@primary:3306' - retry-time: 60 retries: 3 message: Can't connect"`
			require.True(t, RecordDiscovery(alias, aliasStr, first, lagThreshold))

			retry := newBaseline(alias)
			retry.LastIOError = `"error connecting to master 'vt_repl@primary:3306' - retry-time: 60 retries: 17 message: Can't connect"`
			assert.False(t, RecordDiscovery(alias, aliasStr, retry, lagThreshold))
		})
	})

	t.Run("nil instance transitions", func(t *testing.T) {
		t.Cleanup(ResetDiscoveryStateForTest)
		alias, aliasStr := newAlias(120)

		assert.False(t, RecordDiscovery(alias, aliasStr, nil, lagThreshold))
		assert.False(t, RecordDiscovery(alias, aliasStr, nil, lagThreshold))

		healthy := newBaseline(alias)
		assert.True(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))
		assert.False(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))

		assert.True(t, RecordDiscovery(alias, aliasStr, nil, lagThreshold))
		assert.False(t, RecordDiscovery(alias, aliasStr, nil, lagThreshold))

		assert.True(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))
	})

	t.Run("ClearDiscovery forces next discovery to report changed", func(t *testing.T) {
		t.Cleanup(ResetDiscoveryStateForTest)
		alias, aliasStr := newAlias(121)

		healthy := newBaseline(alias)
		require.True(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))
		require.False(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))

		ClearDiscovery(aliasStr)
		assert.True(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))
		assert.False(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))
	})

	t.Run("ForgetInstance cleans up state and blocks resurrection", func(t *testing.T) {
		t.Cleanup(ResetDiscoveryStateForTest)
		t.Cleanup(db.ClearVTOrcDatabase)

		oldCache := forgetAliases
		t.Cleanup(func() { forgetAliases = oldCache })
		forgetAliases = cache.New(time.Minute, time.Minute)

		alias, aliasStr := newAlias(122)
		healthy := newBaseline(alias)
		require.True(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))
		require.False(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))

		err := ForgetInstance(alias)
		require.Error(t, err)
		require.True(t, InstanceIsForgotten(alias))

		discoveryStateMu.Lock()
		_, present := discoveryStateByAlias[aliasStr]
		discoveryStateMu.Unlock()
		assert.False(t, present)

		assert.False(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))

		discoveryStateMu.Lock()
		_, present = discoveryStateByAlias[aliasStr]
		discoveryStateMu.Unlock()
		assert.False(t, present)

		forgetAliases.Delete(aliasStr)
		assert.True(t, RecordDiscovery(alias, aliasStr, healthy, lagThreshold))

		require.NoError(t, SaveShard(topo.NewShardInfo("ks", "0", &topodatapb.Shard{}, nil)))
		persistedAlias, persistedStr := newAlias(123)
		persisted := newBaseline(persistedAlias)
		require.NoError(t, SaveTablet(&topodatapb.Tablet{
			Alias:         persistedAlias,
			MysqlHostname: persisted.Hostname,
			MysqlPort:     int32(persisted.Port),
			Keyspace:      "ks",
			Shard:         "0",
			Type:          persisted.TabletType,
		}))
		require.NoError(t, WriteInstance(persisted, true, nil))
		require.True(t, RecordDiscovery(persistedAlias, persistedStr, persisted, lagThreshold))
		require.NoError(t, ForgetInstance(persistedAlias))

		discoveryStateMu.Lock()
		_, present = discoveryStateByAlias[persistedStr]
		discoveryStateMu.Unlock()
		assert.False(t, present)
		assert.False(t, RecordDiscovery(persistedAlias, persistedStr, persisted, lagThreshold))
	})

	t.Run("stale entry pruning is rate-limited and drops expired records", func(t *testing.T) {
		t.Cleanup(ResetDiscoveryStateForTest)

		staleAlias, staleStr := newAlias(130)
		freshAlias, freshStr := newAlias(131)
		triggerAlias, triggerStr := newAlias(132)
		now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

		require.True(t, recordDiscoveryAt(staleAlias, staleStr, newBaseline(staleAlias), lagThreshold, now))

		mid := now.Add(discoveryStatePruneInterval / 2)
		require.True(t, recordDiscoveryAt(freshAlias, freshStr, newBaseline(freshAlias), lagThreshold, mid))

		discoveryStateMu.Lock()
		discoveryStateByAlias[staleStr] = discoveryRecord{
			state:      discoveryStateByAlias[staleStr].state,
			recordedAt: now.Add(-staleDiscoveryStateTTL - time.Second),
		}
		discoveryStateMu.Unlock()

		require.True(t, recordDiscoveryAt(triggerAlias, triggerStr, newBaseline(triggerAlias), lagThreshold, mid.Add(time.Second)))

		discoveryStateMu.Lock()
		_, stalePresent := discoveryStateByAlias[staleStr]
		discoveryStateMu.Unlock()
		assert.True(t, stalePresent)

		afterInterval := now.Add(discoveryStatePruneInterval + time.Second)
		assert.False(t, recordDiscoveryAt(freshAlias, freshStr, newBaseline(freshAlias), lagThreshold, afterInterval))

		discoveryStateMu.Lock()
		_, stalePresent = discoveryStateByAlias[staleStr]
		_, freshPresent := discoveryStateByAlias[freshStr]
		discoveryStateMu.Unlock()
		assert.False(t, stalePresent)
		assert.True(t, freshPresent)
	})

	t.Run("expired unpruned entry treats rediscovery as new and nil as unseen", func(t *testing.T) {
		t.Cleanup(ResetDiscoveryStateForTest)

		now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

		aliasA, strA := newAlias(133)
		require.True(t, recordDiscoveryAt(aliasA, strA, newBaseline(aliasA), lagThreshold, now))
		assert.True(t, recordDiscoveryAt(aliasA, strA, newBaseline(aliasA), lagThreshold, now.Add(staleDiscoveryStateTTL+time.Second)))

		aliasB, strB := newAlias(134)
		require.True(t, recordDiscoveryAt(aliasB, strB, newBaseline(aliasB), lagThreshold, now))
		assert.False(t, recordDiscoveryAt(aliasB, strB, nil, lagThreshold, now.Add(staleDiscoveryStateTTL+time.Second)))
	})

	t.Run("concurrent RecordDiscovery ClearDiscovery and ForgetInstance", func(t *testing.T) {
		t.Cleanup(ResetDiscoveryStateForTest)

		oldCache := forgetAliases
		t.Cleanup(func() { forgetAliases = oldCache })
		forgetAliases = cache.New(time.Minute, time.Minute)

		alias, aliasStr := newAlias(140)
		var wg sync.WaitGroup

		for range 4 {
			wg.Go(func() {
				for range 50 {
					RecordDiscovery(alias, aliasStr, newBaseline(alias), lagThreshold)
					ClearDiscovery(aliasStr)
					RecordDiscovery(alias, aliasStr, nil, lagThreshold)
				}
			})
		}

		wg.Go(func() {
			for range 20 {
				forgetAliases.Set(aliasStr, true, cache.DefaultExpiration)
				ClearDiscovery(aliasStr)
				forgetAliases.Delete(aliasStr)
			}
		})

		wg.Wait()
	})

	transitions := []struct {
		name   string
		field  string
		mutate func(i *Instance)
	}{
		{name: "tablet type", field: "TabletType", mutate: func(i *Instance) { i.TabletType = topodatapb.TabletType_PRIMARY }},
		{name: "read only", field: "ReadOnly", mutate: func(i *Instance) { i.ReadOnly = false }},
		{name: "hostname", field: "Hostname", mutate: func(i *Instance) { i.Hostname = "tablet-2" }},
		{name: "port", field: "Port", mutate: func(i *Instance) { i.Port = 3307 }},
		{name: "cell", field: "Cell", mutate: func(i *Instance) { i.Cell = "zone2" }},
		{name: "server id", field: "ServerID", mutate: func(i *Instance) { i.ServerID = 101 }},
		{name: "server uuid", field: "ServerUUID", mutate: func(i *Instance) { i.ServerUUID = "33333333-3333-3333-3333-333333333333" }},
		{name: "source host", field: "SourceHost", mutate: func(i *Instance) { i.SourceHost = "primary-2" }},
		{name: "source port", field: "SourcePort", mutate: func(i *Instance) { i.SourcePort = 3307 }},
		{name: "source uuid", field: "SourceUUID", mutate: func(i *Instance) { i.SourceUUID = "44444444-4444-4444-4444-444444444444" }},
		{name: "ancestry uuid", field: "AncestryUUID", mutate: func(i *Instance) {
			i.AncestryUUID = "44444444-4444-4444-4444-444444444444,11111111-1111-1111-1111-111111111111"
		}},
		{name: "replication depth", field: "ReplicationDepth", mutate: func(i *Instance) { i.ReplicationDepth = 2 }},
		{name: "is detached", field: "IsDetached", mutate: func(i *Instance) { i.IsDetached = true }},
		{name: "is co-primary", field: "IsCoPrimary", mutate: func(i *Instance) { i.IsCoPrimary = true }},
		{name: "replication sql thread running", field: "ReplicationSQLThreadRuning", mutate: func(i *Instance) { i.ReplicationSQLThreadRuning = false }},
		{name: "replication io thread running", field: "ReplicationIOThreadRuning", mutate: func(i *Instance) { i.ReplicationIOThreadRuning = false }},
		{name: "replication sql thread state", field: "ReplicationSQLThreadState", mutate: func(i *Instance) { i.ReplicationSQLThreadState = ReplicationThreadStateStopped }},
		{name: "replication io thread state", field: "ReplicationIOThreadState", mutate: func(i *Instance) { i.ReplicationIOThreadState = ReplicationThreadStateStopped }},
		{name: "last sql error", field: "LastSQLError", mutate: func(i *Instance) { i.LastSQLError = "Duplicate entry" }},
		{name: "last io error", field: "LastIOError", mutate: func(i *Instance) { i.LastIOError = "Lost connection" }},
		{name: "errant gtid", field: "GtidErrant", mutate: func(i *Instance) { i.GtidErrant = "11111111-1111-1111-1111-111111111111:1" }},
		{name: "replication filters", field: "HasReplicationFilters", mutate: func(i *Instance) { i.HasReplicationFilters = true }},
		{name: "replication credentials", field: "HasReplicationCredentials", mutate: func(i *Instance) { i.HasReplicationCredentials = false }},
		{name: "sql delay", field: "SQLDelay", mutate: func(i *Instance) { i.SQLDelay = 5 }},
		{name: "lag exceeds threshold", field: "SecondsBehindPrimary", mutate: func(i *Instance) { i.SecondsBehindPrimary = sql.NullInt64{Int64: lagThreshold + 1, Valid: true} }},
		{name: "lag validity changed", field: "SecondsBehindPrimary", mutate: func(i *Instance) { i.SecondsBehindPrimary = sql.NullInt64{Valid: false} }},
		{name: "semi-sync primary enabled", field: "SemiSyncPrimaryEnabled", mutate: func(i *Instance) { i.SemiSyncPrimaryEnabled = true }},
		{name: "semi-sync replica enabled", field: "SemiSyncReplicaEnabled", mutate: func(i *Instance) { i.SemiSyncReplicaEnabled = false }},
		{name: "semi-sync primary timeout", field: "SemiSyncPrimaryTimeout", mutate: func(i *Instance) { i.SemiSyncPrimaryTimeout = 5000 }},
		{name: "semi-sync wait count", field: "SemiSyncPrimaryWaitForReplicaCount", mutate: func(i *Instance) { i.SemiSyncPrimaryWaitForReplicaCount = 2 }},
		{name: "semi-sync primary status", field: "SemiSyncPrimaryStatus", mutate: func(i *Instance) { i.SemiSyncPrimaryStatus = true }},
		{name: "semi-sync primary clients", field: "SemiSyncPrimaryClients", mutate: func(i *Instance) { i.SemiSyncPrimaryClients = 2 }},
		{name: "semi-sync replica status", field: "SemiSyncReplicaStatus", mutate: func(i *Instance) { i.SemiSyncReplicaStatus = false }},
		{name: "semi-sync blocked", field: "SemiSyncBlocked", mutate: func(i *Instance) { i.SemiSyncBlocked = true }},
		{name: "gtid mode", field: "GTIDMode", mutate: func(i *Instance) { i.GTIDMode = "OFF" }},
		{name: "supports oracle gtid", field: "SupportsOracleGTID", mutate: func(i *Instance) { i.SupportsOracleGTID = false }},
		{name: "using oracle gtid", field: "UsingOracleGTID", mutate: func(i *Instance) { i.UsingOracleGTID = false }},
		{name: "log bin enabled", field: "LogBinEnabled", mutate: func(i *Instance) { i.LogBinEnabled = false }},
		{name: "log replication updates", field: "LogReplicationUpdatesEnabled", mutate: func(i *Instance) { i.LogReplicationUpdatesEnabled = false }},
		{name: "binlog format", field: "BinlogFormat", mutate: func(i *Instance) { i.BinlogFormat = "STATEMENT" }},
		{name: "binlog row image", field: "BinlogRowImage", mutate: func(i *Instance) { i.BinlogRowImage = "MINIMAL" }},
		{name: "replica net timeout", field: "ReplicaNetTimeout", mutate: func(i *Instance) { i.ReplicaNetTimeout = 30 }},
		{name: "heartbeat interval", field: "HeartbeatInterval", mutate: func(i *Instance) { i.HeartbeatInterval = 2.0 }},
		{name: "allow tls", field: "AllowTLS", mutate: func(i *Instance) { i.AllowTLS = false }},
		{name: "version", field: "Version", mutate: func(i *Instance) { i.Version = "8.0.40" }},
		{name: "version comment", field: "VersionComment", mutate: func(i *Instance) { i.VersionComment = "Percona Server" }},
	}

	for i, tc := range transitions {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(ResetDiscoveryStateForTest)
			alias, aliasStr := newAlias(uint32(200 + i))

			base := newBaseline(alias)
			mutated := newBaseline(alias)
			tc.mutate(mutated)

			require.True(t, RecordDiscovery(alias, aliasStr, base, lagThreshold))
			assert.True(t, RecordDiscovery(alias, aliasStr, mutated, lagThreshold), "change")
			assert.False(t, RecordDiscovery(alias, aliasStr, mutated, lagThreshold), "steady after change")
			assert.True(t, RecordDiscovery(alias, aliasStr, base, lagThreshold), "clear")
		})
	}

	t.Run("every Instance field is classified as compared or ignored", func(t *testing.T) {
		comparedFields := make(map[string]bool, len(transitions))
		for _, tc := range transitions {
			comparedFields[tc.field] = true
		}

		ignoredFields := map[string]bool{
			"InstanceAlias":         true,
			"FlavorName":            true,
			"SelfBinlogCoordinates": true,
			"ReadBinlogCoordinates": true,
			"ExecBinlogCoordinates": true,
			"RelaylogCoordinates":   true,
			"ExecutedGtidSet":       true,
			"GtidPurged":            true,
			"ReplicationLagSeconds": true,
			"SemiSyncEnforced":      true,
			"LastSeenTimestamp":     true,
			"IsLastCheckValid":      true,
			"IsUpToDate":            true,
			"IsRecentlyChecked":     true,
			"SecondsSinceLastSeen":  true,
			"StalledDisk":           true,
			"Problems":              true,
			"LastDiscoveryLatency":  true,
		}

		instanceType := reflect.TypeFor[Instance]()
		seen := make(map[string]bool, instanceType.NumField())
		for field := range instanceType.Fields() {
			if !field.IsExported() {
				continue
			}

			seen[field.Name] = true
			inCompared := comparedFields[field.Name]
			inIgnored := ignoredFields[field.Name]
			require.False(t, inCompared && inIgnored, "field %s is listed in both compared and ignored", field.Name)
			assert.True(t, inCompared || inIgnored, "Instance.%s is not classified in RecordDiscovery tests; add a transition case or mark it ignored", field.Name)
		}

		for fieldName := range comparedFields {
			assert.True(t, seen[fieldName], "compared field %s does not exist on Instance", fieldName)
		}

		for fieldName := range ignoredFields {
			assert.True(t, seen[fieldName], "ignored field %s does not exist on Instance", fieldName)
		}
	})
}
