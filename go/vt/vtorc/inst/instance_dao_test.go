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
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"github.com/sjmudd/stopwatch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/external/golib/sqlutils"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtctl/grpcvtctldserver/testutil"
	"vitess.io/vitess/go/vt/vtorc/config"
	"vitess.io/vitess/go/vt/vtorc/db"

	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

var spacesRegexp = regexp.MustCompile(`[ \t\n\r]+`)

func normalizeQuery(name string) string {
	name = strings.ReplaceAll(name, "`", "")
	name = spacesRegexp.ReplaceAllString(name, " ")
	name = strings.TrimSpace(name)
	return name
}

func stripSpaces(s string) string {
	s = spacesRegexp.ReplaceAllString(s, "")
	return s
}

func mkTestInstances() []*Instance {
	i710 := Instance{InstanceAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 710}, Hostname: "i710", Port: 3306, Cell: "zone1", TabletType: topodatapb.TabletType_PRIMARY, ServerID: 710, ExecBinlogCoordinates: BinlogCoordinates{LogFile: "mysql.000007", LogPos: 10}}
	i720 := Instance{InstanceAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 720}, Hostname: "i720", Port: 3306, Cell: "zone1", TabletType: topodatapb.TabletType_REPLICA, ServerID: 720, ExecBinlogCoordinates: BinlogCoordinates{LogFile: "mysql.000007", LogPos: 20}}
	i730 := Instance{InstanceAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 730}, Hostname: "i730", Port: 3306, Cell: "zone1", TabletType: topodatapb.TabletType_REPLICA, ServerID: 730, ExecBinlogCoordinates: BinlogCoordinates{LogFile: "mysql.000007", LogPos: 30}}
	instances := []*Instance{&i710, &i720, &i730}
	for _, instance := range instances {
		instance.Version = "5.6.7"
		instance.VersionComment = "MySQL"
		instance.BinlogFormat = "STATEMENT"
		instance.BinlogRowImage = "FULL"
	}
	return instances
}

func TestMkInsertSingle(t *testing.T) {
	instances := mkTestInstances()

	sql, args, err := mkInsertForInstances(nil, true, true)
	require.NoError(t, err)
	require.Empty(t, sql)
	require.Empty(t, args)

	// one instance
	s1 := `INSERT OR IGNORE INTO database_instance
				(alias, hostname, port, cell, last_checked, last_attempted_check, last_check_partial_success, tablet_type, server_id, server_uuid,
				version, major_version, version_comment, binlog_server, read_only, binlog_format,
				binlog_row_image, log_bin, log_replica_updates, binary_log_file, binary_log_pos, source_host, source_port, replica_net_timeout, heartbeat_interval,
				replica_sql_running, replica_io_running, replication_sql_thread_state, replication_io_thread_state, has_replication_filters, supports_oracle_gtid, oracle_gtid, source_uuid, ancestry_uuid, executed_gtid_set, gtid_mode, gtid_purged, gtid_errant,
				source_log_file, read_source_log_pos, relay_source_log_file, exec_source_log_pos, relay_log_file, relay_log_pos, last_sql_error, last_io_error, replication_lag_seconds, replica_lag_seconds, sql_delay, replication_depth, is_co_primary, has_replication_credentials, allow_tls, semi_sync_enforced, semi_sync_primary_enabled, semi_sync_primary_timeout, semi_sync_primary_wait_for_replica_count, semi_sync_replica_enabled, semi_sync_primary_status, semi_sync_primary_clients, semi_sync_replica_status, semi_sync_blocked, last_discovery_latency, is_disk_stalled, last_seen)
		VALUES
				(?, ?, ?, ?, DATETIME('now'), DATETIME('now'), 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, DATETIME('now'))
       `
	a1 := `zone1-0000000710, i710, 3306, zone1, 1, 710, , 5.6.7, 5.6, MySQL, false, false, STATEMENT,
	FULL, false, false, , 0, , 0, 0, 0,
	false, false, 0, 0, false, false, false, , , , , , , , 0, mysql.000007, 10, , 0, , , {0 false}, {0 false}, 0, 0, false, false, false, false, false, 0, 0, false, false, 0, false, false, 0, false,`

	sql1, args1, err := mkInsertForInstances(instances[:1], false, true)
	require.NoError(t, err)
	require.Equal(t, normalizeQuery(sql1), normalizeQuery(s1))
	require.Equal(t, stripSpaces(fmtArgs(args1)), stripSpaces(a1))
}

func TestMkInsertThree(t *testing.T) {
	instances := mkTestInstances()

	// three instances
	s3 := `REPLACE INTO database_instance
				(alias, hostname, port, cell, last_checked, last_attempted_check, last_check_partial_success, tablet_type, server_id, server_uuid,
				version, major_version, version_comment, binlog_server, read_only, binlog_format,
				binlog_row_image, log_bin, log_replica_updates, binary_log_file, binary_log_pos, source_host, source_port, replica_net_timeout, heartbeat_interval,
				replica_sql_running, replica_io_running, replication_sql_thread_state, replication_io_thread_state, has_replication_filters, supports_oracle_gtid, oracle_gtid, source_uuid, ancestry_uuid, executed_gtid_set, gtid_mode, gtid_purged, gtid_errant,
				source_log_file, read_source_log_pos, relay_source_log_file, exec_source_log_pos, relay_log_file, relay_log_pos, last_sql_error, last_io_error, replication_lag_seconds, replica_lag_seconds, sql_delay, replication_depth, is_co_primary, has_replication_credentials, allow_tls, semi_sync_enforced, semi_sync_primary_enabled, semi_sync_primary_timeout, semi_sync_primary_wait_for_replica_count, semi_sync_replica_enabled, semi_sync_primary_status, semi_sync_primary_clients, semi_sync_replica_status, semi_sync_blocked, last_discovery_latency, is_disk_stalled, last_seen)
		VALUES
				(?, ?, ?, ?, DATETIME('now'), DATETIME('now'), 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, DATETIME('now')),
				(?, ?, ?, ?, DATETIME('now'), DATETIME('now'), 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, DATETIME('now')),
				(?, ?, ?, ?, DATETIME('now'), DATETIME('now'), 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, DATETIME('now'))
       `
	a3 := `
		zone1-0000000710, i710, 3306, zone1, 1, 710, , 5.6.7, 5.6, MySQL, false, false, STATEMENT, FULL, false, false, , 0, , 0, 0, 0, false, false, 0, 0, false, false, false, , , , , , , , 0, mysql.000007, 10, , 0, , , {0 false}, {0 false}, 0, 0, false, false, false, false, false, 0, 0, false, false, 0, false ,false, 0, false,
		zone1-0000000720, i720, 3306, zone1, 2, 720, , 5.6.7, 5.6, MySQL, false, false, STATEMENT, FULL, false, false, , 0, , 0, 0, 0, false, false, 0, 0, false, false, false, , , , , , , , 0, mysql.000007, 20, , 0, , , {0 false}, {0 false}, 0, 0, false, false, false, false, false, 0, 0, false, false, 0, false, false, 0, false,
		zone1-0000000730, i730, 3306, zone1, 2, 730, , 5.6.7, 5.6, MySQL, false, false, STATEMENT, FULL, false, false, , 0, , 0, 0, 0, false, false, 0, 0, false, false, false, , , , , , , , 0, mysql.000007, 30, , 0, , , {0 false}, {0 false}, 0, 0, false, false, false, false, false, 0, 0, false, false, 0, false, false, 0, false,
		`

	sql3, args3, err := mkInsertForInstances(instances[:3], true, true)
	require.NoError(t, err)
	require.Equal(t, normalizeQuery(sql3), normalizeQuery(s3))
	require.Equal(t, stripSpaces(fmtArgs(args3)), stripSpaces(a3))
}

func fmtArgs(args []any) string {
	b := &bytes.Buffer{}
	for _, a := range args {
		fmt.Fprint(b, a)
		fmt.Fprint(b, ", ")
	}
	return b.String()
}

func TestGetKeyspaceShardName(t *testing.T) {
	orcDb, err := db.OpenVTOrc()
	require.NoError(t, err)
	defer func() {
		_, err = orcDb.Exec("delete from vitess_tablet")
		require.NoError(t, err)
	}()

	ks := "ks"
	shard := "0"
	hostname := "localhost"
	var port int32 = 100
	tab100 := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone-1",
			Uid:  100,
		},
		Hostname:      hostname,
		Keyspace:      ks,
		Shard:         shard,
		Type:          topodatapb.TabletType_PRIMARY,
		MysqlHostname: hostname,
		MysqlPort:     port,
	}

	err = SaveTablet(tab100)
	require.NoError(t, err)

	keyspaceRead, shardRead, err := GetKeyspaceShardName(tab100.Alias)
	require.NoError(t, err)
	require.Equal(t, ks, keyspaceRead)
	require.Equal(t, shard, shardRead)
}

// TestReadInstance is used to test the functionality of ReadInstance and verify its failure modes and successes.
func TestReadInstance(t *testing.T) {
	tests := []struct {
		name              string
		tabletAliasToRead *topodatapb.TabletAlias
		instanceFound     bool
	}{
		{
			name:              "Read success",
			tabletAliasToRead: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			instanceFound:     true,
		}, {
			name:              "Unknown tablet",
			tabletAliasToRead: &topodatapb.TabletAlias{Cell: "unknown", Uid: 123456789},
			instanceFound:     false,
		},
	}

	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, found, err := ReadInstance(tt.tabletAliasToRead)
			require.NoError(t, err)
			require.Equal(t, tt.instanceFound, found)
			if tt.instanceFound {
				require.Equal(t, tt.tabletAliasToRead, got.InstanceAlias)
			}
		})
	}
}

// TestReadProblemInstances is used to test the functionality of ReadProblemInstances and verify its failure modes and successes.
func TestReadProblemInstances(t *testing.T) {
	// The test is intended to be used as follows. The initial data is stored into the database. Following this, some specific queries are run that each individual test specifies to get the desired state.
	tests := []struct {
		name              string
		sql               []string
		instancesRequired []string
	}{
		{
			name:              "No problems",
			sql:               nil,
			instancesRequired: nil,
		}, {
			name: "Replication stopped on a replica",
			sql: []string{
				"update database_instance set replication_sql_thread_state = 0 where alias = 'zone1-0000000112'",
			},
			instancesRequired: []string{"zone1-0000000112"},
		}, {
			name: "IO thread stopped on a replica",
			sql: []string{
				"update database_instance set replication_io_thread_state = 0 where alias = 'zone1-0000000112'",
			},
			instancesRequired: []string{"zone1-0000000112"},
		}, {
			name: "High replication lag",
			sql: []string{
				"update database_instance set replication_lag_seconds = 1000 where alias = 'zone1-0000000112'",
			},
			instancesRequired: []string{"zone1-0000000112"},
		}, {
			name: "High replication lag - replica_lag",
			sql: []string{
				"update database_instance set replica_lag_seconds = 1000 where alias = 'zone1-0000000112'",
			},
			instancesRequired: []string{"zone1-0000000112"},
		}, {
			name: "errant GTID",
			sql: []string{
				"update database_instance set gtid_errant = '729a4cc4-8680-11ed-a104-47706090afbd:1' where alias = 'zone1-0000000112'",
			},
			instancesRequired: []string{"zone1-0000000112"},
		}, {
			name: "Many failures",
			sql: []string{
				"update database_instance set gtid_errant = '729a4cc4-8680-11ed-a104-47706090afbd:1' where alias = 'zone1-0000000112'",
				"update database_instance set replication_sql_thread_state = 0 where alias = 'zone1-0000000100'",
			},
			instancesRequired: []string{"zone1-0000000112", "zone1-0000000100"},
		},
	}

	// We need to set InstancePollSeconds to a large value otherwise all the instances are reported as having problems since their last_checked is very old.
	// Setting this value to a hundred years, we ensure that this test doesn't fail with this issue for the next hundred years.
	oldVal := config.GetInstancePollTime()
	defer func() {
		config.SetInstancePollTime(oldVal)
	}()
	config.SetInstancePollTime(60 * 60 * 24 * 365 * 100 * time.Second)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Each test should clear the database. The easiest way to do that is to run all the initialization commands again
			defer func() {
				db.ClearVTOrcDatabase()
			}()

			for _, query := range append(initialSQL, tt.sql...) {
				_, err := db.ExecVTOrc(query)
				require.NoError(t, err)
			}

			instances, err := ReadProblemInstances("ks", "0")
			require.NoError(t, err)
			tabletAliases := make([]string, 0, len(instances))
			for _, instance := range instances {
				tabletAliases = append(tabletAliases, topoproto.TabletAliasString(instance.InstanceAlias))
			}
			require.ElementsMatch(t, tabletAliases, tt.instancesRequired)
		})
	}
}

// TestReadInstancesWithErrantGTIds is used to test the functionality of ReadInstancesWithErrantGTIds and verify its failure modes and successes.
func TestReadInstancesWithErrantGTIds(t *testing.T) {
	// The test is intended to be used as follows. The initial data is stored into the database. Following this, some specific queries are run that each individual test specifies to get the desired state.
	tests := []struct {
		name              string
		keyspace          string
		shard             string
		sql               []string
		instancesRequired []string
	}{
		{
			name:              "No instances with errant GTID",
			sql:               nil,
			instancesRequired: nil,
		}, {
			name: "errant GTID",
			sql: []string{
				"update database_instance set gtid_errant = '729a4cc4-8680-11ed-a104-47706090afbd:1' where alias = 'zone1-0000000112'",
			},
			instancesRequired: []string{"zone1-0000000112"},
		}, {
			name:     "keyspace filtering - success",
			keyspace: "ks",
			sql: []string{
				"update database_instance set gtid_errant = '729a4cc4-8680-11ed-a104-47706090afbd:1' where alias = 'zone1-0000000112'",
			},
			instancesRequired: []string{"zone1-0000000112"},
		}, {
			name:     "keyspace filtering - failure",
			keyspace: "unknown",
			sql: []string{
				"update database_instance set gtid_errant = '729a4cc4-8680-11ed-a104-47706090afbd:1' where alias = 'zone1-0000000112'",
			},
			instancesRequired: nil,
		}, {
			name:     "shard filtering - success",
			keyspace: "ks",
			shard:    "0",
			sql: []string{
				"update database_instance set gtid_errant = '729a4cc4-8680-11ed-a104-47706090afbd:1' where alias = 'zone1-0000000112'",
			},
			instancesRequired: []string{"zone1-0000000112"},
		}, {
			name:     "shard filtering - failure",
			keyspace: "ks",
			shard:    "unknown",
			sql: []string{
				"update database_instance set gtid_errant = '729a4cc4-8680-11ed-a104-47706090afbd:1' where alias = 'zone1-0000000112'",
			},
			instancesRequired: nil,
		},
	}

	// We need to set InstancePollSeconds to a large value otherwise all the instances are reported as having problems since their last_checked is very old.
	// Setting this value to a hundred years, we ensure that this test doesn't fail with this issue for the next hundred years.
	oldVal := config.GetInstancePollTime()
	defer func() {
		config.SetInstancePollTime(oldVal)
	}()
	config.SetInstancePollTime(60 * 60 * 24 * 365 * 100 * time.Second)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Each test should clear the database. The easiest way to do that is to run all the initialization commands again
			defer func() {
				db.ClearVTOrcDatabase()
			}()

			for _, query := range append(initialSQL, tt.sql...) {
				_, err := db.ExecVTOrc(query)
				require.NoError(t, err)
			}

			instances, err := ReadInstancesWithErrantGTIds(tt.keyspace, tt.shard)
			require.NoError(t, err)
			tabletAliases := make([]string, 0, len(instances))
			for _, instance := range instances {
				tabletAliases = append(tabletAliases, topoproto.TabletAliasString(instance.InstanceAlias))
			}
			require.ElementsMatch(t, tabletAliases, tt.instancesRequired)
		})
	}
}

// TestReadInstanceAllFields tests that we read all the fields for a specific instance.
func TestReadInstanceAllFields(t *testing.T) {
	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	wantInstance := &Instance{
		Hostname:                     "localhost",
		Port:                         6711,
		InstanceAlias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		TabletType:                   topodatapb.TabletType_REPLICA,
		Cell:                         "zone1",
		ServerID:                     1094500338,
		ServerUUID:                   "729a5138-8680-11ed-acf8-d6b0ef9f4eaa",
		Version:                      "8.0.31",
		VersionComment:               "Homebrew",
		FlavorName:                   "MySQL",
		ReadOnly:                     true,
		BinlogFormat:                 "ROW",
		BinlogRowImage:               "FULL",
		LogBinEnabled:                true,
		LogReplicationUpdatesEnabled: true,
		SelfBinlogCoordinates: BinlogCoordinates{
			LogFile: "vt-0000000100-bin.000001",
			LogPos:  15963,
		},
		SourceHost:                 "localhost",
		SourcePort:                 6714,
		SourceUUID:                 "729a4cc4-8680-11ed-a104-47706090afbd",
		AncestryUUID:               "729a4cc4-8680-11ed-a104-47706090afbd,729a5138-8680-11ed-acf8-d6b0ef9f4eaa",
		ReplicaNetTimeout:          8,
		HeartbeatInterval:          4,
		ReplicationSQLThreadRuning: true,
		ReplicationIOThreadRuning:  true,
		ReplicationSQLThreadState:  ReplicationThreadStateRunning,
		ReplicationIOThreadState:   ReplicationThreadStateRunning,
		HasReplicationFilters:      false,
		GTIDMode:                   "ON",
		SupportsOracleGTID:         true,
		UsingOracleGTID:            true,
		ReadBinlogCoordinates: BinlogCoordinates{
			LogFile: "vt-0000000101-bin.000001",
			LogPos:  15583,
		},
		ExecBinlogCoordinates: BinlogCoordinates{
			LogFile: "vt-0000000101-bin.000001",
			LogPos:  15583,
		},
		IsDetached: false,
		RelaylogCoordinates: BinlogCoordinates{
			LogFile: "vt-0000000100-relay-bin.000002",
			LogPos:  15815,
			Type:    RelayLog,
		},
		LastSQLError: "",
		LastIOError:  "",
		SecondsBehindPrimary: sql.NullInt64{
			Valid: true,
		},
		SQLDelay:               0,
		ExecutedGtidSet:        "729a4cc4-8680-11ed-a104-47706090afbd:1-54",
		GtidPurged:             "",
		GtidErrant:             "",
		primaryExecutedGtidSet: "",
		ReplicationLagSeconds: sql.NullInt64{
			Valid: true,
		},
		ReplicationDepth:                   1,
		IsCoPrimary:                        false,
		HasReplicationCredentials:          true,
		SemiSyncEnforced:                   false,
		SemiSyncPrimaryEnabled:             false,
		SemiSyncReplicaEnabled:             true,
		SemiSyncPrimaryTimeout:             1000000000000000000,
		SemiSyncPrimaryWaitForReplicaCount: 1,
		SemiSyncPrimaryStatus:              false,
		SemiSyncPrimaryClients:             0,
		SemiSyncReplicaStatus:              true,
		SemiSyncBlocked:                    false,
		LastSeenTimestamp:                  "2022-12-28T07:26:04Z",
		IsLastCheckValid:                   true,
		IsUpToDate:                         false,
		IsRecentlyChecked:                  false,
		SecondsSinceLastSeen:               sql.NullInt64{},
		StalledDisk:                        false,
		AllowTLS:                           false,
		Problems:                           nil,
		LastDiscoveryLatency:               0,
	}

	instance, found, err := ReadInstance(&topodatapb.TabletAlias{Cell: "zone1", Uid: 100})
	require.NoError(t, err)
	require.True(t, found)
	instance.SecondsSinceLastSeen = sql.NullInt64{}
	instance.Problems = nil
	instance.LastDiscoveryLatency = 0
	require.Equal(t, wantInstance, instance)
}

// TestReadInstancesByCondition is used to test the functionality of readInstancesByCondition and verify its failure modes and successes.
func TestReadInstancesByCondition(t *testing.T) {
	tests := []struct {
		name              string
		condition         string
		args              []any
		sort              string
		instancesRequired []string
	}{
		{
			name:              "All instances with no sort",
			condition:         "1=1",
			instancesRequired: []string{"zone1-0000000100", "zone1-0000000101", "zone1-0000000112", "zone2-0000000200"},
		}, {
			name:              "Filtering by replication_depth",
			condition:         "replication_depth=1",
			instancesRequired: []string{"zone1-0000000100", "zone1-0000000112", "zone2-0000000200"},
		}, {
			name:              "Filtering by exact alias",
			condition:         "alias='zone1-0000000100'",
			instancesRequired: []string{"zone1-0000000100"},
		}, {
			name:      "No qualifying tablets",
			condition: "replication_depth=15",
		}, {
			name:              "Replica net timeout being 8",
			condition:         "replica_net_timeout=8",
			sort:              "alias asc",
			instancesRequired: []string{"zone1-0000000100", "zone1-0000000112", "zone2-0000000200"},
		}, {
			name:              "heartbeat interval being 4",
			condition:         "heartbeat_interval=4.0",
			sort:              "alias asc",
			instancesRequired: []string{"zone1-0000000100", "zone1-0000000112", "zone2-0000000200"},
		}, {
			name:              "tablet type is primary",
			condition:         "database_instance.tablet_type=1",
			sort:              "alias asc",
			instancesRequired: []string{"zone1-0000000101"},
		},
	}

	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instances, err := readInstancesByCondition(tt.condition, tt.args, tt.sort)
			require.NoError(t, err)
			var tabletAliases []string
			for _, instance := range instances {
				tabletAliases = append(tabletAliases, topoproto.TabletAliasString(instance.InstanceAlias))
			}
			require.Equal(t, tt.instancesRequired, tabletAliases)
		})
	}
}

// TestReadOutdatedInstances is used to test the functionality of ReadOutdatedInstances and verify its failure modes and successes.
func TestReadOutdatedInstances(t *testing.T) {
	// The test is intended to be used as follows. The initial data is stored into the database. Following this, some specific queries are run that each individual test specifies to get the desired state.
	tests := []struct {
		name              string
		sql               []string
		instancesRequired []string
	}{
		{
			name:              "No problems",
			sql:               []string{"update database_instance set last_checked = DATETIME('now')"},
			instancesRequired: []string{},
		}, {
			name: "One instance is outdated",
			sql: []string{
				"update database_instance set last_checked = DATETIME('now')",
				"update database_instance set last_checked = DATETIME('now', '-1 hour') where alias = 'zone1-0000000100'",
			},
			instancesRequired: []string{"zone1-0000000100"},
		}, {
			name: "One instance doesn't have myql data",
			sql: []string{
				"update database_instance set last_checked = DATETIME('now')",
				`INSERT INTO vitess_tablet VALUES('zone1-0000000103','localhost',7706,'ks','0','zone1',2,'0001-01-01 00:00:00+00:00','');`,
			},
			instancesRequired: []string{"zone1-0000000103"},
		}, {
			name: "One instance doesn't have myql data and one is outdated",
			sql: []string{
				"update database_instance set last_checked = DATETIME('now')",
				"update database_instance set last_checked = DATETIME('now', '-1 hour') where alias = 'zone1-0000000100'",
				`INSERT INTO vitess_tablet VALUES('zone1-0000000103','localhost',7706,'ks','0','zone1',2,'0001-01-01 00:00:00+00:00','');`,
			},
			instancesRequired: []string{"zone1-0000000100", "zone1-0000000103"},
		},
	}

	// Ensure the forgetAliases cache is initialized before overriding it.
	InitializeForgetAliasesCache()

	// We are setting InstancePollSeconds to 59 minutes, just for the test.
	oldVal := config.GetInstancePollTime()
	oldCache := forgetAliases
	defer func() {
		forgetAliases = oldCache
		config.SetInstancePollTime(oldVal)
	}()
	config.SetInstancePollTime(60 * 25 * time.Second)
	forgetAliases = cache.New(time.Minute, time.Minute)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Each test should clear the database. The easiest way to do that is to run all the initialization commands again
			defer func() {
				db.ClearVTOrcDatabase()
			}()

			for _, query := range append(initialSQL, tt.sql...) {
				_, err := db.ExecVTOrc(query)
				require.NoError(t, err)
			}

			tabletAliases, err := ReadOutdatedInstances()

			errInDataCollection := db.QueryVTOrcRowsMap(`select alias,
last_checked,
last_attempted_check,
ROUND((JULIANDAY(DATETIME('now')) - JULIANDAY(last_checked)) * 86400) AS difference,
last_attempted_check <= last_checked as use1,
last_checked < DATETIME('now', '-1500 second') as is_outdated1,
last_checked < DATETIME('now', '-3000 second') as is_outdated2
from database_instance`, func(rowMap sqlutils.RowMap) error {
				log.Error(fmt.Sprintf("Row in database_instance - %+v", rowMap))
				return nil
			})
			require.NoError(t, errInDataCollection)
			require.NoError(t, err)
			tabletAliasStrings := make([]string, 0, len(tabletAliases))
			for _, tabletAlias := range tabletAliases {
				tabletAliasStrings = append(tabletAliasStrings, topoproto.TabletAliasString(tabletAlias))
			}
			require.Equal(t, tt.instancesRequired, tabletAliasStrings)
		})
	}
}

// TestUpdateInstanceLastChecked is used to test the functionality of UpdateInstanceLastChecked and verify its failure modes and successes.
func TestUpdateInstanceLastChecked(t *testing.T) {
	tests := []struct {
		name             string
		tabletAlias      *topodatapb.TabletAlias
		partialSuccess   bool
		stalledDisk      bool
		conditionToCheck string
	}{
		{
			name:             "Verify updated last checked",
			tabletAlias:      &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			partialSuccess:   false,
			stalledDisk:      false,
			conditionToCheck: "last_checked >= DATETIME('now', '-30 second') and last_check_partial_success = false and is_disk_stalled = false",
		}, {
			name:             "Verify partial success",
			tabletAlias:      &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			partialSuccess:   true,
			stalledDisk:      false,
			conditionToCheck: "last_checked >= datetime('now', '-30 second') and last_check_partial_success = true and is_disk_stalled = false",
		}, {
			name:             "Verify stalled disk",
			tabletAlias:      &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			partialSuccess:   false,
			stalledDisk:      true,
			conditionToCheck: "last_checked >= DATETIME('now', '-30 second') and last_check_partial_success = false and is_disk_stalled = true",
		}, {
			name:           "Verify no error on nil tablet",
			tabletAlias:    nil,
			partialSuccess: true,
			stalledDisk:    true,
		},
	}

	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := UpdateInstanceLastChecked(tt.tabletAlias, tt.partialSuccess, tt.stalledDisk)
			require.NoError(t, err)

			if tt.conditionToCheck != "" {
				// Verify the instance we just updated satisfies the condition specified.
				instances, err := readInstancesByCondition(tt.conditionToCheck, nil, "")
				require.NoError(t, err)
				var tabletAliases []*topodatapb.TabletAlias
				for _, instance := range instances {
					tabletAliases = append(tabletAliases, instance.InstanceAlias)
				}
				require.Contains(t, tabletAliases, tt.tabletAlias)
			}
		})
	}
}

// UpdateInstanceLastAttemptedCheck is used to test the functionality of UpdateInstanceLastAttemptedCheck and verify its failure modes and successes.
func TestUpdateInstanceLastAttemptedCheck(t *testing.T) {
	tests := []struct {
		name             string
		tabletAlias      *topodatapb.TabletAlias
		conditionToCheck string
	}{
		{
			name:             "Verify updated last checked",
			tabletAlias:      &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			conditionToCheck: "last_attempted_check >= DATETIME('now', '-30 second')",
		}, {
			name:        "Verify no error on nil tablet",
			tabletAlias: nil,
		},
	}

	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := UpdateInstanceLastAttemptedCheck(tt.tabletAlias)
			require.NoError(t, err)

			if tt.conditionToCheck != "" {
				// Verify the instance we just updated satisfies the condition specified.
				instances, err := readInstancesByCondition(tt.conditionToCheck, nil, "")
				require.NoError(t, err)
				var tabletAliases []*topodatapb.TabletAlias
				for _, instance := range instances {
					tabletAliases = append(tabletAliases, instance.InstanceAlias)
				}
				require.Contains(t, tabletAliases, tt.tabletAlias)
			}
		})
	}
}

// TestForgetInstanceAndInstanceIsForgotten tests the functionality of ForgetInstance and InstanceIsForgotten together.
func TestForgetInstanceAndInstanceIsForgotten(t *testing.T) {
	tests := []struct {
		name              string
		tabletAlias       *topodatapb.TabletAlias
		errExpected       string
		instanceForgotten bool
		tabletsExpected   []*topodatapb.TabletAlias
	}{
		{
			name:              "Empty tabletAlias",
			tabletAlias:       nil,
			errExpected:       "ForgetInstance(): empty tabletAlias",
			instanceForgotten: false,
			tabletsExpected: []*topodatapb.TabletAlias{
				{Cell: "zone1", Uid: 100},
				{Cell: "zone1", Uid: 101},
				{Cell: "zone1", Uid: 112},
				{Cell: "zone2", Uid: 200},
			},
		}, {
			name:              "Success",
			tabletAlias:       &topodatapb.TabletAlias{Cell: "zone1", Uid: 112},
			instanceForgotten: true,
			tabletsExpected: []*topodatapb.TabletAlias{
				{Cell: "zone1", Uid: 100},
				{Cell: "zone1", Uid: 101},
				{Cell: "zone2", Uid: 200},
			},
		},
	}

	// Ensure the forgetAliases cache is initialized before overriding it.
	InitializeForgetAliasesCache()

	oldCache := forgetAliases
	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		forgetAliases = oldCache
		currentErrantGTIDCount.ResetAll()
		db.ClearVTOrcDatabase()
	}()
	forgetAliases = cache.New(time.Minute, time.Minute)

	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var alias string
			if tt.tabletAlias != nil {
				alias = topoproto.TabletAliasString(tt.tabletAlias)
				// Seed the gauge so we can tell a delete apart from never having been set.
				currentErrantGTIDCount.Set(alias, 1)
			}
			err := ForgetInstance(tt.tabletAlias)
			if tt.errExpected != "" {
				require.EqualError(t, err, tt.errExpected)
			} else {
				require.NoError(t, err)
			}
			isForgotten := InstanceIsForgotten(tt.tabletAlias)
			require.Equal(t, tt.instanceForgotten, isForgotten)

			if tt.tabletAlias != nil {
				_, ok := currentErrantGTIDCount.Counts()[alias]
				require.False(t, ok, "forgetting a tablet should delete its errant GTID series")
			}

			instances, err := readInstancesByCondition("1=1", nil, "")
			require.NoError(t, err)
			tabletAliases := make([]*topodatapb.TabletAlias, 0, len(instances))
			for _, instance := range instances {
				tabletAliases = append(tabletAliases, instance.InstanceAlias)
			}
			require.Equal(t, tt.tabletsExpected, tabletAliases)
		})
	}
}

func TestGetDatabaseState(t *testing.T) {
	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()

	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	ds, err := GetDatabaseState()
	require.NoError(t, err)
	require.Contains(t, ds, `"alias": "zone1-0000000112"`)
}

func TestExpireTableData(t *testing.T) {
	oldVal := config.GetAuditPurgeDays()
	config.SetAuditPurgeDays(10)
	defer func() {
		config.SetAuditPurgeDays(oldVal)
	}()

	tests := []struct {
		name             string
		tableName        string
		insertQuery      string
		timestampColumn  string
		expectedRowCount int
	}{
		{
			name:             "ExpireAudit",
			tableName:        "audit",
			timestampColumn:  "audit_timestamp",
			expectedRowCount: 1,
			insertQuery: `INSERT INTO audit (audit_id, audit_timestamp, audit_type, alias, message, keyspace, shard) VALUES
(1, DATETIME('now', '-50 DAY'), 'a','a','a','a','a'),
(2, DATETIME('now', '-5 DAY'), 'a','a','a','a','a')`,
		},
		{
			name:             "ExpireRecoveryDetectionHistory",
			tableName:        "recovery_detection",
			timestampColumn:  "detection_timestamp",
			expectedRowCount: 2,
			insertQuery: `INSERT INTO recovery_detection (detection_id, detection_timestamp, alias, analysis, keyspace, shard) VALUES
(1, DATETIME('now', '-3 DAY'),'alias1','a','a','a'),
(2, DATETIME('now', '-5 DAY'),'alias2','a','a','a'),
(3, DATETIME('now', '-15 DAY'),'alias3','a','a','a')`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
			defer func() {
				db.ClearVTOrcDatabase()
			}()
			_, err := db.ExecVTOrc(tt.insertQuery)
			require.NoError(t, err)

			err = ExpireTableData(tt.tableName, tt.timestampColumn)
			require.NoError(t, err)

			rowsCount := 0
			err = db.QueryVTOrc(`select * from `+tt.tableName, nil, func(rowMap sqlutils.RowMap) error {
				rowsCount++
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, tt.expectedRowCount, rowsCount)
		})
	}
}

func TestDetectErrantGTIDs(t *testing.T) {
	keyspaceName := "ks"
	shardName := "0"
	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone-1",
			Uid:  100,
		},
		Keyspace: keyspaceName,
		Shard:    shardName,
	}
	primaryTablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone-1",
			Uid:  101,
		},
		Keyspace: keyspaceName,
		Shard:    shardName,
		Type:     topodatapb.TabletType_PRIMARY,

		MysqlHostname: "primary-host",
		MysqlPort:     6714,
	}

	tests := []struct {
		name            string
		instance        *Instance
		primaryInstance *Instance
		wantErr         bool
		wantErrantGTID  string
	}{
		{
			name: "No errant GTIDs",
			instance: &Instance{
				ExecutedGtidSet:        "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10539,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34",
				primaryExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10591,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34",
				AncestryUUID:           "316d193c-70e5-11e5-adb2-ecf4bb2262ff,230ea8ea-81e3-11e4-972a-e25ec4bd140a",
				ServerUUID:             "316d193c-70e5-11e5-adb2-ecf4bb2262ff",
				SourceUUID:             "230ea8ea-81e3-11e4-972a-e25ec4bd140a",
			},
		},
		{
			name: "Errant GTIDs on replica",
			instance: &Instance{
				ExecutedGtidSet:        "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10539,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:34",
				primaryExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10591,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34",
				AncestryUUID:           "316d193c-70e5-11e5-adb2-ecf4bb2262ff,230ea8ea-81e3-11e4-972a-e25ec4bd140a",
				ServerUUID:             "316d193c-70e5-11e5-adb2-ecf4bb2262ff",
				SourceUUID:             "230ea8ea-81e3-11e4-972a-e25ec4bd140a",
			},
			wantErrantGTID: "316d193c-70e5-11e5-adb2-ecf4bb2262ff:34",
		},
		{
			name: "No errant GTIDs on old primary",
			instance: &Instance{
				ExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10539,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:1-341",
				AncestryUUID:    "316d193c-70e5-11e5-adb2-ecf4bb2262ff",
				ServerUUID:      "316d193c-70e5-11e5-adb2-ecf4bb2262ff",
			},
			primaryInstance: &Instance{
				SourceHost:      "",
				ExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10589,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:1-341",
			},
		},
		{
			name: "Errant GTIDs on old primary",
			instance: &Instance{
				ExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10539,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:1-342",
				AncestryUUID:    "316d193c-70e5-11e5-adb2-ecf4bb2262ff",
				ServerUUID:      "316d193c-70e5-11e5-adb2-ecf4bb2262ff",
			},
			primaryInstance: &Instance{
				SourceHost:      "",
				ExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10589,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:1-341",
				Hostname:        primaryTablet.MysqlHostname,
				Port:            int(primaryTablet.MysqlPort),
			},
			wantErrantGTID: "316d193c-70e5-11e5-adb2-ecf4bb2262ff:342",
		},
		{
			name: "Old information for new primary",
			instance: &Instance{
				ExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10539,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:1-342",
				AncestryUUID:    "316d193c-70e5-11e5-adb2-ecf4bb2262ff",
				ServerUUID:      "316d193c-70e5-11e5-adb2-ecf4bb2262ff",
			},
			primaryInstance: &Instance{
				SourceHost:      "localhost",
				ExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10539,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:1-311",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
			defer func() {
				db.ClearVTOrcDatabase()
			}()
			db.ClearVTOrcDatabase()

			// Save shard record for the primary tablet.
			err := SaveShard(topo.NewShardInfo(keyspaceName, shardName, &topodatapb.Shard{
				PrimaryAlias: primaryTablet.Alias,
			}, nil))
			require.NoError(t, err)

			if tt.primaryInstance != nil {
				tt.primaryInstance.InstanceAlias = primaryTablet.Alias
				err = SaveTablet(primaryTablet)
				require.NoError(t, err)
				err = WriteInstance(tt.primaryInstance, true, nil)
				require.NoError(t, err)
			}

			tt.instance.InstanceAlias = tablet.Alias
			err = detectErrantGTIDs(tt.instance, tablet)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantErrantGTID, tt.instance.GtidErrant)
		})
	}
}

// TestDetectErrantGTIDsWithWrongPrimarySource ensures that errant GTIDs are
// detected by comparing against the shard primary when a replica is pointed at
// a different source.
func TestDetectErrantGTIDsWithWrongPrimarySource(t *testing.T) {
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	db.ClearVTOrcDatabase()

	keyspaceName := "ks"
	shardName := "0"

	primaryUUID := "a5ce8e8a-4e56-11ef-9f7d-92339a7d9f6c"
	wrongPrimaryUUID := "bb1db5f6-4e56-11ef-8bda-3ae65c7f7f5e"
	replicaUUID := "cc946b58-4e56-11ef-9e6f-3e527c1a9e9d"

	primaryTablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone-1",
			Uid:  101,
		},
		Keyspace: keyspaceName,
		Shard:    shardName,
		Type:     topodatapb.TabletType_PRIMARY,

		MysqlHostname: "primary-host",
		MysqlPort:     6714,
	}

	replicaTablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone-1",
			Uid:  100,
		},
		Keyspace: keyspaceName,
		Shard:    shardName,
	}

	err := SaveShard(topo.NewShardInfo(keyspaceName, shardName, &topodatapb.Shard{
		PrimaryAlias: primaryTablet.Alias,
	}, nil))
	require.NoError(t, err)

	err = SaveTablet(primaryTablet)
	require.NoError(t, err)

	// Create the real shard primary instance and give it a GTID set that does
	// not include the replica UUID. This represents the authoritative primary.
	primaryInstance := &Instance{
		InstanceAlias:   primaryTablet.Alias,
		Hostname:        "primary-host",
		Port:            6714,
		SourceHost:      "",
		ExecutedGtidSet: primaryUUID + ":1-10",
		ServerUUID:      primaryUUID,
	}

	err = WriteInstance(primaryInstance, true, nil)
	require.NoError(t, err)

	// Create a wrong primary instance that contains the replica UUID in its
	// executed GTID set. This masks errant GTIDs if the replica uses it for
	// comparison
	wrongPrimaryInstance := &Instance{
		InstanceAlias:   &topodatapb.TabletAlias{Cell: "zone-1", Uid: 102},
		Hostname:        "wrong-primary",
		Port:            6720,
		SourceHost:      "",
		ExecutedGtidSet: fmt.Sprintf("%s:1-10,%s:1-5", wrongPrimaryUUID, replicaUUID),
		ServerUUID:      wrongPrimaryUUID,
		AncestryUUID:    wrongPrimaryUUID,
	}

	err = WriteInstance(wrongPrimaryInstance, true, nil)
	require.NoError(t, err)

	// Create a replica instance that is pointed at the wrong primary. The replica
	// contains errant GTIDs that should be caught.
	replicaInstance := &Instance{
		InstanceAlias:   replicaTablet.Alias,
		Hostname:        "replica-host",
		Port:            6711,
		SourceHost:      wrongPrimaryInstance.Hostname,
		SourcePort:      wrongPrimaryInstance.Port,
		SourceUUID:      wrongPrimaryInstance.ServerUUID,
		ExecutedGtidSet: fmt.Sprintf("%s:1-10,%s:1-5", wrongPrimaryUUID, replicaUUID),
		ServerUUID:      replicaUUID,
	}

	err = ReadInstanceClusterAttributes(replicaInstance)
	require.NoError(t, err)
	require.Equal(t, wrongPrimaryInstance.ExecutedGtidSet, replicaInstance.primaryExecutedGtidSet)
	require.Equal(t, wrongPrimaryInstance.AncestryUUID, replicaInstance.AncestryUUID)

	// Run errant GTID detection. We should find some.
	err = detectErrantGTIDs(replicaInstance, replicaTablet)
	require.NoError(t, err)

	// The replica's own UUID entries should be reported as errant because the
	// real shard primary does not include them.
	require.Equal(t, replicaUUID+":1-5", replicaInstance.GtidErrant)
}

// TestPrimaryErrantGTIDs tests that we don't run Errant GTID detection on the primary tablet itself!
func TestPrimaryErrantGTIDs(t *testing.T) {
	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	db.ClearVTOrcDatabase()
	keyspaceName := "ks"
	shardName := "0"
	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone-1",
			Uid:  100,
		},
		Keyspace: keyspaceName,
		Shard:    shardName,
	}
	instance := &Instance{
		SourceHost:      "",
		ExecutedGtidSet: "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10589,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:1-341",
		InstanceAlias:   tablet.Alias,
	}

	// Save shard record for the primary tablet.
	err := SaveShard(topo.NewShardInfo(keyspaceName, shardName, &topodatapb.Shard{
		PrimaryAlias: tablet.Alias,
	}, nil))
	require.NoError(t, err)

	// Store the tablet record and the instance.
	err = SaveTablet(tablet)
	require.NoError(t, err)
	err = WriteInstance(instance, true, nil)
	require.NoError(t, err)

	// After this if we read a new information for the record that updates its
	// gtid set further, we shouldn't be detecting errant GTIDs on it since it is the primary!
	// We shouldn't be comparing it with a previous version of itself!
	instance.ExecutedGtidSet = "230ea8ea-81e3-11e4-972a-e25ec4bd140a:1-10589,8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-34,316d193c-70e5-11e5-adb2-ecf4bb2262ff:1-351"
	err = detectErrantGTIDs(instance, tablet)
	require.NoError(t, err)
	require.Empty(t, instance.GtidErrant)
}

// TestReadTopologyInstanceRecordsObserverTypeFromFullStatus verifies that the shard-peer
// observer type stored for quorum comes from the tablet's current self-reported
// FullStatus.TabletType, not VTOrc's topo snapshot (tablet.Type), which can lag during
// promotions/demotions. Here the topo says PRIMARY (stale) while FullStatus reports REPLICA;
// quorum evaluation must count the observer as a REPLICA (a PRIMARY-typed observer is skipped),
// so without the fix the observer would be dropped and the verdict would be no-quorum.
func TestReadTopologyInstanceRecordsObserverTypeFromFullStatus(t *testing.T) {
	_, err := db.OpenVTOrc()
	require.NoError(t, err)
	t.Cleanup(db.ClearVTOrcDatabase)
	resetShardPeerHealth()
	t.Cleanup(resetShardPeerHealth)

	oldTmc := tmc
	t.Cleanup(func() { tmc = oldTmc })

	now := time.Now()
	primary := alias(100)
	observerAlias := alias(101)

	require.NoError(t, SaveTablet(&topodatapb.Tablet{
		Alias:         observerAlias,
		Hostname:      "localhost",
		MysqlHostname: "localhost",
		MysqlPort:     17101,
		Keyspace:      "ks",
		Shard:         "0",
		Type:          topodatapb.TabletType_PRIMARY, // stale topo type
	}))

	tmc = &testutil.TabletManagerClient{
		FullStatusResult: &replicationdatapb.FullStatus{
			TabletType:      topodatapb.TabletType_REPLICA, // current self-reported type
			ShardPeerHealth: reportFor(primary, 5, 0, now),
		},
	}

	latency := stopwatch.NewNamedStopwatch()
	require.NoError(t, latency.AddMany([]string{"backend", "instance", "total"}))
	// ReadTopologyInstance need not fully succeed against this minimal FullStatus; the
	// shard-peer recording happens early in the read, which is what we assert on.
	_, _ = ReadTopologyInstanceBufferable(observerAlias, latency)

	opts := QuorumOptions{FailureThreshold: 3, Freshness: 5 * time.Second, Fraction: 1.0, MinObservers: 1}
	r := EvaluatePrimaryQuorum(primary, "ks", "0", 1, opts, time.Now())
	require.Len(t, r.Observers, 1)
	assert.Equal(t, "REPLICA", r.Observers[0].TabletType)
	assert.Equal(t, 1, r.TotalObservers)
	assert.True(t, r.Down, "a fresh REPLICA observer reporting the primary down yields a quorum-down verdict")
}

// TestErrantGTIDCountGaugeIsResetWhenResolved verifies that the per-tablet
// CurrentErrantGTIDCount gauge is reset to 0 when errant GTIDs are reconciled
// on a subsequent poll. Live polled tablets keep reporting 0 so `== 0`
// alerts keep working; only forgotten tablets lose their series
// (https://github.com/vitessio/vitess/issues/20258).
func TestErrantGTIDCountGaugeIsResetWhenResolved(t *testing.T) {
	defer func() {
		db.ClearVTOrcDatabase()
		currentErrantGTIDCount.ResetAll()
	}()
	db.ClearVTOrcDatabase()
	currentErrantGTIDCount.ResetAll()

	keyspaceName := "ks"
	shardName := "0"
	primaryUUID := "230ea8ea-81e3-11e4-972a-e25ec4bd140a"
	replicaUUID := "316d193c-70e5-11e5-adb2-ecf4bb2262ff"

	primaryTablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone-1", Uid: 101},
		Keyspace: keyspaceName,
		Shard:    shardName,
		Type:     topodatapb.TabletType_PRIMARY,
	}
	replicaTablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone-1", Uid: 100},
		Keyspace: keyspaceName,
		Shard:    shardName,
	}
	replicaAlias := topoproto.TabletAliasString(replicaTablet.Alias)

	require.NoError(t, SaveShard(topo.NewShardInfo(keyspaceName, shardName, &topodatapb.Shard{
		PrimaryAlias: primaryTablet.Alias,
	}, nil)))

	// First poll: the replica has an errant GTID under its own UUID.
	replicaInstance := &Instance{
		InstanceAlias:          replicaTablet.Alias,
		ServerUUID:             replicaUUID,
		SourceUUID:             primaryUUID,
		AncestryUUID:           replicaUUID + "," + primaryUUID,
		ExecutedGtidSet:        primaryUUID + ":1-100," + replicaUUID + ":1",
		primaryExecutedGtidSet: primaryUUID + ":1-100",
	}
	require.NoError(t, detectErrantGTIDs(replicaInstance, replicaTablet))
	require.Equal(t, replicaUUID+":1", replicaInstance.GtidErrant)
	require.EqualValues(t, 1, currentErrantGTIDCount.Counts()[replicaAlias],
		"gauge should be 1 after a single errant GTID is detected")

	// Second poll: the errant GTID has been reconciled (e.g., via the
	// empty-transaction injection technique on the primary), so the primary's
	// executed GTID set now also includes the replica UUID range.
	replicaInstance.primaryExecutedGtidSet = primaryUUID + ":1-100," + replicaUUID + ":1"
	require.NoError(t, detectErrantGTIDs(replicaInstance, replicaTablet))
	require.Empty(t, replicaInstance.GtidErrant,
		"GtidErrant should be cleared on the no-errant path so callers reusing the Instance don't see stale state")
	replicaCount, ok := currentErrantGTIDCount.Counts()[replicaAlias]
	require.True(t, ok, "gauge series must still exist for a live tablet after errant GTIDs are resolved; it must be kept at 0, not deleted")
	require.EqualValues(t, 0, replicaCount,
		"gauge should be reset to 0 after errant GTIDs are resolved")

	// Third poll: this tablet is now the shard primary. Any value left over
	// from before it was promoted must be reset to 0.
	primaryAlias := topoproto.TabletAliasString(primaryTablet.Alias)
	currentErrantGTIDCount.Set(primaryAlias, 1)
	primaryInstance := &Instance{
		InstanceAlias:   primaryTablet.Alias,
		ServerUUID:      primaryUUID,
		ExecutedGtidSet: primaryUUID + ":1-100",
	}
	require.NoError(t, detectErrantGTIDs(primaryInstance, primaryTablet))
	require.Empty(t, primaryInstance.GtidErrant)
	primaryCount, ok := currentErrantGTIDCount.Counts()[primaryAlias]
	require.True(t, ok, "gauge series must still exist for a live tablet after it is promoted to primary; it must be kept at 0, not deleted")
	require.EqualValues(t, 0, primaryCount,
		"a promoted primary should report an errant GTID count of 0")
}

// TestErrantGTIDCountGaugeNotRecreatedByInFlightPoll covers the ordering where a
// poll has already read a tablet when that tablet is forgotten: ForgetInstance
// deletes the gauge series and the poll then publishes its result. Publishing
// must not recreate the deleted series.
func TestErrantGTIDCountGaugeNotRecreatedByInFlightPoll(t *testing.T) {
	InitializeForgetAliasesCache()

	replicaTablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 112},
		Keyspace: "ks",
		Shard:    "0",
	}
	primaryTablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
		Keyspace: "ks",
		Shard:    "0",
	}
	replicaAlias := topoproto.TabletAliasString(replicaTablet.Alias)
	primaryAlias := topoproto.TabletAliasString(primaryTablet.Alias)

	defer func() {
		forgetAliases.Delete(replicaAlias)
		forgetAliases.Delete(primaryAlias)
		currentErrantGTIDCount.ResetAll()
		db.ClearVTOrcDatabase()
	}()
	db.ClearVTOrcDatabase()
	currentErrantGTIDCount.ResetAll()
	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	primaryUUID := "230ea8ea-81e3-11e4-972a-e25ec4bd140a"
	replicaUUID := "316d193c-70e5-11e5-adb2-ecf4bb2262ff"
	replicaInstance := &Instance{
		InstanceAlias:          replicaTablet.Alias,
		ServerUUID:             replicaUUID,
		SourceUUID:             primaryUUID,
		AncestryUUID:           replicaUUID + "," + primaryUUID,
		ExecutedGtidSet:        primaryUUID + ":1-100," + replicaUUID + ":1",
		primaryExecutedGtidSet: primaryUUID + ":1-100",
	}

	// The tablet is deleted from the topo and forgotten while the poll is in flight.
	require.NoError(t, ForgetInstance(replicaTablet.Alias))
	// The poll now publishes the count it computed.
	require.NoError(t, detectErrantGTIDs(replicaInstance, replicaTablet))
	_, ok := currentErrantGTIDCount.Counts()[replicaAlias]
	require.False(t, ok, "a poll that finishes after ForgetInstance must not recreate the replica's gauge series")

	// Same ordering for a tablet that is (or becomes) the shard primary, which
	// takes the early-reset path and publishes 0 rather than a detected count.
	primaryInstance := &Instance{InstanceAlias: primaryTablet.Alias}
	require.NoError(t, ForgetInstance(primaryTablet.Alias))
	require.NoError(t, detectErrantGTIDs(primaryInstance, primaryTablet))
	_, ok = currentErrantGTIDCount.Counts()[primaryAlias]
	require.False(t, ok, "a poll that finishes after ForgetInstance must not recreate the primary's gauge series")
}

// TestErrantGTIDGaugeSerializesWithForgetDelete interleaves the two critical
// sections that share errantGTIDGaugeMu, mirroring
// TestUpdateDetectedProblemsGaugeSerializesWithForgetDelete in
// go/vt/vtorc/logic. The sequential coverage in
// TestErrantGTIDCountGaugeNotRecreatedByInFlightPoll passes even when either
// lock is removed, so this test checks directly that both ForgetInstance and
// setErrantGTIDCount wait for the shared mutex.
func TestErrantGTIDGaugeSerializesWithForgetDelete(t *testing.T) {
	InitializeForgetAliasesCache()

	defer func() {
		currentErrantGTIDCount.ResetAll()
		db.ClearVTOrcDatabase()
	}()
	db.ClearVTOrcDatabase()
	currentErrantGTIDCount.ResetAll()
	for _, query := range initialSQL {
		_, err := db.ExecVTOrc(query)
		require.NoError(t, err)
	}

	// Unique Uids: ForgetInstance seeds the process-wide forget cache, which
	// this test cleans up below so no forgotten state leaks into other tests.
	forgottenTablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 997},
		Keyspace: "ks",
		Shard:    "0",
	}
	stayingTablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 998},
		Keyspace: "ks",
		Shard:    "0",
	}
	forgottenAlias := topoproto.TabletAliasString(forgottenTablet.Alias)
	stayingAlias := topoproto.TabletAliasString(stayingTablet.Alias)
	t.Cleanup(func() {
		forgetAliases.Delete(forgottenAlias)
		forgetAliases.Delete(stayingAlias)
	})

	// A forget that started while the shared mutex is held must wait for it.
	// If ForgetInstance drops its lock, it completes without waiting. The
	// forget cache and the gauge delete run before ForgetInstance touches the
	// database, so the error from the absent tablet row is irrelevant here.
	errantGTIDGaugeMu.Lock()
	forgetDone := make(chan struct{})
	go func() {
		_ = ForgetInstance(forgottenTablet.Alias)
		close(forgetDone)
	}()
	select {
	case <-forgetDone:
		errantGTIDGaugeMu.Unlock()
		t.Fatal("ForgetInstance must not run while the test holds the shared mutex")
	case <-time.After(50 * time.Millisecond):
	}
	errantGTIDGaugeMu.Unlock()
	<-forgetDone

	// The forget deleted the forgotten tablet's gauge series.
	_, ok := currentErrantGTIDCount.Counts()[forgottenAlias]
	require.False(t, ok, "the forget must delete the forgotten tablet's gauge series")

	// The converse ordering: with the forget's critical section in flight, a
	// publish must wait for the mutex instead of interleaving. If
	// setErrantGTIDCount drops its lock, it completes without waiting.
	errantGTIDGaugeMu.Lock()
	setDone := make(chan struct{})
	go func() {
		setErrantGTIDCount(stayingTablet.Alias, 1)
		close(setDone)
	}()
	select {
	case <-setDone:
		errantGTIDGaugeMu.Unlock()
		t.Fatal("setErrantGTIDCount must not run while the test holds the shared mutex")
	case <-time.After(50 * time.Millisecond):
	}
	errantGTIDGaugeMu.Unlock()
	<-setDone

	// The publish took the mutex and landed its Set once the test released it.
	count, ok := currentErrantGTIDCount.Counts()[stayingAlias]
	require.True(t, ok, "setErrantGTIDCount must publish the series once it acquires the mutex")
	require.EqualValues(t, 1, count)
}

var logTestRuns atomic.Uint32

// newRunUIDOffset returns a multiple of 1000 that no earlier call returned. A
// test that checks a line logged once a minute per tablet (util.ClearToLog)
// adds it to its tablets' UIDs, so the line is logged again on each run.
func newRunUIDOffset() uint32 {
	return 1000 * logTestRuns.Add(1)
}

// TestLogReadTopologyInstanceErrorLogs checks the line logged for a failed
// instance read: the hint is its own attribute, left out when there is none.
func TestLogReadTopologyInstanceErrorLogs(t *testing.T) {
	offset := newRunUIDOffset()
	withHint := &topodatapb.TabletAlias{Cell: "zone1", Uid: 900 + offset}
	withoutHint := &topodatapb.TabletAlias{Cell: "zone1", Uid: 901 + offset}

	logs := logtest.Capture(t, slog.LevelInfo)
	err := logReadTopologyInstanceError(withHint, "ReadInstanceClusterAttributes", errors.New("read failed"))
	require.EqualError(t, err, "ReadTopologyInstance("+topoproto.TabletAliasString(withHint)+") ReadInstanceClusterAttributes: read failed")
	record := logs.Record(t, "ReadTopologyInstance failed")
	assert.Equal(t, "ERROR", record["level"])
	assert.Equal(t, topoproto.TabletAliasString(withHint), record["tablet"])
	assert.Equal(t, "ReadInstanceClusterAttributes", record["hint"])
	assert.Equal(t, "read failed", record["error"])

	logs.Reset()
	err = logReadTopologyInstanceError(withoutHint, "", errors.New("read failed"))
	require.EqualError(t, err, "ReadTopologyInstance("+topoproto.TabletAliasString(withoutHint)+"): read failed")
	record = logs.Record(t, "ReadTopologyInstance failed")
	assert.Equal(t, topoproto.TabletAliasString(withoutHint), record["tablet"])
	assert.NotContains(t, record, "hint")
	assert.Equal(t, "read failed", record["error"])
}

// TestWriteInstanceErrorLogsTablet checks that a refused write includes the
// tablet alias when available and omits it when the instance is nil.
func TestWriteInstanceErrorLogsTablet(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "zone1", Uid: 401}
	logs := logtest.Capture(t, slog.LevelInfo)

	require.NoError(t, WriteInstance(&Instance{InstanceAlias: alias}, true, errors.New("shard not found")))
	record := logs.Record(t, "writeInstance: will not update database_instance due to error")
	assert.Equal(t, "INFO", record["level"])
	assert.Equal(t, topoproto.TabletAliasString(alias), record["tablet"])
	assert.Equal(t, "shard not found", record["error"])

	logs.Reset()
	require.NoError(t, WriteInstance(nil, false, errors.New("shard not found")))
	record = logs.Record(t, "writeInstance: will not update database_instance due to error")
	assert.NotContains(t, record, "tablet")
	assert.Equal(t, "shard not found", record["error"])
}
