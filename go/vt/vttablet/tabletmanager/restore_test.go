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

package tabletmanager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vttablet/tabletservermock"

	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

func newTestTabletManager(t *testing.T) *TabletManager {
	t.Helper()
	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
		Keyspace: "testkeyspace",
		Shard:    "-80",
	}
	tm := &TabletManager{
		BatchCtx:    t.Context(),
		tabletAlias: tablet.Alias,
	}
	tm.tmState = newTMState(tm, tablet)
	return tm
}

// setupHookDir creates a temporary VTROOT with a hook script that dumps
// environment variables into the given output file.
func setupHookDir(t *testing.T) (outputFile string) {
	t.Helper()

	vtroot := t.TempDir()
	t.Setenv("VTROOT", vtroot)

	hookDir := filepath.Join(vtroot, "vthook")
	require.NoError(t, os.MkdirAll(hookDir, 0o755))

	outputFile = filepath.Join(vtroot, "hook_env_output")
	hookScript := filepath.Join(hookDir, "vttablet_restore_done")
	require.NoError(t, os.WriteFile(hookScript, []byte("#!/usr/bin/env bash\nenv > "+outputFile+"\n"), 0o755))

	return outputFile
}

func readHookOutput(t *testing.T, outputFile string) string {
	t.Helper()
	data, err := os.ReadFile(outputFile)
	require.NoError(t, err, "hook output file should exist after synchronous execution")
	return string(data)
}

func TestInvokeRestoreDoneHook_BackupEngine(t *testing.T) {
	outputFile := setupHookDir(t)
	tm := newTestTabletManager(t)

	startTime := time.Now().Add(-10 * time.Second)
	tm.invokeRestoreDoneHook(startTime, nil, "xtrabackup")

	content := readHookOutput(t, outputFile)

	assert.Contains(t, content, "TM_RESTORE_DATA_BACKUP_ENGINE=xtrabackup")
	assert.Contains(t, content, "TM_RESTORE_DATA_START_TS=")
	assert.Contains(t, content, "TM_RESTORE_DATA_STOP_TS=")
	assert.Contains(t, content, "TM_RESTORE_DATA_DURATION=")
	assert.Contains(t, content, "TABLET_ALIAS=zone1-0000000100")
	assert.Contains(t, content, "KEYSPACE=testkeyspace")
	assert.Contains(t, content, "SHARD=-80")
	assert.NotContains(t, content, "TM_RESTORE_DATA_ERROR=")
}

func TestInvokeRestoreDoneHook_EmptyBackupEngine(t *testing.T) {
	outputFile := setupHookDir(t)
	tm := newTestTabletManager(t)

	tm.invokeRestoreDoneHook(time.Now(), nil, "")

	content := readHookOutput(t, outputFile)

	assert.NotContains(t, content, "TM_RESTORE_DATA_BACKUP_ENGINE=")
}

func TestInvokeRestoreDoneHook_WithError(t *testing.T) {
	outputFile := setupHookDir(t)
	tm := newTestTabletManager(t)

	restoreErr := errors.New("restore failed: connection refused")
	tm.invokeRestoreDoneHook(time.Now(), restoreErr, "builtin")

	content := readHookOutput(t, outputFile)

	assert.Contains(t, content, "TM_RESTORE_DATA_BACKUP_ENGINE=builtin")
	assert.Contains(t, content, "TM_RESTORE_DATA_ERROR=restore failed: connection refused")
}

func TestInvokeRestoreDoneHook_ErrorWithoutBackupEngine(t *testing.T) {
	outputFile := setupHookDir(t)
	tm := newTestTabletManager(t)

	restoreErr := errors.New("no backup found")
	tm.invokeRestoreDoneHook(time.Now(), restoreErr, "")

	content := readHookOutput(t, outputFile)

	assert.Contains(t, content, "TM_RESTORE_DATA_ERROR=no backup found")
	assert.NotContains(t, content, "TM_RESTORE_DATA_BACKUP_ENGINE=")
}

func TestInvokeRestoreDoneHook_Timestamps(t *testing.T) {
	outputFile := setupHookDir(t)
	tm := newTestTabletManager(t)

	startTime := time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC)
	tm.invokeRestoreDoneHook(startTime, nil, "xtrabackup")

	content := readHookOutput(t, outputFile)

	assert.Contains(t, content, "TM_RESTORE_DATA_START_TS=2024-01-15T10:30:00Z")
	// Verify the duration is present and contains a non-zero value.
	for line := range strings.SplitSeq(content, "\n") {
		if duration, ok := strings.CutPrefix(line, "TM_RESTORE_DATA_DURATION="); ok {
			assert.NotEmpty(t, duration)
		}
	}
}

// TestStartReplicationKeepsRestoredBinlogs checks that finalization leaves the
// GTIDs to mysqlctl.Restore, which keeps restored binlogs: it never resets them.
func TestStartReplicationKeepsRestoredBinlogs(t *testing.T) {
	ts := memorytopo.NewServer(t.Context(), "cell1")
	t.Cleanup(ts.Close)
	tm := newTestTM(t, ts, 1, "ks", "0", nil)
	t.Cleanup(tm.Stop)
	fake := tm.MysqlDaemon.(*mysqlctl.FakeMysqlDaemon)
	pos, err := replication.DecodePosition("MySQL56/16b1039f-22b6-11ed-b765-0a43f95f28a3:1-10")
	require.NoError(t, err)

	// The shard has no primary, so initializeReplication returns before reparenting.
	fake.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "FAKE RESET REPLICA ALL"}
	fake.ExpectedExecuteSuperQueryCurrent = 0
	require.NoError(t, tm.startReplication(t.Context(), logutil.NewMemoryLogger(), pos, topodatapb.TabletType_REPLICA))
	assert.Equal(t, len(fake.ExpectedExecuteSuperQueryList), fake.ExpectedExecuteSuperQueryCurrent)
}

// TestRestoreManifestAttrs checks that "Restore: got a restore manifest" leaves
// out a nil error and empty positions, which main printed as <nil> and empty
// values, and logs the error when there is one.
func TestRestoreManifestAttrs(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelInfo)
	m := &mysqlctl.BackupManifest{BackupName: "2026-11-04.150000.zone1-0000000101", BackupMethod: "builtin"}

	logutil.NewConsoleLogger().Info("Restore: got a restore manifest", restoreManifestAttrs(m, nil, time.Minute)...)
	r := logs.Record(t, "Restore: got a restore manifest")
	for _, key := range []string{"error", "error_code", "position", "purged_position", "from_position", "from_backup"} {
		assert.NotContains(t, r, key)
	}

	logs.Reset()
	logutil.NewConsoleLogger().Info("Restore: got a restore manifest", restoreManifestAttrs(nil, mysqlctl.ErrNoBackup, 0)...)
	r = logs.Record(t, "Restore: got a restore manifest")
	assert.Equal(t, mysqlctl.ErrNoBackup.Error(), r["error"])
}

// TestRestoreFromBackupFallsBackOnlyWhereReplicationCatchesUp verifies that, with
// --restore-fallback-to-older-backup, a restore falls back to the next-older backup when the newest
// fails to restore only where replication catches the restored data up: in a normal keyspace whose
// shard record names another tablet as the primary, with active reparents enabled. A restore in a
// snapshot keyspace, in a shard without a primary, with active reparents disabled, in a shard whose
// record still names this tablet as the primary, or in a shard whose primary tablet record has no MySQL
// hostname or cannot be read starts no replication, so it returns the restore error.
// Where a normal keyspace has nothing to catch up to, a restore of the newest backup still stops and
// resets the replication configuration that came back with the data.
func TestRestoreFromBackupFallsBackOnlyWhereReplicationCatchesUp(t *testing.T) {
	flags := servenv.GetFlagSetFor("vttablet")
	require.NoError(t, flags.Set("restore-fallback-to-older-backup", "true"))
	t.Cleanup(func() { require.NoError(t, flags.Set("restore-fallback-to-older-backup", "false")) })

	type prepareFunc func(t *testing.T, tm *TabletManager, ts *topo.Server)
	setShardPrimary := func(t *testing.T, ts *topo.Server, primary *topodatapb.TabletAlias) {
		t.Helper()
		_, err := ts.UpdateShardFields(t.Context(), "ks", "0", func(si *topo.ShardInfo) error {
			si.PrimaryAlias = primary
			return nil
		})
		require.NoError(t, err)
	}
	shardWithoutPrimary := prepareFunc(func(t *testing.T, _ *TabletManager, ts *topo.Server) {
		setShardPrimary(t, ts, nil)
	})
	activeReparentsDisabled := prepareFunc(func(t *testing.T, _ *TabletManager, _ *topo.Server) {
		previous := mysqlctl.DisableActiveReparents
		mysqlctl.DisableActiveReparents = true
		t.Cleanup(func() { mysqlctl.DisableActiveReparents = previous })
	})
	shardRecordNamesThisTablet := prepareFunc(func(t *testing.T, tm *TabletManager, ts *topo.Server) {
		// Give the tablet a MySQL hostname, as a restarted former primary has, so that only the
		// shard record decides.
		_, err := ts.UpdateTabletFields(t.Context(), tm.Tablet().Alias, func(tablet *topodatapb.Tablet) error {
			tablet.MysqlHostname = "localhost"
			return nil
		})
		require.NoError(t, err)
		setShardPrimary(t, ts, tm.Tablet().Alias)
	})
	primaryRecordMissing := prepareFunc(func(t *testing.T, _ *TabletManager, ts *topo.Server) {
		si, err := ts.GetShard(t.Context(), "ks", "0")
		require.NoError(t, err)
		require.NoError(t, ts.DeleteTablet(t.Context(), si.PrimaryAlias))
	})
	primaryWithoutMysqlHostname := prepareFunc(func(t *testing.T, _ *TabletManager, ts *topo.Server) {
		si, err := ts.GetShard(t.Context(), "ks", "0")
		require.NoError(t, err)
		_, err = ts.UpdateTabletFields(t.Context(), si.PrimaryAlias, func(primary *topodatapb.Tablet) error {
			primary.MysqlHostname = ""
			return nil
		})
		require.NoError(t, err)
	})

	for _, tc := range []struct {
		name           string
		snapshot       bool
		prepare        prepareFunc
		restoresNewest bool
		fallsBack      bool
	}{
		{name: "normal keyspace", fallsBack: true},
		{name: "snapshot keyspace", snapshot: true},
		{name: "shard without a primary", prepare: shardWithoutPrimary},
		{name: "active reparents disabled", prepare: activeReparentsDisabled},
		{name: "shard record names this tablet as the primary", prepare: shardRecordNamesThisTablet},
		{name: "primary without a MySQL hostname", prepare: primaryWithoutMysqlHostname},
		{name: "primary tablet record cannot be read", prepare: primaryRecordMissing},
		{name: "shard without a primary, newest backup restores", prepare: shardWithoutPrimary, restoresNewest: true},
		{name: "active reparents disabled, newest backup restores", prepare: activeReparentsDisabled, restoresNewest: true},
		{name: "shard record names this tablet as the primary, newest backup restores", prepare: shardRecordNamesThisTablet, restoresNewest: true},
		{name: "primary without a MySQL hostname, newest backup restores", prepare: primaryWithoutMysqlHostname, restoresNewest: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			tm, md, ts, _ := newReplicationInitializationTM(t)
			tm.Cnf = &mysqlctl.Mycnf{DataDir: filepath.Join(t.TempDir(), "data")}
			qsc := tabletservermock.NewController()
			require.NoError(t, qsc.InitDBConfig(&querypb.Target{Keyspace: "ks", Shard: "0"}, nil, md))
			tm.QueryServiceControl = qsc
			tm.tmState.Open()
			setupHookDir(t)
			if tc.prepare != nil {
				tc.prepare(t, tm, ts)
			}

			snapshotTime := time.Now().UTC().Truncate(time.Second)
			if tc.snapshot {
				lockCtx, unlock, err := ts.LockKeyspace(ctx, "ks", "make a snapshot keyspace")
				require.NoError(t, err)
				ki, err := ts.GetKeyspace(lockCtx, "ks")
				require.NoError(t, err)
				ki.KeyspaceType = topodatapb.KeyspaceType_SNAPSHOT
				ki.BaseKeyspace = "ks"
				ki.SnapshotTime = protoutil.TimeToProto(snapshotTime)
				err = ts.UpdateKeyspace(lockCtx, ki)
				unlock(&err)
				require.NoError(t, err)
			}

			const newestName, olderName = "2026-12-27.000000.cell1-0000000009", "2026-12-26.000000.cell1-0000000009"
			manifestOf := func(backupTime time.Time, gtids string) *mysqlctl.BackupManifest {
				pos, err := replication.ParsePosition(gtidFlavor, serverUUID+":"+gtids)
				require.NoError(t, err)
				return &mysqlctl.BackupManifest{
					BackupTime: backupTime.Format(time.RFC3339), BackupMethod: "fake", Keyspace: "ks", Shard: "0",
					MySQLVersion: "8.0.32", Position: pos,
				}
			}
			manifests := map[string]*mysqlctl.BackupManifest{
				newestName: manifestOf(snapshotTime.Add(-1*time.Hour), "1-220"),
				olderName:  manifestOf(snapshotTime.Add(-25*time.Hour), "1-100"),
			}
			handleOf := func(name string) *mysqlctl.FakeBackupHandle {
				manifest, err := json.Marshal(manifests[name])
				require.NoError(t, err)
				return &mysqlctl.FakeBackupHandle{
					NameV: name, ReadOnly: true,
					ReadFileReturnF: func(context.Context, string) (io.ReadCloser, error) {
						return io.NopCloser(bytes.NewReader(manifest)), nil
					},
				}
			}
			storage := &mysqlctl.FakeBackupStorage{ListBackupsReturn: mysqlctl.FakeBackupStorageListBackupsReturn{
				BackupHandles: []backupstorage.BackupHandle{handleOf(olderName), handleOf(newestName)},
			}}
			storage.WithParamsReturn = storage
			const storageName = "fake-restore-fallback"
			previousStorage := backupstorage.BackupStorageImplementation
			backupstorage.BackupStorageMap[storageName] = storage
			backupstorage.BackupStorageImplementation = storageName
			t.Cleanup(func() {
				backupstorage.BackupStorageImplementation = previousStorage
				delete(backupstorage.BackupStorageMap, storageName)
			})

			engine := &mysqlctl.FakeBackupEngine{
				ExecuteRestoreReturnF: func(bh backupstorage.BackupHandle) mysqlctl.FakeBackupEngineExecuteRestoreReturn {
					if bh.Name() == newestName && !tc.restoresNewest {
						return mysqlctl.FakeBackupEngineExecuteRestoreReturn{Err: errors.New("read tcp: connection reset by peer")}
					}
					return mysqlctl.FakeBackupEngineExecuteRestoreReturn{Manifest: manifests[bh.Name()]}
				},
			}
			mysqlctl.BackupRestoreEngineMap["fake"] = engine
			t.Cleanup(func() { delete(mysqlctl.BackupRestoreEngineMap, "fake") })

			// The engines stop mysqld themselves; the fake engine does not.
			require.NoError(t, md.Shutdown(ctx, tm.Cnf, false, 10*time.Second))
			md.Replicating, md.IOThreadRunning = false, false
			restoredName := olderName
			if tc.restoresNewest {
				restoredName = newestName
			}
			md.SetReplicationPositionPos = manifests[restoredName].Position
			md.ExpectedExecuteSuperQueryList = []string{"FAKE RESET BINARY LOGS AND GTIDS", "FAKE SET GLOBAL gtid_purged"}
			if tc.fallsBack {
				md.ExpectedExecuteSuperQueryList = append(md.ExpectedExecuteSuperQueryList, "STOP REPLICA", "FAKE RESET REPLICA ALL", "STOP REPLICA", "FAKE SET SOURCE", "START REPLICA")
			}
			if tc.restoresNewest {
				md.ExpectedExecuteSuperQueryList = append(md.ExpectedExecuteSuperQueryList, "STOP REPLICA", "FAKE RESET REPLICA ALL")
			}

			err := tm.RestoreFromBackup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.RestoreFromBackupRequest{})
			if tc.restoresNewest {
				require.NoError(t, err)
				assert.Len(t, engine.ExecuteRestoreCalls, 1)
				require.NoError(t, md.CheckSuperQueryList())
				return
			}
			if !tc.fallsBack {
				assert.Len(t, engine.ExecuteRestoreCalls, 1)
				require.ErrorContains(t, err, "connection reset by peer")
				return
			}
			assert.Len(t, engine.ExecuteRestoreCalls, 2)
			require.NoError(t, err)
			require.NoError(t, md.CheckSuperQueryList())
		})
	}
}

// shardReadingFactory wraps a topology factory to count the reads of shard records, and to leave
// them unanswered until their context ends while hang is set.
type shardReadingFactory struct {
	topo.Factory
	reads *atomic.Int64
	hang  *atomic.Bool
}

func (f shardReadingFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	conn, err := f.Factory.Create(cell, serverAddr, root)
	if err != nil {
		return nil, err
	}
	return shardReadingConn{Conn: conn, factory: f}, nil
}

type shardReadingConn struct {
	topo.Conn
	factory shardReadingFactory
}

func (c shardReadingConn) Get(ctx context.Context, filePath string) ([]byte, topo.Version, error) {
	if strings.HasSuffix(filePath, topo.ShardFile) {
		c.factory.reads.Add(1)
		if c.factory.hang.Load() {
			<-ctx.Done()
			return nil, nil, ctx.Err()
		}
	}
	return c.Conn.Get(ctx, filePath)
}

// newTMWithShardReads returns a tablet manager in a shard with a primary, whose topology server counts
// the reads of shard records and leaves them unanswered while hang is set.
func newTMWithShardReads(t *testing.T) (tm *TabletManager, reads *atomic.Int64, hang *atomic.Bool) {
	t.Helper()
	ts, factory := memorytopo.NewServerAndFactory(t.Context(), "cell1")
	t.Cleanup(ts.Close)
	reads, hang = &atomic.Int64{}, &atomic.Bool{}
	counting, err := topo.NewWithFactory(shardReadingFactory{Factory: factory, reads: reads, hang: hang}, "", "")
	require.NoError(t, err)
	t.Cleanup(counting.Close)
	tm, _ = newReplicationInitializationTMWithServer(t, counting, 1)
	return tm, reads, hang
}

// TestExpectCatchUpAfterRestoreReadsTopologyOnlyForAFallbackRestore checks that the shard and the
// primary are read only when the restore can fall back: with --restore-fallback-to-older-backup set,
// and not for a point-in-time restore, which never falls back.
func TestExpectCatchUpAfterRestoreReadsTopologyOnlyForAFallbackRestore(t *testing.T) {
	pos, err := replication.ParsePosition(gtidFlavor, serverUUID+":1-10")
	require.NoError(t, err)
	for _, tc := range []struct {
		name         string
		flag         bool
		params       mysqlctl.RestoreParams
		wantCatchUp  bool
		wantReadsAny bool
	}{
		{name: "full backup restore", flag: true, wantCatchUp: true, wantReadsAny: true},
		{name: "flag not set", flag: false},
		{name: "restore to a position", flag: true, params: mysqlctl.RestoreParams{RestoreToPos: pos}},
		{name: "restore to a timestamp", flag: true, params: mysqlctl.RestoreParams{RestoreToTimestamp: time.Now()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := servenv.GetFlagSetFor("vttablet")
			require.NoError(t, flags.Set("restore-fallback-to-older-backup", strconv.FormatBool(tc.flag)))
			t.Cleanup(func() { require.NoError(t, flags.Set("restore-fallback-to-older-backup", "false")) })
			tm, reads, _ := newTMWithShardReads(t)
			keyspaceInfo, err := tm.TopoServer.GetKeyspace(t.Context(), "ks")
			require.NoError(t, err)
			reads.Store(0)

			catchesUp := tm.expectCatchUpAfterRestore(t.Context(), logutil.NewMemoryLogger(), keyspaceInfo, &tc.params)

			assert.Equal(t, tc.wantCatchUp, catchesUp)
			assert.Equal(t, tc.wantReadsAny, reads.Load() > 0, "reads of the shard record: %d", reads.Load())
		})
	}
}

// TestReplicationCatchesUpAfterRestoreBoundsTheShardRead checks that a topology server that does not
// answer cannot stall a restore: the read times out and counts as no catch-up.
func TestReplicationCatchesUpAfterRestoreBoundsTheShardRead(t *testing.T) {
	previous := topo.RemoteOperationTimeout
	topo.RemoteOperationTimeout = time.Second
	t.Cleanup(func() { topo.RemoteOperationTimeout = previous })
	tm, _, hang := newTMWithShardReads(t)
	keyspaceInfo, err := tm.TopoServer.GetKeyspace(t.Context(), "ks")
	require.NoError(t, err)
	hang.Store(true)

	done := make(chan bool, 1)
	go func() {
		done <- tm.replicationCatchesUpAfterRestore(t.Context(), logutil.NewMemoryLogger(), keyspaceInfo)
	}()
	select {
	case catchesUp := <-done:
		assert.False(t, catchesUp)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "replicationCatchesUpAfterRestore did not bound the shard read")
	}
}
