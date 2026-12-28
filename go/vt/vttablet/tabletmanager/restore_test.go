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
	"strings"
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
// --restore-fallback-to-older-backup, a restore in a normal keyspace falls back to the next-older
// backup when the newest fails to restore, since replication then catches the data up, and that a
// restore in a snapshot keyspace does not, since nothing would catch the data of an older backup up.
func TestRestoreFromBackupFallsBackOnlyWhereReplicationCatchesUp(t *testing.T) {
	flags := servenv.GetFlagSetFor("vttablet")
	require.NoError(t, flags.Set("restore-fallback-to-older-backup", "true"))
	t.Cleanup(func() { require.NoError(t, flags.Set("restore-fallback-to-older-backup", "false")) })

	for _, tc := range []struct {
		name         string
		snapshot     bool
		wantAttempts int
	}{
		{name: "normal keyspace", wantAttempts: 2},
		{name: "snapshot keyspace", snapshot: true, wantAttempts: 1},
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
					if bh.Name() == newestName {
						return mysqlctl.FakeBackupEngineExecuteRestoreReturn{Err: errors.New("read tcp: connection reset by peer")}
					}
					return mysqlctl.FakeBackupEngineExecuteRestoreReturn{Manifest: manifests[olderName]}
				},
			}
			mysqlctl.BackupRestoreEngineMap["fake"] = engine
			t.Cleanup(func() { delete(mysqlctl.BackupRestoreEngineMap, "fake") })

			// The engines stop mysqld themselves; the fake engine does not.
			require.NoError(t, md.Shutdown(ctx, tm.Cnf, false, 10*time.Second))
			md.Replicating, md.IOThreadRunning = false, false
			md.SetReplicationPositionPos = manifests[olderName].Position
			md.ExpectedExecuteSuperQueryList = []string{"FAKE RESET BINARY LOGS AND GTIDS", "FAKE SET GLOBAL gtid_purged"}
			if !tc.snapshot {
				md.ExpectedExecuteSuperQueryList = append(md.ExpectedExecuteSuperQueryList, "STOP REPLICA", "FAKE RESET REPLICA ALL", "STOP REPLICA", "FAKE SET SOURCE", "START REPLICA")
			}

			err := tm.RestoreFromBackup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.RestoreFromBackupRequest{})
			assert.Len(t, engine.ExecuteRestoreCalls, tc.wantAttempts)
			if tc.snapshot {
				require.ErrorContains(t, err, "connection reset by peer")
				return
			}
			require.NoError(t, err)
			require.NoError(t, md.CheckSuperQueryList())
		})
	}
}
