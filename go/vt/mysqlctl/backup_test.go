/*
Copyright 2019 The Vitess Authors.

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

package mysqlctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	"vitess.io/vitess/go/vt/vterrors"

	logutilpb "vitess.io/vitess/go/vt/proto/logutil"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const mysqlShutdownTimeout = 1 * time.Minute

// TestBackupExecutesBackupWithScopedParams tests that Backup passes
// a Scope()-ed stats to backupengine ExecuteBackup.
func TestBackupExecutesBackupWithScopedParams(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	require.NoError(t, Backup(env.ctx, env.backupParams), env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteBackupCalls, 1)
	executeBackupParams := env.backupEngine.ExecuteBackupCalls[0].BackupParams
	var executeBackupStats *backupstats.FakeStats
	for _, sr := range env.stats.ScopeReturns {
		if sr == executeBackupParams.Stats {
			executeBackupStats = sr
		}
	}
	require.Contains(t, executeBackupStats.ScopeV, backupstats.ScopeComponent)
	require.Equal(t, backupstats.BackupEngine.String(), executeBackupStats.ScopeV[backupstats.ScopeComponent])
	require.Contains(t, executeBackupStats.ScopeV, backupstats.ScopeImplementation)
	require.Equal(t, "Fake", executeBackupStats.ScopeV[backupstats.ScopeImplementation])
}

// TestBackupParamsCopy tests that Copy carries IncludeBinlogs and VerifyPosition,
// which Backup would otherwise silently drop before they reach the backup engine.
func TestBackupParamsCopy(t *testing.T) {
	called := false
	params := BackupParams{
		IncludeBinlogs: true,
		VerifyPosition: func(context.Context, replication.Position) error {
			called = true
			return nil
		},
	}
	copied := params.Copy()
	assert.True(t, copied.IncludeBinlogs)
	require.NotNil(t, copied.VerifyPosition)
	require.NoError(t, copied.VerifyPosition(t.Context(), replication.Position{}))
	assert.True(t, called)
}

// TestBackupRejectsIncludeBinlogsWithOtherEngine tests that Backup refuses
// IncludeBinlogs for a non-builtin engine before starting a backup.
func TestBackupRejectsIncludeBinlogsWithOtherEngine(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)
	env.backupParams.IncludeBinlogs = true

	err := Backup(env.ctx, env.backupParams)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
	assert.Empty(t, env.backupEngine.ExecuteBackupCalls)
}

// TestBackupNoStats tests that if BackupParams.Stats is nil, then Backup will
// pass non-nil Stats to sub-components.
func TestBackupNoStats(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)
	env.setStats(nil)

	require.NoError(t, Backup(env.ctx, env.backupParams), env.logger.Events)

	// It parameterizes the backup storage with nop stats.
	require.Len(t, env.backupStorage.WithParamsCalls, 1)
	require.Equal(t, backupstats.NoStats(), env.backupStorage.WithParamsCalls[0].Stats)
}

// TestBackupParameterizesBackupStorageWithScopedStats tests that Backup passes
// a Scope()-ed stats to BackupStorage.WithParams.
func TestBackupParameterizesBackupStorageWithScopedStats(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	require.NoError(t, Backup(env.ctx, env.backupParams), env.logger.Events)

	require.Len(t, env.backupStorage.WithParamsCalls, 1)
	var storageStats *backupstats.FakeStats
	for _, sr := range env.stats.ScopeReturns {
		if sr == env.backupStorage.WithParamsCalls[0].Stats {
			storageStats = sr
		}
	}
	require.Contains(t, storageStats.ScopeV, backupstats.ScopeComponent)
	require.Equal(t, backupstats.BackupStorage.String(), storageStats.ScopeV[backupstats.ScopeComponent])
	require.Contains(t, storageStats.ScopeV, backupstats.ScopeImplementation)
	require.Equal(t, "Fake", storageStats.ScopeV[backupstats.ScopeImplementation])
}

// TestBackupEmitsStats tests that Backup emits stats.
func TestBackupEmitsStats(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	// Force ExecuteBackup to take time so we can test stats emission.
	env.backupEngine.ExecuteBackupDuration = 1001 * time.Millisecond

	require.NoError(t, Backup(env.ctx, env.backupParams), env.logger.Events)

	require.NotZero(t, backupstats.DeprecatedBackupDurationS.Get())
	require.Empty(t, env.stats.TimedIncrementCalls)
	require.Empty(t, env.stats.ScopeV)
}

// TestBackupTriesToParameterizeBackupStorage tests that Backup tries to pass
// backupstorage.Params to backupstorage, but only if it responds to
// backupstorage.WithParams.
func TestBackupTriesToParameterizeBackupStorage(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	require.NoError(t, Backup(env.ctx, env.backupParams), env.logger.Events)

	require.Len(t, env.backupStorage.WithParamsCalls, 1)
	require.Equal(t, env.logger, env.backupStorage.WithParamsCalls[0].Logger)
	var scopedStats backupstats.Stats
	for _, sr := range env.stats.ScopeReturns {
		if sr != env.backupStorage.WithParamsCalls[0].Stats {
			continue
		}
		if scopedStats != nil {
			require.Fail(t, "backupstorage stats matches multiple scoped stats produced by parent stats")
		}
		scopedStats = sr
	}
	require.NotNil(t, scopedStats)
}

func TestFindFilesToBackupWithoutRedoLog(t *testing.T) {
	root := t.TempDir()

	// Initialize the fake mysql root directories
	innodbDataDir := path.Join(root, "innodb_data")
	innodbLogDir := path.Join(root, "innodb_log")
	dataDir := path.Join(root, "data")
	dataDbDir := path.Join(dataDir, "vt_db")
	extraDir := path.Join(dataDir, "extra_dir")
	outsideDbDir := path.Join(root, "outside_db")
	rocksdbDir := path.Join(dataDir, ".rocksdb")
	sdiOnlyDir := path.Join(dataDir, "sdi_dir")
	for _, s := range []string{innodbDataDir, innodbLogDir, dataDbDir, extraDir, outsideDbDir, rocksdbDir, sdiOnlyDir} {
		err := os.MkdirAll(s, os.ModePerm)
		require.NoErrorf(t, err, "failed to create directory %v: %v", s, err)
	}

	innodbLogFile := "innodb_log_1"

	if err := os.WriteFile(path.Join(innodbDataDir, "innodb_data_1"), []byte("innodb data 1 contents"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	err := os.WriteFile(path.Join(innodbLogDir, innodbLogFile), []byte("innodb log 1 contents"), os.ModePerm)
	require.NoErrorf(t, err, "failed to write file %s: %v", innodbLogFile, err)
	if err := os.WriteFile(path.Join(dataDbDir, "db.opt"), []byte("db opt file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	if err := os.WriteFile(path.Join(extraDir, "extra.stuff"), []byte("extra file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	if err := os.WriteFile(path.Join(outsideDbDir, "table1.frm"), []byte("frm file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	if err := os.Symlink(outsideDbDir, path.Join(dataDir, "vt_symlink")); err != nil {
		require.NoError(t, err)
	}
	if err := os.WriteFile(path.Join(rocksdbDir, "000011.sst"), []byte("rocksdb file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	if err := os.WriteFile(path.Join(sdiOnlyDir, "table1.sdi"), []byte("sdi file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}

	cnf := &Mycnf{
		InnodbDataHomeDir:     innodbDataDir,
		InnodbLogGroupHomeDir: innodbLogDir,
		DataDir:               dataDir,
	}

	result, totalSize, err := findFilesToBackup(cnf)
	require.NoError(t, err)
	sort.Sort(forTest(result))
	t.Logf("findFilesToBackup returned: %v", result)
	expected := []FileEntry{
		{
			Base: "Data",
			Name: ".rocksdb/000011.sst",
		},
		{
			Base: "Data",
			Name: "sdi_dir/table1.sdi",
		},
		{
			Base: "Data",
			Name: "vt_db/db.opt",
		},
		{
			Base: "Data",
			Name: "vt_symlink/table1.frm",
		},
		{
			Base: "InnoDBData",
			Name: "innodb_data_1",
		},
		{
			Base: "InnoDBLog",
			Name: innodbLogFile,
		},
	}
	require.Equalf(t, expected, result, "got wrong list of FileEntry %v, expected %v", result, expected)
	require.Positivef(t, totalSize, "backup size should be > 0, got %v", totalSize)
}

func TestFindFilesToBackupWithRedoLog(t *testing.T) {
	root := t.TempDir()

	// Initialize the fake mysql root directories
	innodbDataDir := path.Join(root, "innodb_data")
	innodbLogDir := path.Join(root, "innodb_log")
	dataDir := path.Join(root, "data")
	dataDbDir := path.Join(dataDir, "vt_db")
	extraDir := path.Join(dataDir, "extra_dir")
	outsideDbDir := path.Join(root, "outside_db")
	rocksdbDir := path.Join(dataDir, ".rocksdb")
	sdiOnlyDir := path.Join(dataDir, "sdi_dir")
	for _, s := range []string{innodbDataDir, innodbLogDir, dataDbDir, extraDir, outsideDbDir, rocksdbDir, sdiOnlyDir} {
		err := os.MkdirAll(s, os.ModePerm)
		require.NoErrorf(t, err, "failed to create directory %v: %v", s, err)
	}

	cnf := &Mycnf{
		InnodbDataHomeDir:     innodbDataDir,
		InnodbLogGroupHomeDir: innodbLogDir,
		DataDir:               dataDir,
	}

	os.Mkdir(path.Join(innodbLogDir, mysql.DynamicRedoLogSubdir), os.ModePerm)
	innodbLogFile := path.Join(mysql.DynamicRedoLogSubdir, "#ib_redo1")

	if err := os.WriteFile(path.Join(innodbDataDir, "innodb_data_1"), []byte("innodb data 1 contents"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	err := os.WriteFile(path.Join(innodbLogDir, innodbLogFile), []byte("innodb log 1 contents"), os.ModePerm)
	require.NoErrorf(t, err, "failed to write file %s: %v", innodbLogFile, err)
	if err := os.WriteFile(path.Join(dataDbDir, "db.opt"), []byte("db opt file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	if err := os.WriteFile(path.Join(extraDir, "extra.stuff"), []byte("extra file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	if err := os.WriteFile(path.Join(outsideDbDir, "table1.frm"), []byte("frm file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	if err := os.Symlink(outsideDbDir, path.Join(dataDir, "vt_symlink")); err != nil {
		require.NoError(t, err)
	}
	if err := os.WriteFile(path.Join(rocksdbDir, "000011.sst"), []byte("rocksdb file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}
	if err := os.WriteFile(path.Join(sdiOnlyDir, "table1.sdi"), []byte("sdi file"), os.ModePerm); err != nil {
		require.NoError(t, err)
	}

	result, totalSize, err := findFilesToBackup(cnf)
	require.NoError(t, err)
	sort.Sort(forTest(result))
	t.Logf("findFilesToBackup returned: %v", result)
	expected := []FileEntry{
		{
			Base: "Data",
			Name: ".rocksdb/000011.sst",
		},
		{
			Base: "Data",
			Name: "sdi_dir/table1.sdi",
		},
		{
			Base: "Data",
			Name: "vt_db/db.opt",
		},
		{
			Base: "Data",
			Name: "vt_symlink/table1.frm",
		},
		{
			Base: "InnoDBData",
			Name: "innodb_data_1",
		},
		{
			Base: "InnoDBLog",
			Name: innodbLogFile,
		},
	}
	require.Equalf(t, expected, result, "got wrong list of FileEntry %v, expected %v", result, expected)
	require.Positivef(t, totalSize, "backup size should be > 0, got %v", totalSize)
}

// TestRestoreEmitsStats tests that Restore emits stats.
func TestRestoreEmitsStats(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	// Force ExecuteRestore to take time so we can test stats emission.
	env.backupEngine.ExecuteRestoreDuration = 1001 * time.Millisecond

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.NotZero(t, backupstats.DeprecatedRestoreDurationS.Get())
	require.Empty(t, env.stats.TimedIncrementCalls)
	require.Empty(t, env.stats.ScopeV)
}

// TestRestoreExecutesRestoreWithScopedParams tests that Restore passes
// a Scope()-ed stats to backupengine ExecuteRestore.
func TestRestoreExecutesRestoreWithScopedParams(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
	executeRestoreParams := env.backupEngine.ExecuteRestoreCalls[0].RestoreParams
	var executeRestoreStats *backupstats.FakeStats
	for _, sr := range env.stats.ScopeReturns {
		if sr == executeRestoreParams.Stats {
			executeRestoreStats = sr
		}
	}
	require.Contains(t, executeRestoreStats.ScopeV, backupstats.ScopeComponent)
	require.Equal(t, backupstats.BackupEngine.String(), executeRestoreStats.ScopeV[backupstats.ScopeComponent])
	require.Contains(t, executeRestoreStats.ScopeV, backupstats.ScopeImplementation)
	require.Equal(t, "Fake", executeRestoreStats.ScopeV[backupstats.ScopeImplementation])
}

// TestRestoreIncrementalRejectsZeroConcurrency tests that a point-in-time
// restore with no concurrency fails before the full backup is restored. The
// builtin engine, which restores every incremental backup, rejects a zero
// concurrency, but other engines ignore it and would otherwise replace the
// tablet's data first. It also pins what the check lets through: a negative
// concurrency, which means no limit, and a restore of a full backup alone,
// which the builtin engine checks itself and other engines do not need.
func TestRestoreIncrementalRejectsZeroConcurrency(t *testing.T) {
	position := func(gtids string) replication.Position {
		return replication.MustParsePosition(replication.Mysql56FlavorID, "16b1039f-22b6-11ed-b765-0a43f95f28a3:"+gtids)
	}
	handle := func(t *testing.T, manifest BackupManifest) backupstorage.BackupHandle {
		manifestBytes, err := json.Marshal(manifest)
		require.NoError(t, err)
		return &FakeBackupHandle{
			ReadFileReturnF: func(context.Context, string) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewBuffer(manifestBytes)), nil
			},
		}
	}
	// usePointInTimePath makes the restore go to a position through a full
	// backup taken with the fake engine and an incremental backup.
	usePointInTimePath := func(t *testing.T, env *fakeBackupRestoreEnv) {
		env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
			BackupHandles: []backupstorage.BackupHandle{
				handle(t, BackupManifest{
					BackupMethod: fakeBackupEngineName,
					Position:     position("1-50"),
					Keyspace:     "test",
					Shard:        "-",
				}),
				handle(t, BackupManifest{
					BackupMethod: builtinBackupEngineName,
					Position:     position("1-60"),
					FromPosition: position("1-50"),
					Incremental:  true,
					Keyspace:     "test",
					Shard:        "-",
				}),
			},
		}
		env.restoreParams.RestoreToPos = position("1-60")
	}

	t.Run("point in time, zero concurrency", func(t *testing.T) {
		env := createFakeBackupRestoreEnv(t)
		usePointInTimePath(t, env)
		env.restoreParams.Concurrency = 0

		_, err := Restore(env.ctx, env.restoreParams)
		require.ErrorContains(t, err, "restore concurrency must not be 0")
		require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.Empty(t, env.backupEngine.ExecuteRestoreCalls, "the full backup must not be restored")
	})

	t.Run("point in time, negative concurrency", func(t *testing.T) {
		env := createFakeBackupRestoreEnv(t)
		usePointInTimePath(t, env)
		env.restoreParams.Concurrency = -1

		// The full backup is restored, and the builtin engine then gets as
		// far as applying the incremental backup, which needs a real mysqld
		// rather than the fake daemon.
		_, err := Restore(env.ctx, env.restoreParams)
		require.ErrorContains(t, err, "expected: Mysqld")
		require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
	})

	t.Run("full backup only, zero concurrency", func(t *testing.T) {
		env := createFakeBackupRestoreEnv(t)
		env.restoreParams.Concurrency = 0

		_, err := Restore(env.ctx, env.restoreParams)
		require.NoError(t, err, env.logger.Events)
		require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
	})
}

// TestRestoreNoStats tests that if RestoreParams.Stats is nil, then Restore will
// pass non-nil Stats to sub-components.
func TestRestoreNoStats(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)
	env.setStats(nil)

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	// It parameterizes the backup storage with nop stats.
	require.Len(t, env.backupStorage.WithParamsCalls, 1)
	require.Equal(t, backupstats.NoStats(), env.backupStorage.WithParamsCalls[0].Stats)
}

// TestRestoreParameterizesBackupStorageWithScopedStats tests that Restore passes
// a Scope()-ed stats to BackupStorage.WithParams.
func TestRestoreParameterizesBackupStorageWithScopedStats(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupStorage.WithParamsCalls, 1)
	var storageStats *backupstats.FakeStats
	for _, sr := range env.stats.ScopeReturns {
		if sr == env.backupStorage.WithParamsCalls[0].Stats {
			storageStats = sr
		}
	}
	require.Contains(t, storageStats.ScopeV, backupstats.ScopeComponent)
	require.Equal(t, backupstats.BackupStorage.String(), storageStats.ScopeV[backupstats.ScopeComponent])
	require.Contains(t, storageStats.ScopeV, backupstats.ScopeImplementation)
	require.Equal(t, "Fake", storageStats.ScopeV[backupstats.ScopeImplementation])
}

// TestRestoreTriesToParameterizeBackupStorage tests that Restore tries to pass
// backupstorage.Params to backupstorage, but only if it responds to
// backupstorage.WithParams.
func TestRestoreTriesToParameterizeBackupStorage(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupStorage.WithParamsCalls, 1)
	require.Equal(t, env.logger, env.backupStorage.WithParamsCalls[0].Logger)
	var scopedStats backupstats.Stats
	for _, sr := range env.stats.ScopeReturns {
		if sr != env.backupStorage.WithParamsCalls[0].Stats {
			continue
		}
		if scopedStats != nil {
			require.Fail(t, "backupstorage stats matches multiple scoped stats produced by parent stats")
		}
		scopedStats = sr
	}
	require.NotNil(t, scopedStats)
}

// TestRestoreManifestMySQLVersionValidation tests that Restore tries to validate
// the MySQL version and safe upgrade attribute.
func TestRestoreManifestMySQLVersionValidation(t *testing.T) {
	testCases := []struct {
		fromVersion, toVersion string
		upgradeSafe            bool
		wantErr                bool
	}{
		{
			fromVersion: "mysqld  Ver 5.7.42",
			toVersion:   "mysqld  Ver 8.0.32",
			upgradeSafe: true,
			wantErr:     false,
		},
		{
			fromVersion: "mysqld  Ver 5.7.42",
			toVersion:   "mysqld  Ver 8.0.32",
			upgradeSafe: false,
			wantErr:     true,
		},
		{
			fromVersion: "mysqld  Ver 5.7.42",
			toVersion:   "mysqld  Ver 8.0.32",
			upgradeSafe: true,
			wantErr:     false,
		},
		{
			fromVersion: "mysqld  Ver 8.0.32",
			toVersion:   "mysqld  Ver 8.0.32",
			upgradeSafe: false,
			wantErr:     false,
		},
		{
			fromVersion: "mysqld  Ver 8.0.32",
			toVersion:   "mysqld  Ver 8.0.32",
			upgradeSafe: true,
			wantErr:     false,
		},
		{
			fromVersion: "mysqld  Ver 8.0.32",
			toVersion:   "mysqld  Ver 8.0.31",
			upgradeSafe: false,
			wantErr:     true,
		},
		{
			fromVersion: "mysqld  Ver 8.0.32",
			toVersion:   "mysqld  Ver 8.0.31",
			upgradeSafe: true,
			wantErr:     true,
		},
		{
			fromVersion: "mysqld  Ver 8.0.32",
			toVersion:   "mysqld  Ver 8.0.33",
			upgradeSafe: false,
			wantErr:     true,
		},
		{
			fromVersion: "mysqld  Ver 8.0.32",
			toVersion:   "mysqld  Ver 8.0.33",
			upgradeSafe: true,
			wantErr:     false,
		},
		{
			fromVersion: "",
			toVersion:   "mysqld  Ver 8.0.33",
			upgradeSafe: false,
			wantErr:     false,
		},
		{
			fromVersion: "",
			toVersion:   "mysqld  Ver 8.0.33",
			upgradeSafe: true,
			wantErr:     false,
		},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("%s->%s upgradeSafe=%t", tc.fromVersion, tc.toVersion, tc.upgradeSafe), func(t *testing.T) {
			env := createFakeBackupRestoreEnv(t)
			env.mysqld.Version = tc.toVersion

			manifest := BackupManifest{
				BackupTime:   time.Now().Add(-1 * time.Hour).Format(time.RFC3339),
				BackupMethod: fakeBackupEngineName,
				Keyspace:     "test",
				Shard:        "-",
				MySQLVersion: tc.fromVersion,
				UpgradeSafe:  tc.upgradeSafe,
			}

			manifestBytes, err := json.Marshal(manifest)
			require.NoError(t, err)

			env.backupEngine.ExecuteRestoreReturn = FakeBackupEngineExecuteRestoreReturn{&manifest, nil}
			env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
				BackupHandles: []backupstorage.BackupHandle{
					&FakeBackupHandle{
						ReadFileReturnF: func(context.Context, string) (io.ReadCloser, error) {
							return io.NopCloser(bytes.NewBuffer(manifestBytes)), nil
						},
					},
				},
			}

			_, err = Restore(env.ctx, env.restoreParams)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestFindBackupToRestoreSkipVersionCheck tests that FindBackupToRestore skips
// the MySQL version compatibility check exactly when the engine that created the
// backup reports ShouldSkipVersionCheck() == true.
func TestFindBackupToRestoreSkipVersionCheck(t *testing.T) {
	// 8.4.10 -> 8.0.36 is a downgrade, which is never version-compatible.
	const (
		backupVersion  = "mysqld  Ver 8.4.10"
		restoreVersion = "mysqld  Ver 8.0.36"
	)

	testCases := []struct {
		name string
		// engineSkips is the value the backup's engine returns from
		// ShouldSkipVersionCheck().
		engineSkips bool
		wantBackup  bool
	}{
		{
			name:        "engine skips version check",
			engineSkips: true,
			wantBackup:  true,
		},
		{
			name:        "engine enforces version check",
			engineSkips: false,
			wantBackup:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := createFakeBackupRestoreEnv(t)
			env.mysqld.Version = restoreVersion
			env.backupEngine.ShouldSkipVersionCheckReturn = tc.engineSkips
			// look at all backups, regardless of when they were taken.
			env.restoreParams.StartTime = time.Time{}

			manifest := BackupManifest{
				BackupTime:   FormatRFC3339(time.Now().Add(-1 * time.Hour)),
				BackupMethod: fakeBackupEngineName,
				Keyspace:     "test",
				Shard:        "-",
				MySQLVersion: backupVersion,
				UpgradeSafe:  false,
			}
			manifestBytes, err := json.Marshal(manifest)
			require.NoError(t, err)

			bhs := []backupstorage.BackupHandle{
				&FakeBackupHandle{
					ReadFileReturnF: func(context.Context, string) (io.ReadCloser, error) {
						return io.NopCloser(bytes.NewBuffer(manifestBytes)), nil
					},
				},
			}

			restorePath, err := FindBackupToRestore(env.ctx, env.restoreParams, bhs)
			if tc.wantBackup {
				require.NoError(t, err)
				require.False(t, restorePath.IsEmpty())
			} else {
				require.ErrorIs(t, err, ErrNoCompleteBackup)
			}
		})
	}
}

// TestMySQLShellEngineShouldSkipVersionCheck verifies that the mysql-shell engine
// wires ShouldSkipVersionCheck() to the --mysql-shell-restore-skip-version-check flag.
func TestMySQLShellEngineShouldSkipVersionCheck(t *testing.T) {
	originalSkip := mysqlShellRestoreSkipVersionCheck
	t.Cleanup(func() { mysqlShellRestoreSkipVersionCheck = originalSkip })

	be := &MySQLShellBackupEngine{}

	mysqlShellRestoreSkipVersionCheck = true
	require.True(t, be.ShouldSkipVersionCheck())

	mysqlShellRestoreSkipVersionCheck = false
	require.False(t, be.ShouldSkipVersionCheck())
}

// newFakeFullBackupHandle returns a FakeBackupHandle whose MANIFEST decodes to a full backup
// taken at backupTime, recorded as created by the fake backup engine.
func newFakeFullBackupHandle(t *testing.T, name string, backupTime time.Time) *FakeBackupHandle {
	return newFakeFullBackupHandleForEngine(t, name, fakeBackupEngineName, backupTime)
}

// newFakeFullBackupHandleForEngine is newFakeFullBackupHandle for a backup recorded as created by
// the named backup engine.
func newFakeFullBackupHandleForEngine(t *testing.T, name, engineName string, backupTime time.Time) *FakeBackupHandle {
	manifest := BackupManifest{
		BackupTime:   FormatRFC3339(backupTime),
		BackupMethod: engineName,
		Keyspace:     "test",
		Shard:        "-",
		MySQLVersion: "8.0.32",
	}
	manifestBytes, err := json.Marshal(manifest)
	require.NoError(t, err)
	return &FakeBackupHandle{
		NameV: name,
		ReadFileReturnF: func(context.Context, string) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewBuffer(manifestBytes)), nil
		},
	}
}

// enableRestoreFallback turns on --restore-fallback-to-older-backup for the duration of a test.
func enableRestoreFallback(t *testing.T) {
	t.Helper()
	previous := restoreFallbackToOlderBackup
	restoreFallbackToOlderBackup = true
	t.Cleanup(func() { restoreFallbackToOlderBackup = previous })
}

// TestRestoreFallsBackToOlderBackupOnFailure verifies that when fallback is enabled and restoring
// the latest backup fails, Restore falls back to the next-older complete backup rather than
// failing outright.
func TestRestoreFallsBackToOlderBackupOnFailure(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)

	older := newFakeFullBackupHandle(t, "older", time.Now().Add(-2*time.Hour))
	newer := newFakeFullBackupHandle(t, "newer", time.Now().Add(-1*time.Hour))
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{older, newer},
	}
	// The latest backup fails to restore; the older backup succeeds.
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "newer" {
			return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
		}
		return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: fakeBackupEngineName}, nil}
	}

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 2)
	require.Equal(t, "newer", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
	require.Equal(t, "older", env.backupEngine.ExecuteRestoreCalls[1].BackupHandle.Name())
}

// TestRestoreDoesNotFallBackByDefault verifies that, unless fallback is enabled, a failed restore
// of the latest backup is returned to the caller and no older backup is attempted.
func TestRestoreDoesNotFallBackByDefault(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	older := newFakeFullBackupHandle(t, "older", time.Now().Add(-2*time.Hour))
	newer := newFakeFullBackupHandle(t, "newer", time.Now().Add(-1*time.Hour))
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{older, newer},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "newer" {
			return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
		}
		return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: fakeBackupEngineName}, nil}
	}

	_, err := Restore(env.ctx, env.restoreParams)
	require.ErrorContains(t, err, "corrupt backup")

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
	require.Equal(t, "newer", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
}

// TestRestoreDoesNotFallBackWhenNothingCatchesTheDataUp verifies that a failed restore of the
// latest backup is returned to the caller even when fallback is enabled, if the caller does not
// connect the restored data to a source that catches it up, as for a snapshot keyspace. An older
// backup would leave the data behind for good.
func TestRestoreDoesNotFallBackWhenNothingCatchesTheDataUp(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	env.restoreParams.CatchesUpAfterRestore = false

	older := newFakeFullBackupHandle(t, "older", time.Now().Add(-2*time.Hour))
	newer := newFakeFullBackupHandle(t, "newer", time.Now().Add(-1*time.Hour))
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{older, newer},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "newer" {
			return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
		}
		return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: fakeBackupEngineName}, nil}
	}

	_, err := Restore(env.ctx, env.restoreParams)
	require.ErrorContains(t, err, "corrupt backup")

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
	require.Equal(t, "newer", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
}

// fakeRefusingBackupEngine refuses every restore without removing any data, as the engines do when
// a check of the backup or of the restore setup fails, or mysqld does not shut down, while the
// existing data is still in place. It creates the restore state file first when createsStateFile is
// set, as the builtin and xtrabackup engines do before they shut mysqld down.
type fakeRefusingBackupEngine struct {
	*FakeBackupEngine
	createsStateFile bool
}

func (e fakeRefusingBackupEngine) ExecuteRestore(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle) (*BackupManifest, error) {
	e.ExecuteRestoreCalls = append(e.ExecuteRestoreCalls, FakeBackupEngineExecuteRestoreCall{bh, params})
	if e.createsStateFile {
		if err := createStateFile(params.Cnf); err != nil {
			return nil, err
		}
	}
	return nil, errors.New("refused before removing any data")
}

// TestRestoreDoesNotFallBackWhenTheEngineRefusedBeforeRemovingData verifies that a restore that
// the engine refused before it removed any data is returned to the caller even when fallback is
// enabled, whatever the state of the restore state file. The existing data is still in place then,
// and restoring an older backup would replace it.
func TestRestoreDoesNotFallBackWhenTheEngineRefusedBeforeRemovingData(t *testing.T) {
	for _, tt := range []struct {
		name             string
		createsStateFile bool
		staleStateFile   bool
	}{
		{name: "before the restore state file is created"},
		{name: "after the restore state file is created", createsStateFile: true},
		{name: "with the restore state file of an earlier restore", staleStateFile: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			enableRestoreFallback(t)
			env := createFakeBackupRestoreEnv(t)
			BackupRestoreEngineMap[fakeBackupEngineName] = fakeRefusingBackupEngine{env.backupEngine, tt.createsStateFile}
			if tt.staleStateFile {
				require.NoError(t, createStateFile(env.restoreParams.Cnf))
			}

			older := newFakeFullBackupHandle(t, "older", time.Now().Add(-2*time.Hour))
			newer := newFakeFullBackupHandle(t, "newer", time.Now().Add(-1*time.Hour))
			env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
				BackupHandles: []backupstorage.BackupHandle{older, newer},
			}

			_, err := Restore(env.ctx, env.restoreParams)
			require.ErrorContains(t, err, "refused before removing any data")

			require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
			require.Equal(t, "newer", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
		})
	}
}

// fakeBackupEngineRefusingBackups refuses the named backups without removing any data, and
// restores every other backup as the fake backup engine does.
type fakeBackupEngineRefusingBackups struct {
	*FakeBackupEngine
	refused map[string]bool
}

func (e fakeBackupEngineRefusingBackups) ExecuteRestore(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle) (*BackupManifest, error) {
	if !e.refused[bh.Name()] {
		return e.FakeBackupEngine.ExecuteRestore(ctx, params, bh)
	}
	e.ExecuteRestoreCalls = append(e.ExecuteRestoreCalls, FakeBackupEngineExecuteRestoreCall{bh, params})
	return nil, errors.New("refused before removing any data")
}

// TestRestoreFallsBackAfterAnEarlierAttemptRemovedTheData verifies that once an attempt has removed
// the existing data, later attempts fall back to older backups even when the engine refuses one of
// them before removing anything, since the data they would keep is gone.
func TestRestoreFallsBackAfterAnEarlierAttemptRemovedTheData(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	BackupRestoreEngineMap[fakeBackupEngineName] = fakeBackupEngineRefusingBackups{
		FakeBackupEngine: env.backupEngine,
		refused:          map[string]bool{"middle": true},
	}

	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandle(t, "oldest", time.Now().Add(-3*time.Hour)),
			newFakeFullBackupHandle(t, "middle", time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "newest", time.Now().Add(-1*time.Hour)),
		},
	}
	// The newest backup fails after the engine removed the data.
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "newest" {
			return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
		}
		return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: fakeBackupEngineName}, nil}
	}

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 3)
	require.Equal(t, "newest", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
	require.Equal(t, "middle", env.backupEngine.ExecuteRestoreCalls[1].BackupHandle.Name())
	require.Equal(t, "oldest", env.backupEngine.ExecuteRestoreCalls[2].BackupHandle.Name())
}

// TestRestoreFailsAfterExhaustingFallbackAttempts verifies that the fallback is bounded: after
// maxRestoreAttempts total restores, Restore gives up even if older backups remain.
func TestRestoreFailsAfterExhaustingFallbackAttempts(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)

	lastAttemptedTime := time.Now().Add(-3 * time.Hour)
	handles := []backupstorage.BackupHandle{
		newFakeFullBackupHandle(t, "b1", time.Now().Add(-4*time.Hour)),
		newFakeFullBackupHandle(t, "b2", lastAttemptedTime),
		newFakeFullBackupHandle(t, "b3", time.Now().Add(-2*time.Hour)),
		newFakeFullBackupHandle(t, "b4", time.Now().Add(-1*time.Hour)),
	}
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{BackupHandles: handles}
	env.backupEngine.ExecuteRestoreReturnF = func(backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
	}

	manifest, err := Restore(env.ctx, env.restoreParams)
	require.Error(t, err)
	require.Len(t, env.backupEngine.ExecuteRestoreCalls, maxRestoreAttempts)
	// The manifest is the one of the backup whose restore failed last, which callers read the
	// engine from.
	require.NotNil(t, manifest)
	require.Equal(t, FormatRFC3339(lastAttemptedTime), manifest.BackupTime)
}

// TestRestoreFallbackReturnsLastRestoreErrorWhenNoOlderBackupRemains verifies that when every
// complete backup fails to restore before the attempt cap is reached, Restore returns the last
// restore error and not ErrNoCompleteBackup, which callers treat as a reason to retry.
func TestRestoreFallbackReturnsLastRestoreErrorWhenNoOlderBackupRemains(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)

	olderTime := time.Now().Add(-2 * time.Hour)
	older := newFakeFullBackupHandle(t, "older", olderTime)
	newer := newFakeFullBackupHandle(t, "newer", time.Now().Add(-1*time.Hour))
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{older, newer},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		return FakeBackupEngineExecuteRestoreReturn{nil, fmt.Errorf("corrupt backup %s", bh.Name())}
	}

	manifest, err := Restore(env.ctx, env.restoreParams)
	require.ErrorContains(t, err, "corrupt backup older")
	require.NotErrorIs(t, err, ErrNoCompleteBackup)
	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 2)
	// The manifest is the one of the backup whose restore failed last, which callers read the
	// engine from.
	require.NotNil(t, manifest)
	require.Equal(t, FormatRFC3339(olderTime), manifest.BackupTime)
}

// TestRestoreFallbackSkipsABackupWhoseEngineCannotBeFound checks that once an attempt removed the
// existing data, a backup whose engine is not registered counts as a failed attempt. The restore
// goes on to the next-older backup instead of leaving the tablet with no data.
func TestRestoreFallbackSkipsABackupWhoseEngineCannotBeFound(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandle(t, "oldest", time.Now().Add(-3*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "middle", "unregistered-engine", time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "newest", time.Now().Add(-1*time.Hour)),
		},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "newest" {
			return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
		}
		return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: fakeBackupEngineName}, nil}
	}

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 2)
	require.Equal(t, "newest", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
	require.Equal(t, "oldest", env.backupEngine.ExecuteRestoreCalls[1].BackupHandle.Name())
}

// TestRestoreFallbackReturnsTheFailureThatRemovedTheDataWhenNoEngineFits checks that when the
// older backups cannot be restored because no engine is registered for them, Restore returns the
// error of the attempt that removed the data, which says why the restore went that far.
func TestRestoreFallbackReturnsTheFailureThatRemovedTheDataWhenNoEngineFits(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	newestTime := time.Now().Add(-1 * time.Hour)
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandleForEngine(t, "oldest", "unregistered-engine", time.Now().Add(-3*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "middle", "unregistered-engine", time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "newest", newestTime),
		},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup newest")}
	}

	manifest, err := Restore(env.ctx, env.restoreParams)

	require.ErrorContains(t, err, "corrupt backup newest")
	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
	// The manifest is the one of the backup whose restore failed, which callers read the engine from.
	require.NotNil(t, manifest)
	require.Equal(t, FormatRFC3339(newestTime), manifest.BackupTime)
}

// TestRestoreFallbackSkippedBackupsUseTheAttemptBudget checks that a backup that is skipped because
// its engine cannot be found counts toward maxRestoreAttempts, so the fallback stays bounded.
func TestRestoreFallbackSkippedBackupsUseTheAttemptBudget(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandle(t, "oldest", time.Now().Add(-4*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "older", "unregistered-engine", time.Now().Add(-3*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "middle", "unregistered-engine", time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "newest", time.Now().Add(-1*time.Hour)),
		},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup newest")}
	}

	_, err := Restore(env.ctx, env.restoreParams)

	// The newest backup and the two backups without an engine use the three attempts.
	require.ErrorContains(t, err, "corrupt backup newest")
	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
}

// TestRestoreFailsFastWhenTheEngineOfTheFirstBackupCannotBeFound checks that a restore that has
// removed nothing still fails when the selected backup has no registered engine, so the existing
// data stays.
func TestRestoreFailsFastWhenTheEngineOfTheFirstBackupCannotBeFound(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandle(t, "oldest", time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "newest", "unregistered-engine", time.Now().Add(-1*time.Hour)),
		},
	}

	_, err := Restore(env.ctx, env.restoreParams)

	require.ErrorContains(t, err, "no such BackupEngine implementation is registered")
	require.Empty(t, env.backupEngine.ExecuteRestoreCalls)
}

// fakeRunningServerBackupEngine is a fake backup engine that, like mysqlshell, restores into a
// running mysqld instead of starting one after the restore.
type fakeRunningServerBackupEngine struct {
	*FakeBackupEngine
}

func (fakeRunningServerBackupEngine) ShouldStartMySQLAfterRestore() bool { return false }

const runningServerEngineName = "fake-running-server"

// registerFakeRunningServerEngine registers fakeRunningServerBackupEngine, sharing the env's call
// recording, as the engine of backups that name runningServerEngineName.
func registerFakeRunningServerEngine(t *testing.T, env *fakeBackupRestoreEnv) {
	t.Helper()
	BackupRestoreEngineMap[runningServerEngineName] = fakeRunningServerBackupEngine{env.backupEngine}
	t.Cleanup(func() { delete(BackupRestoreEngineMap, runningServerEngineName) })
}

// TestRestoreFallbackReturnsFailedBackupManifest verifies that when only backups that need a
// running mysqld remain after a failed restore, Restore returns the manifest of the backup that
// failed, not the manifest of a backup it skipped.
func TestRestoreFallbackReturnsFailedBackupManifest(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	registerFakeRunningServerEngine(t, env)

	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandleForEngine(t, "running-server", runningServerEngineName, time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "physical", time.Now().Add(-1*time.Hour)),
		},
	}
	env.backupEngine.ExecuteRestoreReturn = FakeBackupEngineExecuteRestoreReturn{Err: errors.New("corrupt backup")}

	manifest, err := Restore(env.ctx, env.restoreParams)
	require.ErrorContains(t, err, "corrupt backup")
	require.NotNil(t, manifest)
	require.Equal(t, fakeBackupEngineName, manifest.BackupMethod)
}

// TestRestoreFallbackReadsEachManifestOncePerSelection verifies that skipping backups that need a
// running mysqld does not select the backups again one at a time, which reads every MANIFEST for
// each skipped backup.
func TestRestoreFallbackReadsEachManifestOncePerSelection(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	registerFakeRunningServerEngine(t, env)

	oldestRunningServer := newFakeFullBackupHandleForEngine(t, "running-server-1", runningServerEngineName, time.Now().Add(-4*time.Hour))
	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandle(t, "physical-old", time.Now().Add(-5*time.Hour)),
			oldestRunningServer,
			newFakeFullBackupHandleForEngine(t, "running-server-2", runningServerEngineName, time.Now().Add(-3*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "running-server-3", runningServerEngineName, time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "physical-new", time.Now().Add(-1*time.Hour)),
		},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "physical-new" {
			return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
		}
		return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: fakeBackupEngineName}, nil}
	}

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	// One selection before the failed restore and one after it.
	require.Len(t, oldestRunningServer.ReadFileCalls, 2)
}

// TestRestoreFallbackSkipsBackupsThatNeedARunningMysqld verifies that after a restore fails with an
// engine that stops mysqld, the fallback skips a backup whose engine needs a running mysqld and
// restores the next-older backup that does not.
func TestRestoreFallbackSkipsBackupsThatNeedARunningMysqld(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	registerFakeRunningServerEngine(t, env)

	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandle(t, "physical-old", time.Now().Add(-3*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "running-server", runningServerEngineName, time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "physical-new", time.Now().Add(-1*time.Hour)),
		},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "physical-new" {
			return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
		}
		return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: fakeBackupEngineName}, nil}
	}

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 2)
	require.Equal(t, "physical-new", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
	require.Equal(t, "physical-old", env.backupEngine.ExecuteRestoreCalls[1].BackupHandle.Name())
}

// TestRestoreFallbackRestoresOlderBackupOfAnEngineThatNeedsARunningMysqld verifies that a restore
// with an engine that restores into a running mysqld, as mysqlshell does, falls back to an older
// backup of that engine. Such a restore leaves mysqld running, so the older backup can still be
// restored.
func TestRestoreFallbackRestoresOlderBackupOfAnEngineThatNeedsARunningMysqld(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	registerFakeRunningServerEngine(t, env)

	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandleForEngine(t, "older", runningServerEngineName, time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "newer", runningServerEngineName, time.Now().Add(-1*time.Hour)),
		},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "newer" {
			return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
		}
		return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: runningServerEngineName}, nil}
	}
	// An engine that restores into a running mysqld leaves it running.
	env.mysqld.Running = true

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 2)
	require.Equal(t, "newer", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
	require.Equal(t, "older", env.backupEngine.ExecuteRestoreCalls[1].BackupHandle.Name())
}

// TestRestoreFallbackTriesBackupWithoutEngineNameAfterRepeatedFailures verifies that skipping
// backups that need a running mysqld after a failed restore keeps a backup taken before manifests
// recorded their engine, which the builtin engine restores, selectable on every later attempt.
func TestRestoreFallbackTriesBackupWithoutEngineNameAfterRepeatedFailures(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)
	previousBuiltin, hadBuiltin := BackupRestoreEngineMap[builtinBackupEngineName]
	BackupRestoreEngineMap[builtinBackupEngineName] = env.backupEngine
	t.Cleanup(func() {
		if hadBuiltin {
			BackupRestoreEngineMap[builtinBackupEngineName] = previousBuiltin
			return
		}
		delete(BackupRestoreEngineMap, builtinBackupEngineName)
	})

	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandleForEngine(t, "legacy", "", time.Now().Add(-3*time.Hour)),
			newFakeFullBackupHandle(t, "middle", time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "newest", time.Now().Add(-1*time.Hour)),
		},
	}
	env.backupEngine.ExecuteRestoreReturnF = func(bh backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		if bh.Name() == "legacy" {
			return FakeBackupEngineExecuteRestoreReturn{&BackupManifest{BackupMethod: builtinBackupEngineName}, nil}
		}
		return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("corrupt backup")}
	}

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 3)
	require.Equal(t, "legacy", env.backupEngine.ExecuteRestoreCalls[2].BackupHandle.Name())
}

// TestRestoreFallbackStopsWhenContextIsDone verifies that a restore that failed because its
// context is done does not fall back to an older backup, since the next attempt could not run
// either, and returns the error of the restore, as it does with fallback disabled.
func TestRestoreFallbackStopsWhenContextIsDone(t *testing.T) {
	enableRestoreFallback(t)
	env := createFakeBackupRestoreEnv(t)

	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandle(t, "older", time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandle(t, "newer", time.Now().Add(-1*time.Hour)),
		},
	}
	ctx, cancel := context.WithCancel(env.ctx)
	t.Cleanup(cancel)
	env.backupEngine.ExecuteRestoreReturnF = func(backupstorage.BackupHandle) FakeBackupEngineExecuteRestoreReturn {
		cancel()
		return FakeBackupEngineExecuteRestoreReturn{nil, errors.New("restore interrupted")}
	}

	manifest, err := Restore(ctx, env.restoreParams)
	require.ErrorContains(t, err, "restore interrupted")
	require.NotNil(t, manifest)
	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
}

// TestRestoreSelectsBackupThatNeedsARunningMysqldWhenNoRestoreFailed verifies that a backup whose
// engine needs a running mysqld is still selected when no restore has failed, even when an older
// backup of another engine exists.
func TestRestoreSelectsBackupThatNeedsARunningMysqldWhenNoRestoreFailed(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)
	registerFakeRunningServerEngine(t, env)

	env.backupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			newFakeFullBackupHandle(t, "physical", time.Now().Add(-2*time.Hour)),
			newFakeFullBackupHandleForEngine(t, "running-server", runningServerEngineName, time.Now().Add(-1*time.Hour)),
		},
	}
	env.backupEngine.ExecuteRestoreReturn = FakeBackupEngineExecuteRestoreReturn{
		Manifest: &BackupManifest{BackupMethod: runningServerEngineName},
	}
	// An engine that restores into a running mysqld leaves it running.
	env.mysqld.Running = true

	_, err := Restore(env.ctx, env.restoreParams)
	require.NoError(t, err, env.logger.Events)

	require.Len(t, env.backupEngine.ExecuteRestoreCalls, 1)
	require.Equal(t, "running-server", env.backupEngine.ExecuteRestoreCalls[0].BackupHandle.Name())
}

// TestRestoreParamsCanFallBackToOlderBackup verifies that fallback is off unless enabled, and that
// once enabled only normal full-backup restores whose data gets caught up are eligible;
// point-in-time / incremental restores and restores that nothing catches up are not.
func TestRestoreParamsCanFallBackToOlderBackup(t *testing.T) {
	full := RestoreParams{CatchesUpAfterRestore: true}
	require.False(t, full.canFallBackToOlderBackup())

	enableRestoreFallback(t)
	require.True(t, full.canFallBackToOlderBackup())

	notCaughtUp := RestoreParams{}
	require.False(t, notCaughtUp.canFallBackToOlderBackup())

	pitrTimestamp := RestoreParams{CatchesUpAfterRestore: true, RestoreToTimestamp: time.Now()}
	require.False(t, pitrTimestamp.canFallBackToOlderBackup())

	pos, err := replication.ParsePosition(replication.Mysql56FlavorID, "8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1-100")
	require.NoError(t, err)
	pitrPos := RestoreParams{CatchesUpAfterRestore: true, RestoreToPos: pos}
	require.False(t, pitrPos.canFallBackToOlderBackup())
}

// TestRestoreFallbackFlag verifies that --restore-fallback-to-older-backup is registered, is off
// by default, and enables fallback when set.
func TestRestoreFallbackFlag(t *testing.T) {
	previous := restoreFallbackToOlderBackup
	t.Cleanup(func() { restoreFallbackToOlderBackup = previous })

	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	registerRestoreFlags(fs)
	require.False(t, restoreFallbackToOlderBackup)

	require.NoError(t, fs.Parse([]string{"--restore-fallback-to-older-backup"}))
	require.True(t, restoreFallbackToOlderBackup)
}

type forTest []FileEntry

func (f forTest) Len() int           { return len(f) }
func (f forTest) Swap(i, j int)      { f[i], f[j] = f[j], f[i] }
func (f forTest) Less(i, j int) bool { return f[i].Base+f[i].Name < f[j].Base+f[j].Name }

type fakeBackupRestoreEnv struct {
	backupEngine  *FakeBackupEngine
	backupParams  BackupParams
	backupStorage *FakeBackupStorage
	ctx           context.Context
	logger        *logutil.MemoryLogger
	restoreParams RestoreParams
	mysqld        *FakeMysqlDaemon
	stats         *backupstats.FakeStats
}

func createFakeBackupRestoreEnv(t *testing.T) *fakeBackupRestoreEnv {
	ctx := t.Context()
	logger := logutil.NewMemoryLogger()

	sqldb := fakesqldb.New(t)
	sqldb.SetNeverFail(true)
	mysqld := NewFakeMysqlDaemon(sqldb)
	require.NoError(t, mysqld.Shutdown(ctx, nil, false, mysqlShutdownTimeout))

	dirName, err := os.MkdirTemp("", "vt_backup_test")
	require.NoError(t, err)

	cnf := &Mycnf{
		DataDir: dirName,
	}
	// The restore state file lives in the parent of DataDir, which every test shares. A restore
	// that fails leaves it behind and makes later tests see an interrupted restore.
	t.Cleanup(func() { _ = removeStateFile(cnf) })

	stats := backupstats.NewFakeStats()

	backupParams := BackupParams{
		Cnf:                  cnf,
		Logger:               logger,
		Mysqld:               mysqld,
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           nil,
		Keyspace:             "test",
		Shard:                "-",
		BackupTime:           time.Now(),
		IncrementalFromPos:   "",
		Stats:                stats,
		MysqlShutdownTimeout: mysqlShutdownTimeout,
	}

	restoreParams := RestoreParams{
		Cnf:                   cnf,
		Logger:                logger,
		Mysqld:                mysqld,
		Concurrency:           1,
		HookExtraEnv:          map[string]string{},
		DeleteBeforeRestore:   false,
		DbName:                "test",
		Keyspace:              "test",
		Shard:                 "-",
		StartTime:             time.Now(),
		RestoreToPos:          replication.Position{},
		DryRun:                false,
		Stats:                 stats,
		MysqlShutdownTimeout:  mysqlShutdownTimeout,
		CatchesUpAfterRestore: true,
	}

	manifest := BackupManifest{
		BackupTime:   FormatRFC3339(time.Now().Add(-1 * time.Hour)),
		BackupMethod: fakeBackupEngineName,
		Keyspace:     "test",
		Shard:        "-",
		MySQLVersion: "8.0.32",
	}

	manifestBytes, err := json.Marshal(manifest)
	require.NoError(t, err)

	testBackupEngine := FakeBackupEngine{}
	testBackupEngine.ExecuteRestoreReturn = FakeBackupEngineExecuteRestoreReturn{&manifest, nil}

	previousBackupEngineImplementation := backupEngineImplementation
	BackupRestoreEngineMap[fakeBackupEngineName] = &testBackupEngine
	backupEngineImplementation = fakeBackupEngineName

	testBackupStorage := FakeBackupStorage{}
	testBackupStorage.ListBackupsReturn = FakeBackupStorageListBackupsReturn{
		BackupHandles: []backupstorage.BackupHandle{
			&FakeBackupHandle{
				ReadFileReturnF: func(context.Context, string) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewBuffer(manifestBytes)), nil
				},
			},
		},
	}
	testBackupStorage.StartBackupReturn = FakeBackupStorageStartBackupReturn{&FakeBackupHandle{}, nil}
	testBackupStorage.WithParamsReturn = &testBackupStorage

	backupstorage.BackupStorageMap[fakeBackupEngineName] = &testBackupStorage
	previousBackupStorageImplementation := backupstorage.BackupStorageImplementation
	backupstorage.BackupStorageImplementation = fakeBackupEngineName

	// all restore integration tests must be leak checked
	t.Cleanup(func() {
		utils.EnsureNoLeaks(t)
	})

	t.Cleanup(func() {
		backupstats.DeprecatedBackupDurationS.Reset()
		backupstats.DeprecatedRestoreDurationS.Reset()

		delete(BackupRestoreEngineMap, fakeBackupEngineName)
		backupEngineImplementation = previousBackupEngineImplementation

		delete(backupstorage.BackupStorageMap, fakeBackupEngineName)
		backupstorage.BackupStorageImplementation = previousBackupStorageImplementation
		mysqld.Close()
		sqldb.Close()
	})

	return &fakeBackupRestoreEnv{
		backupEngine:  &testBackupEngine,
		backupParams:  backupParams,
		backupStorage: &testBackupStorage,
		ctx:           ctx,
		logger:        logger,
		mysqld:        mysqld,
		restoreParams: restoreParams,
		stats:         stats,
	}
}

func (fbe *fakeBackupRestoreEnv) setStats(stats *backupstats.FakeStats) {
	fbe.backupParams.Stats = nil
	fbe.restoreParams.Stats = nil
	fbe.stats = nil
}

func TestParseBackupName(t *testing.T) {
	// backup name doesn't contain 3 parts
	_, _, err := ParseBackupName("dir", "asd.saddsa")
	require.ErrorContains(t, err, "cannot backup name")

	// Invalid time
	bt, al, err := ParseBackupName("dir", "2024-03-18.123.tablet_id")
	assert.Nil(t, bt)
	assert.Nil(t, al)
	require.NoError(t, err)

	// Valid case
	bt, al, err = ParseBackupName("dir", "2024-03-18.180911.cell1-42")
	assert.NotNil(t, *bt, time.Date(2024, 0o3, 18, 18, 9, 11, 0, time.UTC))
	assert.Equal(t, "cell1", al.Cell)
	assert.Equal(t, uint32(42), al.Uid)
	assert.NoError(t, err)
}

func TestShouldRestore(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	b, err := ShouldRestore(env.ctx, env.restoreParams.Logger, env.restoreParams.Cnf,
		env.restoreParams.Mysqld, env.restoreParams.DbName, env.restoreParams.DeleteBeforeRestore)
	assert.False(t, b)
	require.Error(t, err)

	env.restoreParams.DeleteBeforeRestore = true
	b, err = ShouldRestore(env.ctx, env.restoreParams.Logger, env.restoreParams.Cnf,
		env.restoreParams.Mysqld, env.restoreParams.DbName, env.restoreParams.DeleteBeforeRestore)
	assert.True(t, b)
	require.NoError(t, err)
	env.restoreParams.DeleteBeforeRestore = false

	env.mysqld.FetchSuperQueryMap = map[string]*sqltypes.Result{
		"SHOW DATABASES": {Rows: [][]sqltypes.Value{{sqltypes.NewVarBinary("any_db")}}},
	}
	b, err = ShouldRestore(env.ctx, env.restoreParams.Logger, env.restoreParams.Cnf,
		env.restoreParams.Mysqld, env.restoreParams.DbName, env.restoreParams.DeleteBeforeRestore)
	require.NoError(t, err)
	assert.True(t, b)

	env.mysqld.FetchSuperQueryMap = map[string]*sqltypes.Result{
		"SHOW DATABASES": {Rows: [][]sqltypes.Value{{sqltypes.NewVarBinary("test")}}},
	}
	b, err = ShouldRestore(env.ctx, env.restoreParams.Logger, env.restoreParams.Cnf,
		env.restoreParams.Mysqld, env.restoreParams.DbName, env.restoreParams.DeleteBeforeRestore)
	assert.False(t, b)
	assert.NoError(t, err)
}

func TestScanLinesToLogger(t *testing.T) {
	reader, writer := io.Pipe()
	logger := logutil.NewMemoryLogger()
	var wg sync.WaitGroup

	wg.Add(1)
	go scanLinesToLogger("test", "stdout", reader, logger, wg.Done)

	for i := range 100 {
		_, err := fmt.Fprintf(writer, "foobar %d\n", i)
		require.NoError(t, err)
	}

	writer.Close()
	wg.Wait()

	require.Len(t, logger.Events, 100)

	for i, event := range logger.Events {
		require.Equal(t, fmt.Sprintf(`command stdout command=test stdout="foobar %d"`, i), event.Value)
	}
}

func TestExecuteBackupInitSQL(t *testing.T) {
	testCases := []struct {
		name          string
		params        *BackupParams
		setupMysqld   func(*FakeMysqlDaemon)
		wantErr       bool
		wantErrString string
		wantLogMsg    string
		wantNoLogMsg  bool
	}{
		{
			name:         "nil params",
			params:       nil,
			wantErr:      false,
			wantNoLogMsg: true,
		},
		{
			name: "nil InitSQL",
			params: &BackupParams{
				InitSQL: nil,
			},
			wantErr:      false,
			wantNoLogMsg: true,
		},
		{
			name: "no queries",
			params: &BackupParams{
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries: []string{},
				},
			},
			wantErr:      false,
			wantNoLogMsg: true,
		},
		{
			name: "skip queries - tablet type not in allow list",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"OPTIMIZE TABLE foo"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
				},
				Logger: logutil.NewMemoryLogger(),
			},
			wantErr:    false,
			wantLogMsg: `Skipping backup init SQL queries as the backup tablet type is not in the provided list queries="[OPTIMIZE TABLE foo]" tablet_type=PRIMARY tablet_types="[replica rdonly]"`,
		},
		{
			name: "missing timeout",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_REPLICA,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"OPTIMIZE LOCAL TABLE foo"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
					Timeout:     nil,
				},
				Logger: logutil.NewMemoryLogger(),
			},
			wantErr:       true,
			wantErrString: "no timeout provided",
			wantNoLogMsg:  true,
		},
		{
			name: "successful execution with single query",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"OPTIMIZE LOCAL TABLE foo"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
					FailOnError: true,
				},
				Logger: logutil.NewMemoryLogger(),
			},
			setupMysqld: func(fmd *FakeMysqlDaemon) {
				fmd.ExpectedExecuteSuperQueryList = []string{
					"OPTIMIZE LOCAL TABLE foo",
				}
			},
			wantErr:    false,
			wantLogMsg: `Successfully completed init SQL queries queries="[OPTIMIZE LOCAL TABLE foo]"`,
		},
		{
			name: "successful execution with multiple queries in order",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries: []string{
						"SET sql_log_bin=0",
						"SET super_read_only=OFF",
						"SET SESSION innodb_fast_shutdown=0",
						"OPTIMIZE TABLE test.table1",
						"OPTIMIZE TABLE test.table2",
						"SET sql_log_bin=1",
						"SET super_read_only=ON",
					},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
					FailOnError: true,
				},
				Logger: logutil.NewMemoryLogger(),
			},
			setupMysqld: func(fmd *FakeMysqlDaemon) {
				fmd.ExpectedExecuteSuperQueryList = []string{
					"SET sql_log_bin=0",
					"SET super_read_only=OFF",
					"SET SESSION innodb_fast_shutdown=0",
					"OPTIMIZE TABLE test.table1",
					"OPTIMIZE TABLE test.table2",
					"SET sql_log_bin=1",
					"SET super_read_only=ON",
				}
			},
			wantErr:    false,
			wantLogMsg: "Successfully completed init SQL queries",
		},
		{
			name: "no tablet types provided",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"OPTIMIZE TABLE foo"},
					TabletTypes: []topodatapb.TabletType{},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
				},
				Logger: logutil.NewMemoryLogger(),
			},
			wantErr:       true,
			wantErrString: "backup init SQL queries provided but no tablet types",
			wantNoLogMsg:  true,
		},
		{
			name: "query failure with FailOnError true",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"INVALID SQL QUERY"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
					FailOnError: true,
				},
				Logger: logutil.NewMemoryLogger(),
			},
			setupMysqld: func(fmd *FakeMysqlDaemon) {
				fmd.ExpectedExecuteSuperQueryList = []string{"DIFFERENT QUERY"}
			},
			wantErr:       true,
			wantErrString: "failed to execute init SQL queries",
		},
		{
			name: "query failure with FailOnError false",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"INVALID SQL QUERY"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
					FailOnError: false,
				},
				Logger: logutil.NewMemoryLogger(),
			},
			setupMysqld: func(fmd *FakeMysqlDaemon) {
				fmd.ExpectedExecuteSuperQueryList = []string{"DIFFERENT QUERY"}
			},
			wantErr:    false,
			wantLogMsg: "Continuing with backup after failed init SQL work",
		},
		{
			name: "zero timeout value",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"OPTIMIZE TABLE foo"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
					Timeout:     protoutil.DurationToProto(0),
				},
				Logger: logutil.NewMemoryLogger(),
			},
			wantErr:       true,
			wantErrString: "no timeout provided",
			wantNoLogMsg:  true,
		},
		{
			name: "SetSuperReadOnly failure with FailOnError true",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"OPTIMIZE TABLE foo"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
					FailOnError: true,
				},
				Logger: logutil.NewMemoryLogger(),
			},
			setupMysqld: func(fmd *FakeMysqlDaemon) {
				fmd.SetSuperReadOnlyError = errors.New("access denied")
			},
			wantErr:       true,
			wantErrString: "failed to disable super_read_only for init SQL queries",
		},
		{
			name: "SetSuperReadOnly ERUnknownSystemVariable with FailOnError true",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"OPTIMIZE TABLE foo"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
					FailOnError: true,
				},
				Logger: logutil.NewMemoryLogger(),
			},
			setupMysqld: func(fmd *FakeMysqlDaemon) {
				fmd.SetSuperReadOnlyError = sqlerror.NewSQLError(sqlerror.ERUnknownSystemVariable, "", "Unknown system variable 'super_read_only'")
				fmd.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}
			},
			wantErr:    false,
			wantLogMsg: "Server does not support super_read_only",
		},
		{
			name: "SetSuperReadOnly failure with FailOnError false",
			params: &BackupParams{
				TabletType: topodatapb.TabletType_PRIMARY,
				InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
					Queries:     []string{"OPTIMIZE TABLE foo"},
					TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
					Timeout:     protoutil.DurationToProto(30 * time.Second),
					FailOnError: false,
				},
				Logger: logutil.NewMemoryLogger(),
			},
			setupMysqld: func(fmd *FakeMysqlDaemon) {
				fmd.SetSuperReadOnlyError = errors.New("access denied")
				fmd.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}
			},
			wantErr:    false,
			wantLogMsg: "Failed to disable super_read_only for init SQL queries",
		},
	}

	// Test that super_read_only is disabled before query execution and reset after.
	t.Run("super_read_only disabled and reset after queries", func(t *testing.T) {
		sqldb := fakesqldb.New(t)
		defer sqldb.Close()
		mysqld := NewFakeMysqlDaemon(sqldb)
		defer mysqld.Close()

		mysqld.SuperReadOnly.Store(true)
		mysqld.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}
		superReadOnlyDuringQueries := true
		mysqld.ExecuteSuperQueryListCallback = func() {
			superReadOnlyDuringQueries = mysqld.SuperReadOnly.Load()
		}

		params := &BackupParams{
			TabletType: topodatapb.TabletType_PRIMARY,
			InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"OPTIMIZE TABLE foo"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Timeout:     protoutil.DurationToProto(30 * time.Second),
			},
			Mysqld: mysqld,
			Logger: logutil.NewMemoryLogger(),
		}

		err := ExecuteBackupInitSQL(t.Context(), params)
		require.NoError(t, err)
		assert.False(t, superReadOnlyDuringQueries, "super_read_only should be disabled during query execution")
		assert.True(t, mysqld.SuperReadOnly.Load(), "super_read_only should be reset to true after queries complete")
	})

	// Test that super_read_only is not reset when it was already off.
	t.Run("super_read_only already off no reset needed", func(t *testing.T) {
		sqldb := fakesqldb.New(t)
		defer sqldb.Close()
		mysqld := NewFakeMysqlDaemon(sqldb)
		defer mysqld.Close()

		mysqld.SuperReadOnly.Store(false)
		mysqld.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}

		params := &BackupParams{
			TabletType: topodatapb.TabletType_PRIMARY,
			InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"OPTIMIZE TABLE foo"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Timeout:     protoutil.DurationToProto(30 * time.Second),
			},
			Mysqld: mysqld,
			Logger: logutil.NewMemoryLogger(),
		}

		err := ExecuteBackupInitSQL(t.Context(), params)
		require.NoError(t, err)
		assert.False(t, mysqld.SuperReadOnly.Load(), "super_read_only should remain false")
	})

	// Test case for context cancellation during query execution.
	t.Run("parent context canceled with query failure", func(t *testing.T) {
		sqldb := fakesqldb.New(t)
		defer sqldb.Close()
		mysqld := NewFakeMysqlDaemon(sqldb)
		defer mysqld.Close()

		// Set up to fail the query.
		mysqld.ExpectedExecuteSuperQueryList = []string{"DIFFERENT QUERY"}
		logger := logutil.NewMemoryLogger()

		params := &BackupParams{
			TabletType: topodatapb.TabletType_PRIMARY,
			InitSQL: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"ACTUAL QUERY"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Timeout:     protoutil.DurationToProto(30 * time.Second),
				FailOnError: false,
			},
			Mysqld: mysqld,
			Logger: logger,
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel() // Cancel immediately to simulate parent context cancellation

		err := ExecuteBackupInitSQL(ctx, params)
		require.NoError(t, err) // Should not error because FailOnError is false

		// Check that the appropriate log message was generated.
		found := false
		for _, event := range logger.Events {
			if event.Value == "Canceling init SQL work due to hitting the configured timeout or the backup itself having been canceled timeout=30s" {
				found = true
				break
			}
		}
		assert.True(t, found, "Expected log message about canceling init SQL work")
	})

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var mysqld *FakeMysqlDaemon
			if tc.params != nil && tc.params.InitSQL != nil && len(tc.params.InitSQL.Queries) > 0 && tc.setupMysqld != nil {
				sqldb := fakesqldb.New(t)
				defer sqldb.Close()
				mysqld = NewFakeMysqlDaemon(sqldb)
				defer mysqld.Close()
				tc.setupMysqld(mysqld)
				tc.params.Mysqld = mysqld
			}

			ctx := t.Context()
			err := ExecuteBackupInitSQL(ctx, tc.params)

			if tc.wantErr {
				require.Error(t, err)
				if tc.wantErrString != "" {
					require.ErrorContains(t, err, tc.wantErrString)
				}
			} else {
				require.NoError(t, err)
			}

			if mysqld != nil && !tc.wantErr {
				require.NoError(t, mysqld.CheckSuperQueryList())
			}

			// Verify logging too.
			if tc.params != nil && tc.params.Logger != nil {
				memLogger, ok := tc.params.Logger.(*logutil.MemoryLogger)
				require.True(t, ok, "Expected MemoryLogger")

				if tc.wantNoLogMsg {
					assert.Empty(t, memLogger.Events, "Expected no log messages")
				} else if tc.wantLogMsg != "" {
					found := false
					for _, event := range memLogger.Events {
						if strings.Contains(event.Value, tc.wantLogMsg) {
							found = true
							assert.Equal(t, logutilpb.Level_INFO, event.Level)
							break
						}
					}
					assert.True(t, found, "Expected log message containing %q, got events: %+v", tc.wantLogMsg, memLogger.Events)
				}
			}
		})
	}
}

func TestEnsureRestoredGTIDsMatchManifest(t *testing.T) {
	manifestPos, err := replication.DecodePosition("MySQL56/00000000-0000-0000-0000-000000000001:1-10")
	require.NoError(t, err)
	localPos, err := replication.DecodePosition("MySQL56/00000000-0000-0000-0000-000000000001:1-10,00000000-0000-0000-0000-000000000002:1")
	require.NoError(t, err)
	emptyPos, err := replication.DecodePosition("MySQL56/")
	require.NoError(t, err)
	require.NotNil(t, emptyPos.GTIDSet)
	localOnlyPos, err := replication.DecodePosition("MySQL56/00000000-0000-0000-0000-000000000002:1")
	require.NoError(t, err)
	olderPos, err := replication.DecodePosition("MySQL56/00000000-0000-0000-0000-000000000001:1-5")
	require.NoError(t, err)

	for _, tc := range []struct {
		name     string
		manifest replication.Position
		executed replication.Position
		// purged defaults to the manifest position.
		purged  *replication.Position
		wantSet bool
	}{
		{name: "matching", manifest: manifestPos, executed: manifestPos},
		{name: "local GTID after restore", manifest: manifestPos, executed: localPos, wantSet: true},
		{name: "empty manifest GTID set", manifest: emptyPos, executed: localOnlyPos, wantSet: true},
		// Xtrabackup 2.4 restores gtid_purged as of the backup.
		{name: "gtid_purged as of the backup", manifest: manifestPos, executed: manifestPos, purged: &olderPos, wantSet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqldb := fakesqldb.New(t)
			t.Cleanup(sqldb.Close)
			mysqld := NewFakeMysqlDaemon(sqldb)
			t.Cleanup(mysqld.Close)
			mysqld.GTIDPurged = tc.manifest
			if tc.purged != nil {
				mysqld.GTIDPurged = *tc.purged
			}
			mysqld.SetPrimaryPositionLocked(tc.executed)
			mysqld.SetReplicationPositionPos = tc.manifest
			if tc.wantSet {
				mysqld.ExpectedExecuteSuperQueryList = []string{"FAKE RESET BINARY LOGS AND GTIDS", "FAKE SET GLOBAL gtid_purged"}
			}

			params := &RestoreParams{Mysqld: mysqld, Logger: logutil.NewMemoryLogger()}
			require.NoError(t, ensureRestoredGTIDsMatchManifest(t.Context(), &BackupManifest{Position: tc.manifest}, params))
			require.NoError(t, mysqld.CheckSuperQueryList())
		})
	}
}
