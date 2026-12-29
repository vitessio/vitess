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

	_, backupErr := Backup(env.ctx, env.backupParams)
	require.NoError(t, backupErr, env.logger.Events)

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

// TestBackupParamsCopy tests that Copy carries IncludeBinlogs, VerifyPosition and
// ManifestOut, which Backup would otherwise silently drop before they reach the
// backup engine.
func TestBackupParamsCopy(t *testing.T) {
	called := false
	manifest := `{"BackupName":"test-backup"}`
	params := BackupParams{
		IncludeBinlogs: true,
		VerifyPosition: func(context.Context, replication.Position) error {
			called = true
			return nil
		},
		ManifestOut: &manifest,
	}
	copied := params.Copy()
	assert.True(t, copied.IncludeBinlogs)
	require.NotNil(t, copied.VerifyPosition)
	require.NoError(t, copied.VerifyPosition(t.Context(), replication.Position{}))
	assert.True(t, called)
	assert.Same(t, params.ManifestOut, copied.ManifestOut)
}

// TestBackupRejectsIncludeBinlogsWithOtherEngine tests that Backup refuses
// IncludeBinlogs for a non-builtin engine before starting a backup.
func TestBackupRejectsIncludeBinlogsWithOtherEngine(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)
	env.backupParams.IncludeBinlogs = true

	outcome, err := Backup(env.ctx, env.backupParams)
	require.Error(t, err)
	assert.Equal(t, BackupOutcome{Result: BackupUnusable}, outcome)
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
	assert.Empty(t, env.backupEngine.ExecuteBackupCalls)
}

// TestBackupNoStats tests that if BackupParams.Stats is nil, then Backup will
// pass non-nil Stats to sub-components.
func TestBackupNoStats(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)
	env.setStats(nil)

	_, backupErr := Backup(env.ctx, env.backupParams)
	require.NoError(t, backupErr, env.logger.Events)

	// It parameterizes the backup storage with nop stats.
	require.Len(t, env.backupStorage.WithParamsCalls, 1)
	require.Equal(t, backupstats.NoStats(), env.backupStorage.WithParamsCalls[0].Stats)
}

// TestBackupParameterizesBackupStorageWithScopedStats tests that Backup passes
// a Scope()-ed stats to BackupStorage.WithParams.
func TestBackupParameterizesBackupStorageWithScopedStats(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	_, backupErr := Backup(env.ctx, env.backupParams)
	require.NoError(t, backupErr, env.logger.Events)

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

	_, backupErr := Backup(env.ctx, env.backupParams)
	require.NoError(t, backupErr, env.logger.Events)

	require.NotZero(t, backupstats.DeprecatedBackupDurationS.Get())
	require.Empty(t, env.stats.TimedIncrementCalls)
	require.Empty(t, env.stats.ScopeV)
}

// TestBackupEmitsStatsWhenFinishFails tests that Backup still records the
// engine's duration when finalizing the backup fails, as it did before.
func TestBackupEmitsStatsWhenFinishFails(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)
	env.backupEngine.ExecuteBackupReturn = FakeBackupEngineExecuteBackupReturn{BackupUsable, nil}
	env.backupStorage.StartBackupReturn = FakeBackupStorageStartBackupReturn{
		&FakeBackupHandle{EndBackupReturn: errors.New("end failed")}, nil,
	}

	_, err := Backup(env.ctx, env.backupParams)
	require.ErrorContains(t, err, "end failed")

	timed := 0
	for _, sr := range env.stats.ScopeReturns {
		if sr.ScopeV[backupstats.ScopeOperation] == "Backup" {
			timed += len(sr.TimedIncrementCalls)
		}
	}
	assert.Equal(t, 1, timed)
}

// TestBackupReturnsManifestAndResult covers the engine-supplied MANIFEST and
// backup name for usable backups, no manifest or storage lookup when the engine
// does not report one, and no metadata for empty backups. It also verifies that
// finalization failures return an error without a backup name or manifest.
func TestBackupReturnsManifestAndResult(t *testing.T) {
	const manifestJSON = `{"BackupName":"test-backup","BackupMethod":"fake"}`

	t.Run("usable backup returns the engine's manifest and its name", func(t *testing.T) {
		env := createFakeBackupRestoreEnv(t)
		env.backupEngine.ExecuteBackupReturn = FakeBackupEngineExecuteBackupReturn{BackupUsable, nil}
		env.backupEngine.ExecuteBackupManifest = manifestJSON
		env.backupParams.ManifestOut = new(string)

		outcome, err := Backup(env.ctx, env.backupParams)
		require.NoError(t, err, env.logger.Events)
		assert.Equal(t, BackupUsable, outcome.Result)
		assert.Equal(t, manifestJSON, outcome.Manifest, "the engine's manifest should be used verbatim")
		assert.Equal(t, fmt.Sprintf("%v.%v",
			env.backupParams.BackupTime.UTC().Format(BackupTimestampFormat),
			env.backupParams.TabletAlias,
		), outcome.Name)
	})

	t.Run("the engine is asked for the manifest only by a caller that wants it", func(t *testing.T) {
		env := createFakeBackupRestoreEnv(t)
		env.backupEngine.ExecuteBackupReturn = FakeBackupEngineExecuteBackupReturn{BackupUsable, nil}
		env.backupEngine.ExecuteBackupManifest = manifestJSON

		outcome, err := Backup(env.ctx, env.backupParams)
		require.NoError(t, err, env.logger.Events)
		require.Len(t, env.backupEngine.ExecuteBackupCalls, 1)
		assert.Nil(t, env.backupEngine.ExecuteBackupCalls[0].BackupParams.ManifestOut)
		assert.Equal(t, BackupUsable, outcome.Result)
		assert.NotEmpty(t, outcome.Name)
		assert.Empty(t, outcome.Manifest)
	})

	t.Run("engine that does not report its manifest returns none", func(t *testing.T) {
		env := createFakeBackupRestoreEnv(t)
		env.backupEngine.ExecuteBackupReturn = FakeBackupEngineExecuteBackupReturn{BackupUsable, nil}
		// A reused ManifestOut still holds an earlier backup's MANIFEST.
		stale := manifestJSON
		env.backupParams.ManifestOut = &stale

		outcome, err := Backup(env.ctx, env.backupParams)
		require.NoError(t, err, env.logger.Events)
		assert.Equal(t, BackupUsable, outcome.Result)
		assert.NotEmpty(t, outcome.Name)
		assert.Empty(t, outcome.Manifest)
		assert.Empty(t, env.backupStorage.ListBackupsCalls, "the manifest must not be read back from storage")
	})

	t.Run("empty incremental returns no manifest", func(t *testing.T) {
		env := createFakeBackupRestoreEnv(t)
		env.backupEngine.ExecuteBackupReturn = FakeBackupEngineExecuteBackupReturn{BackupEmpty, nil}
		env.backupEngine.ExecuteBackupManifest = manifestJSON
		env.backupParams.ManifestOut = new(string)

		outcome, err := Backup(env.ctx, env.backupParams)
		require.NoError(t, err, env.logger.Events)
		assert.Equal(t, BackupEmpty, outcome.Result)
		assert.Empty(t, outcome.Manifest, "an empty backup persists no manifest")
		assert.Empty(t, outcome.Name, "an empty backup has no name")
	})

	t.Run("a stored backup is reported along with a later engine error", func(t *testing.T) {
		// The builtin engine stores the backup and then restarts mysqld, which
		// can fail. The backup is in storage, so the caller is told about it.
		env := createFakeBackupRestoreEnv(t)
		env.backupEngine.ExecuteBackupReturn = FakeBackupEngineExecuteBackupReturn{BackupUsable, errors.New("mysqld restart failed")}
		env.backupEngine.ExecuteBackupManifest = manifestJSON
		env.backupParams.ManifestOut = new(string)

		outcome, err := Backup(env.ctx, env.backupParams)
		require.ErrorContains(t, err, "mysqld restart failed")
		assert.Equal(t, BackupUsable, outcome.Result)
		assert.NotEmpty(t, outcome.Name)
		assert.Equal(t, manifestJSON, outcome.Manifest)
	})

	t.Run("a failed backup the engine did not store is not reported", func(t *testing.T) {
		for name, res := range map[string]BackupResult{"unusable": BackupUnusable, "empty": BackupEmpty} {
			t.Run(name, func(t *testing.T) {
				env := createFakeBackupRestoreEnv(t)
				env.backupEngine.ExecuteBackupReturn = FakeBackupEngineExecuteBackupReturn{res, errors.New("engine failed")}
				env.backupEngine.ExecuteBackupManifest = manifestJSON
				env.backupParams.ManifestOut = new(string)

				outcome, err := Backup(env.ctx, env.backupParams)
				require.ErrorContains(t, err, "engine failed")
				assert.Equal(t, res, outcome.Result)
				assert.Empty(t, outcome.Name)
				assert.Empty(t, outcome.Manifest)
				handle := env.backupStorage.StartBackupReturn.BackupHandle.(*FakeBackupHandle)
				assert.Len(t, handle.AbortBackupCalls, 1)
				assert.Empty(t, handle.EndBackupCalls)
			})
		}
	})

	t.Run("finalize failure is reported without a name or manifest", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			result    BackupResult
			engineErr error
			endErr    error
			abortErr  error
			wantErr   string
		}{
			{
				name:    "EndBackup fails for a usable backup",
				result:  BackupUsable,
				endErr:  errors.New("end failed"),
				wantErr: "end failed",
			},
			{
				name:     "AbortBackup fails for an empty backup",
				result:   BackupEmpty,
				abortErr: errors.New("abort failed"),
				wantErr:  "abort failed",
			},
			{
				name:      "EndBackup fails after an engine error",
				result:    BackupUsable,
				engineErr: errors.New("mysqld restart failed"),
				endErr:    errors.New("end failed"),
				wantErr:   "mysqld restart failed",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				env := createFakeBackupRestoreEnv(t)
				env.backupEngine.ExecuteBackupReturn = FakeBackupEngineExecuteBackupReturn{tc.result, tc.engineErr}
				env.backupEngine.ExecuteBackupManifest = manifestJSON
				env.backupParams.ManifestOut = new(string)
				env.backupStorage.StartBackupReturn = FakeBackupStorageStartBackupReturn{
					&FakeBackupHandle{EndBackupReturn: tc.endErr, AbortBackupReturn: tc.abortErr}, nil,
				}

				outcome, err := Backup(env.ctx, env.backupParams)
				require.ErrorContains(t, err, tc.wantErr)
				assert.Equal(t, BackupUnusable, outcome.Result)
				assert.Empty(t, outcome.Name)
				assert.Empty(t, outcome.Manifest)
			})
		}
	})
}

// TestBackupTriesToParameterizeBackupStorage tests that Backup tries to pass
// backupstorage.Params to backupstorage, but only if it responds to
// backupstorage.WithParams.
func TestBackupTriesToParameterizeBackupStorage(t *testing.T) {
	env := createFakeBackupRestoreEnv(t)

	_, backupErr := Backup(env.ctx, env.backupParams)
	require.NoError(t, backupErr, env.logger.Events)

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
		Cnf:                  cnf,
		Logger:               logger,
		Mysqld:               mysqld,
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		DeleteBeforeRestore:  false,
		DbName:               "test",
		Keyspace:             "test",
		Shard:                "-",
		StartTime:            time.Now(),
		RestoreToPos:         replication.Position{},
		DryRun:               false,
		Stats:                stats,
		MysqlShutdownTimeout: mysqlShutdownTimeout,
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
