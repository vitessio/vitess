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

// Package blackbox is the blackbox tests for package mysqlctl.
package blackbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/utils"

	"vitess.io/vitess/go/mysql/replication"

	"vitess.io/vitess/go/sqltypes"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/filebackupstorage"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	_ "vitess.io/vitess/go/vt/vttablet/grpctmclient"
)

func TestExecuteBackup(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Set up local backup directory
	backupRoot := "testdata/builtinbackup_test"
	filebackupstorage.FileBackupStorageRoot = backupRoot
	require.NoError(t, createBackupDir(backupRoot, "innodb", "log", "datadir"))
	dataDir := path.Join(backupRoot, "datadir")
	// Add some files under data directory to force backup to actually backup files.
	require.NoError(t, createBackupDir(dataDir, "test1"))
	require.NoError(t, createBackupDir(dataDir, "test2"))
	require.NoError(t, createBackupFiles(path.Join(dataDir, "test1"), 2, "ibd", 13))
	require.NoError(t, createBackupFiles(path.Join(dataDir, "test2"), 2, "ibd", 13))
	defer os.RemoveAll(backupRoot)

	needIt, err := NeedInnoDBRedoLogSubdir()
	require.NoError(t, err)
	if needIt {
		fpath := path.Join("log", mysql.DynamicRedoLogSubdir)
		if err := createBackupDir(backupRoot, fpath); err != nil {
			require.Failf(t, err.Error(), "failed to create directory: %s", fpath)
		}
	}

	// Set up topo
	keyspace, shard := "mykeyspace", "-80"
	ts := memorytopo.NewServer(ctx, "cell1")
	defer ts.Close()

	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodata.Keyspace{}))
	require.NoError(t, ts.CreateShard(ctx, keyspace, shard))

	tablet := topo.NewTablet(100, "cell1", "mykeyspace-00-80-0100")
	tablet.Keyspace = keyspace
	tablet.Shard = shard

	require.NoError(t, ts.CreateTablet(ctx, tablet))

	_, err = ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
		si.PrimaryAlias = &topodata.TabletAlias{Uid: 100, Cell: "cell1"}

		now := time.Now()
		si.PrimaryTermStartTime = &vttime.Time{Seconds: int64(now.Second()), Nanoseconds: int32(now.Nanosecond())}

		return nil
	})
	require.NoError(t, err)

	be := &mysqlctl.BuiltinBackupEngine{}

	// Configure a tight deadline to force a timeout
	oldDeadline := SetBuiltinBackupMysqldDeadline(time.Second)
	defer SetBuiltinBackupMysqldDeadline(oldDeadline)

	bh := filebackupstorage.NewBackupHandle(nil, "", "", false)

	// Spin up a fake daemon to be used in backups. It needs to be allowed to receive:
	//  "STOP REPLICA", "START REPLICA", in that order.
	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}
	// mysqld.ShutdownTime = time.Minute

	fakeStats := backupstats.NewFakeStats()

	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Concurrency:          2,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		Stats:                fakeStats,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)

	require.NoError(t, err)
	assert.Equal(t, mysqlctl.BackupUsable, backupResult)

	var destinationCloseStats int
	var destinationOpenStats int
	var destinationWriteStats int
	var sourceCloseStats int
	var sourceOpenStats int
	var sourceReadStats int

	for _, sr := range fakeStats.ScopeReturns {
		switch sr.ScopeV[backupstats.ScopeOperation] {
		case "Destination:Close":
			destinationCloseStats++
			require.Len(t, sr.TimedIncrementCalls, 1)
		case "Destination:Open":
			destinationOpenStats++
			require.Len(t, sr.TimedIncrementCalls, 1)
		case "Destination:Write":
			destinationWriteStats++
			require.GreaterOrEqual(t, len(sr.TimedIncrementBytesCalls), 1)
		case "Source:Close":
			sourceCloseStats++
			require.Len(t, sr.TimedIncrementCalls, 1)
		case "Source:Open":
			sourceOpenStats++
			require.Len(t, sr.TimedIncrementCalls, 1)
		case "Source:Read":
			sourceReadStats++
			require.GreaterOrEqual(t, len(sr.TimedIncrementBytesCalls), 1)
		}
	}

	require.Equal(t, 4, destinationCloseStats)
	require.Equal(t, 4, destinationOpenStats)
	require.Equal(t, 4, destinationWriteStats)
	require.Equal(t, 4, sourceCloseStats)
	require.Equal(t, 4, sourceOpenStats)
	require.Equal(t, 4, sourceReadStats)

	// A shutdown that outlives BuiltinBackupMysqldTimeout (1s here) but
	// completes within MysqlShutdownTimeout plus the grace period must not
	// fail the backup: the engine deadline is the larger of the two.
	mysqld.ExpectedExecuteSuperQueryCurrent = 0 // resest the index of what queries we've run
	mysqld.ShutdownTime = 3 * time.Second

	backupResult, err = be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Concurrency:          2,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		Stats:                backupstats.NewFakeStats(),
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, filebackupstorage.NewBackupHandle(nil, "", "", false))

	require.NoError(t, err)
	assert.Equal(t, mysqlctl.BackupUsable, backupResult)

	// A negative concurrency means no limit on the copy, as errgroup treats a
	// negative limit, so the backup must still succeed.
	mysqld.ExpectedExecuteSuperQueryCurrent = 0 // resest the index of what queries we've run
	mysqld.ShutdownTime = 0

	backupResult, err = be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Concurrency:          -1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		Stats:                backupstats.NewFakeStats(),
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, filebackupstorage.NewBackupHandle(nil, "", "", false))

	require.NoError(t, err)
	assert.Equal(t, mysqlctl.BackupUsable, backupResult)

	mysqld.ExpectedExecuteSuperQueryCurrent = 0 // resest the index of what queries we've run
	mysqld.ShutdownTime = time.Minute           // longer than the shutdown deadline below

	// The engine's shutdown deadline is the larger of
	// BuiltinBackupMysqldTimeout (1s here) and MysqlShutdownTimeout plus
	// MysqldShutdownGracePeriod, so a short parent context bounds the
	// shutdown instead; the engine's child timeout cannot extend it.
	shortCtx, shortCancel := context.WithTimeout(ctx, 2*time.Second)
	defer shortCancel()

	backupResult, err = be.ExecuteBackup(shortCtx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Concurrency:          2,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: time.Second,
	}, bh)

	require.ErrorContains(t, err, "can't shutdown mysqld")
	assert.Equal(t, mysqlctl.BackupUnusable, backupResult)
}

// contextMysqld is a fake mysqld that, like a real one, can't start replication with a context that is done.
type contextMysqld struct {
	*mysqlctl.FakeMysqlDaemon
}

func (m contextMysqld) StartReplication(ctx context.Context, hookExtraEnv map[string]string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.FakeMysqlDaemon.StartReplication(ctx, hookExtraEnv)
}

func TestFailedBackupMysqldState(t *testing.T) {
	queryErr := errors.New("query failed")
	testCases := []struct {
		name        string
		replicating bool

		// dataFilesUnreadable makes finding the files to back up fail, which happens after the shutdown.
		dataFilesUnreadable bool

		// beforeShutdown runs while the backup lists the tablespaces, and returns the query's result.
		beforeShutdown func(mysqld *mysqlctl.FakeMysqlDaemon, cancel context.CancelFunc) (*sqltypes.Result, error)

		wantErr         string
		wantRunning     bool
		wantReplicating bool
	}{
		{
			name:        "failure before the shutdown restarts replication",
			replicating: true,
			beforeShutdown: func(*mysqlctl.FakeMysqlDaemon, context.CancelFunc) (*sqltypes.Result, error) {
				return nil, queryErr
			},
			wantErr:         "query failed",
			wantRunning:     true,
			wantReplicating: true,
		},
		{
			name:        "canceled backup restarts replication",
			replicating: true,
			beforeShutdown: func(_ *mysqlctl.FakeMysqlDaemon, cancel context.CancelFunc) (*sqltypes.Result, error) {
				cancel()
				return nil, context.Canceled
			},
			wantErr:         "context canceled",
			wantRunning:     true,
			wantReplicating: true,
		},
		{
			name: "replication that was already stopped stays stopped",
			beforeShutdown: func(*mysqlctl.FakeMysqlDaemon, context.CancelFunc) (*sqltypes.Result, error) {
				return nil, queryErr
			},
			wantErr:     "query failed",
			wantRunning: true,
		},
		{
			name:        "failed shutdown leaves replication stopped",
			replicating: true,
			beforeShutdown: func(mysqld *mysqlctl.FakeMysqlDaemon, _ context.CancelFunc) (*sqltypes.Result, error) {
				mysqld.Running = false
				return &sqltypes.Result{}, nil
			},
			wantErr: "can't shutdown mysqld",
		},
		{
			name:                "failure after the shutdown restarts mysqld",
			dataFilesUnreadable: true,
			beforeShutdown: func(*mysqlctl.FakeMysqlDaemon, context.CancelFunc) (*sqltypes.Result, error) {
				return &sqltypes.Result{}, nil
			},
			wantErr:     "can't find files to backup",
			wantRunning: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(utils.LeakCheckContext(t))
			t.Cleanup(cancel)
			backupRoot, keyspace, shard, ts := SetupCluster(ctx, t, 1, 1, 13)

			if tc.dataFilesUnreadable {
				require.NoError(t, os.RemoveAll(path.Join(backupRoot, "innodb")))
			}

			fakedb := fakesqldb.New(t)
			t.Cleanup(fakedb.Close)
			mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
			t.Cleanup(mysqld.Close)
			mysqld.Replicating = tc.replicating
			mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}
			mysqld.FetchSuperQueryCallback = func(string) (*sqltypes.Result, error) {
				return tc.beforeShutdown(mysqld, cancel)
			}

			bh := &mysqlctl.FakeBackupHandle{
				AddFileReturn: mysqlctl.FakeBackupHandleAddFileReturn{Err: errors.New("unexpected file")},
			}
			result, err := (&mysqlctl.BuiltinBackupEngine{}).ExecuteBackup(ctx, mysqlctl.BackupParams{
				Logger: logutil.NewMemoryLogger(),
				Mysqld: contextMysqld{mysqld},
				Cnf: &mysqlctl.Mycnf{
					InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
					InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
					DataDir:               path.Join(backupRoot, "datadir"),
				},
				Stats:                backupstats.NewFakeStats(),
				Concurrency:          1,
				HookExtraEnv:         map[string]string{},
				TopoServer:           ts,
				Keyspace:             keyspace,
				Shard:                shard,
				MysqlShutdownTimeout: MysqlShutdownTimeout,
			}, bh)
			require.ErrorContains(t, err, tc.wantErr)
			assert.Equal(t, mysqlctl.BackupUnusable, result)
			assert.Empty(t, bh.AddFileCalls)
			assert.Equal(t, tc.wantRunning, mysqld.Running)
			assert.Equal(t, tc.wantReplicating, mysqld.Replicating)
		})
	}
}

func TestExecuteBackupWithSafeUpgrade(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Set up local backup directory
	backupRoot := "testdata/builtinbackup_test"
	filebackupstorage.FileBackupStorageRoot = backupRoot
	require.NoError(t, createBackupDir(backupRoot, "innodb", "log", "datadir"))
	dataDir := path.Join(backupRoot, "datadir")
	// Add some files under data directory to force backup to actually backup files.
	require.NoError(t, createBackupDir(dataDir, "test1"))
	require.NoError(t, createBackupDir(dataDir, "test2"))
	require.NoError(t, createBackupFiles(path.Join(dataDir, "test1"), 2, "ibd", 13))
	require.NoError(t, createBackupFiles(path.Join(dataDir, "test2"), 2, "ibd", 13))
	defer os.RemoveAll(backupRoot)

	needIt, err := NeedInnoDBRedoLogSubdir()
	require.NoError(t, err)
	if needIt {
		fpath := path.Join("log", mysql.DynamicRedoLogSubdir)
		if err := createBackupDir(backupRoot, fpath); err != nil {
			require.Failf(t, err.Error(), "failed to create directory: %s", fpath)
		}
	}

	// Set up topo
	keyspace, shard := "mykeyspace", "-80"
	ts := memorytopo.NewServer(ctx, "cell1")
	defer ts.Close()

	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodata.Keyspace{}))
	require.NoError(t, ts.CreateShard(ctx, keyspace, shard))

	tablet := topo.NewTablet(100, "cell1", "mykeyspace-00-80-0100")
	tablet.Keyspace = keyspace
	tablet.Shard = shard

	require.NoError(t, ts.CreateTablet(ctx, tablet))

	_, err = ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
		si.PrimaryAlias = &topodata.TabletAlias{Uid: 100, Cell: "cell1"}

		now := time.Now()
		si.PrimaryTermStartTime = &vttime.Time{Seconds: int64(now.Second()), Nanoseconds: int32(now.Nanosecond())}

		return nil
	})
	require.NoError(t, err)

	be := &mysqlctl.BuiltinBackupEngine{}

	// Configure a tight deadline to force a timeout
	oldDeadline := SetBuiltinBackupMysqldDeadline(time.Second)
	defer SetBuiltinBackupMysqldDeadline(oldDeadline)

	bh := filebackupstorage.NewBackupHandle(nil, "", "", false)

	// Spin up a fake daemon to be used in backups. It needs to be allowed to receive:
	//  "STOP REPLICA", "START REPLICA", in that order.
	// It also needs to be allowed to receive the query to disable the innodb_fast_shutdown flag.
	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}
	mysqld.FetchSuperQueryMap = map[string]*sqltypes.Result{
		"SET GLOBAL innodb_fast_shutdown=0":                                  {},
		"SELECT FILE_NAME, TABLESPACE_NAME FROM information_schema.FILES .*": {},
	}

	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Concurrency:          2,
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		Stats:                backupstats.NewFakeStats(),
		UpgradeSafe:          true,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)

	require.NoError(t, err)
	assert.Equal(t, mysqlctl.BackupUsable, backupResult)
}

// TestExecuteBackupWithCanceledContext tests the ability of the backup function to gracefully handle cases where errors
// occur due to various reasons, such as context time cancel. The process should not panic in these situations.
func TestExecuteBackupWithCanceledContext(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Set up local backup directory
	id := strconv.FormatInt(time.Now().UnixNano(), 10)
	backupRoot := "testdata/builtinbackup_test_" + id
	filebackupstorage.FileBackupStorageRoot = backupRoot
	require.NoError(t, createBackupDir(backupRoot, "innodb", "log", "datadir"))
	dataDir := path.Join(backupRoot, "datadir")
	// Add some files under data directory to force backup to execute semaphore acquire inside
	// backupFiles() method (https://github.com/vitessio/vitess/blob/main/go/vt/mysqlctl/builtinbackupengine.go#L483).
	require.NoError(t, createBackupDir(dataDir, "test1"))
	require.NoError(t, createBackupDir(dataDir, "test2"))
	require.NoError(t, createBackupFiles(path.Join(dataDir, "test1"), 2, "ibd", 13))
	require.NoError(t, createBackupFiles(path.Join(dataDir, "test2"), 2, "ibd", 13))
	defer os.RemoveAll(backupRoot)

	needIt, err := NeedInnoDBRedoLogSubdir()
	require.NoError(t, err)
	if needIt {
		fpath := path.Join("log", mysql.DynamicRedoLogSubdir)
		if err := createBackupDir(backupRoot, fpath); err != nil {
			require.Failf(t, err.Error(), "failed to create directory: %s", fpath)
		}
	}

	// Set up topo
	keyspace, shard := "mykeyspace", "-80"
	ts := memorytopo.NewServer(ctx, "cell1")
	defer ts.Close()

	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodata.Keyspace{}))
	require.NoError(t, ts.CreateShard(ctx, keyspace, shard))

	tablet := topo.NewTablet(100, "cell1", "mykeyspace-00-80-0100")
	tablet.Keyspace = keyspace
	tablet.Shard = shard

	require.NoError(t, ts.CreateTablet(ctx, tablet))

	_, err = ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
		si.PrimaryAlias = &topodata.TabletAlias{Uid: 100, Cell: "cell1"}

		now := time.Now()
		si.PrimaryTermStartTime = &vttime.Time{Seconds: int64(now.Second()), Nanoseconds: int32(now.Nanosecond())}

		return nil
	})
	require.NoError(t, err)

	be := &mysqlctl.BuiltinBackupEngine{}
	bh := filebackupstorage.NewBackupHandle(nil, "", "", false)
	// Spin up a fake daemon to be used in backups. It needs to be allowed to receive:
	// "STOP REPLICA", "START REPLICA", in that order.
	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	// Cancel the context deliberately
	cancelledCtx, cancelCtx := context.WithCancel(t.Context())
	cancelCtx()

	backupResult, err := be.ExecuteBackup(cancelledCtx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NewFakeStats(),
		Concurrency:          2,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)

	require.Error(t, err)
	// No work is scheduled when the context is already cancelled; we expect a
	// single context error rather than one per file.
	require.ErrorContains(t, err, "context canceled")
	assert.Equal(t, mysqlctl.BackupUnusable, backupResult)
}

// TestExecuteRestoreWithCanceledContext tests the ability of the restore function to gracefully handle cases where errors
// occur due to various reasons, such as context timed-out. The process should not panic in these situations.
func TestExecuteRestoreWithTimedOutContext(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Set up local backup directory
	id := strconv.FormatInt(time.Now().UnixNano(), 10)
	backupRoot := "testdata/builtinbackup_test_" + id
	filebackupstorage.FileBackupStorageRoot = backupRoot
	require.NoError(t, createBackupDir(backupRoot, "innodb", "log", "datadir"))
	dataDir := path.Join(backupRoot, "datadir")
	// Add some files under data directory to force backup to execute semaphore acquire inside
	// backupFiles() method (https://github.com/vitessio/vitess/blob/main/go/vt/mysqlctl/builtinbackupengine.go#L483).
	require.NoError(t, createBackupDir(dataDir, "test1"))
	require.NoError(t, createBackupDir(dataDir, "test2"))
	require.NoError(t, createBackupFiles(path.Join(dataDir, "test1"), 2, "ibd", 13))
	require.NoError(t, createBackupFiles(path.Join(dataDir, "test2"), 2, "ibd", 13))
	defer os.RemoveAll(backupRoot)

	needIt, err := NeedInnoDBRedoLogSubdir()
	require.NoError(t, err)
	if needIt {
		fpath := path.Join("log", mysql.DynamicRedoLogSubdir)
		if err := createBackupDir(backupRoot, fpath); err != nil {
			require.Failf(t, err.Error(), "failed to create directory: %s", fpath)
		}
	}

	// Set up topo
	keyspace, shard := "mykeyspace", "-80"
	ts := memorytopo.NewServer(ctx, "cell1")
	defer ts.Close()

	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodata.Keyspace{}))
	require.NoError(t, ts.CreateShard(ctx, keyspace, shard))

	tablet := topo.NewTablet(100, "cell1", "mykeyspace-00-80-0100")
	tablet.Keyspace = keyspace
	tablet.Shard = shard

	require.NoError(t, ts.CreateTablet(ctx, tablet))

	_, err = ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
		si.PrimaryAlias = &topodata.TabletAlias{Uid: 100, Cell: "cell1"}

		now := time.Now()
		si.PrimaryTermStartTime = &vttime.Time{Seconds: int64(now.Second()), Nanoseconds: int32(now.Nanosecond())}

		return nil
	})
	require.NoError(t, err)

	be := &mysqlctl.BuiltinBackupEngine{}
	bh := filebackupstorage.NewBackupHandle(nil, "", "", false)
	// Spin up a fake daemon to be used in backups. It needs to be allowed to receive:
	// "STOP REPLICA", "START REPLICA", in that order.
	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NewFakeStats(),
		Concurrency:          2,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)

	require.NoError(t, err)
	assert.Equal(t, mysqlctl.BackupUsable, backupResult)

	// Now try to restore the above backup.
	bh = filebackupstorage.NewBackupHandle(nil, "", "", true)
	fakedb = fakesqldb.New(t)
	defer fakedb.Close()
	mysqld = mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	fakeStats := backupstats.NewFakeStats()

	restoreParams := mysqlctl.RestoreParams{
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
			BinLogPath:            path.Join(backupRoot, "binlog"),
			RelayLogPath:          path.Join(backupRoot, "relaylog"),
			RelayLogIndexPath:     path.Join(backupRoot, "relaylogindex"),
			RelayLogInfoPath:      path.Join(backupRoot, "relayloginfo"),
		},
		Logger:               logutil.NewConsoleLogger(),
		Mysqld:               mysqld,
		Concurrency:          2,
		HookExtraEnv:         map[string]string{},
		DeleteBeforeRestore:  false,
		DbName:               "test",
		Keyspace:             "test",
		Shard:                "-",
		StartTime:            time.Now(),
		RestoreToPos:         replication.Position{},
		RestoreToTimestamp:   time.Time{},
		DryRun:               false,
		Stats:                fakeStats,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}

	// Successful restore.
	bm, err := be.ExecuteRestore(ctx, restoreParams, bh)
	require.NoError(t, err)
	assert.NotNil(t, bm)

	var destinationCloseStats int
	var destinationOpenStats int
	var destinationWriteStats int
	var sourceCloseStats int
	var sourceOpenStats int
	var sourceReadStats int

	for _, sr := range fakeStats.ScopeReturns {
		switch sr.ScopeV[backupstats.ScopeOperation] {
		case "Destination:Close":
			destinationCloseStats++
			require.Len(t, sr.TimedIncrementCalls, 1)
		case "Destination:Open":
			destinationOpenStats++
			require.Len(t, sr.TimedIncrementCalls, 1)
		case "Destination:Write":
			destinationWriteStats++
			require.GreaterOrEqual(t, len(sr.TimedIncrementBytesCalls), 1)
		case "Source:Close":
			sourceCloseStats++
			require.Len(t, sr.TimedIncrementCalls, 1)
		case "Source:Open":
			sourceOpenStats++
			require.Len(t, sr.TimedIncrementCalls, 1)
		case "Source:Read":
			sourceReadStats++
			require.GreaterOrEqual(t, len(sr.TimedIncrementBytesCalls), 1)
		}
	}

	require.Equal(t, 4, destinationCloseStats)
	require.Equal(t, 4, destinationOpenStats)
	require.Equal(t, 4, destinationWriteStats)
	require.Equal(t, 4, sourceCloseStats)
	require.Equal(t, 4, sourceOpenStats)
	require.Equal(t, 4, sourceReadStats)

	// A negative concurrency means no limit on the copy, as errgroup treats a
	// negative limit, so the restore must still succeed. A vttablet started
	// with --restore-concurrency -1 depends on this for its startup restore.
	fakedb = fakesqldb.New(t)
	t.Cleanup(fakedb.Close)
	mysqld = mysqlctl.NewFakeMysqlDaemon(fakedb)
	t.Cleanup(mysqld.Close)
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}
	unlimitedParams := restoreParams
	unlimitedParams.Mysqld = mysqld
	unlimitedParams.Concurrency = -1
	unlimitedParams.Stats = backupstats.NewFakeStats()
	bm, err = be.ExecuteRestore(ctx, unlimitedParams, bh)
	require.NoError(t, err)
	assert.NotNil(t, bm)

	// Restore using timed-out context
	fakedb = fakesqldb.New(t)
	defer fakedb.Close()
	mysqld = mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}
	restoreParams.Mysqld = mysqld
	timedOutCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()
	// Let the context time out.
	time.Sleep(1 * time.Second)
	bm, err = be.ExecuteRestore(timedOutCtx, restoreParams, bh)
	// ExecuteRestore should fail.
	require.Error(t, err)
	assert.Nil(t, bm)
	// error message can contain any combination of "context deadline exceeded" or "context canceled"
	assert.True(t, strings.Contains(err.Error(), "context canceled") || strings.Contains(err.Error(), "context deadline exceeded"),
		"Test should fail with either `context canceled` or `context deadline exceeded`")
}

type rwCloseFailFirstCall struct {
	*bytes.Buffer
	firstDone bool
}

func (w *rwCloseFailFirstCall) Write(p []byte) (n int, err error) {
	if w.firstDone {
		return w.Buffer.Write(p)
	}
	w.firstDone = true
	return 0, errors.New("failing first write")
}

func (w *rwCloseFailFirstCall) Read(p []byte) (n int, err error) {
	if w.firstDone {
		return w.Buffer.Read(p)
	}
	w.firstDone = true
	return 0, errors.New("failing first read")
}

func (w *rwCloseFailFirstCall) Close() error {
	return nil
}

func newWriteCloseFailFirstWrite(firstWriteDone bool) *rwCloseFailFirstCall {
	return &rwCloseFailFirstCall{
		Buffer:    bytes.NewBuffer(nil),
		firstDone: firstWriteDone,
	}
}

func TestExecuteBackupFailToWriteEachFileOnlyOnce(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	backupRoot, keyspace, shard, ts := SetupCluster(ctx, t, 2, 2, 13)

	bufferPerFiles := make(map[string]*rwCloseFailFirstCall)
	be := &mysqlctl.BuiltinBackupEngine{}
	bh := &mysqlctl.FakeBackupHandle{}
	bh.AddFileReturnF = func(filename string) mysqlctl.FakeBackupHandleAddFileReturn {
		// This mimics what happens with the other BackupHandles where doing AddFile will either truncate or override
		// any existing data if the same filename already exists.
		_, isRetry := bufferPerFiles[filename]
		newBuffer := newWriteCloseFailFirstWrite(isRetry)
		bufferPerFiles[filename] = newBuffer
		return mysqlctl.FakeBackupHandleAddFileReturn{WriteCloser: newBuffer}
	}

	// Spin up a fake daemon to be used in backups. It needs to be allowed to receive:
	// "STOP REPLICA", "START REPLICA", in that order.
	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	logger := logutil.NewMemoryLogger()
	ctx, cancel := context.WithCancel(ctx)
	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logger,
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NewFakeStats(),
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)
	cancel()

	expectedLogs := []string{
		"Backing up file file=test1/0.ibd attempt=1 max_attempts=2",
		"Backing up file file=test1/1.ibd attempt=1 max_attempts=2",
		"Backing up file file=test2/0.ibd attempt=1 max_attempts=2",
		"Backing up file file=test2/1.ibd attempt=1 max_attempts=2",

		"Backing up file file=test1/0.ibd attempt=2 max_attempts=2",
		"Backing up file file=test1/1.ibd attempt=2 max_attempts=2",
		"Backing up file file=test2/0.ibd attempt=2 max_attempts=2",
		"Backing up file file=test2/1.ibd attempt=2 max_attempts=2",

		"Backing up file file=MANIFEST attempt=1 max_attempts=2",
		"Failed backing up file file=MANIFEST attempt=1 max_attempts=2",
		"Backing up file file=MANIFEST attempt=2 max_attempts=2",
		"Completed backing up file file=MANIFEST attempt=2 max_attempts=2",
	}

	// Sleep just long enough for everything to complete.
	// It's not flaky, the race detector detects a race when there isn't,
	// the machine is just too slow to propagate the ctxCancel() to all goroutines.
	time.Sleep(2 * time.Second)
	AssertLogs(t, expectedLogs, logger)
	// A full backup has no position to start from, so none is logged.
	assert.Contains(t, logger.String(), "Executing Backup backup_time=")
	assert.NotContains(t, logger.String(), "incremental_from_pos")

	require.NoError(t, err)
	require.Equal(t, mysqlctl.BackupUsable, backupResult)
}

func TestExecuteBackupFailToWriteFileTwice(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	backupRoot, keyspace, shard, ts := SetupCluster(ctx, t, 1, 1, 13)

	bufferPerFiles := make(map[string]*rwCloseFailFirstCall)
	be := &mysqlctl.BuiltinBackupEngine{}
	bh := &mysqlctl.FakeBackupHandle{}
	bh.AddFileReturnF = func(filename string) mysqlctl.FakeBackupHandleAddFileReturn {
		newBuffer := newWriteCloseFailFirstWrite(false)
		bufferPerFiles[filename] = newBuffer

		return mysqlctl.FakeBackupHandleAddFileReturn{WriteCloser: newBuffer}
	}

	// Spin up a fake daemon to be used in backups. It needs to be allowed to receive:
	// "STOP REPLICA", "START REPLICA", in that order.
	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	logger := logutil.NewMemoryLogger()
	fakeStats := backupstats.NewFakeStats()
	ctx, cancel := context.WithCancel(ctx)
	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logger,
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                fakeStats,
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)
	cancel()

	// Sleep just long enough for everything to complete.
	// It's not flaky, the race detector detects a race when there isn't,
	// the machine is just too slow to propagate the ctxCancel() to all goroutines.
	time.Sleep(2 * time.Second)

	expectedLogs := []string{
		"Backing up file file=test1/0.ibd attempt=1 max_attempts=2",
		"Backing up file file=test1/0.ibd attempt=2 max_attempts=2",
	}
	AssertLogs(t, expectedLogs, logger)

	ss := GetStats(fakeStats)
	require.Equal(t, 2, ss.DestinationCloseStats)
	require.Equal(t, 2, ss.DestinationOpenStats)
	require.Equal(t, 2, ss.DestinationWriteStats)
	require.Equal(t, 2, ss.SourceCloseStats)
	require.Equal(t, 2, ss.SourceOpenStats)
	require.Equal(t, 2, ss.SourceReadStats)
	require.ErrorContains(t, err, "failing first write")
	require.Equal(t, mysqlctl.BackupUnusable, backupResult)
}

func TestExecuteRestoreFailToReadEachFileOnlyOnce(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	backupRoot, keyspace, shard, ts := SetupCluster(ctx, t, 2, 2, 13)

	be := &mysqlctl.BuiltinBackupEngine{}
	bufferPerFiles := make(map[string]*rwCloseFailFirstCall)
	bh := &mysqlctl.FakeBackupHandle{}
	bh.AddFileReturnF = func(filename string) mysqlctl.FakeBackupHandleAddFileReturn {
		// let's never make it fail for now
		newBuffer := newWriteCloseFailFirstWrite(true)
		bufferPerFiles[filename] = newBuffer
		return mysqlctl.FakeBackupHandleAddFileReturn{WriteCloser: newBuffer}
	}

	// Spin up a fake daemon to be used in backups. It needs to be allowed to receive:
	// "STOP REPLICA", "START REPLICA", in that order.
	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NewFakeStats(),
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)

	require.NoError(t, err)
	require.Equal(t, mysqlctl.BackupUsable, backupResult)

	// let's mark each file in the buffer as if it is their first read
	for key := range bufferPerFiles {
		bufferPerFiles[key].firstDone = false
	}

	// Now try to restore the above backup.
	fakeBh := &mysqlctl.FakeBackupHandle{}
	fakeBh.ReadFileReturnF = func(ctx context.Context, filename string) (io.ReadCloser, error) {
		return bufferPerFiles[filename], nil
	}

	fakedb = fakesqldb.New(t)
	defer fakedb.Close()
	mysqld = mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	fakeStats := backupstats.NewFakeStats()
	logger := logutil.NewMemoryLogger()

	restoreParams := mysqlctl.RestoreParams{
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
			BinLogPath:            path.Join(backupRoot, "binlog"),
			RelayLogPath:          path.Join(backupRoot, "relaylog"),
			RelayLogIndexPath:     path.Join(backupRoot, "relaylogindex"),
			RelayLogInfoPath:      path.Join(backupRoot, "relayloginfo"),
		},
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
		RestoreToTimestamp:   time.Time{},
		DryRun:               false,
		Stats:                fakeStats,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}

	// Successful restore.
	bm, err := be.ExecuteRestore(ctx, restoreParams, fakeBh)
	require.NoError(t, err)
	assert.NotNil(t, bm)

	ss := GetStats(fakeStats)
	require.Equal(t, 8, ss.DestinationCloseStats)
	require.Equal(t, 8, ss.DestinationOpenStats)
	require.Equal(t, 4, ss.DestinationWriteStats)
	require.Equal(t, 8, ss.SourceCloseStats)
	require.Equal(t, 8, ss.SourceOpenStats)
	require.Equal(t, 8, ss.SourceReadStats)
}

func TestExecuteRestoreFailToReadEachFileTwice(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	backupRoot, keyspace, shard, ts := SetupCluster(ctx, t, 2, 2, 13)

	be := &mysqlctl.BuiltinBackupEngine{}
	bufferPerFiles := make(map[string]*rwCloseFailFirstCall)
	bh := &mysqlctl.FakeBackupHandle{}
	bh.AddFileReturnF = func(filename string) mysqlctl.FakeBackupHandleAddFileReturn {
		// let's never make it fail for now
		newBuffer := newWriteCloseFailFirstWrite(true)
		bufferPerFiles[filename] = newBuffer
		return mysqlctl.FakeBackupHandleAddFileReturn{WriteCloser: newBuffer}
	}

	// Spin up a fake daemon to be used in backups. It needs to be allowed to receive:
	// "STOP REPLICA", "START REPLICA", in that order.
	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NewFakeStats(),
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)

	require.NoError(t, err)
	require.Equal(t, mysqlctl.BackupUsable, backupResult)

	// Now try to restore the above backup.
	fakeBh := &mysqlctl.FakeBackupHandle{}
	fakeBh.ReadFileReturnF = func(ctx context.Context, filename string) (io.ReadCloser, error) {
		// always make it fail, expect if it is the MANIFEST file, otherwise we won't start restoring the other files
		buffer := bufferPerFiles[filename]
		if filename != "MANIFEST" {
			buffer.firstDone = false
		}
		return buffer, nil
	}

	fakedb = fakesqldb.New(t)
	defer fakedb.Close()
	mysqld = mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	fakeStats := backupstats.NewFakeStats()
	logger := logutil.NewMemoryLogger()

	restoreParams := mysqlctl.RestoreParams{
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
			BinLogPath:            path.Join(backupRoot, "binlog"),
			RelayLogPath:          path.Join(backupRoot, "relaylog"),
			RelayLogIndexPath:     path.Join(backupRoot, "relaylogindex"),
			RelayLogInfoPath:      path.Join(backupRoot, "relayloginfo"),
		},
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
		RestoreToTimestamp:   time.Time{},
		DryRun:               false,
		Stats:                fakeStats,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}

	// Successful restore.
	bm, err := be.ExecuteRestore(ctx, restoreParams, fakeBh)
	require.ErrorContains(t, err, "failing first read")
	assert.Nil(t, bm)

	ss := GetStats(fakeStats)
	require.Equal(t, 5, ss.DestinationCloseStats)
	require.Equal(t, 5, ss.DestinationOpenStats)
	require.Equal(t, 0, ss.DestinationWriteStats)
	require.Equal(t, 5, ss.SourceCloseStats)
	require.Equal(t, 5, ss.SourceOpenStats)
	require.Equal(t, 5, ss.SourceReadStats)
}

func TestBackupRetryPropagatesHashToManifest(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	backupRoot, keyspace, shard, ts := SetupCluster(ctx, t, 2, 2, 13)

	bufferPerFiles := make(map[string]*rwCloseFailFirstCall)
	be := &mysqlctl.BuiltinBackupEngine{}
	bh := &mysqlctl.FakeBackupHandle{}
	bh.AddFileReturnF = func(filename string) mysqlctl.FakeBackupHandleAddFileReturn {
		_, isRetry := bufferPerFiles[filename]
		newBuffer := newWriteCloseFailFirstWrite(isRetry)
		bufferPerFiles[filename] = newBuffer
		return mysqlctl.FakeBackupHandleAddFileReturn{WriteCloser: newBuffer}
	}

	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	ctx, cancel := context.WithCancel(ctx)
	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewMemoryLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NewFakeStats(),
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)
	cancel()

	require.NoError(t, err)
	require.Equal(t, mysqlctl.BackupUsable, backupResult)

	// Parse the MANIFEST and verify all file entries have non-empty hashes.
	manifestBuf, ok := bufferPerFiles["MANIFEST"]
	require.True(t, ok, "MANIFEST should have been written")

	var manifest struct {
		FileEntries []mysqlctl.FileEntry
	}
	require.NoError(t, json.Unmarshal(manifestBuf.Bytes(), &manifest))

	require.NotEmpty(t, manifest.FileEntries, "manifest should contain file entries")
	for _, fe := range manifest.FileEntries {
		assert.NotEmptyf(t, fe.Hash, "file %s should have a non-empty hash in the manifest", fe.Name)
	}
}

func TestRestoreChunkedCorruptedBackup(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	const chunkSize = 4 * 1024 * 1024 // 4MiB (minimum allowed)
	const fileSize = 12 * 1024 * 1024 // 12MiB → 3 chunks per file

	fs := servenv.GetFlagSetFor("vtbackup")
	oldThreshold := fs.Lookup("builtinbackup-file-chunk-threshold").Value.String()
	oldSize := fs.Lookup("builtinbackup-file-chunk-size").Value.String()
	require.NoError(t, fs.Set("builtinbackup-file-chunk-threshold", strconv.Itoa(chunkSize)))
	require.NoError(t, fs.Set("builtinbackup-file-chunk-size", strconv.Itoa(chunkSize)))
	t.Cleanup(func() {
		fs.Set("builtinbackup-file-chunk-threshold", oldThreshold)
		fs.Set("builtinbackup-file-chunk-size", oldSize)
	})

	backupRoot, keyspace, shard, ts := SetupCluster(ctx, t, 1, 1, fileSize)

	be := &mysqlctl.BuiltinBackupEngine{}

	oldDeadline := SetBuiltinBackupMysqldDeadline(time.Second)
	defer SetBuiltinBackupMysqldDeadline(oldDeadline)

	bh := filebackupstorage.NewBackupHandle(nil, "", "", false)

	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	backupResult, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logutil.NewConsoleLogger(),
		Mysqld: mysqld,
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NewFakeStats(),
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}, bh)

	require.NoError(t, err)
	require.Equal(t, mysqlctl.BackupUsable, backupResult)

	// Find a chunk file to tamper with.
	tamperedChunkPath := path.Join(filebackupstorage.FileBackupStorageRoot, "0-1")
	originalData, err := os.ReadFile(tamperedChunkPath)
	require.NoError(t, err)
	require.NotEmpty(t, originalData)

	restoreParams := mysqlctl.RestoreParams{
		Cnf: &mysqlctl.Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
			BinLogPath:            path.Join(backupRoot, "binlog"),
			RelayLogPath:          path.Join(backupRoot, "relaylog"),
			RelayLogIndexPath:     path.Join(backupRoot, "relaylogindex"),
			RelayLogInfoPath:      path.Join(backupRoot, "relayloginfo"),
		},
		Logger:               logutil.NewConsoleLogger(),
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		DeleteBeforeRestore:  false,
		DbName:               "test",
		Keyspace:             "test",
		Shard:                "-",
		StartTime:            time.Now(),
		RestoreToPos:         replication.Position{},
		RestoreToTimestamp:   time.Time{},
		DryRun:               false,
		Stats:                backupstats.NewFakeStats(),
		MysqlShutdownTimeout: MysqlShutdownTimeout,
	}

	t.Run("TruncatedChunk", func(t *testing.T) {
		// Truncate chunk to half its size — decompression encounters unexpected EOF.
		truncated := originalData[:len(originalData)/2]
		require.NoError(t, os.WriteFile(tamperedChunkPath, truncated, 0o644))
		defer os.WriteFile(tamperedChunkPath, originalData, 0o644)

		fakedb := fakesqldb.New(t)
		defer fakedb.Close()
		mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
		defer mysqld.Close()
		mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

		restoreParams.Mysqld = mysqld
		restoreParams.Stats = backupstats.NewFakeStats()

		bh := filebackupstorage.NewBackupHandle(nil, "", "", true)
		_, err := be.ExecuteRestore(ctx, restoreParams, bh)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to copy chunk 0-1: unexpected EOF")
	})

	t.Run("CorruptedData", func(t *testing.T) {
		// Overwrite chunk with garbage at the original size — decompression fails.
		garbage := bytes.Repeat([]byte("X"), len(originalData))
		require.NoError(t, os.WriteFile(tamperedChunkPath, garbage, 0o644))
		defer os.WriteFile(tamperedChunkPath, originalData, 0o644)

		fakedb := fakesqldb.New(t)
		defer fakedb.Close()
		mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
		defer mysqld.Close()
		mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

		restoreParams.Mysqld = mysqld
		restoreParams.Stats = backupstats.NewFakeStats()

		bh := filebackupstorage.NewBackupHandle(nil, "", "", true)
		_, err := be.ExecuteRestore(ctx, restoreParams, bh)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "can't create decompressor: gzip: invalid header")
	})

	t.Run("MissingChunk", func(t *testing.T) {
		// Delete the chunk file entirely.
		require.NoError(t, os.Remove(tamperedChunkPath))
		defer os.WriteFile(tamperedChunkPath, originalData, 0o644)

		fakedb := fakesqldb.New(t)
		defer fakedb.Close()
		mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
		defer mysqld.Close()
		mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

		restoreParams.Mysqld = mysqld
		restoreParams.Stats = backupstats.NewFakeStats()

		bh := filebackupstorage.NewBackupHandle(nil, "", "", true)
		_, err := be.ExecuteRestore(ctx, restoreParams, bh)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "can't open source chunk 0-1 for reading")
	})
}
