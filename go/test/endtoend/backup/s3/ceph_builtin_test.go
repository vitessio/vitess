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

package s3

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/blackbox"
	"vitess.io/vitess/go/vt/mysqlctl/cephbackupstorage"
	"vitess.io/vitess/go/vt/servenv"
)

// TestCephBackupAndRestore exercises cephbackupstorage against the live object
// store provisioned by setup-microceph (or AWS_* env vars locally), covering
// both single-PUT (MANIFEST) and multipart (>5MiB) uploads, ListBackups,
// ExecuteRestore, and RemoveBackup.
func TestCephBackupAndRestore(t *testing.T) {
	checkEnvForS3(t)
	if os.Getenv("GITHUB_ACTIONS") == "" && os.Getenv("VITESS_TEST_CEPH") == "" {
		t.Skip("skipping Ceph test locally; set VITESS_TEST_CEPH=1 with static SigV2 credentials to run it")
	}
	env := s3EnvFromEnvironment()

	u, err := url.Parse(env.endpoint)
	require.NoError(t, err)
	require.NotEmpty(t, u.Host, "AWS_ENDPOINT must include host: %q", env.endpoint)

	cfgPath := filepath.Join(t.TempDir(), "ceph_backup_config.json")
	cfgData, err := json.Marshal(map[string]any{
		"accessKey": env.accessKey,
		"secretKey": env.secretKey,
		"endPoint":  u.Host,
		"useSSL":    u.Scheme == "https",
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cfgPath, cfgData, 0o600))

	fs := servenv.GetFlagSetFor("vtbackup")
	oldCfgPath := fs.Lookup("ceph-backup-storage-config").Value.String()
	require.NoError(t, fs.Set("ceph-backup-storage-config", cfgPath))
	t.Cleanup(func() {
		_ = fs.Set("ceph-backup-storage-config", oldCfgPath)
	})

	ctx := t.Context()

	bs := &cephbackupstorage.CephBackupStorage{}
	t.Cleanup(func() {
		_ = bs.Close()
	})

	if host := u.Hostname(); os.Getenv("GITHUB_ACTIONS") != "" && (host == "localhost" || host == "127.0.0.1") {
		missingDir := fmt.Sprintf("missing-ceph-e2e-%d/0", time.Now().UnixNano())
		bhs, err := bs.ListBackups(ctx, missingDir)
		require.NoError(t, err)
		assert.Empty(t, bhs)
	}

	const (
		dirs        = 2
		filesPerDir = 1
		fileSize    = 6 * 1024 * 1024 // >5MiB to exercise multipart upload alongside single-PUT MANIFEST
	)
	backupRoot, keyspace, shard, ts := blackbox.SetupCluster(ctx, t, dirs, filesPerDir, fileSize)

	oldDeadline := blackbox.SetBuiltinBackupMysqldDeadline(time.Second)
	defer blackbox.SetBuiltinBackupMysqldDeadline(oldDeadline)

	be := &mysqlctl.BuiltinBackupEngine{}
	logger := logutil.NewMemoryLogger()
	fakeStats := backupstats.NewFakeStats()

	// Use env.bucket as the first path segment so alterBucketName targets the
	// pre-provisioned bucket (safe for both MicroCeph and scoped S3 credentials).
	dir := path.Join(env.bucket, fmt.Sprintf("ceph-e2e-%d", time.Now().UnixNano()))
	name := t.Name()

	bh, err := bs.StartBackup(ctx, dir, name)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		require.NoError(t, bs.RemoveBackup(cleanupCtx, dir, name))
	})

	fakedb := fakesqldb.New(t)
	defer fakedb.Close()
	mysqld := mysqlctl.NewFakeMysqlDaemon(fakedb)
	defer mysqld.Close()
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	result, err := be.ExecuteBackup(ctx, mysqlctl.BackupParams{
		Logger: logger,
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
		MysqlShutdownTimeout: blackbox.MysqlShutdownTimeout,
	}, bh)
	require.NoError(t, err)
	require.Equal(t, mysqlctl.BackupUsable, result)

	bhs, err := bs.ListBackups(ctx, dir)
	require.NoError(t, err)
	require.Len(t, bhs, 1)
	assert.Equal(t, name, bhs[0].Name())

	restoreStats := backupstats.NewFakeStats()
	restoreDB := fakesqldb.New(t)
	defer restoreDB.Close()
	restoreMysqld := mysqlctl.NewFakeMysqlDaemon(restoreDB)
	defer restoreMysqld.Close()
	restoreMysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}

	bm, err := be.ExecuteRestore(ctx, mysqlctl.RestoreParams{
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
		Mysqld:               restoreMysqld,
		Concurrency:          2,
		HookExtraEnv:         map[string]string{},
		DbName:               "test",
		Keyspace:             keyspace,
		Shard:                shard,
		StartTime:            time.Now(),
		RestoreToPos:         replication.Position{},
		RestoreToTimestamp:   time.Time{},
		Stats:                restoreStats,
		MysqlShutdownTimeout: blackbox.MysqlShutdownTimeout,
	}, bhs[0])
	require.NoError(t, err)
	assert.NotNil(t, bm)

	restoreSS := blackbox.GetStats(restoreStats)
	assert.Equal(t, dirs*filesPerDir*fileSize, restoreSS.DestinationWriteBytes)

	require.NoError(t, bs.RemoveBackup(ctx, dir, name))
	bhs, err = bs.ListBackups(ctx, dir)
	require.NoError(t, err)
	assert.Empty(t, bhs)
}
