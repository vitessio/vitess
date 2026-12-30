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

package vtbackup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/stats/opentsdb"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/utils"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl"
)

var vtInsertTest = `
		create table if not exists vt_insert_test (
		id bigint auto_increment,
		msg varchar(64),
		primary key (id)
		) Engine=InnoDB;`

func TestFailingReplication(t *testing.T) {
	prepareCluster(t)

	// Run the entire backup test
	firstBackupTest(t, false)

	// Insert one more row, the primary will be ahead of the last backup
	_, err := primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test_failure')", keyspaceName, true)
	require.NoError(t, err)

	// Disable replication from the primary by removing the grants to 'vt_repl'.
	_, err = primary.VttabletProcess.QueryTablet("REVOKE REPLICATION SLAVE ON *.* FROM 'vt_repl'@'%';", keyspaceName, true)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet("FLUSH PRIVILEGES;", keyspaceName, true)
	require.NoError(t, err)

	// Take a backup with vtbackup: the process should fail entirely as it cannot replicate from the primary.
	_, err = startVtBackup(t, false, false, false)
	require.Error(t, err)

	// keep in mind how many backups we have right now
	backups, err := listBackups(shardKsName)
	require.NoError(t, err)

	// In 30 seconds, grant the replication permission again to 'vt_repl'.
	// This will mean that vtbackup should fail to replicate for ~30 seconds, until we grant the permission again.
	go func() {
		<-time.After(30 * time.Second)
		_, err = primary.VttabletProcess.QueryTablet("GRANT REPLICATION SLAVE ON *.* TO 'vt_repl'@'%';", keyspaceName, true)
		if !assert.NoError(t, err) {
			return
		}
		_, err = primary.VttabletProcess.QueryTablet("FLUSH PRIVILEGES;", keyspaceName, true)
		if !assert.NoError(t, err) {
			return
		}
	}()

	startTime := time.Now()
	// this will initially be stuck trying to replicate from the primary, and once we re-grant the permission in
	// the goroutine above, the process will work and complete successfully.
	_ = vtBackup(t, false, false, false)

	require.GreaterOrEqual(t, time.Since(startTime).Seconds(), float64(30))

	verifyBackupCount(t, shardKsName, len(backups)+1)

	removeBackups(t)
	verifyBackupCount(t, shardKsName, 0)

	tearDown(t, true)
}

func TestTabletInitialBackup(t *testing.T) {
	// Test Initial Backup Flow
	//    TestTabletInitialBackup will:
	//    - Create a shard using vtbackup and --initial-backup
	//    - Create the rest of the cluster restoring from backup
	//    - Externally Reparenting to a primary tablet
	//    - Insert Some data
	//    - Verify that the cluster is working
	//    - Take a Second Backup
	//    - Bring up a second replica, and restore from the second backup
	//    - list the backups, remove them

	prepareCluster(t)

	// Run the entire backup test
	firstBackupTest(t, true)

	tearDown(t, true)
}

func prepareCluster(t *testing.T) {
	dataPointReader := vtBackup(t, true, false, false)
	verifyBackupCount(t, shardKsName, 1)
	verifyBackupStats(t, dataPointReader, true /* initialBackup */)

	// Initialize the tablets
	initTablets(t, false, false)

	assertMysqldIsSuperReadOnly(t, primary)
	assertMysqldIsSuperReadOnly(t, replica1)

	// Restore the Tablet
	restore(t, primary, "replica", "NOT_SERVING")
	// restore() returns as soon as the vttablet's HTTP endpoint is responsive,
	// but RestoreData runs in the background and holds the actionSema for the
	// entire duration of the restore. We need to wait for it to finish before
	// issuing RPCs like SetWritable that also need the actionSema.
	waitForRestoreComplete(t, primary.VttabletProcess, 180*time.Second)
	// Vitess expects that the user has set the database into ReadWrite mode before calling
	// TabletExternallyReparented
	err := localCluster.VtctldClientProcess.ExecuteCommand(
		"SetWritable", primary.Alias, "true",
	)
	require.NoError(t, err)
	err = localCluster.VtctldClientProcess.ExecuteCommand(
		"TabletExternallyReparented", primary.Alias,
	)
	require.NoError(t, err)
	restore(t, replica1, "replica", "SERVING")
}

func TestTabletBackupOnly(t *testing.T) {
	// Test Backup Flow
	//    TestTabletBackupOnly will:
	//    - Create a shard using regular init & start tablet
	//    - Run InitShardPrimary to start replication
	//    - Insert Some data
	//    - Verify that the cluster is working
	//    - Take a Second Backup
	//    - Bring up a second replica, and restore from the second backup
	//    - list the backups, remove them

	// Reset the tablet object values in order on init tablet in the next step.
	primary.VttabletProcess.ServingStatus = "NOT_SERVING"
	replica1.VttabletProcess.ServingStatus = "NOT_SERVING"

	initTablets(t, true, true)
	firstBackupTest(t, true)

	tearDown(t, true)
}

func firstBackupTest(t *testing.T, removeBackup bool) {
	// Test First Backup flow.
	//
	//    firstBackupTest will:
	//    - create a shard with primary and replica1 only
	//    - run InitShardPrimary
	//    - insert some data
	//    - take a backup
	//    - insert more data on the primary
	//    - bring up replica2 after the fact, let it restore the backup
	//    - check all data is right (before+after backup data)
	//    - list the backup, remove it

	// Store initial backup counts
	backups, err := listBackups(shardKsName)
	require.NoError(t, err)

	// insert data on primary, wait for replica to get it
	_, err = primary.VttabletProcess.QueryTablet(vtInsertTest, keyspaceName, true)
	require.NoError(t, err)
	// Add a single row with value 'test1' to the primary tablet
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test1')", keyspaceName, true)
	require.NoError(t, err)

	// Check that the specified tablet has the expected number of rows
	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 1)

	// backup the replica
	log.Info(fmt.Sprintf("taking backup %s", time.Now()))
	dataPointReader := vtBackup(t, false, true, true)
	log.Info(fmt.Sprintf("done taking backup %s", time.Now()))

	// check that the backup shows up in the listing
	verifyBackupCount(t, shardKsName, len(backups)+1)
	// check that backup stats are what we expect
	verifyBackupStats(t, dataPointReader, false /* initialBackup */)

	// insert more data on the primary
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test2')", keyspaceName, true)
	require.NoError(t, err)
	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 2)

	// even though we change the value of compression it won't affect
	// decompression since it gets its value from MANIFEST file, created
	// as part of backup.
	mysqlctl.CompressionEngineName = "lz4"
	defer func() { mysqlctl.CompressionEngineName = "pgzip" }()
	// now bring up the other replica, letting it restore from backup.
	err = localCluster.InitTablet(replica2, keyspaceName, shardName)
	require.NoError(t, err)
	restore(t, replica2, "replica", "SERVING")
	// check the new replica has the data; VerifyRowsInTablet polls for up to
	// 60s, which covers replica2's remaining catch-up time after the restore.
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 2)

	if removeBackup {
		removeBackups(t)
		verifyBackupCount(t, shardKsName, 0)
	}
}

func startVtBackup(t *testing.T, initialBackup bool, restartBeforeBackup, disableRedoLog bool, additionalArgs ...string) (*os.File, error) {
	mysqlSocket, err := os.CreateTemp("", "vtbackup_test_mysql.sock")
	require.NoError(t, err)
	defer os.Remove(mysqlSocket.Name())

	// Prepare opentsdb stats file path.
	statsPath := path.Join(t.TempDir(), fmt.Sprintf("opentsdb.%s.txt", t.Name()))

	// Take the back using vtbackup executable
	extraArgs := []string{
		"--allow-first-backup",
		"--db-credentials-file", dbCredentialFile,
		"--mysql-socket", mysqlSocket.Name(),

		// Use opentsdb for stats.
		"--stats-backend", "opentsdb",
		// Write stats to file for reading afterwards.
		"--opentsdb-uri", "file://" + statsPath,
	}
	if restartBeforeBackup {
		extraArgs = append(extraArgs, "--restart-before-backup")
	}
	if disableRedoLog {
		extraArgs = append(extraArgs, "--disable-redo-log")
	}
	extraArgs = append(extraArgs, additionalArgs...)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	verifyErrCh := make(chan error, 1)
	if !initialBackup && disableRedoLog {
		go func() {
			verifyErrCh <- verifyDisableEnableRedoLogs(ctx, mysqlSocket.Name())
		}()
	} else {
		verifyErrCh <- nil
	}

	log.Info(fmt.Sprintf("starting backup tablet %s", time.Now()))
	err = localCluster.StartVtbackup(newInitDBFile, initialBackup, keyspaceName, shardName, cell, extraArgs...)
	// The backup is done (or failed); stop the redo-log monitor and collect its result.
	cancel()
	verifyErr := <-verifyErrCh
	if err != nil {
		return nil, err
	}
	if verifyErr != nil {
		return nil, verifyErr
	}

	f, err := os.OpenFile(statsPath, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func vtBackup(t *testing.T, initialBackup bool, restartBeforeBackup, disableRedoLog bool) *opentsdb.DataPointReader {
	f, err := startVtBackup(t, initialBackup, restartBeforeBackup, disableRedoLog)
	require.NoError(t, err)
	return opentsdb.NewDataPointReader(f)
}

func verifyBackupCount(t *testing.T, shardKsName string, expected int) []string {
	backups, err := listBackups(shardKsName)
	require.NoError(t, err)
	assert.Lenf(t, backups, expected, "invalid number of backups")
	return backups
}

func listBackups(shardKsName string) ([]string, error) {
	backups, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput(
		"GetBackups", shardKsName,
	)
	if err != nil {
		return nil, err
	}
	result := strings.Split(backups, "\n")
	var returnResult []string
	for _, str := range result {
		if str != "" {
			returnResult = append(returnResult, str)
		}
	}
	return returnResult, nil
}

func removeBackups(t *testing.T) {
	// Remove all the backups from the shard
	backups, err := listBackups(shardKsName)
	require.NoError(t, err)
	for _, backup := range backups {
		_, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput(
			"RemoveBackup", shardKsName, backup,
		)
		require.NoError(t, err)
	}
}

func initTablets(t *testing.T, startTablet bool, initShardPrimary bool) {
	// Initialize tablets
	for _, tablet := range []cluster.Vttablet{*primary, *replica1} {
		err := localCluster.InitTablet(&tablet, keyspaceName, shardName)
		require.NoError(t, err)

		if startTablet {
			err = tablet.VttabletProcess.Setup()
			require.NoError(t, err)
		}
	}

	if initShardPrimary {
		// choose primary and start replication
		err := localCluster.VtctldClientProcess.InitShardPrimary(keyspaceName, shardName, cell, primary.TabletUID)
		require.NoError(t, err)
	}
}

func restore(t *testing.T, tablet *cluster.Vttablet, tabletType string, waitForState string) {
	// Erase mysql/tablet dir, then start tablet with restore enabled.
	log.Info(fmt.Sprintf("restoring tablet %s", time.Now()))
	resetTabletDirectory(t, *tablet, true)

	// Start tablets
	tablet.VttabletProcess.ExtraArgs = []string{"--db-credentials-file", dbCredentialFile}
	tablet.VttabletProcess.TabletType = tabletType
	tablet.VttabletProcess.ServingStatus = waitForState
	tablet.VttabletProcess.SupportsBackup = true
	err := tablet.VttabletProcess.Setup()
	require.NoError(t, err)
}

// waitForRestoreComplete waits for a vttablet's background restore to finish.
// The tablet type transitions replica -> restore -> replica during a restore.
// This function polls until it observes "restore" and then sees "replica" again.
// If the restore completes faster than the polling interval and "restore" is
// never observed, the function returns since the restore is already done.
func waitForRestoreComplete(t *testing.T, vttablet *cluster.VttabletProcess, timeout time.Duration) {
	t.Helper()
	sawRestore := false
	assert.Eventually(t, func() bool {
		tabletType := vttablet.GetTabletType()
		if tabletType == "restore" {
			sawRestore = true
		}
		return sawRestore && tabletType == "replica"
	}, timeout, 300*time.Millisecond)
	if sawRestore {
		require.Equal(t, "replica", vttablet.GetTabletType(), "timed out waiting for tablet restore to complete")
	}
	// If we never observed "restore" type, the restore likely completed
	// before we started polling. Nothing to wait for.
}

func resetTabletDirectory(t *testing.T, tablet cluster.Vttablet, initMysql bool) {
	extraArgs := []string{"--db-credentials-file", dbCredentialFile}
	tablet.MysqlctlProcess.ExtraArgs = extraArgs

	// Teardown Tablet
	err := tablet.VttabletProcess.TearDown()
	require.NoError(t, err)

	// Shutdown Mysql
	err = tablet.MysqlctlProcess.Stop()
	require.NoError(t, err)

	// Clear out the previous data
	tablet.MysqlctlProcess.CleanupFiles(tablet.TabletUID)

	if initMysql {
		// Init the Mysql
		tablet.MysqlctlProcess.InitDBFile = newInitDBFile
		err = tablet.MysqlctlProcess.Start()
		require.NoError(t, err)
	}
}

func tearDown(t *testing.T, initMysql bool) {
	// reset replication
	for _, db := range []string{"_vt", "vt_insert_test"} {
		_, err := primary.VttabletProcess.QueryTablet("drop database if exists "+db, keyspaceName, true)
		require.NoError(t, err)
	}
	caughtUp := waitForReplicationToCatchup([]cluster.Vttablet{*replica1, *replica2})
	require.True(t, caughtUp, "Timed out waiting for all replicas to catch up")

	promoteCommands := []string{"STOP REPLICA", "RESET REPLICA ALL"}

	disableSemiSyncCommandsSource := []string{"SET GLOBAL rpl_semi_sync_source_enabled = false", " SET GLOBAL rpl_semi_sync_replica_enabled = false"}
	disableSemiSyncCommandsMaster := []string{"SET GLOBAL rpl_semi_sync_master_enabled = false", " SET GLOBAL rpl_semi_sync_slave_enabled = false"}

	for _, tablet := range []cluster.Vttablet{*primary, *replica1, *replica2} {
		resetCmd, err := tablet.VttabletProcess.ResetBinaryLogsCommand()
		require.NoError(t, err)
		cmds := append(promoteCommands, resetCmd)
		err = tablet.VttabletProcess.QueryTabletMultiple(cmds, keyspaceName, true)
		require.NoError(t, err)
		semisyncType, err := tablet.VttabletProcess.SemiSyncExtensionLoaded()
		require.NoError(t, err)

		switch semisyncType {
		case mysql.SemiSyncTypeSource:
			err = tablet.VttabletProcess.QueryTabletMultiple(disableSemiSyncCommandsSource, keyspaceName, true)
			require.NoError(t, err)
		case mysql.SemiSyncTypeMaster:
			err = tablet.VttabletProcess.QueryTabletMultiple(disableSemiSyncCommandsMaster, keyspaceName, true)
			require.NoError(t, err)
		}
	}

	for _, tablet := range []cluster.Vttablet{*primary, *replica1, *replica2} {
		resetTabletDirectory(t, tablet, initMysql)
		// DeleteTablet on a primary will cause tablet to shutdown, so should only call it after tablet is already shut down
		err := localCluster.VtctldClientProcess.ExecuteCommand("DeleteTablets", "--allow-primary", tablet.Alias)
		require.NoError(t, err)
	}
}

func verifyDisableEnableRedoLogs(ctx context.Context, mysqlSocket string) error {
	params := cluster.NewConnParams(0, dbPassword, mysqlSocket, keyspaceName)

	for {
		select {
		case <-time.After(100 * time.Millisecond):
			// Connect to vtbackup mysqld.
			conn, err := mysql.Connect(ctx, &params)
			if err != nil {
				// Keep trying, vtbackup mysqld may not be ready yet.
				continue
			}

			// Check if server supports disable/enable redo log.
			qr, err := conn.ExecuteFetch("SELECT 1 FROM performance_schema.global_status WHERE variable_name = 'innodb_redo_log_enabled'", 1, false)
			if err != nil {
				return err
			}
			// If not, there's nothing to test.
			if len(qr.Rows) == 0 {
				return nil
			}

			// MY-013600
			// https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html#error_er_ib_wrn_redo_disabled
			qr, err = conn.ExecuteFetch("SELECT 1 FROM performance_schema.error_log WHERE data like '%InnoDB redo logging is disabled%'", 1, false)
			if err != nil {
				return err
			}
			if len(qr.Rows) != 1 {
				// Keep trying, possible we haven't disabled yet.
				continue
			}

			// MY-013601
			// https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html#error_er_ib_wrn_redo_enabled
			qr, err = conn.ExecuteFetch("SELECT 1 FROM performance_schema.error_log WHERE data like '%InnoDB redo logging is enabled%'", 1, false)
			if err != nil {
				return err
			}
			if len(qr.Rows) != 1 {
				// Keep trying, possible we haven't disabled yet.
				continue
			}

			// Success
			return nil
		case <-ctx.Done():
			return errors.New("failed to verify disable/enable redo log")
		}
	}
}

// TestVtBackupWithChunking verifies that the vtbackup binary accepts chunking
// flags and produces a chunked backup. It then restores the chunked backup on
// replica2 and verifies the data is intact.
func TestVtBackupWithChunking(t *testing.T) {
	// Chunked backups are a v25 feature; older vtbackups don't have the
	// chunking flags, and older vttablets can't restore them.
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtbackup")
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vttablet")
	prepareCluster(t)

	_, err := primary.VttabletProcess.QueryTablet(vtInsertTest, keyspaceName, true)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test1')", keyspaceName, true)
	require.NoError(t, err)

	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 1)

	_, err = startVtBackup(
		t, false, true, false,
		"--builtinbackup-file-chunk-threshold", "4194304",
		"--builtinbackup-file-chunk-size", "4194304",
	)
	require.NoError(t, err)

	backups, err := listBackups(shardKsName)
	require.NoError(t, err)
	require.NotEmpty(t, backups)

	backupLocation := path.Join(localCluster.VtbackupProcess.FileBackupStorageRoot, keyspaceName, shardName, backups[len(backups)-1])
	manifestData, err := os.ReadFile(path.Join(backupLocation, "MANIFEST"))
	require.NoError(t, err)

	var manifest struct {
		FileEntries []mysqlctl.FileEntry
	}
	require.NoError(t, json.Unmarshal(manifestData, &manifest))

	chunkedFiles := 0
	for _, fe := range manifest.FileEntries {
		if len(fe.Chunks) > 0 {
			chunkedFiles++
			t.Logf("File %s: %d chunks", fe.Name, len(fe.Chunks))
		}
	}
	assert.Positive(t, chunkedFiles, "expected at least one file with chunks in MANIFEST")

	err = localCluster.InitTablet(replica2, keyspaceName, shardName)
	require.NoError(t, err)
	restore(t, replica2, "replica", "SERVING")
	waitForRestoreComplete(t, replica2.VttabletProcess, 180*time.Second)
	waitForReplicationToCatchup([]cluster.Vttablet{*replica2})
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 1)

	removeBackups(t)
	tearDown(t, true)
}

// corruptBackup overwrites one data file of the named backup with garbage, so that restoring the
// backup fails.
func corruptBackup(t *testing.T, backupName string) {
	backupDir := path.Join(localCluster.VtbackupProcess.FileBackupStorageRoot, keyspaceName, shardName, backupName)
	entries, err := os.ReadDir(backupDir)
	require.NoError(t, err)

	for _, entry := range entries {
		if entry.IsDir() || entry.Name() == "MANIFEST" {
			continue
		}
		require.NoError(t, os.WriteFile(path.Join(backupDir, entry.Name()), []byte("CORRUPTED_FOR_TEST_DO_NOT_USE"), 0o644))
		return
	}
	require.FailNow(t, "expected at least one data file to corrupt in the backup")
}

// TestVtBackupRestoreFallbackToOlderBackup verifies that with --restore-fallback-to-older-backup
// vtbackup restores the previous backup when the newest one is corrupt, catches up from the
// primary and takes a new backup. replica2 then restores that new backup and has the rows written
// after both older backups.
func TestVtBackupRestoreFallbackToOlderBackup(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtbackup")
	prepareCluster(t)

	_, err := primary.VttabletProcess.QueryTablet(vtInsertTest, keyspaceName, true)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test1')", keyspaceName, true)
	require.NoError(t, err)
	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 1)

	// The shard has the initial backup and this one, which is the newest.
	_, err = startVtBackup(t, false, true, false)
	require.NoError(t, err)
	backups := verifyBackupCount(t, shardKsName, 2)
	corruptBackup(t, backups[len(backups)-1])

	// The primary is ahead of both backups.
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test2')", keyspaceName, true)
	require.NoError(t, err)
	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 2)

	_, err = startVtBackup(t, false, true, false, "--restore-fallback-to-older-backup")
	require.NoError(t, err, "expected vtbackup to restore the older backup and take a new one")
	verifyBackupCount(t, shardKsName, 3)

	err = localCluster.InitTablet(replica2, keyspaceName, shardName)
	require.NoError(t, err)
	restore(t, replica2, "replica", "SERVING")
	waitForRestoreComplete(t, replica2.VttabletProcess, 180*time.Second)
	waitForReplicationToCatchup([]cluster.Vttablet{*replica2})
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 2)

	removeBackups(t)
	tearDown(t, true)
}

// assertMysqldIsSuperReadOnly verifies that writes against the tablet's
// mysqld fail because it runs in super-read-only mode. It uses a
// direct connection with a single attempt: the QueryTablet helper retries
// failing statements for ~10s each, but here the failure is the assertion.
func assertMysqldIsSuperReadOnly(t *testing.T, tablet *cluster.Vttablet) {
	conn, err := tablet.VttabletProcess.TabletConnWithContext(t.Context(), keyspaceName, false)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecuteFetch("create database testdb_fail", 1000, true)
	require.ErrorContains(t, err, "The MySQL server is running with the --super-read-only option so it cannot execute this statement")
}

// This helper function wait for all replicas to catch-up the replication.
// It does this by querying the status detail url of each replica and find the lag.
func waitForReplicationToCatchup(tablets []cluster.Vttablet) bool {
	endTime := time.Now().Add(time.Second * 30)
	timeout := time.After(time.Until(endTime))
	// key-value structure returned by status url.
	type kv struct {
		Key   string
		Class string
		Value string
	}
	// defining a struct instance
	var statuslst []kv
	for {
		select {
		case <-timeout:
			return false
		default:
			replicaCount := 0
			for _, tablet := range tablets {
				status := tablet.VttabletProcess.GetStatusDetails()
				json.Unmarshal([]byte(status), &statuslst)
				for _, obj := range statuslst {
					if obj.Key == "Replication Lag" && obj.Value == "0s" {
						replicaCount++
					}
				}
				if replicaCount == len(tablets) {
					return true
				}
			}
			time.Sleep(time.Second * 1)
		}
	}
}

func verifyBackupStats(t *testing.T, dataPointReader *opentsdb.DataPointReader, initialBackup bool) {
	// During execution, the following phases will become active, in order.
	var expectActivePhases []string
	if initialBackup {
		expectActivePhases = []string{
			"initialbackup",
		}
	} else {
		expectActivePhases = []string{
			"restorelastbackup",
			"catchupreplication",
			"takenewbackup",
		}
	}

	// Sequence of phase activity.
	activePhases := make([]string, 0)

	// Last seen phase values.
	phaseValues := make(map[string]int64)

	// Scan for phase activity until all we're out of stats to scan.
	for dataPoint, err := dataPointReader.Read(); !errors.Is(err, io.EOF); dataPoint, err = dataPointReader.Read() {
		// We're only interested in "vtbackup.phase" metrics in this test.
		if dataPoint.Metric != "vtbackup.phase" {
			continue
		}

		phase := dataPoint.Tags["phase"]
		value := int64(dataPoint.Value)
		lastValue, ok := phaseValues[phase]

		// The value should always be 0 or 1.
		require.True(t, int64(0) == value || int64(1) == value)

		// The first time the phase is reported, it should be 0.
		if !ok {
			require.Equal(t, int64(0), value)
		}

		// Eventually the phase should go active. The next time it reports,
		// it should go inactive.
		if lastValue == 1 {
			require.Equal(t, int64(0), value)
		}

		// Record current value.
		phaseValues[phase] = value

		// Add phase to sequence once it goes from active to inactive.
		if lastValue == 1 && value == 0 {
			activePhases = append(activePhases, phase)
		}

		// Verify at most one phase is active.
		activeCount := 0
		for _, value := range phaseValues {
			if value == int64(0) {
				continue
			}

			activeCount++
			require.LessOrEqual(t, activeCount, 1)
		}
	}

	// Verify phase sequences.
	require.Equal(t, expectActivePhases, activePhases)
}

// TestVtBackupWithBinlogs checks that vtbackup --include-binlogs backs up binlogs
// when the backup it restores has none, and carries the binlog history forward when
// it does: vtbackup restores that backup's binlogs, here from a BackupShard backup,
// and backs them up again with the new ones. The restore keeps each binlog's
// original mtime, so binlogs past
// binlog_expire_logs_seconds are purged when mysqld starts and drop out of the next
// backup. A vttablet older than v25 restores only the data of such a backup.
func TestVtBackupWithBinlogs(t *testing.T) {
	// --include-binlogs is a v25 feature of both vtbackup and BackupShard's vttablet.
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtbackup")
	vttabletVersion, err := cluster.GetMajorVersion("vttablet")
	require.NoError(t, err)
	prepareCluster(t)

	_, err = primary.VttabletProcess.QueryTablet(vtInsertTest, keyspaceName, true)
	require.NoError(t, err)
	insertRow := func(msg string, rows int) {
		_, err := primary.VttabletProcess.QueryTablet(fmt.Sprintf("insert into vt_insert_test (msg) values ('%s')", msg), keyspaceName, true)
		require.NoError(t, err)
		cluster.VerifyRowsInTablet(t, replica1, keyspaceName, rows)
	}
	// restoreReplica2 brings up replica2 from the latest backup, which must hold the
	// given number of rows, and checks that it replicates from the backup's position.
	restoreReplica2 := func(rows int) {
		err := localCluster.InitTablet(replica2, keyspaceName, shardName)
		require.NoError(t, err)
		restore(t, replica2, "replica", "SERVING")
		waitForRestoreComplete(t, replica2.VttabletProcess, 180*time.Second)
		cluster.VerifyRowsInTablet(t, replica2, keyspaceName, rows)
		insertRow("after-restore", rows+1)
		cluster.VerifyRowsInTablet(t, replica2, keyspaceName, rows+1)
	}
	insertRow("binlogs1", 1)

	_, err = startVtBackup(t, false, false, false, "--include-binlogs")
	require.NoError(t, err)
	backupA := lastBackupBinlogs(t)
	require.NotEmpty(t, backupA)

	if vttabletVersion < 25 {
		restoreReplica2(1)
		removeBackups(t)
		tearDown(t, true)
		return
	}

	// Back-date replica1's oldest binlog past the default binlog_expire_logs_seconds,
	// so it is backed up with that mtime. Shutting down a replica's mysqld for the
	// backup first rotates its binlogs (prepareReplicaForShutdown), which would
	// expire the binlog, so replica1 keeps it for a year until its mysqld restart
	// after the backup restores the default.
	insertRow("binlogs2", 2)
	err = replica1.VttabletProcess.QueryTabletMultiple([]string{
		"set global binlog_expire_logs_seconds = 31536000",
		"flush binary logs",
	}, keyspaceName, true)
	require.NoError(t, err)
	rs, err := replica1.VttabletProcess.QueryTablet("show binary logs", keyspaceName, true)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(rs.Rows), 2)
	oldestBinlog := rs.Rows[0][0].ToString()
	rs, err = replica1.VttabletProcess.QueryTablet("select @@global.log_bin_basename", keyspaceName, true)
	require.NoError(t, err)
	oldMtime := time.Now().Add(-30 * 24 * time.Hour)
	require.NoError(t, os.Chtimes(path.Join(path.Dir(rs.Rows[0][0].ToString()), oldestBinlog), oldMtime, oldMtime))

	err = localCluster.VtctldClientProcess.ExecuteCommand("BackupShard", "--include-binlogs", shardKsName)
	require.NoError(t, err)
	backupC := lastBackupBinlogs(t)
	require.GreaterOrEqual(t, len(backupC), 2)
	expired := backupC[0]
	assert.Equal(t, "binlog."+strings.TrimPrefix(path.Ext(oldestBinlog), "."), expired.Name)
	assert.WithinDuration(t, oldMtime, expired.ModTime, time.Second)

	insertRow("binlogs3", 3)
	_, err = startVtBackup(t, false, false, false, "--include-binlogs")
	require.NoError(t, err)
	backupD := lastBackupBinlogs(t)
	assert.NotContains(t, binlogNames(backupD), expired.Name)
	assert.Subset(t, binlogNames(backupD), binlogNames(backupC[1:]))
	assert.Greater(t, backupD[len(backupD)-1].Name, backupC[len(backupC)-1].Name)

	// A vttablet restores the vtbackup backup and its binlogs.
	restoreReplica2(3)

	removeBackups(t)
	tearDown(t, true)
}

// lastBackupBinlogs returns the binlog entries in the latest backup's MANIFEST.
func lastBackupBinlogs(t *testing.T) []mysqlctl.FileEntry {
	backups, err := listBackups(shardKsName)
	require.NoError(t, err)
	require.NotEmpty(t, backups)
	data, err := os.ReadFile(path.Join(localCluster.VtbackupProcess.FileBackupStorageRoot, keyspaceName, shardName, backups[len(backups)-1], "MANIFEST"))
	require.NoError(t, err)
	var manifest struct {
		IncludesBinlogs   bool
		BinlogFileEntries []mysqlctl.FileEntry
	}
	require.NoError(t, json.Unmarshal(data, &manifest))
	require.True(t, manifest.IncludesBinlogs)
	return manifest.BinlogFileEntries
}

func binlogNames(entries []mysqlctl.FileEntry) (names []string) {
	for _, fe := range entries {
		names = append(names, fe.Name)
	}
	return names
}
