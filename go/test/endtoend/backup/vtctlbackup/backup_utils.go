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

package vtctlbackup

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/json2"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/utils"
	"vitess.io/vitess/go/textutil"
	vtenv "vitess.io/vitess/go/vt/env"
	"vitess.io/vitess/go/vt/grpcclient"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletconn"
)

// constants for test variants
const (
	XtraBackup = iota
	BuiltinBackup
	Mysqlctld
	MySQLShell
	timeout                = time.Duration(60 * time.Second)
	topoConsistencyTimeout = 20 * time.Second
)

var (
	primary          *cluster.Vttablet
	replica1         *cluster.Vttablet
	replica2         *cluster.Vttablet
	replica3         *cluster.Vttablet
	localCluster     *cluster.LocalProcessCluster
	newInitDBFile    string
	currentSetupType int
	cell             = cluster.DefaultCell
	hostname         = "localhost"
	keyspaceName     = "ks"
	dbPassword       = "VtDbaPass"
	shardKsName      = fmt.Sprintf("%s/%s", keyspaceName, shardName)
	dbCredentialFile string
	shardName        = "0"
	commonTabletArg  = getDefaultCommonArgs()

	vtInsertTest = `
		create table vt_insert_test (
			id bigint auto_increment,
			msg varchar(64),
			primary key (id)
			) Engine=InnoDB
		`
	SetupReplica3Tablet func(extraArgs []string) (*cluster.Vttablet, error)
)

type CompressionDetails struct {
	CompressorEngineName            string
	ExternalCompressorCmd           string
	ExternalCompressorExt           string
	ExternalDecompressorCmd         string
	ExternalDecompressorUseManifest bool
	ManifestExternalDecompressorCmd string
}

// LaunchCluster : starts the cluster as per given params.
func LaunchCluster(setupType int, streamMode string, stripes int, cDetails *CompressionDetails) (int, error) {
	currentSetupType = setupType
	localCluster = cluster.NewCluster(cell, hostname)

	// Start topo server
	err := localCluster.StartTopo()
	if err != nil {
		return 1, err
	}

	// Start keyspace
	localCluster.Keyspaces = []cluster.Keyspace{
		{
			Name: keyspaceName,
			Shards: []cluster.Shard{
				{
					Name: shardName,
				},
			},
		},
	}
	shard := &localCluster.Keyspaces[0].Shards[0]

	// Create a new init_db.sql file that sets up passwords for all users.
	// Then we use a db-credentials-file with the passwords.
	// TODO: We could have operated with empty password here. Create a separate test for --db-credentials-file functionality (@rsajwani)
	dbCredentialFile = cluster.WriteDbCredentialToTmp(localCluster.TmpDirectory)
	initDb, _ := os.ReadFile(path.Join(os.Getenv("VTROOT"), "/config/init_db.sql"))
	sql := string(initDb)
	// The original init_db.sql does not have any passwords. Here we update the init file with passwords
	sql, err = utils.GetInitDBSQL(sql, cluster.GetPasswordUpdateSQL(localCluster), "")
	if err != nil {
		return 1, err
	}
	newInitDBFile = path.Join(localCluster.TmpDirectory, "init_db_with_passwords.sql")
	err = os.WriteFile(newInitDBFile, []byte(sql), 0o666)
	if err != nil {
		return 1, err
	}

	extraArgs := []string{"--db-credentials-file", dbCredentialFile}
	commonTabletArg = append(commonTabletArg, "--db-credentials-file", dbCredentialFile)

	// Update arguments for different backup engines
	switch setupType {
	case XtraBackup:
		xtrabackupArgs := []string{
			"--backup-engine-implementation", "xtrabackup",
			fmt.Sprintf("%s=%s", "--xtrabackup-stream-mode", streamMode),
			"--xtrabackup-user" + "=vt_dba",
			fmt.Sprintf("%s=%d", "--xtrabackup-stripes", stripes),
			"--xtrabackup-backup-flags", "--password=" + dbPassword,
		}

		// if streamMode is xbstream, add some additional args to test other xtrabackup flags
		if streamMode == "xbstream" {
			xtrabackupArgs = append(xtrabackupArgs, "--xtrabackup-prepare-flags", "--use-memory=100M")
		}

		commonTabletArg = append(commonTabletArg, xtrabackupArgs...)
	case MySQLShell:
		mysqlShellBackupLocation := path.Join(localCluster.CurrentVTDATAROOT, "backups-mysqlshell")
		err = os.MkdirAll(mysqlShellBackupLocation, 0o777)
		if err != nil {
			return 0, err
		}

		mysqlShellArgs := []string{
			"--backup-engine-implementation", "mysqlshell",
			"--mysql-shell-backup-location", mysqlShellBackupLocation,
			"--mysql-shell-speedup-restore=true",
		}
		commonTabletArg = append(commonTabletArg, mysqlShellArgs...)
	}

	commonTabletArg = append(commonTabletArg, getCompressorArgs(cDetails)...)

	var mysqlProcs []*exec.Cmd
	tabletTypes := map[int]string{
		0: "primary",
		1: "replica",
		2: "rdonly",
		3: "spare",
	}

	createTablet := func(tabletType string) error {
		tablet := localCluster.NewVttabletInstance(tabletType, 0, cell)
		tablet.VttabletProcess = localCluster.VtprocessInstanceFromVttablet(tablet, shard.Name, keyspaceName)
		tablet.VttabletProcess.DbPassword = dbPassword
		tablet.VttabletProcess.SupportsBackup = true

		// since we spin different mysqld processes, we need to pass exactly the socket of the this particular
		// one when running mysql shell dump/loads
		if setupType == MySQLShell {
			commonTabletArg = append(
				commonTabletArg,
				"--mysql-shell-flags", fmt.Sprintf(
					"--js -u vt_dba -p%s -S %s", dbPassword,
					path.Join(os.Getenv("VTDATAROOT"), fmt.Sprintf("/vt_%010d", tablet.TabletUID), "mysql.sock"),
				),
			)
		}
		tablet.VttabletProcess.ExtraArgs = commonTabletArg

		if setupType == Mysqlctld {
			mysqlctldProcess, err := cluster.MysqlCtldProcessInstance(tablet.TabletUID, tablet.MySQLPort, localCluster.TmpDirectory)
			if err != nil {
				return err
			}
			tablet.MysqlctldProcess = *mysqlctldProcess
			tablet.MysqlctldProcess.InitDBFile = newInitDBFile
			tablet.MysqlctldProcess.ExtraArgs = extraArgs
			tablet.MysqlctldProcess.Password = tablet.VttabletProcess.DbPassword
			if err := tablet.MysqlctldProcess.Start(); err != nil {
				return err
			}
			shard.Vttablets = append(shard.Vttablets, tablet)
			return nil
		}

		mysqlctlProcess, err := cluster.MysqlCtlProcessInstance(tablet.TabletUID, tablet.MySQLPort, localCluster.TmpDirectory)
		if err != nil {
			return err
		}
		tablet.MysqlctlProcess = *mysqlctlProcess
		tablet.MysqlctlProcess.InitDBFile = newInitDBFile
		tablet.MysqlctlProcess.ExtraArgs = extraArgs
		proc, err := tablet.MysqlctlProcess.StartProcess()
		if err != nil {
			return err
		}
		mysqlProcs = append(mysqlProcs, proc)

		shard.Vttablets = append(shard.Vttablets, tablet)
		return nil
	}
	for i := range 4 {
		tabletType := tabletTypes[i]
		if err := createTablet(tabletType); err != nil {
			return 1, err
		}
	}
	for _, proc := range mysqlProcs {
		if err := proc.Wait(); err != nil {
			return 1, err
		}
	}
	primary = shard.Vttablets[0]
	replica1 = shard.Vttablets[1]
	replica2 = shard.Vttablets[2]
	replica3 = shard.Vttablets[3]

	if err := localCluster.InitTablet(primary, keyspaceName, shard.Name); err != nil {
		return 1, err
	}
	if err := localCluster.InitTablet(replica1, keyspaceName, shard.Name); err != nil {
		return 1, err
	}
	if err := localCluster.InitTablet(replica2, keyspaceName, shard.Name); err != nil {
		return 1, err
	}
	vtctldClientProcess := cluster.VtctldClientProcessInstance(localCluster.VtctldProcess.GrpcPort, localCluster.TopoPort, "localhost", localCluster.TmpDirectory)
	_, err = vtctldClientProcess.ExecuteCommandWithOutput("SetKeyspaceDurabilityPolicy", keyspaceName, "--durability-policy=semi_sync")
	if err != nil {
		return 1, err
	}

	for _, tablet := range []*cluster.Vttablet{primary, replica1, replica2} { // we don't start replica3 yet
		if err := tablet.VttabletProcess.Setup(); err != nil {
			return 1, err
		}
	}

	SetupReplica3Tablet = func(extraArgs []string) (*cluster.Vttablet, error) {
		replica3.VttabletProcess.ExtraArgs = append(replica3.VttabletProcess.ExtraArgs, extraArgs...)
		if err := replica3.VttabletProcess.Setup(); err != nil {
			return replica3, err
		}
		return replica3, nil
	}

	if err := localCluster.VtctldClientProcess.InitShardPrimary(keyspaceName, shard.Name, cell, primary.TabletUID); err != nil {
		return 1, err
	}

	if err := localCluster.StartVTOrc(cell, keyspaceName); err != nil {
		return 1, err
	}

	return 0, nil
}

func getCompressorArgs(cDetails *CompressionDetails) []string {
	var args []string

	if cDetails == nil {
		return args
	}

	if cDetails.CompressorEngineName != "" {
		args = append(args, "--compression-engine-name="+cDetails.CompressorEngineName)
	}
	if cDetails.ExternalCompressorCmd != "" {
		args = append(args, "--external-compressor="+cDetails.ExternalCompressorCmd)
	}
	if cDetails.ExternalCompressorExt != "" {
		args = append(args, "--external-compressor-extension="+cDetails.ExternalCompressorExt)
	}
	if cDetails.ExternalDecompressorCmd != "" {
		args = append(args, "--external-decompressor="+cDetails.ExternalDecompressorCmd)
	}
	if cDetails.ExternalDecompressorUseManifest {
		args = append(args, "--external-decompressor-use-manifest")
	}
	if cDetails.ManifestExternalDecompressorCmd != "" {
		args = append(args, "--manifest-external-decompressor="+cDetails.ManifestExternalDecompressorCmd)
	}

	return args
}

// update arguments with new values of compressionDetail.
func updateCompressorArgs(commonArgs []string, cDetails *CompressionDetails) []string {
	if cDetails == nil {
		return commonArgs
	}

	// remove if any compression flag already exists
	for i, s := range commonArgs {
		if strings.Contains(s, "--compression-engine-name") || strings.Contains(s, "--external-compressor") ||
			strings.Contains(s, "--external-compressor-extension") || strings.Contains(s, "--external-decompressor") {
			commonArgs = append(commonArgs[:i], commonArgs[i+1:]...)
		}
	}

	// update it with new values
	commonArgs = append(commonArgs, getCompressorArgs(cDetails)...)
	return commonArgs
}

// TearDownCluster shuts down all cluster processes
func TearDownCluster() {
	localCluster.Teardown()
}

// TestBackup runs all the backup tests
func TestBackup(t *testing.T, setupType int, streamMode string, stripes int, cDetails *CompressionDetails, runSpecific []string) error {
	verStr, err := mysqlctl.GetVersionString()
	require.NoError(t, err)
	_, vers, err := mysqlctl.ParseVersionString(verStr)
	require.NoError(t, err)
	switch streamMode {
	case "xbstream":
		if vers.Major < 8 {
			t.Logf("Skipping xtrabackup tests with --xtrabackup-stream-mode=xbstream as those are only tested on XtraBackup/MySQL 8.0+")
			return nil
		}
	case "", "tar": // streaming method of tar is the default for the vttablet --xtrabackup-stream-mode flag
		// XtraBackup 8.0 must be used with MySQL 8.0 and it no longer supports tar as a stream method:
		//    https://docs.percona.com/percona-xtrabackup/2.4/innobackupex/streaming_backups_innobackupex.html
		//    https://docs.percona.com/percona-xtrabackup/8.0/xtrabackup_bin/backup.streaming.html
		if vers.Major > 5 {
			t.Logf("Skipping xtrabackup tests with --xtrabackup-stream-mode=tar as tar is no longer a streaming option in XtraBackup 8.0")
			return nil
		}
	default:
		require.FailNow(t, "Unsupported xtrabackup stream mode: "+streamMode)
	}

	testMethods := []struct {
		name   string
		method func(t *testing.T)
	}{
		{
			name: "TestReplicaBackup",
			method: func(t *testing.T) {
				vtctlBackup(t, "replica")
			},
		}, //
		{
			name: "TestRdonlyBackup",
			method: func(t *testing.T) {
				vtctlBackup(t, "rdonly")
			},
		}, //
		{
			name:   "TestBackupShardWithBinlogs",
			method: backupShardWithBinlogs,
		}, //
		{
			name:   "TestPrimaryBackup",
			method: primaryBackup,
		},
		{
			name:   "TestPrimaryReplicaSameBackup",
			method: primaryReplicaSameBackup,
		}, //
		{
			name:   "primaryReplicaSameBackupModifiedCompressionEngine",
			method: primaryReplicaSameBackupModifiedCompressionEngine,
		}, //
		{
			name:   "TestRestoreOldPrimaryByRestart",
			method: restoreOldPrimaryByRestart,
		}, //
		{
			name:   "TestRestoreOldPrimaryInPlace",
			method: restoreOldPrimaryInPlace,
		}, //
		{
			name:   "TestTerminatedRestore",
			method: terminatedRestore,
		}, //
		{
			name:   "TestRestoreDoneHookOnFailure",
			method: testRestoreDoneHookOnFailure,
		}, //
		{
			name:   "DoNotDemoteNewlyPromotedPrimaryIfReparentingDuringBackup",
			method: doNotDemoteNewlyPromotedPrimaryIfReparentingDuringBackup,
		}, //
	}

	// setup cluster for the testing
	code, err := LaunchCluster(setupType, streamMode, stripes, cDetails)
	require.NoErrorf(t, err, "setup failed with status code %d", code)

	// Teardown the cluster
	defer TearDownCluster()

	// Run all the backup tests
	for _, test := range testMethods {
		if len(runSpecific) > 0 && !isRegistered(test.name, runSpecific) {
			continue
		}
		// don't run this one unless specified
		if len(runSpecific) == 0 && test.name == "DoNotDemoteNewlyPromotedPrimaryIfReparentingDuringBackup" {
			continue
		}
		if retVal := t.Run(test.name, test.method); !retVal {
			return vterrors.Errorf(vtrpc.Code_UNKNOWN, "test failure: %s", test.name)
		}
	}

	t.Run("check for files created with global permissions", func(t *testing.T) {
		t.Logf("Confirming that none of the MySQL data directories that we've created have files with global permissions")
		for _, ks := range localCluster.Keyspaces {
			for _, shard := range ks.Shards {
				for _, tablet := range shard.Vttablets {
					tablet.VttabletProcess.ConfirmDataDirHasNoGlobalPerms(t)
				}
			}
		}
	})

	return nil
}

func isRegistered(name string, runlist []string) bool {
	return slices.Contains(runlist, name)
}

type restoreMethod func(t *testing.T, tablet *cluster.Vttablet)

//  1. create a shard with primary and replica1 only
//  2. run InitShardPrimary
//  3. insert some data
//  4. take a backup on primary and save the timestamp
//  5. bring up tablet_replica2 after the fact, let it restore the (latest/second) backup
//  6. check all data is right (before+after backup data)
//  7. insert more data on the primary
//  8. take another backup
//  9. verify that we now have 2 backups
//  10. do a PRS to make the original primary a replica so that we can do a restore there
//  11. Delete+teardown the new primary so that we can restore the first backup on the original
//     primary to confirm we don't have the data from #7
//  12. restore first backup on the original primary tablet using the first backup timstamp
//  13. verify that don't have the data added after the first backup
//  14. remove the backups
func primaryBackup(t *testing.T) {
	// Having the VTOrc in this test causes a lot of flakiness. For example when we delete the tablet `replica2` which
	// is the current primary and then try to restore from backup the old primary (`primary.Alias`), but before that sometimes the VTOrc
	// promotes the `replica1` to primary right after we delete the replica2 (current primary).
	// This can result in unexpected behavior. Therefore, disabling the VTOrc in this test to remove flakiness.
	localCluster.DisableVTOrcRecoveries(t)
	defer func() {
		localCluster.EnableVTOrcRecoveries(t)
	}()
	verifyInitialReplication(t)

	output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput("Backup", primary.Alias)
	require.Error(t, err)
	assert.Contains(t, output, "type PRIMARY cannot take backup. if you really need to do this, rerun the backup command with --allow-primary")

	localCluster.VerifyBackupCount(t, shardKsName, 0)

	err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", "--allow-primary", primary.Alias)
	require.NoError(t, err)

	// We'll restore this on the primary later to test restores using a backup timestamp
	firstBackupTimestamp := time.Now().UTC().Format(mysqlctl.BackupTimestampFormat)

	backups := localCluster.VerifyBackupCount(t, shardKsName, 1)
	assert.Contains(t, backups[0], primary.Alias)

	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test2')", keyspaceName, true)
	require.NoError(t, err)

	restoreWaitForBackup(t, "replica", nil, true)
	err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, timeout)
	require.NoError(t, err)

	// Verify that we have all the new data -- we should have 2 records now...
	// And only 1 record after we restore using the first backup timestamp
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 2)

	sqlInitTestTable := "init_test"
	err = localCluster.VtctldClientProcess.ExecuteCommand(
		"Backup", "--allow-primary",
		// Test init SQL.
		"--init-backup-sql-queries", fmt.Sprintf("create table `%s`.%s (id int),optimize table `%s`.%s,insert into `%s`.%s (id) values (1)",
			primary.VttabletProcess.DbName, sqlInitTestTable, primary.VttabletProcess.DbName, sqlInitTestTable, primary.VttabletProcess.DbName, sqlInitTestTable),
		"--init-backup-sql-timeout=10m",
		"--init-backup-tablet-types=primary",
		"--init-backup-sql-fail-on-error",
		primary.Alias,
	)
	require.NoError(t, err)

	backups = localCluster.VerifyBackupCount(t, shardKsName, 2)
	assert.Contains(t, backups[1], primary.Alias)

	verifyTabletBackupStats(t, primary.VttabletProcess.GetVars())

	// Confirm that the init SQL quereies were run: the table was created and we inserted a row.
	res, err := primary.VttabletProcess.QueryTablet("SELECT * FROM "+sqlInitTestTable, keyspaceName, true)
	require.NoError(t, err)
	require.Len(t, res.Rows, 1)
	// Now get rid of the init_test table as its purpose has ended.
	_, err = primary.VttabletProcess.QueryTablet("DROP TABLE "+sqlInitTestTable, keyspaceName, true)
	require.NoError(t, err)

	// Perform PRS to demote the primary tablet (primary) so that we can do a restore there and verify we don't have the
	// data from after the older/first backup
	err = localCluster.VtctldClientProcess.ExecuteCommand("PlannedReparentShard",
		"--new-primary", replica2.Alias, shardKsName)
	require.NoError(t, err)

	// Delete the current primary tablet (replica2) so that the original primary tablet (primary) can be restored from the
	// older/first backup w/o it replicating the subsequent insert done after the first backup was taken
	err = localCluster.VtctldClientProcess.ExecuteCommand("DeleteTablets", "--allow-primary", replica2.Alias)
	require.NoError(t, err)
	err = replica2.VttabletProcess.TearDown()
	require.NoError(t, err)

	// Restore the older/first backup -- using the timestamp we saved -- on the original primary tablet (primary)
	err = localCluster.VtctldClientProcess.ExecuteCommand("RestoreFromBackup", "--backup-timestamp", firstBackupTimestamp, primary.Alias)
	require.NoError(t, err)

	verifyTabletRestoreStats(t, primary.VttabletProcess.GetVars())

	// Re-init the shard -- making the original primary tablet (primary) primary again -- for subsequent tests
	err = localCluster.VtctldClientProcess.InitShardPrimary(keyspaceName, shardName, cell, primary.TabletUID)
	require.NoError(t, err)

	// Verify that we don't have the record created after the older/first backup
	cluster.VerifyRowsInTablet(t, primary, keyspaceName, 1)

	verifyAfterRemovingBackupNoBackupShouldBePresent(t, backups)
	require.NoError(t, err)

	_, err = primary.VttabletProcess.QueryTablet("DROP TABLE vt_insert_test", keyspaceName, true)
	require.NoError(t, err)

	restartPrimaryAndReplica(t)
}

// Check that a replica and primary both restored from the same backup
// can replicate successfully.
func primaryReplicaSameBackup(t *testing.T) {
	// insert data on primary, wait for replica to get it
	verifyInitialReplication(t)

	// backup the replica
	err := localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)

	verifyTabletBackupStats(t, replica1.VttabletProcess.GetVars())

	//  insert more data on the primary
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test2')", keyspaceName, true)
	require.NoError(t, err)

	// now bring up the other replica, letting it restore from backup.
	restoreWaitForBackup(t, "replica", nil, true)
	err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, timeout)
	require.NoError(t, err)

	// check the new replica has the data
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 2)

	// Promote replica2 to primary
	err = localCluster.VtctldClientProcess.ExecuteCommand("PlannedReparentShard",
		"--new-primary", replica2.Alias, shardKsName)
	require.NoError(t, err)

	// insert more data on replica2 (current primary)
	_, err = replica2.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test3')", keyspaceName, true)
	require.NoError(t, err)

	// Force replica1 to restore from backup.
	verifyRestoreTablet(t, replica1, "SERVING")

	// wait for replica1 to catch up.
	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 3)

	// This is to test that replicationPosition is processed correctly
	// while doing backup/restore after a reparent.
	// It is written into the MANIFEST and read back from the MANIFEST.
	//
	// Take another backup on the replica.
	err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)

	// Insert more data on replica2 (current primary).
	_, err = replica2.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test4')", keyspaceName, true)
	require.NoError(t, err)

	// Force replica1 to restore from backup.
	verifyRestoreTablet(t, replica1, "SERVING")

	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 4)
	err = replica2.VttabletProcess.TearDown()
	require.NoError(t, err)
	restartPrimaryAndReplica(t)
}

// Test a primary and replica from the same backup.
//
// Check that a replica and primary both restored from the same backup
// We change compression alogrithm in between but it should not break any restore functionality
func primaryReplicaSameBackupModifiedCompressionEngine(t *testing.T) {
	// insert data on primary, wait for replica to get it
	verifyInitialReplication(t)

	// TODO: The following Sleep in introduced as it seems like the previous step doesn't fully complete, causing
	// this test to be flaky. Sleep seems to solve the problem. Need to fix this in a better way and Wait for
	// previous test to complete (suspicion: MySQL does not fully start)
	time.Sleep(5 * time.Second)

	// backup the replica
	err := localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)

	verifyTabletBackupStats(t, replica1.VttabletProcess.GetVars())

	//  insert more data on the primary
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test2')", keyspaceName, true)
	require.NoError(t, err)

	// now bring up the other replica, with change in compression engine
	// this is to verify that restore will read engine name from manifest instead of reading the new values
	cDetails := &CompressionDetails{
		CompressorEngineName:    "pgzip",
		ExternalCompressorCmd:   "gzip -c",
		ExternalCompressorExt:   ".gz",
		ExternalDecompressorCmd: "",
	}
	restoreWaitForBackup(t, "replica", cDetails, false)
	err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, timeout)
	require.NoError(t, err)

	// check the new replica has the data
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 2)

	// Promote replica2 to primary
	err = localCluster.VtctldClientProcess.ExecuteCommand("PlannedReparentShard",
		"--new-primary", replica2.Alias, shardKsName)
	require.NoError(t, err)

	// insert more data on replica2 (current primary)
	_, err = replica2.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test3')", keyspaceName, true)
	require.NoError(t, err)

	// Force replica1 to restore from backup.
	verifyRestoreTablet(t, replica1, "SERVING")

	// wait for replica1 to catch up.
	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 3)

	// Promote replica1 to primary
	err = localCluster.VtctldClientProcess.ExecuteCommand("PlannedReparentShard",
		"--new-primary", replica1.Alias, shardKsName)
	require.NoError(t, err)

	// Insert more data on replica1 (current primary).
	_, err = replica1.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test4')", keyspaceName, true)
	require.NoError(t, err)

	// wait for replica2 to catch up.
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 4)

	// Now take replica2 backup with gzip (new compressor)
	err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica2.Alias)
	require.NoError(t, err)

	verifyTabletBackupStats(t, replica2.VttabletProcess.GetVars())

	// Force replica2 to restore from backup.
	verifyRestoreTablet(t, replica2, "SERVING")
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 4)
	err = replica2.VttabletProcess.TearDown()
	require.NoError(t, err)
	restartPrimaryAndReplica(t)
}

func restoreOldPrimaryByRestart(t *testing.T) {
	testRestoreOldPrimary(t, restoreUsingRestart)
}

func restoreOldPrimaryInPlace(t *testing.T) {
	testRestoreOldPrimary(t, restoreInPlace)
}

// Test that a former primary replicates correctly after being restored.
//
// - Take a backup.
// - Reparent from old primary to new primary.
// - Force old primary to restore from a previous backup using restore_method.
//
// Args:
// restore_method: function accepting one parameter of type tablet.Tablet,
// this function is called to force a restore on the provided tablet
func testRestoreOldPrimary(t *testing.T, method restoreMethod) {
	// insert data on primary, wait for replica to get it
	verifyInitialReplication(t)

	// TODO: The following Sleep in introduced as it seems like the previous step doesn't fully complete, causing
	// this test to be flaky. Sleep seems to solve the problem. Need to fix this in a better way and Wait for
	// previous test to complete (suspicion: MySQL does not fully start)
	time.Sleep(5 * time.Second)

	// backup the replica
	err := localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)

	verifyTabletBackupStats(t, replica1.VttabletProcess.GetVars())

	//  insert more data on the primary
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test2')", keyspaceName, true)
	require.NoError(t, err)

	// reparent to replica1
	err = localCluster.VtctldClientProcess.ExecuteCommand("PlannedReparentShard",
		"--new-primary", replica1.Alias, shardKsName)
	require.NoError(t, err)

	// insert more data to new primary
	_, err = replica1.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test3')", keyspaceName, true)
	require.NoError(t, err)

	// force the old primary to restore at the latest backup.
	method(t, primary)

	// wait for it to catch up.
	cluster.VerifyRowsInTablet(t, primary, keyspaceName, 3)

	verifyTabletRestoreStats(t, primary.VttabletProcess.GetVars())

	// teardown
	restartPrimaryAndReplica(t)
}

func restoreUsingRestart(t *testing.T, tablet *cluster.Vttablet) {
	err := tablet.VttabletProcess.TearDown()
	require.NoError(t, err)
	verifyRestoreTablet(t, tablet, "SERVING")
}

func restoreInPlace(t *testing.T, tablet *cluster.Vttablet) {
	err := localCluster.VtctldClientProcess.ExecuteCommand("RestoreFromBackup", tablet.Alias)
	require.NoError(t, err)
}

func restartPrimaryAndReplica(t *testing.T) {
	// Stop all primary, replica tablet and mysql instance
	stopAllTablets()

	// remove all backups
	localCluster.RemoveAllBackups(t, shardKsName)
	// start all tablet and mysql instances
	var mysqlProcs []*exec.Cmd
	for _, tablet := range []*cluster.Vttablet{primary, replica1, replica2} {
		if tablet.MysqlctldProcess.TabletUID > 0 {
			err := tablet.MysqlctldProcess.Start()
			require.NoErrorf(t, err, "error while starting mysqlctld, tabletUID %v", tablet.TabletUID)
			continue
		}
		proc, _ := tablet.MysqlctlProcess.StartProcess()
		mysqlProcs = append(mysqlProcs, proc)
	}
	for _, proc := range mysqlProcs {
		proc.Wait()
	}
	for _, tablet := range []*cluster.Vttablet{primary, replica1} {
		err := localCluster.InitTablet(tablet, keyspaceName, shardName)
		require.NoError(t, err)
		err = tablet.VttabletProcess.Setup()
		require.NoError(t, err)
	}
	err := localCluster.VtctldClientProcess.InitShardPrimary(keyspaceName, shardName, cell, primary.TabletUID)
	require.NoError(t, err)
}

func stopAllTablets() {
	var mysqlProcs []*exec.Cmd
	for _, tablet := range []*cluster.Vttablet{primary, replica1, replica2} {
		tablet.VttabletProcess.TearDown()
		if tablet.MysqlctldProcess.TabletUID > 0 {
			tablet.MysqlctldProcess.Stop()
			localCluster.VtctldClientProcess.ExecuteCommand("DeleteTablets", "--allow-primary", tablet.Alias)
			continue
		}
		proc, _ := tablet.MysqlctlProcess.StopProcess()
		mysqlProcs = append(mysqlProcs, proc)
		localCluster.VtctldClientProcess.ExecuteCommand("DeleteTablets", "--allow-primary", tablet.Alias)
	}
	for _, proc := range mysqlProcs {
		proc.Wait()
	}
	for _, tablet := range []*cluster.Vttablet{primary, replica1} {
		os.RemoveAll(tablet.VttabletProcess.Directory)
	}
}

func terminatedRestore(t *testing.T) {
	// insert data on primary, wait for replica to get it
	verifyInitialReplication(t)

	// TODO: The following Sleep in introduced as it seems like the previous step doesn't fully complete, causing
	// this test to be flaky. Sleep seems to solve the problem. Need to fix this in a better way and Wait for
	// previous test to complete (suspicion: MySQL does not fully start)
	time.Sleep(5 * time.Second)

	require.NoError(t, checkTabletType(replica1.Alias, topodata.TabletType_REPLICA))
	terminateBackup(t, replica1.Alias)
	// If backup fails then the tablet type goes back to original type.
	require.NoError(t, checkTabletType(replica1.Alias, topodata.TabletType_REPLICA))

	// backup the replica
	err := localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)
	require.NoError(t, checkTabletType(replica1.Alias, topodata.TabletType_REPLICA))

	verifyTabletBackupStats(t, replica1.VttabletProcess.GetVars())

	//  insert more data on the primary
	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test2')", keyspaceName, true)
	require.NoError(t, err)

	// reparent to replica1
	err = localCluster.VtctldClientProcess.ExecuteCommand("PlannedReparentShard",
		"--new-primary", replica1.Alias, shardKsName)
	require.NoError(t, err)

	// insert more data to new primary
	_, err = replica1.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test3')", keyspaceName, true)
	require.NoError(t, err)

	require.NoError(t, checkTabletType(primary.Alias, topodata.TabletType_REPLICA))
	terminateRestore(t)
	// If restore fails then the tablet type goes back to original type.
	require.NoError(t, checkTabletType(primary.Alias, topodata.TabletType_REPLICA))

	err = localCluster.VtctldClientProcess.ExecuteCommand("RestoreFromBackup", primary.Alias)
	require.NoError(t, err)
	require.NoError(t, checkTabletType(primary.Alias, topodata.TabletType_REPLICA))

	_, err = os.Stat(path.Join(primary.VttabletProcess.Directory, "restore_in_progress"))
	assert.True(t, os.IsNotExist(err))

	cluster.VerifyRowsInTablet(t, primary, keyspaceName, 3)

	verifyTabletRestoreStats(t, primary.VttabletProcess.GetVars())

	stopAllTablets()
}

// checkTabletType returns an error instead of asserting, so callers running in
// a goroutine can propagate the result back to the test goroutine. Callers on
// the test goroutine should wrap it with require.NoError.
func checkTabletType(alias string, tabletType topodata.TabletType) error {
	// for loop for 15 seconds to check if tablet type is correct
	for range 15 {
		output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput("GetTablet", alias)
		if err != nil {
			return err
		}
		var tabletPB topodata.Tablet
		if err := json2.UnmarshalPB([]byte(output), &tabletPB); err != nil {
			return err
		}
		if tabletType == tabletPB.Type {
			return nil
		}
		time.Sleep(1 * time.Second)
	}
	return fmt.Errorf("tablet %s type is not %v", alias, tabletType)
}

func doNotDemoteNewlyPromotedPrimaryIfReparentingDuringBackup(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(2)

	// checkType runs the tablet-type check in a goroutine and records the first
	// error so the test goroutine can assert on it after wg.Wait().
	var (
		mu      sync.Mutex
		typeErr error
	)
	checkType := func(alias string, tabletType topodata.TabletType) bool {
		err := checkTabletType(alias, tabletType)
		if err != nil {
			mu.Lock()
			if typeErr == nil {
				typeErr = err
			}
			mu.Unlock()
			return false
		}
		return true
	}

	// Start the backup on a replica
	go func() {
		defer wg.Done()
		// ensure this is a primary first
		if !checkType(primary.Alias, topodata.TabletType_PRIMARY) {
			return
		}

		// now backup
		err := localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
		if !assert.NoError(t, err) {
			return
		}
	}()

	// Perform a graceful reparent operation
	go func() {
		defer wg.Done()
		// ensure this is a primary first
		if !checkType(primary.Alias, topodata.TabletType_PRIMARY) {
			return
		}

		// now reparent
		_, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput(
			"PlannedReparentShard",
			"--new-primary", replica1.Alias,
			fmt.Sprintf("%s/%s", keyspaceName, shardName),
		)
		if !assert.NoError(t, err) {
			return
		}

		// check that we reparented
		checkType(replica1.Alias, topodata.TabletType_PRIMARY)
	}()

	wg.Wait()
	require.NoError(t, typeErr)

	// check that this is still a primary
	require.NoError(t, checkTabletType(replica1.Alias, topodata.TabletType_PRIMARY))
}

// test_backup will:
// - create a shard with primary and replica1 only
// - run InitShardPrimary
// - bring up tablet_replica2 concurrently, telling it to wait for a backup
// - insert some data
// - take a backup
// - insert more data on the primary
// - wait for tablet_replica2 to become SERVING
// - check all data is right (before+after backup data)
// - list the backup, remove it
//
// Args:
// tablet_type: 'replica' or 'rdonly'.
func vtctlBackup(t *testing.T, tabletType string) {
	// StopReplication on replica1. We verify that the replication works fine later in
	// verifyInitialReplication. So this will also check that VTOrc is running.
	err := localCluster.VtctldClientProcess.ExecuteCommand("StopReplication", replica1.Alias)
	require.NoError(t, err)

	verifyInitialReplication(t)
	// The rdonly run takes a BackupShard on replica2 below, so replica2 needs a real backup engine there.
	restoreWaitForBackup(t, tabletType, nil, tabletType != "rdonly")

	err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)

	backups := localCluster.VerifyBackupCount(t, shardKsName, 1)

	verifyTabletBackupStats(t, replica1.VttabletProcess.GetVars())

	_, err = primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test2')", keyspaceName, true)
	require.NoError(t, err)

	err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, 25*time.Second)
	require.NoError(t, err)
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 2)
	// replica2 was restored from the backup, so this pins that a decompressor
	// actually processed the backup data during the restore. Like
	// verifyTabletRestoreStats, it checks byte counts only for the
	// BuiltinBackup setup: the xtrabackup engine does not record them.
	if currentSetupType == BuiltinBackup {
		verifyRestoreRanThroughDecompressor(t, replica2.VttabletProcess.GetVars())
	}

	if tabletType == "rdonly" {
		backups = backupShardPrefersRdonly(t, backups)
	}

	verifyAfterRemovingBackupNoBackupShouldBePresent(t, backups)
	err = replica2.VttabletProcess.TearDown()
	require.NoError(t, err)

	err = localCluster.VtctldClientProcess.ExecuteCommand("DeleteTablets", replica2.Alias)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet("DROP TABLE vt_insert_test", keyspaceName, true)
	require.NoError(t, err)
}

// backupShardWithBinlogs takes a BackupShard --include-binlogs backup and brings up
// replica2 from it. replica2 must keep the source's binlogs under its own basename,
// resume replication from them, and stream from them across the restored files,
// whose rotate events still name the source's binlogs.
func backupShardWithBinlogs(t *testing.T) {
	if currentSetupType == XtraBackup || currentSetupType == MySQLShell {
		t.Skip("--include-binlogs is only supported by the builtin backup engine")
	}
	verifyInitialReplication(t)
	// BackupShard picks the backup source itself, and replica2 is still running when
	// this test runs on its own. Leave replica1 as the only candidate.
	require.NoError(t, replica2.VttabletProcess.TearDown())

	// The rows inserted from here on are binlogged before the backup's position.
	streamFrom := replication.Position{GTIDSet: getGTIDSet(t, primary, "gtid_executed")}

	// Spread the rows over several binlogs of the backup source. FLUSH BINARY LOGS
	// is not replicated, so it runs on replica1 rather than on the primary.
	msgs := []string{"test1"}
	for i := range 3 {
		msg := fmt.Sprintf("binlog%d", i)
		InsertRowOnPrimary(t, msg)
		msgs = append(msgs, msg)
		cluster.VerifyRowsInTablet(t, replica1, keyspaceName, len(msgs))
		FlushBinaryLogsOnReplica(t, 0, 1)
	}

	err := localCluster.VtctldClientProcess.ExecuteCommand("BackupShard", "--include-binlogs", shardKsName)
	require.NoError(t, err)
	backups := localCluster.VerifyBackupCount(t, shardKsName, 1)
	manifest := readBinlogManifest(t, backups[0])
	require.True(t, manifest.IncludesBinlogs)
	require.GreaterOrEqual(t, len(manifest.BinlogFileEntries), 4)

	restoreWaitForBackup(t, "replica", nil, false)
	err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, timeout)
	require.NoError(t, err)

	verifyRestoredBinlogs(t, replica2, manifest.BinlogFileEntries)
	assert.True(t, getGTIDSet(t, replica2, "gtid_executed").Contains(manifest.Position.GTIDSet))

	InsertRowOnPrimary(t, "after-restore")
	msgs = append(msgs, "after-restore")
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, len(msgs))
	assert.ElementsMatch(t, ReadRowsFromPrimary(t), ReadRowsFromTablet(t, replica2))

	verifyBinlogStream(t, replica2, msgs)
	verifyVStream(t, replica2, streamFrom, msgs[1:])

	verifyAfterRemovingBackupNoBackupShouldBePresent(t, backups)
	err = replica2.VttabletProcess.TearDown()
	require.NoError(t, err)
	err = localCluster.VtctldClientProcess.ExecuteCommand("DeleteTablets", replica2.Alias)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet("DROP TABLE vt_insert_test", keyspaceName, true)
	require.NoError(t, err)
}

// backupShardPrefersRdonly runs BackupShard with --tablet-types=rdonly,replica and --json while the shard has replica1 as a REPLICA and replica2 as a RDONLY.
// Then it checks that the backup was taken on replica2, and that the JSON output identifies it.
// It returns all backups, including the new one.
func backupShardPrefersRdonly(t *testing.T, backups []string) []string {
	output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput("BackupShard", "--tablet-types", "rdonly,replica", "--json", shardKsName)
	require.NoErrorf(t, err, "output: %v", output)
	result := parseBackupJSONOutput(t, output)

	allBackups := localCluster.VerifyBackupCount(t, shardKsName, len(backups)+1)

	var newBackup string
	for _, backup := range allBackups {
		if !slices.Contains(backups, backup) {
			newBackup = backup
		}
	}
	// Backup names are <timestamp>.<tablet alias>.
	assert.Truef(t, strings.HasSuffix(newBackup, "."+replica2.Alias), "expected the backup to be taken on the rdonly %s, got %q", replica2.Alias, newBackup)
	assert.Equalf(t, "USABLE", result.Status, "output: %v", output)
	assert.Equalf(t, newBackup, result.BackupName, "output: %v", output)

	return allBackups
}

func chunkedBackup(t *testing.T) {
	verifyBackupChunking(t, true, 4194304)
}

func nonChunkedBackup(t *testing.T) {
	verifyBackupChunking(t, false, 0)
}

func chunkedRestoreNonChunkedBackup(t *testing.T) {
	verifyInitialReplication(t)

	// Launch replica2 with chunking flags enabled but waiting for a backup.
	// The backup itself will be non-chunked (taken by replica1 without chunking).
	replica2.Type = "replica"
	replica2.ValidateTabletRestart(t)
	replicaTabletArgs := append(
		commonTabletArg,
		"--wait-for-backup-interval", "1s",
		"--init-tablet-type", "replica",
		"--builtinbackup-file-chunk-threshold", "4194304",
		"--builtinbackup-file-chunk-size", "4194304",
	)
	replica2.VttabletProcess.ExtraArgs = replicaTabletArgs
	replica2.VttabletProcess.ServingStatus = ""
	err := replica2.VttabletProcess.Setup()
	require.NoError(t, err)

	// Take a non-chunked backup on replica1.
	err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)

	backups := localCluster.VerifyBackupCount(t, shardKsName, 1)

	// Verify the MANIFEST has no chunks (non-chunked backup).
	backupLocation := path.Join(localCluster.CurrentVTDATAROOT, "backups", keyspaceName, shardName, backups[0])
	manifestData, err := os.ReadFile(path.Join(backupLocation, "MANIFEST"))
	require.NoError(t, err)
	var manifest struct {
		FileEntries []struct {
			Chunks []struct{}
		}
	}
	require.NoError(t, json.Unmarshal(manifestData, &manifest))
	for _, fe := range manifest.FileEntries {
		require.Empty(t, fe.Chunks, "expected non-chunked backup but found chunks in MANIFEST")
	}

	// Verify replica2 restores successfully from the non-chunked backup.
	err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, 25*time.Second)
	require.NoError(t, err)
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 1)

	verifyAfterRemovingBackupNoBackupShouldBePresent(t, backups)
	err = replica2.VttabletProcess.TearDown()
	require.NoError(t, err)
	err = localCluster.VtctldClientProcess.ExecuteCommand("DeleteTablets", replica2.Alias)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet("DROP TABLE vt_insert_test", keyspaceName, true)
	require.NoError(t, err)
}

func verifyBackupChunking(t *testing.T, expectChunked bool, chunkSizeBytes int64) {
	verifyInitialReplication(t)
	chunkedTableChecksum := createChunkedTestTable(t)

	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 1)

	restoreWaitForBackup(t, "replica", nil, true)

	err := localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)

	backups := localCluster.VerifyBackupCount(t, shardKsName, 1)
	backupLocation := path.Join(localCluster.CurrentVTDATAROOT, "backups", keyspaceName, shardName, backups[0])

	manifestData, err := os.ReadFile(path.Join(backupLocation, "MANIFEST"))
	require.NoError(t, err)

	var manifest struct {
		FileEntries []struct {
			Name   string
			Chunks []struct {
				StorageName string
				Offset      int64
				Size        int64
				Hash        string
			}
		}
	}
	require.NoError(t, json.Unmarshal(manifestData, &manifest))

	totalChunks := 0
	chunkedFileCount := 0
	nonChunkedFileCount := 0
	for _, fe := range manifest.FileEntries {
		if len(fe.Chunks) > 0 {
			chunkedFileCount++
			totalChunks += len(fe.Chunks)

			// We want to make sure the chunk count matches what we are expecting in terms of the file size.
			lastChunk := fe.Chunks[len(fe.Chunks)-1]
			fileSize := lastChunk.Offset + lastChunk.Size
			expectedChunks := int(fileSize / chunkSizeBytes)
			if fileSize%chunkSizeBytes != 0 {
				expectedChunks++
			}
			assert.Len(t, fe.Chunks, expectedChunks, "file %s: expected %d chunks for size %d with chunk size %d", fe.Name, expectedChunks, fileSize, chunkSizeBytes)
			t.Logf("File %s: size=%d, chunks=%d (expected %d)", fe.Name, fileSize, len(fe.Chunks), expectedChunks)

			for _, chunk := range fe.Chunks {
				assert.NotEmpty(t, chunk.StorageName, "chunk StorageName must not be empty for file %s", fe.Name)
				assert.NotEmpty(t, chunk.Hash, "chunk Hash must not be empty for file %s", fe.Name)
				assert.Contains(t, chunk.StorageName, "-", "chunk StorageName must follow fileIndex-chunkIndex format, got %s", chunk.StorageName)
				assert.Positive(t, chunk.Size, "chunk Size must be positive for file %s chunk %s", fe.Name, chunk.StorageName)
			}
		} else {
			nonChunkedFileCount++
		}
	}
	t.Logf("Total chunks: %d, chunked files: %d, non-chunked files: %d", totalChunks, chunkedFileCount, nonChunkedFileCount)

	if expectChunked {
		assert.Positive(t, chunkedFileCount, "expected at least one file to be chunked")
		assert.Positive(t, nonChunkedFileCount, "expected at least one file to NOT be chunked (mixed scenario)")

		// Verify that our small test table (well under chunk threshold) was NOT chunked.
		foundSmallFile := false
		for _, fe := range manifest.FileEntries {
			if strings.Contains(fe.Name, "vt_insert_test") {
				foundSmallFile = true
				t.Logf("File %s: not chunked", fe.Name)
				assert.Empty(t, fe.Chunks, "small file %s should not be chunked", fe.Name)
			}
		}
		assert.True(t, foundSmallFile, "expected vt_insert_test table file in manifest")

		// Verify that the table grown past the chunk threshold was chunked.
		foundChunkedTable := false
		for _, fe := range manifest.FileEntries {
			if strings.Contains(fe.Name, chunkedTestTable) {
				foundChunkedTable = true
				assert.NotEmpty(t, fe.Chunks, "file %s should be chunked", fe.Name)
			}
		}
		assert.True(t, foundChunkedTable, "expected %s table file in manifest", chunkedTestTable)
	} else {
		assert.Equal(t, 0, chunkedFileCount, "expected no chunked files with threshold=0")
		assert.Equal(t, 0, totalChunks, "expected no chunking with threshold=0")
	}

	err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, 25*time.Second)
	require.NoError(t, err)
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 1)
	// The checksum reads every row, so all of the restored data file of the table is read back.
	restoredChecksum, err := chunkedTestTableChecksum(replica2)
	require.NoError(t, err)
	assert.Equal(t, chunkedTableChecksum, restoredChecksum, "%s must be restored intact", chunkedTestTable)

	verifyAfterRemovingBackupNoBackupShouldBePresent(t, backups)
	err = replica2.VttabletProcess.TearDown()
	require.NoError(t, err)
	err = localCluster.VtctldClientProcess.ExecuteCommand("DeleteTablets", replica2.Alias)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet("DROP TABLE vt_insert_test", keyspaceName, true)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet("DROP TABLE "+chunkedTestTable, keyspaceName, true)
	require.NoError(t, err)
}

const (
	// chunkedTestTable is grown by createChunkedTestTable past the chunk threshold of the chunked
	// backup tests, so that its data file is chunked.
	chunkedTestTable = "vt_chunked_test"
	// chunkedTestTableRows rows of 1KiB make a data file of more than 4MiB.
	chunkedTestTableRows = 6000
)

// createChunkedTestTable creates chunkedTestTable on the primary, waits until it is replicated to
// replica1 and returns its checksum.
func createChunkedTestTable(t *testing.T) string {
	_, err := primary.VttabletProcess.QueryTablet(fmt.Sprintf("CREATE TABLE %s (id BIGINT PRIMARY KEY, data VARBINARY(1024))", chunkedTestTable), keyspaceName, true)
	require.NoError(t, err)
	const batchSize = 1000
	for first := 1; first <= chunkedTestTableRows; first += batchSize {
		values := make([]string, 0, batchSize)
		for id := first; id < first+batchSize; id++ {
			values = append(values, fmt.Sprintf("(%d, REPEAT(SHA2('%d', 256), 16))", id, id))
		}
		_, err := primary.VttabletProcess.QueryTablet(fmt.Sprintf("INSERT INTO %s (id, data) VALUES %s", chunkedTestTable, strings.Join(values, ", ")), keyspaceName, true)
		require.NoError(t, err)
	}

	checksum, err := chunkedTestTableChecksum(primary)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		replicaChecksum, err := chunkedTestTableChecksum(replica1)
		return err == nil && replicaChecksum == checksum
	}, 30*time.Second, 100*time.Millisecond, "%s must be replicated to %s", chunkedTestTable, replica1.Alias)
	return checksum
}

// chunkedTestTableChecksum returns the checksum of chunkedTestTable on tablet.
func chunkedTestTableChecksum(tablet *cluster.Vttablet) (string, error) {
	qr, err := tablet.VttabletProcess.QueryTablet("CHECKSUM TABLE "+chunkedTestTable, keyspaceName, true)
	if err != nil {
		return "", err
	}
	if len(qr.Rows) != 1 || qr.Rows[0][1].IsNull() {
		return "", fmt.Errorf("unexpected checksum of %s: %v", chunkedTestTable, qr.Rows)
	}
	return qr.Rows[0][1].ToString(), nil
}

func InitTestTable(t *testing.T) {
	_, err := primary.VttabletProcess.QueryTablet("DROP TABLE IF EXISTS vt_insert_test", keyspaceName, true)
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet(vtInsertTest, keyspaceName, true)
	require.NoError(t, err)
}

// This will create schema in primary, insert some data to primary and verify the same data in replica
func verifyInitialReplication(t *testing.T) {
	InitTestTable(t)
	_, err := primary.VttabletProcess.QueryTablet("insert into vt_insert_test (msg) values ('test1')", keyspaceName, true)
	require.NoError(t, err)
	cluster.VerifyRowsInTablet(t, replica1, keyspaceName, 1)
}

// Bring up another replica concurrently, telling it to wait until a backup
// is available instead of starting up empty.
//
// Override the backup engine implementation to a non-existent one for restore.
// This setting should only matter for taking new backups. We should be able
// to restore a previous backup successfully regardless of this setting.
func restoreWaitForBackup(t *testing.T, tabletType string, cDetails *CompressionDetails, fakeImpl bool) {
	replica2.Type = tabletType
	replica2.ValidateTabletRestart(t)
	replicaTabletArgs := commonTabletArg
	if cDetails != nil {
		replicaTabletArgs = updateCompressorArgs(replicaTabletArgs, cDetails)
	}
	if fakeImpl {
		replicaTabletArgs = append(replicaTabletArgs, "--backup-engine-implementation", "fake_implementation")
	}
	replicaTabletArgs = append(replicaTabletArgs, "--wait-for-backup-interval", "1s")
	replicaTabletArgs = append(replicaTabletArgs, "--init-tablet-type", tabletType)
	replica2.VttabletProcess.ExtraArgs = replicaTabletArgs
	replica2.VttabletProcess.ServingStatus = ""
	err := replica2.VttabletProcess.Setup()
	require.NoError(t, err)
}

func RemoveBackup(t *testing.T, backupName string) {
	err := localCluster.VtctldClientProcess.ExecuteCommand("RemoveBackup", shardKsName, backupName)
	require.NoError(t, err)
}

func verifyAfterRemovingBackupNoBackupShouldBePresent(t *testing.T, backups []string) {
	// Remove the backup
	for _, backup := range backups {
		RemoveBackup(t, backup)
	}

	// Now, there should not be no backup
	localCluster.VerifyBackupCount(t, shardKsName, 0)
}

func verifyRestoreTablet(t *testing.T, tablet *cluster.Vttablet, status string) {
	tablet.ValidateTabletRestart(t)
	tablet.VttabletProcess.ServingStatus = ""
	err := tablet.VttabletProcess.Setup()
	require.NoError(t, err)
	if status != "" {
		err = tablet.VttabletProcess.WaitForTabletStatusesForTimeout([]string{status}, 25*time.Second)
		require.NoError(t, err)
	}
	// We restart replication here because semi-sync will not be set correctly on tablet startup since
	// we deprecated enable_semi_sync. StartReplication RPC fixes the semi-sync settings by consulting the
	// durability policies set.
	err = localCluster.VtctldClientProcess.ExecuteCommand("StopReplication", tablet.Alias)
	require.NoError(t, err)
	err = localCluster.VtctldClientProcess.ExecuteCommand("StartReplication", tablet.Alias)
	require.NoError(t, err)

	switch tablet.Type {
	case "replica":
		verifySemiSyncStatus(t, tablet, "ON")
	case "rdonly":
		verifySemiSyncStatus(t, tablet, "OFF")
	}
}

func verifySemiSyncStatus(t *testing.T, vttablet *cluster.Vttablet, expectedStatus string) {
	semisyncType, err := vttablet.VttabletProcess.SemiSyncExtensionLoaded()
	require.NoError(t, err)
	switch semisyncType {
	case mysql.SemiSyncTypeSource:
		status, err := vttablet.VttabletProcess.GetDBVar("rpl_semi_sync_replica_enabled", keyspaceName)
		require.NoError(t, err)
		assert.Equal(t, expectedStatus, status)
		status, err = vttablet.VttabletProcess.GetDBStatus("rpl_semi_sync_replica_status", keyspaceName)
		require.NoError(t, err)
		assert.Equal(t, expectedStatus, status)
	case mysql.SemiSyncTypeMaster:
		status, err := vttablet.VttabletProcess.GetDBVar("rpl_semi_sync_slave_enabled", keyspaceName)
		require.NoError(t, err)
		assert.Equal(t, expectedStatus, status)
		status, err = vttablet.VttabletProcess.GetDBStatus("rpl_semi_sync_slave_status", keyspaceName)
		require.NoError(t, err)
		assert.Equal(t, expectedStatus, status)
	}
}

func terminateBackup(t *testing.T, alias string) {
	stopBackupMsg := "Completed backing up"
	if currentSetupType == XtraBackup {
		stopBackupMsg = "Starting backup with"
	}

	args := append([]string{"--server", localCluster.VtctldClientProcess.Server}, "Backup", alias)
	tmpProcess := exec.Command(
		"vtctldclient",
		args...,
	)

	reader, _ := tmpProcess.StdoutPipe()
	err := tmpProcess.Start()
	require.NoError(t, err)
	found := false

	scanner := bufio.NewScanner(reader)

	for scanner.Scan() {
		text := scanner.Text()
		if strings.Contains(text, stopBackupMsg) {
			tmpProcess.Process.Signal(syscall.SIGTERM)
			found = true
			break
		}
	}
	assert.True(t, found, "backup message not found")
}

func terminateRestore(t *testing.T) {
	stopRestoreMsg := "file_name=10 attempt="
	if currentSetupType == XtraBackup {
		stopRestoreMsg = "Restore: Preparing"
	}

	args := append([]string{"--server", localCluster.VtctldClientProcess.Server}, "RestoreFromBackup", primary.Alias)
	tmpProcess := exec.Command(
		"vtctldclient",
		args...,
	)

	reader, _ := tmpProcess.StdoutPipe()
	err := tmpProcess.Start()
	require.NoError(t, err)
	found := false

	scanner := bufio.NewScanner(reader)

	for scanner.Scan() {
		text := scanner.Text()
		if strings.Contains(text, stopRestoreMsg) {
			if _, err := os.Stat(path.Join(primary.VttabletProcess.Directory, "restore_in_progress")); os.IsNotExist(err) {
				assert.Fail(t, "restore in progress file missing")
			}
			tmpProcess.Process.Signal(syscall.SIGTERM)
			found = true
			break
		}
	}
	assert.True(t, found, "Restore message not found")
}

// vtctlBackupReplicaNoDestroyNoWrites verifies a usable JSON backup result can
// be tied to the backup written to storage.
func vtctlBackupReplicaNoDestroyNoWrites(t *testing.T, replicaIndex int, extraArgs ...string) (backups []string) {
	replica := getReplica(t, replicaIndex)
	numBackups := len(waitForNumBackups(t, -1))

	args := append(append([]string{"Backup", "--json"}, extraArgs...), replica.Alias)
	output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput(args...)
	require.NoErrorf(t, err, "output: %v", output)

	// A backup that produced data reports status "USABLE" and inlines its MANIFEST, so
	// callers can identify the backup they just took without listing backup storage.
	result := parseBackupJSONOutput(t, output)
	require.Equalf(t, "USABLE", result.Status, "output: %v", output)
	require.NotNilf(t, result.Manifest, "output: %v", output)

	backups = waitForNumBackups(t, numBackups+1)
	require.NotEmpty(t, backups)

	// backup_name is a typed field populated by the tablet for every engine, so it
	// always identifies the backup that landed in storage.
	require.Equalf(t, backups[len(backups)-1], result.BackupName, "output: %v", output)

	if slices.Contains(extraArgs, "--include-binlogs") {
		storedManifest := readBinlogManifest(t, result.BackupName)
		require.NotEmpty(t, result.Manifest.BinlogFileEntries)
		require.Equal(t, storedManifest.BinlogFileEntries, result.Manifest.BinlogFileEntries)
	}

	// The mysqlshell engine does not populate BackupName inside its MANIFEST, so only
	// the engines that do can be tied back through the manifest itself.
	if currentSetupType != MySQLShell {
		require.NotEmptyf(t, result.Manifest.BackupName, "output: %v", output)
		require.Equalf(t, backups[len(backups)-1], result.Manifest.BackupName, "output: %v", output)
	}

	verifyTabletBackupStats(t, replica.VttabletProcess.GetVars())

	return backups
}

func GetReplicaPosition(t *testing.T, replicaIndex int) string {
	replica := getReplica(t, replicaIndex)
	pos, _ := cluster.GetPrimaryPosition(t, *replica, hostname)
	return pos
}

func GetReplicaGtidPurged(t *testing.T, replicaIndex int) string {
	replica := getReplica(t, replicaIndex)
	query := "select @@global.gtid_purged as gtid_purged"
	rs, err := replica.VttabletProcess.QueryTablet(query, keyspaceName, true)
	require.NoError(t, err)
	row := rs.Named().Row()
	require.NotNil(t, row)
	return row.AsString("gtid_purged", "")
}

func ReconnectReplicaToPrimary(t *testing.T, replicaIndex int) {
	query := fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST='localhost', SOURCE_PORT=%d, SOURCE_USER='vt_repl', GET_SOURCE_PUBLIC_KEY = 1, SOURCE_AUTO_POSITION = 1", primary.MySQLPort)
	replica := getReplica(t, replicaIndex)
	_, err := replica.VttabletProcess.QueryTablet("stop replica", keyspaceName, true)
	require.NoError(t, err)
	_, err = replica.VttabletProcess.QueryTablet(query, keyspaceName, true)
	require.NoError(t, err)
	_, err = replica.VttabletProcess.QueryTablet("start replica", keyspaceName, true)
	require.NoError(t, err)
}

func InsertRowOnPrimary(t *testing.T, hint string) {
	if hint == "" {
		hint = textutil.RandomHash()[:12]
	}
	query, err := sqlparser.ParseAndBind("insert into vt_insert_test (msg) values (%a)", sqltypes.StringBindVariable(hint))
	require.NoError(t, err)
	_, err = primary.VttabletProcess.QueryTablet(query, keyspaceName, true)
	require.NoError(t, err)
}

func ReadRowsFromTablet(t *testing.T, tablet *cluster.Vttablet) (msgs []string) {
	query := "select msg from vt_insert_test"
	rs, err := tablet.VttabletProcess.QueryTablet(query, keyspaceName, true)
	require.NoError(t, err)
	for _, row := range rs.Named().Rows {
		msg, err := row.ToString("msg")
		require.NoError(t, err)
		msgs = append(msgs, msg)
	}
	return msgs
}

func ReadRowsFromPrimary(t *testing.T) (msgs []string) {
	return ReadRowsFromTablet(t, primary)
}

func getReplica(t *testing.T, replicaIndex int) *cluster.Vttablet {
	switch replicaIndex {
	case 0:
		return replica1
	case 1:
		return replica2
	case 2:
		return replica3
	default:
		assert.Failf(t, "invalid replica index", "index=%d", replicaIndex)
		return nil
	}
}

func ReadRowsFromReplica(t *testing.T, replicaIndex int) (msgs []string) {
	return ReadRowsFromTablet(t, getReplica(t, replicaIndex))
}

// FlushBinaryLogsOnReplica issues `FLUSH BINARY LOGS` <count> times
func FlushBinaryLogsOnReplica(t *testing.T, replicaIndex int, count int) {
	replica := getReplica(t, replicaIndex)
	query := "flush binary logs"
	for range count {
		_, err := replica.VttabletProcess.QueryTablet(query, keyspaceName, true)
		require.NoError(t, err)
	}
}

// FlushAndPurgeBinaryLogsOnReplica intentionally loses all existing binary logs. It flushes into a new binary log
// and immediately purges all previous logs.
// This is used to lose information.
func FlushAndPurgeBinaryLogsOnReplica(t *testing.T, replicaIndex int) (lastBinlog string) {
	FlushBinaryLogsOnReplica(t, replicaIndex, 1)

	replica := getReplica(t, replicaIndex)
	{
		query := "show binary logs"
		rs, err := replica.VttabletProcess.QueryTablet(query, keyspaceName, true)
		require.NoError(t, err)
		require.NotEmpty(t, rs.Rows)
		for _, row := range rs.Rows {
			// binlog file name is first column
			lastBinlog = row[0].ToString()
		}
	}
	{
		query, err := sqlparser.ParseAndBind("purge binary logs to %a", sqltypes.StringBindVariable(lastBinlog))
		require.NoError(t, err)
		_, err = replica.VttabletProcess.QueryTablet(query, keyspaceName, true)
		require.NoError(t, err)
	}
	return lastBinlog
}

func readManifestFile(t *testing.T, backupLocation string) (manifest *mysqlctl.BackupManifest) {
	// reading manifest
	fullPath := backupLocation + "/MANIFEST"
	data, err := os.ReadFile(fullPath)
	require.NoErrorf(t, err, "error while reading MANIFEST %v", err)

	// parsing manifest
	err = json.Unmarshal(data, &manifest)
	require.NoErrorf(t, err, "error while parsing MANIFEST %v", err)
	require.NotNil(t, manifest)
	return manifest
}

// backupJSONOutput mirrors the JSON object that "vtctldclient Backup --json" prints to
// stdout when the backup stream completes. Manifest is the reported MANIFEST, without
// the flag values that can hold credentials, and is nil for an empty (no-op)
// incremental backup.
type backupJSONOutput struct {
	Status     string          `json:"status"`
	BackupName string          `json:"backup_name"`
	Manifest   *binlogManifest `json:"manifest"`
}

// parseBackupJSONOutput extracts the JSON object printed by "vtctldclient Backup --json".
// ExecuteCommandWithOutput returns stdout and stderr combined, and in JSON mode the log
// events go to stderr, so the whole output cannot be unmarshalled. The JSON object is
// printed last, by json.MarshalIndent with a two space indent, so we scan from the end
// for the opening brace of its first field -- a log line containing the same marker
// must not win.
func parseBackupJSONOutput(t *testing.T, output string) *backupJSONOutput {
	idx := strings.LastIndex(output, "{\n  \"status\"")
	require.GreaterOrEqualf(t, idx, 0, "no backup JSON object in output: %v", output)

	result := &backupJSONOutput{}
	err := json.NewDecoder(strings.NewReader(output[idx:])).Decode(result)
	require.NoErrorf(t, err, "error while parsing backup JSON output: %v", output)
	return result
}

// testReplicaEmptyIncrementalBackupJSON verifies the machine readable contract of an
// empty incremental backup: with --json, vtctldclient reports status "EMPTY" with a null
// manifest, and exits 0 like any successful backup. Re-running an incremental backup
// that found no new data is itself a no-op, so this adds no backup to the shard.
func testReplicaEmptyIncrementalBackupJSON(t *testing.T, replica *cluster.Vttablet, incrementalFromPos string) {
	output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput("Backup", "--json", "--incremental-from-pos", incrementalFromPos, replica.Alias)
	require.NoErrorf(t, err, "output: %v", output)

	result := parseBackupJSONOutput(t, output)
	require.Equalf(t, "EMPTY", result.Status, "output: %v", output)
	require.Nilf(t, result.Manifest, "output: %v", output)
}

// binlogManifest adds the builtin engine's binlog entries to a backup's MANIFEST.
type binlogManifest struct {
	mysqlctl.BackupManifest
	BinlogFileEntries []mysqlctl.FileEntry
}

func readBinlogManifest(t *testing.T, backupName string) (manifest binlogManifest) {
	data, err := os.ReadFile(path.Join(localCluster.CurrentVTDATAROOT, "backups", shardKsName, backupName, "MANIFEST"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &manifest))
	return manifest
}

func queryTabletValue(t *testing.T, tablet *cluster.Vttablet, query string) string {
	rs, err := tablet.VttabletProcess.QueryTablet(query, keyspaceName, true)
	require.NoError(t, err)
	require.Len(t, rs.Rows, 1)
	return rs.Rows[0][0].ToString()
}

func getGTIDSet(t *testing.T, tablet *cluster.Vttablet, variable string) replication.Mysql56GTIDSet {
	value := queryTabletValue(t, tablet, "select @@global."+variable)
	gtids, err := replication.ParseMysql56GTIDSet(strings.ReplaceAll(value, "\n", ""))
	require.NoError(t, err)
	return gtids
}

func showBinaryLogs(t *testing.T, tablet *cluster.Vttablet) (names []string) {
	rs, err := tablet.VttabletProcess.QueryTablet("show binary logs", keyspaceName, true)
	require.NoError(t, err)
	for _, row := range rs.Rows {
		names = append(names, row[0].ToString())
	}
	return names
}

// verifyRestoredBinlogs checks that the tablet's binlogs start with the backup's
// binlogs, renamed to the tablet's own basename, followed by at least one new binlog.
func verifyRestoredBinlogs(t *testing.T, tablet *cluster.Vttablet, entries []mysqlctl.FileEntry) {
	basename := filepath.Base(queryTabletValue(t, tablet, "select @@global.log_bin_basename"))
	var want []string
	for _, fe := range entries {
		want = append(want, basename+"."+strings.TrimPrefix(fe.Name, "binlog."))
	}
	names := showBinaryLogs(t, tablet)
	require.Greaterf(t, len(names), len(want), "binlogs: %v, restored: %v", names, want)
	assert.Equal(t, want, names[:len(want)])
}

var gtidNextRE = regexp.MustCompile(`GTID_NEXT= '([^']+)'`)

// verifyBinlogStream streams the tablet's binlogs with mysqlbinlog over the
// replication protocol, from the start of its first binlog to the end of its last.
// The stream plus gtid_purged must cover gtid_executed, so no transaction is
// missing, and the decoded rows must include msgs.
func verifyBinlogStream(t *testing.T, tablet *cluster.Vttablet, msgs []string) {
	purged := getGTIDSet(t, tablet, "gtid_purged")
	executed := getGTIDSet(t, tablet, "gtid_executed")
	names := showBinaryLogs(t, tablet)
	require.NotEmpty(t, names)

	mysqlRoot, err := vtenv.VtMysqlRoot()
	require.NoError(t, err)
	args := []string{
		"--read-from-remote-server", "--to-last-log", "--verbose",
		"--socket", path.Join(os.Getenv("VTDATAROOT"), fmt.Sprintf("vt_%010d", tablet.TabletUID), "mysql.sock"),
		"--user", "vt_dba", "--password=" + dbPassword,
	}
	if len(purged) > 0 {
		args = append(args, "--exclude-gtids", purged.String())
	}
	args = append(args, names[0])
	cmd := exec.CommandContext(t.Context(), path.Join(mysqlRoot, "bin", "mysqlbinlog"), args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoErrorf(t, err, "mysqlbinlog: %s", stderr.String())

	streamed := purged
	for _, match := range gtidNextRE.FindAllStringSubmatch(string(out), -1) {
		if match[1] == "AUTOMATIC" {
			continue
		}
		gtid, err := replication.ParseMysql56GTIDSet(match[1])
		require.NoError(t, err)
		streamed = streamed.Union(gtid).(replication.Mysql56GTIDSet)
	}
	assert.Truef(t, streamed.Contains(executed), "streamed %v, gtid_purged %v, gtid_executed %v", streamed, purged, executed)
	for _, msg := range msgs {
		assert.Containsf(t, string(out), "'"+msg+"'", "row %q missing from the binlog stream", msg)
	}
}

// verifyVStream streams vt_insert_test from the tablet itself, starting at pos,
// until the row events include every one of msgs.
func verifyVStream(t *testing.T, tablet *cluster.Vttablet, pos replication.Position, msgs []string) {
	tabletInfo, err := localCluster.VtctldClientProcess.GetTablet(tablet.Alias)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	conn, err := tabletconn.GetDialer()(ctx, tabletInfo, grpcclient.FailFast(false))
	require.NoError(t, err)
	defer conn.Close(ctx)

	missing := slices.Clone(msgs)
	err = conn.VStream(ctx, &binlogdatapb.VStreamRequest{
		Target:   &querypb.Target{Keyspace: keyspaceName, Shard: shardName, TabletType: tabletInfo.Type},
		Position: replication.EncodePosition(pos),
		Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "vt_insert_test", Filter: "select * from vt_insert_test"}}},
	}, func(events []*binlogdatapb.VEvent) error {
		for _, event := range events {
			for _, change := range event.GetRowEvent().GetRowChanges() {
				missing = slices.DeleteFunc(missing, func(msg string) bool {
					return strings.Contains(string(change.GetAfter().GetValues()), msg)
				})
			}
		}
		if len(missing) == 0 {
			return io.EOF
		}
		return nil
	})
	require.NoErrorf(t, err, "rows missing from the VStream: %v", missing)
	assert.Empty(t, missing)
}

func TestReplicaFullBackup(t *testing.T, replicaIndex int) (manifest *mysqlctl.BackupManifest) {
	backups := vtctlBackupReplicaNoDestroyNoWrites(t, replicaIndex)

	backupLocation := localCluster.CurrentVTDATAROOT + "/backups/" + shardKsName + "/" + backups[len(backups)-1]
	return readManifestFile(t, backupLocation)
}

// waitForNumBackups waits for GetBackups to list exactly the given expected number.
// If expectNumBackups < 0 then any response is considered valid
func waitForNumBackups(t *testing.T, expectNumBackups int) []string {
	ctx, cancel := context.WithTimeout(context.Background(), topoConsistencyTimeout)
	defer cancel()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		backups, err := localCluster.ListBackups(shardKsName)
		require.NoError(t, err)
		if expectNumBackups < 0 {
			// any result is valid
			return backups
		}
		if len(backups) == expectNumBackups {
			// what we waited for
			return backups
		}
		assert.Less(t, len(backups), expectNumBackups)
		select {
		case <-ctx.Done():
			assert.Failf(t, ctx.Err().Error(), "expected %d backups, got %d", expectNumBackups, len(backups))
			return nil
		case <-ticker.C:
		}
	}
}

// testReplicaIncrementalBackup verifies both stored and empty incremental
// backup outcomes, including the opt-in JSON output.
func testReplicaIncrementalBackup(t *testing.T, replica *cluster.Vttablet, incrementalFromPos string, expectEmpty bool, expectError string) (manifest *mysqlctl.BackupManifest, backupName string) {
	numBackups := len(waitForNumBackups(t, -1))

	output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput("Backup", "--incremental-from-pos", incrementalFromPos, replica.Alias)
	if expectError != "" {
		require.Errorf(t, err, "expected: %v", expectError)
		require.Contains(t, output, expectError)
		return nil, ""
	}
	require.NoErrorf(t, err, "output: %v", output)

	if expectEmpty {
		require.Contains(t, output, mysqlctl.EmptyBackupMessage)
		// Re-run the same no-op backup with --json to check it reports a machine
		// readable "EMPTY" status.
		testReplicaEmptyIncrementalBackupJSON(t, replica, incrementalFromPos)
		return nil, ""
	}

	backups := waitForNumBackups(t, numBackups+1)
	require.NotEmptyf(t, backups, "output: %v", output)

	verifyTabletBackupStats(t, replica.VttabletProcess.GetVars())
	backupName = backups[len(backups)-1]

	backupLocation := localCluster.CurrentVTDATAROOT + "/backups/" + shardKsName + "/" + backupName
	return readManifestFile(t, backupLocation), backupName
}

func TestReplicaIncrementalBackup(t *testing.T, replicaIndex int, incrementalFromPos string, expectEmpty bool, expectError string) (manifest *mysqlctl.BackupManifest, backupName string) {
	replica := getReplica(t, replicaIndex)
	return testReplicaIncrementalBackup(t, replica, incrementalFromPos, expectEmpty, expectError)
}

func TestReplicaFullRestore(t *testing.T, replicaIndex int, expectError string) {
	replica := getReplica(t, replicaIndex)

	output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput("RestoreFromBackup", replica.Alias)
	if expectError != "" {
		require.Errorf(t, err, "expected: %v", expectError)
		require.Contains(t, output, expectError)
		return
	}
	require.NoErrorf(t, err, "output: %v", output)
	verifyTabletRestoreStats(t, replica.VttabletProcess.GetVars())
}

func TestReplicaRestoreToPos(t *testing.T, replicaIndex int, restoreToPos replication.Position, expectError string) {
	replica := getReplica(t, replicaIndex)

	require.False(t, restoreToPos.IsZero())
	restoreToPosArg := replication.EncodePosition(restoreToPos)
	assert.Contains(t, restoreToPosArg, "MySQL56/")
	if rand.IntN(2) == 0 {
		// Verify that restore works whether or not the MySQL56/ prefix is present.
		restoreToPosArg = strings.Replace(restoreToPosArg, "MySQL56/", "", 1)
		assert.NotContains(t, restoreToPosArg, "MySQL56/")
	}

	output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput("RestoreFromBackup", "--restore-to-pos", restoreToPosArg, replica.Alias)
	if expectError != "" {
		require.Errorf(t, err, "expected: %v", expectError)
		require.Contains(t, output, expectError)
		return
	}
	require.NoErrorf(t, err, "output: %v", output)
	verifyTabletRestoreStats(t, replica.VttabletProcess.GetVars())
	require.NoError(t, checkTabletType(replica1.Alias, topodata.TabletType_DRAINED))
}

func TestReplicaRestoreToTimestamp(t *testing.T, restoreToTimestamp time.Time, expectError string) {
	require.False(t, restoreToTimestamp.IsZero())
	restoreToTimestampArg := mysqlctl.FormatRFC3339(restoreToTimestamp)
	output, err := localCluster.VtctldClientProcess.ExecuteCommandWithOutput("RestoreFromBackup", "--restore-to-timestamp", restoreToTimestampArg, replica1.Alias)
	if expectError != "" {
		require.Errorf(t, err, "expected: %v", expectError)
		require.Contains(t, output, expectError)
		return
	}
	require.NoErrorf(t, err, "output: %v", output)
	verifyTabletRestoreStats(t, replica1.VttabletProcess.GetVars())
	require.NoError(t, checkTabletType(replica1.Alias, topodata.TabletType_DRAINED))
}

func verifyTabletBackupStats(t *testing.T, vars map[string]any) {
	switch currentSetupType {
	// Currently only the builtin backup engine instruments bytes-processed counts.
	case BuiltinBackup:
		require.Contains(t, vars, "BackupBytes")
		bb := vars["BackupBytes"].(map[string]any)
		require.Contains(t, bb, "BackupEngine.Builtin.Compressor:Write")
		require.Contains(t, bb, "BackupEngine.Builtin.Destination:Write")
		require.Contains(t, bb, "BackupEngine.Builtin.Source:Read")
		if backupstorage.BackupStorageImplementation == "file" {
			require.Contains(t, bb, "BackupStorage.File.File:Write")
		}
	}

	require.Contains(t, vars, "BackupCount")
	bc := vars["BackupCount"].(map[string]any)
	require.Contains(t, bc, "-.-.Backup")

	switch currentSetupType {
	// Currently only the builtin backup engine instruments bytes-processed counts.
	case BuiltinBackup:
		require.Contains(t, bc, "BackupEngine.Builtin.Compressor:Close")
		require.Contains(t, bc, "BackupEngine.Builtin.Destination:Close")
		require.Contains(t, bc, "BackupEngine.Builtin.Destination:Open")
		require.Contains(t, bc, "BackupEngine.Builtin.Source:Close")
		require.Contains(t, bc, "BackupEngine.Builtin.Source:Open")
	}

	require.Contains(t, vars, "BackupDurationNanoseconds")
	bd := vars["BackupDurationNanoseconds"]
	require.Contains(t, bd, "-.-.Backup")

	switch currentSetupType {
	// Currently only the builtin backup engine emits timings.
	case BuiltinBackup:
		require.Contains(t, bd, "BackupEngine.Builtin.Compressor:Close")
		require.Contains(t, bd, "BackupEngine.Builtin.Compressor:Write")
		require.Contains(t, bd, "BackupEngine.Builtin.Destination:Close")
		require.Contains(t, bd, "BackupEngine.Builtin.Destination:Open")
		require.Contains(t, bd, "BackupEngine.Builtin.Destination:Write")
		require.Contains(t, bd, "BackupEngine.Builtin.Source:Close")
		require.Contains(t, bd, "BackupEngine.Builtin.Source:Open")
		require.Contains(t, bd, "BackupEngine.Builtin.Source:Read")
	}

	if backupstorage.BackupStorageImplementation == "file" {
		require.Contains(t, bd, "BackupStorage.File.File:Write")
	}
}

func verifyRestorePositionAndTimeStats(t *testing.T, vars map[string]any) {
	backupPosition := vars["RestorePosition"].(string)
	backupTime := vars["RestoredBackupTime"].(string)
	require.Contains(t, vars, "RestoredBackupTime")
	require.Contains(t, vars, "RestorePosition")
	require.NotEmpty(t, backupPosition)
	require.NotEmpty(t, backupTime)
	rp, err := replication.DecodePosition(backupPosition)
	require.NoError(t, err)
	require.False(t, rp.IsZero())
}

// verifyRestoreRanThroughDecompressor asserts that the restore read bytes
// through a decompressor. Unlike verifyTabletRestoreStats it does not assert
// on the stats' implementation label: the label reflects the tablet's
// configured engine, and vtctlBackup deliberately configures a fake one
// (restoreWaitForBackup) to prove the restore follows the engine recorded in
// the backup manifest.
func verifyRestoreRanThroughDecompressor(t *testing.T, vars map[string]any) {
	require.Contains(t, vars, "RestoreBytes")
	restoreBytes, ok := vars["RestoreBytes"].(map[string]any)
	require.True(t, ok, "unexpected type %T for RestoreBytes", vars["RestoreBytes"])
	for key, val := range restoreBytes {
		if strings.HasSuffix(key, "Decompressor:Read") {
			read, ok := val.(float64)
			require.True(t, ok, "unexpected type %T for %s", val, key)
			require.Positive(t, read, "the decompressor read no bytes during the restore")
			return
		}
	}
	require.Failf(t, "no decompressor restore stats found", "RestoreBytes: %v", restoreBytes)
}

func verifyTabletRestoreStats(t *testing.T, vars map[string]any) {
	// Currently only the builtin backup engine instruments bytes-processed
	// counts.

	verifyRestorePositionAndTimeStats(t, vars)

	switch currentSetupType {
	case BuiltinBackup:
		require.Contains(t, vars, "RestoreBytes")
		bb := vars["RestoreBytes"].(map[string]any)
		require.Contains(t, bb, "BackupEngine.Builtin.Decompressor:Read")
		require.Contains(t, bb, "BackupEngine.Builtin.Destination:Write")
		require.Contains(t, bb, "BackupEngine.Builtin.Source:Read")
		require.Contains(t, bb, "BackupStorage.File.File:Read")
	}

	require.Contains(t, vars, "RestoreCount")
	bc := vars["RestoreCount"].(map[string]any)
	require.Contains(t, bc, "-.-.Restore")

	switch currentSetupType {
	// Currently only the builtin backup engine emits operation counts.
	case BuiltinBackup:
		require.Contains(t, bc, "BackupEngine.Builtin.Decompressor:Close")
		require.Contains(t, bc, "BackupEngine.Builtin.Destination:Close")
		require.Contains(t, bc, "BackupEngine.Builtin.Destination:Open")
		require.Contains(t, bc, "BackupEngine.Builtin.Source:Close")
		require.Contains(t, bc, "BackupEngine.Builtin.Source:Open")
	}

	require.Contains(t, vars, "RestoreDurationNanoseconds")
	bd := vars["RestoreDurationNanoseconds"]
	require.Contains(t, bd, "-.-.Restore")

	switch currentSetupType {
	// Currently only the builtin backup engine emits timings.
	case BuiltinBackup:
		require.Contains(t, bd, "BackupEngine.Builtin.Decompressor:Close")
		require.Contains(t, bd, "BackupEngine.Builtin.Decompressor:Read")
		require.Contains(t, bd, "BackupEngine.Builtin.Destination:Close")
		require.Contains(t, bd, "BackupEngine.Builtin.Destination:Open")
		require.Contains(t, bd, "BackupEngine.Builtin.Destination:Write")
		require.Contains(t, bd, "BackupEngine.Builtin.Source:Close")
		require.Contains(t, bd, "BackupEngine.Builtin.Source:Open")
		require.Contains(t, bd, "BackupEngine.Builtin.Source:Read")
	}

	require.Contains(t, bd, "BackupStorage.File.File:Read")
}

func getDefaultCommonArgs() []string {
	return []string{
		"--vreplication-retry-delay", "1s",
		"--degraded-threshold", "5s",
		"--lock-tables-timeout", "5s",
		"--enable-replication-reporter",
		"--serving-state-grace-period", "1s",
	}
}

func setDefaultCommonArgs() { commonTabletArg = getDefaultCommonArgs() }

// fetch the backup engine used on the last backup triggered by the end-to-end tests.
func getBackupEngineOfLastBackup(t *testing.T) string {
	lastBackup := getLastBackup(t)

	manifest := readManifestFile(t, path.Join(localCluster.CurrentVTDATAROOT, "backups", keyspaceName, shardName, lastBackup))

	return manifest.BackupMethod
}

func getLastBackup(t *testing.T) string {
	backups, err := localCluster.ListBackups(shardKsName)
	require.NoError(t, err)

	return backups[len(backups)-1]
}

func TestBackupEngineSelector(t *testing.T) {
	defer setDefaultCommonArgs()

	// launch the custer with xtrabackup as the default engine
	code, err := LaunchCluster(XtraBackup, "xbstream", 0, &CompressionDetails{CompressorEngineName: "pgzip"})
	require.NoErrorf(t, err, "setup failed with status code %d", code)

	defer TearDownCluster()

	localCluster.DisableVTOrcRecoveries(t)
	defer func() {
		localCluster.EnableVTOrcRecoveries(t)
	}()
	verifyInitialReplication(t)

	t.Run("backup with backup-engine=builtin", func(t *testing.T) {
		// first try to backup with an alternative engine (builtin)
		err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", "--allow-primary", "--backup-engine=builtin", primary.Alias)
		require.NoError(t, err)
		engineUsed := getBackupEngineOfLastBackup(t)
		require.Equal(t, "builtin", engineUsed)
	})

	t.Run("backup with backup-engine=xtrabackup", func(t *testing.T) {
		// then try to backup specifying the xtrabackup engine
		err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", "--allow-primary", "--backup-engine=xtrabackup", primary.Alias)
		require.NoError(t, err)
		engineUsed := getBackupEngineOfLastBackup(t)
		require.Equal(t, "xtrabackup", engineUsed)
	})

	t.Run("backup without specifying backup-engine", func(t *testing.T) {
		// check that by default we still use the xtrabackup engine if not specified
		err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", "--allow-primary", primary.Alias)
		require.NoError(t, err)
		engineUsed := getBackupEngineOfLastBackup(t)
		require.Equal(t, "xtrabackup", engineUsed)
	})
}

func TestRestoreAllowedBackupEngines(t *testing.T) {
	defer setDefaultCommonArgs()

	backupMsg := "right after xtrabackup backup"

	cDetails := &CompressionDetails{CompressorEngineName: "pgzip"}

	// launch the custer with xtrabackup as the default engine
	code, err := LaunchCluster(XtraBackup, "xbstream", 0, cDetails)
	require.NoErrorf(t, err, "setup failed with status code %d", code)

	defer TearDownCluster()

	localCluster.DisableVTOrcRecoveries(t)
	defer func() {
		localCluster.EnableVTOrcRecoveries(t)
	}()
	verifyInitialReplication(t)

	t.Run("generate backups", func(t *testing.T) {
		// lets take two backups, each using a different backup engine
		err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", "--allow-primary", "--backup-engine=builtin", primary.Alias)
		require.NoError(t, err)

		err = localCluster.VtctldClientProcess.ExecuteCommand("Backup", "--allow-primary", "--backup-engine=xtrabackup", primary.Alias)
		require.NoError(t, err)
	})

	//  insert more data on the primary
	_, err = primary.VttabletProcess.QueryTablet(fmt.Sprintf("insert into vt_insert_test (msg) values ('%s')", backupMsg), keyspaceName, true)
	require.NoError(t, err)

	t.Run("restore replica and verify data", func(t *testing.T) {
		// now bring up another replica, letting it restore from backup.
		restoreWaitForBackup(t, "replica", cDetails, true)
		err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, timeout)
		require.NoError(t, err)

		// check the new replica has the data
		cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 2)
		result, err := replica2.VttabletProcess.QueryTablet(
			fmt.Sprintf("select msg from vt_insert_test where msg='%s'", backupMsg), replica2.VttabletProcess.Keyspace, true,
		)
		require.NoError(t, err)
		require.Equal(t, backupMsg, result.Named().Row().AsString("msg", ""))
	})

	t.Run("test broken restore", func(t *testing.T) {
		// now lets break the last backup in the shard
		err = os.Remove(path.Join(localCluster.CurrentVTDATAROOT,
			"backups", keyspaceName, shardName,
			getLastBackup(t), "backup.xbstream.gz"))
		require.NoError(t, err)

		// and try to restore from it
		err = localCluster.VtctldClientProcess.ExecuteCommand("RestoreFromBackup", replica2.Alias)
		require.Error(t, err) // this should fail
	})

	t.Run("test older working backup", func(t *testing.T) {
		// now we retry but with the first backup
		err = localCluster.VtctldClientProcess.ExecuteCommand("RestoreFromBackup", "--allowed-backup-engines=builtin", replica2.Alias)
		require.NoError(t, err) // this should succeed

		// make sure we are replicating after the restore is done
		err = replica2.VttabletProcess.WaitForTabletStatusesForTimeout([]string{"SERVING"}, timeout)
		require.NoError(t, err)
		cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 2)

		result, err := replica2.VttabletProcess.QueryTablet(
			fmt.Sprintf("select msg from vt_insert_test where msg='%s'", backupMsg), replica2.VttabletProcess.Keyspace, true,
		)
		require.NoError(t, err)
		require.Equal(t, backupMsg, result.Named().Row().AsString("msg", ""))
	})
}

// testRestoreDoneHookOnFailure verifies that the vttablet_restore_done hook
// fires synchronously even when the restore fails and the process exits.
// This is a regression test for a bug where the hook was launched in a
// goroutine that was killed by os.Exit(1) before it could complete.
func testRestoreDoneHookOnFailure(t *testing.T) {
	// Ensure a clean cluster state — preceding tests (e.g., terminatedRestore)
	// may have torn down all tablets.
	restartPrimaryAndReplica(t)

	// 1. Install a vttablet_restore_done hook that writes env vars to a file.
	vtroot := os.Getenv("VTROOT")
	require.NotEmpty(t, vtroot, "VTROOT must be set")

	hookDir := filepath.Join(vtroot, "vthook")
	require.NoError(t, os.MkdirAll(hookDir, 0o755))

	hookOutputFile := filepath.Join(localCluster.CurrentVTDATAROOT, "hook_restore_done_output")
	hookScript := filepath.Join(hookDir, "vttablet_restore_done")
	hookContent := fmt.Sprintf("#!/usr/bin/env bash\nenv > %s\n", hookOutputFile)
	require.NoError(t, os.WriteFile(hookScript, []byte(hookContent), 0o755))
	t.Cleanup(func() {
		os.Remove(hookScript)
		os.Remove(hookOutputFile)
	})

	// 2. Take a backup (using replica1 which is already running).
	err := localCluster.VtctldClientProcess.ExecuteCommand("Backup", replica1.Alias)
	require.NoError(t, err)
	backups := localCluster.VerifyBackupCount(t, shardKsName, 1)
	require.Len(t, backups, 1)

	// 3. Corrupt the backup by overwriting one of its data files with garbage.
	backupDir := filepath.Join(replica1.VttabletProcess.FileBackupStorageRoot, keyspaceName, shardName, backups[0])
	entries, err := os.ReadDir(backupDir)
	require.NoError(t, err)

	corrupted := false
	for _, entry := range entries {
		if entry.IsDir() || entry.Name() == "MANIFEST" {
			continue
		}
		// Overwrite with deterministic garbage to cause a checksum/read error.
		garbage := []byte("CORRUPTED_FOR_TEST_DO_NOT_USE")
		require.NoError(t, os.WriteFile(filepath.Join(backupDir, entry.Name()), garbage, 0o644))
		corrupted = true
		break
	}
	require.True(t, corrupted, "expected at least one data file to corrupt in backup")

	// 4. Start replica3 — it will attempt to restore from the corrupted backup.
	//    The restore will fail and the process will exit with os.Exit(1).
	//    We set ExplicitServingStatus so Setup() waits only for SERVING (not
	//    NOT_SERVING). Since the tablet never reaches SERVING (the background
	//    restore goroutine fails and calls os.Exit), the exit channel fires
	//    and Setup() returns "exited prematurely".
	replica3.VttabletProcess.ExtraArgs = commonTabletArg
	replica3.VttabletProcess.ServingStatus = "SERVING"
	replica3.VttabletProcess.ExplicitServingStatus = true
	err = replica3.VttabletProcess.Setup()
	require.Error(t, err, "expected vttablet to exit due to failed restore")
	require.Contains(t, err.Error(), "exited prematurely")

	// 5. Verify the hook output file exists and contains the expected env vars.
	//    Before the fix, this file would not exist because the hook goroutine was
	//    killed by os.Exit(1) before it could complete.
	hookOutput, err := os.ReadFile(hookOutputFile)
	require.NoError(t, err, "hook output file must exist — hook should fire synchronously before os.Exit")

	output := string(hookOutput)
	assert.Contains(t, output, "TM_RESTORE_DATA_ERROR=")
	assert.Contains(t, output, "TM_RESTORE_DATA_START_TS=")
	assert.Contains(t, output, "TM_RESTORE_DATA_STOP_TS=")
	assert.Contains(t, output, "TM_RESTORE_DATA_DURATION=")
	assert.Contains(t, output, "TABLET_ALIAS=")
	assert.Contains(t, output, "KEYSPACE="+keyspaceName)
	assert.Contains(t, output, "SHARD="+shardName)

	// With the backup engine fix, the engine should be reported even on failure.
	switch currentSetupType {
	case BuiltinBackup:
		assert.Contains(t, output, "TM_RESTORE_DATA_BACKUP_ENGINE=builtin")
	case XtraBackup:
		assert.Contains(t, output, "TM_RESTORE_DATA_BACKUP_ENGINE=xtrabackup")
	case MySQLShell:
		assert.Contains(t, output, "TM_RESTORE_DATA_BACKUP_ENGINE=mysqlshell")
	}

	// Clean up: remove all backups so other tests aren't affected.
	localCluster.RemoveAllBackups(t, shardKsName)
}
