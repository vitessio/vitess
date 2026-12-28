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

package plannedreparent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/reparent/utils"
	endtoendutils "vitess.io/vitess/go/test/endtoend/utils"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"
)

// acknowledgedRows is the number of transactions that the old primary commits while
// the replicas are not applying.
const acknowledgedRows = 20

// TestPRSRefusedWhileShardPrimaryRestores checks that PlannedReparentShard does not
// promote a replica past a shard primary that is restoring from a backup.
//
// The shard primary lost its data directory and restarted with --restore-from-backup,
// so its tablet is RESTORE while the shard record still names it as primary. Every
// transaction it acknowledged was acknowledged by a replica, but the primary-elect
// never received them: only the other two replicas did, and they have not applied
// them yet. PlannedReparentShard skips RESTORE tablets, so without a refusal it would
// promote the primary-elect, and the acknowledged transactions would exist only in the
// relay logs of the other replicas.
//
// The PRS has to be refused, and EmergencyReparentShard, which the error points to,
// has to recover every acknowledged transaction.
func TestPRSRefusedWhileShardPrimaryRestores(t *testing.T) {
	endtoendutils.SkipIfBinaryIsBelowVersion(t, 25, "vtctld")
	ctx := t.Context()
	clusterInstance := utils.SetupReparentCluster(t, policy.DurabilitySemiSync)
	// Both are registered before stallRestore's cleanup, so that they run after it. The
	// directory comes first, so that it is removed after the teardown has stopped the vttablet.
	backupRoot := t.TempDir()
	t.Cleanup(func() { utils.TeardownCluster(clusterInstance) })
	tablets := clusterInstance.Keyspaces[0].Shards[0].Vttablets
	oldPrimary, primaryElect := tablets[0], tablets[1]

	rowsBefore := commitWhileReplicasLag(ctx, t, clusterInstance, tablets, false)

	// The old primary loses its data and restarts into a restore that does not finish.
	stallRestore(t, clusterInstance, oldPrimary, backupRoot)
	require.Equal(t, oldPrimary.Alias, utils.GetShardPrimary(t, clusterInstance).Alias, "the shard record should still name the restoring tablet")

	out, err := utils.Prs(t, clusterInstance, primaryElect)
	require.Equal(t, oldPrimary.Alias, utils.GetShardPrimary(t, clusterInstance).Alias,
		"PlannedReparentShard promoted a replica while the shard primary was restoring:\n%s", out)
	require.Error(t, err)
	assert.Contains(t, out, "is restoring (tablet type RESTORE)")

	recoverWithERS(ctx, t, clusterInstance, tablets, []*cluster.Vttablet{oldPrimary}, rowsBefore)
}

// stallRestore kills the tablet, wipes its data directory and starts it again with
// --restore_from_backup, so that the restore blocks. The tablet restores from a private
// copy of the backups, made in backupRoot, in which the MANIFEST of every backup is a FIFO
// that nobody writes to, so the backups that other clusters share are left alone. The caller
// creates backupRoot, so that its removal runs after the cluster teardown. It returns once
// the tablet is RESTORE. A cleanup registered here lets the restore fail when the test ends,
// or when an assertion below fails, so that the vttablet is not left waiting on the FIFO.
func stallRestore(t *testing.T, clusterInstance *cluster.LocalProcessCluster, tablet *cluster.Vttablet, backupRoot string) {
	wipeDataDirectory(t, tablet)

	require.NoError(t, os.CopyFS(backupRoot, os.DirFS(tablet.VttabletProcess.FileBackupStorageRoot)))
	manifests, err := filepath.Glob(filepath.Join(backupRoot, utils.KeyspaceName, utils.ShardName, "*", "MANIFEST"))
	require.NoError(t, err)
	require.NotEmpty(t, manifests, "there is no backup to restore from")
	for _, manifest := range manifests {
		require.NoError(t, os.Remove(manifest))
		require.NoError(t, syscall.Mkfifo(manifest, 0o600))
	}
	t.Cleanup(func() {
		for _, manifest := range manifests {
			go func() {
				// Opening the FIFO for writing unblocks the restore, which then reads an empty manifest and fails.
				if fifo, err := os.OpenFile(manifest, os.O_WRONLY, 0); err == nil {
					fifo.Close()
				}
			}()
		}
	})
	tablet.VttabletProcess.FileBackupStorageRoot = backupRoot

	startRestoring(t, tablet)
	waitForTabletType(t, clusterInstance, tablet, "RESTORE")
}

// restoreFromBackup kills the tablet, wipes its data directory and starts it again with
// --restore_from_backup, and returns once the restore has finished and the tablet is a REPLICA.
func restoreFromBackup(t *testing.T, clusterInstance *cluster.LocalProcessCluster, tablet *cluster.Vttablet) {
	wipeDataDirectory(t, tablet)
	startRestoring(t, tablet)
	waitForTabletType(t, clusterInstance, tablet, "REPLICA")
}

// wipeDataDirectory kills the tablet and removes its data directory.
func wipeDataDirectory(t *testing.T, tablet *cluster.Vttablet) {
	utils.KillTablet(t, tablet)
	require.Eventually(t, func() bool {
		// mysqld may still be writing to the directory right after it was killed.
		return os.RemoveAll(tablet.MysqlctlProcess.BasePath()) == nil
	}, 30*time.Second, 200*time.Millisecond, "could not remove the data directory of %s", tablet.Alias)
}

// startRestoring starts mysqld on an empty data directory and the vttablet with --restore_from_backup.
func startRestoring(t *testing.T, tablet *cluster.Vttablet) {
	tablet.MysqlctlProcess.InitMysql = true
	require.NoError(t, tablet.MysqlctlProcess.Start())
	tablet.VttabletProcess.SupportsBackup = true
	tablet.VttabletProcess.ServingStatus = ""
	require.NoError(t, tablet.VttabletProcess.Setup())
}

func waitForTabletType(t *testing.T, clusterInstance *cluster.LocalProcessCluster, tablet *cluster.Vttablet, tabletType string) {
	want := regexp.MustCompile(`"type":\s*"` + tabletType + `"`)
	require.Eventually(t, func() bool {
		out, err := clusterInstance.VtctldClientProcess.ExecuteCommandWithOutput("GetTablet", tablet.Alias)
		return err == nil && want.MatchString(out)
	}, 120*time.Second, 500*time.Millisecond, "%s never became %s", tablet.Alias, tabletType)
}

// commitWhileReplicasLag takes a backup, makes the replicas lag, and commits acknowledgedRows transactions on the
// old primary, tablets[0], which every one of them has been acknowledged by a replica. The replicas keep receiving
// but stop applying, which is what a replica that lags behind its primary looks like. Unless primaryElectReceives,
// the receiver of the primary-elect, tablets[1], stops too, so that only the other two replicas receive the
// transactions. A replica acknowledges a transaction before the others have received it, so it waits until every
// receiving replica has received everything that the old primary committed, and none of them can be behind another
// when the old primary is wiped. It returns the number of rows before the transactions.
func commitWhileReplicasLag(ctx context.Context, t *testing.T, clusterInstance *cluster.LocalProcessCluster, tablets []*cluster.Vttablet, primaryElectReceives bool) int {
	oldPrimary, primaryElect := tablets[0], tablets[1]
	replicas := tablets[1:]

	// The backup that the old primary will restore from.
	out, err := clusterInstance.VtctldClientProcess.ExecuteCommandWithOutput("Backup", tablets[2].Alias)
	require.NoError(t, err, out)
	utils.ConfirmReplication(t, oldPrimary, replicas)
	rowsBefore := rowCount(ctx, t, oldPrimary)

	for _, tablet := range replicas {
		utils.RunSQL(ctx, t, "STOP REPLICA SQL_THREAD", tablet)
	}
	if !primaryElectReceives {
		utils.RunSQL(ctx, t, "STOP REPLICA IO_THREAD", primaryElect)
	}
	ackedBefore := semiSyncAcknowledgedTransactions(ctx, t, oldPrimary)
	for i := range acknowledgedRows {
		utils.RunSQL(ctx, t, utils.GetInsertQuery(1001+i), oldPrimary)
	}
	require.Equal(t, acknowledgedRows, semiSyncAcknowledgedTransactions(ctx, t, oldPrimary)-ackedBefore,
		"the old primary should have committed every transaction after a replica acknowledged it")

	receivers := replicas
	if !primaryElectReceives {
		receivers = replicas[1:]
	}
	committed := scalar(ctx, t, oldPrimary, "select @@global.gtid_executed")
	for _, tablet := range receivers {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			received, err := hasReceived(ctx, tablet, committed)
			require.NoError(c, err)
			assert.True(c, received, "%s has not received the transactions that the old primary committed yet", tablet.Alias)
		}, 60*time.Second, 200*time.Millisecond)
	}

	return rowsBefore
}

// hasReceived reports whether the tablet has received or executed every transaction in the GTID set, which is how
// a replica that receives without applying holds a transaction.
func hasReceived(ctx context.Context, tablet *cluster.Vttablet, gtidSet string) (bool, error) {
	conn, err := utils.GetMySQLConn(ctx, tablet)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	query := fmt.Sprintf("select gtid_subset('%s', concat_ws(',', nullif(received_transaction_set, ''), nullif(@@global.gtid_executed, ''))) from performance_schema.replication_connection_status", gtidSet)
	qr, err := conn.ExecuteFetch(query, 1, false)
	if err != nil {
		return false, err
	}
	if len(qr.Rows) != 1 {
		return false, fmt.Errorf("expected one replication connection, got %d rows", len(qr.Rows))
	}
	return qr.Rows[0][0].ToString() == "1", nil
}

// recoverWithERS lets the appliers of the replicas, tablets[1:], run again, as they would, and recovers the way the
// PRS error says to: with EmergencyReparentShard, which ignores the given tablets. It checks that every transaction
// that the old primary acknowledged is on the new primary and, in time, on every tablet that was not ignored.
func recoverWithERS(ctx context.Context, t *testing.T, clusterInstance *cluster.LocalProcessCluster, tablets, ignored []*cluster.Vttablet, rowsBefore int) {
	oldPrimary := tablets[0]
	for _, tablet := range tablets[1:] {
		utils.RunSQL(ctx, t, "START REPLICA SQL_THREAD", tablet)
	}
	out, err := utils.ErsIgnoreTablet(clusterInstance, nil, "90s", "30s", ignored, false)
	require.NoError(t, err, out)

	newPrimary := utils.GetShardPrimary(t, clusterInstance)
	require.NotEqual(t, oldPrimary.Alias, newPrimary.Alias)
	wantRows := rowsBefore + acknowledgedRows
	assert.Equal(t, wantRows, rowCount(ctx, t, newPrimary), "transactions that the old primary acknowledged are missing on the new primary")
	for _, tablet := range tablets {
		if tablet.Alias == newPrimary.Alias || slices.Contains(ignored, tablet) {
			continue
		}
		assert.EventuallyWithT(t, func(c *assert.CollectT) {
			n, err := queryRowCount(ctx, tablet)
			require.NoError(c, err)
			assert.Equal(c, wantRows, n, "%s", tablet.Alias)
		}, 60*time.Second, 200*time.Millisecond)
	}
}

// TestPRSRefusedWhenReplicasHoldUnappliedTransactions checks that PlannedReparentShard does not promote a replica
// that is missing transactions that other replicas have received but not applied.
//
// The shard primary lost its data directory and restored from a backup, so it is a REPLICA that is behind, while the
// shard record still names it as primary. There is no PRIMARY tablet, so PlannedReparentShard takes the
// no-clear-primary path. Every transaction that the old primary acknowledged was acknowledged by a replica, but the
// primary-elect never received them: only the other two replicas did, and they have not applied them yet. Every
// executed position is the same as the primary-elect's or behind it, so only the received positions show that
// promoting the primary-elect would discard the transactions.
//
// The PRS has to be refused, and EmergencyReparentShard has to recover every acknowledged transaction.
func TestPRSRefusedWhenReplicasHoldUnappliedTransactions(t *testing.T) {
	endtoendutils.SkipIfBinaryIsBelowVersion(t, 25, "vtctld")
	ctx := t.Context()
	clusterInstance := utils.SetupReparentCluster(t, policy.DurabilitySemiSync)
	t.Cleanup(func() { utils.TeardownCluster(clusterInstance) })
	tablets := clusterInstance.Keyspaces[0].Shards[0].Vttablets
	oldPrimary, primaryElect := tablets[0], tablets[1]

	rowsBefore := commitWhileReplicasLag(ctx, t, clusterInstance, tablets, false)

	// The old primary loses its data and restores from the backup, which does not have the transactions.
	restoreFromBackup(t, clusterInstance, oldPrimary)
	require.Equal(t, oldPrimary.Alias, utils.GetShardPrimary(t, clusterInstance).Alias, "the shard record should still name the restored tablet")

	out, err := utils.Prs(t, clusterInstance, primaryElect)
	require.Equal(t, oldPrimary.Alias, utils.GetShardPrimary(t, clusterInstance).Alias,
		"PlannedReparentShard promoted a replica that is missing transactions that other replicas hold:\n%s", out)
	require.Error(t, err)
	assert.Contains(t, out, "contains transactions not found in primary-elect")

	recoverWithERS(ctx, t, clusterInstance, tablets, nil, rowsBefore)
}

// TestPRSWaitsForPrimaryElectToApplyReceivedTransactions checks that PlannedReparentShard gives a primary-elect
// that has received transactions without applying them the time to apply them, and then promotes it.
//
// The shard primary lost its data directory and restored from a backup, so there is no PRIMARY tablet and
// PlannedReparentShard takes the no-clear-primary path. Every transaction that the old primary acknowledged was
// received by all three replicas, but none of them has applied it. Every other tablet has received nothing that
// the primary-elect has not, so the primary-elect holds all of them once it has applied its relay log. The
// applier of the primary-elect runs, and a lock on the table that the transactions insert into keeps it from
// applying them. PRS does not wait for a primary-elect whose applier is stopped. The lock stays until the mysqld
// of the primary-elect is waiting for the transactions, so that the PRS can only succeed by waiting.
//
// The PRS has to promote the primary-elect, and every acknowledged transaction has to be on it and, in time, on
// every other tablet.
func TestPRSWaitsForPrimaryElectToApplyReceivedTransactions(t *testing.T) {
	endtoendutils.SkipIfBinaryIsBelowVersion(t, 25, "vtctld")
	ctx := t.Context()
	clusterInstance := utils.SetupReparentCluster(t, policy.DurabilitySemiSync)
	t.Cleanup(func() { utils.TeardownCluster(clusterInstance) })
	tablets := clusterInstance.Keyspaces[0].Shards[0].Vttablets
	oldPrimary, primaryElect := tablets[0], tablets[1]

	rowsBefore := commitWhileReplicasLag(ctx, t, clusterInstance, tablets, true)

	// The applier of the primary-elect runs, and the lock keeps it from applying the transactions.
	lockConn, err := utils.GetMySQLConn(ctx, primaryElect)
	require.NoError(t, err)
	t.Cleanup(lockConn.Close)
	_, err = lockConn.ExecuteFetch("LOCK TABLES vt_insert_test READ", 0, false)
	require.NoError(t, err)
	utils.RunSQL(ctx, t, "START REPLICA SQL_THREAD", primaryElect)

	// The old primary loses its data and restores from the backup, which does not have the transactions.
	restoreFromBackup(t, clusterInstance, oldPrimary)
	require.Equal(t, oldPrimary.Alias, utils.GetShardPrimary(t, clusterInstance).Alias, "the shard record should still name the restored tablet")

	type prsResult struct {
		out string
		err error
	}
	done := make(chan prsResult, 1)
	go func() {
		out, err := utils.PrsWithTimeout(t, clusterInstance, primaryElect, false, "", "90s")
		done <- prsResult{out, err}
	}()

	// The PRS demotes the tablets and then waits for the primary-elect, so its mysqld waits for the transactions.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		waiting, err := waitingForExecutedGTIDSet(ctx, primaryElect)
		require.NoError(c, err)
		assert.True(c, waiting, "the mysqld of the primary-elect is not waiting for the transactions yet")
	}, 60*time.Second, 200*time.Millisecond)
	select {
	case res := <-done:
		require.FailNow(t, "PlannedReparentShard finished before the primary-elect applied the transactions that it had received", "%s\n%v", res.out, res.err)
	default:
	}

	// A replica whose receiver runs while its applier is stopped fails to be pointed at the new primary, so the
	// other appliers start, as they would on a replica that lags, while the lock still holds back the applier of the
	// primary-elect. PRS cannot reach them first. The applier of the primary-elect starts to apply when the lock is
	// released.
	for _, tablet := range tablets[2:] {
		utils.RunSQL(ctx, t, "START REPLICA SQL_THREAD", tablet)
	}
	_, err = lockConn.ExecuteFetch("UNLOCK TABLES", 0, false)
	require.NoError(t, err)

	var res prsResult
	select {
	case res = <-done:
	case <-time.After(2 * time.Minute):
		require.FailNow(t, "PlannedReparentShard did not finish after the primary-elect applied the transactions")
	}
	require.NoError(t, res.err, res.out)

	newPrimary := utils.GetShardPrimary(t, clusterInstance)
	require.Equal(t, primaryElect.Alias, newPrimary.Alias, "the primary-elect should have been promoted")
	wantRows := rowsBefore + acknowledgedRows
	assert.Equal(t, wantRows, rowCount(ctx, t, newPrimary), "transactions that the old primary acknowledged are missing on the new primary")
	for _, tablet := range tablets {
		if tablet.Alias == newPrimary.Alias {
			continue
		}
		assert.EventuallyWithT(t, func(c *assert.CollectT) {
			n, err := queryRowCount(ctx, tablet)
			require.NoError(c, err)
			assert.Equal(c, wantRows, n, "%s", tablet.Alias)
		}, 60*time.Second, 200*time.Millisecond)
	}
}

// waitingForExecutedGTIDSet reports whether the mysqld of the tablet is running WAIT_FOR_EXECUTED_GTID_SET, which
// is how a tablet waits for a position.
func waitingForExecutedGTIDSet(ctx context.Context, tablet *cluster.Vttablet) (bool, error) {
	conn, err := utils.GetMySQLConn(ctx, tablet)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	qr, err := conn.ExecuteFetch("select count(*) from information_schema.processlist where info like 'SELECT WAIT_FOR_EXECUTED_GTID_SET%'", 1, false)
	if err != nil {
		return false, err
	}
	n, err := strconv.Atoi(qr.Rows[0][0].ToString())
	return n > 0, err
}

// semiSyncAcknowledgedTransactions returns how many transactions the primary has committed
// after a replica acknowledged them.
func semiSyncAcknowledgedTransactions(ctx context.Context, t *testing.T, primary *cluster.Vttablet) int {
	semiSyncType, err := utils.SemiSyncExtensionLoaded(ctx, primary)
	require.NoError(t, err)
	status := "Rpl_semi_sync_source_yes_tx"
	if semiSyncType == mysql.SemiSyncTypeMaster {
		status = "Rpl_semi_sync_master_yes_tx"
	}
	n, err := strconv.Atoi(scalar(ctx, t, primary, fmt.Sprintf("select variable_value from performance_schema.global_status where variable_name = '%s'", status)))
	require.NoError(t, err)
	return n
}

func rowCount(ctx context.Context, t *testing.T, tablet *cluster.Vttablet) int {
	n, err := queryRowCount(ctx, tablet)
	require.NoError(t, err)
	return n
}

// queryRowCount returns the number of rows in the test table, and reports errors to the
// caller so that a poll can retry them.
func queryRowCount(ctx context.Context, tablet *cluster.Vttablet) (int, error) {
	conn, err := utils.GetMySQLConn(ctx, tablet)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	qr, err := conn.ExecuteFetch("select count(*) from vt_insert_test", 1, false)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(qr.Rows[0][0].ToString())
}

func scalar(ctx context.Context, t *testing.T, tablet *cluster.Vttablet, query string) string {
	qr := utils.RunSQL(ctx, t, query, tablet)
	require.Len(t, qr.Rows, 1, query)
	return qr.Rows[0][0].ToString()
}
