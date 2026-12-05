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

// Package bufferpool tests, end to end, the warm-up of a replica's InnoDB buffer pool from the
// shard primary's page list (LoadBufferPoolPagesFromPrimary) and the restart that reloads a
// tablet's own full page list (RestartWithBufferPoolPrewarm).
package bufferpool

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/json2"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/reparent/utils"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"

	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// bufferPoolStatus is a tablet's buffer pool job status, as GetBufferPoolPageLoadStatus
// prints it.
type bufferPoolStatus = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse

const (
	bufferPoolComplete = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_COMPLETE
	bufferPoolFailed   = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FAILED
)

// The tables. Their rows are about 1KB, 14 to a 16KB page, so the hot table has about 2,000
// pages, half of each tablet's 4,096-page buffer pool, and the big table about 6,000, more
// than the whole pool. With extra_my.cnf's innodb_old_blocks_time of 0, a scan of the big
// table evicts the hot one.
//
// A load puts each page it reads at the head of the LRU list's old sublist, three eighths of
// the pool. Into a full pool, each loaded page evicts the old sublist's last page, so the
// loaded pages evict each other, and the hot table keeps at most about 1,500 of its pages:
// fewer than the 90% that the checks require. Only a restart, which empties the pool, loads
// all of it.
const (
	bufferPoolHotTable = "t"
	bufferPoolBigTable = "u"
	// bufferPoolRowsPerInsert keeps each insert's transaction to about 7MB.
	bufferPoolRowsPerInsert = 7000
	bufferPoolHotInserts    = 4
	bufferPoolBigInserts    = 12
	// bufferPoolHotPagesMin is the fewest pages of the hot table that a tablet must hold
	// after scanning it, so that the comparisons rest on most of the table.
	bufferPoolHotPagesMin = 1500
)

// The settings of extra_my.cnf, as MySQL reports them.
const (
	// bufferPoolPoolSize is innodb_buffer_pool_size, in bytes.
	bufferPoolPoolSize = "67108864"
	// bufferPoolLRUScanDepth is innodb_lru_scan_depth.
	bufferPoolLRUScanDepth = "128"
	// bufferPoolOldBlocksTime is innodb_old_blocks_time.
	bufferPoolOldBlocksTime = "0"
)

const (
	// bufferPoolDefaultDumpPct is MySQL's default innodb_buffer_pool_dump_pct. The jobs set
	// it to 100 only until their dump is written.
	bufferPoolDefaultDumpPct = 25
	// bufferPoolAckerRefusal is in the error that refuses a job because the primary would be
	// left with too few semi-sync ackers.
	bufferPoolAckerRefusal = "draining this tablet would block its writes"
	// bufferPoolFirstWriteID is the first row that the concurrent check inserts into
	// vt_insert_test, above the ids that the cluster setup uses.
	bufferPoolFirstWriteID = 1000000
)

// The waits. Every wait is bounded.
const (
	bufferPoolPoll = time.Second
	// bufferPoolLoadWait bounds a job, its restart and its load included.
	bufferPoolLoadWait = 5 * time.Minute
	// bufferPoolCatchUpWait bounds the replicas' apply of the tables' rows.
	bufferPoolCatchUpWait = 2 * time.Minute
	// bufferPoolCallWait bounds a vtctldclient call that starts a job.
	bufferPoolCallWait = time.Minute
	// bufferPoolReturnWait bounds a tablet's return to replicating and serving after its job.
	bufferPoolReturnWait = 30 * time.Second
	// bufferPoolWriteWait bounds each commit on the primary while the jobs run.
	bufferPoolWriteWait = 10 * time.Second
	// bufferPoolQueryWait bounds each query of a retried condition: a replica's catch-up or a
	// tablet's serving.
	bufferPoolQueryWait = 10 * time.Second
)

const (
	bufferPoolSettingsQuery = "select @@global.innodb_buffer_pool_size, " +
		"@@global.innodb_lru_scan_depth, @@global.innodb_old_blocks_time"
	bufferPoolUptimeQuery = "show global status like 'Uptime'"
	bufferPoolCreateQuery = "create table %s (id bigint not null, c varchar(1000) not null, " +
		"primary key (id)) engine=InnoDB"
	// bufferPoolFillQuery takes a table, a row count and a first id, and inserts that many
	// rows with the ids after the first.
	bufferPoolFillQuery = "insert into %s (id, c) with recursive s (n) as (select 1 union all " +
		"select n + 1 from s where n < %d) select n + %d, repeat('x', 1000) from s"
	bufferPoolScanQuery = "select sum(length(c)) from %s"
	// bufferPoolPagesQuery counts the pages of a tablespace in the buffer pool. It names the
	// tablespace, since tablespace IDs can differ between tablets.
	bufferPoolPagesQuery = "select count(*) from information_schema.innodb_buffer_page p " +
		"join information_schema.innodb_tablespaces s on s.space = p.space " +
		"where s.name = '%s' and p.page_state = 'FILE_PAGE'"
	bufferPoolInsertQuery = "insert into vt_insert_test (id, msg) values (%d, 'buffer pool')"
)

// bufferPoolJobCommands are the vtctldclient commands that start a buffer pool job.
var bufferPoolJobCommands = []string{
	"LoadBufferPoolPagesFromPrimary",
	"RestartWithBufferPoolPrewarm",
}

// bufferPoolCall is the outcome of one vtctldclient call; index is its target's.
type bufferPoolCall struct {
	index int
	out   string
	err   error
}

// TestBufferPoolWarmUpAndPrewarm runs four checks, in order, on one cluster: a primary and two
// replicas in one cell, and a third replica in another. Under the semi_sync durability policy
// every replica acks and the primary waits for one ack. Each check leaves the cluster as the
// next one expects.
func TestBufferPoolWarmUpAndPrewarm(t *testing.T) {
	ci := bufferPoolSetup(t)
	bufferPoolCheckWarmUp(t, ci)
	bufferPoolCheckRefusals(t, ci)
	bufferPoolCheckConcurrentRestarts(t, ci)
	bufferPoolCheckSelfRestart(t, ci)
}

// bufferPoolSetup starts the cluster with extra_my.cnf's buffer pool on every tablet, and
// creates and fills the hot and the big table.
func bufferPoolSetup(t *testing.T) *cluster.LocalProcessCluster {
	wd, err := os.Getwd()
	require.NoError(t, err)
	// mysqlctl appends this file to each tablet's my.cnf when it initializes mysqld.
	t.Setenv("EXTRA_MY_CNF", filepath.Join(wd, "extra_my.cnf"))
	ci := utils.SetupReparentCluster(t, policy.DurabilitySemiSync)
	t.Cleanup(func() { utils.TeardownCluster(ci) })

	tablets := ci.Keyspaces[0].Shards[0].Vttablets
	require.Len(t, tablets, 4)
	for _, tablet := range tablets {
		qr := utils.RunSQL(t.Context(), t, bufferPoolSettingsQuery, tablet)
		require.Len(t, qr.Rows, 1)
		row := qr.Rows[0]
		require.Len(t, row, 3)
		require.Equal(t, bufferPoolPoolSize, row[0].ToString(),
			"innodb_buffer_pool_size of %s", tablet.Alias)
		require.Equal(t, bufferPoolLRUScanDepth, row[1].ToString(),
			"innodb_lru_scan_depth of %s", tablet.Alias)
		require.Equal(t, bufferPoolOldBlocksTime, row[2].ToString(),
			"innodb_old_blocks_time of %s", tablet.Alias)
	}

	// The big table is created first, so the hot table gets the higher tablespace ID. A load
	// reads pages in tablespace order, so the hot table's come last. A page list holds about as
	// many pages as the pool, so a load after a restart can fill the emptied pool, and then
	// evicts the oldest pages of the LRU list: the big table's, which it read first. So the
	// hot table's pages all survive that load, even when it fills the pool.
	queries := []string{
		fmt.Sprintf("set session cte_max_recursion_depth = %d", bufferPoolRowsPerInsert),
		fmt.Sprintf(bufferPoolCreateQuery, bufferPoolBigTable),
		fmt.Sprintf(bufferPoolCreateQuery, bufferPoolHotTable),
	}
	queries = append(queries, bufferPoolFillQueries(bufferPoolBigTable, bufferPoolBigInserts)...)
	queries = append(queries, bufferPoolFillQueries(bufferPoolHotTable, bufferPoolHotInserts)...)
	utils.RunSQLs(t.Context(), t, queries, tablets[0])
	bufferPoolWaitForCatchUp(t, tablets[0], tablets[1:])
	return ci
}

// bufferPoolCheckWarmUp warms the replica [1], on which the hot table is cold, from the primary,
// on which it is hot. A second call while the job runs is refused.
func bufferPoolCheckWarmUp(t *testing.T, ci *cluster.LocalProcessCluster) {
	tablets := ci.Keyspaces[0].Shards[0].Vttablets
	primary, replica := tablets[0], tablets[1]
	bufferPoolScan(t, replica, bufferPoolBigTable, 2)
	bufferPoolScan(t, primary, bufferPoolHotTable, 3)
	primaryPages := bufferPoolPages(t, primary, bufferPoolHotTable)
	require.GreaterOrEqual(t, primaryPages, int64(bufferPoolHotPagesMin),
		"pages of the hot table on the primary")
	coldPages := bufferPoolPages(t, replica, bufferPoolHotTable)
	require.Less(t, coldPages*4, primaryPages,
		"the replica holds %d pages of the hot table, the primary %d", coldPages, primaryPages)

	since := time.Now()
	out, err := ci.VtctldClientProcess.ExecuteCommandWithOutput(
		"LoadBufferPoolPagesFromPrimary", replica.Alias)
	require.NoError(t, err, out)
	out, err = ci.VtctldClientProcess.ExecuteCommandWithOutput(
		"LoadBufferPoolPagesFromPrimary", replica.Alias)
	// The job is still fetching (already running) or has drained the tablet (wrong type).
	bufferPoolRequireRefused(t, out, err, "buffer pool job")
	status := bufferPoolWaitForJob(t, ci, replica, since)
	require.Equal(t, bufferPoolComplete, status.Phase, "warm-up error: %s", status.Error)
	bufferPoolRequireRestarted(t, replica, since)

	warmPages := bufferPoolPages(t, replica, bufferPoolHotTable)
	require.GreaterOrEqual(t, warmPages*10, primaryPages*9,
		"the replica holds %d pages of the hot table, the primary held %d", warmPages,
		primaryPages)
	bufferPoolRequireReturned(t, ci, replica, topodatapb.TabletType_REPLICA, true)
	require.EqualValues(t, bufferPoolDefaultDumpPct, bufferPoolDumpPct(t, primary),
		"innodb_buffer_pool_dump_pct of the primary")
}

// bufferPoolCheckRefusals checks that neither job runs on the primary, nor on the replica [1]
// once it is the primary's only semi-sync acker, and that the refused calls start no job. It
// starts [2]'s replication again and leaves [3]'s stopped.
func bufferPoolCheckRefusals(t *testing.T, ci *cluster.LocalProcessCluster) {
	tablets := ci.Keyspaces[0].Shards[0].Vttablets
	primary, acker := tablets[0], tablets[1]
	for _, command := range bufferPoolJobCommands {
		out, err := ci.VtctldClientProcess.ExecuteCommandWithOutput(command, primary.Alias)
		bufferPoolRequireRefused(t, out, err, "tablet type PRIMARY")
	}

	for _, tablet := range tablets[2:] {
		require.NoError(t, ci.VtctldClientProcess.ExecuteCommand("StopReplication", tablet.Alias))
		t.Cleanup(func() {
			err := ci.VtctldClientProcess.ExecuteCommand("StartReplication", tablet.Alias)
			assert.NoError(t, err, "starting the replication of %s", tablet.Alias)
		})
	}
	bufferPoolWaitForAckers(t, ci, primary, 1)
	before, err := bufferPoolReadStatus(ci, acker)
	require.NoError(t, err)
	for _, command := range bufferPoolJobCommands {
		out, err := ci.VtctldClientProcess.ExecuteCommandWithOutput(command, acker.Alias)
		bufferPoolRequireRefused(t, out, err, bufferPoolAckerRefusal)
	}
	after, err := bufferPoolReadStatus(ci, acker)
	require.NoError(t, err)
	// The status still shows the warm-up's job.
	require.Equal(t, bufferPoolComplete, after.Phase)
	require.Equal(t, protoutil.TimeFromProto(before.StartedAt),
		protoutil.TimeFromProto(after.StartedAt), "a refused call started a job")

	require.NoError(t, ci.VtctldClientProcess.ExecuteCommand("StartReplication", tablets[2].Alias))
	bufferPoolWaitForAckers(t, ci, primary, 2)
}

// bufferPoolCheckConcurrentRestarts starts the self-restart at once on [1] and [2], the
// primary's only semi-sync ackers while [3] doesn't replicate. The primary waits for one ack,
// so only one of them may drain: the other must be refused, and the primary must keep
// committing. It starts [3]'s replication again.
func bufferPoolCheckConcurrentRestarts(t *testing.T, ci *cluster.LocalProcessCluster) {
	tablets := ci.Keyspaces[0].Shards[0].Vttablets
	primary, targets := tablets[0], tablets[1:3]
	since := time.Now()
	calls := bufferPoolRestartAtOnce(t, ci, targets)
	statuses := bufferPoolWaitWhileWriting(t, ci, primary, targets, calls, since)

	complete := 0
	for i, tablet := range targets {
		switch {
		case calls[i].err != nil:
			bufferPoolRequireRefused(t, calls[i].out, calls[i].err, bufferPoolAckerRefusal)
			bufferPoolRequireNotRestarted(t, tablet, since)
		case statuses[i].Phase == bufferPoolComplete:
			complete++
			bufferPoolRequireRestarted(t, tablet, since)
			bufferPoolRequireReturned(t, ci, tablet, topodatapb.TabletType_REPLICA, true)
		default:
			require.Equal(t, bufferPoolFailed, statuses[i].Phase, "job on %s", tablet.Alias)
			require.Contains(t, statuses[i].Error, bufferPoolAckerRefusal,
				"error of the job on %s", tablet.Alias)
			bufferPoolRequireNotRestarted(t, tablet, since)
		}
		got, err := ci.VtctldClientProcess.GetTablet(tablet.Alias)
		require.NoError(t, err)
		require.Equal(t, topodatapb.TabletType_REPLICA, got.Type, "type of %s", tablet.Alias)
	}
	require.Equal(t, 1, complete, "jobs that completed")

	require.NoError(t, ci.VtctldClientProcess.ExecuteCommand("StartReplication", tablets[3].Alias))
	bufferPoolWaitForAckers(t, ci, primary, 3)
}

// bufferPoolCheckSelfRestart restarts the RDONLY tablet [3] on which the hot table is hot, and
// checks that the restart reloads it. It changes [3] back to REPLICA.
func bufferPoolCheckSelfRestart(t *testing.T, ci *cluster.LocalProcessCluster) {
	tablet := ci.Keyspaces[0].Shards[0].Vttablets[3]
	err := ci.VtctldClientProcess.ChangeTabletType(tablet, topodatapb.TabletType_RDONLY)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := ci.VtctldClientProcess.ChangeTabletType(tablet, topodatapb.TabletType_REPLICA)
		assert.NoError(t, err, "changing %s back to REPLICA", tablet.Alias)
	})
	bufferPoolScan(t, tablet, bufferPoolBigTable, 1)
	bufferPoolScan(t, tablet, bufferPoolHotTable, 3)
	hotPages := bufferPoolPages(t, tablet, bufferPoolHotTable)
	require.GreaterOrEqual(t, hotPages, int64(bufferPoolHotPagesMin),
		"pages of the hot table before the restart")

	since := time.Now()
	out, err := ci.VtctldClientProcess.ExecuteCommandWithOutput(
		"RestartWithBufferPoolPrewarm", "--load-timeout", "5m", tablet.Alias)
	require.NoError(t, err, out)
	status := bufferPoolWaitForJob(t, ci, tablet, since)
	require.Equal(t, bufferPoolComplete, status.Phase, "self-restart error: %s", status.Error)
	bufferPoolRequireRestarted(t, tablet, since)

	reloadedPages := bufferPoolPages(t, tablet, bufferPoolHotTable)
	require.GreaterOrEqual(t, reloadedPages*10, hotPages*9,
		"the tablet holds %d pages of the hot table, and held %d before the restart",
		reloadedPages, hotPages)
	// Under semi_sync, an RDONLY tablet doesn't ack.
	bufferPoolRequireReturned(t, ci, tablet, topodatapb.TabletType_RDONLY, false)
	require.EqualValues(t, bufferPoolDefaultDumpPct, bufferPoolDumpPct(t, tablet),
		"innodb_buffer_pool_dump_pct after the restart")
	err = ci.VtctldClientProcess.ChangeTabletType(tablet, topodatapb.TabletType_REPLICA)
	require.NoError(t, err)
}

// bufferPoolFillQueries returns the inserts that fill table with inserts times
// bufferPoolRowsPerInsert rows of about 1KB.
func bufferPoolFillQueries(table string, inserts int) []string {
	queries := make([]string, 0, inserts)
	for i := range inserts {
		first := i * bufferPoolRowsPerInsert
		queries = append(queries,
			fmt.Sprintf(bufferPoolFillQuery, table, bufferPoolRowsPerInsert, first))
	}
	return queries
}

// bufferPoolWaitForCatchUp waits until each of replicas has applied every transaction that the
// primary has.
func bufferPoolWaitForCatchUp(
	t *testing.T, primary *cluster.Vttablet, replicas []*cluster.Vttablet,
) {
	qr := utils.RunSQL(t.Context(), t, "select @@global.gtid_executed", primary)
	require.Len(t, qr.Rows, 1)
	gtids := strings.ReplaceAll(qr.Rows[0][0].ToString(), "\n", "")
	query := fmt.Sprintf("select gtid_subset('%s', @@global.gtid_executed)", gtids)
	for _, replica := range replicas {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			ctx, cancel := context.WithTimeout(t.Context(), bufferPoolQueryWait)
			defer cancel()
			subset, err := bufferPoolQuery(ctx, replica, query)
			require.NoError(c, err)
			require.Len(c, subset.Rows, 1)
			assert.Equal(c, "1", subset.Rows[0][0].ToString())
		}, bufferPoolCatchUpWait, bufferPoolPoll, "%s did not catch up", replica.Alias)
	}
}

// bufferPoolScan reads every row of table on tablet, times times.
func bufferPoolScan(t *testing.T, tablet *cluster.Vttablet, table string, times int) {
	for range times {
		utils.RunSQL(t.Context(), t, fmt.Sprintf(bufferPoolScanQuery, table), tablet)
	}
}

// bufferPoolPages returns how many pages of table tablet's buffer pool holds.
func bufferPoolPages(t *testing.T, tablet *cluster.Vttablet, table string) int64 {
	name := "vt_" + utils.KeyspaceName + "/" + table
	qr := utils.RunSQL(t.Context(), t, fmt.Sprintf(bufferPoolPagesQuery, name), tablet)
	require.Len(t, qr.Rows, 1)
	pages, err := qr.Rows[0][0].ToInt64()
	require.NoError(t, err)
	return pages
}

// bufferPoolDumpPct returns tablet's innodb_buffer_pool_dump_pct.
func bufferPoolDumpPct(t *testing.T, tablet *cluster.Vttablet) int64 {
	qr := utils.RunSQL(t.Context(), t, "select @@global.innodb_buffer_pool_dump_pct", tablet)
	require.Len(t, qr.Rows, 1)
	pct, err := qr.Rows[0][0].ToInt64()
	require.NoError(t, err)
	return pct
}

// bufferPoolUptime returns how long tablet's mysqld has run, in whole seconds rounded down.
func bufferPoolUptime(t *testing.T, tablet *cluster.Vttablet) int64 {
	qr := utils.RunSQL(t.Context(), t, bufferPoolUptimeQuery, tablet)
	require.Len(t, qr.Rows, 1)
	require.Len(t, qr.Rows[0], 2)
	uptime, err := strconv.ParseInt(qr.Rows[0][1].ToString(), 10, 64)
	require.NoError(t, err)
	return uptime
}

// bufferPoolRequireRestarted requires that tablet's mysqld started after since. The uptime is
// read first, so that it is shorter than the time since then.
func bufferPoolRequireRestarted(t *testing.T, tablet *cluster.Vttablet, since time.Time) {
	t.Helper()
	uptime := bufferPoolUptime(t, tablet)
	elapsed := time.Since(since)
	require.Less(t, float64(uptime), elapsed.Seconds(),
		"mysqld of %s has run %ds, but the call was %v ago", tablet.Alias, uptime, elapsed)
}

// bufferPoolRequireNotRestarted requires that tablet's mysqld started before since. The time
// since then is read first, so that a mysqld that started a second or more before since has
// run at least as long, even rounded down.
func bufferPoolRequireNotRestarted(t *testing.T, tablet *cluster.Vttablet, since time.Time) {
	t.Helper()
	elapsed := time.Since(since)
	uptime := bufferPoolUptime(t, tablet)
	require.GreaterOrEqual(t, float64(uptime), elapsed.Seconds(),
		"mysqld of %s has run %ds, and the call was %v ago", tablet.Alias, uptime, elapsed)
}

// bufferPoolQuery runs query on tablet's mysqld, and gives up when ctx ends. It returns errors
// rather than fail the test, for conditions that are retried.
func bufferPoolQuery(
	ctx context.Context, tablet *cluster.Vttablet, query string,
) (*sqltypes.Result, error) {
	conn, err := utils.GetMySQLConn(ctx, tablet)
	if err != nil {
		return nil, err
	}
	// Closing the connection ends a query that is still waiting for the server.
	defer conn.Close()
	type outcome struct {
		qr  *sqltypes.Result
		err error
	}
	// One slot, so the goroutine never blocks on its send: it ends when the query returns, at
	// the latest when the deferred Close ends the query's read.
	done := make(chan outcome, 1)
	go func() {
		qr, err := conn.ExecuteFetch(query, 1000, false)
		done <- outcome{qr: qr, err: err}
	}()
	select {
	case o := <-done:
		return o.qr, o.err
	case <-ctx.Done():
		return nil, fmt.Errorf("%q on %s: %w", query, tablet.Alias, ctx.Err())
	}
}

// bufferPoolInsert inserts the row id on the primary, and fails if the commit takes longer than
// bufferPoolWriteWait. Vitess's MySQL configuration waits for semi-sync acks without a timeout,
// so a primary left without an acker blocks the commit for good.
func bufferPoolInsert(ctx context.Context, primary *cluster.Vttablet, id int) error {
	ctx, cancel := context.WithTimeout(ctx, bufferPoolWriteWait)
	defer cancel()
	_, err := bufferPoolQuery(ctx, primary, fmt.Sprintf(bufferPoolInsertQuery, id))
	return err
}

// bufferPoolReadJSON runs a vtctldclient command that prints a message as JSON, and reads the
// message into message.
func bufferPoolReadJSON(
	ci *cluster.LocalProcessCluster, message proto.Message, args ...string,
) error {
	out, err := ci.VtctldClientProcess.ExecuteCommandWithOutput(args...)
	if err != nil {
		return fmt.Errorf("%v: %w: %s", args, err, out)
	}
	return json2.UnmarshalPB([]byte(out), message)
}

// bufferPoolReadStatus returns the status of tablet's last buffer pool job.
func bufferPoolReadStatus(
	ci *cluster.LocalProcessCluster, tablet *cluster.Vttablet,
) (*bufferPoolStatus, error) {
	status := &bufferPoolStatus{}
	err := bufferPoolReadJSON(ci, status, "GetBufferPoolPageLoadStatus", tablet.Alias)
	if err != nil {
		return nil, err
	}
	return status, nil
}

// bufferPoolJobEnded reports whether status is of a job that started at or after since, and
// that has ended.
func bufferPoolJobEnded(status *bufferPoolStatus, since time.Time) bool {
	if protoutil.TimeFromProto(status.StartedAt).Before(since) {
		return false
	}
	switch status.Phase {
	case bufferPoolComplete, bufferPoolFailed:
		return true
	}
	return false
}

// bufferPoolWaitForJob waits until tablet's job that started at or after since ends, and
// returns its last status. A status that can't be read is retried: the job restarts mysqld.
func bufferPoolWaitForJob(
	t *testing.T, ci *cluster.LocalProcessCluster, tablet *cluster.Vttablet, since time.Time,
) *bufferPoolStatus {
	var ended *bufferPoolStatus
	// The condition runs once at a time, and Eventually receives its result before it
	// returns, so ended is safe to read then.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		status, err := bufferPoolReadStatus(ci, tablet)
		require.NoError(c, err)
		require.True(c, bufferPoolJobEnded(status, since), "status: %v", status)
		ended = status
	}, bufferPoolLoadWait, bufferPoolPoll, "the buffer pool job on %s did not end", tablet.Alias)
	return ended
}

// bufferPoolRestartAtOnce calls RestartWithBufferPoolPrewarm on every tablet of targets at
// once, and returns the calls' outcomes in the order of targets.
func bufferPoolRestartAtOnce(
	t *testing.T, ci *cluster.LocalProcessCluster, targets []*cluster.Vttablet,
) []bufferPoolCall {
	// One slot per call, so no goroutine blocks on its send. Each goroutine ends when its
	// vtctldclient exits: the call only starts the job.
	results := make(chan bufferPoolCall, len(targets))
	for i, tablet := range targets {
		go func() {
			out, err := ci.VtctldClientProcess.ExecuteCommandWithOutput(
				"RestartWithBufferPoolPrewarm", tablet.Alias)
			results <- bufferPoolCall{index: i, out: out, err: err}
		}()
	}
	require.Eventually(t, func() bool { return len(results) == len(targets) },
		bufferPoolCallWait, 100*time.Millisecond, "the RestartWithBufferPoolPrewarm calls hang")
	calls := make([]bufferPoolCall, len(targets))
	for range targets {
		call := <-results
		calls[call.index] = call
	}
	return calls
}

// bufferPoolWaitWhileWriting inserts a row on the primary every second until each job that
// calls started on targets has ended, and requires each commit to take at most
// bufferPoolWriteWait. It returns the jobs' last statuses, nil for a refused call.
func bufferPoolWaitWhileWriting(
	t *testing.T, ci *cluster.LocalProcessCluster, primary *cluster.Vttablet,
	targets []*cluster.Vttablet, calls []bufferPoolCall, since time.Time,
) []*bufferPoolStatus {
	statuses := make([]*bufferPoolStatus, len(targets))
	var writeErr error
	id := bufferPoolFirstWriteID
	// The condition runs once at a time, and Eventually receives each result before it runs
	// the next or returns, so the condition's variables are safe to share.
	require.Eventually(t, func() bool {
		writeErr = bufferPoolInsert(t.Context(), primary, id)
		if writeErr != nil {
			return true
		}
		id++
		ended := true
		for i, tablet := range targets {
			if calls[i].err != nil {
				continue
			}
			status, err := bufferPoolReadStatus(ci, tablet)
			if err != nil || !bufferPoolJobEnded(status, since) {
				ended = false
				continue
			}
			statuses[i] = status
		}
		return ended
	}, bufferPoolLoadWait, bufferPoolPoll, "the buffer pool jobs did not end")
	require.NoError(t, writeErr, "a commit on the primary failed or stalled while the jobs ran")
	return statuses
}

// bufferPoolWaitForAckers waits until want semi-sync replicas are connected to the primary.
func bufferPoolWaitForAckers(
	t *testing.T, ci *cluster.LocalProcessCluster, primary *cluster.Vttablet, want uint32,
) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		status := &replicationdatapb.FullStatus{}
		require.NoError(c, bufferPoolReadJSON(ci, status, "GetFullStatus", primary.Alias))
		assert.Equal(c, want, status.SemiSyncPrimaryClients)
	}, bufferPoolReturnWait, bufferPoolPoll, "semi-sync replicas of the primary != %d", want)
}

// bufferPoolRequireRefused requires that a vtctldclient call failed with FAILED_PRECONDITION,
// with an error that contains want.
func bufferPoolRequireRefused(t *testing.T, out string, err error, want string) {
	t.Helper()
	require.Error(t, err, "the call was not refused: %s", out)
	require.Contains(t, out, "code = FailedPrecondition")
	require.Contains(t, out, want)
}

// bufferPoolRequireReturned requires that tablet's type is tabletType again, that both its
// replication threads run, that it acks semi-sync writes when acks is set and not otherwise,
// and that it serves queries.
func bufferPoolRequireReturned(
	t *testing.T, ci *cluster.LocalProcessCluster, tablet *cluster.Vttablet,
	tabletType topodatapb.TabletType, acks bool,
) {
	t.Helper()
	got, err := ci.VtctldClientProcess.GetTablet(tablet.Alias)
	require.NoError(t, err)
	require.Equal(t, tabletType, got.Type, "type of %s", tablet.Alias)

	running := int32(replication.ReplicationStateRunning)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		status := &replicationdatapb.FullStatus{}
		require.NoError(c, bufferPoolReadJSON(ci, status, "GetFullStatus", tablet.Alias))
		assert.Equal(c, running, status.GetReplicationStatus().GetIoState(), "receiver")
		assert.Equal(c, running, status.GetReplicationStatus().GetSqlState(), "applier")
		assert.Equal(c, acks, status.SemiSyncReplicaEnabled, "semi-sync is on")
		// The receiver acks only if semi-sync was on when it last started.
		assert.Equal(c, acks, status.SemiSyncReplicaStatus, "the receiver acks")
	}, bufferPoolReturnWait, bufferPoolPoll, "%s does not replicate as before", tablet.Alias)

	// The query service refuses queries for tabletType until the tablet serves as it again.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), bufferPoolQueryWait)
		defer cancel()
		_, err := ci.ExecOnTablet(ctx, tablet, "select 1", nil, nil)
		assert.NoError(c, err)
	}, bufferPoolReturnWait, bufferPoolPoll, "%s does not serve queries", tablet.Alias)
}
