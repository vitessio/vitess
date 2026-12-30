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

package vreplication

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

const (
	catchupSourceKs = "catchup_src"
	catchupTargetKs = "catchup_dst"
	// catchupSchema has a table that the streams below include, and one
	// that they leave out, so that the source reads transactions it filters
	// out as well.
	catchupSchema = "create table bench(id bigint not null auto_increment, val varchar(64), primary key(id));" +
		"create table noise(id bigint not null auto_increment, val varchar(64), primary key(id));"
	catchupVSchema = `{"tables":{"bench":{},"noise":{}}}`
	// catchupBacklog writes n transactions of k rows each inside MySQL, so a
	// backlog is quick to make. Every m-th transaction goes to bench, the
	// rest to noise.
	catchupBacklog = `create procedure catchup_backlog(n int, k int, m int)
begin
  declare i int default 0;
  declare j int;
  while i < n do
    start transaction;
    set j = 0;
    while j < k do
      if i % m = 0 then
        insert into bench(val) values (concat('v', i, '-', j));
      else
        insert into noise(val) values (concat('v', i, '-', j));
      end if;
      set j = j + 1;
    end while;
    commit;
    set i = i + 1;
  end while;
end`
)

// groupedCommits returns the source tablet's VStreamerGroupedCommits: the
// transactions it held back to send with the next ones.
func groupedCommits(t *testing.T, tablet *cluster.VttabletProcess) int64 {
	t.Helper()
	val, err := getDebugVar(t, tablet.Port, []string{"VStreamerGroupedCommits"})
	require.NoError(t, err)
	n, err := strconv.ParseInt(val, 10, 64)
	require.NoError(t, err)
	return n
}

// TestVStreamCatchupBatchingMoveTables runs a MoveTables workflow with
// catch-up batching turned on by its config override, the tablets' flag being
// off: the workflow is stopped, a backlog is written on the source, and the
// workflow is started again. The source must group the backlog's transactions,
// and the target must end up with the same rows.
func TestVStreamCatchupBatchingMoveTables(t *testing.T) {
	const workflow, shard = "catchup", "0"
	vc = NewVitessCluster(t, nil)
	defer vc.TearDown()
	cell := vc.Cells[vc.CellNames[0]]
	_, err := vc.AddKeyspace(t, []*Cell{cell}, catchupSourceKs, shard, catchupVSchema, catchupSchema, 0, 0, 100, nil)
	require.NoError(t, err)
	_, err = vc.AddKeyspace(t, []*Cell{cell}, catchupTargetKs, shard, "", "", 0, 0, 200, nil)
	require.NoError(t, err)
	verifyClusterHealth(t, vc)
	source := vc.getPrimaryTablet(t, catchupSourceKs, shard)
	target := vc.getPrimaryTablet(t, catchupTargetKs, shard)
	_, err = source.QueryTablet(catchupBacklog, catchupSourceKs, true)
	require.NoError(t, err)
	_, err = source.QueryTablet("call catchup_backlog(100, 1, 1)", catchupSourceKs, true)
	require.NoError(t, err)

	moveTablesAction(t, "Create", cell.Name, workflow, catchupSourceKs, catchupTargetKs, "bench",
		"--config-overrides", "vstream-catchup-batching=true")
	ksWorkflow := catchupTargetKs + "." + workflow
	require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))
	waitForRowCountInTablet(t, target, catchupTargetKs, "bench", 100)

	workflowAction := func(action string) {
		_, err := vc.VtctldClient.ExecuteCommandWithOutput("Workflow", "--keyspace", catchupTargetKs, action, "--workflow", workflow)
		require.NoError(t, err)
	}
	workflowAction("stop")
	require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Stopped.String()))
	// 5000 transactions of 2 rows, 1 in 10 of them in the workflow.
	_, err = source.QueryTablet("call catchup_backlog(5000, 2, 10)", catchupSourceKs, true)
	require.NoError(t, err)

	before := groupedCommits(t, source)
	workflowAction("start")
	require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))
	waitForRowCountInTablet(t, target, catchupTargetKs, "bench", 100+500*2)
	require.Greater(t, groupedCommits(t, source), before, "the source grouped no transactions")
	doVtctldclientVDiff(t, catchupTargetKs, workflow, cell.Name, nil)
}

// TestVStreamCatchupBatchingVTGate starts a VTGate VStream behind a backlog,
// with catch-up batching on in the tablets' flag (VTGate sends no config
// overrides). The source groups the backlog's transactions; VTGate must still
// send each transaction on its own, and every row once, in order.
func TestVStreamCatchupBatchingVTGate(t *testing.T) {
	const shard = "0"
	savedArgs := extraVTTabletArgs
	extraVTTabletArgs = append(extraVTTabletArgs, "--vstream-catchup-batching")
	defer func() { extraVTTabletArgs = savedArgs }()
	vc = NewVitessCluster(t, nil)
	defer vc.TearDown()
	cell := vc.Cells[vc.CellNames[0]]
	_, err := vc.AddKeyspace(t, []*Cell{cell}, catchupSourceKs, shard, catchupVSchema, catchupSchema, 0, 0, 100, nil)
	require.NoError(t, err)
	verifyClusterHealth(t, vc)
	source := vc.getPrimaryTablet(t, catchupSourceKs, shard)
	_, err = source.QueryTablet(catchupBacklog, catchupSourceKs, true)
	require.NoError(t, err)

	qr, err := source.QueryTablet("select @@global.gtid_executed", catchupSourceKs, false)
	require.NoError(t, err)
	start := "MySQL56/" + qr.Rows[0][0].ToString()
	// 3000 transactions of 2 rows, 1 in 3 of them in the stream.
	const txns, rowsPerTxn, every = 3000, 2, 3
	_, err = source.QueryTablet(fmt.Sprintf("call catchup_backlog(%d, %d, %d)", txns, rowsPerTxn, every), catchupSourceKs, true)
	require.NoError(t, err)
	wantRows := txns / every * rowsPerTxn
	// The backlog ends with transactions that the stream filters out: read
	// through the last of them too.
	qr, err = source.QueryTablet("select @@global.gtid_executed", catchupSourceKs, false)
	require.NoError(t, err)
	end, err := replication.DecodePosition("MySQL56/" + qr.Rows[0][0].ToString())
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	conn, err := vtgateconn.Dial(ctx, fmt.Sprintf("%s:%d", vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateGrpcPort))
	require.NoError(t, err)
	defer conn.Close()
	vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{{Keyspace: catchupSourceKs, Shard: shard, Gtid: start}}}
	filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "bench", Filter: "select * from bench"}}}
	before := groupedCommits(t, source)
	reader, err := conn.VStream(ctx, topodatapb.TabletType_PRIMARY, vgtid, filter, nil)
	require.NoError(t, err)

	var lastID int64
	rows, reachedEnd := 0, false
	for rows < wantRows || !reachedEnd {
		evs, err := reader.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err, "after %d of %d rows", rows, wantRows)
		commits := 0
		for _, ev := range evs {
			switch ev.Type {
			case binlogdatapb.VEventType_VGTID:
				pos, err := replication.DecodePosition(ev.Vgtid.ShardGtids[0].Gtid)
				require.NoError(t, err)
				reachedEnd = pos.AtLeast(end)
			case binlogdatapb.VEventType_COMMIT:
				commits++
			case binlogdatapb.VEventType_ROW:
				for _, rc := range ev.RowEvent.RowChanges {
					id, err := strconv.ParseInt(string(rc.After.Values[:rc.After.Lengths[0]]), 10, 64)
					require.NoError(t, err)
					require.Equal(t, lastID+1, id, "rows out of order or repeated")
					lastID = id
					rows++
				}
			}
		}
		require.LessOrEqual(t, commits, 1, "VTGate sent several transactions in one response")
	}
	require.Equal(t, wantRows, rows)
	require.True(t, reachedEnd, "the stream ended before the backlog's last transaction")
	require.Greater(t, groupedCommits(t, source), before, "the source grouped no transactions")
}
