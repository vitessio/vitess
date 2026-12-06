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

package dst

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigratesim"
	"vitess.io/vitess/go/vt/vterrors"
)

// TestRealVTGateFullSQLCutoverAndBuffering wires two complete in-process
// production vtgate stacks (Executor + VSchemaManager + TabletGateway +
// peerGateway + srvtopo.ResilientServer + buffer.Buffer + KeyspaceEventWatcher)
// onto a mismatched-shard ClusterMigrate topology (unsharded 0 -> sharded
// -80/80-) with chunked _vt.copy_state copy phase, and verifies:
//   - real SQL INSERT/UPDATE/DELETE/SELECT from both vtgates across forward and
//     reverse cutovers,
//   - real multi-statement BEGIN; INSERT; SELECT; COMMIT transactions,
//   - real SafeSession cross-cluster split-transaction abort (Code_ABORTED)
//     when a transaction spans cutover, and
//   - real zero-error vtgate query buffering when a live SQL INSERT hits
//     "enforce denied tables" mid-switch and drains onto the new cluster!
func TestRealVTGateFullSQLCutoverAndBuffering(t *testing.T) {
	ctx := t.Context()
	cfg := clustermigratesim.SimConfig{
		SourceShards:        []string{"0"},
		TargetShards:        []string{"-80", "80-"},
		SourceKeyspace:      "commerce",
		TargetKeyspace:      "commerce_fed",
		Tables:              []string{"orders", "line_items"},
		InitialRowsPerShard: 4,
		ChunkedCopySize:     2,
		EnableRealVTGate:    true,
	}
	env, err := clustermigratesim.NewSimEnv(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(env.Close)

	allTypes := []topodatapb.TabletType{
		topodatapb.TabletType_PRIMARY,
		topodatapb.TabletType_REPLICA,
		topodatapb.TabletType_RDONLY,
	}

	// 1. Pre-migration real SQL writes and reads through RealVTGateA.
	id1, err := env.RealSQLWrite(ctx, env.RealVTGateA, "orders", clustermigratesim.RowOpInsert)
	require.NoError(t, err)
	val, found, err := env.RealSQLRead(ctx, env.RealVTGateA, "primary", "orders", id1)
	require.NoError(t, err)
	require.True(t, found)
	require.NotEmpty(t, val)

	// 2. Create ClusterMigrate (sets up peer clusters + external routes so
	//    RealVTGateB's VSchemaManager hot-loads cluster_a and routes to source!).
	require.NoError(t, env.Create(ctx))
	var lastPeerErr error
	okPeer := assert.Eventually(t, func() bool {
		_, rErr := env.RealSQLWrite(ctx, env.RealVTGateB, "orders", clustermigratesim.RowOpInsert)
		lastPeerErr = rErr
		return rErr == nil
	}, 2*time.Second, 50*time.Millisecond)
	require.True(t, okPeer, "RealVTGateB failed peer SQL write: %v", lastPeerErr)

	// 3. Real multi-statement transaction on RealVTGateB (peer-routed to Cluster A)
	//    while chunked copy phase is running.
	txSess := env.RealVTGateB.NewSession("")
	_, err = env.RealVTGateB.ExecSQL(ctx, txSess, "BEGIN")
	require.NoError(t, err)
	_, err = env.RealVTGateB.ExecSQL(ctx, txSess, "INSERT INTO orders (id, payload) VALUES (9001, 'tx-a-1')")
	require.NoError(t, err)
	// Read-your-own-writes inside the uncommitted transaction.
	ryow, err := env.RealVTGateB.ExecSQL(ctx, txSess, "SELECT id, payload FROM orders WHERE id = 9001")
	require.NoError(t, err)
	require.Len(t, ryow.Rows, 1)
	assert.Equal(t, "tx-a-1", ryow.Rows[0][1].ToString())
	_, err = env.RealVTGateB.ExecSQL(ctx, txSess, "INSERT INTO orders (id, payload) VALUES (9002, 'tx-a-2')")
	require.NoError(t, err)
	_, err = env.RealVTGateB.ExecSQL(ctx, txSess, "COMMIT")
	require.NoError(t, err)

	// Catch up chunked copy + binlog completely.
	_, err = env.StepAllVReplication(0)
	require.NoError(t, err)
	require.NoError(t, env.CheckInvariants(ctx))

	// 4. Real cross-cluster split-transaction safety test:
	//    Open a transaction on RealVTGateA (Cluster A, unsharded 0), write row 9100,
	//    keep tx open while SwitchTraffic switches writes to Cluster B (-80/80-),
	//    then attempt a 2nd statement in the SAME SafeSession!
	//    SafeSession MUST reject the cross-cluster split with Code_ABORTED!
	splitSess := env.RealVTGateA.NewSession("")
	_, err = env.RealVTGateA.ExecSQL(ctx, splitSess, "BEGIN")
	require.NoError(t, err)
	_, err = env.RealVTGateA.ExecSQL(ctx, splitSess, "INSERT INTO orders (id, payload) VALUES (9100, 'split-tx-1')")
	require.NoError(t, err)

	// 5. Real zero-error vtgate query buffering across live SwitchTraffic:
	//    Deny source table briefly to trigger real "enforce denied tables" on
	//    a concurrent SQL INSERT through RealVTGateA, verify it blocks inside
	//    real buffer.Buffer, then lift temporary denial, run real SwitchTraffic,
	//    and prove the buffered SQL INSERT drains onto Cluster B with ZERO error!
	env.Source.Tablets["0"].SetManualDeniedForTest("orders", true)
	bufferedDone := make(chan error, 1)
	go func() {
		bufCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, bErr := env.RealVTGateA.ExecSQL(bufCtx, env.RealVTGateA.NewSession(""),
			"INSERT INTO orders (id, payload) VALUES (9200, 'buffered-zero-error')")
		bufferedDone <- bErr
	}()

	// Wait briefly to ensure the writer hit "enforce denied tables" and entered buffer.Buffer.
	select {
	case bErr := <-bufferedDone:
		t.Fatalf("expected SQL writer to buffer on DeniedTables, returned early: %v", bErr)
	case <-time.After(80 * time.Millisecond):
	}

	// Lift our test trigger, catch up, and run real SwitchTraffic!
	// SwitchTraffic flips routing to Cluster B, VSchemaManager fires
	// NotifyKeyspaceRouteSwitched -> buffer.Buffer drains the queued SQL INSERT
	// directly onto Cluster B's sharded primary!
	env.Source.Tablets["0"].SetManualDeniedForTest("orders", false)
	_, err = env.StepAllVReplication(0)
	require.NoError(t, err)
	require.NoError(t, env.SwitchTraffic(ctx, allTypes, false))

	select {
	case bErr := <-bufferedDone:
		require.NoError(t, bErr, "buffered SQL INSERT must succeed with ZERO error after SwitchTraffic drains buffer")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for real vtgate buffer.Buffer to drain after SwitchTraffic")
	}

	// Verify the buffered row landed on Cluster B's exact hash shard!
	wantShard := clustermigratesim.SimShardForRowID(env.Target.Shards, 9200)
	gotVal, gotOK, rErr := env.Target.Tablets[wantShard].ReadRow("orders", 9200, true)
	require.NoError(t, rErr)
	require.True(t, gotOK, "buffered SQL write 9200 missing on target shard %s", wantShard)
	assert.Equal(t, "buffered-zero-error", gotVal)

	// Now wait for RealVTGateA's VSchemaManager to point commerce -> cluster_b.commerce_fed
	// and execute statement #2 in splitSess: MUST abort cross-cluster tx with Code_ABORTED!
	require.Eventually(t, func() bool {
		vs := env.RealVTGateA.Executor.VSchema()
		if vs == nil {
			return false
		}
		r, ok := vs.ExternalKeyspaceRoutes["commerce"]
		return ok && r.ExternalCluster == clustermigratesim.DefaultTargetClusterName
	}, 5*time.Second, 20*time.Millisecond)

	_, splitErr := env.RealVTGateA.ExecSQL(ctx, splitSess, "INSERT INTO orders (id, payload) VALUES (9101, 'split-tx-2')")
	require.Error(t, splitErr, "multi-statement tx spanning Cluster A -> Cluster B MUST fail")
	assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(splitErr), "expected Code_ABORTED on cross-cluster split tx, got: %v", splitErr)
	_, _ = env.RealVTGateA.ExecSQL(ctx, splitSess, "ROLLBACK")
	// Verify uncommitted row 9100 was never committed on either cluster!
	_, okA, _ := env.Source.Tablets["0"].ReadRow("orders", 9100, false)
	assert.False(t, okA, "aborted split tx row 9100 must not exist on source")
	_, okB, _ := env.Target.Tablets[clustermigratesim.SimShardForRowID(env.Target.Shards, 9100)].ReadRow("orders", 9100, false)
	assert.False(t, okB, "aborted split tx row 9100 must not exist on target")

	// 6. Execute real SQL INSERT, UPDATE, DELETE, and SELECT on BOTH vtgates
	//    while target (sharded -80/80-) owns writes!
	for i := range 6 {
		gate := env.RealVTGateA
		if i%2 == 1 {
			gate = env.RealVTGateB
		}
		id, wErr := env.RealSQLWrite(ctx, gate, "orders", clustermigratesim.RowOpInsert)
		require.NoError(t, wErr)
		v, ok, sErr := env.RealSQLRead(ctx, gate, "primary", "orders", id)
		require.NoError(t, sErr)
		require.True(t, ok)
		assert.Equal(t, fmt.Sprintf("sql-w-%d", id), v)
	}
	_, err = env.RealSQLWrite(ctx, env.RealVTGateA, "orders", clustermigratesim.RowOpUpdate)
	require.NoError(t, err)
	_, err = env.RealSQLWrite(ctx, env.RealVTGateB, "orders", clustermigratesim.RowOpDelete)
	require.NoError(t, err)

	_, err = env.StepAllVReplication(0)
	require.NoError(t, err)
	require.NoError(t, env.CheckInvariants(ctx))

	// 7. ReverseTraffic back to unsharded Cluster A and verify real SQL works again!
	require.NoError(t, env.ReverseTraffic(ctx, allTypes, false))
	require.Eventually(t, func() bool {
		vs := env.RealVTGateA.Executor.VSchema()
		if vs == nil {
			return false
		}
		_, isExt := vs.ExternalKeyspaceRoutes["commerce"]
		return !isExt
	}, 5*time.Second, 20*time.Millisecond)
	_, err = env.RealSQLWrite(ctx, env.RealVTGateA, "orders", clustermigratesim.RowOpInsert)
	require.NoError(t, err)
	_, err = env.RealSQLWrite(ctx, env.RealVTGateB, "orders", clustermigratesim.RowOpInsert)
	require.NoError(t, err)

	// 8. Switch forward again and Complete; verify RealVTGateB serves clean local SQL!
	_, err = env.StepAllVReplication(0)
	require.NoError(t, err)
	require.NoError(t, env.SwitchTraffic(ctx, allTypes, false))
	require.NoError(t, env.Complete(ctx, true, false))
	require.Eventually(t, func() bool {
		vs := env.RealVTGateB.Executor.VSchema()
		if vs == nil {
			return false
		}
		_, isExt := vs.ExternalKeyspaceRoutes["commerce_fed"]
		return !isExt
	}, 5*time.Second, 20*time.Millisecond)

	_, err = env.RealSQLWrite(ctx, env.RealVTGateB, "orders", clustermigratesim.RowOpInsert)
	require.NoError(t, err)
	require.NoError(t, env.CheckInvariants(ctx))
}

// TestRealVTGateChaosCampaign runs a multi-seed DST chaos campaign with full
// in-process production vtgate stacks (Executor + VSchemaManager + TabletGateway
// + peerGateway + srvtopo.ResilientServer + buffer.Buffer) executing real SQL
// DML and multi-statement transactions across mismatched shards, chunked copy
// phases, flaky RPCs, reparents, and topo lock lease expirations.
func TestRealVTGateChaosCampaign(t *testing.T) {
	ctx := t.Context()
	res, err := RunCampaign(ctx, CampaignConfig{
		BaseSeed:            44000,
		Seeds:               16,
		TicksPerSeed:        80,
		Workers:             4,
		ReadFaultProb:       0.03,
		WriteFaultProb:      0.12,
		AfterCommitProb:     0.08,
		LeaseExpiryRate:     0.10,
		EnableRealVTGate:    true,
		RequireAllSometimes: false,
		StopOnFirstFailure:  true,
	})
	require.NoError(t, err)
	require.Empty(t, res.Catalog.Violations(), res.FormatFailure())
	byName := make(map[string]AssertionStats)
	for _, st := range res.Catalog.Snapshot() {
		byName[st.Name] = st
	}
	require.Positive(t, byName["real_vtgate_sql_write_succeeded"].Passed, "real vtgate SQL writes must succeed under chaos")
	require.Positive(t, byName["real_vtgate_multistmt_tx_committed"].Passed, "real vtgate multi-statement txs must commit under chaos")
	t.Logf("RealVTGate Chaos Campaign: %s", res.Catalog.FormatSummary())
}
