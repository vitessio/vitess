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

package tabletserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"

	"vitess.io/vitess/go/mysql/config"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/streamlog"
	"vitess.io/vitess/go/vt/callerid"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/sidecardb"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tx"

	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/test/utils"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/tableacl"
	"vitess.io/vitess/go/vt/tableacl/simpleacl"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/planbuilder"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/querythrottler/registry"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
	"vitess.io/vitess/go/vt/vttablet/tmclienttest"

	querypb "vitess.io/vitess/go/vt/proto/query"
	querythrottlerpb "vitess.io/vitess/go/vt/proto/querythrottler"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

func TestTabletServerHealthz(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	req, err := http.NewRequest("GET", "/healthz", nil)
	require.NoError(t, err)

	rr := httptest.NewRecorder()
	handler := http.HandlerFunc(tsv.healthzHandler)
	handler.ServeHTTP(rr, req)

	expectedCode := http.StatusOK
	assert.Equalf(t, expectedCode, rr.Code, "handler returned wrong status code: got %v want %v",
		rr.Code, expectedCode)

	expected := "ok\n"
	assert.Equalf(t, expected, rr.Body.String(), "handler returned unexpected body: got %v want %v",
		rr.Body.String(), expected)
}

func TestTabletServerHealthzNotConnected(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	tsv.sm.SetServingType(topodatapb.TabletType_PRIMARY, time.Time{}, StateNotConnected, "test disconnected")

	req, err := http.NewRequest("GET", "/healthz", nil)
	require.NoError(t, err)

	rr := httptest.NewRecorder()
	handler := http.HandlerFunc(tsv.healthzHandler)
	handler.ServeHTTP(rr, req)

	expectedCode := http.StatusInternalServerError
	assert.Equalf(t, expectedCode, rr.Code, "handler returned wrong status code: got %v want %v",
		rr.Code, expectedCode)

	expected := "500 internal server error: vttablet is not serving\n"
	assert.Equalf(t, expected, rr.Body.String(), "handler returned unexpected body: got %v want %v",
		rr.Body.String(), expected)
}

func TestBeginOnReplica(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern(".*", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_REPLICA}
	err := tsv.SetServingType(topodatapb.TabletType_REPLICA, time.Time{}, true, "")
	require.NoError(t, err)

	options := querypb.ExecuteOptions{
		TransactionIsolation: querypb.ExecuteOptions_CONSISTENT_SNAPSHOT_READ_ONLY,
	}
	state, err := tsv.Begin(ctx, nil, &target, &options)
	require.NoError(t, err, "failed to create read only tx on replica")
	assert.Equal(t, tsv.alias, state.TabletAlias, "Wrong tablet alias from Begin")
	_, err = tsv.Rollback(ctx, &target, state.TransactionID)
	require.NoError(t, err, "failed to rollback read only tx")

	// test that we can still create transactions even in read-only mode
	options = querypb.ExecuteOptions{}
	state, err = tsv.Begin(ctx, nil, &target, &options)
	require.NoError(t, err, "expected write tx to be allowed")
	_, err = tsv.Rollback(ctx, &target, state.TransactionID)
	require.NoError(t, err)
}

func TestTabletServerPrimaryToReplica(t *testing.T) {
	ctx := t.Context()
	// Reuse code from tx_executor_test.
	_, tsv, _, closer := newTestTxExecutor(t, ctx)
	defer closer()
	// This is required because the test is verifying that we rollback transactions on changing serving type,
	// but that only happens when we have a shutdown grace period, otherwise we wait for transactions to be resolved
	// indefinitely.
	tsv.te.shutdownGracePeriod = 1
	tsv.sm.shutdownGracePeriod = 1
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	state1, err := tsv.Begin(ctx, nil, &target, nil)
	require.NoError(t, err)

	_, err = tsv.Execute(ctx, nil, &target, "update test_table set `name` = 2 where pk = 1", nil, state1.TransactionID, 0, nil)
	require.NoError(t, err)
	err = tsv.Prepare(ctx, &target, state1.TransactionID, "aa")
	require.NoError(t, err)
	state2, err := tsv.Begin(ctx, nil, &target, nil)
	require.NoError(t, err)

	// This makes txid2 busy
	conn2, err := tsv.te.txPool.GetAndLock(ctx, state2.TransactionID, "for query")
	require.NoError(t, err)
	ch := make(chan bool)
	go func() {
		tsv.SetServingType(topodatapb.TabletType_REPLICA, time.Time{}, true, "")
		ch <- true
	}()

	// SetServingType must rollback the prepared transaction,
	// but it must wait for the unprepared (txid2) to become non-busy.
	select {
	case <-ch:
		require.Fail(t, "ch should not fire")
	case <-time.After(100 * time.Millisecond):
	}
	require.EqualValues(t, 1, tsv.te.txPool.scp.active.Size(), "tsv.te.txPool.scp.active.Size()")

	// Concluding conn2 will allow the transition to go through.
	tsv.te.txPool.RollbackAndRelease(ctx, conn2)
	<-ch
}

func TestTabletServerRedoLogIsKeptBetweenRestarts(t *testing.T) {
	ctx := t.Context()
	// Reuse code from tx_executor_test.
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	// This is required because the test is verifying that we rollback transactions on changing serving type,
	// but that only happens when we have a shutdown grace period, otherwise we wait for transactions to be resolved
	// indefinitely.
	tsv.te.shutdownGracePeriod = 1
	tsv.sm.shutdownGracePeriod = 1
	tsv.SetServingType(topodatapb.TabletType_PRIMARY, time.Time{}, false, "")

	turnOnTxEngine := func() {
		tsv.SetServingType(topodatapb.TabletType_PRIMARY, time.Time{}, true, "")
	}
	turnOffTxEngine := func() {
		// We can use a transition to PRIMARY non-serving or REPLICA serving to turn off the transaction engine.
		// With primary serving, the shutdown of prepared transactions is synchronous, but for the latter its asynchronous.
		tsv.SetServingType(topodatapb.TabletType_PRIMARY, time.Time{}, false, "")
	}

	tpc := tsv.te.twoPC

	db.AddQuery(tpc.readAllRedo, &sqltypes.Result{})
	turnOnTxEngine()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Empty(c, tsv.te.preparedPool.conns, "tsv.te.preparedPool.conns")
	}, 5*time.Second, 10*time.Millisecond, "prepared transactions should be empty initially")
	turnOffTxEngine()

	db.AddQuery(tpc.readAllRedo, &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
			{Type: sqltypes.Uint64},
			{Type: sqltypes.Uint64},
			{Type: sqltypes.VarBinary},
			{Type: sqltypes.Text},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarBinary("dtid0"),
			sqltypes.NewInt64(RedoStatePrepared),
			sqltypes.NewVarBinary(""),
			sqltypes.NewVarBinary("update test_table set `name` = 2 where pk = 1 limit 10001"),
			sqltypes.NULL,
		}},
	})
	turnOnTxEngine()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Len(c, tsv.te.preparedPool.conns, 1, "len(tsv.te.preparedPool.conns)")
	}, 5*time.Second, 10*time.Millisecond, "prepared transactions should be loaded from redo log")
	got := tsv.te.preparedPool.conns["dtid0"].TxProperties().Queries
	want := []tx.Query{{
		Sql:    "update test_table set `name` = 2 where pk = 1 limit 10001",
		Tables: []string{"test_table"},
	}}
	utils.MustMatch(t, want, got, "Prepared queries")
	turnOffTxEngine()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Empty(c, tsv.te.preparedPool.conns, "tsv.te.preparedPool.conns")
	}, 5*time.Second, 10*time.Millisecond, "prepared transactions should be cleared when transaction engine is turned off")

	tsv.te.txPool.scp.lastID.Store(1)
	// Ensure we continue past errors.
	db.AddQuery(tpc.readAllRedo, &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
			{Type: sqltypes.Uint64},
			{Type: sqltypes.Uint64},
			{Type: sqltypes.VarBinary},
			{Type: sqltypes.Text},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarBinary("bogus"),
			sqltypes.NewInt64(RedoStatePrepared),
			sqltypes.NewVarBinary(""),
			sqltypes.NewVarBinary("bogus"),
			sqltypes.NULL,
		}, {
			sqltypes.NewVarBinary("a:b:10"),
			sqltypes.NewInt64(RedoStatePrepared),
			sqltypes.NewVarBinary(""),
			sqltypes.NewVarBinary("update test_table set `name` = 2 where pk = 1 limit 10001"),
			sqltypes.NULL,
		}, {
			sqltypes.NewVarBinary("a:b:20"),
			sqltypes.NewInt64(RedoStateFailed),
			sqltypes.NewVarBinary(""),
			sqltypes.NewVarBinary("unused"),
			sqltypes.TestValue(sqltypes.Text, "deadlock detected, transaction rolled back"),
		}},
	})
	turnOnTxEngine()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Len(c, tsv.te.preparedPool.conns, 1, "len(tsv.te.preparedPool.conns)")
	}, 5*time.Second, 10*time.Millisecond, "only valid prepared transactions should be loaded from redo log")
	got = tsv.te.preparedPool.conns["a:b:10"].TxProperties().Queries
	want = []tx.Query{{
		Sql:    "update test_table set `name` = 2 where pk = 1 limit 10001",
		Tables: []string{"test_table"},
	}}
	utils.MustMatch(t, want, got, "Prepared queries")
	wantFailed := map[string]error{
		"bogus":  errPrepFailed, // The query is rejected by database so added to failed list.
		"a:b:20": errPrepFailed, // The DTID is already in failed state.
	}
	utils.MustMatch(t, tsv.te.preparedPool.reserved, wantFailed, fmt.Sprintf("Failed dtids: %v, want %v", tsv.te.preparedPool.reserved, wantFailed))
	// Verify last id got adjusted.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.EqualValues(c, 20, tsv.te.txPool.scp.lastID.Load(), "tsv.te.txPool.lastID.Get()")
	}, 5*time.Second, 10*time.Millisecond, "lastID should be adjusted to the max id in redo log")
	turnOffTxEngine()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Empty(c, tsv.te.preparedPool.conns, "tsv.te.preparedPool.conns")
	}, 5*time.Second, 10*time.Millisecond, "prepared transactions should be cleared when transaction engine is turned off")
}

func TestTabletServerCreateTransaction(t *testing.T) {
	ctx := t.Context()
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	db.AddQueryPattern(fmt.Sprintf("insert into _vt\\.dt_state\\(dtid, state, time_created\\) values \\(_binary'aa', %d,.*", int(querypb.TransactionState_PREPARE)), &sqltypes.Result{})
	db.AddQueryPattern("insert into _vt\\.dt_participant\\(dtid, id, keyspace, shard\\) values \\(_binary'aa', 1,.*", &sqltypes.Result{})
	err := tsv.CreateTransaction(ctx, &target, "aa", []*querypb.Target{{
		Keyspace: "t1",
		Shard:    "0",
	}})
	require.NoError(t, err)
}

func TestTabletServerStartCommit(t *testing.T) {
	ctx := t.Context()
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	commitTransition := fmt.Sprintf("update _vt.dt_state set state = %d where dtid = _binary'aa' and state = %d", int(querypb.TransactionState_COMMIT), int(querypb.TransactionState_PREPARE))
	db.AddQuery(commitTransition, &sqltypes.Result{RowsAffected: 1})
	txid := newTxForPrep(ctx, tsv)
	state, err := tsv.StartCommit(ctx, &target, txid, "aa")
	require.NoError(t, err)
	assert.Equal(t, querypb.StartCommitState_Success, state, "StartCommit state")

	db.AddQuery(commitTransition, &sqltypes.Result{})
	txid = newTxForPrep(ctx, tsv)
	state, err = tsv.StartCommit(ctx, &target, txid, "aa")
	require.EqualError(t, err, "could not transition to COMMIT: aa", "Prepare err")
	assert.Equal(t, querypb.StartCommitState_Fail, state, "StartCommit state")
}

func TestTabletserverSetRollback(t *testing.T) {
	ctx := t.Context()
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	rollbackTransition := fmt.Sprintf("update _vt.dt_state set state = %d where dtid = _binary'aa' and state = %d", int(querypb.TransactionState_ROLLBACK), int(querypb.TransactionState_PREPARE))
	db.AddQuery(rollbackTransition, &sqltypes.Result{RowsAffected: 1})
	txid := newTxForPrep(ctx, tsv)
	err := tsv.SetRollback(ctx, &target, "aa", txid)
	require.NoError(t, err)

	db.AddQuery(rollbackTransition, &sqltypes.Result{})
	txid = newTxForPrep(ctx, tsv)
	err = tsv.SetRollback(ctx, &target, "aa", txid)
	assert.EqualError(t, err, "could not transition to ROLLBACK: aa", "Prepare err")
}

func TestTabletServerReadTransaction(t *testing.T) {
	ctx := t.Context()
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	db.AddQuery("select dtid, state, time_created from _vt.dt_state where dtid = _binary'aa'", &sqltypes.Result{})
	got, err := tsv.ReadTransaction(ctx, &target, "aa")
	require.NoError(t, err)
	want := &querypb.TransactionMetadata{}
	utils.MustMatch(t, want, got, "ReadTransaction")

	txResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
			{Type: sqltypes.Uint64},
			{Type: sqltypes.Uint64},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarBinary("aa"),
			sqltypes.NewInt64(int64(querypb.TransactionState_PREPARE)),
			sqltypes.NewVarBinary("1"),
		}},
	}
	db.AddQuery("select dtid, state, time_created from _vt.dt_state where dtid = _binary'aa'", txResult)
	db.AddQuery("select keyspace, shard from _vt.dt_participant where dtid = _binary'aa'", &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarBinary("test1"),
			sqltypes.NewVarBinary("0"),
		}, {
			sqltypes.NewVarBinary("test2"),
			sqltypes.NewVarBinary("1"),
		}},
	})
	got, err = tsv.ReadTransaction(ctx, &target, "aa")
	require.NoError(t, err)
	want = &querypb.TransactionMetadata{
		Dtid:        "aa",
		State:       querypb.TransactionState_PREPARE,
		TimeCreated: 1,
		Participants: []*querypb.Target{{
			Keyspace:   "test1",
			Shard:      "0",
			TabletType: topodatapb.TabletType_PRIMARY,
		}, {
			Keyspace:   "test2",
			Shard:      "1",
			TabletType: topodatapb.TabletType_PRIMARY,
		}},
	}
	utils.MustMatch(t, want, got, "ReadTransaction")

	txResult = &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
			{Type: sqltypes.Uint64},
			{Type: sqltypes.Uint64},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarBinary("aa"),
			sqltypes.NewInt64(int64(querypb.TransactionState_COMMIT)),
			sqltypes.NewVarBinary("1"),
		}},
	}
	db.AddQuery("select dtid, state, time_created from _vt.dt_state where dtid = _binary'aa'", txResult)
	want.State = querypb.TransactionState_COMMIT
	got, err = tsv.ReadTransaction(ctx, &target, "aa")
	require.NoError(t, err)
	utils.MustMatch(t, want, got, "ReadTransaction")

	txResult = &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
			{Type: sqltypes.Uint64},
			{Type: sqltypes.Uint64},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarBinary("aa"),
			sqltypes.NewInt64(int64(querypb.TransactionState_ROLLBACK)),
			sqltypes.NewVarBinary("1"),
		}},
	}
	db.AddQuery("select dtid, state, time_created from _vt.dt_state where dtid = _binary'aa'", txResult)
	want.State = querypb.TransactionState_ROLLBACK
	got, err = tsv.ReadTransaction(ctx, &target, "aa")
	require.NoError(t, err)
	utils.MustMatch(t, want, got, "ReadTransaction")
}

func TestTabletServerConcludeTransaction(t *testing.T) {
	ctx := t.Context()
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	db.AddQuery("delete from _vt.dt_state where dtid = _binary'aa'", &sqltypes.Result{})
	db.AddQuery("delete from _vt.dt_participant where dtid = _binary'aa'", &sqltypes.Result{})
	err := tsv.ConcludeTransaction(ctx, &target, "aa")
	require.NoError(t, err)
}

func TestTabletServerBeginFail(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TxPool.Size = 1
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	defer tsv.StopService()
	defer db.Close()

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	ctx, cancel = context.WithTimeout(t.Context(), 1*time.Nanosecond)
	defer cancel()
	tsv.Begin(ctx, nil, &target, nil)
	_, err := tsv.Begin(ctx, nil, &target, nil)
	require.EqualError(t, err, "transaction pool aborting request due to already expired context", "Begin err")
}

func TestTabletServerCommitTransaction(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	state, err := tsv.Begin(ctx, nil, &target, nil)
	require.NoError(t, err)
	_, err = tsv.Execute(ctx, nil, &target, executeSQL, nil, state.TransactionID, 0, nil)
	require.NoError(t, err)
	_, err = tsv.Commit(ctx, &target, state.TransactionID)
	require.NoError(t, err)
}

func TestTabletServerExecuteNoResult(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	// Without NoResult, we get rows back.
	result, err := tsv.Execute(ctx, nil, &target, executeSQL, nil, 0, 0, nil)
	require.NoError(t, err)
	assert.Len(t, result.Fields, 1)
	assert.Len(t, result.Rows, 1)

	// With NoResult, Fields and Rows should be empty.
	options := &querypb.ExecuteOptions{NoResult: true}
	result, err = tsv.Execute(ctx, nil, &target, executeSQL, nil, 0, 0, options)
	require.NoError(t, err)
	assert.Empty(t, result.Fields)
	assert.Empty(t, result.Rows)
}

func TestTabletServerCommiRollbacktFail(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	_, err := tsv.Commit(ctx, &target, -1)
	want := "transaction -1: not found (potential transaction timeout)"
	require.Equal(t, want, err.Error())
	_, err = tsv.Rollback(ctx, &target, -1)
	require.Equal(t, want, err.Error())
}

func TestTabletServerRollback(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	state, err := tsv.Begin(ctx, nil, &target, nil)
	require.NoError(t, err)
	_, err = tsv.Execute(ctx, nil, &target, executeSQL, nil, state.TransactionID, 0, nil)
	require.NoError(t, err)
	_, err = tsv.Rollback(ctx, &target, state.TransactionID)
	require.NoError(t, err)
}

func TestTabletServerPrepare(t *testing.T) {
	ctx := t.Context()
	// Reuse code from tx_executor_test.
	_, tsv, _, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	state, err := tsv.Begin(ctx, nil, &target, nil)
	require.NoError(t, err)
	_, err = tsv.Execute(ctx, nil, &target, "update test_table set `name` = 2 where pk = 1", nil, state.TransactionID, 0, nil)
	require.NoError(t, err)
	defer tsv.RollbackPrepared(ctx, &target, "aa", 0)
	err = tsv.Prepare(ctx, &target, state.TransactionID, "aa")
	require.NoError(t, err)
}

func TestTabletServerCommitPrepared(t *testing.T) {
	ctx := t.Context()
	// Reuse code from tx_executor_test.
	_, tsv, _, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	state, err := tsv.Begin(ctx, nil, &target, nil)
	require.NoError(t, err)
	_, err = tsv.Execute(ctx, nil, &target, "update test_table set `name` = 2 where pk = 1", nil, state.TransactionID, 0, nil)
	require.NoError(t, err)
	err = tsv.Prepare(ctx, &target, state.TransactionID, "aa")
	require.NoError(t, err)
	defer tsv.RollbackPrepared(ctx, &target, "aa", 0)
	err = tsv.CommitPrepared(ctx, &target, "aa")
	require.NoError(t, err)
}

// TestTabletServerWithNilTarget confirms that a nil target is
// handled correctly. This means that when a local context is
// used, the target type is inferred from the local tablet's
// latest target type.
// And if it's not a local context then we return an error.
func TestTabletServerWithNilTarget(t *testing.T) {
	// A non-nil target is required when not using a local context.
	ctx := tabletenv.LocalContext()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	// With a nil target, the local tablet's latest target type is
	// what should be used as the inferred target type for our local
	// calls.
	target := (*querypb.Target)(nil)
	localTargetType := topodatapb.TabletType_RDONLY // Use a non-default type
	err := tsv.SetServingType(localTargetType, time.Now(), true, "test")
	require.NoError(t, err)

	baseKey := "TabletServerTest" // Our TabletServer's name
	fullKey := fmt.Sprintf("%s.%s", baseKey, localTargetType.String())

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	// BEGIN gets transmuted to this since it's a RDONLY tablet.
	db.AddQuery("start transaction read only", &sqltypes.Result{})
	db.AddQuery(executeSQL, executeSQLResult)

	expectedCount := tsv.stats.QueryTimingsByTabletType.Counts()[fullKey]

	state, err := tsv.Begin(ctx, nil, target, nil)
	require.NoError(t, err)
	expectedCount++
	require.Equal(t, expectedCount, tsv.stats.QueryTimingsByTabletType.Counts()[fullKey])

	_, err = tsv.Execute(ctx, nil, target, executeSQL, nil, state.TransactionID, 0, nil)
	require.NoError(t, err)
	expectedCount++
	require.Equal(t, expectedCount, tsv.stats.QueryTimingsByTabletType.Counts()[fullKey])

	_, err = tsv.Rollback(ctx, target, state.TransactionID)
	require.NoError(t, err)
	expectedCount++
	require.Equal(t, expectedCount, tsv.stats.QueryTimingsByTabletType.Counts()[fullKey])

	state, err = tsv.Begin(ctx, nil, target, nil)
	require.NoError(t, err)
	expectedCount++
	require.Equal(t, expectedCount, tsv.stats.QueryTimingsByTabletType.Counts()[fullKey])

	_, err = tsv.Commit(ctx, target, state.TransactionID)
	require.NoError(t, err)
	expectedCount++
	require.Equal(t, expectedCount, tsv.stats.QueryTimingsByTabletType.Counts()[fullKey])

	// Finally be sure that we return an error now as expected when NOT
	// using a local context but passing a nil target.
	nonLocalCtx := t.Context()
	_, err = tsv.Begin(nonLocalCtx, nil, target, nil)
	require.ErrorIs(t, err, ErrNoTarget)
	_, err = tsv.resolveTargetType(nonLocalCtx, target)
	require.ErrorIs(t, err, ErrNoTarget)
}

func TestSmallerTimeout(t *testing.T) {
	testcases := []struct {
		t1, t2, want time.Duration
	}{{
		t1:   0,
		t2:   0,
		want: 0,
	}, {
		t1:   0,
		t2:   1 * time.Millisecond,
		want: 1 * time.Millisecond,
	}, {
		t1:   1 * time.Millisecond,
		t2:   0,
		want: 1 * time.Millisecond,
	}, {
		t1:   1 * time.Millisecond,
		t2:   2 * time.Millisecond,
		want: 1 * time.Millisecond,
	}, {
		t1:   2 * time.Millisecond,
		t2:   1 * time.Millisecond,
		want: 1 * time.Millisecond,
	}}
	for _, tcase := range testcases {
		got := smallerTimeout(tcase.t1, tcase.t2)
		assert.Equal(t, tcase.want, got, "smallerTimeout(%v, %v)", tcase.t1, tcase.t2)
	}
}

func TestLoadQueryTimeout(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	testcases := []struct {
		name          string
		txID          int64
		setOptions    bool
		optionTimeout int64

		want time.Duration
	}{{
		name: "no options and no transaction",
		want: 30 * time.Second,
	}, {
		name: "only transaction",
		txID: 1234,
		want: 30 * time.Second,
	}, {
		name:          "only option - infinite time",
		setOptions:    true,
		optionTimeout: 0,
		want:          0 * time.Millisecond,
	}, {
		name:          "only option - lower time",
		setOptions:    true,
		optionTimeout: 3, // 3ms
		want:          3 * time.Millisecond,
	}, {
		name:          "only option - higher time",
		setOptions:    true,
		optionTimeout: 40000, // 40s
		want:          40 * time.Second,
	}, {
		name:          "transaction and option - infinite time",
		txID:          1234,
		setOptions:    true,
		optionTimeout: 0,
		want:          30 * time.Second,
	}, {
		name:          "transaction and option - lower time",
		txID:          1234,
		setOptions:    true,
		optionTimeout: 3, // 3ms
		want:          3 * time.Millisecond,
	}, {
		name:          "transaction and option - higher time",
		txID:          1234,
		setOptions:    true,
		optionTimeout: 40000, // 40s
		want:          30 * time.Second,
	}}
	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			var options *querypb.ExecuteOptions
			if tcase.setOptions {
				options = &querypb.ExecuteOptions{
					Timeout: &querypb.ExecuteOptions_AuthoritativeTimeout{AuthoritativeTimeout: tcase.optionTimeout},
				}
			}
			var got time.Duration
			if tcase.txID != 0 {
				got = tsv.loadQueryTimeoutWithTxAndOptions(tcase.txID, options)
			} else {
				got = tsv.loadQueryTimeoutWithOptions(options)
			}
			assert.Equal(t, tcase.want, got)
		})
	}
}

func TestTabletServerReserveConnection(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern(".*", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	options := &querypb.ExecuteOptions{}

	// reserve a connection
	state, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, options)
	require.NoError(t, err)

	// run a query in it
	_, err = tsv.Execute(ctx, nil, &target, "select 42", nil, 0, state.ReservedID, options)
	require.NoError(t, err)

	// release the connection
	err = tsv.Release(ctx, &target, 0, state.ReservedID)
	require.NoError(t, err)
}

func TestTabletServerExecNonExistentConnection(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern(".*", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	options := &querypb.ExecuteOptions{}

	// run a query with a non-existent reserved id
	_, err := tsv.Execute(ctx, nil, &target, "select 42", nil, 0, 123456, options)
	require.Error(t, err)
}

func TestTabletServerReleaseNonExistentConnection(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern(".*", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	// run a query with a non-existent reserved id
	err := tsv.Release(ctx, &target, 0, 123456)
	require.Error(t, err)
}

func TestMakeSureToCloseDbConnWhenBeginQueryFails(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddRejectedQuery("begin", errors.New("it broke"))
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	options := &querypb.ExecuteOptions{}

	// run a query with a non-existent reserved id
	_, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, []string{}, nil, "select 42", nil, options)
	require.Error(t, err)
}

func TestTabletServerReserveAndBeginCommit(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern(".*", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	options := &querypb.ExecuteOptions{}

	// reserve a connection and a transaction
	state, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, nil, nil, "set sql_mode = ''", nil, options)
	require.NoError(t, err)
	defer func() {
		// fallback so the test finishes quickly
		tsv.Release(ctx, &target, state.TransactionID, state.ReservedID)
	}()

	// run a query in it
	_, err = tsv.Execute(ctx, nil, &target, "select 42", nil, state.TransactionID, state.ReservedID, options)
	require.NoError(t, err)

	// run a query in a non-existent connection
	_, err = tsv.Execute(ctx, nil, &target, "select 42", nil, state.TransactionID, state.ReservedID+100, options)
	require.Error(t, err)
	_, err = tsv.Execute(ctx, nil, &target, "select 42", nil, state.TransactionID+100, state.ReservedID, options)
	require.Error(t, err)

	// commit
	newRID, err := tsv.Commit(ctx, &target, state.TransactionID)
	require.NoError(t, err)
	assert.NotEqual(t, state.ReservedID, newRID)
	rID := newRID

	// begin and rollback
	beginState, _, err := tsv.BeginExecute(ctx, nil, &target, nil, "select 42", nil, rID, options)
	require.NoError(t, err)
	assert.Equal(t, newRID, beginState.TransactionID)
	rID = newRID

	newRID, err = tsv.Rollback(ctx, &target, beginState.TransactionID)
	require.NoError(t, err)
	assert.NotEqual(t, rID, newRID)
	rID = newRID

	// release the connection
	err = tsv.Release(ctx, &target, 0, rID)
	require.NoError(t, err)

	// release the connection again and fail
	err = tsv.Release(ctx, &target, 0, rID)
	require.Error(t, err)
}

func TestTabletServerRollbackPrepared(t *testing.T) {
	ctx := t.Context()
	// Reuse code from tx_executor_test.
	_, tsv, _, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	state, err := tsv.Begin(ctx, nil, &target, nil)
	require.NoError(t, err)
	_, err = tsv.Execute(ctx, nil, &target, "update test_table set `name` = 2 where pk = 1", nil, state.TransactionID, 0, nil)
	require.NoError(t, err)
	err = tsv.Prepare(ctx, &target, state.TransactionID, "aa")
	require.NoError(t, err)
	err = tsv.RollbackPrepared(ctx, &target, "aa", state.TransactionID)
	require.NoError(t, err)
}

func TestTabletServerStreamExecute(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	callback := func(*sqltypes.Result) error { return nil }
	err := tsv.StreamExecute(ctx, nil, &target, executeSQL, nil, 0, 0, nil, callback)
	require.NoErrorf(t, err, "TabletServer.StreamExecute should success: %s, but get error: %v",
		executeSQL, err)
}

// TestTabletServerRewritesDoubleSlashComments checks that a statement that
// VTTablet sends to MySQL as written has each "//" comment rewritten to "#/",
// so that MySQL skips the text that Vitess skipped.
func TestTabletServerRewritesDoubleSlashComments(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	t.Cleanup(tsv.StopService)
	t.Cleanup(db.Close)

	db.AddQuery("repair table test_table #/*x*/ , t2", &sqltypes.Result{})
	db.AddRejectedQuery("repair table test_table //*x*/ , t2", errRejected)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	_, err := tsv.Execute(ctx, nil, &target, "repair table test_table //*x*/ , t2", nil, 0, 0, nil)
	require.NoError(t, err)
	err = tsv.StreamExecute(ctx, nil, &target, "repair table test_table //*x*/ , t2", nil, 0, 0, nil, func(*sqltypes.Result) error { return nil })
	require.NoError(t, err)
}

// TestTabletServerRewritesDoubleSlashCommentsInSetupQueries checks that the
// settings of a reserved connection and the queries run right after BEGIN,
// which VTTablet sends to MySQL as written, have each "//" comment rewritten
// to "#/".
func TestTabletServerRewritesDoubleSlashCommentsInSetupQueries(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	t.Cleanup(tsv.StopService)
	t.Cleanup(db.Close)

	db.AddQuery("set sql_mode = '' #/ x", &sqltypes.Result{})
	db.AddRejectedQuery("set sql_mode = '' // x", errRejected)
	// The settings pool runs the setting rendered from the parsed statement.
	db.AddQuery("set sql_mode = ''", &sqltypes.Result{})
	db.AddQuery("repair table t #/ x", &sqltypes.Result{})
	db.AddRejectedQuery("repair table t // x", errRejected)
	db.AddQuery("select 1 from dual limit 10001", &sqltypes.Result{})
	// A temporary table needs a reserved connection, which is set up with
	// the settings as written rather than through the settings pool.
	db.AddQueryPattern("create temporary table .*", &sqltypes.Result{})
	db.AddQuery("select @@session.wait_timeout", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@session.wait_timeout", "int64"),
		"28800",
	))

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	settings := []string{"set sql_mode = '' // x"}
	postBeginQueries := []string{"repair table t // x"}

	state, _, err := tsv.ReserveExecute(ctx, nil, &target, settings, "create temporary table temp_t(id int)", nil, 0, nil)
	require.NoError(t, err)
	require.NoError(t, tsv.Release(ctx, &target, 0, state.ReservedID))

	txState, _, err := tsv.BeginExecute(ctx, nil, &target, postBeginQueries, "select 1", nil, 0, nil)
	require.NoError(t, err)
	_, err = tsv.Rollback(ctx, &target, txState.TransactionID)
	require.NoError(t, err)

	reservedTxState, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, settings, postBeginQueries, "create temporary table temp_t(id int)", nil, nil)
	require.NoError(t, err)
	require.NoError(t, tsv.Release(ctx, &target, reservedTxState.TransactionID, reservedTxState.ReservedID))

	assert.Equal(t, 2, db.GetQueryCalledNum("set sql_mode = '' #/ x"), "query log: %s", db.QueryLog())
	assert.Positive(t, db.GetQueryCalledNum("repair table t #/ x"), "query log: %s", db.QueryLog())
}

// TestTabletServerRefusesVersionedCommentInSettings checks that the settings
// of a reserved connection, which VTTablet runs as written, are refused when
// they contain a versioned comment.
func TestTabletServerRefusesVersionedCommentInSettings(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	t.Cleanup(tsv.StopService)
	t.Cleanup(db.Close)

	setting := "set sql_mode = '' /*!99999 select 1 */"
	db.AddQuery(setting, &sqltypes.Result{})
	// The settings pool runs the setting rendered from the parsed statement.
	db.AddQuery("set sql_mode = ''", &sqltypes.Result{})
	// A temporary table needs a reserved connection, which is set up with
	// the settings as written rather than through the settings pool.
	db.AddQueryPattern("create temporary table .*", &sqltypes.Result{})
	db.AddQuery("select @@session.wait_timeout", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@session.wait_timeout", "int64"),
		"28800",
	))

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	settings := []string{setting}

	_, _, err := tsv.ReserveExecute(ctx, nil, &target, settings, "create temporary table temp_t(id int)", nil, 0, nil)
	require.ErrorContains(t, err, "versioned comments are not supported")
	// Clients see ER_NOT_SUPPORTED_YET rather than the generic 1105.
	sqlErr, ok := sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError)
	require.True(t, ok, "%v", err)
	assert.Equal(t, sqlerror.ERNotSupportedYet, sqlErr.Number())
	_, _, err = tsv.ReserveBeginExecute(ctx, nil, &target, settings, nil, "create temporary table temp_t(id int)", nil, nil)
	require.ErrorContains(t, err, "versioned comments are not supported")

	assert.Zero(t, db.GetQueryCalledNum(setting), "query log: %s", db.QueryLog())
}

// TestTabletServerTxSerializerKeyRewritesDoubleSlashComments checks that hot
// row protection plans a statement with a "//" comment under the same plan
// cache entry as its execution, which plans the rewritten text.
func TestTabletServerTxSerializerKeyRewritesDoubleSlashComments(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	t.Cleanup(tsv.StopService)
	t.Cleanup(db.Close)

	logStats := tabletenv.NewLogStats(ctx, "TestTxSerializerKey", streamlog.NewQueryLogConfigForTest())
	key, table := tsv.computeTxSerializerKey(ctx, logStats, "update test_table set name_string = 'x' where pk = 1 // x", nil)
	assert.Equal(t, "test_table where pk = 1", key)
	assert.Equal(t, "test_table", table)

	// execute plans the rewritten text without its margin comments. The plan
	// cache admits a key only once it has been seen before, so plan again
	// until it does.
	query, _ := sqlparser.SplitMarginComments("update test_table set name_string = 'x' where pk = 1 #/ x")
	planKey := PlanCacheKey(tsv.qe.getPlanCacheKey(query, false))
	assert.Eventually(t, func() bool {
		tsv.computeTxSerializerKey(ctx, logStats, "update test_table set name_string = 'x' where pk = 1 // x", nil)
		_, ok := tsv.qe.plans.Get(planKey, tsv.qe.schema.Load().epoch)
		return ok
	}, 30*time.Second, 10*time.Millisecond, "the hot row key should plan the rewritten statement")
}

// TestTabletServerTxSerializerKeyLogsSanitizedQuery checks that the hot row
// key's error lines log the query as convertAndLogError does, with the bind
// variables redacted when SanitizeLogMessages is set.
func TestTabletServerTxSerializerKeyLogsSanitizedQuery(t *testing.T) {
	bindVars := map[string]*querypb.BindVariable{"other": sqltypes.StringBindVariable("zq7bindvalue")}
	tests := []struct {
		msg string
		sql string
	}{
		{msg: "failed to get plan for query", sql: "update test_table set"},
		{msg: "failed to substitute bind vars in where clause", sql: "update test_table set name_string = 'x' where pk = :pk"},
	}
	for _, sanitize := range []bool{true, false} {
		t.Run(fmt.Sprintf("sanitize=%v", sanitize), func(t *testing.T) {
			ctx := t.Context()
			cfg := tabletenv.NewDefaultConfig()
			cfg.SanitizeLogMessages = sanitize
			db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
			t.Cleanup(tsv.StopService)
			t.Cleanup(db.Close)
			saved := logComputeRowSerializerKey
			t.Cleanup(func() { logComputeRowSerializerKey = saved })
			logStats := tabletenv.NewLogStats(ctx, "TestTxSerializerKey", streamlog.NewQueryLogConfigForTest())

			for _, tt := range tests {
				t.Run(tt.msg, func(t *testing.T) {
					logComputeRowSerializerKey = logutil.NewThrottledLogger("ComputeRowSerializerKey", time.Minute)
					logs := logtest.Capture(t, slog.LevelInfo)
					key, _ := tsv.computeTxSerializerKey(ctx, logStats, tt.sql, bindVars)
					assert.Empty(t, key)

					record := logs.Record(t, tt.msg)
					assert.Equal(t, "ERROR", record["level"])
					assert.NotContains(t, record, "bind_variables")
					if sanitize {
						assert.Equal(t, fmt.Sprintf("Sql: %q, BindVars: {[REDACTED]}", tt.sql), record["query"])
						assert.NotContains(t, logs.String(), "zq7bindvalue")
					} else {
						assert.Equal(t, fmt.Sprintf("Sql: %q, BindVars: {other: \"type:VARCHAR value:\\\"zq7bindvalue\\\"\"}", tt.sql), record["query"])
					}
				})
			}
		})
	}
}

func TestTabletServerStreamExecuteComments(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "/* leading */ select * from test_table limit 1000 /* trailing */"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	callback := func(*sqltypes.Result) error { return nil }

	ch := tabletenv.StatsLogger.Subscribe("test stats logging")
	defer tabletenv.StatsLogger.Unsubscribe(ch)

	err := tsv.StreamExecute(ctx, nil, &target, executeSQL, nil, 0, 0, nil, callback)
	require.NoErrorf(t, err, "TabletServer.StreamExecute should success: %s, but get error: %v",
		executeSQL, err)

	wantSQL := executeSQL
	select {
	case stats := <-ch:
		assert.Equalf(t, wantSQL, stats.OriginalSQL, "logstats: SQL want %s got %s", wantSQL, stats.OriginalSQL)
	default:
		require.Fail(t, "stats are empty")
	}
}

func TestTabletServerStreamExecuteShowBinaryLogStatus(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "show binary log status"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "File", Type: sqltypes.VarChar},
			{Name: "Position", Type: sqltypes.Uint64},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarChar("binlog.000001"), sqltypes.NewUint64(12345)},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	var gotRows int
	callback := func(qr *sqltypes.Result) error {
		gotRows += len(qr.Rows)
		return nil
	}
	err := tsv.StreamExecute(ctx, nil, &target, executeSQL, nil, 0, 0, nil, callback)
	require.NoError(t, err)
	assert.Equal(t, 1, gotRows)
}

func TestTabletServerBeginStreamExecute(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	callback := func(*sqltypes.Result) error { return nil }
	state, err := tsv.BeginStreamExecute(ctx, nil, &target, nil, executeSQL, nil, 0, nil, callback)
	require.NoErrorf(t, err, "TabletServer.BeginStreamExecute should success: %s, but get error: %v",
		executeSQL, err)
	_, err = tsv.Commit(ctx, &target, state.TransactionID)
	require.NoError(t, err)
}

func TestTabletServerBeginStreamExecuteWithError(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	// Enforce an error so we can validate we get one back properly
	tsv.qe.strictTableACL = true

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.VarBinary},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	callback := func(*sqltypes.Result) error { return nil }
	state, err := tsv.BeginStreamExecute(ctx, nil, &target, nil, executeSQL, nil, 0, nil, callback)
	require.Error(t, err)
	err = tsv.Release(ctx, &target, state.TransactionID, 0)
	require.NoError(t, err)
}

func TestSerializeTransactionsSameRow(t *testing.T) {
	ctx := t.Context()
	// This test runs three transaction in parallel:
	// tx1 | tx2 | tx3
	// However, tx1 and tx2 have the same WHERE clause (i.e. target the same row)
	// and therefore tx2 cannot start until the first query of tx1 has finished.
	// The actual execution looks like this:
	// tx1 | tx3
	// tx2
	cfg := tabletenv.NewDefaultConfig()
	cfg.HotRowProtection.Mode = tabletenv.Enable
	cfg.HotRowProtection.MaxConcurrency = 1
	// Reduce the txpool to 2 because we should never consume more than two slots.
	cfg.TxPool.Size = 2
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	defer tsv.StopService()
	defer db.Close()

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	countStart := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]

	// Fake data.
	q1 := "update test_table set name_string = 'tx1' where pk = :pk and `name` = :name"
	q2 := "update test_table set name_string = 'tx2' where pk = :pk and `name` = :name"
	q3 := "update test_table set name_string = 'tx3' where pk = :pk and `name` = :name"
	// Every request needs their own bind variables to avoid data races.
	bvTx1 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx2 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx3 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(2),
		"name": sqltypes.Int64BindVariable(1),
	}

	// Make sure that tx2 and tx3 start only after tx1 is running its Execute().
	tx1Started := make(chan struct{})
	// Make sure that tx3 could finish while tx2 could not.
	tx3Finished := make(chan struct{})

	db.SetBeforeFunc("update test_table set name_string = 'tx1' where pk = 1 and `name` = 1 limit 10001",
		func() {
			close(tx1Started)
			if !assert.NoError(t, waitForTxSerializationPendingQueries(tsv, "test_table where pk = 1 and `name` = 1", 2)) {
				return
			}
		})

	// Run all three transactions. require.* is unsafe inside WaitGroup.Go (it
	// runs on a worker goroutine), so each goroutine records its error and the
	// test goroutine asserts on them after wg.Wait().
	wg := sync.WaitGroup{}
	var tx1Err, tx2Err, tx3Err error

	// tx1.
	wg.Go(func() {
		state1, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q1, bvTx1, 0, nil)
		if err != nil {
			tx1Err = err
			return
		}
		if _, err := tsv.Commit(ctx, &target, state1.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// tx2.
	wg.Go(func() {
		<-tx1Started
		state2, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q2, bvTx2, 0, nil)
		if err != nil {
			tx2Err = err
			return
		}
		// TODO(mberlin): This should actually be in the BeforeFunc() of tx1 but
		// then the test is hanging. It looks like the MySQL C client library cannot
		// open a second connection while the request of the first connection is
		// still pending.
		<-tx3Finished
		if _, err := tsv.Commit(ctx, &target, state2.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// tx3.
	wg.Go(func() {
		defer close(tx3Finished)
		<-tx1Started
		state3, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q3, bvTx3, 0, nil)
		if err != nil {
			tx3Err = err
			return
		}
		if _, err := tsv.Commit(ctx, &target, state3.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	wg.Wait()
	require.NoError(t, tx1Err)
	require.NoError(t, tx2Err)
	require.NoError(t, tx3Err)

	got, ok := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]
	want := countStart + 1
	require.Truef(t, ok && got == want, "only tx2 should have been serialized: ok? %v got: %v want: %v", ok, got, want)
}

func TestSerializeTransactionsSameRow_StreamExecute(t *testing.T) {
	ctx := t.Context()
	// Same scenario as TestSerializeTransactionsSameRow, but the transactions
	// run through BeginStreamExecute (the OLAP/streaming entry point) instead of
	// BeginExecute. Hot row protection must serialize them identically: tx1 and
	// tx2 target the same row, so tx2 cannot start until tx1's query finishes,
	// while tx3 (a different row) runs concurrently.
	cfg := tabletenv.NewDefaultConfig()
	cfg.HotRowProtection.Mode = tabletenv.Enable
	cfg.HotRowProtection.MaxConcurrency = 1
	// Reduce the txpool to 2 because we should never consume more than two slots.
	cfg.TxPool.Size = 2
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	defer tsv.StopService()
	defer db.Close()

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	countStart := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]

	// Fake data.
	q1 := "update test_table set name_string = 'tx1' where pk = :pk and `name` = :name"
	q2 := "update test_table set name_string = 'tx2' where pk = :pk and `name` = :name"
	q3 := "update test_table set name_string = 'tx3' where pk = :pk and `name` = :name"
	// Every request needs their own bind variables to avoid data races.
	bvTx1 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx2 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx3 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(2),
		"name": sqltypes.Int64BindVariable(1),
	}

	noop := func(*sqltypes.Result) error { return nil }

	// Make sure that tx2 and tx3 start only after tx1 is running its Execute().
	tx1Started := make(chan struct{})
	// Make sure that tx3 could finish while tx2 could not.
	tx3Finished := make(chan struct{})

	db.SetBeforeFunc("update test_table set name_string = 'tx1' where pk = 1 and `name` = 1 limit 10001",
		func() {
			close(tx1Started)
			if !assert.NoError(t, waitForTxSerializationPendingQueries(tsv, "test_table where pk = 1 and `name` = 1", 2)) {
				return
			}
		})

	// Run all three transactions. require.* is unsafe inside WaitGroup.Go (it
	// runs on a worker goroutine), so each goroutine records its error and the
	// test goroutine asserts on them after wg.Wait().
	wg := sync.WaitGroup{}
	var tx1Err, tx2Err, tx3Err error

	// tx1.
	wg.Go(func() {
		state1, err := tsv.BeginStreamExecute(ctx, nil, &target, nil, q1, bvTx1, 0, nil, noop)
		if err != nil {
			tx1Err = err
			return
		}
		if _, err := tsv.Commit(ctx, &target, state1.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// tx2.
	wg.Go(func() {
		<-tx1Started
		state2, err := tsv.BeginStreamExecute(ctx, nil, &target, nil, q2, bvTx2, 0, nil, noop)
		if err != nil {
			tx2Err = err
			return
		}
		// TODO(mberlin): This should actually be in the BeforeFunc() of tx1 but
		// then the test is hanging. It looks like the MySQL C client library cannot
		// open a second connection while the request of the first connection is
		// still pending.
		<-tx3Finished
		if _, err := tsv.Commit(ctx, &target, state2.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// tx3.
	wg.Go(func() {
		defer close(tx3Finished)
		<-tx1Started
		state3, err := tsv.BeginStreamExecute(ctx, nil, &target, nil, q3, bvTx3, 0, nil, noop)
		if err != nil {
			tx3Err = err
			return
		}
		if _, err := tsv.Commit(ctx, &target, state3.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	wg.Wait()
	require.NoError(t, tx1Err)
	require.NoError(t, tx2Err)
	require.NoError(t, tx3Err)

	got, ok := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]
	want := countStart + 1
	require.Truef(t, ok && got == want, "only tx2 should have been serialized: ok? %v got: %v want: %v", ok, got, want)
}

func TestDMLQueryWithoutWhereClause(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.HotRowProtection.Mode = tabletenv.Enable
	cfg.HotRowProtection.MaxConcurrency = 1
	cfg.TxPool.Size = 2
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	defer tsv.StopService()
	defer db.Close()

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	q := "delete from test_table"

	db.AddQuery(q+" limit 10001", &sqltypes.Result{})

	state, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q, nil, 0, nil)
	require.NoError(t, err)
	_, err = tsv.Commit(ctx, &target, state.TransactionID)
	require.NoError(t, err)
}

func TestSerializeTransactionsSameRow_ConcurrentTransactions(t *testing.T) {
	ctx := t.Context()
	// This test runs three transaction in parallel:
	// tx1 | tx2 | tx3
	// Out of these three, two can run in parallel because we increased the
	// ConcurrentTransactions limit to 2.
	// One out of the three transaction will always get serialized though.
	cfg := tabletenv.NewDefaultConfig()
	cfg.HotRowProtection.Mode = tabletenv.Enable
	cfg.HotRowProtection.MaxConcurrency = 2
	// Reduce the txpool to 2 because we should never consume more than two slots.
	cfg.TxPool.Size = 2
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	defer tsv.StopService()
	defer db.Close()

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	countStart := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]

	// Fake data.
	q1 := "update test_table set name_string = 'tx1' where pk = :pk and `name` = :name"
	q2 := "update test_table set name_string = 'tx2' where pk = :pk and `name` = :name"
	q3 := "update test_table set name_string = 'tx3' where pk = :pk and `name` = :name"
	// Every request needs their own bind variables to avoid data races.
	bvTx1 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx2 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx3 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}

	tx1Started := make(chan struct{})
	allQueriesPending := make(chan struct{})
	db.SetBeforeFunc("update test_table set name_string = 'tx1' where pk = 1 and `name` = 1 limit 10001",
		func() {
			close(tx1Started)

			// Wait for other queries to be pending.
			<-allQueriesPending
		})

	db.SetBeforeFunc("update test_table set name_string = 'tx2' where pk = 1 and `name` = 1 limit 10001",
		func() {
			// Wait for other queries to be pending.
			<-allQueriesPending
		})

	db.SetBeforeFunc("update test_table set name_string = 'tx3' where pk = 1 and `name` = 1 limit 10001",
		func() {
			// Wait for other queries to be pending.
			<-allQueriesPending
		})

	// Run all three transactions. require.* is unsafe inside WaitGroup.Go (it
	// runs on a worker goroutine), so each goroutine records its error and the
	// test goroutine asserts on them after wg.Wait().
	wg := sync.WaitGroup{}
	var tx1Err, tx2Err, tx3Err error

	// tx1.
	wg.Go(func() {
		state1, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q1, bvTx1, 0, nil)
		if err != nil {
			tx1Err = err
			return
		}

		if _, err := tsv.Commit(ctx, &target, state1.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// tx2.
	wg.Go(func() {
		// Wait for tx1 to avoid that this tx could pass tx1, without any contention.
		// In that case, we would see less than 3 pending transactions.
		<-tx1Started

		state2, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q2, bvTx2, 0, nil)
		if err != nil {
			tx2Err = err
			return
		}

		if _, err := tsv.Commit(ctx, &target, state2.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// tx3.
	wg.Go(func() {
		// Wait for tx1 to avoid that this tx could pass tx1, without any contention.
		// In that case, we would see less than 3 pending transactions.
		<-tx1Started

		state3, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q3, bvTx3, 0, nil)
		if err != nil {
			tx3Err = err
			return
		}

		if _, err := tsv.Commit(ctx, &target, state3.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// At this point, all three transactions should be blocked in BeginExecute()
	// and therefore count as pending transaction by the Hot Row Protection.
	//
	// NOTE: We are not doing more sophisticated synchronizations between the
	// transactions via db.SetBeforeFunc() for the same reason as mentioned
	// in TestSerializeTransactionsSameRow: The MySQL C client does not seem
	// to allow more than connection attempt at a time.
	err := waitForTxSerializationPendingQueries(tsv, "test_table where pk = 1 and `name` = 1", 3)
	require.NoError(t, err)

	// Signal that all queries are pending now.
	close(allQueriesPending)

	wg.Wait()
	require.NoError(t, tx1Err)
	require.NoError(t, tx2Err)
	require.NoError(t, tx3Err)

	got, ok := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]
	want := countStart + 1
	require.Truef(t, ok && got == want, "One out of the three transactions must have waited: ok? %v got: %v want: %v", ok, got, want)
}

func waitForTxSerializationPendingQueries(tsv *TabletServer, key string, i int) error {
	start := time.Now()
	for {
		got, want := tsv.qe.txSerializer.Pending(key), i
		if got == want {
			return nil
		}

		if time.Since(start) > 10*time.Second {
			return fmt.Errorf("wait for query count increase in TxSerializer timed out: got = %v, want = %v", got, want)
		}
		time.Sleep(1 * time.Millisecond)
	}
}

func TestSerializeTransactionsSameRow_TooManyPendingRequests(t *testing.T) {
	ctx := t.Context()
	// This test is similar to TestSerializeTransactionsSameRow, but tests only
	// that there must not be too many pending BeginExecute() requests which are
	// serialized.
	// Since we start to queue before the transaction pool would queue, we need
	// to enforce an upper limit as well to protect vttablet.
	cfg := tabletenv.NewDefaultConfig()
	cfg.HotRowProtection.Mode = tabletenv.Enable
	cfg.HotRowProtection.MaxQueueSize = 1
	cfg.HotRowProtection.MaxConcurrency = 1
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	defer tsv.StopService()
	defer db.Close()

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	countStart := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]

	// Fake data.
	q1 := "update test_table set name_string = 'tx1' where pk = :pk and `name` = :name"
	q2 := "update test_table set name_string = 'tx2' where pk = :pk and `name` = :name"
	// Every request needs their own bind variables to avoid data races.
	bvTx1 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx2 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}

	// Make sure that tx2 starts only after tx1 is running its Execute().
	tx1Started := make(chan struct{})
	// Signal when tx2 is done.
	tx2Failed := make(chan struct{})

	db.SetBeforeFunc("update test_table set name_string = 'tx1' where pk = 1 and `name` = 1 limit 10001",
		func() {
			close(tx1Started)
			<-tx2Failed
		})

	// Run the two transactions. require.* is unsafe inside WaitGroup.Go (it runs
	// on a worker goroutine), so each goroutine records its error and the test
	// goroutine asserts on them after wg.Wait().
	wg := sync.WaitGroup{}
	var tx1Err, tx2Err error

	// tx1.
	wg.Go(func() {
		state1, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q1, bvTx1, 0, nil)
		if err != nil {
			tx1Err = err
			return
		}
		if _, err := tsv.Commit(ctx, &target, state1.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// tx2.
	wg.Go(func() {
		defer close(tx2Failed)

		<-tx1Started
		// No commit necessary because the Begin is expected to fail.
		_, _, tx2Err = tsv.BeginExecute(ctx, nil, &target, nil, q2, bvTx2, 0, nil)
	})

	wg.Wait()
	require.NoError(t, tx1Err)
	require.ErrorContains(t, tx2Err, "hot row protection: too many queued transactions")
	assert.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(tx2Err))

	got := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]
	want := countStart + 0
	require.Equalf(t, want, got, "tx2 should have failed early and not tracked as serialized: got: %v want: %v", got, want)
}

func TestSerializeTransactionsSameRow_RequestCanceled(t *testing.T) {
	ctx := t.Context()
	// This test is similar to TestSerializeTransactionsSameRow, but tests only
	// that a queued request unblocks itself when its context is done.
	//
	// tx1 and tx2 run against the same row.
	// tx2 is blocked on tx1. Eventually, tx2 is canceled and its request fails.
	// Only after that tx1 commits and finishes.
	cfg := tabletenv.NewDefaultConfig()
	cfg.HotRowProtection.Mode = tabletenv.Enable
	cfg.HotRowProtection.MaxConcurrency = 1
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	defer tsv.StopService()
	defer db.Close()

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	countStart := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]

	// Fake data.
	q1 := "update test_table set name_string = 'tx1' where pk = :pk and `name` = :name"
	q2 := "update test_table set name_string = 'tx2' where pk = :pk and `name` = :name"
	q3 := "update test_table set name_string = 'tx3' where pk = :pk and `name` = :name"
	// Every request needs their own bind variables to avoid data races.
	bvTx1 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx2 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}
	bvTx3 := map[string]*querypb.BindVariable{
		"pk":   sqltypes.Int64BindVariable(1),
		"name": sqltypes.Int64BindVariable(1),
	}

	// Make sure that tx2 starts only after tx1 is running its Execute().
	tx1Started := make(chan struct{})
	// Signal when tx2 is done.
	tx2Done := make(chan struct{})

	db.SetBeforeFunc("update test_table set name_string = 'tx1' where pk = 1 and `name` = 1 limit 10001",
		func() {
			close(tx1Started)
			// Keep blocking until tx2 was canceled.
			<-tx2Done
		})

	// Run the two transactions. require.* is unsafe inside WaitGroup.Go (it runs
	// on a worker goroutine), so each goroutine records its error and the test
	// goroutine asserts on them after wg.Wait().
	wg := sync.WaitGroup{}
	var tx1Err, tx2Err, tx3Err error

	// tx1.
	wg.Go(func() {
		state1, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q1, bvTx1, 0, nil)
		if err != nil {
			tx1Err = err
			return
		}

		if _, err := tsv.Commit(ctx, &target, state1.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// tx2.
	ctxTx2, cancelTx2 := context.WithCancel(ctx)
	wg.Go(func() {
		defer close(tx2Done)

		// Wait until tx1 has started to make the test deterministic.
		<-tx1Started

		// No commit necessary because the Begin is expected to fail (canceled).
		_, _, tx2Err = tsv.BeginExecute(ctxTx2, nil, &target, nil, q2, bvTx2, 0, nil)
	})

	// tx3.
	wg.Go(func() {
		// Wait until tx1 and tx2 are pending to make the test deterministic.
		if err := waitForTxSerializationPendingQueries(tsv, "test_table where pk = 1 and `name` = 1", 2); err != nil {
			tx3Err = err
			return
		}

		state3, _, err := tsv.BeginExecute(ctx, nil, &target, nil, q3, bvTx3, 0, nil)
		if err != nil {
			tx3Err = err
			return
		}

		if _, err := tsv.Commit(ctx, &target, state3.TransactionID); err != nil {
			assert.NoError(t, err)
		}
	})

	// Wait until tx1, 2 and 3 are pending.
	err := waitForTxSerializationPendingQueries(tsv, "test_table where pk = 1 and `name` = 1", 3)
	require.NoError(t, err)
	// Now unblock tx2 and cancel it.
	cancelTx2()

	wg.Wait()
	require.NoError(t, tx1Err)
	require.ErrorContains(t, tx2Err, "context canceled")
	assert.Equal(t, vtrpcpb.Code_CANCELED, vterrors.Code(tx2Err))
	require.NoError(t, tx3Err)

	got, ok := tsv.stats.WaitTimings.Counts()["TabletServerTest.TxSerializer"]
	want := countStart + 2
	require.Equalf(t, want, got, "tx2 and tx3 should have been serialized: ok? %v got: %v want: %v", ok, got, want)
}

func TestMessageStream(t *testing.T) {
	ctx := t.Context()
	_, tsv, _, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	err := tsv.MessageStream(ctx, &target, "nomsg", func(qr *sqltypes.Result) error {
		return nil
	})
	wantErr := "table nomsg not found in schema"
	require.EqualErrorf(t, err, wantErr, "tsv.MessageStream: %v, want %s", err, wantErr)

	// Check that the streaming mechanism works.
	called := false
	err = tsv.MessageStream(ctx, &target, "msg", func(qr *sqltypes.Result) error {
		called = true
		return io.EOF
	})
	require.NoError(t, err)
	require.True(t, called, "callback was not called for MessageStream")
}

func TestCheckMySQLGauge(t *testing.T) {
	ctx := t.Context()
	_, tsv, _, closer := newTestTxExecutor(t, ctx)
	defer closer()

	// Check that initially checkMySQLGauge has 0 value
	assert.EqualValues(t, 0, tsv.checkMysqlGaugeFunc.Get())
	tsv.CheckMySQL()
	// After the checkMySQL call checkMySQLGauge should have 1 value
	assert.EqualValues(t, 1, tsv.checkMysqlGaugeFunc.Get())

	// Wait for CheckMySQL to finish.
	// This wait is required because CheckMySQL waits for 1 second after it finishes execution
	// before letting go of the acquired locks.
	timeout := time.After(2 * time.Second)
	for {
		select {
		case <-timeout:
			require.Fail(t, "Timedout waiting for CheckMySQL to finish")
		default:
			if tsv.checkMysqlGaugeFunc.Get() == 0 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func TestMessageAck(t *testing.T) {
	ctx := t.Context()
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	ids := []*querypb.Value{{
		Type:  sqltypes.VarChar,
		Value: []byte("1"),
	}, {
		Type:  sqltypes.VarChar,
		Value: []byte("2"),
	}}
	_, err := tsv.MessageAck(ctx, &target, "nonmsg", ids)
	want := "message table nonmsg not found in schema"
	require.Error(t, err)
	require.Contains(t, err.Error(), want)

	_, err = tsv.MessageAck(ctx, &target, "msg", ids)
	want = "query: 'update msg set time_acked"
	require.Error(t, err)
	assert.Contains(t, err.Error(), want)

	db.AddQueryPattern("update msg set time_acked = .*", &sqltypes.Result{RowsAffected: 1})
	count, err := tsv.MessageAck(ctx, &target, "msg", ids)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

func TestRescheduleMessages(t *testing.T) {
	ctx := t.Context()
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	_, err := tsv.messager.GetGenerator("nonmsg")
	want := "message table nonmsg not found in schema"
	require.Error(t, err)
	require.Contains(t, err.Error(), want)

	gen, err := tsv.messager.GetGenerator("msg")
	require.NoError(t, err)

	_, err = tsv.PostponeMessages(ctx, &target, gen, []string{"1", "2"})
	want = "query: 'update msg set time_next"
	require.Error(t, err)
	assert.Contains(t, err.Error(), want)
	db.AddQueryPattern("update msg set time_next = .*", &sqltypes.Result{RowsAffected: 1})
	count, err := tsv.PostponeMessages(ctx, &target, gen, []string{"1", "2"})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

func TestPurgeMessages(t *testing.T) {
	ctx := t.Context()
	_, tsv, db, closer := newTestTxExecutor(t, ctx)
	defer closer()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	_, err := tsv.messager.GetGenerator("nonmsg")
	want := "message table nonmsg not found in schema"
	require.Error(t, err)
	require.Contains(t, err.Error(), want)

	gen, err := tsv.messager.GetGenerator("msg")
	require.NoError(t, err)

	_, err = tsv.PurgeMessages(ctx, &target, gen, 0)
	want = "query: 'delete from msg where time_acked"
	require.Error(t, err)
	assert.Contains(t, err.Error(), want)

	db.AddQuery("delete from msg where time_acked < 3 limit 500", &sqltypes.Result{RowsAffected: 1})
	count, err := tsv.PurgeMessages(ctx, &target, gen, 3)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

func TestHandleExecUnknownError(t *testing.T) {
	ctx := t.Context()
	logStats := tabletenv.NewLogStats(ctx, "TestHandleExecError", streamlog.NewQueryLogConfigForTest())
	cfg := tabletenv.NewDefaultConfig()
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	defer tsv.handlePanicAndSendLogStats("select * from test_table", nil, logStats)
	panic("unknown exec error")
}

// TestHandlePanicAndSendLogStatsMessageTruncation tests that when an error truncation
// length is set and a panic occurs, the code in handlePanicAndSendLogStats will
// truncate the error text in logs, but will not truncate the error text in the
// error value. With SanitizeLogMessages, the bind variables are redacted from
// the logs but not from the error value.
func TestHandlePanicAndSendLogStatsMessageTruncation(t *testing.T) {
	longSql := "select * from test_table_loooooooooooooooooooooooooooooooooooong"
	longBv := map[string]*querypb.BindVariable{
		"bv1": sqltypes.Int64BindVariable(1111111111),
		"bv2": sqltypes.Int64BindVariable(2222222222),
		"bv3": sqltypes.Int64BindVariable(3333333333),
		"bv4": sqltypes.Int64BindVariable(4444444444),
	}
	literals := []string{"1111111111", "2222222222", "3333333333", "4444444444"}

	tests := []struct {
		name           string
		truncateErrLen int
		sanitize       bool
		wantQuery      string
	}{
		{
			name:           "truncated",
			truncateErrLen: 32,
			wantQuery:      "Sql: \"select * from test_t [TRUNCATED]\", BindVars: {bv1: \"typ [TRUNCATED]",
		},
		{
			name:      "sanitized",
			sanitize:  true,
			wantQuery: "Sql: \"select * from test_table_loooooooooooooooooooooooooooooooooooong\", BindVars: {[REDACTED]}",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			logs := logtest.Capture(t, slog.LevelError)
			logStats := tabletenv.NewLogStats(ctx, "TestHandlePanicAndSendLogStatsMessageTruncation", streamlog.NewQueryLogConfigForTest())
			env, err := vtenv.New(vtenv.Options{
				MySQLServerVersion: config.DefaultMySQLVersion,
				TruncateErrLen:     tt.truncateErrLen,
			})
			require.NoError(t, err)

			cfg := tabletenv.NewDefaultConfig()
			cfg.SanitizeLogMessages = tt.sanitize
			db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", env)
			defer tsv.StopService()
			defer db.Close()

			defer func() {
				err := logStats.Error
				want := "Uncaught panic for Sql: \"select * from test_table_loooooooooooooooooooooooooooooooooooong\", BindVars: {bv1: \"type:INT64 value:\\\"1111111111\\\"\"bv2: \"type:INT64 value:\\\"2222222222\\\"\"bv3: \"type:INT64 value:\\\"3333333333\\\"\"bv4: \"type:INT64 value:\\\"4444444444\\\"\"}"
				require.Error(t, err)
				assert.Contains(t, err.Error(), want)
				record := logs.Record(t, "Uncaught panic")
				assert.Equal(t, tt.wantQuery, record["query"])
				assert.Equal(t, "panic from TestHandlePanicAndSendLogStatsMessageTruncation", record["panic"])
				assert.Contains(t, record["stack"], "tabletserver_test.go")
				if tt.sanitize {
					for _, literal := range literals {
						assert.NotContains(t, logs.String(), literal)
					}
				}
			}()

			defer tsv.handlePanicAndSendLogStats(longSql, longBv, logStats)
			panic("panic from TestHandlePanicAndSendLogStatsMessageTruncation")
		})
	}
}

func TestQueryAsString(t *testing.T) {
	longSql := "select * from test_table_loooooooooooooooooooooooooooooooooooong"
	longBv := map[string]*querypb.BindVariable{
		"bv1": sqltypes.Int64BindVariable(1111111111),
		"bv2": sqltypes.Int64BindVariable(2222222222),
		"bv3": sqltypes.Int64BindVariable(3333333333),
		"bv4": sqltypes.Int64BindVariable(4444444444),
	}
	parser, err := sqlparser.New(sqlparser.Options{
		MySQLServerVersion: config.DefaultMySQLVersion,
		TruncateErrLen:     32,
	})
	require.NoError(t, err)

	query := queryAsString(longSql, longBv, true, true, parser)
	want := "Sql: \"select * from test_t [TRUNCATED]\", BindVars: {[REDACTED]}"
	assert.Equal(t, want, query)

	query = queryAsString(longSql, longBv, true, false, parser)
	want = "Sql: \"select * from test_table_loooooooooooooooooooooooooooooooooooong\", BindVars: {[REDACTED]}"
	assert.Equal(t, want, query)

	query = queryAsString(longSql, longBv, false, true, parser)
	want = "Sql: \"select * from test_t [TRUNCATED]\", BindVars: {bv1: \"typ [TRUNCATED]"
	assert.Equal(t, want, query)

	query = queryAsString(longSql, longBv, false, false, parser)
	want = "Sql: \"select * from test_table_loooooooooooooooooooooooooooooooooooong\", BindVars: {bv1: \"type:INT64 value:\\\"1111111111\\\"\"bv2: \"type:INT64 value:\\\"2222222222\\\"\"bv3: \"type:INT64 value:\\\"3333333333\\\"\"bv4: \"type:INT64 value:\\\"4444444444\\\"\"}"
	assert.Equal(t, want, query)
}

// testLogState holds the shared mutable state for testLogHandler instances.
// All handlers derived via WithAttrs/WithGroup share the same state so that
// log messages are captured regardless of which derived handler records them.
type testLogState struct {
	mu   sync.Mutex
	logs []string
}

// testLogHandler is a slog.Handler that records log messages for test assertions
// while forwarding them to the original handler. It uses the atomic logger swap
// mechanism in the log package instead of mutating global function pointers,
// which avoids data races with background goroutines that call log functions.
type testLogHandler struct {
	state   *testLogState
	wrapped slog.Handler
}

func (h *testLogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.wrapped.Enabled(ctx, level)
}

func (h *testLogHandler) Handle(ctx context.Context, r slog.Record) error {
	h.state.mu.Lock()
	h.state.logs = append(h.state.logs, r.Message)
	h.state.mu.Unlock()
	return h.wrapped.Handle(ctx, r)
}

func (h *testLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &testLogHandler{state: h.state, wrapped: h.wrapped.WithAttrs(attrs)}
}

func (h *testLogHandler) WithGroup(name string) slog.Handler {
	return &testLogHandler{state: h.state, wrapped: h.wrapped.WithGroup(name)}
}

type testLogger struct {
	state       *testLogState
	savedLogger *slog.Logger
}

func newTestLogger() *testLogger {
	savedLogger := log.SwapLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	state := &testLogState{}
	handler := &testLogHandler{state: state, wrapped: savedLogger.Handler()}
	log.SwapLogger(slog.New(handler))
	return &testLogger{
		state:       state,
		savedLogger: savedLogger,
	}
}

func (tl *testLogger) Close() {
	log.SwapLogger(tl.savedLogger)
}

func (tl *testLogger) getLog(i int) string {
	tl.state.mu.Lock()
	defer tl.state.mu.Unlock()
	if i < len(tl.state.logs) {
		return tl.state.logs[i]
	}
	return fmt.Sprintf("ERROR: log %d/%d does not exist", i, len(tl.state.logs))
}

func (tl *testLogger) getLogs() []string {
	tl.state.mu.Lock()
	defer tl.state.mu.Unlock()
	logs := make([]string, len(tl.state.logs))
	copy(logs, tl.state.logs)
	return logs
}

func TestHandleExecTabletError(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)
	ctx = callerid.NewContext(ctx, nil, callerid.NewImmediateCallerID("zq7user"))
	err := tsv.convertAndLogError(
		ctx,
		"select * from test_table",
		nil,
		vterrors.Errorf(vtrpcpb.Code_INTERNAL, "tablet error"),
		nil,
	)
	require.EqualError(t, err, "tablet error (CallerID: zq7user)")
	record := logs.Record(t, "Request failed")
	assert.Equal(t, "tablet error", record["error"])
	assert.Equal(t, "INTERNAL", record["error_code"])
	assert.Equal(t, "zq7user", record["user"])
	assert.Equal(t, "Sql: \"select * from test_table\", BindVars: {}", record["query"])
}

// TestConvertAndLogErrorLevels checks the level, and the throttled logger, that
// each error code is logged with.
func TestConvertAndLogErrorLevels(t *testing.T) {
	ctx := t.Context()
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", tabletenv.NewDefaultConfig(), memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	saved := logPoolFull
	t.Cleanup(func() { logPoolFull = saved })
	tests := []struct {
		code       vtrpcpb.Code
		wantLevel  string
		wantLogger string
	}{
		{code: vtrpcpb.Code_INTERNAL, wantLevel: "ERROR"},
		{code: vtrpcpb.Code_RESOURCE_EXHAUSTED, wantLevel: "ERROR", wantLogger: "PoolFull"},
		{code: vtrpcpb.Code_ABORTED, wantLevel: "WARN"},
		{code: vtrpcpb.Code_INVALID_ARGUMENT, wantLevel: "INFO"},
		{code: vtrpcpb.Code_DEADLINE_EXCEEDED, wantLevel: "INFO"},
		{code: vtrpcpb.Code_FAILED_PRECONDITION},
		{code: vtrpcpb.Code_ALREADY_EXISTS},
	}
	for _, tt := range tests {
		t.Run(tt.code.String(), func(t *testing.T) {
			logPoolFull = logutil.NewThrottledLogger("PoolFull", time.Minute)
			logs := logtest.Capture(t, slog.LevelInfo)
			_ = tsv.convertAndLogError(ctx, "select 1", nil, vterrors.New(tt.code, "zq7error"), nil)
			if tt.wantLevel == "" {
				assert.Empty(t, logs.Records(t))
				return
			}
			record := logs.Record(t, "Request failed")
			assert.Equal(t, tt.wantLevel, record["level"])
			if tt.wantLogger == "" {
				assert.NotContains(t, record, "logger")
			} else {
				assert.Equal(t, tt.wantLogger, record["logger"])
			}
		})
	}
}

func TestTerseErrors(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TerseErrors = true
	cfg.SanitizeLogMessages = false
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)

	sql := "select * from test_table where xyz = :vtg1 order by abc desc"
	sqlErr := sqlerror.NewSQLError(10, "HY000", "sensitive message")
	sqlErr.Query = "select * from test_table where xyz = 'this is kinda long eh'"
	err := tsv.convertAndLogError(
		ctx,
		sql,
		map[string]*querypb.BindVariable{"vtg1": sqltypes.StringBindVariable("this is kinda long eh")},
		sqlErr,
		nil,
	)

	// The client error message should be redacted (made terse)
	wantErr := "(errno 10) (sqlstate HY000): Sql: \"select * from test_table where xyz = :vtg1 order by abc desc\", BindVars: {[REDACTED]}"
	require.EqualErrorf(t, err, wantErr, "error got '%v', want '%s'", err, wantErr)

	// But the logged query should NOT be, and the MySQL error is not logged at all
	record := logs.Record(t, "Request failed")
	assert.Equal(t, "Sql: \"select * from test_table where xyz = :vtg1 order by abc desc\", BindVars: {vtg1: \"type:VARCHAR value:\\\"this is kinda long eh\\\"\"}", record["query"])
	assert.EqualValues(t, 10, record["mysql_errno"])
	assert.NotContains(t, record, "errno")
	assert.Equal(t, "HY000", record["sql_state"])
	assert.Equal(t, "UNKNOWN", record["error_code"])
	assert.NotContains(t, record, "error")
	assert.NotContains(t, logs.String(), "sensitive message")
}

func TestSanitizeLogMessages(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TerseErrors = false
	cfg.SanitizeLogMessages = true
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)

	sql := "select * from test_table where xyz = :vtg1 order by abc desc"
	sqlErr := sqlerror.NewSQLError(10, "HY000", "sensitive message")
	sqlErr.Query = "select * from test_table where xyz = 'this is pretty rad my doo, getting swole'"
	err := tsv.convertAndLogError(
		ctx,
		sql,
		map[string]*querypb.BindVariable{"vtg1": sqltypes.StringBindVariable("this is pretty rad my doo, getting swole")},
		sqlErr,
		nil,
	)

	// Error is not sanitized, nor truncated
	wantErr := "sensitive message (errno 10) (sqlstate HY000): Sql: \"select * from test_table where xyz = :vtg1 order by abc desc\", BindVars: {vtg1: \"type:VARCHAR value:\\\"this is pretty rad my doo, getting swole\\\"\"}"
	require.EqualErrorf(t, err, wantErr, "error got '%v', want '%s'", err, wantErr)

	// But the logged query is sanitized, and the error doesn't carry the query
	record := logs.Record(t, "Request failed")
	assert.Equal(t, "sensitive message", record["error"])
	assert.EqualValues(t, 10, record["mysql_errno"])
	assert.NotContains(t, record, "errno")
	assert.Equal(t, "Sql: \"select * from test_table where xyz = :vtg1 order by abc desc\", BindVars: {[REDACTED]}", record["query"])
	assert.NotContains(t, logs.String(), "getting swole")
}

func TestTerseErrorsNonSQLError(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TerseErrors = true
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)
	err := tsv.convertAndLogError(
		ctx,
		"select * from test_table",
		nil,
		vterrors.Errorf(vtrpcpb.Code_INTERNAL, "tablet error"),
		nil,
	)
	want := "tablet error"
	require.Error(t, err)
	assert.Contains(t, err.Error(), want)
	want = "Sql: \"select * from test_table\", BindVars: {}"
	assert.Equal(t, want, logs.Record(t, "Request failed")["query"])
}

func TestSanitizeLogMessagesNonSQLError(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TerseErrors = false
	cfg.SanitizeLogMessages = true
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)
	err := tsv.convertAndLogError(
		ctx,
		"select * from test_table where a = :a",
		map[string]*querypb.BindVariable{"a": sqltypes.Int64BindVariable(5)},
		vterrors.Errorf(vtrpcpb.Code_INTERNAL, "tablet error"),
		nil,
	)
	want := "tablet error"
	require.Error(t, err)
	assert.Contains(t, err.Error(), want)
	want = "Sql: \"select * from test_table where a = :a\", BindVars: {[REDACTED]}"
	assert.Equal(t, want, logs.Record(t, "Request failed")["query"])
}

func TestSanitizeMessagesBindVars(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TerseErrors = true
	cfg.SanitizeLogMessages = true
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)

	sqlErr := sqlerror.NewSQLError(10, "HY000", "sensitive message")
	sqlErr.Query = "select * from test_table where a = 1"

	err := tsv.convertAndLogError(
		ctx,
		"select * from test_table where a = :a",
		map[string]*querypb.BindVariable{"a": sqltypes.Int64BindVariable(1)},
		sqlErr,
		nil,
	)
	wantErr := "(errno 10) (sqlstate HY000): Sql: \"select * from test_table where a = :a\", BindVars: {[REDACTED]}"
	require.EqualErrorf(t, err, wantErr, "error got '%v', want '%s'", err, wantErr)

	record := logs.Record(t, "Request failed")
	assert.Equal(t, "Sql: \"select * from test_table where a = :a\", BindVars: {[REDACTED]}", record["query"])
	assert.NotContains(t, record, "error")
}

func TestSanitizeMessagesNoBindVars(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TerseErrors = true
	cfg.SanitizeLogMessages = true
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)
	err := tsv.convertAndLogError(ctx, "", nil, vterrors.Errorf(vtrpcpb.Code_DEADLINE_EXCEEDED, "sensitive message"), nil)
	want := "sensitive message"
	require.Error(t, err)
	assert.Contains(t, err.Error(), want)
	want = "Sql: \"\", BindVars: {}"
	assert.Equal(t, want, logs.Record(t, "Request failed")["query"])
}

func TestTruncateErrorLen(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TruncateErrorLen = 32
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)
	err := tsv.convertAndLogError(
		ctx,
		"select 42 from dual",
		nil,
		vterrors.Errorf(vtrpcpb.Code_INTERNAL, "Looooooooooooooooooooooooooooooooong error"),
		nil,
	)
	want := "Looooooooooooooooooo [TRUNCATED]"
	require.Error(t, err)
	assert.Equal(t, want, err.Error())
	want = "Sql: \"select 42 from dual\", BindVars: {}"
	assert.Equal(t, want, logs.Record(t, "Request failed")["query"])
}

func TestTruncateMessages(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TerseErrors = false
	// Sanitize the log messages, which means that the bind vars are omitted
	cfg.SanitizeLogMessages = true
	env, err := vtenv.New(vtenv.Options{
		MySQLServerVersion: config.DefaultMySQLVersion,
		TruncateErrLen:     52,
	})
	require.NoError(t, err)
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, env, "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)

	sql := "select * from test_table where xyz = :vtg1 order by abc desc"
	sqlErr := sqlerror.NewSQLError(10, "HY000", "sensitive message")
	sqlErr.Query = "select * from test_table where xyz = 'this is kinda long eh'"
	err = tsv.convertAndLogError(
		ctx,
		sql,
		map[string]*querypb.BindVariable{"vtg1": sqltypes.StringBindVariable("this is kinda long eh")},
		sqlErr,
		nil,
	)

	// Error not truncated
	wantErr := "sensitive message (errno 10) (sqlstate HY000): Sql: \"select * from test_table where xyz = :vtg1 order by abc desc\", BindVars: {vtg1: \"type:VARCHAR value:\\\"this is kinda long eh\\\"\"}"
	require.EqualErrorf(t, err, wantErr, "error got '%v', want '%s'", err, wantErr)

	// but log *is* truncated, and sanitized
	records := logs.Records(t)
	require.Len(t, records, 1)
	assert.Equal(t, "Sql: \"select * from test_table where xyz = :vt [TRUNCATED]\", BindVars: {[REDACTED]}", records[0]["query"])

	env.Parser().SetTruncateErrLen(140)
	err = tsv.convertAndLogError(
		ctx,
		sql,
		map[string]*querypb.BindVariable{"vtg1": sqltypes.StringBindVariable("this is kinda long eh")},
		sqlErr,
		nil,
	)

	// Error not truncated
	wantErr = "sensitive message (errno 10) (sqlstate HY000): Sql: \"select * from test_table where xyz = :vtg1 order by abc desc\", BindVars: {vtg1: \"type:VARCHAR value:\\\"this is kinda long eh\\\"\"}"
	require.EqualErrorf(t, err, wantErr, "error got '%v', want '%s'", err, wantErr)

	// Log not truncated, since our limit is large enough now, but it is still sanitized
	records = logs.Records(t)
	require.Len(t, records, 2)
	assert.Equal(t, "Sql: \"select * from test_table where xyz = :vtg1 order by abc desc\", BindVars: {[REDACTED]}", records[1]["query"])
}

func TestTerseErrorsIgnoreFailoverInProgress(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.TerseErrors = true
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	logs := logtest.Capture(t, slog.LevelInfo)
	err := tsv.convertAndLogError(
		ctx, "select * from test_table where id = :a",
		map[string]*querypb.BindVariable{"a": sqltypes.Int64BindVariable(1)},
		sqlerror.NewSQLError(1227, sqlerror.SSClientError, "failover in progress"),
		nil,
	)
	got, want := err.Error(), "failover in progress (errno 1227) (sqlstate 42000)"
	require.Truef(t, strings.HasPrefix(got, want), "'failover in progress' text must never be stripped: got = %v, want = %v", got, want)

	// errors during failover aren't logged at all
	require.Empty(t, logs.Records(t), "unexpected error log during failover")
}

var aclJSON1 = `{
  "table_groups": [
    {
      "name": "group01",
      "table_names_or_prefixes": ["test_table1"],
      "readers": ["vt1"],
      "writers": ["vt1"]
    }
  ]
}`

var aclJSON2 = `{
  "table_groups": [
    {
      "name": "group02",
      "table_names_or_prefixes": ["test_table2"],
      "readers": ["vt2"],
      "admins": ["vt2"]
    }
  ]
}`

var aclJSONOverlapError = `{
	"table_groups": [
	  {
		"name": "group02",
		"table_names_or_prefixes": ["test_table2", "test_table2"],
		"readers": ["vt2"],
		"admins": ["vt2"]
	  }
	]
  }`

func TestACLHUP(t *testing.T) {
	ctx := t.Context()
	tableacl.Register("simpleacl", &simpleacl.Factory{})
	cfg := tabletenv.NewDefaultConfig()
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)

	f, err := os.CreateTemp("", "tableacl")
	require.NoError(t, err)
	defer os.Remove(f.Name())

	// We need to confirm this ACL JSON is broken first, for later use.
	_, err = io.WriteString(f, aclJSONOverlapError)
	require.NoError(t, err)
	err = f.Close()
	require.NoError(t, err)
	err = tsv.InitACL(f.Name(), 0)
	require.Error(t, err)

	f, err = os.Create(f.Name())
	require.NoError(t, err)
	_, err = io.WriteString(f, aclJSON1)
	require.NoError(t, err)
	err = f.Close()
	require.NoError(t, err)

	err = tsv.InitACL(f.Name(), 0)
	require.NoError(t, err)

	groups1 := tableacl.GetCurrentConfig().TableGroups
	name1 := groups1[0].GetName()
	require.Equalf(t, "group01", name1, "Expected name 'group01', got '%s'", name1)

	f, err = os.Create(f.Name())
	require.NoError(t, err)
	_, err = io.WriteString(f, aclJSON2)
	require.NoError(t, err)

	syscall.Kill(syscall.Getpid(), syscall.SIGHUP)
	time.Sleep(100 * time.Millisecond) // wait for signal handler

	test_loaded_acl := func() {
		groups2 := tableacl.GetCurrentConfig().TableGroups
		require.Lenf(t, groups2, 1, "Expected only one table group")
		group2 := groups2[0]
		name2 := group2.GetName()
		require.Equalf(t, "group02", name2, "Expected name 'group02', got '%s'", name2)
		require.NotNilf(t, group2.GetAdmins(), "Expected 'admins' to exist, but it didn't")
		require.Nilf(t, group2.GetWriters(), "Expected 'writers' to not exist, got '%s'", group2.GetWriters())
	}

	test_loaded_acl()

	// Now try to reload an invalid ACL and see if we are still operating with the same ACL config as before.

	f, err = os.Create(f.Name())
	require.NoError(t, err)
	_, err = io.WriteString(f, aclJSONOverlapError)
	require.NoError(t, err)

	syscall.Kill(syscall.Getpid(), syscall.SIGHUP)
	time.Sleep(100 * time.Millisecond) // wait for signal handler

	test_loaded_acl()
}

func TestConfigChanges(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	newSize := 10
	newDuration := time.Duration(10 * time.Millisecond)

	err := tsv.SetPoolSize(t.Context(), newSize)
	require.NoError(t, err)

	val := tsv.PoolSize()
	assert.Equalf(t, newSize, val, "PoolSize: %d, want %d", val, newSize)
	valCap := int(tsv.qe.conns.Capacity())
	assert.Equalf(t, newSize, valCap, "tsv.qe.connPool.Capacity: %d, want %d", valCap, newSize)

	err = tsv.SetStreamPoolSize(t.Context(), newSize)
	require.NoError(t, err)

	val = tsv.StreamPoolSize()
	assert.Equalf(t, newSize, val, "StreamPoolSize: %d, want %d", val, newSize)
	valCap = int(tsv.qe.streamConns.Capacity())
	assert.Equalf(t, newSize, valCap, "tsv.qe.streamConnPool.Capacity: %d, want %d", valCap, newSize)

	err = tsv.SetTxPoolSize(t.Context(), newSize)
	require.NoError(t, err)

	val = tsv.TxPoolSize()
	assert.Equalf(t, newSize, val, "TxPoolSize: %d, want %d", val, newSize)
	valCap = int(tsv.te.txPool.scp.Capacity())
	assert.Equalf(t, newSize, valCap, "tsv.te.txPool.pool.Capacity: %d, want %d", valCap, newSize)

	tsv.Config().SetTxTimeoutForWorkload(newDuration, querypb.ExecuteOptions_OLTP)
	valDur := tsv.Config().TxTimeoutForWorkload(querypb.ExecuteOptions_OLTP)
	assert.Equalf(t, newDuration, valDur, "tsv.TxTimeout: %v, want %v", valDur, newDuration)
	valDur = tsv.te.txPool.env.Config().TxTimeoutForWorkload(querypb.ExecuteOptions_OLTP)
	assert.Equalf(t, newDuration, valDur, "tsv.te.Pool().Timeout: %v, want %v", valDur, newDuration)

	tsv.SetMaxResultSize(newSize)
	val = tsv.MaxResultSize()
	assert.Equalf(t, newSize, val, "MaxResultSize: %d, want %d", val, newSize)
	val = int(tsv.qe.maxResultSize.Load())
	assert.Equalf(t, newSize, val, "tsv.qe.maxResultSize.Get: %d, want %d", val, newSize)

	tsv.SetWarnResultSize(newSize)
	val = tsv.WarnResultSize()
	assert.Equalf(t, newSize, val, "WarnResultSize: %d, want %d", val, newSize)
	val = int(tsv.qe.warnResultSize.Load())
	assert.Equalf(t, newSize, val, "tsv.qe.warnResultSize.Get: %d, want %d", val, newSize)
}

func TestReserveBeginExecute(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	db.AddQueryPattern("set @@sql_mode = ''", &sqltypes.Result{})

	state, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, nil, nil, "set @@sql_mode = ''", nil, nil)
	require.NoError(t, err)

	assert.Positive(t, state.TransactionID, "transactionID")
	assert.Equal(t, state.TransactionID, state.ReservedID, "reservedID should equal transactionID")
	expected := []string{
		"begin",
		"set @@sql_mode = ''",
	}
	splitOutput := strings.Split(db.QueryLog(), ";")
	for _, exp := range expected {
		assert.Contains(t, splitOutput, exp, "expected queries to run")
	}

	// A temp-table DDL inside a transaction probes and captures too: the
	// probe precedes the DDL, so even here — where a probe timeout always
	// costs the whole connection — a lost connection surfaces as the DDL's
	// error, and a first-temp-DDL-in-transaction connection is not left tied
	// to the mutable global mirror after commit.
	db.AddQueryPattern("create temporary table .*", &sqltypes.Result{})
	db.AddQuery("select @@session.wait_timeout", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@session.wait_timeout", "int64"),
		"54321",
	))
	_, err = tsv.Execute(ctx, nil, &target, "create temporary table temp_t(id int)", nil, state.TransactionID, state.ReservedID, nil)
	require.NoError(t, err)
	conn, err := tsv.te.txPool.GetAndLock(ctx, state.ReservedID, "for test")
	require.NoError(t, err)
	assert.True(t, conn.holdsTempTables, "a temp-table DDL must mark the connection")
	assert.Equal(t, 54321*time.Second, conn.sessionWaitTimeout,
		"the first temp-table DDL must capture the session wait_timeout inside a transaction too")
	conn.Unlock()

	err = tsv.Release(ctx, &target, state.TransactionID, state.ReservedID)
	require.NoError(t, err)
}

func TestReserveExecute_WithoutTx(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern("set sql_mode = ''", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	state, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
	require.NoError(t, err)
	assert.NotEqual(t, int64(0), state.ReservedID, "reservedID should not be zero")
	expected := []string{
		"set sql_mode = ''",
	}
	splitOutput := strings.Split(db.QueryLog(), ";")
	for _, exp := range expected {
		assert.Contains(t, splitOutput, exp, "expected queries to run")
	}

	// A temporary-table DDL executed on the reserved connection marks it as
	// holding temp tables — and counts it on the unmanaged temp-table gauge.
	// The mark is sticky: a DROP TEMPORARY TABLE does not unmark it (net-zero
	// tracking would require statement bookkeeping the tablet doesn't have; a
	// stale mark only costs a longer idle grace).
	db.AddQueryPattern("create temporary table .*", &sqltypes.Result{})
	db.AddQueryPattern("drop temporary table .*", &sqltypes.Result{})
	db.AddQuery("select @@session.wait_timeout", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@session.wait_timeout", "int64"),
		"12345",
	))
	_, err = tsv.Execute(ctx, nil, &target, "create temporary table temp_t(id int)", nil, 0, state.ReservedID, nil)
	require.NoError(t, err)
	conn, err := tsv.te.txPool.GetAndLock(ctx, state.ReservedID, "for test")
	require.NoError(t, err)
	assert.True(t, conn.holdsTempTables, "a temp-table DDL must mark the connection")
	assert.False(t, conn.keepAliveManaged)
	// Auto mode captures the connection's own @@session.wait_timeout — the
	// deadline mysqld actually enforces on it — when the first temp DDL runs.
	assert.Equal(t, 12345*time.Second, conn.sessionWaitTimeout,
		"the first temp-table DDL must capture the connection's session wait_timeout")
	conn.Unlock()

	// Ordering is load-bearing: the probe must precede the DDL, so that a
	// probe that costs the connection fails the DDL visibly instead of
	// destroying the temp table after the DDL already reported success.
	probeIdx := strings.Index(db.QueryLog(), "select @@session.wait_timeout")
	ddlIdx := strings.Index(db.QueryLog(), "create temporary table")
	require.NotEqual(t, -1, probeIdx, "the probe must run")
	require.NotEqual(t, -1, ddlIdx, "the DDL must run")
	assert.Less(t, probeIdx, ddlIdx, "the wait_timeout probe must run before the temp-table DDL")
	assert.EqualValues(t, 1, tsv.te.txPool.scp.tempTableUnmanaged.Load(), "the marked, unmanaged connection must be on the gauge")

	_, err = tsv.Execute(ctx, nil, &target, "drop temporary table temp_t", nil, 0, state.ReservedID, nil)
	require.NoError(t, err)
	conn, err = tsv.te.txPool.GetAndLock(ctx, state.ReservedID, "for test")
	require.NoError(t, err)
	assert.True(t, conn.holdsTempTables, "DROP TEMPORARY TABLE must not unmark the connection")
	conn.Unlock()

	// The probe runs once per connection: the second temp-table DDL (the
	// drop) must not incur another mysqld round trip.
	assert.Equal(t, 1, strings.Count(db.QueryLog(), "select @@session.wait_timeout"),
		"the session wait_timeout probe must run at most once per connection")

	// A keepalive touch marks the connection keepalive-managed, taking it off
	// the unmanaged temp-table gauge.
	require.NoError(t, tsv.te.txPool.KeepAliveReserved(state.ReservedID))
	assert.Zero(t, tsv.te.txPool.scp.tempTableUnmanaged.Load(), "a keepalive-managed connection must leave the gauge")

	err = tsv.Release(ctx, &target, 0, state.ReservedID)
	require.NoError(t, err)

	// The probe respects request cancellation: it precedes the DDL, so no
	// user-visible state exists yet and there is nothing to shield from the
	// client's own cancellation — an already-canceled request must not send
	// the hidden probe to MySQL at all, must capture nothing, and must leave
	// the connection intact; the DDL itself returns the cancellation.
	state, _, err = tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
	require.NoError(t, err)
	conn, err = tsv.te.txPool.GetAndLock(ctx, state.ReservedID, "for test")
	require.NoError(t, err)
	require.Zero(t, conn.sessionWaitTimeout, "fresh connection must have no captured wait_timeout yet")
	probesBefore := strings.Count(db.QueryLog(), "select @@session.wait_timeout")
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	qre := &QueryExecutor{ctx: canceledCtx, tsv: tsv}
	qre.captureSessionWaitTimeout(conn)
	assert.Equal(t, probesBefore, strings.Count(db.QueryLog(), "select @@session.wait_timeout"),
		"a canceled request must not send the wait_timeout probe to MySQL")
	assert.Zero(t, conn.sessionWaitTimeout, "no capture under a canceled request")
	assert.False(t, conn.IsClosed(), "a canceled request's skipped probe must leave the connection intact")
	conn.Unlock()
	ddlsBefore := strings.Count(db.QueryLog(), "create temporary table")
	_, err = tsv.Execute(canceledCtx, nil, &target, "create temporary table temp_t(id int)", nil, 0, state.ReservedID, nil)
	require.Error(t, err, "a canceled request's temp-table DDL must return the cancellation")
	assert.Equal(t, ddlsBefore, strings.Count(db.QueryLog(), "create temporary table"),
		"a canceled request's DDL must not reach MySQL")
	assert.Equal(t, probesBefore, strings.Count(db.QueryLog(), "select @@session.wait_timeout"),
		"a canceled request's DDL must not probe either")
	err = tsv.Release(ctx, &target, 0, state.ReservedID)
	require.NoError(t, err)

	// A benign probe failure must not fail the DDL: with the probe query
	// erroring, the temp table is still created and capture falls back to
	// the pool's global mirror (no value recorded, retried on the next
	// temp-table DDL).
	db.DeleteQuery("select @@session.wait_timeout")
	state, _, err = tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
	require.NoError(t, err)
	_, err = tsv.Execute(ctx, nil, &target, "create temporary table temp_t(id int)", nil, 0, state.ReservedID, nil)
	require.NoError(t, err, "a failed wait_timeout probe must not fail the temp-table DDL")
	conn, err = tsv.te.txPool.GetAndLock(ctx, state.ReservedID, "for test")
	require.NoError(t, err)
	assert.True(t, conn.holdsTempTables, "the DDL must still mark the connection")
	assert.Zero(t, conn.sessionWaitTimeout, "no capture on a failed probe")
	conn.Unlock()
	err = tsv.Release(ctx, &target, 0, state.ReservedID)
	require.NoError(t, err)
}

// TestTempTableDropOnlyDoesNotMark pins that DROP TEMPORARY TABLE neither
// marks the connection as holding temp tables nor probes wait_timeout: only a
// CREATE does, matching vtgate, which marks the session on CREATE only. A
// drop-only reserved session (DROP TEMPORARY TABLE IF EXISTS, then abandoned)
// must be reclaimed on the normal timer, not held for the wait_timeout one.
func TestTempTableDropOnlyDoesNotMark(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern("set sql_mode = ''", &sqltypes.Result{})
	db.AddQueryPattern("drop temporary table .*", &sqltypes.Result{})
	db.AddQuery("select @@session.wait_timeout", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@session.wait_timeout", "int64"),
		"12345",
	))
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	state, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
	require.NoError(t, err)
	defer func() { _ = tsv.Release(ctx, &target, 0, state.ReservedID) }()

	_, err = tsv.Execute(ctx, nil, &target, "drop temporary table if exists temp_t", nil, 0, state.ReservedID, nil)
	require.NoError(t, err)
	conn, err := tsv.te.txPool.GetAndLock(ctx, state.ReservedID, "for test")
	require.NoError(t, err)
	assert.False(t, conn.holdsTempTables, "a DROP must not mark the connection")
	assert.Zero(t, conn.sessionWaitTimeout, "a DROP must not capture wait_timeout")
	conn.Unlock()
	assert.NotContains(t, db.QueryLog(), "select @@session.wait_timeout", "a DROP must not probe")
	assert.Zero(t, tsv.te.txPool.scp.tempTableUnmanaged.Load(), "a drop-only connection must stay off the gauge")
}

// TestTempTableDropWithoutReservation pins that DROP TEMPORARY TABLE runs on
// a session without a reserved connection: vtgate does not reserve for a
// drop, so the tablet must accept it and let MySQL answer as it would for a
// session holding no temporary tables (a no-op for IF EXISTS).
func TestTempTableDropWithoutReservation(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()
	db.AddQueryPattern("drop temporary table .*", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	_, err := tsv.Execute(ctx, nil, &target, "drop temporary table if exists temp_t", nil, 0, 0, nil)
	require.NoError(t, err, "a drop-only session must not be required to reserve a connection")
	assert.Contains(t, db.QueryLog(), "drop temporary table if exists temp_t")
}

// TestTempTableSessionWaitTimeoutFollowsSet pins that the captured
// @@session.wait_timeout follows a later SET wait_timeout run as a query on
// the reserved connection (how vtgate pushes a session variable to existing
// reservations). A stale capture would let the tablet reclaim the connection
// at the old deadline, or outlive mysqld's new one. Connection settings need
// no such refresh: they are applied on a fresh reservation before any DDL
// can capture, and a connection holding a capture is already reserved.
func TestTempTableSessionWaitTimeoutFollowsSet(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	db.AddQueryPattern("set sql_mode = ''", &sqltypes.Result{})
	db.AddQueryPattern("set @@sql_mode = ''", &sqltypes.Result{})
	db.AddQueryPattern("set wait_timeout = .*", &sqltypes.Result{})
	db.AddQueryPattern("create temporary table .*", &sqltypes.Result{})
	probeAnswers := func(seconds string) {
		db.AddQuery("select @@session.wait_timeout", sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("@@session.wait_timeout", "int64"), seconds))
	}
	captured := func(reservedID int64) time.Duration {
		conn, err := tsv.te.txPool.GetAndLock(ctx, reservedID, "for test")
		require.NoError(t, err)
		defer conn.Unlock()
		return conn.sessionWaitTimeout
	}

	probeAnswers("28800")
	state, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
	require.NoError(t, err)
	defer func() { _ = tsv.Release(ctx, &target, 0, state.ReservedID) }()
	_, err = tsv.Execute(ctx, nil, &target, "create temporary table temp_t(id int)", nil, 0, state.ReservedID, nil)
	require.NoError(t, err)
	require.Equal(t, 28800*time.Second, captured(state.ReservedID))

	probeAnswers("60")
	_, err = tsv.Execute(ctx, nil, &target, "set wait_timeout = 60", nil, 0, state.ReservedID, nil)
	require.NoError(t, err)
	assert.Equal(t, 60*time.Second, captured(state.ReservedID), "a SET wait_timeout on the connection must refresh the capture")

	// A SET of an unrelated variable must not re-probe.
	probes := strings.Count(db.QueryLog(), "select @@session.wait_timeout")
	_, err = tsv.Execute(ctx, nil, &target, "set @@sql_mode = ''", nil, 0, state.ReservedID, nil)
	require.NoError(t, err)
	assert.Equal(t, probes, strings.Count(db.QueryLog(), "select @@session.wait_timeout"), "an unrelated SET must not re-probe")
}

// TestTempTableIdleTimeoutAutoWaitTimeout verifies the temp-table idle
// timeout's auto mode (-1, the default): the tablet mirrors its own mysqld's
// @@global.wait_timeout, read via the dba pool when the query service opens
// and re-read on the schema-reload cadence so a runtime SET GLOBAL converges.
// The notifier only triggers the read — it runs in the background, off the
// schema engine's locks, with triggers dropped while one is in flight. A
// failed read logs a warning and retains the last successfully read value,
// so a transient error cannot snap existing temp-table connections back to
// the much shorter pre-feature timer.
func TestTempTableIdleTimeoutAutoWaitTimeout(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	waitTimeout := func() time.Duration { return tsv.te.txPool.scp.MysqlWaitTimeout() }
	refreshDone := func() bool { return !tsv.qe.mysqlWaitTimeoutRefreshInFlight.Load() }

	// Read triggered at query-service open (the fake serves 28800, mysqld's
	// default); it lands asynchronously.
	require.Eventually(t, func() bool { return waitTimeout() == 28800*time.Second },
		30*time.Second, 10*time.Millisecond, "the open-triggered read must publish")

	// A runtime SET GLOBAL wait_timeout converges on the schema-reload path:
	// every reload broadcast triggers a background re-read.
	db.AddQuery("select @@global.wait_timeout", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@global.wait_timeout", "int64"),
		"600",
	))
	tsv.se.BroadcastForTesting(nil, nil, nil, false)
	require.Eventually(t, func() bool { return waitTimeout() == 600*time.Second },
		30*time.Second, 10*time.Millisecond, "a reload-triggered read must converge")

	// A trigger arriving while a read is in flight is dropped, not queued:
	// with the read blocked, a second broadcast must not produce a second
	// query — releasing the read would otherwise run the queued one.
	var reads atomic.Int32
	releaseRead := make(chan struct{})
	db.SetBeforeFunc("select @@global.wait_timeout", func() {
		reads.Add(1)
		<-releaseRead
	})
	tsv.se.BroadcastForTesting(nil, nil, nil, false)
	require.Eventually(t, func() bool { return reads.Load() == 1 },
		30*time.Second, 10*time.Millisecond, "the first trigger must start a read")
	tsv.se.BroadcastForTesting(nil, nil, nil, false)
	require.False(t, refreshDone(), "the blocked read must still hold the in-flight guard")
	close(releaseRead)
	db.SetBeforeFunc("select @@global.wait_timeout", nil)
	require.Eventually(t, refreshDone, 30*time.Second, 10*time.Millisecond)
	assert.EqualValues(t, 1, reads.Load(), "a trigger during an in-flight read must be dropped")

	// A failed read retains the last successfully read value: a transient
	// error must not move existing temp-table connections back to the much
	// shorter normal timer. The guard clearing after the broadcast proves
	// the failed attempt ran before the retention assertion.
	db.DeleteQuery("select @@global.wait_timeout")
	tsv.se.BroadcastForTesting(nil, nil, nil, false)
	require.Eventually(t, refreshDone, 30*time.Second, 10*time.Millisecond)
	require.Equal(t, 600*time.Second, waitTimeout())

	// The next successful read converges again.
	db.AddQuery("select @@global.wait_timeout", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@global.wait_timeout", "int64"),
		"28800",
	))
	tsv.se.BroadcastForTesting(nil, nil, nil, false)
	require.Eventually(t, func() bool { return waitTimeout() == 28800*time.Second },
		30*time.Second, 10*time.Millisecond)
}

// A connection a SET ran on is discarded when it is released, rather than
// recycled into the pool under settings its MySQL session no longer matches, and
// the pool opens a replacement. The SET reaches the connection through the
// buffered and the streaming path alike.
func TestInBandSetDiscardsTheConnectionOnRelease(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		t.Run(fmt.Sprintf("streaming=%t", streaming), func(t *testing.T) {
			ctx := t.Context()
			db, tsv := setupTabletServerTest(t, ctx, "")
			t.Cleanup(db.Close)
			t.Cleanup(tsv.StopService)

			db.AddQueryPattern(`set .*sql_safe_updates.*`, &sqltypes.Result{})
			db.AddQueryPattern(`set .*sql_select_limit.*`, &sqltypes.Result{})
			db.AddQueryPattern(`select 1 from dual.*`, &sqltypes.Result{})
			target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
			settings := []string{"set sql_safe_updates = 1"}

			beginState, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, settings, nil, "select 1 from dual", nil, &querypb.ExecuteOptions{})
			require.NoError(t, err)
			require.Equal(t, int64(0), beginState.ReservedID, "a settings-pool transaction is not a true reservation")
			txConns := db.QueryConnIDs("set sql_safe_updates = 1")
			require.Len(t, txConns, 1)
			if streaming {
				_, err = tsv.ReserveStreamExecute(ctx, nil, &target, settings, "set sql_select_limit = 10", nil, beginState.TransactionID, &querypb.ExecuteOptions{}, func(*sqltypes.Result) error { return nil })
			} else {
				_, _, err = tsv.ReserveExecute(ctx, nil, &target, settings, "set sql_select_limit = 10", nil, beginState.TransactionID, &querypb.ExecuteOptions{})
			}
			require.NoError(t, err)
			_, err = tsv.Commit(ctx, &target, beginState.TransactionID)
			require.NoError(t, err)
			assert.Equal(t, int64(1), tsv.te.txPool.scp.conns.Metrics.DiscardedByCallerCount(), "the pool counts the connection discarded at commit")
			require.Eventually(t, func() bool { return !db.IsConnectionOpen(txConns[0]) },
				30*time.Second, 10*time.Millisecond, "the connection a SET ran on must be closed")
		})
	}
}

// A SET that fails may still have changed the connection's session, by an
// assignment that took effect before a later one failed or by a failure that
// leaves its outcome unknown, so the connection is discarded when it is
// released just as after a SET that succeeded.
func TestFailedInBandSetDiscardsTheConnectionOnRelease(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	t.Cleanup(db.Close)
	t.Cleanup(tsv.StopService)

	db.AddQuery("set sql_safe_updates = 1", &sqltypes.Result{})
	db.AddQueryPattern(`select 1 from dual.*`, &sqltypes.Result{})
	db.AddRejectedQuery("set sql_select_limit = 10, time_zone = 'bogus'", sqlerror.NewSQLError(sqlerror.ERUnknownTimeZone, sqlerror.SSUnknownSQLState, "Unknown or incorrect time zone: 'bogus'"))
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	settings := []string{"set sql_safe_updates = 1"}

	beginState, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, settings, nil, "select 1 from dual", nil, &querypb.ExecuteOptions{})
	require.NoError(t, err)
	txConns := db.QueryConnIDs("set sql_safe_updates = 1")
	require.Len(t, txConns, 1)
	_, _, err = tsv.ReserveExecute(ctx, nil, &target, settings, "set sql_select_limit = 10, time_zone = 'bogus'", nil, beginState.TransactionID, &querypb.ExecuteOptions{})
	require.ErrorContains(t, err, "Unknown or incorrect time zone")
	_, err = tsv.Commit(ctx, &target, beginState.TransactionID)
	require.NoError(t, err)
	assert.Equal(t, int64(1), tsv.te.txPool.scp.conns.Metrics.DiscardedByCallerCount(), "the pool counts the connection discarded at commit")
	require.Eventually(t, func() bool { return !db.IsConnectionOpen(txConns[0]) },
		30*time.Second, 10*time.Millisecond, "the connection a failed SET ran on must be closed")
}

// A post-begin query runs on the transaction's connection under the same rule
// as any other statement: a SET needs a reserved connection or settings that
// carry it, so it cannot leave its change on a pooled connection.
func TestPostBeginSetNeedsReservedConnection(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	t.Cleanup(db.Close)
	t.Cleanup(tsv.StopService)

	db.AddQueryPattern(`set .*sql_select_limit.*`, &sqltypes.Result{})
	db.AddQueryPattern(`select 1 from dual.*`, &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	state, _, err := tsv.BeginExecute(ctx, nil, &target, []string{"set sql_select_limit = 10"}, "select 1 from dual", nil, 0, &querypb.ExecuteOptions{})
	require.ErrorContains(t, err, "not allowed without reserved connection")
	assert.Zero(t, db.GetQueryCalledNum("set sql_select_limit = 10"), "the SET must not run")
	if state.TransactionID != 0 {
		_, _ = tsv.Rollback(ctx, &target, state.TransactionID)
	}
}

// A setting applied on a connection that already carries another one is
// applied on top of it: the old one's variables the new one does not assign
// stay in effect, and one it assigns can keep part of its old value
// (optimizer_switch merges the flags an assignment names into the current
// ones). The connection is discarded when it is released rather than recycled
// under the new setting, also when the new setting assigns every variable the
// old one did, as VTGate's settings do when a session changes a variable a
// SET_VAR hint can carry mid-transaction.
func TestSettingSwitchDiscardsTheConnectionOnRelease(t *testing.T) {
	for _, tc := range []struct {
		name, applyNew string
	}{
		{name: "other variables", applyNew: "set sql_select_limit = 10"},
		{name: "every old variable", applyNew: "set sql_safe_updates = 0, sql_select_limit = 10"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, tsv := setupTabletServerTest(t, ctx, "")
			t.Cleanup(db.Close)
			t.Cleanup(tsv.StopService)

			const applyOld = "set sql_safe_updates = 1"
			db.AddQuery(applyOld, &sqltypes.Result{})
			db.AddQuery(tc.applyNew, &sqltypes.Result{})
			db.AddQueryPattern(`select 1 from dual.*`, &sqltypes.Result{})
			target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

			beginState, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, []string{applyOld}, nil, "select 1 from dual", nil, &querypb.ExecuteOptions{})
			require.NoError(t, err)
			require.Equal(t, int64(0), beginState.ReservedID)
			txConns := db.QueryConnIDs(applyOld)
			require.Len(t, txConns, 1)
			_, _, err = tsv.ReserveExecute(ctx, nil, &target, []string{tc.applyNew}, "select 1 from dual", nil, beginState.TransactionID, &querypb.ExecuteOptions{})
			require.NoError(t, err)
			_, err = tsv.Commit(ctx, &target, beginState.TransactionID)
			require.NoError(t, err)
			assert.Equal(t, int64(1), tsv.te.txPool.scp.conns.Metrics.DiscardedByCallerCount(), "the pool counts the connection discarded at commit")
			require.Eventually(t, func() bool { return !db.IsConnectionOpen(txConns[0]) },
				30*time.Second, 10*time.Millisecond, "a connection a setting was applied over must be closed")
		})
	}
}

// A setting that fails to apply on a transaction's connection may have taken
// effect in part, or not at all, so the connection's session is in a state no
// setting describes: the connection is closed, as the pool closes one it fails
// to apply a setting to, and its loss is not counted as a discard of a diverged
// connection when the transaction releases it.
func TestFailedSettingApplyClosesTheConnection(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	t.Cleanup(db.Close)
	t.Cleanup(tsv.StopService)

	db.AddQuery("set sql_safe_updates = 1", &sqltypes.Result{})
	db.AddQueryPattern(`select 1 from dual.*`, &sqltypes.Result{})
	db.AddRejectedQuery("set sql_select_limit = 10", errors.New("interrupted"))
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	beginState, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, []string{"set sql_safe_updates = 1"}, nil, "select 1 from dual", nil, &querypb.ExecuteOptions{})
	require.NoError(t, err)
	txConns := db.QueryConnIDs("set sql_safe_updates = 1")
	require.Len(t, txConns, 1)

	_, _, err = tsv.ReserveExecute(ctx, nil, &target, []string{"set sql_select_limit = 10"}, "select 1 from dual", nil, beginState.TransactionID, &querypb.ExecuteOptions{})
	require.ErrorContains(t, err, "failed to execute system setting on the connection")
	require.Eventually(t, func() bool { return !db.IsConnectionOpen(txConns[0]) },
		30*time.Second, 10*time.Millisecond, "the connection a setting failed to apply on must be closed")

	_, _ = tsv.Rollback(ctx, &target, beginState.TransactionID)
	assert.Zero(t, tsv.te.txPool.scp.conns.Metrics.DiscardedByCallerCount(), "a connection already closed must not be counted as discarded")
}

func TestReserveExecute_WithTx(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern("set sql_mode = ''", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	beginState, err := tsv.Begin(ctx, nil, &target, nil)
	require.NoError(t, err)
	require.NotEqual(t, int64(0), beginState.TransactionID)
	db.ResetQueryLog()

	reserveState, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, beginState.TransactionID, nil)
	require.NoError(t, err)
	defer tsv.Release(ctx, &target, beginState.TransactionID, reserveState.ReservedID)
	assert.Equal(t, beginState.TransactionID, reserveState.ReservedID, "reservedID should be equal to transactionID")
	expected := []string{
		"set sql_mode = ''",
	}
	splitOutput := strings.Split(db.QueryLog(), ";")
	for _, exp := range expected {
		assert.Contains(t, splitOutput, exp, "expected queries to run")
	}
	err = tsv.Release(ctx, &target, beginState.TransactionID, reserveState.ReservedID)
	require.NoError(t, err)
}

func TestRelease(t *testing.T) {
	type testcase struct {
		begin, reserve  bool
		releaseTarget   *querypb.Target // defaults to the tablet's target
		expectedQueries []string
		err             bool
	}

	tests := []testcase{{
		begin:           true,
		reserve:         false,
		expectedQueries: []string{"rollback"},
	}, {
		begin:   true,
		reserve: true,
	}, {
		begin:   false,
		reserve: true,
	}, {
		begin:   false,
		reserve: false,
		err:     true,
	}, {
		// A release is accepted for the previous tablet type, so resources
		// reserved before a type change can be freed.
		reserve:       true,
		releaseTarget: &querypb.Target{TabletType: topodatapb.TabletType_RDONLY},
	}, {
		reserve:       true,
		releaseTarget: &querypb.Target{Keyspace: "other", TabletType: topodatapb.TabletType_PRIMARY},
		err:           true,
	}, {
		reserve:       true,
		releaseTarget: &querypb.Target{Shard: "0", TabletType: topodatapb.TabletType_PRIMARY},
		err:           true,
	}}

	for i, test := range tests {
		name := strconv.Itoa(i)
		if test.begin {
			name += " begin"
		}
		if test.reserve {
			name += " reserve"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db, tsv := setupTabletServerTest(t, ctx, "")
			defer tsv.StopService()
			defer db.Close()
			db.AddQueryPattern(".*", &sqltypes.Result{})
			target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

			var transactionID, reservedID int64

			switch {
			case test.begin && test.reserve:
				state, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, nil, nil, "set sql_mode = ''", nil, nil)
				require.NoError(t, err)
				transactionID = state.TransactionID
				reservedID = state.ReservedID
				require.NotEqual(t, int64(0), transactionID)
				require.NotEqual(t, int64(0), reservedID)
			case test.begin:
				state, _, err := tsv.BeginExecute(ctx, nil, &target, nil, "select 42", nil, 0, nil)
				require.NoError(t, err)
				transactionID = state.TransactionID
				require.NotEqual(t, int64(0), transactionID)
			case test.reserve:
				state, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
				require.NoError(t, err)
				reservedID = state.ReservedID
				require.NotEqual(t, int64(0), reservedID)
			}

			db.ResetQueryLog()

			releaseTarget := test.releaseTarget
			if releaseTarget == nil {
				releaseTarget = &target
			}
			err := tsv.Release(ctx, releaseTarget, transactionID, reservedID)
			if test.err {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Contains(t, db.QueryLog(), strings.Join(test.expectedQueries, ";"), "expected queries to run")
		})
	}
}

func TestReserveStats(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern("set sql_mode = ''", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	callerID := &querypb.VTGateCallerID{
		Username: "test",
	}
	ctx = callerid.NewContext(ctx, nil, callerID)

	// Starts reserved connection and transaction
	rbeState, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, nil, nil, "set sql_mode = ''", nil, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 1, tsv.te.txPool.env.Stats().UserActiveReservedCount.Counts()["test"])

	// Starts reserved connection
	reState, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 2, tsv.te.txPool.env.Stats().UserActiveReservedCount.Counts()["test"])

	// Use previous reserved connection to start transaction
	reBeState, _, err := tsv.BeginExecute(ctx, nil, &target, nil, "select 42", nil, reState.ReservedID, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 2, tsv.te.txPool.env.Stats().UserActiveReservedCount.Counts()["test"])

	// Starts transaction.
	beState, _, err := tsv.BeginExecute(ctx, nil, &target, nil, "select 42", nil, 0, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 2, tsv.te.txPool.env.Stats().UserActiveReservedCount.Counts()["test"])

	// Reserved the connection on previous transaction
	beReState, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, beState.TransactionID, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 3, tsv.te.txPool.env.Stats().UserActiveReservedCount.Counts()["test"])

	err = tsv.Release(ctx, &target, rbeState.TransactionID, rbeState.ReservedID)
	require.NoError(t, err)
	assert.EqualValues(t, 2, tsv.te.txPool.env.Stats().UserActiveReservedCount.Counts()["test"])
	assert.EqualValues(t, 1, tsv.te.txPool.env.Stats().UserReservedCount.Counts()["test"])

	err = tsv.Release(ctx, &target, reBeState.TransactionID, reState.ReservedID)
	require.NoError(t, err)
	assert.EqualValues(t, 1, tsv.te.txPool.env.Stats().UserActiveReservedCount.Counts()["test"])
	assert.EqualValues(t, 2, tsv.te.txPool.env.Stats().UserReservedCount.Counts()["test"])

	err = tsv.Release(ctx, &target, beState.TransactionID, beReState.ReservedID)
	require.NoError(t, err)
	assert.Zero(t, tsv.te.txPool.env.Stats().UserActiveReservedCount.Counts()["test"])
	assert.EqualValues(t, 3, tsv.te.txPool.env.Stats().UserReservedCount.Counts()["test"])
	assert.NotEmpty(t, tsv.te.txPool.env.Stats().UserReservedTimesNs.Counts()["test"])
}

func TestDatabaseNameReplaceByKeyspaceNameExecuteMethod(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	setDBName(db, tsv, "databaseInMysql")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Type:     sqltypes.VarBinary,
				Database: "databaseInMysql",
			},
		},
		RowsAffected: 1,
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)
	target := tsv.sm.target

	// Testing Execute Method
	state, err := tsv.Begin(ctx, nil, target, nil)
	require.NoError(t, err)
	res, err := tsv.Execute(ctx, nil, target, executeSQL, nil, state.TransactionID, 0, &querypb.ExecuteOptions{
		IncludedFields: querypb.ExecuteOptions_ALL,
	})
	require.NoError(t, err)
	for _, field := range res.Fields {
		require.Equal(t, "keyspaceName", field.Database)
	}
	_, err = tsv.Commit(ctx, target, state.TransactionID)
	require.NoError(t, err)
}

func TestDatabaseNameReplaceByKeyspaceNameStreamExecuteMethod(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	setDBName(db, tsv, "databaseInMysql")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Type:     sqltypes.VarBinary,
				Database: "databaseInMysql",
			},
		},
		RowsAffected: 1,
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)
	target := tsv.sm.target

	// Testing StreamExecute Method
	callback := func(res *sqltypes.Result) error {
		for _, field := range res.Fields {
			if field.Database != "" {
				require.Equal(t, "keyspaceName", field.Database)
			}
		}
		return nil
	}
	err := tsv.StreamExecute(ctx, nil, target, executeSQL, nil, 0, 0, &querypb.ExecuteOptions{
		IncludedFields: querypb.ExecuteOptions_ALL,
	}, callback)
	require.NoError(t, err)
}

func TestDatabaseNameReplaceByKeyspaceNameBeginExecuteMethod(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	setDBName(db, tsv, "databaseInMysql")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Type:     sqltypes.VarBinary,
				Database: "databaseInMysql",
			},
		},
		RowsAffected: 1,
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)
	target := tsv.sm.target

	// Test BeginExecute Method
	state, res, err := tsv.BeginExecute(ctx, nil, target, nil, executeSQL, nil, 0, &querypb.ExecuteOptions{
		IncludedFields: querypb.ExecuteOptions_ALL,
	})
	require.NoError(t, err)
	for _, field := range res.Fields {
		require.Equal(t, "keyspaceName", field.Database)
	}
	_, err = tsv.Commit(ctx, target, state.TransactionID)
	require.NoError(t, err)
}

func setDBName(db *fakesqldb.DB, tsv *TabletServer, s string) {
	tsv.config.DB.DBName = "databaseInMysql"
	db.SetName("databaseInMysql")
}

func TestDatabaseNameReplaceByKeyspaceNameReserveExecuteMethod(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	setDBName(db, tsv, "databaseInMysql")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select 43"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Type:     sqltypes.VarBinary,
				Database: "databaseInMysql",
			},
		},
		Rows: [][]sqltypes.Value{
			{sqltypes.NewInt64(43)},
		},
	}
	db.AddQuery("select 43 from dual limit 10001", executeSQLResult)
	target := tsv.sm.target

	// Test ReserveExecute
	_, res, err := tsv.ReserveExecute(ctx, nil, target, nil, executeSQL, nil, 0, &querypb.ExecuteOptions{
		IncludedFields: querypb.ExecuteOptions_ALL,
	})
	require.NoError(t, err)
	for _, field := range res.Fields {
		require.Equal(t, "keyspaceName", field.Database)
	}
}

func TestDatabaseNameReplaceByKeyspaceNameReserveBeginExecuteMethod(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	setDBName(db, tsv, "databaseInMysql")
	defer tsv.StopService()
	defer db.Close()

	executeSQL := "select * from test_table limit 1000"
	executeSQLResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Type:     sqltypes.VarBinary,
				Database: "databaseInMysql",
			},
		},
		RowsAffected: 1,
		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarBinary("row01")},
		},
	}
	db.AddQuery(executeSQL, executeSQLResult)
	target := tsv.sm.target

	// Test for ReserveBeginExecute
	state, res, err := tsv.ReserveBeginExecute(ctx, nil, target, nil, nil, executeSQL, nil, &querypb.ExecuteOptions{
		IncludedFields: querypb.ExecuteOptions_ALL,
	})
	require.NoError(t, err)
	for _, field := range res.Fields {
		require.Equal(t, "keyspaceName", field.Database)
	}
	err = tsv.Release(ctx, target, state.TransactionID, state.ReservedID)
	require.NoError(t, err)
}

// The production shutdown path (servenv OnClose -> StopService) must shut the query
// throttler down too, or its strategy updater and SrvKeyspace watch leak until exit.
func TestTabletServerStopServiceShutsDownQueryThrottler(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	t.Cleanup(db.Close)

	tsv.StopService()
	requireQueryThrottlerShutDown(t, tsv)
}

// Same, for the Close path used by vtcombo and vtexplain.
func TestTabletServerCloseShutsDownQueryThrottler(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	t.Cleanup(db.Close)
	// Close does not stop the health-check ticker that StartService started.
	t.Cleanup(tsv.StopService)

	require.NoError(t, tsv.Close(ctx))
	requireQueryThrottlerShutDown(t, tsv)
}

// requireQueryThrottlerShutDown checks that tsv's query throttler was shut down. A shut-down
// throttler discards config updates, so enabling throttling must have no effect.
func requireQueryThrottlerShutDown(t *testing.T, tsv *TabletServer) {
	t.Helper()
	enableAlwaysThrottle(t, tsv)
	err := tsv.queryThrottler.Throttle(t.Context(), topodatapb.TabletType_PRIMARY, nil, sqlparser.StmtSelect, 0, nil)
	require.NoError(t, err, "the query throttler applied a config update, so it was not shut down")
}

// CheckThrottler and GetThrottlerStatus must reach the dedicated query throttler for
// DEDICATED_QUERY_THROTTLER, and the lag throttler otherwise.
func TestTabletServerThrottlerByType(t *testing.T) {
	useNoopTabletManagerClient(t)
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	t.Cleanup(tsv.StopService)
	t.Cleanup(db.Close)

	require.NotSame(t, tsv.lagThrottler, tsv.qThrottler)
	require.Same(t, tsv.qThrottler, tsv.throttlerByType(tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER))
	require.Same(t, tsv.lagThrottler, tsv.throttlerByType(tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER))

	// InitDBConfig must reach the dedicated throttler, which needs the keyspace to watch its config.
	require.Equal(t, "keyspaceName", tsv.GetThrottlerStatus(ctx, tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER).Keyspace)

	// Tell the two apart by threshold, which each throttler keeps on its own.
	tsv.qThrottler.MetricsThreshold.Store(math.Float64bits(42))
	require.Equal(t, float64(42), tsv.GetThrottlerStatus(ctx, tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER).Threshold)
	require.NotEqual(t, float64(42), tsv.GetThrottlerStatus(ctx, tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER).Threshold)

	// A throttler that isn't running answers every check with OK, so enable only the dedicated
	// one: a check that reaches it reports the metric it hasn't collected yet. A primary's
	// dedicated throttler probes each replica through this same call.
	dedicatedChecks := stats.GetOrNewCounter("QueryThrottlerDedicatedCheckAnyTotal", "")
	before := dedicatedChecks.Get()
	wg := tsv.qThrottler.Enable()
	t.Cleanup(func() {
		tsv.qThrottler.Disable()
		if wg != nil {
			wg.Wait()
		}
	})
	result := tsv.CheckThrottler(ctx, "test", &throttle.CheckFlags{}, tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER)
	require.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_UNKNOWN_METRIC, result.ResponseCode)
	result = tsv.CheckThrottler(ctx, "test", &throttle.CheckFlags{}, tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER)
	require.True(t, result.IsOK(), "the lag throttler is not running, so it must answer OK")

	// Only a throttler built as the dedicated type records its checks under its own prefix.
	assert.Eventually(t, func() bool {
		return dedicatedChecks.Get() > before
	}, 30*time.Second, 10*time.Millisecond)
}

// noopTabletManagerClient lets a throttler run in a test. Every call it would make goes to a
// tablet in the topo, and these tests have none.
type noopTabletManagerClient struct {
	tmclient.TabletManagerClient
}

func (*noopTabletManagerClient) Close() {}

const noopTabletManagerProtocol = "tabletserver-test-noop"

// The factory registry is process-wide and exits on a duplicate, e.g. with -count=2.
var registerNoopTabletManagerClientOnce sync.Once

// useNoopTabletManagerClient makes new tablet manager clients noopTabletManagerClients for the
// rest of the test.
func useNoopTabletManagerClient(t *testing.T) {
	registerNoopTabletManagerClientOnce.Do(func() {
		tmclient.RegisterTabletManagerClientFactory(noopTabletManagerProtocol, func() tmclient.TabletManagerClient {
			return &noopTabletManagerClient{}
		})
	})
	t.Cleanup(tmclienttest.SetProtocol("TabletServerTest", noopTabletManagerProtocol))
}

// alwaysThrottleStrategy throttles every statement the query throttler evaluates. Its message
// names the statement type, tablet type, priority and query it was given, so tests can check
// what each call site passes. Some plans, such as a savepoint's, have no query.
type alwaysThrottleStrategy struct{}

func (alwaysThrottleStrategy) Evaluate(_ context.Context, _ *querythrottlerpb.Config, tabletType topodatapb.TabletType, parsedQuery *sqlparser.ParsedQuery, statementType sqlparser.StatementType, _ int64, attrs registry.QueryAttributes) registry.ThrottleDecision {
	query := "<no query>"
	if parsedQuery != nil {
		query = parsedQuery.Query
	}
	return registry.ThrottleDecision{
		Throttle: true,
		Message:  fmt.Sprintf("always throttle %s on %s with priority %d: %s", statementType, tabletType, attrs.Priority, query),
	}
}
func (alwaysThrottleStrategy) Start()                  {}
func (alwaysThrottleStrategy) Stop()                   {}
func (alwaysThrottleStrategy) GetStrategyName() string { return "AlwaysThrottle" }

type alwaysThrottleFactory struct{}

func (alwaysThrottleFactory) New(registry.Deps) (registry.ThrottlingStrategyHandler, error) {
	return alwaysThrottleStrategy{}, nil
}

// alwaysThrottleStrategyType is not a real strategy; it only selects alwaysThrottleFactory.
const alwaysThrottleStrategyType = querythrottlerpb.ThrottlingStrategy(1000)

// enableAlwaysThrottle makes tsv's query throttler throttle every statement it evaluates. The
// tablet server recovers a panic in a query, and some calls still return no error after one, so
// the test also fails if a query panics while this strategy is enabled.
func enableAlwaysThrottle(t *testing.T, tsv *TabletServer) {
	t.Helper()
	panics := tsv.stats.InternalErrors.Counts()["Panic"]
	t.Cleanup(func() {
		assert.Equal(t, panics, tsv.stats.InternalErrors.Counts()["Panic"], "a query panicked while the always-throttle strategy was enabled")
	})
	// The registry is process-wide and Register panics on a duplicate, e.g. with -count=2.
	if _, ok := registry.Get(alwaysThrottleStrategyType); !ok {
		registry.Register(alwaysThrottleStrategyType, alwaysThrottleFactory{})
	}
	tsv.queryThrottler.HandleConfigUpdate(&topodatapb.SrvKeyspace{
		QueryThrottlerConfig: &querythrottlerpb.Config{Enabled: true, Strategy: alwaysThrottleStrategyType},
	}, nil)
}

// The query throttler skips statements whose rejection costs more than running them. A
// rejection makes vtgate roll back the session's whole transaction, so statements inside one
// are skipped: on the execute, stream and streamed DML paths, and the statements that
// BeginExecute and ReserveBeginExecute replay when a shard joins a transaction late. Outside
// a transaction, statements that take or release an advisory lock and SELECTs that read no
// table are skipped too. Everything else is still throttled, including on a reserved
// connection. Sequence fetches are covered by TestQueryExecutorThrottlerSkipsNextval.
func TestTabletServerQueryThrottlerSkippedStatements(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "keyspaceName")
	t.Cleanup(tsv.StopService)
	t.Cleanup(db.Close)
	db.AddQueryPattern(".*", &sqltypes.Result{})
	target := &querypb.Target{Keyspace: "keyspaceName", TabletType: topodatapb.TabletType_PRIMARY}
	options := &querypb.ExecuteOptions{Priority: "20"}
	noop := func(*sqltypes.Result) error { return nil }
	// The statements read a table, so the no-table skip doesn't hide the case under test.
	const selectTable = "select * from test_table"
	const insert = "insert into test_table(pk) values(1)"
	// VTGate replays savepoints, which the query throttler skips by type whatever the
	// transaction, so the replayed statements also include one that only the in-transaction
	// skip lets through.
	const replayed = "flush logs"

	// Reserve the connection before throttling, since its SET runs outside a transaction.
	reservedState, _, err := tsv.ReserveExecute(ctx, nil, target, nil, "set sql_mode = ''", nil, 0, options)
	require.NoError(t, err)

	enableAlwaysThrottle(t, tsv)

	txState, _, err := tsv.BeginExecute(ctx, nil, target, []string{"savepoint a", replayed}, selectTable, nil, 0, options)
	require.NoError(t, err, "BeginExecute and the statements it replays must not be throttled")
	_, err = tsv.Execute(ctx, nil, target, selectTable, nil, txState.TransactionID, 0, options)
	require.NoError(t, err, "a statement inside a transaction must not be throttled")
	err = tsv.StreamExecute(ctx, nil, target, selectTable, nil, txState.TransactionID, 0, options, noop)
	require.NoError(t, err, "a streamed statement inside a transaction must not be throttled")
	err = tsv.StreamExecute(ctx, nil, target, insert, nil, txState.TransactionID, 0, options, noop)
	require.NoError(t, err, "a streamed DML inside a transaction must not be throttled")

	// get_lock needs a reserved connection, so ReserveBeginExecute takes its reserve-then-begin
	// path rather than BeginExecute's.
	reservedTxState, _, err := tsv.ReserveBeginExecute(ctx, nil, target, nil, []string{"savepoint a", replayed}, "select get_lock('a', 1) from dual", nil, options)
	require.NoError(t, err, "ReserveBeginExecute and the statements it replays must not be throttled")
	require.NotZero(t, reservedTxState.ReservedID)

	// A lock function that reads a table, and DML that calls one, so that only the lock
	// function skip applies.
	_, err = tsv.Execute(ctx, nil, target, "select release_lock('a') from test_table", nil, 0, reservedState.ReservedID, options)
	require.NoError(t, err, "releasing an advisory lock must not be throttled")
	_, err = tsv.Execute(ctx, nil, target, "update test_table set name_string = release_lock('a') where pk = 1", nil, 0, 0, options)
	require.NoError(t, err, "DML that releases an advisory lock must not be throttled")
	_, err = tsv.Execute(ctx, nil, target, "select @@sql_mode orig, 'STRICT_TRANS_TABLES' new from dual", nil, 0, 0, options)
	require.NoError(t, err, "a SELECT that names no table, such as the one vtgate runs to check a SET, must not be throttled")

	// Each call site must also pass the statement's type, which alwaysThrottleStrategy names in
	// its message: Execute, Stream, and Stream's DML path.
	_, err = tsv.Execute(ctx, nil, target, selectTable, nil, 0, 0, options)
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err), "an autocommit statement must be throttled")
	require.ErrorContains(t, err, "always throttle SELECT on PRIMARY with priority 20: "+selectTable)
	_, err = tsv.Execute(ctx, nil, target, "flush logs", nil, 0, 0, options)
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err), "a statement other than SELECT must be throttled even if it names no table")
	err = tsv.StreamExecute(ctx, nil, target, selectTable, nil, 0, 0, options, noop)
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err), "an autocommit streamed statement must be throttled")
	require.ErrorContains(t, err, "always throttle SELECT")
	err = tsv.StreamExecute(ctx, nil, target, insert, nil, 0, 0, options, noop)
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err), "an autocommit streamed DML must be throttled")
	require.ErrorContains(t, err, "always throttle INSERT")
	_, err = tsv.Execute(ctx, nil, target, selectTable, nil, 0, reservedState.ReservedID, options)
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err), "a statement on a reserved connection without a transaction must be throttled")
	err = tsv.StreamExecute(ctx, nil, target, selectTable, nil, 0, reservedState.ReservedID, options, noop)
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err), "a streamed statement on a reserved connection without a transaction must be throttled")
	err = tsv.StreamExecute(ctx, nil, target, insert, nil, 0, reservedState.ReservedID, options, noop)
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err), "a streamed DML on a reserved connection without a transaction must be throttled")
}

func setupTabletServerTest(t testing.TB, ctx context.Context, keyspaceName string) (*fakesqldb.DB, *TabletServer) {
	cfg := tabletenv.NewDefaultConfig()
	return setupTabletServerTestCustom(t, ctx, cfg, keyspaceName, vtenv.NewTestEnv())
}

func setupTabletServerTestCustom(t testing.TB, ctx context.Context, cfg *tabletenv.TabletConfig, keyspaceName string, env *vtenv.Environment) (*fakesqldb.DB, *TabletServer) {
	db := setupFakeDB(t)
	sidecardb.AddSchemaInitQueries(db, true, env.Parser())
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, env, "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	require.Equal(t, StateNotConnected, tsv.sm.State())
	dbcfgs := newDBConfigs(db)
	target := &querypb.Target{
		Keyspace:   keyspaceName,
		TabletType: topodatapb.TabletType_PRIMARY,
	}
	err := tsv.StartService(target, dbcfgs, nil /* mysqld */)
	require.NoError(t, err)
	return db, tsv
}

func setupFakeDB(t testing.TB) *fakesqldb.DB {
	db := fakesqldb.New(t)
	addTabletServerSupportedQueries(db)
	db.AddQueryPattern(baseShowTablesWithSizesPattern, &sqltypes.Result{
		Fields: mysql.BaseShowTablesWithSizesFields,
		Rows: [][]sqltypes.Value{
			mysql.BaseShowTablesWithSizesRow("test_table", false, ""),
			mysql.BaseShowTablesWithSizesRow("msg", false, "vitess_message,vt_ack_wait=30,vt_purge_after=120,vt_batch_size=1,vt_cache_size=10,vt_poller_interval=30"),
		},
	})
	db.AddQuery(mysql.BaseShowTables,
		&sqltypes.Result{
			Fields: mysql.BaseShowTablesFields,
			Rows: [][]sqltypes.Value{
				mysql.BaseShowTablesRow("test_table", false, ""),
				mysql.BaseShowTablesRow("msg", false, "vitess_message,vt_ack_wait=30,vt_purge_after=120,vt_batch_size=1,vt_cache_size=10,vt_poller_interval=30"),
			},
		})
	db.AddQuery("show status like 'Innodb_rows_read'", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"Variable_name|Value",
			"varchar|int64",
		),
		"Innodb_rows_read|0",
	))

	return db
}

func addTabletServerSupportedQueries(db *fakesqldb.DB) {
	queryResultMap := map[string]*sqltypes.Result{
		// Queries for how row protection test (txserializer).
		"update test_table set name_string = 'tx1' where pk = 1 and `name` = 1 limit 10001": {
			RowsAffected: 1,
		},
		"update test_table set name_string = 'tx2' where pk = 1 and `name` = 1 limit 10001": {
			RowsAffected: 1,
		},
		"update test_table set name_string = 'tx3' where pk = 1 and `name` = 1 limit 10001": {
			RowsAffected: 1,
		},
		// tx3, but with different primary key.
		"update test_table set name_string = 'tx3' where pk = 2 and `name` = 1 limit 10001": {
			RowsAffected: 1,
		},
		// queries for schema info
		"select unix_timestamp()": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("1427325875")},
			},
		},
		"select @@global.sql_mode": {
			Fields: []*querypb.Field{{
				Type: sqltypes.VarChar,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("STRICT_TRANS_TABLES")},
			},
		},
		"select @@autocommit": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("1")},
			},
		},
		"select @@sql_auto_is_null": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("0")},
			},
		},
		"select @@global.lower_case_table_names": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Int64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewInt64(0)},
			},
		},
		"select @@global.wait_timeout": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("28800")},
			},
		},
		mysql.BaseShowPrimary: {
			Fields: mysql.ShowPrimaryFields,
			Rows: [][]sqltypes.Value{
				mysql.ShowPrimaryRow("test_table", "pk"),
				mysql.ShowPrimaryRow("msg", "id"),
			},
		},
		// queries for TestReserve*
		"select 42 from dual where 1 != 1": {
			Fields: []*querypb.Field{{
				Name: "42",
				Type: sqltypes.Int32,
			}},
		},
		"select 42 from dual limit 10001": {
			Fields: []*querypb.Field{{
				Name: "42",
				Type: sqltypes.Int32,
			}},
		},
		"select 43": {
			Fields: []*querypb.Field{{
				Name: "43",
				Type: sqltypes.Int32,
			}},
		},
		"select * from test_table where 1 != 1": {
			Fields: []*querypb.Field{{
				Name: "pk",
				Type: sqltypes.Int32,
			}, {
				Name: "name",
				Type: sqltypes.Int32,
			}, {
				Name: "addr",
				Type: sqltypes.Int32,
			}, {
				Name: "name_string",
				Type: sqltypes.VarChar,
			}},
		},
		"select * from msg where 1 != 1": {
			Fields: []*querypb.Field{{
				Name: "id",
				Type: sqltypes.Int64,
			}, {
				Name: "priority",
				Type: sqltypes.Int64,
			}, {
				Name: "time_next",
				Type: sqltypes.Int64,
			}, {
				Name: "epoch",
				Type: sqltypes.Int64,
			}, {
				Name: "time_acked",
				Type: sqltypes.Int64,
			}, {
				Name: "message",
				Type: sqltypes.Int64,
			}},
		},
		"begin":                                {},
		"commit":                               {},
		"rollback":                             {},
		fmt.Sprintf(readAllRedo, "_vt", "_vt"): {},
	}
	parser := sqlparser.NewTestParser()
	sidecardb.AddSchemaInitQueries(db, true, parser)
	for query, result := range queryResultMap {
		db.AddQuery(query, result)
	}
	db.MockQueriesForTable("test_table", &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "pk",
			Type: sqltypes.Int32,
		}, {
			Name: "name",
			Type: sqltypes.Int32,
		}, {
			Name: "addr",
			Type: sqltypes.Int32,
		}, {
			Name: "name_string",
			Type: sqltypes.VarChar,
		}},
	})
	db.MockQueriesForTable("msg", &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "id",
			Type: sqltypes.Int64,
		}, {
			Name: "priority",
			Type: sqltypes.Int64,
		}, {
			Name: "time_next",
			Type: sqltypes.Int64,
		}, {
			Name: "epoch",
			Type: sqltypes.Int64,
		}, {
			Name: "time_acked",
			Type: sqltypes.Int64,
		}, {
			Name: "message",
			Type: sqltypes.Int64,
		}},
	})
}

// TestReservedConnKeepAliveBatch verifies the batched keepalive touch:
// reservedID plus the additional reserved_conn_keep_alive_ids are refreshed in
// one Execute, nothing is sent to MySQL, and ids that no longer exist are
// reported back as rows so the caller can stop refreshing them.
func TestReservedConnKeepAliveBatch(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	defer tsv.StopService()
	defer db.Close()

	db.AddQueryPattern("set sql_mode = ''", &sqltypes.Result{})
	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	// Reserve two connections.
	s1, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
	require.NoError(t, err)
	s2, _, err := tsv.ReserveExecute(ctx, nil, &target, nil, "set sql_mode = ''", nil, 0, nil)
	require.NoError(t, err)

	// A batched keepalive touch over both live ids (all ids in the list,
	// reserved id 0 as vtgate sends it) reports none gone and runs nothing on
	// MySQL.
	queryLogBefore := db.QueryLog()
	beatCtx := queryservice.ContextWithReservedConnKeepAlive(ctx, []int64{s1.ReservedID, s2.ReservedID})
	res, err := tsv.Execute(beatCtx, nil, &target, "/* keepalive */ select 1", nil, 0, 0, nil)
	require.NoError(t, err)
	require.Empty(t, res.Rows, "no reserved connection is gone")
	require.Equal(t, queryLogBefore, db.QueryLog(), "keepalive must not run anything on MySQL")

	// Release one; the next batch reports it gone while the other stays alive.
	require.NoError(t, tsv.Release(ctx, &target, 0, s2.ReservedID))
	res, err = tsv.Execute(beatCtx, nil, &target, "/* keepalive */ select 1", nil, 0, 0, nil)
	require.NoError(t, err)
	require.Len(t, res.Rows, 1, "the released connection must be reported gone")
	gone, err := res.Rows[0][0].ToInt64()
	require.NoError(t, err)
	require.Equal(t, s2.ReservedID, gone)

	// An oversized batch is rejected before any allocation, bounding what a
	// malformed or hostile request can cost.
	huge := make([]int64, queryservice.ReservedConnKeepAliveMaxBatch+1)
	_, err = tsv.Execute(queryservice.ContextWithReservedConnKeepAlive(ctx, huge), nil, &target,
		"/* keepalive */ select 1", nil, 0, 0, nil)
	require.ErrorContains(t, err, "exceeds the limit")

	// A keepalive whose target type no longer matches this tablet (as after a
	// REPLICA->RDONLY transition) is rejected as a wrong tablet, exactly like a
	// normal query, so vtgate can drop the now-unreachable registration instead
	// of pinning the orphaned reservation open. The live reserved id is untouched.
	wrongTarget := querypb.Target{TabletType: topodatapb.TabletType_RDONLY}
	s1Ctx := queryservice.ContextWithReservedConnKeepAlive(ctx, []int64{s1.ReservedID})
	_, err = tsv.Execute(s1Ctx, nil, &wrongTarget, "/* keepalive */ select 1", nil, 0, 0, nil)
	require.ErrorContains(t, err, vterrors.WrongTablet)
	res, err = tsv.Execute(s1Ctx, nil, &target, "/* keepalive */ select 1", nil, 0, 0, nil)
	require.NoError(t, err)
	require.Empty(t, res.Rows, "the reserved connection must survive a rejected wrong-target keepalive")

	// A temp-table activity refresh is an ordinary query on the reserved
	// connection (it must reach mysqld to reset wait_timeout), locked under a
	// purpose that colliding client commands wait out.
	refreshCtx := queryservice.ContextWithReservedConnActivityRefresh(ctx)
	db.AddQuery("select 1 from dual limit 10001", sqltypes.MakeTestResult(sqltypes.MakeTestFields("1", "int64"), "1"))
	res, err = tsv.Execute(refreshCtx, nil, &target, "select 1 from dual", nil, 0, s1.ReservedID, nil)
	require.NoError(t, err, "an activity refresh must execute on the reserved connection")
	require.Len(t, res.Rows, 1)

	// The keepalive is not injectable through ExecuteOptions. A vtgate that
	// predates the feature preserves unknown proto fields when it relays a
	// client session's options, so a client could smuggle the retired
	// ExecuteOptions fields 22/23 through it; the tablet must execute the
	// query normally, not treat it as a keepalive touch.
	relayed := protowire.AppendTag(nil, 22, protowire.VarintType)
	relayed = protowire.AppendVarint(relayed, 1)
	relayed = protowire.AppendTag(relayed, 23, protowire.BytesType)
	relayed = protowire.AppendBytes(relayed, protowire.AppendVarint(nil, uint64(s1.ReservedID)))
	injected := &querypb.ExecuteOptions{}
	injected.ProtoReflect().SetUnknown(protoreflect.RawFields(relayed))
	wantResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields("val", "int64"), "42")
	db.AddQuery("select 42 from dual limit 10001", wantResult)
	res, err = tsv.Execute(ctx, nil, &target, "select 42 from dual", nil, 0, 0, injected)
	require.NoError(t, err)
	require.Equal(t, wantResult.Rows, res.Rows,
		"options relayed by an old vtgate must not turn a query into a keepalive touch: the query must execute")

	require.NoError(t, tsv.Release(ctx, &target, 0, s1.ReservedID))

	// A tablet that is not serving must reject keepalives just as it rejects
	// queries: the keepalive goes through the same StartRequest gate, so
	// reserved connections on a sick tablet are not pinned past the tablet
	// timeout by a background refresh the tablet would never serve a query for.
	require.NoError(t, tsv.SetServingType(topodatapb.TabletType_PRIMARY, time.Time{}, false, "test not serving"))
	_, err = tsv.Execute(queryservice.ContextWithReservedConnKeepAlive(ctx, []int64{1}), nil, &target,
		"/* keepalive */ select 1", nil, 0, 0, nil)
	require.Error(t, err, "a not-serving tablet must reject keepalives")
}

// TestTabletServerValidatesBindVariables pins the tablet's own gate on wire
// bind variables: a payload that is not a single literal token is rejected
// with INVALID_ARGUMENT before any query reaches the database, on both the
// Execute and StreamExecute paths, while a well-formed payload passes through.
// vttablet builds statements from bind variables with no other validation.
func TestTabletServerValidatesBindVariables(t *testing.T) {
	ctx := t.Context()
	db, tsv := setupTabletServerTest(t, ctx, "")
	t.Cleanup(tsv.StopService)
	t.Cleanup(db.Close)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	const sql = "select :v from test_table limit 1"
	malformed := map[string]*querypb.BindVariable{
		"v": {Type: querypb.Type_HEXVAL, Value: []byte("1; drop table test_table #")},
	}
	wellFormed := map[string]*querypb.BindVariable{
		"v": {Type: querypb.Type_HEXVAL, Value: []byte("x'41'")},
	}
	db.AddQuery("select x'41' from test_table limit 1", &sqltypes.Result{})

	t.Run("Execute rejects a malformed payload", func(t *testing.T) {
		_, err := tsv.Execute(ctx, nil, &target, sql, malformed, 0, 0, nil)
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "v: invalid HEXVAL literal")
		assert.Zero(t, db.GetQueryCalledNum("select 1; drop table test_table # from test_table limit 1"))
	})
	t.Run("StreamExecute rejects a malformed payload", func(t *testing.T) {
		err := tsv.StreamExecute(ctx, nil, &target, sql, malformed, 0, 0, nil, func(*sqltypes.Result) error { return nil })
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "v: invalid HEXVAL literal")
		assert.Zero(t, db.GetQueryCalledNum("select 1; drop table test_table # from test_table limit 1"))
	})

	// The Reserve* entry points reach the same gate. With settings, a
	// rejected request must not reserve a connection or apply them.
	settings := []string{"set sql_mode = ''"}
	db.AddQueryPattern("set sql_mode = ''", &sqltypes.Result{})
	t.Run("ReserveExecute rejects a malformed payload", func(t *testing.T) {
		queryLog := db.QueryLog()
		state, _, err := tsv.ReserveExecute(ctx, nil, &target, settings, sql, malformed, 0, nil)
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "v: invalid HEXVAL literal")
		assert.Zero(t, state.ReservedID, "no connection should be reserved")
		assert.Equal(t, queryLog, db.QueryLog(), "nothing should reach MySQL")
	})
	t.Run("ReserveStreamExecute rejects a malformed payload", func(t *testing.T) {
		queryLog := db.QueryLog()
		state, err := tsv.ReserveStreamExecute(ctx, nil, &target, settings, sql, malformed, 0, nil, func(*sqltypes.Result) error { return nil })
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "v: invalid HEXVAL literal")
		assert.Zero(t, state.ReservedID, "no connection should be reserved")
		assert.Equal(t, queryLog, db.QueryLog(), "nothing should reach MySQL")
	})
	// The four Begin* entry points validate before anything else, with or
	// without hot row protection (off here, the default): a rejected request
	// must not begin a transaction, reserve a connection or apply settings.
	t.Run("BeginExecute rejects a malformed payload before begin", func(t *testing.T) {
		queryLog := db.QueryLog()
		state, _, err := tsv.BeginExecute(ctx, nil, &target, nil, sql, malformed, 0, nil)
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "v: invalid HEXVAL literal")
		assert.Zero(t, state.TransactionID, "no transaction should be begun")
		assert.Equal(t, queryLog, db.QueryLog(), "nothing should reach MySQL")
	})
	t.Run("BeginStreamExecute rejects a malformed payload before begin", func(t *testing.T) {
		queryLog := db.QueryLog()
		state, err := tsv.BeginStreamExecute(ctx, nil, &target, nil, sql, malformed, 0, nil, func(*sqltypes.Result) error { return nil })
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "v: invalid HEXVAL literal")
		assert.Zero(t, state.TransactionID, "no transaction should be begun")
		assert.Equal(t, queryLog, db.QueryLog(), "nothing should reach MySQL")
	})
	t.Run("ReserveBeginExecute rejects a malformed payload before begin", func(t *testing.T) {
		queryLog := db.QueryLog()
		state, _, err := tsv.ReserveBeginExecute(ctx, nil, &target, settings, nil, sql, malformed, nil)
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "v: invalid HEXVAL literal")
		assert.Zero(t, state.TransactionID, "no transaction should be begun")
		assert.Zero(t, state.ReservedID, "no connection should be reserved")
		assert.Equal(t, queryLog, db.QueryLog(), "nothing should reach MySQL")
	})
	t.Run("ReserveBeginStreamExecute rejects a malformed payload before begin", func(t *testing.T) {
		queryLog := db.QueryLog()
		state, err := tsv.ReserveBeginStreamExecute(ctx, nil, &target, settings, nil, sql, malformed, nil, func(*sqltypes.Result) error { return nil })
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "v: invalid HEXVAL literal")
		assert.Zero(t, state.TransactionID, "no transaction should be begun")
		assert.Zero(t, state.ReservedID, "no connection should be reserved")
		assert.Equal(t, queryLog, db.QueryLog(), "nothing should reach MySQL")
	})

	t.Run("Execute passes a well-formed payload through", func(t *testing.T) {
		_, err := tsv.Execute(ctx, nil, &target, sql, wellFormed, 0, 0, nil)
		require.NoError(t, err)
		assert.Equal(t, 1, db.GetQueryCalledNum("select x'41' from test_table limit 1"))
	})
	t.Run("Execute passes a nested tuple through", func(t *testing.T) {
		// The shape vtgate's engine sends for composite-key DML and foreign
		// key cascades: a TUPLE bind variable whose members are tuples.
		nested := map[string]*querypb.BindVariable{
			"dml_vals": {
				Type: querypb.Type_TUPLE,
				Values: []*querypb.Value{
					sqltypes.TupleToProto([]sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewVarChar("a")}),
					sqltypes.TupleToProto([]sqltypes.Value{sqltypes.NewInt64(2), sqltypes.NewVarChar("b")}),
				},
			},
		}
		const nestedSQL = "select 1 from test_table where (pk, name) in ::dml_vals limit 1"
		const generated = "select 1 from test_table where (pk, `name`) in ((1, 'a'), (2, 'b')) limit 1"
		db.AddQuery(generated, &sqltypes.Result{})

		_, err := tsv.Execute(ctx, nil, &target, nestedSQL, nested, 0, 0, nil)
		require.NoError(t, err)
		assert.Equal(t, 1, db.GetQueryCalledNum(generated))
	})
}

// TestTabletServerValidatesBindVariablesBeforeHotRowProtection pins that with
// hot row protection enabled, BeginExecute and BeginStreamExecute reject a
// malformed bind variable before hot row protection builds the serializer key
// from it and before a transaction is begun. Without the early gate the
// request still failed in Execute, but only after begin, and after
// GenerateQuery had recursed into whatever tuple nesting the caller sent.
func TestTabletServerValidatesBindVariablesBeforeHotRowProtection(t *testing.T) {
	ctx := t.Context()
	cfg := tabletenv.NewDefaultConfig()
	cfg.HotRowProtection.Mode = tabletenv.Enable
	db, tsv := setupTabletServerTestCustom(t, ctx, cfg, "", vtenv.NewTestEnv())
	t.Cleanup(tsv.StopService)
	t.Cleanup(db.Close)

	target := querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}

	// Three levels of tuple nesting: one more than the tablet accepts. It goes
	// with a list placeholder so that, without the gate, GenerateQuery would
	// reach the tuple encoder and recurse into it; on a scalar placeholder
	// FetchBindVar refuses a TUPLE before any encoding happens.
	inner := sqltypes.TupleToProto([]sqltypes.Value{sqltypes.NewInt64(1)})
	middle := sqltypes.TupleToProto([]sqltypes.Value{sqltypes.ProtoToValue(inner)})
	payloads := map[string]struct {
		sql string
		bv  *querypb.BindVariable
	}{
		"malformed HEXNUM": {
			sql: "update test_table set name_string = 'x' where pk = :pk",
			bv:  &querypb.BindVariable{Type: querypb.Type_HEXNUM, Value: []byte("1; drop table test_table #")},
		},
		"tuple nested too deep": {
			sql: "update test_table set name_string = 'x' where pk in ::pk",
			bv:  &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{middle}},
		},
	}

	for name, payload := range payloads {
		sql := payload.sql
		bindVars := map[string]*querypb.BindVariable{"pk": payload.bv}
		t.Run("BeginExecute rejects "+name, func(t *testing.T) {
			begins := db.GetQueryCalledNum("begin")
			state, _, err := tsv.BeginExecute(ctx, nil, &target, nil, sql, bindVars, 0, nil)
			require.Error(t, err)
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
			require.ErrorContains(t, err, "pk: ")
			assert.Zero(t, state.TransactionID, "no transaction should be begun")
			assert.Equal(t, begins, db.GetQueryCalledNum("begin"), "begin should not reach MySQL")
		})
		t.Run("BeginStreamExecute rejects "+name, func(t *testing.T) {
			begins := db.GetQueryCalledNum("begin")
			state, err := tsv.BeginStreamExecute(ctx, nil, &target, nil, sql, bindVars, 0, nil, func(*sqltypes.Result) error { return nil })
			require.Error(t, err)
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
			require.ErrorContains(t, err, "pk: ")
			assert.Zero(t, state.TransactionID, "no transaction should be begun")
			assert.Equal(t, begins, db.GetQueryCalledNum("begin"), "begin should not reach MySQL")
		})
	}
}

// Exercise both settings entry points through the logger: sanitizing the request
// query alone must not leave a setting's literals in the error message.
func TestSanitizeLogMessagesConnectionSettingErrors(t *testing.T) {
	const secret = "connection_setting_secret_21253"
	tests := []struct {
		name        string
		setting     string
		buildCode   vtrpcpb.Code
		reserveCode vtrpcpb.Code
	}{
		{"subquery", "set @@sql_select_limit = (select count(*) from t where secret = '" + secret + "')", vtrpcpb.Code_INVALID_ARGUMENT, vtrpcpb.Code_INVALID_ARGUMENT},
		{"parse error", "set @@sql_select_limit = 1 '" + secret + "'", vtrpcpb.Code_INVALID_ARGUMENT, vtrpcpb.Code_INVALID_ARGUMENT},
		{"partial DDL", "create table a ignore me " + secret, vtrpcpb.Code_INTERNAL, vtrpcpb.Code_INVALID_ARGUMENT},
		{"not SET", "select '" + secret + "'", vtrpcpb.Code_INTERNAL, vtrpcpb.Code_INVALID_ARGUMENT},
		{"non-constant sql_mode", "set sql_mode = concat('" + secret + "', '')", vtrpcpb.Code_UNIMPLEMENTED, vtrpcpb.Code_UNIMPLEMENTED},
		{"invalid sql_mode", "set sql_mode = '" + secret + "'", vtrpcpb.Code_INVALID_ARGUMENT, vtrpcpb.Code_INVALID_ARGUMENT},
	}
	for _, tc := range tests {
		for _, build := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/build=%t", tc.name, build), func(t *testing.T) {
				ctx := t.Context()
				cfg := tabletenv.NewDefaultConfig()
				cfg.TerseErrors = false
				cfg.SanitizeLogMessages = true
				env := vtenv.NewTestEnv()
				srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
				tsv := NewTabletServer(ctx, env, "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
				logs := logtest.Capture(t, slog.LevelInfo)
				// The rejected pre-query is separate from the request SQL that is logged.
				settings := []string{"set sql_safe_updates = 1", tc.setting}
				var err error
				wantCode := tc.reserveCode
				if build {
					_, _, err = planbuilder.BuildSettingQuery(settings, env.Parser(), true)
					wantCode = tc.buildCode
				} else {
					err = planbuilder.ValidateSettingsSQLMode(settings, env.Parser(), true)
				}
				require.Error(t, err)
				assert.Equal(t, wantCode, vterrors.Code(err))
				assert.NotContains(t, err.Error(), secret)
				if tc.name == "parse error" || tc.name == "not SET" || tc.name == "partial DDL" {
					assert.Contains(t, err.Error(), "position 2")
				}
				if tc.name == "invalid sql_mode" {
					assert.Equal(t, vterrors.WrongValueForVar, vterrors.ErrState(err))
				}
				converted := tsv.convertAndLogError(ctx, "select 1 from dual", nil, err, nil)
				require.Error(t, converted)
				assert.Equal(t, wantCode, vterrors.Code(converted))
				assert.NotContains(t, logs.String(), secret)
				assert.NotContains(t, logs.String(), tc.setting)
				records := logs.Records(t)
				require.Len(t, records, 1)
				assert.Equal(t, "Request failed", records[0]["msg"])
				assert.Equal(t, err.Error(), records[0]["error"])
			})
		}
	}
}
