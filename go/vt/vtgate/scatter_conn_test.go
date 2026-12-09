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

package vtgate

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/streamlog"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/concurrency"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log/logtest"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/logstats"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

// This file uses the sandbox_test framework.

func TestExecuteFailOnAutocommit(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	createSandbox("TestExecuteFailOnAutocommit")
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	sbc0 := hc.AddTestTablet("aa", "0", 1, "TestExecuteFailOnAutocommit", "0", topodatapb.TabletType_PRIMARY, true, 1, nil)
	sbc1 := hc.AddTestTablet("aa", "1", 1, "TestExecuteFailOnAutocommit", "1", topodatapb.TabletType_PRIMARY, true, 1, nil)

	rss := []*srvtopo.ResolvedShard{
		{
			Target: &querypb.Target{
				Keyspace:   "TestExecuteFailOnAutocommit",
				Shard:      "0",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			Gateway: sbc0,
		},
		{
			Target: &querypb.Target{
				Keyspace:   "TestExecuteFailOnAutocommit",
				Shard:      "1",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			Gateway: sbc1,
		},
	}
	queries := []*querypb.BoundQuery{
		{
			// This will fail to go to shard. It will be rejected at vtgate.
			Sql: "query1",
			BindVariables: map[string]*querypb.BindVariable{
				"bv0": sqltypes.Int64BindVariable(0),
			},
		},
		{
			// This will go to shard.
			Sql: "query2",
			BindVariables: map[string]*querypb.BindVariable{
				"bv1": sqltypes.Int64BindVariable(1),
			},
		},
	}
	// shard 0 - has transaction
	// shard 1 - does not have transaction.
	session := &vtgatepb.Session{
		InTransaction: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{
			{
				Target:        &querypb.Target{Keyspace: "TestExecuteFailOnAutocommit", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY, Cell: "aa"},
				TransactionId: 123,
				TabletAlias:   nil,
			},
		},
		Autocommit: false,
	}
	_, errs := sc.ExecuteMultiShard(ctx, nil, rss, queries, econtext.NewSafeSession(session), true /*autocommit*/, false, nullResultsObserver{}, false)
	err := vterrors.Aggregate(errs)
	require.Error(t, err)
	require.Contains(t, err.Error(), "in autocommit mode, transactionID should be zero but was: 123")
	utils.MustMatch(t, 0, len(sbc0.Queries), "")
	utils.MustMatch(t, []*querypb.BoundQuery{queries[1]}, sbc1.Queries, "")
}

func TestFetchLastInsertIDResets(t *testing.T) {
	// This test verifies that each ExecuteMultiShard call passes the requested
	// FetchLastInsertID to the shards without mutating the shared session options.
	ks := "TestFetchLastInsertIDResets"
	ctx := utils.LeakCheckContext(t)

	createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	sbc0 := hc.AddTestTablet("aa", "0", 1, ks, "0", topodatapb.TabletType_PRIMARY, true, 1, nil)
	sbc1 := hc.AddTestTablet("aa", "1", 1, ks, "1", topodatapb.TabletType_PRIMARY, true, 1, nil)

	rss := []*srvtopo.ResolvedShard{{
		Target: &querypb.Target{
			Keyspace:   ks,
			Shard:      "0",
			TabletType: topodatapb.TabletType_PRIMARY,
		},
		Gateway: sbc0,
	}, {
		Target: &querypb.Target{
			Keyspace:   ks,
			Shard:      "1",
			TabletType: topodatapb.TabletType_PRIMARY,
		},
		Gateway: sbc1,
	}}
	queries := []*querypb.BoundQuery{{
		Sql: "query1",
		BindVariables: map[string]*querypb.BindVariable{
			"bv0": sqltypes.Int64BindVariable(0),
		},
	}, {
		Sql: "query2",
		BindVariables: map[string]*querypb.BindVariable{
			"bv1": sqltypes.Int64BindVariable(1),
		},
	}}
	tests := []struct {
		name               string
		initialSessionOpts *querypb.ExecuteOptions
		fetchLastInsertID  bool
		expectSessionNil   bool
		expectFetchLastID  *bool // nil means checkLastOptionNil, otherwise checkLastOption(*bool)
	}{
		{
			name:               "no session options, fetchLastInsertID = false",
			initialSessionOpts: nil,
			fetchLastInsertID:  false,
			expectSessionNil:   true,
			expectFetchLastID:  nil,
		},
		{
			name:               "no session options, fetchLastInsertID = true",
			initialSessionOpts: nil,
			fetchLastInsertID:  true,
			expectSessionNil:   true,

			expectFetchLastID: new(true),
		},
		{
			name:               "session options set, fetchLastInsertID = false",
			initialSessionOpts: &querypb.ExecuteOptions{},
			fetchLastInsertID:  false,
			expectSessionNil:   false,
			expectFetchLastID:  new(false),
		},
		{
			name:               "session options set, fetchLastInsertID = true",
			initialSessionOpts: &querypb.ExecuteOptions{},
			fetchLastInsertID:  true,
			expectSessionNil:   false,
			expectFetchLastID:  new(true),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			session := econtext.NewSafeSession(nil)
			session.Options = tt.initialSessionOpts

			checkLastOption := func(expected bool) {
				require.Len(t, sbc0.Options, 1)
				options := sbc0.Options[0]
				assert.Equal(t, expected, options.FetchLastInsertId)
				sbc0.Options = nil
			}
			checkLastOptionNil := func() {
				require.Len(t, sbc0.Options, 1)
				assert.Nil(t, sbc0.Options[0])
				sbc0.Options = nil
			}

			_, errs := sc.ExecuteMultiShard(ctx, nil, rss, queries, session, true /*autocommit*/, false, nullResultsObserver{}, tt.fetchLastInsertID)
			require.NoError(t, vterrors.Aggregate(errs))

			// The shared session options must not be mutated by the call; the
			// requested FetchLastInsertId travels on a per-call copy instead.
			if tt.expectSessionNil {
				assert.Nil(t, session.Options)
			} else {
				assert.NotNil(t, session.Options)
				assert.False(t, session.Options.FetchLastInsertId)
			}

			if tt.expectFetchLastID == nil {
				checkLastOptionNil()
			} else {
				checkLastOption(*tt.expectFetchLastID)
			}
		})
	}
}

func TestScatterConnSharedOptionsNoRace(t *testing.T) {
	// A streamed UNION runs each source through its own StreamExecuteMulti
	// against the same session. Setting FetchLastInsertId on the shared session
	// options in place raced with the sources marshalling those options for
	// their gRPC requests. The options must be copied per call.
	// ExecuteMultiShard shares the same session and copies the options the same
	// way, so it is raced here too. Meant to run under -race, where the shared
	// write would otherwise be reported.
	ks := "TestScatterConnSharedOptionsNoRace"
	ctx := utils.LeakCheckContext(t)

	createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	sbc0 := hc.AddTestTablet("aa", "0", 1, ks, "0", topodatapb.TabletType_PRIMARY, true, 1, nil)
	sbc1 := hc.AddTestTablet("aa", "1", 1, ks, "1", topodatapb.TabletType_PRIMARY, true, 1, nil)
	// The sandboxconn only serializes Execute and StreamExecute against
	// themselves, not against each other; mixing both here needs the shared
	// Queries slice locked.
	sbc0.RequireQueriesLocking()
	sbc1.RequireQueriesLocking()

	rss := []*srvtopo.ResolvedShard{{
		Target:  &querypb.Target{Keyspace: ks, Shard: "0", TabletType: topodatapb.TabletType_PRIMARY},
		Gateway: sbc0,
	}, {
		Target:  &querypb.Target{Keyspace: ks, Shard: "1", TabletType: topodatapb.TabletType_PRIMARY},
		Gateway: sbc1,
	}}
	bindVars := []map[string]*querypb.BindVariable{nil, nil}
	queries := []*querypb.BoundQuery{{Sql: "query1"}, {Sql: "query2"}}

	// A single session shared across all concurrent calls, as a streamed UNION does.
	session := econtext.NewSafeSession(&vtgatepb.Session{Options: &querypb.ExecuteOptions{}})

	var wg sync.WaitGroup
	for i := range 16 {
		fetchLastInsertID := i%2 == 0
		wg.Go(func() {
			errs := sc.StreamExecuteMulti(ctx, nil, "query", rss, bindVars, session, true /*autocommit*/, func(*sqltypes.Result) error {
				return nil
			}, nullResultsObserver{}, fetchLastInsertID)
			assert.NoError(t, vterrors.Aggregate(errs))
		})
		wg.Go(func() {
			_, errs := sc.ExecuteMultiShard(ctx, nil, rss, queries, session, true /*autocommit*/, false, nullResultsObserver{}, fetchLastInsertID)
			assert.NoError(t, vterrors.Aggregate(errs))
		})
	}
	wg.Wait()

	// The shared session options must not have been mutated by the concurrent calls.
	assert.False(t, session.Options.FetchLastInsertId)
}

func TestExecutePanic(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	createSandbox("TestExecutePanic")
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	sbc0 := hc.AddTestTablet("aa", "0", 1, "TestExecutePanic", "0", topodatapb.TabletType_PRIMARY, true, 1, nil)
	sbc1 := hc.AddTestTablet("aa", "1", 1, "TestExecutePanic", "1", topodatapb.TabletType_PRIMARY, true, 1, nil)
	sbc0.SetPanic(42)
	sbc1.SetPanic(42)
	rss := []*srvtopo.ResolvedShard{
		{
			Target: &querypb.Target{
				Keyspace:   "TestExecutePanic",
				Shard:      "0",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			Gateway: sbc0,
		},
		{
			Target: &querypb.Target{
				Keyspace:   "TestExecutePanic",
				Shard:      "1",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			Gateway: sbc1,
		},
	}
	queries := []*querypb.BoundQuery{
		{
			// This will fail to go to shard. It will be rejected at vtgate.
			Sql: "query1",
			BindVariables: map[string]*querypb.BindVariable{
				"bv0": sqltypes.Int64BindVariable(0),
			},
		},
		{
			// This will go to shard.
			Sql: "query2",
			BindVariables: map[string]*querypb.BindVariable{
				"bv1": sqltypes.Int64BindVariable(1),
			},
		},
	}
	// shard 0 - has transaction
	// shard 1 - does not have transaction.
	session := &vtgatepb.Session{
		InTransaction: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{
			{
				Target:        &querypb.Target{Keyspace: "TestExecutePanic", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY, Cell: "aa"},
				TransactionId: 123,
				TabletAlias:   nil,
			},
		},
		Autocommit: false,
	}

	logs := logtest.Capture(t, slog.LevelInfo)

	assert.Panics(t, func() {
		_, _ = sc.ExecuteMultiShard(ctx, nil, rss, queries, econtext.NewSafeSession(session), true /*autocommit*/, false, nullResultsObserver{}, false)
	})
	// The stack is the one captured in the goroutine that panicked. Match the
	// file name, since function names and paths vary with build flags.
	record := logs.Record(t, "caught a panic during parallel execution")
	assert.Equal(t, "ERROR", record["level"])
	assert.Contains(t, record["stack"], "scatter_conn.go")
}

func TestReservedOnMultiReplica(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "keyspace"
	createSandbox(keyspace)
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	sbc0_1 := hc.AddTestTablet("aa", "0", 1, keyspace, "0", topodatapb.TabletType_REPLICA, true, 1, nil)
	sbc0_2 := hc.AddTestTablet("aa", "2", 1, keyspace, "0", topodatapb.TabletType_REPLICA, true, 1, nil)
	//	sbc1 := hc.AddTestTablet("aa", "1", 1, keyspace, "1", topodatapb.TabletType_REPLICA, true, 1, nil)

	// empty results
	sbc0_1.SetResults([]*sqltypes.Result{{}})
	sbc0_2.SetResults([]*sqltypes.Result{{}})

	res := srvtopo.NewResolver(newSandboxForCells(ctx, []string{"aa"}), sc.gateway, "aa")

	session := econtext.NewSafeSession(&vtgatepb.Session{InTransaction: false, InReservedConn: true})
	destinations := []key.ShardDestination{key.DestinationShard("0")}
	for range 10 {
		executeOnShards(t, ctx, res, keyspace, sc, session, destinations)
		assert.EqualValues(t, 1, sbc0_1.ReserveCount.Load()+sbc0_2.ReserveCount.Load(), "sbc0 reserve count")
		assert.EqualValues(t, 0, sbc0_1.BeginCount.Load()+sbc0_2.BeginCount.Load(), "sbc0 begin count")
	}
}

func TestReservedBeginTableDriven(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	type testAction struct {
		transaction, reserved    bool
		shards                   []string
		sbc0Reserve, sbc1Reserve int64
		sbc0Begin, sbc1Begin     int64
	}
	type testCase struct {
		name    string
		actions []testAction
	}

	tests := []testCase{{
		name: "begin",
		actions: []testAction{
			{
				shards:      []string{"0"},
				transaction: true,
				sbc0Begin:   1,
			}, {
				shards:      []string{"0", "1"},
				transaction: true,
				sbc1Begin:   1,
			}, {
				shards:      []string{"0", "1"},
				transaction: true,
				// nothing needs to be done
			},
		},
	}, {
		name: "reserve",
		actions: []testAction{
			{
				shards:      []string{"1"},
				reserved:    true,
				sbc1Reserve: 1,
			}, {
				shards:      []string{"0", "1"},
				reserved:    true,
				sbc0Reserve: 1,
			}, {
				shards:   []string{"0", "1"},
				reserved: true,
				// nothing needs to be done
			},
		},
	}, {
		name: "reserve everywhere",
		actions: []testAction{
			{
				shards:      []string{"0", "1"},
				reserved:    true,
				sbc0Reserve: 1,
				sbc1Reserve: 1,
			},
		},
	}, {
		name: "begin then reserve",
		actions: []testAction{
			{
				shards:      []string{"0"},
				transaction: true,
				sbc0Begin:   1,
			}, {
				shards:      []string{"0", "1"},
				transaction: true,
				reserved:    true,
				sbc0Reserve: 1,
				sbc1Reserve: 1,
				sbc1Begin:   1,
			},
		},
	}, {
		name: "reserve then begin",
		actions: []testAction{
			{
				shards:      []string{"1"},
				reserved:    true,
				sbc1Reserve: 1,
			}, {
				shards:      []string{"0"},
				transaction: true,
				reserved:    true,
				sbc0Reserve: 1,
				sbc0Begin:   1,
			}, {
				shards:      []string{"0", "1"},
				transaction: true,
				reserved:    true,
				sbc1Begin:   1,
			},
		},
	}, {
		name: "reserveBegin",
		actions: []testAction{
			{
				shards:      []string{"1"},
				transaction: true,
				reserved:    true,
				sbc1Reserve: 1,
				sbc1Begin:   1,
			}, {
				shards:      []string{"0"},
				transaction: true,
				reserved:    true,
				sbc0Reserve: 1,
				sbc0Begin:   1,
			}, {
				shards:      []string{"0", "1"},
				transaction: true,
				reserved:    true,
				// nothing needs to be done
			},
		},
	}, {
		name: "reserveBegin everywhere",
		actions: []testAction{
			{
				shards:      []string{"0", "1"},
				transaction: true,
				reserved:    true,
				sbc0Reserve: 1,
				sbc0Begin:   1,
				sbc1Reserve: 1,
				sbc1Begin:   1,
			},
		},
	}}
	for _, test := range tests {
		keyspace := "keyspace"
		createSandbox(keyspace)
		hc := discovery.NewFakeHealthCheck(nil)
		sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
		sbc0 := hc.AddTestTablet("aa", "0", 1, keyspace, "0", topodatapb.TabletType_REPLICA, true, 1, nil)
		sbc1 := hc.AddTestTablet("aa", "1", 1, keyspace, "1", topodatapb.TabletType_REPLICA, true, 1, nil)

		// empty results
		sbc0.SetResults([]*sqltypes.Result{{}})
		sbc1.SetResults([]*sqltypes.Result{{}})

		res := srvtopo.NewResolver(newSandboxForCells(ctx, []string{"aa"}), sc.gateway, "aa")

		t.Run(test.name, func(t *testing.T) {
			session := econtext.NewSafeSession(&vtgatepb.Session{})
			for _, action := range test.actions {
				session.Session.InTransaction = action.transaction
				session.Session.InReservedConn = action.reserved
				var destinations []key.ShardDestination
				for _, shard := range action.shards {
					destinations = append(destinations, key.DestinationShard(shard))
				}
				executeOnShards(t, ctx, res, keyspace, sc, session, destinations)
				assert.Equal(t, action.sbc0Reserve, sbc0.ReserveCount.Load(), "sbc0 reserve count")
				assert.Equal(t, action.sbc0Begin, sbc0.BeginCount.Load(), "sbc0 begin count")
				assert.Equal(t, action.sbc1Reserve, sbc1.ReserveCount.Load(), "sbc1 reserve count")
				assert.Equal(t, action.sbc1Begin, sbc1.BeginCount.Load(), "sbc1 begin count")
				sbc0.BeginCount.Store(0)
				sbc0.ReserveCount.Store(0)
				sbc1.BeginCount.Store(0)
				sbc1.ReserveCount.Store(0)
			}
		})
	}
}

func TestReservedConnFail(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "keyspace"
	createSandbox(keyspace)
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	sbc0 := hc.AddTestTablet("aa", "0", 1, keyspace, "0", topodatapb.TabletType_REPLICA, true, 1, nil)
	_ = hc.AddTestTablet("aa", "1", 1, keyspace, "1", topodatapb.TabletType_REPLICA, true, 1, nil)
	res := srvtopo.NewResolver(newSandboxForCells(ctx, []string{"aa"}), sc.gateway, "aa")

	session := econtext.NewSafeSession(&vtgatepb.Session{InTransaction: false, InReservedConn: true})
	destinations := []key.ShardDestination{key.DestinationShard("0")}

	executeOnShards(t, ctx, res, keyspace, sc, session, destinations)
	assert.Len(t, session.ShardSessions, 1)
	oldRId := session.Session.ShardSessions[0].ReservedId

	sbc0.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection")
	_ = executeOnShardsReturnsErr(t, ctx, res, keyspace, sc, session, destinations)
	assert.Len(t, sbc0.Queries, 3, "1 for the successful run, one for the failed attempt, and one for the retry")
	require.Len(t, session.ShardSessions, 1)
	assert.NotEqual(t, oldRId, session.Session.ShardSessions[0].ReservedId, "should have recreated a reserved connection since the last connection was lost")
	oldRId = session.Session.ShardSessions[0].ReservedId

	sbc0.Queries = nil
	sbc0.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.ERQueryInterrupted, sqlerror.SSUnknownSQLState, "transaction 123 not found")
	_ = executeOnShardsReturnsErr(t, ctx, res, keyspace, sc, session, destinations)
	assert.Len(t, sbc0.Queries, 2, "one for the failed attempt, and one for the retry")
	require.Len(t, session.ShardSessions, 1)
	assert.NotEqual(t, oldRId, session.Session.ShardSessions[0].ReservedId, "should have recreated a reserved connection since the last connection was lost")
	oldRId = session.Session.ShardSessions[0].ReservedId

	sbc0.Queries = nil
	sbc0.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.ERQueryInterrupted, sqlerror.SSUnknownSQLState, "transaction 123 ended at 2020-01-20")
	_ = executeOnShardsReturnsErr(t, ctx, res, keyspace, sc, session, destinations)
	assert.Len(t, sbc0.Queries, 2, "one for the failed attempt, and one for the retry")
	require.Len(t, session.ShardSessions, 1)
	assert.NotEqual(t, oldRId, session.Session.ShardSessions[0].ReservedId, "should have recreated a reserved connection since the last connection was lost")
	oldRId = session.Session.ShardSessions[0].ReservedId

	sbc0.Queries = nil
	sbc0.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.ERQueryInterrupted, sqlerror.SSUnknownSQLState, "transaction 123 in use: for tx killer rollback")
	_ = executeOnShardsReturnsErr(t, ctx, res, keyspace, sc, session, destinations)
	assert.Len(t, sbc0.Queries, 2, "one for the failed attempt, and one for the retry")
	require.Len(t, session.ShardSessions, 1)
	assert.NotEqual(t, oldRId, session.Session.ShardSessions[0].ReservedId, "should have recreated a reserved connection since the last connection was lost")
	oldRId = session.Session.ShardSessions[0].ReservedId

	sbc0.Queries = nil
	sbc0.EphemeralShardErr = vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, "operation not allowed in state NOT_SERVING during query: query1")
	_ = executeOnShardsReturnsErr(t, ctx, res, keyspace, sc, session, destinations)
	assert.Len(t, sbc0.Queries, 2, "one for the failed attempt, and one for the retry")
	require.Len(t, session.ShardSessions, 1)
	assert.NotEqual(t, oldRId, session.Session.ShardSessions[0].ReservedId, "should have recreated a reserved connection since the last connection was lost")
	oldRId = session.Session.ShardSessions[0].ReservedId

	sbc0.Queries = nil
	sbc0.EphemeralShardErr = vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "invalid tablet type: REPLICA, want: PRIMARY")
	_ = executeOnShardsReturnsErr(t, ctx, res, keyspace, sc, session, destinations)
	assert.Len(t, sbc0.Queries, 2, "one for the failed attempt, and one for the retry")
	require.Len(t, session.ShardSessions, 1)
	assert.NotEqual(t, oldRId, session.Session.ShardSessions[0].ReservedId, "should have recreated a reserved connection since the last connection was lost")
	oldRId = session.Session.ShardSessions[0].ReservedId
	oldAlias := session.Session.ShardSessions[0].TabletAlias

	// Test Setup
	tablet0 := sbc0.Tablet()
	ths := hc.GetHealthyTabletStats(&querypb.Target{
		Keyspace:   tablet0.GetKeyspace(),
		Shard:      tablet0.GetShard(),
		TabletType: tablet0.GetType(),
	})
	sbc0Th := ths[0]
	sbc0Th.Serving = false
	sbc0.NotServing = true
	sbc0Rep := hc.AddTestTablet("aa", "0", 2, keyspace, "0", topodatapb.TabletType_REPLICA, true, 1, nil)

	sbc0.Queries = nil
	sbc0.ExecCount.Store(0)
	_ = executeOnShardsReturnsErr(t, ctx, res, keyspace, sc, session, destinations)
	assert.EqualValues(t, 1, sbc0.ExecCount.Load(), "first attempt should be made on original tablet")
	assert.Empty(t, sbc0.Queries, "no query should be executed on it")
	assert.Len(t, sbc0Rep.Queries, 1, "this attempt on new healthy tablet should pass")
	require.Len(t, session.ShardSessions, 1)
	assert.NotEqual(t, oldRId, session.Session.ShardSessions[0].ReservedId, "should have recreated a reserved connection since the last connection was lost")
	assert.NotEqual(t, oldAlias, session.Session.ShardSessions[0].TabletAlias, "tablet alias should have changed as this is a different tablet")
	oldRId = session.Session.ShardSessions[0].ReservedId
	oldAlias = session.Session.ShardSessions[0].TabletAlias

	// Test Setup
	tablet0Rep := sbc0Rep.Tablet()
	newThs := hc.GetHealthyTabletStats(&querypb.Target{
		Keyspace:   tablet0Rep.GetKeyspace(),
		Shard:      tablet0Rep.GetShard(),
		TabletType: tablet0Rep.GetType(),
	})
	sbc0RepTh := newThs[0]
	sbc0RepTh.Target = &querypb.Target{
		Keyspace:   tablet0Rep.GetKeyspace(),
		Shard:      tablet0Rep.GetShard(),
		TabletType: topodatapb.TabletType_SPARE,
	}
	sbc0Rep.Tablet().Type = topodatapb.TabletType_SPARE
	sbc0Th.Serving = true
	sbc0.NotServing = false
	sbc0.ExecCount.Store(0)

	sbc0Rep.Queries = nil
	sbc0Rep.ExecCount.Store(0)
	_ = executeOnShardsReturnsErr(t, ctx, res, keyspace, sc, session, destinations)
	assert.EqualValues(t, 1, sbc0Rep.ExecCount.Load(), "first attempt should be made on the changed tablet type")
	assert.Empty(t, sbc0Rep.Queries, "no query should be executed on it")
	assert.Len(t, sbc0.Queries, 1, "this attempt should pass as it is on new healthy tablet and matches the target")
	require.Len(t, session.ShardSessions, 1)
	assert.NotEqual(t, oldRId, session.Session.ShardSessions[0].ReservedId, "should have recreated a reserved connection since the last connection was lost")
	assert.NotEqual(t, oldAlias, session.Session.ShardSessions[0].TabletAlias, "tablet alias should have changed as this is a different tablet")
}

// TestEndActionRollbackMarking pins which shard-error codes mark the
// transaction for rollback. The DEADLINE_EXCEEDED and CANCELED rows are the
// contract the tablet's brief-hold wait-out (TxPool.GetAndLock) relies on: a
// caller whose own context ends the wait for an internal keepalive or
// activity-refresh hold never acquired the connection, so its error must not
// roll back an otherwise untouched transaction — which the ABORTED shape
// would.
func TestEndActionRollbackMarking(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "keyspace"
	createSandbox(keyspace)
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	target := &querypb.Target{Keyspace: keyspace, Shard: "0", TabletType: topodatapb.TabletType_PRIMARY}

	cases := []struct {
		name         string
		err          error
		mustRollback bool
	}{{
		name: "deadline-ended brief-hold wait",
		err: vterrors.Errorf(vtrpcpb.Code_DEADLINE_EXCEEDED,
			"transaction 123: context deadline exceeded: in use: for temp-table activity refresh"),
		mustRollback: false,
	}, {
		name: "canceled brief-hold wait",
		err: vterrors.Errorf(vtrpcpb.Code_CANCELED,
			"transaction 123: context canceled: in use: for reserved connection keepalive"),
		mustRollback: false,
	}, {
		name:         "aborted in-use",
		err:          vterrors.Errorf(vtrpcpb.Code_ABORTED, "transaction 123: in use: for query"),
		mustRollback: true,
	}, {
		name:         "resource exhausted",
		err:          vterrors.Errorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, "pool full"),
		mustRollback: true,
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session := econtext.NewSafeSession(&vtgatepb.Session{InTransaction: true})
			startTime, statsKey := sc.startAction("Execute", target)
			err := tc.err
			sc.endAction(startTime, &concurrency.AllErrorRecorder{}, statsKey, &err, session)
			assert.Equal(t, tc.mustRollback, session.MustRollback())
		})
	}
}

func TestIsConnClosed(t *testing.T) {
	testCases := []struct {
		name      string
		err       error
		conClosed bool
	}{{
		"server gone",
		sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSNetError, ""),
		true,
	}, {
		"connection lost",
		sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSNetError, ""),
		true,
	}, {
		"tx ended",
		sqlerror.NewSQLError(sqlerror.ERQueryInterrupted, sqlerror.SSUnknownSQLState, "transaction 111 ended at ..."),
		true,
	}, {
		"tx not found",
		sqlerror.NewSQLError(sqlerror.ERQueryInterrupted, sqlerror.SSUnknownSQLState, "transaction 111 not found ..."),
		true,
	}, {
		"tx not found missing tx id",
		sqlerror.NewSQLError(sqlerror.ERQueryInterrupted, sqlerror.SSUnknownSQLState, "transaction not found"),
		false,
	}, {
		"tx getting killed by tx killer",
		sqlerror.NewSQLError(sqlerror.ERQueryInterrupted, sqlerror.SSUnknownSQLState, "transaction 111 in use: for tx killer rollback"),
		true,
	}}

	for _, tCase := range testCases {
		t.Run(tCase.name, func(t *testing.T) {
			assert.Equal(t, tCase.conClosed, wasConnectionClosed(tCase.err))
		})
	}
}

// TestActionInfoWithTabletAlias tests the actionInfo function with tablet-specific routing.
func TestActionInfoWithTabletAlias(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	target := &querypb.Target{
		Keyspace:   "ks",
		Shard:      "-80",
		TabletType: topodatapb.TabletType_PRIMARY,
	}
	tabletAlias := &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}

	t.Run("non-transactional with tablet alias", func(t *testing.T) {
		session := econtext.NewSafeSession(&vtgatepb.Session{})
		session.SetTargetTabletAlias(tabletAlias)

		info, shardSession, err := actionInfo(ctx, target, session, false, vtgatepb.TransactionMode_MULTI)
		require.NoError(t, err)
		assert.Nil(t, shardSession)
		assert.Equal(t, nothing, info.actionNeeded)
		assert.Equal(t, tabletAlias, info.alias)
	})

	t.Run("transaction begin with tablet alias", func(t *testing.T) {
		session := econtext.NewSafeSession(&vtgatepb.Session{
			InTransaction: true,
		})
		session.SetTargetTabletAlias(tabletAlias)

		info, shardSession, err := actionInfo(ctx, target, session, false, vtgatepb.TransactionMode_MULTI)
		require.NoError(t, err)
		assert.Nil(t, shardSession)
		assert.Equal(t, begin, info.actionNeeded)
		assert.Equal(t, tabletAlias, info.alias)
	})

	t.Run("existing transaction with different tablet alias errors", func(t *testing.T) {
		session := econtext.NewSafeSession(&vtgatepb.Session{
			InTransaction: true,
			ShardSessions: []*vtgatepb.Session_ShardSession{{
				Target:        target,
				TransactionId: 12345,
				TabletAlias:   &topodatapb.TabletAlias{Cell: "zone1", Uid: 50},
			}},
		})
		session.SetTargetTabletAlias(tabletAlias) // zone1-100, different from zone1-50

		_, _, err := actionInfo(ctx, target, session, false, vtgatepb.TransactionMode_MULTI)
		require.ErrorContains(t, err, "cannot change tablet target mid-transaction")
	})

	t.Run("no tablet alias - existing behavior", func(t *testing.T) {
		session := econtext.NewSafeSession(&vtgatepb.Session{})

		info, shardSession, err := actionInfo(ctx, target, session, false, vtgatepb.TransactionMode_MULTI)
		require.NoError(t, err)
		assert.Nil(t, shardSession)
		assert.Equal(t, nothing, info.actionNeeded)
		assert.Nil(t, info.alias)
	})
}

// settingsEnv is an executor over the TestExecutor keyspace with a primary on
// every shard, and a replica and an rdonly tablet on -20.
type settingsEnv struct {
	ctx       context.Context
	executor  *Executor
	primaries map[string]*sandboxconn.SandboxConn
	replica   *sandboxconn.SandboxConn
	rdonly    *sandboxconn.SandboxConn
	lookup    *sandboxconn.SandboxConn
}

func newSettingsEnv(t *testing.T) *settingsEnv {
	ctx, cancel := context.WithCancel(t.Context())
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)

	// Other tests leave keyspaces in the sandbox registry, and one that sorts
	// first would take the lock functions, so this env sees only its own.
	sandboxMu.Lock()
	saved := ksToSandbox
	ksToSandbox = map[string]*sandbox{}
	sandboxMu.Unlock()
	t.Cleanup(func() {
		sandboxMu.Lock()
		ksToSandbox = saved
		sandboxMu.Unlock()
	})

	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	sb := createSandbox(KsTestUnsharded)
	sb.VSchema = unshardedVSchema

	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	env := &settingsEnv{ctx: ctx, primaries: map[string]*sandboxconn.SandboxConn{}}
	for _, shard := range []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"} {
		env.primaries[shard] = hc.AddTestTablet(cell, shard, 1, KsTestSharded, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
	}
	env.replica = hc.AddTestTablet(cell, "-20-replica", 1, KsTestSharded, "-20", topodatapb.TabletType_REPLICA, true, 1, nil)
	env.rdonly = hc.AddTestTablet(cell, "-20-rdonly", 1, KsTestSharded, "-20", topodatapb.TabletType_RDONLY, true, 1, nil)
	env.lookup = hc.AddTestTablet(cell, "0", 1, KsTestUnsharded, "0", topodatapb.TabletType_PRIMARY, true, 1, nil)

	vtEnv, err := vtenv.New(vtenv.Options{MySQLServerVersion: "8.0.30"})
	require.NoError(t, err)
	env.executor = NewExecutor(ctx, vtEnv, serv, cell, resolver, createExecutorConfig(), false, DefaultPlanCache(), nil, querypb.ExecuteOptions_Gen4, NewDynamicViperConfig())
	env.executor.SetQueryLogger(streamlog.New[*logstats.LogStats]("VTGate", queryLogBufferSize))
	key.AnyShardPicker = DestinationAnyShardPickerFirstShard{}

	t.Cleanup(func() {
		env.executor.Close()
		cancel()
	})
	return env
}

func (env *settingsEnv) exec(t *testing.T, session *econtext.SafeSession, sql string) {
	t.Helper()
	_, err := env.executor.Execute(env.ctx, nil, "TestSettingsCatchup", session, sql, nil, false)
	require.NoError(t, err, sql)
}

func (env *settingsEnv) execErr(session *econtext.SafeSession, sql string) error {
	_, err := env.executor.Execute(env.ctx, nil, "TestSettingsCatchup", session, sql, nil, false)
	return err
}

func (env *settingsEnv) streamExec(t *testing.T, session *econtext.SafeSession, sql string) {
	t.Helper()
	err := env.executor.StreamExecute(env.ctx, nil, "TestSettingsCatchup", session, sql, nil, false, func(*sqltypes.Result) error { return nil })
	require.NoError(t, err, sql)
}

// sentQuery is a statement a sandbox received through Execute, with the
// reserved ID it ran on.
type sentQuery struct {
	sql        string
	reservedID int64
}

// sent returns the statements sbc received through Execute since the last
// call, and forgets them.
func sent(sbc *sandboxconn.SandboxConn) []sentQuery {
	queries := sbc.GetQueries()
	ids := sbc.GetExecuteReservedIDs()
	out := make([]sentQuery, len(queries))
	for i, q := range queries {
		out[i] = sentQuery{sql: q.Sql}
		if i < len(ids) {
			out[i].reservedID = ids[i]
		}
	}
	sbc.ClearQueries()
	sbc.ExecuteReservedIDs = nil
	return out
}

func assertSent(t *testing.T, sbc *sandboxconn.SandboxConn, want ...sentQuery) {
	t.Helper()
	if len(want) == 0 {
		want = []sentQuery{}
	}
	assert.Equal(t, want, sent(sbc))
}

func sqls(queries []sentQuery) []string {
	out := make([]string, len(queries))
	for i, q := range queries {
		out[i] = q.sql
	}
	return out
}

// reservedSession returns a session that already uses reserved
// connections, as one does after it created a temporary table.
func reservedSession(target string) *econtext.SafeSession {
	return econtext.NewAutocommitSession(&vtgatepb.Session{
		TargetString:         target,
		EnableSystemSettings: true,
		InReservedConn:       true,
	})
}

func evalResult(value string) *sqltypes.Result {
	return sqltypes.MakeTestResult(sqltypes.MakeTestFields("v", "varchar"), value)
}

func shardSessionFor(t *testing.T, session *econtext.SafeSession, shard string, tabletType topodatapb.TabletType) *vtgatepb.Session_ShardSession {
	t.Helper()
	for _, ss := range session.ShardSessions {
		if ss.Target.Shard == shard && ss.Target.TabletType == tabletType {
			return ss
		}
	}
	require.Failf(t, "no shard session", "%s@%s", shard, tabletType)
	return nil
}

// behindReplica returns a session whose -20 replica connection missed a
// targeted SET of time_zone under @rdonly, with the session targeting the
// replica again, and the replica's reserved ID.
func behindReplica(t *testing.T, env *settingsEnv) (*econtext.SafeSession, int64) {
	t.Helper()
	session := reservedSession(KsTestSharded + ":-20@replica")
	env.exec(t, session, "select 1 from user")
	replicaID := shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA).ReservedId
	env.exec(t, session, "use `"+KsTestSharded+":-20@rdonly`")
	env.rdonly.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	env.exec(t, session, "use `"+KsTestSharded+":-20@replica`")
	sent(env.replica)
	sent(env.rdonly)
	return session, replicaID
}

// setTimeZoneOn20to40 changes the session's time_zone with a SET targeted at
// 20-40, then targets the keyspace again.
func setTimeZoneOn20to40(t *testing.T, env *settingsEnv, session *econtext.SafeSession, value string) {
	t.Helper()
	env.exec(t, session, "use `"+KsTestSharded+":20-40`")
	env.primaries["20-40"].SetResults([]*sqltypes.Result{evalResult(value)})
	env.exec(t, session, "set time_zone = '"+value+"'")
	env.exec(t, session, "use "+KsTestSharded)
}

// TestTargetedSetCatchUp: a SET under @rdonly reaches the replica connection
// the session reserved earlier before its next query.
func TestTargetedSetCatchUp(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded + ":-20@replica")

	env.exec(t, session, "select 1 from user")
	replicaID := shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA).ReservedId
	require.NotZero(t, replicaID)

	env.exec(t, session, "use `"+KsTestSharded+":-20@rdonly`")
	env.exec(t, session, "select 1 from user")
	sent(env.replica)
	sent(env.rdonly)

	env.rdonly.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	rdonlyID := shardSessionFor(t, session, "-20", topodatapb.TabletType_RDONLY).ReservedId
	assertSent(t, env.rdonly,
		sentQuery{sql: "select '+01:00' from dual", reservedID: rdonlyID},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: rdonlyID},
	)
	assertSent(t, env.replica)

	env.exec(t, session, "use `"+KsTestSharded+":-20@replica`")
	env.exec(t, session, "select 1 from user")
	assertSent(t, env.replica,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: replicaID},
		sentQuery{sql: "select 1 from `user`", reservedID: replicaID},
	)
	assert.Equal(t, replicaID, shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA).ReservedId)

	env.exec(t, session, "select 1 from user")
	assertSent(t, env.replica, sentQuery{sql: "select 1 from `user`", reservedID: replicaID})

	// storing the value moved the session past the version the rdonly
	// connection recorded, so it repeats the settings once
	env.exec(t, session, "use `"+KsTestSharded+":-20@rdonly`")
	env.exec(t, session, "select 1 from user")
	assertSent(t, env.rdonly,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: rdonlyID},
		sentQuery{sql: "select 1 from `user`", reservedID: rdonlyID},
	)
}

// TestTargetedSetCatchUpAcrossShardsAndKeyspaces: a SET targeted at one shard
// reaches the connections the session holds on other shards and in other
// keyspaces before their next query.
func TestTargetedSetCatchUpAcrossShardsAndKeyspaces(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded + ":-20")

	env.exec(t, session, "select 1 from user")
	firstID := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId
	env.exec(t, session, "use "+KsTestUnsharded)
	env.exec(t, session, "select 1 from main1")
	lookupID := shardSessionFor(t, session, "0", topodatapb.TabletType_PRIMARY).ReservedId
	sent(env.primaries["-20"])
	sent(env.lookup)

	setTimeZoneOn20to40(t, env, session, "+01:00")
	assertSent(t, env.primaries["-20"])
	assertSent(t, env.lookup)

	env.exec(t, session, "select 1 from user")
	assertSent(t, env.primaries["-20"],
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: firstID},
		sentQuery{sql: "select 1 from `user`", reservedID: firstID},
	)

	env.exec(t, session, "use "+KsTestUnsharded)
	env.exec(t, session, "select 1 from main1")
	assertSent(t, env.lookup,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: lookupID},
		sentQuery{sql: "select 1 from main1", reservedID: lookupID},
	)
}

// TestUntargetedSetCatchUp is #21015: an untargeted SET sends nothing to the
// session's connections, so none can fail it, and each catches up on its
// next query. A connection whose catch-up fails fails that query, which is
// not sent, stays behind on the same reservation, and catches up once the
// failure clears.
func TestUntargetedSetCatchUp(t *testing.T) {
	for _, tc := range []struct {
		name, set, probe, probeFields, probeTypes, probeRow, settings string
		// hint is the SET_VAR hint the session adds to a select
		hint string
	}{{
		name:        "sql_mode",
		set:         "set sql_mode = 'STRICT_TRANS_TABLES'",
		probe:       "select @@sql_mode orig, 'STRICT_TRANS_TABLES' new",
		probeFields: "orig|new", probeTypes: "varchar|varchar", probeRow: "|STRICT_TRANS_TABLES",
		settings: "set sql_mode = 'STRICT_TRANS_TABLES'",
		hint:     "/*+ SET_VAR(sql_mode = 'STRICT_TRANS_TABLES') */ ",
	}, {
		name:        "time_zone",
		set:         "set time_zone = '+01:00'",
		probe:       "select '+01:00' from dual where @@time_zone != '+01:00'",
		probeFields: "v", probeTypes: "varchar", probeRow: "+01:00",
		settings: "set time_zone = '+01:00'",
	}} {
		t.Run(tc.name, func(t *testing.T) {
			env := newSettingsEnv(t)
			session := reservedSession(KsTestSharded)
			first, other := env.primaries["-20"], env.primaries["40-60"]

			env.exec(t, session, "select 1 from user where id = 1")
			env.exec(t, session, "select 1 from user where id = 3")
			firstID := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId
			otherID := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).ReservedId
			sent(first)
			sent(other)

			first.SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields(tc.probeFields, tc.probeTypes), tc.probeRow)})
			other.MustFailExecute[sqlparser.StmtSet] = 1
			env.exec(t, session, tc.set)
			assertSent(t, first, sentQuery{sql: tc.probe, reservedID: firstID})
			assertSent(t, other)

			require.ErrorContains(t, env.execErr(session, "select 1 from user where id = 3"), "failed query: "+tc.settings)
			assertSent(t, other, sentQuery{sql: tc.settings, reservedID: otherID})
			ss := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY)
			assert.Equal(t, otherID, ss.ReservedId)
			assert.Zero(t, ss.SettingsVersion)

			env.exec(t, session, "select 1 from user where id = 3")
			assertSent(t, other,
				sentQuery{sql: tc.settings, reservedID: otherID},
				sentQuery{sql: "select " + tc.hint + "1 from `user` where id = 3", reservedID: otherID},
			)

			env.exec(t, session, "select 1 from user where id = 1")
			assertSent(t, first,
				sentQuery{sql: tc.settings, reservedID: firstID},
				sentQuery{sql: "select " + tc.hint + "1 from `user` where id = 1", reservedID: firstID},
			)
		})
	}
}

// TestCatchUpLostConnection: a connection lost during its catch-up is
// reserved again with the session's settings as pre-queries, and records the
// session's version.
func TestCatchUpLostConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, oldID := behindReplica(t, env)

	env.replica.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection")
	env.exec(t, session, "select 1 from user")

	ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA)
	assert.NotEqual(t, oldID, ss.ReservedId)
	assert.Equal(t, session.SettingsVersion, ss.SettingsVersion)
	assertSent(t, env.replica,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: oldID},
		// the new reservation's pre-query, then the select, once
		sentQuery{sql: "set time_zone = '+01:00'"},
		sentQuery{sql: "select 1 from `user`", reservedID: ss.ReservedId},
	)
	assert.Len(t, session.ShardSessions, 2)
}

// TestCatchUpThenQueryFails: a catch-up that succeeds is recorded even when
// the query after it fails.
func TestCatchUpThenQueryFails(t *testing.T) {
	env := newSettingsEnv(t)
	session, replicaID := behindReplica(t, env)

	env.replica.MustFailExecute[sqlparser.StmtSelect] = 1
	require.ErrorContains(t, env.execErr(session, "select 1 from user"), "failed query: select 1 from `user`")
	assertSent(t, env.replica,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: replicaID},
		sentQuery{sql: "select 1 from `user`", reservedID: replicaID},
	)
	assert.Equal(t, session.SettingsVersion, shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA).SettingsVersion)

	env.exec(t, session, "select 1 from user")
	assertSent(t, env.replica, sentQuery{sql: "select 1 from `user`", reservedID: replicaID})
}

// TestCatchUpVersions: a shard session without a version, as an older vtgate
// leaves it, catches up once in a session whose settings a newer vtgate
// changed, and not at all in a session at version 0.
func TestCatchUpVersions(t *testing.T) {
	env := newSettingsEnv(t)
	newSession := func(version uint64) *econtext.SafeSession {
		return econtext.NewSafeSession(&vtgatepb.Session{
			Autocommit:             true,
			TargetString:           KsTestSharded + ":-20@replica",
			EnableSystemSettings:   true,
			InReservedConn:         true,
			SystemVariables:        map[string]string{"time_zone": "'+01:00'"},
			SettingsVersion:        version,
			SystemVariableVersions: map[string]uint64{"time_zone": version},
			ShardSessions: []*vtgatepb.Session_ShardSession{{
				Target:      &querypb.Target{Keyspace: KsTestSharded, Shard: "-20", TabletType: topodatapb.TabletType_REPLICA},
				TabletAlias: env.replica.Tablet().Alias,
				ReservedId:  7,
			}},
		})
	}

	session := newSession(3)
	env.exec(t, session, "select 1 from user")
	env.exec(t, session, "select 1 from user")
	assertSent(t, env.replica,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: 7},
		sentQuery{sql: "select 1 from `user`", reservedID: 7},
		sentQuery{sql: "select 1 from `user`", reservedID: 7},
	)

	env.exec(t, newSession(0), "select 1 from user")
	assertSent(t, env.replica, sentQuery{sql: "select 1 from `user`", reservedID: 7})
}

// TestCatchUpStreaming: a streaming query catches up a behind connection.
func TestCatchUpStreaming(t *testing.T) {
	env := newSettingsEnv(t)
	session, _ := behindReplica(t, env)

	env.streamExec(t, session, "select 1 from user")
	assert.Equal(t, []string{"set time_zone = '+01:00'", "select 1 from `user`"}, sqls(sent(env.replica)))
	assert.Equal(t, session.SettingsVersion, shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA).SettingsVersion)

	env.streamExec(t, session, "select 1 from user")
	assert.Equal(t, []string{"select 1 from `user`"}, sqls(sent(env.replica)))
}

// TestCatchUpStreamingUnion runs a UNION whose two sources stream in parallel
// over the same behind connections, for the race detector: both read and
// record the connection's version on one shard session.
func TestCatchUpStreamingUnion(t *testing.T) {
	env := newSettingsEnv(t)
	for _, sbc := range env.primaries {
		sbc.RequireQueriesLocking()
	}
	session := reservedSession(KsTestSharded)
	env.exec(t, session, "select 1 from user")
	require.Len(t, session.ShardSessions, 8)
	setTimeZoneOn20to40(t, env, session, "+01:00")
	for _, sbc := range env.primaries {
		sent(sbc)
	}

	env.streamExec(t, session, "(select id from user limit 10) union all (select id from music limit 10)")
	require.Len(t, session.ShardSessions, 8)
	for shard, sbc := range env.primaries {
		ss := shardSessionFor(t, session, shard, topodatapb.TabletType_PRIMARY)
		assert.Equal(t, session.SettingsVersion, ss.SettingsVersion, shard)
		got := sqls(sent(sbc))
		assert.Equal(t, "set time_zone = '+01:00'", got[0], shard)
		assert.Contains(t, got, "select id from `user` limit 10", shard)
		assert.Contains(t, got, "select id from music limit 10", shard)
	}
}

// TestCatchUpMirroredSource runs a mirrored query whose source catches up a
// behind connection while the mirror clones the session, for the race
// detector.
func TestCatchUpMirroredSource(t *testing.T) {
	saved := sandboxMirrorRules
	setSandboxMirrorRules(fmt.Sprintf(`{"rules": [{"from_table": "%s.main1", "to_table": "%s.user", "percent": 100}]}`, KsTestUnsharded, KsTestSharded))
	t.Cleanup(func() { setSandboxMirrorRules(saved) })
	env := newSettingsEnv(t)
	session := reservedSession(KsTestUnsharded)
	// reserve through a table that is not mirrored
	env.exec(t, session, "select id from simple")
	lookupID := shardSessionFor(t, session, "0", topodatapb.TabletType_PRIMARY).ReservedId

	for _, value := range []string{"+01:00", "+02:00", "+03:00"} {
		env.lookup.SetResults([]*sqltypes.Result{evalResult(value)})
		env.exec(t, session, "set time_zone = '"+value+"'")
		sent(env.lookup)

		env.exec(t, session, "select id from main1")
		assertSent(t, env.lookup,
			sentQuery{sql: "set time_zone = '" + value + "'", reservedID: lookupID},
			sentQuery{sql: "select id from main1", reservedID: lookupID},
		)
	}
}

// TestCatchUpBeforeBegin: a behind connection catches up before the
// transaction begins on it, so a stored transaction setting applies to it.
func TestCatchUpBeforeBegin(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded + ":-20")
	first := env.primaries["-20"]
	env.exec(t, session, "select 1 from user")
	firstID := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId
	env.exec(t, session, "use `"+KsTestSharded+":20-40`")
	env.primaries["20-40"].SetResults([]*sqltypes.Result{evalResult("READ-COMMITTED")})
	env.exec(t, session, "set transaction_isolation = 'READ-COMMITTED'")
	env.exec(t, session, "use `"+KsTestSharded+":-20`")
	sent(first)

	env.exec(t, session, "begin")
	env.exec(t, session, "select 1 from user")
	assertSent(t, first,
		sentQuery{sql: "set transaction_isolation = 'READ-COMMITTED'", reservedID: firstID},
		sentQuery{sql: "select 1 from `user`", reservedID: firstID},
	)
	assert.EqualValues(t, 1, first.BeginCount.Load())
	ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
	assert.NotZero(t, ss.TransactionId)
	assert.Equal(t, session.SettingsVersion, ss.SettingsVersion)
	env.exec(t, session, "commit")
}

// TestCatchUpFailsBeforeBegin: a catch-up that fails before a begin leaves
// the connection behind, so the next query catches it up before it begins.
func TestCatchUpFailsBeforeBegin(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		t.Run(fmt.Sprintf("streaming=%v", streaming), func(t *testing.T) {
			env := newSettingsEnv(t)
			session := reservedSession(KsTestSharded + ":-20")
			first := env.primaries["-20"]
			env.exec(t, session, "select 1 from user")
			firstID := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId
			env.exec(t, session, "use `"+KsTestSharded+":20-40`")
			env.primaries["20-40"].SetResults([]*sqltypes.Result{evalResult("READ-COMMITTED")})
			env.exec(t, session, "set transaction_isolation = 'READ-COMMITTED'")
			env.exec(t, session, "use `"+KsTestSharded+":-20`")
			sent(first)

			query := func() error {
				if streaming {
					return env.executor.StreamExecute(env.ctx, nil, "TestSettingsCatchup", session, "select 1 from user", nil, false, func(*sqltypes.Result) error { return nil })
				}
				return env.execErr(session, "select 1 from user")
			}
			env.exec(t, session, "begin")
			first.MustFailExecute[sqlparser.StmtSet] = 1
			require.ErrorContains(t, query(), "failed query: set transaction_isolation")
			assert.Zero(t, first.BeginCount.Load())
			ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
			assert.Equal(t, firstID, ss.ReservedId)
			assert.Less(t, ss.SettingsVersion, session.SettingsVersion)

			sent(first)
			require.NoError(t, query())
			assert.Equal(t, "set transaction_isolation = 'READ-COMMITTED'", sent(first)[0].sql)
			assert.EqualValues(t, 1, first.BeginCount.Load())
			assert.Equal(t, session.SettingsVersion, shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).SettingsVersion)
			env.exec(t, session, "commit")
		})
	}
}

// TestCatchUpInTransaction: a behind connection that holds a transaction
// catches up inside it, and the transaction commits once per shard.
func TestCatchUpInTransaction(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded)
	first, other := env.primaries["-20"], env.primaries["40-60"]
	env.exec(t, session, "begin")
	env.exec(t, session, "insert into user_extra(user_id) values (1)")
	env.exec(t, session, "insert into user_extra(user_id) values (3)")
	otherID := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).ReservedId
	require.NotZero(t, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).TransactionId)

	env.exec(t, session, "use `"+KsTestSharded+":-20`")
	first.SetResults([]*sqltypes.Result{evalResult("READ-COMMITTED")})
	env.exec(t, session, "set transaction_isolation = 'READ-COMMITTED'")
	sent(other)

	env.exec(t, session, "use "+KsTestSharded)
	env.exec(t, session, "update user_extra set extra = 1 where user_id = 3")
	assertSent(t, other,
		sentQuery{sql: "set transaction_isolation = 'READ-COMMITTED'", reservedID: otherID},
		sentQuery{sql: "update user_extra set extra = 1 where user_id = 3", reservedID: otherID},
	)
	env.exec(t, session, "commit")
	assert.EqualValues(t, 1, first.CommitCount.Load())
	assert.EqualValues(t, 1, other.CommitCount.Load())
}

// TestSetWithTransactionOnAnotherConnection is a SET under @primary while the
// replica connection holds a transaction: nothing reaches that transaction,
// and the replica catches up on its first use after the commit.
func TestSetWithTransactionOnAnotherConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded + ":-20@replica")
	env.exec(t, session, "begin")
	env.exec(t, session, "select 1 from user")
	replicaID := shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA).ReservedId

	env.exec(t, session, "use `"+KsTestSharded+":-20@primary`")
	env.primaries["-20"].SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assertSent(t, env.replica, sentQuery{sql: "select 1 from `user`", reservedID: replicaID})
	env.exec(t, session, "commit")
	// the reservation outlives the transaction
	replicaID = shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA).ReservedId
	require.NotZero(t, replicaID)

	env.exec(t, session, "use `"+KsTestSharded+":-20@replica`")
	env.exec(t, session, "select 1 from user")
	assertSent(t, env.replica,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: replicaID},
		sentQuery{sql: "select 1 from `user`", reservedID: replicaID},
	)
}

// TestCatchUpPinnedAlias: a SET under a pinned tablet alias runs on that
// tablet, and the connection on another tablet catches up on its own alias.
func TestCatchUpPinnedAlias(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded + ":-20@rdonly")
	env.exec(t, session, "select 1 from user")
	rdonlyID := shardSessionFor(t, session, "-20", topodatapb.TabletType_RDONLY).ReservedId

	env.exec(t, session, "use `"+KsTestSharded+":-20@replica|"+topoproto.TabletAliasString(env.replica.Tablet().Alias)+"`")
	env.exec(t, session, "select 1 from user")
	replicaID := shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA).ReservedId
	sent(env.replica)
	sent(env.rdonly)

	env.replica.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assertSent(t, env.replica,
		sentQuery{sql: "select '+01:00' from dual", reservedID: replicaID},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: replicaID},
	)
	assertSent(t, env.rdonly)

	env.exec(t, session, "use `"+KsTestSharded+":-20@rdonly`")
	env.exec(t, session, "select 1 from user")
	assertSent(t, env.rdonly,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: rdonlyID},
		sentQuery{sql: "select 1 from `user`", reservedID: rdonlyID},
	)
}

// TestCatchUpLockSession: the lock heartbeat leaves the lock connection
// behind, the next lock query catches it up, so MySQL derives a lock name from
// time_zone as vtgate does, and a lost connection during the catch-up releases
// the locks.
func TestCatchUpLockSession(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded)
	first := env.primaries["-20"]

	env.exec(t, session, "select get_lock('a', 1) from dual")
	require.NotNil(t, session.LockSession)
	lockID := session.LockSession.ReservedId
	require.NotZero(t, lockID)

	setTimeZoneOn20to40(t, env, session, "+01:00")
	sent(first)

	env.executor.scatterConn.runLockQuery(env.ctx, session)
	assertSent(t, first, sentQuery{sql: "select 1", reservedID: lockID})
	assert.NotEqual(t, session.SettingsVersion, session.LockSession.SettingsVersion)

	// a user variable keeps the planner from folding the name
	env.exec(t, session, "set @epoch = 0")
	// the first result answers the catch-up
	first.SetResults([]*sqltypes.Result{{}, sqltypes.MakeTestResult(sqltypes.MakeTestFields("l", "int64"), "1")})
	env.exec(t, session, "select get_lock(from_unixtime(@epoch), 1) from dual")
	assertSent(t, first,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: lockID},
		sentQuery{sql: "select get_lock(from_unixtime(:__vtudvepoch), 1) from dual", reservedID: lockID},
	)
	assert.Contains(t, session.AdvisoryLock, "1970-01-01 01:00:00")
	assert.Equal(t, session.SettingsVersion, session.LockSession.SettingsVersion)

	env.exec(t, session, "use `"+KsTestSharded+":20-40`")
	// the 20-40 connection catches up on +01:00 before the evaluation
	env.primaries["20-40"].SetResults([]*sqltypes.Result{{}, evalResult("+02:00")})
	env.exec(t, session, "set time_zone = '+02:00'")
	env.exec(t, session, "use "+KsTestSharded)
	sent(first)

	first.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection")
	require.ErrorContains(t, env.execErr(session, "select is_used_lock('a') from dual"), "held locks released")
	assert.Nil(t, session.LockSession)
	assertSent(t, first, sentQuery{sql: "set time_zone = '+02:00'", reservedID: lockID})
}

// TestLockHeartbeatBesideCatchUp runs the lock heartbeat beside SETs and lock
// queries that catch up the lock connection, for the race detector: the
// heartbeat reads no settings version.
func TestLockHeartbeatBesideCatchUp(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded)
	env.exec(t, session, "select get_lock('a', 1) from dual")
	rs := &srvtopo.ResolvedShard{Target: session.LockSession.Target, Gateway: env.executor.scatterConn.gateway}
	query := &querypb.BoundQuery{Sql: "select is_used_lock('a') from dual"}

	var wg sync.WaitGroup
	wg.Go(func() {
		for range 200 {
			env.executor.scatterConn.runLockQuery(env.ctx, session)
		}
	})
	wg.Go(func() {
		for i := range 200 {
			session.SetSystemVariable("time_zone", fmt.Sprintf("'+%02d:00'", i%12))
			_, err := env.executor.scatterConn.ExecuteLock(env.ctx, rs, query, session, sqlparser.IsUsedLock, false /* heartbeat */)
			assert.NoError(t, err)
		}
	})
	wg.Wait()
	assert.Equal(t, session.SettingsVersion, session.LockSession.SettingsVersion)
}

// requireSentBefore checks that got holds want, and right before it the
// catch-up SET on the same reserved connection.
func requireSentBefore(t *testing.T, got []sentQuery, settings string, want sentQuery) {
	t.Helper()
	for i, q := range got {
		if q == want {
			require.Positive(t, i, "no catch-up before %v in %v", want, got)
			require.Equal(t, sentQuery{sql: settings, reservedID: want.reservedID}, got[i-1], "in %v", got)
			return
		}
	}
	require.Failf(t, "not sent", "%v in %v", want, got)
}

// TestCatchUpPreSession: a reserved connection in PreSessions, which a
// consistent lookup vindex insert uses, catches up before its next query.
func TestCatchUpPreSession(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded)
	first := env.primaries["-20"]

	env.exec(t, session, "insert into t1(id, unq_col) values (1, 1)")
	require.Len(t, session.PreSessions, 1)
	preID := session.PreSessions[0].ReservedId
	require.NotZero(t, preID)

	setTimeZoneOn20to40(t, env, session, "+01:00")
	sent(first)

	// the sandbox hands out a new reserved ID at commit, so the catch-up is
	// checked against the ID the session held before the insert
	env.exec(t, session, "insert into t1(id, unq_col) values (1, 1)")
	require.Len(t, session.PreSessions, 1)
	assert.Equal(t, session.SettingsVersion, session.PreSessions[0].SettingsVersion)
	requireSentBefore(t, sent(first), "set time_zone = '+01:00'",
		sentQuery{sql: "insert into t1_lkp_idx(unq_col, keyspace_id) values (:_unq_col_0, :keyspace_id_0)", reservedID: preID})
}

// TestCatchUpPostSession: a reserved connection in PostSessions, which a
// consistent lookup vindex delete uses, catches up before its next query.
func TestCatchUpPostSession(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded)
	first := env.primaries["-20"]
	row := sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|unq_col", "int64|int64"), "1|1")

	first.SetResults([]*sqltypes.Result{row})
	env.exec(t, session, "delete from t1 where id = 1")
	require.Len(t, session.PostSessions, 1)
	postID := session.PostSessions[0].ReservedId
	require.NotZero(t, postID)

	setTimeZoneOn20to40(t, env, session, "+01:00")
	sent(first)

	// the shard session that runs the select catches up on the first result
	first.SetResults([]*sqltypes.Result{{}, row})
	// the sandbox hands out a new reserved ID at commit, so the catch-up is
	// checked against the ID the session held before the delete
	env.exec(t, session, "delete from t1 where id = 1")
	require.Len(t, session.PostSessions, 1)
	assert.Equal(t, session.SettingsVersion, session.PostSessions[0].SettingsVersion)
	requireSentBefore(t, sent(first), "set time_zone = '+01:00'",
		sentQuery{sql: "delete from t1_lkp_idx where unq_col = :unq_col and keyspace_id = :keyspace_id", reservedID: postID})
}

// BenchmarkActionInfoReservedShardSession measures the query-path lookup of
// a reserved shard session.
func BenchmarkActionInfoReservedShardSession(b *testing.B) {
	target := &querypb.Target{Keyspace: KsTestSharded, Shard: "-20", TabletType: topodatapb.TabletType_PRIMARY}
	session := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn:  true,
		SystemVariables: map[string]string{"time_zone": "'+01:00'"},
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: &topodatapb.TabletAlias{Cell: "aa", Uid: 1},
			ReservedId:  7,
		}},
	})
	for b.Loop() {
		if _, _, err := actionInfo(b.Context(), target, session, false, vtgatepb.TransactionMode_MULTI); err != nil {
			b.Fatal(err)
		}
	}
}

// TestCatchUpStreamingLostConnection: a streaming query whose catch-up loses
// the connection reserves again, and the session keeps the replacement and
// its version, so the next query reuses it.
func TestCatchUpStreamingLostConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, oldID := behindReplica(t, env)
	reserves := env.replica.ReserveCount.Load()

	env.replica.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection")
	env.streamExec(t, session, "select 1 from user")
	assert.Equal(t, reserves+1, env.replica.ReserveCount.Load())
	ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_REPLICA)
	assert.NotEqual(t, oldID, ss.ReservedId)
	assert.NotZero(t, ss.ReservedId)
	assert.Equal(t, session.SettingsVersion, ss.SettingsVersion)
	assert.Len(t, session.ShardSessions, 2)
	sent(env.replica)

	env.streamExec(t, session, "select 1 from user")
	assert.Equal(t, reserves+1, env.replica.ReserveCount.Load(), "the replacement is reused")
	assert.Equal(t, []string{"select 1 from `user`"}, sqls(sent(env.replica)))
}

// TestCatchUpStreamingLostConnectionBegin: a streaming query that begins a
// transaction on a behind connection and loses it during the catch-up
// reserves and begins again, and the session keeps the replacement, so the
// commit reaches its transaction.
func TestCatchUpStreamingLostConnectionBegin(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded + ":-20")
	first := env.primaries["-20"]
	env.exec(t, session, "select 1 from user")
	oldID := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId
	setTimeZoneOn20to40(t, env, session, "+01:00")
	env.exec(t, session, "use `"+KsTestSharded+":-20`")
	reserves := first.ReserveCount.Load()

	env.exec(t, session, "begin")
	first.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection")
	env.streamExec(t, session, "select 1 from user")
	assert.Equal(t, reserves+1, first.ReserveCount.Load())
	ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
	assert.NotEqual(t, oldID, ss.ReservedId)
	assert.NotZero(t, ss.TransactionId)
	assert.Equal(t, session.SettingsVersion, ss.SettingsVersion)

	env.streamExec(t, session, "select 1 from user")
	assert.Equal(t, reserves+1, first.ReserveCount.Load(), "the replacement is reused")
	env.exec(t, session, "commit")
	assert.EqualValues(t, 1, first.CommitCount.Load())
}

// refusal is MySQL refusing a setting with code.
func refusal(code sqlerror.ErrorCode, msg string) error {
	return sqlerror.NewSQLError(code, sqlerror.SSUnknownSQLState, msg)
}

// deadline is a call that ended with no known outcome.
func deadline() error {
	return vterrors.New(vtrpcpb.Code_DEADLINE_EXCEEDED, "context deadline exceeded")
}

// failSQL makes sbc return errs for sql, one per call.
func failSQL(sbc *sandboxconn.SandboxConn, sql string, errs ...error) {
	if sbc.SQLErrors == nil {
		sbc.SQLErrors = map[string][]error{}
	}
	sbc.SQLErrors[sql] = append(sbc.SQLErrors[sql], errs...)
}

const (
	bothShards  = "select 1 from user where id in (1, 3)"
	bothSelect  = "select 1 from `user` where id in ::__vals"
	firstShard  = "select 1 from user where id = 1"
	otherShard  = "select 1 from user where id = 3"
	otherSelect = "select 1 from `user` where id = 3"
)

// twoShardSession returns a reserved session that holds connections on -20
// and 40-60, in a transaction when begin is set, and their shard sessions.
func twoShardSession(t *testing.T, env *settingsEnv, begin bool) (*econtext.SafeSession, *vtgatepb.Session_ShardSession, *vtgatepb.Session_ShardSession) {
	t.Helper()
	session := reservedSession(KsTestSharded)
	if begin {
		env.exec(t, session, "begin")
	}
	env.exec(t, session, bothShards)
	first := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
	other := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY)
	require.NotZero(t, first.ReservedId)
	require.NotZero(t, other.ReservedId)
	sent(env.primaries["-20"])
	sent(env.primaries["40-60"])
	return session, first, other
}

// TestCatchUpSendsChangedVariables is mattlord's point 1: a catch-up inside
// a transaction sends only the variables changed since the connection's
// settings version, so a stored explicit_defaults_for_timestamp, which MySQL refuses
// inside a transaction, isn't sent again.
func TestCatchUpSendsChangedVariables(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("explicit_defaults_for_timestamp", "0")
	env.exec(t, session, bothShards)
	assertSent(t, otherSbc,
		sentQuery{sql: "set explicit_defaults_for_timestamp = 0", reservedID: other.ReservedId},
		sentQuery{sql: bothSelect, reservedID: other.ReservedId},
	)
	sent(env.primaries["-20"])

	env.exec(t, session, "begin")
	env.exec(t, session, bothShards)
	sent(env.primaries["-20"])
	sent(otherSbc)
	session.SetSystemVariable("time_zone", "'+01:00'")
	env.exec(t, session, "update user_extra set extra = 1 where user_id = 3")
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
		sentQuery{sql: "update user_extra set extra = 1 where user_id = 3", reservedID: other.ReservedId},
	)
	assert.False(t, session.IsPendingSystemVariable("time_zone"))
	env.exec(t, session, "commit")
}

// TestCatchUpRejectedRollsBack: MySQL refusing a pending value fails the
// query with its error, and the value rolls back to the one it replaced at
// its old version, so nothing is sent again.
func TestCatchUpRejectedRollsBack(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'+01:00'")
	env.exec(t, session, otherShard)
	sent(otherSbc)
	settingsVersion := other.SettingsVersion
	require.EqualValues(t, 1, settingsVersion)

	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: 'No/Such_Zone'"))
	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	assertSent(t, otherSbc, sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: other.ReservedId})
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	assert.Equal(t, settingsVersion, session.SystemVariableVersions["time_zone"])
	assert.False(t, session.IsPendingSystemVariable("time_zone"))
	assert.Equal(t, settingsVersion, other.SettingsVersion)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc, sentQuery{sql: otherSelect, reservedID: other.ReservedId})
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
}

// TestCatchUpFallsBackToEachVariable: when MySQL refuses the combined set,
// each variable is sent alone. The accepted one commits, the refused one
// rolls back, and the connection keeps its settings version, so it gets the
// accepted one again before its next query.
func TestCatchUpFallsBackToEachVariable(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("sql_safe_updates", "1")
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	zoneErr := refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: 'No/Such_Zone'")
	failSQL(otherSbc, "set sql_safe_updates = 1, time_zone = 'No/Such_Zone'", zoneErr)
	failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", zoneErr)

	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	assertSent(t, otherSbc,
		sentQuery{sql: "set sql_safe_updates = 1, time_zone = 'No/Such_Zone'", reservedID: other.ReservedId},
		sentQuery{sql: "set sql_safe_updates = 1", reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: other.ReservedId},
	)
	assert.False(t, session.IsPendingSystemVariable("sql_safe_updates"))
	assert.NotContains(t, session.SystemVariables, "time_zone")
	assert.Zero(t, other.SettingsVersion)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set sql_safe_updates = 1", reservedID: other.ReservedId},
		sentQuery{sql: "select /*+ SET_VAR(sql_safe_updates = 1) */ 1 from `user` where id = 3", reservedID: other.ReservedId},
	)
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
}

// TestCatchUpAcceptanceWins: in a scatter where one shard accepts a pending
// value and another refuses it, the value commits. The refusing connection
// stays behind and fails its queries with MySQL's error.
func TestCatchUpAcceptanceWins(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	session.SetSystemVariable("time_zone", "'+01:00'")
	require.True(t, session.IsPendingSystemVariable("time_zone"))
	failSQL(env.primaries["40-60"], "set time_zone = '+01:00'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: '+01:00'"))

	require.ErrorContains(t, env.execErr(session, bothShards), "Unknown or incorrect time zone")
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	assert.False(t, session.IsPendingSystemVariable("time_zone"))
	assert.Equal(t, session.SettingsVersion, first.SettingsVersion)
	assert.Zero(t, other.SettingsVersion)
}

// TestCatchUpRollbackKeepsTransactionQuiet: a pending value refused inside a
// transaction rolls back to its old version, so no connection in the
// transaction is sent a setting again.
func TestCatchUpRollbackKeepsTransactionQuiet(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	session.SetSystemVariable("explicit_defaults_for_timestamp", "0")
	env.exec(t, session, bothShards)
	env.exec(t, session, "begin")
	env.exec(t, session, bothShards)
	sent(env.primaries["-20"])
	sent(env.primaries["40-60"])

	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	failSQL(env.primaries["40-60"], "set time_zone = 'No/Such_Zone'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: 'No/Such_Zone'"))
	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	require.NotZero(t, other.TransactionId)
	sent(env.primaries["40-60"])

	env.exec(t, session, bothShards)
	assert.Equal(t, []string{bothSelect}, sqls(sent(env.primaries["-20"])))
	assert.Equal(t, []string{bothSelect}, sqls(sent(env.primaries["40-60"])))
	env.exec(t, session, "commit")
}

// TestCatchUpTimeoutMarksConnection is Max's case: a catch-up that times out
// marks the connection and leaves the value pending, a refusal on another
// shard rolls it back, and the marked connection gets the old value back
// before its next query.
func TestCatchUpTimeoutMarksConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'+01:00'")
	env.exec(t, session, bothShards)
	sent(firstSbc)
	sent(otherSbc)
	require.EqualValues(t, 1, other.SettingsVersion)

	session.SetSystemVariable("time_zone", "'+02:00'")
	failSQL(otherSbc, "set time_zone = '+02:00'", deadline())
	failSQL(firstSbc, "set time_zone = '+02:00'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: '+02:00'"))
	require.Error(t, env.execErr(session, bothShards))
	assert.EqualValues(t, 1, other.SettingsVersion)
	assert.Equal(t, map[string]int64{"time_zone": 0}, other.UncertainSettings)
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	assert.EqualValues(t, 1, session.SystemVariableVersions["time_zone"])
	sent(otherSbc)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
	assert.Empty(t, other.UncertainSettings)

	// -20 refused the value, which rolled back to the version it holds
	sent(firstSbc)
	env.exec(t, session, firstShard)
	assert.Equal(t, []string{"select 1 from `user` where id = 1"}, sqls(sent(firstSbc)))
	assert.Equal(t, session.SettingsVersion, first.SettingsVersion)
}

// TestCatchUpLostConnectionLeavesNoMark: a catch-up that loses the
// connection drops it, so it leaves no mark, and the new reservation commits
// the value.
func TestCatchUpLostConnectionLeavesNoMark(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	oldID := other.ReservedId
	session.SetSystemVariable("time_zone", "'+02:00'")
	require.True(t, session.IsPendingSystemVariable("time_zone"))
	failSQL(env.primaries["40-60"], "set time_zone = '+02:00'", sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection"))
	failSQL(env.primaries["-20"], "set time_zone = '+02:00'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: '+02:00'"))
	require.Error(t, env.execErr(session, bothShards))

	ss := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY)
	assert.NotEqual(t, oldID, ss.ReservedId)
	assert.Empty(t, ss.UncertainSettings)
	assert.Equal(t, "'+02:00'", session.SystemVariables["time_zone"], "the new reservation committed it")
	assert.False(t, session.IsPendingSystemVariable("time_zone"))
}

// TestTimeoutDoesNotCommit: a catch-up that times out leaves the value
// pending, so a refusal in a later statement still rolls it back.
func TestTimeoutDoesNotCommit(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	session.SetSystemVariable("time_zone", "'+02:00'")
	failSQL(env.primaries["40-60"], "set time_zone = '+02:00'", deadline())
	require.ErrorContains(t, env.execErr(session, otherShard), "deadline")
	assert.True(t, session.IsPendingSystemVariable("time_zone"))
	assert.Equal(t, map[string]int64{"time_zone": 0}, other.UncertainSettings)

	failSQL(env.primaries["-20"], "set time_zone = '+02:00'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: '+02:00'"))
	require.ErrorContains(t, env.execErr(session, firstShard), "Unknown or incorrect time zone")
	assert.NotContains(t, session.SystemVariables, "time_zone")
}

// TestMarkedResendDeletedName: a marked name a rollback deleted is reset on
// the connection, which may hold the value it never confirmed.
func TestMarkedResendDeletedName(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'+02:00'")
	failSQL(otherSbc, "set time_zone = '+02:00'", deadline())
	failSQL(env.primaries["-20"], "set time_zone = '+02:00'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: '+02:00'"))
	require.Error(t, env.execErr(session, bothShards))
	require.NotContains(t, session.SystemVariables, "time_zone")
	sent(otherSbc)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = default", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Empty(t, other.UncertainSettings)
}

var notSettableInTx = refusal(sqlerror.ERVariableNotSettableInTransaction, "Variable 'explicit_defaults_for_timestamp' can't be set within a transaction")

// TestMarkedResendInSameTransaction is Max's required test: a catch-up of
// explicit_defaults_for_timestamp inside a transaction times out on one
// shard and is refused on the other, so the value rolls back. The marked
// connection's resend meets 1766 under the same transaction, which means
// the timed-out set was refused too: the mark drops and the query runs.
func TestMarkedResendInSameTransaction(t *testing.T) {
	for _, sameTx := range []bool{true, false} {
		t.Run(fmt.Sprintf("same transaction=%v", sameTx), func(t *testing.T) {
			env := newSettingsEnv(t)
			session, _, other := twoShardSession(t, env, true)
			otherSbc := env.primaries["40-60"]
			txID := other.TransactionId
			require.NotZero(t, txID)

			session.SetSystemVariable("explicit_defaults_for_timestamp", "1")
			failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", deadline())
			failSQL(env.primaries["-20"], "set explicit_defaults_for_timestamp = 1", notSettableInTx)
			require.Error(t, env.execErr(session, bothShards))
			assert.Equal(t, map[string]int64{"explicit_defaults_for_timestamp": txID}, other.UncertainSettings)
			require.NotContains(t, session.SystemVariables, "explicit_defaults_for_timestamp")
			sent(otherSbc)
			if !sameTx {
				other.UncertainSettings["explicit_defaults_for_timestamp"] = txID + 100
			}

			failSQL(otherSbc, "set explicit_defaults_for_timestamp = default", notSettableInTx)
			err := env.execErr(session, otherShard)
			if !sameTx {
				require.ErrorContains(t, err, "can't be set within a transaction")
				assertSent(t, otherSbc, sentQuery{sql: "set explicit_defaults_for_timestamp = default", reservedID: other.ReservedId})
				assert.Equal(t, map[string]int64{"explicit_defaults_for_timestamp": txID + 100}, other.UncertainSettings)
				assert.NotEqual(t, session.SettingsVersion, other.SettingsVersion)
				return
			}
			require.NoError(t, err)
			assertSent(t, otherSbc,
				sentQuery{sql: "set explicit_defaults_for_timestamp = default", reservedID: other.ReservedId},
				sentQuery{sql: otherSelect, reservedID: other.ReservedId},
			)
			assert.Empty(t, other.UncertainSettings)
			assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
			env.exec(t, session, "commit")
		})
	}
}

// TestMarkedResendOnlyName: the marked name is the only one the connection
// owes, and its old value meets 1766 under the same transaction, so the
// connection gets the session's settings version and the query runs.
func TestMarkedResendOnlyName(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("explicit_defaults_for_timestamp", "0")
	env.exec(t, session, bothShards)
	env.exec(t, session, "begin")
	env.exec(t, session, bothShards)
	sent(env.primaries["-20"])
	sent(otherSbc)

	session.SetSystemVariable("explicit_defaults_for_timestamp", "1")
	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", deadline())
	failSQL(env.primaries["-20"], "set explicit_defaults_for_timestamp = 1", notSettableInTx)
	require.Error(t, env.execErr(session, bothShards))
	require.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])
	require.Len(t, other.UncertainSettings, 1)
	sent(otherSbc)

	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 0", notSettableInTx)
	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set explicit_defaults_for_timestamp = 0", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Empty(t, other.UncertainSettings)
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
	env.exec(t, session, "commit")
}

// TestMarkedResendOwedChange: a marked name whose version is above the
// connection's settings version is a change the client made in the
// transaction. 1766 drops the mark, but the connection still owes the
// change, so the query fails, the connection keeps its settings version, and
// a pending value rolls back.
func TestMarkedResendOwedChange(t *testing.T) {
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprintf("committed=%v", committed), func(t *testing.T) {
			env := newSettingsEnv(t)
			session, _, other := twoShardSession(t, env, true)
			otherSbc := env.primaries["40-60"]

			session.SetSystemVariable("explicit_defaults_for_timestamp", "1")
			failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", deadline())
			query := otherShard
			if committed {
				// -20 accepts it
				query = bothShards
			}
			require.Error(t, env.execErr(session, query))
			require.Len(t, other.UncertainSettings, 1)
			require.Equal(t, !committed, session.IsPendingSystemVariable("explicit_defaults_for_timestamp"))
			settingsVersion := other.SettingsVersion
			sent(otherSbc)

			failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", notSettableInTx)
			require.ErrorContains(t, env.execErr(session, otherShard), "can't be set within a transaction")
			assertSent(t, otherSbc, sentQuery{sql: "set explicit_defaults_for_timestamp = 1", reservedID: other.ReservedId})
			assert.Empty(t, other.UncertainSettings)
			assert.Equal(t, settingsVersion, other.SettingsVersion)
			if committed {
				assert.Equal(t, "1", session.SystemVariables["explicit_defaults_for_timestamp"])
			} else {
				assert.NotContains(t, session.SystemVariables, "explicit_defaults_for_timestamp")
			}
		})
	}
}

// TestMarkedResendFails: a resend that times out again keeps the mark and
// the connection's settings version and fails the query. The next one succeeds.
func TestMarkedResendFails(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'+01:00'")
	env.exec(t, session, bothShards)
	session.SetSystemVariable("time_zone", "'+02:00'")
	failSQL(otherSbc, "set time_zone = '+02:00'", deadline())
	failSQL(env.primaries["-20"], "set time_zone = '+02:00'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: '+02:00'"))
	require.Error(t, env.execErr(session, bothShards))
	settingsVersion := other.SettingsVersion
	sent(otherSbc)

	failSQL(otherSbc, "set time_zone = '+01:00'", deadline())
	require.ErrorContains(t, env.execErr(session, otherShard), "deadline")
	assertSent(t, otherSbc, sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId})
	assert.Equal(t, map[string]int64{"time_zone": 0}, other.UncertainSettings)
	assert.Equal(t, settingsVersion, other.SettingsVersion)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Empty(t, other.UncertainSettings)
}

// TestFusedCallsCommitPending checks which calls that send the settings as
// pre-queries show that a connection the session keeps has applied them.
func TestFusedCallsCommitPending(t *testing.T) {
	pending := func(session *econtext.SafeSession) bool {
		return session.IsPendingSystemVariable("time_zone")
	}

	t.Run("new reserved ID, query fails", func(t *testing.T) {
		env := newSettingsEnv(t)
		session := reservedSession(KsTestSharded)
		session.SetSystemVariable("time_zone", "'+01:00'")
		require.True(t, pending(session))
		env.primaries["-20"].MustFailExecute[sqlparser.StmtSelect] = 1
		require.Error(t, env.execErr(session, firstShard))
		assert.False(t, pending(session))
	})
	t.Run("reserveBegin", func(t *testing.T) {
		env := newSettingsEnv(t)
		session := reservedSession(KsTestSharded)
		env.exec(t, session, "begin")
		session.SetSystemVariable("time_zone", "'+01:00'")
		require.True(t, pending(session))
		env.exec(t, session, firstShard)
		assert.False(t, pending(session))
	})
	t.Run("reserveBegin on the settings pool", func(t *testing.T) {
		env := newSettingsEnv(t)
		env.primaries["-20"].SettingsPool = true
		session := reservedSession(KsTestSharded)
		env.exec(t, session, "begin")
		session.SetSystemVariable("time_zone", "'+01:00'")
		require.True(t, pending(session))
		env.exec(t, session, firstShard)
		ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
		require.NotZero(t, ss.TransactionId)
		require.Zero(t, ss.ReservedId)
		assert.False(t, pending(session), "a new transaction from a call that sent the settings")
	})
	t.Run("plain begin", func(t *testing.T) {
		env := newSettingsEnv(t)
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "begin")
		session.SetSystemVariable("time_zone", "'+01:00'")
		require.True(t, pending(session))
		env.exec(t, session, firstShard)
		assert.True(t, pending(session))
	})
	t.Run("pooled with no ID", func(t *testing.T) {
		env := newSettingsEnv(t)
		env.primaries["-20"].SettingsPool = true
		session := reservedSession(KsTestSharded)
		session.SetSystemVariable("time_zone", "'+01:00'")
		require.True(t, pending(session))
		env.exec(t, session, firstShard)
		assert.Empty(t, session.ShardSessions)
		assert.True(t, pending(session))
	})
	for _, tc := range []struct {
		name   string
		err    error
		commit bool
	}{
		{name: "success", commit: true},
		{name: "query error", err: refusal(sqlerror.ERDupEntry, "duplicate"), commit: true},
		{name: "deadline", err: deadline(), commit: true},
		{name: "lost connection", err: sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection")},
	} {
		t.Run("open transaction with no reserved connection, "+tc.name, func(t *testing.T) {
			env := newSettingsEnv(t)
			sbc := env.primaries["-20"]
			sbc.SettingsPool = true
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
			env.exec(t, session, "begin")
			env.exec(t, session, firstShard)
			ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
			require.NotZero(t, ss.TransactionId)
			require.Zero(t, ss.ReservedId)

			session.SetSystemVariable("time_zone", "'+01:00'")
			require.True(t, pending(session))
			session.SetReservedConn(true)
			if tc.err != nil {
				failSQL(sbc, "select 1 from `user` where id = 1", tc.err)
			}
			err := env.execErr(session, firstShard)
			if tc.err == nil {
				require.NoError(t, err)
			}
			assert.Zero(t, ss.ReservedId)
			assert.Equal(t, !tc.commit, pending(session))
		})
	}
	for _, streaming := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry after a lost connection, streaming=%v", streaming), func(t *testing.T) {
			env := newSettingsEnv(t)
			session, _, other := twoShardSession(t, env, false)
			oldID := other.ReservedId
			session.SetSystemVariable("time_zone", "'+01:00'")
			require.True(t, pending(session))
			failSQL(env.primaries["40-60"], "set time_zone = '+01:00'", sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection"))
			if streaming {
				env.streamExec(t, session, otherShard)
			} else {
				env.exec(t, session, otherShard)
			}
			assert.NotEqual(t, oldID, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).ReservedId)
			assert.False(t, pending(session))
		})
	}
}

// TestCatchUpLockSessionMark: a lock query whose catch-up times out marks
// the lock connection, the heartbeat leaves the mark, and the next lock
// query sends the session's value.
func TestCatchUpLockSessionMark(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded)
	first := env.primaries["-20"]
	env.exec(t, session, "select get_lock('a', 1) from dual")
	lockID := session.LockSession.ReservedId
	sent(first)

	session.SetSystemVariable("time_zone", "'+01:00'")
	failSQL(first, "set time_zone = '+01:00'", deadline())
	require.ErrorContains(t, env.execErr(session, "select is_used_lock('a') from dual"), "deadline")
	require.NotNil(t, session.LockSession)
	assert.Equal(t, map[string]int64{"time_zone": 0}, session.LockSession.UncertainSettings)
	assert.True(t, session.IsPendingSystemVariable("time_zone"))
	sent(first)

	env.executor.scatterConn.runLockQuery(env.ctx, session)
	assertSent(t, first, sentQuery{sql: "select 1", reservedID: lockID})
	assert.Len(t, session.LockSession.UncertainSettings, 1)

	env.exec(t, session, "select release_lock('a') from dual")
	assertSent(t, first,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: lockID},
		sentQuery{sql: "select release_lock('a') from dual", reservedID: lockID},
	)
	assert.False(t, session.IsPendingSystemVariable("time_zone"))
}

// TestCatchUpNonConstantReset: a marked sql_mode a rollback deleted is reset
// in a set of its own, since the tablet refuses a non-constant sql_mode in a
// set with other assignments, and the connection catches up.
func TestCatchUpNonConstantReset(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	other.UncertainSettings = map[string]int64{"sql_mode": 0}
	session.SetSystemVariable("time_zone", "'+01:00'")

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set sql_mode = " + sqlmode.NeutralizedGlobalExpr, reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Empty(t, other.UncertainSettings)
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
}

// TestCatchUpMarkedFlags: a marked list of flags is sent with the default
// command first even when its version is above the connection's settings
// version, so a flag the lost set
// changed doesn't survive.
func TestCatchUpMarkedFlags(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("optimizer_switch", "'index_merge=off'")
	failSQL(otherSbc, "set optimizer_switch = 'index_merge=off'", deadline())
	require.Error(t, env.execErr(session, otherShard))
	require.Len(t, other.UncertainSettings, 1)
	require.Less(t, other.SettingsVersion, session.SystemVariableVersions["optimizer_switch"])
	sent(otherSbc)

	env.exec(t, session, otherShard)
	got := sent(otherSbc)
	require.NotEmpty(t, got)
	assert.Equal(t, sentQuery{sql: "set optimizer_switch = 'default,index_merge=off'", reservedID: other.ReservedId}, got[0])
	assert.Empty(t, other.UncertainSettings)
}

// TestNestedExecuteDoesNotResolve: an Execute nested in a statement on the
// same session, as a lookup vindex runs, leaves a refused value for the
// outermost statement to roll back.
func TestNestedExecuteDoesNotResolve(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, _ := twoShardSession(t, env, false)
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	failSQL(env.primaries["40-60"], "set time_zone = 'No/Such_Zone'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: 'No/Such_Zone'"))

	session.BeginStatement()
	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	assert.Equal(t, "'No/Such_Zone'", session.SystemVariables["time_zone"])
	session.EndStatement()
	assert.NotContains(t, session.SystemVariables, "time_zone")
}
