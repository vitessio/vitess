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
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/concurrency"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log/logtest"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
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

// preQueryRecordingConn wraps SandboxConn to capture the preQueries slice
// passed to ReserveStreamExecute and ReserveBeginStreamExecute.
type preQueryRecordingConn struct {
	*sandboxconn.SandboxConn

	// preQueries holds the last preQueries slice received by a reserve call.
	preQueries []string
}

func (c *preQueryRecordingConn) ReserveStreamExecute(
	ctx context.Context,
	session queryservice.Session,
	target *querypb.Target,
	preQueries []string,
	sql string,
	bindVariables map[string]*querypb.BindVariable,
	transactionID int64,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) (queryservice.ReservedState, error) {
	c.preQueries = preQueries
	return c.SandboxConn.ReserveStreamExecute(ctx, session, target, preQueries, sql, bindVariables, transactionID, options, callback)
}

func (c *preQueryRecordingConn) ReserveBeginStreamExecute(
	ctx context.Context,
	session queryservice.Session,
	target *querypb.Target,
	preQueries []string,
	postBeginQueries []string,
	sql string,
	bindVariables map[string]*querypb.BindVariable,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) (queryservice.ReservedTransactionState, error) {
	c.preQueries = preQueries
	return c.SandboxConn.ReserveBeginStreamExecute(ctx, session, target, preQueries, postBeginQueries, sql, bindVariables, options, callback)
}

// TestStreamExecuteMultiSavepointsAndPreQueries verifies that StreamExecuteMulti
// forwards hoisted savepoints and pre-queries across mixed shard states and begin retries.
func TestStreamExecuteMultiSavepointsAndPreQueries(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	ks := "TestStreamExecuteMultiSavepointsAndPreQueries"

	t.Run("mixed shard action states", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")

		shards := []string{"-40", "40-80", "80-c0", "c0-"}
		rss := make([]*srvtopo.ResolvedShard, len(shards))
		sbcs := make([]*sandboxconn.SandboxConn, len(shards))
		conns := make([]*preQueryRecordingConn, len(shards))
		bindVars := make([]map[string]*querypb.BindVariable, len(shards))
		for i, shard := range shards {
			sbc := hc.AddTestTablet("aa", shard, int32(i)+1, ks, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
			sbcs[i] = sbc
			conns[i] = &preQueryRecordingConn{SandboxConn: sbc}
			rss[i] = &srvtopo.ResolvedShard{
				Target: &querypb.Target{
					Keyspace:   ks,
					Shard:      shard,
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Gateway: conns[i],
			}
		}

		session := econtext.NewSafeSession(&vtgatepb.Session{
			InTransaction:   true,
			InReservedConn:  true,
			Savepoints:      []string{"savepoint sp1"},
			SystemVariables: map[string]string{"sql_mode": "''"},
			ShardSessions: []*vtgatepb.Session_ShardSession{
				{Target: rss[0].Target, TransactionId: 10, ReservedId: 20},
				{Target: rss[1].Target, ReservedId: 21},
				{Target: rss[2].Target, TransactionId: 12},
			},
		})

		errs := sc.StreamExecuteMulti(ctx, nil, "select 1", rss, bindVars, session, false, func(*sqltypes.Result) error {
			return nil
		}, nullResultsObserver{}, false)
		require.Empty(t, errs)

		assert.Equal(t, []string{"select 1"}, sbcs[0].StringQueries())
		assert.Equal(t, []string{"savepoint sp1", "select 1"}, sbcs[1].StringQueries())
		assert.Equal(t, []string{"set sql_mode = ''", "select 1"}, sbcs[2].StringQueries())
		assert.Equal(t, []string{"set sql_mode = ''", "savepoint sp1", "select 1"}, sbcs[3].StringQueries())
		require.Len(t, conns[2].preQueries, 1)
		require.Len(t, conns[3].preQueries, 1)
		assert.Same(t, &conns[2].preQueries[0], &conns[3].preQueries[0])
	})

	t.Run("begin retry forwards savepoints and prequeries", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")

		sbc0 := hc.AddTestTablet("aa", "-80", 1, ks, "-80", topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc1 := hc.AddTestTablet("aa", "80-", 2, ks, "80-", topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc0.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "MySQL server has gone away")

		rss := []*srvtopo.ResolvedShard{
			{Target: &querypb.Target{Keyspace: ks, Shard: "-80", TabletType: topodatapb.TabletType_PRIMARY}, Gateway: sbc0},
			{Target: &querypb.Target{Keyspace: ks, Shard: "80-", TabletType: topodatapb.TabletType_PRIMARY}, Gateway: sbc1},
		}
		bindVars := []map[string]*querypb.BindVariable{nil, nil}

		session := econtext.NewSafeSession(&vtgatepb.Session{
			InTransaction:   true,
			InReservedConn:  true,
			Savepoints:      []string{"savepoint sp1"},
			SystemVariables: map[string]string{"sql_mode": "''"},
			ShardSessions: []*vtgatepb.Session_ShardSession{
				{Target: rss[0].Target, ReservedId: 21, TabletAlias: sbc0.Tablet().Alias},
				{Target: rss[1].Target, TransactionId: 10, ReservedId: 22, TabletAlias: sbc1.Tablet().Alias},
			},
		})

		errs := sc.StreamExecuteMulti(ctx, nil, "select 1", rss, bindVars, session, false, func(*sqltypes.Result) error {
			return nil
		}, nullResultsObserver{}, false)
		require.Empty(t, errs)

		assert.Equal(t, []string{"set sql_mode = ''", "savepoint sp1", "select 1"}, sbc0.StringQueries())
		assert.Equal(t, []string{"select 1"}, sbc1.StringQueries())
	})
}

// TestExecuteMultiShardActionBehaviors verifies begin-retry query forwarding,
// per-shard tablet alias mismatch errors, and IgnoreReserveTxn handling in ExecuteMultiShard.
func TestExecuteMultiShardActionBehaviors(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	ks := "TestExecuteMultiShardActionBehaviors"

	t.Run("begin retry forwards savepoints and prequeries", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")

		sbc0 := hc.AddTestTablet("aa", "-80", 1, ks, "-80", topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc1 := hc.AddTestTablet("aa", "80-", 2, ks, "80-", topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc0.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "MySQL server has gone away")

		rss := []*srvtopo.ResolvedShard{
			{Target: &querypb.Target{Keyspace: ks, Shard: "-80", TabletType: topodatapb.TabletType_PRIMARY}, Gateway: sbc0},
			{Target: &querypb.Target{Keyspace: ks, Shard: "80-", TabletType: topodatapb.TabletType_PRIMARY}, Gateway: sbc1},
		}
		queries := []*querypb.BoundQuery{{Sql: "select 1"}, {Sql: "select 1"}}

		session := econtext.NewSafeSession(&vtgatepb.Session{
			InTransaction:   true,
			InReservedConn:  true,
			Savepoints:      []string{"savepoint sp1"},
			SystemVariables: map[string]string{"sql_mode": "''"},
			ShardSessions: []*vtgatepb.Session_ShardSession{
				{Target: rss[0].Target, ReservedId: 21, TabletAlias: sbc0.Tablet().Alias},
				{Target: rss[1].Target, TransactionId: 10, ReservedId: 22, TabletAlias: sbc1.Tablet().Alias},
			},
		})

		_, errs := sc.ExecuteMultiShard(ctx, nil, rss, queries, session, false, false, nullResultsObserver{}, false)
		require.Empty(t, errs)

		assert.Equal(t, []string{"set sql_mode = ''", "savepoint sp1", "select 1"}, sbc0.StringQueries())
		assert.Equal(t, []string{"select 1"}, sbc1.StringQueries())
	})

	t.Run("per-shard tablet alias mismatch rejects before execution", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")

		sbc0 := hc.AddTestTablet("aa", "-80", 50, ks, "-80", topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc1 := hc.AddTestTablet("aa", "80-", 100, ks, "80-", topodatapb.TabletType_PRIMARY, true, 1, nil)

		rss := []*srvtopo.ResolvedShard{
			{Target: &querypb.Target{Keyspace: ks, Shard: "-80", TabletType: topodatapb.TabletType_PRIMARY}, Gateway: sbc0},
			{Target: &querypb.Target{Keyspace: ks, Shard: "80-", TabletType: topodatapb.TabletType_PRIMARY}, Gateway: sbc1},
		}
		queries := []*querypb.BoundQuery{{Sql: "select 1"}, {Sql: "select 1"}}

		session := econtext.NewSafeSession(&vtgatepb.Session{
			InTransaction: true,
			ShardSessions: []*vtgatepb.Session_ShardSession{{
				Target:        rss[0].Target,
				TransactionId: 12345,
				TabletAlias:   sbc0.Tablet().Alias,
			}},
		})
		session.SetTargetTabletAlias(sbc1.Tablet().Alias)

		_, errs := sc.ExecuteMultiShard(ctx, nil, rss, queries, session, false, false, nullResultsObserver{}, false)
		require.Len(t, errs, 1)
		require.ErrorContains(t, errs[0], "cannot change tablet target mid-transaction")
		assert.EqualValues(t, 0, sbc0.ExecCount.Load())
		assert.EqualValues(t, 1, sbc1.ExecCount.Load())
	})

	t.Run("ignore reserve txn skips begin and reserve", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")

		sbc0 := hc.AddTestTablet("aa", "-80", 1, ks, "-80", topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc1 := hc.AddTestTablet("aa", "80-", 2, ks, "80-", topodatapb.TabletType_PRIMARY, true, 1, nil)

		rss := []*srvtopo.ResolvedShard{
			{Target: &querypb.Target{Keyspace: ks, Shard: "-80", TabletType: topodatapb.TabletType_PRIMARY}, Gateway: sbc0},
			{Target: &querypb.Target{Keyspace: ks, Shard: "80-", TabletType: topodatapb.TabletType_PRIMARY}, Gateway: sbc1},
		}
		queries := []*querypb.BoundQuery{{Sql: "select 1"}, {Sql: "select 1"}}

		session := econtext.NewSafeSession(&vtgatepb.Session{
			InTransaction:  true,
			InReservedConn: true,
		})
		ignoreCtx := context.WithValue(ctx, engine.IgnoreReserveTxn, true)

		_, errs := sc.ExecuteMultiShard(ignoreCtx, nil, rss, queries, session, false, false, nullResultsObserver{}, false)
		require.Empty(t, errs)
		assert.Empty(t, session.ShardSessions)
		for _, sbc := range []*sandboxconn.SandboxConn{sbc0, sbc1} {
			assert.EqualValues(t, 1, sbc.ExecCount.Load())
			assert.EqualValues(t, 0, sbc.BeginCount.Load())
			assert.EqualValues(t, 0, sbc.ReserveCount.Load())
		}
	})
}

// TestExecuteMultiShardSingleModeCrossShardReadOnlyPromotion verifies that promoting
// read-only shard sessions across shards in SINGLE mode rolls back the transaction.
func TestExecuteMultiShardSingleModeCrossShardReadOnlyPromotion(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	ks := "TestExecuteMultiShardSingleModeCrossShardReadOnlyPromotion"
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	sc.txConn.txMode = &StaticConfig{TxMode: vtgatepb.TransactionMode_SINGLE}

	const numShards = 40
	rss := make([]*srvtopo.ResolvedShard, numShards)
	queries := make([]*querypb.BoundQuery, numShards)
	sbcs := make([]*sandboxconn.SandboxConn, numShards)
	for i := range numShards {
		shard := fmt.Sprintf("shard-%02d", i)
		sbc := hc.AddTestTablet("aa", shard, int32(i)+1, ks, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbcs[i] = sbc
		rss[i] = &srvtopo.ResolvedShard{
			Target: &querypb.Target{
				Keyspace:   ks,
				Shard:      shard,
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			Gateway: sbc,
		}
		queries[i] = &querypb.BoundQuery{Sql: "select 1"}
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InTransaction:   true,
		TransactionMode: vtgatepb.TransactionMode_SINGLE,
	})
	session.SetExecReadQuery(true)

	_, errs := sc.ExecuteMultiShard(ctx, nil, rss, queries, session, false, false, nullResultsObserver{}, false)
	require.Empty(t, errs)
	require.Len(t, session.ShardSessions, numShards)

	session.SetExecReadQuery(false)
	_, errs = sc.ExecuteMultiShard(ctx, nil, rss, queries, session, false, false, nullResultsObserver{}, false)
	require.Len(t, errs, numShards-1)
	for _, err := range errs {
		require.ErrorContains(t, err, "multi-db transaction attempted")
		assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(err))
	}
	assert.False(t, session.InTransaction())

	assert.EqualValues(t, 2, sbcs[0].ExecCount.Load())
	assert.EqualValues(t, 1, sbcs[0].RollbackCount.Load())
	for i := 1; i < numShards; i++ {
		assert.EqualValues(t, 1, sbcs[i].ExecCount.Load())
		assert.EqualValues(t, 1, sbcs[i].BeginCount.Load())
		assert.EqualValues(t, 1, sbcs[i].RollbackCount.Load())
	}
}
