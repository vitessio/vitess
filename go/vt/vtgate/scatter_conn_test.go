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
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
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
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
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
	assert.Equal(t, int64(0), sbc0.ReleaseCount.Load(), "connection-level failure: the tablet releases the reserved connection itself, so vtgate must not send a release")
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
	assert.Equal(t, int64(1), sbc0.ReleaseCount.Load(), "the tablet rejected the target because its type changed, so vtgate releases the reserved connection on it before dropping the shard session")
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

// releaseRecorder wraps a QueryService to record the arguments of Release
// calls (sandboxconn only counts them) and to inject a Release failure.
type releaseRecorder struct {
	queryservice.QueryService
	calls         int
	target        *querypb.Target
	transactionID int64
	reservedID    int64
	err           error
}

func (r *releaseRecorder) Release(_ context.Context, target *querypb.Target, transactionID, reservedID int64) error {
	r.calls++
	r.target = target
	r.transactionID = transactionID
	r.reservedID = reservedID
	return r.err
}

// reservedConnTest is one reserved connection pinned to one tablet, with the
// tablet's QueryService wrapped so Release calls can be inspected.
type reservedConnTest struct {
	sc           *ScatterConn
	res          *srvtopo.Resolver
	session      *econtext.SafeSession
	destinations []key.ShardDestination
	sbc          *sandboxconn.SandboxConn
	release      *releaseRecorder
	reservedID   int64
}

func newReservedConnTest(t *testing.T, ctx context.Context) *reservedConnTest {
	t.Helper()
	keyspace := "keyspace"
	createSandbox(keyspace)
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	sbc := hc.AddTestTablet("aa", "0", 1, keyspace, "0", topodatapb.TabletType_REPLICA, true, 1, nil)
	res := srvtopo.NewResolver(newSandboxForCells(ctx, []string{"aa"}), sc.gateway, "aa")

	rec := &releaseRecorder{QueryService: sbc}
	ths := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: keyspace, Shard: "0", TabletType: topodatapb.TabletType_REPLICA})
	require.Len(t, ths, 1)
	ths[0].Conn = rec

	session := econtext.NewSafeSession(&vtgatepb.Session{InTransaction: false, InReservedConn: true})
	destinations := []key.ShardDestination{key.DestinationShard("0")}
	executeOnShards(t, ctx, res, keyspace, sc, session, destinations)
	require.Len(t, session.ShardSessions, 1)

	return &reservedConnTest{
		sc:           sc,
		res:          res,
		session:      session,
		destinations: destinations,
		sbc:          sbc,
		release:      rec,
		reservedID:   session.Session.ShardSessions[0].ReservedId,
	}
}

// TestReservedConnNotReleasedOnConnectionLoss covers the connection-level
// branch of checkAndResetShardSession: the tablet releases the reserved
// connection itself in this case, so vtgate must not send a release.
func TestReservedConnNotReleasedOnConnectionLoss(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	tt := newReservedConnTest(t, ctx)

	tt.sbc.EphemeralShardErr = sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection")
	require.NoError(t, executeOnShardsReturnsErr(t, ctx, tt.res, "keyspace", tt.sc, tt.session, tt.destinations),
		"the query must be retried on a fresh reserved connection")

	assert.Zero(t, tt.release.calls, "the tablet releases the reserved connection itself, so no release is sent from vtgate")
	require.Len(t, tt.session.ShardSessions, 1)
	assert.NotEqual(t, tt.reservedID, tt.session.Session.ShardSessions[0].ReservedId)
}

// TestReservedConnNotReleasedOnUnavailableOrClusterEvent pins that a release is
// only sent on the wrong-tablet-type error: tablets that are unavailable or
// transitioning do not get a release for their dropped reserved connections.
func TestReservedConnNotReleasedOnUnavailableOrClusterEvent(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	tt := newReservedConnTest(t, ctx)

	for _, tc := range []struct {
		name string
		err  error
	}{
		{
			name: "unavailable",
			err:  vterrors.New(vtrpcpb.Code_UNAVAILABLE, "tablet server is unavailable"),
		},
		{
			name: "cluster event",
			err:  vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, "operation not allowed in state NOT_SERVING"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tt.sbc.EphemeralShardErr = tc.err
			require.NoError(t, executeOnShardsReturnsErr(t, ctx, tt.res, "keyspace", tt.sc, tt.session, tt.destinations),
				"the query must be retried on a fresh reserved connection")
			assert.Zero(t, tt.release.calls, "no release is sent on %s", tc.name)
			require.Len(t, tt.session.ShardSessions, 1)
			assert.NotEqual(t, tt.reservedID, tt.session.Session.ShardSessions[0].ReservedId)
		})
	}
}

// TestReservedConnReleasedOnWrongTabletType covers the wrong-tablet-type branch
// of checkAndResetShardSession: the tablet rejected the stored target because
// its type changed, so vtgate releases the reserved connection on it before
// dropping the shard session, exactly once, with the stored target.
func TestReservedConnReleasedOnWrongTabletType(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	tt := newReservedConnTest(t, ctx)

	tt.sbc.EphemeralShardErr = vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "invalid tablet type: REPLICA, want: PRIMARY")
	require.NoError(t, executeOnShardsReturnsErr(t, ctx, tt.res, "keyspace", tt.sc, tt.session, tt.destinations),
		"the query must still be retried on a fresh reserved connection")

	assert.Equal(t, 1, tt.release.calls, "the dropped reserved connection is released once on the tablet that changed type")
	require.NotNil(t, tt.release.target)
	assert.Equal(t, "keyspace", tt.release.target.Keyspace)
	assert.Equal(t, "0", tt.release.target.Shard)
	assert.Equal(t, topodatapb.TabletType_REPLICA, tt.release.target.TabletType, "the release carries the stored target the reserved connection was created with")
	assert.Equal(t, int64(0), tt.release.transactionID)
	assert.Equal(t, tt.reservedID, tt.release.reservedID, "the release names the reserved connection being dropped")
	require.Len(t, tt.session.ShardSessions, 1)
	assert.NotEqual(t, tt.reservedID, tt.session.Session.ShardSessions[0].ReservedId)
}

// TestReservedConnReleaseFailureStillRetries pins the best-effort cleanup
// contract: when the release itself fails (e.g. an older vttablet still rejects
// it with the wrong-tablet error), the error is only logged and the query is
// still retried on a new reserved connection.
func TestReservedConnReleaseFailureStillRetries(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	tt := newReservedConnTest(t, ctx)

	tt.release.err = vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "invalid tablet type: REPLICA, want: PRIMARY")
	tt.sbc.EphemeralShardErr = vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "invalid tablet type: REPLICA, want: PRIMARY")
	require.NoError(t, executeOnShardsReturnsErr(t, ctx, tt.res, "keyspace", tt.sc, tt.session, tt.destinations),
		"a failed release must not abort the retry")

	assert.Equal(t, 1, tt.release.calls, "the release is still attempted")
	require.Len(t, tt.session.ShardSessions, 1)
	assert.NotEqual(t, tt.reservedID, tt.session.Session.ShardSessions[0].ReservedId,
		"the shard session is replaced even when the release fails")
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

type midStreamLossConn struct {
	*sandboxconn.SandboxConn

	failNext               atomic.Bool
	failBeforeFirstRow     atomic.Bool
	failBeginAfterFirstRow atomic.Bool

	streamCount       atomic.Int32
	reserveCount      atomic.Int32
	beginCount        atomic.Int32
	reserveBeginCount atomic.Int32

	waitForFirstRow <-chan struct{}
	signalFirstRow  chan struct{}

	streamErr error
}

func (c *midStreamLossConn) StreamExecute(
	ctx context.Context,
	session queryservice.Session,
	target *querypb.Target,
	query string,
	bindVars map[string]*querypb.BindVariable,
	transactionID int64,
	reservedID int64,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) error {
	c.streamCount.Add(1)
	// Wait until another shard has delivered its first row, if configured.
	if c.waitForFirstRow != nil {
		select {
		case <-c.waitForFirstRow:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// Simulate connection loss before delivering any rows.
	if c.failBeforeFirstRow.CompareAndSwap(true, false) {
		return c.streamErr
	}

	// Simulate connection loss after delivering the first batch.
	if c.failNext.CompareAndSwap(true, false) {
		firstBatch := sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("id", "int64"),
			"1",
		)

		if err := callback(firstBatch); err != nil {
			return err
		}

		// Notify waiting shards after the first row is delivered.
		if c.signalFirstRow != nil {
			close(c.signalFirstRow)
		}

		return c.streamErr
	}

	return c.SandboxConn.StreamExecute(
		ctx,
		session,
		target,
		query,
		bindVars,
		transactionID,
		reservedID,
		options,
		callback,
	)
}

func (c *midStreamLossConn) BeginStreamExecute(
	ctx context.Context,
	session queryservice.Session,
	target *querypb.Target,
	preQueries []string,
	query string,
	bindVars map[string]*querypb.BindVariable,
	reservedID int64,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) (queryservice.TransactionState, error) {
	c.beginCount.Add(1)

	// Simulate connection loss before delivering the first row.
	if c.failBeforeFirstRow.CompareAndSwap(true, false) {
		return queryservice.TransactionState{}, c.streamErr
	}

	state, err := c.SandboxConn.BeginStreamExecute(
		ctx,
		session,
		target,
		preQueries,
		query,
		bindVars,
		reservedID,
		options,
		callback,
	)
	if err != nil {
		return state, err
	}

	// Simulate connection loss after the first batch was delivered.
	if c.failBeginAfterFirstRow.CompareAndSwap(true, false) {
		return state, c.streamErr
	}

	return state, nil
}

func (c *midStreamLossConn) ReserveStreamExecute(
	ctx context.Context,
	session queryservice.Session,
	target *querypb.Target,
	preQueries []string,
	query string,
	bindVars map[string]*querypb.BindVariable,
	transactionID int64,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) (queryservice.ReservedState, error) {
	c.reserveCount.Add(1)

	// Simulate connection failure before delivering any rows.
	if c.failBeforeFirstRow.CompareAndSwap(true, false) {
		return queryservice.ReservedState{}, c.streamErr
	}

	return c.SandboxConn.ReserveStreamExecute(
		ctx,
		session,
		target,
		preQueries,
		query,
		bindVars,
		transactionID,
		options,
		callback,
	)
}

func (c *midStreamLossConn) ReserveBeginStreamExecute(
	ctx context.Context,
	session queryservice.Session,
	target *querypb.Target,
	preQueries []string,
	postBeginQueries []string,
	query string,
	bindVars map[string]*querypb.BindVariable,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) (queryservice.ReservedTransactionState, error) {
	c.reserveBeginCount.Add(1)

	return c.SandboxConn.ReserveBeginStreamExecute(
		ctx,
		session,
		target,
		preQueries,
		postBeginQueries,
		query,
		bindVars,
		options,
		callback,
	)
}

func TestStreamExecuteMultiReservedConnLostMidStream(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestStreamExecuteMultiReservedConnLostMidStream"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection",
		),
	}

	hc.AddFakeTablet(
		"aa",
		"0",
		1,
		keyspace,
		"0",
		topodatapb.TabletType_REPLICA,
		true,
		1,
		nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)

	tablet := conn.Tablet()
	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	// Simulate failure after the first result batch.
	conn.failNext.Store(true)

	var receivedRows []string

	errs := sc.StreamExecuteMulti(
		ctx,
		nil,
		"select id from test_table",
		rss,
		[]map[string]*querypb.BindVariable{nil},
		session,
		false,
		func(reply *sqltypes.Result) error {
			if reply == nil {
				return nil
			}

			for _, row := range reply.Rows {
				receivedRows = append(receivedRows, row[0].ToString())
			}
			return nil
		},
		nullResultsObserver{},
		false,
	)

	require.Len(t, errs, 1)
	require.Error(t, errs[0])
	assert.Contains(t, errs[0].Error(), "lost connection")

	// The first row was delivered before the connection failed.
	assert.Equal(t, []string{"1"}, receivedRows)

	// VTGate must not retry after delivering the first row.
	assert.Equal(t, int32(0), conn.reserveCount.Load())
}

func TestStreamExecuteMultiReservedConnLostAfterRowsConsumed(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestStreamExecuteMultiReservedConnLostAfterRowsConsumed"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection",
		),
	}

	hc.AddFakeTablet(
		"aa",
		"0",
		1,
		keyspace,
		"0",
		topodatapb.TabletType_REPLICA,
		true,
		1,
		nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)

	tablet := conn.Tablet()
	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	// Simulate failure after the first result batch.
	conn.failNext.Store(true)

	var consumedRows []string

	errs := sc.StreamExecuteMulti(
		ctx,
		nil,
		"select id from test_table",
		rss,
		[]map[string]*querypb.BindVariable{nil},
		session,
		false,
		func(reply *sqltypes.Result) error {
			if reply == nil {
				return nil
			}

			for _, row := range reply.Rows {
				consumedRows = append(consumedRows, row[0].ToString())
			}

			// Simulate a downstream primitive consuming the rows.
			reply.Rows = nil

			return nil
		},
		nullResultsObserver{},
		false,
	)

	require.Len(t, errs, 1)
	require.Error(t, errs[0])
	assert.Contains(t, errs[0].Error(), "lost connection")

	// Rows were consumed by the downstream callback.
	assert.Equal(t, []string{"1"}, consumedRows)

	// VTGate must not retry after rows have been consumed.
	assert.Equal(t, int32(0), conn.reserveCount.Load())

	// The failed reserved shard session must be removed.
	assert.Empty(t, session.ShardSessions,
		"dead reserved connection must be removed even when retry is skipped")
}

func TestStreamExecuteMultiReservedConnLostOnOneShardRetriesOtherShard(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestStreamExecuteMultiReservedConnLostOnOneShardRetriesOtherShard"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn0 := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection on shard 0",
		),
	}
	conn1 := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection on shard 1",
		),
	}

	addTablet := func(shard string, conn *midStreamLossConn) {
		hc.AddFakeTablet(
			"aa",
			shard,
			1,
			keyspace,
			shard,
			topodatapb.TabletType_REPLICA,
			true,
			1,
			nil,
			func(tablet *topodatapb.Tablet) queryservice.QueryService {
				conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
				return conn
			},
		)
	}

	addTablet("0", conn0)
	addTablet("1", conn1)

	// The retry on shard 1 should return row 2.
	conn1.SandboxConn.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("id", "int64"),
			"2",
		),
	})

	tablet0 := conn0.Tablet()
	tablet1 := conn1.Tablet()

	target0 := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}
	target1 := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "1",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{
			{
				Target:      target0,
				TabletAlias: tablet0.Alias,
				ReservedId:  123,
			},
			{
				Target:      target1,
				TabletAlias: tablet1.Alias,
				ReservedId:  456,
			},
		},
	})

	rss := []*srvtopo.ResolvedShard{
		{
			Target:  target0,
			Gateway: sc.gateway,
		},
		{
			Target:  target1,
			Gateway: sc.gateway,
		},
	}

	// Ensure shard 1 fails only after shard 0 has delivered its first row.
	firstRowDelivered := make(chan struct{})
	conn0.signalFirstRow = firstRowDelivered
	conn1.waitForFirstRow = firstRowDelivered

	// Shard 0 fails after delivering a row.
	conn0.failNext.Store(true)

	// Shard 1 fails before delivering any rows and should retry.
	conn1.failBeforeFirstRow.Store(true)

	var (
		mu           sync.Mutex
		receivedRows []string
	)

	errs := sc.StreamExecuteMulti(
		ctx,
		nil,
		"select id from test_table",
		rss,
		[]map[string]*querypb.BindVariable{nil, nil},
		session,
		false,
		func(reply *sqltypes.Result) error {
			if reply == nil {
				return nil
			}

			mu.Lock()
			defer mu.Unlock()

			for _, row := range reply.Rows {
				receivedRows = append(receivedRows, row[0].ToString())
			}
			return nil
		},
		nullResultsObserver{},
		false,
	)

	// Shard 0 must fail because rows were already delivered.
	require.Len(t, errs, 1)
	assert.Contains(t, errs[0].Error(), "lost connection on shard 0")

	mu.Lock()
	assert.Len(t, receivedRows, 2)
	assert.ElementsMatch(t, []string{"1", "2"}, receivedRows)
	mu.Unlock()

	// Shard 0 must not retry after delivering rows.
	assert.Equal(t, int32(0), conn0.reserveCount.Load())

	// Shard 1 must retry because it failed before delivering rows.
	assert.Equal(t, int32(1), conn1.reserveCount.Load())
}

func TestStreamExecuteMultiBeginStreamExecuteUnavailableMidStream(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestStreamExecuteMultiBeginStreamExecuteUnavailableMidStream"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: vterrors.New(
			vtrpcpb.Code_UNAVAILABLE,
			"tablet unavailable during begin stream",
		),
	}

	hc.AddFakeTablet(
		"aa",
		"0",
		1,
		keyspace,
		"0",
		topodatapb.TabletType_REPLICA,
		true,
		1,
		nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)

	conn.SandboxConn.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("id", "int64"),
			"1",
		),
	})

	tablet := conn.Tablet()

	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InTransaction: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	conn.failBeginAfterFirstRow.Store(true)

	var receivedRows []string

	errs := sc.StreamExecuteMulti(
		ctx,
		nil,
		"select id from test_table",
		rss,
		[]map[string]*querypb.BindVariable{nil},
		session,
		false,
		func(reply *sqltypes.Result) error {
			if reply == nil {
				return nil
			}

			for _, row := range reply.Rows {
				receivedRows = append(receivedRows, row[0].ToString())
			}
			return nil
		},
		nullResultsObserver{},
		false,
	)

	require.Len(t, errs, 1)
	assert.Contains(t, errs[0].Error(), "tablet unavailable during begin stream")

	assert.Equal(t, []string{"1"}, receivedRows)

	assert.Equal(t, int32(1), conn.beginCount.Load())
	assert.Equal(t, int32(0), conn.reserveBeginCount.Load())
}

func TestStreamExecuteMultiReservedConnLostBeforeFirstRowRetries(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestStreamExecuteMultiReservedConnLostBeforeFirstRowRetries"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection",
		),
	}

	hc.AddFakeTablet(
		"aa",
		"0",
		1,
		keyspace,
		"0",
		topodatapb.TabletType_REPLICA,
		true,
		1,
		nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)

	// Results returned when the retry succeeds.
	conn.SandboxConn.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("id", "int64"),
			"2",
		),
	})

	tablet := conn.Tablet()

	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	// Simulate connection failure before delivering any rows.
	conn.failBeforeFirstRow.Store(true)

	var receivedRows []string

	errs := sc.StreamExecuteMulti(
		ctx,
		nil,
		"select id from test_table",
		rss,
		[]map[string]*querypb.BindVariable{nil},
		session,
		false,
		func(reply *sqltypes.Result) error {
			if reply == nil {
				return nil
			}

			for _, row := range reply.Rows {
				receivedRows = append(receivedRows, row[0].ToString())
			}
			return nil
		},
		nullResultsObserver{},
		false,
	)

	// The retry should succeed without returning an error.
	require.Empty(t, errs)

	// Only the successful retry's row should be delivered.
	assert.Equal(t, []string{"2"}, receivedRows)

	// Exactly one retry should use the reserved connection.
	assert.Equal(t, int32(1), conn.reserveCount.Load())
}

func TestStreamExecuteMultiReservedConnUnavailableMidStream(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestStreamExecuteMultiReservedConnUnavailableMidStream"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: vterrors.New(
			vtrpcpb.Code_UNAVAILABLE,
			"tablet unavailable",
		),
	}

	hc.AddFakeTablet(
		"aa",
		"0",
		1,
		keyspace,
		"0",
		topodatapb.TabletType_REPLICA,
		true,
		1,
		nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)

	tablet := conn.Tablet()

	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	conn.failNext.Store(true)

	var receivedRows []string

	errs := sc.StreamExecuteMulti(
		ctx,
		nil,
		"select id from test_table",
		rss,
		[]map[string]*querypb.BindVariable{nil},
		session,
		false,
		func(reply *sqltypes.Result) error {
			if reply == nil {
				return nil
			}

			for _, row := range reply.Rows {
				receivedRows = append(receivedRows, row[0].ToString())
			}
			return nil
		},
		nullResultsObserver{},
		false,
	)

	require.Len(t, errs, 1)
	require.Error(t, errs[0])

	assert.Contains(t, errs[0].Error(), "tablet unavailable")
	assert.Equal(t, []string{"1"}, receivedRows)

	// No retry should occur after the first row was delivered.
	assert.Equal(t, int32(0), conn.reserveCount.Load())

	// The failed reserved shard session must be removed.
	assert.Empty(t, session.ShardSessions,
		"dead reserved connection must be removed even when retry is skipped")
}

func TestStreamExecuteMultiBeginStreamExecuteLostMidStream(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestStreamExecuteMultiBeginStreamExecuteLostMidStream"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection during begin stream",
		),
	}

	hc.AddFakeTablet(
		"aa",
		"0",
		1,
		keyspace,
		"0",
		topodatapb.TabletType_REPLICA,
		true,
		1,
		nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)

	// The underlying BeginStreamExecute must deliver this row.
	conn.SandboxConn.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("id", "int64"),
			"1",
		),
	})

	tablet := conn.Tablet()

	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	// The session is starting a transaction on an existing reserved connection.
	// This makes actionInfo select the "begin" action.
	session := econtext.NewSafeSession(&vtgatepb.Session{
		InTransaction: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	// Simulate failure after the first result has been delivered.
	conn.failBeginAfterFirstRow.Store(true)

	var receivedRows []string

	errs := sc.StreamExecuteMulti(
		ctx,
		nil,
		"select id from test_table",
		rss,
		[]map[string]*querypb.BindVariable{nil},
		session,
		false,
		func(reply *sqltypes.Result) error {
			if reply == nil {
				return nil
			}

			for _, row := range reply.Rows {
				receivedRows = append(receivedRows, row[0].ToString())
			}
			return nil
		},
		nullResultsObserver{},
		false,
	)

	// The original connection error must be returned.
	require.Len(t, errs, 1)
	assert.Contains(t, errs[0].Error(), "lost connection during begin stream")

	// The first row was delivered exactly once.
	assert.Equal(t, []string{"1"}, receivedRows)

	// Begin was called once. No ReserveBegin retry is allowed.
	assert.Equal(t, int32(1), conn.beginCount.Load())
	assert.Equal(t, int32(0), conn.reserveBeginCount.Load())
}

func TestStreamExecuteMultiBeginStreamExecuteLostBeforeFirstRowRetries(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestStreamExecuteMultiBeginStreamExecuteLostBeforeFirstRowRetries"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection during begin stream",
		),
	}

	hc.AddFakeTablet(
		"aa",
		"0",
		1,
		keyspace,
		"0",
		topodatapb.TabletType_REPLICA,
		true,
		1,
		nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)

	// The retry should deliver this row successfully.
	conn.SandboxConn.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("id", "int64"),
			"2",
		),
	})

	tablet := conn.Tablet()

	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	// Existing reserved connection, but no active transaction.
	// This makes actionInfo select the "begin" action.
	session := econtext.NewSafeSession(&vtgatepb.Session{
		InTransaction: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	// Simulate connection failure before delivering any rows.
	conn.failBeforeFirstRow.Store(true)

	var receivedRows []string

	errs := sc.StreamExecuteMulti(
		ctx,
		nil,
		"select id from test_table",
		rss,
		[]map[string]*querypb.BindVariable{nil},
		session,
		false,
		func(reply *sqltypes.Result) error {
			if reply == nil {
				return nil
			}

			for _, row := range reply.Rows {
				receivedRows = append(receivedRows, row[0].ToString())
			}
			return nil
		},
		nullResultsObserver{},
		false,
	)

	// The retry should succeed without returning an error.
	require.Empty(t, errs)

	// Only the successful retry's row should be delivered.
	assert.Equal(t, []string{"2"}, receivedRows)

	// Begin is called once, followed by one ReserveBegin retry.
	assert.Equal(t, int32(1), conn.beginCount.Load())
	assert.Equal(t, int32(1), conn.reserveBeginCount.Load())
}

func TestJoinStreamExecuteDoesNotRetryAfterRowsConsumed(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestJoinStreamExecuteDoesNotRetryAfterRowsConsumed"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection",
		),
	}

	hc.AddFakeTablet(
		"aa", "0", 1, keyspace, "0",
		topodatapb.TabletType_REPLICA,
		true, 1, nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)
	tablet := conn.Tablet()

	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})
	vcursor := &retryTestVCursor{
		sc:      sc,
		session: session,
		rss:     rss,
	}

	leftFields := sqltypes.MakeTestFields("col1|col2", "int64|varchar")
	left := engine.NewRowsPrimitive(
		[][]sqltypes.Value{
			sqltypes.MakeTestResult(leftFields, "1|a").Rows[0],
		},
		leftFields,
	)

	right := engine.NewRoute(
		engine.ByDestination,
		&vindexes.Keyspace{Name: keyspace, Sharded: true},
		"select id from test_table",
		"",
	)
	right.TargetDestination = key.DestinationShard("0")

	join := &engine.Join{
		Opcode: engine.InnerJoin,
		Left:   left,
		Right:  right,
		Cols:   []int{-1, 1},
		Vars:   map[string]int{"bv": 1},
	}

	conn.failNext.Store(true)

	var consumedRows []string
	err := join.TryStreamExecute(
		ctx,
		vcursor,
		nil,
		true,
		func(result *sqltypes.Result) error {
			if result == nil {
				return nil
			}
			for _, row := range result.Rows {
				consumedRows = append(consumedRows, row[0].ToString()+"|"+row[1].ToString())
			}
			result.Rows = nil
			return nil
		},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "lost connection")
	assert.Equal(t, []string{"1|1"}, consumedRows)
	assert.Equal(t, int32(1), conn.streamCount.Load())
}

func TestLimitStreamExecuteDoesNotRetryAfterRowsConsumed(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "TestLimitStreamExecuteDoesNotRetryAfterRowsConsumed"
	createSandbox(keyspace)

	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(
		ctx,
		hc,
		newSandboxForCells(ctx, []string{"aa"}),
		"aa",
	)

	conn := &midStreamLossConn{
		streamErr: sqlerror.NewSQLError(
			sqlerror.CRServerGone,
			sqlerror.SSUnknownSQLState,
			"lost connection",
		),
	}

	hc.AddFakeTablet(
		"aa", "0", 1, keyspace, "0",
		topodatapb.TabletType_REPLICA,
		true, 1, nil,
		func(tablet *topodatapb.Tablet) queryservice.QueryService {
			conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
			return conn
		},
	)
	tablet := conn.Tablet()

	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      "0",
		TabletType: topodatapb.TabletType_REPLICA,
		Cell:       "aa",
	}

	rss := []*srvtopo.ResolvedShard{{
		Target:  target,
		Gateway: sc.gateway,
	}}

	session := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:      target,
			TabletAlias: tablet.Alias,
			ReservedId:  123,
		}},
	})

	vcursor := &retryTestVCursor{
		sc:      sc,
		session: session,
		rss:     rss,
	}

	route := engine.NewRoute(
		engine.ByDestination,
		&vindexes.Keyspace{Name: keyspace, Sharded: true},
		"select id from test_table",
		"",
	)
	route.TargetDestination = key.DestinationShard("0")

	limit := &engine.Limit{
		Count: evalengine.NewLiteralInt(10),
		Input: route,
	}

	conn.failNext.Store(true)

	var consumedRows []string
	err := limit.TryStreamExecute(
		ctx,
		vcursor,
		nil,
		true,
		func(result *sqltypes.Result) error {
			if result == nil {
				return nil
			}
			for _, row := range result.Rows {
				consumedRows = append(consumedRows, row[0].ToString())
			}
			result.Rows = nil
			return nil
		},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "lost connection")
	assert.Equal(t, []string{"1"}, consumedRows)
	assert.Equal(t, int32(1), conn.streamCount.Load())
}

type retryTestVCursor struct {
	engine.VCursor
	sc      *ScatterConn
	session *econtext.SafeSession
	rss     []*srvtopo.ResolvedShard
}

func (vc *retryTestVCursor) StreamExecutePrimitive(
	ctx context.Context,
	primitive engine.Primitive,
	bindVars map[string]*querypb.BindVariable,
	wantfields bool,
	callback func(*sqltypes.Result) error,
) error {
	return primitive.TryStreamExecute(ctx, vc, bindVars, wantfields, callback)
}

func (vc *retryTestVCursor) ResolveDestinations(
	ctx context.Context,
	keyspace string,
	ids []*querypb.Value,
	destinations []key.ShardDestination,
) ([]*srvtopo.ResolvedShard, [][]*querypb.Value, error) {
	return vc.rss, nil, nil
}

func (vc *retryTestVCursor) StreamExecuteMulti(
	ctx context.Context,
	primitive engine.Primitive,
	query string,
	rss []*srvtopo.ResolvedShard,
	bindVars []map[string]*querypb.BindVariable,
	rollbackOnError, autocommit, fetchLastInsertID bool,
	callback func(*sqltypes.Result) error,
) []error {
	return vc.sc.StreamExecuteMulti(
		ctx,
		primitive,
		query,
		rss,
		bindVars,
		vc.session,
		autocommit,
		callback,
		nullResultsObserver{},
		fetchLastInsertID,
	)
}

func (vc *retryTestVCursor) ConnCollation() collations.ID {
	return collations.MySQL8().DefaultConnectionCharset()
}

func (vc *retryTestVCursor) TimeZone() *time.Location {
	return time.UTC
}

func (vc *retryTestVCursor) SQLMode() string {
	return ""
}

func (vc *retryTestVCursor) Environment() *vtenv.Environment {
	return vtenv.NewTestEnv()
}
