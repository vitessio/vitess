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
	"vitess.io/vitess/go/vt/vtgate/engine"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/logstats"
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

// TestExecuteMultiShardWithShardErrors checks that each shard's error comes
// back at the shard's index, and that a shard that succeeded, or failed
// before its query ran, has a nil entry.
func TestExecuteMultiShardWithShardErrors(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	ks := "TestExecuteMultiShardWithShardErrors"
	createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	sc := newTestScatterConn(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	var rss []*srvtopo.ResolvedShard
	var sbcs []*sandboxconn.SandboxConn
	for _, shard := range []string{"0", "1", "2"} {
		sbc := hc.AddTestTablet("aa", shard, 1, ks, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbcs = append(sbcs, sbc)
		rss = append(rss, &srvtopo.ResolvedShard{
			Target:  &querypb.Target{Keyspace: ks, Shard: shard, TabletType: topodatapb.TabletType_PRIMARY},
			Gateway: sbc,
		})
	}
	queries := []*querypb.BoundQuery{{Sql: "query0"}, {Sql: "query1"}, {Sql: "query2"}}
	// Shard 0 fails before its query runs: in autocommit mode it has a
	// transaction. Shard 1's query fails. Shard 2's succeeds.
	session := econtext.NewSafeSession(&vtgatepb.Session{
		InTransaction: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target:        &querypb.Target{Keyspace: ks, Shard: "0", TabletType: topodatapb.TabletType_PRIMARY, Cell: "aa"},
			TransactionId: 123,
		}},
	})
	sbcs[1].MustFailCodes[vtrpcpb.Code_INVALID_ARGUMENT] = 1

	_, errs, shardErrs := sc.ExecuteMultiShardWithShardErrors(ctx, nil, rss, queries, session, true /*autocommit*/, false, nullResultsObserver{}, false)
	require.Len(t, errs, 2)
	require.Len(t, shardErrs, 3)
	require.NoError(t, shardErrs[0])
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(shardErrs[1]))
	assert.Contains(t, errs, shardErrs[1])
	require.NoError(t, shardErrs[2])
	assert.Empty(t, sbcs[0].Queries)
	assert.Len(t, sbcs[2].Queries, 1)

	t.Run("a refused catch-up", func(t *testing.T) {
		for _, sbc := range sbcs {
			sbc.ClearQueries()
		}
		session := econtext.NewSafeSession(&vtgatepb.Session{
			InReservedConn: true,
			ShardSessions: []*vtgatepb.Session_ShardSession{{
				Target:      &querypb.Target{Keyspace: ks, Shard: "1", TabletType: topodatapb.TabletType_PRIMARY, Cell: "aa"},
				TabletAlias: sbcs[1].Tablet().Alias,
				ReservedId:  7,
			}},
		})
		session.SetSystemVariable("time_zone", "'+01:00'")
		failSQL(sbcs[1], "set time_zone = '+01:00'", noSuchZone)

		_, errs, shardErrs := sc.ExecuteMultiShardWithShardErrors(ctx, nil, rss[1:2], queries[1:2], session, false, false, nullResultsObserver{}, false)
		require.Len(t, errs, 1)
		require.Len(t, shardErrs, 1)
		require.ErrorContains(t, shardErrs[0], "Unknown or incorrect time zone")
		assert.Equal(t, []string{"set time_zone = '+01:00'"}, sqls(sent(sbcs[1])))
	})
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
	}, {
		"tx ended with no error number",
		vterrors.New(vtrpcpb.Code_ABORTED, "transaction 111 ended at 2026-01-01 00:00:00.000 (exceeded timeout: 30s)"),
		true,
	}, {
		"connection lost through the tablet",
		vterrors.New(vtrpcpb.Code_UNAVAILABLE, `target: ks.-80.primary: vttablet: Lost connection to MySQL server during query (errno 2013) (sqlstate HY000) (CallerID: user): Sql: "select 1 from dual", BindVars: {}`),
		true,
	}, {
		"a refused value that quotes a lost connection",
		vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, `target: ks.-80.primary: vttablet: Unknown or incorrect time zone: '(errno 2013) (sqlstate HY000)' (errno 1298) (sqlstate HY000) (CallerID: user): Sql: "set time_zone = '(errno 2013) (sqlstate HY000)'", BindVars: {}`),
		false,
	}}

	for _, tCase := range testCases {
		t.Run(tCase.name, func(t *testing.T) {
			assert.Equal(t, tCase.conClosed, engine.WasConnectionClosed(tCase.err))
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

	// the SET's set brought the rdonly connection the value, so it doesn't
	// catch up
	env.exec(t, session, "use `"+KsTestSharded+":-20@rdonly`")
	env.exec(t, session, "select 1 from user")
	assertSent(t, env.rdonly,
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

// TestUntargetedSetCatchUp is #21015 for a variable a SET_VAR hint carries:
// the SET is sent to the session's reserved connections, so MySQL checks
// the value there. When one fails it, nothing is stored and every reserved
// connection catches up on the session's value. Once it succeeds, a query
// carries the hint and nothing is sent again.
func TestUntargetedSetCatchUp(t *testing.T) {
	const (
		set      = "set sql_mode = 'STRICT_TRANS_TABLES'"
		probe    = "select @@sql_mode orig, 'STRICT_TRANS_TABLES' new"
		settings = "set sql_mode = 'STRICT_TRANS_TABLES'"
		hint     = "/*+ SET_VAR(sql_mode = 'STRICT_TRANS_TABLES') */ "
	)
	probeResult := func() []*sqltypes.Result {
		return []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("orig|new", "varchar|varchar"), "|STRICT_TRANS_TABLES")}
	}
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded)
	first, other := env.primaries["-20"], env.primaries["40-60"]

	env.exec(t, session, "select 1 from user where id = 1")
	env.exec(t, session, "select 1 from user where id = 3")
	firstID := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId
	otherID := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).ReservedId
	sent(first)
	sent(other)

	first.SetResults(probeResult())
	other.MustFailExecute[sqlparser.StmtSet] = 1
	require.ErrorContains(t, env.execErr(session, set), "failed query: "+settings)
	assertSent(t, first,
		sentQuery{sql: probe, reservedID: firstID},
		sentQuery{sql: settings, reservedID: firstID},
	)
	assertSent(t, other, sentQuery{sql: settings, reservedID: otherID})
	assert.NotContains(t, session.SystemVariables, "sql_mode")

	// the first result answers the catch-up's set
	first.SetResults(append([]*sqltypes.Result{{}}, probeResult()...))
	env.exec(t, session, set)
	assertSent(t, first,
		// the connection may have applied the value, so it resets it
		sentQuery{sql: "set sql_mode = " + sqlmode.NeutralizedGlobalExpr, reservedID: firstID},
		sentQuery{sql: probe, reservedID: firstID},
		sentQuery{sql: settings, reservedID: firstID},
	)
	// the value is stored before the send, so the catch-up sends it
	assertSent(t, other,
		sentQuery{sql: settings, reservedID: otherID},
		sentQuery{sql: settings, reservedID: otherID},
	)

	env.exec(t, session, "select 1 from user where id = 3")
	assertSent(t, other, sentQuery{sql: "select " + hint + "1 from `user` where id = 3", reservedID: otherID})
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
		if shard != "20-40" {
			// 20-40 got the value from the SET itself
			assert.Equal(t, "set time_zone = '+01:00'", got[0], shard)
		}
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
		session.SetSystemVariable("time_zone", "'"+value+"'")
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
	// the 20-40 connection got +01:00 from the earlier SET
	env.primaries["20-40"].SetResults([]*sqltypes.Result{evalResult("+02:00")})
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

	failSQL(env.replica, "set time_zone = '+01:00'", sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection"))
	env.streamExec(t, session, "select 1 from user")
	assert.Equal(t, reserves+1, env.replica.ReserveCount.Load())
	assert.Equal(t, sentQuery{sql: "set time_zone = '+01:00'", reservedID: oldID}, sent(env.replica)[0], "the catch-up lost the old connection")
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
	sent(first)
	failSQL(first, "set time_zone = '+01:00'", sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "lost connection"))
	env.streamExec(t, session, "select 1 from user")
	assert.Equal(t, reserves+1, first.ReserveCount.Load())
	assert.Equal(t, sentQuery{sql: "set time_zone = '+01:00'", reservedID: oldID}, sent(first)[0], "the catch-up lost the old connection")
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

var noSuchZone = refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: 'No/Such_Zone'")

func intResult(value string) *sqltypes.Result {
	return sqltypes.MakeTestResult(sqltypes.MakeTestFields("v", "int64"), value)
}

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

// TestCatchUpSendsChangedVariables: a catch-up inside
// a transaction sends only the variables changed since the connection's
// settings version, so a stored explicit_defaults_for_timestamp, which MySQL
// refuses inside a transaction, isn't sent again.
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
	env.exec(t, session, "commit")
}

// TestCatchUpRefusedFailsQuery: a catch-up MySQL refuses fails the query
// with its error and leaves the connection at its settings version, so the
// next query sends the value again, until the client corrects it.
func TestCatchUpRefusedFailsQuery(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone, noSuchZone)

	for range 2 {
		require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
		assertSent(t, otherSbc, sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: other.ReservedId})
		assert.Zero(t, other.SettingsVersion)
	}

	session.SetSystemVariable("time_zone", "'+00:00'")
	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = '+00:00'", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
}

// TestCatchUpFallsBackToEachVariable: when MySQL refuses the combined set,
// each variable is sent alone. The connection keeps its settings version,
// and the query fails, until a corrective value is accepted.
func TestCatchUpFallsBackToEachVariable(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("sql_safe_updates", "1")
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	failSQL(otherSbc, "set sql_safe_updates = 1, time_zone = 'No/Such_Zone'", noSuchZone)
	failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)

	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	assertSent(t, otherSbc,
		sentQuery{sql: "set sql_safe_updates = 1, time_zone = 'No/Such_Zone'", reservedID: other.ReservedId},
		sentQuery{sql: "set sql_safe_updates = 1", reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: other.ReservedId},
	)
	assert.Zero(t, other.SettingsVersion)

	session.SetSystemVariable("time_zone", "'+00:00'")
	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = '+00:00'", reservedID: other.ReservedId},
		sentQuery{sql: "select /*+ SET_VAR(sql_safe_updates = 1) */ 1 from `user` where id = 3", reservedID: other.ReservedId},
	)
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
}

// TestCatchUpFallbackClearsAcceptedMark: when MySQL refuses the combined set
// and then accepts a marked variable alone, the mark clears, so the next
// catch-up sends only the variable MySQL refused.
func TestCatchUpFallbackClearsAcceptedMark(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("sql_safe_updates", "1")
	env.exec(t, session, otherShard)
	sent(otherSbc)
	// a set of sql_safe_updates ended with no known outcome
	setUncertain(other, map[string]int64{"sql_safe_updates": 0})
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	failSQL(otherSbc, "set sql_safe_updates = 1, time_zone = 'No/Such_Zone'", noSuchZone)
	failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone, noSuchZone)

	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	assertSent(t, otherSbc,
		sentQuery{sql: "set sql_safe_updates = 1, time_zone = 'No/Such_Zone'", reservedID: other.ReservedId},
		sentQuery{sql: "set sql_safe_updates = 1", reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: other.ReservedId},
	)
	assert.Empty(t, uncertainOf(other))

	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	assertSent(t, otherSbc, sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: other.ReservedId})
}

// TestCatchUpTimeoutMarksEveryName: a catch-up that ends with no known
// outcome marks the connection with each variable it sent, combined or
// alone, and the next catch-up sends them again.
func TestCatchUpTimeoutMarksEveryName(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("sql_safe_updates", "1")
	session.SetSystemVariable("time_zone", "'+02:00'")
	failSQL(otherSbc, "set sql_safe_updates = 1, time_zone = '+02:00'", deadline())
	require.ErrorContains(t, env.execErr(session, otherShard), "deadline")
	assert.Equal(t, map[string]int64{"sql_safe_updates": 0, "time_zone": 0}, uncertainOf(other))
	assert.Zero(t, other.SettingsVersion)
	sent(otherSbc)

	env.exec(t, session, otherShard)
	assert.Equal(t, sentQuery{sql: "set sql_safe_updates = 1, time_zone = '+02:00'", reservedID: other.ReservedId}, sent(otherSbc)[0])
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
	assert.Empty(t, uncertainOf(other))
}

// TestCatchUpLostConnectionLeavesNoMark: a catch-up that loses the
// connection drops it, so it leaves no mark, and the new reservation gets
// the value in its pre-queries.
func TestCatchUpLostConnectionLeavesNoMark(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	oldID := other.ReservedId
	session.SetSystemVariable("time_zone", "'+02:00'")
	failSQL(env.primaries["40-60"], "set time_zone = '+02:00'", sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection"))
	env.exec(t, session, otherShard)

	ss := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY)
	assert.NotEqual(t, oldID, ss.ReservedId)
	assert.Empty(t, uncertainOf(ss))
	assert.Equal(t, session.SettingsVersion, ss.SettingsVersion)
}

// TestCatchUpKeepsFetchLastInsertID: a catch-up before a query that fetches
// LAST_INSERT_ID clears the option on its own copy, so the query keeps it.
func TestCatchUpKeepsFetchLastInsertID(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, _ := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'+01:00'")
	otherSbc.ClearOptions()
	env.exec(t, session, "update user_extra set extra = last_insert_id(123) where user_id = 3")
	assert.Equal(t, []string{"set time_zone = '+01:00'", "update user_extra set extra = last_insert_id(123) where user_id = 3"}, sqls(sent(otherSbc)))
	opts := otherSbc.GetOptions()
	require.Len(t, opts, 2)
	assert.False(t, opts[0].GetFetchLastInsertId(), "the catch-up")
	assert.True(t, opts[1].GetFetchLastInsertId(), "the query")
}

// TestCatchUpMarkedFlags: a marked list of flags is sent with the default
// command first even when its version is above the connection's settings
// version, so a flag the lost set changed doesn't survive.
func TestCatchUpMarkedFlags(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("optimizer_switch", "'index_merge=off'")
	failSQL(otherSbc, "set optimizer_switch = 'index_merge=off'", deadline())
	require.Error(t, env.execErr(session, otherShard))
	require.Len(t, uncertainOf(other), 1)
	require.Less(t, other.SettingsVersion, session.SystemVariableVersions["optimizer_switch"])
	sent(otherSbc)

	env.exec(t, session, otherShard)
	got := sent(otherSbc)
	require.NotEmpty(t, got)
	assert.Equal(t, sentQuery{sql: "set optimizer_switch = 'default,index_merge=off'", reservedID: other.ReservedId}, got[0])
	assert.Empty(t, uncertainOf(other))
}

// TestCatchUpNonConstantReset: a marked sql_mode the session doesn't store
// is reset in a set of its own, since the tablet refuses a non-constant
// sql_mode in a set with other assignments, and the connection catches up.
func TestCatchUpNonConstantReset(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	setUncertain(other, map[string]int64{"sql_mode": 0})
	session.SetSystemVariable("time_zone", "'+01:00'")

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set sql_mode = " + sqlmode.NeutralizedGlobalExpr, reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Empty(t, uncertainOf(other))
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
}

var notSettableInTx = refusal(sqlerror.ERVariableNotSettableInTransaction, "Variable 'explicit_defaults_for_timestamp' can't be set within a transaction")

// TestMarkedResendInSameTransaction is Max's required test: inside a
// transaction, the send of a SET of explicit_defaults_for_timestamp times
// out on one shard and is refused on the other, so nothing is stored and
// both connections are marked. The marked connection's resend meets 1766
// under the same transaction, which means the timed-out set was refused
// too: the mark drops and the query runs.
func TestMarkedResendInSameTransaction(t *testing.T) {
	for _, sameTx := range []bool{true, false} {
		t.Run(fmt.Sprintf("same transaction=%v", sameTx), func(t *testing.T) {
			env := newSettingsEnv(t)
			session, _, other := twoShardSession(t, env, true)
			otherSbc := env.primaries["40-60"]
			txID := other.TransactionId
			require.NotZero(t, txID)

			env.primaries["-20"].SetResults([]*sqltypes.Result{intResult("1")})
			failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", deadline())
			failSQL(env.primaries["-20"], "set explicit_defaults_for_timestamp = 1", notSettableInTx)
			require.Error(t, env.execErr(session, "set explicit_defaults_for_timestamp = 1"))
			assert.Equal(t, map[string]int64{"explicit_defaults_for_timestamp": txID}, uncertainOf(other))
			require.NotContains(t, session.SystemVariables, "explicit_defaults_for_timestamp")
			sent(otherSbc)
			if !sameTx {
				setUncertain(other, map[string]int64{"explicit_defaults_for_timestamp": txID + 100})
			}

			failSQL(otherSbc, "set explicit_defaults_for_timestamp = default", notSettableInTx)
			err := env.execErr(session, otherShard)
			if !sameTx {
				require.ErrorContains(t, err, "can't be set within a transaction")
				assertSent(t, otherSbc, sentQuery{sql: "set explicit_defaults_for_timestamp = default", reservedID: other.ReservedId})
				assert.Equal(t, map[string]int64{"explicit_defaults_for_timestamp": txID + 100}, uncertainOf(other))
				return
			}
			require.NoError(t, err)
			assertSent(t, otherSbc,
				sentQuery{sql: "set explicit_defaults_for_timestamp = default", reservedID: other.ReservedId},
				sentQuery{sql: otherSelect, reservedID: other.ReservedId},
			)
			assert.Empty(t, uncertainOf(other))
			assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
			env.exec(t, session, "commit")
		})
	}
}

// TestMarkedResendOnlyName: the marked name is the only one the connection
// owes, and its previous value meets 1766 under the same transaction, so the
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

	env.primaries["-20"].SetResults([]*sqltypes.Result{intResult("1")})
	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", deadline())
	failSQL(env.primaries["-20"], "set explicit_defaults_for_timestamp = 1", notSettableInTx)
	require.Error(t, env.execErr(session, "set explicit_defaults_for_timestamp = 1"))
	require.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])
	require.Len(t, uncertainOf(other), 1)
	sent(otherSbc)

	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 0", notSettableInTx)
	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set explicit_defaults_for_timestamp = 0", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Empty(t, uncertainOf(other))
	assert.Equal(t, session.SettingsVersion, other.SettingsVersion)
	env.exec(t, session, "commit")
}

// TestRestoreSkipsRefusedBehindConnectionInTransaction: inside a
// transaction, a SET that every connection refuses with 1766 doesn't mark the
// connection that was behind, since its catch-up sent the value alone and
// MySQL refused it there too. Its next catch-up sends only what it still
// owes, and the query runs.
func TestRestoreSkipsRefusedBehindConnectionInTransaction(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, true)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	txID := other.TransactionId
	require.NotZero(t, txID)
	session.TargetString = KsTestSharded + ":-20"
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	session.TargetString = KsTestSharded
	sent(firstSbc)
	sent(otherSbc)

	firstSbc.SetResults([]*sqltypes.Result{intResult("1")})
	failSQL(firstSbc, "set explicit_defaults_for_timestamp = 1", notSettableInTx)
	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1, time_zone = '+01:00'", notSettableInTx)
	// the catch-up's set and the SET's own, which runs after the refusal
	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", notSettableInTx, notSettableInTx)
	require.Error(t, env.execErr(session, "set explicit_defaults_for_timestamp = 1"))
	require.NotContains(t, session.SystemVariables, "explicit_defaults_for_timestamp")
	assert.Empty(t, uncertainOf(other))
	sent(otherSbc)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc, sentQuery{sql: otherSelect, reservedID: other.ReservedId})
	assert.Empty(t, uncertainOf(other))
	env.exec(t, session, "commit")
}

// TestRestoreMarksMarkedConnection: a connection with marks isn't moved to
// the SET's version, since its catch-up runs before the set. Here the catch-up
// applies the new time_zone alone and is refused on the other marked name,
// the SET's own set runs anyway, and the other shard refuses, so the SET
// restores the old value. The restore marks the connection, so it doesn't
// keep the new value unmarked.
func TestRestoreMarksMarkedConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'+00:00'")
	env.exec(t, session, bothShards)
	sent(firstSbc)
	sent(otherSbc)
	setUncertain(other, map[string]int64{"time_zone": 0, "sql_safe_updates": 0})

	safeUpdates := refusal(sqlerror.ERWrongValueForVar, "Variable 'sql_safe_updates' can't be set to the value of 'default'")
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	failSQL(firstSbc, "set time_zone = '+01:00'", noSuchZone)
	failSQL(otherSbc, "set sql_safe_updates = default, time_zone = '+01:00'", safeUpdates)
	failSQL(otherSbc, "set sql_safe_updates = default", safeUpdates)
	require.Error(t, env.execErr(session, "set time_zone = '+01:00'"))
	assertSent(t, otherSbc,
		sentQuery{sql: "set sql_safe_updates = default, time_zone = '+01:00'", reservedID: other.ReservedId},
		sentQuery{sql: "set sql_safe_updates = default", reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
	)
	assert.Equal(t, "'+00:00'", session.SystemVariables["time_zone"])
	assert.Equal(t, map[string]int64{"time_zone": 0, "sql_safe_updates": 0}, uncertainOf(other))
}

// TestMarkedResendOwedChange: a marked name whose version is above the
// connection's settings version is a change the connection still owes. 1766
// drops the mark, but the query fails and the connection keeps its settings
// version.
func TestMarkedResendOwedChange(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, true)
	otherSbc := env.primaries["40-60"]

	session.SetSystemVariable("explicit_defaults_for_timestamp", "1")
	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", deadline())
	require.Error(t, env.execErr(session, otherShard))
	require.Len(t, uncertainOf(other), 1)
	settingsVersion := other.SettingsVersion
	sent(otherSbc)

	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", notSettableInTx)
	require.ErrorContains(t, env.execErr(session, otherShard), "can't be set within a transaction")
	assertSent(t, otherSbc, sentQuery{sql: "set explicit_defaults_for_timestamp = 1", reservedID: other.ReservedId})
	assert.Empty(t, uncertainOf(other))
	assert.Equal(t, settingsVersion, other.SettingsVersion)
}

// TestMarkedResendFails: a resend that times out again keeps the mark and
// the connection's settings version and fails the query. The next one
// succeeds.
func TestMarkedResendFails(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'+01:00'")
	failSQL(otherSbc, "set time_zone = '+01:00'", deadline(), deadline())
	require.ErrorContains(t, env.execErr(session, otherShard), "deadline")
	require.ErrorContains(t, env.execErr(session, otherShard), "deadline")
	assert.Equal(t, map[string]int64{"time_zone": 0}, uncertainOf(other))
	assert.Zero(t, other.SettingsVersion)
	sent(otherSbc)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Empty(t, uncertainOf(other))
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
	assert.Equal(t, map[string]int64{"time_zone": 0}, uncertainOf(session.LockSession))
	sent(first)

	env.executor.scatterConn.runLockQuery(env.ctx, session)
	assertSent(t, first, sentQuery{sql: "select 1", reservedID: lockID})
	assert.Len(t, uncertainOf(session.LockSession), 1)

	env.exec(t, session, "select release_lock('a') from dual")
	assertSent(t, first,
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: lockID},
		sentQuery{sql: "select release_lock('a') from dual", reservedID: lockID},
	)
}

// TestUnlockTablesRunsAfterRefusedCatchUp: UNLOCK TABLES doesn't depend on
// the settings, so it reaches a connection whose catch-up MySQL refuses and
// releases the table locks there.
func TestUnlockTablesRunsAfterRefusedCatchUp(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)

	env.exec(t, session, "unlock tables")
	assertSent(t, firstSbc,
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: first.ReservedId},
		sentQuery{sql: "unlock tables", reservedID: first.ReservedId},
	)
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: other.ReservedId},
		sentQuery{sql: "unlock tables", reservedID: other.ReservedId},
	)
	assert.Zero(t, other.SettingsVersion)
}

// TestTargetedLockReleaseRunsAfterRefusedCatchUp: a shard-targeted
// statement goes to the shard's reserved connection, where a targeted
// get_lock() or LOCK TABLES took the lock. A SELECT of lock functions only
// and UNLOCK TABLES don't depend on the settings, so they reach a connection
// whose catch-up MySQL refuses and release the lock there, whether they
// stream or not.
func TestTargetedLockReleaseRunsAfterRefusedCatchUp(t *testing.T) {
	for _, tc := range []struct{ sql, sent string }{
		{"select release_lock('a')", "select release_lock('a') from dual"},
		{"unlock tables", "unlock tables"},
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%t", tc.sql, stream), func(t *testing.T) {
				env := newSettingsEnv(t)
				session, _, other := twoShardSession(t, env, false)
				otherSbc := env.primaries["40-60"]
				session.SetSystemVariable("time_zone", "'No/Such_Zone'")
				failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)

				session.TargetString = KsTestSharded + ":40-60"
				if stream {
					env.streamExec(t, session, tc.sql)
				} else {
					env.exec(t, session, tc.sql)
				}
				assert.Equal(t, []string{"set time_zone = 'No/Such_Zone'", tc.sent}, sqls(sent(otherSbc)))
				assert.Zero(t, other.SettingsVersion)
			})
		}
	}
}

// TestSetOfUnversionedValueSends: an older vtgate keeps no versions, and a
// SET that failed on one shard there leaves the value stored with none, so a
// reserved connection may not hold it. Outside a transaction, a SET of the
// same value here sends it to every reserved connection, rather than
// returning OK with no send, whether the value is a literal or an
// expression. The probe's connection holds the value, so the probe returns
// no row, and the value is selected alone. Once the value has a version, a
// SET of it runs only the probe.
func TestSetOfUnversionedValueSends(t *testing.T) {
	for _, expr := range []string{"'+01:00'", "concat('+01', ':00')"} {
		t.Run(expr, func(t *testing.T) {
			env := newSettingsEnv(t)
			session, first, other := twoShardSession(t, env, false)
			firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
			session.SystemVariables = map[string]string{"time_zone": "'+01:00'"}

			firstSbc.SetResults([]*sqltypes.Result{{}, evalResult("+01:00")})
			env.exec(t, session, "set time_zone = "+expr)
			assertSent(t, firstSbc,
				sentQuery{sql: "select " + expr + " from dual where @@time_zone != " + expr, reservedID: first.ReservedId},
				sentQuery{sql: "select " + expr + " from dual", reservedID: first.ReservedId},
				sentQuery{sql: "set time_zone = '+01:00'", reservedID: first.ReservedId},
			)
			assertSent(t, otherSbc, sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId})
			assert.Contains(t, session.SystemVariableVersions, "time_zone")

			firstSbc.SetResults([]*sqltypes.Result{{}})
			env.exec(t, session, "set time_zone = '+01:00'")
			assertSent(t, firstSbc, sentQuery{sql: "select '+01:00' from dual where @@time_zone != '+01:00'", reservedID: first.ReservedId})
			assert.Empty(t, sent(otherSbc), "a versioned value the session holds sends no set")
		})
	}
}

// TestSetOfUnversionedValueInTransaction: in a transaction, a SET of a stored
// value with no version is judged by the probe against its connection, as on
// main. MySQL refuses a set of explicit_defaults_for_timestamp in a
// transaction whatever the value, so the one the connection holds isn't
// sent, and one it doesn't hold is.
func TestSetOfUnversionedValueInTransaction(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, true)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	session.SystemVariables = map[string]string{"explicit_defaults_for_timestamp": "0", "time_zone": "'+01:00'"}

	// the connection holds 0, so the probe returns no row
	firstSbc.SetResults([]*sqltypes.Result{{}})
	env.exec(t, session, "set explicit_defaults_for_timestamp = 0")
	assertSent(t, firstSbc, sentQuery{sql: "select 0 from dual where @@explicit_defaults_for_timestamp != 0", reservedID: first.ReservedId})
	assertSent(t, otherSbc)

	// -20 holds another time_zone, so the probe returns the value
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assertSent(t, firstSbc,
		sentQuery{sql: "select '+01:00' from dual where @@time_zone != '+01:00'", reservedID: first.ReservedId},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: first.ReservedId},
	)
	assertSent(t, otherSbc, sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId})
	env.exec(t, session, "rollback")
}

// TestCorrectEachValueShardsDisagreeAbout: with -20 targeted, the client sets
// two values -20 accepts and 40-60 refuses, then targets the keyspace again.
// Each corrective SET runs on 40-60 after its catch-up is refused on the
// other value, so correcting them one at a time recovers the session.
func TestCorrectEachValueShardsDisagreeAbout(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	// a strict sql_mode makes MySQL refuse a value out of range
	outOfRange := refusal(sqlerror.ERWrongValueForVar, "Variable 'default_week_format' can't be set to the value of '8'")

	env.exec(t, session, "use `"+KsTestSharded+":-20`")
	firstSbc.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
	env.exec(t, session, "set time_zone = 'No/Such_Zone'")
	firstSbc.SetResults([]*sqltypes.Result{intResult("8")})
	env.exec(t, session, "set default_week_format = 8")
	env.exec(t, session, "use "+KsTestSharded)
	sent(firstSbc)
	sent(otherSbc)

	failSQL(otherSbc, "set default_week_format = 8, time_zone = '+00:00'", outOfRange)
	failSQL(otherSbc, "set default_week_format = 8", outOfRange)
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+00:00")})
	env.exec(t, session, "set time_zone = '+00:00'")
	assertSent(t, otherSbc,
		sentQuery{sql: "set default_week_format = 8, time_zone = '+00:00'", reservedID: other.ReservedId},
		sentQuery{sql: "set default_week_format = 8", reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = '+00:00'", reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = '+00:00'", reservedID: other.ReservedId},
	)
	assert.Equal(t, "'+00:00'", session.SystemVariables["time_zone"])

	firstSbc.SetResults([]*sqltypes.Result{intResult("1")})
	env.exec(t, session, "set default_week_format = 1")
	assertSent(t, otherSbc,
		sentQuery{sql: "set default_week_format = 1", reservedID: other.ReservedId},
		sentQuery{sql: "set default_week_format = 1", reservedID: other.ReservedId},
	)
	sent(firstSbc)

	env.exec(t, session, bothShards)
	assertSent(t, firstSbc, sentQuery{sql: bothSelect, reservedID: first.ReservedId})
	assertSent(t, otherSbc, sentQuery{sql: bothSelect, reservedID: other.ReservedId})
}

// TestCorrectBothValuesShardsDisagreeAbout: as in
// TestCorrectEachValueShardsDisagreeAbout, but one SET corrects both values.
func TestCorrectBothValuesShardsDisagreeAbout(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	outOfRange := refusal(sqlerror.ERWrongValueForVar, "Variable 'default_week_format' can't be set to the value of '8'")

	env.exec(t, session, "use `"+KsTestSharded+":-20`")
	firstSbc.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
	env.exec(t, session, "set time_zone = 'No/Such_Zone'")
	firstSbc.SetResults([]*sqltypes.Result{intResult("8")})
	env.exec(t, session, "set default_week_format = 8")
	env.exec(t, session, "use "+KsTestSharded)
	sent(firstSbc)
	sent(otherSbc)

	failSQL(otherSbc, "set default_week_format = 8, time_zone = '+00:00'", outOfRange)
	failSQL(otherSbc, "set default_week_format = 8", outOfRange)
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+00:00"), intResult("1")})
	env.exec(t, session, "set time_zone = '+00:00', default_week_format = 1")
	assert.Equal(t, "'+00:00'", session.SystemVariables["time_zone"])
	assert.Equal(t, "1", session.SystemVariables["default_week_format"])
	sent(firstSbc)
	sent(otherSbc)

	env.exec(t, session, bothShards)
	assertSent(t, firstSbc, sentQuery{sql: bothSelect, reservedID: first.ReservedId})
	assertSent(t, otherSbc, sentQuery{sql: bothSelect, reservedID: other.ReservedId})
}

// TestCorrectiveSetOfExpressionOnRefusingProbeShard: -20 holds keyspace ID 0,
// so the probe of an untargeted SET whose value vtgate can't evaluate runs
// there. Its catch-up is refused, and the probe runs anyway, as it belongs
// to the SET, so a corrective SET of an expression stores the new value and
// the next query runs.
func TestCorrectiveSetOfExpressionOnRefusingProbeShard(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]

	env.exec(t, session, "use `"+KsTestSharded+":40-60`")
	otherSbc.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
	env.exec(t, session, "set time_zone = 'No/Such_Zone'")
	env.exec(t, session, "use "+KsTestSharded)
	sent(firstSbc)
	sent(otherSbc)

	failSQL(firstSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+00:00")})
	env.exec(t, session, "set time_zone = concat('+00', ':00')")
	assert.Equal(t, "'+00:00'", session.SystemVariables["time_zone"])
	assertSent(t, firstSbc,
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: first.ReservedId},
		sentQuery{sql: "select concat('+00', ':00') from dual where @@time_zone != concat('+00', ':00')", reservedID: first.ReservedId},
		sentQuery{sql: "set time_zone = '+00:00'", reservedID: first.ReservedId},
		sentQuery{sql: "set time_zone = '+00:00'", reservedID: first.ReservedId},
	)
	sent(otherSbc)

	env.exec(t, session, bothShards)
	assertSent(t, firstSbc, sentQuery{sql: bothSelect, reservedID: first.ReservedId})
	assertSent(t, otherSbc, sentQuery{sql: bothSelect, reservedID: other.ReservedId})
}

// TestSetOfEqualValueIsNoChange: the probe compares a value vtgate can't
// evaluate with the connection's under MySQL's comparison rules, so a value
// MySQL counts as equal to the stored one isn't sent. In a transaction MySQL
// refuses a set of explicit_defaults_for_timestamp whatever the value, so
// sending 'off' over 0 would fail the SET.
func TestSetOfEqualValueIsNoChange(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, _ := twoShardSession(t, env, false)
	firstSbc := env.primaries["-20"]
	firstSbc.SetResults([]*sqltypes.Result{intResult("0")})
	env.exec(t, session, "set explicit_defaults_for_timestamp = 0")
	require.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])
	env.exec(t, session, "begin")
	env.exec(t, session, firstShard)
	sent(firstSbc)

	failSQL(firstSbc, "set explicit_defaults_for_timestamp = 'off'", notSettableInTx)
	// MySQL counts 'off' as 0, so the probe returns no row
	firstSbc.SetResults([]*sqltypes.Result{{}})
	env.exec(t, session, "set explicit_defaults_for_timestamp = concat('of', 'f')")
	assertSent(t, firstSbc, sentQuery{sql: "select concat('of', 'f') from dual where @@explicit_defaults_for_timestamp != concat('of', 'f')", reservedID: first.ReservedId})
	assert.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])
	env.exec(t, session, "rollback")
}

// TestSetOfEqualValueIsNoChangeBehindOnAnother: the probe connection is
// behind on time_zone, which MySQL refuses there, but holds
// explicit_defaults_for_timestamp, so the probe still decides the SET of
// that variable, and 'off' isn't sent over 0 in a transaction.
func TestSetOfEqualValueIsNoChangeBehindOnAnother(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, _ := twoShardSession(t, env, false)
	firstSbc := env.primaries["-20"]
	firstSbc.SetResults([]*sqltypes.Result{intResult("0")})
	env.exec(t, session, "set explicit_defaults_for_timestamp = 0")
	// a value stored while no connection checked it leaves -20 behind
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	env.exec(t, session, "begin")
	sent(firstSbc)

	refuseAlways(firstSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)
	refuseAlways(firstSbc, "set explicit_defaults_for_timestamp = 'off'", notSettableInTx)
	// MySQL counts 'off' as 0, so the probe returns no row
	firstSbc.SetResults([]*sqltypes.Result{{}, evalResult("off")})
	env.exec(t, session, "set explicit_defaults_for_timestamp = concat('of', 'f')")
	assertSent(t, firstSbc,
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: first.ReservedId},
		sentQuery{sql: "select concat('of', 'f') from dual where @@explicit_defaults_for_timestamp != concat('of', 'f')", reservedID: first.ReservedId},
	)
	assert.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])
	env.exec(t, session, "rollback")
}

// TestSetOfStoredTextAfterChangeOnConnection: a procedure sets time_zone on
// -20's reserved connection, which vtgate doesn't see. A SET of the stored
// text runs the probe there, which finds the connection holds another
// value, so the set goes to every reserved connection, and the session
// keeps its value.
func TestSetOfStoredTextAfterChangeOnConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	require.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	sent(firstSbc)
	sent(otherSbc)

	// the connection holds '+02:00', so MySQL returns the value
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assertSent(t, firstSbc,
		sentQuery{sql: "select '+01:00' from dual where @@time_zone != '+01:00'", reservedID: first.ReservedId},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: first.ReservedId},
	)
	assertSent(t, otherSbc, sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId})
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
}

// TestSetOfStoredTextInTransactionAfterChangeOnConnection: in a
// transaction on -20, a procedure has set time_zone on 40-60's reserved
// connection, which vtgate doesn't see. A SET of the stored text finds that
// the probe's connection holds another value too, so the set goes to every
// shard session, and 40-60 joins the transaction for it.
func TestSetOfStoredTextInTransactionAfterChangeOnConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	require.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	env.exec(t, session, "begin")
	env.exec(t, session, firstShard)
	sent(firstSbc)
	sent(otherSbc)

	// the connection holds '+02:00', so MySQL returns the value
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assertSent(t, firstSbc,
		sentQuery{sql: "select '+01:00' from dual where @@time_zone != '+01:00'", reservedID: first.ReservedId},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: first.ReservedId},
	)
	assertSent(t, otherSbc,
		sentQuery{sql: "select 1 from dual", reservedID: other.ReservedId},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId},
	)
	assert.NotZero(t, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).TransactionId)
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
}

// TestSetOfMergedFlagsAfterChangeOnConnection: the session stores
// optimizer_trace as 'one_line=on,enabled=on', and a procedure sets
// enabled=off on -20's reserved connection, which vtgate doesn't see. A SET
// of 'enabled=on' merges to the stored list. The probe compares it with the
// connection's whole list and returns the value, so the set goes to every
// reserved connection, and MySQL merges it there.
func TestSetOfMergedFlagsAfterChangeOnConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	for _, flag := range []string{"one_line=on", "enabled=on"} {
		firstSbc.SetResults([]*sqltypes.Result{evalResult(flag)})
		env.exec(t, session, "set optimizer_trace = '"+flag+"'")
	}
	require.Equal(t, "'one_line=on,enabled=on'", session.SystemVariables["optimizer_trace"])
	sent(firstSbc)
	sent(otherSbc)

	// the connection holds 'enabled=off,one_line=on', so MySQL returns the value
	firstSbc.SetResults([]*sqltypes.Result{evalResult("enabled=on")})
	env.exec(t, session, "set optimizer_trace = 'enabled=on'")
	assertSent(t, firstSbc,
		sentQuery{sql: "select 'enabled=on' from dual where @@optimizer_trace != 'enabled=on'", reservedID: first.ReservedId},
		sentQuery{sql: "set optimizer_trace = 'enabled=on'", reservedID: first.ReservedId},
	)
	assertSent(t, otherSbc, sentQuery{sql: "set optimizer_trace = 'enabled=on'", reservedID: other.ReservedId})
	assert.Equal(t, "'one_line=on,enabled=on'", session.SystemVariables["optimizer_trace"])
}

// TestTargetedSetOfStoredTextAfterChangeOnConnection: a procedure sets
// time_zone on 40-60's reserved connection, which vtgate doesn't see. A
// targeted SET of the stored text goes to the target's connection, as the
// targeted set always runs there, and sets it back.
func TestTargetedSetOfStoredTextAfterChangeOnConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	session.TargetString = KsTestSharded + ":40-60"
	otherSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	require.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	sent(firstSbc)
	sent(otherSbc)

	env.exec(t, session, "set time_zone = '+01:00'")
	assertSent(t, otherSbc, sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId})
	assert.Empty(t, sent(firstSbc))
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
}

// TestAcceptedSettingSkippedInTransaction: MySQL accepts
// explicit_defaults_for_timestamp alone on 40-60 and refuses time_zone, so
// the connection stays behind. In a transaction, a corrective time_zone SET
// catches it up without sending explicit_defaults_for_timestamp again, which
// MySQL would refuse there whatever the value.
func TestAcceptedSettingSkippedInTransaction(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	session.SetSystemVariable("explicit_defaults_for_timestamp", "0")
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	refuseAlways(otherSbc, "set explicit_defaults_for_timestamp = 0, time_zone = 'No/Such_Zone'", noSuchZone)
	refuseAlways(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)
	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	sent(otherSbc)

	env.exec(t, session, "begin")
	// MySQL accepts the variable before the SET opens the transaction on
	// 40-60, and refuses it in the transaction
	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 0", nil)
	refuseAlways(otherSbc, "set explicit_defaults_for_timestamp = 0", notSettableInTx)
	refuseAlways(otherSbc, "set explicit_defaults_for_timestamp = 0, time_zone = '+05:00'", notSettableInTx)
	// -20 catches up, then its probe returns the new value, as MySQL does
	firstSbc.SetResults([]*sqltypes.Result{{}, evalResult("+05:00")})
	env.exec(t, session, "set time_zone = '+05:00'")
	require.Equal(t, "'+05:00'", session.SystemVariables["time_zone"])
	sent(firstSbc)
	sent(otherSbc)
	env.exec(t, session, otherShard)
	assertSent(t, otherSbc, sentQuery{sql: otherSelect, reservedID: other.ReservedId})
	env.exec(t, session, "rollback")
}

// TestMarkKeepsAcceptedVersion: 40-60 holds the accepted
// explicit_defaults_for_timestamp = 0 while behind on time_zone. In a
// transaction, a SET of the variable to 1 times out there and is restored,
// which marks the connection. The next catch-up gets 1766 under the same
// transaction, which shows the set applied nothing, so the connection holds
// 0 again and doesn't owe it.
func TestMarkKeepsAcceptedVersion(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	session.SetSystemVariable("explicit_defaults_for_timestamp", "0")
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	// as SETs targeted at -20 leave it
	first.SettingsVersion = session.SettingsVersion
	refuseAlways(otherSbc, "set explicit_defaults_for_timestamp = 0, time_zone = 'No/Such_Zone'", noSuchZone)
	refuseAlways(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)
	require.Error(t, env.execErr(session, otherShard))
	env.exec(t, session, "begin")
	sent(firstSbc)
	sent(otherSbc)

	refuseAlways(firstSbc, "set explicit_defaults_for_timestamp = 1", notSettableInTx)
	refuseAlways(otherSbc, "set explicit_defaults_for_timestamp = 1, time_zone = 'No/Such_Zone'", notSettableInTx)
	// the catch-up's set, then the SET's own, which ends with no known outcome
	failSQL(otherSbc, "set explicit_defaults_for_timestamp = 1", notSettableInTx, deadline())
	require.Error(t, env.execErr(session, "set explicit_defaults_for_timestamp = 1"))
	require.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])
	assert.Equal(t, map[string]int64{"explicit_defaults_for_timestamp": other.TransactionId}, uncertainOf(other))
	refuseAlways(otherSbc, "set explicit_defaults_for_timestamp = 0", notSettableInTx)
	refuseAlways(otherSbc, "set explicit_defaults_for_timestamp = 0, time_zone = '+00:00'", notSettableInTx)
	// the probe returns the new value, as MySQL does
	firstSbc.SetResults([]*sqltypes.Result{evalResult("+00:00")})
	env.exec(t, session, "set time_zone = '+00:00'")
	require.Equal(t, "'+00:00'", session.SystemVariables["time_zone"])
	sent(firstSbc)
	sent(otherSbc)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc, sentQuery{sql: otherSelect, reservedID: other.ReservedId})
	env.exec(t, session, "rollback")
}

// TestCatchUpRecordsAcceptedBeforeTimeout: MySQL refuses the combined set and
// accepts default_week_format alone, then time_zone alone times out. The
// connection records the accepted variable before the timeout, so the next
// catch-up sends only time_zone.
func TestCatchUpRecordsAcceptedBeforeTimeout(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("default_week_format", "1")
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	refuseAlways(otherSbc, "set default_week_format = 1, time_zone = 'No/Such_Zone'", noSuchZone)
	failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", deadline())
	refuseAlways(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)
	require.ErrorContains(t, env.execErr(session, otherShard), "deadline")
	sent(otherSbc)

	require.ErrorContains(t, env.execErr(session, otherShard), "Unknown or incorrect time zone")
	assertSent(t, otherSbc, sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: other.ReservedId})
}

// TestAcceptedValueChangedWithoutVersion: 40-60 holds the accepted
// default_week_format = 1 while behind on time_zone. A vtgate that keeps no
// versions then stores 2 under the same version, so the next catch-up sends
// 2, as the connection doesn't hold it.
func TestAcceptedValueChangedWithoutVersion(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	session.SetSystemVariable("default_week_format", "1")
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	refuseAlways(otherSbc, "set default_week_format = 1, time_zone = 'No/Such_Zone'", noSuchZone)
	refuseAlways(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)
	require.Error(t, env.execErr(session, otherShard))
	sent(otherSbc)
	session.SystemVariables["default_week_format"] = "2"
	session.SetSystemVariable("time_zone", "'+00:00'")

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set default_week_format = 2, time_zone = '+00:00'", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
}

// refuseAlways makes sbc refuse sql with err on each of the next ten sends,
// as MySQL refuses it each time.
func refuseAlways(sbc *sandboxconn.SandboxConn, sql string, err error) {
	for range 10 {
		failSQL(sbc, sql, err)
	}
}

// TestUncheckedFlagsReplacedWithoutReservedConn: a session with no reserved
// connection carries a list of flags in a SET_VAR hint, which MySQL ignores
// whole when one flag is bad, so a SET replaces the stored list rather than
// merging into it, and a bad flag doesn't stay.
func TestUncheckedFlagsReplacedWithoutReservedConn(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
	session.SetSystemVariable("optimizer_switch", "'bogus=on,index_merge=off'")
	require.False(t, session.InReservedConn())

	// the connection's list isn't the assigned one, so the probe returns it
	first.SetResults([]*sqltypes.Result{evalResult("index_merge=off")})
	env.exec(t, session, "set optimizer_switch = 'index_merge=off'")
	assert.Equal(t, "'index_merge=off'", session.SystemVariables["optimizer_switch"])
}

// uncertainOf returns the transaction ID of each name ss marks UNCERTAIN.
func uncertainOf(ss *vtgatepb.Session_ShardSession) map[string]int64 {
	var marks map[string]int64
	for name, state := range ss.AppliedSettings {
		if state.Application == vtgatepb.SettingState_UNCERTAIN {
			if marks == nil {
				marks = map[string]int64{}
			}
			marks[name] = state.TransactionId
		}
	}
	return marks
}

// setUncertain marks each name in marks UNCERTAIN on ss under its
// transaction ID, in place of ss's setting states.
func setUncertain(ss *vtgatepb.Session_ShardSession, marks map[string]int64) {
	ss.AppliedSettings = map[string]*vtgatepb.SettingState{}
	for name, txID := range marks {
		ss.AppliedSettings[name] = &vtgatepb.SettingState{Application: vtgatepb.SettingState_UNCERTAIN, TransactionId: txID}
	}
}
