/*
Copyright 2021 The Vitess Authors.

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
	"testing"
	"testing/synctest"
	"time"

	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/buffer"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// TestGatewayBufferingWhenPrimarySwitchesServingState is used to test that the buffering mechanism buffers the queries when a primary goes to a non serving state and
// stops buffering when the primary is healthy again
func TestGatewayBufferingWhenPrimarySwitchesServingState(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	buffer.SetBufferingModeInTestingEnv(true)
	defer func() {
		buffer.SetBufferingModeInTestingEnv(false)
	}()

	keyspace := "ks1"
	shard := "-80"
	tabletType := topodatapb.TabletType_PRIMARY
	host := "1.1.1.1"
	port := int32(1001)
	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      shard,
		TabletType: tabletType,
	}

	ts := &econtext.FakeTopoServer{}
	// create a new fake health check. We want to check the buffering code which uses Subscribe, so we must also pass a channel
	hc := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth))
	// create a new tablet gateway
	tg := NewTabletGateway(ctx, hc, ts, "cell")
	defer tg.Close(ctx)

	// add a primary tablet which is serving
	sbc := hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)

	bufferingWaitTimeout := 60 * time.Second
	waitForBuffering := func(enabled bool) {
		timer := time.NewTimer(bufferingWaitTimeout)
		defer timer.Stop()
		for _, buffering := tg.kev.ShouldStartBufferingForTarget(ctx, target); buffering != enabled; _, buffering = tg.kev.ShouldStartBufferingForTarget(ctx, target) {
			select {
			case <-timer.C:
				require.Failf(t, "timed out waiting for buffering of enabled", "%t", enabled)
			default:
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// add a result to the sandbox connection
	sqlResult1 := &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name:    "col1",
			Type:    sqltypes.VarChar,
			Charset: uint32(collations.MySQL8().DefaultConnectionCharset()),
		}},
		RowsAffected: 1,
		Rows: [][]sqltypes.Value{{
			sqltypes.MakeTrusted(sqltypes.VarChar, []byte("bb")),
		}},
	}
	sbc.SetResults([]*sqltypes.Result{sqlResult1})

	// run a query that we indeed get the result added to the sandbox connection back
	res, err := tg.Execute(ctx, nil, target, "query", nil, 0, 0, nil)
	require.NoError(t, err)
	require.Equal(t, res, sqlResult1)

	// get the primary tablet from the fake health check
	primaryTablet := hc.GetPrimaryTablet()
	require.NotNil(t, primaryTablet)
	hc.Broadcast(primaryTablet)

	// set the serving type for the primary tablet false and broadcast it so that the buffering code registers this change
	hc.SetServing(primaryTablet, false)
	hc.Broadcast(primaryTablet)
	// add another result to the sandbox connection
	sbc.SetResults([]*sqltypes.Result{sqlResult1})

	waitForBuffering(true)

	// execute the query in a go routine since it should be buffered, and check that it eventually succeed
	done := make(chan struct{}, 1)
	go func() {
		res, err = tg.Execute(ctx, nil, target, "query", nil, 0, 0, nil)
		done <- struct{}{}
	}()

	// set the serving type for the primary tablet true and broadcast it so that the buffering code registers this change
	// this should stop the buffering and the query executed in the go routine should work.
	hc.SetServing(primaryTablet, true)
	hc.Broadcast(primaryTablet)

	waitForBuffering(false)

	// wait for the query to execute before checking for results
	select {
	case <-done:
		require.NoError(t, err)
		require.Equal(t, sqlResult1, res)
	case <-time.After(15 * time.Second):
		require.Fail(t, "timed out waiting for query to execute")
	}
}

// TestGatewayBufferingWhileReparenting is used to test that the buffering mechanism buffers the queries when a PRS happens
// the healthchecks that happen during a PRS are simulated in this test
// TestGatewayBufferingWhileReparenting is used to test that the buffering mechanism buffers the queries when a PRS happens
// the healthchecks that happen during a PRS are simulated in this test
func TestGatewayBufferingWhileReparenting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := utils.LeakCheckContext(t)

		buffer.SetBufferingModeInTestingEnv(true)
		defer func() {
			buffer.SetBufferingModeInTestingEnv(false)
		}()

		keyspace := "ks1"
		shard := "-80"
		tabletType := topodatapb.TabletType_PRIMARY
		host := "1.1.1.1"
		hostReplica := "1.1.1.2"
		port := int32(1001)
		portReplica := int32(1002)
		target := &querypb.Target{
			Keyspace:   keyspace,
			Shard:      shard,
			TabletType: tabletType,
		}

		ts := &econtext.FakeTopoServer{}
		// create a new fake health check. We want to check the buffering code which uses Subscribe, so we must also pass a channel
		hc := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth))
		// create a new tablet gateway
		tg := NewTabletGateway(ctx, hc, ts, "cell")
		defer tg.Close(ctx)

		// add a primary tablet which is serving
		sbc := hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
		// also add a replica which is serving
		sbcReplica := hc.AddTestTablet("cell", hostReplica, portReplica, keyspace, shard, topodatapb.TabletType_REPLICA, true, 0, nil)

		// add a result to the sandbox connection
		sqlResult1 := &sqltypes.Result{
			Fields: []*querypb.Field{{
				Name:    "col1",
				Type:    sqltypes.VarChar,
				Charset: uint32(collations.MySQL8().DefaultConnectionCharset()),
			}},
			RowsAffected: 1,
			Rows: [][]sqltypes.Value{{
				sqltypes.MakeTrusted(sqltypes.VarChar, []byte("bb")),
			}},
		}
		sbc.SetResults([]*sqltypes.Result{sqlResult1})

		// run a query that we indeed get the result added to the sandbox connection back
		// this also checks that the query reaches the primary tablet and not the replica
		res, err := tg.Execute(ctx, nil, target, "query", nil, 0, 0, nil)
		require.NoError(t, err)
		require.Equal(t, res, sqlResult1)

		// get the primary and replica tablet from the fake health check
		tablets := hc.GetAllTablets()
		var primaryTablet *topodatapb.Tablet
		var replicaTablet *topodatapb.Tablet

		for _, tablet := range tablets {
			if tablet.Type == topodatapb.TabletType_PRIMARY {
				primaryTablet = tablet
			} else {
				replicaTablet = tablet
			}
		}
		require.NotNil(t, primaryTablet)
		require.NotNil(t, replicaTablet)

		// broadcast its state initially
		hc.Broadcast(primaryTablet)
		// set the serving type for the primary tablet false and broadcast it so that the buffering code registers this change
		hc.SetServing(primaryTablet, false)
		// We call the broadcast twice to ensure that the change has been processed by the keyspace event watcher.
		// The second broadcast call is blocking until the first one has been processed.
		hc.Broadcast(primaryTablet)
		hc.Broadcast(primaryTablet)

		require.Empty(t, tg.hc.GetHealthyTabletStats(target), "GetHealthyTabletStats has tablets even though it shouldn't")
		_, shouldStartBuffering := tg.kev.ShouldStartBufferingForTarget(ctx, target)
		require.True(t, shouldStartBuffering)

		// add a result to the sandbox connection of the new primary
		sbcReplica.SetResults([]*sqltypes.Result{sqlResult1})

		// execute the query in a go routine since it should be buffered, and check that it eventually succeed
		done := make(chan struct{}, 1)
		go func() {
			res, err = tg.Execute(ctx, nil, target, "query", nil, 0, 0, nil)
			done <- struct{}{}
		}()

		// set the serving type for the new primary tablet true and broadcast it so that the buffering code registers this change
		// this should stop the buffering and the query executed in the go routine should work. This should be done with some delay so
		// that we know that the query was buffered
		time.Sleep(1 * time.Second)
		// change the tablets types to simulate a PRS.
		hc.SetTabletType(primaryTablet, topodatapb.TabletType_REPLICA)
		hc.Broadcast(primaryTablet)
		hc.SetTabletType(replicaTablet, topodatapb.TabletType_PRIMARY)
		hc.SetPrimaryTimestamp(replicaTablet, 100) // We set a higher timestamp than before to simulate a PRS.
		hc.SetServing(replicaTablet, true)
		hc.Broadcast(replicaTablet)

		timeout := time.After(1 * time.Minute)
	outer:
		for {
			select {
			case <-timeout:
				require.Fail(t, "timed out - could not verify the new primary")
			case <-time.After(10 * time.Millisecond):
				newPrimary, shouldBuffer := tg.kev.ShouldStartBufferingForTarget(ctx, target)
				if newPrimary != nil && newPrimary.Uid == replicaTablet.Alias.Uid && !shouldBuffer {
					break outer
				}
			}
		}

		// wait for the query to execute before checking for results
		select {
		case <-done:
			require.NoError(t, err)
			require.Equal(t, sqlResult1, res)
		case <-time.After(15 * time.Second):
			require.Fail(t, "timed out waiting for query to execute")
		}
	})
}

// TestGatewayBufferedQueryRetriesSamePrimary covers an in-flight query when a failed reparent restores the same primary.
func TestGatewayBufferedQueryRetriesSamePrimary(t *testing.T) {
	testcases := []struct {
		name  string
		query func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error
		calls func(sbc *sandboxconn.SandboxConn) int64
	}{{
		name: "Execute",
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
			_, err := tg.Execute(ctx, nil, target, "select 1", nil, 0, 0, nil)
			return err
		},
		calls: func(sbc *sandboxconn.SandboxConn) int64 { return sbc.ExecCount.Load() },
	}, {
		name: "BeginExecute",
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
			_, _, err := tg.BeginExecute(ctx, nil, target, nil, "select 1", nil, 0, nil)
			return err
		},
		calls: func(sbc *sandboxconn.SandboxConn) int64 { return sbc.BeginCount.Load() },
	}, {
		name: "BeginStreamExecute",
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
			_, err := tg.BeginStreamExecute(ctx, nil, target, nil, "select 1", nil, 0, nil, func(*sqltypes.Result) error { return nil })
			return err
		},
		calls: func(sbc *sandboxconn.SandboxConn) int64 { return sbc.BeginCount.Load() },
	}}

	for _, tc := range testcases {
		// The primary refuses the query with ShuttingDown while it drains and with NotServing after that.
		for _, refusal := range []string{vterrors.ShuttingDown, vterrors.NotServing} {
			t.Run(tc.name+"/"+refusal, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					buffer.SetBufferingModeInTestingEnv(true)
					t.Cleanup(func() { buffer.SetBufferingModeInTestingEnv(false) })

					ctx := utils.LeakCheckContext(t)
					hc := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth))
					tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
					t.Cleanup(func() { tg.Close(ctx) })

					// The keyspace is consistent only after both shards have a serving primary.
					sbc := hc.AddTestTablet("cell", "1.1.1.1", 1001, "ks1", "-80", topodatapb.TabletType_PRIMARY, true, 10, nil)
					hc.AddTestTablet("cell", "1.1.1.2", 1002, "ks1", "80-", topodatapb.TabletType_PRIMARY, true, 10, nil)
					hc.BroadcastAll()
					require.NoError(t, tg.kev.WaitForConsistentKeyspaces(ctx, []string{"ks1"}))
					synctest.Wait()

					sbc.EphemeralShardErr = vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, refusal)
					target := &querypb.Target{Keyspace: "ks1", Shard: "-80", TabletType: topodatapb.TabletType_PRIMARY}
					done := make(chan error, 1)
					go func() {
						done <- tc.query(ctx, tg, target)
					}()
					synctest.Wait()
					require.EqualValues(t, 1, tc.calls(sbc))
					require.Empty(t, done, "the query should be buffered")

					primary := sbc.Tablet()
					hc.SetServing(primary, false)
					hc.Broadcast(primary)
					hc.SetServing(primary, true)
					hc.Broadcast(primary)

					require.NoError(t, <-done)
					require.EqualValues(t, 2, tc.calls(sbc))
				})
			})
		}
	}
}

// lateErrorConn is a tablet connection that fails a call only after the tablet has processed it. Like the gRPC client,
// it returns no IDs for a stream that fails in the callback, because the tablet sends them after the results.
type lateErrorConn struct {
	*sandboxconn.SandboxConn
	// lateErrs delivers the error of each processed call. A closed channel lets the calls succeed.
	lateErrs chan error
	// onlyReservedID selects the ID that reserveBeginState keeps.
	onlyReservedID bool
}

func (c *lateErrorConn) lateError(err error) error {
	if lateErr := <-c.lateErrs; lateErr != nil {
		return lateErr
	}
	return err
}

// reserveBeginState keeps one of the two IDs, so that a test case covers the check of each ID on its own. A tablet
// normally returns only the transaction ID for these calls.
func (c *lateErrorConn) reserveBeginState(state queryservice.ReservedTransactionState) queryservice.ReservedTransactionState {
	if c.onlyReservedID {
		state.TransactionID = 0
	} else {
		state.ReservedID = 0
	}
	return state
}

func (c *lateErrorConn) Execute(ctx context.Context, session queryservice.Session, target *querypb.Target, query string, bindVars map[string]*querypb.BindVariable, transactionID, reservedID int64, options *querypb.ExecuteOptions) (*sqltypes.Result, error) {
	qr, err := c.SandboxConn.Execute(ctx, session, target, query, bindVars, transactionID, reservedID, options)
	return qr, c.lateError(err)
}

func (c *lateErrorConn) BeginExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, query string, bindVars map[string]*querypb.BindVariable, reservedID int64, options *querypb.ExecuteOptions) (queryservice.TransactionState, *sqltypes.Result, error) {
	state, qr, err := c.SandboxConn.BeginExecute(ctx, session, target, preQueries, query, bindVars, reservedID, options)
	return state, qr, c.lateError(err)
}

func (c *lateErrorConn) BeginStreamExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, query string, bindVars map[string]*querypb.BindVariable, reservedID int64, options *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.TransactionState, error) {
	state, err := c.SandboxConn.BeginStreamExecute(ctx, session, target, preQueries, query, bindVars, reservedID, options, callback)
	if err != nil {
		state = queryservice.TransactionState{}
	}
	return state, c.lateError(err)
}

func (c *lateErrorConn) ReserveExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, sql string, bindVars map[string]*querypb.BindVariable, transactionID int64, options *querypb.ExecuteOptions) (queryservice.ReservedState, *sqltypes.Result, error) {
	state, qr, err := c.SandboxConn.ReserveExecute(ctx, session, target, preQueries, sql, bindVars, transactionID, options)
	return state, qr, c.lateError(err)
}

func (c *lateErrorConn) ReserveStreamExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, sql string, bindVars map[string]*querypb.BindVariable, transactionID int64, options *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.ReservedState, error) {
	state, err := c.SandboxConn.ReserveStreamExecute(ctx, session, target, preQueries, sql, bindVars, transactionID, options, callback)
	if err != nil {
		state = queryservice.ReservedState{}
	}
	return state, c.lateError(err)
}

func (c *lateErrorConn) ReserveBeginExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, postBeginQueries []string, sql string, bindVars map[string]*querypb.BindVariable, options *querypb.ExecuteOptions) (queryservice.ReservedTransactionState, *sqltypes.Result, error) {
	state, qr, err := c.SandboxConn.ReserveBeginExecute(ctx, session, target, preQueries, postBeginQueries, sql, bindVars, options)
	return c.reserveBeginState(state), qr, c.lateError(err)
}

func (c *lateErrorConn) ReserveBeginStreamExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, postBeginQueries []string, sql string, bindVars map[string]*querypb.BindVariable, options *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.ReservedTransactionState, error) {
	state, err := c.SandboxConn.ReserveBeginStreamExecute(ctx, session, target, preQueries, postBeginQueries, sql, bindVars, options, callback)
	if err != nil {
		state = queryservice.ReservedTransactionState{}
	}
	return c.reserveBeginState(state), c.lateError(err)
}

// TestGatewayBufferedQuerySkipsPrimaryThatRanIt verifies that buffering does not send a query again to a primary
// that may have run it, or that opened a transaction or a reserved connection for it, when that primary returns to service.
func TestGatewayBufferedQuerySkipsPrimaryThatRanIt(t *testing.T) {
	const query = "update t set a = a + 1"
	callback := func(*sqltypes.Result) error { return nil }
	execute := func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (state queryservice.ReservedTransactionState, err error) {
		_, err = tg.Execute(ctx, nil, target, query, nil, 0, 0, nil)
		return state, err
	}
	beginExecute := func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
		state, _, err := tg.BeginExecute(ctx, nil, target, nil, query, nil, 0, nil)
		return queryservice.ReservedTransactionState{TransactionID: state.TransactionID}, err
	}
	reserveBeginExecute := func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
		state, _, err := tg.ReserveBeginExecute(ctx, nil, target, nil, nil, query, nil, nil)
		return state, err
	}
	reserveBeginStreamExecute := func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
		return tg.ReserveBeginStreamExecute(ctx, nil, target, nil, nil, query, nil, nil, callback)
	}
	refusal := vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, vterrors.ShuttingDown)
	// A streaming join runs the query of its other side in the callback, so it can return the refusal of another shard.
	refusedCallback := func(*sqltypes.Result) error { return refusal }

	testcases := []struct {
		name string
		// lostPrimary marks the primary as not serving before the query fails.
		lostPrimary bool
		// lateErr is nil if the callback of the query returns the error.
		lateErr error
		// onlyReservedID makes the tablet return no transaction ID.
		onlyReservedID bool
		query          func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error)
		wantTxID       int64
		wantReservedID int64
	}{{
		name:        "connection lost after an autocommit DML",
		lostPrimary: true,
		lateErr:     vterrors.New(vtrpcpb.Code_UNAVAILABLE, "error reading from server: EOF"),
		query:       execute,
	}, {
		name:     "denied table after the transaction started",
		lateErr:  vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, buffer.ClusterEventMoveTables+": enforce denied tables"),
		query:    beginExecute,
		wantTxID: 1,
	}, {
		name: "read-only error that quotes the text of a refusal",
		lateErr: vterrors.Errorf(vtrpcpb.Code_CLUSTER_EVENT, "The MySQL server is running with the --read-only option so it cannot execute this statement (errno 1290) (sqlstate HY000): Sql: %q, BindVars: {v: %q}",
			"update t set a = :v", `type:VARCHAR value:"`+vterrors.ShuttingDown+`"`),
		query: execute,
	}, {
		name:        "connection lost with an error that ends with the text of a refusal",
		lostPrimary: true,
		lateErr:     vterrors.New(vtrpcpb.Code_UNAVAILABLE, "error reading from server: "+vterrors.ShuttingDown),
		query:       execute,
	}, {
		name:     "BeginExecute refused after the transaction started",
		lateErr:  refusal,
		query:    beginExecute,
		wantTxID: 1,
	}, {
		name:    "BeginStreamExecute refused after the transaction started",
		lateErr: refusal,
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
			state, err := tg.BeginStreamExecute(ctx, nil, target, nil, query, nil, 0, nil, callback)
			return queryservice.ReservedTransactionState{TransactionID: state.TransactionID}, err
		},
		wantTxID: 1,
	}, {
		name:    "ReserveExecute refused after the connection was reserved",
		lateErr: refusal,
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
			state, _, err := tg.ReserveExecute(ctx, nil, target, nil, query, nil, 0, nil)
			return queryservice.ReservedTransactionState{ReservedID: state.ReservedID}, err
		},
		wantReservedID: 1,
	}, {
		name:    "ReserveStreamExecute refused after the connection was reserved",
		lateErr: refusal,
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
			state, err := tg.ReserveStreamExecute(ctx, nil, target, nil, query, nil, 0, nil, callback)
			return queryservice.ReservedTransactionState{ReservedID: state.ReservedID}, err
		},
		wantReservedID: 1,
	}, {
		name:     "ReserveBeginExecute refused after the transaction started",
		lateErr:  refusal,
		query:    reserveBeginExecute,
		wantTxID: 1,
	}, {
		name:           "ReserveBeginExecute refused with only the ID of the reserved connection",
		lateErr:        refusal,
		onlyReservedID: true,
		query:          reserveBeginExecute,
		wantReservedID: 1,
	}, {
		name:     "ReserveBeginStreamExecute refused after the transaction started",
		lateErr:  refusal,
		query:    reserveBeginStreamExecute,
		wantTxID: 1,
	}, {
		name:           "ReserveBeginStreamExecute refused with only the ID of the reserved connection",
		lateErr:        refusal,
		onlyReservedID: true,
		query:          reserveBeginStreamExecute,
		wantReservedID: 1,
	}, {
		name: "BeginStreamExecute refused after the first result",
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
			state, err := tg.BeginStreamExecute(ctx, nil, target, nil, query, nil, 0, nil, refusedCallback)
			return queryservice.ReservedTransactionState{TransactionID: state.TransactionID}, err
		},
	}, {
		name: "ReserveStreamExecute refused after the first result",
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
			state, err := tg.ReserveStreamExecute(ctx, nil, target, nil, query, nil, 0, nil, refusedCallback)
			return queryservice.ReservedTransactionState{ReservedID: state.ReservedID}, err
		},
	}, {
		name: "ReserveBeginStreamExecute refused after the first result",
		query: func(ctx context.Context, tg *TabletGateway, target *querypb.Target) (queryservice.ReservedTransactionState, error) {
			return tg.ReserveBeginStreamExecute(ctx, nil, target, nil, nil, query, nil, nil, refusedCallback)
		},
	}}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				buffer.SetBufferingModeInTestingEnv(true)
				t.Cleanup(func() { buffer.SetBufferingModeInTestingEnv(false) })

				ctx := utils.LeakCheckContext(t)
				hc := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth))
				tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
				t.Cleanup(func() { tg.Close(ctx) })

				conn := &lateErrorConn{lateErrs: make(chan error), onlyReservedID: tc.onlyReservedID}
				hc.AddFakeTablet("cell", "1.1.1.1", 1001, "ks1", "-80", topodatapb.TabletType_PRIMARY, true, 10, nil, func(tablet *topodatapb.Tablet) queryservice.QueryService {
					conn.SandboxConn = sandboxconn.NewSandboxConn(tablet)
					return conn
				})
				// The keyspace is consistent only after both shards have a serving primary.
				hc.AddTestTablet("cell", "1.1.1.2", 1002, "ks1", "80-", topodatapb.TabletType_PRIMARY, true, 10, nil)
				hc.BroadcastAll()
				require.NoError(t, tg.kev.WaitForConsistentKeyspaces(ctx, []string{"ks1"}))
				synctest.Wait()

				if tc.lateErr != nil {
					// A stream gets this error before its first result.
					conn.SetResults([]*sqltypes.Result{})
				}

				target := &querypb.Target{Keyspace: "ks1", Shard: "-80", TabletType: topodatapb.TabletType_PRIMARY}
				var state queryservice.ReservedTransactionState
				done := make(chan error, 1)
				go func() {
					var err error
					state, err = tc.query(ctx, tg, target)
					done <- err
				}()
				synctest.Wait()
				require.EqualValues(t, 1, conn.ExecCount.Load())

				primary := conn.Tablet()
				if tc.lostPrimary {
					hc.SetServing(primary, false)
					hc.Broadcast(primary)
					synctest.Wait()
				}
				conn.lateErrs <- tc.lateErr
				close(conn.lateErrs)
				synctest.Wait()
				require.Empty(t, done, "the query should be buffered")

				hc.SetServing(primary, false)
				hc.Broadcast(primary)
				hc.SetServing(primary, true)
				hc.Broadcast(primary)

				err := <-done
				assert.EqualValues(t, 1, conn.ExecCount.Load(), "the primary should get the query only once")
				assert.Equal(t, tc.wantTxID, state.TransactionID, "the caller should get the open transaction")
				assert.Equal(t, tc.wantReservedID, state.ReservedID, "the caller should get the reserved connection")
				require.Error(t, err)
			})
		})
	}
}

// TestInconsistentStateDetectedBuffering simulates the case where we have used up all our buffering retries and in the
// last attempt we are in an inconsistent state. Meaning that we initially thought that there are no available tablets
// but after a moment the primary is found to be serving.
// This is inconsistent and we want to fail properly. This scenario used to panic since no error and no results were
// returned.
func TestInconsistentStateDetectedBuffering(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	buffer.SetBufferingModeInTestingEnv(true)
	defer func() {
		buffer.SetBufferingModeInTestingEnv(false)
	}()

	keyspace := "ks1"
	shard := "-80"
	tabletType := topodatapb.TabletType_PRIMARY
	host := "1.1.1.1"
	port := int32(1001)
	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      shard,
		TabletType: tabletType,
	}

	ts := &econtext.FakeTopoServer{}
	// create a new fake health check. We want to check the buffering code which uses Subscribe, so we must also pass a channel
	hc := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth))
	// create a new tablet gateway
	tg := NewTabletGateway(ctx, hc, ts, "cell")
	defer tg.Close(ctx)

	tg.retryCount = 0

	// add a primary tablet which is serving
	sbc := hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)

	// add a result to the sandbox connection
	sqlResult1 := &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name:    "col1",
			Type:    sqltypes.VarChar,
			Charset: uint32(collations.MySQL8().DefaultConnectionCharset()),
		}},
		RowsAffected: 1,
		Rows: [][]sqltypes.Value{{
			sqltypes.MakeTrusted(sqltypes.VarChar, []byte("bb")),
		}},
	}
	sbc.SetResults([]*sqltypes.Result{sqlResult1})

	// get the primary and replica tablet from the fake health check
	tablets := hc.GetAllTablets()
	var primaryTablet *topodatapb.Tablet

	for _, tablet := range tablets {
		if tablet.Type == topodatapb.TabletType_PRIMARY {
			primaryTablet = tablet
		}
	}
	require.NotNil(t, primaryTablet)
	hc.SetServing(primaryTablet, true)
	hc.Broadcast(primaryTablet)
	hc.SetServing(primaryTablet, false)

	var res *sqltypes.Result
	var err error
	done := make(chan struct{}, 1)
	go func() {
		res, err = tg.Execute(ctx, nil, target, "query", nil, 0, 0, nil)
		done <- struct{}{}
	}()

	select {
	case <-done:
		require.Nil(t, res)
		require.Error(t, err)
		// depending on whether the health check ticks before or after the buffering code, we might get different errors
		require.Truef(t,
			err.Error() == "target: ks1.-80.primary: inconsistent state detected, primary is serving but initially found no available tablet" ||
				err.Error() == "target: ks1.-80.primary: no healthy tablet available for 'keyspace:\"ks1\" shard:\"-80\" tablet_type:PRIMARY'",
			"unexpected error: %v", err)
	case <-time.After(15 * time.Second):
		require.Fail(t, "timed out waiting for query to execute")
	}
}
