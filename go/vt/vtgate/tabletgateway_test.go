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
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/vttablet/queryservice"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/discovery"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

func TestTabletGatewayExecute(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	testTabletGatewayGeneric(t, ctx, func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
		_, err := tg.Execute(ctx, nil, target, "query", nil, 0, 0, nil)
		return err
	},
		func(t *testing.T, sc *sandboxconn.SandboxConn, want int64) {
			assert.Equal(t, want, sc.ExecCount.Load())
		})
	testTabletGatewayTransact(t, ctx, func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
		_, err := tg.Execute(ctx, nil, target, "query", nil, 1, 0, nil)
		return err
	})
}

func TestTabletGatewayExecuteStream(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	testTabletGatewayGeneric(t, ctx, func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
		err := tg.StreamExecute(ctx, nil, target, "query", nil, 0, 0, nil, func(qr *sqltypes.Result) error {
			return nil
		})
		return err
	},
		func(t *testing.T, sc *sandboxconn.SandboxConn, want int64) {
			assert.Equal(t, want, sc.ExecCount.Load())
		})
}

func TestTabletGatewayBegin(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	testTabletGatewayGeneric(t, ctx, func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
		_, err := tg.Begin(ctx, nil, target, nil)
		return err
	},
		func(t *testing.T, sc *sandboxconn.SandboxConn, want int64) {
			assert.Equal(t, want, sc.BeginCount.Load())
		})
}

func TestTabletGatewayCommit(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	testTabletGatewayTransact(t, ctx, func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
		_, err := tg.Commit(ctx, target, 1)
		return err
	})
}

func TestTabletGatewayRollback(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	testTabletGatewayTransact(t, ctx, func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
		_, err := tg.Rollback(ctx, target, 1)
		return err
	})
}

func TestTabletGatewayBeginExecute(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	testTabletGatewayGeneric(t, ctx, func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error {
		_, _, err := tg.BeginExecute(ctx, nil, target, nil, "query", nil, 0, nil)
		return err
	},
		func(t *testing.T, sc *sandboxconn.SandboxConn, want int64) {
			t.Helper()
			assert.Equal(t, want, sc.BeginCount.Load())
		})
}

func TestTabletGatewayShuffleTablets(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	hc := discovery.NewFakeHealthCheck(nil)
	ts := &econtext.FakeTopoServer{}
	tg := NewTabletGateway(ctx, hc, ts, "local")
	defer tg.Close(ctx)

	ts1 := &discovery.TabletHealth{
		Tablet:  topo.NewTablet(1, "cell1", "host1"),
		Target:  &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving: true,
		Stats:   &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}

	ts2 := &discovery.TabletHealth{
		Tablet:  topo.NewTablet(2, "cell1", "host2"),
		Target:  &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving: true,
		Stats:   &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}

	ts3 := &discovery.TabletHealth{
		Tablet:  topo.NewTablet(3, "cell2", "host3"),
		Target:  &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving: true,
		Stats:   &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}

	ts4 := &discovery.TabletHealth{
		Tablet:  topo.NewTablet(4, "cell2", "host4"),
		Target:  &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving: true,
		Stats:   &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}

	sameCellTablets := []*discovery.TabletHealth{ts1, ts2}
	diffCellTablets := []*discovery.TabletHealth{ts3, ts4}
	mixedTablets := []*discovery.TabletHealth{ts1, ts2, ts3, ts4}
	// repeat shuffling 10 times and every time the same cell tablets should be in the front
	for range 10 {
		tg.shuffleTablets("cell1", sameCellTablets)
		assert.Len(t, sameCellTablets, 2, "Wrong number of TabletHealth")
		assert.Equal(t, "cell1", sameCellTablets[0].Tablet.Alias.Cell, "Wrong tablet cell")
		assert.Equal(t, "cell1", sameCellTablets[1].Tablet.Alias.Cell, "Wrong tablet cell")

		tg.shuffleTablets("cell1", diffCellTablets)
		assert.Len(t, diffCellTablets, 2, "should shuffle in only diff cell tablets")
		assert.Contains(t, diffCellTablets, ts3, "diffCellTablets should contain %v", ts3)
		assert.Contains(t, diffCellTablets, ts4, "diffCellTablets should contain %v", ts4)

		tg.shuffleTablets("cell1", mixedTablets)
		assert.Len(t, mixedTablets, 4, "should have 4 tablets, got %+v", mixedTablets)

		assert.Contains(t, mixedTablets[0:2], ts1, "should have same cell tablets in the front, got %+v", mixedTablets)
		assert.Contains(t, mixedTablets[0:2], ts2, "should have same cell tablets in the front, got %+v", mixedTablets)

		assert.Contains(t, mixedTablets[2:4], ts3, "should have diff cell tablets in the rear, got %+v", mixedTablets)
		assert.Contains(t, mixedTablets[2:4], ts4, "should have diff cell tablets in the rear, got %+v", mixedTablets)
	}
}

func TestTabletGatewayReplicaTransactionError(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	keyspace := "ks"
	shard := "0"
	// transactions on REPLICA are not allowed from tabletgateway
	// they have to be executed directly on tabletserver
	tabletType := topodatapb.TabletType_REPLICA
	host := "1.1.1.1"
	port := int32(1001)
	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      shard,
		TabletType: tabletType,
	}
	hc := discovery.NewFakeHealthCheck(nil)
	ts := &econtext.FakeTopoServer{}
	tg := NewTabletGateway(ctx, hc, ts, "cell")
	defer tg.Close(ctx)

	_ = hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
	_, err := tg.Execute(ctx, nil, target, "query", nil, 1, 0, nil)
	verifyContainsError(t, err, "query service can only be used for non-transactional queries on replicas", vtrpcpb.Code_INTERNAL)
}

func testTabletGatewayGeneric(t *testing.T, ctx context.Context, f func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error, verifyExpectedCount func(t *testing.T, sc *sandboxconn.SandboxConn, want int64)) {
	t.Helper()
	testTabletGatewayGenericHelper(t, ctx, f, verifyExpectedCount)

	// test again with the balancer enabled assuming vtgates in both cells where there
	// are tablets, so that it will still route to the local cell always, but this way
	// it will test both implementations of skipping invalid tablets for retry
	balancerEnabled = true
	balancerVtgateCells = []string{"cell", "cell2"}
	testTabletGatewayGenericHelper(t, ctx, f, verifyExpectedCount)
	balancerEnabled = false
}

func testTabletGatewayGenericHelper(t *testing.T, ctx context.Context, f func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error, verifyExpectedCount func(t *testing.T, sc *sandboxconn.SandboxConn, want int64)) {
	t.Helper()
	keyspace := "ks"
	shard := "0"
	tabletType := topodatapb.TabletType_REPLICA
	host := "1.1.1.1"
	port := int32(1001)
	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      shard,
		TabletType: tabletType,
	}
	hc := discovery.NewFakeHealthCheck(nil)
	ts := &econtext.FakeTopoServer{}
	tg := NewTabletGateway(ctx, hc, ts, "cell")
	defer tg.Close(ctx)
	// no tablet
	want := []string{"target: ks.0.replica", `no healthy tablet available for 'keyspace:"ks" shard:"0" tablet_type:REPLICA`}
	err := f(ctx, tg, target)
	verifyShardErrors(t, err, want, vtrpcpb.Code_UNAVAILABLE)

	// tablet with error
	hc.Reset()
	hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, false, 10, errors.New("no connection"))
	err = f(ctx, tg, target)
	verifyShardErrors(t, err, want, vtrpcpb.Code_UNAVAILABLE)

	// tablet without connection
	hc.Reset()
	_ = hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, false, 10, nil).Tablet()
	err = f(ctx, tg, target)
	verifyShardErrors(t, err, want, vtrpcpb.Code_UNAVAILABLE)

	// retry error
	hc.Reset()
	sc1 := hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
	sc2 := hc.AddTestTablet("cell", host, port+1, keyspace, shard, tabletType, true, 10, nil)
	sc1.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 1
	sc2.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 1
	err = f(ctx, tg, target)
	verifyContainsError(t, err, "target: ks.0.replica", vtrpcpb.Code_FAILED_PRECONDITION)
	verifyExpectedCount(t, sc1, 1)
	verifyExpectedCount(t, sc2, 1)

	// fatal error
	hc.Reset()
	sc1 = hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
	sc2 = hc.AddTestTablet("cell2", host, port+1, keyspace, shard, tabletType, true, 10, nil)
	sc1.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 1
	sc2.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 1
	err = f(ctx, tg, target)
	verifyContainsError(t, err, "target: ks.0.replica", vtrpcpb.Code_FAILED_PRECONDITION)
	verifyExpectedCount(t, sc1, 1)
	verifyExpectedCount(t, sc2, 1)

	// server error - no retry
	hc.Reset()
	sc1 = hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
	sc2 = hc.AddTestTablet("cell2", host, port+1, keyspace, shard, tabletType, true, 10, nil)
	sc1.MustFailCodes[vtrpcpb.Code_INVALID_ARGUMENT] = 1
	err = f(ctx, tg, target)
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
	verifyExpectedCount(t, sc1, 1)
	verifyExpectedCount(t, sc2, 0)

	// no failure
	hc.Reset()
	sc1 = hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
	sc2 = hc.AddTestTablet("cell2", host, port, keyspace, shard, tabletType, true, 10, nil)
	err = f(ctx, tg, target)
	require.NoError(t, err)
	verifyExpectedCount(t, sc1, 0)
	verifyExpectedCount(t, sc2, 1)

	// retry successful to other cell
	hc.Reset()
	sc1 = hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
	sc2 = hc.AddTestTablet("cell2", host, port+1, keyspace, shard, tabletType, true, 10, nil)
	sc1.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 1
	err = f(ctx, tg, target)
	require.NoError(t, err)
	verifyExpectedCount(t, sc1, 1)
	verifyExpectedCount(t, sc2, 1)
}

func testTabletGatewayTransact(t *testing.T, ctx context.Context, f func(ctx context.Context, tg *TabletGateway, target *querypb.Target) error) {
	t.Helper()

	keyspace := "ks"
	shard := "0"
	// test with PRIMARY because replica transactions don't use gateway's queryservice
	// they are executed directly on tabletserver
	tabletType := topodatapb.TabletType_PRIMARY
	host := "1.1.1.1"
	port := int32(1001)
	target := &querypb.Target{
		Keyspace:   keyspace,
		Shard:      shard,
		TabletType: tabletType,
	}
	hc := discovery.NewFakeHealthCheck(nil)
	ts := &econtext.FakeTopoServer{}
	tg := NewTabletGateway(ctx, hc, ts, "cell")
	defer tg.Close(ctx)

	// retry error - no retry
	sc1 := hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
	sc2 := hc.AddTestTablet("cell", host, port+1, keyspace, shard, tabletType, true, 10, nil)
	sc1.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 1
	sc2.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 1

	err := f(ctx, tg, target)
	verifyContainsError(t, err, "target: ks.0.primary", vtrpcpb.Code_FAILED_PRECONDITION)

	// server error - no retry
	hc.Reset()
	sc1 = hc.AddTestTablet("cell", host, port, keyspace, shard, tabletType, true, 10, nil)
	sc1.MustFailCodes[vtrpcpb.Code_INVALID_ARGUMENT] = 1
	err = f(ctx, tg, target)
	verifyContainsError(t, err, "target: ks.0.primary", vtrpcpb.Code_INVALID_ARGUMENT)
}

func verifyContainsError(t *testing.T, err error, wantErr string, wantCode vtrpcpb.Code) {
	require.Error(t, err)
	assert.Contains(t, err.Error(), wantErr, "wanted error: \n%s\n, got error: \n%v\n", wantErr, err)
	if code := vterrors.Code(err); code != wantCode {
		assert.Failf(t, "", "wanted error code: %v, got: %v", wantCode, code)
	}
}

func verifyShardErrors(t *testing.T, err error, wantErrors []string, wantCode vtrpcpb.Code) {
	require.Error(t, err)
	for _, wantErr := range wantErrors {
		require.Contains(t, err.Error(), wantErr, "wanted error: \n%s\n, got error: \n%v\n", wantErr, err)
	}
	require.Equal(t, wantCode, vterrors.Code(err), "wanted error code: %s, got: %v", wantCode, vterrors.Code(err))
}

// TestWithRetry tests the functionality of withRetry function in different circumstances.
func TestWithRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	tg := NewTabletGateway(ctx, discovery.NewFakeHealthCheck(nil), &econtext.FakeTopoServer{}, "cell")
	tg.kev = discovery.NewKeyspaceEventWatcher(ctx, tg.srvTopoServer, tg.hc, tg.localCell, false)
	defer func() {
		cancel()
		tg.Close(ctx)
	}()

	testcases := []struct {
		name          string
		target        *querypb.Target
		inTransaction bool
		inner         func(ctx context.Context, target *querypb.Target, conn queryservice.QueryService) (bool, error)
		expectedErr   string
	}{
		{
			name: "Transaction on a replica",
			target: &querypb.Target{
				Keyspace:   "ks",
				Shard:      "0",
				TabletType: topodatapb.TabletType_REPLICA,
			},
			inTransaction: true,
			inner: func(ctx context.Context, target *querypb.Target, conn queryservice.QueryService) (bool, error) {
				return false, nil
			},
			expectedErr: "tabletGateway's query service can only be used for non-transactional queries on replicas",
		}, {
			name: "No replica tablets available",
			target: &querypb.Target{
				Keyspace:   "ks",
				Shard:      "0",
				TabletType: topodatapb.TabletType_REPLICA,
			},
			inTransaction: false,
			inner: func(ctx context.Context, target *querypb.Target, conn queryservice.QueryService) (bool, error) {
				return false, nil
			},
			expectedErr: `target: ks.0.replica: no healthy tablet available for 'keyspace:"ks" shard:"0" tablet_type:REPLICA'`,
		},
	}
	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			err := tg.withRetry(ctx, tt.target, nil, "", queryservice.WrapOpts{InTransaction: tt.inTransaction}, tt.inner)
			if tt.expectedErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.expectedErr)
			}
		})
	}
}

// TestGetStatsAggregatorDoesNotBlockOnGatewayLock verifies that recording
// per-query stats for a known target does not wait on gw.mu.
func TestGetStatsAggregatorDoesNotBlockOnGatewayLock(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	tg := NewTabletGateway(ctx, discovery.NewFakeHealthCheck(nil), &econtext.FakeTopoServer{}, "cell")
	defer tg.Close(ctx)

	target := &querypb.Target{Keyspace: "ks", Shard: "-80", TabletType: topodatapb.TabletType_REPLICA}
	aggr := tg.getStatsAggregator(target)
	require.NotNil(t, aggr)

	tg.mu.Lock()
	result := make(chan *TabletStatusAggregator, 1)
	go func() { result <- tg.getStatsAggregator(target) }()
	var got *TabletStatusAggregator
	// assert, not require: a failure must still reach Unlock below.
	returned := assert.Eventually(t, func() bool {
		select {
		case got = <-result:
			return true
		default:
			return false
		}
	}, 30*time.Second, time.Millisecond, "getStatsAggregator blocked while gw.mu was held")
	tg.mu.Unlock()

	require.True(t, returned)
	assert.Same(t, aggr, got)
	assert.Equal(t, "ks/-80/REPLICA", got.Name)
}

// targetRecordingConn records the target of every Execute it serves.
type targetRecordingConn struct {
	*sandboxconn.SandboxConn

	mu      sync.Mutex
	targets []*querypb.Target
}

func (c *targetRecordingConn) Execute(ctx context.Context, session queryservice.Session, target *querypb.Target, query string, bindVars map[string]*querypb.BindVariable, transactionID, reservedID int64, options *querypb.ExecuteOptions) (*sqltypes.Result, error) {
	c.mu.Lock()
	c.targets = append(c.targets, target.CloneVT())
	c.mu.Unlock()
	return c.SandboxConn.Execute(ctx, session, target, query, bindVars, transactionID, reservedID, options)
}

func (c *targetRecordingConn) recordedTargets() []*querypb.Target {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.targets)
}

func addTargetRecordingTablet(hc *discovery.FakeHealthCheck, port int32, tabletType topodatapb.TabletType, serving bool) *targetRecordingConn {
	var conn *targetRecordingConn
	hc.AddFakeTablet("cell", "1.1.1.1", port, "ks", "0", tabletType, serving, 10, nil, func(tablet *topodatapb.Tablet) queryservice.QueryService {
		conn = &targetRecordingConn{SandboxConn: sandboxconn.NewSandboxConn(tablet)}
		return conn
	})
	return conn
}

func TestTabletGatewayTabletTypePool(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	poolTarget := &querypb.Target{
		Keyspace:    "ks",
		Shard:       "0",
		TabletType:  topodatapb.TabletType_REPLICA,
		TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
	}

	// assertTargets checks that conn was only ever sent its own tablet type,
	// and never a pool.
	assertTargets := func(t *testing.T, conn *targetRecordingConn, tabletType topodatapb.TabletType) {
		t.Helper()
		for _, target := range conn.recordedTargets() {
			assert.Equal(t, tabletType, target.TabletType)
			assert.Empty(t, target.TabletTypes)
		}
	}

	t.Run("serves the pool from every tablet type in it", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
		defer tg.Close(ctx)

		replica := addTargetRecordingTablet(hc, 1001, topodatapb.TabletType_REPLICA, true)
		rdonly := addTargetRecordingTablet(hc, 1002, topodatapb.TabletType_RDONLY, true)
		primary := addTargetRecordingTablet(hc, 1003, topodatapb.TabletType_PRIMARY, true)

		for range 100 {
			_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
			require.NoError(t, err)
		}

		assert.Positive(t, replica.ExecCount.Load())
		assert.Positive(t, rdonly.ExecCount.Load())
		assert.Zero(t, primary.ExecCount.Load())
		assertTargets(t, replica, topodatapb.TabletType_REPLICA)
		assertTargets(t, rdonly, topodatapb.TabletType_RDONLY)
	})

	t.Run("serves the pool when only one tablet type is healthy", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
		defer tg.Close(ctx)

		replica := addTargetRecordingTablet(hc, 1001, topodatapb.TabletType_REPLICA, false)
		rdonly := addTargetRecordingTablet(hc, 1002, topodatapb.TabletType_RDONLY, true)

		for range 10 {
			_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
			require.NoError(t, err)
		}

		assert.Zero(t, replica.ExecCount.Load())
		assert.EqualValues(t, 10, rdonly.ExecCount.Load())
		assertTargets(t, rdonly, topodatapb.TabletType_RDONLY)
	})

	t.Run("limits the pool to the allowed tablet types", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
		defer tg.Close(ctx)

		replica := addTargetRecordingTablet(hc, 1001, topodatapb.TabletType_REPLICA, true)
		rdonly := addTargetRecordingTablet(hc, 1002, topodatapb.TabletType_RDONLY, true)

		discovery.AllowedTabletTypes = []topodatapb.TabletType{topodatapb.TabletType_RDONLY}
		defer func() { discovery.AllowedTabletTypes = nil }()

		for range 10 {
			_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
			require.NoError(t, err)
		}

		assert.Zero(t, replica.ExecCount.Load())
		assert.EqualValues(t, 10, rdonly.ExecCount.Load())
	})

	t.Run("fails when no tablet type in the pool is allowed", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
		defer tg.Close(ctx)

		addTargetRecordingTablet(hc, 1001, topodatapb.TabletType_REPLICA, true)

		discovery.AllowedTabletTypes = []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}
		defer func() { discovery.AllowedTabletTypes = nil }()

		_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
		require.ErrorContains(t, err, "requested tablet type replica,rdonly is not part of the allowed tablet types for this vtgate")
	})

	t.Run("filters replication lag across the whole pool", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
		defer tg.Close(ctx)

		// Two replicas a second behind, and two rdonly tablets half an hour
		// behind. The healthcheck keeps --min-number-serving-vttablets
		// tablets of each type, so on its own each type's list keeps both of
		// its tablets.
		var replicas, rdonlys []*targetRecordingConn
		for i := range int32(2) {
			replicas = append(replicas, addTargetRecordingTablet(hc, 1001+i, topodatapb.TabletType_REPLICA, true))
			rdonlys = append(rdonlys, addTargetRecordingTablet(hc, 2001+i, topodatapb.TabletType_RDONLY, true))
		}
		setLag := func(conn *targetRecordingConn, lag uint32) {
			th, err := hc.GetTabletHealthByAlias(conn.Tablet().Alias)
			require.NoError(t, err)
			th.Stats.ReplicationLagSeconds = lag
		}
		for i := range 2 {
			setLag(replicas[i], 1)
			setLag(rdonlys[i], 30*60)
		}

		for range 100 {
			_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
			require.NoError(t, err)
		}

		assert.EqualValues(t, 100, replicas[0].ExecCount.Load()+replicas[1].ExecCount.Load())
		assert.Zero(t, rdonlys[0].ExecCount.Load()+rdonlys[1].ExecCount.Load())
	})

	t.Run("records query stats under the serving tablet's own type", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
		defer tg.Close(ctx)

		addTargetRecordingTablet(hc, 1002, topodatapb.TabletType_RDONLY, true)

		_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
		require.NoError(t, err)

		_, ok := tg.statusAggregators.Load(statsAggregatorKey{keyspace: "ks", shard: "0", tabletType: topodatapb.TabletType_RDONLY})
		assert.True(t, ok)
		_, ok = tg.statusAggregators.Load(statsAggregatorKey{keyspace: "ks", shard: "0", tabletType: topodatapb.TabletType_REPLICA})
		assert.False(t, ok)
	})

	t.Run("reports the tablet type a call was sent with", func(t *testing.T) {
		hc := discovery.NewFakeHealthCheck(nil)
		tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
		defer tg.Close(ctx)

		addTargetRecordingTablet(hc, 1002, topodatapb.TabletType_RDONLY, true)
		callback := func(*sqltypes.Result) error { return nil }

		txState, _, err := tg.BeginExecute(ctx, nil, poolTarget, nil, "query", nil, 0, nil)
		require.NoError(t, err)
		assert.Equal(t, topodatapb.TabletType_RDONLY, txState.TabletType)
		txState, err = tg.BeginStreamExecute(ctx, nil, poolTarget, nil, "query", nil, 0, nil, callback)
		require.NoError(t, err)
		assert.Equal(t, topodatapb.TabletType_RDONLY, txState.TabletType)

		reservedState, _, err := tg.ReserveExecute(ctx, nil, poolTarget, nil, "query", nil, 0, nil)
		require.NoError(t, err)
		assert.Equal(t, topodatapb.TabletType_RDONLY, reservedState.TabletType)
		reservedState, err = tg.ReserveStreamExecute(ctx, nil, poolTarget, nil, "query", nil, 0, nil, callback)
		require.NoError(t, err)
		assert.Equal(t, topodatapb.TabletType_RDONLY, reservedState.TabletType)

		reservedTxState, _, err := tg.ReserveBeginExecute(ctx, nil, poolTarget, nil, nil, "query", nil, nil)
		require.NoError(t, err)
		assert.Equal(t, topodatapb.TabletType_RDONLY, reservedTxState.TabletType)
		reservedTxState, err = tg.ReserveBeginStreamExecute(ctx, nil, poolTarget, nil, nil, "query", nil, nil, callback)
		require.NoError(t, err)
		assert.Equal(t, topodatapb.TabletType_RDONLY, reservedTxState.TabletType)
	})
}

// changingTypeHealthCheck lists a tablet under a second tablet type, as the
// healthcheck does when the tablet changes type between two reads.
type changingTypeHealthCheck struct {
	*discovery.FakeHealthCheck
	also    map[topodatapb.TabletType]*discovery.TabletHealth
	current *discovery.TabletHealth
}

func (hc *changingTypeHealthCheck) GetHealthyTabletStats(target *querypb.Target) []*discovery.TabletHealth {
	tablets := hc.FakeHealthCheck.GetHealthyTabletStats(target)
	if th, ok := hc.also[target.TabletType]; ok {
		tablets = append(tablets, th)
	}
	return tablets
}

func (hc *changingTypeHealthCheck) GetTabletHealthByAlias(alias *topodatapb.TabletAlias) (*discovery.TabletHealth, error) {
	if hc.current != nil && topoproto.TabletAliasEqual(alias, hc.current.Tablet.Alias) {
		return hc.current, nil
	}
	return hc.FakeHealthCheck.GetTabletHealthByAlias(alias)
}

// A tablet that changes type while the gateway reads a pool's tablets is
// listed under both types. The gateway keeps it once, with the type of its
// current health, whichever list it was read from last.
func TestTabletGatewayTabletTypePoolTabletChangesType(t *testing.T) {
	for _, tc := range []struct {
		name     string
		from, to topodatapb.TabletType
	}{
		{"replica to rdonly", topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
		{"rdonly to replica", topodatapb.TabletType_RDONLY, topodatapb.TabletType_REPLICA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := utils.LeakCheckContext(t)
			fhc := discovery.NewFakeHealthCheck(nil)
			hc := &changingTypeHealthCheck{FakeHealthCheck: fhc}
			tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
			defer tg.Close(ctx)

			// The tablet changes type while the gateway reads the pool's
			// lists, so it is in its old type's list and its new type's.
			changing := addTargetRecordingTablet(fhc, 1001, tc.from, true)
			fromHealth := fhc.GetHealthyTabletStats(&querypb.Target{Keyspace: "ks", Shard: "0", TabletType: tc.from})
			require.Len(t, fromHealth, 1)
			changed := *fromHealth[0]
			changed.Target = &querypb.Target{Keyspace: "ks", Shard: "0", TabletType: tc.to}
			hc.also = map[topodatapb.TabletType]*discovery.TabletHealth{tc.to: &changed}
			hc.current = &changed
			changing.Tablet().Type = tc.to
			other := addTargetRecordingTablet(fhc, 1002, tc.to, true)

			poolTarget := &querypb.Target{
				Keyspace:    "ks",
				Shard:       "0",
				TabletType:  topodatapb.TabletType_REPLICA,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
			}
			tablets := tg.healthyTablets(poolTarget, poolTarget.TabletTypes)
			require.Len(t, tablets, 2)
			for _, th := range tablets {
				assert.Equal(t, tc.to, th.Target.TabletType)
			}

			// Every query succeeds on the tablet that changed type, which
			// accepts only its current type.
			otherHealth, err := fhc.GetTabletHealthByAlias(other.Tablet().Alias)
			require.NoError(t, err)
			otherHealth.Serving = false
			for range 10 {
				_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
				require.NoError(t, err)
			}
			assert.EqualValues(t, 10, changing.ExecCount.Load())
		})
	}
}

// staleTypeHealthCheck lists a tablet only under its old type, stale, for
// the first reads, as the healthcheck can between a tablet's type change and
// its move to the new type's list.
type staleTypeHealthCheck struct {
	*discovery.FakeHealthCheck
	stale      *discovery.TabletHealth
	staleReads int
}

func (hc *staleTypeHealthCheck) GetHealthyTabletStats(target *querypb.Target) []*discovery.TabletHealth {
	if hc.staleReads > 0 {
		hc.staleReads--
		if target.TabletType == hc.stale.Target.TabletType {
			return []*discovery.TabletHealth{hc.stale}
		}
		return nil
	}
	return hc.FakeHealthCheck.GetHealthyTabletStats(target)
}

// A pool that reads a tablet only under its old type sends it that type,
// which the tablet rejects. A retry that reads the tablet under its new
// type sends it there, though the retry excludes the tablet under its old
// type.
func TestTabletGatewayTabletTypePoolRetriesTabletUnderNewType(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	fhc := discovery.NewFakeHealthCheck(nil)
	hc := &staleTypeHealthCheck{FakeHealthCheck: fhc}
	tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
	defer tg.Close(ctx)

	// The tablet changed from RDONLY to REPLICA. The first attempt reads an
	// empty REPLICA list, then the RDONLY list, which still holds it.
	changed := addTargetRecordingTablet(fhc, 1001, topodatapb.TabletType_REPLICA, true)
	current, err := fhc.GetTabletHealthByAlias(changed.Tablet().Alias)
	require.NoError(t, err)
	stale := *current
	stale.Target = &querypb.Target{Keyspace: "ks", Shard: "0", TabletType: topodatapb.TabletType_RDONLY}
	hc.stale = &stale
	hc.staleReads = 2

	poolTarget := &querypb.Target{
		Keyspace:    "ks",
		Shard:       "0",
		TabletType:  topodatapb.TabletType_REPLICA,
		TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
	}
	_, err = tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
	require.NoError(t, err)
	targets := changed.recordedTargets()
	require.Len(t, targets, 2)
	assert.Equal(t, topodatapb.TabletType_RDONLY, targets[0].TabletType)
	assert.Equal(t, topodatapb.TabletType_REPLICA, targets[1].TabletType)
}

// An error from a pool names the tablet type of the tablet that failed, or
// the pool if no tablet was tried.
func TestTabletGatewayTabletTypePoolErrorTarget(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	hc := discovery.NewFakeHealthCheck(nil)
	tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
	defer tg.Close(ctx)

	poolTarget := &querypb.Target{
		Keyspace:    "ks",
		Shard:       "0",
		TabletType:  topodatapb.TabletType_REPLICA,
		TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
	}
	_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
	require.ErrorContains(t, err, "target: ks.0.replica,rdonly")

	addTargetRecordingTablet(hc, 1001, topodatapb.TabletType_REPLICA, false)
	rdonly := addTargetRecordingTablet(hc, 1002, topodatapb.TabletType_RDONLY, true)
	rdonly.MustFailCodes[vtrpcpb.Code_INVALID_ARGUMENT] = 1
	_, err = tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
	require.ErrorContains(t, err, "target: ks.0.rdonly")
}

// A target that reaches the gateway with a tablet type list other than the
// supported pool is refused before any tablet is picked, as the target-string
// parser refuses it.
func TestTabletGatewayRefusesUnsupportedTabletTypePool(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	hc := discovery.NewFakeHealthCheck(nil)
	tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
	defer tg.Close(ctx)
	replica := addTargetRecordingTablet(hc, 1001, topodatapb.TabletType_REPLICA, true)
	rdonly := addTargetRecordingTablet(hc, 1002, topodatapb.TabletType_RDONLY, true)

	for _, pool := range [][]topodatapb.TabletType{
		{topodatapb.TabletType_RDONLY},
		{topodatapb.TabletType_REPLICA, topodatapb.TabletType_PRIMARY},
		{topodatapb.TabletType_REPLICA, topodatapb.TabletType_REPLICA},
		{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY, topodatapb.TabletType_REPLICA},
	} {
		target := &querypb.Target{
			Keyspace:    "ks",
			Shard:       "0",
			TabletType:  pool[0],
			TabletTypes: pool,
		}
		_, err := tg.Execute(ctx, nil, target, "query", nil, 0, 0, nil)
		require.ErrorContains(t, err, "unsupported tablet type pool "+topoproto.MakeStringTypeCSV(pool))
		require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
	}
	require.Zero(t, replica.ExecCount.Load())
	require.Zero(t, rdonly.ExecCount.Load())
}

// missingTabletHealthCheck returns no tablets for the first misses reads, as
// the healthcheck does for a tablet that changes type between a pool's reads.
type missingTabletHealthCheck struct {
	*discovery.FakeHealthCheck
	misses int
}

func (hc *missingTabletHealthCheck) GetHealthyTabletStats(target *querypb.Target) []*discovery.TabletHealth {
	if hc.misses > 0 {
		hc.misses--
		return nil
	}
	return hc.FakeHealthCheck.GetHealthyTabletStats(target)
}

// A pool whose tablet is in neither type's list for one read, because it
// changed type between the reads, finds it when the gateway reads again.
func TestTabletGatewayTabletTypePoolTabletMissedDuringTypeChange(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	fhc := discovery.NewFakeHealthCheck(nil)
	hc := &missingTabletHealthCheck{FakeHealthCheck: fhc}
	tg := NewTabletGateway(ctx, hc, &econtext.FakeTopoServer{}, "cell")
	defer tg.Close(ctx)
	rdonly := addTargetRecordingTablet(fhc, 1001, topodatapb.TabletType_RDONLY, true)

	poolTarget := &querypb.Target{
		Keyspace:    "ks",
		Shard:       "0",
		TabletType:  topodatapb.TabletType_REPLICA,
		TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
	}
	// Both reads of the first attempt miss the tablet.
	hc.misses = 2
	_, err := tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 1, rdonly.ExecCount.Load())

	// A pool with no tablet still fails.
	rdonlyHealth, err := fhc.GetTabletHealthByAlias(rdonly.Tablet().Alias)
	require.NoError(t, err)
	rdonlyHealth.Serving = false
	_, err = tg.Execute(ctx, nil, poolTarget, "query", nil, 0, 0, nil)
	require.ErrorContains(t, err, "no healthy tablet available")
}
