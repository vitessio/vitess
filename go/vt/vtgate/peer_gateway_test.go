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

package vtgate

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/dtids"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/buffer"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

func TestSwitchedKeyspaceRouteTargets(t *testing.T) {
	local := topo.KeyspaceRoute{Keyspace: "commerce"}
	extB := topo.KeyspaceRoute{ExternalCluster: "cluster_b", Keyspace: "commerce"}
	extA := topo.KeyspaceRoute{ExternalCluster: "cluster_a", Keyspace: "commerce"}

	tests := []struct {
		name      string
		oldRoutes map[string]topo.KeyspaceRoute
		newRoutes map[string]topo.KeyspaceRoute
		want      []topo.KeyspaceRoute
	}{
		{
			name:      "self route to external cluster",
			oldRoutes: map[string]topo.KeyspaceRoute{"commerce": local},
			newRoutes: map[string]topo.KeyspaceRoute{"commerce": extB},
			want:      []topo.KeyspaceRoute{local},
		},
		{
			name:      "external cluster back to self route",
			oldRoutes: map[string]topo.KeyspaceRoute{"commerce": extB},
			newRoutes: map[string]topo.KeyspaceRoute{"commerce": local},
			want:      []topo.KeyspaceRoute{extB},
		},
		{
			name:      "no prior rule to external cluster",
			oldRoutes: map[string]topo.KeyspaceRoute{},
			newRoutes: map[string]topo.KeyspaceRoute{"commerce": extB},
			want:      []topo.KeyspaceRoute{local},
		},
		{
			name:      "external route deleted reverts to local",
			oldRoutes: map[string]topo.KeyspaceRoute{"commerce": extA},
			newRoutes: map[string]topo.KeyspaceRoute{},
			want:      []topo.KeyspaceRoute{extA},
		},
		{
			name:      "unchanged route emits nothing",
			oldRoutes: map[string]topo.KeyspaceRoute{"commerce": extB},
			newRoutes: map[string]topo.KeyspaceRoute{"commerce": extB},
			want:      nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := switchedKeyspaceRouteTargets(tc.oldRoutes, tc.newRoutes)
			assert.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestPeerGatewayRoutesAndClearsWireExternalCluster(t *testing.T) {
	ctx := t.Context()

	localHC := discovery.NewFakeHealthCheck(nil)
	peerHC := discovery.NewFakeHealthCheck(nil)

	localTablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Keyspace: "commerce",
		Shard:    "0",
		Type:     topodatapb.TabletType_PRIMARY,
	}
	peerTablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Keyspace: "commerce",
		Shard:    "0",
		Type:     topodatapb.TabletType_PRIMARY,
	}

	localConn := sandboxconn.NewSandboxConn(localTablet)
	peerConn := sandboxconn.NewSandboxConn(peerTablet)
	var wireTargets []*querypb.Target
	spyPeerConn := queryservice.Wrap(peerConn, func(ctx context.Context, target *querypb.Target, conn queryservice.QueryService,
		_ string, _ queryservice.WrapOpts, inner func(context.Context, *querypb.Target, queryservice.QueryService) (bool, error),
	) error {
		if target != nil {
			wireTargets = append(wireTargets, target.CloneVT())
		}
		_, err := inner(ctx, target, conn)
		return err
	})
	localConn.SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("src", "varchar"), "cluster_a")})
	peerConn.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("src", "varchar"), "cluster_b"),
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("src", "varchar"), "cluster_b_tx"),
	})

	localHC.AddTestTablet("zone1", "local-host", 1, "commerce", "0", topodatapb.TabletType_PRIMARY, true, 0, nil)
	localStats := localHC.GetHealthyTabletStats(&querypb.Target{Keyspace: "commerce", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY})
	require.Len(t, localStats, 1)
	localStats[0].Conn = localConn
	localStats[0].Tablet = localTablet

	peerHC.AddTestTablet("zone1", "peer-host", 1, "commerce", "0", topodatapb.TabletType_PRIMARY, true, 0, nil)
	peerStats := peerHC.GetHealthyTabletStats(&querypb.Target{Keyspace: "commerce", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY})
	require.Len(t, peerStats, 1)
	peerStats[0].Conn = spyPeerConn
	peerStats[0].Tablet = peerTablet

	gw := NewTabletGateway(ctx, localHC, nil, "zone1")
	gw.RegisterPeerHealthCheck("cluster_b", "zone1", peerHC, nil)

	localRes, err := gw.Execute(ctx, nil, &querypb.Target{
		Keyspace:   "commerce",
		Shard:      "0",
		TabletType: topodatapb.TabletType_PRIMARY,
	}, "select 1", nil, 0, 0, nil)
	require.NoError(t, err)
	assert.Equal(t, "cluster_a", localRes.Rows[0][0].ToString())

	peerTarget := &querypb.Target{
		Keyspace:        "commerce",
		Shard:           "0",
		TabletType:      topodatapb.TabletType_PRIMARY,
		ExternalCluster: "cluster_b",
	}
	peerRes, err := gw.Execute(ctx, nil, peerTarget, "select 1", nil, 0, 0, nil)
	require.NoError(t, err)
	assert.Equal(t, "cluster_b", peerRes.Rows[0][0].ToString())

	qs, err := gw.QueryServiceByAlias(ctx, peerTablet.Alias, peerTarget)
	require.NoError(t, err)
	txRes, err := qs.Execute(ctx, nil, peerTarget, "select 2", nil, 1, 0, nil)
	require.NoError(t, err)
	assert.Equal(t, "cluster_b_tx", txRes.Rows[0][0].ToString())

	require.Len(t, wireTargets, 2)
	for _, wt := range wireTargets {
		assert.Equal(t, "commerce", wt.Keyspace)
		assert.Empty(t, wt.ExternalCluster)
	}

	// Verify 2PC dtid generation stays clean (no ':' collision in Keyspace).
	dtid := dtids.New(&vtgatepb.Session_ShardSession{
		Target:        peerTarget,
		TransactionId: 42,
	})
	ss, err := dtids.ShardSession(dtid)
	require.NoError(t, err)
	assert.Equal(t, "commerce", ss.Target.Keyspace)
	assert.Equal(t, "0", ss.Target.Shard)
	assert.Equal(t, int64(42), ss.TransactionId)
}

func TestBufferPeerClusterWithRealKeyspaceEventWatcher(t *testing.T) {
	ctx := t.Context()

	peerTS := memorytopo.NewServer(ctx, "zone1")
	t.Cleanup(peerTS.Close)
	require.NoError(t, peerTS.UpdateSrvKeyspace(ctx, "zone1", "commerce", &topodatapb.SrvKeyspace{
		Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{{
			ServedType:      topodatapb.TabletType_PRIMARY,
			ShardReferences: []*topodatapb.ShardReference{{Name: "0"}},
		}},
	}))
	require.NoError(t, peerTS.UpdateSrvVSchema(ctx, "zone1", &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{"commerce": {}},
	}))

	peerHC := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth, 10))
	peerSrv := srvtopo.NewResilientServer(ctx, peerTS, stats.NewCountersWithSingleLabel("", "test peer srvtopo", "type"))
	peerKev := discovery.NewKeyspaceEventWatcher(ctx, peerSrv, peerHC, "zone1")
	peerHC.AddTestTablet("zone1", "peer-host", 1, "commerce", "0", topodatapb.TabletType_PRIMARY, true, 1, nil)
	require.Eventually(t, func() bool {
		peerHC.BroadcastAll()
		return len(peerKev.GetServingKeyspaces()) == 1
	}, 5*time.Second, 50*time.Millisecond)

	cfg := buffer.NewConfigFromFlags()
	cfg.Enabled = true
	cfg.Window = 10 * time.Second
	cfg.MaxFailoverDuration = 10 * time.Second
	cfg.Size = 100
	cfg.MinTimeBetweenFailovers = 0
	buf := buffer.New(cfg)
	t.Cleanup(buf.Shutdown)

	deniedErr := vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "query disallowed due to rule: enforce denied tables")
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		retryDone, err := buf.WaitForFailoverEndInCluster(ctx, "cluster_b", "commerce", "0", peerKev, deniedErr)
		if retryDone != nil {
			retryDone()
		}
		done <- err
	}()
	<-started

	// Verify the request actually enters the buffer (NOT vetoed by peerKev!)
	// and drains cleanly when NotifyKeyspaceRouteSwitched fires.
	require.Eventually(t, func() bool {
		buf.NotifyKeyspaceRouteSwitched("cluster_b", "commerce")
		select {
		case err := <-done:
			assert.NoError(t, err)
			return true
		default:
			return false
		}
	}, 5*time.Second, 20*time.Millisecond)
}

func TestSafeSessionCrossClusterIsolationAndSplitAbort(t *testing.T) {
	// DP-1: Reserved connections with colliding keyspace/shard/alias across
	// clusters must not alias each other or poison ResetShardForTarget.
	reservedSess := econtext.NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target: &querypb.Target{
				Keyspace:   "commerce",
				Shard:      "0",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			ReservedId:  500,
		}},
	})
	peerTarget := &querypb.Target{
		Keyspace:        "commerce",
		Shard:           "0",
		TabletType:      topodatapb.TabletType_PRIMARY,
		ExternalCluster: "cluster_b",
	}
	found, err := reservedSess.FindAndChangeSessionForTarget(peerTarget, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.Nil(t, found, "peer target must not match local cluster ShardSession")

	// DP-2: An active multi-statement transaction on Cluster A must abort cleanly
	// if a subsequent statement resolves to Cluster B after SwitchTraffic.
	txSess := econtext.NewSafeSession(&vtgatepb.Session{
		InTransaction: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target: &querypb.Target{
				Keyspace:   "commerce",
				Shard:      "0",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			TabletAlias:   &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			TransactionId: 1001,
		}},
	})
	_, err = txSess.FindAndChangeSessionForTarget(peerTarget, vtgatepb.TransactionMode_MULTI)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(err))
	assert.True(t, txSess.MustRollback())
}

func TestExternalKeyspaceVSchemaSafety(t *testing.T) {
	parser := sqlparser.NewTestParser()

	// DP-3 & DP-4: Missing peer VSchema must return UNAVAILABLE rather than a
	// fake unsharded placeholder, and @replica-only routes must not hijack PRIMARY.
	srv := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"commerce_a": {Sharded: true},
		},
		KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
			Rules: []*vschemapb.KeyspaceRoutingRule{
				{FromKeyspace: "commerce_a@replica", ToKeyspace: "commerce_b", ToExternalCluster: "cluster_b"},
			},
		},
	}
	vs := vindexes.BuildVSchema(srv, parser)

	cluster, targetKs := vs.ResolveClusterForKeyspace("commerce_b", topodatapb.TabletType_PRIMARY)
	assert.Empty(t, cluster, "@replica external route must not match PRIMARY target resolution")
	assert.Equal(t, "commerce_b", targetKs)

	cluster, targetKs = vs.ResolveClusterForKeyspace("commerce_b", topodatapb.TabletType_REPLICA)
	assert.Equal(t, "cluster_b", cluster)
	assert.Equal(t, "commerce_b", targetKs)

	_, err := vs.FindRoutedTable("commerce_a", "orders", topodatapb.TabletType_REPLICA)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_UNAVAILABLE, vterrors.Code(err))

	// DP-11: SetExternalKeyspaceSchemas resolves AutoIncrement sequences on peer.
	peerSrv := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"seq_ks": {
				Sharded: false,
				Tables: map[string]*vschemapb.Table{
					"order_seq": {Type: vindexes.TypeSequence},
				},
			},
			"commerce_b": {
				Sharded: true,
				Vindexes: map[string]*vschemapb.Vindex{
					"hash": {Type: "hash"},
				},
				Tables: map[string]*vschemapb.Table{
					"orders": {
						ColumnVindexes: []*vschemapb.ColumnVindex{{Column: "id", Name: "hash"}},
						AutoIncrement:  &vschemapb.AutoIncrement{Column: "id", Sequence: "seq_ks.order_seq"},
					},
				},
			},
		},
	}
	vs.SetExternalKeyspaceSchemas(map[string]*vschemapb.SrvVSchema{"cluster_b": peerSrv}, parser)
	tbl, err := vs.FindRoutedTable("commerce_a", "orders", topodatapb.TabletType_REPLICA)
	require.NoError(t, err)
	require.NotNil(t, tbl)
	assert.Equal(t, "cluster_b", tbl.Keyspace.ExternalCluster)
	assert.True(t, tbl.Keyspace.Sharded)
	require.NotNil(t, tbl.AutoIncrement)
	assert.Equal(t, "order_seq", tbl.AutoIncrement.Sequence.Name.String())
}

func TestPeerVSchemaUpdatePreservesLocalTimestampAndBufferErrorMatch(t *testing.T) {
	// DP-7: Only "enforce denied tables" triggers MoveTables buffering, not arbitrary rules.
	assert.True(t, buffer.CausedByFailover(vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "query disallowed due to rule: enforce denied tables")))
	assert.False(t, buffer.CausedByFailover(vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "query disallowed due to rule: custom_rate_limit")))

	// DP-8: PeerVSchemaUpdate must NOT advance VSchema.GetCreated() past local VSchemaUpdate.
	vm := &VSchemaManager{parser: sqlparser.NewTestParser()}
	var published []*vindexes.VSchema
	vm.subscriber = func(vs *vindexes.VSchema, _ *VSchemaStats) {
		published = append(published, vs)
	}
	localSrv := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{"commerce": {}},
	}
	vm.VSchemaUpdate(localSrv, nil)
	require.Len(t, published, 1)
	localTS := published[0].GetCreated()

	time.Sleep(2 * time.Millisecond)
	vm.PeerVSchemaUpdate("cluster_b", &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{"commerce": {}},
	})
	require.Len(t, published, 2)
	assert.Equal(t, localTS, published[1].GetCreated(), "PeerVSchemaUpdate must not advance local VSchema created timestamp")
}
