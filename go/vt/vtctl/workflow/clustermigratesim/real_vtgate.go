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

package clustermigratesim

import (
	"context"
	"fmt"
	"sync"
	"time"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/streamlog"
	"vitess.io/vitess/go/vt/discovery"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate"
	"vitess.io/vitess/go/vt/vtgate/buffer"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/logstats"
)

// RealVTGateStack hosts a complete, in-process production vtgate data plane
// (srvtopo.ResilientServer + VSchemaManager + TabletGateway + peerGateway +
// buffer.Buffer + KeyspaceEventWatcher + Executor) wired to SimEnv's clusters.
type RealVTGateStack struct {
	// Cluster is "source" or "target".
	Cluster string

	// LocalKeyspace is the default target keyspace for SQL sessions on this gate.
	LocalKeyspace string

	// Executor is the real production vtgate.Executor.
	Executor *vtgate.Executor

	// Gateway is the real production vtgate.TabletGateway (with buffer + peer gateways).
	Gateway *vtgate.TabletGateway

	// ResilientServer is the real production srvtopo.ResilientServer watching local & peer topos.
	ResilientServer *srvtopo.ResilientServer

	// LocalHC holds in-memory SimTabletQueryService endpoints for this cluster's tablets.
	LocalHC *discovery.FakeHealthCheck

	mu      sync.Mutex
	peerHCs map[string]*discovery.FakeHealthCheck
	cancel  context.CancelFunc
	closed  bool
}

func (r *RealVTGateStack) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	cancel := r.cancel
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if r.Executor != nil {
		r.Executor.Close()
	}
	if r.Gateway != nil {
		_ = r.Gateway.Close(context.Background())
	}
}

func (e *SimEnv) buildRealVTGateStack(parentCtx context.Context, env *vtenv.Environment, local, peer *SimCluster) *RealVTGateStack {
	ctx, cancel := context.WithCancel(parentCtx)
	localHC := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth, 64))
	populateClusterHC(localHC, local, e.recordSQLCommit)

	rsrv := srvtopo.NewResilientServer(ctx, local.Topo, stats.NewCountersWithSingleLabel("", "sim real vtgate srvtopo", "type"))
	gw := vtgate.NewTabletGateway(ctx, localHC, rsrv, local.Cell)

	bufCfg := buffer.NewConfigFromFlags()
	bufCfg.Enabled = true
	bufCfg.Window = 3 * time.Second
	bufCfg.MaxFailoverDuration = 3 * time.Second
	bufCfg.Size = 64
	bufCfg.MinTimeBetweenFailovers = 0
	gw.EnableBufferingWithConfig(ctx, bufCfg)

	stack := &RealVTGateStack{
		Cluster:         local.Role,
		LocalKeyspace:   local.Keyspace,
		Gateway:         gw,
		ResilientServer: rsrv,
		LocalHC:         localHC,
		peerHCs:         make(map[string]*discovery.FakeHealthCheck),
		cancel:          cancel,
	}

	gw.SetPeerHealthCheckFactory(func(
		_ context.Context,
		peerName string,
		_ *topo.Server,
		_ string,
		_ []string,
		_ []string,
	) discovery.HealthCheck {
		hc := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth, 64))
		populateClusterHC(hc, peer, e.recordSQLCommit)
		stack.mu.Lock()
		stack.peerHCs[peerName] = hc
		stack.mu.Unlock()
		return hc
	})

	txConn := vtgate.NewTxConn(gw, vtgate.NewDynamicViperConfig())
	sc := vtgate.NewScatterConn("", txConn, gw)
	srvResolver := srvtopo.NewResolver(rsrv, gw, local.Cell)
	resolver := vtgate.NewResolver(srvResolver, rsrv, local.Cell, sc)
	plans := vtgate.DefaultPlanCache()
	eCfg := vtgate.ExecutorConfig{
		Name:         "SimRealVTGate_" + local.Role,
		StreamSize:   10,
		AllowScatter: true,
	}
	exec := vtgate.NewExecutor(
		ctx,
		env,
		rsrv,
		local.Cell,
		resolver,
		eCfg,
		false,
		plans,
		nil,
		querypb.ExecuteOptions_Gen4,
		vtgate.NewDynamicViperConfig(),
	)
	exec.SetQueryLogger(streamlog.New[*logstats.LogStats]("SimRealVTGate", 0))
	stack.Executor = exec
	return stack
}

func populateClusterHC(hc *discovery.FakeHealthCheck, cl *SimCluster, onCommit func(ops []stagedSQLOp)) {
	for _, shard := range cl.Shards {
		primary := cl.Tablets[shard]
		if primary == nil {
			continue
		}
		qs := newSimTabletQueryService(primary, onCommit)
		for ttIdx, tt := range []topodatapb.TabletType{
			topodatapb.TabletType_PRIMARY,
			topodatapb.TabletType_REPLICA,
			topodatapb.TabletType_RDONLY,
		} {
			tab := primary.Tablet.CloneVT()
			tab.Type = tt
			port := int32(1 + ttIdx)
			if tt != topodatapb.TabletType_PRIMARY {
				tab.Hostname = fmt.Sprintf("%s-%s", primary.Tablet.Hostname, tt.String())
				tab.Alias = &topodatapb.TabletAlias{
					Cell: primary.Tablet.Alias.Cell,
					Uid:  primary.Tablet.Alias.Uid + uint32(tt)*1000,
				}
			}
			hc.AddTestTablet(cl.Cell, tab.Hostname, port, cl.Keyspace, shard, tt, true, 1, nil)
			hs := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: cl.Keyspace, Shard: shard, TabletType: tt})
			for _, h := range hs {
				if h.Tablet != nil && h.Tablet.Hostname == tab.Hostname {
					h.Conn = qs
					h.Tablet = tab
				}
			}
		}
	}
	hc.BroadcastAll()
}

func (e *SimEnv) recordSQLCommit(ops []stagedSQLOp) {
	e.mutateMu.Lock()
	defer e.mutateMu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, op := range ops {
		e.recordMutationLocked(op.op, op.table, op.rowID, op.payload)
	}
}

// SyncRealVTGateTablets updates both real vtgate stacks' local and peer
// FakeHealthChecks after a shard reparent so queries target the new primary.
func (e *SimEnv) SyncRealVTGateTablets() {
	if e.RealVTGateA != nil {
		e.RealVTGateA.LocalHC.Reset()
		populateClusterHC(e.RealVTGateA.LocalHC, e.Source, e.recordSQLCommit)
		e.RealVTGateA.mu.Lock()
		for _, phc := range e.RealVTGateA.peerHCs {
			phc.Reset()
			populateClusterHC(phc, e.Target, e.recordSQLCommit)
		}
		e.RealVTGateA.mu.Unlock()
	}
	if e.RealVTGateB != nil {
		e.RealVTGateB.LocalHC.Reset()
		populateClusterHC(e.RealVTGateB.LocalHC, e.Target, e.recordSQLCommit)
		e.RealVTGateB.mu.Lock()
		for _, phc := range e.RealVTGateB.peerHCs {
			phc.Reset()
			populateClusterHC(phc, e.Source, e.recordSQLCommit)
		}
		e.RealVTGateB.mu.Unlock()
	}
}

// WaitRealVTGatesSynced blocks briefly until both real vtgate Executors have
// received the latest SrvVSchema update and any registered peer clusters.
func (e *SimEnv) WaitRealVTGatesSynced(ctx context.Context) error {
	deadline := time.Now().Add(3 * time.Second)
	for _, stack := range []*RealVTGateStack{e.RealVTGateA, e.RealVTGateB} {
		if stack == nil {
			continue
		}
		for {
			if vs := stack.Executor.VSchema(); vs != nil && vs.Keyspaces[stack.LocalKeyspace] != nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("sim: real vtgate %s did not receive VSchema for %s", stack.Cluster, stack.LocalKeyspace)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	return nil
}

// NewRealSQLSession creates a fresh SafeSession targeting stack's keyspace.
func (r *RealVTGateStack) NewSession(tabletType string) *econtext.SafeSession {
	target := r.LocalKeyspace
	if tabletType != "" {
		target += "@" + tabletType
	}
	return econtext.NewSafeSession(&vtgatepb.Session{
		TargetString: target,
		Autocommit:   true,
	})
}

// ExecSQL executes an arbitrary SQL statement through the real production
// vtgate.Executor, TabletGateway, peerGateway, and buffer.Buffer.
func (r *RealVTGateStack) ExecSQL(ctx context.Context, session *econtext.SafeSession, sql string) (*sqltypes.Result, error) {
	if session == nil {
		session = r.NewSession("")
	}
	return r.Executor.Execute(ctx, nil, "SimExecSQL", session, sql, nil, false)
}

// RealSQLWrite executes a real SQL INSERT, UPDATE, or DELETE through stack's
// production vtgate.Executor, returning the assigned rowID and outcome.
func (e *SimEnv) RealSQLWrite(ctx context.Context, stack *RealVTGateStack, table string, op RowOp) (int64, error) {
	e.mu.Lock()
	var rowID int64
	var payload string
	switch op {
	case RowOpUpdate, RowOpDelete:
		var found bool
		for id := range e.expectedTableRows[table] {
			if !found || id < rowID {
				rowID = id
				found = true
			}
		}
		if !found {
			op = RowOpInsert
			e.nextWriteID++
			rowID = e.nextWriteID
			payload = fmt.Sprintf("sql-w-%d", rowID)
		} else if op == RowOpUpdate {
			e.nextWriteID++
			payload = fmt.Sprintf("sql-u-%d", e.nextWriteID)
		}
	default:
		op = RowOpInsert
		e.nextWriteID++
		rowID = e.nextWriteID
		payload = fmt.Sprintf("sql-w-%d", rowID)
	}
	e.mu.Unlock()

	var query string
	switch op {
	case RowOpInsert:
		query = fmt.Sprintf("INSERT INTO `%s` (`id`, `payload`) VALUES (%d, '%s')", table, rowID, payload)
	case RowOpUpdate:
		query = fmt.Sprintf("UPDATE `%s` SET `payload` = '%s' WHERE `id` = %d", table, payload, rowID)
	case RowOpDelete:
		query = fmt.Sprintf("DELETE FROM `%s` WHERE `id` = %d", table, rowID)
	}

	_, err := stack.ExecSQL(ctx, stack.NewSession(""), query)
	return rowID, err
}

// RealSQLRead executes a real SQL SELECT through stack's production vtgate.Executor
// for tabletType ("primary", "replica", or "rdonly").
func (e *SimEnv) RealSQLRead(ctx context.Context, stack *RealVTGateStack, tabletType, table string, rowID int64) (val string, found bool, err error) {
	query := fmt.Sprintf("SELECT id, payload FROM `%s` WHERE `id` = %d", table, rowID)
	res, err := stack.ExecSQL(ctx, stack.NewSession(tabletType), query)
	if err != nil {
		return "", false, err
	}
	if res == nil || len(res.Rows) == 0 {
		return "", false, nil
	}
	return res.Rows[0][1].ToString(), true, nil
}
