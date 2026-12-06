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
	"sync"
	"testing"
	"time"

	"hegel.dev/go/hegel"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/discovery"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/vtgate/buffer"
)

// TestClusterMigrateVTGateBufferHegel exercises the REAL vtgate buffer.Buffer
// and REAL discovery.KeyspaceEventWatcher alongside SimEnv's real ClusterMigrate
// workflow and vindexes.BuildVSchema routing under Hegel-generated interleavings:
//   - local vs peer-cluster buffering (vtgate-a vs vtgate-b),
//   - forward vs reverse traffic switches,
//   - 0..5 periodic Serving=true healthcheck pulses arriving while writes are
//     denied (verifying bufferingForMoveTables prevents premature drain),
//   - 1..4 concurrent writers blocked in WaitForFailoverEndInCluster,
//   - route-switched drain via either NotifyKeyspaceRouteSwitched or a
//     MoveTablesSwitched KeyspaceEvent.
func TestClusterMigrateVTGateBufferHegel(t *testing.T) {
	hegel.Test(t, func(ht *hegel.T) {
		ctx := t.Context()
		isPeerSide := hegel.Draw(ht, hegel.Booleans())
		isReverse := hegel.Draw(ht, hegel.Booleans())
		healthPulses := hegel.Draw(ht, hegel.Integers(0, 5))
		numWriters := hegel.Draw(ht, hegel.Integers(1, 4))
		drainViaNotify := hegel.Draw(ht, hegel.Booleans())

		cfg := DefaultSimConfig()
		cfg.Shards = []string{"0"}
		sim, err := NewSimEnv(ctx, cfg)
		if err != nil {
			ht.Errorf("NewSimEnv failed: %v", err)
		}
		t.Cleanup(sim.Close)

		if err := sim.Create(ctx); err != nil {
			ht.Errorf("Create failed: %v", err)
		}
		if _, err := sim.StepAllVReplication(0); err != nil {
			ht.Errorf("StepAllVReplication failed: %v", err)
		}
		if err := sim.RefreshVTGate(ctx, "source"); err != nil {
			ht.Errorf("RefreshVTGate(source) failed: %v", err)
		}
		if err := sim.RefreshVTGate(ctx, "target"); err != nil {
			ht.Errorf("RefreshVTGate(target) failed: %v", err)
		}

		// If testing ReverseTraffic buffering, switch forward first so Cluster B owns writes.
		if isReverse {
			if err := sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false); err != nil {
				ht.Errorf("initial forward SwitchTraffic failed: %v", err)
			}
			if err := sim.RefreshVTGate(ctx, "source"); err != nil {
				ht.Errorf("RefreshVTGate(source) failed: %v", err)
			}
			if err := sim.RefreshVTGate(ctx, "target"); err != nil {
				ht.Errorf("RefreshVTGate(target) failed: %v", err)
			}
		}

		// Pick the vtgate under test (local vs peer-routed), buffer cluster key,
		// and the topo server owning the currently-writable shard for KeyspaceEventWatcher.
		var gate *SimVTGate
		var bufCluster string
		activeCluster := "source"
		activeTopo := sim.Source.Topo
		activeTablet := sim.Source.Tablets["0"]
		if isReverse {
			activeCluster = "target"
			activeTopo = sim.Target.Topo
			activeTablet = sim.Target.Tablets["0"]
		}
		switch {
		case !isReverse && !isPeerSide:
			gate = sim.VTGateA // local -> peer (A -> B)
			bufCluster = ""
		case !isReverse && isPeerSide:
			gate = sim.VTGateB // peer -> local (cluster_a -> B)
			bufCluster = DefaultSourceClusterName
		case isReverse && !isPeerSide:
			gate = sim.VTGateB // local -> peer (B -> A)
			bufCluster = ""
		default:
			gate = sim.VTGateA // peer -> local (cluster_b -> A)
			bufCluster = DefaultTargetClusterName
		}

		// Publish SrvKeyspace on the active topo and start a REAL KeyspaceEventWatcher
		// (matching local kev or peerGateway's dedicated per-peer kev).
		if err := activeTopo.UpdateSrvKeyspace(ctx, DefaultSimCell, cfg.SourceKeyspace, &topodatapb.SrvKeyspace{
			Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{{
				ServedType:      topodatapb.TabletType_PRIMARY,
				ShardReferences: []*topodatapb.ShardReference{{Name: "0"}},
			}},
		}); err != nil {
			ht.Errorf("UpdateSrvKeyspace failed: %v", err)
		}

		caseCtx, caseCancel := context.WithCancel(ctx)
		hc := discovery.NewFakeHealthCheck(make(chan *discovery.TabletHealth, 16))
		rsrv := srvtopo.NewResilientServer(caseCtx, activeTopo, stats.NewCountersWithSingleLabel("", "sim srvtopo", "type"))
		kev := discovery.NewKeyspaceEventWatcher(caseCtx, rsrv, hc, DefaultSimCell)
		defer func() {
			caseCancel()
			_ = hc.Close()
		}()
		hc.AddTestTablet(DefaultSimCell, activeTablet.Tablet.Hostname, 1, cfg.SourceKeyspace, "0", topodatapb.TabletType_PRIMARY, true, 1, nil)
		deadline := time.Now().Add(3 * time.Second)
		for len(kev.GetServingKeyspaces()) == 0 {
			hc.BroadcastAll()
			if time.Now().After(deadline) {
				ht.Errorf("KeyspaceEventWatcher did not observe serving keyspace in time")
			}
			time.Sleep(5 * time.Millisecond)
		}

		bufCfg := buffer.NewConfigFromFlags()
		bufCfg.Enabled = true
		bufCfg.Window = 5 * time.Second
		bufCfg.MaxFailoverDuration = 5 * time.Second
		bufCfg.Size = 64
		bufCfg.MinTimeBetweenFailovers = 0
		buf := buffer.New(bufCfg)
		defer buf.Shutdown()

		// Simulate the write-denial phase before routing updates by denying the
		// currently-active primary so writers hit real DeniedTables errors.
		activeTablet.mu.Lock()
		activeTablet.tabletDenied["orders"] = true
		activeTablet.mu.Unlock()

		type writerResult struct {
			retryErr error
			outcome  WriteOutcome
		}
		results := make([]writerResult, numWriters)
		started := make(chan struct{}, numWriters)
		allDone := make(chan struct{})

		var wg sync.WaitGroup
		for i := range numWriters {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				first := sim.ClientWrite(gate, "0", "orders")
				if first.Accepted || !first.DeniedByRule {
					results[idx] = writerResult{outcome: first, retryErr: first.Err}
					started <- struct{}{}
					return
				}
				started <- struct{}{}
				retryDone, err := buf.WaitForFailoverEndInCluster(
					ctx,
					bufCluster,
					cfg.SourceKeyspace,
					"0",
					kev,
					first.Err,
				)
				if err != nil {
					results[idx] = writerResult{retryErr: err}
					return
				}
				defer retryDone()
				// After buffer drains, retry the write through gate (now refreshed!).
				second := sim.ClientWrite(gate, "0", "orders")
				results[idx] = writerResult{outcome: second, retryErr: second.Err}
			}(i)
		}
		go func() {
			wg.Wait()
			close(allDone)
		}()

		for range numWriters {
			<-started
		}
		// Give goroutines a brief moment to enter shardBuffer.waitForFailoverEnd.
		time.Sleep(15 * time.Millisecond)

		shardTarget := &querypb.Target{
			Keyspace:   cfg.SourceKeyspace,
			Shard:      "0",
			TabletType: topodatapb.TabletType_PRIMARY,
		}
		// Fire 0..5 periodic Serving=true healthcheck KeyspaceEvents while writes
		// are STILL denied: bufferingForMoveTables MUST keep every writer buffered!
		for range healthPulses {
			buf.HandleKeyspaceEventInCluster(bufCluster, &discovery.KeyspaceEvent{
				Keyspace: cfg.SourceKeyspace,
				Shards: []discovery.ShardEvent{{
					Tablet:  activeTablet.Tablet.Alias,
					Target:  shardTarget,
					Serving: true,
				}},
			})
		}

		// Verify NO premature drain happened before routing flipped.
		select {
		case <-allDone:
			ht.Errorf("buffer drained prematurely on periodic Serving=true healthcheck pulses (%d pulses, peer=%v, rev=%v)",
				healthPulses, isPeerSide, isReverse)
		default:
		}

		// Restore pre-switch tabletDenied before running the real SwitchTraffic/ReverseTraffic
		// (which will cleanly re-deny, drain, catch up, flip routing, and un-deny new primary).
		activeTablet.mu.Lock()
		delete(activeTablet.tabletDenied, "orders")
		activeTablet.mu.Unlock()
		if _, err := sim.StepAllVReplication(0); err != nil {
			ht.Errorf("StepAllVReplication before switch failed: %v", err)
		}

		if isReverse {
			if err := sim.ReverseTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false); err != nil {
				ht.Errorf("ReverseTraffic failed: %v", err)
			}
		} else {
			if err := sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false); err != nil {
				ht.Errorf("SwitchTraffic failed: %v", err)
			}
		}

		// Refresh gate's cached VSchema so retried writes route to the NEW primary,
		// then deliver the route-switched drain signal.
		if err := sim.RefreshVTGate(ctx, gate.Cluster); err != nil {
			ht.Errorf("RefreshVTGate(%s) failed: %v", gate.Cluster, err)
		}
		if drainViaNotify {
			buf.NotifyKeyspaceRouteSwitched(bufCluster, cfg.SourceKeyspace)
		} else {
			buf.HandleKeyspaceEventInCluster(bufCluster, &discovery.KeyspaceEvent{
				Keyspace: cfg.SourceKeyspace,
				Shards: []discovery.ShardEvent{{
					Tablet:  activeTablet.Tablet.Alias,
					Target:  shardTarget,
					Serving: true,
				}},
				MoveTablesState: discovery.MoveTablesState{
					Typ:   discovery.MoveTablesRegular,
					State: discovery.MoveTablesSwitched,
				},
			})
		}

		select {
		case <-allDone:
		case <-time.After(3 * time.Second):
			ht.Errorf("buffered writers did not drain within 3s (peer=%v rev=%v notify=%v active=%s)",
				isPeerSide, isReverse, drainViaNotify, activeCluster)
		}

		wantOwner := "target"
		if isReverse {
			wantOwner = "source"
		}
		for idx, res := range results {
			if res.retryErr != nil || !res.outcome.Accepted {
				ht.Errorf("writer %d failed after buffer drain: err=%v outcome=%+v", idx, res.retryErr, res.outcome)
			}
			if res.outcome.RoutedCluster != wantOwner {
				ht.Errorf("writer %d routed to %s after drain, want %s", idx, res.outcome.RoutedCluster, wantOwner)
			}
		}

		if err := sim.CheckInvariants(ctx); err != nil {
			ht.Errorf("invariants violated after buffered switch: %v", err)
		}
	},
		hegel.WithTestCases(40),
		hegel.WithDerandomize(true),
		hegel.WithDatabase(""),
		hegel.SuppressHealthCheck(hegel.TooSlow, hegel.FilterTooMuch),
	)
}
