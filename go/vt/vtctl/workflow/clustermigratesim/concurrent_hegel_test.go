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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"hegel.dev/go/hegel"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// TestClusterMigrateRecreateAfterLateCancelCrash reproduces a crash on the very
// last step of Cancel (deleting the cancelling journal after metadata was
// already deleted), then verifies that re-running ClusterMigrateCreate with the
// same workflow name clears any orphan journal and can switch traffic cleanly.
func TestClusterMigrateRecreateAfterLateCancelCrash(t *testing.T) {
	ctx := t.Context()
	sim, err := NewSimEnv(ctx, DefaultSimConfig())
	require.NoError(t, err)
	defer sim.Close()

	require.NoError(t, sim.Create(ctx))
	_, err = sim.StepAllVReplication(0)
	require.NoError(t, err)

	// Target ONLY the final journal delete in Cancel so metadata is deleted
	// (Cancel commits cleanly) while the cancelling journal remains orphaned in topo.
	sim.Faults.AddTargetedFault("topo", "target", "Delete", "metadata/cluster_migrate_journal:", 1)
	cancelErr := sim.Cancel(ctx, false)
	sim.Faults.ClearAll()
	require.NoError(t, cancelErr, "Cancel must succeed once metadata is deleted even if trailing journal delete fails")
	require.True(t, sim.HasActiveJournal(ctx), "expected orphan cancelling journal to remain in topo")

	// Re-creating the workflow with the same name MUST succeed AND subsequent
	// SwitchTraffic MUST NOT be blocked by the stale orphan journal!
	require.NoError(t, sim.Create(ctx), "re-Create after late Cancel crash must succeed")
	_, err = sim.StepAllVReplication(0)
	require.NoError(t, err)
	require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false),
		"SwitchTraffic on re-created workflow must not be blocked by orphan cancelling journal")
	require.NoError(t, sim.CheckInvariants(ctx))
}

// TestClusterMigrateCancelCrashAfterPeerCleanupRetry verifies that crashing in
// Cancel on RebuildSrvVSchema(target) AFTER cleanupPeerIfUnreferenced deleted
// cluster_a on target topo still converges cleanly on retry Cancel.
func TestClusterMigrateCancelCrashAfterPeerCleanupRetry(t *testing.T) {
	ctx := t.Context()
	sim, err := NewSimEnv(ctx, SimConfig{
		Shards:              []string{"0"},
		SourceKeyspace:      "commerce",
		TargetKeyspace:      "commerce_fed",
		Tables:              []string{"orders"},
		InitialRowsPerShard: 1,
	})
	require.NoError(t, err)
	t.Cleanup(sim.Close)

	require.NoError(t, sim.Create(ctx))
	_, err = sim.StepAllVReplication(0)
	require.NoError(t, err)

	// Fail ONLY target's SrvVSchema rebuild inside Cancel (after target has
	// already cleaned up the source peer registration).
	sim.Faults.AddTargetedFault("topo", "target", "Update", "SrvVSchema", 1)
	cancelErr := sim.Cancel(ctx, false)
	sim.Faults.ClearAll()
	require.Error(t, cancelErr)

	// Retry Cancel MUST converge even though cluster_a was already removed.
	require.NoError(t, sim.Cancel(ctx, false), "retry Cancel must converge after peer registration was already deleted")
	require.NoError(t, sim.CheckInvariants(ctx))
}

// TestClusterMigrateCopyInProgressGuard verifies SwitchTraffic rejects cutover
// while _vt.copy_state has unfinished rows and succeeds once copy completes.
func TestClusterMigrateCopyInProgressGuard(t *testing.T) {
	ctx := t.Context()
	sim, err := NewSimEnv(ctx, DefaultSimConfig())
	require.NoError(t, err)
	defer sim.Close()

	require.NoError(t, sim.Create(ctx))
	_, err = sim.StepAllVReplication(0)
	require.NoError(t, err)

	sim.SetCopyInProgress("80-", true)
	err = sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "copy")
	require.NoError(t, sim.CheckInvariants(ctx))

	sim.SetCopyInProgress("80-", false)
	require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false))
	require.NoError(t, sim.CheckInvariants(ctx))
}

// concurrentRaceMachine uses Hegel's native WithBoundedConcurrency(2) to run
// concurrent control-plane RPCs (SwitchTraffic, ReverseTraffic, Cancel, Complete)
// alongside live client DML mutations and VReplication catch-up under -race.
type concurrentRaceMachine struct {
	ctx context.Context
	env *SimEnv
}

func (m *concurrentRaceMachine) RuleSwitchForward(tc hegel.TestCase) {
	opCtx, cancel := context.WithTimeout(m.ctx, 3*time.Second)
	defer cancel()
	types := drawTabletTypes(tc)
	err := m.env.SwitchTraffic(opCtx, types, false)
	if opCtx.Err() == context.DeadlineExceeded {
		tc.Errorf("DEADLOCK: concurrent SwitchTraffic(%v) timed out on dual-topo lock (err=%v)", types, err)
	}
}

func (m *concurrentRaceMachine) RuleSwitchReverse(tc hegel.TestCase) {
	opCtx, cancel := context.WithTimeout(m.ctx, 3*time.Second)
	defer cancel()
	types := drawTabletTypes(tc)
	err := m.env.ReverseTraffic(opCtx, types, false)
	if opCtx.Err() == context.DeadlineExceeded {
		tc.Errorf("DEADLOCK: concurrent ReverseTraffic(%v) timed out on dual-topo lock (err=%v)", types, err)
	}
}

func (m *concurrentRaceMachine) RuleCancel(tc hegel.TestCase) {
	opCtx, cancel := context.WithTimeout(m.ctx, 3*time.Second)
	defer cancel()
	keepData := hegel.Draw(tc, hegel.Booleans())
	err := m.env.Cancel(opCtx, keepData)
	if opCtx.Err() == context.DeadlineExceeded {
		tc.Errorf("DEADLOCK: concurrent Cancel(keepData=%v) timed out on dual-topo lock (err=%v)", keepData, err)
	}
}

func (m *concurrentRaceMachine) RuleComplete(tc hegel.TestCase) {
	opCtx, cancel := context.WithTimeout(m.ctx, 3*time.Second)
	defer cancel()
	cleanup := hegel.Draw(tc, hegel.Booleans())
	err := m.env.Complete(opCtx, cleanup, false)
	if opCtx.Err() == context.DeadlineExceeded {
		tc.Errorf("DEADLOCK: concurrent Complete(cleanup=%v) timed out on dual-topo lock (err=%v)", cleanup, err)
	}
}

func (m *concurrentRaceMachine) RuleClientMutate(tc hegel.TestCase) {
	gate := m.env.VTGateA
	if hegel.Draw(tc, hegel.Booleans()) {
		gate = m.env.VTGateB
	}
	shard := m.env.Cfg.Shards[hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Shards)-1))]
	tbl := m.env.Cfg.Tables[hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Tables)-1))]
	ops := []RowOp{RowOpInsert, RowOpUpdate, RowOpDelete}
	op := ops[hegel.Draw(tc, hegel.Integers(0, len(ops)-1))]
	_ = m.env.ClientMutate(gate, shard, tbl, op)
}

func (m *concurrentRaceMachine) RuleStepVReplication(_ hegel.TestCase) {
	_, _ = m.env.StepAllVReplication(0)
}

func (m *concurrentRaceMachine) RuleRefreshVTGate(tc hegel.TestCase) {
	cl := "source"
	if hegel.Draw(tc, hegel.Booleans()) {
		cl = "target"
	}
	_ = m.env.RefreshVTGate(m.ctx, cl)
}

func (m *concurrentRaceMachine) InvariantSafety(tc hegel.TestCase) {
	if err := m.env.CheckInvariants(m.ctx); err != nil {
		tc.Errorf("concurrent invariant violated: %v", err)
	}
}

// TestClusterMigrateConcurrentRacesHegel runs Hegel's native concurrent state
// machine (WithBoundedConcurrency(2)) against real dual-topo locking, live
// INSERT/UPDATE/DELETE traffic, and mid-operation invariant checks under -race.
func TestClusterMigrateConcurrentRacesHegel(t *testing.T) {
	hegel.Test(t, func(ht *hegel.T) {
		ctx := t.Context()
		cfg := DefaultSimConfig()
		if hegel.Draw(ht, hegel.Booleans()) {
			cfg.TargetKeyspace = "commerce_fed"
		}
		sim, err := NewSimEnv(ctx, cfg)
		if err != nil {
			ht.Errorf("NewSimEnv failed: %v", err)
		}
		defer sim.Close()

		if err := sim.Create(ctx); err != nil {
			ht.Errorf("Create failed: %v", err)
		}
		if _, err := sim.StepAllVReplication(0); err != nil {
			ht.Errorf("StepAllVReplication failed: %v", err)
		}
		_ = sim.RefreshVTGate(ctx, "source")
		_ = sim.RefreshVTGate(ctx, "target")

		m := &concurrentRaceMachine{ctx: ctx, env: sim}
		hegel.RunStateful(
			ht,
			m,
			hegel.WithBoundedConcurrency(2),
			hegel.WithStatefulStepCount(16),
			hegel.WithAlwaysCheckInvariants("InvariantSafety"),
		)
	},
		hegel.WithTestCases(40),
		hegel.WithDerandomize(true),
		hegel.WithDatabase(""),
		hegel.SuppressHealthCheck(hegel.TooSlow, hegel.FilterTooMuch),
	)
}
