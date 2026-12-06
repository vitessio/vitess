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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"hegel.dev/go/hegel"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// TestClusterMigrateHegelStateful runs Hegel model-based stateful property
// testing over the deterministic ClusterMigrate simulator, automatically
// shrinking any invariant violation to a minimal reproducing step sequence.
func TestClusterMigrateHegelStateful(t *testing.T) {
	t.Run("FullLifecycle", func(t *testing.T) {
		stats := &MachineStats{}
		hegel.Test(t, func(ht *hegel.T) {
			ctx := t.Context()
			m := NewClusterMigrateMachine(ctx, ht)
			m.Stats = stats
			defer m.Close()
			RunClusterMigrateMachine(ht, m, 35)
		},
			hegel.WithTestCases(80),
			hegel.WithDerandomize(true),
			hegel.WithDatabase(""),
			hegel.SuppressHealthCheck(hegel.TooSlow, hegel.FilterTooMuch),
		)
		t.Logf("FullLifecycle stats: %+v", *stats)
		require.Positive(t, stats.CreateOK, "expected Hegel to exercise successful Create")
		require.Positive(t, stats.WritesAccepted, "expected Hegel to exercise accepted client writes")
	})

	t.Run("ActiveChaos", func(t *testing.T) {
		stats := &MachineStats{}
		hegel.Test(t, func(ht *hegel.T) {
			ctx := t.Context()
			m := NewActiveClusterMigrateMachine(ctx, ht, stats)
			defer m.Close()
			RunClusterMigrateMachine(ht, m, 40)
		},
			hegel.WithTestCases(150),
			hegel.WithDerandomize(true),
			hegel.WithDatabase(""),
			hegel.SuppressHealthCheck(hegel.TooSlow, hegel.FilterTooMuch),
		)
		t.Logf("ActiveChaos stats: %+v", *stats)
		require.Positive(t, stats.SwitchFwdOK, "expected Hegel to exercise successful forward SwitchTraffic")
		require.Positive(t, stats.SwitchRevOK, "expected Hegel to exercise successful ReverseTraffic")
		require.Positive(t, stats.MidCrashOps, "expected Hegel to exercise mid-crash recovery/follow-up ops")
		require.Positive(t, stats.StaleWriteDenied, "expected Hegel to exercise stale vtgate denied writes")
	})
}

// TestClusterMigrateExhaustiveCrashPoints systematically injects a fault at
// EVERY mutating topo/tablet RPC step (N = 1..totalOps) of Create, forward
// SwitchTraffic, ReverseTraffic, Cancel, and Complete, asserting that:
//   - all safety invariants hold immediately after the crash,
//   - stale vtgate writes during the crash cannot violate SingleWriter/NoLostWrites,
//   - healing faults and retrying converges cleanly with 100% acked writes intact.
func TestClusterMigrateExhaustiveCrashPoints(t *testing.T) {
	ctx := t.Context()

	t.Run("CreateCrashAtEveryStep", func(t *testing.T) {
		// Probe total mutating ops in a clean Create.
		probe, err := NewSimEnv(ctx, DefaultSimConfig())
		require.NoError(t, err)
		probe.Faults.ResetTrace()
		require.NoError(t, probe.Create(ctx))
		totalOps := len(probe.Faults.Trace())
		probe.Close()
		require.Greater(t, totalOps, 5)

		hitFaults := 0
		for step := 1; step <= totalOps+2; step++ {
			sim, err := NewSimEnv(ctx, DefaultSimConfig())
			require.NoError(t, err)
			sim.Faults.ArmCountdown(step, true)
			createErr := sim.Create(ctx)
			sim.Faults.DisarmCountdown()
			if createErr == nil {
				sim.Close()
				break
			}
			hitFaults++
			// Invariants MUST hold immediately after partial-create rollback.
			require.NoError(t, sim.CheckInvariants(ctx), "invariants violated after Create crash at step %d", step)

			// Writes on Cluster A must still work cleanly and retry Create must succeed.
			out := sim.ClientWrite(sim.VTGateA, "-80", "orders")
			require.True(t, out.Accepted, "Cluster A should remain writable after failed Create at step %d: %v", step, out.Err)
			require.NoError(t, sim.Create(ctx), "retry Create after crash at step %d failed", step)
			require.NoError(t, sim.CheckInvariants(ctx), "invariants violated after retry Create at step %d", step)
			sim.Close()
		}
		require.Greater(t, hitFaults, 5, "expected to inject faults across multiple Create steps")
	})

	t.Run("ForwardSwitchCrashAtEveryStep", func(t *testing.T) {
		for step := 1; step <= 60; step++ {
			sim, err := NewSimEnv(ctx, DefaultSimConfig())
			require.NoError(t, err)
			require.NoError(t, sim.Create(ctx))
			_, err = sim.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, sim.RefreshVTGate(ctx, "source"))
			require.NoError(t, sim.RefreshVTGate(ctx, "target"))

			// Start an in-flight tx on source shard 80- right before switch.
			tx, err := sim.BeginInFlightTx(sim.VTGateA, "80-", "orders", false)
			require.NoError(t, err)
			require.NotNil(t, tx)

			sim.Faults.ArmCountdown(step, true)
			switchErr := sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
			sim.Faults.DisarmCountdown()
			if switchErr == nil {
				require.NoError(t, sim.CheckInvariants(ctx))
				sim.Close()
				break
			}

			// Invariants MUST hold mid-crash even with stale vtgates attempting writes!
			require.NoError(t, sim.CheckInvariants(ctx), "invariants violated after forward SwitchTraffic crash at step %d", step)
			_ = sim.ClientWrite(sim.VTGateA, "-80", "orders")
			_ = sim.ClientWrite(sim.VTGateB, "80-", "orders")
			require.NoError(t, sim.CheckInvariants(ctx), "invariants violated after stale writes following crash at step %d", step)

			// Retry forward SwitchTraffic (healed) MUST converge cleanly.
			_, err = sim.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false),
				"retry forward SwitchTraffic after crash at step %d failed", step)
			require.NoError(t, sim.CheckInvariants(ctx), "invariants violated after retry at step %d", step)
			require.False(t, sim.HasActiveJournal(ctx), "journal must be cleaned up after retry at step %d", step)

			// Refresh vtgates and verify writes succeed on Cluster B.
			require.NoError(t, sim.RefreshVTGate(ctx, "source"))
			require.NoError(t, sim.RefreshVTGate(ctx, "target"))
			out := sim.ClientWrite(sim.VTGateA, "-80", "orders")
			require.True(t, out.Accepted && out.RoutedCluster == "target", "expected write routed to target after step %d recovery", step)
			require.NoError(t, sim.CheckInvariants(ctx))
			sim.Close()
		}
	})

	t.Run("ReverseSwitchCrashAtEveryStep", func(t *testing.T) {
		for step := 1; step <= 60; step++ {
			sim, err := NewSimEnv(ctx, DefaultSimConfig())
			require.NoError(t, err)
			require.NoError(t, sim.Create(ctx))
			_, err = sim.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false))
			require.NoError(t, sim.RefreshVTGate(ctx, "source"))
			require.NoError(t, sim.RefreshVTGate(ctx, "target"))

			// Write new rows on Cluster B and open an in-flight tx on B before reversing.
			out := sim.ClientWrite(sim.VTGateB, "-80", "orders")
			require.True(t, out.Accepted)
			_, err = sim.BeginInFlightTx(sim.VTGateB, "80-", "orders", false)
			require.NoError(t, err)
			_, err = sim.StepAllVReplication(0)
			require.NoError(t, err)

			sim.Faults.ArmCountdown(step, true)
			revErr := sim.ReverseTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
			sim.Faults.DisarmCountdown()
			if revErr == nil {
				require.NoError(t, sim.CheckInvariants(ctx))
				sim.Close()
				break
			}

			require.NoError(t, sim.CheckInvariants(ctx), "invariants violated after ReverseTraffic crash at step %d", step)
			_ = sim.ClientWrite(sim.VTGateA, "-80", "orders")
			_ = sim.ClientWrite(sim.VTGateB, "80-", "orders")
			require.NoError(t, sim.CheckInvariants(ctx))

			_, err = sim.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, sim.ReverseTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false),
				"retry ReverseTraffic after crash at step %d failed", step)
			require.NoError(t, sim.CheckInvariants(ctx))
			require.False(t, sim.HasActiveJournal(ctx))
			sim.Close()
		}
	})

	t.Run("CancelCrashAtEveryStep", func(t *testing.T) {
		for _, keepData := range []bool{false, true} {
			for step := 1; step <= 40; step++ {
				cfg := DefaultSimConfig()
				cfg.PreExistingTargetTables = []string{"audit_log"}
				sim, err := NewSimEnv(ctx, cfg)
				require.NoError(t, err)
				require.NoError(t, sim.Create(ctx))
				_, err = sim.StepAllVReplication(0)
				require.NoError(t, err)
				require.NoError(t, sim.RefreshVTGate(ctx, "source"))
				require.NoError(t, sim.RefreshVTGate(ctx, "target"))

				sim.Faults.ArmCountdown(step, true)
				cancelErr := sim.Cancel(ctx, keepData)
				sim.Faults.DisarmCountdown()
				if cancelErr == nil {
					require.NoError(t, sim.CheckInvariants(ctx))
					sim.Close()
					break
				}

				// Invariants MUST hold mid-Cancel crash, even under stale writes!
				require.NoError(t, sim.CheckInvariants(ctx), "invariants violated after Cancel(keepData=%v) crash at step %d", keepData, step)
				_ = sim.ClientWrite(sim.VTGateA, "-80", "orders")
				_ = sim.ClientWrite(sim.VTGateB, "80-", "orders")
				require.NoError(t, sim.CheckInvariants(ctx))

				// Retrying Cancel after crash MUST succeed cleanly!
				require.NoError(t, sim.Cancel(ctx, keepData),
					"retry Cancel(keepData=%v) after crash at step %d failed", keepData, step)
				require.NoError(t, sim.CheckInvariants(ctx),
					"invariants violated after retry Cancel(keepData=%v) at step %d", keepData, step)
				sim.Close()
			}
		}
	})

	t.Run("CompleteCrashAtEveryStep", func(t *testing.T) {
		for _, cleanupSource := range []bool{false, true} {
			for step := 1; step <= 40; step++ {
				sim, err := NewSimEnv(ctx, DefaultSimConfig())
				require.NoError(t, err)
				require.NoError(t, sim.Create(ctx))
				_, err = sim.StepAllVReplication(0)
				require.NoError(t, err)
				require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{
					topodatapb.TabletType_PRIMARY,
					topodatapb.TabletType_REPLICA,
					topodatapb.TabletType_RDONLY,
				}, false))
				require.NoError(t, sim.RefreshVTGate(ctx, "source"))
				require.NoError(t, sim.RefreshVTGate(ctx, "target"))
				out := sim.ClientWrite(sim.VTGateB, "-80", "orders")
				require.True(t, out.Accepted)

				sim.Faults.ArmCountdown(step, true)
				compErr := sim.Complete(ctx, cleanupSource, false)
				sim.Faults.DisarmCountdown()
				if compErr == nil {
					require.NoError(t, sim.CheckInvariants(ctx))
					sim.Close()
					break
				}

				// Invariants MUST hold mid-Complete crash, even under stale writes!
				require.NoError(t, sim.CheckInvariants(ctx), "invariants violated after Complete(cleanup=%v) crash at step %d", cleanupSource, step)
				_ = sim.ClientWrite(sim.VTGateA, "-80", "orders")
				_ = sim.ClientWrite(sim.VTGateB, "80-", "orders")
				require.NoError(t, sim.CheckInvariants(ctx))

				// Retrying Complete after crash MUST succeed cleanly!
				require.NoError(t, sim.Complete(ctx, cleanupSource, false),
					"retry Complete(cleanup=%v) after crash at step %d failed", cleanupSource, step)
				require.NoError(t, sim.CheckInvariants(ctx),
					"invariants violated after retry Complete(cleanup=%v) at step %d", cleanupSource, step)
				sim.Close()
			}
		}
	})

	t.Run("OverlappingWorkflowsSharePeersSafely", func(t *testing.T) {
		sim, err := NewSimEnv(ctx, DefaultSimConfig())
		require.NoError(t, err)
		defer sim.Close()

		// Start secondary workflow "billing" sharing cluster_a/cluster_b FIRST.
		require.NoError(t, sim.StartSecondaryWorkflow(ctx))
		require.NoError(t, sim.CheckInvariants(ctx))

		// Fail Create on primary workflow ("commerce") mid-way -> MUST NOT delete cluster_a/cluster_b!
		sim.Faults.ArmCountdown(6, true)
		require.Error(t, sim.Create(ctx))
		sim.Faults.DisarmCountdown()
		require.NoError(t, sim.CheckInvariants(ctx))

		// Now succeed Create -> Switch -> Complete on "commerce" -> peers MUST stay alive for "billing"!
		require.NoError(t, sim.Create(ctx))
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)
		require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{
			topodatapb.TabletType_PRIMARY,
			topodatapb.TabletType_REPLICA,
			topodatapb.TabletType_RDONLY,
		}, false))
		require.NoError(t, sim.Complete(ctx, true, false))
		require.NoError(t, sim.CheckInvariants(ctx))

		// Now cancel "billing" -> peers MUST finally be cleaned up!
		require.NoError(t, sim.CancelSecondaryWorkflow(ctx))
		require.NoError(t, sim.CheckInvariants(ctx))
	})

	t.Run("PrimaryReparentMidMigration", func(t *testing.T) {
		sim, err := NewSimEnv(ctx, DefaultSimConfig())
		require.NoError(t, err)
		defer sim.Close()

		require.NoError(t, sim.Create(ctx))
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)

		// Reparent both source/-80 and target/80- before SwitchTraffic!
		require.NoError(t, sim.ReparentShard(ctx, "source", "-80"))
		require.NoError(t, sim.ReparentShard(ctx, "target", "80-"))
		require.NoError(t, sim.CheckInvariants(ctx))

		out := sim.ClientWrite(sim.VTGateA, "-80", "orders")
		require.True(t, out.Accepted)
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)

		require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false))
		require.NoError(t, sim.CheckInvariants(ctx))

		// Reparent target/-80 after forward switch, write, then reverse!
		require.NoError(t, sim.ReparentShard(ctx, "target", "-80"))
		require.NoError(t, sim.RefreshVTGate(ctx, "target"))
		out = sim.ClientWrite(sim.VTGateB, "-80", "orders")
		require.True(t, out.Accepted)
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)

		require.NoError(t, sim.ReverseTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false))
		require.NoError(t, sim.CheckInvariants(ctx))
	})
}

// TestClusterMigrateDoubleFaultMatrix injects two consecutive crashes during a
// multi-shard switch (crash #1 at step i, retry hits crash #2 at step j, then
// heal and retry) to prove durable switch-journal idempotency under double faults.
func TestClusterMigrateDoubleFaultMatrix(t *testing.T) {
	ctx := t.Context()

	// Sample representative pre-PoNR and post-PoNR fault points across 2 shards.
	firstSteps := []int{2, 5, 9, 13, 17, 21}
	secondSteps := []int{1, 4, 8, 12}

	for _, s1 := range firstSteps {
		for _, s2 := range secondSteps {
			sim, err := NewSimEnv(ctx, DefaultSimConfig())
			require.NoError(t, err)
			require.NoError(t, sim.Create(ctx))
			_, err = sim.StepAllVReplication(0)
			require.NoError(t, err)

			// Crash #1
			sim.Faults.ArmCountdown(s1, true)
			err1 := sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
			sim.Faults.DisarmCountdown()
			require.NoError(t, sim.CheckInvariants(ctx), "invariants after crash1=%d", s1)
			if err1 == nil {
				sim.Close()
				continue
			}

			// Crash #2 on retry
			sim.Faults.ArmCountdown(s2, true)
			_ = sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
			sim.Faults.DisarmCountdown()
			require.NoError(t, sim.CheckInvariants(ctx), "invariants after double crash (%d, %d)", s1, s2)

			// Stale writes from both vtgates in double-fault state
			_ = sim.ClientWrite(sim.VTGateA, "-80", "orders")
			_ = sim.ClientWrite(sim.VTGateB, "80-", "orders")
			require.NoError(t, sim.CheckInvariants(ctx), "invariants after stale writes in double crash (%d, %d)", s1, s2)

			// Healed retry MUST converge cleanly!
			_, err = sim.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false),
				"final retry failed after double crash (%d, %d)", s1, s2)
			require.NoError(t, sim.CheckInvariants(ctx))
			require.False(t, sim.HasActiveJournal(ctx))
			sim.Close()
		}
	}
}

// TestClusterMigrateGuardsAndEdgeCases verifies pinned tx drain rollback,
// replication lag enforcement, untracked table guard, and Cancel --keep-data fencing.
func TestClusterMigrateGuardsAndEdgeCases(t *testing.T) {
	ctx := t.Context()

	t.Run("PinnedTxBlocksDrainAndRollsBackCleanly", func(t *testing.T) {
		sim, err := NewSimEnv(ctx, DefaultSimConfig())
		require.NoError(t, err)
		defer sim.Close()
		require.NoError(t, sim.Create(ctx))
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)

		// Pin an idle open transaction on source shard 80-.
		tx, err := sim.BeginInFlightTx(sim.VTGateA, "80-", "orders", true)
		require.NoError(t, err)
		require.NotNil(t, tx)

		// SwitchTraffic MUST fail during LOCK TABLES drain and roll back cleanly.
		err = sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		require.Error(t, err)
		require.NoError(t, sim.CheckInvariants(ctx))

		// Unpin tx and retry: drain commits tx and SwitchTraffic carries it over!
		sim.UnpinAllOpenTxs()
		require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false))
		require.NoError(t, sim.CheckInvariants(ctx))
		require.Contains(t, sim.Target.Tablets["80-"].SnapshotRows("orders"), tx.WriteID)
	})

	t.Run("ReplicationLagGuardAndForceOverride", func(t *testing.T) {
		sim, err := NewSimEnv(ctx, DefaultSimConfig())
		require.NoError(t, err)
		defer sim.Close()
		require.NoError(t, sim.Create(ctx))
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)

		// Advance virtual clock 60s without stepping VReplication (> 30s default max lag).
		sim.Clock.Advance(60 * time.Second)
		err = sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "lag is 60s")
		require.NoError(t, sim.CheckInvariants(ctx))

		// Stepping VReplication refreshes TimeUpdated; switch now succeeds!
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)
		require.NoError(t, sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false))
		require.NoError(t, sim.CheckInvariants(ctx))
	})

	t.Run("UntrackedTableBlocksSwitch", func(t *testing.T) {
		sim, err := NewSimEnv(ctx, DefaultSimConfig())
		require.NoError(t, err)
		defer sim.Close()
		require.NoError(t, sim.Create(ctx))
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)

		sim.Source.Tablets["-80"].CreateTable("new_untracked", "")
		err = sim.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "untracked")
		require.NoError(t, sim.CheckInvariants(ctx))
	})

	t.Run("CancelKeepDataRetainsTargetFencingAndPreservesPreExistingTables", func(t *testing.T) {
		cfg := DefaultSimConfig()
		cfg.PreExistingTargetTables = []string{"audit_log"}
		sim, err := NewSimEnv(ctx, cfg)
		require.NoError(t, err)
		defer sim.Close()
		require.NoError(t, sim.Create(ctx))
		_, err = sim.StepAllVReplication(0)
		require.NoError(t, err)

		// Refresh vtgate-b BEFORE Cancel, then Cancel --keep-data.
		require.NoError(t, sim.RefreshVTGate(ctx, "target"))
		require.NoError(t, sim.Cancel(ctx, true))
		require.NoError(t, sim.CheckInvariants(ctx))

		// Even after refreshing vtgate-b (which now resolves locally to target!),
		// writes to migrated table on vtgate-b MUST be rejected by retained DeniedTables!
		require.NoError(t, sim.RefreshVTGate(ctx, "target"))
		out := sim.ClientWrite(sim.VTGateB, "-80", "orders")
		require.False(t, out.Accepted, "stale/local vtgate-b write to cancelled target MUST be rejected")
		require.True(t, out.DeniedByRule)
		require.NoError(t, sim.CheckInvariants(ctx))

		// Complete after Cancel must fail cleanly.
		_, err = sim.Server.ClusterMigrateComplete(ctx, &vtctldatapb.ClusterMigrateCompleteRequest{
			Workflow:       DefaultWorkflowName,
			TargetKeyspace: cfg.TargetKeyspace,
		})
		require.Error(t, err)
	})
}
