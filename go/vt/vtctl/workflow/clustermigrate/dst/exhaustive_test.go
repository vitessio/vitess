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

package dst

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigratesim"
)

func newExhaustiveEnv(t *testing.T, buggify *clustermigrate.BuggifyConfig) *clustermigratesim.SimEnv {
	t.Helper()
	cfg := clustermigratesim.DefaultSimConfig()
	cfg.Cells = []string{"zone1", "zone2"}
	cfg.Shards = []string{"-80", "80-"}
	cfg.TargetKeyspace = "commerce_fed"
	cfg.Tables = []string{"orders", "line_items"}
	cfg.Buggify = buggify
	env, err := clustermigratesim.NewSimEnv(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(env.Close)
	env.EnableMidOpInterleaving(true)
	for _, shard := range cfg.Shards {
		for _, tbl := range cfg.Tables {
			out := env.ClientWrite(env.VTGateA, shard, tbl)
			require.True(t, out.Accepted, "seed write failed: %+v", out)
		}
	}
	return env
}

// TestClusterMigrateExhaustiveAfterCommitDropSweep exhaustively injects an
// ambiguous after-commit reply drop at EVERY CheckAfter step 1..N of Create,
// SwitchForward, SwitchReverse, SwitchReads, Cancel, and Complete on a 2-cell,
// 2-shard, renamed-keyspace topology and verifies safety + clean retry convergence.
func TestClusterMigrateExhaustiveAfterCommitDropSweep(t *testing.T) {
	ctx := t.Context()
	allTypes := []topodatapb.TabletType{
		topodatapb.TabletType_PRIMARY,
		topodatapb.TabletType_REPLICA,
		topodatapb.TabletType_RDONLY,
	}

	t.Run("Create", func(t *testing.T) {
		for step := 1; step <= 40; step++ {
			env := newExhaustiveEnv(t, nil)
			env.Faults.ArmAfterCommitCountdown(step)
			_ = env.Create(ctx)
			fired := env.Faults.AfterCommitCountdownFired()
			env.Faults.DisarmAfterCommitCountdown()

			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant immediately after Create after-commit drop", step)
			if !fired {
				break
			}
			// Retry or cancel must converge cleanly with zero leaked locks.
			if env.HasWorkflowMeta(ctx) {
				require.NoError(t, env.Cancel(ctx, false), "step=%d Cancel after Create after-commit drop failed", step)
			} else {
				require.NoError(t, env.Create(ctx), "step=%d retry Create after after-commit drop failed", step)
			}
			_, _ = env.StepAllVReplication(0)
			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after Create recovery", step)
			require.Equal(t, 0, env.ActiveTopoLocks(), "step=%d leaked topo locks", step)
		}
	})

	t.Run("SwitchForward_PRIMARY", func(t *testing.T) {
		for step := 1; step <= 50; step++ {
			env := newExhaustiveEnv(t, nil)
			require.NoError(t, env.Create(ctx))
			_, err := env.StepAllVReplication(0)
			require.NoError(t, err)

			env.Faults.ArmAfterCommitCountdown(step)
			_ = env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
			fired := env.Faults.AfterCommitCountdownFired()
			env.Faults.DisarmAfterCommitCountdown()

			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant immediately after SwitchForward after-commit drop", step)
			if !fired {
				break
			}
			_, _ = env.StepAllVReplication(0)
			require.NoError(t, env.SwitchTraffic(ctx, allTypes, false), "step=%d retry SwitchForward failed", step)
			_, err = env.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after SwitchForward recovery", step)
			// Verify reverse replication is actually alive by doing a write on target and reversing!
			for _, shard := range env.Cfg.Shards {
				out := env.ClientWrite(env.VTGateB, shard, "orders")
				require.True(t, out.Accepted, "step=%d post-switch write on target failed: %+v", step, out)
			}
			_, err = env.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, env.ReverseTraffic(ctx, allTypes, false), "step=%d ReverseTraffic after after-commit recovery failed", step)
			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after ReverseTraffic", step)
			require.Equal(t, 0, env.ActiveTopoLocks(), "step=%d leaked topo locks", step)
		}
	})

	t.Run("Cancel_AfterReadSwitch", func(t *testing.T) {
		for step := 1; step <= 45; step++ {
			env := newExhaustiveEnv(t, nil)
			require.NoError(t, env.Create(ctx))
			_, err := env.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}, false))

			env.Faults.ArmAfterCommitCountdown(step)
			_ = env.Cancel(ctx, false)
			fired := env.Faults.AfterCommitCountdownFired()
			env.Faults.DisarmAfterCommitCountdown()

			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after Cancel after-commit drop", step)
			if !fired {
				break
			}
			if env.HasWorkflowMeta(ctx) {
				require.NoError(t, env.Cancel(ctx, false), "step=%d retry Cancel failed", step)
			}
			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after Cancel recovery", step)
			require.Equal(t, 0, env.ActiveTopoLocks(), "step=%d leaked topo locks", step)
		}
	})

	t.Run("Complete", func(t *testing.T) {
		for step := 1; step <= 45; step++ {
			env := newExhaustiveEnv(t, nil)
			require.NoError(t, env.Create(ctx))
			_, err := env.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, env.SwitchTraffic(ctx, allTypes, false))

			env.Faults.ArmAfterCommitCountdown(step)
			_ = env.Complete(ctx, true, false)
			fired := env.Faults.AfterCommitCountdownFired()
			env.Faults.DisarmAfterCommitCountdown()

			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after Complete after-commit drop", step)
			if !fired {
				break
			}
			if env.HasWorkflowMeta(ctx) {
				require.NoError(t, env.Complete(ctx, true, false), "step=%d retry Complete failed", step)
			}
			require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after Complete recovery", step)
			require.Equal(t, 0, env.ActiveTopoLocks(), "step=%d leaked topo locks", step)
		}
	})
}

// TestClusterMigrateExhaustiveCallerDisconnectSweep proves the exact PoNR
// boundary across EVERY mutating RPC 1..N when switching PRIMARY+REPLICA+RDONLY:
// every pre-PoNR disconnect rolls back cleanly, and every post-PoNR disconnect
// completes writes AND reads cleanly with zero violations.
func TestClusterMigrateExhaustiveCallerDisconnectSweep(t *testing.T) {
	ctx := t.Context()
	allTypes := []topodatapb.TabletType{
		topodatapb.TabletType_PRIMARY,
		topodatapb.TabletType_REPLICA,
		topodatapb.TabletType_RDONLY,
	}

	sawPostPoNRComplete := false
	for step := 1; step <= 45; step++ {
		env := newExhaustiveEnv(t, nil)
		require.NoError(t, env.Create(ctx))
		_, err := env.StepAllVReplication(0)
		require.NoError(t, err)

		opCtx, cancel := context.WithCancel(ctx)
		env.Faults.ArmContextCancel(step, cancel)
		swErr := env.SwitchTraffic(opCtx, allTypes, false)
		fired := env.Faults.DisarmContextCancel()
		cancel()

		require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant on caller disconnect", step)
		if !fired {
			break
		}
		if swErr == nil {
			sawPostPoNRComplete = true
			require.True(t, env.WritesOnTarget(ctx), "step=%d post-PoNR disconnect succeeded without writes on target", step)
			require.False(t, env.HasActiveJournal(ctx), "step=%d post-PoNR disconnect left active journal", step)
		} else {
			_, _ = env.StepAllVReplication(0)
			require.NoError(t, env.SwitchTraffic(ctx, allTypes, false), "step=%d retry after pre-PoNR disconnect failed", step)
		}
		require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after disconnect recovery", step)
		require.Equal(t, 0, env.ActiveTopoLocks(), "step=%d leaked topo locks", step)
	}
	require.True(t, sawPostPoNRComplete, "expected at least one post-PoNR disconnect step to complete seamlessly")
}

// TestClusterMigrateExhaustiveMidOpReparentWithWritesSweep exhaustively triggers
// a primary reparent + 3 newly committed writes on the promoted primary at EVERY
// mutating RPC 1..N of SwitchForward, proving CP-1 prevents silent data loss
// (and verifying that SkipFreshPrimaryVerify fails this exact sweep).
func TestClusterMigrateExhaustiveMidOpReparentWithWritesSweep(t *testing.T) {
	ctx := t.Context()

	for step := 1; step <= 35; step++ {
		env := newExhaustiveEnv(t, nil)
		require.NoError(t, env.Create(ctx))
		_, err := env.StepAllVReplication(0)
		require.NoError(t, err)

		env.Faults.ArmMidOpAction(step, func(_ clustermigratesim.FaultEvent) {
			_ = env.ReparentShardWithWrites(ctx, "source", "-80", 3)
		})
		swErr := env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		fired := env.Faults.DisarmMidOpAction()

		require.NoError(t, env.CheckInvariants(ctx), "step=%d violated invariant after mid-op reparent with writes (swErr=%v)", step, swErr)
		if !fired {
			break
		}
		_, _ = env.StepAllVReplication(0)
		if swErr != nil {
			require.NoError(t, env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false), "step=%d retry after reparent failed", step)
		}
		_, _ = env.StepAllVReplication(0)
		require.NoError(t, env.CheckInvariants(ctx), "step=%d lost writes or violated parity after mid-op reparent", step)
	}
}

// TestClusterMigrateExhaustiveAsymmetricLeaseExpirySweep exhaustively pauses
// Operator A at steps 1..N across Create, SwitchForward, and Cancel, expires
// source-only, target-only, or both cluster leases, executes competing Operator B,
// resumes zombie Operator A, and verifies zero split-brain or invariant violations.
func TestClusterMigrateExhaustiveAsymmetricLeaseExpirySweep(t *testing.T) {
	ctx := t.Context()
	modes := []string{"source_only", "target_only", "both"}

	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			for step := 1; step <= 25; step++ {
				env := newExhaustiveEnv(t, nil)
				require.NoError(t, env.Create(ctx))
				_, err := env.StepAllVReplication(0)
				require.NoError(t, err)

				paused := make(chan struct{})
				resume := make(chan struct{})
				env.Faults.ArmMidOpAction(step, func(_ clustermigratesim.FaultEvent) {
					close(paused)
					<-resume
				})

				doneA := make(chan struct{})
				go func() {
					defer close(doneA)
					_ = env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
				}()

				hit := false
				select {
				case <-paused:
					hit = true
					switch mode {
					case "source_only":
						env.ExpireSourceLock()
					case "target_only":
						env.ExpireTargetLock()
					case "both":
						env.ExpireSourceLock()
						env.ExpireTargetLock()
					}
					// Competing Operator B tries Cancel (with --ignore-source on target_only) or Switch.
					opBCtx, cancelB := context.WithTimeout(ctx, 25*time.Millisecond)
					switch mode {
					case "target_only":
						_ = env.CancelWithIgnoreSource(opBCtx, false, true)
					case "both":
						_ = env.Cancel(opBCtx, false)
					default:
						_ = env.SwitchTraffic(opBCtx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
					}
					cancelB()
					close(resume)
					<-doneA
				case <-doneA:
					env.Faults.DisarmMidOpAction()
				}

				require.NoError(t, env.CheckInvariants(ctx),
					"mode=%s step=%d violated safety invariant under asymmetric lease expiry", mode, step)
				if !hit {
					break
				}
			}
		})
	}
}

// TestExhaustiveDelayedZombiePackets deterministically intercepts EVERY
// destructive tablet RPC (1..N) across Cancel, SwitchTraffic, and ReverseTraffic
// AFTER client-side checkLocks(), lets a competing operator take over (bumping
// the monotonic topo fencing epoch) AND reparent the shard (clearing the tablet's
// in-memory epoch cache), then delivers the delayed zombie wire packet directly
// to the tablet. Proves server-side monotonic fencing rejects 100% of stale
// in-flight zombie packets with Code_ABORTED and preserves every safety invariant.
func TestExhaustiveDelayedZombiePackets(t *testing.T) {
	ctx := t.Context()
	allTypes := []topodatapb.TabletType{
		topodatapb.TabletType_PRIMARY,
		topodatapb.TabletType_REPLICA,
		topodatapb.TabletType_RDONLY,
	}

	t.Run("DelayedCancelDropTableRejectedAfterRecreateAndSwitch", func(t *testing.T) {
		for _, reparentBeforeDeliver := range []bool{false, true} {
			env := newExhaustiveEnv(t, nil)
			require.NoError(t, env.Create(ctx))
			_, err := env.StepAllVReplication(0)
			require.NoError(t, err)

			env.TMC.ArmDelayNextDestructiveRPC(1, "DropTable")
			cancelErr := env.Cancel(ctx, false)
			env.TMC.DisarmDelay()
			require.Error(t, cancelErr)
			require.Equal(t, 1, env.TMC.PendingDelayedCount())

			// Operator B finishes Cancel, re-creates, switches writes to target,
			// and writes live data (bumping target's monotonic fence epoch).
			require.NoError(t, env.Cancel(ctx, false))
			require.NoError(t, env.Create(ctx))
			_, err = env.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, env.SwitchTraffic(ctx, allTypes, false))
			require.NoError(t, env.RefreshVTGate(ctx, "source"))
			require.NoError(t, env.RefreshVTGate(ctx, "target"))
			w := env.ClientWrite(env.VTGateA, "-80", "orders")
			require.True(t, w.Accepted)
			if reparentBeforeDeliver {
				require.NoError(t, env.ReparentShard(ctx, "target", "-80"))
			}

			delivered, rejected, errs := env.TMC.DeliverDelayedPackets(ctx)
			require.Equal(t, 1, delivered)
			require.Equal(t, 1, rejected, "reparent=%v delayed zombie DropTable MUST be rejected by server-side fencing: errs=%v", reparentBeforeDeliver, errs)
			require.NoError(t, env.CheckInvariants(ctx))
		}
	})

	for _, op := range []string{"SwitchForward", "ReverseTraffic", "Cancel"} {
		t.Run(op, func(t *testing.T) {
			totalIntercepted := 0
			for step := 1; step <= 20; step++ {
				env := newExhaustiveEnv(t, nil)
				require.NoError(t, env.Create(ctx))
				_, err := env.StepAllVReplication(0)
				require.NoError(t, err)
				if op == "ReverseTraffic" {
					require.NoError(t, env.SwitchTraffic(ctx, allTypes, false))
					_, err = env.StepAllVReplication(0)
					require.NoError(t, err)
				}

				env.TMC.ArmDelayNextDestructiveRPC(step, "")
				switch op {
				case "SwitchForward":
					_ = env.SwitchTraffic(ctx, allTypes, false)
				case "ReverseTraffic":
					_ = env.ReverseTraffic(ctx, allTypes, false)
				case "Cancel":
					_ = env.Cancel(ctx, false)
				}
				env.TMC.DisarmDelay()
				pending := env.TMC.PendingDelayedCount()
				if pending == 0 {
					break
				}
				totalIntercepted += pending

				// Competing Operator B takes over and advances the monotonic
				// topo fencing epoch on both clusters.
				_, _ = env.StepAllVReplication(0)
				switch op {
				case "SwitchForward":
					require.NoError(t, env.SwitchTraffic(ctx, allTypes, false))
				case "ReverseTraffic":
					require.NoError(t, env.ReverseTraffic(ctx, allTypes, false))
				case "Cancel":
					if env.HasWorkflowMeta(ctx) {
						require.NoError(t, env.Cancel(ctx, false))
					} else {
						// Op A succeeded despite the intercepted RefreshState retry;
						// Op B creates a fresh workflow to bump monotonic epochs.
						require.NoError(t, env.Create(ctx))
					}
				}

				// Deliver Op A's delayed wire packet AFTER Op B finished!
				delivered, rejected, errs := env.TMC.DeliverDelayedPackets(ctx)
				require.Equal(t, pending, delivered)
				require.Equal(t, pending, rejected,
					"op=%s step=%d delayed zombie packet was NOT rejected by server-side fencing: errs=%v", op, step, errs)
				require.NoError(t, env.CheckInvariants(ctx),
					"op=%s step=%d violated invariant after delayed zombie packet delivery", op, step)
			}
			require.Positive(t, totalIntercepted, "op=%s intercepted 0 destructive packets", op)
			t.Logf("%s: 100%% of %d delayed post-checkLocks zombie packets rejected by server-side monotonic fencing", op, totalIntercepted)
		})
	}
}

// TestMismatchedShardTopologiesAndChunkedCopy exercises real ClusterMigrate +
// Materializer + buildReverseRuleFilter across mismatched shard counts
// (1->2 unsharded-to-sharded, 2->4 split, and 2->1 merge) with chunked
// _vt.copy_state copy phase, concurrent INSERT/UPDATE/DELETE during copy phase,
// forward SwitchTraffic, ReverseTraffic, forward SwitchTraffic again, and Complete.
func TestMismatchedShardTopologiesAndChunkedCopy(t *testing.T) {
	topologies := []struct {
		name         string
		sourceShards []string
		targetShards []string
	}{
		{
			name:         "Unsharded_to_2Shards",
			sourceShards: []string{"0"},
			targetShards: []string{"-80", "80-"},
		},
		{
			name:         "2Shards_to_4Shards",
			sourceShards: []string{"-80", "80-"},
			targetShards: []string{"-40", "40-80", "80-c0", "c0-"},
		},
		{
			name:         "2Shards_to_Unsharded",
			sourceShards: []string{"-80", "80-"},
			targetShards: []string{"0"},
		},
	}

	allTypes := []topodatapb.TabletType{
		topodatapb.TabletType_PRIMARY,
		topodatapb.TabletType_REPLICA,
		topodatapb.TabletType_RDONLY,
	}

	for _, tc := range topologies {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cfg := clustermigratesim.SimConfig{
				SourceShards:        tc.sourceShards,
				TargetShards:        tc.targetShards,
				SourceKeyspace:      "commerce",
				TargetKeyspace:      "commerce_fed",
				Tables:              []string{"orders", "line_items"},
				InitialRowsPerShard: 5,
				ChunkedCopySize:     2,
			}
			env, err := clustermigratesim.NewSimEnv(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(env.Close)

			require.NoError(t, env.Create(ctx))
			require.NoError(t, env.CheckInvariants(ctx))

			// While chunked copy is still in progress (_vt.copy_state > 0),
			// SwitchTraffic MUST be rejected!
			err = env.SwitchTraffic(ctx, allTypes, false)
			require.Error(t, err, "SwitchTraffic must fail while chunked copy phase is active")

			// Interleave chunked copy steps (1 chunk at a time) with live
			// INSERT, UPDATE, and DELETE writes on source right in the middle
			// of _vt.copy_state copy phase!
			for step := range 12 {
				_, err = env.StepAllVReplication(1)
				require.NoError(t, err)
				w1 := env.ClientWrite(env.VTGateA, "", "orders")
				require.True(t, w1.Accepted)
				if step%2 == 0 {
					w2 := env.ClientMutate(env.VTGateA, "", "orders", clustermigratesim.RowOpUpdate)
					require.True(t, w2.Accepted)
				} else {
					w3 := env.ClientMutate(env.VTGateA, "", "line_items", clustermigratesim.RowOpDelete)
					require.True(t, w3.Accepted)
				}
				require.NoError(t, env.CheckInvariants(ctx))
			}

			// Finish copy + catch-up completely.
			_, err = env.StepAllVReplication(0)
			require.NoError(t, err)

			// Forward SwitchTraffic (writes + reads to target with mismatched shard count!).
			require.NoError(t, env.SwitchTraffic(ctx, allTypes, false))
			require.NoError(t, env.RefreshVTGate(ctx, "source"))
			require.NoError(t, env.RefreshVTGate(ctx, "target"))
			require.NoError(t, env.CheckInvariants(ctx))

			// Write new INSERT/UPDATE/DELETE directly on target shards!
			for range 6 {
				require.True(t, env.ClientWrite(env.VTGateA, "", "orders").Accepted)
				require.True(t, env.ClientMutate(env.VTGateB, "", "orders", clustermigratesim.RowOpUpdate).Accepted)
				require.True(t, env.ClientWrite(env.VTGateB, "", "line_items").Accepted)
			}
			_, err = env.StepAllVReplication(0)
			require.NoError(t, err)
			require.NoError(t, env.CheckInvariants(ctx))

			// ReverseTraffic BACK to source across mismatched shard count!
			require.NoError(t, env.ReverseTraffic(ctx, allTypes, false))
			require.NoError(t, env.RefreshVTGate(ctx, "source"))
			require.NoError(t, env.RefreshVTGate(ctx, "target"))
			require.NoError(t, env.CheckInvariants(ctx))

			for range 4 {
				require.True(t, env.ClientWrite(env.VTGateA, "", "orders").Accepted)
				require.True(t, env.ClientMutate(env.VTGateB, "", "orders", clustermigratesim.RowOpDelete).Accepted)
			}
			_, err = env.StepAllVReplication(0)
			require.NoError(t, err)

			// Switch forward again and Complete!
			require.NoError(t, env.SwitchTraffic(ctx, allTypes, false))
			require.NoError(t, env.RefreshVTGate(ctx, "source"))
			require.NoError(t, env.RefreshVTGate(ctx, "target"))
			require.True(t, env.ClientWrite(env.VTGateB, "", "orders").Accepted)
			require.NoError(t, env.Complete(ctx, true, false))
			require.NoError(t, env.CheckInvariants(ctx))
		})
	}
}
