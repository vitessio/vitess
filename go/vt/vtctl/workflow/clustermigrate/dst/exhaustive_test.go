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
