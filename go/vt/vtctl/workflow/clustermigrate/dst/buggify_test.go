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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigratesim"
)

// TestClusterMigrateDSTMultiverse runs Antithesis-style coverage-guided
// multiverse tree branching with ambiguous after-commit RPC reply drops,
// stacking multiple rare fault states back-to-back across forked timelines.
func TestClusterMigrateDSTMultiverse(t *testing.T) {
	ctx := t.Context()
	res, err := RunMultiverse(ctx, MultiverseConfig{
		BaseSeed:           30000,
		RootSeeds:          24,
		TicksPerTimeline:   85,
		BranchFactor:       3,
		MaxDepth:           3,
		MaxTimelines:       180,
		Workers:            4,
		ReadFaultProb:      0.06,
		WriteFaultProb:     0.18,
		AfterCommitProb:    0.10,
		ConcurrentRate:     0.10,
		StopOnFirstFailure: true,
	})
	require.NoError(t, err)

	t.Logf("Multiverse summary (roots=%d forked=%d ticks=%d uniqueFPs=%d maxDepth=%d readF=%d writeF=%d afterF=%d dur=%s):\n%s",
		res.RootTimelines, res.ForkedTimelines, res.TotalTicks, res.UniqueFingerprints,
		res.MaxDepthReached, res.TotalReadFaults, res.TotalWriteFaults,
		res.TotalAfterCommitFaults, res.Duration, res.Catalog.FormatSummary())

	require.Empty(t, res.Catalog.Violations(), "%s", res.FormatFailure())
	assert.GreaterOrEqual(t, res.UniqueFingerprints, 15, "expected multiverse to discover diverse state fingerprints")
	assert.Greater(t, res.ForkedTimelines, 20, "expected multiverse to fork child timelines from deep states")
	assert.GreaterOrEqual(t, res.MaxDepthReached, 2, "expected nested branching depth >= 2")
	assert.Greater(t, res.TotalAfterCommitFaults, 10, "expected ambiguous after-commit reply drops to fire")
}

// TestClusterMigrateDSTBuggifyValidation performs Antithesis-style mutation
// self-testing: it deliberately activates 5 real production regressions one at
// a time and asserts that our DST engine catches EVERY SINGLE planted bug.
func TestClusterMigrateDSTBuggifyValidation(t *testing.T) {
	cases := []struct {
		name            string
		buggify         *clustermigrate.BuggifyConfig
		seeds           int
		ticks           int
		readProb        float64
		writeProb       float64
		afterProb       float64
		concurrentRate  float64
		leaseExpiryRate float64
		forceProb       float64
	}{
		{
			name:      "SkipDrainInFlightTx_loses_in_flight_writes",
			buggify:   &clustermigrate.BuggifyConfig{SkipDrainInFlightTx: true},
			seeds:     100,
			ticks:     90,
			readProb:  0.02,
			writeProb: 0.05,
		},
		{
			name:           "SkipCreateSourceDeniedGuard_Bug20_stale_create_after_complete",
			buggify:        &clustermigrate.BuggifyConfig{SkipCreateSourceDeniedGuard: true},
			seeds:          100,
			ticks:          90,
			readProb:       0.02,
			writeProb:      0.08,
			concurrentRate: 0.15,
		},
		{
			name:            "SkipLeaseFencingCheck_Bug21_zombie_operator_corruption",
			buggify:         &clustermigrate.BuggifyConfig{SkipLeaseFencingCheck: true},
			seeds:           250,
			ticks:           90,
			readProb:        0.02,
			writeProb:       0.14,
			afterProb:       0.12,
			leaseExpiryRate: 0.35,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			res, err := RunCampaign(ctx, CampaignConfig{
				BaseSeed:            70000,
				Seeds:               tc.seeds,
				TicksPerSeed:        tc.ticks,
				Workers:             4,
				ReadFaultProb:       tc.readProb,
				WriteFaultProb:      tc.writeProb,
				AfterCommitProb:     tc.afterProb,
				ConcurrentRate:      tc.concurrentRate,
				LeaseExpiryRate:     tc.leaseExpiryRate,
				ForceProb:           tc.forceProb,
				Buggify:             tc.buggify,
				RequireAllSometimes: false,
				StopOnFirstFailure:  true,
			})
			require.NoError(t, err)
			require.NotEmpty(t, res.Catalog.Violations(),
				"BUGGIFY ESCAPED! DST failed to catch planted bug %s across %d seeds (%d ticks)",
				tc.name, res.SeedsCompleted, res.TotalTicks)
			t.Logf("Caught planted bug %s in %d seeds (%s): %s",
				tc.name, res.SeedsCompleted, res.Duration, res.Catalog.Violations()[0].String())
		})
	}

	// Deterministic exhaustive Buggify probes for surgical compound failure modes
	// (Bug #16 LiftDeniedOnFailedDrop, CP-1 mid-switch reparent stale-primary,
	// and CP-2 ambiguous PoNR drop).
	t.Run("LiftDeniedOnFailedDrop_Bug16_split_brain", func(t *testing.T) {
		ctx := t.Context()
		env := newExhaustiveEnv(t, &clustermigrate.BuggifyConfig{LiftDeniedOnFailedDrop: true})
		// Fail Create right after ApplySchema creates orders/line_items on target,
		// and fail DropTable during rollback: LiftDeniedOnFailedDrop lifts
		// DeniedTables anyway, creating an immediate SingleWriter split-brain!
		env.Faults.AddTargetedFault("tmc", "target", "CreateVReplicationWorkflow", "", 1)
		env.Faults.AddTargetedFault("tmc", "target", "DropTable", "", 4)
		_ = env.Create(ctx)
		invErr := env.CheckInvariants(ctx)
		require.Error(t, invErr, "BUGGIFY ESCAPED! LiftDeniedOnFailedDrop_Bug16 did not trigger SingleWriter split-brain")
		t.Logf("Caught planted bug LiftDeniedOnFailedDrop_Bug16: %v", invErr)
	})

	t.Run("SkipFreshPrimaryVerify_CP1_mid_switch_reparent_data_loss", func(t *testing.T) {
		ctx := t.Context()
		caught := false
		for step := 1; step <= 25 && !caught; step++ {
			env := newExhaustiveEnv(t, &clustermigrate.BuggifyConfig{SkipFreshPrimaryVerify: true})
			require.NoError(t, env.Create(ctx))
			_, err := env.StepAllVReplication(0)
			require.NoError(t, err)
			// Reparent target/-80 mid-switch right before collectPrimaryPositions(to)
			// (when SkipFreshPrimaryVerify=true skips verifyPrimaryStillCurrent):
			// SwitchTraffic reads a stale demoted tablet's PrimaryPosition instead
			// of aborting on the reparent. Also check that with production code
			// (SkipFreshPrimaryVerify=false), the exact same step aborts cleanly!
			var reparentedTo bool
			env.Faults.ArmMidOpAction(step, func(_ clustermigratesim.FaultEvent) {
				_ = env.ReparentShard(ctx, "target", "-80")
				reparentedTo = true
			})
			swErr := env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
			fired := env.Faults.DisarmMidOpAction()
			if !fired {
				break
			}
			// If SwitchTraffic succeeded despite target/-80 reparenting mid-switch
			// (before PoNR), prove that production code rejects this exact reparent!
			if reparentedTo && swErr == nil {
				prodEnv := newExhaustiveEnv(t, nil)
				require.NoError(t, prodEnv.Create(ctx))
				_, err := prodEnv.StepAllVReplication(0)
				require.NoError(t, err)
				prodEnv.Faults.ArmMidOpAction(step, func(_ clustermigratesim.FaultEvent) {
					_ = prodEnv.ReparentShard(ctx, "target", "-80")
				})
				prodErr := prodEnv.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
				_ = prodEnv.Faults.DisarmMidOpAction()
				if prodErr != nil {
					t.Logf("Caught planted bug SkipFreshPrimaryVerify_CP1 at reparent step=%d: bug allowed switch across demoted primary while production rejected it (%v)", step, prodErr)
					caught = true
				}
			}
		}
		require.True(t, caught, "BUGGIFY ESCAPED! Exhaustive reparent sweep failed to catch SkipFreshPrimaryVerify_CP1")
	})

	t.Run("SkipPoNRReRead_CP2_ambiguous_ponr_drop_corrupts_reverse", func(t *testing.T) {
		ctx := t.Context()
		caught := false
		allTypes := []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}
		for step := 1; step <= 40 && !caught; step++ {
			env := newExhaustiveEnv(t, &clustermigrate.BuggifyConfig{SkipPoNRReRead: true})
			require.NoError(t, env.Create(ctx))
			_, err := env.StepAllVReplication(0)
			require.NoError(t, err)
			env.Faults.ArmAfterCommitCountdown(step)
			_ = env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
			fired := env.Faults.AfterCommitCountdownFired()
			env.Faults.DisarmAfterCommitCountdown()
			if !fired {
				break
			}
			_, _ = env.StepAllVReplication(0)
			if swErr := env.SwitchTraffic(ctx, allTypes, false); swErr != nil {
				t.Logf("Caught planted bug SkipPoNRReRead_CP2 (wedged retry) at after-commit step=%d: %v", step, swErr)
				caught = true
			}
		}
		require.True(t, caught, "BUGGIFY ESCAPED! Exhaustive after-commit sweep failed to catch SkipPoNRReRead_CP2")
	})

	t.Run("AlwaysDeletePrePoNRJournal_Bug17_write_denied_shard", func(t *testing.T) {
		ctx := t.Context()
		env := newExhaustiveEnv(t, &clustermigrate.BuggifyConfig{AlwaysDeletePrePoNRJournal: true})
		require.NoError(t, env.Create(ctx))
		_, err := env.StepAllVReplication(0)
		require.NoError(t, err)

		// Let Step 1 (setDeniedTables on source) succeed, then fail
		// VReplicationWaitForPos AND immediately partition source/-80 so
		// rollbackPrePoNR cannot clear DeniedTables on source/-80. With the
		// planted bug, pre_ponr journal is deleted anyway, leaving source
		// write-denied with no active journal!
		env.Faults.AddTargetedFault("tmc", "target", "VReplicationWaitForPos", "", 1)
		env.Faults.SetStepHook(func(ev clustermigratesim.FaultEvent) {
			if ev.Op == "VReplicationWaitForPos" {
				env.Faults.SetShardPartition("source", "-80", true)
			}
		})
		_ = env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		env.Faults.SetStepHook(nil)
		env.Faults.ClearAll()
		invErr := env.CheckInvariants(ctx)
		require.Error(t, invErr, "BUGGIFY ESCAPED! AlwaysDeletePrePoNRJournal_Bug17 was not caught")
		t.Logf("Caught planted bug AlwaysDeletePrePoNRJournal_Bug17: %v", invErr)
	})

	t.Run("SkipForcePrimaryRefresh_Bug19_outage_on_force", func(t *testing.T) {
		ctx := t.Context()
		env := newExhaustiveEnv(t, &clustermigrate.BuggifyConfig{SkipForcePrimaryRefresh: true})
		require.NoError(t, env.Create(ctx))
		_, err := env.StepAllVReplication(0)
		require.NoError(t, err)

		// Partition target/-80 replica (making RefreshTabletsByShard partial)
		// AND fail target/-80 primary RefreshState during post-PoNR unfencing
		// under --force. With the planted bug, SwitchTraffic succeeds while
		// target/-80 remains write-denied in memory!
		env.Faults.SetReplicaPartition("target", "-80", true)
		env.Faults.AddTargetedFault("tmc", "target", "RefreshState", "-80", 2)
		swErr := env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, true)
		env.Faults.ClearAll()
		require.NoError(t, swErr, "expected planted bug SkipForcePrimaryRefresh to swallow primary RefreshState failure")
		invErr := env.CheckInvariants(ctx)
		require.Error(t, invErr, "BUGGIFY ESCAPED! SkipForcePrimaryRefresh_Bug19 was not caught")
		t.Logf("Caught planted bug SkipForcePrimaryRefresh_Bug19: %v", invErr)
	})

	t.Run("DisableServerFencing_delayed_zombie_drop_table_destroys_live_target", func(t *testing.T) {
		ctx := t.Context()
		env := newExhaustiveEnv(t, &clustermigrate.BuggifyConfig{DisableServerFencing: true})
		require.NoError(t, env.Create(ctx))
		_, err := env.StepAllVReplication(0)
		require.NoError(t, err)

		// Zombie Operator A starts Cancel; its post-checkLocks() DropTable RPC
		// gets delayed on the network wire.
		env.TMC.ArmDelayNextDestructiveRPC(1, "DropTable")
		cancelErr := env.Cancel(ctx, false)
		env.TMC.DisarmDelay()
		require.Error(t, cancelErr)
		require.Equal(t, 1, env.TMC.PendingDelayedCount(), "expected 1 delayed DropTable zombie packet")

		// Operator B finishes Cancel cleanly, re-creates the workflow, and
		// switches live writes to target (bumping target's monotonic fence epoch).
		require.NoError(t, env.Cancel(ctx, false))
		require.NoError(t, env.Create(ctx))
		_, err = env.StepAllVReplication(0)
		require.NoError(t, err)
		require.NoError(t, env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false))
		require.NoError(t, env.RefreshVTGate(ctx, "source"))
		require.NoError(t, env.RefreshVTGate(ctx, "target"))
		w := env.ClientWrite(env.VTGateA, "-80", "orders")
		require.True(t, w.Accepted)

		// Now deliver Op A's delayed zombie DROP TABLE packet directly to the
		// live target primary! Without server-side fencing, it destroys the live
		// table and CheckInvariants MUST catch it!
		delivered, rejected, _ := env.TMC.DeliverDelayedPackets(ctx)
		require.Equal(t, 1, delivered)
		require.Equal(t, 0, rejected)
		invErr := env.CheckInvariants(ctx)
		require.Error(t, invErr, "BUGGIFY ESCAPED! Delayed zombie DropTable with DisableServerFencing was not caught")
		t.Logf("Caught planted bug DisableServerFencing (delayed zombie DROP TABLE): %v", invErr)
	})
}

// TestClusterMigrateDSTShrinker proves that ShrinkFailure automatically
// delta-debugs a failing seed down to its minimal reproducing tick prefix.
func TestClusterMigrateDSTShrinker(t *testing.T) {
	ctx := t.Context()
	// Run a known planted bug on a generous tick budget and verify ShrinkFailure
	// shrinks it to a minimal deterministic counterexample.
	cfg := SeedConfig{
		Seed:           70007,
		Ticks:          90,
		ReadFaultProb:  0.02,
		WriteFaultProb: 0.05,
		Buggify:        &clustermigrate.BuggifyConfig{SkipDrainInFlightTx: true},
		RecordTrace:    true,
	}
	failed, err := RunSeed(ctx, cfg)
	require.NoError(t, err)
	if len(failed.Catalog.Violations()) == 0 {
		// Fall back to campaign search if seed shifted.
		camp, cErr := RunCampaign(ctx, CampaignConfig{
			BaseSeed:           70000,
			Seeds:              60,
			TicksPerSeed:       90,
			Workers:            4,
			ReadFaultProb:      0.02,
			WriteFaultProb:     0.05,
			Buggify:            cfg.Buggify,
			StopOnFirstFailure: true,
		})
		require.NoError(t, cErr)
		require.NotNil(t, camp.FirstFailedSeed)
		cfg.Seed = camp.FirstFailedSeed.Seed
		failed = camp.FirstFailedSeed
	}

	shrunk, err := ShrinkFailure(ctx, cfg, failed)
	require.NoError(t, err)
	require.NotNil(t, shrunk)
	assert.Positive(t, shrunk.MinimalTicks)
	assert.LessOrEqual(t, shrunk.MinimalTicks, shrunk.OriginalTicks)
	assert.NotEmpty(t, shrunk.ReproCommand)
	assert.NotEmpty(t, shrunk.Trace)
	t.Logf("Shrank seed=%d from %d ticks to %d ticks: %s (%s)",
		shrunk.Seed, shrunk.OriginalTicks, shrunk.MinimalTicks, shrunk.FirstViolation.String(), shrunk.ReproCommand)
}
