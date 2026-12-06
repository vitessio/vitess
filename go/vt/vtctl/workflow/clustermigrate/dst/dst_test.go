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
)

// TestClusterMigrateDSTDeterminism proves that replaying the same master seed
// produces the exact same simulation trace, random fault counts, writes, and
// assertion evaluations.
func TestClusterMigrateDSTDeterminism(t *testing.T) {
	ctx := t.Context()
	cfg := SeedConfig{
		Seed:            20260401,
		Ticks:           80,
		ReadFaultProb:   0.10,
		WriteFaultProb:  0.18,
		AfterCommitProb: 0.06,
		RecordTrace:     true,
	}

	r1, err := RunSeed(ctx, cfg)
	require.NoError(t, err)
	r2, err := RunSeed(ctx, cfg)
	require.NoError(t, err)

	assert.Empty(t, r1.Catalog.Violations(), "seed=%d violated safety/liveness: %v", cfg.Seed, r1.Catalog.Violations())
	assert.Equal(t, r1.TicksExecuted, r2.TicksExecuted)
	assert.Equal(t, r1.ReadFaultsInjected, r2.ReadFaultsInjected)
	assert.Equal(t, r1.WriteFaultsInjected, r2.WriteFaultsInjected)
	assert.Equal(t, r1.WritesAccepted, r2.WritesAccepted)
	assert.Equal(t, r1.Trace, r2.Trace)
	assert.Equal(t, r1.Catalog.Snapshot(), r2.Catalog.Snapshot())
}

// TestClusterMigrateDSTCampaign runs an Antithesis-style multi-seed campaign
// with continuous random flaky faults (reads, writes, and rollbacks), nemesis
// chaos waves, and post-heal quiescence convergence, enforcing every Always,
// Sometimes, and Eventually property.
func TestClusterMigrateDSTCampaign(t *testing.T) {
	ctx := t.Context()
	res, err := RunCampaign(ctx, CampaignConfig{
		BaseSeed:            1,
		Seeds:               220,
		TicksPerSeed:        110,
		Workers:             4,
		ReadFaultProb:       0.08,
		WriteFaultProb:      0.16,
		AfterCommitProb:     0.06,
		RequireAllSometimes: true,
		StopOnFirstFailure:  true,
	})
	require.NoError(t, err)

	t.Logf("DST campaign summary (seeds=%d ticks=%d readFaults=%d writeFaults=%d writes=%d dur=%s):\n%s",
		res.SeedsCompleted, res.TotalTicks, res.TotalReadFaults, res.TotalWriteFaults,
		res.TotalWritesAccepted, res.Duration, res.Catalog.FormatSummary())

	require.False(t, res.Failed(true), "%s", res.FormatFailure())
	assert.Positive(t, res.TotalReadFaults, "expected random read RPC faults to fire")
	assert.Positive(t, res.TotalWriteFaults, "expected random write/rollback RPC faults to fire")
}

// TestClusterMigrateDSTFlakyRollbackStorm runs high-intensity flaky RPC storms
// (read=0.15, write=0.25) so multi-RPC failures happen inside Create/Switch
// rollbacks as well as forward paths, verifying safety and post-heal convergence.
func TestClusterMigrateDSTFlakyRollbackStorm(t *testing.T) {
	ctx := t.Context()
	res, err := RunCampaign(ctx, CampaignConfig{
		BaseSeed:            10000,
		Seeds:               40,
		TicksPerSeed:        90,
		Workers:             4,
		ReadFaultProb:       0.15,
		WriteFaultProb:      0.25,
		AfterCommitProb:     0.08,
		RequireAllSometimes: false,
		StopOnFirstFailure:  true,
	})
	require.NoError(t, err)

	t.Logf("Flaky rollback storm (seeds=%d readFaults=%d writeFaults=%d dur=%s)",
		res.SeedsCompleted, res.TotalReadFaults, res.TotalWriteFaults, res.Duration)

	require.False(t, res.Failed(false), "%s", res.FormatFailure())
	assert.Greater(t, res.TotalReadFaults, 20)
	assert.Greater(t, res.TotalWriteFaults, 20)
}

// TestClusterMigrateDSTConcurrentFlakyChaos races 2 concurrent operator actors
// against each other while random flaky faults, replica/shard/cluster partitions,
// caller disconnects, and mid-op client writes fire simultaneously under -race.
func TestClusterMigrateDSTConcurrentFlakyChaos(t *testing.T) {
	ctx := t.Context()
	res, err := RunCampaign(ctx, CampaignConfig{
		BaseSeed:            50000,
		Seeds:               50,
		TicksPerSeed:        80,
		Workers:             4,
		ReadFaultProb:       0.10,
		WriteFaultProb:      0.22,
		AfterCommitProb:     0.08,
		ConcurrentRate:      0.25,
		RequireAllSometimes: false,
		StopOnFirstFailure:  true,
	})
	require.NoError(t, err)

	t.Logf("Concurrent flaky chaos (seeds=%d ticks=%d readFaults=%d writeFaults=%d writes=%d dur=%s):\n%s",
		res.SeedsCompleted, res.TotalTicks, res.TotalReadFaults, res.TotalWriteFaults,
		res.TotalWritesAccepted, res.Duration, res.Catalog.FormatSummary())

	require.False(t, res.Failed(false), "%s", res.FormatFailure())
	var sawConcurrent bool
	for _, st := range res.Catalog.Snapshot() {
		if st.Name == "concurrent_op_race_under_flaky_faults" && st.Passed > 0 {
			sawConcurrent = true
		}
	}
	assert.True(t, sawConcurrent, "expected concurrent operator races to execute")
}

// TestClusterMigrateDSTLeaseExpiryZombieChaos injects real SimClock topo lock
// lease expirations mid-operation, runs a competing operator while Operator A is
// GC-paused, and wakes up zombie Operator A to verify CAS and lease fencing.
func TestClusterMigrateDSTLeaseExpiryZombieChaos(t *testing.T) {
	ctx := t.Context()
	res, err := RunCampaign(ctx, CampaignConfig{
		BaseSeed:            90000,
		Seeds:               60,
		TicksPerSeed:        90,
		Workers:             4,
		ReadFaultProb:       0.06,
		WriteFaultProb:      0.16,
		AfterCommitProb:     0.08,
		ConcurrentRate:      0.10,
		LeaseExpiryRate:     0.20,
		RequireAllSometimes: false,
		StopOnFirstFailure:  true,
	})
	require.NoError(t, err)

	t.Logf("Lease-expiry zombie chaos (seeds=%d ticks=%d dur=%s):\n%s",
		res.SeedsCompleted, res.TotalTicks, res.Duration, res.Catalog.FormatSummary())

	require.False(t, res.Failed(false), "%s", res.FormatFailure())
	var sawLeaseExpiry bool
	for _, st := range res.Catalog.Snapshot() {
		if st.Name == "topo_lock_lease_expired_zombie_race" && st.Passed > 0 {
			sawLeaseExpiry = true
		}
	}
	assert.True(t, sawLeaseExpiry, "expected real topo lock lease expiry zombie races to execute")
}
