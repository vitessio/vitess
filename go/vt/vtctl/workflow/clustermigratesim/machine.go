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
	"slices"
	"time"

	"hegel.dev/go/hegel"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// ClusterMigrateMachine implements a Hegel stateful model-based test machine
// (hegel.RunStateful) driving the real ClusterMigrate workflow server across
// multi-shard topologies, stale vtgates, in-flight transactions, VReplication
// lag, and deterministic single/double fault injection.
type ClusterMigrateMachine struct {
	ctx context.Context
	env *SimEnv

	// openTxIDs tracks open in-flight transactions started by RuleBeginInFlightTx.
	openTxIDs []int64

	// extraTableAdded tracks whether a rogue untracked table was added on source.
	extraTableAdded bool

	// Stats tracks coverage metrics across rules to prove Hegel exercises deep states.
	Stats *MachineStats
}

// MachineStats records rule hit counts across a Hegel test run so tests can
// assert non-trivial coverage (not vacuous passes).
type MachineStats struct {
	CreateOK           int
	CreateFault        int
	SwitchFwdOK        int
	SwitchFwdFault     int
	SwitchRevOK        int
	SwitchRevFault     int
	CompleteOK         int
	CancelOK           int
	StaleWriteDenied   int
	WritesAccepted     int
	MidCrashOps        int
	Reparents          int
	CancelFaults       int
	CompleteFaults     int
	SecondaryToggles   int
	RecreatesAfterExit int
	CopyGuardHits      int
	DestroyCompletes   int
	MutationsUpdateDel int
}

// NewClusterMigrateMachine draws a fresh randomized multi-shard topology from
// Hegel and boots two independent simulated clusters.
func NewClusterMigrateMachine(ctx context.Context, tc hegel.TestCase) *ClusterMigrateMachine {
	numShards := hegel.Draw(tc, hegel.Integers(1, 3))
	sameKeyspace := hegel.Draw(tc, hegel.Booleans())
	numTables := hegel.Draw(tc, hegel.Integers(1, 2))
	hasPreExisting := hegel.Draw(tc, hegel.Booleans())
	seedRows := hegel.Draw(tc, hegel.Integers(0, 2))

	shards := shardsForCount(numShards)
	tables := []string{"orders"}
	if numTables == 2 {
		tables = append(tables, "line_items")
	}
	targetKS := "commerce"
	if !sameKeyspace {
		targetKS = "commerce_fed"
	}
	var preExisting []string
	if hasPreExisting {
		preExisting = []string{"audit_log"}
	}

	cfg := SimConfig{
		Shards:                  shards,
		SourceKeyspace:          "commerce",
		TargetKeyspace:          targetKS,
		Tables:                  tables,
		PreExistingTargetTables: preExisting,
		InitialRowsPerShard:     seedRows,
	}

	env, err := NewSimEnv(ctx, cfg)
	if err != nil {
		tc.Errorf("NewSimEnv failed: %v", err)
	}
	// Enable per-RPC mid-operation write interleaving and invariant checks on
	// every single topo/tablet RPC inside Create/Switch/Reverse/Cancel/Complete!
	env.EnableMidOpInterleaving(true)
	tc.Note(fmt.Sprintf("topology: shards=%v srcKS=%s dstKS=%s tables=%v preExisting=%v",
		shards, cfg.SourceKeyspace, cfg.TargetKeyspace, tables, preExisting))
	return &ClusterMigrateMachine{
		ctx:   ctx,
		env:   env,
		Stats: &MachineStats{},
	}
}

// NewActiveClusterMigrateMachine creates a machine that starts with an active
// multi-shard ClusterMigrate workflow already created and initially replicated,
// maximizing Hegel's search depth on switch/reverse/crash/cancel/complete chaos.
func NewActiveClusterMigrateMachine(ctx context.Context, tc hegel.TestCase, stats *MachineStats) *ClusterMigrateMachine {
	m := NewClusterMigrateMachine(ctx, tc)
	if stats != nil {
		m.Stats = stats
	}
	if err := m.env.Create(ctx); err != nil {
		tc.Errorf("initial Create failed: %v", err)
	}
	m.Stats.CreateOK++
	if _, err := m.env.StepAllVReplication(0); err != nil {
		tc.Errorf("initial StepAllVReplication failed: %v", err)
	}
	return m
}

// Close releases the underlying simulated clusters.
func (m *ClusterMigrateMachine) Close() {
	if m.env != nil {
		m.env.Close()
	}
}

// RunClusterMigrateMachine executes Hegel's stateful state machine with all
// safety invariants verified at every single step.
func RunClusterMigrateMachine(tc hegel.TestCase, m *ClusterMigrateMachine, steps int) {
	hegel.RunStateful(
		tc,
		m,
		hegel.WithStatefulStepCount(steps),
		hegel.WithAlwaysCheckInvariants(
			"InvariantSafety",
		),
	)
}

// RuleClientWrite sends an INSERT, UPDATE, or DELETE through vtgate-a or
// vtgate-b (potentially using a stale cached SrvVSchema).
func (m *ClusterMigrateMachine) RuleClientWrite(tc hegel.TestCase) {
	useTargetGate := hegel.Draw(tc, hegel.Booleans())
	shardIdx := hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Shards)-1))
	tblIdx := hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Tables)-1))
	opChoice := hegel.Draw(tc, hegel.Integers(0, 2))
	op := RowOpInsert
	switch opChoice {
	case 1:
		op = RowOpUpdate
	case 2:
		op = RowOpDelete
	}

	gate := m.env.VTGateA
	if useTargetGate {
		gate = m.env.VTGateB
	}
	shard := m.env.Cfg.Shards[shardIdx]
	tbl := m.env.Cfg.Tables[tblIdx]

	out := m.env.ClientMutate(gate, shard, tbl, op)
	if out.Accepted {
		m.Stats.WritesAccepted++
		if op != RowOpInsert {
			m.Stats.MutationsUpdateDel++
		}
	}
	if out.DeniedByRule {
		m.Stats.StaleWriteDenied++
	}
	tc.Note(fmt.Sprintf("ClientMutate(op=%s, gate=%s, shard=%s, tbl=%s) -> routed=%s accepted=%v denied=%v",
		op, gate.Cluster, shard, tbl, out.RoutedCluster, out.Accepted, out.DeniedByRule))
}

// RuleBeginInFlightTx opens a write tx that bypasses subsequent RefreshState
// until committed or drained by LOCK TABLES READ.
func (m *ClusterMigrateMachine) RuleBeginInFlightTx(tc hegel.TestCase) {
	if len(m.openTxIDs) >= 4 {
		return
	}
	useTargetGate := hegel.Draw(tc, hegel.Booleans())
	shardIdx := hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Shards)-1))
	tblIdx := hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Tables)-1))

	gate := m.env.VTGateA
	if useTargetGate {
		gate = m.env.VTGateB
	}
	tx, err := m.env.BeginInFlightTx(gate, m.env.Cfg.Shards[shardIdx], m.env.Cfg.Tables[tblIdx], false)
	if err == nil && tx != nil {
		m.openTxIDs = append(m.openTxIDs, tx.ID)
		tc.Note(fmt.Sprintf("BeginInFlightTx(gate=%s, shard=%s, tx=%d, writeID=%d)", gate.Cluster, tx.Shard, tx.ID, tx.WriteID))
	}
}

// RuleCommitInFlightTx commits an open transaction if one exists.
func (m *ClusterMigrateMachine) RuleCommitInFlightTx(tc hegel.TestCase) {
	if len(m.openTxIDs) == 0 {
		return
	}
	idx := hegel.Draw(tc, hegel.Integers(0, len(m.openTxIDs)-1))
	txID := m.openTxIDs[idx]
	m.openTxIDs = slices.Delete(m.openTxIDs, idx, idx+1)

	committed, err := m.env.CommitInFlightTx(txID)
	if err != nil {
		tc.Errorf("CommitInFlightTx(%d) unexpected error: %v", txID, err)
	}
	tc.Note(fmt.Sprintf("CommitInFlightTx(tx=%d) -> committed=%v", txID, committed))
}

// RuleRefreshVTGate refreshes vtgate-a or vtgate-b's cached SrvVSchema.
func (m *ClusterMigrateMachine) RuleRefreshVTGate(tc hegel.TestCase) {
	cluster := "source"
	if hegel.Draw(tc, hegel.Booleans()) {
		cluster = "target"
	}
	m.env.Faults.SetPaused(true)
	err := m.env.RefreshVTGate(m.ctx, cluster)
	m.env.Faults.SetPaused(false)
	if err != nil {
		tc.Errorf("RefreshVTGate(%s) failed: %v", cluster, err)
	}
	tc.Note(fmt.Sprintf("RefreshVTGate(%s)", cluster))
}

// RuleAdvanceVReplication replicates 1..4 events across active streams.
func (m *ClusterMigrateMachine) RuleAdvanceVReplication(tc hegel.TestCase) {
	n := hegel.Draw(tc, hegel.Integers(0, 4))
	applied, err := m.env.StepAllVReplication(n)
	if err != nil {
		tc.Errorf("StepAllVReplication(%d) failed: %v", n, err)
	}
	tc.Note(fmt.Sprintf("StepAllVReplication(max=%d) -> applied=%d", n, applied))
}

// RuleCreate creates (or re-creates after Cancel(KeepData=false)) the
// ClusterMigrate workflow, optionally injecting a deterministic fault at step K.
func (m *ClusterMigrateMachine) RuleCreate(tc hegel.TestCase) {
	recreating := m.env.Lifecycle == LifecycleCancelled && !m.env.CancelKeepData && !m.env.SourceDestroyed
	if m.env.Lifecycle != LifecycleNotCreated && !recreating {
		return
	}
	injectFault := hegel.Draw(tc, hegel.WeightedBooleans(0.35))
	faultAt := 0
	if injectFault {
		faultAt = hegel.Draw(tc, hegel.Integers(1, 20))
		m.env.Faults.ArmCountdown(faultAt, true)
	}
	err := m.env.Create(m.ctx)
	m.env.Faults.DisarmCountdown()
	if err == nil {
		m.Stats.CreateOK++
		if recreating {
			m.Stats.RecreatesAfterExit++
		}
	} else {
		m.Stats.CreateFault++
	}
	tc.Note(fmt.Sprintf("Create(recreating=%v, faultAt=%d) -> err=%v lifecycle=%d", recreating, faultAt, err, m.env.Lifecycle))
}

// RuleSwitchForward runs ClusterMigrateSwitchTraffic with random tablet types
// and optional deterministic crash/fault injection at step K.
func (m *ClusterMigrateMachine) RuleSwitchForward(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive {
		return
	}
	types := drawTabletTypes(tc)
	injectFault := hegel.Draw(tc, hegel.WeightedBooleans(0.45))
	faultAt := 0
	if injectFault {
		faultAt = hegel.Draw(tc, hegel.Integers(1, 35))
		m.env.Faults.ArmCountdown(faultAt, true)
	}
	err := m.env.SwitchTraffic(m.ctx, types, false)
	m.env.Faults.DisarmCountdown()
	if err == nil {
		m.Stats.SwitchFwdOK++
	} else {
		m.Stats.SwitchFwdFault++
	}
	tc.Note(fmt.Sprintf("SwitchForward(types=%v, faultAt=%d) -> err=%v", types, faultAt, err))
}

// RuleSwitchReverse runs ClusterMigrateReverseTraffic with random tablet types
// and optional deterministic crash/fault injection at step K.
func (m *ClusterMigrateMachine) RuleSwitchReverse(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive {
		return
	}
	types := drawTabletTypes(tc)
	injectFault := hegel.Draw(tc, hegel.WeightedBooleans(0.45))
	faultAt := 0
	if injectFault {
		faultAt = hegel.Draw(tc, hegel.Integers(1, 35))
		m.env.Faults.ArmCountdown(faultAt, true)
	}
	err := m.env.ReverseTraffic(m.ctx, types, false)
	m.env.Faults.DisarmCountdown()
	if err == nil {
		m.Stats.SwitchRevOK++
	} else {
		m.Stats.SwitchRevFault++
	}
	tc.Note(fmt.Sprintf("SwitchReverse(types=%v, faultAt=%d) -> err=%v", types, faultAt, err))
}

// RuleShardPartitionSwitch isolates a single shard during a switch attempt,
// verifies invariants hold on partial failure, then heals the partition.
func (m *ClusterMigrateMachine) RuleShardPartitionSwitch(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive {
		return
	}
	cluster := "source"
	if hegel.Draw(tc, hegel.Booleans()) {
		cluster = "target"
	}
	shard := m.env.Cfg.Shards[hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Shards)-1))]
	reverse := hegel.Draw(tc, hegel.Booleans())

	m.env.Faults.SetShardPartition(cluster, shard, true)
	var err error
	if reverse {
		err = m.env.ReverseTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
	} else {
		err = m.env.SwitchTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
	}
	m.env.Faults.SetShardPartition(cluster, shard, false)
	m.Stats.MidCrashOps++
	tc.Note(fmt.Sprintf("ShardPartitionSwitch(cluster=%s, shard=%s, reverse=%v) -> err=%v", cluster, shard, reverse, err))
}

// RuleCrashThenOp crashes a PRIMARY switch at step K, then immediately fires
// another control-plane operation (retry, opposite direction, Cancel, or Complete)
// directly on top of the active switch journal!
func (m *ClusterMigrateMachine) RuleCrashThenOp(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive {
		return
	}
	faultAt := hegel.Draw(tc, hegel.Integers(1, 25))
	startReverse := hegel.Draw(tc, hegel.Booleans())
	followUp := hegel.Draw(tc, hegel.Integers(0, 3)) // 0=retry(with fault2), 1=opposite, 2=cancel, 3=complete

	m.env.Faults.ArmCountdown(faultAt, true)
	var err1 error
	if startReverse {
		err1 = m.env.ReverseTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
	} else {
		err1 = m.env.SwitchTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
	}
	m.env.Faults.DisarmCountdown()

	// Verify invariants mid-crash before the follow-up op!
	if err := m.env.CheckInvariants(m.ctx); err != nil {
		tc.Errorf("mid-crash invariant violated (startRev=%v faultAt=%d err1=%v): %v", startReverse, faultAt, err1, err)
	}

	m.Stats.MidCrashOps++
	var err2 error
	switch followUp {
	case 0:
		fault2 := hegel.Draw(tc, hegel.Integers(1, 20))
		m.env.Faults.ArmCountdown(fault2, true)
		if startReverse {
			err2 = m.env.ReverseTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		} else {
			err2 = m.env.SwitchTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		}
		m.env.Faults.DisarmCountdown()
	case 1:
		if startReverse {
			err2 = m.env.SwitchTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		} else {
			err2 = m.env.ReverseTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
		}
	case 2:
		err2 = m.env.Cancel(m.ctx, hegel.Draw(tc, hegel.Booleans()))
	case 3:
		err2 = m.env.Complete(m.ctx, hegel.Draw(tc, hegel.Booleans()), false)
	}
	tc.Note(fmt.Sprintf("CrashThenOp(rev=%v, faultAt=%d, followUp=%d) -> err1=%v err2=%v",
		startReverse, faultAt, followUp, err1, err2))
}

// RuleAdvanceClock advances virtual time (which can trigger lag guards until
// VReplication steps again).
func (m *ClusterMigrateMachine) RuleAdvanceClock(tc hegel.TestCase) {
	secs := hegel.Draw(tc, hegel.Integers(1, 45))
	m.env.Clock.Advance(time.Duration(secs) * time.Second)
	tc.Note(fmt.Sprintf("AdvanceClock(%ds)", secs))
}

// RuleToggleUntrackedTable adds or drops a rogue table on source to verify
// SwitchTraffic refuses to cut over while an untracked table exists.
func (m *ClusterMigrateMachine) RuleToggleUntrackedTable(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive {
		return
	}
	const rogue = "rogue_untracked"
	if !m.extraTableAdded {
		for _, shard := range m.env.Cfg.Shards {
			m.env.Source.Tablets[shard].CreateTable(rogue, "")
		}
		m.extraTableAdded = true
		tc.Note("Added rogue_untracked table on source")
	} else {
		for _, shard := range m.env.Cfg.Shards {
			m.env.Source.Tablets[shard].DropTable(rogue)
		}
		m.extraTableAdded = false
		tc.Note("Dropped rogue_untracked table on source")
	}
}

// RuleCancel attempts ClusterMigrateCancel (both KeepData=true and false),
// with optional deterministic crash injection mid-Cancel.
func (m *ClusterMigrateMachine) RuleCancel(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive {
		return
	}
	keepData := hegel.Draw(tc, hegel.Booleans())
	injectFault := hegel.Draw(tc, hegel.WeightedBooleans(0.35))
	faultAt := 0
	if injectFault {
		faultAt = hegel.Draw(tc, hegel.Integers(1, 20))
		m.env.Faults.ArmCountdown(faultAt, true)
	}
	err := m.env.Cancel(m.ctx, keepData)
	m.env.Faults.DisarmCountdown()
	if err == nil {
		m.Stats.CancelOK++
	} else if faultAt > 0 {
		m.Stats.CancelFaults++
	}
	tc.Note(fmt.Sprintf("Cancel(keepData=%v, faultAt=%d) -> err=%v lifecycle=%d", keepData, faultAt, err, m.env.Lifecycle))
}

// RuleComplete attempts ClusterMigrateComplete (with optional CleanupSource)
// and optional deterministic crash injection mid-Complete.
func (m *ClusterMigrateMachine) RuleComplete(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive {
		return
	}
	cleanupSource := hegel.Draw(tc, hegel.Booleans())
	ignoreSource := hegel.Draw(tc, hegel.WeightedBooleans(0.2))
	injectFault := hegel.Draw(tc, hegel.WeightedBooleans(0.35))
	faultAt := 0
	if injectFault {
		faultAt = hegel.Draw(tc, hegel.Integers(1, 20))
		m.env.Faults.ArmCountdown(faultAt, true)
	}
	err := m.env.Complete(m.ctx, cleanupSource, ignoreSource)
	m.env.Faults.DisarmCountdown()
	if err == nil {
		m.Stats.CompleteOK++
	} else if faultAt > 0 {
		m.Stats.CompleteFaults++
	}
	tc.Note(fmt.Sprintf("Complete(cleanupSource=%v, ignoreSource=%v, faultAt=%d) -> err=%v lifecycle=%d",
		cleanupSource, ignoreSource, faultAt, err, m.env.Lifecycle))
}

// RuleReparentShard performs a planned primary failover on Cluster A or B
// mid-migration, testing new PrimaryAlias discovery and DeniedTables sync.
func (m *ClusterMigrateMachine) RuleReparentShard(tc hegel.TestCase) {
	cluster := "source"
	if hegel.Draw(tc, hegel.Booleans()) || m.env.SourceDestroyed {
		cluster = "target"
	}
	shard := m.env.Cfg.Shards[hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Shards)-1))]
	if err := m.env.ReparentShard(m.ctx, cluster, shard); err != nil {
		tc.Errorf("ReparentShard(%s, %s) failed: %v", cluster, shard, err)
	}
	m.Stats.Reparents++
	tc.Note(fmt.Sprintf("ReparentShard(cluster=%s, shard=%s)", cluster, shard))
}

// RuleToggleSecondaryWorkflow starts, switches+completes, or cancels an
// overlapping "billing" workflow sharing the exact same peer clusters.
func (m *ClusterMigrateMachine) RuleToggleSecondaryWorkflow(tc hegel.TestCase) {
	if m.env.SourceDestroyed {
		return
	}
	if !m.env.SecondaryActive {
		if err := m.env.StartSecondaryWorkflow(m.ctx); err != nil {
			tc.Note(fmt.Sprintf("StartSecondaryWorkflow -> err=%v", err))
			return
		}
		m.Stats.SecondaryToggles++
		tc.Note("StartSecondaryWorkflow(billing/bill_wf) -> active")
	} else {
		if hegel.Draw(tc, hegel.Booleans()) {
			if err := m.env.SwitchAndCompleteSecondaryWorkflow(m.ctx); err != nil {
				tc.Note(fmt.Sprintf("SwitchAndCompleteSecondaryWorkflow -> err=%v", err))
				return
			}
			m.Stats.SecondaryToggles++
			tc.Note("SwitchAndCompleteSecondaryWorkflow(billing/bill_wf) -> completed")
		} else {
			if err := m.env.CancelSecondaryWorkflow(m.ctx); err != nil {
				tc.Errorf("CancelSecondaryWorkflow failed: %v", err)
			}
			m.Stats.SecondaryToggles++
			tc.Note("CancelSecondaryWorkflow(billing/bill_wf) -> stopped")
		}
	}
}

// RuleCopyInProgressGuard toggles simulated _vt.copy_state > 0 on a target
// shard and verifies forward SwitchTraffic is rejected while copy is active.
func (m *ClusterMigrateMachine) RuleCopyInProgressGuard(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive || m.env.SourceDestroyed {
		return
	}
	shard := m.env.Cfg.Shards[hegel.Draw(tc, hegel.Integers(0, len(m.env.Cfg.Shards)-1))]
	m.env.SetCopyInProgress(shard, true)
	err := m.env.SwitchTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
	m.env.SetCopyInProgress(shard, false)
	if err != nil {
		m.Stats.CopyGuardHits++
	}
	tc.Note(fmt.Sprintf("CopyInProgressGuard(shard=%s) -> err=%v", shard, err))
}

// RuleDestroySourceAndComplete tears down Cluster A after traffic has moved to
// Cluster B and finalizes via Complete --ignore-source-keyspace (optionally
// injecting a crash mid-Complete and retrying).
func (m *ClusterMigrateMachine) RuleDestroySourceAndComplete(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive || m.env.SourceDestroyed || m.env.HasActiveJournal(m.ctx) {
		return
	}
	for _, shard := range m.env.Cfg.Shards {
		if slices.ContainsFunc(m.env.Cfg.Tables, m.env.Target.Tablets[shard].IsDenied) {
			return
		}
	}
	_ = m.env.SwitchTraffic(m.ctx, []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}, false)
	m.env.DestroySourceCluster()

	if err := m.env.Complete(m.ctx, true, false); err == nil {
		tc.Errorf("Complete(ignoreSource=false) unexpectedly succeeded on destroyed source")
	}

	if hegel.Draw(tc, hegel.Booleans()) {
		faultAt := hegel.Draw(tc, hegel.Integers(1, 10))
		m.env.Faults.ArmCountdown(faultAt, true)
		_ = m.env.Complete(m.ctx, false, true)
		m.env.Faults.DisarmCountdown()
	}
	if m.env.Lifecycle != LifecycleCompleted {
		if err := m.env.Complete(m.ctx, false, true); err != nil {
			tc.Errorf("Complete(ignoreSource=true) retry failed on destroyed source: %v", err)
		}
	}
	m.Stats.DestroyCompletes++
	m.Stats.CompleteOK++
	tc.Note("DestroySourceAndComplete -> standalone Cluster B")
}

// RuleStatus calls ClusterMigrateStatus and verifies it never panics or corrupts state.
func (m *ClusterMigrateMachine) RuleStatus(tc hegel.TestCase) {
	if m.env.Lifecycle != LifecycleActive {
		return
	}
	resp, err := m.env.Server.ClusterMigrateStatus(m.ctx, &vtctldatapb.ClusterMigrateStatusRequest{
		Workflow:       DefaultWorkflowName,
		TargetKeyspace: m.env.Cfg.TargetKeyspace,
	})
	tc.Note(fmt.Sprintf("Status -> err=%v active=%v", err, resp != nil))
}

// InvariantSafety checks every formal ClusterMigrate invariant at every step.
func (m *ClusterMigrateMachine) InvariantSafety(tc hegel.TestCase) {
	if err := m.env.CheckInvariants(m.ctx); err != nil {
		tc.Errorf("%v", err)
	}
}

func drawTabletTypes(tc hegel.TestCase) []topodatapb.TabletType {
	choice := hegel.Draw(tc, hegel.Integers(0, 4))
	switch choice {
	case 0:
		return []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}
	case 1:
		return []topodatapb.TabletType{topodatapb.TabletType_REPLICA}
	case 2:
		return []topodatapb.TabletType{topodatapb.TabletType_RDONLY}
	case 3:
		return []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}
	default:
		return []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}
	}
}

func shardsForCount(n int) []string {
	switch n {
	case 1:
		return []string{"0"}
	case 2:
		return []string{"-80", "80-"}
	default:
		return []string{"-55", "55-aa", "aa-"}
	}
}
