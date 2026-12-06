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
	"fmt"
	"math/rand/v2"
	"time"

	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigratesim"
)

// NemesisState tracks active chaos conditions injected by the nemesis actor.
type NemesisState struct {
	// FlakyActive is true while random per-RPC flaky faults are enabled.
	FlakyActive bool

	// ReadFaultProb is the active random read RPC failure probability.
	ReadFaultProb float64

	// WriteFaultProb is the active random write RPC failure probability.
	WriteFaultProb float64

	// AfterCommitProb is the active probability of ambiguous after-commit reply drops.
	AfterCommitProb float64

	// SourcePartitioned is true when Cluster A is transiently isolated.
	SourcePartitioned bool

	// TargetPartitioned is true when Cluster B is transiently isolated.
	TargetPartitioned bool

	// PartitionedShard records "cluster/shard" if a single shard is isolated.
	PartitionedShard string

	// PartitionedReplica records "cluster/shard" if only a REPLICA/RDONLY tablet is
	// isolated while its PRIMARY remains healthy (testing partial refresh & --force).
	PartitionedReplica string

	// PartitionedCell records "cluster/cell" if a secondary cell (e.g. zone2) is
	// isolated while zone1 stays healthy (testing partial multi-cell SrvVSchema rebuilds).
	PartitionedCell string

	// StreamErrorActive tracks whether at least one VReplication stream is forced to Error.
	StreamErrorActive bool

	// RogueTableAdded tracks whether an untracked table exists on source.
	RogueTableAdded bool

	// CopyStalledShard records which target shard currently simulates _vt.copy_state.
	CopyStalledShard string
}

// Nemesis drives continuous, seed-deterministic chaos waves against SimEnv.
type Nemesis struct {
	rng           *rand.Rand
	faultSeed     uint64
	baseReadProb  float64
	baseWriteProb float64
	baseAfterProb float64
	state         NemesisState
}

// NewNemesis constructs a deterministic Nemesis actor with its own PRNG streams.
func NewNemesis(seed uint64, baseReadProb, baseWriteProb, baseAfterProb float64) *Nemesis {
	return &Nemesis{
		rng:           rand.New(rand.NewPCG(seed^0x517cc1b727220a95, seed^0x94d049bb133111eb)),
		faultSeed:     seed ^ 0xbf58476d1ce4e5b9,
		baseReadProb:  baseReadProb,
		baseWriteProb: baseWriteProb,
		baseAfterProb: baseAfterProb,
	}
}

// Reseed forks the nemesis and fault PRNG streams at a multiverse branch point
// so child timelines diverge deterministically from an identical prefix.
func (n *Nemesis) Reseed(branchSeed uint64, env *clustermigratesim.SimEnv) {
	n.rng = rand.New(rand.NewPCG(branchSeed^0x517cc1b727220a95, branchSeed^0x94d049bb133111eb))
	n.faultSeed = branchSeed ^ 0xbf58476d1ce4e5b9
	if n.state.FlakyActive {
		env.Faults.EnableRandomFaults(n.faultSeed, n.state.ReadFaultProb, n.state.WriteFaultProb)
		env.Faults.EnableAfterCommitFaults(n.state.AfterCommitProb)
	}
}

// State returns a snapshot of the active chaos conditions.
func (n *Nemesis) State() NemesisState {
	return n.state
}

// Step triggers one random nemesis action (flaky fault storm, network partition,
// replica-only partition, heal, primary reparent, clock jump, copy stall, rogue
// table, or overlapping secondary workflow).
func (n *Nemesis) Step(ctx context.Context, env *clustermigratesim.SimEnv, cat *Catalog) string {
	switch n.rng.IntN(13) {
	case 0, 1:
		// Cycle across three fault profiles so the campaign genuinely explores
		// read flakiness, deep post-PoNR write crashes, and heavy rollback storms:
		//   - moderate write-storm (read=0, write=0.05..0.12): reaches Step 4-6 (ponr_reached)
		//   - heavy rollback-storm (read=0, write=0.22..0.40): fails inside rollbackPrePoNR / Create rollback
		//   - mixed-storm (read=0.03..0.10, write=0.08..0.22): tests read + write flakiness
		if !n.state.FlakyActive {
			var readP, writeP, afterP float64
			var mode string
			switch n.rng.IntN(5) {
			case 0:
				readP = 0
				writeP = 0.05 + 0.07*n.rng.Float64()
				afterP = n.baseAfterProb * (0.5 + n.rng.Float64())
				mode = "moderate-write-storm"
			case 1:
				readP = 0
				writeP = min(0.42, n.baseWriteProb*(1.2+n.rng.Float64()))
				afterP = n.baseAfterProb * (0.5 + n.rng.Float64())
				mode = "heavy-rollback-storm"
			case 2:
				// Surgical late-phase crash: targets Step 5 routing/SrvVSchema updates
				// or arms a deep countdown so post-PoNR (ponr_reached) crash recovery
				// fires reliably on 1-, 2-, and 3-shard topologies.
				if n.rng.IntN(2) == 0 {
					targetPrefix := "routing_rules/keyspace/Rules"
					if n.rng.IntN(2) == 1 {
						targetPrefix = "SrvVSchema"
					}
					env.Faults.AddTargetedFault("topo", "", "Update", targetPrefix, 1)
					cat.Sometimes("nemesis_flaky_storm_active", true)
					return fmt.Sprintf("nemesis: arm targeted fault topo:Update(%s)", targetPrefix)
				}
				k := 12 + n.rng.IntN(28)
				env.Faults.ArmCountdown(k, true)
				cat.Sometimes("nemesis_flaky_storm_active", true)
				return fmt.Sprintf("nemesis: arm late-phase crash countdown=%d", k)
			case 3:
				if n.baseAfterProb > 0 {
					// Ambiguous after-commit reply-drop storm: mutations commit on the
					// server and then drop the reply so callers retry or roll back
					// against already-mutated state.
					readP = 0
					writeP = 0.02
					afterP = max(0.08, min(0.30, n.baseAfterProb*(1.0+1.5*n.rng.Float64())))
					mode = "after-commit-storm"
				} else {
					readP = 0
					writeP = min(0.42, n.baseWriteProb*(1.2+n.rng.Float64()))
					mode = "heavy-rollback-storm"
				}
			default:
				readP = n.baseReadProb * (0.3 + 0.7*n.rng.Float64())
				writeP = min(0.35, n.baseWriteProb*(0.5+n.rng.Float64()))
				afterP = n.baseAfterProb * 0.5
				mode = "mixed-storm"
			}
			env.Faults.EnableRandomFaults(n.faultSeed, readP, writeP)
			env.Faults.EnableAfterCommitFaults(afterP)
			n.state.FlakyActive = true
			n.state.ReadFaultProb = readP
			n.state.WriteFaultProb = writeP
			n.state.AfterCommitProb = afterP
			cat.Sometimes("nemesis_flaky_storm_active", true)
			return fmt.Sprintf("nemesis: enable %s (read=%.2f write=%.2f after=%.2f)", mode, readP, writeP, afterP)
		}
		env.Faults.DisableRandomFaults()
		n.state.FlakyActive = false
		n.state.ReadFaultProb = 0
		n.state.WriteFaultProb = 0
		n.state.AfterCommitProb = 0
		return "nemesis: disable flaky faults"

	case 2:
		// Transient cluster partition or heal (never heals a permanently destroyed source).
		cluster := "source"
		if n.rng.IntN(2) == 1 {
			cluster = "target"
		}
		if cluster == "source" && env.SourceDestroyed {
			return "nemesis: skip source partition (source permanently destroyed)"
		}
		if cluster == "source" {
			n.state.SourcePartitioned = !n.state.SourcePartitioned
			env.Faults.SetClusterPartition("source", n.state.SourcePartitioned)
			cat.Sometimes("nemesis_cluster_partition", n.state.SourcePartitioned)
			return fmt.Sprintf("nemesis: source partition=%v", n.state.SourcePartitioned)
		}
		n.state.TargetPartitioned = !n.state.TargetPartitioned
		env.Faults.SetClusterPartition("target", n.state.TargetPartitioned)
		cat.Sometimes("nemesis_cluster_partition", n.state.TargetPartitioned)
		return fmt.Sprintf("nemesis: target partition=%v", n.state.TargetPartitioned)

	case 3:
		// Single-shard partition or heal.
		if n.state.PartitionedShard != "" {
			prev := n.state.PartitionedShard
			env.Faults.ClearAll()
			n.reapplyActiveConditions(env)
			n.state.PartitionedShard = ""
			return "nemesis: heal shard partition " + prev
		}
		cluster := "source"
		if n.rng.IntN(2) == 1 || env.SourceDestroyed {
			cluster = "target"
		}
		shards := env.ShardsFor(cluster)
		shard := shards[n.rng.IntN(len(shards))]
		env.Faults.SetShardPartition(cluster, shard, true)
		n.state.PartitionedShard = cluster + "/" + shard
		cat.Sometimes("nemesis_shard_partition", true)
		return "nemesis: partition shard " + n.state.PartitionedShard

	case 4:
		// Planned primary reparent on source or target (changes tablet UID mid-migration).
		cluster := "source"
		if n.rng.IntN(2) == 1 || env.SourceDestroyed {
			cluster = "target"
		}
		shards := env.ShardsFor(cluster)
		shard := shards[n.rng.IntN(len(shards))]
		if err := env.ReparentShard(ctx, cluster, shard); err == nil {
			cat.Sometimes("nemesis_reparent", true)
			return fmt.Sprintf("nemesis: reparent %s/%s", cluster, shard)
		}
		return fmt.Sprintf("nemesis: reparent %s/%s skipped", cluster, shard)

	case 5:
		// Clock jump (creates VReplication lag bursts).
		secs := 5 + n.rng.IntN(55)
		env.Clock.Advance(time.Duration(secs) * time.Second)
		cat.Sometimes("nemesis_clock_jump", secs >= 35)
		return fmt.Sprintf("nemesis: advance clock %ds", secs)

	case 6:
		// Toggle _vt.copy_state rows on a target shard.
		if n.state.CopyStalledShard != "" {
			prev := n.state.CopyStalledShard
			env.SetCopyInProgress(prev, false)
			n.state.CopyStalledShard = ""
			return "nemesis: clear copy_state on " + prev
		}
		shard := env.Target.Shards[n.rng.IntN(len(env.Target.Shards))]
		env.SetCopyInProgress(shard, true)
		n.state.CopyStalledShard = shard
		return "nemesis: stall copy_state on " + shard

	case 7:
		// Inject or remove a rogue untracked table on source.
		if env.SourceDestroyed {
			return "nemesis: skip rogue table (source destroyed)"
		}
		const rogue = "rogue_untracked"
		if !n.state.RogueTableAdded {
			for _, shard := range env.Source.Shards {
				env.Source.Tablets[shard].CreateTable(rogue, "")
			}
			n.state.RogueTableAdded = true
			return "nemesis: add rogue_untracked table"
		}
		for _, shard := range env.Source.Shards {
			env.Source.Tablets[shard].DropTable(rogue)
		}
		n.state.RogueTableAdded = false
		return "nemesis: drop rogue_untracked table"

	case 8:
		// Start or stop an overlapping secondary workflow sharing the exact same peers.
		if env.SourceDestroyed {
			return "nemesis: skip secondary workflow (source destroyed)"
		}
		if !env.SecondaryActive {
			if err := env.StartSecondaryWorkflow(ctx); err == nil {
				cat.Sometimes("secondary_workflow_overlapped", true)
				return "nemesis: start secondary workflow billing/bill_wf"
			}
			return "nemesis: start secondary workflow skipped"
		}
		if n.rng.IntN(2) == 0 {
			if err := env.SwitchAndCompleteSecondaryWorkflow(ctx); err == nil {
				return "nemesis: complete secondary workflow billing/bill_wf"
			}
		}
		if err := env.CancelSecondaryWorkflow(ctx); err == nil {
			return "nemesis: cancel secondary workflow billing/bill_wf"
		}
		return "nemesis: stop secondary workflow failed (transient fault)"

	case 9:
		// Replica-only partition or heal (keeps shard primary healthy so
		// non-force switches reject partial refresh while --force switches succeed).
		if n.state.PartitionedReplica != "" {
			prev := n.state.PartitionedReplica
			n.state.PartitionedReplica = ""
			env.Faults.ClearAll()
			n.reapplyActiveConditions(env)
			return "nemesis: heal replica partition " + prev
		}
		cluster := "source"
		if n.rng.IntN(2) == 1 || env.SourceDestroyed {
			cluster = "target"
		}
		shards := env.ShardsFor(cluster)
		shard := shards[n.rng.IntN(len(shards))]
		env.Faults.SetReplicaPartition(cluster, shard, true)
		n.state.PartitionedReplica = cluster + "/" + shard
		cat.Sometimes("nemesis_replica_partition", true)
		return "nemesis: partition replica " + n.state.PartitionedReplica

	case 10:
		// Multi-cell partial partition or heal: isolate secondary cell (zone2)
		// while keeping zone1 healthy so RebuildSrvVSchema fails partially!
		if len(env.Cfg.Cells) < 2 {
			return "nemesis: skip cell partition (single-cell topology)"
		}
		if n.state.PartitionedCell != "" {
			prev := n.state.PartitionedCell
			n.state.PartitionedCell = ""
			env.Faults.ClearAll()
			n.reapplyActiveConditions(env)
			return "nemesis: heal cell partition " + prev
		}
		cluster := "source"
		if n.rng.IntN(2) == 1 || env.SourceDestroyed {
			cluster = "target"
		}
		cell := env.Cfg.Cells[1]
		env.Faults.SetCellPartition(cluster, cell, true)
		n.state.PartitionedCell = cluster + "/" + cell
		cat.Sometimes("multi_cell_partial_rebuild_failed", true)
		return "nemesis: partition cell " + n.state.PartitionedCell

	case 11:
		// Inject or heal transient VReplication State=Error on one shard.
		if n.state.StreamErrorActive {
			env.ClearStreamErrors()
			n.state.StreamErrorActive = false
			return "nemesis: heal VReplication stream errors"
		}
		cluster := "target"
		if n.rng.IntN(2) == 1 && !env.SourceDestroyed {
			cluster = "source"
		}
		shards := env.ShardsFor(cluster)
		shard := shards[n.rng.IntN(len(shards))]
		if env.SetStreamError(cluster, shard, "sim: transient vstreamer disconnect") {
			n.state.StreamErrorActive = true
			return fmt.Sprintf("nemesis: inject stream error on %s/%s", cluster, shard)
		}
		return "nemesis: stream error skipped (no running stream)"

	default:
		// Calm wave: heal transient partitions and flaky faults so operations can make forward progress.
		n.HealTransient(env)
		return "nemesis: calm wave (healed transient faults)"
	}
}

func (n *Nemesis) reapplyActiveConditions(env *clustermigratesim.SimEnv) {
	if env.SourceDestroyed {
		env.Faults.SetClusterPartition("source", true)
	} else if n.state.SourcePartitioned {
		env.Faults.SetClusterPartition("source", true)
	}
	if n.state.TargetPartitioned {
		env.Faults.SetClusterPartition("target", true)
	}
	if n.state.PartitionedShard != "" {
		// Re-apply shard partition when clearing another partition.
		for _, shard := range env.Source.Shards {
			if n.state.PartitionedShard == "source/"+shard {
				env.Faults.SetShardPartition("source", shard, true)
			}
		}
		for _, shard := range env.Target.Shards {
			if n.state.PartitionedShard == "target/"+shard {
				env.Faults.SetShardPartition("target", shard, true)
			}
		}
	}
	if n.state.PartitionedReplica != "" {
		for _, shard := range env.Source.Shards {
			if n.state.PartitionedReplica == "source/"+shard {
				env.Faults.SetReplicaPartition("source", shard, true)
			}
		}
		for _, shard := range env.Target.Shards {
			if n.state.PartitionedReplica == "target/"+shard {
				env.Faults.SetReplicaPartition("target", shard, true)
			}
		}
	}
	if n.state.PartitionedCell != "" {
		for _, cell := range env.Cfg.Cells {
			switch n.state.PartitionedCell {
			case "source/" + cell:
				env.Faults.SetCellPartition("source", cell, true)
			case "target/" + cell:
				env.Faults.SetCellPartition("target", cell, true)
			}
		}
	}
	if n.state.FlakyActive {
		env.Faults.EnableRandomFaults(n.faultSeed, n.state.ReadFaultProb, n.state.WriteFaultProb)
		env.Faults.EnableAfterCommitFaults(n.state.AfterCommitProb)
	}
}

// HealTransient clears all transient faults, partitions, copy stalls, and rogue
// tables (preserving permanent SourceDestroyed if active).
func (n *Nemesis) HealTransient(env *clustermigratesim.SimEnv) {
	env.Faults.ClearAll()
	n.state.FlakyActive = false
	n.state.ReadFaultProb = 0
	n.state.WriteFaultProb = 0
	n.state.AfterCommitProb = 0
	n.state.SourcePartitioned = false
	n.state.TargetPartitioned = false
	n.state.PartitionedShard = ""
	n.state.PartitionedReplica = ""
	n.state.PartitionedCell = ""
	if n.state.StreamErrorActive {
		env.ClearStreamErrors()
		n.state.StreamErrorActive = false
	}

	if env.SourceDestroyed {
		env.Faults.SetClusterPartition("source", true)
	}
	if n.state.CopyStalledShard != "" {
		env.SetCopyInProgress(n.state.CopyStalledShard, false)
		n.state.CopyStalledShard = ""
	}
	if n.state.RogueTableAdded && !env.SourceDestroyed {
		for _, shard := range env.Source.Shards {
			env.Source.Tablets[shard].DropTable("rogue_untracked")
		}
		n.state.RogueTableAdded = false
	}
	env.UnpinAllOpenTxs()
}
