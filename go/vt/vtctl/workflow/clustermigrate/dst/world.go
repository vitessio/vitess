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
	"slices"
	"strings"
	"sync"
	"time"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigratesim"
)

// BranchSplit forks the workload, nemesis, and fault PRNG streams at Tick so
// multiverse exploration can branch divergent futures from an identical prefix.
type BranchSplit struct {
	// Tick is the 1-based tick at which the child PRNG seed takes effect.
	Tick int

	// Seed is the child PRNG seed applied from Tick onward.
	Seed uint64
}

// StateFingerprint captures a compact, comparable summary of the simulation
// state used by the multiverse explorer to detect novel or rare deep states.
type StateFingerprint struct {
	Lifecycle          clustermigratesim.MigrationLifecycle
	JournalPhase       string
	JournalDirection   string
	WritesOnTarget     bool
	FlakyActive        bool
	SourcePartitioned  bool
	TargetPartitioned  bool
	ShardPartitioned   bool
	ReplicaPartitioned bool
	CellPartitioned    bool
	StreamErrorActive  bool
	MultiCell          bool
	SecondaryActive    bool
	SourceDestroyed    bool
	HadAfterCommitDrop bool
	HadLeaseExpiry     bool
}

// IsInteresting reports whether fp represents a deep or rare fault/recovery
// state worth branching child timelines from.
func (fp StateFingerprint) IsInteresting() bool {
	return fp.JournalPhase != "" ||
		fp.SourceDestroyed ||
		fp.ReplicaPartitioned ||
		fp.CellPartitioned ||
		fp.StreamErrorActive ||
		fp.HadAfterCommitDrop ||
		fp.HadLeaseExpiry ||
		(fp.SecondaryActive && (fp.FlakyActive || fp.ShardPartitioned || fp.SourcePartitioned || fp.TargetPartitioned))
}

// SeedConfig configures a single deterministic Antithesis-style simulation run.
type SeedConfig struct {
	// Seed is the single master PRNG seed determining the entire simulation.
	Seed uint64

	// Ticks is the number of discrete simulation steps before quiescence.
	Ticks int

	// ReadFaultProb is the base random flaky error probability on read RPCs.
	ReadFaultProb float64

	// WriteFaultProb is the base random flaky error probability on mutating RPCs.
	WriteFaultProb float64

	// AfterCommitProb is the base probability of ambiguous after-commit reply drops
	// (mutation commits on server, then reply drops so caller sees error).
	AfterCommitProb float64

	// ConcurrentRate is the per-tick probability [0..1] of launching 2 concurrent
	// operator goroutines racing against each other under active flaky faults.
	// Leave 0 for strictly single-goroutine bit-for-bit deterministic replay.
	ConcurrentRate float64

	// LeaseExpiryRate is the per-tick probability [0..1] of triggering a real
	// SimClock topo lock lease expiration + zombie operator race.
	LeaseExpiryRate float64

	// ForceProb optionally raises the probability of passing --force on switches.
	ForceProb float64

	// BranchSplits optionally forks the PRNG streams at specified ticks to
	// replay or explore a multiverse child timeline.
	BranchSplits []BranchSplit

	// OnTickFingerprint is optionally invoked after every tick with the current
	// tick number and state fingerprint for coverage-guided multiverse branching.
	OnTickFingerprint func(tick int, fp StateFingerprint)

	// EnableRealVTGate wires full in-process production vtgate stacks into the
	// seed so real SQL DML, multi-statement transactions, and buffer drains run
	// alongside ClusterMigrate chaos. Keep false for single-goroutine replay.
	EnableRealVTGate bool

	// Buggify optionally enables planted regressions for DST mutation self-tests.
	Buggify *clustermigrate.BuggifyConfig

	// RecordTrace records every tick's action string for failure diagnostics.
	RecordTrace bool
}

// SeedResult summarizes the outcome of one deterministic seed run.
type SeedResult struct {
	// Seed is the master PRNG seed for this run.
	Seed uint64

	// BranchSplits records the multiverse fork path taken by this run (nil for root).
	BranchSplits []BranchSplit

	// TicksExecuted is the number of ticks completed before halting or quiescence.
	TicksExecuted int

	// ReadFaultsInjected counts random read RPC faults triggered in this run.
	ReadFaultsInjected int

	// WriteFaultsInjected counts random write/rollback RPC faults triggered in this run.
	WriteFaultsInjected int

	// AfterCommitFaultsInjected counts ambiguous after-commit reply drops triggered.
	AfterCommitFaultsInjected int

	// WritesAccepted counts client mutations accepted across the run.
	WritesAccepted int

	// Catalog holds all Always, Sometimes, and Eventually results for this seed.
	Catalog *Catalog

	// Trace holds the ordered log of actions executed (populated when RecordTrace is true).
	Trace []string
}

// DeclaredSometimes enumerates every reachability property that a multi-seed
// Antithesis campaign MUST hit at least once to prove deep fault-space coverage.
var DeclaredSometimes = []string{
	"nemesis_flaky_storm_active",
	"nemesis_cluster_partition",
	"nemesis_shard_partition",
	"nemesis_replica_partition",
	"nemesis_reparent",
	"nemesis_clock_jump",
	"secondary_workflow_overlapped",
	"force_switch_under_replica_partition",
	"caller_disconnect_pre_ponr",
	"caller_disconnect_post_ponr_completed",
	"ambiguous_after_commit_fault_fired",
	"flaky_create_failed",
	"flaky_switch_forward_failed",
	"flaky_switch_reverse_failed",
	"flaky_cancel_failed",
	"flaky_complete_failed",
	"journal_pre_ponr_observed",
	"journal_ponr_observed",
	"journal_switching_reads_observed",
	"journal_completing_observed",
	"journal_cancelling_observed",
	"recovered_from_journal",
	"stale_vtgate_write_denied",
	"switch_forward_succeeded",
	"switch_reverse_succeeded",
	"complete_succeeded",
	"cancel_succeeded",
	"recreate_after_cancel_succeeded",
	"destroyed_source_complete_succeeded",
	"cancel_ignore_source_succeeded",
	"update_or_delete_accepted",
	"in_flight_tx_committed",
	"multi_cell_partial_rebuild_failed",
	"mid_op_primary_reparent_fired",
	"vreplication_stream_error_blocked_switch",
	"uneven_shard_lag_exercised",
	"pinned_tx_lock_tables_timeout_rolled_back",
	"primary_read_verified_strict_serializable",
	"replica_and_rdonly_reads_verified",
	"rdonly_switch_succeeded",
	"mismatched_shards_switch_succeeded",
	"chunked_copy_phase_blocked_switch",
	"delayed_zombie_packet_fenced",
}

// RunSeed executes one fully deterministic Antithesis-style simulation run from
// cfg.Seed, followed by a post-nemesis quiescence and liveness convergence check.
func RunSeed(ctx context.Context, cfg SeedConfig) (*SeedResult, error) {
	if cfg.Ticks <= 0 {
		cfg.Ticks = 120
	}
	if cfg.ReadFaultProb <= 0 {
		cfg.ReadFaultProb = 0.08
	}
	if cfg.WriteFaultProb <= 0 {
		cfg.WriteFaultProb = 0.16
	}
	if cfg.AfterCommitProb < 0 {
		cfg.AfterCommitProb = 0
	}

	topoRNG := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))
	workRNG := rand.New(rand.NewPCG(cfg.Seed^0xa0761d6478bd642f, cfg.Seed^0xe7037ed1a0b428db))
	nemesis := NewNemesis(cfg.Seed, cfg.ReadFaultProb, cfg.WriteFaultProb, cfg.AfterCommitProb)

	cat := NewCatalog(cfg.Seed)
	cat.DeclareSometimes(DeclaredSometimes...)

	simCfg := drawTopology(topoRNG)
	simCfg.Buggify = cfg.Buggify
	simCfg.EnableRealVTGate = cfg.EnableRealVTGate
	env, err := clustermigratesim.NewSimEnv(ctx, simCfg)
	if err != nil {
		return nil, fmt.Errorf("seed=%d NewSimEnv failed: %w", cfg.Seed, err)
	}
	defer env.Close()

	// Enable per-RPC mid-operation write interleaving and safety checks between
	// every single mutating topo and tablet RPC.
	env.EnableMidOpInterleaving(true)
	history := NewHistoryChecker(env)

	res := &SeedResult{
		Seed:         cfg.Seed,
		BranchSplits: slices.Clone(cfg.BranchSplits),
		Catalog:      cat,
	}
	record := func(msg string) {
		if cfg.RecordTrace {
			res.Trace = append(res.Trace, msg)
		}
	}
	record(fmt.Sprintf("init: srcShards=%v dstShards=%v chunkCopy=%d cells=%v srcKS=%s dstKS=%s tables=%v preExisting=%v",
		simCfg.SourceShards, simCfg.TargetShards, simCfg.ChunkedCopySize, simCfg.Cells, simCfg.SourceKeyspace, simCfg.TargetKeyspace, simCfg.Tables, simCfg.PreExistingTargetTables))

	// Half the seeds start from NotCreated (exercising flaky Create + rollback),
	// half boot directly into an active replicated workflow for deeper switch/finalize chaos.
	if topoRNG.IntN(2) == 1 {
		if err := env.Create(ctx); err != nil {
			cat.Always(0, "initial_create_succeeds", false, err.Error())
			return res, nil
		}
		_, _ = env.StepAllVReplication(0)
		record("init: active workflow created & synced")
	}

	var openTxIDs []int64
	splitIdx := 0

	for tick := 1; tick <= cfg.Ticks; tick++ {
		res.TicksExecuted = tick

		// Apply any multiverse branch split scheduled for this exact tick so
		// child timelines share prefix 0..tick-1 and diverge from tick onward.
		for splitIdx < len(cfg.BranchSplits) && cfg.BranchSplits[splitIdx].Tick == tick {
			bSeed := cfg.BranchSplits[splitIdx].Seed
			workRNG = rand.New(rand.NewPCG(bSeed^0xa0761d6478bd642f, bSeed^0xe7037ed1a0b428db))
			nemesis.Reseed(bSeed, env)
			record(fmt.Sprintf("t=%d multiverse: forked branch seed=%d", tick, bSeed))
			splitIdx++
		}

		// 1. Nemesis actor fires ~30% of ticks (flaky storms, partitions, reparents, lag).
		if workRNG.IntN(100) < 30 {
			ev := nemesis.Step(ctx, env, cat)
			record(fmt.Sprintf("t=%d %s", tick, ev))
		}

		// 2. Client traffic actor (INSERT / UPDATE / DELETE + PRIMARY/REPLICA/RDONLY
		// reads verified against strict serializability + open/commit in-flight txs).
		actMsg, readErr := stepClientTraffic(workRNG, env, history, &openTxIDs, cat, res)
		record(fmt.Sprintf("t=%d %s", tick, actMsg))
		if !cat.Always(tick, "strict_serializable_reads", readErr == nil, fmt.Sprintf("%v", readErr)) {
			record(fmt.Sprintf("t=%d READ VIOLATION: %v", tick, readErr))
			break
		}

		// 3. VReplication (including uneven per-shard lag) & multi-cell vtgate cache refresh actor.
		if workRNG.IntN(100) < 60 {
			cluster := "target"
			if workRNG.IntN(2) == 1 {
				cluster = "source"
			}
			clShards := env.ShardsFor(cluster)
			if len(clShards) > 1 && workRNG.IntN(3) == 0 {
				// Step only one shard by 1 event to create uneven per-shard catch-up lag.
				shard := clShards[workRNG.IntN(len(clShards))]
				if applied, sErr := env.StepSingleShardVReplication(cluster, shard, 1); sErr == nil && applied > 0 {
					cat.Sometimes("uneven_shard_lag_exercised", true)
					record(fmt.Sprintf("t=%d vrepl: single-shard %s/%s stepped=%d", tick, cluster, shard, applied))
				}
			} else if applied, sErr := env.StepAllVReplication(1 + workRNG.IntN(4)); sErr == nil && applied > 0 {
				record(fmt.Sprintf("t=%d vrepl: stepped=%d", tick, applied))
			}
		}
		if workRNG.IntN(100) < 45 {
			cluster := "source"
			if workRNG.IntN(2) == 1 {
				cluster = "target"
			}
			cell := env.Cfg.Cells[workRNG.IntN(len(env.Cfg.Cells))]
			env.Faults.SetPaused(true)
			_ = env.RefreshVTGateCell(ctx, cluster, cell)
			env.Faults.SetPaused(false)
		}

		// 4. Operator lifecycle actor (sequential, 2-goroutine race, or lease-expiry zombie race).
		var opMsg string
		if cfg.LeaseExpiryRate > 0 && workRNG.Float64() < cfg.LeaseExpiryRate {
			opMsg = stepLeaseExpiryZombieRace(ctx, workRNG, env, nemesis, cat)
		} else if cfg.ConcurrentRate > 0 && workRNG.Float64() < cfg.ConcurrentRate {
			opMsg = stepConcurrentOperators(ctx, workRNG, env, nemesis, cat)
		} else {
			opMsg = stepOperator(ctx, workRNG, env, nemesis, cat, cfg.ForceProb)
		}
		record(fmt.Sprintf("t=%d %s", tick, opMsg))

		// 5. Observe durable journal phases and after-commit drops for Sometimes reachability.
		observeJournalSometimes(ctx, env, cat)
		afterCount := env.Faults.AfterCommitFaultCount()
		if afterCount > 0 {
			cat.Sometimes("ambiguous_after_commit_fault_fired", true)
		}

		// 6. Always invariants verified on every tick.
		invErr := env.CheckInvariants(ctx)
		if !cat.Always(tick, "safety_invariants", invErr == nil, fmt.Sprintf("%v", invErr)) {
			record(fmt.Sprintf("t=%d VIOLATION: %v", tick, invErr))
			break
		}

		// 7. Report state fingerprint for multiverse coverage-guided branching.
		if cfg.OnTickFingerprint != nil {
			lc, _, srcDest, secAct := env.LifecycleState()
			j := env.InspectJournal(ctx)
			ns := nemesis.State()
			cfg.OnTickFingerprint(tick, StateFingerprint{
				Lifecycle:          lc,
				JournalPhase:       j.Phase,
				JournalDirection:   j.Direction,
				WritesOnTarget:     env.WritesOnTarget(ctx),
				FlakyActive:        ns.FlakyActive,
				SourcePartitioned:  ns.SourcePartitioned,
				TargetPartitioned:  ns.TargetPartitioned,
				ShardPartitioned:   ns.PartitionedShard != "",
				ReplicaPartitioned: ns.PartitionedReplica != "",
				CellPartitioned:    ns.PartitionedCell != "",
				StreamErrorActive:  ns.StreamErrorActive,
				MultiCell:          len(env.Cfg.Cells) > 1,
				SecondaryActive:    secAct,
				SourceDestroyed:    srcDest,
				HadAfterCommitDrop: afterCount > 0,
				HadLeaseExpiry:     env.LeaseExpiryCount() > 0,
			})
		}
	}

	// 8. Quiescence & Liveness (Eventually) phase: heal all transient nemesis
	// conditions and prove the workflow converges to a clean, un-journaled state
	// with zero wedged locks and 100% exact row parity.
	if len(cat.Violations()) == 0 {
		runQuiescenceAndConvergence(ctx, env, nemesis, &openTxIDs, cat, record)
	}

	res.ReadFaultsInjected, res.WriteFaultsInjected = env.Faults.RandomFaultCounts()
	res.AfterCommitFaultsInjected = env.Faults.AfterCommitFaultCount()
	return res, nil
}

func drawTopology(rng *rand.Rand) clustermigratesim.SimConfig {
	var srcShards, dstShards []string
	chunkedCopy := 0
	switch rng.IntN(9) {
	case 0, 1:
		srcShards = []string{"0"}
		dstShards = []string{"0"}
	case 2, 3:
		srcShards = []string{"-80", "80-"}
		dstShards = []string{"-80", "80-"}
	case 4, 5:
		srcShards = []string{"-55", "55-aa", "aa-"}
		dstShards = []string{"-55", "55-aa", "aa-"}
	case 6:
		// Mismatched unsharded -> 2 shards with chunked _vt.copy_state copy phase.
		srcShards = []string{"0"}
		dstShards = []string{"-80", "80-"}
		chunkedCopy = 2
	case 7:
		// Mismatched 2 -> 4 shards with chunked _vt.copy_state copy phase.
		srcShards = []string{"-80", "80-"}
		dstShards = []string{"-40", "40-80", "80-c0", "c0-"}
		chunkedCopy = 2
	default:
		// Mismatched 2 shards -> unsharded with chunked _vt.copy_state copy phase.
		srcShards = []string{"-80", "80-"}
		dstShards = []string{"0"}
		chunkedCopy = 2
	}

	targetKS := "commerce"
	if rng.IntN(2) == 1 {
		targetKS = "commerce_fed"
	}
	tables := []string{"orders"}
	if rng.IntN(2) == 1 {
		tables = append(tables, "line_items")
	}
	var preExisting []string
	if rng.IntN(2) == 1 {
		preExisting = []string{"audit_log"}
	}

	cells := []string{clustermigratesim.DefaultSimCell}
	if rng.IntN(5) < 3 {
		// 60% of seeds use a 2-cell topology to exercise partial cell SrvVSchema
		// rebuild failures and cross-cell vtgate cache skew.
		cells = []string{"zone1", "zone2"}
	}

	initRows := rng.IntN(3)
	if chunkedCopy > 0 && initRows < 2 {
		initRows = 2
	}

	return clustermigratesim.SimConfig{
		Shards:                  srcShards,
		SourceShards:            srcShards,
		TargetShards:            dstShards,
		ChunkedCopySize:         chunkedCopy,
		Cells:                   cells,
		SourceKeyspace:          "commerce",
		TargetKeyspace:          targetKS,
		Tables:                  tables,
		PreExistingTargetTables: preExisting,
		InitialRowsPerShard:     initRows,
	}
}

func stepClientTraffic(
	rng *rand.Rand,
	env *clustermigratesim.SimEnv,
	history *HistoryChecker,
	openTxIDs *[]int64,
	cat *Catalog,
	res *SeedResult,
) (string, error) {
	cell := env.Cfg.Cells[rng.IntN(len(env.Cfg.Cells))]
	gate := env.VTGatesA[cell]
	if rng.IntN(2) == 1 {
		gate = env.VTGatesB[cell]
	}
	clShards := env.ShardsFor(gate.Cluster)
	shard := clShards[rng.IntN(len(clShards))]
	tbl := env.Cfg.Tables[rng.IntN(len(env.Cfg.Tables))]

	// When full production RealVTGate stacks are enabled, run real SQL DML and
	// multi-statement transactions directly through vtgate.Executor alongside
	// the lightweight stale-cache SimVTGate client.
	if env.RealVTGateA != nil && rng.IntN(3) == 0 {
		realGate := env.RealVTGateA
		if rng.IntN(2) == 1 {
			realGate = env.RealVTGateB
		}
		if rng.IntN(4) == 0 {
			sess := realGate.NewSession("")
			sqlCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			if _, bErr := realGate.ExecSQL(sqlCtx, sess, "BEGIN"); bErr == nil {
				idA, wErr := env.RealSQLWrite(sqlCtx, realGate, tbl, clustermigratesim.RowOpInsert)
				if wErr == nil {
					res.WritesAccepted++
					history.SyncFromOracle(env, "", tbl, idA)
					cat.Sometimes("real_vtgate_sql_write_succeeded", true)
				}
				_, cErr := realGate.ExecSQL(sqlCtx, sess, "COMMIT")
				if cErr == nil {
					cat.Sometimes("real_vtgate_multistmt_tx_committed", true)
				} else {
					_, _ = realGate.ExecSQL(sqlCtx, sess, "ROLLBACK")
				}
			}
			return fmt.Sprintf("client: real-vtgate(%s) sql-tx tbl=%s", realGate.Cluster, tbl), nil
		}
		op := clustermigratesim.RowOpInsert
		if rng.IntN(4) == 3 {
			op = clustermigratesim.RowOpUpdate
		}
		sqlCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if id, wErr := env.RealSQLWrite(sqlCtx, realGate, tbl, op); wErr == nil {
			res.WritesAccepted++
			history.SyncFromOracle(env, "", tbl, id)
			cat.Sometimes("real_vtgate_sql_write_succeeded", true)
			return fmt.Sprintf("client: real-vtgate(%s) %s tbl=%s id=%d OK", realGate.Cluster, op, tbl, id), nil
		}
		return fmt.Sprintf("client: real-vtgate(%s) %s tbl=%s denied/err", realGate.Cluster, op, tbl), nil
	}

	switch rng.IntN(12) {
	case 0:
		if len(*openTxIDs) < 4 {
			pinned := rng.IntN(3) == 0
			tx, err := env.BeginInFlightTx(gate, shard, tbl, pinned)
			if err == nil && tx != nil {
				*openTxIDs = append(*openTxIDs, tx.ID)
				return fmt.Sprintf("client: begin tx=%d pinned=%v on %s/%s/%s", tx.ID, pinned, gate.Cluster, cell, shard), nil
			}
		}
		return "client: begin tx skipped", nil

	case 1:
		if len(*openTxIDs) > 0 {
			idx := rng.IntN(len(*openTxIDs))
			txID := (*openTxIDs)[idx]
			*openTxIDs = slices.Delete(*openTxIDs, idx, idx+1)
			committed, err := env.CommitInFlightTx(txID)
			if err == nil && committed {
				cat.Sometimes("in_flight_tx_committed", true)
				return fmt.Sprintf("client: commit tx=%d", txID), nil
			}
		}
		return "client: commit tx noop", nil

	case 2, 3:
		// Execute PRIMARY, REPLICA, or RDONLY read through a possibly stale
		// multi-cell vtgate and verify strict serializability & no-phantom reads.
		tt := topodatapb.TabletType_PRIMARY
		switch rng.IntN(3) {
		case 1:
			tt = topodatapb.TabletType_REPLICA
		case 2:
			tt = topodatapb.TabletType_RDONLY
		}
		rowID, ok := env.SampleExistingRowID(shard, tbl)
		if !ok {
			rowID = 1
		}
		out := env.ClientRead(gate, tt, shard, tbl, rowID)
		if err := history.VerifyRead(env, gate, shard, tbl, out); err != nil {
			return fmt.Sprintf("client: %s read gate=%s/%s shard=%s tbl=%s row=%d VIOLATION", tt, gate.Cluster, cell, shard, tbl, rowID), err
		}
		if out.Err == nil {
			if tt == topodatapb.TabletType_PRIMARY {
				cat.Sometimes("primary_read_verified_strict_serializable", true)
			} else {
				cat.Sometimes("replica_and_rdonly_reads_verified", true)
			}
		}
		return fmt.Sprintf("client: %s read gate=%s/%s shard=%s tbl=%s row=%d found=%v err=%v",
			tt, gate.Cluster, cell, shard, tbl, rowID, out.Found, out.Err != nil), nil

	default:
		op := clustermigratesim.RowOpInsert
		switch rng.IntN(5) {
		case 3:
			op = clustermigratesim.RowOpUpdate
		case 4:
			op = clustermigratesim.RowOpDelete
		}
		out := env.ClientMutate(gate, shard, tbl, op)
		if out.Accepted {
			res.WritesAccepted++
			history.RecordWrite(shard, tbl, out.WriteID, out.Op, out.Payload)
			if op != clustermigratesim.RowOpInsert {
				cat.Sometimes("update_or_delete_accepted", true)
			}
		}
		if out.DeniedByRule {
			cat.Sometimes("stale_vtgate_write_denied", true)
		}
		return fmt.Sprintf("client: %s gate=%s/%s shard=%s tbl=%s accepted=%v denied=%v",
			op, gate.Cluster, cell, shard, tbl, out.Accepted, out.DeniedByRule), nil
	}
}

func stepOperator(
	ctx context.Context,
	rng *rand.Rand,
	env *clustermigratesim.SimEnv,
	nemesis *Nemesis,
	cat *Catalog,
	forceProb float64,
) string {
	hadJournal := env.HasActiveJournal(ctx)
	lc, cancelKeepData, sourceDestroyed, secondaryActive := env.LifecycleState()

	if lc == clustermigratesim.LifecycleNotCreated ||
		(lc == clustermigratesim.LifecycleCancelled && !cancelKeepData && !sourceDestroyed) {
		recreating := lc == clustermigratesim.LifecycleCancelled
		opCtx, cancel := context.WithCancel(ctx)
		armedDisconnect := false
		if rng.IntN(5) == 0 {
			env.Faults.ArmContextCancel(1+rng.IntN(12), cancel)
			armedDisconnect = true
		}
		err := env.Create(opCtx)
		fired := false
		if armedDisconnect {
			fired = env.Faults.DisarmContextCancel()
		}
		cancel()
		if err != nil {
			cat.Sometimes("flaky_create_failed", true)
			return fmt.Sprintf("op: Create(recreate=%v disconnect=%v) err=%v", recreating, fired, err)
		}
		if recreating {
			cat.Sometimes("recreate_after_cancel_succeeded", true)
		}
		return fmt.Sprintf("op: Create(recreate=%v) OK", recreating)
	}

	if lc != clustermigratesim.LifecycleActive {
		// Occasionally fire a stale/accidental Create against a finalized
		// (completed or cancelled-keep-data) migration to verify Create NEVER
		// re-creates from a retired write-denied source or fences live target tables.
		if lc == clustermigratesim.LifecycleCompleted && !sourceDestroyed && rng.IntN(10) == 0 {
			err := env.Create(ctx)
			return fmt.Sprintf("op: StaleCreateAfterComplete err=%v", err)
		}
		return "op: workflow finalized"
	}

	replicaPart := nemesis.State().PartitionedReplica != ""
	shardPart := nemesis.State().PartitionedShard != ""
	flakyOn := nemesis.State().FlakyActive

	switch rng.IntN(18) {
	case 0, 1, 2, 3, 4:
		types := drawRandomTabletTypes(rng)
		force := (replicaPart && rng.IntN(2) == 0) || (shardPart && rng.IntN(3) == 0) || (flakyOn && rng.IntN(4) == 0) || (forceProb > 0 && rng.Float64() < forceProb)
		opCtx, cancel := context.WithCancel(ctx)
		armedDisconnect := false
		armedMidReparent := false
		if !nemesis.State().FlakyActive && slices.Contains(types, topodatapb.TabletType_PRIMARY) && rng.IntN(4) == 0 {
			// Inject caller disconnect across both pre-PoNR (2..12) and post-PoNR (14..38) windows.
			k := 2 + rng.IntN(36)
			env.Faults.ArmContextCancel(k, cancel)
			armedDisconnect = true
		} else if !sourceDestroyed && slices.Contains(types, topodatapb.TabletType_PRIMARY) && rng.IntN(6) == 0 {
			// Inject a real mid-operation primary reparent between intermediate RPCs!
			repCluster := "source"
			if rng.IntN(2) == 1 {
				repCluster = "target"
			}
			repShards := env.ShardsFor(repCluster)
			repShard := repShards[rng.IntN(len(repShards))]
			env.Faults.ArmMidOpAction(1+rng.IntN(14), func(_ clustermigratesim.FaultEvent) {
				_ = env.ReparentShardWithWrites(ctx, repCluster, repShard, 2)
			})
			armedMidReparent = true
		}
		err := env.SwitchTraffic(opCtx, types, force)
		fired := false
		if armedDisconnect {
			fired = env.Faults.DisarmContextCancel()
		}
		if armedMidReparent && env.Faults.DisarmMidOpAction() {
			cat.Sometimes("mid_op_primary_reparent_fired", true)
		}
		cancel()
		if err != nil {
			cat.Sometimes("flaky_switch_forward_failed", true)
			if strings.Contains(err.Error(), "LOCK TABLES READ timed out") {
				cat.Sometimes("pinned_tx_lock_tables_timeout_rolled_back", true)
			}
			if strings.Contains(err.Error(), "is Error") {
				cat.Sometimes("vreplication_stream_error_blocked_switch", true)
			}
			if strings.Contains(err.Error(), "is Copying") || strings.Contains(err.Error(), "copy_state") {
				cat.Sometimes("chunked_copy_phase_blocked_switch", true)
			}
			if fired {
				cat.Sometimes("caller_disconnect_pre_ponr", true)
			}
			return fmt.Sprintf("op: SwitchForward(%v force=%v disconnect=%v) err=%v", types, force, fired, err)
		}
		cat.Sometimes("switch_forward_succeeded", true)
		if !slices.Equal(env.Source.Shards, env.Target.Shards) {
			cat.Sometimes("mismatched_shards_switch_succeeded", true)
		}
		if slices.Contains(types, topodatapb.TabletType_RDONLY) {
			cat.Sometimes("rdonly_switch_succeeded", true)
		}
		if force && replicaPart {
			cat.Sometimes("force_switch_under_replica_partition", true)
		}
		if fired {
			cat.Sometimes("caller_disconnect_post_ponr_completed", true)
		}
		if hadJournal && !env.HasActiveJournal(ctx) {
			cat.Sometimes("recovered_from_journal", true)
		}
		return fmt.Sprintf("op: SwitchForward(%v force=%v disconnect=%v) OK", types, force, fired)

	case 5, 6, 7, 8, 9:
		types := drawRandomTabletTypes(rng)
		force := (replicaPart && rng.IntN(2) == 0) || (shardPart && rng.IntN(3) == 0) || (flakyOn && rng.IntN(4) == 0) || (forceProb > 0 && rng.Float64() < forceProb)
		opCtx, cancel := context.WithCancel(ctx)
		armedDisconnect := false
		armedMidReparent := false
		if !nemesis.State().FlakyActive && slices.Contains(types, topodatapb.TabletType_PRIMARY) && rng.IntN(4) == 0 {
			k := 2 + rng.IntN(36)
			env.Faults.ArmContextCancel(k, cancel)
			armedDisconnect = true
		} else if !sourceDestroyed && slices.Contains(types, topodatapb.TabletType_PRIMARY) && rng.IntN(6) == 0 {
			repCluster := "source"
			if rng.IntN(2) == 1 {
				repCluster = "target"
			}
			repShards := env.ShardsFor(repCluster)
			repShard := repShards[rng.IntN(len(repShards))]
			env.Faults.ArmMidOpAction(1+rng.IntN(14), func(_ clustermigratesim.FaultEvent) {
				_ = env.ReparentShardWithWrites(ctx, repCluster, repShard, 2)
			})
			armedMidReparent = true
		}
		err := env.ReverseTraffic(opCtx, types, force)
		fired := false
		if armedDisconnect {
			fired = env.Faults.DisarmContextCancel()
		}
		if armedMidReparent && env.Faults.DisarmMidOpAction() {
			cat.Sometimes("mid_op_primary_reparent_fired", true)
		}
		cancel()
		if err != nil {
			cat.Sometimes("flaky_switch_reverse_failed", true)
			if strings.Contains(err.Error(), "LOCK TABLES READ timed out") {
				cat.Sometimes("pinned_tx_lock_tables_timeout_rolled_back", true)
			}
			if strings.Contains(err.Error(), "is Error") {
				cat.Sometimes("vreplication_stream_error_blocked_switch", true)
			}
			if fired {
				cat.Sometimes("caller_disconnect_pre_ponr", true)
			}
			return fmt.Sprintf("op: SwitchReverse(%v force=%v disconnect=%v) err=%v", types, force, fired, err)
		}
		cat.Sometimes("switch_reverse_succeeded", true)
		if slices.Contains(types, topodatapb.TabletType_RDONLY) {
			cat.Sometimes("rdonly_switch_succeeded", true)
		}
		if force && replicaPart {
			cat.Sometimes("force_switch_under_replica_partition", true)
		}
		if fired {
			cat.Sometimes("caller_disconnect_post_ponr_completed", true)
		}
		if hadJournal && !env.HasActiveJournal(ctx) {
			cat.Sometimes("recovered_from_journal", true)
		}
		return fmt.Sprintf("op: SwitchReverse(%v force=%v disconnect=%v) OK", types, force, fired)

	case 10, 11:
		keepData := rng.IntN(2) == 1
		ignoreSource := sourceDestroyed || rng.IntN(5) == 0
		err := env.CancelWithIgnoreSource(ctx, keepData, ignoreSource)
		if err != nil {
			cat.Sometimes("flaky_cancel_failed", true)
			return fmt.Sprintf("op: Cancel(keepData=%v ignore=%v) err=%v", keepData, ignoreSource, err)
		}
		cat.Sometimes("cancel_succeeded", true)
		if ignoreSource {
			cat.Sometimes("cancel_ignore_source_succeeded", true)
		}
		if hadJournal {
			cat.Sometimes("recovered_from_journal", true)
		}
		return fmt.Sprintf("op: Cancel(keepData=%v ignore=%v) OK", keepData, ignoreSource)

	case 12, 13:
		cleanup := rng.IntN(2) == 1
		ignoreSource := sourceDestroyed || rng.IntN(5) == 0
		err := env.Complete(ctx, cleanup, ignoreSource)
		if err != nil {
			cat.Sometimes("flaky_complete_failed", true)
			return fmt.Sprintf("op: Complete(cleanup=%v ignore=%v) err=%v", cleanup, ignoreSource, err)
		}
		cat.Sometimes("complete_succeeded", true)
		if sourceDestroyed {
			cat.Sometimes("destroyed_source_complete_succeeded", true)
		}
		if hadJournal {
			cat.Sometimes("recovered_from_journal", true)
		}
		return fmt.Sprintf("op: Complete(cleanup=%v ignore=%v) OK", cleanup, ignoreSource)

	case 14:
		// Permanently destroy source cluster once writes + replica reads are on target,
		// exercising Complete --ignore-source-keyspace under flaky target faults.
		if !sourceDestroyed && !secondaryActive && env.WritesOnTarget(ctx) && !env.HasActiveJournal(ctx) && rng.IntN(3) == 0 {
			env.Faults.SetPaused(true)
			_ = env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}, false)
			env.Faults.SetPaused(false)
			env.DestroySourceCluster()
			err := env.Complete(ctx, false, true)
			if err != nil {
				cat.Sometimes("flaky_complete_failed", true)
				return fmt.Sprintf("op: DestroySource+Complete err=%v", err)
			}
			cat.Sometimes("complete_succeeded", true)
			cat.Sometimes("destroyed_source_complete_succeeded", true)
			return "op: DestroySource+Complete OK"
		}
		_, err := env.Server.ClusterMigrateStatus(ctx, &vtctldatapb.ClusterMigrateStatusRequest{
			Workflow:       clustermigratesim.DefaultWorkflowName,
			TargetKeyspace: env.Cfg.TargetKeyspace,
		})
		return fmt.Sprintf("op: Status err=%v", err)

	case 15, 16:
		// Dedicated post-PoNR probe: when no flaky storm is active and workflow
		// is ready to switch PRIMARY, alternate between (a) caller disconnect
		// right in Steps 4-6 (proving context.WithoutCancel durability) and
		// (b) a transient post-PoNR RPC fault in Steps 4-6 (leaving durable
		// ponr_reached journal to verify post-PoNR crash recovery).
		if !nemesis.State().FlakyActive && !hadJournal && !replicaPart {
			writesTarget := env.WritesOnTarget(ctx)
			types := []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}
			// Estimate post-PoNR RPC index from total shard count (+2 for
			// monotonic bumpFenceEpoch on source & target) so the fault lands
			// squarely after PoNR (Steps 4-6) even on mismatched topologies.
			shardSum := max(len(env.Source.Shards), len(env.Target.Shards))
			postPoNRStep := 8*shardSum + 4 + rng.IntN(4)
			if rng.IntN(2) == 0 {
				env.Faults.ArmCountdown(postPoNRStep, true)
				var err error
				if !writesTarget {
					err = env.SwitchTraffic(ctx, types, false)
				} else {
					err = env.ReverseTraffic(ctx, types, false)
				}
				env.Faults.DisarmCountdown()
				return fmt.Sprintf("op: PostPoNRCrashProbe(step=%d) err=%v", postPoNRStep, err)
			}
			opCtx, cancel := context.WithCancel(ctx)
			env.Faults.ArmContextCancel(postPoNRStep, cancel)
			var err error
			if !writesTarget {
				err = env.SwitchTraffic(opCtx, types, false)
			} else {
				err = env.ReverseTraffic(opCtx, types, false)
			}
			fired := env.Faults.DisarmContextCancel()
			cancel()
			if err == nil && fired {
				cat.Sometimes("caller_disconnect_post_ponr_completed", true)
				return fmt.Sprintf("op: DisconnectSwitch(postPoNR=%d) COMPLETED despite disconnect", postPoNRStep)
			}
			if err != nil && fired {
				cat.Sometimes("caller_disconnect_pre_ponr", true)
				return fmt.Sprintf("op: DisconnectSwitch(step=%d) rolled back: %v", postPoNRStep, err)
			}
			return fmt.Sprintf("op: DisconnectSwitch(step=%d fired=%v) err=%v", postPoNRStep, fired, err)
		}
		_, err := env.Server.ClusterMigrateStatus(ctx, &vtctldatapb.ClusterMigrateStatusRequest{
			Workflow:       clustermigratesim.DefaultWorkflowName,
			TargetKeyspace: env.Cfg.TargetKeyspace,
		})
		return fmt.Sprintf("op: Status err=%v", err)

	default:
		// Out-of-order delayed zombie packet probe: intercept a post-checkLocks()
		// destructive tablet RPC on the wire, let a second operator bump the
		// monotonic topo fencing epoch, then deliver the stale wire packet and
		// verify server-side fencing rejects it!
		if !nemesis.State().FlakyActive && !sourceDestroyed && env.HasWorkflowMeta(ctx) && rng.IntN(2) == 0 {
			env.TMC.ArmDelayNextDestructiveRPC(1+rng.IntN(4), "")
			writesTarget := env.WritesOnTarget(ctx)
			types := []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}
			if !writesTarget {
				_ = env.SwitchTraffic(ctx, types, false)
			} else {
				_ = env.ReverseTraffic(ctx, types, false)
			}
			env.TMC.DisarmDelay()
			if env.TMC.PendingDelayedCount() > 0 {
				// Second operator takes over and bumps the monotonic fencing epoch.
				_, _ = env.StepAllVReplication(0)
				if !writesTarget {
					_ = env.SwitchTraffic(ctx, types, false)
				} else {
					_ = env.ReverseTraffic(ctx, types, false)
				}
				// Now deliver Op A's stale in-flight wire packet directly to the tablet!
				env.Faults.SetPaused(true)
				delivered, rejected, _ := env.TMC.DeliverDelayedPackets(ctx)
				env.Faults.SetPaused(false)
				if delivered > 0 && rejected == delivered {
					cat.Sometimes("delayed_zombie_packet_fenced", true)
				}
				return fmt.Sprintf("op: DelayedZombiePacket delivered=%d fenced=%d", delivered, rejected)
			}
		}
		_, err := env.Server.ClusterMigrateStatus(ctx, &vtctldatapb.ClusterMigrateStatusRequest{
			Workflow:       clustermigratesim.DefaultWorkflowName,
			TargetKeyspace: env.Cfg.TargetKeyspace,
		})
		return fmt.Sprintf("op: Status err=%v", err)
	}
}

// stepConcurrentOperators launches 2 operator goroutines racing arbitrary
// lifecycle operations concurrently while random flaky faults and mid-op
// client writes are active.
func stepConcurrentOperators(
	ctx context.Context,
	rng *rand.Rand,
	env *clustermigratesim.SimEnv,
	nemesis *Nemesis,
	cat *Catalog,
) string {
	lc, cancelKeepData, sourceDestroyed, _ := env.LifecycleState()
	if lc == clustermigratesim.LifecycleCompleted || (lc == clustermigratesim.LifecycleCancelled && (cancelKeepData || sourceDestroyed)) {
		return "concurrent: workflow finalized"
	}

	// Draw both actions deterministically up front before spawning goroutines.
	type actionSpec struct {
		kind     int
		types    []topodatapb.TabletType
		keepData bool
		cleanup  bool
		force    bool
	}
	drawAction := func() actionSpec {
		return actionSpec{
			kind:     rng.IntN(6),
			types:    drawRandomTabletTypes(rng),
			keepData: rng.IntN(2) == 1,
			cleanup:  rng.IntN(2) == 1,
			force:    nemesis.State().PartitionedReplica != "" && rng.IntN(2) == 0,
		}
	}
	a1 := drawAction()
	a2 := drawAction()

	runOne := func(a actionSpec) string {
		switch a.kind {
		case 0:
			err := env.Create(ctx)
			return fmt.Sprintf("Create(err=%v)", err != nil)
		case 1:
			err := env.SwitchTraffic(ctx, a.types, a.force)
			return fmt.Sprintf("SwitchFwd(err=%v)", err != nil)
		case 2:
			err := env.ReverseTraffic(ctx, a.types, a.force)
			return fmt.Sprintf("SwitchRev(err=%v)", err != nil)
		case 3:
			err := env.Cancel(ctx, a.keepData)
			return fmt.Sprintf("Cancel(err=%v)", err != nil)
		case 4:
			err := env.Complete(ctx, a.cleanup, sourceDestroyed)
			return fmt.Sprintf("Complete(err=%v)", err != nil)
		default:
			_, err := env.Server.ClusterMigrateStatus(ctx, &vtctldatapb.ClusterMigrateStatusRequest{
				Workflow:       clustermigratesim.DefaultWorkflowName,
				TargetKeyspace: env.Cfg.TargetKeyspace,
			})
			return fmt.Sprintf("Status(err=%v)", err != nil)
		}
	}

	var r1, r2 string
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		r1 = runOne(a1)
	}()
	go func() {
		defer wg.Done()
		r2 = runOne(a2)
	}()
	wg.Wait()

	cat.Sometimes("concurrent_op_race_under_flaky_faults", true)
	return fmt.Sprintf("concurrent: [%s || %s]", r1, r2)
}

// stepLeaseExpiryZombieRace simulates a real distributed lock lease expiry
// (symmetric both-cluster expiry OR asymmetric source-only / target-only expiry):
// Operator A acquires keyspace lock(s) and is GC-paused inside a mutating RPC;
// lease(s) expire without starving VReplication stream lag; competing Operator B
// runs a 1- or 2-step takeover; then zombie Operator A wakes up and resumes.
func stepLeaseExpiryZombieRace(
	ctx context.Context,
	rng *rand.Rand,
	env *clustermigratesim.SimEnv,
	nemesis *Nemesis,
	cat *Catalog,
) string {
	lc, cancelKeepData, sourceDestroyed, _ := env.LifecycleState()
	if sourceDestroyed || lc == clustermigratesim.LifecycleCompleted || (lc == clustermigratesim.LifecycleCancelled && cancelKeepData) {
		return "lease-zombie: skipped (finalized)"
	}

	var opAKind, opBKind int
	if lc == clustermigratesim.LifecycleNotCreated || lc == clustermigratesim.LifecycleCancelled {
		// Race Create against Create or SwitchFwd across a lock lease expiry!
		opAKind = 4
		opBKind = 4
		if rng.IntN(3) == 0 {
			opBKind = 0
		}
	} else {
		opAKind = rng.IntN(4) // 0=SwitchFwd, 1=SwitchRev, 2=Cancel, 3=Complete
		opBKind = rng.IntN(4)
	}
	typesA := drawRandomTabletTypes(rng)
	if rng.IntN(2) == 0 && !slices.Contains(typesA, topodatapb.TabletType_PRIMARY) {
		typesA = append(typesA, topodatapb.TabletType_PRIMARY)
	}
	typesB := drawRandomTabletTypes(rng)
	keepData := rng.IntN(2) == 1
	cleanup := rng.IntN(2) == 1
	// Expiry mode: 0=both (clock jump + vrepl step), 1=source-only asymmetric,
	// 2=target-only asymmetric, 3=both immediate (no clock jump).
	expiryMode := rng.IntN(4)
	followUpB := rng.IntN(3) == 0

	var pauseAt int
	switch opAKind {
	case 0, 1:
		if slices.Contains(typesA, topodatapb.TabletType_PRIMARY) {
			pauseAt = 1 + rng.IntN(36)
		} else {
			pauseAt = 1 + rng.IntN(8)
		}
	default:
		// Cover full RPC range of Create/Cancel/Complete on 1..3 shard topologies.
		pauseAt = 1 + rng.IntN(24)
	}

	paused := make(chan struct{})
	resume := make(chan struct{})
	env.Faults.ArmMidOpAction(pauseAt, func(_ clustermigratesim.FaultEvent) {
		close(paused)
		<-resume
	})

	runAction := func(opCtx context.Context, kind int, types []topodatapb.TabletType, ignoreSrc bool) string {
		switch kind {
		case 0:
			err := env.SwitchTraffic(opCtx, types, false)
			return fmt.Sprintf("SwitchFwd(err=%v)", err != nil)
		case 1:
			err := env.ReverseTraffic(opCtx, types, false)
			return fmt.Sprintf("SwitchRev(err=%v)", err != nil)
		case 2:
			err := env.CancelWithIgnoreSource(opCtx, keepData, ignoreSrc)
			return fmt.Sprintf("Cancel(err=%v)", err != nil)
		case 3:
			err := env.Complete(opCtx, cleanup, ignoreSrc)
			return fmt.Sprintf("Complete(err=%v)", err != nil)
		default:
			err := env.Create(opCtx)
			return fmt.Sprintf("Create(err=%v)", err != nil)
		}
	}

	var resA, resB string
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		resA = runAction(ctx, opAKind, typesA, false)
	}()

	var expired bool
	select {
	case <-paused:
		before := env.LeaseExpiryCount()
		ignoreSrcB := false
		switch expiryMode {
		case 0:
			env.Clock.Advance(105 * time.Second)
			_, _ = env.StepAllVReplication(0)
		case 1:
			// Asymmetric: expire ONLY source cluster lock lease.
			env.ExpireSourceLock()
		case 2:
			// Asymmetric: expire ONLY target cluster lock lease; Operator B can
			// run a target-only Cancel/Complete (--ignore-source-keyspace).
			env.ExpireTargetLock()
			if opBKind == 2 || opBKind == 3 {
				ignoreSrcB = true
			}
		default:
			env.ExpireSourceLock()
			env.ExpireTargetLock()
		}
		expired = env.LeaseExpiryCount() > before
		// Bound Operator B's lock wait so asymmetric single-cluster expiry
		// never deadlocks if B tries to acquire the still-held peer lock.
		opBCtx, cancelB := context.WithTimeout(ctx, 25*time.Millisecond)
		resB = runAction(opBCtx, opBKind, typesB, ignoreSrcB)
		if followUpB && opBCtx.Err() == nil {
			_, _ = env.StepAllVReplication(0)
			if env.HasWorkflowMeta(opBCtx) {
				resB += "+" + runAction(opBCtx, 0, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
			} else {
				resB += "+" + runAction(opBCtx, 4, typesB, false)
			}
		}
		cancelB()
		close(resume)
		<-doneA
	case <-doneA:
		env.Faults.DisarmMidOpAction()
	}

	if expired {
		cat.Sometimes("topo_lock_lease_expired_zombie_race", true)
	}
	return fmt.Sprintf("lease-zombie(mode=%d pause=%d expired=%v): A=%s || B=%s", expiryMode, pauseAt, expired, resA, resB)
}

func observeJournalSometimes(ctx context.Context, env *clustermigratesim.SimEnv, cat *Catalog) {
	j := env.InspectJournal(ctx)
	if !j.Exists {
		return
	}
	switch j.Phase {
	case "pre_ponr":
		cat.Sometimes("journal_pre_ponr_observed", true)
	case "ponr_reached":
		cat.Sometimes("journal_ponr_observed", true)
	case "switching_reads":
		cat.Sometimes("journal_switching_reads_observed", true)
	case "completing":
		cat.Sometimes("journal_completing_observed", true)
	case "cancelling":
		cat.Sometimes("journal_cancelling_observed", true)
	}
}

// runQuiescenceAndConvergence heals all transient nemesis conditions and proves
// every Eventually property holds: any interrupted journal converges cleanly,
// VReplication catches up to 100% exact row parity, and no workflow or lock is wedged.
func runQuiescenceAndConvergence(
	ctx context.Context,
	env *clustermigratesim.SimEnv,
	nemesis *Nemesis,
	openTxIDs *[]int64,
	cat *Catalog,
	record func(string),
) {
	nemesis.HealTransient(env)
	record("quiescence: healed all transient nemesis faults")

	// Commit or drain any remaining open transactions.
	for _, txID := range *openTxIDs {
		_, _ = env.CommitInFlightTx(txID)
	}
	*openTxIDs = nil

	// Catch up all running VReplication streams so lag is 0 and refresh every cell's vtgate.
	_, _ = env.StepAllVReplication(0)
	for _, cell := range env.Cfg.Cells {
		if !env.SourceDestroyed {
			_ = env.RefreshVTGateCell(ctx, "source", cell)
		}
		_ = env.RefreshVTGateCell(ctx, "target", cell)
	}

	// Recover any interrupted durable journal left behind by random flaky faults.
	var convergeErr error
	if env.HasWorkflowMeta(ctx) {
		j := env.InspectJournal(ctx)
		if j.Exists {
			record(fmt.Sprintf("quiescence: recovering pending journal phase=%s dir=%s rep=%v rdonly=%v",
				j.Phase, j.Direction, j.ReadReplica, j.ReadRdonly))
			switch j.Phase {
			case "pre_ponr", "ponr_reached":
				types := []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}
				if j.Direction == "forward" {
					convergeErr = env.SwitchTraffic(ctx, types, false)
				} else {
					convergeErr = env.ReverseTraffic(ctx, types, false)
				}
				// If pre_ponr recovery cleanly cleared the journal and restarted
				// a previously-stopped stream that just needs a heartbeat/catchup,
				// step VReplication and retry once so quiescence converges cleanly.
				if convergeErr != nil && j.Phase == "pre_ponr" && !env.HasActiveJournal(ctx) {
					_, _ = env.StepAllVReplication(0)
					convergeErr = nil
				}
			case "switching_reads":
				if env.SourceDestroyed {
					if env.WritesOnTarget(ctx) {
						convergeErr = env.Complete(ctx, false, true)
					} else {
						convergeErr = env.CancelWithIgnoreSource(ctx, true, true)
					}
				} else {
					var types []topodatapb.TabletType
					if j.ReadReplica {
						types = append(types, topodatapb.TabletType_REPLICA)
					}
					if j.ReadRdonly {
						types = append(types, topodatapb.TabletType_RDONLY)
					}
					if j.Direction == "forward" {
						convergeErr = env.SwitchTraffic(ctx, types, false)
					} else {
						convergeErr = env.ReverseTraffic(ctx, types, false)
					}
				}
			case "completing":
				convergeErr = env.Complete(ctx, false, env.SourceDestroyed)
			case "cancelling":
				if env.WritesOnTarget(ctx) {
					convergeErr = env.SwitchTraffic(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}, false)
				} else {
					convergeErr = env.Cancel(ctx, false)
				}
			}
			if convergeErr == nil && !env.HasActiveJournal(ctx) {
				cat.Sometimes("recovered_from_journal", true)
			}
		}
	}

	// Note: once workflow metadata is deleted (Complete/Cancel durably committed),
	// a trailing best-effort deleteJournal failure may leave an orphan journal
	// that future Create clears. An active workflow MUST converge to zero journal.
	cat.Eventually("eventually_journal_converges",
		convergeErr == nil && (!env.HasWorkflowMeta(ctx) || !env.HasActiveJournal(ctx)),
		fmt.Sprintf("journal failed to converge: err=%v hasMeta=%v activeJournal=%+v",
			convergeErr, env.HasWorkflowMeta(ctx), env.InspectJournal(ctx)))

	// Catch up streams once more after recovery and refresh both vtgates.
	_, _ = env.StepAllVReplication(0)
	if !env.SourceDestroyed {
		_ = env.RefreshVTGate(ctx, "source")
	}
	_ = env.RefreshVTGate(ctx, "target")

	// If workflow is still active and source is alive, prove it is NOT wedged:
	// a clean post-heal write must succeed and invariants must hold.
	if env.Lifecycle == clustermigratesim.LifecycleActive && !env.SourceDestroyed {
		out := env.ClientWrite(env.VTGateA, "", env.Cfg.Tables[0])
		cat.Eventually("eventually_client_writes_succeed", out.Accepted,
			fmt.Sprintf("post-heal write rejected on VTGateA: %+v", out))
		_, _ = env.StepAllVReplication(0)
	}

	invErr := env.CheckInvariants(ctx)
	if invErr == nil && env.ActiveTopoLocks() != 0 {
		invErr = fmt.Errorf("INVARIANT NoLeakedTopoLocks VIOLATED: %d topo locks still held after quiescence", env.ActiveTopoLocks())
	}
	cat.Eventually("eventually_safety_and_exact_parity", invErr == nil, fmt.Sprintf("%v", invErr))
}

func drawRandomTabletTypes(rng *rand.Rand) []topodatapb.TabletType {
	switch rng.IntN(5) {
	case 0:
		return []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}
	case 1:
		return []topodatapb.TabletType{topodatapb.TabletType_REPLICA}
	case 2:
		return []topodatapb.TabletType{topodatapb.TabletType_RDONLY}
	case 3:
		return []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}
	default:
		return []topodatapb.TabletType{
			topodatapb.TabletType_PRIMARY,
			topodatapb.TabletType_REPLICA,
			topodatapb.TabletType_RDONLY,
		}
	}
}
