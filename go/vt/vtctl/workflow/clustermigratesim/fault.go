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
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
)

// ErrInjectedFault is returned whenever the FaultController triggers a
// deterministic fault on a topo or tablet RPC.
var ErrInjectedFault = errors.New("sim: injected fault")

// FaultEvent records a single topo or tablet operation observed during a run.
type FaultEvent struct {
	// Seq is the 1-based monotonic operation sequence number.
	Seq int

	// Layer is "topo" or "tmc".
	Layer string

	// Cluster is "source" or "target".
	Cluster string

	// Op is the operation name (e.g., "Update", "RefreshState", "VReplicationWaitForPos").
	Op string

	// Target is the topo path or shard name.
	Target string

	// Failed is true if a fault was injected on this operation.
	Failed bool
}

// FaultController deterministically injects faults into topo and tablet RPCs.
type FaultController struct {
	mu     sync.Mutex
	hookMu sync.Mutex

	// pauseDepth disables fault injection while > 0 (ref-counted so nested
	// helpers like CheckInvariants -> HasActiveJournal never unpause an outer pause).
	pauseDepth int

	// inHook prevents recursive mid-op action invocations while one is running.
	inHook bool

	// stepHook, when non-nil, fires deterministically before every mutating RPC
	// so tests can interleave live client writes and mid-operation invariant checks.
	stepHook func(ev FaultEvent)

	// failAtCountdown triggers a one-shot fault when > 0 and decrements to 0 on
	// matching write/RPC operations.
	failAtCountdown int

	// afterCommitCountdown, when > 0, decrements on CheckAfter calls and forces
	// a deterministic ambiguous after-commit reply drop when it reaches 0.
	afterCommitCountdown int

	// afterCommitCountdownFired records whether afterCommitCountdown fired.
	afterCommitCountdownFired bool

	// countdownMutatingOnly restricts countdown faults to mutating/switch-critical
	// operations when true so read-only probes don't skew step numbers.
	countdownMutatingOnly bool

	// partitionedClusters maps cluster name ("source" or "target") -> true when
	// all topo and tablet RPCs to that cluster fail.
	partitionedClusters map[string]bool

	// partitionedShards maps "cluster/shard" -> true when tablet RPCs to that
	// shard fail.
	partitionedShards map[string]bool

	// partitionedReplicas maps "cluster/shard" -> true when REPLICA/RDONLY tablet RPCs
	// (such as RefreshState) fail while the shard's PRIMARY remains healthy.
	partitionedReplicas map[string]bool

	// partitionedCells maps "cluster/cell" -> true when topo RPCs targeting that
	// cell (e.g. RebuildSrvVSchema in zone2) fail while other cells stay healthy.
	partitionedCells map[string]bool

	// cancelCountdown, when > 0, decrements on mutating RPCs and invokes
	// cancelFn when it reaches 0 to simulate a caller disconnecting mid-RPC.
	cancelCountdown int
	cancelFn        context.CancelFunc
	cancelFired     bool

	// midOpCountdown, when > 0, decrements on mutating RPCs and invokes
	// midOpFn (e.g., mid-op primary reparent or zombie lock-lease pause).
	midOpCountdown int
	midOpFn        func(ev FaultEvent)
	midOpFired     bool

	// targetedRules maps "layer:cluster:op:targetPrefix" -> remaining fault count
	// (-1 means permanent until cleared).
	targetedRules map[string]int

	// randEnabled turns on schedule-independent deterministic random flaky faults
	// across reads, writes, and rollbacks using randSeed + per-key call counts.
	randEnabled bool

	// randSeed + randEpoch seed the pure SplitMix64 hash for random flaky faults.
	randSeed  uint64
	randEpoch uint64

	// randCallCounts tracks invocations per (layer:cluster:op:target) so even
	// concurrent fan-out reads (GetTabletMap, RebuildSrvVSchema) get identical
	// deterministic coin flips regardless of goroutine scheduling order.
	randCallCounts map[string]uint64

	// randReadProb is the per-RPC failure probability for read operations.
	randReadProb float64

	// randWriteProb is the per-RPC failure probability for mutating operations.
	randWriteProb float64

	// randAfterProb is the per-RPC probability of an ambiguous after-commit
	// fault (server mutates successfully, then reply is dropped so caller sees error).
	randAfterProb float64

	// randReadFaults counts read RPCs failed by random flaky injection.
	randReadFaults int

	// randWriteFaults counts mutating RPCs failed by random flaky injection.
	randWriteFaults int

	// randAfterFaults counts ambiguous after-commit faults triggered after server mutation.
	randAfterFaults int

	// seq counts all recorded events.
	seq int

	// trace stores recent events for failure diagnostics.
	trace []FaultEvent
}

// NewFaultController creates an idle FaultController.
func NewFaultController() *FaultController {
	return &FaultController{
		partitionedClusters: make(map[string]bool),
		partitionedShards:   make(map[string]bool),
		partitionedReplicas: make(map[string]bool),
		partitionedCells:    make(map[string]bool),
		targetedRules:       make(map[string]int),
		randCallCounts:      make(map[string]uint64),
	}
}

// SetPaused increments (when true) or decrements (when false) the ref-counted
// pause depth for fault injection.
func (fc *FaultController) SetPaused(paused bool) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if paused {
		fc.pauseDepth++
	} else if fc.pauseDepth > 0 {
		fc.pauseDepth--
	}
}

// SetStepHook registers a callback invoked before every mutating topo/tablet
// RPC (while fault checking is active and not already inside a hook).
func (fc *FaultController) SetStepHook(fn func(ev FaultEvent)) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.stepHook = fn
}

// ArmCountdown arms a one-shot fault that triggers on the Nth subsequent
// eligible operation (1 = very next operation). Passing n <= 0 disarms it.
func (fc *FaultController) ArmCountdown(n int, mutatingOnly bool) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.failAtCountdown = n
	fc.countdownMutatingOnly = mutatingOnly
}

// DisarmCountdown clears any armed countdown fault.
func (fc *FaultController) DisarmCountdown() {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.failAtCountdown = 0
}

// SetClusterPartition isolates or heals an entire cluster ("source" or "target").
func (fc *FaultController) SetClusterPartition(cluster string, partitioned bool) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if partitioned {
		fc.partitionedClusters[cluster] = true
	} else {
		delete(fc.partitionedClusters, cluster)
	}
}

// SetShardPartition isolates or heals a single shard ("source"/"target", shard).
func (fc *FaultController) SetShardPartition(cluster, shard string, partitioned bool) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := cluster + "/" + shard
	if partitioned {
		fc.partitionedShards[key] = true
	} else {
		delete(fc.partitionedShards, key)
	}
}

// SetReplicaPartition isolates or heals only the REPLICA tablet on a shard
// while keeping the shard's PRIMARY healthy (testing partial refresh and --force).
func (fc *FaultController) SetReplicaPartition(cluster, shard string, partitioned bool) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := cluster + "/" + shard
	if partitioned {
		fc.partitionedReplicas[key] = true
	} else {
		delete(fc.partitionedReplicas, key)
	}
}

// CheckReplica returns an injected fault if the replica on cluster/shard is partitioned.
func (fc *FaultController) CheckReplica(cluster, shard, op string) error {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.pauseDepth > 0 {
		return nil
	}
	if fc.partitionedReplicas[cluster+"/"+shard] {
		return fmt.Errorf("%w: replica %s/%s partitioned during %s", ErrInjectedFault, cluster, shard, op)
	}
	return nil
}

// SetCellPartition isolates or heals a single cell's topo operations on cluster
// (testing partial multi-cell SrvVSchema rebuilds and cell skew).
func (fc *FaultController) SetCellPartition(cluster, cell string, partitioned bool) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := cluster + "/" + cell
	if partitioned {
		fc.partitionedCells[key] = true
	} else {
		delete(fc.partitionedCells, key)
	}
}

// CheckCell returns an injected fault if (cluster, cell) is currently partitioned.
func (fc *FaultController) CheckCell(cluster, cell, op string) error {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.pauseDepth > 0 || cell == "" {
		return nil
	}
	if fc.partitionedCells[cluster+"/"+cell] {
		return fmt.Errorf("%w: cell %s/%s partitioned during %s", ErrInjectedFault, cluster, cell, op)
	}
	return nil
}

// ArmMidOpAction arms a one-shot callback invoked right before the Nth mutating
// RPC (used for mid-operation primary reparents and zombie lease-expiry pauses).
func (fc *FaultController) ArmMidOpAction(n int, fn func(ev FaultEvent)) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.midOpCountdown = n
	fc.midOpFn = fn
	fc.midOpFired = false
}

// DisarmMidOpAction clears any pending mid-op action and reports whether it fired.
func (fc *FaultController) DisarmMidOpAction() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fired := fc.midOpFired
	fc.midOpCountdown = 0
	fc.midOpFn = nil
	fc.midOpFired = false
	return fired
}

// ArmContextCancel arms a one-shot caller disconnect that calls cancel right
// before the Nth mutating RPC (1 = very next mutating RPC).
func (fc *FaultController) ArmContextCancel(n int, cancel context.CancelFunc) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.cancelCountdown = n
	fc.cancelFn = cancel
	fc.cancelFired = false
}

// DisarmContextCancel clears any pending context cancel and reports whether it fired.
func (fc *FaultController) DisarmContextCancel() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fired := fc.cancelFired
	fc.cancelCountdown = 0
	fc.cancelFn = nil
	fc.cancelFired = false
	return fired
}

// AddTargetedFault injects count faults (-1 = permanent) matching layer, cluster,
// op, and targetPrefix (empty string acts as wildcard).
func (fc *FaultController) AddTargetedFault(layer, cluster, op, targetPrefix string, count int) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	key := fmt.Sprintf("%s:%s:%s:%s", layer, cluster, op, targetPrefix)
	fc.targetedRules[key] = count
}

// EnableRandomFaults turns on schedule-independent deterministic per-RPC random
// flaky fault injection seeded by seed, with independent read and write failure
// probabilities. Because Check runs on every topo and tablet RPC, this also
// injects faults inside rollback paths (rollbackPrePoNR and Create rollback).
func (fc *FaultController) EnableRandomFaults(seed uint64, readProb, writeProb float64) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.randEnabled = true
	fc.randSeed = seed
	fc.randEpoch++
	fc.randReadProb = readProb
	fc.randWriteProb = writeProb
}

// EnableAfterCommitFaults sets the probability of ambiguous after-commit
// faults (mutation commits on server, then reply drops so caller gets error).
func (fc *FaultController) EnableAfterCommitFaults(afterProb float64) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.randAfterProb = afterProb
}

// DisableRandomFaults turns off per-RPC random flaky fault injection.
func (fc *FaultController) DisableRandomFaults() {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.randEnabled = false
	fc.randReadProb = 0
	fc.randWriteProb = 0
	fc.randAfterProb = 0
}

// RandomFaultCounts returns how many read and write RPCs were failed by random
// flaky fault injection.
func (fc *FaultController) RandomFaultCounts() (readFaults, writeFaults int) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.randReadFaults, fc.randWriteFaults
}

// AfterCommitFaultCount returns how many ambiguous after-commit faults fired.
func (fc *FaultController) AfterCommitFaultCount() int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.randAfterFaults
}

// ClearAll resets every active fault rule, partition, countdown, and random mode.
func (fc *FaultController) ClearAll() {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.failAtCountdown = 0
	fc.cancelCountdown = 0
	fc.cancelFn = nil
	fc.cancelFired = false
	fc.midOpCountdown = 0
	fc.midOpFn = nil
	fc.midOpFired = false
	fc.randEnabled = false
	fc.randReadProb = 0
	fc.randWriteProb = 0
	fc.randAfterProb = 0
	clear(fc.partitionedClusters)
	clear(fc.partitionedShards)
	clear(fc.partitionedReplicas)
	clear(fc.partitionedCells)
	clear(fc.targetedRules)
}

func deterministicUnitFloat(seed, epoch, count uint64, key string) float64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	x := h.Sum64() ^ seed ^ (epoch * 0x9e3779b97f4a7c15) ^ (count * 0xbf58476d1ce4e5b9)
	// SplitMix64 finalizer for uniform bit distribution.
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x = x ^ (x >> 31)
	return float64(x>>11) / (1 << 53)
}

// ResetTrace clears the recorded trace and resets the event counter.
func (fc *FaultController) ResetTrace() {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.seq = 0
	fc.trace = fc.trace[:0]
}

// Trace returns a copy of all recorded events.
func (fc *FaultController) Trace() []FaultEvent {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	out := make([]FaultEvent, len(fc.trace))
	copy(out, fc.trace)
	return out
}

// Check evaluates whether an operation should fail and records it in the trace.
func (fc *FaultController) Check(layer, cluster, op, target string, mutating bool) error {
	fc.mu.Lock()
	if fc.pauseDepth > 0 {
		fc.mu.Unlock()
		return nil
	}

	fc.seq++
	ev := FaultEvent{
		Seq:     fc.seq,
		Layer:   layer,
		Cluster: cluster,
		Op:      op,
		Target:  target,
	}

	var hook func(FaultEvent)
	if mutating && fc.stepHook != nil && !fc.inHook {
		hook = fc.stepHook
	}
	fc.mu.Unlock()

	if hook != nil {
		// Serialize stepHook across concurrent shard goroutines (e.g.
		// materializer forAllShards) so hooks are never silently dropped.
		fc.hookMu.Lock()
		hook(ev)
		fc.hookMu.Unlock()
	}

	var fireCancel context.CancelFunc
	var fireMidOp func(FaultEvent)
	fc.mu.Lock()
	if fc.pauseDepth > 0 {
		fc.mu.Unlock()
		return nil
	}
	if mutating && fc.midOpCountdown > 0 && !fc.inHook {
		fc.midOpCountdown--
		if fc.midOpCountdown == 0 && fc.midOpFn != nil {
			fireMidOp = fc.midOpFn
			fc.midOpFn = nil
			fc.midOpFired = true
			fc.inHook = true
		}
	}
	if mutating && fc.cancelCountdown > 0 {
		fc.cancelCountdown--
		if fc.cancelCountdown == 0 && fc.cancelFn != nil {
			fireCancel = fc.cancelFn
			fc.cancelFn = nil
			fc.cancelFired = true
		}
	}
	fc.mu.Unlock()

	if fireMidOp != nil {
		fireMidOp(ev)
		fc.mu.Lock()
		fc.inHook = false
		fc.mu.Unlock()
	}

	if fireCancel != nil {
		fireCancel()
	}

	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.pauseDepth > 0 {
		return nil
	}

	var failErr error
	switch {
	case fc.partitionedClusters[cluster]:
		failErr = fmt.Errorf("%w: cluster %s partitioned during %s.%s(%s)", ErrInjectedFault, cluster, layer, op, target)
	case layer == "tmc" && fc.partitionedShards[cluster+"/"+target]:
		failErr = fmt.Errorf("%w: shard %s/%s partitioned during %s", ErrInjectedFault, cluster, target, op)
	case fc.matchTargetedLocked(layer, cluster, op, target):
		failErr = fmt.Errorf("%w: targeted fault on %s:%s:%s(%s)", ErrInjectedFault, layer, cluster, op, target)
	case fc.failAtCountdown > 0 && (!fc.countdownMutatingOnly || mutating):
		fc.failAtCountdown--
		if fc.failAtCountdown == 0 {
			failErr = fmt.Errorf("%w: countdown fault at seq=%d on %s:%s:%s(%s)", ErrInjectedFault, fc.seq, layer, cluster, op, target)
		}
	case fc.randEnabled:
		prob := fc.randReadProb
		if mutating {
			prob = fc.randWriteProb
		}
		if prob > 0 {
			key := layer + ":" + cluster + ":" + op + ":" + target
			fc.randCallCounts[key]++
			if deterministicUnitFloat(fc.randSeed, fc.randEpoch, fc.randCallCounts[key], key) < prob {
				if mutating {
					fc.randWriteFaults++
				} else {
					fc.randReadFaults++
				}
				failErr = fmt.Errorf("%w: random flaky fault (mutating=%v p=%.2f) at seq=%d on %s:%s:%s(%s)",
					ErrInjectedFault, mutating, prob, fc.seq, layer, cluster, op, target)
			}
		}
	}

	ev.Failed = failErr != nil
	if len(fc.trace) < 4096 {
		fc.trace = append(fc.trace, ev)
	}
	return failErr
}

// ArmAfterCommitCountdown injects a one-shot ambiguous after-commit reply drop
// on the step-th CheckAfter call (1-indexed) for exhaustive 1..N boundary testing.
func (fc *FaultController) ArmAfterCommitCountdown(step int) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.afterCommitCountdown = step
	fc.afterCommitCountdownFired = false
}

// AfterCommitCountdownFired reports whether ArmAfterCommitCountdown fired.
func (fc *FaultController) AfterCommitCountdownFired() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.afterCommitCountdownFired
}

// DisarmAfterCommitCountdown clears any pending after-commit countdown.
func (fc *FaultController) DisarmAfterCommitCountdown() {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.afterCommitCountdown = 0
}

// CheckAfter simulates an ambiguous network failure AFTER a mutating topo or
// tablet RPC has already committed on the server: the caller receives an error
// even though the server state was mutated.
func (fc *FaultController) CheckAfter(layer, cluster, op, target string) error {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.pauseDepth > 0 {
		return nil
	}
	if fc.afterCommitCountdown > 0 {
		fc.afterCommitCountdown--
		if fc.afterCommitCountdown == 0 {
			fc.afterCommitCountdownFired = true
			fc.randAfterFaults++
			return fmt.Errorf("%w: countdown after-commit reply drop at seq=%d on %s:%s:%s(%s)",
				ErrInjectedFault, fc.seq, layer, cluster, op, target)
		}
	}
	if !fc.randEnabled || fc.randAfterProb <= 0 {
		return nil
	}
	key := "after:" + layer + ":" + cluster + ":" + op + ":" + target
	fc.randCallCounts[key]++
	if deterministicUnitFloat(fc.randSeed, fc.randEpoch, fc.randCallCounts[key], key) < fc.randAfterProb {
		fc.randAfterFaults++
		return fmt.Errorf("%w: ambiguous after-commit reply drop (p=%.2f) at seq=%d on %s:%s:%s(%s)",
			ErrInjectedFault, fc.randAfterProb, fc.seq, layer, cluster, op, target)
	}
	return nil
}

func (fc *FaultController) matchTargetedLocked(layer, cluster, op, target string) bool {
	for key, remaining := range fc.targetedRules {
		if remaining == 0 {
			continue
		}
		parts := strings.SplitN(key, ":", 4)
		if len(parts) != 4 {
			continue
		}
		if (parts[0] != "" && parts[0] != layer) ||
			(parts[1] != "" && parts[1] != cluster) ||
			(parts[2] != "" && parts[2] != op) ||
			(parts[3] != "" && !strings.HasPrefix(target, parts[3])) {
			continue
		}
		if remaining > 0 {
			fc.targetedRules[key] = remaining - 1
			if remaining-1 == 0 {
				delete(fc.targetedRules, key)
			}
		}
		return true
	}
	return false
}
