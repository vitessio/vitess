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
	"slices"
	"strings"
)

// ShrinkResult holds the minimal deterministic counterexample produced by
// ShrinkFailure for a failing DST seed or multiverse timeline.
type ShrinkResult struct {
	// Seed is the root PRNG seed.
	Seed uint64

	// OriginalTicks is the tick count of the original failing run.
	OriginalTicks int

	// MinimalTicks is the smallest tick count that still triggers a violation.
	MinimalTicks int

	// MinimalBranchSplits is the minimal set of multiverse branch splits needed
	// to reproduce the failure.
	MinimalBranchSplits []BranchSplit

	// FirstViolation is the violation observed on the minimized run.
	FirstViolation Violation

	// Trace is the minimized execution trace.
	Trace []string

	// ReproCommand is a copy-pasteable CLI command to reproduce the failure.
	ReproCommand string
}

// ShrinkFailure automatically delta-debugs a failing SeedConfig into the
// smallest deterministic tick prefix and minimal multiverse branch splits.
func ShrinkFailure(ctx context.Context, cfg SeedConfig, failed *SeedResult) (*ShrinkResult, error) {
	if failed == nil || len(failed.Catalog.Violations()) == 0 {
		return nil, nil
	}

	bestCfg := cfg
	bestCfg.Ticks = failed.TicksExecuted
	bestCfg.BranchSplits = slices.Clone(failed.BranchSplits)
	bestCfg.RecordTrace = false
	bestRes := failed

	reproduces := func(candidate SeedConfig) (*SeedResult, bool) {
		res, err := RunSeed(ctx, candidate)
		if err != nil || res == nil || len(res.Catalog.Violations()) == 0 {
			return nil, false
		}
		return res, true
	}

	// 1. Try stripping unnecessary multiverse branch splits (from right to left).
	for i := range slices.Backward(bestCfg.BranchSplits) {
		cand := bestCfg
		cand.BranchSplits = append(slices.Clone(bestCfg.BranchSplits[:i]), bestCfg.BranchSplits[i+1:]...)
		if res, ok := reproduces(cand); ok {
			bestCfg = cand
			bestRes = res
		}
	}

	// 2. Binary-search the minimum tick count that still triggers a violation.
	lo, hi := 1, bestCfg.Ticks
	for lo < hi {
		mid := lo + (hi-lo)/2
		cand := bestCfg
		cand.Ticks = mid
		if res, ok := reproduces(cand); ok {
			hi = mid
			bestCfg = cand
			bestRes = res
		} else {
			lo = mid + 1
		}
	}

	// 3. Drop any branch splits scheduled after MinimalTicks.
	var trimmedSplits []BranchSplit
	for _, sp := range bestCfg.BranchSplits {
		if sp.Tick <= bestCfg.Ticks {
			trimmedSplits = append(trimmedSplits, sp)
		}
	}
	bestCfg.BranchSplits = trimmedSplits

	// 4. Re-run once with RecordTrace=true for the minimal diagnostic trace.
	bestCfg.RecordTrace = true
	if traced, ok := reproduces(bestCfg); ok {
		bestRes = traced
	}

	first := bestRes.Catalog.Violations()[0]
	return &ShrinkResult{
		Seed:                bestCfg.Seed,
		OriginalTicks:       failed.TicksExecuted,
		MinimalTicks:        bestCfg.Ticks,
		MinimalBranchSplits: bestCfg.BranchSplits,
		FirstViolation:      first,
		Trace:               bestRes.Trace,
		ReproCommand:        formatReproCommand(bestCfg),
	}, nil
}

func formatReproCommand(cfg SeedConfig) string {
	var parts []string
	parts = append(parts,
		"go run ./examples/cluster_migrate_poc/dst",
		fmt.Sprintf("--seed=%d", cfg.Seed),
		fmt.Sprintf("--ticks=%d", cfg.Ticks),
		fmt.Sprintf("--flaky-read=%.2f", cfg.ReadFaultProb),
		fmt.Sprintf("--flaky-write=%.2f", cfg.WriteFaultProb),
		fmt.Sprintf("--flaky-after=%.2f", cfg.AfterCommitProb),
	)
	if cfg.ConcurrentRate > 0 {
		parts = append(parts, fmt.Sprintf("--concurrent-rate=%.2f", cfg.ConcurrentRate))
	}
	if cfg.LeaseExpiryRate > 0 {
		parts = append(parts, fmt.Sprintf("--lease-expiry-rate=%.2f", cfg.LeaseExpiryRate))
	}
	if len(cfg.BranchSplits) > 0 {
		splits := make([]string, 0, len(cfg.BranchSplits))
		for _, bs := range cfg.BranchSplits {
			splits = append(splits, fmt.Sprintf("%d:%d", bs.Tick, bs.Seed))
		}
		parts = append(parts, "--branch-splits="+strings.Join(splits, ","))
	}
	return strings.Join(parts, " ")
}
