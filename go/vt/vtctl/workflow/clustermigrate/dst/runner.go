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
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate"
)

var dstLog = log.NewPrefixedLogger("clustermigrate/dst")

// CampaignConfig configures a multi-seed Antithesis-style simulation campaign.
type CampaignConfig struct {
	// BaseSeed is the first seed executed (seeds run BaseSeed .. BaseSeed+Seeds-1).
	BaseSeed uint64

	// Seeds is the total number of deterministic seeds to simulate.
	Seeds int

	// TicksPerSeed is the number of discrete ticks per seed before quiescence.
	TicksPerSeed int

	// Workers is the number of parallel worker goroutines (defaults to GOMAXPROCS).
	Workers int

	// ReadFaultProb is the base random flaky error probability on read RPCs.
	ReadFaultProb float64

	// WriteFaultProb is the base random flaky error probability on mutating RPCs.
	WriteFaultProb float64

	// AfterCommitProb is the base probability of ambiguous after-commit reply drops.
	AfterCommitProb float64

	// ConcurrentRate is the per-tick probability of running 2 concurrent
	// operator actors racing against each other under random flaky faults.
	ConcurrentRate float64

	// EnableRealVTGate wires full in-process production vtgate stacks into seeds.
	EnableRealVTGate bool

	// LeaseExpiryRate is the per-tick probability of triggering a SimClock
	// topo lock lease expiration + zombie operator race.
	LeaseExpiryRate float64

	// ForceProb optionally raises the probability of passing --force on switches.
	ForceProb float64

	// Buggify optionally enables planted regressions for DST mutation self-tests.
	Buggify *clustermigrate.BuggifyConfig

	// RequireAllSometimes fails the campaign if any declared Sometimes assertion
	// is never satisfied across all seeds.
	RequireAllSometimes bool

	// StopOnFirstFailure cancels remaining seeds as soon as any seed violates
	// an Always or Eventually assertion.
	StopOnFirstFailure bool
}

// CampaignResult aggregates outcomes across all seeds in a DST campaign.
type CampaignResult struct {
	// SeedsCompleted counts seeds that finished executing.
	SeedsCompleted int

	// TotalTicks counts total simulation ticks across all seeds.
	TotalTicks int

	// TotalReadFaults counts random read RPC faults injected across all seeds.
	TotalReadFaults int

	// TotalWriteFaults counts random write/rollback RPC faults injected across all seeds.
	TotalWriteFaults int

	// TotalAfterCommitFaults counts ambiguous after-commit reply drops across all seeds.
	TotalAfterCommitFaults int

	// TotalWritesAccepted counts accepted client mutations across all seeds.
	TotalWritesAccepted int

	// Duration is the wall-clock runtime of the campaign.
	Duration time.Duration

	// Catalog holds the merged Always, Sometimes, and Eventually results.
	Catalog *Catalog

	// FirstFailedSeed holds the first failing SeedResult with full trace (if any).
	FirstFailedSeed *SeedResult
}

// Failed reports whether the campaign failed any Always, Eventually, or
// (when required) Sometimes assertion.
func (r *CampaignResult) Failed(requireAllSometimes bool) bool {
	if len(r.Catalog.Violations()) > 0 {
		return true
	}
	if requireAllSometimes && len(r.Catalog.UnreachedSometimes()) > 0 {
		return true
	}
	return false
}

// RunCampaign executes cfg.Seeds deterministic seeds in parallel and merges
// their Always, Sometimes, and Eventually assertion catalogs.
func RunCampaign(ctx context.Context, cfg CampaignConfig) (*CampaignResult, error) {
	if cfg.Seeds <= 0 {
		cfg.Seeds = 1
	}
	if cfg.TicksPerSeed <= 0 {
		cfg.TicksPerSeed = 120
	}
	if cfg.Workers <= 0 {
		cfg.Workers = min(runtime.GOMAXPROCS(0), cfg.Seeds)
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

	start := time.Now()
	merged := NewCatalog(cfg.BaseSeed)
	merged.DeclareSometimes(DeclaredSometimes...)

	var (
		mu              sync.Mutex
		nextIdx         atomic.Int64
		stopFlag        atomic.Bool
		seedsCompleted  int
		totalTicks      int
		totalReadF      int
		totalWriteF     int
		totalAfterF     int
		totalWrites     int
		firstFailedSeed *SeedResult
		firstErr        error
	)

	var wg sync.WaitGroup
	for range cfg.Workers {
		wg.Go(func() {
			for {
				if ctx.Err() != nil || (cfg.StopOnFirstFailure && stopFlag.Load()) {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= cfg.Seeds {
					return
				}
				seed := cfg.BaseSeed + uint64(idx)
				res, err := RunSeed(ctx, SeedConfig{
					Seed:             seed,
					Ticks:            cfg.TicksPerSeed,
					ReadFaultProb:    cfg.ReadFaultProb,
					WriteFaultProb:   cfg.WriteFaultProb,
					AfterCommitProb:  cfg.AfterCommitProb,
					ConcurrentRate:   cfg.ConcurrentRate,
					LeaseExpiryRate:  cfg.LeaseExpiryRate,
					EnableRealVTGate: cfg.EnableRealVTGate,
					ForceProb:        cfg.ForceProb,
					Buggify:          cfg.Buggify,
					RecordTrace:      false,
				})
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					stopFlag.Store(true)
					return
				}

				hasViolation := len(res.Catalog.Violations()) > 0
				if hasViolation {
					// Replay with full trace recording; keep the original failing
					// result if a concurrent race schedules differently on replay.
					if traced, tErr := RunSeed(ctx, SeedConfig{
						Seed:            seed,
						Ticks:           cfg.TicksPerSeed,
						ReadFaultProb:   cfg.ReadFaultProb,
						WriteFaultProb:  cfg.WriteFaultProb,
						AfterCommitProb: cfg.AfterCommitProb,
						ConcurrentRate:  cfg.ConcurrentRate,
						LeaseExpiryRate: cfg.LeaseExpiryRate,
						ForceProb:       cfg.ForceProb,
						Buggify:         cfg.Buggify,
						RecordTrace:     true,
					}); tErr == nil && len(traced.Catalog.Violations()) > 0 {
						res = traced
					}
				}

				mu.Lock()
				seedsCompleted++
				totalTicks += res.TicksExecuted
				totalReadF += res.ReadFaultsInjected
				totalWriteF += res.WriteFaultsInjected
				totalAfterF += res.AfterCommitFaultsInjected
				totalWrites += res.WritesAccepted
				merged.Merge(res.Catalog)
				if hasViolation && firstFailedSeed == nil {
					firstFailedSeed = res
					if cfg.StopOnFirstFailure {
						stopFlag.Store(true)
					}
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}

	out := &CampaignResult{
		SeedsCompleted:         seedsCompleted,
		TotalTicks:             totalTicks,
		TotalReadFaults:        totalReadF,
		TotalWriteFaults:       totalWriteF,
		TotalAfterCommitFaults: totalAfterF,
		TotalWritesAccepted:    totalWrites,
		Duration:               time.Since(start),
		Catalog:                merged,
		FirstFailedSeed:        firstFailedSeed,
	}

	dstLog.Info("completed DST campaign",
		slog.Int("seeds", out.SeedsCompleted),
		slog.Int("ticks", out.TotalTicks),
		slog.Int("read_faults", out.TotalReadFaults),
		slog.Int("write_faults", out.TotalWriteFaults),
		slog.Int("after_commit_faults", out.TotalAfterCommitFaults),
		slog.Int("writes_accepted", out.TotalWritesAccepted),
		slog.Int("violations", len(out.Catalog.Violations())),
		slog.Int("unreached_sometimes", len(out.Catalog.UnreachedSometimes())),
		slog.Duration("duration", out.Duration),
	)
	return out, nil
}

// FormatFailure renders an actionable failure diagnostic including the exact
// replay command and trace for the first failing seed.
func (r *CampaignResult) FormatFailure() string {
	var msg string
	if r.FirstFailedSeed != nil {
		msg += fmt.Sprintf("DST FAILURE on seed=%d (replay: go run ./examples/cluster_migrate_poc/dst --seed=%d --ticks=%d --verbose)\n",
			r.FirstFailedSeed.Seed, r.FirstFailedSeed.Seed, r.FirstFailedSeed.TicksExecuted)
		var msgSb269 strings.Builder
		for _, v := range r.FirstFailedSeed.Catalog.Violations() {
			msgSb269.WriteString("  " + v.String() + "\n")
		}
		msg += msgSb269.String()
		if len(r.FirstFailedSeed.Trace) > 0 {
			msg += "Trace:\n"
			start := max(0, len(r.FirstFailedSeed.Trace)-40)
			var msgSb275 strings.Builder
			for _, line := range r.FirstFailedSeed.Trace[start:] {
				msgSb275.WriteString("  " + line + "\n")
			}
			msg += msgSb275.String()
		}
	}
	if missing := r.Catalog.UnreachedSometimes(); len(missing) > 0 {
		msg += fmt.Sprintf("UNREACHED SOMETIMES properties: %v\n", missing)
	}
	return msg
}
