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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate"
)

// MultiverseConfig configures Antithesis-style coverage-guided timeline
// branching from novel and rare deep simulation states.
type MultiverseConfig struct {
	// BaseSeed is the first root timeline seed.
	BaseSeed uint64

	// RootSeeds is the number of initial root timelines to explore.
	RootSeeds int

	// TicksPerTimeline is the number of ticks executed per timeline.
	TicksPerTimeline int

	// BranchFactor is how many divergent child timelines to fork from each
	// interesting state snapshot.
	BranchFactor int

	// MaxDepth bounds nested branching depth (0 = roots only, 2-3 = stack
	// multiple rare fault states back-to-back).
	MaxDepth int

	// MaxTimelines caps total timelines (roots + forked children) explored.
	MaxTimelines int

	// Workers is the number of parallel worker goroutines.
	Workers int

	// ReadFaultProb, WriteFaultProb, AfterCommitProb control random flaky faults.
	ReadFaultProb   float64
	WriteFaultProb  float64
	AfterCommitProb float64

	// ConcurrentRate optionally enables dual-actor concurrent chaos ticks.
	ConcurrentRate float64

	// LeaseExpiryRate optionally enables SimClock topo lock lease expiry zombie races.
	LeaseExpiryRate float64

	// EnableRealVTGate wires full in-process production vtgate stacks into timelines.
	EnableRealVTGate bool

	// Buggify optionally enables planted regressions for mutation self-tests.
	Buggify *clustermigrate.BuggifyConfig

	// StopOnFirstFailure halts multiverse exploration on the first violation.
	StopOnFirstFailure bool
}

// MultiverseResult summarizes a coverage-guided multiverse exploration run.
type MultiverseResult struct {
	// RootTimelines counts root timelines executed.
	RootTimelines int

	// ForkedTimelines counts child timelines branched from interesting states.
	ForkedTimelines int

	// TotalTicks counts total ticks executed across all timelines.
	TotalTicks int

	// UniqueFingerprints counts distinct StateFingerprints discovered.
	UniqueFingerprints int

	// MaxDepthReached is the deepest branch depth explored.
	MaxDepthReached int

	// TotalReadFaults, TotalWriteFaults, TotalAfterCommitFaults summarize injected faults.
	TotalReadFaults        int
	TotalWriteFaults       int
	TotalAfterCommitFaults int

	// Duration is the wall-clock runtime of the multiverse search.
	Duration time.Duration

	// Catalog holds merged Always, Sometimes, and Eventually results.
	Catalog *Catalog

	// FirstFailure holds the first failing timeline (with full trace and BranchSplits).
	FirstFailure *SeedResult
}

type timelineJob struct {
	baseSeed uint64
	splits   []BranchSplit
	depth    int
}

// RunMultiverse explores a tree of simulation timelines: it runs root seeds,
// captures novel or rare StateFingerprints (journal phases, rollback failures,
// replica partitions, after-commit drops), and forks BranchFactor divergent
// child timelines from those exact ticks up to MaxDepth.
func RunMultiverse(ctx context.Context, cfg MultiverseConfig) (*MultiverseResult, error) {
	if cfg.RootSeeds <= 0 {
		cfg.RootSeeds = 16
	}
	if cfg.TicksPerTimeline <= 0 {
		cfg.TicksPerTimeline = 90
	}
	if cfg.BranchFactor <= 0 {
		cfg.BranchFactor = 3
	}
	if cfg.MaxDepth <= 0 {
		cfg.MaxDepth = 2
	}
	if cfg.MaxTimelines <= 0 {
		cfg.MaxTimelines = 150
	}
	if cfg.Workers <= 0 {
		cfg.Workers = min(runtime.GOMAXPROCS(0), 8)
	}
	if cfg.ReadFaultProb <= 0 {
		cfg.ReadFaultProb = 0.06
	}
	if cfg.WriteFaultProb <= 0 {
		cfg.WriteFaultProb = 0.16
	}
	if cfg.AfterCommitProb <= 0 {
		cfg.AfterCommitProb = 0.08
	}

	start := time.Now()
	merged := NewCatalog(cfg.BaseSeed)
	merged.DeclareSometimes(DeclaredSometimes...)

	var (
		mu              sync.Mutex
		queue           []timelineJob
		seenFP          = make(map[StateFingerprint]int)
		timelinesQueued int
		rootCount       int
		forkedCount     int
		totalTicks      int
		maxDepth        int
		totalReadF      int
		totalWriteF     int
		totalAfterF     int
		firstFailure    *SeedResult
		firstErr        error
		childSeedSeq    atomic.Uint64
		stopFlag        atomic.Bool
	)
	childSeedSeq.Store(cfg.BaseSeed + 1_000_000)

	for i := range cfg.RootSeeds {
		if timelinesQueued >= cfg.MaxTimelines {
			break
		}
		queue = append(queue, timelineJob{
			baseSeed: cfg.BaseSeed + uint64(i),
			depth:    0,
		})
		timelinesQueued++
	}

	popJob := func() (timelineJob, bool) {
		mu.Lock()
		defer mu.Unlock()
		if len(queue) == 0 {
			return timelineJob{}, false
		}
		// Prefer deeper interesting branches once queued so we stack faults.
		job := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		return job, true
	}

	var activeWorkers atomic.Int32
	var wg sync.WaitGroup
	for range cfg.Workers {
		wg.Go(func() {
			for {
				if ctx.Err() != nil || (cfg.StopOnFirstFailure && stopFlag.Load()) {
					return
				}
				job, ok := popJob()
				if !ok {
					if activeWorkers.Load() == 0 {
						return
					}
					time.Sleep(time.Millisecond)
					continue
				}
				activeWorkers.Add(1)

				minSplitTick := 1
				if len(job.splits) > 0 {
					minSplitTick = job.splits[len(job.splits)-1].Tick + 4
				}

				type candidate struct {
					tick int
					fp   StateFingerprint
				}
				var candidates []candidate

				res, err := RunSeed(ctx, SeedConfig{
					Seed:             job.baseSeed,
					Ticks:            cfg.TicksPerTimeline,
					ReadFaultProb:    cfg.ReadFaultProb,
					WriteFaultProb:   cfg.WriteFaultProb,
					AfterCommitProb:  cfg.AfterCommitProb,
					ConcurrentRate:   cfg.ConcurrentRate,
					LeaseExpiryRate:  cfg.LeaseExpiryRate,
					EnableRealVTGate: cfg.EnableRealVTGate,
					BranchSplits:     job.splits,
					Buggify:          cfg.Buggify,
					OnTickFingerprint: func(tick int, fp StateFingerprint) {
						if job.depth >= cfg.MaxDepth || tick < minSplitTick || tick >= cfg.TicksPerTimeline-6 {
							return
						}
						// Collect novel/interesting candidates across the ENTIRE
						// timeline (early, mid, and late ticks) instead of only the
						// first 4 ticks so deep PoNR/finalization states get forked.
						candidates = append(candidates, candidate{tick: tick, fp: fp})
					},
				})
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					stopFlag.Store(true)
					activeWorkers.Add(-1)
					return
				}

				hasViolation := len(res.Catalog.Violations()) > 0
				if hasViolation {
					if traced, tErr := RunSeed(ctx, SeedConfig{
						Seed:            job.baseSeed,
						Ticks:           cfg.TicksPerTimeline,
						ReadFaultProb:   cfg.ReadFaultProb,
						WriteFaultProb:  cfg.WriteFaultProb,
						AfterCommitProb: cfg.AfterCommitProb,
						ConcurrentRate:  cfg.ConcurrentRate,
						LeaseExpiryRate: cfg.LeaseExpiryRate,
						BranchSplits:    job.splits,
						Buggify:         cfg.Buggify,
						RecordTrace:     true,
					}); tErr == nil && len(traced.Catalog.Violations()) > 0 {
						res = traced
					}
				}

				mu.Lock()
				if job.depth == 0 {
					rootCount++
				} else {
					forkedCount++
				}
				if job.depth > maxDepth {
					maxDepth = job.depth
				}
				totalTicks += res.TicksExecuted
				totalReadF += res.ReadFaultsInjected
				totalWriteF += res.WriteFaultsInjected
				totalAfterF += res.AfterCommitFaultsInjected
				merged.Merge(res.Catalog)

				if hasViolation && firstFailure == nil {
					firstFailure = res
					if cfg.StopOnFirstFailure {
						stopFlag.Store(true)
					}
				}

				// Enqueue child branches from novel or rare deep fingerprints across
				// the entire timeline (preferring unseen interesting states first,
				// capped per parent so every root gets balanced deep exploration).
				if !stopFlag.Load() && job.depth < cfg.MaxDepth {
					const maxSplitPointsPerParent = 4
					var chosen []candidate
					for _, cand := range candidates {
						seenCount := seenFP[cand.fp]
						seenFP[cand.fp] = seenCount + 1
						if seenCount == 0 && cand.fp.IsInteresting() && len(chosen) < maxSplitPointsPerParent {
							chosen = append(chosen, cand)
						}
					}
					if len(chosen) < maxSplitPointsPerParent {
						for _, cand := range candidates {
							if len(chosen) >= maxSplitPointsPerParent {
								break
							}
							if seenFP[cand.fp] == 1 {
								already := false
								for _, c := range chosen {
									if c.tick == cand.tick {
										already = true
										break
									}
								}
								if !already {
									chosen = append(chosen, cand)
								}
							}
						}
					}
					if len(chosen) < maxSplitPointsPerParent {
						for _, cand := range candidates {
							if len(chosen) >= maxSplitPointsPerParent {
								break
							}
							if cand.fp.IsInteresting() && seenFP[cand.fp] <= 3 {
								already := false
								for _, c := range chosen {
									if c.tick == cand.tick {
										already = true
										break
									}
								}
								if !already {
									chosen = append(chosen, cand)
								}
							}
						}
					}
					for _, cand := range chosen {
						for range cfg.BranchFactor {
							if timelinesQueued >= cfg.MaxTimelines {
								break
							}
							childSplits := slices.Clone(job.splits)
							childSplits = append(childSplits, BranchSplit{
								Tick: cand.tick + 1,
								Seed: childSeedSeq.Add(1),
							})
							queue = append(queue, timelineJob{
								baseSeed: job.baseSeed,
								splits:   childSplits,
								depth:    job.depth + 1,
							})
							timelinesQueued++
						}
					}
				}
				mu.Unlock()
				activeWorkers.Add(-1)
			}
		})
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}

	out := &MultiverseResult{
		RootTimelines:          rootCount,
		ForkedTimelines:        forkedCount,
		TotalTicks:             totalTicks,
		UniqueFingerprints:     len(seenFP),
		MaxDepthReached:        maxDepth,
		TotalReadFaults:        totalReadF,
		TotalWriteFaults:       totalWriteF,
		TotalAfterCommitFaults: totalAfterF,
		Duration:               time.Since(start),
		Catalog:                merged,
		FirstFailure:           firstFailure,
	}

	dstLog.Info("completed multiverse DST exploration",
		slog.Int("roots", out.RootTimelines),
		slog.Int("forked", out.ForkedTimelines),
		slog.Int("ticks", out.TotalTicks),
		slog.Int("unique_fingerprints", out.UniqueFingerprints),
		slog.Int("max_depth", out.MaxDepthReached),
		slog.Int("read_faults", out.TotalReadFaults),
		slog.Int("write_faults", out.TotalWriteFaults),
		slog.Int("after_commit_faults", out.TotalAfterCommitFaults),
		slog.Int("violations", len(out.Catalog.Violations())),
		slog.Duration("duration", out.Duration),
	)
	return out, nil
}

// FormatFailure renders diagnostics for a failing multiverse timeline including
// its exact base seed and branch split path.
func (r *MultiverseResult) FormatFailure() string {
	if r.FirstFailure == nil {
		return ""
	}
	msg := fmt.Sprintf("MULTIVERSE FAILURE on baseSeed=%d splits=%+v ticks=%d\n",
		r.FirstFailure.Seed, r.FirstFailure.BranchSplits, r.FirstFailure.TicksExecuted)
	var msgSb364 strings.Builder
	for _, v := range r.FirstFailure.Catalog.Violations() {
		msgSb364.WriteString("  " + v.String() + "\n")
	}
	msg += msgSb364.String()
	if len(r.FirstFailure.Trace) > 0 {
		msg += "Trace:\n"
		start := max(0, len(r.FirstFailure.Trace)-40)
		var msgSb370 strings.Builder
		for _, line := range r.FirstFailure.Trace[start:] {
			msgSb370.WriteString("  " + line + "\n")
		}
		msg += msgSb370.String()
	}
	return msg
}
