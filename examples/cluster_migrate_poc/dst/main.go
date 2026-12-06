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

// Command dst runs the standalone Antithesis-style deterministic simulation
// engine for ClusterMigrate across many parallel seeds or replays a single seed.
//
// Examples:
//
//	go run ./examples/cluster_migrate_poc/dst --seeds=500 --ticks=150 --workers=8
//	go run ./examples/cluster_migrate_poc/dst --seed=42 --ticks=150 --verbose
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate/dst"
)

func main() {
	var (
		singleSeed      = flag.Uint64("seed", 0, "Replay one exact seed (overrides --seeds and --base-seed)")
		baseSeed        = flag.Uint64("base-seed", 1, "First seed for a multi-seed campaign")
		seeds           = flag.Int("seeds", 200, "Number of seeds to simulate in a campaign")
		ticks           = flag.Int("ticks", 150, "Number of discrete simulation ticks per seed")
		workers         = flag.Int("workers", 0, "Number of parallel worker goroutines (0 = GOMAXPROCS)")
		flakyRead       = flag.Float64("flaky-read", 0.08, "Base random flaky failure probability on read RPCs")
		flakyWrite      = flag.Float64("flaky-write", 0.16, "Base random flaky failure probability on mutating RPCs")
		flakyAfter      = flag.Float64("flaky-after", 0.06, "Base probability of ambiguous after-commit reply drops")
		concurrentRate  = flag.Float64("concurrent-rate", 0, "Per-tick probability [0..1] of racing 2 concurrent operator goroutines")
		leaseExpiryRate = flag.Float64("lease-expiry-rate", 0, "Per-tick probability [0..1] of triggering topo lock lease expiry + zombie operator races")
		shrinkOnFail    = flag.Bool("shrink", true, "Automatically shrink any failing seed to minimal ticks and branch splits")
		multiverse      = flag.Bool("multiverse", false, "Run Antithesis-style coverage-guided multiverse tree branching")
		branchFactor    = flag.Int("branch-factor", 3, "Child timelines forked per interesting state in --multiverse mode")
		maxDepth        = flag.Int("max-depth", 3, "Max nested branch depth in --multiverse mode")
		maxTimelines    = flag.Int("max-timelines", 500, "Max total timelines in --multiverse mode")
		branchSplitsRaw = flag.String("branch-splits", "", "Comma-separated tick:seed branch splits for replaying a multiverse timeline")
		realVTGate      = flag.Bool("real-vtgate", false, "Wire full production in-process vtgate stacks (Executor + TabletGateway + peerGateway + buffer.Buffer) into timelines")
		verbose         = flag.Bool("verbose", false, "Print full event trace for single-seed replay")
		requireAll      = flag.Bool("require-sometimes", true, "Fail campaign if any declared Sometimes assertion is never reached")
	)
	flag.Parse()

	if !*verbose {
		// Keep default Vitess logger quiet during high-throughput multi-seed campaigns.
		log.SwapLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})))
	}

	ctx := context.Background()

	if *singleSeed != 0 {
		var splits []dst.BranchSplit
		if *branchSplitsRaw != "" {
			for pair := range strings.SplitSeq(*branchSplitsRaw, ",") {
				tStr, sStr, ok := strings.Cut(strings.TrimSpace(pair), ":")
				if !ok {
					fmt.Fprintf(os.Stderr, "invalid --branch-splits entry %q (want tick:seed)\n", pair)
					os.Exit(2)
				}
				tVal, err1 := strconv.Atoi(tStr)
				sVal, err2 := strconv.ParseUint(sStr, 10, 64)
				if err1 != nil || err2 != nil {
					fmt.Fprintf(os.Stderr, "invalid --branch-splits entry %q\n", pair)
					os.Exit(2)
				}
				splits = append(splits, dst.BranchSplit{Tick: tVal, Seed: sVal})
			}
		}
		seedCfg := dst.SeedConfig{
			Seed:             *singleSeed,
			Ticks:            *ticks,
			ReadFaultProb:    *flakyRead,
			WriteFaultProb:   *flakyWrite,
			AfterCommitProb:  *flakyAfter,
			ConcurrentRate:   *concurrentRate,
			LeaseExpiryRate:  *leaseExpiryRate,
			EnableRealVTGate: *realVTGate,
			BranchSplits:     splits,
			RecordTrace:      true,
		}
		res, err := dst.RunSeed(ctx, seedCfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "DST error: %v\n", err)
			os.Exit(1)
		}
		if *verbose {
			for _, line := range res.Trace {
				fmt.Println(line)
			}
		}
		fmt.Printf("DST SEED=%d ticks=%d readFaults=%d writeFaults=%d afterFaults=%d writes=%d\n%s",
			res.Seed, res.TicksExecuted, res.ReadFaultsInjected, res.WriteFaultsInjected,
			res.AfterCommitFaultsInjected, res.WritesAccepted, res.Catalog.FormatSummary())
		if len(res.Catalog.Violations()) > 0 {
			for _, v := range res.Catalog.Violations() {
				fmt.Fprintln(os.Stderr, v.String())
			}
			if *shrinkOnFail {
				if shrunk, sErr := dst.ShrinkFailure(ctx, seedCfg, res); sErr == nil && shrunk != nil {
					fmt.Fprintf(os.Stderr, "\nMINIMIZED COUNTEREXAMPLE: ticks %d -> %d\n  %s\n  Repro: %s\n",
						shrunk.OriginalTicks, shrunk.MinimalTicks, shrunk.FirstViolation.String(), shrunk.ReproCommand)
				}
			}
			os.Exit(1)
		}
		return
	}

	if *multiverse {
		res, err := dst.RunMultiverse(ctx, dst.MultiverseConfig{
			BaseSeed:           *baseSeed,
			RootSeeds:          *seeds,
			TicksPerTimeline:   *ticks,
			BranchFactor:       *branchFactor,
			MaxDepth:           *maxDepth,
			MaxTimelines:       *maxTimelines,
			Workers:            *workers,
			ReadFaultProb:      *flakyRead,
			WriteFaultProb:     *flakyWrite,
			AfterCommitProb:    *flakyAfter,
			ConcurrentRate:     *concurrentRate,
			LeaseExpiryRate:    *leaseExpiryRate,
			EnableRealVTGate:   *realVTGate,
			StopOnFirstFailure: true,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "Multiverse DST error: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("MULTIVERSE DST roots=%d forked=%d ticks=%d uniqueFPs=%d maxDepth=%d readFaults=%d writeFaults=%d afterFaults=%d duration=%s\n%s",
			res.RootTimelines, res.ForkedTimelines, res.TotalTicks, res.UniqueFingerprints,
			res.MaxDepthReached, res.TotalReadFaults, res.TotalWriteFaults,
			res.TotalAfterCommitFaults, res.Duration, res.Catalog.FormatSummary())
		if len(res.Catalog.Violations()) > 0 {
			fmt.Fprint(os.Stderr, res.FormatFailure())
			if *shrinkOnFail && res.FirstFailure != nil {
				if shrunk, sErr := dst.ShrinkFailure(ctx, dst.SeedConfig{
					Seed:            res.FirstFailure.Seed,
					Ticks:           *ticks,
					ReadFaultProb:   *flakyRead,
					WriteFaultProb:  *flakyWrite,
					AfterCommitProb: *flakyAfter,
					ConcurrentRate:  *concurrentRate,
					LeaseExpiryRate: *leaseExpiryRate,
					BranchSplits:    res.FirstFailure.BranchSplits,
				}, res.FirstFailure); sErr == nil && shrunk != nil {
					fmt.Fprintf(os.Stderr, "\nMINIMIZED MULTIVERSE COUNTEREXAMPLE: ticks %d -> %d splits=%+v\n  %s\n  Repro: %s\n",
						shrunk.OriginalTicks, shrunk.MinimalTicks, shrunk.MinimalBranchSplits, shrunk.FirstViolation.String(), shrunk.ReproCommand)
				}
			}
			os.Exit(1)
		}
		fmt.Println("MULTIVERSE DST PASSED")
		return
	}

	res, err := dst.RunCampaign(ctx, dst.CampaignConfig{
		BaseSeed:            *baseSeed,
		Seeds:               *seeds,
		TicksPerSeed:        *ticks,
		Workers:             *workers,
		ReadFaultProb:       *flakyRead,
		WriteFaultProb:      *flakyWrite,
		AfterCommitProb:     *flakyAfter,
		ConcurrentRate:      *concurrentRate,
		LeaseExpiryRate:     *leaseExpiryRate,
		EnableRealVTGate:    *realVTGate,
		RequireAllSometimes: *requireAll,
		StopOnFirstFailure:  true,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "DST campaign error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("DST CAMPAIGN seeds=%d ticks=%d readFaults=%d writeFaults=%d afterFaults=%d writes=%d duration=%s\n%s",
		res.SeedsCompleted, res.TotalTicks, res.TotalReadFaults, res.TotalWriteFaults,
		res.TotalAfterCommitFaults, res.TotalWritesAccepted, res.Duration, res.Catalog.FormatSummary())

	if res.Failed(*requireAll) {
		fmt.Fprint(os.Stderr, res.FormatFailure())
		if *shrinkOnFail && res.FirstFailedSeed != nil {
			if shrunk, sErr := dst.ShrinkFailure(ctx, dst.SeedConfig{
				Seed:            res.FirstFailedSeed.Seed,
				Ticks:           *ticks,
				ReadFaultProb:   *flakyRead,
				WriteFaultProb:  *flakyWrite,
				AfterCommitProb: *flakyAfter,
				ConcurrentRate:  *concurrentRate,
				LeaseExpiryRate: *leaseExpiryRate,
			}, res.FirstFailedSeed); sErr == nil && shrunk != nil {
				fmt.Fprintf(os.Stderr, "\nMINIMIZED COUNTEREXAMPLE: ticks %d -> %d\n  %s\n  Repro: %s\n",
					shrunk.OriginalTicks, shrunk.MinimalTicks, shrunk.FirstViolation.String(), shrunk.ReproCommand)
			}
		}
		os.Exit(1)
	}
	fmt.Println("DST CAMPAIGN PASSED")
}
