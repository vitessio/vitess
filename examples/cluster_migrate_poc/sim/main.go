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

// Command sim runs ClusterMigrate deterministic simulation as a standalone
// Hegel workload suitable for long soak runs or Antithesis fuzzing.
//
// Example:
//
//	go run ./examples/cluster_migrate_poc/sim --test-cases=3000 --database=""
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"hegel.dev/go/hegel"

	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigratesim"
)

func main() {
	// Keep default slog output quiet during high-throughput soak runs (only errors).
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})))

	stats := &clustermigratesim.MachineStats{}
	cases := 0
	hegel.Workload(func(tc hegel.TestCase) {
		cases++
		ctx := context.Background()
		startActive := hegel.Draw(tc, hegel.WeightedBooleans(0.75))
		var m *clustermigratesim.ClusterMigrateMachine
		if startActive {
			m = clustermigratesim.NewActiveClusterMigrateMachine(ctx, tc, stats)
		} else {
			m = clustermigratesim.NewClusterMigrateMachine(ctx, tc)
			m.Stats = stats
		}
		defer m.Close()
		clustermigratesim.RunClusterMigrateMachine(tc, m, 40)
	},
		hegel.SuppressHealthCheck(hegel.TooSlow, hegel.FilterTooMuch),
	)
	fmt.Printf("SOAK PASSED: cases=%d stats=%+v\n", cases, *stats)
}
