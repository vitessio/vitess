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

package maintained

import (
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/servenv"
)

// engineStats are the engine's metrics. A nil *engineStats counts nothing, so
// an engine whose stats were never exported needs no checks.
type engineStats struct {
	seeds          *stats.Counter
	seedFailures   *stats.Counter
	streamRestarts *stats.Counter
	invalidations  *stats.CountersWithSingleLabel
	refreshes      *stats.CountersWithSingleLabel
	checkpoints    *stats.CountersWithSingleLabel
	reseedsDelayed *stats.Counter
	seedsThrottled *stats.Counter
	seedChunks     *stats.Counter
	chunkSnapshots *stats.CountersWithSingleLabel
	chunkRestarts  *stats.Counter
}

// ExportStats publishes the engine's metrics on exp. Call it once, before Add
// and Open; nothing is published until it is called. Labels are states and
// Reason values only, never table names or values.
func (e *Engine) ExportStats(exp *servenv.Exporter) {
	st := &engineStats{
		seeds:          exp.NewCounter("MaintainedStateSeeds", "Maintained-state seeds that installed a value, counting resumes from a checkpoint (see MaintainedStateCheckpoints)"),
		seedFailures:   exp.NewCounter("MaintainedStateSeedFailures", "Maintained-state seeds that failed"),
		streamRestarts: exp.NewCounter("MaintainedStateStreamRestarts", "Maintained-state streams that ended and were restarted"),
		invalidations:  exp.NewCountersWithSingleLabel("MaintainedStateInvalidations", "Serving maintained-state instances that lost their value, by reason", "Reason"),
		checkpoints:    exp.NewCountersWithSingleLabel("MaintainedStateCheckpoints", "Maintained-state checkpoints, by result: written, failed, resumed (an instance continued from one), or rejected (one could not be used)", "Result"),
		refreshes:      exp.NewCountersWithSingleLabel("MaintainedStateRefreshes", "Maintained-state refreshes, by result: match, mismatch (the value no longer matched its table), or failed", "Result"),
		reseedsDelayed: exp.NewCounter("MaintainedStateReseedsDelayed", "Maintained-state reseeds held back because the value was invalidated soon after its seed"),
		seedsThrottled: exp.NewCounter("MaintainedStateSeedsThrottled", "Maintained-state seeds that waited for the tablet throttler before starting"),
		seedChunks:     exp.NewCounter("MaintainedStateSeedChunks", "Chunks read by chunked maintained-state seeds, each from its own snapshot"),
		chunkSnapshots: exp.NewCountersWithSingleLabel("MaintainedStateSeedChunkSnapshots", "Snapshots of the chunks after the first, by kind: lock-free, or fallback (locked, after a lock-free one couldn't be used)", "Kind"),
		chunkRestarts:  exp.NewCounter("MaintainedStateSeedChunkRestarts", "Chunks of chunked maintained-state seeds that restarted the stream, because their buffer could not bring them up to date"),
	}
	exp.NewGaugesFuncWithMultiLabels("MaintainedStateInstances", "Maintained-state instances by state", []string{"State"}, e.countByState)

	e.mu.Lock()
	defer e.mu.Unlock()
	e.stats = st
}

// countByState counts the instances in each state.
func (e *Engine) countByState() map[string]int64 {
	out := make(map[string]int64)
	for _, s := range e.Status() {
		out[s.State]++
	}
	return out
}

func (s *engineStats) seeded() {
	if s != nil {
		s.seeds.Add(1)
	}
}

func (s *engineStats) seedFailed() {
	if s != nil {
		s.seedFailures.Add(1)
	}
}

func (s *engineStats) streamRestarted() {
	if s != nil {
		s.streamRestarts.Add(1)
	}
}

func (s *engineStats) invalidated(r Reason) {
	if s != nil {
		s.invalidations.Add(string(r), 1)
	}
}

func (s *engineStats) reseedDelayed() {
	if s != nil {
		s.reseedsDelayed.Add(1)
	}
}

func (s *engineStats) seedThrottled() {
	if s != nil {
		s.seedsThrottled.Add(1)
	}
}

func (s *engineStats) seedChunk() {
	if s != nil {
		s.seedChunks.Add(1)
	}
}

func (s *engineStats) chunkSnapshot(kind string) {
	if s != nil {
		s.chunkSnapshots.Add(kind, 1)
	}
}

func (s *engineStats) seedChunkRestart() {
	if s != nil {
		s.chunkRestarts.Add(1)
	}
}

func (s *engineStats) refreshed(result string) {
	if s != nil {
		s.refreshes.Add(result, 1)
	}
}

func (s *engineStats) checkpointed(result string) {
	if s != nil {
		s.checkpoints.Add(result, 1)
	}
}
