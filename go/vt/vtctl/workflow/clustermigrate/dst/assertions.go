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

// Package dst implements a standalone Antithesis-style deterministic simulation
// testing engine for ClusterMigrate. Every simulation run is controlled by a
// single master PRNG seed and evaluates Always, Sometimes, and Eventually
// properties under continuous random flaky faults and nemesis chaos.
package dst

import (
	"fmt"
	"slices"
	"strings"
)

// AssertionKind classifies an Antithesis-style property assertion.
type AssertionKind string

const (
	// KindAlways must hold on every single evaluation across every seed.
	KindAlways AssertionKind = "ALWAYS"

	// KindSometimes must be satisfied at least once across a campaign to prove
	// the simulation genuinely explored deep states and recovery paths.
	KindSometimes AssertionKind = "SOMETIMES"

	// KindEventually must hold after the nemesis heals and quiescence runs.
	KindEventually AssertionKind = "EVENTUALLY"
)

// AssertionStats tracks evaluation counts for one named property.
type AssertionStats struct {
	// Name is the stable identifier for this assertion.
	Name string

	// Kind is ALWAYS, SOMETIMES, or EVENTUALLY.
	Kind AssertionKind

	// Passed counts evaluations where the condition was true.
	Passed int64

	// Failed counts evaluations where the condition was false.
	Failed int64

	// FirstFailure captures the first failure detail (if any).
	FirstFailure string
}

// Violation records a single Always or Eventually failure with seed context.
type Violation struct {
	// Seed is the master PRNG seed that produced the failure.
	Seed uint64

	// Tick is the simulation tick (-1 for post-heal quiescence).
	Tick int

	// Kind is ALWAYS or EVENTUALLY.
	Kind AssertionKind

	// Name is the failed property identifier.
	Name string

	// Detail describes why the property failed.
	Detail string
}

func (v Violation) String() string {
	return fmt.Sprintf("[seed=%d tick=%d %s %s] %s", v.Seed, v.Tick, v.Kind, v.Name, v.Detail)
}

// Catalog collects Always, Sometimes, and Eventually assertion outcomes for a
// seed or merged multi-seed campaign.
type Catalog struct {
	seed       uint64
	entries    map[string]*AssertionStats
	violations []Violation
}

// NewCatalog creates an empty assertion catalog bound to seed.
func NewCatalog(seed uint64) *Catalog {
	return &Catalog{
		seed:    seed,
		entries: make(map[string]*AssertionStats),
	}
}

// DeclareSometimes registers a reachability property up front so a campaign
// fails if the property is never satisfied across all seeds.
func (c *Catalog) DeclareSometimes(names ...string) {
	for _, name := range names {
		c.entry(name, KindSometimes)
	}
}

func (c *Catalog) entry(name string, kind AssertionKind) *AssertionStats {
	st, ok := c.entries[name]
	if !ok {
		st = &AssertionStats{Name: name, Kind: kind}
		c.entries[name] = st
	}
	return st
}

// Always asserts that cond holds at tick. Returns false if violated.
func (c *Catalog) Always(tick int, name string, cond bool, detail string) bool {
	st := c.entry(name, KindAlways)
	if cond {
		st.Passed++
		return true
	}
	st.Failed++
	if st.FirstFailure == "" {
		st.FirstFailure = detail
	}
	c.violations = append(c.violations, Violation{
		Seed:   c.seed,
		Tick:   tick,
		Kind:   KindAlways,
		Name:   name,
		Detail: detail,
	})
	return false
}

// Sometimes records that a target state or recovery path was reached when cond is true.
func (c *Catalog) Sometimes(name string, cond bool) {
	st := c.entry(name, KindSometimes)
	if cond {
		st.Passed++
	} else {
		st.Failed++
	}
}

// Eventually asserts a post-heal liveness or convergence condition.
func (c *Catalog) Eventually(name string, cond bool, detail string) bool {
	st := c.entry(name, KindEventually)
	if cond {
		st.Passed++
		return true
	}
	st.Failed++
	if st.FirstFailure == "" {
		st.FirstFailure = detail
	}
	c.violations = append(c.violations, Violation{
		Seed:   c.seed,
		Tick:   -1,
		Kind:   KindEventually,
		Name:   name,
		Detail: detail,
	})
	return false
}

// Violations returns all Always and Eventually violations recorded so far.
func (c *Catalog) Violations() []Violation {
	return slices.Clone(c.violations)
}

// UnreachedSometimes returns sorted names of declared Sometimes properties that
// were never satisfied (Passed == 0).
func (c *Catalog) UnreachedSometimes() []string {
	var missing []string
	for name, st := range c.entries {
		if st.Kind == KindSometimes && st.Passed == 0 {
			missing = append(missing, name)
		}
	}
	slices.Sort(missing)
	return missing
}

// Merge folds another catalog's counts and violations into c.
func (c *Catalog) Merge(other *Catalog) {
	if other == nil {
		return
	}
	for name, st := range other.entries {
		dst := c.entry(name, st.Kind)
		dst.Passed += st.Passed
		dst.Failed += st.Failed
		if dst.FirstFailure == "" && st.FirstFailure != "" {
			dst.FirstFailure = st.FirstFailure
		}
	}
	c.violations = append(c.violations, other.violations...)
}

// Snapshot returns all assertion stats sorted by Kind then Name.
func (c *Catalog) Snapshot() []AssertionStats {
	out := make([]AssertionStats, 0, len(c.entries))
	for _, st := range c.entries {
		out = append(out, *st)
	}
	slices.SortFunc(out, func(a, b AssertionStats) int {
		if a.Kind != b.Kind {
			return strings.Compare(string(a.Kind), string(b.Kind))
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// FormatSummary renders a deterministic human-readable assertion report.
func (c *Catalog) FormatSummary() string {
	var sb strings.Builder
	for _, st := range c.Snapshot() {
		status := "PASS"
		switch st.Kind {
		case KindAlways, KindEventually:
			if st.Failed > 0 {
				status = "FAIL"
			}
		case KindSometimes:
			if st.Passed == 0 {
				status = "UNREACHED"
			}
		}
		fmt.Fprintf(&sb, "  [%s] %-10s %-36s passed=%-6d failed=%d\n", status, st.Kind, st.Name, st.Passed, st.Failed)
	}
	return sb.String()
}
