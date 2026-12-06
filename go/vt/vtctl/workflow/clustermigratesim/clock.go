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

// Package clustermigratesim implements a deterministic simulation testing (DST)
// harness for cross-cluster ClusterMigrate workflows, compatible with both
// exhaustive crash-point testing and Hegel stateful property-based testing.
package clustermigratesim

import (
	"context"
	"slices"
	"sync"
	"time"
)

// SimClock is a deterministic virtual clock implementing workflow.Clock.
// Sleep advances virtual time immediately without blocking on real wall time.
type SimClock struct {
	mu        sync.Mutex
	now       time.Time
	listeners []func(time.Time)
}

// NewSimClock constructs a SimClock anchored at a fixed deterministic epoch.
func NewSimClock() *SimClock {
	return &SimClock{
		now: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
	}
}

// OnAdvance registers a callback invoked whenever Advance moves virtual time forward.
func (c *SimClock) OnAdvance(fn func(time.Time)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listeners = append(c.listeners, fn)
}

// Now returns the current virtual timestamp.
func (c *SimClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the virtual clock forward by d.
func (c *SimClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	listeners := slices.Clone(c.listeners)
	c.mu.Unlock()
	for _, fn := range listeners {
		fn(now)
	}
}

// Sleep checks ctx cancellation and advances the virtual clock by d immediately.
func (c *SimClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.Advance(d)
	return nil
}
