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
	"hash/fnv"
	"log/slog"
	"reflect"
	"time"

	"vitess.io/vitess/go/vt/log"
)

// A refresh seeds an instance's value anew, at Config.RefreshInterval, so
// that a change the binlog doesn't show, such as a write with sql_log_bin
// off, a restored backup or a bug, doesn't stay in the value. The instance
// serves its value meanwhile: the new seed goes into a second instance of
// the same spec, its refresh, which the stream keeps current like any
// other. Once both serve at the same position, between transactions, the
// refresh's value replaces the instance's. If the two differ, that is
// counted and logged: the instance's value had stopped matching its table.

// Refresh results, the label of MaintainedStateRefreshes.
const (
	refreshMatch    = "match"
	refreshMismatch = "mismatch"
	refreshFailed   = "failed"
)

// refreshDueLocked returns when in's next refresh is due: RefreshInterval
// after its install or last refresh, plus up to a tenth of it, fixed per
// instance, so that the instances of a tablet, and of a shard, spread out.
func (e *Engine) refreshDueLocked(in *instance) time.Time {
	last := in.installedAt
	if in.refreshedAt.After(last) {
		last = in.refreshedAt
	}
	h := fnv.New32a()
	h.Write([]byte(in.spec.Key().String()))
	jitter := time.Duration(float64(e.cfg.RefreshInterval/10) * float64(h.Sum32()) / (1 << 32))
	return last.Add(e.cfg.RefreshInterval + jitter)
}

// startRefreshLocked starts a refresh of in, a serving instance. Callers
// hold e.mu and in.mu.
func (e *Engine) startRefreshLocked(in *instance, now time.Time) {
	r := newInstance(in.spec, in.maint, e.dbName, e.signal)
	r.stats = e.stats
	r.refreshOf = in
	r.wholeSeeds = in.wholeSeeds
	in.refresh = r
	in.refreshNow = false
	in.refreshedAt = now
	e.refreshing.Add(1)
}

// Refresh asks for a refresh of the instance key now, whatever
// Config.RefreshInterval is. It starts once the instance serves, unless one
// is already in progress.
func (e *Engine) Refresh(key Key) error {
	in, err := e.get(key)
	if err != nil {
		return err
	}
	in.mu.Lock()
	in.refreshNow = in.refresh == nil
	in.mu.Unlock()
	e.signal()
	return nil
}

// dropRefreshLocked ends in's refresh, if it has one. Callers hold in.mu.
func (e *Engine) dropRefreshLocked(in *instance, result string) {
	r := in.refresh
	if r == nil {
		return
	}
	in.refresh = nil
	in.refreshedAt = time.Now()
	e.refreshing.Add(-1)
	// The loop schedules the next refresh.
	e.signal()
	if result != "" {
		in.lastRefresh = result
		e.stats.refreshed(result)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seedCancel != nil {
		r.seedCancel()
	}
	r.dropCopyLocked()
	r.value = nil
	r.state, r.reason = StateStopped, ReasonRemoved
	r.broadcastLocked()
}

// resolveRefreshes finishes the refreshes whose instances have reached the
// same position. The stream calls it after each transaction.
func (e *Engine) resolveRefreshes() {
	if e.refreshing.Load() == 0 {
		return
	}
	e.mu.Lock()
	var ins []*instance
	for _, in := range e.instances {
		ins = append(ins, in)
	}
	e.mu.Unlock()
	for _, in := range ins {
		e.resolveRefresh(in)
	}
}

// resolveRefresh replaces in's value with its refresh's, once both serve at
// the same position between transactions, and compares the two.
func (e *Engine) resolveRefresh(in *instance) {
	in.mu.Lock()
	defer in.mu.Unlock()
	r := in.refresh
	if r == nil {
		return
	}
	if !in.servingLocked() {
		// It is seeded anew anyway.
		e.dropRefreshLocked(in, "")
		return
	}
	r.mu.Lock()
	ready := r.servingLocked() && !r.inTxn && !in.inTxn && r.pos.Equal(in.pos)
	var match bool
	if ready {
		match = reflect.DeepEqual(in.value.Snapshot(), r.value.Snapshot())
		if in.bound {
			// The stream described the table's columns to the instance
			// since it last restarted; the new value needs them too.
			if err := r.value.Bind(in.streamFields); err != nil {
				ready = false
			}
		}
	}
	v := r.value
	r.mu.Unlock()
	if !ready {
		return
	}
	result := refreshMatch
	if !match {
		result = refreshMismatch
		log.Warn("Maintained-state refresh: the value differed from a fresh seed at the same position, and was replaced",
			slog.String("instance", in.spec.Key().String()), slog.String("position", in.pos.String()))
	}
	in.value = v
	in.installedAt = time.Now()
	e.dropRefreshLocked(in, result)
}
