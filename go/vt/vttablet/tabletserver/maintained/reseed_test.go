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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

// TestScheduleReseed checks the backoff after quick invalidations: each one
// in a row doubles the wait for the next seed, up to MaxReseedDelay, and a
// value that serves StableAfter resets it.
func TestScheduleReseed(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MinRetryDelay = time.Second
	cfg.StableAfter = time.Minute
	cfg.MaxReseedDelay = 5 * time.Second
	require.NoError(t, cfg.Validate())
	e := &Engine{cfg: cfg}
	in := newInstance(rowCountSpec{table: "t"}, &rowCountMaintainer{}, "db", nil)

	// cycle installs a value, invalidates it after servedFor, and returns
	// how long the engine holds back the next seed.
	cycle := func(servedFor time.Duration) time.Duration {
		in.mu.Lock()
		defer in.mu.Unlock()
		require.True(t, in.installLocked(&rowCount{}, gtidPos(t, 1)))
		in.installedAt = time.Now().Add(-servedFor)
		in.invalidateLocked(ReasonRowImage)
		at := in.invalidatedAt
		in.nextAttempt = time.Time{}
		e.scheduleReseedLocked(in)
		assert.True(t, in.invalidatedAt.IsZero(), "the invalidation was scheduled twice")
		if in.nextAttempt.IsZero() {
			return 0
		}
		return in.nextAttempt.Sub(at)
	}

	assert.Equal(t, time.Second, cycle(0))
	assert.Equal(t, 2*time.Second, cycle(time.Second))
	assert.Equal(t, 4*time.Second, cycle(0))
	assert.Equal(t, 5*time.Second, cycle(0), "capped at MaxReseedDelay")
	assert.Equal(t, 5*time.Second, cycle(0))
	assert.Equal(t, 5, in.status().QuickInvalidations)
	assert.NotEmpty(t, in.status().NextSeed)

	// A value that served StableAfter is reseeded at once, and the count
	// starts over.
	assert.Zero(t, cycle(time.Minute))
	assert.Zero(t, in.status().QuickInvalidations)
	assert.Equal(t, time.Second, cycle(0))

	// Nothing to schedule without an invalidation of a serving value.
	in.mu.Lock()
	in.nextAttempt = time.Time{}
	e.scheduleReseedLocked(in)
	assert.True(t, in.nextAttempt.IsZero())
	in.mu.Unlock()
}

func TestConfigValidateReseed(t *testing.T) {
	cfg := DefaultConfig()
	cfg.StableAfter = 0
	require.ErrorContains(t, cfg.Validate(), "stable-after")
	cfg = DefaultConfig()
	cfg.MaxReseedDelay = cfg.MinRetryDelay - 1
	assert.ErrorContains(t, cfg.Validate(), "max reseed delay")
}

// failingValue fails every row change with err.
type failingValue struct {
	rowCount
	err error
}

func (v *failingValue) OnRow(*binlogdatapb.RowChange) error { return v.err }

// TestRowChangeErrorReason checks that a RowImageError from OnRow
// invalidates with ReasonRowImage, and any other error with ReasonRow.
func TestRowChangeErrorReason(t *testing.T) {
	require.NoError(t, RowImageError(nil))
	for _, tc := range []struct {
		err  error
		want Reason
	}{
		{RowImageError(errors.New("no values")), ReasonRowImage},
		{errors.New("other"), ReasonRow},
	} {
		in := newInstance(rowCountSpec{table: "t"}, &rowCountMaintainer{}, "db", nil)
		require.True(t, in.install(&failingValue{err: tc.err}, gtidPos(t, 1)))
		in.begin(in.epoch)
		in.fields(in.epoch, []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}})
		in.row(in.epoch, &binlogdatapb.RowChange{After: &querypb.Row{}})
		assert.Equal(t, tc.want, in.status().Reason, "%v", tc.err)
	}
}
