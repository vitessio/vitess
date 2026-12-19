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

package throttle

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

// TestThrottleCheckOKOrWaitAppNameCached checks that a CheckCache answers OK
// without a check only in the tick in which its caller last passed one. A
// Client without a throttler passes every app except TestingAlwaysThrottledName,
// so a cached OK for that app shows the check was skipped.
func TestThrottleCheckOKOrWaitAppNameCached(t *testing.T) {
	initThrottleTicker()
	client := &Client{}
	// A cancelled context keeps a failed check from sleeping.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	// The ticker advances every 250ms; retry until the steps that must share a
	// tick ran within one.
	for attempt := range 100 {
		var cache CheckCache
		tick := atomic.LoadInt64(&throttleTicks)
		require.Positive(t, tick)

		_, ok := client.ThrottleCheckOKOrWaitAppNameCached(ctx, throttlerapp.TestingAlwaysThrottledName, &cache)
		assert.False(t, ok, "a failed check is not cached")
		assert.Zero(t, cache.lastOKTick)

		_, ok = client.ThrottleCheckOKOrWaitAppNameCached(ctx, throttlerapp.VStreamerName, &cache)
		require.True(t, ok)

		checkResult, okCached := client.ThrottleCheckOKOrWaitAppNameCached(ctx, throttlerapp.TestingAlwaysThrottledName, &cache)
		if atomic.LoadInt64(&throttleTicks) != tick {
			t.Logf("attempt %d crossed a tick, retrying", attempt)
			continue
		}
		assert.Equal(t, tick, cache.lastOKTick)
		assert.True(t, okCached, "an OK in the current tick is cached")
		assert.Same(t, emptyCheckResult, checkResult)

		atomic.AddInt64(&throttleTicks, 1)
		_, ok = client.ThrottleCheckOKOrWaitAppNameCached(ctx, throttlerapp.TestingAlwaysThrottledName, &cache)
		assert.False(t, ok, "an OK from an earlier tick is not cached")
		return
	}
	require.Fail(t, "every attempt crossed a tick")
}
