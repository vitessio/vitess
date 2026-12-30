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

package vreplication

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
)

// TestRelayLogSendStallDeferredWhileThrottled guards against the vplayer
// stall detector firing while the applier is throttled
// (https://github.com/vitessio/vitess/issues/20922). While the vplayer is
// denied by the throttler it does not drain the relay log, so a full relay
// log is expected backpressure, not a stall: the stall verdict must be
// deferred until a full vplayerProgressDeadline has elapsed without the
// applier being throttled. Once the throttling ends, a genuinely stuck
// applier must still produce the stall error (the behavior TestPlayerStalls
// pins end to end).
func TestRelayLogSendStallDeferredWhileThrottled(t *testing.T) {
	oldProgressDeadline := vplayerProgressDeadline
	defer func() { vplayerProgressDeadline = oldProgressDeadline }()
	vplayerProgressDeadline = 2 * time.Second

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var lastThrottledNano atomic.Int64
	rl := newRelayLog(ctx, 1, 10, &lastThrottledNano)

	events := []*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_GTID}}
	// Fill the log: with maxItems=1 the next Send blocks until a Fetch,
	// which -- as for a throttle-denied vplayer -- never comes.
	require.NoError(t, rl.Send(events))

	// Simulate an applier that is continuously denied by the throttler: a
	// denial offset that stays fresh for the whole phase. A far-future
	// offset is used instead of a timestamp-updater goroutine, which a
	// paused CI runner could starve into recording a false stall.
	lastThrottledNano.Store(int64(time.Since(vplayerThrottleEpoch) + time.Hour))

	sendResult := make(chan error, 1)
	go func() {
		sendResult <- rl.Send(events)
	}()

	// The stall deadline must not fire while the applier is throttled:
	// well after several deadlines' worth of wall time, Send must still be
	// waiting.
	select {
	case err := <-sendResult:
		require.Failf(t, "premature Send return",
			"Send returned (err: %v) while the applier was throttled; the stall deadline should have been deferred", err)
	case <-time.After(3 * vplayerProgressDeadline):
	}

	// The throttling ends: the denial timestamp goes stale. The applier
	// still isn't draining the log, so the stall must now fire once a full
	// deadline of un-throttled time has passed.
	lastThrottledNano.Store(int64(time.Since(vplayerThrottleEpoch)))
	var sendErr error
	require.Eventually(t, func() bool {
		select {
		case sendErr = <-sendResult:
			return true
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond)
	// vterrors.Wrap does not support errors.Is chain traversal, so match by
	// message, as the rest of the stall handling does.
	require.ErrorContains(t, sendErr, errVPlayerStalled.Error())
	require.ErrorContains(t, sendErr, relayLogIOStalledMsg)
}

// TestRelayLogCountsTransactions checks that the relay log's item bound
// counts transactions, not messages: a source that groups several
// transactions into one message must not let the log hold that many times
// more of them.
func TestRelayLogCountsTransactions(t *testing.T) {
	txn := func() []*binlogdatapb.VEvent {
		return []*binlogdatapb.VEvent{
			{Type: binlogdatapb.VEventType_BEGIN},
			{Type: binlogdatapb.VEventType_GTID},
			{Type: binlogdatapb.VEventType_COMMIT},
		}
	}
	var grouped []*binlogdatapb.VEvent
	for range 32 {
		grouped = append(grouped, txn()...)
	}
	assert.Equal(t, 32, relayLogItems(grouped))
	assert.Equal(t, 1, relayLogItems(txn()))
	assert.Equal(t, 1, relayLogItems([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_HEARTBEAT}}), "a message without a transaction end still counts")
	assert.Equal(t, 2, relayLogItems([]*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID},
		{Type: binlogdatapb.VEventType_DDL},
		{Type: binlogdatapb.VEventType_GTID},
		{Type: binlogdatapb.VEventType_OTHER},
	}))

	rl := newRelayLog(t.Context(), 5, 1<<20, nil)
	// An empty log takes any message, so a source can't block on one that
	// is over the bound alone.
	require.NoError(t, rl.Send(grouped))
	sent := make(chan error, 1)
	go func() { sent <- rl.Send(txn()) }()
	select {
	case err := <-sent:
		require.Failf(t, "Send did not wait", "the log already held 32 transactions against a bound of 5 (err: %v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	items, err := rl.Fetch()
	require.NoError(t, err)
	require.Len(t, items, 1)
	select {
	case err := <-sent:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "Send not unblocked by Fetch")
	}
}
