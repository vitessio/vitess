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

package vstreamer

import (
	"context"
	"io"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

// throttleTestWait bounds every wait in these tests. CI runners can be slow,
// so it is generous; the tests don't depend on it for timing.
const throttleTestWait = 30 * time.Second

// throttleTestStream is a vstreamer on table throttle_t1 whose throttler
// the test turns on and off.
type throttleTestStream struct {
	vs        *vstreamer
	throttled atomic.Bool
	// checks counts throttler checks.
	checks atomic.Int64
	// eof makes sending return io.EOF, as when a consumer has all it needs.
	eof    atomic.Bool
	events chan *binlogdatapb.VEvent
	cancel context.CancelFunc
	done   chan error
}

func startThrottleTestStream(t *testing.T) *throttleTestStream {
	t.Helper()
	execStatements(t, []string{"create table throttle_t1(id int, primary key(id))"})
	t.Cleanup(func() { execStatements(t, []string{"drop table throttle_t1"}) })

	ctx, cancel := context.WithCancel(t.Context())
	ts := &throttleTestStream{
		events: make(chan *binlogdatapb.VEvent, 1000),
		cancel: cancel,
		done:   make(chan error, 1),
	}
	send := func(evs []*binlogdatapb.VEvent) error {
		if ts.eof.Load() {
			return io.EOF
		}
		for _, ev := range evs {
			select {
			case ts.events <- ev:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/^throttle_t1$/"}}}
	vs, err := newVStreamer(ctx, engine.env.Config().DB.FilteredWithDB(), engine.se, primaryPosition(t), "",
		filter, engine.lvschema, throttlerapp.VStreamerName, send, "test", engine, nil)
	require.NoError(t, err)
	vs.throttleCheckForTest = func() (*throttle.CheckResult, bool) {
		ts.checks.Add(1)
		return &throttle.CheckResult{}, !ts.throttled.Load()
	}
	ts.vs = vs
	go func() { ts.done <- vs.Stream() }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-ts.done:
		case <-time.After(throttleTestWait):
			t.Error("stream did not end after cancel")
		}
	})
	return ts
}

// waitFor returns the first event of type typ, failing after timeout.
func (ts *throttleTestStream) waitFor(t *testing.T, typ binlogdatapb.VEventType, timeout time.Duration) *binlogdatapb.VEvent {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case ev := <-ts.events:
			if ev.Type == typ {
				return ev
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for event", "type %v", typ)
		}
	}
}

// waitThrottledHeartbeat waits for a heartbeat that reports the stream as
// throttled, so the stream has seen the throttler's answer.
func (ts *throttleTestStream) waitThrottledHeartbeat(t *testing.T) {
	t.Helper()
	deadline := time.After(throttleTestWait)
	for {
		select {
		case ev := <-ts.events:
			if ev.Type == binlogdatapb.VEventType_HEARTBEAT && ev.Throttled {
				return
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for a throttled heartbeat")
		}
	}
}

// TestVStreamerThrottlePausesRows checks that a stream throttled while it
// runs sends no more rows until the throttler lets it go, and that it then
// sends the rows written meanwhile.
func TestVStreamerThrottlePausesRows(t *testing.T) {
	ts := startThrottleTestStream(t)

	execStatements(t, []string{"insert into throttle_t1 values (1)"})
	ts.waitFor(t, binlogdatapb.VEventType_ROW, throttleTestWait)

	ts.throttled.Store(true)
	ts.waitThrottledHeartbeat(t)
	execStatements(t, []string{"insert into throttle_t1 values (2)"})
	// Heartbeats keep coming while throttled; rows must not.
	quiet := time.After(2 * time.Second)
	for waiting := true; waiting; {
		select {
		case ev := <-ts.events:
			require.NotEqual(t, binlogdatapb.VEventType_ROW, ev.Type, "row sent while throttled: %v", ev)
		case <-quiet:
			waiting = false
		}
	}

	ts.throttled.Store(false)
	ev := ts.waitFor(t, binlogdatapb.VEventType_ROW, throttleTestWait)
	require.Len(t, ev.RowEvent.RowChanges, 1)
	require.Equal(t, "2", string(ev.RowEvent.RowChanges[0].After.Values))
}

// TestVStreamerThrottledAppliesVSchema checks that a throttled stream still
// takes a vschema change and rebuilds its table plans, rather than leaving
// the change until throttling ends.
func TestVStreamerThrottledAppliesVSchema(t *testing.T) {
	ts := startThrottleTestStream(t)
	// Stream a row first, so that the stream has a plan for throttle_t1.
	execStatements(t, []string{"insert into throttle_t1 values (1)"})
	ts.waitFor(t, binlogdatapb.VEventType_ROW, throttleTestWait)

	ts.throttled.Store(true)
	// Writes while throttled, so a binlog event is waiting to be read.
	execStatements(t, []string{"insert into throttle_t1 values (2)"})
	ts.waitThrottledHeartbeat(t)
	// A throttled stream takes no binlog events, so its plans don't change
	// now, and the heartbeat makes them safe to read.
	oldPlans := maps.Clone(ts.vs.plans)
	require.NotEmpty(t, oldPlans)

	newVSchema := *engine.lvschema
	ts.vs.SetVSchema(&newVSchema)
	require.Eventually(t, func() bool {
		return len(ts.vs.vevents) == 0
	}, throttleTestWait, 10*time.Millisecond, "vschema change not taken while throttled")
	// The stream rebuilds its plans in the same iteration that takes the
	// change. Discard the events already sent, then wait for the next
	// heartbeat: the stream sent it after the rebuild, so the plans can be
	// read safely once it arrives.
	for len(ts.events) > 0 {
		<-ts.events
	}
	ts.waitThrottledHeartbeat(t)
	require.Same(t, &newVSchema, ts.vs.vschema)
	for id, plan := range ts.vs.plans {
		require.NotSame(t, oldPlans[id], plan, "plan not rebuilt for the new vschema")
	}
	require.True(t, ts.throttled.Load())
}

// TestVStreamerThrottledCancel checks that a throttled stream ends after
// its context is cancelled, and that nothing checks the throttler after it
// has ended.
func TestVStreamerThrottledCancel(t *testing.T) {
	ts := startThrottleTestStream(t)
	ts.throttled.Store(true)
	execStatements(t, []string{"insert into throttle_t1 values (1)"})
	ts.waitThrottledHeartbeat(t)

	ts.cancel()
	select {
	case <-ts.done:
		ts.done <- nil // for the cleanup
	case <-time.After(throttleTestWait):
		require.FailNow(t, "throttled stream did not end after cancel")
	}
	checks := ts.checks.Load()
	// Longer than a throttler retry: a leftover check would show up here.
	time.Sleep(2 * throttleRetryInterval)
	require.Equal(t, checks, ts.checks.Load(), "throttler checked after the stream ended")
}

// setFullyThrottledTimeout sets fullyThrottledTimeout for the test.
func setFullyThrottledTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	orig := fullyThrottledTimeout
	fullyThrottledTimeout = d
	t.Cleanup(func() { fullyThrottledTimeout = orig })
}

// waitHeartbeat waits for a heartbeat whose Throttled field is throttled.
func (ts *throttleTestStream) waitHeartbeat(t *testing.T, throttled bool) {
	t.Helper()
	deadline := time.After(throttleTestWait)
	for {
		select {
		case ev := <-ts.events:
			if ev.Type == binlogdatapb.VEventType_HEARTBEAT && ev.Throttled == throttled {
				return
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for a heartbeat", "throttled: %v", throttled)
		}
	}
}

// requireRunning fails if the stream ends within d.
func (ts *throttleTestStream) requireRunning(t *testing.T, d time.Duration, msg string) {
	t.Helper()
	select {
	case err := <-ts.done:
		ts.done <- err // for the cleanup
		require.FailNow(t, msg, "stream ended: %v", err)
	case <-time.After(d):
	}
}

// requireFullyThrottled waits for the stream to end with the fully-throttled
// error, and returns when it ended.
func (ts *throttleTestStream) requireFullyThrottled(t *testing.T) time.Time {
	t.Helper()
	select {
	case err := <-ts.done:
		ended := time.Now()
		ts.done <- err // for the cleanup
		require.ErrorContains(t, err, FullyThrottledErrorPrefix)
		return ended
	case <-time.After(throttleTestWait):
		require.FailNow(t, "stream did not give up while fully throttled")
	}
	return time.Time{}
}

// TestVStreamerThrottledIdle checks that a stream that is idle when it
// becomes throttled isn't counted as throttled and doesn't reach the
// fully-throttled timeout, while its heartbeats report that it is
// throttled; and that once a binlog event is waiting, it is counted and
// gives up after the timeout.
func TestVStreamerThrottledIdle(t *testing.T) {
	timeout := 4 * throttleRetryInterval
	setFullyThrottledTimeout(t, timeout)
	ts := startThrottleTestStream(t)

	execStatements(t, []string{"insert into throttle_t1 values (1)"})
	ts.waitFor(t, binlogdatapb.VEventType_COMMIT, throttleTestWait)
	// The stream checked the throttler after the commit, before this
	// heartbeat; it now waits for the next binlog event.
	ts.waitHeartbeat(t, false)

	throttledCounts := engine.throttledCounts.Get()
	giveUps := engine.errorCounts.Counts()[fullyThrottledMetricLabel]
	ts.throttled.Store(true)
	ts.waitHeartbeat(t, true)
	ts.requireRunning(t, 3*timeout, "idle stream gave up while throttled")
	ts.waitHeartbeat(t, true)
	require.Equal(t, throttledCounts, engine.throttledCounts.Get(), "idle stream counted as throttled")

	// A binlog event is now waiting: the stream takes the one the
	// throttler let through, then waits on the throttler and gives up.
	execStatements(t, []string{"insert into throttle_t1 values (2)"})
	ts.requireFullyThrottled(t)
	require.Greater(t, engine.throttledCounts.Get(), throttledCounts)
	require.Equal(t, giveUps+1, engine.errorCounts.Counts()[fullyThrottledMetricLabel])
}

// TestVStreamerFullyThrottledTimeoutReset checks the fully-throttled timeout's
// length, and that a check the throttler allows restarts it: a stream
// throttled, released and throttled again gives up one timeout after it was
// throttled again, neither earlier nor much later.
func TestVStreamerFullyThrottledTimeoutReset(t *testing.T) {
	// Several retry intervals, so that the stream checks the throttler a
	// few times before giving up.
	timeout := 12 * throttleRetryInterval
	setFullyThrottledTimeout(t, timeout)
	ts := startThrottleTestStream(t)

	// Throttled with an event waiting, for most of the timeout.
	throttledCounts := engine.throttledCounts.Get()
	ts.throttled.Store(true)
	execStatements(t, []string{"insert into throttle_t1 values (1)"})
	// The count goes up where the timeout starts: once it has, the timeout
	// is running, however long the stream took to start.
	require.Eventually(t, func() bool {
		return engine.throttledCounts.Get() > throttledCounts
	}, throttleTestWait, 10*time.Millisecond, "stream not throttled")
	ts.requireRunning(t, timeout*2/3, "stream gave up before the timeout")

	// Released: the stream sends the row, and the timeout restarts.
	ts.throttled.Store(false)
	ts.waitFor(t, binlogdatapb.VEventType_ROW, throttleTestWait)

	// Throttled again.
	rethrottled := time.Now()
	ts.throttled.Store(true)
	execStatements(t, []string{"insert into throttle_t1 values (2)"})
	// Without the restart, it would give up about a third of a timeout from
	// now.
	ts.requireRunning(t, time.Until(rethrottled.Add(timeout-2*throttleRetryInterval)),
		"stream gave up before a full timeout since it was throttled again")
	ended := ts.requireFullyThrottled(t)
	require.Less(t, ended.Sub(rethrottled), timeout*3/2, "stream gave up long after the timeout")
}

// TestVStreamerThrottledEOF checks that a throttled stream that ends because
// sending returned io.EOF, while its context stays open, leaves nothing
// checking the throttler. A stream that reaches its stop position during a
// copy ends this way, and the copy keeps the context open. A throttler
// check left running there would eventually give up on a closed channel.
func TestVStreamerThrottledEOF(t *testing.T) {
	ts := startThrottleTestStream(t)
	execStatements(t, []string{"insert into throttle_t1 values (1)"})
	ts.waitFor(t, binlogdatapb.VEventType_ROW, throttleTestWait)

	// Throttled with an event waiting. A heartbeat reports the throttler's
	// state but doesn't show that the stream checked before taking an
	// event; the throttled count does.
	throttledCounts := engine.throttledCounts.Get()
	ts.throttled.Store(true)
	execStatements(t, []string{"insert into throttle_t1 values (2)"})
	require.Eventually(t, func() bool {
		return engine.throttledCounts.Get() > throttledCounts
	}, throttleTestWait, 10*time.Millisecond, "stream not throttled")

	// The next heartbeat's send returns io.EOF and ends the stream; its
	// context stays open.
	ts.eof.Store(true)
	select {
	case err := <-ts.done:
		ts.done <- err // for the cleanup
		require.NoError(t, err)
	case <-time.After(throttleTestWait):
		require.FailNow(t, "stream did not end after io.EOF")
	}
	// The stream was throttled before it ended, so a throttler check left
	// running would retry every throttleRetryInterval.
	checks := ts.checks.Load()
	require.Never(t, func() bool {
		return ts.checks.Load() != checks
	}, 4*throttleRetryInterval, 50*time.Millisecond, "throttler checked after the stream ended")
}
