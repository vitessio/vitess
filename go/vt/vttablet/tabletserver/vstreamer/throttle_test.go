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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

// throttleTestStream is a vstreamer on table throttle_t1 whose throttler
// the test turns on and off.
type throttleTestStream struct {
	vs        *vstreamer
	throttled atomic.Bool
	events    chan *binlogdatapb.VEvent
	cancel    context.CancelFunc
	done      chan error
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
		return &throttle.CheckResult{}, !ts.throttled.Load()
	}
	ts.vs = vs
	go func() { ts.done <- vs.Stream() }()
	t.Cleanup(func() {
		cancel()
		<-ts.done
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
	deadline := time.After(10 * time.Second)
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
	ts.waitFor(t, binlogdatapb.VEventType_ROW, 10*time.Second)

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
	ev := ts.waitFor(t, binlogdatapb.VEventType_ROW, 10*time.Second)
	require.Len(t, ev.RowEvent.RowChanges, 1)
	require.Equal(t, "2", string(ev.RowEvent.RowChanges[0].After.Values))
}

// TestVStreamerThrottledAppliesVSchema checks that a throttled stream still
// takes vschema changes, rather than leaving them until throttling ends.
func TestVStreamerThrottledAppliesVSchema(t *testing.T) {
	ts := startThrottleTestStream(t)
	ts.throttled.Store(true)
	// Writes while throttled, so a binlog event is waiting to be read.
	execStatements(t, []string{"insert into throttle_t1 values (1)"})
	ts.waitThrottledHeartbeat(t)

	ts.vs.SetVSchema(engine.lvschema)
	require.Eventually(t, func() bool {
		return len(ts.vs.vevents) == 0
	}, 2*time.Second, 10*time.Millisecond, "vschema change not applied while throttled")
}

// TestVStreamerThrottledCancel checks that a throttled stream ends soon
// after its context is cancelled: well within one throttler retry (250 ms),
// since it doesn't sleep between checks.
func TestVStreamerThrottledCancel(t *testing.T) {
	ts := startThrottleTestStream(t)
	ts.throttled.Store(true)
	execStatements(t, []string{"insert into throttle_t1 values (1)"})
	ts.waitThrottledHeartbeat(t)

	start := time.Now()
	ts.cancel()
	select {
	case <-ts.done:
		ts.done <- nil // for the cleanup
	case <-time.After(5 * time.Second):
		require.FailNow(t, "throttled stream did not end after cancel")
	}
	elapsed := time.Since(start)
	t.Logf("throttled stream ended %v after cancel", elapsed)
	require.Less(t, elapsed, 200*time.Millisecond, "throttled stream was slow to end after cancel")
}
