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
	"errors"
	"fmt"
	"io"
	"maps"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/vt/binlog"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

const groupTestWait = 30 * time.Second

// groupTestStream is a vstreamer on table group_t1 that records each
// message it sends.
type groupTestStream struct {
	vs   *vstreamer
	msgs chan groupMsg
	// For a replayed stream: ended is closed once parseEvents has returned
	// result.
	ended  chan struct{}
	result error
}

// groupMsg is a message the stream sent. throttled is whether the stream's
// last throttler check had denied when it sent it.
type groupMsg struct {
	evs       []*binlogdatapb.VEvent
	throttled bool
}

// newGroupTestStream makes a vstreamer at pos with the given config
// overrides. If throttled is set, the stream is throttled while it returns
// true.
func newGroupTestStream(ctx context.Context, t *testing.T, pos string, overrides map[string]string, throttled func() bool) *groupTestStream {
	t.Helper()
	gs := &groupTestStream{msgs: make(chan groupMsg, 100000)}
	var denied atomic.Bool
	send := func(evs []*binlogdatapb.VEvent) error {
		select {
		case gs.msgs <- groupMsg{evs: evs, throttled: denied.Load()}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/^group_t1$/"}}}
	opts := &binlogdatapb.VStreamOptions{ConfigOverrides: overrides}
	vs, err := newVStreamer(ctx, engine.env.Config().DB.FilteredWithDB(), engine.se, pos, "",
		filter, engine.lvschema, throttlerapp.VStreamerName, send, "test", engine, opts)
	require.NoError(t, err)
	if throttled != nil {
		vs.throttleCheckForTest = func() (*throttle.CheckResult, bool) {
			d := throttled()
			denied.Store(d)
			return &throttle.CheckResult{}, !d
		}
	}
	gs.vs = vs
	return gs
}

// startGroupTestStream starts a stream at pos with the given config
// overrides. If throttled is set, the stream is throttled while it returns
// true.
func startGroupTestStream(t *testing.T, pos string, overrides map[string]string, throttled func() bool) *groupTestStream {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	gs := newGroupTestStream(ctx, t, pos, overrides, throttled)
	done := make(chan error, 1)
	go func() { done <- gs.vs.Stream() }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(groupTestWait):
			t.Error("stream did not end after cancel")
		}
	})
	return gs
}

// captureBinlog returns the binlog events from pos, as a vstreamer reads
// them, up to the one for which done returns true. Write the events first.
func captureBinlog(t *testing.T, pos string, done func(evs []mysql.BinlogEvent) bool) []mysql.BinlogEvent {
	t.Helper()
	start, err := replication.DecodePosition(pos)
	require.NoError(t, err)
	conn, err := binlog.NewBinlogConnection(engine.env.Config().DB.FilteredWithDB())
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	events, _, err := conn.StartBinlogDumpFromPosition(ctx, "", start)
	require.NoError(t, err)
	var evs []mysql.BinlogEvent
	deadline := time.After(groupTestWait)
	for {
		select {
		case ev, ok := <-events:
			require.True(t, ok, "binlog stream ended")
			if ev.IsHeartbeat() {
				continue
			}
			evs = append(evs, ev)
			if done(evs) {
				return evs
			}
		case <-deadline:
			require.FailNow(t, "timed out reading the binlog", "got %d events", len(evs))
		}
	}
}

// xidsSeen counts the transaction commits in evs.
func xidsSeen(evs []mysql.BinlogEvent) int {
	n := 0
	for _, ev := range evs {
		if ev.IsXID() {
			n++
		}
	}
	return n
}

// replayGroupStream runs a batching stream at pos on evs, all queued before
// it starts: every event but the last finds the next one waiting. If
// throttled is set, the stream is throttled while it returns true. overrides
// adds config overrides. Each setup function is applied to the vstreamer
// before it starts.
func replayGroupStream(t *testing.T, pos string, evs []mysql.BinlogEvent, throttled func() bool, overrides map[string]string, setup ...func(*vstreamer)) *groupTestStream {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	opts := map[string]string{"vstream-catchup-batching": "true"}
	maps.Copy(opts, overrides)
	gs := newGroupTestStream(ctx, t, pos, opts, throttled)
	start, err := replication.DecodePosition(pos)
	require.NoError(t, err)
	gs.vs.pos = start
	for _, f := range setup {
		f(gs.vs)
	}
	events := make(chan mysql.BinlogEvent, len(evs))
	for _, ev := range evs {
		events <- ev
	}
	gs.ended = make(chan struct{})
	go func() {
		gs.result = gs.vs.parseEvents(ctx, events, make(chan error), func(mysql.BinlogEvent) {})
		close(gs.ended)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-gs.ended:
		case <-time.After(groupTestWait):
			t.Error("stream did not end after cancel")
		}
	})
	return gs
}

// countType counts the events of type typ in evs.
func countType(evs []*binlogdatapb.VEvent, typ binlogdatapb.VEventType) int {
	n := 0
	for _, ev := range evs {
		if ev.Type == typ {
			n++
		}
	}
	return n
}

// collectCommits reads messages until it has seen want COMMITs, and returns
// the messages that carried at least one.
func (gs *groupTestStream) collectCommits(t *testing.T, want int) [][]*binlogdatapb.VEvent {
	t.Helper()
	var msgs [][]*binlogdatapb.VEvent
	got := 0
	deadline := time.After(groupTestWait)
	for got < want {
		select {
		case m := <-gs.msgs:
			if n := countType(m.evs, binlogdatapb.VEventType_COMMIT); n > 0 {
				got += n
				msgs = append(msgs, m.evs)
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for commits", "got %d of %d", got, want)
		}
	}
	require.Equal(t, want, got)
	return msgs
}

func groupTestTable(t *testing.T) {
	t.Helper()
	execStatements(t, []string{
		"create table group_t1(id int, val varbinary(128), primary key(id))",
		"create table group_noise(id int, primary key(id))",
	})
	t.Cleanup(func() { execStatements(t, []string{"drop table group_t1", "drop table group_noise"}) })
}

func inserts(table string, from, to int) []string {
	var qs []string
	for i := from; i < to; i++ {
		if table == "group_t1" {
			qs = append(qs, fmt.Sprintf("insert into group_t1 values (%d, 'v%d')", i, i))
		} else {
			qs = append(qs, fmt.Sprintf("insert into %s values (%d)", table, i))
		}
	}
	return qs
}

// TestVStreamerGroupBacklog checks that a stream started behind a backlog
// puts several transactions in one message, never more than the cap, and
// delivers every row in order.
func TestVStreamerGroupBacklog(t *testing.T) {
	groupTestTable(t)
	pos := primaryPosition(t)
	const txns = 300
	execStatements(t, inserts("group_t1", 0, txns))

	gs := startGroupTestStream(t, pos, map[string]string{"vstream-catchup-batching": "true"}, nil)
	msgs := gs.collectCommits(t, txns)

	maxPerMsg, next := 0, 0
	for _, evs := range msgs {
		maxPerMsg = max(maxPerMsg, countType(evs, binlogdatapb.VEventType_COMMIT))
		for _, ev := range evs {
			if ev.Type != binlogdatapb.VEventType_ROW {
				continue
			}
			for _, rc := range ev.RowEvent.RowChanges {
				id, err := strconv.Atoi(string(rc.After.Values[:rc.After.Lengths[0]]))
				require.NoError(t, err)
				require.Equal(t, next, id, "rows out of order")
				next++
			}
		}
	}
	require.Equal(t, txns, next)
	require.Greater(t, maxPerMsg, 1, "no message carried more than one transaction")
	require.LessOrEqual(t, maxPerMsg, catchupMaxGroupedTxns)
	require.Less(t, len(msgs), txns)
}

// TestVStreamerGroupOffByDefault checks that without the override each
// transaction is its own message, even behind a backlog.
func TestVStreamerGroupOffByDefault(t *testing.T) {
	groupTestTable(t)
	pos := primaryPosition(t)
	const txns = 100
	execStatements(t, inserts("group_t1", 0, txns))

	gs := startGroupTestStream(t, pos, nil, nil)
	for _, evs := range gs.collectCommits(t, txns) {
		require.Equal(t, 1, countType(evs, binlogdatapb.VEventType_COMMIT))
	}
}

// TestVStreamerGroupCaughtUp checks that a caught-up stream still sends each
// commit at once, in its own message.
func TestVStreamerGroupCaughtUp(t *testing.T) {
	groupTestTable(t)
	gs := startGroupTestStream(t, primaryPosition(t), map[string]string{"vstream-catchup-batching": "true"}, nil)
	for i := range 20 {
		execStatements(t, inserts("group_t1", i, i+1))
		msgs := gs.collectCommits(t, 1)
		require.Len(t, msgs, 1)
	}
}

// TestVStreamerGroupPacketSize checks that the packet size bounds a group,
// including a run of filtered-out transactions that carry no rows.
func TestVStreamerGroupPacketSize(t *testing.T) {
	groupTestTable(t)
	pos := primaryPosition(t)
	const txns = 300
	execStatements(t, inserts("group_noise", 0, txns))

	gs := startGroupTestStream(t, pos, map[string]string{
		"vstream-catchup-batching": "true",
		"vstream-packet-size":      "1500",
	}, nil)
	maxPerMsg := 0
	for _, evs := range gs.collectCommits(t, txns) {
		maxPerMsg = max(maxPerMsg, countType(evs, binlogdatapb.VEventType_COMMIT))
		// Every commit but the message's last was held back, which needs
		// the message to be under the packet size at that commit.
		size, lastHeld := 0, 0
		commits := 0
		for _, ev := range evs {
			size += groupedEventOverhead + len(ev.Gtid)
			if ev.Type == binlogdatapb.VEventType_COMMIT {
				commits++
				if commits < countType(evs, binlogdatapb.VEventType_COMMIT) {
					lastHeld = size
				}
			}
		}
		require.Less(t, lastHeld, 1500)
	}
	require.Greater(t, maxPerMsg, 1, "no grouping happened")
	require.Less(t, maxPerMsg, catchupMaxGroupedTxns, "the packet size did not bound the group")
}

// TestVStreamerGroupRowsQuerySize checks that the statements of ROWS_QUERY
// events count toward the packet size while grouping: they are streamed even
// for transactions whose rows are filtered out.
func TestVStreamerGroupRowsQuerySize(t *testing.T) {
	if !checkIfOptionIsSupported(t, "binlog_rows_query_log_events") {
		t.Skip("binlog_rows_query_log_events not supported")
	}
	groupTestTable(t)
	pos := primaryPosition(t)
	const txns, packetSize = 100, 16000
	comment := strings.Repeat("x", 4000)
	stmts := []string{"set session binlog_rows_query_log_events = 1"}
	for i := range txns {
		stmts = append(stmts, fmt.Sprintf("insert into group_noise values (%d) /* %s */", i, comment))
	}
	// The connection goes back to a pool: leave the setting off for the
	// tests that use it next.
	stmts = append(stmts, "set session binlog_rows_query_log_events = 0")
	execStatements(t, stmts)

	gs := startGroupTestStream(t, pos, map[string]string{
		"vstream-catchup-batching": "true",
		"vstream-packet-size":      strconv.Itoa(packetSize),
	}, nil)
	statements, maxBytes, maxPerMsg := 0, 0, 0
	for _, evs := range gs.collectCommits(t, txns) {
		maxPerMsg = max(maxPerMsg, countType(evs, binlogdatapb.VEventType_COMMIT))
		n := 0
		for _, ev := range evs {
			if ev.Type == binlogdatapb.VEventType_ROWS_QUERY {
				statements++
				n += len(ev.Statement)
			}
		}
		maxBytes = max(maxBytes, n)
	}
	require.Equal(t, txns, statements, "ROWS_QUERY events not streamed")
	require.Greater(t, maxPerMsg, 1, "no grouping happened")
	// A message can go over the packet size by the statement that took it
	// there.
	require.Less(t, maxBytes, packetSize+len(comment)+100, "statements not bounded by the packet size")
}

// TestVStreamerGroupLargeStatement checks that a ROWS_QUERY or DDL statement
// that would take a group over the packet size goes without the held
// transactions: each transaction fits alone, so together they must not make
// a message the receiver may refuse.
func TestVStreamerGroupLargeStatement(t *testing.T) {
	if !checkIfOptionIsSupported(t, "binlog_rows_query_log_events") {
		t.Skip("binlog_rows_query_log_events not supported")
	}
	groupTestTable(t)
	pos := primaryPosition(t)
	const rounds, held, packetSize = 10, 3, 16000
	small, large := strings.Repeat("s", 3000), strings.Repeat("l", 14000)
	stmts := []string{"set session binlog_rows_query_log_events = 1"}
	id, inserted := 0, 0
	insert := func(comment string) {
		stmts = append(stmts, fmt.Sprintf("insert into group_noise values (%d) /* %s */", id, comment))
		id++
		inserted++
	}
	for i := range rounds {
		for range held {
			insert(small)
		}
		if i%2 == 0 {
			insert(large)
		} else {
			stmts = append(stmts, fmt.Sprintf("alter table group_t1 comment 'r%d' /* %s */", i, large))
		}
	}
	insert(small) // Ends the backlog with a commit.
	// The connection goes back to a pool: leave the setting off for the
	// tests that use it next.
	stmts = append(stmts, "set session binlog_rows_query_log_events = 0")
	execStatements(t, stmts)

	gs := startGroupTestStream(t, pos, map[string]string{
		"vstream-catchup-batching": "true",
		"vstream-packet-size":      strconv.Itoa(packetSize),
	}, nil)
	// Keep every message: a DDL sent on its own carries no COMMIT.
	var msgs [][]*binlogdatapb.VEvent
	deadline := time.After(groupTestWait)
	for commits := 0; commits < inserted; {
		select {
		case m := <-gs.msgs:
			commits += countType(m.evs, binlogdatapb.VEventType_COMMIT)
			msgs = append(msgs, m.evs)
		case <-deadline:
			require.FailNow(t, "timed out waiting for commits", "got %d of %d", commits, inserted)
		}
	}
	maxPerMsg, largeQueries, largeDDLs := 0, 0, 0
	for _, evs := range msgs {
		txns := countType(evs, binlogdatapb.VEventType_COMMIT) + countType(evs, binlogdatapb.VEventType_DDL)
		maxPerMsg = max(maxPerMsg, txns)
		n := 0
		for _, ev := range evs {
			switch ev.Type {
			case binlogdatapb.VEventType_ROWS_QUERY, binlogdatapb.VEventType_DDL:
				n += len(ev.Statement)
				if strings.Contains(ev.Statement, large) {
					if ev.Type == binlogdatapb.VEventType_DDL {
						largeDDLs++
					} else {
						largeQueries++
					}
				}
			}
		}
		if txns > 1 {
			require.LessOrEqual(t, n, packetSize, "a large statement was grouped with held transactions")
		}
	}
	require.Greater(t, maxPerMsg, 1, "no grouping happened")
	require.Equal(t, rounds/2, largeQueries, "large ROWS_QUERY events not streamed")
	require.Equal(t, rounds/2, largeDDLs, "large DDLs not streamed")
}

// TestVStreamerGroupRowMetadataSize checks that a row's metadata, not only
// its values, counts toward the packet size while grouping: rows of NULLs
// carry next to no values but still cost bytes in the message.
func TestVStreamerGroupRowMetadataSize(t *testing.T) {
	cols := make([]string, 40)
	for i := range cols {
		cols[i] = fmt.Sprintf("c%d int", i)
	}
	execStatements(t, []string{fmt.Sprintf("create table group_t1(id int, %s, primary key(id))", strings.Join(cols, ", "))})
	t.Cleanup(func() { execStatements(t, []string{"drop table group_t1"}) })
	pos := primaryPosition(t)
	const txns, rowsPerTxn, packetSize = 100, 20, 16000
	var stmts []string
	for i := range txns {
		var vals []string
		for j := range rowsPerTxn {
			vals = append(vals, fmt.Sprintf("(%d)", i*rowsPerTxn+j))
		}
		stmts = append(stmts, "insert into group_t1(id) values "+strings.Join(vals, ", "))
	}
	execStatements(t, stmts)

	gs := startGroupTestStream(t, pos, map[string]string{
		"vstream-catchup-batching": "true",
		"vstream-packet-size":      strconv.Itoa(packetSize),
	}, nil)
	maxBytes, maxPerMsg := 0, 0
	for _, evs := range gs.collectCommits(t, txns) {
		maxPerMsg = max(maxPerMsg, countType(evs, binlogdatapb.VEventType_COMMIT))
		n := 0
		for _, ev := range evs {
			n += ev.SizeVT()
		}
		maxBytes = max(maxBytes, n)
	}
	require.Greater(t, maxPerMsg, 1, "no grouping happened")
	// A group stops once it reaches the packet size, so a message can be up
	// to about twice that.
	require.Less(t, maxBytes, 2*packetSize, "message size not bounded by the packet size")
}

// TestVStreamerGroupFlushOnThrottle checks that commits held for grouping are
// sent as soon as the throttler denies, not at the next heartbeat.
func TestVStreamerGroupFlushOnThrottle(t *testing.T) {
	groupTestTable(t)
	pos := primaryPosition(t)
	const txns = 200
	execStatements(t, inserts("group_t1", 0, txns))

	// Throttle as soon as the stream has held back a commit.
	base := engine.vstreamerGroupedCommits.Get()
	var throttled atomic.Bool
	gs := startGroupTestStream(t, pos, map[string]string{"vstream-catchup-batching": "true"}, func() bool {
		if engine.vstreamerGroupedCommits.Get() > base {
			throttled.Store(true)
		}
		return throttled.Load()
	})

	deadline := time.After(groupTestWait)
	for {
		select {
		case m := <-gs.msgs:
			if countType(m.evs, binlogdatapb.VEventType_COMMIT) == 0 {
				continue
			}
			if !m.throttled {
				continue // sent before the stream was throttled
			}
			require.Zero(t, countType(m.evs, binlogdatapb.VEventType_HEARTBEAT),
				"held commits waited for a heartbeat instead of the throttle flush")
			return
		case <-deadline:
			require.FailNow(t, "held commits were not sent while throttled")
		}
	}
}

// TestVStreamerGroupNotInFastForward checks that fast-forward, which must
// stop exactly at a position, never groups, and that grouping is off unless
// catch-up batching is on.
func TestVStreamerGroupNotInFastForward(t *testing.T) {
	on := &binlogdatapb.VStreamOptions{ConfigOverrides: map[string]string{"vstream-catchup-batching": "true"}}
	for phase, want := range map[string]int{"fastforward": 0, "catchup": catchupMaxGroupedTxns, "replicate": catchupMaxGroupedTxns} {
		vs, err := newVStreamer(t.Context(), engine.env.Config().DB.FilteredWithDB(), nil, "", "", nil, nil, throttlerapp.VStreamerName, nil, phase, engine, on)
		require.NoError(t, err)
		require.Equal(t, want, vs.groupTransactions(), phase)
	}
	vs, err := newVStreamer(t.Context(), engine.env.Config().DB.FilteredWithDB(), nil, "", "", nil, nil, throttlerapp.VStreamerName, nil, "replicate", engine, nil)
	require.NoError(t, err)
	require.Zero(t, vs.groupTransactions())
}

// TestVStreamerGroupFlushWhenQueueDrains checks that commits held for
// grouping are sent once no more binlog events are waiting, even if the
// events that were waiting produced no commit (here the events of a binlog
// rotation): they must not wait for the next transaction or heartbeat.
func TestVStreamerGroupFlushWhenQueueDrains(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	groupTestTable(t)
	pos := primaryPosition(t)
	const txns = 3
	execStatements(t, append(inserts("group_t1", 0, txns), "flush binary logs"))
	// Read through the commits and on to the new binlog file's format
	// description.
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool {
		return xidsSeen(evs) == txns && evs[len(evs)-1].IsFormatDescription()
	})
	require.False(t, evs[len(evs)-1].IsXID(), "no rotation events after the last transaction")

	// Each commit, the last one too, finds the next event waiting and is
	// held: only the queue draining can send them.
	base := engine.vstreamerGroupedCommits.Get()
	gs := replayGroupStream(t, pos, evs, nil, nil)
	deadline := time.After(groupTestWait)
	for {
		select {
		case m := <-gs.msgs:
			if countType(m.evs, binlogdatapb.VEventType_COMMIT) == 0 {
				continue
			}
			require.Equal(t, txns, countType(m.evs, binlogdatapb.VEventType_COMMIT))
			require.Zero(t, countType(m.evs, binlogdatapb.VEventType_HEARTBEAT))
			require.Equal(t, base+txns, engine.vstreamerGroupedCommits.Get(), "not every commit was held")
			return
		case <-deadline:
			require.FailNow(t, "held commits were not sent after the binlog rotation")
		}
	}
}

// TestVStreamerGroupFlushOnError checks that a stream ending with an error
// first sends the complete transactions it holds. Without grouping they
// would have been sent already, and the error's position includes them: a
// retry would hold and drop them again, and skipping the failed event would
// skip them too.
func TestVStreamerGroupFlushOnError(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	groupTestTable(t)
	pos := primaryPosition(t)
	const txns = 20
	execStatements(t, inserts("group_t1", 0, txns))
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool { return xidsSeen(evs) == txns })
	evs = append(evs, mysql.NewInvalidEvent())

	base := engine.vstreamerGroupedCommits.Get()
	gs := replayGroupStream(t, pos, evs, nil, nil)
	select {
	case <-gs.ended:
	case <-time.After(groupTestWait):
		require.FailNow(t, "stream did not end at the invalid event")
	}
	require.ErrorContains(t, gs.result, "invalid data")
	require.Greater(t, engine.vstreamerGroupedCommits.Get(), base, "no commit was held")
	commits := 0
	for len(gs.msgs) > 0 {
		commits += countType((<-gs.msgs).evs, binlogdatapb.VEventType_COMMIT)
	}
	require.Equal(t, txns, commits, "held commits dropped at the error")
}

// TestVStreamerGroupFlushDuringLargeTxn checks that held commits do not wait
// for the end of a large transaction whose rows are all filtered out: such a
// transaction adds nothing to the message, and the next binlog event is
// always waiting, so only the binlog bytes read can tell that time passes.
func TestVStreamerGroupFlushDuringLargeTxn(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	groupTestTable(t)
	pos := primaryPosition(t)
	const txns, noiseRows, packetSize = 3, 10000, 16000
	vals := make([]string, noiseRows)
	for i := range vals {
		vals[i] = fmt.Sprintf("(%d)", i)
	}
	execStatements(t, append(inserts("group_t1", 0, txns), "insert into group_noise values "+strings.Join(vals, ", ")))
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool { return xidsSeen(evs) == txns+1 })

	gs := replayGroupStream(t, pos, evs, nil, map[string]string{"vstream-packet-size": strconv.Itoa(packetSize)})
	var perMsg []int
	deadline := time.After(groupTestWait)
	for got := 0; got < txns+1; {
		select {
		case m := <-gs.msgs:
			if n := countType(m.evs, binlogdatapb.VEventType_COMMIT); n > 0 {
				perMsg = append(perMsg, n)
				got += n
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for commits", "got %v", perMsg)
		}
	}
	require.Equal(t, []int{txns, 1}, perMsg, "held commits waited for the large transaction")
}

// TestVStreamerGroupSplitThenThrottle checks that splitting a transaction
// across packets, which sends the commits held before it, also forgets them:
// a throttler denial later in the same transaction must not send them, or
// anything else, again. Rows of NULLs in a wide table cost far more in the
// message than in the binlog, so the split comes before enough binlog bytes
// are read to send the held commit anyway.
func TestVStreamerGroupSplitThenThrottle(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	cols := make([]string, 40)
	for i := range cols {
		cols[i] = fmt.Sprintf("c%d int", i)
	}
	execStatements(t, []string{fmt.Sprintf("create table group_t1(id int, %s, primary key(id))", strings.Join(cols, ", "))})
	t.Cleanup(func() { execStatements(t, []string{"drop table group_t1"}) })
	pos := primaryPosition(t)
	const bigRows, packetSize = 500, 16000
	vals := make([]string, bigRows)
	for i := range vals {
		vals[i] = fmt.Sprintf("(%d)", i+1)
	}
	execStatements(t, []string{
		"insert into group_t1(id) values (0)",
		"insert into group_t1(id) values " + strings.Join(vals, ", "),
	})
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool { return xidsSeen(evs) == 2 })
	var xids []int
	for i, ev := range evs {
		if ev.IsXID() {
			xids = append(xids, i)
		}
	}

	// The stream checks the throttler before taking each event: deny once,
	// just before the large transaction's COMMIT.
	base := engine.vstreamerGroupedCommits.Get()
	var checks atomic.Int64
	gs := replayGroupStream(t, pos, evs, func() bool {
		return checks.Add(1) == int64(xids[1]+1)
	}, map[string]string{"vstream-packet-size": strconv.Itoa(packetSize)})
	var ids []string
	commits, msgs := 0, 0
	deadline := time.After(groupTestWait)
	for commits < 2 {
		select {
		case m := <-gs.msgs:
			msgs++
			commits += countType(m.evs, binlogdatapb.VEventType_COMMIT)
			for _, ev := range m.evs {
				if ev.Type != binlogdatapb.VEventType_ROW {
					continue
				}
				for _, rc := range ev.RowEvent.RowChanges {
					ids = append(ids, string(rc.After.Values[:rc.After.Lengths[0]]))
				}
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for commits", "got %d", commits)
		}
	}
	require.Equal(t, base+1, engine.vstreamerGroupedCommits.Get(), "the first commit was not held")
	// Unsplit, both transactions would be in one message.
	require.GreaterOrEqual(t, msgs, 2, "the large transaction was not split")
	require.GreaterOrEqual(t, checks.Load(), int64(xids[1]+1), "the throttler did not deny")
	require.Len(t, ids, bigRows+1)
	for i, id := range ids {
		require.Equal(t, strconv.Itoa(i), id, "rows out of order or repeated")
	}
}

// TestVStreamerGroupDrainBeforeReaderError checks that, with read-ahead
// queueing events, a binlog read error is returned only once the events
// queued before it are processed: without read-ahead the reader hands over
// every event before its error, and the transactions it read must not be
// dropped.
func TestVStreamerGroupDrainBeforeReaderError(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	groupTestTable(t)
	pos := primaryPosition(t)
	const txns = 20
	execStatements(t, inserts("group_t1", 0, txns))
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool { return xidsSeen(evs) == txns })

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	gs := newGroupTestStream(ctx, t, pos, map[string]string{"vstream-catchup-batching": "true"}, nil)
	start, err := replication.DecodePosition(pos)
	require.NoError(t, err)
	gs.vs.pos = start
	// Like the binlog reader, send the events, then the error, then close
	// both channels.
	events := make(chan mysql.BinlogEvent, len(evs))
	for _, ev := range evs {
		events <- ev
	}
	close(events)
	errs := make(chan error, 1)
	errs <- errors.New("binlog read failed")
	close(errs)
	result := make(chan error, 1)
	go func() { result <- gs.vs.parseEvents(ctx, events, errs, func(mysql.BinlogEvent) {}) }()
	select {
	case err := <-result:
		require.ErrorContains(t, err, "binlog read failed")
	case <-time.After(groupTestWait):
		require.FailNow(t, "stream did not end at the reader error")
	}
	commits := 0
	for len(gs.msgs) > 0 {
		commits += countType((<-gs.msgs).evs, binlogdatapb.VEventType_COMMIT)
	}
	require.Equal(t, txns, commits, "queued transactions dropped at the reader error")
}

// TestVStreamerGroupDrainBeforeReaderErrorAtVSchemaChange checks the same
// for a reader error that the stream picks up as it takes a vschema change.
// Which of the two ready channels the stream reads first is random, so this
// runs several streams: each one that takes the vschema change first takes
// the error there.
func TestVStreamerGroupDrainBeforeReaderErrorAtVSchemaChange(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	groupTestTable(t)
	pos := primaryPosition(t)
	const txns, streams = 20, 30
	execStatements(t, inserts("group_t1", 0, txns))
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool { return xidsSeen(evs) == txns })
	start, err := replication.DecodePosition(pos)
	require.NoError(t, err)

	for i := range streams {
		ctx, cancel := context.WithCancel(t.Context())
		gs := newGroupTestStream(ctx, t, pos, map[string]string{"vstream-catchup-batching": "true"}, nil)
		gs.vs.pos = start
		gs.vs.SetVSchema(gs.vs.vschema)
		events := make(chan mysql.BinlogEvent, len(evs))
		for _, ev := range evs {
			events <- ev
		}
		close(events)
		errs := make(chan error, 1)
		errs <- errors.New("binlog read failed")
		close(errs)
		result := make(chan error, 1)
		go func() { result <- gs.vs.parseEvents(ctx, events, errs, func(mysql.BinlogEvent) {}) }()
		select {
		case err := <-result:
			require.ErrorContains(t, err, "binlog read failed")
		case <-time.After(groupTestWait):
			require.FailNow(t, "stream did not end at the reader error", "stream %d", i)
		}
		cancel()
		commits := 0
		for len(gs.msgs) > 0 {
			commits += countType((<-gs.msgs).evs, binlogdatapb.VEventType_COMMIT)
		}
		require.Equal(t, txns, commits, "stream %d: queued transactions dropped at the reader error", i)
	}
}

// ddlTxns is the number of commits before the DDL of ddlBinlog.
const ddlTxns = 5

// ddlBinlog writes ddlTxns transactions on group_t1 and then a DDL on it that
// reloads the schema, and returns the position before them and their binlog
// events.
func ddlBinlog(t *testing.T) (string, []mysql.BinlogEvent) {
	t.Helper()
	groupTestTable(t)
	pos := primaryPosition(t)
	execStatements(t, append(inserts("group_t1", 0, ddlTxns), "alter table group_t1 add column extra int"))
	// Up to the DDL: its GTID and query events follow the last commit.
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool {
		return xidsSeen(evs) == ddlTxns && !evs[len(evs)-1].IsXID() && !evs[len(evs)-1].IsGTID()
	})
	return pos, evs
}

// TestVStreamerGroupFlushBeforeDDLReload checks that commits held because a
// DDL is queued are sent before the stream reloads the schema at that DDL,
// which waits for MySQL to commit the DDL and can take a while.
func TestVStreamerGroupFlushBeforeDDLReload(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	const txns = ddlTxns
	pos, evs := ddlBinlog(t)

	var sent, sentAtReload atomic.Int32
	sentAtReload.Store(-1)
	record := func(vs *vstreamer) {
		send := vs.send
		vs.send = func(evs []*binlogdatapb.VEvent) error {
			sent.Add(int32(countType(evs, binlogdatapb.VEventType_COMMIT)))
			return send(evs)
		}
		vs.schemaReloadForTest = func() { sentAtReload.Store(sent.Load()) }
	}
	gs := replayGroupStream(t, pos, evs, nil, nil, record)
	deadline := time.After(groupTestWait)
	for ddl := false; !ddl; {
		select {
		case m := <-gs.msgs:
			ddl = countType(m.evs, binlogdatapb.VEventType_DDL) > 0
		case <-deadline:
			require.FailNow(t, "timed out waiting for the DDL")
		}
	}
	require.EqualValues(t, txns, sentAtReload.Load(), "held commits waited for the schema reload")
}

// TestVStreamerGroupSendFailsBeforeDDLReload checks what happens when sending
// the held commits before the schema reload at a DDL fails: if the consumer
// stopped the stream (its send returned io.EOF), the stream ends there
// without an error, and otherwise it ends with the send's error. Either way,
// it does not go on to reload the schema.
func TestVStreamerGroupSendFailsBeforeDDLReload(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	pos, evs := ddlBinlog(t)
	for _, tc := range []struct {
		name    string
		sendErr error
		wantErr string
	}{
		{name: "stopped", sendErr: io.EOF},
		{name: "failed", sendErr: errors.New("send failed"), wantErr: "failed to send grouped transactions: send failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sends atomic.Int32
			var reloaded atomic.Bool
			fail := func(vs *vstreamer) {
				vs.send = func([]*binlogdatapb.VEvent) error {
					sends.Add(1)
					return tc.sendErr
				}
				vs.schemaReloadForTest = func() { reloaded.Store(true) }
			}
			gs := replayGroupStream(t, pos, evs, nil, nil, fail)
			select {
			case <-gs.ended:
			case <-time.After(groupTestWait):
				require.FailNow(t, "the stream did not end when its send failed")
			}
			if tc.wantErr == "" {
				require.NoError(t, gs.result)
			} else {
				require.ErrorContains(t, gs.result, tc.wantErr)
			}
			require.False(t, reloaded.Load(), "the stream reloaded the schema after its send failed")
			require.EqualValues(t, 1, sends.Load(), "the stream sent again after its send failed")
		})
	}
}

// compressedTxnTxns and compressedTxnPacketSize are the commits held before
// the compressed transaction of compressedTxnBinlog, and the packet size its
// tests use.
const compressedTxnTxns, compressedTxnPacketSize = 3, 16000

// compressedTxnBinlog writes compressedTxnTxns transactions on group_t1 and
// then a compressed transaction on another table, and returns the position
// before them and their binlog events. The compressed transaction is one
// payload event, smaller than compressedTxnPacketSize, whose internal events
// are about 2 MB.
func compressedTxnBinlog(t *testing.T) (string, []mysql.BinlogEvent) {
	t.Helper()
	if !checkIfOptionIsSupported(t, "binlog_transaction_compression") {
		t.Skip("binlog_transaction_compression not supported")
	}
	groupTestTable(t)
	// Rows of one repeated value compress to almost nothing.
	execStatements(t, []string{"create table group_bulk(id int, val varbinary(1024), primary key(id))"})
	t.Cleanup(func() { execStatements(t, []string{"drop table group_bulk"}) })
	pos := primaryPosition(t)
	const bulkRows = 2000
	vals := make([]string, bulkRows)
	for i := range vals {
		vals[i] = fmt.Sprintf("(%d, repeat('x', 1000))", i)
	}
	stmts := append(inserts("group_t1", 0, compressedTxnTxns),
		"set session binlog_transaction_compression = 1",
		"insert into group_bulk values "+strings.Join(vals, ", "),
		// The connection goes back to a pool: leave the setting off for the
		// tests that use it next.
		"set session binlog_transaction_compression = 0")
	execStatements(t, stmts)
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool {
		return xidsSeen(evs) == compressedTxnTxns && evs[len(evs)-1].IsTransactionPayload()
	})
	require.Less(t, len(evs[len(evs)-1].Bytes()), compressedTxnPacketSize, "the compressed transaction is not small")
	return pos, evs
}

// TestVStreamerGroupFlushDuringCompressedTxn checks the same for a compressed
// transaction whose rows are all filtered out: its internal events, not its
// small compressed payload event, count toward the bytes read since a commit
// was held.
func TestVStreamerGroupFlushDuringCompressedTxn(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	pos, evs := compressedTxnBinlog(t)
	gs := replayGroupStream(t, pos, evs, nil, map[string]string{"vstream-packet-size": strconv.Itoa(compressedTxnPacketSize)})
	var perMsg []int
	deadline := time.After(groupTestWait)
	for got := 0; got < compressedTxnTxns+1; {
		select {
		case m := <-gs.msgs:
			if n := countType(m.evs, binlogdatapb.VEventType_COMMIT); n > 0 {
				perMsg = append(perMsg, n)
				got += n
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for commits", "got %v", perMsg)
		}
	}
	require.Equal(t, []int{compressedTxnTxns, 1}, perMsg, "held commits waited for the compressed transaction")
}

// TestVStreamerGroupStopDuringCompressedTxn checks that when the consumer
// stops the stream (its send returns io.EOF) as held commits are sent in the
// middle of a compressed transaction, the stream ends there, successfully,
// rather than reading on.
func TestVStreamerGroupStopDuringCompressedTxn(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	pos, evs := compressedTxnBinlog(t)
	var sends atomic.Int32
	stop := func(vs *vstreamer) {
		vs.send = func([]*binlogdatapb.VEvent) error {
			sends.Add(1)
			return io.EOF
		}
	}
	gs := replayGroupStream(t, pos, evs, nil, map[string]string{"vstream-packet-size": strconv.Itoa(compressedTxnPacketSize)}, stop)
	select {
	case <-gs.ended:
	case <-time.After(groupTestWait):
		require.FailNow(t, "the stream did not end when its consumer stopped it")
	}
	require.NoError(t, gs.result)
	require.EqualValues(t, 1, sends.Load(), "the stream sent after its consumer stopped it")
}

// TestVStreamerStopDuringStreamedCompressedTxn checks that when the consumer
// stops the stream (its send returns io.EOF) while a large compressed
// transaction's internal events are streamed one at a time, the stream ends
// there, successfully, rather than reading on. Batching is off: this path
// does not depend on it.
func TestVStreamerStopDuringStreamedCompressedTxn(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })
	// Stream the internal events of compressed transactions above 1 KiB, as
	// for those above 128 MiB by default.
	origMaxSize := mysql.ZstdInMemoryDecompressorMaxSize
	mysql.ZstdInMemoryDecompressorMaxSize = 1024
	t.Cleanup(func() { mysql.ZstdInMemoryDecompressorMaxSize = origMaxSize })

	pos, evs := compressedTxnBinlog(t)
	// Take the commits before the compressed transaction, and stop at the
	// first send after them: the compressed transaction's.
	var commits, stopped atomic.Int32
	stop := func(vs *vstreamer) {
		vs.send = func(evs []*binlogdatapb.VEvent) error {
			if commits.Load() >= compressedTxnTxns {
				stopped.Add(1)
				return io.EOF
			}
			commits.Add(int32(countType(evs, binlogdatapb.VEventType_COMMIT)))
			return nil
		}
	}
	gs := replayGroupStream(t, pos, evs, nil, map[string]string{"vstream-catchup-batching": "false"}, stop)
	select {
	case <-gs.ended:
	case <-time.After(groupTestWait):
		require.FailNow(t, "the stream did not end when its consumer stopped it", "commits sent before: %d", commits.Load())
	}
	require.NoError(t, gs.result)
	require.EqualValues(t, compressedTxnTxns, commits.Load())
	require.EqualValues(t, 1, stopped.Load(), "the stream sent after its consumer stopped it")
}

// TestVStreamerGroupJournalAfterFlush checks that a journal transaction ends
// its message even when held commits were sent in the middle of it: vtgate
// ends its stream at a journal.
func TestVStreamerGroupJournalAfterFlush(t *testing.T) {
	origHeartbeatTime := HeartbeatTime
	HeartbeatTime = time.Minute
	t.Cleanup(func() { HeartbeatTime = origHeartbeatTime })

	groupTestTable(t)
	execStatements(t, []string{"create table if not exists _vt.resharding_journal(id int, db_name varchar(128), val blob, primary key(id))"})
	t.Cleanup(func() { execStatements(t, []string{"drop table _vt.resharding_journal"}) })
	pos := primaryPosition(t)
	journal := &binlogdatapb.Journal{Id: 1, MigrationType: binlogdatapb.MigrationType_SHARDS}
	execStatements(t, []string{
		"insert into group_t1 values (1, 'v1')",
		"begin",
		fmt.Sprintf("insert into _vt.resharding_journal values(1, 'vttest', '%v')", journal.String()),
		"commit",
		"insert into group_t1 values (2, 'v2')",
	})
	evs := captureBinlog(t, pos, func(evs []mysql.BinlogEvent) bool { return xidsSeen(evs) == 3 })
	var xids []int
	for i, ev := range evs {
		if ev.IsXID() {
			xids = append(xids, i)
		}
	}
	require.Len(t, xids, 3)

	// The stream checks the throttler before taking each event. Deny once,
	// just before it takes the journal transaction's COMMIT: the denial
	// sends the commit held from the first transaction, in the middle of the
	// journal transaction.
	var checks atomic.Int64
	gs := replayGroupStream(t, pos, evs, func() bool {
		return checks.Add(1) == int64(xids[1]+1)
	}, nil)
	got, journals := 0, 0
	deadline := time.After(groupTestWait)
	for got < len(xids) {
		select {
		case m := <-gs.msgs:
			got += countType(m.evs, binlogdatapb.VEventType_COMMIT)
			if countType(m.evs, binlogdatapb.VEventType_JOURNAL) == 0 {
				continue
			}
			journals++
			require.Equal(t, 1, countType(m.evs, binlogdatapb.VEventType_COMMIT), "journal grouped with another transaction")
			require.Equal(t, binlogdatapb.VEventType_COMMIT, m.evs[len(m.evs)-1].Type)
		case <-deadline:
			require.FailNow(t, "commits not sent", "got %d of %d", got, len(xids))
		}
	}
	require.Equal(t, 1, journals)
	require.Greater(t, checks.Load(), int64(xids[1]+1), "the stream was never throttled")
}
