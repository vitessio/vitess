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
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
)

const testSID = "16b1039f-22b6-11ed-b765-0a43f95f28a3"

// gtidPos returns the position containing transactions 1..n of testSID.
func gtidPos(t *testing.T, n int) replication.Position {
	t.Helper()
	p, err := replication.DecodePosition(fmt.Sprintf("MySQL56/%s:1-%d", testSID, n))
	require.NoError(t, err)
	return p
}

// harness drives instances through a dispatcher with synthetic events.
type harness struct {
	t  *testing.T
	d  *dispatcher
	in []*instance
}

func newHarness(t *testing.T, ins ...*instance) *harness {
	ms := make([]member, len(ins))
	for i, in := range ins {
		ms[i] = member{in: in, epoch: in.epoch}
	}
	d := newDispatcher("db", sqlparser.NewTestParser(), ms)
	for _, m := range ms {
		m.in.streamRestarted(m.epoch)
	}
	return &harness{t: t, d: d, in: ins}
}

func seeded(t *testing.T, table string, count int64, at int) *instance {
	in := newInstance(rowCountSpec{table: table}, &rowCountMaintainer{}, "db", nil)
	require.True(t, in.install(&rowCount{count: count}, gtidPos(t, at)))
	return in
}

func (h *harness) send(evs ...*binlogdatapb.VEvent) {
	h.t.Helper()
	positions := vstreamer.GTIDPositions{}
	for _, ev := range evs {
		if ev.Type == binlogdatapb.VEventType_GTID && ev.Gtid != "" {
			p, err := replication.DecodePosition(ev.Gtid)
			require.NoError(h.t, err)
			positions[ev] = p
			ev.Gtid = ""
		}
	}
	require.NoError(h.t, h.d.send(evs, positions))
}

func fieldEv(table string) *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{
		TableName: table, Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
	}}
}

func gtidEv(t *testing.T, n int) *binlogdatapb.VEvent {
	return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: replication.EncodePosition(gtidPos(t, n))}
}

// txn is a transaction that inserts ins rows and deletes del rows of table,
// ending at position n.
func txn(t *testing.T, table string, n, ins, del int) []*binlogdatapb.VEvent {
	evs := []*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_BEGIN}}
	re := &binlogdatapb.RowEvent{TableName: table}
	for range ins {
		re.RowChanges = append(re.RowChanges, &binlogdatapb.RowChange{After: &querypb.Row{}})
	}
	for range del {
		re.RowChanges = append(re.RowChanges, &binlogdatapb.RowChange{Before: &querypb.Row{}})
	}
	if len(re.RowChanges) > 0 {
		evs = append(evs, &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: re})
	}
	return append(evs, gtidEv(t, n), &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT})
}

func ddlEv(t *testing.T, n int, sql string) []*binlogdatapb.VEvent {
	return []*binlogdatapb.VEvent{gtidEv(t, n), {Type: binlogdatapb.VEventType_DDL, Statement: sql}}
}

func count(t *testing.T, in *instance) (int64, replication.Position) {
	t.Helper()
	in.mu.Lock()
	defer in.mu.Unlock()
	require.Truef(t, in.servingLocked(), "instance is %s (%s)", in.state, in.reason)
	return in.value.Snapshot().(int64), in.pos
}

func TestInstanceAppliesAndAdvances(t *testing.T) {
	in := seeded(t, "t", 10, 5)
	h := newHarness(t, in)
	h.send(fieldEv("t"))
	h.send(txn(t, "t", 6, 3, 1)...)
	h.send(txn(t, "u", 7, 5, 0)...) // another table still advances the position
	n, pos := count(t, in)
	assert.EqualValues(t, 12, n)
	assert.True(t, pos.Equal(gtidPos(t, 7)))
}

// TestInstanceSkipsWhatItHas checks the at-least-once guard: a newcomer seeded
// at 8 joins a stream restarted at 5, and skips 6..8, which its seed has.
func TestInstanceSkipsWhatItHas(t *testing.T) {
	old := seeded(t, "t", 10, 5)
	newcomer := seeded(t, "t", 13, 8) // 10 + 1 + 1 + 1 from transactions 6, 7, 8
	h := newHarness(t, old, newcomer)
	h.send(fieldEv("t"))
	for n := 6; n <= 9; n++ {
		h.send(txn(t, "t", n, 1, 0)...)
	}
	a, apos := count(t, old)
	b, bpos := count(t, newcomer)
	assert.EqualValues(t, 14, a)
	assert.EqualValues(t, 14, b)
	assert.True(t, apos.Equal(bpos))
}

// TestReplayedTruncateIsSkipped is item 8: a stream restarted before a
// TRUNCATE must not apply it again, or rows inserted after it are lost.
func TestReplayedTruncateIsSkipped(t *testing.T) {
	in := seeded(t, "t", 10, 5)
	h := newHarness(t, in)
	h.send(fieldEv("t"))
	h.send(ddlEv(t, 6, "truncate table t")...)
	h.send(txn(t, "t", 7, 4, 0)...)
	n, _ := count(t, in)
	require.EqualValues(t, 4, n)

	// The stream restarts at 5 and replays 6 and 7.
	h = newHarness(t, in)
	h.send(fieldEv("t"))
	h.send(ddlEv(t, 6, "truncate table t")...)
	h.send(txn(t, "t", 7, 4, 0)...)
	n, pos := count(t, in)
	assert.EqualValues(t, 4, n)
	assert.True(t, pos.Equal(gtidPos(t, 7)))
}

func TestInstanceDDL(t *testing.T) {
	in := seeded(t, "t", 10, 5)
	h := newHarness(t, in)
	h.send(fieldEv("t"))
	h.send(ddlEv(t, 6, "alter table t add index i (id)")...)
	n, pos := count(t, in)
	assert.EqualValues(t, 10, n)
	assert.True(t, pos.Equal(gtidPos(t, 6)))

	h.send(ddlEv(t, 7, "alter table t drop column x")...) // the count reads no columns
	_, pos = count(t, in)
	assert.True(t, pos.Equal(gtidPos(t, 7)))

	h.send(ddlEv(t, 8, "alter table t exchange partition p0 with table u")...)
	assert.Equal(t, StateInvalid, in.state)
	assert.Equal(t, ReasonDDL, in.reason)

	in2 := seeded(t, "t", 1, 5)
	h = newHarness(t, in2)
	h.send(ddlEv(t, 6, "this is not sql")...)
	assert.Equal(t, ReasonUnparseableDDL, in2.reason)
}

func TestOtherAdvancesPosition(t *testing.T) {
	in := seeded(t, "t", 10, 5)
	h := newHarness(t, in)
	h.send(gtidEv(t, 6), &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_OTHER})
	n, pos := count(t, in)
	assert.EqualValues(t, 10, n)
	assert.True(t, pos.Equal(gtidPos(t, 6)))
}

func TestInstanceInvalidations(t *testing.T) {
	t.Run("row before fields", func(t *testing.T) {
		in := seeded(t, "t", 1, 5)
		newHarness(t, in).send(txn(t, "t", 6, 1, 0)...)
		assert.Equal(t, ReasonNoFields, in.reason)
	})
	t.Run("value fails a row", func(t *testing.T) {
		in := seeded(t, "t", 1, 5)
		in.value.(*rowCount).failRow = true
		h := newHarness(t, in)
		h.send(fieldEv("t"))
		h.send(txn(t, "t", 6, 1, 0)...)
		assert.Equal(t, ReasonRow, in.reason)
	})
	t.Run("position gap", func(t *testing.T) {
		in := seeded(t, "t", 1, 5)
		h := newHarness(t, in)
		h.send(fieldEv("t"))
		// A transaction from another server whose position doesn't contain
		// the instance's: the stream can't be continuing it.
		other, err := replication.DecodePosition("MySQL56/26b1039f-22b6-11ed-b765-0a43f95f28a3:1-9")
		require.NoError(t, err)
		h.send(&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_BEGIN},
			&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: replication.EncodePosition(other)},
			&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT})
		assert.Equal(t, ReasonPositionGap, in.reason)
	})
	t.Run("journal", func(t *testing.T) {
		in := seeded(t, "t", 1, 5)
		keep := seeded(t, "u", 1, 5)
		newHarness(t, in, keep).send(&binlogdatapb.VEvent{
			Type:    binlogdatapb.VEventType_JOURNAL,
			Journal: &binlogdatapb.Journal{MigrationType: binlogdatapb.MigrationType_TABLES, Tables: []string{"t"}},
		})
		assert.Equal(t, ReasonJournal, in.reason)
		assert.Equal(t, StateServing, keep.state)
	})
	t.Run("commit without gtid", func(t *testing.T) {
		in := seeded(t, "t", 1, 5)
		h := newHarness(t, in)
		err := h.d.send([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_BEGIN}, {Type: binlogdatapb.VEventType_COMMIT}}, nil)
		require.Error(t, err, "the stream must fail and restart")
	})
}

func TestStreamRestartDropsPartialTransaction(t *testing.T) {
	in := seeded(t, "t", 10, 5)
	h := newHarness(t, in)
	h.send(fieldEv("t"))
	txn6 := txn(t, "t", 6, 2, 0)
	h.send(txn6[:2]...) // BEGIN, ROW; the stream fails before the commit
	h = newHarness(t, in)
	h.send(fieldEv("t"))
	h.send(txn(t, "t", 6, 2, 0)...)
	n, _ := count(t, in)
	assert.EqualValues(t, 12, n, "the cut-off transaction is counted once")
}

func TestWaitPositionAndCaptureAt(t *testing.T) {
	in := seeded(t, "t", 10, 5)
	h := newHarness(t, in)
	h.send(fieldEv("t"))

	require.NoError(t, in.waitPosition(t.Context(), gtidPos(t, 3)), "already reached")

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, in.waitPosition(ctx, gtidPos(t, 7)), context.DeadlineExceeded)
	// A capture that times out says where the instance got to.
	_, timeoutErr := in.captureAt(ctx, gtidPos(t, 7))
	require.Error(t, timeoutErr)
	assert.Equal(t, vtrpcpb.Code_DEADLINE_EXCEEDED, vterrors.Code(timeoutErr))
	assert.Contains(t, timeoutErr.Error(), "it is at "+replication.EncodePosition(in.pos))

	waited := make(chan error, 1)
	p7, p20 := gtidPos(t, 7), gtidPos(t, 20)
	go func() { waited <- in.waitPosition(t.Context(), p7) }()
	captured := make(chan Capture, 1)
	go func() {
		c, err := in.captureAt(t.Context(), p7)
		assert.NoError(t, err)
		captured <- c
	}()
	time.Sleep(20 * time.Millisecond)
	h.send(txn(t, "t", 6, 1, 0)...)
	h.send(txn(t, "t", 7, 1, 0)...)
	h.send(txn(t, "t", 8, 1, 0)...)
	require.NoError(t, <-waited)
	c := <-captured
	assert.EqualValues(t, 12, c.Value, "captured at 7, not after 8")
	assert.True(t, c.Position.Equal(gtidPos(t, 7)))

	// Past the target: the current value, with its own position.
	c, err := in.captureAt(t.Context(), gtidPos(t, 6))
	require.NoError(t, err)
	assert.EqualValues(t, 13, c.Value)
	assert.True(t, c.Position.Equal(gtidPos(t, 8)))

	// An invalidation fails pending waits and captures.
	go func() { waited <- in.waitPosition(t.Context(), p20) }()
	capErr := make(chan error, 1)
	go func() {
		_, err := in.captureAt(t.Context(), p20)
		capErr <- err
	}()
	time.Sleep(20 * time.Millisecond)
	in.invalidate(ReasonDDL)
	require.Error(t, <-waited)
	require.Error(t, <-capErr)
}

// TestStaleStreamIgnored: a stream started before a fresh seed was installed
// is ahead of the seed's position, and must not feed the new value. Even an
// empty commit from it would move the position past transactions the value
// never saw.
func TestStaleStreamIgnored(t *testing.T) {
	in := seeded(t, "t", 10, 5)
	old := newHarness(t, in)
	old.send(fieldEv("t"))
	for n := 6; n <= 9; n++ {
		old.send(txn(t, "t", n, 1, 0)...)
	}
	// Invalidated and reseeded at 7, while the old stream is at 9.
	in.invalidate(ReasonDDL)
	require.True(t, in.install(&rowCount{count: 12}, gtidPos(t, 7)))

	old.send(txn(t, "u", 10, 1, 0)...) // empty for t
	old.send(txn(t, "t", 11, 1, 0)...)
	n, pos := count(t, in)
	assert.EqualValues(t, 12, n)
	assert.True(t, pos.Equal(gtidPos(t, 7)), "the old stream moved the position")

	// The new stream, from 7, brings it up to date.
	fresh := newHarness(t, in)
	fresh.send(fieldEv("t"))
	for n := 8; n <= 11; n++ {
		table := "t"
		if n == 10 {
			table = "u"
		}
		fresh.send(txn(t, table, n, 1, 0)...)
	}
	n, pos = count(t, in)
	assert.EqualValues(t, 15, n) // 12 + transactions 8, 9 and 11
	assert.True(t, pos.Equal(gtidPos(t, 11)))
}
