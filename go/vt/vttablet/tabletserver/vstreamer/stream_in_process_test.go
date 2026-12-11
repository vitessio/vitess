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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

func testPosition(t *testing.T) replication.Position {
	t.Helper()
	pos, err := replication.DecodePosition("MySQL56/16b1039f-22b6-11ed-b765-0a43f95f28a3:1-42")
	require.NoError(t, err)
	return pos
}

func TestAppendGTIDEventEncodesByDefault(t *testing.T) {
	pos := testPosition(t)
	vs := &vstreamer{pos: pos}
	out := vs.appendGTIDEvent(nil)
	require.Len(t, out, 1)
	assert.Equal(t, binlogdatapb.VEventType_GTID, out[0].Type)
	assert.Equal(t, replication.EncodePosition(pos), out[0].Gtid)
	assert.Empty(t, vs.gtidPos)
}

func TestAppendGTIDEventStructured(t *testing.T) {
	pos := testPosition(t)
	vs := &vstreamer{pos: pos, structuredGTID: true}
	out := vs.appendGTIDEvent(nil)
	require.Len(t, out, 1)
	assert.Equal(t, binlogdatapb.VEventType_GTID, out[0].Type)
	assert.Empty(t, out[0].Gtid)

	got := vs.takeGTIDPositions(out)
	require.Contains(t, got, out[0])
	assert.True(t, got[out[0]].Equal(pos))
	assert.Empty(t, vs.gtidPos, "takeGTIDPositions must clear the recorded positions")
}

// TestTakeGTIDPositionsKeepsBufferedEvent: a compressed transaction's GTID
// event is made before its rows are sent, and a large transaction's rows go
// in more than one batch. A batch without the GTID event must leave its
// position for the batch that has it. Older positions are dropped then.
func TestTakeGTIDPositionsKeepsBufferedEvent(t *testing.T) {
	vs := &vstreamer{pos: testPosition(t), structuredGTID: true}
	stale := vs.appendGTIDEvent(nil)[0]
	next, err := replication.DecodePosition("MySQL56/16b1039f-22b6-11ed-b765-0a43f95f28a3:1-43")
	require.NoError(t, err)
	vs.pos = next
	gtid := vs.appendGTIDEvent(nil)[0]

	rows := []*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_BEGIN}, {Type: binlogdatapb.VEventType_ROW}}
	assert.Nil(t, vs.takeGTIDPositions(rows))
	_, kept := vs.gtidPos[gtid]
	require.True(t, kept, "the buffered GTID event's position must survive a batch of rows")

	got := vs.takeGTIDPositions([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_ROW}, gtid, {Type: binlogdatapb.VEventType_COMMIT}})
	pos, ok := got[gtid]
	require.True(t, ok)
	assert.True(t, pos.Equal(next))
	_, ok = got[stale]
	assert.False(t, ok)
	assert.Len(t, got, 1)
	assert.Empty(t, vs.gtidPos, "positions older than the batch's are dropped")
}

func TestStreamInProcessRejectsEmptyPosition(t *testing.T) {
	err := engine.StreamInProcess(t.Context(), replication.Position{}, &binlogdatapb.Filter{},
		throttlerapp.VStreamerName, func([]*binlogdatapb.VEvent, GTIDPositions) error { return nil }, nil)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
}

// TestStreamInProcess checks that GTID events of an in-process stream carry no
// encoded position, that their positions arrive in GTIDPositions instead, and
// that those positions advance with each transaction.
func TestStreamInProcess(t *testing.T) {
	execStatements(t, []string{
		"create table sip_t1(id int, val varbinary(128), primary key(id))",
	})
	t.Cleanup(func() { execStatements(t, []string{"drop table sip_t1"}) })
	engine.se.Reload(context.Background())

	start, err := replication.DecodePosition(primaryPosition(t))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	type batch struct {
		events    []*binlogdatapb.VEvent
		positions GTIDPositions
	}
	ch := make(chan batch, 100)
	done := make(chan error, 1)
	go func() {
		filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "sip_t1", Filter: "select * from sip_t1"}}}
		done <- engine.StreamInProcess(ctx, start, filter, throttlerapp.VStreamerName,
			func(evs []*binlogdatapb.VEvent, positions GTIDPositions) error {
				select {
				case ch <- batch{evs, positions}:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}, nil)
	}()

	execStatements(t, []string{
		"insert into sip_t1 values (1, 'a')",
		"insert into sip_t1 values (2, 'b')",
	})

	var rows int
	var positions []replication.Position
	for rows < 2 || len(positions) < 2 {
		select {
		case b := <-ch:
			for _, ev := range b.events {
				switch ev.Type {
				case binlogdatapb.VEventType_ROW:
					rows++
				case binlogdatapb.VEventType_GTID:
					assert.Empty(t, ev.Gtid, "in-process GTID events must not carry an encoded position")
					pos, ok := b.positions[ev]
					require.True(t, ok, "every GTID event must have a position")
					positions = append(positions, pos)
				}
			}
		case err := <-done:
			require.FailNow(t, "stream ended early", "%v", err)
		case <-ctx.Done():
			require.FailNow(t, "timed out waiting for events")
		}
	}
	require.Len(t, positions, 2)
	assert.True(t, positions[0].AtLeast(start) && !positions[0].Equal(start))
	assert.True(t, positions[1].AtLeast(positions[0]) && !positions[1].Equal(positions[0]))
	assert.True(t, positions[1].Equal(mustDecode(t, primaryPosition(t))))

	cancel()
	err = <-done
	assert.True(t, err == nil || errors.Is(err, context.Canceled), "unexpected stream error: %v", err)
}

func mustDecode(t *testing.T, s string) replication.Position {
	t.Helper()
	pos, err := replication.DecodePosition(s)
	require.NoError(t, err)
	return pos
}

// TestStreamInProcessCompressedTransaction streams a compressed transaction
// whose rows take more than one packet. Its GTID event is made when the
// payload is parsed, before the first packet of rows is sent, and must still
// arrive with its position.
func TestStreamInProcessCompressedTransaction(t *testing.T) {
	execStatements(t, []string{
		"create table sip_t2(id int, val varbinary(128), primary key(id))",
	})
	t.Cleanup(func() { execStatements(t, []string{"drop table sip_t2"}) })
	engine.se.Reload(context.Background())

	start, err := replication.DecodePosition(primaryPosition(t))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	type batch struct {
		events    []*binlogdatapb.VEvent
		positions GTIDPositions
	}
	ch := make(chan batch, 1000)
	done := make(chan error, 1)
	go func() {
		filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "sip_t2", Filter: "select * from sip_t2"}}}
		done <- engine.StreamInProcess(ctx, start, filter, throttlerapp.VStreamerName,
			func(evs []*binlogdatapb.VEvent, positions GTIDPositions) error {
				select {
				case ch <- batch{evs, positions}:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}, nil)
	}()

	// 4000 rows of ~110 bytes: more than one packet at the default size.
	const n = 4000
	execStatements(t, []string{
		"set session binlog_transaction_compression = on",
		"set session cte_max_recursion_depth = 10000",
		fmt.Sprintf("insert into sip_t2 with recursive s(i) as (select 1 union all select i+1 from s where i < %d) select i, repeat('x', 100) from s", n),
		"set session binlog_transaction_compression = off",
	})

	var rows, batches int
	var gtidPos *replication.Position
	for gtidPos == nil {
		select {
		case b := <-ch:
			batches++
			for _, ev := range b.events {
				switch ev.Type {
				case binlogdatapb.VEventType_ROW:
					rows += len(ev.RowEvent.RowChanges)
				case binlogdatapb.VEventType_GTID:
					pos, ok := b.positions[ev]
					require.True(t, ok, "the compressed transaction's GTID event must have a position")
					gtidPos = &pos
				}
			}
		case err := <-done:
			require.FailNow(t, "stream ended early", "%v", err)
		case <-ctx.Done():
			require.FailNow(t, "timed out waiting for events")
		}
	}
	assert.Equal(t, n, rows)
	assert.Greater(t, batches, 1, "the rows should take more than one batch")
	assert.True(t, gtidPos.Equal(mustDecode(t, primaryPosition(t))))
	assert.Positive(t, engine.vstreamerCompressedTransactionsDecoded.Get())

	cancel()
	err = <-done
	assert.True(t, err == nil || errors.Is(err, context.Canceled), "unexpected stream error: %v", err)
}
