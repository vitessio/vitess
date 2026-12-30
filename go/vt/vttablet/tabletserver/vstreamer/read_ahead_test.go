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
	"bytes"
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

// TestVStreamerBinlogReadAhead streams rows of mixed sizes with catch-up
// batching off, on, and on with a read-ahead budget small enough that the
// binlog reader keeps waiting for room, some events larger than the whole
// budget. Every row must arrive once, in order, with its value intact.
func TestVStreamerBinlogReadAhead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		on     bool
		budget int
	}{
		{"off", false, 0},
		{"on, 4096 byte budget", true, 4096},
		{"on", true, catchupReadAheadBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := catchupReadAheadBytes
			catchupReadAheadBytes = tc.budget
			defer func() { catchupReadAheadBytes = orig }()
			testVStreamerBinlogReadAhead(t, tc.on)
		})
	}
}

func testVStreamerBinlogReadAhead(t *testing.T, on bool) {
	execStatements(t, []string{"create table read_ahead_t1(id int, val longblob, primary key(id))"})
	defer execStatements(t, []string{"drop table read_ahead_t1"})

	sizes := []int{10, 3000, 50, 9000, 2000, 2000, 2000, 1}
	const rows = 200
	startPos := primaryPosition(t)

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	// Each row's value is its own letter, repeated, so a payload that is cut,
	// padded or swapped with another row's shows.
	fill := func(id int) byte { return byte('a' + id%26) }
	type row struct {
		id, size int
		intact   bool
	}
	got := make(chan row, rows)
	send := func(evs []*binlogdatapb.VEvent) error {
		for _, ev := range evs {
			if ev.Type != binlogdatapb.VEventType_ROW {
				continue
			}
			for _, rc := range ev.RowEvent.RowChanges {
				after := rc.After
				idLen := after.Lengths[0]
				id, err := strconv.Atoi(string(after.Values[:idLen]))
				if err != nil {
					return err
				}
				val := after.Values[idLen : idLen+after.Lengths[1]]
				r := row{id: id, size: len(val), intact: bytes.Count(val, []byte{fill(id)}) == len(val)}
				// Give up once the test has: after a failed check nothing
				// reads got, and the stream must still end.
				select {
				case got <- r:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		return nil
	}
	filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/^read_ahead_t1$/"}}}
	options := &binlogdatapb.VStreamOptions{ConfigOverrides: map[string]string{"vstream-catchup-batching": strconv.FormatBool(on)}}
	vs, err := newVStreamer(ctx, engine.env.Config().DB.FilteredWithDB(), engine.se, startPos, "",
		filter, engine.lvschema, throttlerapp.VStreamerName, send, "test", engine, options)
	require.NoError(t, err)
	require.Equal(t, on, vs.config.VStreamCatchupBatching)

	// Write all the rows before the stream starts, so it reads a backlog and
	// the reader runs ahead of the stream as far as the budget lets it.
	var stmts []string
	for id := range rows {
		stmts = append(stmts, fmt.Sprintf("insert into read_ahead_t1 values (%d, repeat('%c', %d))", id, fill(id), sizes[id%len(sizes)]))
	}
	execStatements(t, stmts)

	done := make(chan error, 1)
	go func() {
		done <- vs.Stream()
		// Closed too, so that the deferred receive doesn't block once a
		// failed check has taken the stream's result.
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	for id := range rows {
		select {
		case r := <-got:
			require.Equal(t, row{id: id, size: sizes[id%len(sizes)], intact: true}, r)
		case err := <-done:
			require.FailNow(t, "stream ended early", "after %d rows: %v", id, err)
		case <-ctx.Done():
			require.FailNow(t, "timed out", "after %d rows", id)
		}
	}
}
