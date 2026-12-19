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
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
)

// Lock-free chunks.
//
// Every chunk of a chunked seed but the first can take its snapshot without
// locking the table. The snapshot's position is then not exact, only bounded:
// every transaction in low is in it, and every transaction in it is in high
// (vstreamer.StartLockFreeSnapshot). The chunk is made exact at low instead:
//
//   - A row no transaction in (low, high] touched is the same in the
//     snapshot as at low, since every transaction the snapshot sees beyond
//     low is in that range.
//   - A row some transaction in (low, high] touched may be in the snapshot at
//     any of its states in that range. The scan leaves it out, and the chunk
//     gets its state at low instead: the before image of its first row change
//     after low, or nothing if that change inserted it.
//
// The chunk buffer, which starts before low, holds those row changes once the
// stream has passed high. The chunk is then a value at low, and the buffer
// replays the transactions after low into it, as for a locked chunk.
//
// It needs full before images, to know a row's state at low, so a row change
// without one (binlog_row_image NOBLOB or MINIMAL) makes the chunk take a
// locked snapshot instead, as do a table whose primary key Go can't hash as
// MySQL compares it, a stream that falls behind, and a buffer that ran out
// of memory.

// lockFreeHooks are set by tests (SetLockFreeHooksForTesting).
var lockFreeHooks atomic.Pointer[lockFreeTestHooks]

type lockFreeTestHooks struct {
	pause  func()
	window func(touched, base int)
}

// SetLockFreeHooksForTesting has every lock-free chunk call pause after it
// reads its low position and after its snapshot starts, which widens the
// window between low and high, and window with the number of rows the window
// left out of the scan and of those that existed at low. It returns a
// function that removes the hooks.
func SetLockFreeHooksForTesting(pause func(), window func(touched, base int)) func() {
	lockFreeHooks.Store(&lockFreeTestHooks{pause: pause, window: window})
	return func() { lockFreeHooks.Store(nil) }
}

// errLockFreeUnusable reports that a chunk can't use its lock-free snapshot,
// and takes a locked one instead.
var errLockFreeUnusable = errors.New("the lock-free snapshot can't be used")

// lockFreeKeys plans a table's lock-free chunks: it returns the primary key's
// columns, or nil if some column's values can't be compared exactly (see
// keyForColumn), so that the chunks take locked snapshots.
func lockFreeKeys(conn *mysql.Conn, env *collations.Environment, table string) ([]string, error) {
	qr, err := conn.ExecuteFetch("select column_name from information_schema.statistics where table_schema = database() and table_name = "+
		sqltypes.EncodeStringSQL(table)+" and index_name = 'PRIMARY' order by seq_in_index", 64, false)
	if err != nil {
		return nil, err
	}
	var cols []string
	for _, row := range qr.Rows {
		name := row[0].ToString()
		if _, ok, err := keyForColumn(conn, env, table, name); err != nil || !ok {
			return nil, err
		}
		cols = append(cols, name)
	}
	return cols, nil
}

// lockFreeWindow is what a lock-free chunk needs from the stream.
type lockFreeWindow struct {
	// cols are the primary key's columns, for a hasher of their values.
	cols []rowhash.Column
	// touched holds the hashes of the keys of the rows that transactions in
	// (low, high] touched, which the scan leaves out.
	touched map[rowhash.Sum]struct{}
	// base are those rows' states at low, as row changes that insert them.
	base []*binlogdatapb.RowChange
}

// waitLockFreeWindow waits for the stream to pass high, and then reads the
// window of the chunked seed gen's lock-free chunk from its buffer. It waits
// for at most wait, and gives up sooner if the stream makes no progress, no
// new position and no row events, for stall: a stream working through a
// large transaction keeps the chunk waiting, and a stalled one doesn't. It
// returns errLockFreeUnusable if it can't.
func (in *instance) waitLockFreeWindow(ctx context.Context, gen uint64, pk []string, low, high replication.Position, wait, stall time.Duration) (*lockFreeWindow, error) {
	start := time.Now()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	// Row events don't wake waiters, so check for them this often.
	poll := time.NewTicker(max(stall/4, 10*time.Millisecond))
	defer poll.Stop()
	var lastPos replication.Position
	var lastRows uint64
	lastProgress := start
	for first := true; ; first = false {
		in.mu.Lock()
		c := in.copy
		if c == nil || c.gen != gen {
			err := in.copyStoppedLocked()
			in.mu.Unlock()
			return nil, err
		}
		if reason := lockFreeBufferProblem(c.buf, low); reason != "" {
			in.mu.Unlock()
			return nil, fmt.Errorf("%w: %s", errLockFreeUnusable, reason)
		}
		if in.pos.AtLeast(high) {
			w, err := in.lockFreeWindowLocked(pk, low, high)
			in.mu.Unlock()
			return w, err
		}
		at, rows, ch := in.pos, in.rows, in.changed
		in.mu.Unlock()
		now := time.Now()
		if first || rows != lastRows || !at.Equal(lastPos) {
			lastPos, lastRows, lastProgress = at, rows, now
		} else if now.Sub(lastProgress) >= stall {
			return nil, fmt.Errorf("%w: the stream made no progress toward the snapshot's high position %v for %v; it is at %v", errLockFreeUnusable, high, stall, at)
		}
		select {
		case <-ch:
		case <-poll.C:
		case <-timer.C:
			return nil, fmt.Errorf("%w: the stream didn't reach the snapshot's high position %v within %v; it is at %v", errLockFreeUnusable, high, wait, at)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// lockFreeBufferProblem says why buf can't give a lock-free chunk its
// window, or returns "".
func lockFreeBufferProblem(buf *chunkBuffer, low replication.Position) string {
	switch {
	case buf == nil:
		return "no chunk buffer"
	case buf.unusable:
		return "the chunk buffers ran out of memory (--maintained-state-seed-chunk-buffer)"
	case !low.AtLeast(buf.start):
		return "the chunk buffer started after the snapshot"
	}
	return ""
}

// lockFreeWindowLocked reads the window from the buffer, which holds every
// transaction after low up to the stream's position, past high.
func (in *instance) lockFreeWindowLocked(pk []string, low, high replication.Position) (*lockFreeWindow, error) {
	if !in.bound {
		// The stream sent no row of the table, so the buffer holds none.
		if len(in.copy.buf.txns) > 0 {
			return nil, fmt.Errorf("%w: buffered row changes without fields", errLockFreeUnusable)
		}
		return &lockFreeWindow{cols: nil, touched: map[rowhash.Sum]struct{}{}}, nil
	}
	idx := make([]int, len(pk))
	for i, name := range pk {
		if idx[i] = slices.IndexFunc(in.streamFields, func(f *querypb.Field) bool { return strings.EqualFold(f.Name, name) }); idx[i] < 0 {
			return nil, fmt.Errorf("%w: the stream has no column %s", errLockFreeUnusable, name)
		}
	}
	all := rowhash.ColumnsFromFields(in.streamFields)
	w := &lockFreeWindow{touched: make(map[rowhash.Sum]struct{})}
	for _, i := range idx {
		w.cols = append(w.cols, all[i])
	}
	h, err := rowhash.New(w.cols, rowhash.ModeExact)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errLockFreeUnusable, err)
	}
	vals := make([]sqltypes.Value, len(idx))
	key := func(row *querypb.Row, present *binlogdatapb.RowChange_Bitmap) (rowhash.Sum, bool) {
		for _, i := range idx {
			if present != nil && !bit(present, i) {
				return rowhash.Sum{}, false
			}
		}
		full := sqltypes.MakeRowTrusted(in.streamFields, row)
		for j, i := range idx {
			vals[j] = full[i]
		}
		s, err := h.Hash(vals)
		return s, err == nil
	}
	for _, t := range in.copy.buf.txns {
		if low.AtLeast(t.pos) {
			// In the snapshot, and at low.
			continue
		}
		for _, rc := range t.rows {
			var beforeKey rowhash.Sum
			if rc.Before != nil {
				k, ok := key(rc.Before, rc.BeforeDataColumns)
				if !ok || !covered(rc.BeforeDataColumns) {
					return nil, fmt.Errorf("%w: a row change without a full before image", errLockFreeUnusable)
				}
				if _, seen := w.touched[k]; !seen {
					w.touched[k] = struct{}{}
					w.base = append(w.base, &binlogdatapb.RowChange{After: rc.Before, AfterDataColumns: rc.BeforeDataColumns})
				}
				beforeKey = k
			}
			if rc.After != nil {
				k, ok := key(rc.After, rc.AfterDataColumns)
				switch {
				case !ok && rc.Before != nil:
					// A MINIMAL after image leaves out an unchanged key.
					k = beforeKey
				case !ok:
					return nil, fmt.Errorf("%w: an inserted row without its key", errLockFreeUnusable)
				}
				// A row first seen in an after image didn't exist at low.
				w.touched[k] = struct{}{}
			}
		}
		if t.pos.AtLeast(high) {
			// Every transaction in the snapshot is in high.
			break
		}
	}
	return w, nil
}

// skip returns a filter for the chunk's scan, which reports whether a row,
// given its primary key's values, is one the window leaves out. It returns
// nil if the window touched no rows, so that the scan needn't read the
// primary key for it.
func (w *lockFreeWindow) skip() (func(pk []sqltypes.Value) (bool, error), error) {
	if len(w.touched) == 0 {
		return nil, nil
	}
	h, err := rowhash.New(w.cols, rowhash.ModeExact)
	if err != nil {
		return nil, err
	}
	return func(pk []sqltypes.Value) (bool, error) {
		s, err := h.Hash(pk)
		if err != nil {
			return false, err
		}
		_, ok := w.touched[s]
		return ok, nil
	}, nil
}
