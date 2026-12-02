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

package bufferpool

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/mysqlctl"
)

var _ DBA = mysqlctl.MysqlDaemon(nil)

// fakeDBA answers the dump_pct and dump status reads from a script, other
// reads from results, and records every statement it executes.
type fakeDBA struct {
	pct string
	// atShutdown answers the dump_at_shutdown read.
	atShutdown int64
	statuses   []string
	results    map[string]*sqltypes.Result

	statusReads int
	execs       []string
	execCtxErrs []error
	// execErr, when set, returns the error for a statement.
	execErr func(query string) error
	// fetchErr, when set, fails every read.
	fetchErr error
	// statusErr, when set, fails the status reads.
	statusErr error
}

// newFakeDBA scripts dump_pct and the dump statuses, which advance on each read
// and repeat the last one.
func newFakeDBA(pct string, statuses ...string) *fakeDBA {
	return &fakeDBA{pct: pct, statuses: statuses}
}

func newFakeDBAWithRow(values ...sqltypes.Value) *fakeDBA {
	return &fakeDBA{results: map[string]*sqltypes.Result{
		pathQuery:      {Rows: [][]sqltypes.Value{values}},
		poolPagesQuery: {Rows: [][]sqltypes.Value{values}},
	}}
}

func (f *fakeDBA) ExecuteSuperQuery(ctx context.Context, query string) error {
	f.execs = append(f.execs, query)
	f.execCtxErrs = append(f.execCtxErrs, ctx.Err())
	if f.execErr != nil {
		return f.execErr(query)
	}
	return nil
}

func (f *fakeDBA) FetchSuperQuery(_ context.Context, query string) (*sqltypes.Result, error) {
	if f.fetchErr != nil {
		return nil, f.fetchErr
	}
	switch query {
	case dumpPctQuery:
		return oneValue(f.pct), nil
	case dumpAtShutdownQuery:
		// MySQL returns the variable as an integer.
		return &sqltypes.Result{Rows: [][]sqltypes.Value{{sqltypes.NewInt64(f.atShutdown)}}}, nil
	case dumpStatusQuery, loadStatusQuery:
		if f.statusErr != nil {
			return nil, f.statusErr
		}
		i := min(f.statusReads, len(f.statuses)-1)
		f.statusReads++
		return oneValue(f.statuses[i]), nil
	}
	if res, ok := f.results[query]; ok {
		return res, nil
	}
	return nil, errors.New("unexpected query: " + query)
}

// boundedCtx fails a polling test with an error instead of a hang.
func boundedCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func oneValue(v string) *sqltypes.Result {
	return &sqltypes.Result{Rows: [][]sqltypes.Value{{sqltypes.NewVarChar(v)}}}
}

func TestDumpRestoresPct(t *testing.T) {
	// 100 is the boundary: the restore must still write it back.
	for _, pct := range []string{"25", "100"} {
		t.Run(pct, func(t *testing.T) {
			db := newFakeDBA(pct, "Dumping of buffer pool not started",
				"Dumping buffer pool(s) to /d/f",
				"Buffer pool(s) dump completed at 261123 13:39:09")
			require.NoError(t, Dump(boundedCtx(t), db, time.Millisecond))
			assert.Equal(t, []string{
				"set global innodb_buffer_pool_dump_pct = 100",
				"set global innodb_buffer_pool_dump_now = on",
				"set global innodb_buffer_pool_dump_pct = " + pct,
			}, db.execs)
		})
	}
}

func TestDumpWaitsOutEarlierCompletion(t *testing.T) {
	earlier := "Buffer pool(s) dump completed at 261123 13:39:09"
	db := newFakeDBA("25", earlier, earlier, earlier,
		"Buffer pool(s) dump completed at 261123 13:39:11")
	start := time.Now()
	require.NoError(t, Dump(boundedCtx(t), db, time.Millisecond))
	assert.GreaterOrEqual(t, time.Since(start), time.Second)
	assert.Equal(t, 4, db.statusReads)
}

func TestDumpFailureRestoresPct(t *testing.T) {
	db := newFakeDBA("40", "Dumping of buffer pool not started",
		"Cannot open '/d/f.incomplete' for writing: Permission denied")
	err := Dump(boundedCtx(t), db, time.Millisecond)
	require.ErrorContains(t, err, "buffer pool dump failed")
	require.ErrorContains(t, err, "Permission denied")
	assert.Equal(t, "set global innodb_buffer_pool_dump_pct = 40", db.execs[len(db.execs)-1])
}

func TestDumpIgnoresEarlierFailure(t *testing.T) {
	failed := "Cannot open '/d/f.incomplete' for writing: Permission denied"
	db := newFakeDBA("25", failed, failed, "Dumping buffer pool(s) to /d/f",
		"Buffer pool(s) dump completed at 261123 13:39:09")
	require.NoError(t, Dump(boundedCtx(t), db, time.Millisecond))
	assert.Equal(t, 4, db.statusReads)
}

func TestDumpRepeatedFailureEndsAtDeadline(t *testing.T) {
	failed := "Cannot open '/d/f.incomplete' for writing: Permission denied"
	db := newFakeDBA("25", failed)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := Dump(ctx, db, time.Millisecond)
	require.ErrorContains(t, err, "Permission denied")
	require.ErrorContains(t, err, "context deadline exceeded")
	assert.Equal(t, "set global innodb_buffer_pool_dump_pct = 25", db.execs[len(db.execs)-1])
}

func TestDumpFailureAfterInProgressWithSameText(t *testing.T) {
	failed := "Cannot open '/d/f.incomplete' for writing: Permission denied"
	db := newFakeDBA("25", failed, "Dumping buffer pool(s) to /d/f", failed)
	require.ErrorContains(t, Dump(boundedCtx(t), db, time.Millisecond), "dump failed")
}

func TestDumpCancelledRestoresPct(t *testing.T) {
	db := newFakeDBA("25", "Dumping of buffer pool not started", "Dumping buffer pool(s) to /d/f")
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	require.Error(t, Dump(ctx, db, time.Millisecond))
	last := len(db.execs) - 1
	assert.Equal(t, "set global innodb_buffer_pool_dump_pct = 25", db.execs[last])
	assert.NoError(t, db.execCtxErrs[last], "the restore must run on a live context")
}

func TestDumpCancelledWhileWaitingOutCompletion(t *testing.T) {
	db := newFakeDBA("25", "Buffer pool(s) dump completed at 261123 13:39:09")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorContains(t, Dump(ctx, db, time.Millisecond), "context canceled")
	assert.Empty(t, db.execs, "dump_pct was never set")
}

func TestDumpErrors(t *testing.T) {
	done := "Buffer pool(s) dump completed at 261123 13:39:09"
	errBoom := errors.New("boom")
	const restore = "set global innodb_buffer_pool_dump_pct = 25"
	failing := func(match string) func(string) error {
		return func(query string) error {
			if query == match {
				return errBoom
			}
			return nil
		}
	}
	cases := []struct {
		name    string
		pct     string
		execErr func(string) error
		fetch   error
		failure bool
		// badPoll replaces the valid poll interval with poll.
		badPoll bool
		poll    time.Duration
		// restored expects the restore as the last statement.
		restored bool
		execs    int
		errWant  string
	}{
		{name: "poll zero", pct: "25", badPoll: true, errWant: "VT13001"},
		{
			name: "poll negative", pct: "25",
			badPoll: true, poll: -time.Second, errWant: "VT13001",
		},
		{name: "dump_pct unreadable", pct: "25", fetch: errBoom, errWant: "boom"},
		{name: "dump_pct zero", pct: "0", errWant: "VT13001"},
		{name: "dump_pct above 100", pct: "101", errWant: "VT13001"},
		{name: "dump_pct not a number", pct: "abc", errWant: "VT13001"},
		{
			name:    "set to 100 fails",
			pct:     "25",
			execErr: failing("set global innodb_buffer_pool_dump_pct = 100"),
			execs:   2, errWant: "setting innodb_buffer_pool_dump_pct to 100: boom",
			restored: true,
		},
		{
			name:    "dump_now fails",
			pct:     "25",
			execErr: failing("set global innodb_buffer_pool_dump_now = on"),
			execs:   3, errWant: "starting the buffer pool dump: boom",
		},
		{
			name:    "restore fails after a failed dump",
			pct:     "25",
			execErr: failing(restore),
			failure: true,
			execs:   3, errWant: "also failed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newFakeDBA(tc.pct, done)
			db.execErr, db.fetchErr = tc.execErr, tc.fetch
			if tc.failure {
				db.statuses = []string{"Dumping of buffer pool not started", "Cannot open"}
			}
			poll := time.Millisecond
			if tc.badPoll {
				poll = tc.poll
			}
			err := Dump(boundedCtx(t), db, poll)
			require.ErrorContains(t, err, tc.errWant)
			assert.Len(t, db.execs, tc.execs)
			if tc.restored {
				assert.Equal(t, restore, db.execs[len(db.execs)-1])
			}
		})
	}
}

func TestDumpRestoreFailureAfterSuccess(t *testing.T) {
	db := newFakeDBA("25", "Dumping of buffer pool not started",
		"Buffer pool(s) dump completed at 261123 13:39:09")
	db.execErr = func(query string) error {
		if query == "set global innodb_buffer_pool_dump_pct = 25" {
			return errors.New("boom")
		}
		return nil
	}
	err := Dump(boundedCtx(t), db, time.Millisecond)
	require.ErrorContains(t, err, "restoring innodb_buffer_pool_dump_pct to 25: boom")
}

func TestDumpStatusReadFailsBeforeStart(t *testing.T) {
	db := newFakeDBA("25")
	db.statusErr = errors.New("boom")
	require.ErrorContains(t, Dump(boundedCtx(t), db, time.Millisecond), "boom")
	assert.Empty(t, db.execs)
}

func TestDumpStatusReadFailsWhilePolling(t *testing.T) {
	db := newFakeDBA("25", "Dumping of buffer pool not started")
	db.execErr = func(query string) error {
		if query == "set global innodb_buffer_pool_dump_now = on" {
			db.fetchErr = errors.New("boom")
		}
		return nil
	}
	require.ErrorContains(t, Dump(boundedCtx(t), db, time.Millisecond), "boom")
	assert.Equal(t, "set global innodb_buffer_pool_dump_pct = 25", db.execs[len(db.execs)-1])
}

func TestPrepareFullDumpAtShutdown(t *testing.T) {
	const (
		setPct100   = "set global innodb_buffer_pool_dump_pct = 100"
		setAtOn     = "set global innodb_buffer_pool_dump_at_shutdown = on"
		restorePct  = "set global innodb_buffer_pool_dump_pct = 25"
		restoreOff  = "set global innodb_buffer_pool_dump_at_shutdown = off"
		restoreOn   = "set global innodb_buffer_pool_dump_at_shutdown = on"
		restoreFail = "restoring innodb_buffer_pool_dump_at_shutdown: boom"
	)
	errBoom := errors.New("boom")
	failing := func(match string) func(string) error {
		return func(query string) error {
			if query == match {
				return errBoom
			}
			return nil
		}
	}

	t.Run("sets both and the undo restores both", func(t *testing.T) {
		db := newFakeDBA("25")
		db.atShutdown = 0
		undo, err := PrepareFullDumpAtShutdown(t.Context(), db)
		require.NoError(t, err)
		require.NotNil(t, undo)
		assert.Equal(t, []string{setPct100, setAtOn}, db.execs)
		require.NoError(t, undo(t.Context()))
		assert.Equal(t, []string{setPct100, setAtOn, restorePct, restoreOff}, db.execs)
	})

	t.Run("the undo restores dump_at_shutdown that was on", func(t *testing.T) {
		db := newFakeDBA("100")
		db.atShutdown = 1
		undo, err := PrepareFullDumpAtShutdown(t.Context(), db)
		require.NoError(t, err)
		require.NoError(t, undo(t.Context()))
		assert.Equal(t, restoreOn, db.execs[len(db.execs)-1])
	})

	t.Run("the undo tries both and reports both failures", func(t *testing.T) {
		db := newFakeDBA("25")
		db.atShutdown = 0
		undo, err := PrepareFullDumpAtShutdown(t.Context(), db)
		require.NoError(t, err)
		db.execErr = func(string) error { return errBoom }
		err = undo(t.Context())
		require.ErrorContains(t, err, "restoring innodb_buffer_pool_dump_pct to 25: boom")
		require.ErrorContains(t, err, restoreFail)
		assert.Len(t, db.execs, 4)
	})

	t.Run("the undo reports one failure as it is", func(t *testing.T) {
		db := newFakeDBA("25")
		db.atShutdown = 0
		undo, err := PrepareFullDumpAtShutdown(t.Context(), db)
		require.NoError(t, err)
		db.execErr = failing(restoreOff)
		require.EqualError(t, undo(t.Context()), restoreFail)
	})

	cases := []struct {
		name       string
		pct        string
		atShutdown int64
		execErr    func(string) error
		fetchErr   error
		// execs are the statements that run, in order.
		execs   []string
		errWant string
	}{
		{
			name: "dump_pct unreadable", pct: "25", atShutdown: 0, fetchErr: errBoom,
			errWant: "boom",
		},
		{name: "dump_pct zero", pct: "0", atShutdown: 0, errWant: "VT13001"},
		{name: "dump_pct above 100", pct: "101", atShutdown: 0, errWant: "VT13001"},
		{
			name: "dump_at_shutdown not a boolean", pct: "25", atShutdown: 2,
			errWant: "parsing innodb_buffer_pool_dump_at_shutdown",
		},
		{
			name: "the dump_pct set fails", pct: "25", atShutdown: 0,
			execErr: failing(setPct100), execs: []string{setPct100, restorePct},
			errWant: "setting innodb_buffer_pool_dump_pct to 100: boom",
		},
		{
			name: "the dump_pct set and its restore fail", pct: "25", atShutdown: 0,
			execErr: func(string) error { return errBoom }, execs: []string{setPct100, restorePct},
			errWant: "restoring innodb_buffer_pool_dump_pct to 25 also failed: boom",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newFakeDBA(tc.pct)
			db.atShutdown = tc.atShutdown
			db.execErr, db.fetchErr = tc.execErr, tc.fetchErr
			undo, err := PrepareFullDumpAtShutdown(t.Context(), db)
			require.ErrorContains(t, err, tc.errWant)
			assert.Nil(t, undo)
			assert.Equal(t, tc.execs, db.execs)
		})
	}
}

func TestPrepareFullDumpAtShutdownSecondSetFails(t *testing.T) {
	db := newFakeDBA("25")
	db.atShutdown = 0
	db.execErr = func(query string) error {
		if query == "set global innodb_buffer_pool_dump_at_shutdown = on" {
			return errors.New("boom")
		}
		return nil
	}
	undo, err := PrepareFullDumpAtShutdown(t.Context(), db)
	require.ErrorContains(t, err, "turning on innodb_buffer_pool_dump_at_shutdown: boom")
	assert.Nil(t, undo)
	assert.Equal(t, "set global innodb_buffer_pool_dump_pct = 25", db.execs[len(db.execs)-1])
	// The restore must run even when the caller's context has ended.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	db = newFakeDBA("25")
	db.atShutdown = 0
	db.execErr = func(query string) error {
		if query == "set global innodb_buffer_pool_dump_at_shutdown = on" {
			cancel()
			return errors.New("boom")
		}
		return nil
	}
	_, err = PrepareFullDumpAtShutdown(ctx, db)
	require.Error(t, err)
	assert.NoError(t, db.execCtxErrs[len(db.execCtxErrs)-1])
}

func TestReadPath(t *testing.T) {
	// innodb_data_home_dir NULL falls back to datadir.
	db := newFakeDBAWithRow(sqltypes.NULL, sqltypes.NewVarChar("/d/"),
		sqltypes.NewVarChar("ib_buffer_pool"))
	path, err := ReadPath(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, "/d/ib_buffer_pool", path)

	db = newFakeDBAWithRow(sqltypes.NewVarChar("/h"), sqltypes.NewVarChar("/d/"),
		sqltypes.NewVarChar("ib_buffer_pool"))
	path, err = ReadPath(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, "/h/ib_buffer_pool", path)

	// A wrong number of columns is an internal error.
	_, err = ReadPath(t.Context(), newFakeDBAWithRow(sqltypes.NewVarChar("/d/")))
	require.ErrorContains(t, err, "VT13001")

	// No row is an internal error.
	db = newFakeDBAWithRow()
	db.results[pathQuery] = &sqltypes.Result{}
	_, err = ReadPath(t.Context(), db)
	require.ErrorContains(t, err, "VT13001")

	db = newFakeDBA("25")
	db.fetchErr = errors.New("boom")
	_, err = ReadPath(t.Context(), db)
	require.ErrorContains(t, err, "boom")
}

// bufferPoolTablespaceIDs returns n tablespace IDs from first on.
func bufferPoolTablespaceIDs(first uint64, n int) []uint64 {
	ids := make([]uint64, 0, n)
	for i := range uint64(n) {
		ids = append(ids, first+i)
	}
	return ids
}

// bufferPoolTablespacePage is a page of the tablespace read with the IDs ids,
// in order, each named ks/t and its ID.
func bufferPoolTablespacePage(ids ...uint64) *sqltypes.Result {
	res := &sqltypes.Result{}
	for _, id := range ids {
		name := "ks/t" + strconv.FormatUint(id, 10)
		res.Rows = append(res.Rows, []sqltypes.Value{
			sqltypes.NewUint32(uint32(id)), sqltypes.NewVarChar(name),
		})
	}
	return res
}

func TestReadTablespaces(t *testing.T) {
	// The largest ID MySQL uses, that of the mysql tablespace.
	const maxID = math.MaxUint32 - 1
	full := bufferPoolTablespaceIDs(1, tablespacesPageRows)
	last := bufferPoolTablespaceIDs(maxID-tablespacesPageRows+1, tablespacesPageRows)
	page := bufferPoolTablespacePage
	cases := []struct {
		name string
		// pages are the results of the pages, by the ID each starts from.
		pages map[uint64]*sqltypes.Result
		// pagesMax, when set, replaces tablespacesPagesMax.
		pagesMax int
		fetchErr error
		// want are the IDs read, when errWant is unset.
		want    []uint64
		errWant string
	}{{
		name:  "one page",
		pages: map[uint64]*sqltypes.Result{0: page(5, 6)},
		want:  []uint64{5, 6},
	}, {
		name:  "two pages",
		pages: map[uint64]*sqltypes.Result{0: page(full...), 5001: page(5001, maxID)},
		want:  append(slices.Clone(full), 5001, maxID),
	}, {
		name:  "a full page that ends at the largest ID, then an empty one",
		pages: map[uint64]*sqltypes.Result{0: page(last...), maxID + 1: page()},
		want:  last,
	}, {
		name:  "no tablespaces",
		pages: map[uint64]*sqltypes.Result{0: page()},
	}, {
		name:     "more pages than the bound",
		pages:    map[uint64]*sqltypes.Result{0: page(full...), 5001: page(full...)},
		pagesMax: 1,
		errWant:  "VT13001: [BUG] more than 1 pages of tablespaces",
	}, {
		name:    "a page out of order",
		pages:   map[uint64]*sqltypes.Result{0: page(6, 5)},
		errWant: "VT13001: [BUG] tablespace ID 5 is out of order",
	}, {
		name: "an ID that is not a number",
		pages: map[uint64]*sqltypes.Result{0: sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("space|name", "varchar|varchar"), "x|ks/t1")},
		errWant: "parsing tablespace ID",
	}, {
		name: "a row of one column",
		pages: map[uint64]*sqltypes.Result{0: sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("space", "uint32"), "5")},
		errWant: "VT13001: [BUG] unexpected result shape",
	}, {
		name:     "the read fails",
		fetchErr: errors.New("boom"),
		errWant:  "boom",
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.pagesMax != 0 {
				old := tablespacesPagesMax
				tablespacesPagesMax = c.pagesMax
				t.Cleanup(func() { tablespacesPagesMax = old })
			}
			db := newFakeDBA("25")
			db.fetchErr = c.fetchErr
			db.results = make(map[string]*sqltypes.Result, len(c.pages))
			for from, res := range c.pages {
				db.results[tablespacesQuery(from)] = res
			}
			spaces, err := ReadTablespaces(t.Context(), db)
			if c.errWant != "" {
				require.ErrorContains(t, err, c.errWant)
				assert.Nil(t, spaces)
				return
			}
			require.NoError(t, err)
			want := make(map[uint32]string, len(c.want))
			for _, id := range c.want {
				want[uint32(id)] = "ks/t" + strconv.FormatUint(id, 10)
			}
			assert.Equal(t, want, spaces)
		})
	}
}

func TestReadPoolPages(t *testing.T) {
	pages, err := ReadPoolPages(t.Context(), newFakeDBAWithRow(sqltypes.NewUint64(8192)))
	require.NoError(t, err)
	assert.Equal(t, uint64(8192), pages)

	_, err = ReadPoolPages(t.Context(), newFakeDBAWithRow(sqltypes.NewUint64(0)))
	require.ErrorContains(t, err, "zero pages")

	_, err = ReadPoolPages(t.Context(), newFakeDBAWithRow(sqltypes.NewVarChar("x")))
	require.ErrorContains(t, err, "parsing buffer pool pages")

	db := newFakeDBA("25")
	db.fetchErr = errors.New("boom")
	_, err = ReadPoolPages(t.Context(), db)
	require.ErrorContains(t, err, "boom")
}

func TestReadStatuses(t *testing.T) {
	db := newFakeDBA("25", "Buffer pool(s) dump completed at 261123 13:39:09")
	status, err := ReadDumpStatus(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, StateCompleted, status.State)

	db = newFakeDBA("25", "Loaded 5/10 pages")
	status, err = ReadLoadStatus(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t,
		Status{State: StateInProgress, Done: 5, Total: 10, Raw: "Loaded 5/10 pages"}, status)

	db.fetchErr = errors.New("boom")
	_, err = ReadDumpStatus(t.Context(), db)
	require.ErrorContains(t, err, "boom")
	_, err = ReadLoadStatus(t.Context(), db)
	require.ErrorContains(t, err, "boom")
}
