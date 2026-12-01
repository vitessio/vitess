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

package tabletmanager

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/topo/memorytopo"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

const (
	bufferPoolDumpNotStarted = "Dumping of buffer pool not started"
	bufferPoolDumpInProgress = "Dumping buffer pool(s) to /x/ib_buffer_pool"
	bufferPoolDumpCompletedA = "Buffer pool(s) dump completed at 261201 10:00:00"
	bufferPoolDumpCompletedB = "Buffer pool(s) dump completed at 261201 10:00:01"
)

// bufferPoolDumpScript is the status script of one successful dump.
var bufferPoolDumpScript = []string{
	bufferPoolDumpNotStarted, bufferPoolDumpInProgress, bufferPoolDumpCompletedA,
}

// bufferPoolDumpStatements are the statements of one dump, in order, with dump_pct 25.
var bufferPoolDumpStatements = []string{
	"set global innodb_buffer_pool_dump_pct = 100",
	"set global innodb_buffer_pool_dump_now = on",
	"set global innodb_buffer_pool_dump_pct = 25",
}

// bufferPoolFake answers the buffer pool queries of a tablet manager.
type bufferPoolFake struct {
	mu       sync.Mutex
	statuses []string
	reads    int
	// tablespacesErr, when set, fails the tablespace read.
	tablespacesErr error
	// pathErr, when set, fails the path read.
	pathErr error

	tm       *TabletManager
	daemon   *mysqlctl.FakeMysqlDaemon
	pagePath string
	spaces   int
}

// newBufferPoolFake builds a tablet manager whose MySQL reports dump_pct 25,
// the scripted dump statuses (the last one repeats), and spaces tablespaces
// with IDs in descending order. Its page file holds content.
func newBufferPoolFake(
	t *testing.T, spaces int, content []byte, statuses ...string,
) *bufferPoolFake {
	t.Helper()
	ts := memorytopo.NewServer(t.Context(), "cell1")
	t.Cleanup(ts.Close)
	tm := newTestTM(t, ts, 1, "ks", "0", nil)
	t.Cleanup(tm.Stop)

	dir := t.TempDir()
	f := &bufferPoolFake{
		statuses: statuses,
		tm:       tm,
		daemon:   tm.MysqlDaemon.(*mysqlctl.FakeMysqlDaemon),
		pagePath: filepath.Join(dir, "ib_buffer_pool"),
		spaces:   spaces,
	}
	require.NoError(t, os.WriteFile(f.pagePath, content, 0o600))
	f.daemon.FetchSuperQueryCallback = func(query string) (*sqltypes.Result, error) {
		return f.fetch(dir, query)
	}
	return f
}

func (f *bufferPoolFake) fetch(dir, query string) (*sqltypes.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	row := func(values ...sqltypes.Value) (*sqltypes.Result, error) {
		return &sqltypes.Result{Rows: [][]sqltypes.Value{values}}, nil
	}
	switch {
	case strings.Contains(query, "Innodb_buffer_pool_dump_status"):
		i := min(f.reads, len(f.statuses)-1)
		f.reads++
		return row(sqltypes.NewVarChar(f.statuses[i]))
	case strings.Contains(query, "innodb_buffer_pool_dump_pct"):
		return row(sqltypes.NewInt64(25))
	case strings.Contains(query, "innodb_data_home_dir"):
		if f.pathErr != nil {
			return nil, f.pathErr
		}
		return row(
			sqltypes.NewVarChar(dir), sqltypes.NewVarChar("/unused"),
			sqltypes.NewVarChar("ib_buffer_pool"),
		)
	case strings.Contains(query, "innodb_tablespaces"):
		if f.tablespacesErr != nil {
			return nil, f.tablespacesErr
		}
		res := &sqltypes.Result{}
		for i := f.spaces; i > 0; i-- {
			res.Rows = append(res.Rows, []sqltypes.Value{
				sqltypes.NewUint32(uint32(i)), sqltypes.NewVarChar("ks/t" + strconv.Itoa(i)),
			})
		}
		return res, nil
	}
	return nil, errors.New("unexpected query: " + query)
}

func TestSendBufferPoolPages(t *testing.T) {
	// The extra 5 bytes make the last chunk a short one.
	fileContent := append(bytes.Repeat([]byte("7,12345\n"), 3<<20/8), []byte("1,23\n")...)
	req := &tabletmanagerdatapb.SendBufferPoolPagesRequest{}

	t.Run("streams tablespaces sorted, then the file in chunks", func(t *testing.T) {
		f := newBufferPoolFake(t, 1500, fileContent, bufferPoolDumpScript...)
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements

		var msgs []*tabletmanagerdatapb.SendBufferPoolPagesResponse
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(m *tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				msgs = append(msgs, m.CloneVT())
				return nil
			})
		require.NoError(t, err)
		require.Len(t, msgs, 2+4)
		require.Len(t, msgs[0].Tablespaces, 1000)
		require.Len(t, msgs[1].Tablespaces, 500)
		var ids []uint32
		for _, m := range msgs[:2] {
			assert.Empty(t, m.Pages)
			for _, ts := range m.Tablespaces {
				ids = append(ids, ts.Id)
				assert.Equal(t, "ks/t"+strconv.Itoa(int(ts.Id)), ts.Name)
			}
		}
		assert.IsIncreasing(t, ids)
		var pages []byte
		for _, m := range msgs[2:] {
			assert.Empty(t, m.Tablespaces)
			assert.LessOrEqual(t, len(m.Pages), 1<<20)
			pages = append(pages, m.Pages...)
		}
		assert.Equal(t, fileContent, pages)
		assert.Equal(t, len(f.daemon.ExpectedExecuteSuperQueryList),
			f.daemon.ExpectedExecuteSuperQueryCurrent)
	})

	t.Run("a send error on tablespaces stops the stream", func(t *testing.T) {
		f := newBufferPoolFake(t, 1500, fileContent, bufferPoolDumpScript...)
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements
		sendErr := errors.New("tablespaces send failed")
		calls := 0
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				calls++
				return sendErr
			})
		require.ErrorIs(t, err, sendErr)
		assert.Equal(t, 1, calls)
	})

	t.Run("a send error on pages stops the stream", func(t *testing.T) {
		f := newBufferPoolFake(t, 1, fileContent, bufferPoolDumpScript...)
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements
		sendErr := errors.New("pages send failed")
		var pageCalls int
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(m *tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				if len(m.Pages) == 0 {
					return nil
				}
				pageCalls++
				return sendErr
			})
		require.ErrorIs(t, err, sendErr)
		assert.Equal(t, 1, pageCalls)
	})

	t.Run("a failed dump sends nothing and restores dump_pct", func(t *testing.T) {
		f := newBufferPoolFake(t, 1, fileContent, bufferPoolDumpNotStarted, "boom")
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				t.Error("send must not be called")
				return nil
			})
		require.ErrorContains(t, err, "dumping the buffer pool")
		assert.Equal(t, len(bufferPoolDumpStatements), f.daemon.ExpectedExecuteSuperQueryCurrent)
	})

	t.Run("a tablespace read error sends nothing", func(t *testing.T) {
		f := newBufferPoolFake(t, 1, fileContent, bufferPoolDumpScript...)
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements
		f.tablespacesErr = errors.New("no tablespaces")
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				t.Error("send must not be called")
				return nil
			})
		require.ErrorContains(t, err, "no tablespaces")
	})

	t.Run("an empty file sends only tablespaces", func(t *testing.T) {
		f := newBufferPoolFake(t, 2, nil, bufferPoolDumpScript...)
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements
		var msgs int
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(m *tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				msgs++
				assert.Empty(t, m.Pages)
				return nil
			})
		require.NoError(t, err)
		assert.Equal(t, 1, msgs)
	})

	t.Run("a path read error sends nothing", func(t *testing.T) {
		f := newBufferPoolFake(t, 1, fileContent, bufferPoolDumpScript...)
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements
		f.pathErr = errors.New("no path")
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				t.Error("send must not be called")
				return nil
			})
		require.ErrorContains(t, err, "no path")
	})

	t.Run("a missing file is a failed precondition", func(t *testing.T) {
		f := newBufferPoolFake(t, 1, fileContent, bufferPoolDumpScript...)
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements
		require.NoError(t, os.Remove(f.pagePath))
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				t.Error("send must not be called")
				return nil
			})
		require.ErrorContains(t, err, f.pagePath)
		assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	})

	t.Run("a file read error is returned", func(t *testing.T) {
		f := newBufferPoolFake(t, 1, fileContent, bufferPoolDumpScript...)
		f.daemon.ExpectedExecuteSuperQueryList = bufferPoolDumpStatements
		// A directory opens but cannot be read.
		require.NoError(t, os.Remove(f.pagePath))
		require.NoError(t, os.Mkdir(f.pagePath, 0o700))
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(m *tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				assert.Empty(t, m.Pages)
				return nil
			})
		require.ErrorContains(t, err, "reading the buffer pool file")
	})

	t.Run("a file longer than its size fails", func(t *testing.T) {
		calls := 0
		err := sendBufferPoolFile(zeroReader{}, 0,
			func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				calls++
				return nil
			})
		require.ErrorContains(t, err, "longer than its size")
		assert.Equal(t, 2, calls)
	})

	t.Run("a wait for the dump slot honors the context", func(t *testing.T) {
		f := newBufferPoolFake(t, 1, []byte("1,2\n"), bufferPoolDumpNotStarted)
		// Another call holds the dump slot.
		require.NoError(t, f.tm.bufferPoolDumpSem.Acquire(t.Context(), 1))
		t.Cleanup(func() { f.tm.bufferPoolDumpSem.Release(1) })

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		err := f.tm.SendBufferPoolPages(ctx, req,
			func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				t.Error("send must not be called")
				return nil
			})
		// vterrors.Wrap gives a plain context error the code UNKNOWN, so check the text.
		require.ErrorContains(t, err, "context deadline exceeded")
		assert.Zero(t, f.daemon.ExpectedExecuteSuperQueryCurrent)
		assert.Zero(t, f.reads)
	})
}

// zeroReader never ends.
type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { return len(p), nil }

func TestSendBufferPoolPagesSerializesDumps(t *testing.T) {
	// The second dump starts from the first one's completion, and each dump
	// stays in progress for two polls.
	f := newBufferPoolFake(t, 1, []byte("1,2\n"),
		bufferPoolDumpNotStarted, bufferPoolDumpInProgress, bufferPoolDumpInProgress,
		bufferPoolDumpCompletedA, bufferPoolDumpCompletedA, bufferPoolDumpInProgress,
		bufferPoolDumpInProgress, bufferPoolDumpCompletedB,
	)
	// The fake compares each statement to this list, so a mix of the two dumps
	// makes a call fail.
	f.daemon.ExpectedExecuteSuperQueryList = slices.Concat(
		bufferPoolDumpStatements, bufferPoolDumpStatements,
	)

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		wg.Go(func() {
			errs[i] = f.tm.SendBufferPoolPages(t.Context(),
				&tabletmanagerdatapb.SendBufferPoolPagesRequest{},
				func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error { return nil })
		})
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	assert.Equal(t, 6, f.daemon.ExpectedExecuteSuperQueryCurrent)
}
