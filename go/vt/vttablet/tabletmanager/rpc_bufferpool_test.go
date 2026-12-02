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
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/reparenttestutil"
	"vitess.io/vitess/go/vt/vttablet/tabletservermock"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	vttimepb "vitess.io/vitess/go/vt/proto/vttime"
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
	// names, when set, are the tablespaces instead of the generated ones.
	names map[uint32]string
	// homeDir, when set, is innodb_data_home_dir instead of the page file's directory.
	homeDir string
	// poolPages is the buffer pool size in pages.
	poolPages uint64
	// loadStatus is Innodb_buffer_pool_load_status.
	loadStatus string
	// loadStatusErr, when set, fails the load status read.
	loadStatusErr error
	// loadReads counts the load status reads by the status they were answered
	// with, or by the error's text for a failed read.
	loadReads map[string]int
	// dumpAtShutdown and loadAtStartup answer the reads of their variables.
	dumpAtShutdown, loadAtStartup *sqltypes.Result
	// queryErrs fails each query that contains one of its keys.
	queryErrs map[string]error
	// down makes "select 1" fail, as a mysqld that is down does.
	down bool
	// onQuery, when set, runs before each query is answered. Set it before a job starts.
	onQuery func(query string)

	tm       *TabletManager
	factory  *memorytopo.Factory
	daemon   *mysqlctl.FakeMysqlDaemon
	pagePath string
	spaces   int
}

// newBufferPoolFake builds a tablet manager whose MySQL reports dump_pct 25,
// the scripted dump statuses (the last one repeats), and spaces tablespaces
// with IDs from 1. Its page file holds content.
func newBufferPoolFake(
	t *testing.T, spaces int, content []byte, statuses ...string,
) *bufferPoolFake {
	t.Helper()
	ts, factory := memorytopo.NewServerAndFactory(t.Context(), "cell1")
	t.Cleanup(ts.Close)
	tm := newTestTM(t, ts, 1, "ks", "0", nil)
	t.Cleanup(tm.Stop)

	dir := t.TempDir()
	f := &bufferPoolFake{
		statuses: statuses,
		tm:       tm,
		factory:  factory,
		daemon:   tm.MysqlDaemon.(*mysqlctl.FakeMysqlDaemon),
		pagePath: filepath.Join(dir, "ib_buffer_pool"),
		spaces:   spaces,
	}
	require.NoError(t, os.WriteFile(f.pagePath, content, 0o600))
	f.daemon.FetchSuperQueryCallback = func(query string) (*sqltypes.Result, error) {
		if f.onQuery != nil {
			f.onQuery(query)
		}
		return f.fetch(dir, query)
	}
	return f
}

// setLoadStatus changes Innodb_buffer_pool_load_status while a job may read it.
func (f *bufferPoolFake) setLoadStatus(status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loadStatus = status
}

// setLoadStatusErr changes whether the load status read fails while a job
// may read it.
func (f *bufferPoolFake) setLoadStatusErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loadStatusErr = err
}

// loadReadsOf returns how many load status reads were answered with status,
// or failed with an error whose text is status.
func (f *bufferPoolFake) loadReadsOf(status string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loadReads[status]
}

// setDown changes whether "select 1" fails while a job may run it.
func (f *bufferPoolFake) setDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
}

func (f *bufferPoolFake) fetch(dir, query string) (*sqltypes.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	row := func(values ...sqltypes.Value) (*sqltypes.Result, error) {
		return &sqltypes.Result{Rows: [][]sqltypes.Value{values}}, nil
	}
	for key, err := range f.queryErrs {
		if strings.Contains(query, key) {
			return nil, err
		}
	}
	switch {
	case query == bufferPoolProbeQuery:
		if f.down {
			return nil, errors.New("mysqld is down")
		}
		return row(sqltypes.NewInt64(1))
	case strings.Contains(query, "innodb_buffer_pool_dump_at_shutdown"):
		return f.dumpAtShutdown, nil
	case strings.Contains(query, "innodb_buffer_pool_load_at_startup"):
		return f.loadAtStartup, nil
	case strings.Contains(query, "Innodb_buffer_pool_dump_status"):
		i := min(f.reads, len(f.statuses)-1)
		f.reads++
		return row(sqltypes.NewVarChar(f.statuses[i]))
	case strings.Contains(query, "innodb_buffer_pool_dump_pct"):
		return row(sqltypes.NewInt64(25))
	case strings.Contains(query, "Innodb_buffer_pool_load_status"):
		if f.loadReads == nil {
			f.loadReads = make(map[string]int)
		}
		if f.loadStatusErr != nil {
			f.loadReads[f.loadStatusErr.Error()]++
			return nil, f.loadStatusErr
		}
		f.loadReads[f.loadStatus]++
		return row(sqltypes.NewVarChar(f.loadStatus))
	case strings.Contains(query, "innodb_buffer_pool_size"):
		return row(sqltypes.NewUint64(f.poolPages))
	case strings.Contains(query, "innodb_data_home_dir"):
		if f.pathErr != nil {
			return nil, f.pathErr
		}
		home := dir
		if f.homeDir != "" {
			home = f.homeDir
		}
		return row(
			sqltypes.NewVarChar(home), sqltypes.NewVarChar("/unused"),
			sqltypes.NewVarChar("ib_buffer_pool"),
		)
	case strings.Contains(query, "innodb_tablespaces"):
		if f.tablespacesErr != nil {
			return nil, f.tablespacesErr
		}
		return f.tablespacesPage(query)
	}
	return nil, errors.New("unexpected query: " + query)
}

// tablespacesPage answers a page of the tablespace read: the tablespaces whose
// IDs are from the query's first one on, in ID order, at most its limit.
func (f *bufferPoolFake) tablespacesPage(query string) (*sqltypes.Result, error) {
	_, page, _ := strings.Cut(query, "where space >= ")
	var from uint64
	var limit int
	if _, err := fmt.Sscanf(page, "%d order by space limit %d", &from, &limit); err != nil {
		return nil, fmt.Errorf("unexpected tablespace query %q: %w", query, err)
	}
	spaces := maps.Clone(f.names)
	if spaces == nil {
		spaces = make(map[uint32]string, f.spaces)
	}
	for i := 1; i <= f.spaces; i++ {
		spaces[uint32(i)] = "ks/t" + strconv.Itoa(i)
	}
	res := &sqltypes.Result{}
	for _, id := range slices.Sorted(maps.Keys(spaces)) {
		if len(res.Rows) == limit {
			break
		}
		if uint64(id) < from {
			continue
		}
		res.Rows = append(res.Rows, []sqltypes.Value{
			sqltypes.NewUint32(id), sqltypes.NewVarChar(spaces[id]),
		})
	}
	return res, nil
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

	t.Run("a buffer pool job refuses the dump before it reads anything", func(t *testing.T) {
		f := newBufferPoolFake(t, 1, fileContent, bufferPoolDumpScript...)
		f.tm.mutex.Lock()
		f.tm._bufferPoolLoad = &bufferPoolLoad{phase: bufferPoolPhaseRestarting}
		f.tm.mutex.Unlock()
		err := f.tm.SendBufferPoolPages(t.Context(), req,
			func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error {
				t.Error("send must not be called")
				return nil
			})
		require.ErrorContains(t, err, "a buffer pool job is running")
		assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
		assert.Zero(t, f.daemon.ExpectedExecuteSuperQueryCurrent)
		assert.Zero(t, f.reads)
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

const (
	bufferPoolLoadNotStarted = "Loading of buffer pool not started"
	bufferPoolLoadHalf       = "Loaded 10/20 pages"
)

// The job phases, by shorter names.
const (
	bufferPoolPhaseNone       = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_NONE
	bufferPoolPhaseFetching   = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING
	bufferPoolPhaseRestarting = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING
	bufferPoolPhaseLoading    = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_LOADING
	bufferPoolPhaseComplete   = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_COMPLETE
	bufferPoolPhaseFailed     = tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FAILED
)

// bufferPoolTMC is a tablet manager client whose primary streams scripted
// buffer pool messages and reports a scripted FullStatus. Set its fields
// before a job starts.
type bufferPoolTMC struct {
	tmclient.TabletManagerClient

	// msgs are the stream's messages, in order.
	msgs []*tabletmanagerdatapb.SendBufferPoolPagesResponse
	// sendErr, when set, fails the SendBufferPoolPages call.
	sendErr error
	// recvErr, when set, ends the stream after msgs instead of io.EOF.
	recvErr error
	// block, when set, holds the first Recv until it is closed.
	block chan struct{}
	// hang makes Recv wait for the stream's context to end after msgs.
	hang bool
	// fullStatus is the primary's FullStatus; nil fails the call.
	fullStatus *replicationdatapb.FullStatus
	// replicaAcks, when set, reports whether the replica acks. While it does
	// not, FullStatus counts one semi-sync replica fewer than fullStatus, as
	// the primary does once the replica's old receiver is gone.
	replicaAcks func() bool
	// onFullStatus, when set, runs at the start of each FullStatus call.
	onFullStatus func()
	// beforeEOF, when set, runs once per stream, before the stream ends.
	beforeEOF func()
	// primaryStatusErr, when set, fails PrimaryStatus.
	primaryStatusErr error

	sendCalls   atomic.Int32
	statusCalls atomic.Int32

	mu sync.Mutex
	// streamCtx is the context of the last SendBufferPoolPages call.
	streamCtx context.Context
	// statusCtx and statusAlias are the context and tablet of the last FullStatus call.
	statusCtx   context.Context
	statusAlias *topodatapb.TabletAlias
}

func (c *bufferPoolTMC) SendBufferPoolPages(
	ctx context.Context, _ *topodatapb.Tablet, _ *tabletmanagerdatapb.SendBufferPoolPagesRequest,
) (tmclient.BufferPoolPagesStream, error) {
	c.sendCalls.Add(1)
	c.mu.Lock()
	c.streamCtx = ctx
	c.mu.Unlock()
	if c.sendErr != nil {
		return nil, c.sendErr
	}
	return &bufferPoolTestStream{ctx: ctx, tmc: c}, nil
}

func (c *bufferPoolTMC) FullStatus(
	ctx context.Context, tablet *topodatapb.Tablet,
) (*replicationdatapb.FullStatus, error) {
	c.statusCalls.Add(1)
	c.mu.Lock()
	c.statusCtx, c.statusAlias = ctx, tablet.Alias
	c.mu.Unlock()
	if c.onFullStatus != nil {
		c.onFullStatus()
	}
	if c.fullStatus == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "primary is unreachable")
	}
	status := c.fullStatus.CloneVT()
	if c.replicaAcks != nil && !c.replicaAcks() && status.SemiSyncPrimaryClients > 0 {
		status.SemiSyncPrimaryClients--
	}
	return status, nil
}

// PrimaryStatus answers the errant GTID check of a repoint.
func (c *bufferPoolTMC) PrimaryStatus(
	context.Context, *topodatapb.Tablet,
) (*replicationdatapb.PrimaryStatus, error) {
	if c.primaryStatusErr != nil {
		return nil, c.primaryStatusErr
	}
	return &replicationdatapb.PrimaryStatus{ServerUuid: serverUUID}, nil
}

func (c *bufferPoolTMC) lastStreamCtx() context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streamCtx
}

func (c *bufferPoolTMC) lastStatusCall() (context.Context, *topodatapb.TabletAlias) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statusCtx, c.statusAlias
}

// bufferPoolTestStream replays the scripted stream of a bufferPoolTMC.
type bufferPoolTestStream struct {
	ctx  context.Context
	tmc  *bufferPoolTMC
	next int
	// ended is whether beforeEOF ran.
	ended bool
}

func (s *bufferPoolTestStream) Recv() (*tabletmanagerdatapb.SendBufferPoolPagesResponse, error) {
	if s.next == 0 && s.tmc.block != nil {
		select {
		case <-s.tmc.block:
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		}
	}
	if s.next < len(s.tmc.msgs) {
		s.next++
		return s.tmc.msgs[s.next-1], nil
	}
	if s.tmc.hang {
		<-s.ctx.Done()
		return nil, s.ctx.Err()
	}
	if s.tmc.recvErr != nil {
		return nil, s.tmc.recvErr
	}
	if s.tmc.beforeEOF != nil && !s.ended {
		s.ended = true
		s.tmc.beforeEOF()
	}
	return nil, io.EOF
}

func bufferPoolSpacesMsg(id uint32, name string) *tabletmanagerdatapb.SendBufferPoolPagesResponse {
	return &tabletmanagerdatapb.SendBufferPoolPagesResponse{
		Tablespaces: []*tabletmanagerdatapb.BufferPoolTablespace{{Id: id, Name: name}},
	}
}

func bufferPoolPagesMsg(pages string) *tabletmanagerdatapb.SendBufferPoolPagesResponse {
	return &tabletmanagerdatapb.SendBufferPoolPagesResponse{Pages: []byte(pages)}
}

// bufferPoolOrderedDaemon logs, in one order, the statements that a buffer
// pool job runs through ExecuteSuperQuery and the shutdowns and starts of
// mysqld. Replication statements go to the fake's list only.
type bufferPoolOrderedDaemon struct {
	*mysqlctl.FakeMysqlDaemon
	// shutdown, when set, runs instead of the fake's shutdown.
	shutdown func() error
	// staleAck makes the receiver report that it acks, as one does until it
	// restarts after semi-sync is turned off.
	staleAck bool
	// registers makes the receiver ack only if semi-sync was on when it last
	// started, as MySQL's does: it registers with the primary as a semi-sync
	// replica as it connects. Set it with modelRegistration. The tests'
	// repoints keep the source address, so only the starts and stops of
	// replication, of the receiver and of mysqld change it.
	registers bool
	// ackStatusErr, when set, fails the read of whether the receiver acks.
	ackStatusErr error

	mu     sync.Mutex
	events []string
	// stopTimeout and stopDeadline are the last shutdown's timeout and
	// context deadline.
	stopTimeout  time.Duration
	stopDeadline time.Time
	// registered is whether the receiver acks, when registers is set.
	registered bool
	// connecting makes a running receiver report that it is still
	// connecting, until it stops or starts again.
	connecting bool
}

// modelRegistration makes the receiver ack only if semi-sync was on when it
// last started. It acks at first if replication runs with semi-sync on. Call
// it before a job starts.
func (d *bufferPoolOrderedDaemon) modelRegistration() {
	d.registers = true
	d.register(d.Replicating && d.SemiSyncReplicaEnabled)
}

// register sets whether the receiver acks, after it stopped or started, which
// ends any connecting.
func (d *bufferPoolOrderedDaemon) register(acks bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.registered = acks
	d.connecting = false
}

// setConnecting makes a running receiver report that it is still connecting,
// until it stops or starts again.
func (d *bufferPoolOrderedDaemon) setConnecting() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.connecting = true
}

func (d *bufferPoolOrderedDaemon) ReplicationStatus(
	ctx context.Context,
) (replication.ReplicationStatus, error) {
	status, err := d.FakeMysqlDaemon.ReplicationStatus(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.connecting && status.IOState == replication.ReplicationStateRunning {
		status.IOState = replication.ReplicationStateConnecting
	}
	return status, err
}

// acking reports whether the receiver acks, when registers is set.
func (d *bufferPoolOrderedDaemon) acking() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.registered
}

func (d *bufferPoolOrderedDaemon) record(event string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.events = append(d.events, event)
}

// eventLog returns the events so far.
func (d *bufferPoolOrderedDaemon) eventLog() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.events)
}

func (d *bufferPoolOrderedDaemon) ExecuteSuperQuery(ctx context.Context, query string) error {
	d.record(query)
	return d.FakeMysqlDaemon.ExecuteSuperQuery(ctx, query)
}

func (d *bufferPoolOrderedDaemon) Shutdown(
	ctx context.Context, cnf *mysqlctl.Mycnf, wait bool, timeout time.Duration,
) error {
	d.record("Shutdown")
	deadline, _ := ctx.Deadline()
	d.mu.Lock()
	d.stopTimeout, d.stopDeadline = timeout, deadline
	d.mu.Unlock()
	if d.shutdown != nil {
		return d.shutdown()
	}
	if err := d.FakeMysqlDaemon.Shutdown(ctx, cnf, wait, timeout); err != nil {
		return err
	}
	// mysqld starts with replication stopped, so only the repoint after the
	// restart starts it.
	d.Replicating = false
	d.register(false)
	return nil
}

func (d *bufferPoolOrderedDaemon) Start(
	ctx context.Context, cnf *mysqlctl.Mycnf, args ...string,
) error {
	d.record("Start")
	return d.FakeMysqlDaemon.Start(ctx, cnf, args...)
}

func (d *bufferPoolOrderedDaemon) SemiSyncReplicationStatus(ctx context.Context) (bool, error) {
	if d.ackStatusErr != nil {
		return false, d.ackStatusErr
	}
	if d.staleAck {
		return true, nil
	}
	if d.registers {
		return d.acking(), nil
	}
	return d.FakeMysqlDaemon.SemiSyncReplicationStatus(ctx)
}

func (d *bufferPoolOrderedDaemon) StartReplication(
	ctx context.Context, env map[string]string,
) error {
	if err := d.FakeMysqlDaemon.StartReplication(ctx, env); err != nil {
		return err
	}
	d.register(d.SemiSyncReplicaEnabled)
	return nil
}

func (d *bufferPoolOrderedDaemon) StopReplication(
	ctx context.Context, env map[string]string,
) error {
	if err := d.FakeMysqlDaemon.StopReplication(ctx, env); err != nil {
		return err
	}
	d.register(false)
	return nil
}

func (d *bufferPoolOrderedDaemon) RestartReplicationReceiver(
	ctx context.Context, env map[string]string,
) error {
	if err := d.FakeMysqlDaemon.RestartReplicationReceiver(ctx, env); err != nil {
		return err
	}
	d.register(d.SemiSyncReplicaEnabled)
	return nil
}

const bufferPoolLoadCompleted = "Buffer pool(s) load completed at 261201 10:00:02"

// bufferPoolSwitch is the result of reading a boolean variable.
func bufferPoolSwitch(value int64) *sqltypes.Result {
	return &sqltypes.Result{Rows: [][]sqltypes.Value{{sqltypes.NewInt64(value)}}}
}

// bufferPoolRestartStatements are the statements of a warm-up that loads the
// primary's pages: the prepare step, the repoint after the restart, and the
// return's repoint.
var bufferPoolRestartStatements = []string{
	bufferPoolDumpAtShutdownOff, "STOP REPLICA", "START REPLICA", "STOP REPLICA", "START REPLICA",
}

// bufferPoolReturnStatements are the statements of the return's repoint alone.
var bufferPoolReturnStatements = []string{"STOP REPLICA", "START REPLICA"}

// bufferPoolReceiverRestart are the statements of a restart of the
// replication receiver.
var bufferPoolReceiverRestart = []string{"STOP REPLICA IO_THREAD", "START REPLICA IO_THREAD"}

// bufferPoolReplica is a replicating REPLICA tablet manager with a Mycnf that
// acks semi-sync writes, in a keyspace with the semi_sync durability policy.
// Its MySQL has the tablespace vt_ks/t with ID 50 and a pool of 100 pages,
// dumps at shutdown and loads at startup, and reports a completed load. Its
// shard primary is in topo, has one acker to spare, counts the replica among
// its semi-sync replicas only while it acks, and streams the tablespace
// vt_ks/t with ID 5 and its pages 1 and 2, split across two chunks. Its fakes
// expect the statements of one warm-up.
type bufferPoolReplica struct {
	*bufferPoolFake
	tmc     *bufferPoolTMC
	primary *topodatapb.Tablet
	ordered *bufferPoolOrderedDaemon
}

func newBufferPoolReplica(t *testing.T) *bufferPoolReplica {
	t.Helper()
	f := newBufferPoolFake(t, 0, nil)
	f.names = map[uint32]string{50: "vt_ks/t"}
	f.poolPages = 100
	f.loadStatus = bufferPoolLoadCompleted
	f.dumpAtShutdown, f.loadAtStartup = bufferPoolSwitch(1), bufferPoolSwitch(1)
	f.tm.Cnf = &mysqlctl.Mycnf{}
	f.daemon.SemiSyncReplicaEnabled = true
	f.daemon.Replicating = true
	f.daemon.CurrentSourceHost, f.daemon.CurrentSourcePort = "primary-host", 3306
	f.daemon.ExpectedExecuteSuperQueryList = slices.Clone(bufferPoolRestartStatements)
	ordered := &bufferPoolOrderedDaemon{FakeMysqlDaemon: f.daemon}
	f.tm.MysqlDaemon = ordered
	tmc := &bufferPoolTMC{
		TabletManagerClient: f.tm.tmc,
		msgs: []*tabletmanagerdatapb.SendBufferPoolPagesResponse{
			bufferPoolSpacesMsg(5, "vt_ks/t"), bufferPoolPagesMsg("5,1\n5,"),
			bufferPoolPagesMsg("2\n"),
		},
		fullStatus: &replicationdatapb.FullStatus{
			SemiSyncPrimaryEnabled:      true,
			SemiSyncPrimaryClients:      2,
			SemiSyncWaitForReplicaCount: 1,
		},
		replicaAcks: func() bool { return f.daemon.SemiSyncReplicaEnabled },
	}
	f.tm.tmc = tmc

	primary := newTestTablet(t, 2, "ks", "0", nil)
	primary.Type = topodatapb.TabletType_PRIMARY
	primary.MysqlHostname, primary.MysqlPort = "primary-host", 3306
	ts := f.tm.TopoServer
	require.NoError(t, ts.CreateTablet(t.Context(), primary))
	_, err := ts.UpdateShardFields(t.Context(), "ks", "0", func(si *topo.ShardInfo) error {
		si.PrimaryAlias = primary.Alias
		return nil
	})
	require.NoError(t, err)
	reparenttestutil.SetKeyspaceDurability(t.Context(), t, ts, "ks", policy.DurabilitySemiSync)
	return &bufferPoolReplica{bufferPoolFake: f, tmc: tmc, primary: primary, ordered: ordered}
}

// modelRegistration makes the receiver ack only if semi-sync was on when it
// last started, and the primary count the replica only while its receiver
// acks. Call it before a job starts.
func (r *bufferPoolReplica) modelRegistration() {
	r.ordered.modelRegistration()
	r.tmc.replicaAcks = r.ordered.acking
}

// cancellable gives the replica's jobs a context that the returned function
// cancels, as a vttablet shutdown does.
func (r *bufferPoolReplica) cancellable(t *testing.T) context.CancelFunc {
	t.Helper()
	// The keyspace rebuild reads tm.BatchCtx, so it ends before the write.
	r.tm.stopRebuildKeyspace()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	r.tm.BatchCtx = ctx
	return cancel
}

// shardLocked reports whether the shard lock of the replica is held, by
// trying to take it and releasing it if that works.
func (r *bufferPoolReplica) shardLocked(t *testing.T) bool {
	_, unlock, err := r.tm.TopoServer.TryLockShard(t.Context(), "ks", "0", "probe")
	if err != nil {
		return true
	}
	var unlockErr error
	unlock(&unlockErr)
	assert.NoError(t, unlockErr)
	return false
}

// setBufferPoolTestWait sets wait to d for the test. Call it before a job
// starts.
func setBufferPoolTestWait(t *testing.T, wait *time.Duration, d time.Duration) {
	t.Helper()
	old := *wait
	*wait = d
	t.Cleanup(func() { *wait = old })
}

// waitBufferPoolPhase waits until the job is in phase.
func waitBufferPoolPhase(
	t *testing.T, tm *TabletManager,
	phase tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_Phase,
) {
	t.Helper()
	require.Eventually(t, func() bool {
		tm.mutex.Lock()
		defer tm.mutex.Unlock()
		return tm._bufferPoolLoad != nil && tm._bufferPoolLoad.phase == phase
	}, 30*time.Second, time.Millisecond)
}

// bufferPoolJobErr returns the error of the latest job, with its code, which
// the status does not carry.
func bufferPoolJobErr(t *testing.T, tm *TabletManager) error {
	t.Helper()
	tm.mutex.Lock()
	defer tm.mutex.Unlock()
	require.NotNil(t, tm._bufferPoolLoad)
	return tm._bufferPoolLoad.err
}

// assertBufferPoolLockFree checks that the job released tm.lock.
func assertBufferPoolLockFree(t *testing.T, tm *TabletManager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, tm.lock(ctx), "tm.lock is held")
	tm.unlock()
}

// waitBufferPoolJob waits until the job ends, and returns its status.
func waitBufferPoolJob(
	t *testing.T, tm *TabletManager,
) *tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse {
	t.Helper()
	req := &tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{}
	require.Eventually(t, func() bool {
		st, err := tm.GetBufferPoolPageLoadStatus(t.Context(), req)
		if err != nil {
			return false
		}
		return st.Phase == bufferPoolPhaseComplete || st.Phase == bufferPoolPhaseFailed
	}, 30*time.Second, 10*time.Millisecond)
	st, err := tm.GetBufferPoolPageLoadStatus(t.Context(), req)
	require.NoError(t, err)
	return st
}

func TestLoadBufferPoolPagesFromPrimaryRefuses(t *testing.T) {
	setPrimary := func(t *testing.T, r *bufferPoolReplica, alias *topodatapb.TabletAlias) {
		_, err := r.tm.TopoServer.UpdateShardFields(t.Context(), "ks", "0",
			func(si *topo.ShardInfo) error {
				si.PrimaryAlias = alias
				return nil
			})
		require.NoError(t, err)
	}
	ackers := func(clients uint32) func(*testing.T, *bufferPoolReplica) {
		return func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.fullStatus = &replicationdatapb.FullStatus{
				SemiSyncPrimaryEnabled:      true,
				SemiSyncPrimaryClients:      clients,
				SemiSyncWaitForReplicaCount: 1,
			}
		}
	}
	// Every case starts from a tablet that passes all the checks, so each
	// refusal comes from the check its case breaks.
	cases := []struct {
		name  string
		setup func(t *testing.T, r *bufferPoolReplica)
		// want is in the error, whose code is code, or FAILED_PRECONDITION when unset.
		want string
		code vtrpcpb.Code
		// asksPrimary is whether the check calls the primary's FullStatus.
		asksPrimary bool
	}{{
		name: "rdonly",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			err := r.tm.ChangeType(t.Context(), topodatapb.TabletType_RDONLY, false)
			require.NoError(t, err)
		},
		want: "tablet type RDONLY",
	}, {
		name:  "no mycnf",
		setup: func(_ *testing.T, r *bufferPoolReplica) { r.tm.Cnf = nil },
		want:  "my.cnf",
	}, {
		name: "unmanaged",
		setup: func(t *testing.T, _ *bufferPoolReplica) {
			old := mysqlctl.DisableActiveReparents
			mysqlctl.DisableActiveReparents = true
			t.Cleanup(func() { mysqlctl.DisableActiveReparents = old })
		},
		want: "unmanaged",
	}, {
		name: "backup running",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tm.mutex.Lock()
			defer r.tm.mutex.Unlock()
			r.tm._isBackupRunning = true
		},
		want: "a backup is running",
	}, {
		name: "replication init pending",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tm.tmState.mu.Lock()
			defer r.tm.tmState.mu.Unlock()
			r.tm.tmState.pendingReplicationInit = 1
		},
		want: "replication initialization",
	}, {
		name: "shard unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.factory.AddOperationError(memorytopo.Get, "keyspaces/ks/shards/0/Shard",
				errors.New("topo is down"))
		},
		want: "topo is down",
		code: vtrpcpb.Code_UNKNOWN,
	}, {
		name:  "no shard primary",
		setup: func(t *testing.T, r *bufferPoolReplica) { setPrimary(t, r, nil) },
		want:  "has no primary",
	}, {
		name: "primary is this tablet",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setPrimary(t, r, r.tm.tabletAlias)
		},
		want: "is the shard primary",
	}, {
		name: "primary record missing",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setPrimary(t, r, &topodatapb.TabletAlias{Cell: "cell1", Uid: 99})
		},
		want: "cell1-0000000099",
		code: vtrpcpb.Code_UNKNOWN,
	}, {
		name: "semi-sync state unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.daemon.ReadSemiSyncEnabledError = errors.New("no semi-sync variables")
		},
		want: "no semi-sync variables",
		code: vtrpcpb.Code_UNKNOWN,
	}, {
		name:        "primary unreachable",
		setup:       func(_ *testing.T, r *bufferPoolReplica) { r.tmc.fullStatus = nil },
		want:        "primary is unreachable",
		code:        vtrpcpb.Code_UNAVAILABLE,
		asksPrimary: true,
	}, {
		name:        "only acker",
		setup:       ackers(1),
		want:        "waits for 1",
		asksPrimary: true,
	}, {
		name:        "acker not connected",
		setup:       ackers(0),
		want:        "waits for 1",
		asksPrimary: true,
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newBufferPoolReplica(t)
			c.setup(t, r)
			_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
				&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
			require.ErrorContains(t, err, c.want)
			code := c.code
			if code == vtrpcpb.Code_OK {
				code = vtrpcpb.Code_FAILED_PRECONDITION
			}
			assert.Equal(t, code, vterrors.Code(err))
			assert.Zero(t, r.tmc.sendCalls.Load())
			var statusCalls int32
			if c.asksPrimary {
				statusCalls = 1
			}
			assert.Equal(t, statusCalls, r.tmc.statusCalls.Load())
			st, err := r.tm.GetBufferPoolPageLoadStatus(t.Context(),
				&tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{})
			require.NoError(t, err)
			assert.Equal(t, bufferPoolPhaseNone, st.Phase)
		})
	}
}

func TestLoadBufferPoolPagesFromPrimaryAllowsSpareAcker(t *testing.T) {
	cases := []struct {
		name string
		// acks is whether this tablet acks semi-sync writes.
		acks   bool
		status *replicationdatapb.FullStatus
		// calls are the FullStatus calls to the primary.
		calls int32
	}{{
		// The RPC's check, the job's under the locks, and the job's count after
		// the drain, which has fallen.
		name: "another acker is connected",
		acks: true,
		status: &replicationdatapb.FullStatus{
			SemiSyncPrimaryEnabled:      true,
			SemiSyncPrimaryClients:      2,
			SemiSyncWaitForReplicaCount: 1,
		},
		calls: 3,
	}, {
		// Nothing waits for the count to fall.
		name: "the primary does not wait for acks",
		acks: true,
		status: &replicationdatapb.FullStatus{
			SemiSyncPrimaryClients:      0,
			SemiSyncWaitForReplicaCount: 1,
		},
		calls: 2,
	}, {
		// A nil status would fail the call, so the primary must not be asked.
		name: "this tablet does not ack",
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newBufferPoolReplica(t)
			r.daemon.SemiSyncReplicaEnabled = c.acks
			r.tmc.fullStatus = c.status
			_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
				&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
			require.NoError(t, err)
			assert.Equal(t, bufferPoolPhaseComplete, waitBufferPoolJob(t, r.tm).Phase)
			assert.Equal(t, c.calls, r.tmc.statusCalls.Load())
			if !c.acks {
				return
			}
			ctx, alias := r.tmc.lastStatusCall()
			assert.True(t, topoproto.TabletAliasEqual(r.primary.Alias, alias),
				"FullStatus went to %v, not the primary", alias)
			// The checks bound the call to the primary.
			_, ok := ctx.Deadline()
			assert.True(t, ok, "FullStatus has no deadline")
		})
	}
}

func TestLoadBufferPoolPagesFromPrimaryFetch(t *testing.T) {
	req := &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{}

	t.Run("translates the primary's pages into the dump file", func(t *testing.T) {
		r := newBufferPoolReplica(t)
		start := time.Now()
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, bufferPoolPhaseComplete, waitBufferPoolJob(t, r.tm).Phase)

		got, err := os.ReadFile(r.pagePath)
		require.NoError(t, err)
		assert.Equal(t, "50,1\n50,2\n", string(got))

		// The fetch deadline covers the stream, and the fetch releases it.
		ctx := r.tmc.lastStreamCtx()
		deadline, ok := ctx.Deadline()
		require.True(t, ok, "the stream has no deadline")
		assert.WithinDuration(t, start.Add(bufferPoolFetchTimeout), deadline, time.Minute)
		assert.ErrorIs(t, ctx.Err(), context.Canceled)
	})

	t.Run("stops at the pool size and releases the stream", func(t *testing.T) {
		r := newBufferPoolReplica(t)
		r.poolPages = 1
		// The stream waits for its context after the pages, so the job ends
		// only if the fetch stops reading at the pool size.
		r.tmc.hang = true
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, bufferPoolPhaseComplete, waitBufferPoolJob(t, r.tm).Phase)

		got, err := os.ReadFile(r.pagePath)
		require.NoError(t, err)
		assert.Equal(t, "50,1\n", string(got))
		assert.ErrorIs(t, r.tmc.lastStreamCtx().Err(), context.Canceled)
	})
}

func TestLoadBufferPoolPagesFromPrimaryFetchFailures(t *testing.T) {
	unimplemented := vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED,
		"unknown method SendBufferPoolPages for service tabletmanagerservice.TabletManager")
	cases := []struct {
		name  string
		setup func(t *testing.T, r *bufferPoolReplica)
		want  string
		// sends is the number of streams: none when this tablet fails first.
		sends int32
	}{{
		name:  "the primary does not implement the stream",
		setup: func(_ *testing.T, r *bufferPoolReplica) { r.tmc.sendErr = unimplemented },
		want:  "unknown method SendBufferPoolPages",
		sends: 1,
	}, {
		name: "the stream fails before the pages",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.msgs = r.tmc.msgs[:1]
			r.tmc.recvErr = unimplemented
		},
		want:  "unknown method SendBufferPoolPages",
		sends: 1,
	}, {
		name: "the stream fails during the pages",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.msgs = r.tmc.msgs[:2]
			r.tmc.recvErr = vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "connection reset")
		},
		want:  "connection reset",
		sends: 1,
	}, {
		name: "the primary has no pages",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.msgs = r.tmc.msgs[:1]
		},
		want:  "no pages",
		sends: 1,
	}, {
		name: "no page translates",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.msgs = []*tabletmanagerdatapb.SendBufferPoolPagesResponse{
				bufferPoolSpacesMsg(6, "vt_ks/other"), bufferPoolPagesMsg("6,1\n"),
			}
		},
		want:  "no pages",
		sends: 1,
	}, {
		name: "tablespaces arrive after pages",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.msgs = append(r.tmc.msgs, bufferPoolSpacesMsg(6, "vt_ks/u"))
		},
		want:  "tablespaces after pages",
		sends: 1,
	}, {
		name:  "this tablet's path is unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) { r.pathErr = errors.New("no path") },
		want:  "no path",
	}, {
		name: "this tablet's tablespaces are unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tablespacesErr = errors.New("no tablespaces")
		},
		want: "no tablespaces",
	}, {
		name:  "this tablet's pool size is unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) { r.poolPages = 0 },
		want:  "zero pages",
	}, {
		name: "the incoming file cannot be created",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			r.homeDir = filepath.Join(t.TempDir(), "missing")
		},
		want: "missing",
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newBufferPoolReplica(t)
			c.setup(t, r)
			_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
				&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
			require.NoError(t, err)
			st := waitBufferPoolJob(t, r.tm)
			assert.Equal(t, bufferPoolPhaseFailed, st.Phase)
			assert.Contains(t, st.Error, c.want)
			assert.NotNil(t, st.FinishedAt)
			assert.Equal(t, c.sends, r.tmc.sendCalls.Load())
			// The replica is untouched.
			assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
			assert.True(t, r.daemon.Running)
			_, err = os.Stat(r.pagePath + bufferPoolIncomingSuffix)
			assert.ErrorIs(t, err, fs.ErrNotExist)
		})
	}
}

func TestLoadBufferPoolPagesFromPrimaryAlreadyRunning(t *testing.T) {
	req := &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{}
	statusReq := &tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{}
	r := newBufferPoolReplica(t)
	// Two jobs run.
	r.daemon.ExpectedExecuteSuperQueryList = slices.Concat(
		bufferPoolRestartStatements, bufferPoolRestartStatements,
	)
	r.tmc.block = make(chan struct{})
	_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(), req)
	require.NoError(t, err)
	// The first job waits in its stream.
	require.Eventually(t, func() bool { return r.tmc.sendCalls.Load() == 1 },
		30*time.Second, time.Millisecond)

	_, err = r.tm.LoadBufferPoolPagesFromPrimary(t.Context(), req)
	require.ErrorContains(t, err, "already running")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	st, err := r.tm.GetBufferPoolPageLoadStatus(t.Context(), statusReq)
	require.NoError(t, err)
	assert.Equal(t, bufferPoolPhaseFetching, st.Phase)

	close(r.tmc.block)
	assert.Equal(t, bufferPoolPhaseComplete, waitBufferPoolJob(t, r.tm).Phase)
	assert.Equal(t, int32(1), r.tmc.sendCalls.Load())

	// A job that ended does not hold off the next one.
	_, err = r.tm.LoadBufferPoolPagesFromPrimary(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, bufferPoolPhaseComplete, waitBufferPoolJob(t, r.tm).Phase)
	assert.Equal(t, int32(2), r.tmc.sendCalls.Load())
	require.NoError(t, r.daemon.CheckSuperQueryList())
}

func TestLoadBufferPoolPagesFromPrimary(t *testing.T) {
	statusReq := &tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{}

	t.Run("restarts mysqld and loads the pages while drained", func(t *testing.T) {
		setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
		r := newBufferPoolReplica(t)
		r.loadStatus = bufferPoolLoadNotStarted
		start := time.Now()
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
			&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{
				MysqlShutdownTimeout: &vttimepb.Duration{Seconds: 7},
			})
		require.NoError(t, err)
		waitBufferPoolPhase(t, r.tm, bufferPoolPhaseLoading)
		// A load that has not started yet is waited for.
		require.Eventually(t, func() bool {
			return r.loadReadsOf(bufferPoolLoadNotStarted) >= 2
		}, 30*time.Second, time.Millisecond)
		r.setLoadStatus(bufferPoolLoadHalf)

		// The job writes the fakes before it enters LOADING, and only reads
		// them while it loads.
		st, err := r.tm.GetBufferPoolPageLoadStatus(t.Context(), statusReq)
		require.NoError(t, err)
		assert.Equal(t, bufferPoolPhaseLoading, st.Phase)
		assert.Equal(t, uint64(10), st.PagesLoaded)
		assert.Equal(t, topodatapb.TabletType_DRAINED, r.tm.Tablet().Type)
		assert.True(t, r.daemon.Replicating, "replication runs during the load")
		assert.False(t, r.daemon.SemiSyncReplicaEnabled, "a loading tablet acks")
		assertBufferPoolLockFree(t, r.tm)
		assert.Equal(t, []string{bufferPoolDumpAtShutdownOff, "Shutdown", "Start"},
			r.ordered.eventLog())

		r.setLoadStatus(bufferPoolLoadCompleted)
		st = waitBufferPoolJob(t, r.tm)
		assert.Equal(t, bufferPoolPhaseComplete, st.Phase)
		assert.Empty(t, st.Error)
		require.NotNil(t, st.StartedAt)
		require.NotNil(t, st.FinishedAt)
		assert.False(t, protoutil.TimeFromProto(st.StartedAt).Before(start.Truncate(time.Second)))
		assert.False(t, protoutil.TimeFromProto(st.FinishedAt).Before(
			protoutil.TimeFromProto(st.StartedAt)))

		got, err := os.ReadFile(r.pagePath)
		require.NoError(t, err)
		assert.Equal(t, "50,1\n50,2\n", string(got))
		_, err = os.Stat(r.pagePath + bufferPoolIncomingSuffix)
		require.ErrorIs(t, err, fs.ErrNotExist)
		require.NoError(t, r.daemon.CheckSuperQueryList())

		assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
		assert.True(t, r.daemon.Running)
		assert.True(t, r.daemon.Replicating)
		assert.True(t, r.daemon.SemiSyncReplicaEnabled, "semi_sync makes a REPLICA ack")
		// The shutdown gets the request's timeout, and a context with a margin.
		r.ordered.mu.Lock()
		defer r.ordered.mu.Unlock()
		assert.Equal(t, 7*time.Second, r.ordered.stopTimeout)
		assert.WithinDuration(t, start.Add(7*time.Second+bufferPoolShutdownMargin),
			r.ordered.stopDeadline, 30*time.Second)
	})

	t.Run("starts the load when mysqld does not load at startup", func(t *testing.T) {
		r := newBufferPoolReplica(t)
		r.loadAtStartup = bufferPoolSwitch(0)
		r.daemon.ExpectedExecuteSuperQueryList = slices.Insert(
			slices.Clone(bufferPoolRestartStatements), 1, bufferPoolLoadNow)
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
			&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
		require.NoError(t, err)
		assert.Equal(t, bufferPoolPhaseComplete, waitBufferPoolJob(t, r.tm).Phase)
		require.NoError(t, r.daemon.CheckSuperQueryList())
		assert.Equal(t,
			[]string{bufferPoolDumpAtShutdownOff, "Shutdown", "Start", bufferPoolLoadNow},
			r.ordered.eventLog())
	})

	t.Run("leaves stopped replication stopped", func(t *testing.T) {
		// A wait for the count to fall would fail at once.
		setBufferPoolTestWait(t, &bufferPoolAckerDropWait, 100*time.Millisecond)
		r := newBufferPoolReplica(t)
		r.daemon.Replicating = false
		// The stopped receiver does not ack, though semi-sync is on, so the
		// primary does not count it among its two other ackers, and the acks
		// coming back must not restart it.
		r.modelRegistration()
		r.tmc.fullStatus.SemiSyncPrimaryClients = 3
		// Neither the repoint after the restart nor the return's starts it.
		r.daemon.ExpectedExecuteSuperQueryList = bufferPoolRestartStatements[:1]
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
			&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
		require.NoError(t, err)
		st := waitBufferPoolJob(t, r.tm)
		assert.Equal(t, bufferPoolPhaseComplete, st.Phase, st.Error)
		require.NoError(t, r.daemon.CheckSuperQueryList())
		assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
		assert.False(t, r.daemon.Replicating)
		assert.True(t, r.daemon.SemiSyncReplicaEnabled)
		// The RPC's check and the re-check; the drain does not wait for the count.
		assert.Equal(t, int32(2), r.tmc.statusCalls.Load())
	})

	// Semi-sync is on, but the primary counts only the two other ackers.
	for _, c := range []struct {
		name  string
		setup func(r *bufferPoolReplica)
		// statements are the replica's statements in order.
		statements []string
	}{{
		// MySQL reports that the receiver acks as soon as it starts with
		// semi-sync on, before it connects. The drain restarts it, as it acks.
		name:       "does not wait for the count of a receiver that is connecting",
		setup:      func(r *bufferPoolReplica) { r.ordered.setConnecting() },
		statements: slices.Concat(bufferPoolReceiverRestart, bufferPoolRestartStatements),
	}, {
		name:       "does not wait for the count of a receiver that started without semi-sync",
		setup:      func(r *bufferPoolReplica) { r.ordered.register(false) },
		statements: bufferPoolRestartStatements,
	}} {
		t.Run(c.name, func(t *testing.T) {
			// A wait for the count to fall would fail at once.
			setBufferPoolTestWait(t, &bufferPoolAckerDropWait, 100*time.Millisecond)
			r := newBufferPoolReplica(t)
			r.ordered.modelRegistration()
			c.setup(r)
			r.tmc.replicaAcks = nil
			// The return restarts the receiver to ack again.
			r.daemon.ExpectedExecuteSuperQueryList = slices.Concat(c.statements,
				bufferPoolReceiverRestart)
			_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
				&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
			require.NoError(t, err)
			st := waitBufferPoolJob(t, r.tm)
			assert.Equal(t, bufferPoolPhaseComplete, st.Phase, st.Error)
			require.NoError(t, r.daemon.CheckSuperQueryList())
			assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
			assert.True(t, r.ordered.acking(), "the receiver acks")
			// The RPC's check and the re-check; the drain does not wait for the
			// count.
			assert.Equal(t, int32(2), r.tmc.statusCalls.Load())
		})
	}

	t.Run("retries the return's locks after a topo error", func(t *testing.T) {
		setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
		setBufferPoolTestWait(t, &bufferPoolLockRetryDelay, 10*time.Millisecond)
		r := newBufferPoolReplica(t)
		r.loadStatus = bufferPoolLoadHalf
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
			&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
		require.NoError(t, err)
		waitBufferPoolPhase(t, r.tm, bufferPoolPhaseLoading)

		locks := func() int64 { return r.factory.GetCallStats().Counts()["Lock"] }
		before := locks()
		r.factory.SetError(errors.New("topo is down"))
		t.Cleanup(func() { r.factory.SetError(nil) })
		r.setLoadStatus(bufferPoolLoadCompleted)
		// At least two attempts fail before the topo answers again.
		require.Eventually(t, func() bool { return locks() >= before+2 },
			30*time.Second, time.Millisecond)
		r.factory.SetError(nil)

		st := waitBufferPoolJob(t, r.tm)
		assert.Equal(t, bufferPoolPhaseComplete, st.Phase, st.Error)
		require.NoError(t, r.daemon.CheckSuperQueryList())
		assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
		assert.True(t, r.daemon.SemiSyncReplicaEnabled)
	})

	t.Run("retries a load status that cannot be read", func(t *testing.T) {
		setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
		r := newBufferPoolReplica(t)
		failed := errors.New("injected failure")
		r.loadStatusErr = failed
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
			&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
		require.NoError(t, err)
		waitBufferPoolPhase(t, r.tm, bufferPoolPhaseLoading)
		require.Eventually(t, func() bool { return r.loadReadsOf(failed.Error()) >= 2 },
			30*time.Second, time.Millisecond)
		r.setLoadStatusErr(nil)
		assert.Equal(t, bufferPoolPhaseComplete, waitBufferPoolJob(t, r.tm).Phase)
		require.NoError(t, r.daemon.CheckSuperQueryList())
		assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
	})
}

func TestBufferPoolRestartHoldsShardLock(t *testing.T) {
	t.Run("through the drain and the return's repoint", func(t *testing.T) {
		setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
		r := newBufferPoolReplica(t)
		r.loadStatus = bufferPoolLoadHalf
		// The return's type change reads the denied tables, which shows
		// whether it holds the shard lock.
		r.tm.tmState.mu.Lock()
		r.tm.tmState.deniedTables[topodatapb.TabletType_REPLICA] = []string{"t"}
		r.tm.tmState.mu.Unlock()
		// Each records whether the shard lock was held when it ran.
		type semiSyncCall struct {
			locked     bool
			tabletType topodatapb.TabletType
			acks       bool
		}
		var mu sync.Mutex
		var atStatus, atSchema []bool
		var atSemiSync []semiSyncCall
		var atPrepare bool
		r.tmc.onFullStatus = func() {
			locked := r.shardLocked(t)
			mu.Lock()
			defer mu.Unlock()
			atStatus = append(atStatus, locked)
		}
		r.daemon.SetSemiSyncEnabledFunc = func(_, acks bool) error {
			call := semiSyncCall{r.shardLocked(t), r.tm.Tablet().Type, acks}
			mu.Lock()
			defer mu.Unlock()
			atSemiSync = append(atSemiSync, call)
			return nil
		}
		r.daemon.SchemaFunc = func() (*tabletmanagerdatapb.SchemaDefinition, error) {
			locked := r.shardLocked(t)
			mu.Lock()
			defer mu.Unlock()
			atSchema = append(atSchema, locked)
			return &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{Name: "t"}},
			}, nil
		}
		r.onQuery = func(query string) {
			if strings.Contains(query, "dump_at_shutdown") {
				locked := r.shardLocked(t)
				mu.Lock()
				defer mu.Unlock()
				atPrepare = locked
			}
		}
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
			&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
		require.NoError(t, err)
		waitBufferPoolPhase(t, r.tm, bufferPoolPhaseLoading)
		assert.False(t, r.shardLocked(t), "the shard is locked during the load")
		r.setLoadStatus(bufferPoolLoadCompleted)
		assert.Equal(t, bufferPoolPhaseComplete, waitBufferPoolJob(t, r.tm).Phase)

		mu.Lock()
		defer mu.Unlock()
		// The RPC's check runs without the lock; the re-check, and the count
		// after the drain, under it.
		assert.Equal(t, []bool{false, true, true}, atStatus)
		replica, drained := topodatapb.TabletType_REPLICA, topodatapb.TabletType_DRAINED
		assert.Equal(t, []semiSyncCall{
			// The drain's revoke runs under the lock.
			{locked: true, tabletType: replica},
			// The repoint after the restart doesn't.
			{locked: false, tabletType: drained},
			// The return's repoint does, before the type changes back.
			{locked: true, tabletType: drained},
			// The acks resume after the type change, without the lock.
			{locked: false, tabletType: replica, acks: true},
		}, atSemiSync)
		// The return's type change runs without the lock.
		assert.Equal(t, []bool{false}, atSchema)
		assert.False(t, atPrepare, "the shard is locked after the drain")
	})

	t.Run("not while the return waits for the action lock", func(t *testing.T) {
		setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
		setBufferPoolTestWait(t, &bufferPoolShardLockWait, 50*time.Millisecond)
		setBufferPoolTestWait(t, &bufferPoolLockRetryDelay, 10*time.Millisecond)
		r := newBufferPoolReplica(t)
		r.loadStatus = bufferPoolLoadHalf
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
			&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
		require.NoError(t, err)
		waitBufferPoolPhase(t, r.tm, bufferPoolPhaseLoading)

		require.NoError(t, r.tm.lock(t.Context()))
		locks := func() int64 { return r.factory.GetCallStats().Counts()["Lock"] }
		before := locks()
		r.setLoadStatus(bufferPoolLoadCompleted)
		// The return tries again after an attempt outlasts its wait for
		// tm.lock, and lets go of the shard lock in between.
		require.Eventually(t, func() bool { return locks() >= before+2 },
			30*time.Second, time.Millisecond)
		require.Eventually(t, func() bool { return !r.shardLocked(t) },
			30*time.Second, time.Millisecond, "the return kept the shard lock")
		r.tm.unlock()

		st := waitBufferPoolJob(t, r.tm)
		assert.Equal(t, bufferPoolPhaseComplete, st.Phase, st.Error)
		require.NoError(t, r.daemon.CheckSuperQueryList())
		assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
		assert.True(t, r.daemon.SemiSyncReplicaEnabled)
	})

	t.Run("a lost shard lock fails the job", func(t *testing.T) {
		r := newBufferPoolReplica(t)
		ts := r.tm.TopoServer
		var lost atomic.Bool
		// Deleting the shard during the drain drops its lock, as an expired
		// lease does, so the release fails.
		r.daemon.SetSemiSyncEnabledFunc = func(_, _ bool) error {
			if lost.Swap(true) {
				return nil
			}
			ctx := t.Context()
			assert.NoError(t, ts.DeleteShard(ctx, "ks", "0"))
			assert.NoError(t, ts.CreateShard(ctx, "ks", "0"))
			_, err := ts.UpdateShardFields(ctx, "ks", "0", func(si *topo.ShardInfo) error {
				si.PrimaryAlias = r.primary.Alias
				return nil
			})
			assert.NoError(t, err)
			return nil
		}
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(),
			&tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{})
		require.NoError(t, err)
		st := waitBufferPoolJob(t, r.tm)
		assert.Equal(t, bufferPoolPhaseFailed, st.Phase)
		assert.Contains(t, st.Error, "releasing the lock of shard ks/0")
		// The job finished its work.
		require.NoError(t, r.daemon.CheckSuperQueryList())
		assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
		assert.True(t, r.daemon.SemiSyncReplicaEnabled)
	})
}

// bufferPoolFailure is a warm-up job that fails.
type bufferPoolFailure struct {
	name string
	// setup, when set, changes the replica before the job starts.
	setup func(t *testing.T, r *bufferPoolReplica)
	// whileLoading, when set, runs once the job is LOADING.
	whileLoading func(t *testing.T, r *bufferPoolReplica)
	// after, when set, runs once the job has ended.
	after func(t *testing.T, r *bufferPoolReplica)
	// req is the request, or an empty one when nil.
	req *tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest
	// want is in the job's error, whose code is code when set.
	want string
	code vtrpcpb.Code
	// tabletType, when set, is the type the job leaves, instead of the test's.
	tabletType topodatapb.TabletType
	// statements are the replica's statements in order, and events its ordered log.
	statements, events []string
}

// runBufferPoolFailures runs each case, and checks that its job failed as it
// says and left the tablet tabletType, with no fetched file and tm.lock free.
// check, when set, checks the rest.
func runBufferPoolFailures(
	t *testing.T, cases []bufferPoolFailure, tabletType topodatapb.TabletType,
	check func(t *testing.T, r *bufferPoolReplica),
) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newBufferPoolReplica(t)
			r.daemon.ExpectedExecuteSuperQueryList = c.statements
			if c.setup != nil {
				c.setup(t, r)
			}
			req := c.req
			if req == nil {
				req = &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{}
			}
			_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(), req)
			require.NoError(t, err)
			if c.whileLoading != nil {
				waitBufferPoolPhase(t, r.tm, bufferPoolPhaseLoading)
				c.whileLoading(t, r)
			}
			st := waitBufferPoolJob(t, r.tm)
			if c.after != nil {
				c.after(t, r)
			}
			assert.Equal(t, bufferPoolPhaseFailed, st.Phase)
			assert.Contains(t, st.Error, c.want)
			if c.code != vtrpcpb.Code_OK {
				assert.Equal(t, c.code, vterrors.Code(bufferPoolJobErr(t, r.tm)))
			}
			want := tabletType
			if c.tabletType != topodatapb.TabletType_UNKNOWN {
				want = c.tabletType
			}
			assert.Equal(t, want, r.tm.Tablet().Type)
			require.NoError(t, r.daemon.CheckSuperQueryList())
			assert.Equal(t, c.events, r.ordered.eventLog())
			_, err = os.Stat(r.pagePath + bufferPoolIncomingSuffix)
			require.ErrorIs(t, err, fs.ErrNotExist)
			assertBufferPoolLockFree(t, r.tm)
			if check != nil {
				check(t, r)
			}
		})
	}
}

func TestLoadBufferPoolPagesFromPrimaryFailsBeforeDrain(t *testing.T) {
	failed := errors.New("injected failure")
	holdShardLock := func(t *testing.T, r *bufferPoolReplica) {
		setBufferPoolTestWait(t, &bufferPoolShardLockWait, 50*time.Millisecond)
		_, unlock, err := r.tm.TopoServer.LockShard(t.Context(), "ks", "0", "reparent")
		require.NoError(t, err)
		t.Cleanup(func() {
			var unlockErr error
			unlock(&unlockErr)
			assert.NoError(t, unlockErr)
		})
	}
	holdActionLock := func(t *testing.T, r *bufferPoolReplica) {
		setBufferPoolTestWait(t, &bufferPoolShardLockWait, 50*time.Millisecond)
		require.NoError(t, r.tm.lock(t.Context()))
	}
	runBufferPoolFailures(t, []bufferPoolFailure{{
		name: "the shard primary changed during the fetch",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			ts := r.tm.TopoServer
			other := newTestTablet(t, 3, "ks", "0", nil)
			other.Type = topodatapb.TabletType_PRIMARY
			require.NoError(t, ts.CreateTablet(t.Context(), other))
			r.tmc.beforeEOF = func() {
				_, err := ts.UpdateShardFields(t.Context(), "ks", "0",
					func(si *topo.ShardInfo) error {
						si.PrimaryAlias = other.Alias
						return nil
					})
				assert.NoError(t, err)
			}
		},
		want: "the shard primary changed from cell1-0000000002 to cell1-0000000003",
		code: vtrpcpb.Code_FAILED_PRECONDITION,
	}, {
		name: "the tablet type changed during the fetch",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			r.tmc.beforeEOF = func() {
				assert.NoError(t, r.tm.ChangeType(t.Context(), topodatapb.TabletType_RDONLY, false))
			}
		},
		want:       "tablet type RDONLY",
		code:       vtrpcpb.Code_FAILED_PRECONDITION,
		tabletType: topodatapb.TabletType_RDONLY,
	}, {
		name: "the other acker left during the fetch",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.beforeEOF = func() { r.tmc.fullStatus.SemiSyncPrimaryClients = 1 }
		},
		want: "waits for 1",
		code: vtrpcpb.Code_FAILED_PRECONDITION,
	}, {
		name: "the primary is unreachable at the re-check",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.beforeEOF = func() { r.tmc.fullStatus = nil }
		},
		want: "primary is unreachable",
		code: vtrpcpb.Code_FAILED_PRECONDITION,
	}, {
		name:  "the shard lock is held",
		setup: holdShardLock,
		want:  "locking shard ks/0",
	}, {
		name:  "the action lock is held",
		setup: holdActionLock,
		after: func(t *testing.T, r *bufferPoolReplica) {
			assert.False(t, r.shardLocked(t), "the job kept the shard lock")
			r.tm.unlock()
		},
		want: "waiting for the action lock",
	}, {
		name: "the replication status is unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.daemon.ReplicationStatusError = failed
		},
		want: failed.Error(),
	}, {
		name: "whether the receiver acks is unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.ordered.ackStatusErr = failed
		},
		want: "reading whether the replication receiver acks: " + failed.Error(),
	}, {
		name: "the shard lock is lost before the drain",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.factory.AddOperationError(memorytopo.CheckLock, "keyspaces/ks/shards/0$", failed)
		},
		want: failed.Error(),
		code: vtrpcpb.Code_FAILED_PRECONDITION,
	}}, topodatapb.TabletType_REPLICA, func(t *testing.T, r *bufferPoolReplica) {
		assert.True(t, r.daemon.Running)
		got, err := os.ReadFile(r.pagePath)
		require.NoError(t, err)
		assert.Empty(t, got, "the dump file changed")
	})
}

func TestLoadBufferPoolPagesFromPrimaryDrainFails(t *testing.T) {
	failed := errors.New("injected failure")
	runBufferPoolFailures(t, []bufferPoolFailure{{
		// The receiver acks until it restarts, so the drain restarts it after
		// turning semi-sync off.
		name: "revoking the acks fails after turning them off",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.ordered.staleAck = true
			r.daemon.RestartReplicationReceiverError = failed
		},
		want:       failed.Error(),
		statements: bufferPoolReturnStatements,
	}, {
		name: "the primary still counts the tablet after the drain",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setBufferPoolTestWait(t, &bufferPoolAckerDropWait, 100*time.Millisecond)
			r.tmc.replicaAcks = nil
		},
		want: "primary cell1-0000000002 did not count fewer than 2 semi-sync replicas within " +
			"100ms after the drain; last count: 2, last read error: none",
		code:       vtrpcpb.Code_DEADLINE_EXCEEDED,
		statements: bufferPoolReturnStatements,
	}, {
		name: "the primary becomes unreachable after the drain",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			// Long enough for a second count, which fails.
			setBufferPoolTestWait(t, &bufferPoolAckerDropWait, 2*bufferPoolAckerDropPoll+
				bufferPoolAckerDropPoll/2)
			r.tmc.replicaAcks = nil
			// The RPC's check, the re-check and the first count reach it.
			r.tmc.onFullStatus = func() {
				if r.tmc.statusCalls.Load() > 3 {
					r.tmc.fullStatus = nil
				}
			}
		},
		want:       "after the drain; last count: 2, last read error: primary is unreachable",
		code:       vtrpcpb.Code_DEADLINE_EXCEEDED,
		statements: bufferPoolReturnStatements,
	}, {
		name: "vttablet shuts down while the drain waits for the count",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			cancel := r.cancellable(t)
			r.tmc.replicaAcks = nil
			r.tmc.onFullStatus = func() {
				if r.tmc.statusCalls.Load() > 2 {
					cancel()
				}
			}
		},
		want: "waiting for primary cell1-0000000002 to count fewer than 2 semi-sync replicas: " +
			"context canceled",
		statements: bufferPoolReturnStatements,
	}, {
		name: "publishing DRAINED fails",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tm.QueryServiceControl.(*tabletservermock.Controller).SetServingTypeError = failed
		},
		want:       "changing the tablet type back to REPLICA",
		statements: bufferPoolReturnStatements,
	}}, topodatapb.TabletType_REPLICA, func(t *testing.T, r *bufferPoolReplica) {
		assert.True(t, r.daemon.Running)
		assert.True(t, r.daemon.SemiSyncReplicaEnabled, "the return did not restore the acks")
	})
}

func TestLoadBufferPoolPagesFromPrimaryFailsBeforeShutdown(t *testing.T) {
	failed := errors.New("injected failure")
	shutdownFails := func(_ *testing.T, r *bufferPoolReplica) {
		r.ordered.shutdown = func() error { return failed }
	}
	undone := []string{
		bufferPoolDumpAtShutdownOff, bufferPoolDumpAtShutdownOn,
		"STOP REPLICA", "START REPLICA",
	}
	runBufferPoolFailures(t, []bufferPoolFailure{{
		name: "vttablet shuts down after the drain",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			cancel := r.cancellable(t)
			// A shutdown that took the job's context would end at once.
			r.daemon.ShutdownTime = time.Millisecond
			r.onQuery = func(query string) {
				if strings.Contains(query, "dump_at_shutdown") {
					cancel()
				}
			}
		},
		want:       "context canceled",
		statements: undone,
		events:     []string{bufferPoolDumpAtShutdownOff, bufferPoolDumpAtShutdownOn},
	}, {
		name: "dump_at_shutdown is unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.queryErrs = map[string]error{"dump_at_shutdown": failed}
		},
		want:       failed.Error(),
		statements: bufferPoolReturnStatements,
	}, {
		name: "dump_at_shutdown has no row",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.dumpAtShutdown = &sqltypes.Result{}
		},
		want:       "unexpected result shape",
		statements: bufferPoolReturnStatements,
	}, {
		name: "dump_at_shutdown is not a boolean",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.dumpAtShutdown = bufferPoolSwitch(2)
		},
		want:       "reading the result",
		statements: bufferPoolReturnStatements,
	}, {
		name: "turning off dump_at_shutdown fails",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.daemon.ExecuteSuperQueryErrorMap = map[string]error{
				bufferPoolDumpAtShutdownOff: failed,
			}
		},
		want:       failed.Error(),
		statements: undone[1:],
		events:     []string{bufferPoolDumpAtShutdownOff, bufferPoolDumpAtShutdownOn},
	}, {
		name: "the dump file cannot be replaced",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			// A file cannot be moved over a directory that holds a file.
			require.NoError(t, os.Remove(r.pagePath))
			require.NoError(t, os.Mkdir(r.pagePath, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(r.pagePath, "x"), nil, 0o600))
		},
		want:       "moving",
		statements: undone,
		events:     []string{bufferPoolDumpAtShutdownOff, bufferPoolDumpAtShutdownOn},
	}, {
		name:       "the shutdown fails while mysqld answers",
		setup:      shutdownFails,
		want:       failed.Error(),
		statements: undone,
		events: []string{
			bufferPoolDumpAtShutdownOff, "Shutdown",
			bufferPoolDumpAtShutdownOn,
		},
	}, {
		name: "the shutdown fails while mysqld answers, and dump_at_shutdown was off",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			shutdownFails(t, r)
			r.dumpAtShutdown = bufferPoolSwitch(0)
		},
		want:       failed.Error(),
		statements: bufferPoolRestartStatements[:3],
		events:     []string{bufferPoolDumpAtShutdownOff, "Shutdown"},
	}}, topodatapb.TabletType_REPLICA, func(t *testing.T, r *bufferPoolReplica) {
		assert.True(t, r.daemon.Running)
		assert.True(t, r.daemon.Replicating)
		assert.True(t, r.daemon.SemiSyncReplicaEnabled)
	})
}

func TestLoadBufferPoolPagesFromPrimaryStaysDrained(t *testing.T) {
	failed := errors.New("injected failure")
	runBufferPoolFailures(t, []bufferPoolFailure{{
		name: "the shutdown fails and mysqld does not answer",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			// The shutdown started, then timed out.
			r.ordered.shutdown = func() error {
				r.daemon.Running = false
				r.setDown(true)
				return failed
			}
		},
		want:       "may be going down; the tablet stays DRAINED",
		statements: bufferPoolRestartStatements[:1],
		events:     []string{bufferPoolDumpAtShutdownOff, "Shutdown"},
	}, {
		name: "mysqld does not start",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setBufferPoolTestWait(t, &bufferPoolStartTimeout, 50*time.Millisecond)
			r.daemon.StartupTime = time.Minute
		},
		want:       "the tablet stays DRAINED",
		statements: bufferPoolRestartStatements[:1],
		events:     []string{bufferPoolDumpAtShutdownOff, "Shutdown", "Start"},
	}, {
		name: "the action lock is not free after the load",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
			setBufferPoolTestWait(t, &bufferPoolReturnLockWait, 50*time.Millisecond)
			r.loadStatus = bufferPoolLoadHalf
		},
		whileLoading: func(t *testing.T, r *bufferPoolReplica) {
			require.NoError(t, r.tm.lock(t.Context()))
			defer r.tm.unlock()
			r.setLoadStatus(bufferPoolLoadCompleted)
			waitBufferPoolJob(t, r.tm)
			assert.False(t, r.shardLocked(t), "the job kept the shard lock")
		},
		want:       "change its type back to REPLICA by hand: waiting for the action lock",
		code:       vtrpcpb.Code_DEADLINE_EXCEEDED,
		statements: bufferPoolRestartStatements[:3],
		events:     []string{bufferPoolDumpAtShutdownOff, "Shutdown", "Start"},
	}, {
		name: "the shard lock is not free after the load",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
			setBufferPoolTestWait(t, &bufferPoolReturnLockWait, 50*time.Millisecond)
			r.loadStatus = bufferPoolLoadHalf
		},
		whileLoading: func(t *testing.T, r *bufferPoolReplica) {
			_, unlock, err := r.tm.TopoServer.LockShard(t.Context(), "ks", "0", "reparent")
			require.NoError(t, err)
			r.setLoadStatus(bufferPoolLoadCompleted)
			waitBufferPoolJob(t, r.tm)
			var unlockErr error
			unlock(&unlockErr)
			require.NoError(t, unlockErr)
		},
		want:       "change its type back to REPLICA by hand: locking shard ks/0",
		statements: bufferPoolRestartStatements[:3],
		events:     []string{bufferPoolDumpAtShutdownOff, "Shutdown", "Start"},
	}}, topodatapb.TabletType_DRAINED, func(t *testing.T, r *bufferPoolReplica) {
		assert.False(t, r.daemon.SemiSyncReplicaEnabled, "a DRAINED tablet acks")
	})
}

// bufferPoolAcksOff checks that the returned tablet does not ack.
func bufferPoolAcksOff(t *testing.T, r *bufferPoolReplica) {
	assert.False(t, r.daemon.SemiSyncReplicaEnabled, "the tablet acks")
}

func TestLoadBufferPoolPagesFromPrimaryFailsAfterRestart(t *testing.T) {
	failed := errors.New("injected failure")
	restarted := []string{bufferPoolDumpAtShutdownOff, "Shutdown", "Start"}
	// atAcksOn makes inject run when the return turns the acks back on, after
	// the receiver of the acker, which acks only if it registered, restarted
	// for the drain and the repoints.
	atAcksOn := func(inject func(r *bufferPoolReplica)) func(*testing.T, *bufferPoolReplica) {
		return func(_ *testing.T, r *bufferPoolReplica) {
			r.modelRegistration()
			r.daemon.SetSemiSyncEnabledFunc = func(_, acks bool) error {
				if acks {
					inject(r)
				}
				return nil
			}
		}
	}
	registered := slices.Concat(bufferPoolReceiverRestart, bufferPoolRestartStatements)
	runBufferPoolFailures(t, []bufferPoolFailure{{
		name: "the replication status is unreadable when the acks come back",
		setup: atAcksOn(func(r *bufferPoolReplica) {
			r.daemon.ReplicationStatusError = failed
		}),
		want:       "reading the replication status: " + failed.Error(),
		statements: registered,
		events:     restarted,
	}, {
		name: "whether the receiver acks is unreadable",
		setup: atAcksOn(func(r *bufferPoolReplica) {
			r.ordered.ackStatusErr = failed
		}),
		want:       "reading whether the replication receiver acks: " + failed.Error(),
		statements: registered,
		events:     restarted,
	}, {
		name: "the receiver does not restart",
		setup: atAcksOn(func(r *bufferPoolReplica) {
			r.daemon.RestartReplicationReceiverError = failed
		}),
		want:       "restarting the replication receiver: " + failed.Error(),
		statements: registered,
		events:     restarted,
	}, {
		name: "the flavor cannot restart the receiver, and replication does not stop",
		setup: atAcksOn(func(r *bufferPoolReplica) {
			r.daemon.RestartReplicationReceiverError = mysqlctl.ErrReceiverRestartUnsupported
			r.daemon.StopReplicationError = failed
		}),
		want:       "stopping replication: " + failed.Error(),
		statements: registered,
		events:     restarted,
	}, {
		name: "the flavor cannot restart the receiver, and replication does not start",
		setup: atAcksOn(func(r *bufferPoolReplica) {
			r.daemon.RestartReplicationReceiverError = mysqlctl.ErrReceiverRestartUnsupported
			r.daemon.StartReplicationError = failed
		}),
		want:       "starting replication: " + failed.Error(),
		statements: append(slices.Clone(registered), "STOP REPLICA"),
		events:     restarted,
	}, {
		name: "load_at_startup is unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.queryErrs = map[string]error{"load_at_startup": failed}
		},
		want:       failed.Error(),
		statements: bufferPoolRestartStatements[:3],
		events:     restarted,
	}, {
		name: "the load does not start",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.loadAtStartup = bufferPoolSwitch(0)
			r.daemon.ExecuteSuperQueryErrorMap = map[string]error{bufferPoolLoadNow: failed}
		},
		want:       failed.Error(),
		statements: bufferPoolRestartStatements[:3],
		events:     append(slices.Clone(restarted), bufferPoolLoadNow),
	}, {
		name: "the shard is unreadable after the restart",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.onQuery = func(query string) {
				if strings.Contains(query, "load_at_startup") {
					r.factory.AddOperationError(memorytopo.Get, "keyspaces/ks/shards/0/Shard",
						failed)
				}
			}
		},
		after:      bufferPoolAcksOff,
		want:       "returning the tablet: reading the shard primary",
		statements: bufferPoolRestartStatements[:1],
		events:     restarted,
	}, {
		name: "the shard lock is lost before the return's repoint",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
			r.loadStatus = bufferPoolLoadHalf
		},
		whileLoading: func(_ *testing.T, r *bufferPoolReplica) {
			r.factory.AddOperationError(memorytopo.CheckLock, "keyspaces/ks/shards/0$", failed)
			r.setLoadStatus(bufferPoolLoadCompleted)
		},
		after:      bufferPoolAcksOff,
		want:       "returning the tablet: " + failed.Error(),
		statements: bufferPoolRestartStatements[:3],
		events:     restarted,
	}, {
		name: "the primary's position is unreadable",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.tmc.primaryStatusErr = failed
		},
		// The return reads the primary, but does not repoint to it, so
		// replication may run from a former primary: no acks.
		after:      bufferPoolAcksOff,
		want:       "after the restart: pointing replication at the shard primary",
		statements: bufferPoolRestartStatements[:1],
		events:     restarted,
	}, {
		name: "the receiver does not run",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setBufferPoolTestWait(t, &bufferPoolReceiverWait, 100*time.Millisecond)
			r.daemon.IOThreadRunning = false
		},
		want:       "the replication receiver did not run",
		statements: bufferPoolRestartStatements,
		events:     restarted,
	}, {
		name: "the durability policy is unknown",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			reparenttestutil.SetKeyspaceDurability(t.Context(), t, r.tm.TopoServer, "ks",
				"unknown-policy")
		},
		want: "unknown-policy",
		// The return repoints before it reads the policy for the acks.
		statements: bufferPoolRestartStatements,
		events:     restarted,
	}}, topodatapb.TabletType_REPLICA, func(t *testing.T, r *bufferPoolReplica) {
		assert.True(t, r.daemon.Running)
	})
}

func TestLoadBufferPoolPagesFromPrimaryLoadEnds(t *testing.T) {
	loading := func(status string) func(*testing.T, *bufferPoolReplica) {
		return func(t *testing.T, r *bufferPoolReplica) {
			setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
			r.loadStatus = status
		}
	}
	const aborted = "Buffer pool(s) load aborted on request"
	const cannotOpen = "Cannot open '/x/ib_buffer_pool' for reading: No such file or directory"
	restarted := []string{bufferPoolDumpAtShutdownOff, "Shutdown", "Start"}
	var cancel context.CancelFunc
	runBufferPoolFailures(t, []bufferPoolFailure{{
		name:  "the load times out",
		setup: loading(bufferPoolLoadHalf),
		req: &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{
			LoadTimeout: &vttimepb.Duration{Nanos: int32(100 * time.Millisecond)},
		},
		want: "the buffer pool load did not complete within 100ms; " +
			"it continues in the background; last status: " + bufferPoolLoadHalf,
		code:       vtrpcpb.Code_DEADLINE_EXCEEDED,
		statements: bufferPoolRestartStatements,
		// No statement aborts the load.
		events: restarted,
	}, {
		name:       "the load is aborted",
		setup:      loading(aborted),
		want:       aborted,
		statements: bufferPoolRestartStatements,
		events:     restarted,
	}, {
		name:       "the load fails",
		setup:      loading(cannotOpen),
		want:       cannotOpen,
		statements: bufferPoolRestartStatements,
		events:     restarted,
	}, {
		// Each read is retried until the load times out.
		name: "the load status is unreadable",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
			r.loadStatusErr = errors.New("injected failure")
		},
		req: &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{
			LoadTimeout: &vttimepb.Duration{Nanos: int32(100 * time.Millisecond)},
		},
		want:       "last status: unreadable: running",
		code:       vtrpcpb.Code_DEADLINE_EXCEEDED,
		statements: bufferPoolRestartStatements,
		events:     restarted,
	}, {
		name: "vttablet shuts down during the load",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			loading(bufferPoolLoadHalf)(t, r)
			cancel = r.cancellable(t)
		},
		whileLoading: func(*testing.T, *bufferPoolReplica) { cancel() },
		want:         "context canceled",
		statements:   bufferPoolRestartStatements,
		events:       restarted,
	}}, topodatapb.TabletType_REPLICA, func(t *testing.T, r *bufferPoolReplica) {
		assert.True(t, r.daemon.Running)
		assert.True(t, r.daemon.Replicating)
		assert.True(t, r.daemon.SemiSyncReplicaEnabled)
	})
}

func TestLoadBufferPoolPagesFromPrimaryTypeChangedDuringLoad(t *testing.T) {
	loading := func(t *testing.T, r *bufferPoolReplica) {
		setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
		r.loadStatus = bufferPoolLoadHalf
	}
	restarted := []string{bufferPoolDumpAtShutdownOff, "Shutdown", "Start"}
	runBufferPoolFailures(t, []bufferPoolFailure{{
		name:  "while the load runs",
		setup: loading,
		whileLoading: func(t *testing.T, r *bufferPoolReplica) {
			require.NoError(t, r.tm.ChangeType(t.Context(), topodatapb.TabletType_RDONLY, false))
		},
		want:       "tablet type changed to RDONLY during the buffer pool load",
		code:       vtrpcpb.Code_FAILED_PRECONDITION,
		statements: bufferPoolRestartStatements[:3],
		events:     restarted,
	}, {
		name:  "while the return waits for the action lock",
		setup: loading,
		whileLoading: func(t *testing.T, r *bufferPoolReplica) {
			require.NoError(t, r.tm.lock(t.Context()))
			defer r.tm.unlock()
			r.setLoadStatus(bufferPoolLoadCompleted)
			// After this read the job waits for tm.lock, and reads no type.
			require.Eventually(t, func() bool {
				return r.loadReadsOf(bufferPoolLoadCompleted) > 0
			}, 30*time.Second, time.Millisecond)
			err := r.tm.changeTypeLocked(t.Context(), topodatapb.TabletType_RDONLY,
				DBActionNone, SemiSyncActionUnset)
			require.NoError(t, err)
		},
		want:       "tablet type changed to RDONLY after the buffer pool load",
		code:       vtrpcpb.Code_FAILED_PRECONDITION,
		statements: bufferPoolRestartStatements[:3],
		events:     restarted,
	}, {
		name: "while the return cannot take the locks",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			loading(t, r)
			setBufferPoolTestWait(t, &bufferPoolReturnLockWait, 50*time.Millisecond)
		},
		whileLoading: func(t *testing.T, r *bufferPoolReplica) {
			_, unlock, err := r.tm.TopoServer.LockShard(t.Context(), "ks", "0", "reparent")
			require.NoError(t, err)
			defer func() {
				var unlockErr error
				unlock(&unlockErr)
				require.NoError(t, unlockErr)
			}()
			require.NoError(t, r.tm.ChangeType(t.Context(), topodatapb.TabletType_RDONLY, false))
			waitBufferPoolJob(t, r.tm)
		},
		after: func(t *testing.T, r *bufferPoolReplica) {
			assert.NotContains(t, bufferPoolJobErr(t, r.tm).Error(), "DRAINED")
		},
		want:       "tablet cell1-0000000001 is RDONLY now, so the job left it: locking shard ks/0",
		statements: bufferPoolRestartStatements[:3],
		events:     restarted,
	}}, topodatapb.TabletType_RDONLY, func(t *testing.T, r *bufferPoolReplica) {
		assert.True(t, r.daemon.Running)
		assert.True(t, r.daemon.Replicating)
	})
}

func TestBufferPoolRestartChecksItsArguments(t *testing.T) {
	prepare := func(context.Context) (func(context.Context) error, error) {
		return func(context.Context) error { return nil }, nil
	}
	cases := []struct {
		name string
		r    bufferPoolRestart
		// statements are the replica's statements in order.
		statements []string
	}{{
		name: "no allowed type",
		r:    bufferPoolRestart{prepare: prepare, stopTimeout: time.Second, loadTimeout: time.Hour},
	}, {
		name: "no prepare step",
		r: bufferPoolRestart{
			allowed:     []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
			stopTimeout: time.Second, loadTimeout: time.Hour,
		},
	}, {
		name: "a prepare step without an undo",
		r: bufferPoolRestart{
			allowed: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
			prepare: func(context.Context) (func(context.Context) error, error) {
				return nil, nil
			},
			stopTimeout: time.Second, loadTimeout: time.Hour,
		},
		// The tablet returns from the drain.
		statements: bufferPoolReturnStatements,
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newBufferPoolReplica(t)
			r.daemon.ExpectedExecuteSuperQueryList = c.statements
			err := r.tm.restartForBufferPoolLoad(t.Context(), c.r)
			assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))
			assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
			require.NoError(t, r.daemon.CheckSuperQueryList())
			assert.Empty(t, r.ordered.eventLog())
			assertBufferPoolLockFree(t, r.tm)
		})
	}

	t.Run("a load timeout that is not positive", func(t *testing.T) {
		f := newBufferPoolFake(t, 0, nil)
		err := f.tm.waitForBufferPoolLoad(t.Context(), 0)
		assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))
	})

	t.Run("a lock retry delay that is not positive", func(t *testing.T) {
		setBufferPoolTestWait(t, &bufferPoolLockRetryDelay, 0)
		f := newBufferPoolFake(t, 0, nil)
		_, _, err := f.tm.lockForBufferPoolReturn(t.Context())
		assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))
		assertBufferPoolLockFree(t, f.tm)
	})
}

const (
	bufferPoolSetDumpPct100 = "set global innodb_buffer_pool_dump_pct = 100"
	bufferPoolSetDumpPct25  = "set global innodb_buffer_pool_dump_pct = 25"
	bufferPoolLoadOfTwo     = "Loaded 1/2 pages"
)

// bufferPoolPrewarmPrepared are the statements of the self-restart's prepare step.
var bufferPoolPrewarmPrepared = []string{bufferPoolSetDumpPct100, bufferPoolDumpAtShutdownOn}

func TestRestartWithBufferPoolPrewarm(t *testing.T) {
	setBufferPoolTestWait(t, &bufferPoolLoadPoll, 10*time.Millisecond)
	replica, rdonly := topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY
	// The receiver acks only if semi-sync was on when it last started.
	cases := []struct {
		name       string
		tabletType topodatapb.TabletType
		// durability is the keyspace's durability policy, semi_sync when unset.
		durability string
		// acks is whether the tablet acks before the job and after it.
		acks bool
		// unsupported makes the flavor unable to restart the receiver alone.
		unsupported bool
		// restart are the statements that restart the receiver of an acker:
		// the drain's, so it stops acking, and the return's, so it acks again.
		restart []string
	}{{
		name: "REPLICA", tabletType: replica, acks: true, restart: bufferPoolReceiverRestart,
	}, {
		name: "RDONLY", tabletType: rdonly,
	}, {
		name: "RDONLY acker", tabletType: rdonly, acks: true, restart: bufferPoolReceiverRestart,
		durability: policy.DurabilitySemiSyncWithRdonlyAck,
	}, {
		name: "REPLICA beside RDONLY ackers", tabletType: replica, acks: true,
		durability: policy.DurabilitySemiSyncWithRdonlyAck, restart: bufferPoolReceiverRestart,
	}, {
		name: "RDONLY acker whose flavor cannot restart the receiver", tabletType: rdonly,
		durability: policy.DurabilitySemiSyncWithRdonlyAck, acks: true, unsupported: true,
		restart: bufferPoolReturnStatements,
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newBufferPoolReplica(t)
			if c.tabletType != topodatapb.TabletType_REPLICA {
				require.NoError(t, r.tm.ChangeType(t.Context(), c.tabletType, false))
			}
			if c.durability != "" {
				reparenttestutil.SetKeyspaceDurability(t.Context(), t, r.tm.TopoServer, "ks",
					c.durability)
			}
			if c.unsupported {
				r.daemon.RestartReplicationReceiverError = mysqlctl.ErrReceiverRestartUnsupported
			}
			r.daemon.SemiSyncReplicaEnabled = c.acks
			r.modelRegistration()
			r.daemon.ExpectedExecuteSuperQueryList = slices.Concat(c.restart,
				bufferPoolPrewarmPrepared, bufferPoolReturnStatements, bufferPoolReturnStatements,
				c.restart)
			r.loadStatus = bufferPoolLoadOfTwo

			_, err := r.tm.RestartWithBufferPoolPrewarm(t.Context(),
				&tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest{
					MysqlShutdownTimeout: &vttimepb.Duration{Seconds: 7},
				})
			require.NoError(t, err)
			waitBufferPoolPhase(t, r.tm, bufferPoolPhaseLoading)
			// The load does not end until the test releases it.
			require.Eventually(t, func() bool {
				return r.loadReadsOf(bufferPoolLoadOfTwo) >= 2
			}, 30*time.Second, time.Millisecond)
			assert.Equal(t, topodatapb.TabletType_DRAINED, r.tm.Tablet().Type)
			assert.True(t, r.daemon.Replicating, "replication runs during the load")
			assert.False(t, r.ordered.acking(), "a loading tablet acks")
			assertBufferPoolLockFree(t, r.tm)
			assert.Equal(t, append(slices.Clone(bufferPoolPrewarmPrepared), "Shutdown", "Start"),
				r.ordered.eventLog())

			r.setLoadStatus(bufferPoolLoadCompleted)
			st := waitBufferPoolJob(t, r.tm)
			assert.Equal(t, bufferPoolPhaseComplete, st.Phase)
			assert.Empty(t, st.Error)
			require.NoError(t, r.daemon.CheckSuperQueryList())
			assert.Equal(t, c.tabletType, r.tm.Tablet().Type)
			assert.True(t, r.daemon.Running)
			assert.True(t, r.daemon.Replicating)
			assert.Equal(t, c.acks, r.daemon.SemiSyncReplicaEnabled, "semi-sync is on")
			assert.Equal(t, c.acks, r.ordered.acking(), "the receiver acks")
			assert.Zero(t, r.tmc.sendCalls.Load(), "no pages come from the primary")
			r.ordered.mu.Lock()
			defer r.ordered.mu.Unlock()
			assert.Equal(t, 7*time.Second, r.ordered.stopTimeout)
		})
	}

	t.Run("the load times out", func(t *testing.T) {
		r := newBufferPoolReplica(t)
		r.daemon.ExpectedExecuteSuperQueryList = append(
			slices.Clone(bufferPoolPrewarmPrepared), bufferPoolRestartStatements[1:]...)
		r.loadStatus = bufferPoolLoadOfTwo
		_, err := r.tm.RestartWithBufferPoolPrewarm(t.Context(),
			&tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest{
				LoadTimeout: &vttimepb.Duration{Nanos: int32(100 * time.Millisecond)},
			})
		require.NoError(t, err)
		st := waitBufferPoolJob(t, r.tm)
		assert.Equal(t, bufferPoolPhaseFailed, st.Phase)
		assert.Contains(t, st.Error, "the buffer pool load did not complete within 100ms")
		assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
		require.NoError(t, r.daemon.CheckSuperQueryList())
	})
}

func TestRestartWithBufferPoolPrewarmRefuses(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, r *bufferPoolReplica)
		want  string
	}{{
		name: "a primary",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			require.NoError(t, r.tm.ChangeType(t.Context(), topodatapb.TabletType_PRIMARY, false))
		},
		want: "tablet type PRIMARY",
	}, {
		name: "an rdonly that is the only acker",
		setup: func(t *testing.T, r *bufferPoolReplica) {
			require.NoError(t, r.tm.ChangeType(t.Context(), topodatapb.TabletType_RDONLY, false))
			reparenttestutil.SetKeyspaceDurability(t.Context(), t, r.tm.TopoServer, "ks",
				policy.DurabilitySemiSyncWithRdonlyAck)
			r.daemon.SemiSyncReplicaEnabled = true
			r.tmc.fullStatus = &replicationdatapb.FullStatus{
				SemiSyncPrimaryEnabled:      true,
				SemiSyncPrimaryClients:      1,
				SemiSyncWaitForReplicaCount: 1,
			}
		},
		want: "waits for 1",
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newBufferPoolReplica(t)
			c.setup(t, r)
			_, err := r.tm.RestartWithBufferPoolPrewarm(t.Context(),
				&tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest{})
			require.ErrorContains(t, err, c.want)
			assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
			assert.Empty(t, r.ordered.eventLog())
			st, err := r.tm.GetBufferPoolPageLoadStatus(t.Context(),
				&tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{})
			require.NoError(t, err)
			assert.Equal(t, bufferPoolPhaseNone, st.Phase)
		})
	}
}

func TestRestartWithBufferPoolPrewarmPrepareFails(t *testing.T) {
	r := newBufferPoolReplica(t)
	r.dumpAtShutdown = bufferPoolSwitch(0)
	failed := errors.New("injected failure")
	r.daemon.ExecuteSuperQueryErrorMap = map[string]error{bufferPoolDumpAtShutdownOn: failed}
	r.daemon.ExpectedExecuteSuperQueryList = slices.Concat(
		[]string{bufferPoolSetDumpPct100, bufferPoolDumpAtShutdownOff, bufferPoolSetDumpPct25},
		bufferPoolReturnStatements)

	_, err := r.tm.RestartWithBufferPoolPrewarm(t.Context(),
		&tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest{})
	require.NoError(t, err)
	st := waitBufferPoolJob(t, r.tm)
	assert.Equal(t, bufferPoolPhaseFailed, st.Phase)
	assert.Contains(t, st.Error, failed.Error())
	require.NoError(t, r.daemon.CheckSuperQueryList())
	// Both variables are back at their values, and mysqld was not restarted.
	assert.Equal(t, []string{
		bufferPoolSetDumpPct100, bufferPoolDumpAtShutdownOn, bufferPoolDumpAtShutdownOff,
		bufferPoolSetDumpPct25,
	}, r.ordered.eventLog())
	assert.Equal(t, topodatapb.TabletType_REPLICA, r.tm.Tablet().Type)
	assert.True(t, r.daemon.Running)
	assertBufferPoolLockFree(t, r.tm)
}

func TestStartBufferPoolJob(t *testing.T) {
	statusReq := &tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{}
	run := func(context.Context) error { return nil }

	t.Run("refuses while a backup runs", func(t *testing.T) {
		// A backup that began after the preconditions passed.
		f := newBufferPoolFake(t, 0, nil)
		f.tm.mutex.Lock()
		f.tm._isBackupRunning = true
		f.tm.mutex.Unlock()
		err := f.tm.startBufferPoolJob(bufferPoolPhaseFetching, run)
		require.ErrorContains(t, err, "a backup is running")
		assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
		st, err := f.tm.GetBufferPoolPageLoadStatus(t.Context(), statusReq)
		require.NoError(t, err)
		assert.Equal(t, bufferPoolPhaseNone, st.Phase)
	})

	for _, phase := range []tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_Phase{
		bufferPoolPhaseRestarting, bufferPoolPhaseLoading,
	} {
		t.Run("refuses while a job is "+phase.String(), func(t *testing.T) {
			f := newBufferPoolFake(t, 0, nil)
			f.tm.mutex.Lock()
			f.tm._bufferPoolLoad = &bufferPoolLoad{phase: phase}
			f.tm.mutex.Unlock()
			err := f.tm.startBufferPoolJob(bufferPoolPhaseRestarting, run)
			require.ErrorContains(t, err, "already running")
			assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
		})
	}

	t.Run("starts after a failed job", func(t *testing.T) {
		f := newBufferPoolFake(t, 0, nil)
		f.tm.mutex.Lock()
		f.tm._bufferPoolLoad = &bufferPoolLoad{
			phase: bufferPoolPhaseFailed, err: errors.New("earlier failure"),
		}
		f.tm.mutex.Unlock()
		require.NoError(t, f.tm.startBufferPoolJob(bufferPoolPhaseRestarting, run))
		st := waitBufferPoolJob(t, f.tm)
		assert.Equal(t, bufferPoolPhaseComplete, st.Phase)
		assert.Empty(t, st.Error)
	})

	t.Run("refuses a phase that does not run", func(t *testing.T) {
		f := newBufferPoolFake(t, 0, nil)
		err := f.tm.startBufferPoolJob(bufferPoolPhaseComplete, run)
		assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))
		st, err := f.tm.GetBufferPoolPageLoadStatus(t.Context(), statusReq)
		require.NoError(t, err)
		assert.Equal(t, bufferPoolPhaseNone, st.Phase)
	})

	t.Run("drops a phase set without a job", func(t *testing.T) {
		f := newBufferPoolFake(t, 0, nil)
		f.tm.setBufferPoolPhase(bufferPoolPhaseFailed, errors.New("stray"))
		st, err := f.tm.GetBufferPoolPageLoadStatus(t.Context(), statusReq)
		require.NoError(t, err)
		assert.Equal(t, bufferPoolPhaseNone, st.Phase)
		assert.Empty(t, st.Error)
	})
}

func TestBufferPoolLoadTimeout(t *testing.T) {
	cases := []struct {
		name string
		in   *vttimepb.Duration
		want time.Duration
	}{
		{"unset", nil, time.Hour},
		{"zero", &vttimepb.Duration{}, time.Hour},
		{"negative", &vttimepb.Duration{Seconds: -1}, time.Hour},
		{"out of range", &vttimepb.Duration{Seconds: math.MaxInt64}, time.Hour},
		{"set", &vttimepb.Duration{Seconds: 90}, 90 * time.Second},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, bufferPoolLoadTimeout(c.in))
		})
	}
}

func TestGetBufferPoolPageLoadStatus(t *testing.T) {
	started, finished := time.Unix(1000, 0), time.Unix(2000, 0)
	startedPB, finishedPB := protoutil.TimeToProto(started), protoutil.TimeToProto(finished)
	cases := []struct {
		name    string
		job     *bufferPoolLoad
		loadErr error
		want    *tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse
		wantErr string
	}{{
		name: "no job reports MySQL's load",
		want: &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{
			Phase: bufferPoolPhaseNone, PagesLoaded: 10, PagesTotal: 20,
			MysqlLoadStatus: bufferPoolLoadHalf,
		},
	}, {
		name:    "no job fails when MySQL's load is unreadable",
		loadErr: errors.New("mysqld is down"),
		wantErr: "mysqld is down",
	}, {
		name: "fetching does not read MySQL's load",
		job:  &bufferPoolLoad{phase: bufferPoolPhaseFetching, startedAt: started},
		want: &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{
			Phase: bufferPoolPhaseFetching, StartedAt: startedPB,
		},
	}, {
		name: "restarting does not read MySQL's load",
		job:  &bufferPoolLoad{phase: bufferPoolPhaseRestarting, startedAt: started},
		want: &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{
			Phase: bufferPoolPhaseRestarting, StartedAt: startedPB,
		},
	}, {
		name: "loading reports MySQL's load",
		job:  &bufferPoolLoad{phase: bufferPoolPhaseLoading, startedAt: started},
		want: &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{
			Phase: bufferPoolPhaseLoading, StartedAt: startedPB, PagesLoaded: 10,
			PagesTotal: 20, MysqlLoadStatus: bufferPoolLoadHalf,
		},
	}, {
		name: "a failed job is reported when MySQL's load is unreadable",
		job: &bufferPoolLoad{
			phase: bufferPoolPhaseFailed, err: errors.New("fetch failed"),
			startedAt: started, finishedAt: finished,
		},
		loadErr: errors.New("mysqld is down"),
		want: &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{
			Phase: bufferPoolPhaseFailed, Error: "fetch failed", StartedAt: startedPB,
			FinishedAt: finishedPB,
		},
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newBufferPoolFake(t, 0, nil)
			f.loadStatus, f.loadStatusErr = bufferPoolLoadHalf, c.loadErr
			f.tm.mutex.Lock()
			f.tm._bufferPoolLoad = c.job
			f.tm.mutex.Unlock()
			got, err := f.tm.GetBufferPoolPageLoadStatus(t.Context(),
				&tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{})
			if c.wantErr != "" {
				require.ErrorContains(t, err, c.wantErr)
				return
			}
			require.NoError(t, err)
			utils.MustMatch(t, c.want, got)
		})
	}
}
