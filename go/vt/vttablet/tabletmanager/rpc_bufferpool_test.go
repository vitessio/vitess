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
	"io"
	"io/fs"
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

	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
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

	tm       *TabletManager
	factory  *memorytopo.Factory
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
	case strings.Contains(query, "Innodb_buffer_pool_load_status"):
		if f.loadStatusErr != nil {
			return nil, f.loadStatusErr
		}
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
		res := &sqltypes.Result{}
		for id, name := range f.names {
			res.Rows = append(res.Rows, []sqltypes.Value{
				sqltypes.NewUint32(id), sqltypes.NewVarChar(name),
			})
		}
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
	if c.fullStatus == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "primary is unreachable")
	}
	return c.fullStatus.CloneVT(), nil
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

// bufferPoolReplica is a REPLICA tablet manager with a Mycnf that acks
// semi-sync writes. Its MySQL has the tablespace vt_ks/t with ID 50 and a pool
// of 100 pages. Its shard primary is in topo, has one acker to spare, and
// streams the tablespace vt_ks/t with ID 5 and its pages 1 and 2, split
// across two chunks.
type bufferPoolReplica struct {
	*bufferPoolFake
	tmc     *bufferPoolTMC
	primary *topodatapb.Tablet
}

func newBufferPoolReplica(t *testing.T) *bufferPoolReplica {
	t.Helper()
	f := newBufferPoolFake(t, 0, nil)
	f.names = map[uint32]string{50: "vt_ks/t"}
	f.poolPages = 100
	f.loadStatus = bufferPoolLoadNotStarted
	f.tm.Cnf = &mysqlctl.Mycnf{}
	f.daemon.SemiSyncReplicaEnabled = true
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
	}
	f.tm.tmc = tmc

	primary := newTestTablet(t, 2, "ks", "0", nil)
	primary.Type = topodatapb.TabletType_PRIMARY
	ts := f.tm.TopoServer
	require.NoError(t, ts.CreateTablet(t.Context(), primary))
	_, err := ts.UpdateShardFields(t.Context(), "ks", "0", func(si *topo.ShardInfo) error {
		si.PrimaryAlias = primary.Alias
		return nil
	})
	require.NoError(t, err)
	return &bufferPoolReplica{bufferPoolFake: f, tmc: tmc, primary: primary}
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
	}{{
		name: "another acker is connected",
		acks: true,
		status: &replicationdatapb.FullStatus{
			SemiSyncPrimaryEnabled:      true,
			SemiSyncPrimaryClients:      2,
			SemiSyncWaitForReplicaCount: 1,
		},
	}, {
		name: "the primary does not wait for acks",
		acks: true,
		status: &replicationdatapb.FullStatus{
			SemiSyncPrimaryClients:      0,
			SemiSyncWaitForReplicaCount: 1,
		},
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
			if !c.acks {
				assert.Zero(t, r.tmc.statusCalls.Load())
				return
			}
			assert.Equal(t, int32(1), r.tmc.statusCalls.Load())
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

	t.Run("translates the primary's pages into the incoming file", func(t *testing.T) {
		r := newBufferPoolReplica(t)
		start := time.Now()
		_, err := r.tm.LoadBufferPoolPagesFromPrimary(t.Context(), req)
		require.NoError(t, err)
		st := waitBufferPoolJob(t, r.tm)
		// Interim: a later change restarts mysqld after the fetch.
		assert.Equal(t, bufferPoolPhaseComplete, st.Phase)
		assert.Empty(t, st.Error)
		require.NotNil(t, st.StartedAt)
		require.NotNil(t, st.FinishedAt)
		assert.False(t, protoutil.TimeFromProto(st.StartedAt).Before(start.Truncate(time.Second)))
		assert.False(t, protoutil.TimeFromProto(st.FinishedAt).Before(
			protoutil.TimeFromProto(st.StartedAt)))

		got, err := os.ReadFile(r.pagePath + bufferPoolIncomingSuffix)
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

		got, err := os.ReadFile(r.pagePath + bufferPoolIncomingSuffix)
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
		// bufio.Scanner hands Translate the cut-off "5,1" as a last line, which
		// would fill the pool.
		name: "the stream fails mid-line at the pool size",
		setup: func(_ *testing.T, r *bufferPoolReplica) {
			r.poolPages = 2
			r.tmc.msgs = []*tabletmanagerdatapb.SendBufferPoolPagesResponse{
				bufferPoolSpacesMsg(5, "vt_ks/t"), bufferPoolPagesMsg("5,1\n5,1"),
			}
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
