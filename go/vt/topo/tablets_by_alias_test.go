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

package topo

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
)

// stubVersion is a minimal Version implementation for unit tests.
type stubVersion int64

// String returns the string form of the version.
func (v stubVersion) String() string {
	return fmt.Sprintf("%d", v)
}

// batchTestConn is an in-memory Conn fake for testing batched tablet reads.
type batchTestConn struct {
	fakeConn

	// mu protects all mutable fields below.
	mu sync.Mutex

	// files maps relative paths to stored bytes.
	files map[string][]byte

	// versions maps relative paths to stored versions.
	versions map[string]Version

	// listErr, if non-nil, is returned by List instead of stored entries.
	listErr error

	// getErrs maps relative paths to injected Get errors.
	getErrs map[string]error

	// getCount tracks how many Get calls were executed.
	getCount int

	// listCount tracks how many List calls were executed.
	listCount int

	// inFlight tracks concurrent Get calls currently inside Get.
	inFlight int

	// maxInFlight tracks the peak concurrent Get calls observed.
	maxInFlight int

	// getHook, if non-nil, runs inside Get before looking up getErrs or files.
	getHook func(ctx context.Context, filePath string) error

	// listHook, if non-nil, runs inside List before looking up listErr or files.
	listHook func(ctx context.Context, filePathPrefix string) error
}

// newBatchTestConn creates an empty batchTestConn.
func newBatchTestConn() *batchTestConn {
	return &batchTestConn{
		files:    make(map[string][]byte),
		versions: make(map[string]Version),
		getErrs:  make(map[string]error),
	}
}

// putFile stores raw bytes and a version at filePath.
func (c *batchTestConn) putFile(filePath string, data []byte, ver stubVersion) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.files[filePath] = data
	c.versions[filePath] = ver
}

// putTablet marshals and stores a tablet record at its canonical tablet path.
func (c *batchTestConn) putTablet(t *testing.T, tablet *topodatapb.Tablet, ver stubVersion) {
	t.Helper()
	data, err := tablet.MarshalVT()
	require.NoError(t, err)
	filePath := path.Join(TabletsPath, topoproto.TabletAliasString(tablet.Alias), TabletFile)
	c.putFile(filePath, data, ver)
}

// Get serves stored files while tracking counts, peak concurrency, and optional hooks.
func (c *batchTestConn) Get(ctx context.Context, filePath string) ([]byte, Version, error) {
	c.mu.Lock()
	c.getCount++
	c.inFlight++
	if c.inFlight > c.maxInFlight {
		c.maxInFlight = c.inFlight
	}
	hook := c.getHook
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.inFlight--
		c.mu.Unlock()
	}()

	if hook != nil {
		if err := hook(ctx, filePath); err != nil {
			return nil, nil, err
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err, ok := c.getErrs[filePath]; ok {
		return nil, nil, err
	}
	data, ok := c.files[filePath]
	if !ok {
		return nil, nil, NewError(NoNode, filePath)
	}
	return data, c.versions[filePath], nil
}

// List returns stored files matching filePathPrefix, or listErr.
func (c *batchTestConn) List(ctx context.Context, filePathPrefix string) ([]KVInfo, error) {
	c.mu.Lock()
	c.listCount++
	hook := c.listHook
	c.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, filePathPrefix); err != nil {
			return nil, err
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.listErr != nil {
		return nil, c.listErr
	}
	prefix := strings.TrimPrefix(filePathPrefix, "/")
	var entries []KVInfo
	for key, val := range c.files {
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			continue
		}
		entries = append(entries, KVInfo{
			Key:     []byte(path.Join("/vitess", key)),
			Value:   val,
			Version: c.versions[key],
		})
	}
	if len(entries) == 0 {
		return nil, NewError(NoNode, filePathPrefix)
	}
	return entries, nil
}

// counts returns the recorded Get, List, and peak in-flight Get counts.
func (c *batchTestConn) counts() (gets, lists, maxInFlight int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getCount, c.listCount, c.maxInFlight
}

// batchTestFactory creates a Server backed by explicit per-cell batchTestConns.
type batchTestFactory struct {
	// global is the global topo connection.
	global *batchTestConn

	// cells maps cell names to their local topo connections.
	cells map[string]*batchTestConn

	// mu protects createErrs and createCounts.
	mu sync.Mutex

	// createErrs maps cell names to errors returned by Create.
	createErrs map[string]error

	// createCounts tracks how many times Create was called per cell.
	createCounts map[string]int
}

// HasGlobalReadOnlyCell reports that the global connection is shared for reads.
func (f *batchTestFactory) HasGlobalReadOnlyCell(serverAddr, root string) bool {
	return false
}

// Create returns the pre-wired connection for cell.
func (f *batchTestFactory) Create(cell, serverAddr, root string) (Conn, error) {
	f.mu.Lock()
	f.createCounts[cell]++
	err := f.createErrs[cell]
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if cell == GlobalCell {
		return f.global, nil
	}
	conn, ok := f.cells[cell]
	if !ok {
		return nil, NewError(NoNode, cell)
	}
	return conn, nil
}

// creates returns how many times Create was called for cell.
func (f *batchTestFactory) creates(cell string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.createCounts[cell]
}

// newBatchTestServerWithFactory constructs a topo.Server with registered CellInfo records for cells.
func newBatchTestServerWithFactory(t *testing.T, cells ...string) (*Server, *batchTestFactory, *batchTestConn, map[string]*batchTestConn) {
	t.Helper()
	global := newBatchTestConn()
	cellConns := make(map[string]*batchTestConn, len(cells))
	for i, cell := range cells {
		cellConns[cell] = newBatchTestConn()
		ci := &topodatapb.CellInfo{
			ServerAddress: "addr-" + cell,
			Root:          "/vitess/" + cell,
		}
		data, err := ci.MarshalVT()
		require.NoError(t, err)
		global.putFile(pathForCellInfo(cell), data, stubVersion(i+1))
	}

	factory := &batchTestFactory{
		global:       global,
		cells:        cellConns,
		createErrs:   make(map[string]error),
		createCounts: make(map[string]int),
	}
	ts, err := NewWithFactory(factory, "global-addr", "/vitess/global")
	require.NoError(t, err)
	t.Cleanup(ts.Close)
	return ts, factory, global, cellConns
}

// newBatchTestServer constructs a topo.Server with registered CellInfo records for cells.
func newBatchTestServer(t *testing.T, cells ...string) (*Server, *batchTestConn, map[string]*batchTestConn) {
	t.Helper()
	ts, _, global, cellConns := newBatchTestServerWithFactory(t, cells...)
	return ts, global, cellConns
}

// newTestTablet creates a distinct Tablet proto for cell and uid.
func newTestTablet(cell string, uid uint32) *topodatapb.Tablet {
	return &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: cell, Uid: uid},
		Hostname: fmt.Sprintf("%s-host-%d", cell, uid),
		Keyspace: "ks",
		Shard:    fmt.Sprintf("shard-%d", uid),
		Type:     topodatapb.TabletType_PRIMARY,
	}
}

// TestGetAllTabletsByAliasEmptyAndNil verifies empty inputs and nil-alias validation without reading topology.
func TestGetAllTabletsByAliasEmptyAndNil(t *testing.T) {
	ctx := t.Context()
	ts, global, cells := newBatchTestServer(t, "zone1")
	tablet := newTestTablet("zone1", 1)
	cells["zone1"].putTablet(t, tablet, stubVersion(11))

	t.Run("nil and empty input return nil without reading topology", func(t *testing.T) {
		res, err := ts.GetAllTabletsByAlias(ctx, nil)
		require.NoError(t, err)
		assert.Nil(t, res)

		res, err = ts.GetAllTabletsByAlias(ctx, []*topodatapb.TabletAlias{})
		require.NoError(t, err)
		assert.Nil(t, res)

		gGets, gLists, _ := global.counts()
		assert.Zero(t, gGets)
		assert.Zero(t, gLists)
	})

	t.Run("nil alias fails fast with INVALID_ARGUMENT before reading topology", func(t *testing.T) {
		for _, aliases := range [][]*topodatapb.TabletAlias{
			{nil},
			{tablet.Alias, nil},
			{nil, tablet.Alias},
		} {
			res, err := ts.GetAllTabletsByAlias(ctx, aliases)
			require.Error(t, err)
			assert.Nil(t, res)
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		}

		gGets, gLists, _ := global.counts()
		assert.Zero(t, gGets)
		assert.Zero(t, gLists)
		z1Gets, z1Lists, _ := cells["zone1"].counts()
		assert.Zero(t, z1Gets)
		assert.Zero(t, z1Lists)
	})
}

// TestGetAllTabletsByAliasGlobalReadBatchingAndOrdering verifies global CellInfo batching and input-order preservation.
func TestGetAllTabletsByAliasGlobalReadBatchingAndOrdering(t *testing.T) {
	t.Run("single cell reads CellInfo with one Get and tablets with point Gets", func(t *testing.T) {
		ts, global, cells := newBatchTestServer(t, "zone1")
		count := int(DefaultReadConcurrency) + 4
		aliases := make([]*topodatapb.TabletAlias, count)
		expected := make([]*topodatapb.Tablet, count)
		for i := range count {
			tablet := newTestTablet("zone1", uint32(i+1))
			cells["zone1"].putTablet(t, tablet, stubVersion(100+i))
			aliases[i] = tablet.Alias
			expected[i] = tablet
		}

		tablets, err := ts.GetAllTabletsByAlias(t.Context(), aliases)
		require.NoError(t, err)
		require.Len(t, tablets, count)
		for i, ti := range tablets {
			require.NotNil(t, ti)
			assert.True(t, proto.Equal(expected[i], ti.Tablet))
			assert.Equal(t, stubVersion(100+i), ti.Version())
		}

		gGets, gLists, _ := global.counts()
		assert.Equal(t, 1, gGets)
		assert.Equal(t, 0, gLists)

		z1Gets, z1Lists, _ := cells["zone1"].counts()
		assert.Equal(t, count, z1Gets)
		assert.Equal(t, 0, z1Lists)
	})

	t.Run("multiple cells batch CellInfo with one global List and preserve input order", func(t *testing.T) {
		ts, global, cells := newBatchTestServer(t, "zone1", "zone2", "zone3")
		var (
			aliases  []*topodatapb.TabletAlias
			expected []*topodatapb.Tablet
			versions []stubVersion
		)
		cellNames := []string{"zone1", "zone2", "zone3"}
		for i := range 9 {
			cell := cellNames[i%len(cellNames)]
			tablet := newTestTablet(cell, uint32(i+1))
			ver := stubVersion(200 + i)
			cells[cell].putTablet(t, tablet, ver)
			aliases = append(aliases, tablet.Alias)
			expected = append(expected, tablet)
			versions = append(versions, ver)
		}
		aliases = append(aliases, aliases[0])
		expected = append(expected, expected[0])
		versions = append(versions, versions[0])

		tablets, err := ts.GetAllTabletsByAlias(t.Context(), aliases)
		require.NoError(t, err)
		require.Len(t, tablets, len(aliases))
		for i, ti := range tablets {
			require.NotNil(t, ti)
			assert.True(t, proto.Equal(expected[i], ti.Tablet))
			assert.Equal(t, versions[i], ti.Version())
		}

		gGets, gLists, _ := global.counts()
		assert.Equal(t, 0, gGets)
		assert.Equal(t, 1, gLists)

		for _, cell := range cellNames {
			cGets, cLists, _ := cells[cell].counts()
			if cell == "zone1" {
				assert.GreaterOrEqual(t, cGets, 3, "cell %s", cell)
				assert.LessOrEqual(t, cGets, 4, "cell %s", cell)
			} else {
				assert.Equal(t, 3, cGets, "cell %s", cell)
			}
			assert.Equal(t, 0, cLists, "cell %s", cell)
		}
	})
}

// TestGetAllTabletsByAliasErrors verifies error propagation for missing tablets, corrupt data, missing cells, and global List failures.
func TestGetAllTabletsByAliasErrors(t *testing.T) {
	t.Run("missing tablet returns NoNode wrapped with alias", func(t *testing.T) {
		ts, _, cells := newBatchTestServer(t, "zone1")
		valid := newTestTablet("zone1", 1)
		cells["zone1"].putTablet(t, valid, stubVersion(1))
		missingAlias := &topodatapb.TabletAlias{Cell: "zone1", Uid: 2}

		tablets, err := ts.GetAllTabletsByAlias(t.Context(), []*topodatapb.TabletAlias{valid.Alias, missingAlias})
		require.Error(t, err)
		assert.Nil(t, tablets)
		assert.True(t, IsErrType(err, NoNode), "missing err: %v", err)
		require.ErrorContains(t, err, "tablet "+topoproto.TabletAliasString(missingAlias))
	})

	t.Run("corrupt tablet returns unmarshal error wrapped with alias", func(t *testing.T) {
		ts, _, cells := newBatchTestServer(t, "zone1")
		valid := newTestTablet("zone1", 1)
		cells["zone1"].putTablet(t, valid, stubVersion(1))
		corruptAlias := &topodatapb.TabletAlias{Cell: "zone1", Uid: 3}
		corruptPath := path.Join(TabletsPath, topoproto.TabletAliasString(corruptAlias), TabletFile)
		cells["zone1"].putFile(corruptPath, []byte{0xff, 0xff, 0xff}, stubVersion(3))

		tablets, err := ts.GetAllTabletsByAlias(t.Context(), []*topodatapb.TabletAlias{valid.Alias, corruptAlias})
		require.Error(t, err)
		assert.Nil(t, tablets)
		assert.False(t, IsErrType(err, NoNode))
		require.ErrorContains(t, err, "tablet "+topoproto.TabletAliasString(corruptAlias))
	})

	t.Run("tablet Get error preserves vterrors code and stdlib unwrap chain", func(t *testing.T) {
		ts, _, cells := newBatchTestServer(t, "zone1")
		failingAlias := &topodatapb.TabletAlias{Cell: "zone1", Uid: 5}
		failingPath := path.Join(TabletsPath, topoproto.TabletAliasString(failingAlias), TabletFile)
		cells["zone1"].getErrs[failingPath] = context.DeadlineExceeded

		tablets, err := ts.GetAllTabletsByAlias(t.Context(), []*topodatapb.TabletAlias{failingAlias})
		require.Error(t, err)
		assert.Nil(t, tablets)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, vtrpcpb.Code_DEADLINE_EXCEEDED, vterrors.Code(err))
		require.ErrorContains(t, err, "tablet "+topoproto.TabletAliasString(failingAlias))
	})

	t.Run("missing cell returns NoNode naming CellInfo path", func(t *testing.T) {
		ts, global, cells := newBatchTestServer(t, "zone1")
		valid := newTestTablet("zone1", 1)
		cells["zone1"].putTablet(t, valid, stubVersion(7))

		missingCellFirst := &topodatapb.TabletAlias{Cell: "zone-missing", Uid: 1}
		missingCellSecond := &topodatapb.TabletAlias{Cell: "zone-missing", Uid: 2}
		aliases := []*topodatapb.TabletAlias{valid.Alias, missingCellFirst, missingCellSecond}

		tablets, err := ts.GetAllTabletsByAlias(t.Context(), aliases)
		require.Error(t, err)
		assert.Nil(t, tablets)
		assert.True(t, IsErrType(err, NoNode), "err: %v", err)
		require.ErrorContains(t, err, pathForCellInfo("zone-missing"))
		assert.NotContains(t, err.Error(), "tablet ")

		gGets, gLists, _ := global.counts()
		assert.Equal(t, 0, gGets)
		assert.Equal(t, 1, gLists)
	})

	t.Run("global CellInfo List error fails without issuing cell reads", func(t *testing.T) {
		ts, global, cells := newBatchTestServer(t, "zone1", "zone2")
		global.listErr = NewError(Timeout, CellsPath)

		aliases := []*topodatapb.TabletAlias{
			{Cell: "zone1", Uid: 1},
			{Cell: "zone2", Uid: 2},
		}
		tablets, err := ts.GetAllTabletsByAlias(t.Context(), aliases)
		require.True(t, IsErrType(err, Timeout), "err: %v", err)
		assert.Nil(t, tablets)

		for _, cell := range []string{"zone1", "zone2"} {
			cGets, cLists, _ := cells[cell].counts()
			assert.Zero(t, cGets, "cell %s", cell)
			assert.Zero(t, cLists, "cell %s", cell)
		}
	})
}

// TestBatchTabletReadsDialUnreachableCellOnce verifies unreachable cells are dialed once per batch across all batch read methods.
func TestBatchTabletReadsDialUnreachableCellOnce(t *testing.T) {
	aliases := make([]*topodatapb.TabletAlias, 8)
	for i := range aliases {
		aliases[i] = &topodatapb.TabletAlias{Cell: "zone-down", Uid: uint32(i + 1)}
	}

	cases := []struct {
		name     string
		call     func(ctx context.Context, ts *Server) error
		checkErr func(t *testing.T, err error)
	}{
		{
			name: "GetAllTabletsByAlias",
			call: func(ctx context.Context, ts *Server) error {
				_, err := ts.GetAllTabletsByAlias(ctx, aliases)
				return err
			},
			checkErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "failed to create topo connection")
				assert.NotContains(t, err.Error(), "tablet ")
			},
		},
		{
			name: "GetTabletMap",
			call: func(ctx context.Context, ts *Server) error {
				_, err := ts.GetTabletMap(ctx, aliases, nil)
				return err
			},
			checkErr: func(t *testing.T, err error) {
				require.True(t, IsErrType(err, PartialResult), "err: %v", err)
			},
		},
		{
			name: "GetTabletList",
			call: func(ctx context.Context, ts *Server) error {
				_, err := ts.GetTabletList(ctx, aliases, nil)
				return err
			},
			checkErr: func(t *testing.T, err error) {
				require.True(t, IsErrType(err, PartialResult), "err: %v", err)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts, factory, _, _ := newBatchTestServerWithFactory(t, "zone-down")
			factory.createErrs["zone-down"] = NewError(Timeout, "zone-down")

			err := tc.call(t.Context(), ts)
			tc.checkErr(t, err)
			assert.Equal(t, 1, factory.creates("zone-down"))
		})
	}
}

// TestGetTabletMapAndListMultiCellPartialResult verifies multi-cell PartialResult handling and deterministic GetTabletList order.
func TestGetTabletMapAndListMultiCellPartialResult(t *testing.T) {
	ctx := t.Context()
	ts, _, cells := newBatchTestServer(t, "zone1", "zone2")
	t1 := newTestTablet("zone1", 1)
	t2 := newTestTablet("zone2", 2)
	failingAlias := &topodatapb.TabletAlias{Cell: "zone2", Uid: 3}
	cells["zone1"].putTablet(t, t1, stubVersion(1))
	cells["zone2"].putTablet(t, t2, stubVersion(2))
	failingPath := path.Join(TabletsPath, topoproto.TabletAliasString(failingAlias), TabletFile)
	cells["zone2"].getErrs[failingPath] = NewError(Timeout, failingPath)

	aliases := []*topodatapb.TabletAlias{t1.Alias, failingAlias, t2.Alias}

	tabletMap, err := ts.GetTabletMap(ctx, aliases, nil)
	require.True(t, IsErrType(err, PartialResult), "err: %v", err)
	require.Len(t, tabletMap, 2)
	assert.True(t, proto.Equal(t1, tabletMap[topoproto.TabletAliasString(t1.Alias)].Tablet))
	assert.True(t, proto.Equal(t2, tabletMap[topoproto.TabletAliasString(t2.Alias)].Tablet))

	tabletList, err := ts.GetTabletList(ctx, aliases, nil)
	require.True(t, IsErrType(err, PartialResult), "err: %v", err)
	require.Len(t, tabletList, 2)
	assert.True(t, proto.Equal(t1, tabletList[0].Tablet))
	assert.True(t, proto.Equal(t2, tabletList[1].Tablet))
}

// TestGetAllTabletsByAliasCancellation verifies cancellation handling, worker draining, and sibling cell cancellation.
func TestGetAllTabletsByAliasCancellation(t *testing.T) {
	t.Run("pre-canceled context issues no global or cell reads", func(t *testing.T) {
		ts, global, cells := newBatchTestServer(t, "zone1", "zone2")
		t1 := newTestTablet("zone1", 1)
		t2 := newTestTablet("zone2", 2)
		cells["zone1"].putTablet(t, t1, stubVersion(1))
		cells["zone2"].putTablet(t, t2, stubVersion(2))

		cancelCtx, cancel := context.WithCancel(t.Context())
		cancel()

		for _, aliases := range [][]*topodatapb.TabletAlias{
			{t1.Alias},
			{t1.Alias, t2.Alias},
		} {
			tablets, err := ts.GetAllTabletsByAlias(cancelCtx, aliases)
			require.ErrorIs(t, err, context.Canceled)
			assert.Nil(t, tablets)
		}

		gGets, gLists, _ := global.counts()
		assert.Zero(t, gGets)
		assert.Zero(t, gLists)
		for _, cell := range []string{"zone1", "zone2"} {
			cGets, cLists, _ := cells[cell].counts()
			assert.Zero(t, cGets, "cell %s", cell)
			assert.Zero(t, cLists, "cell %s", cell)
		}
	})

	t.Run("mid-flight cancellation waits for in-flight cell reads before returning", func(t *testing.T) {
		ts, _, cells := newBatchTestServer(t, "zone1")
		cell := cells["zone1"]
		const total = 2
		aliases := make([]*topodatapb.TabletAlias, total)
		for i := range total {
			tablet := newTestTablet("zone1", uint32(i+1))
			cell.putTablet(t, tablet, stubVersion(i+1))
			aliases[i] = tablet.Alias
		}

		gate := make(chan struct{})
		var closeGateOnce sync.Once
		closeGate := func() { closeGateOnce.Do(func() { close(gate) }) }

		entered := make(chan struct{}, total)
		cell.getHook = func(context.Context, string) error {
			entered <- struct{}{}
			<-gate
			return nil
		}

		cancelCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var (
			tablets  []*TabletInfo
			callErr  error
			finished atomic.Bool
		)
		done := make(chan struct{})
		go func() {
			defer close(done)
			tablets, callErr = ts.GetAllTabletsByAlias(cancelCtx, aliases)
			finished.Store(true)
		}()
		t.Cleanup(func() {
			cancel()
			closeGate()
			<-done
		})

		for range total {
			select {
			case <-entered:
			case <-done:
				require.FailNow(t, "GetAllTabletsByAlias returned before workers entered Get")
			case <-time.After(30 * time.Second):
				require.FailNow(t, "timed out waiting for workers to enter Get")
			}
		}

		cancel()
		assert.Never(t, finished.Load, 100*time.Millisecond, 5*time.Millisecond)

		closeGate()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			require.FailNow(t, "timed out waiting for GetAllTabletsByAlias after releasing gate")
		}

		require.ErrorIs(t, callErr, context.Canceled)
		assert.Nil(t, tablets)
		gets, lists, maxInFlight := cell.counts()
		assert.Equal(t, total, gets)
		assert.Equal(t, total, maxInFlight)
		assert.Zero(t, lists)
	})

	t.Run("mid-flight cancellation waits for in-flight global CellInfo read before returning", func(t *testing.T) {
		ts, global, cells := newBatchTestServer(t, "zone1")
		tablet := newTestTablet("zone1", 1)
		cells["zone1"].putTablet(t, tablet, stubVersion(1))

		gate := make(chan struct{})
		var closeGateOnce sync.Once
		closeGate := func() { closeGateOnce.Do(func() { close(gate) }) }

		entered := make(chan struct{}, 1)
		global.getHook = func(context.Context, string) error {
			entered <- struct{}{}
			<-gate
			return nil
		}

		cancelCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var (
			tablets  []*TabletInfo
			callErr  error
			finished atomic.Bool
		)
		done := make(chan struct{})
		go func() {
			defer close(done)
			tablets, callErr = ts.GetAllTabletsByAlias(cancelCtx, []*topodatapb.TabletAlias{tablet.Alias})
			finished.Store(true)
		}()
		t.Cleanup(func() {
			cancel()
			closeGate()
			<-done
		})

		select {
		case <-entered:
		case <-done:
			require.FailNow(t, "GetAllTabletsByAlias returned before global CellInfo Get started")
		case <-time.After(30 * time.Second):
			require.FailNow(t, "timed out waiting for global CellInfo Get")
		}

		cancel()
		assert.Never(t, finished.Load, 100*time.Millisecond, 5*time.Millisecond)

		closeGate()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			require.FailNow(t, "timed out waiting for GetAllTabletsByAlias after releasing global CellInfo Get")
		}

		require.ErrorIs(t, callErr, context.Canceled)
		assert.Nil(t, tablets)
	})

	t.Run("mid-flight cancellation during multi-cell global List returns context error", func(t *testing.T) {
		ts, global, cells := newBatchTestServer(t, "zone1", "zone2")
		t1 := newTestTablet("zone1", 1)
		t2 := newTestTablet("zone2", 2)
		cells["zone1"].putTablet(t, t1, stubVersion(1))
		cells["zone2"].putTablet(t, t2, stubVersion(2))

		cancelCtx, cancel := context.WithCancel(t.Context())
		global.listHook = func(_ context.Context, prefix string) error {
			cancel()
			return NewError(Interrupted, prefix)
		}

		tablets, err := ts.GetAllTabletsByAlias(cancelCtx, []*topodatapb.TabletAlias{t1.Alias, t2.Alias})
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, tablets)

		for _, cell := range []string{"zone1", "zone2"} {
			cGets, cLists, _ := cells[cell].counts()
			assert.Zero(t, cGets, "cell %s", cell)
			assert.Zero(t, cLists, "cell %s", cell)
		}
	})

	t.Run("error cancels sibling cell immediately without waiting for failing cell straggler", func(t *testing.T) {
		ts, _, cells := newBatchTestServer(t, "zone1", "zone2")
		failing := newTestTablet("zone1", 1)
		stalled := newTestTablet("zone1", 2)
		sibling := newTestTablet("zone2", 3)
		cells["zone1"].putTablet(t, stalled, stubVersion(2))
		cells["zone2"].putTablet(t, sibling, stubVersion(3))

		failingPath := path.Join(TabletsPath, topoproto.TabletAliasString(failing.Alias), TabletFile)
		stalledPath := path.Join(TabletsPath, topoproto.TabletAliasString(stalled.Alias), TabletFile)
		siblingPath := path.Join(TabletsPath, topoproto.TabletAliasString(sibling.Alias), TabletFile)
		cells["zone1"].getErrs[failingPath] = NewError(Timeout, failingPath)

		failGate := make(chan struct{})
		stalledGate := make(chan struct{})
		stalledEntered := make(chan struct{}, 1)
		siblingEntered := make(chan struct{}, 1)
		siblingCanceled := make(chan struct{}, 1)
		var (
			closeFailOnce    sync.Once
			closeStalledOnce sync.Once
		)
		closeFail := func() { closeFailOnce.Do(func() { close(failGate) }) }
		closeStalled := func() { closeStalledOnce.Do(func() { close(stalledGate) }) }

		cells["zone1"].getHook = func(_ context.Context, filePath string) error {
			switch filePath {
			case failingPath:
				<-failGate
			case stalledPath:
				stalledEntered <- struct{}{}
				<-stalledGate
			}
			return nil
		}
		cells["zone2"].getHook = func(ctx context.Context, filePath string) error {
			if filePath != siblingPath {
				return nil
			}
			siblingEntered <- struct{}{}
			<-ctx.Done()
			siblingCanceled <- struct{}{}
			return ctx.Err()
		}

		var (
			tablets []*TabletInfo
			callErr error
		)
		done := make(chan struct{})
		go func() {
			defer close(done)
			tablets, callErr = ts.GetAllTabletsByAlias(t.Context(), []*topodatapb.TabletAlias{
				failing.Alias,
				stalled.Alias,
				sibling.Alias,
			})
		}()
		t.Cleanup(func() {
			closeFail()
			closeStalled()
			<-done
		})

		select {
		case <-stalledEntered:
		case <-time.After(30 * time.Second):
			require.FailNow(t, "timed out waiting for stalled read to enter Get")
		}
		select {
		case <-siblingEntered:
		case <-time.After(30 * time.Second):
			require.FailNow(t, "timed out waiting for sibling cell read to enter Get")
		}

		closeFail()

		select {
		case <-siblingCanceled:
		case <-time.After(30 * time.Second):
			require.FailNow(t, "sibling cell read was not canceled while failing cell straggler was blocked")
		}

		closeStalled()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			require.FailNow(t, "timed out waiting for GetAllTabletsByAlias after releasing straggler")
		}

		require.True(t, IsErrType(callErr, Timeout), "err: %v", callErr)
		require.ErrorContains(t, callErr, "tablet "+topoproto.TabletAliasString(failing.Alias))
		assert.Nil(t, tablets)
	})
}

// TestGetTabletMapStopsDispatchingOnCancel calls getTabletMap directly without StatsConn to verify the batch reader bounds concurrency and stops dispatching on cancel.
func TestGetTabletMapStopsDispatchingOnCancel(t *testing.T) {
	ts := &Server{}
	cell := newBatchTestConn()
	concurrency := max(int(DefaultReadConcurrency), 1)
	total := concurrency * 2
	aliases := make([]*topodatapb.TabletAlias, total)
	for i := range total {
		tablet := newTestTablet("zone1", uint32(i+1))
		cell.putTablet(t, tablet, stubVersion(i+1))
		aliases[i] = tablet.Alias
	}

	gate := make(chan struct{})
	var closeGateOnce sync.Once
	closeGate := func() { closeGateOnce.Do(func() { close(gate) }) }
	entered := make(chan struct{}, total)
	cell.getHook = func(context.Context, string) error {
		entered <- struct{}{}
		<-gate
		return nil
	}

	cancelCtx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var (
		tabletMap map[string]*TabletInfo
		callErr   error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tabletMap, callErr = ts.getTabletMap(cancelCtx, aliases, nil, func(context.Context, string) (cellReader, error) {
			return cell, nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		closeGate()
		<-done
	})

	for range concurrency {
		select {
		case <-entered:
		case <-done:
			require.FailNow(t, "getTabletMap returned before workers entered Get")
		case <-time.After(30 * time.Second):
			require.FailNow(t, "timed out waiting for workers to enter Get")
		}
	}

	cancel()
	closeGate()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for getTabletMap after releasing gate")
	}

	require.True(t, IsErrType(callErr, PartialResult), "err: %v", callErr)
	assert.Len(t, tabletMap, concurrency)
	gets, _, maxInFlight := cell.counts()
	assert.Equal(t, concurrency, gets)
	assert.Equal(t, concurrency, maxInFlight)
}
