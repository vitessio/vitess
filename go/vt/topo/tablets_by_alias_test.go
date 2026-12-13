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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo/topoproto"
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

// List returns stored files matching filePathPrefix.
func (c *batchTestConn) List(ctx context.Context, filePathPrefix string) ([]KVInfo, error) {
	c.mu.Lock()
	c.listCount++
	defer c.mu.Unlock()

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
