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
	"path"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpc "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
)

// repointConn is a fakeConn to a topo server at an address and root. As
// the global connection, it serves the cells' current CellInfo records:
// one by one with Get and ListDir, and all at once with List if list is
// set, or not at all if listErr is set; and the files in files. A Get of
// a path in stall waits until its channel is closed, or until the caller's
// context ends, unless stallIgnoresCtx is set, as zk2topo's Get ignores it.
type repointConn struct {
	fakeConn
	addr, root string
	closed     atomic.Bool

	mu              sync.Mutex
	cellInfos       map[string]*topodatapb.CellInfo
	files           map[string][]byte
	gets            int
	entered         []string
	served          []string
	list            []KVInfo
	listErr         error
	stall           map[string]chan struct{}
	stallIgnoresCtx bool
	// stallEntered, if set, is closed when a Get first starts to wait.
	stallEntered     chan struct{}
	stallEnteredOnce sync.Once
}

func (c *repointConn) Get(ctx context.Context, filePath string) ([]byte, Version, error) {
	c.mu.Lock()
	c.entered = append(c.entered, filePath)
	stalled := c.stall[filePath]
	ignoresCtx := c.stallIgnoresCtx
	c.mu.Unlock()
	if stalled != nil {
		if c.stallEntered != nil {
			c.stallEnteredOnce.Do(func() { close(c.stallEntered) })
		}
		if ignoresCtx {
			<-stalled
		} else {
			select {
			case <-stalled:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gets++
	c.served = append(c.served, filePath)
	for cell, ci := range c.cellInfos {
		if filePath == pathForCellInfo(cell) {
			contents, err := ci.MarshalVT()
			return contents, nil, err
		}
	}
	if contents, ok := c.files[filePath]; ok {
		return contents, nil, nil
	}
	return nil, nil, NewError(NoNode, filePath)
}

func (c *repointConn) ListDir(ctx context.Context, dirPath string, full bool) ([]DirEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if dirPath != CellsPath {
		return nil, NewError(NoNode, dirPath)
	}
	entries := make([]DirEntry, 0, len(c.cellInfos))
	for cell := range c.cellInfos {
		entries = append(entries, DirEntry{Name: cell})
	}
	return entries, nil
}

func (c *repointConn) List(ctx context.Context, filePathPrefix string) ([]KVInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.listErr != nil {
		return nil, c.listErr
	}
	return c.list, nil
}

func (c *repointConn) Close() {
	c.closed.Store(true)
}

// getCount returns the number of Gets served so far.
func (c *repointConn) getCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gets
}

// enteredCount returns the number of Gets started so far.
func (c *repointConn) enteredCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entered)
}

// hasEntered reports whether a Get of the path has started, served or not.
func (c *repointConn) hasEntered(filePath string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Contains(c.entered, filePath)
}

// hasServed reports whether a Get of the path has been served.
func (c *repointConn) hasServed(filePath string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Contains(c.served, filePath)
}

// repointFactory creates repointConns and records them.
type repointFactory struct {
	global *repointConn

	mu      sync.Mutex
	created []*repointConn
}

func (f *repointFactory) HasGlobalReadOnlyCell(serverAddr, root string) bool { return false }

func (f *repointFactory) Create(cell, serverAddr, root string) (Conn, error) {
	if cell == GlobalCell {
		return f.global, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	conn := &repointConn{addr: serverAddr, root: root}
	f.created = append(f.created, conn)
	return conn, nil
}

// TestGetPrimaryTabletsCancellation fills both cells' read limits with
// reads that ignore cancellation. The call must wait for them to finish
// but must not return the tablets as a successful result.
func TestGetPrimaryTabletsCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		global := &repointConn{
			cellInfos: map[string]*topodatapb.CellInfo{"zone1": {}, "zone2": {}},
			listErr:   NewError(NoImplementation, "List not supported"),
		}
		factory := &repointFactory{global: global}
		ts, err := NewWithFactory(factory, "", "")
		require.NoError(t, err)
		t.Cleanup(ts.Close)

		release := make(chan struct{})
		var shards []*ShardInfo
		for i, cell := range []string{"zone1", "zone2"} {
			_, err := ts.ConnForCell(ctx, cell)
			require.NoError(t, err)
			conn := factory.created[i]
			conn.stallIgnoresCtx = true
			conn.stall = make(map[string]chan struct{})
			conn.files = make(map[string][]byte)
			for range DefaultReadConcurrency {
				alias := &topodatapb.TabletAlias{Cell: cell, Uid: uint32(len(shards) + 1)}
				shards = append(shards, NewShardInfo("ks", strconv.Itoa(len(shards)), &topodatapb.Shard{PrimaryAlias: alias}, nil))
				file := path.Join(TabletsPath, topoproto.TabletAliasString(alias), TabletFile)
				conn.stall[file] = release
				conn.files[file], err = (&topodatapb.Tablet{Alias: alias}).MarshalVT()
				require.NoError(t, err)
			}
		}

		var got []*TabletInfo
		var getErr error
		var returned bool
		go func() {
			got, getErr = ts.GetPrimaryTablets(ctx, shards)
			returned = true
		}()
		synctest.Wait()
		for _, conn := range factory.created {
			assert.Equal(t, int(DefaultReadConcurrency), conn.enteredCount())
		}
		cancel()
		synctest.Wait()
		assert.False(t, returned, "returned with tablet reads still in flight")
		close(release)
		synctest.Wait()
		assert.True(t, returned)
		require.ErrorIs(t, getErr, context.Canceled)
		assert.Nil(t, got)
	})
}

// TestGetPrimaryTabletsWaitsForCellInfoRead verifies that GetPrimaryTablets
// waits for an in-flight CellInfo read that ignores cancellation before
// returning, so the read cannot outlive the call and touch a closed Server.
func TestGetPrimaryTabletsWaitsForCellInfoRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		zone1 := pathForCellInfo("zone1")
		global := &repointConn{
			cellInfos:       map[string]*topodatapb.CellInfo{"zone1": {}},
			stall:           map[string]chan struct{}{zone1: release},
			stallIgnoresCtx: true,
		}
		ts, err := NewWithFactory(&repointFactory{global: global}, "", "")
		require.NoError(t, err)
		t.Cleanup(ts.Close)
		shards := []*ShardInfo{
			NewShardInfo("ks", "-80", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 1}}, nil),
		}

		var got []*TabletInfo
		var getErr error
		var returned bool
		go func() {
			got, getErr = ts.GetPrimaryTablets(ctx, shards)
			returned = true
		}()
		synctest.Wait()
		require.True(t, global.hasEntered(zone1))
		cancel()
		synctest.Wait()
		assert.False(t, returned, "returned with CellInfo read still in flight")
		close(release)
		synctest.Wait()
		assert.True(t, returned)
		assert.True(t, global.hasServed(zone1))
		require.ErrorIs(t, vterrors.RootCause(getErr), context.Canceled)
		assert.Equal(t, vtrpc.Code_CANCELED, vterrors.Code(getErr))
		assert.Nil(t, got)
	})
}

// TestGetPrimaryTabletsFailureCancelsOtherCells verifies that a shard read
// failure cancels sibling reads in the same cell and in-flight reads in
// other cells immediately, even if another sibling in the failing cell
// ignores cancellation.
func TestGetPrimaryTabletsFailureCancelsOtherCells(t *testing.T) {
	t.Run("cancels sibling and other cells", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			global := &repointConn{
				cellInfos: map[string]*topodatapb.CellInfo{"zone1": {}, "zone2": {}, "zone3": {}},
				listErr:   NewError(NoImplementation, "List not supported"),
				stall:     map[string]chan struct{}{pathForCellInfo("zone2"): release},
			}
			factory := &repointFactory{global: global}
			ts, err := NewWithFactory(factory, "", "")
			require.NoError(t, err)
			t.Cleanup(ts.Close)
			_, err = ts.ConnForCell(t.Context(), "zone1")
			require.NoError(t, err)
			_, err = ts.ConnForCell(t.Context(), "zone3")
			require.NoError(t, err)
			missing := make(chan struct{})
			file := path.Join(TabletsPath, "zone1-0000000001", TabletFile)
			z1Sibling := path.Join(TabletsPath, "zone1-0000000004", TabletFile)
			factory.created[0].stall = map[string]chan struct{}{file: missing, z1Sibling: release}
			z3File := path.Join(TabletsPath, "zone3-0000000003", TabletFile)
			factory.created[1].stall = map[string]chan struct{}{z3File: release}
			shards := []*ShardInfo{
				NewShardInfo("ks", "-40", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 1}}, nil),
				NewShardInfo("ks", "40-80", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 4}}, nil),
				NewShardInfo("ks", "80-c0", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 2}}, nil),
				NewShardInfo("ks", "c0-", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone3", Uid: 3}}, nil),
			}

			var got []*TabletInfo
			var getErr error
			go func() { got, getErr = ts.GetPrimaryTablets(t.Context(), shards) }()
			synctest.Wait()
			assert.True(t, global.hasEntered(pathForCellInfo("zone2")))
			assert.True(t, factory.created[0].hasEntered(file))
			assert.True(t, factory.created[0].hasEntered(z1Sibling))
			assert.True(t, factory.created[1].hasEntered(z3File))
			close(missing)
			synctest.Wait()
			assert.True(t, IsErrType(vterrors.RootCause(getErr), NoNode), "got %v", getErr)
			assert.Nil(t, got)
			close(release)
			synctest.Wait()
			assert.False(t, global.hasServed(pathForCellInfo("zone2")))
			assert.False(t, factory.created[0].hasServed(z1Sibling))
			assert.False(t, factory.created[1].hasServed(z3File))
		})
	})

	t.Run("does not wait for stalled sibling before canceling other cells", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			otherCells := make(chan struct{})
			stalledSibling := make(chan struct{})
			global := &repointConn{
				cellInfos: map[string]*topodatapb.CellInfo{"zone1": {}, "zone2": {}, "zone3": {}},
				listErr:   NewError(NoImplementation, "List not supported"),
				stall:     map[string]chan struct{}{pathForCellInfo("zone2"): otherCells},
			}
			factory := &repointFactory{global: global}
			ts, err := NewWithFactory(factory, "", "")
			require.NoError(t, err)
			t.Cleanup(ts.Close)
			_, err = ts.ConnForCell(t.Context(), "zone1")
			require.NoError(t, err)
			_, err = ts.ConnForCell(t.Context(), "zone3")
			require.NoError(t, err)
			missing := make(chan struct{})
			file := path.Join(TabletsPath, "zone1-0000000001", TabletFile)
			z1Stalled := path.Join(TabletsPath, "zone1-0000000004", TabletFile)
			factory.created[0].stallIgnoresCtx = true
			factory.created[0].stall = map[string]chan struct{}{file: missing, z1Stalled: stalledSibling}
			z3File := path.Join(TabletsPath, "zone3-0000000003", TabletFile)
			factory.created[1].stall = map[string]chan struct{}{z3File: otherCells}
			shards := []*ShardInfo{
				NewShardInfo("ks", "-40", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 1}}, nil),
				NewShardInfo("ks", "40-80", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 4}}, nil),
				NewShardInfo("ks", "80-c0", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 2}}, nil),
				NewShardInfo("ks", "c0-", &topodatapb.Shard{PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone3", Uid: 3}}, nil),
			}

			var got []*TabletInfo
			var getErr error
			var returned bool
			go func() {
				got, getErr = ts.GetPrimaryTablets(t.Context(), shards)
				returned = true
			}()
			synctest.Wait()
			assert.True(t, global.hasEntered(pathForCellInfo("zone2")))
			assert.True(t, factory.created[0].hasEntered(file))
			assert.True(t, factory.created[0].hasEntered(z1Stalled))
			assert.True(t, factory.created[1].hasEntered(z3File))
			close(missing)
			synctest.Wait()
			assert.False(t, returned, "returned with stalled sibling read still in flight")
			close(otherCells)
			synctest.Wait()
			assert.False(t, global.hasServed(pathForCellInfo("zone2")))
			assert.False(t, factory.created[1].hasServed(z3File))
			close(stalledSibling)
			synctest.Wait()
			assert.True(t, returned)
			assert.True(t, IsErrType(vterrors.RootCause(getErr), NoNode), "got %v", getErr)
			assert.Nil(t, got)
		})
	})
}

// TestGetPrimaryTabletsAfterRepoint verifies that when a cell's cached
// connection was replaced after the CellInfo snapshot was read,
// GetPrimaryTablets reuses the fallback connection across all shards in
// that cell with a single fallback CellInfo read.
func TestGetPrimaryTabletsAfterRepoint(t *testing.T) {
	ctx := t.Context()
	ciA := &topodatapb.CellInfo{ServerAddress: "a:2379", Root: "/a"}
	ciB := &topodatapb.CellInfo{ServerAddress: "b:2379", Root: "/b"}
	ci2 := &topodatapb.CellInfo{ServerAddress: "c:2379", Root: "/c"}
	rawA, err := ciA.MarshalVT()
	require.NoError(t, err)
	raw2, err := ci2.MarshalVT()
	require.NoError(t, err)

	global := &repointConn{
		cellInfos: map[string]*topodatapb.CellInfo{"zone1": ciB, "zone2": ci2},
		list: []KVInfo{
			{Key: []byte("/global/" + pathForCellInfo("zone1")), Value: rawA},
			{Key: []byte("/global/" + pathForCellInfo("zone2")), Value: raw2},
		},
	}
	factory := &repointFactory{global: global}
	ts, err := NewWithFactory(factory, "global:2379", "/global")
	require.NoError(t, err)
	t.Cleanup(ts.Close)

	_, err = ts.ConnForCell(ctx, "zone1")
	require.NoError(t, err)
	_, err = ts.ConnForCell(ctx, "zone2")
	require.NoError(t, err)
	require.Equal(t, 2, global.getCount())

	factory.created[0].files = make(map[string][]byte)
	factory.created[1].files = make(map[string][]byte)
	var shards []*ShardInfo
	for uid := uint32(1); uid <= 4; uid++ {
		alias := &topodatapb.TabletAlias{Cell: "zone1", Uid: uid}
		shards = append(shards, NewShardInfo("ks", strconv.Itoa(len(shards)), &topodatapb.Shard{PrimaryAlias: alias}, nil))
		file := path.Join(TabletsPath, topoproto.TabletAliasString(alias), TabletFile)
		factory.created[0].files[file], err = (&topodatapb.Tablet{Alias: alias}).MarshalVT()
		require.NoError(t, err)
	}
	z2Alias := &topodatapb.TabletAlias{Cell: "zone2", Uid: 5}
	shards = append(shards, NewShardInfo("ks", strconv.Itoa(len(shards)), &topodatapb.Shard{PrimaryAlias: z2Alias}, nil))
	z2File := path.Join(TabletsPath, topoproto.TabletAliasString(z2Alias), TabletFile)
	factory.created[1].files[z2File], err = (&topodatapb.Tablet{Alias: z2Alias}).MarshalVT()
	require.NoError(t, err)

	got, err := ts.GetPrimaryTablets(ctx, shards)
	require.NoError(t, err)
	require.Len(t, got, len(shards))
	for i, shard := range shards {
		assert.Equal(t, topoproto.TabletAliasString(shard.PrimaryAlias), topoproto.TabletAliasString(got[i].Alias))
	}
	assert.Equal(t, 3, global.getCount(), "fallback CellInfo read should run once for the repointed cell")
	assert.Len(t, factory.created, 2, "no connection to superseded cell address should be created")
}

// TestConnForCellInfosAfterRepoint checks what connForCellInfos does with a
// CellInfo read before another caller re-pointed the cell and connected to
// it: it returns the newer connection rather than closing it and
// reinstalling a connection to the superseded address, by reading the
// CellInfo again as ConnForCell does. With no connection to the cell yet,
// or one matching the CellInfo, it connects from the CellInfo it has.
func TestConnForCellInfosAfterRepoint(t *testing.T) {
	ctx := t.Context()
	const cell = "zone1"
	ciA := &topodatapb.CellInfo{ServerAddress: "a:2379", Root: "/a"}
	ciB := &topodatapb.CellInfo{ServerAddress: "b:2379", Root: "/b"}
	factory := &repointFactory{global: &repointConn{cellInfos: map[string]*topodatapb.CellInfo{cell: ciA}}}
	ts, err := NewWithFactory(factory, "global:2379", "/global")
	require.NoError(t, err)
	t.Cleanup(ts.Close)

	// The record is read while the cell is at A: one Get, waited for by
	// the first read of the cell.
	cis := ts.readCellInfos(ctx, []string{cell}, false)
	require.NoError(t, cis.err)
	_, err = cis.get(ctx, cell)
	require.NoError(t, err)
	require.Equal(t, 1, factory.global.getCount())

	// No connection to the cell yet: connect to A from the record, with no
	// further read of it.
	connA, err := ts.connForCellInfos(cis)(ctx, cell)
	require.NoError(t, err)
	require.Len(t, factory.created, 1)
	assert.Equal(t, ciA.ServerAddress, factory.created[0].addr)
	assert.Equal(t, 1, factory.global.getCount())

	// The connection matches the record: the same connection, no read.
	conn, err := ts.connForCellInfos(cis)(ctx, cell)
	require.NoError(t, err)
	assert.Same(t, connA, conn)
	assert.Equal(t, 1, factory.global.getCount())

	// Another caller re-points the cell to B and connects to it, closing
	// the connection to A.
	factory.global.mu.Lock()
	factory.global.cellInfos[cell] = ciB
	factory.global.mu.Unlock()
	connB, err := ts.ConnForCell(ctx, cell)
	require.NoError(t, err)
	require.Len(t, factory.created, 2)
	assert.True(t, factory.created[0].closed.Load(), "the connection to A is closed")
	assert.Equal(t, 2, factory.global.getCount())

	// The record read before the re-point is stale: read it again and
	// return the connection to B, which stays open and installed.
	conn, err = ts.connForCellInfos(cis)(ctx, cell)
	require.NoError(t, err)
	assert.Same(t, connB, conn)
	assert.Equal(t, 3, factory.global.getCount(), "the CellInfo is read again")
	assert.Len(t, factory.created, 2, "no connection to A is created")
	assert.False(t, factory.created[1].closed.Load(), "the connection to B stays open")
	again, err := ts.ConnForCell(ctx, cell)
	require.NoError(t, err)
	assert.Same(t, connB, again)
}

// TestReadCellInfosFromList checks what readCellInfos keeps from one List
// of the cells path: the CellInfo of each cell asked for, or of every cell,
// skipping the other files under a cell and the entries of sibling paths
// that share the prefix, such as cells_aliases; the decode error of a
// record that is not a CellInfo; and a NoNode error for a cell with no
// record.
func TestReadCellInfosFromList(t *testing.T) {
	ctx := t.Context()
	ciA := &topodatapb.CellInfo{ServerAddress: "a:2379", Root: "/a"}
	ciB := &topodatapb.CellInfo{ServerAddress: "b:2379", Root: "/b"}
	a, err := ciA.MarshalVT()
	require.NoError(t, err)
	b, err := ciB.MarshalVT()
	require.NoError(t, err)
	global := &repointConn{cellInfos: map[string]*topodatapb.CellInfo{"zone1": ciA, "zone2": ciB}, list: []KVInfo{
		{Key: []byte("/global/" + pathForCellInfo("zone1")), Value: a},
		{Key: []byte("/global/" + pathForCellInfo("zone2")), Value: b},
		{Key: []byte("/global/" + pathForCellInfo("zone3")), Value: []byte{0xff, 0xff, 0xff}},
		{Key: []byte("/global/cells/zone1/locks/123"), Value: []byte("lock")},
		{Key: []byte("/global/cells_aliases/region1/CellsAlias"), Value: []byte("alias")},
	}}
	ts, err := NewWithFactory(&repointFactory{global: global}, "global:2379", "/global")
	require.NoError(t, err)
	t.Cleanup(ts.Close)

	t.Run("every cell", func(t *testing.T) {
		cis := ts.readCellInfos(ctx, nil, false)
		require.NoError(t, cis.err)
		assert.Equal(t, []string{"zone1", "zone2", "zone3"}, cis.cells())
		ci, err := cis.get(ctx, "zone1")
		require.NoError(t, err)
		assert.Equal(t, ciA.ServerAddress, ci.ServerAddress)
		ci, err = cis.get(ctx, "zone2")
		require.NoError(t, err)
		assert.Equal(t, ciB.ServerAddress, ci.ServerAddress)
		_, err = cis.get(ctx, "zone3")
		require.ErrorContains(t, err, "invalid CellInfo")
		_, err = cis.get(ctx, "zone4")
		assert.True(t, IsErrType(err, NoNode), "zone4: %v", err)
		assert.Zero(t, global.getCount(), "no Get")
	})

	t.Run("some cells", func(t *testing.T) {
		cis := ts.readCellInfos(ctx, []string{"zone1", "zone4"}, false)
		require.NoError(t, cis.err)
		assert.Equal(t, []string{"zone1"}, cis.cells(), "zone3's bad record is not decoded")
		_, err := cis.get(ctx, "zone3")
		assert.True(t, IsErrType(err, NoNode), "zone3 was not asked for: %v", err)
		assert.Zero(t, global.getCount(), "no Get")
	})

	t.Run("one cell", func(t *testing.T) {
		global.listErr = NewError(Timeout, CellsPath)
		cis := ts.readCellInfos(ctx, []string{"zone1"}, false)
		require.NoError(t, cis.err)
		ci, err := cis.get(ctx, "zone1")
		require.NoError(t, err)
		assert.Equal(t, ciA.ServerAddress, ci.ServerAddress)
		assert.Equal(t, 1, global.getCount(), "one cell is read with one Get, not a List")
	})
}

// TestReadCellInfosFallbackPerCell checks the cell-by-cell fallback on a
// topo server without List: readCellInfos returns at once, a cell's Get
// starts when the cell is first needed, and a cell's record waits for that
// cell's Get only, so one Get that stalls until the deadline holds up
// neither the caller nor the other cells.
func TestReadCellInfosFallbackPerCell(t *testing.T) {
	ctx := t.Context()
	ciA := &topodatapb.CellInfo{ServerAddress: "a:2379", Root: "/a"}
	ciB := &topodatapb.CellInfo{ServerAddress: "b:2379", Root: "/b"}
	stalled := make(chan struct{})
	global := &repointConn{
		cellInfos: map[string]*topodatapb.CellInfo{"zone1": ciA, "zone2": ciB},
		listErr:   NewError(NoImplementation, "List not supported"),
		stall:     map[string]chan struct{}{pathForCellInfo("zone2"): stalled},
	}
	ts, err := NewWithFactory(&repointFactory{global: global}, "global:2379", "/global")
	require.NoError(t, err)
	t.Cleanup(ts.Close)

	// The cells are listed and the caller goes on; no Get has started.
	cis := ts.readCellInfos(ctx, nil, false)
	require.NoError(t, cis.err)
	assert.Equal(t, []string{"zone1", "zone2"}, cis.cells())

	// zone1's record is there as soon as its own Get returns.
	ci, err := cis.get(ctx, "zone1")
	require.NoError(t, err)
	assert.Equal(t, ciA.ServerAddress, ci.ServerAddress)

	// zone2's Get stalls: a read of zone2 waits for it, up to its deadline.
	shortCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = cis.get(shortCtx, "zone2")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Once the Get returns, the record is there for later reads, and the
	// caller's wait for the reads it started returns.
	close(stalled)
	ci, err = cis.get(ctx, "zone2")
	require.NoError(t, err)
	assert.Equal(t, ciB.ServerAddress, ci.ServerAddress)
	cis.wait()
	assert.Equal(t, 2, global.getCount(), "both Gets have returned")

	// A read starts only when its cell is first needed: a call that fails
	// before that, such as on GetShard, has nothing to wait for. A read
	// that was started and is still in flight when the call returns is
	// canceled by wait, which returns once it has.
	global.mu.Lock()
	global.stall[pathForCellInfo("zone1")] = make(chan struct{})
	global.mu.Unlock()
	cis = ts.readCellInfos(ctx, nil, false)
	done := make(chan struct{})
	go func() {
		defer close(done)
		cis.wait()
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "wait blocked with no read started")
	}
	assert.Equal(t, 2, global.getCount(), "no Get started")

	cis = ts.readCellInfos(ctx, nil, false)
	shortCtx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = cis.get(shortCtx, "zone1")
	require.ErrorIs(t, err, context.DeadlineExceeded, "zone1's Get now stalls")
	done = make(chan struct{})
	go func() {
		defer close(done)
		cis.wait()
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "wait did not cancel the stalled read")
	}

	// A cell with no record gets NoNode, as GetCellInfo returns.
	cis = ts.readCellInfos(ctx, []string{"zone3"}, false)
	_, err = cis.get(ctx, "zone3")
	assert.True(t, IsErrType(err, NoNode), "zone3: %v", err)
}

// TestShardReadReturnsAtOnceWhenShardIsMissing checks a read that fails
// before it needs any cell's record, on a topo server without List: while
// the shard record's Get is held open, no cell's CellInfo Get starts, and
// once the shard record is found missing, GetTabletsByShard returns its
// NoNode at once, having started no CellInfo read, as on main, which reads
// no CellInfo before the shard record. Were the reads started up front,
// one would start while the shard record is still being read, whether or
// not wait cancelled it afterwards.
func TestShardReadReturnsAtOnceWhenShardIsMissing(t *testing.T) {
	ctx := t.Context()
	shardRecord := shardFilePath("ks", "0")
	zone1, zone2 := pathForCellInfo("zone1"), pathForCellInfo("zone2")
	shardStalled := make(chan struct{})
	global := &repointConn{
		cellInfos: map[string]*topodatapb.CellInfo{
			"zone1": {ServerAddress: "a:2379", Root: "/a"},
			"zone2": {ServerAddress: "b:2379", Root: "/b"},
		},
		listErr:      NewError(NoImplementation, "List not supported"),
		stall:        map[string]chan struct{}{shardRecord: shardStalled},
		stallEntered: make(chan struct{}),
	}
	ts, err := NewWithFactory(&repointFactory{global: global}, "global:2379", "/global")
	require.NoError(t, err)
	t.Cleanup(ts.Close)

	done := make(chan error, 1)
	go func() {
		_, err := ts.GetTabletsByShard(ctx, "ks", "0")
		done <- err
	}()

	// The shard record is being read: no cell's record is, since none is
	// needed yet.
	select {
	case <-global.stallEntered:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the shard record's Get never started")
	}
	assert.Never(t, func() bool {
		return global.hasEntered(zone1) || global.hasEntered(zone2)
	}, 500*time.Millisecond, 10*time.Millisecond, "a CellInfo Get started while the shard record was being read; entered: %v", global.entered)

	// The shard record is missing: the call returns at once, still with no
	// CellInfo read.
	close(shardStalled)
	select {
	case err := <-done:
		assert.True(t, IsErrType(err, NoNode), "GetTabletsByShard: %v", err)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "GetTabletsByShard did not return once the shard record was found missing")
	}
	assert.False(t, global.hasEntered(zone1) || global.hasEntered(zone2), "a CellInfo Get started; entered: %v", global.entered)
	assert.Equal(t, 1, global.getCount(), "only the shard record was read")
}

// TestShardReadWaitsForTheReadItNeeded checks the case that wait guards,
// for each read that spans cells: a CellInfo read that the call needed and
// that is still in flight when the call returns at its deadline. On
// ZooKeeper that read ignores the canceled context, so the call waits for
// it rather than let it outlive the call and use the global connection
// after the caller closes the Server. Here zone2's Get stalls, ignoring
// ctx; once it is waiting, the call's context is canceled, and the Get is
// released only after that. The call returns with PartialResult only once
// that Get has been served. Nothing here depends on how fast the worker
// is: the cancel waits for the stall and the assertions are on what had
// happened by the return.
func TestShardReadWaitsForTheReadItNeeded(t *testing.T) {
	aliases := []*topodatapb.TabletAlias{{Cell: "zone1", Uid: 1}, {Cell: "zone2", Uid: 2}}
	reads := []struct {
		name string
		read func(ctx context.Context, ts *Server) error
	}{
		{"FindAllTabletAliasesInShardByCell", func(ctx context.Context, ts *Server) error {
			_, err := ts.FindAllTabletAliasesInShardByCell(ctx, "ks", "0", nil)
			return err
		}},
		{"GetTabletsByShardCell", func(ctx context.Context, ts *Server) error {
			_, err := ts.GetTabletsByShardCell(ctx, "ks", "0", nil)
			return err
		}},
		{"GetTabletMapForShardByCell", func(ctx context.Context, ts *Server) error {
			_, err := ts.GetTabletMapForShardByCell(ctx, "ks", "0", nil)
			return err
		}},
		{"GetTabletMap", func(ctx context.Context, ts *Server) error {
			_, err := ts.GetTabletMap(ctx, aliases, nil)
			return err
		}},
		{"GetTabletList", func(ctx context.Context, ts *Server) error {
			_, err := ts.GetTabletList(ctx, aliases, nil)
			return err
		}},
	}
	shardRecord, err := (&topodatapb.Shard{}).MarshalVT()
	require.NoError(t, err)
	zone2 := pathForCellInfo("zone2")

	for _, tt := range reads {
		t.Run(tt.name, func(t *testing.T) {
			stalled := make(chan struct{})
			global := &repointConn{
				cellInfos: map[string]*topodatapb.CellInfo{
					"zone1": {ServerAddress: "a:2379", Root: "/a"},
					"zone2": {ServerAddress: "b:2379", Root: "/b"},
				},
				files:           map[string][]byte{shardFilePath("ks", "0"): shardRecord},
				listErr:         NewError(NoImplementation, "List not supported"),
				stall:           map[string]chan struct{}{zone2: stalled},
				stallIgnoresCtx: true,
				stallEntered:    make(chan struct{}),
			}
			ts, err := NewWithFactory(&repointFactory{global: global}, "global:2379", "/global")
			require.NoError(t, err)
			t.Cleanup(ts.Close)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			released := make(chan time.Time, 1)
			go func() {
				// Once zone2's Get is stalled, the call's deadline passes;
				// the Get is served a while later. A call that did not
				// wait for it would return in between.
				select {
				case <-global.stallEntered:
				case <-time.After(30 * time.Second):
					return
				}
				cancel()
				time.Sleep(200 * time.Millisecond)
				at := time.Now()
				close(stalled)
				released <- at
			}()
			err = tt.read(ctx, ts)
			returned := time.Now()
			require.True(t, IsErrType(err, PartialResult), "%s: %v", tt.name, err)
			assert.True(t, global.hasServed(zone2), "the call returned before zone2's Get was served; served: %v", global.served)
			select {
			case at := <-released:
				assert.False(t, returned.Before(at), "returned %v before the stalled Get was released at %v", returned, at)
			case <-time.After(30 * time.Second):
				require.FailNow(t, "zone2's Get never stalled")
			}
		})
	}
}
