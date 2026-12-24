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

package topo_test

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// downFactory wraps a memorytopo factory so that connecting a cell to a root under /down fails, so that
// closedProbePath on a cell connection reports whether the connection was closed, and so that closing a cell
// connection twice fails the test, as it panics on etcd2topo.
type downFactory struct {
	*memorytopo.Factory
	t           *testing.T
	failedDials atomic.Int64
}

const closedProbePath = "__closed_probe__"

func (f *downFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	if cell != topo.GlobalCell && strings.HasPrefix(root, "/down") {
		f.failedDials.Add(1)
		return nil, errors.New("topo server unreachable")
	}
	conn, err := f.Factory.Create(cell, serverAddr, root)
	if err != nil || cell == topo.GlobalCell {
		return conn, err
	}
	return &closeTrackingConn{Conn: conn, t: f.t}, nil
}

type closeTrackingConn struct {
	topo.Conn
	t      *testing.T
	closed atomic.Bool
}

func (c *closeTrackingConn) Close() {
	if c.closed.Swap(true) {
		c.t.Errorf("cell connection closed twice")
		return
	}
	c.Conn.Close()
}

func (c *closeTrackingConn) Get(ctx context.Context, filePath string) ([]byte, topo.Version, error) {
	if filePath == closedProbePath {
		return fmt.Append(nil, c.closed.Load()), nil, nil
	}
	return c.Conn.Get(ctx, filePath)
}

func repointCell(t *testing.T, ts *topo.Server, cell, root string) {
	require.NoError(t, ts.UpdateCellInfoFields(t.Context(), cell, func(ci *topodatapb.CellInfo) error {
		ci.Root = root
		return nil
	}))
}

// assertClosed checks whether a connection from a downFactory was closed.
func assertClosed(t *testing.T, conn topo.Conn, want bool, msg string) {
	closed, _, err := conn.Get(t.Context(), closedProbePath)
	require.NoError(t, err)
	assert.Equal(t, strconv.FormatBool(want), string(closed), msg)
}

// TestGetPrimaryTabletsColdCellFailure verifies that when a cold cell's
// server is unreachable or its CellInfo cannot be read, GetPrimaryTablets
// attempts the dial or CellInfo read only once across all shards in that
// cell.
func TestGetPrimaryTabletsColdCellFailure(t *testing.T) {
	ctx := t.Context()
	shards := make([]*topo.ShardInfo, 64)
	for i := range shards {
		alias := &topodatapb.TabletAlias{Cell: "zone1", Uid: uint32(i + 1)}
		shards[i] = topo.NewShardInfo("ks", strconv.Itoa(i), &topodatapb.Shard{PrimaryAlias: alias}, nil)
	}

	newColdCellServer := func(t *testing.T) (*topo.Server, *memorytopo.Factory, *downFactory) {
		t.Helper()
		mem, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
		t.Cleanup(mem.Close)
		repointCell(t, mem, "zone1", "/down")
		down := &downFactory{Factory: factory, t: t}
		ts, err := topo.NewWithFactory(down, "", "")
		require.NoError(t, err)
		t.Cleanup(ts.Close)
		return ts, factory, down
	}

	t.Run("unreachable server", func(t *testing.T) {
		ts, _, down := newColdCellServer(t)
		got, err := ts.GetPrimaryTablets(ctx, shards)
		assert.EqualValues(t, 1, down.failedDials.Load())
		assert.Nil(t, got)
		require.ErrorContains(t, err, "topo server unreachable")
		require.ErrorContains(t, err, "unable to get connection for cell zone1")
	})

	t.Run("unreadable cell info", func(t *testing.T) {
		ts, factory, _ := newColdCellServer(t)
		factory.GetCallStats().ResetAll()
		factory.AddOperationError(memorytopo.Get, topo.CellInfoFile, topo.NewError(topo.Timeout, "zone1"))
		got, err := ts.GetPrimaryTablets(ctx, shards)
		assert.Equal(t, map[string]int64{"Get": 1}, factory.GetCallStats().Counts())
		assert.Nil(t, got)
		require.ErrorContains(t, err, "unable to get connection for cell zone1")
		assert.True(t, topo.IsErrType(vterrors.RootCause(err), topo.Timeout))
	})
}

// TestConnForCellPointedBackAfterFailedReplacement verifies that when a cell is re-pointed at a topo server
// that can't be reached, ConnForCell keeps the cached connection open, so that the watches on it keep running
// and no later call closes it again, and that once the cell is pointed back, ConnForCell returns that same
// connection.
func TestConnForCellPointedBackAfterFailedReplacement(t *testing.T) {
	ctx := t.Context()
	_, memFactory := memorytopo.NewServerAndFactory(ctx, "zone1")
	ts, err := topo.NewWithFactory(&downFactory{Factory: memFactory, t: t}, "", "")
	require.NoError(t, err)
	t.Cleanup(ts.Close)
	ci, err := ts.GetCellInfo(ctx, "zone1", true /*strongRead*/)
	require.NoError(t, err)

	conn, err := ts.ConnForCell(ctx, "zone1")
	require.NoError(t, err)

	repointCell(t, ts, "zone1", "/down")
	_, err = ts.ConnForCell(ctx, "zone1")
	require.Error(t, err)
	_, err = ts.ConnForCell(ctx, "zone1")
	require.Error(t, err)
	assertClosed(t, conn, false, "ConnForCell closed the cached connection although connecting to the new topo server failed")

	repointCell(t, ts, "zone1", ci.Root)
	got, err := ts.ConnForCell(ctx, "zone1")
	require.NoError(t, err)
	assert.Same(t, conn, got, "ConnForCell did not return the cached connection once the cell was pointed back")
	assertClosed(t, got, false, "ConnForCell returned a closed connection")
}

// TestConnForCellReplacementClosesReplacedConn verifies that when a cell is re-pointed at a topo server that
// can be reached, whether by changing its root or only its address, ConnForCell returns a connection to it and
// closes the connection it replaced.
func TestConnForCellReplacementClosesReplacedConn(t *testing.T) {
	repoints := []struct {
		name    string
		repoint func(ci *topodatapb.CellInfo)
	}{
		{"root", func(ci *topodatapb.CellInfo) { ci.Root = "/zone1-moved" }},
		{"address only", func(ci *topodatapb.CellInfo) { ci.ServerAddress = "zone1-moved:2379" }},
	}
	for _, r := range repoints {
		t.Run(r.name, func(t *testing.T) {
			ctx := t.Context()
			_, memFactory := memorytopo.NewServerAndFactory(ctx, "zone1")
			ts, err := topo.NewWithFactory(&downFactory{Factory: memFactory, t: t}, "", "")
			require.NoError(t, err)
			t.Cleanup(ts.Close)

			conn, err := ts.ConnForCell(ctx, "zone1")
			require.NoError(t, err)

			require.NoError(t, ts.UpdateCellInfoFields(ctx, "zone1", func(ci *topodatapb.CellInfo) error {
				r.repoint(ci)
				return nil
			}))
			got, err := ts.ConnForCell(ctx, "zone1")
			require.NoError(t, err)
			require.NotSame(t, conn, got, "ConnForCell returned the connection to the topo server the cell pointed at before")
			assertClosed(t, conn, true, "ConnForCell did not close the connection it replaced")
			assertClosed(t, got, false, "ConnForCell returned a closed connection")
		})
	}
}

// TestConnForCellConcurrentWithReadOnly verifies that SetReadOnly and IsReadOnly, which srvtopo's read-only
// server calls on every GetTopoServer, are safe alongside ConnForCell replacing cell connections and writes
// through them checking their read-only state.
func TestConnForCellConcurrentWithReadOnly(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
	t.Cleanup(ts.Close)
	other, err := topo.NewWithFactory(factory, "", "")
	require.NoError(t, err)
	t.Cleanup(other.Close)

	const iterations = 200
	var wg sync.WaitGroup
	var connErr, readOnlyErr error
	wg.Go(func() {
		for i := range iterations {
			// Another process re-points the cell, so ConnForCell replaces its connection.
			if err := other.UpdateCellInfoFields(ctx, "zone1", func(ci *topodatapb.CellInfo) error {
				ci.Root = fmt.Sprintf("/zone1-%d", i)
				return nil
			}); err != nil {
				connErr = err
				return
			}
			conn, err := ts.ConnForCell(ctx, "zone1")
			if err != nil {
				connErr = err
				return
			}
			// Checks the connection's read-only state; the outcome depends on timing.
			_, _ = conn.Create(ctx, "read_only_probe", nil)
		}
	})
	wg.Go(func() {
		for range iterations {
			if err := ts.SetReadOnly(true); err != nil {
				readOnlyErr = err
				return
			}
			if _, err := ts.IsReadOnly(); err != nil {
				readOnlyErr = err
				return
			}
		}
	})
	wg.Wait()
	require.NoError(t, connErr)
	require.NoError(t, readOnlyErr)
}

// TestConnForCellNewConnKeepsReadOnly verifies that once the Server is read-only, a connection ConnForCell
// creates afterwards is read-only too, both for a cell re-pointed by another process and for a cell this
// Server connects to for the first time, and that SetReadOnly(false) makes those connections writable again.
func TestConnForCellNewConnKeepsReadOnly(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1", "zone2")
	t.Cleanup(ts.Close)
	other, err := topo.NewWithFactory(factory, "", "")
	require.NoError(t, err)
	t.Cleanup(other.Close)

	conn, err := ts.ConnForCell(ctx, "zone1")
	require.NoError(t, err)
	require.NoError(t, ts.SetReadOnly(true))

	// assertReadOnly tries every kind of write that StatsConn guards; the lock calls all go through internalLock.
	assertReadOnly := func(t *testing.T, conn topo.Conn) {
		writes := []struct {
			name  string
			write func() error
		}{
			{"Create", func() error { _, err := conn.Create(ctx, "read_only_probe", nil); return err }},
			{"Update", func() error { _, err := conn.Update(ctx, "read_only_probe", nil, nil); return err }},
			{"Delete", func() error { return conn.Delete(ctx, "read_only_probe", nil) }},
			{"Lock", func() error { _, err := conn.Lock(ctx, "read_only_probe", "contents"); return err }},
		}
		for _, w := range writes {
			err := w.write()
			assert.Equal(t, vtrpcpb.Code_READ_ONLY, vterrors.Code(err), "%s through the connection was not rejected: %v", w.name, err)
		}
	}

	t.Run("re-pointed cell", func(t *testing.T) {
		repointCell(t, other, "zone1", "/zone1-moved")
		got, err := ts.ConnForCell(ctx, "zone1")
		require.NoError(t, err)
		require.NotSame(t, conn, got)
		assertReadOnly(t, got)
	})

	t.Run("first connection to a cell", func(t *testing.T) {
		got, err := ts.ConnForCell(ctx, "zone2")
		require.NoError(t, err)
		assertReadOnly(t, got)
	})

	t.Run("SetReadOnly(false)", func(t *testing.T) {
		require.NoError(t, ts.SetReadOnly(false))
		for _, cell := range []string{"zone1", "zone2"} {
			got, err := ts.ConnForCell(ctx, cell)
			require.NoError(t, err)
			_, err = got.Create(ctx, "read_only_probe", nil)
			assert.NoError(t, err, "a write through the %s connection was rejected", cell)
		}
	})
}

// gatedCellInfoFactory wraps a memorytopo factory so that reading zone1's CellInfo through the global connection
// pauses after the read, until the test releases it, and so that it counts the cell connections it creates.
type gatedCellInfoFactory struct {
	*memorytopo.Factory
	read      chan struct{}
	release   chan struct{}
	cellConns atomic.Int32
}

func (f *gatedCellInfoFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	conn, err := f.Factory.Create(cell, serverAddr, root)
	if err != nil {
		return conn, err
	}
	if cell != topo.GlobalCell {
		f.cellConns.Add(1)
		return conn, nil
	}
	return &gatedGlobalConn{Conn: conn, f: f}, nil
}

type gatedGlobalConn struct {
	topo.Conn
	f *gatedCellInfoFactory
}

func (c *gatedGlobalConn) Get(ctx context.Context, filePath string) ([]byte, topo.Version, error) {
	contents, version, err := c.Conn.Get(ctx, filePath)
	if filePath == path.Join(topo.CellsPath, "zone1", topo.CellInfoFile) {
		c.f.read <- struct{}{}
		<-c.f.release
	}
	return contents, version, err
}

// TestConnForCellClosedDuringLookup verifies that a ConnForCell that has already read the cell's CellInfo when the
// server is closed returns topo.Interrupted and creates no connection: Close has already closed the cell connections,
// so a connection created afterwards would never be closed.
func TestConnForCellClosedDuringLookup(t *testing.T) {
	ctx := t.Context()
	_, memFactory := memorytopo.NewServerAndFactory(ctx, "zone1")
	f := &gatedCellInfoFactory{Factory: memFactory, read: make(chan struct{}, 1), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(f.release) }) }
	// Don't leave the lookup blocked if the test fails before it releases it.
	t.Cleanup(release)
	ts, err := topo.NewWithFactory(f, "", "")
	require.NoError(t, err)

	type result struct {
		conn topo.Conn
		err  error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := ts.ConnForCell(ctx, "zone1")
		done <- result{conn, err}
	}()
	select {
	case <-f.read:
	case <-time.After(30 * time.Second):
		t.Fatal("ConnForCell did not read the CellInfo within 30s")
	}

	ts.Close()
	release()

	var r result
	select {
	case r = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("ConnForCell did not return within 30s")
	}
	assert.Nil(t, r.conn)
	assert.True(t, topo.IsErrType(r.err, topo.Interrupted), "expected topo.Interrupted, got %v", r.err)
	assert.Zero(t, f.cellConns.Load(), "ConnForCell created a cell connection after Close")
}
