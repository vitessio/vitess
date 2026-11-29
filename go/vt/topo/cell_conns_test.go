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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// repointConn is a fakeConn to a topo server at an address and root. As
// the global connection, it serves the cells' current CellInfo records.
type repointConn struct {
	fakeConn
	addr, root string
	closed     atomic.Bool

	mu        sync.Mutex
	cellInfos map[string]*topodatapb.CellInfo
	gets      int
}

func (c *repointConn) Get(ctx context.Context, filePath string) ([]byte, Version, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gets++
	for cell, ci := range c.cellInfos {
		if filePath == pathForCellInfo(cell) {
			contents, err := ci.MarshalVT()
			return contents, nil, err
		}
	}
	return nil, nil, NewError(NoNode, filePath)
}

func (c *repointConn) Close() {
	c.closed.Store(true)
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

	// The records are read while the cell is at A: one Get.
	cis := ts.readCellInfos(ctx, []string{cell}, false)
	require.Empty(t, cis.errs)
	require.NoError(t, cis.err)
	require.Equal(t, 1, factory.global.gets)

	// No connection to the cell yet: connect to A from the record, with no
	// further read of it.
	connA, err := ts.connForCellInfos(cis)(ctx, cell)
	require.NoError(t, err)
	require.Len(t, factory.created, 1)
	assert.Equal(t, ciA.ServerAddress, factory.created[0].addr)
	assert.Equal(t, 1, factory.global.gets)

	// The connection matches the record: the same connection, no read.
	conn, err := ts.connForCellInfos(cis)(ctx, cell)
	require.NoError(t, err)
	assert.Same(t, connA, conn)
	assert.Equal(t, 1, factory.global.gets)

	// Another caller re-points the cell to B and connects to it, closing
	// the connection to A.
	factory.global.mu.Lock()
	factory.global.cellInfos[cell] = ciB
	factory.global.mu.Unlock()
	connB, err := ts.ConnForCell(ctx, cell)
	require.NoError(t, err)
	require.Len(t, factory.created, 2)
	assert.True(t, factory.created[0].closed.Load(), "the connection to A is closed")
	assert.Equal(t, 2, factory.global.gets)

	// The record read before the re-point is stale: read it again and
	// return the connection to B, which stays open and installed.
	conn, err = ts.connForCellInfos(cis)(ctx, cell)
	require.NoError(t, err)
	assert.Same(t, connB, conn)
	assert.Equal(t, 3, factory.global.gets, "the CellInfo is read again")
	assert.Len(t, factory.created, 2, "no connection to A is created")
	assert.False(t, factory.created[1].closed.Load(), "the connection to B stays open")
	again, err := ts.ConnForCell(ctx, cell)
	require.NoError(t, err)
	assert.Same(t, connB, again)
}
