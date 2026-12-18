/*
Copyright 2025 The Vitess Authors.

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
	"path"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"
)

// TestGetTabletsAndMapByShardCell tests GetTabletMapForShardByCell and GetTabletsByShardCell calls.
func TestGetTabletsAndMapByShardCell(t *testing.T) {
	tests := []struct {
		name     string
		keyspace string
		shard    string
		cells    []string
		want     map[string]*topo.TabletInfo
	}{
		{
			name:     "no cells provided",
			keyspace: kss[0],
			shard:    shards[1],
			want: map[string]*topo.TabletInfo{
				"zone1-0000000002": {
					Tablet: tablets[1],
				},
				"zone2-0000000006": {
					Tablet: tablets[5],
				},
			},
		},
		{
			name:     "multiple cells",
			keyspace: kss[0],
			shard:    shards[1],
			cells:    cells,
			want: map[string]*topo.TabletInfo{
				"zone1-0000000002": {
					Tablet: tablets[1],
				},
				"zone2-0000000006": {
					Tablet: tablets[5],
				},
			},
		},
		{
			name:     "only one cell",
			keyspace: kss[0],
			shard:    shards[1],
			cells:    []string{cells[0]},
			want: map[string]*topo.TabletInfo{
				"zone1-0000000002": {
					Tablet: tablets[1],
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ts := memorytopo.NewServer(ctx, cells...)
			defer ts.Close()
			// This creates a tablet in each cell, keyspace, and shard, totalling 8 tablets.
			setupFunc(t, ctx, ts)

			tabletMap, err := ts.GetTabletMapForShardByCell(ctx, tt.keyspace, tt.shard, tt.cells)
			require.NoError(t, err)
			checkTabletMapEqual(t, tt.want, tabletMap)

			tabletList, err := ts.GetTabletsByShardCell(ctx, tt.keyspace, tt.shard, tt.cells)
			require.NoError(t, err)
			checkTabletListEqual(t, maps.Values(tt.want), tabletList)
		})
	}
}

// TestGetTabletMapForShardWithCellTimeout checks that a cell whose topology server does not
// answer costs at most the cell timeout, and that the tablets of the other cells are returned.
func TestGetTabletMapForShardWithCellTimeout(t *testing.T) {
	ctx := t.Context()
	seeded, factory := memorytopo.NewServerAndFactory(ctx, "zone1", "zone2")
	t.Cleanup(seeded.Close)
	require.NoError(t, seeded.CreateKeyspace(ctx, "ks", &topodatapb.Keyspace{}))
	require.NoError(t, seeded.CreateShard(ctx, "ks", "0"))
	for _, alias := range []*topodatapb.TabletAlias{{Cell: "zone1", Uid: 1}, {Cell: "zone2", Uid: 2}} {
		require.NoError(t, seeded.CreateTablet(ctx, &topodatapb.Tablet{Alias: alias, Keyspace: "ks", Shard: "0", Hostname: "host"}))
	}
	// zone2's topology server is cut off.
	require.NoError(t, seeded.UpdateCellInfoFields(ctx, "zone2", func(ci *topodatapb.CellInfo) error {
		ci.ServerAddress = memorytopo.UnreachableServerAddr
		return nil
	}))
	ts, err := topo.NewWithFactory(factory, "", "")
	require.NoError(t, err)
	t.Cleanup(ts.Close)

	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	start := time.Now()
	tablets, err := ts.GetTabletMapForShardWithCellTimeout(readCtx, "ks", "0", 100*time.Millisecond)
	assert.Less(t, time.Since(start), 10*time.Second, "the unreachable cell must cost at most the cell timeout")
	require.True(t, topo.IsErrType(err, topo.PartialResult), "got %v", err)
	assert.Equal(t, []string{"zone1-0000000001"}, maps.Keys(tablets))

	// The cells that did not answer are named, so that a tablet of a cut-off cell can be told
	// from a tablet that does not exist.
	tablets, failed, err := ts.GetTabletMapAndFailedCellsForShard(readCtx, "ks", "0", 100*time.Millisecond)
	require.True(t, topo.IsErrType(err, topo.PartialResult), "got %v", err)
	assert.Equal(t, []string{"zone1-0000000001"}, maps.Keys(tablets))
	assert.Equal(t, []string{"zone2"}, failed)

	// A shard that does not exist is an error, not a partial result.
	_, err = ts.GetTabletMapForShardWithCellTimeout(readCtx, "ks", "-80", 100*time.Millisecond)
	require.True(t, topo.IsErrType(err, topo.NoNode), "got %v", err)
}

// TestGetTabletMapForShardWithCellTimeoutWithoutCells checks that a shard that does not exist is an
// error also when no cell is registered, so that no cell's read checks the shard record.
func TestGetTabletMapForShardWithCellTimeoutWithoutCells(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx)
	t.Cleanup(ts.Close)
	require.NoError(t, ts.CreateKeyspace(ctx, "ks", &topodatapb.Keyspace{}))
	require.NoError(t, ts.CreateShard(ctx, "ks", "0"))

	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err := ts.GetTabletMapForShardWithCellTimeout(readCtx, "ks", "-80", 100*time.Millisecond)
	require.True(t, topo.IsErrType(err, topo.NoNode), "got %v", err)
	_, _, err = ts.GetTabletMapAndFailedCellsForShard(readCtx, "ks", "-80", 100*time.Millisecond)
	require.True(t, topo.IsErrType(err, topo.NoNode), "got %v", err)

	// A shard that exists has no tablets without cells.
	tablets, failed, err := ts.GetTabletMapAndFailedCellsForShard(readCtx, "ks", "0", 100*time.Millisecond)
	require.NoError(t, err)
	assert.Empty(t, tablets)
	assert.Empty(t, failed)
}

// TestShardReadsReadEachCellInfoOnce counts the topo calls of the reads
// that span cells. Each reads a cell's CellInfo once per call rather than
// once per record, as ConnForCell does on every call: in one List of the
// cells path where the topo server supports it, else once per cell.
func TestShardReadsReadEachCellInfoOnce(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)
	t.Cleanup(ts.Close)
	// This creates a tablet in each cell, keyspace, and shard, totalling 8 tablets.
	setupFunc(t, ctx, ts)
	// Shard "80-" of ks1 has one tablet in each of the two cells.
	keyspace, shard := kss[0], shards[1]
	aliases := []*topodatapb.TabletAlias{
		{Cell: cells[0], Uid: 2},
		{Cell: cells[1], Uid: 6},
	}
	// Shard "-80" of ks1 has its tablet in zone1 only.
	oneCellAliases := []*topodatapb.TabletAlias{{Cell: cells[0], Uid: 1}}
	// ks1's two tablets in zone1, one per shard.
	twoInOneCell := []*topodatapb.TabletAlias{{Cell: cells[0], Uid: 1}, {Cell: cells[0], Uid: 2}}
	numCells, numTablets := len(cells), len(aliases)

	type counts struct{ list, listDir, get int }
	tests := []struct {
		name string
		read func(t *testing.T)
		// The calls with List: the CellInfo records come in the one List.
		withList counts
		// The calls without List (ZooKeeper): one Get per CellInfo record,
		// after a ListDir of the cells when the caller named none. The
		// refused List call counts too.
		withoutList counts
	}{
		{
			name: "FindAllTabletAliasesInShard",
			read: func(t *testing.T) {
				got, err := ts.FindAllTabletAliasesInShard(ctx, keyspace, shard)
				require.NoError(t, err)
				assert.Len(t, got, numTablets)
			},
			// The shard record and each cell's replication graph.
			withList:    counts{list: 1, get: 1 + numCells},
			withoutList: counts{list: 1, listDir: 1, get: numCells + 1 + numCells},
		},
		{
			name: "GetTabletsByShard",
			read: func(t *testing.T) {
				got, err := ts.GetTabletsByShard(ctx, keyspace, shard)
				require.NoError(t, err)
				assert.Len(t, got, numTablets)
			},
			withList:    counts{list: 1, get: 1 + numCells + numTablets},
			withoutList: counts{list: 1, listDir: 1, get: numCells + 1 + numCells + numTablets},
		},
		{
			name: "GetTabletMapForShard",
			read: func(t *testing.T) {
				got, err := ts.GetTabletMapForShard(ctx, keyspace, shard)
				require.NoError(t, err)
				assert.Len(t, got, numTablets)
			},
			withList:    counts{list: 1, get: 1 + numCells + numTablets},
			withoutList: counts{list: 1, listDir: 1, get: numCells + 1 + numCells + numTablets},
		},
		{
			name: "GetTabletList across cells",
			read: func(t *testing.T) {
				got, err := ts.GetTabletList(ctx, aliases, nil)
				require.NoError(t, err)
				assert.Len(t, got, numTablets)
			},
			withList:    counts{list: 1, get: numTablets},
			withoutList: counts{list: 1, get: numCells + numTablets},
		},
		{
			name: "GetTabletMap across cells",
			read: func(t *testing.T) {
				got, err := ts.GetTabletMap(ctx, aliases, nil)
				require.NoError(t, err)
				assert.Len(t, got, numTablets)
			},
			withList:    counts{list: 1, get: numTablets},
			withoutList: counts{list: 1, get: numCells + numTablets},
		},
		{
			// One cell's CellInfo is read with a Get, as ConnForCell does,
			// whether or not the topo server supports List.
			name: "GetTabletsByShardCell in one cell",
			read: func(t *testing.T) {
				got, err := ts.GetTabletsByShardCell(ctx, keyspace, shard, cells[:1])
				require.NoError(t, err)
				assert.Len(t, got, 1)
			},
			// The cell's CellInfo, the shard record, the cell's replication
			// graph and its tablet record.
			withList:    counts{get: 1 + 1 + 1 + 1},
			withoutList: counts{get: 1 + 1 + 1 + 1},
		},
		{
			// Two tablets in one cell share the cell's one CellInfo read,
			// however the reads are started.
			name: "GetTabletList two tablets in one cell",
			read: func(t *testing.T) {
				got, err := ts.GetTabletList(ctx, twoInOneCell, nil)
				require.NoError(t, err)
				assert.Len(t, got, len(twoInOneCell))
			},
			withList:    counts{get: 1 + len(twoInOneCell)},
			withoutList: counts{get: 1 + len(twoInOneCell)},
		},
		{
			name: "GetTabletList in one cell",
			read: func(t *testing.T) {
				got, err := ts.GetTabletList(ctx, oneCellAliases, nil)
				require.NoError(t, err)
				assert.Len(t, got, len(oneCellAliases))
			},
			withList:    counts{get: 1 + len(oneCellAliases)},
			withoutList: counts{get: 1 + len(oneCellAliases)},
		},
		{
			name: "GetTablet",
			read: func(t *testing.T) {
				_, err := ts.GetTablet(ctx, aliases[0])
				require.NoError(t, err)
			},
			withList:    counts{get: 2},
			withoutList: counts{get: 2},
		},
	}
	check := func(t *testing.T, read func(t *testing.T), want counts) {
		factory.GetCallStats().ResetAll()
		read(t)
		got := factory.GetCallStats().Counts()
		assert.Equal(t, want, counts{
			list:    int(got["List"]),
			listDir: int(got["ListDir"]),
			get:     int(got["Get"]),
		}, "calls: %v", got)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			check(t, tt.read, tt.withList)
		})
	}

	factory.AddOperationError(memorytopo.List, ".*", topo.NewError(topo.NoImplementation, "List not supported"))
	for _, tt := range tests {
		t.Run(tt.name+" without List", func(t *testing.T) {
			check(t, tt.read, tt.withoutList)
		})
	}
}

// TestShardReadsKeepPartialResultsOnBadCellInfo checks that a cell whose
// CellInfo cannot be read or decoded fails the reads that span cells for
// that cell only, as it did when they read the CellInfo cell by cell: the
// other cells' records come back with a PartialResult error, and a read
// that names other cells does not read the bad record at all.
func TestShardReadsKeepPartialResultsOnBadCellInfo(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)
	t.Cleanup(ts.Close)
	setupFunc(t, ctx, ts)
	keyspace, shard := kss[0], shards[1]
	aliases := []*topodatapb.TabletAlias{
		{Cell: cells[0], Uid: 2},
		{Cell: cells[1], Uid: 6},
	}

	// Corrupt zone2's CellInfo in the global topo.
	globalConn, err := ts.ConnForCell(ctx, topo.GlobalCell)
	require.NoError(t, err)
	_, err = globalConn.Update(ctx, path.Join(topo.CellsPath, cells[1], topo.CellInfoFile), []byte{0xff, 0xff, 0xff}, nil)
	require.NoError(t, err)

	check := func(t *testing.T) {
		got, err := ts.GetTabletsByShard(ctx, keyspace, shard)
		require.True(t, topo.IsErrType(err, topo.PartialResult), "GetTabletsByShard: %v", err)
		require.Len(t, got, 1)
		assert.Equal(t, cells[0], got[0].Alias.Cell)

		gotMap, err := ts.GetTabletMapForShard(ctx, keyspace, shard)
		require.True(t, topo.IsErrType(err, topo.PartialResult), "GetTabletMapForShard: %v", err)
		assert.Len(t, gotMap, 1)

		got, err = ts.GetTabletList(ctx, aliases, nil)
		require.True(t, topo.IsErrType(err, topo.PartialResult), "GetTabletList: %v", err)
		assert.Len(t, got, 1)

		// Only zone1 is asked for, so zone2's record is not decoded.
		got, err = ts.GetTabletsByShardCell(ctx, keyspace, shard, cells[:1])
		require.NoError(t, err)
		assert.Len(t, got, 1)
	}
	t.Run("with List", check)

	factory.AddOperationError(memorytopo.List, ".*", topo.NewError(topo.NoImplementation, "List not supported"))
	t.Run("without List", check)
}

// TestShardReadsWhenCellInfosAreIncomplete checks the reads that span cells
// when the CellInfo records could not all be read: a failed List fails
// the reads that list the cells from it, as a failed ListDir does on main,
// and leaves the reads that name their cells to return nothing with
// PartialResult, as reads through ConnForCell would; a List refused as too
// large falls back to reading the cells one by one; and an alias in a cell
// with no record is skipped, as a NoNode from ConnForCell is.
func TestShardReadsWhenCellInfosAreIncomplete(t *testing.T) {
	ctx := t.Context()
	keyspace, shard := kss[0], shards[1]
	aliases := []*topodatapb.TabletAlias{
		{Cell: cells[0], Uid: 2},
		{Cell: cells[1], Uid: 6},
	}
	numCells, numTablets := len(cells), len(aliases)

	t.Run("List fails", func(t *testing.T) {
		ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)
		t.Cleanup(ts.Close)
		setupFunc(t, ctx, ts)
		factory.AddOperationError(memorytopo.List, ".*", topo.NewError(topo.Timeout, topo.CellsPath))

		// With no cells named, the cells come from the List: its failure
		// is the call's, with no partial result, as a failed ListDir was.
		_, err := ts.FindAllTabletAliasesInShard(ctx, keyspace, shard)
		require.True(t, topo.IsErrType(err, topo.Timeout), "FindAllTabletAliasesInShard: %v", err)
		_, err = ts.GetTabletsByShard(ctx, keyspace, shard)
		require.True(t, topo.IsErrType(err, topo.Timeout), "GetTabletsByShard: %v", err)

		// With the cells named, each cell's reads fail with the List's
		// error, and the call returns what it could read: nothing.
		got, err := ts.GetTabletList(ctx, aliases, nil)
		require.True(t, topo.IsErrType(err, topo.PartialResult), "GetTabletList: %v", err)
		assert.Empty(t, got)
		gotAliases, err := ts.FindAllTabletAliasesInShardByCell(ctx, keyspace, shard, cells)
		require.True(t, topo.IsErrType(err, topo.PartialResult), "FindAllTabletAliasesInShardByCell: %v", err)
		assert.Empty(t, gotAliases, "no shard has a primary in setupFunc")
	})

	t.Run("List too large", func(t *testing.T) {
		ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)
		t.Cleanup(ts.Close)
		setupFunc(t, ctx, ts)
		factory.AddOperationError(memorytopo.List, ".*", topo.NewError(topo.ResourceExhausted, topo.CellsPath))

		factory.GetCallStats().ResetAll()
		got, err := ts.GetTabletsByShard(ctx, keyspace, shard)
		require.NoError(t, err)
		assert.Len(t, got, numTablets)
		counts := factory.GetCallStats().Counts()
		assert.EqualValues(t, 1, counts["ListDir"], "ListDir of the cells: %v", counts)
		// One CellInfo per cell, the shard record, each cell's replication
		// graph and each tablet record.
		assert.EqualValues(t, numCells+1+numCells+numTablets, counts["Get"], "Gets: %v", counts)
	})

	t.Run("nil alias", func(t *testing.T) {
		ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)
		t.Cleanup(ts.Close)
		setupFunc(t, ctx, ts)
		factory.GetCallStats().ResetAll()

		// Rejected before any record is read.
		_, err := ts.GetTabletList(ctx, []*topodatapb.TabletAlias{nil}, nil)
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		_, err = ts.GetTabletMap(ctx, append(slices.Clone(aliases), nil), nil)
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		counts := factory.GetCallStats().Counts()
		assert.Zero(t, counts["List"]+counts["ListDir"]+counts["Get"], "topo calls: %v", counts)
	})

	t.Run("alias in a cell with no record", func(t *testing.T) {
		ts, _ := memorytopo.NewServerAndFactory(ctx, cells...)
		t.Cleanup(ts.Close)
		setupFunc(t, ctx, ts)
		withGhost := append(slices.Clone(aliases), &topodatapb.TabletAlias{Cell: "zone3", Uid: 9})

		got, err := ts.GetTabletList(ctx, withGhost, nil)
		require.NoError(t, err, "a NoNode is skipped, not reported")
		assert.Len(t, got, numTablets)
		gotMap, err := ts.GetTabletMap(ctx, withGhost, nil)
		require.NoError(t, err)
		assert.Len(t, gotMap, numTablets)
	})
}
