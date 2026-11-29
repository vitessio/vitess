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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
)

// TestGetCellInfos checks that GetCellInfos returns every cell's CellInfo
// from one List of the cells path, ignoring the cells aliases that share
// the path's prefix, and the same from a ListDir and one Get per cell on a
// topo server that does not implement List.
func TestGetCellInfos(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)
	t.Cleanup(ts.Close)

	// A cells alias lives under "cells_aliases", which a prefix scan of
	// "cells" also returns on some topo servers.
	require.NoError(t, ts.CreateCellsAlias(ctx, "region1", &topodatapb.CellsAlias{Cells: cells}))

	want := make(map[string]*topodatapb.CellInfo, len(cells))
	for _, cell := range cells {
		ci, err := ts.GetCellInfo(ctx, cell, true)
		require.NoError(t, err)
		want[cell] = ci
	}

	t.Run("one List", func(t *testing.T) {
		factory.GetCallStats().ResetAll()
		got, err := ts.GetCellInfos(ctx, false)
		require.NoError(t, err)
		assert.Equal(t, want, got)
		counts := factory.GetCallStats().Counts()
		assert.EqualValues(t, 1, counts["List"], "List calls: %v", counts)
		assert.Zero(t, counts["ListDir"], "ListDir calls: %v", counts)
		assert.Zero(t, counts["Get"], "Get calls: %v", counts)
	})

	t.Run("ListDir and Get per cell without List", func(t *testing.T) {
		factory.AddOperationError(memorytopo.List, ".*", topo.NewError(topo.NoImplementation, "List not supported"))
		factory.GetCallStats().ResetAll()
		got, err := ts.GetCellInfos(ctx, false)
		require.NoError(t, err)
		assert.Equal(t, want, got)
		counts := factory.GetCallStats().Counts()
		assert.EqualValues(t, 1, counts["ListDir"], "ListDir calls: %v", counts)
		assert.EqualValues(t, len(cells), counts["Get"], "Get calls: %v", counts)
	})
}

// TestGetCellInfosNoCells checks that GetCellInfos returns an empty map,
// not an error, from a topo server with no cells.
func TestGetCellInfosNoCells(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx)
	t.Cleanup(ts.Close)

	got, err := ts.GetCellInfos(ctx, false)
	require.NoError(t, err)
	assert.Empty(t, got)
}
