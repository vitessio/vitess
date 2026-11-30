/*
Copyright 2019 The Vitess Authors.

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
	"strings"
	"sync"

	"vitess.io/vitess/go/sets"
	"vitess.io/vitess/go/vt/vterrors"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// This file provides the utility methods to save / retrieve CellInfo
// in the topology server.
//
// CellInfo records are not meant to be changed while the system is
// running.  In a running system, a CellInfo can be added, and
// topology server implementations should be able to read them to
// access the cells upon demand. Topology server implementations can
// also read the available CellInfo at startup to build a list of
// available cells, if necessary. A CellInfo can only be removed if no
// Shard record references the corresponding cell in its Cells list.

func pathForCellInfo(cell string) string {
	return path.Join(CellsPath, cell, CellInfoFile)
}

// GetCellInfoNames returns the names of the existing cells. They are
// sorted by name.
func (ts *Server) GetCellInfoNames(ctx context.Context) ([]string, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	entries, err := ts.globalCell.ListDir(ctx, CellsPath, false /*full*/)
	switch {
	case IsErrType(err, NoNode):
		return nil, nil
	case err == nil:
		return DirEntriesToStringArray(entries), nil
	default:
		return nil, err
	}
}

// GetCellInfo reads a CellInfo from the global Conn.
func (ts *Server) GetCellInfo(ctx context.Context, cell string, strongRead bool) (*topodatapb.CellInfo, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	conn := ts.globalCell
	if !strongRead {
		conn = ts.globalReadOnlyCell
	}
	// Read the file.
	filePath := pathForCellInfo(cell)
	contents, _, err := conn.Get(ctx, filePath)
	if err != nil {
		return nil, err
	}

	// Unpack the contents.
	ci := &topodatapb.CellInfo{}
	if err := ci.UnmarshalVT(contents); err != nil {
		return nil, err
	}
	return ci, nil
}

// cellInfos is one read of some cells' CellInfo records, for a read that
// spans cells to connect to each of them without reading its CellInfo
// again. The records come from one List, or, on a topo server without
// List, from one Get per cell that starts when the cell is first needed
// and that only that cell's reads wait for. A cell whose record could not
// be read or decoded keeps that error, and a failed List keeps its error
// for every cell, so that a read that spans cells fails for a cell exactly
// as it would have when it read the records itself, cell by cell.
type cellInfos struct {
	// infos has the records the List returned and decoded.
	infos map[string]*topodatapb.CellInfo
	// errs has the decode error of each record the List returned that
	// is not a CellInfo.
	errs map[string]error
	// err is the error of the List, if it failed.
	err error

	// reads has, on a topo server without List, the Get of each cell's
	// record, started by the first call to get for the cell.
	reads map[string]*cellInfoRead
	// readCtx is the context of the Gets, canceled by wait; ts and
	// strongRead are what they read with.
	readCtx    context.Context
	cancel     context.CancelFunc
	ts         *Server
	strongRead bool
}

// cellInfoRead is one cell's CellInfo being read, once started.
type cellInfoRead struct {
	start   sync.Once
	started bool
	done    chan struct{}
	ci      *topodatapb.CellInfo
	err     error
}

// get returns the cell's CellInfo, starting its read if it has not been
// started and waiting for it. A cell with no record gets a NoNode error,
// as GetCellInfo would return.
func (cis *cellInfos) get(ctx context.Context, cell string) (*topodatapb.CellInfo, error) {
	if ci, ok := cis.infos[cell]; ok {
		return ci, nil
	}
	if err, ok := cis.errs[cell]; ok {
		return nil, err
	}
	if r, ok := cis.reads[cell]; ok {
		r.start.Do(func() {
			r.started = true
			go func() {
				defer close(r.done)
				r.ci, r.err = cis.ts.GetCellInfo(cis.readCtx, cell, cis.strongRead)
			}()
		})
		select {
		case <-r.done:
			return r.ci, r.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if cis.err != nil {
		return nil, cis.err
	}
	return nil, NewError(NoNode, pathForCellInfo(cell))
}

// wait cancels the reads that get started and returns once they have
// returned. A read that spans cells defers it, so that no read outlives
// the call and touches the Server after the caller closes it. A call that
// fails before it needs any record, such as on GetShard, started none and
// returns at once, as on main; one that needed a record waited for it
// anyway, as main's cell-by-cell reads did.
func (cis *cellInfos) wait() {
	if cis.cancel != nil {
		cis.cancel()
	}
	for _, r := range cis.reads {
		if r.started {
			<-r.done
		}
	}
}

// cells returns the cells with a record, an error or a read, sorted.
func (cis *cellInfos) cells() []string {
	cells := make([]string, 0, len(cis.infos)+len(cis.errs)+len(cis.reads))
	for cell := range cis.infos {
		cells = append(cells, cell)
	}
	for cell := range cis.errs {
		cells = append(cells, cell)
	}
	for cell := range cis.reads {
		cells = append(cells, cell)
	}
	slices.Sort(cells)
	return cells
}

// readCellInfos reads the CellInfo of each of the given cells once, or of
// every cell if none is given: in one List of the cells path where the
// topo server supports it and more than one cell is wanted, or else one Get
// per cell, started when the cell is first needed and waited for by that
// cell's reads only. Like ConnForCell, it reads from the global read-only
// cell unless strongRead is set. It reports errors through the returned
// cellInfos, whose wait the caller defers.
func (ts *Server) readCellInfos(ctx context.Context, cells []string, strongRead bool) *cellInfos {
	if len(cells) != 1 {
		cis, err := ts.listCellInfos(ctx, cells, strongRead)
		switch {
		case err == nil:
			return cis
		case IsErrType(err, NoImplementation), IsErrType(err, ResourceExhausted):
			// Fall back to reading the cells one by one.
		default:
			return &cellInfos{err: err}
		}
		if len(cells) == 0 {
			if cells, err = ts.GetCellInfoNames(ctx); err != nil {
				return &cellInfos{err: err}
			}
		}
	}
	return ts.getCellInfos(ctx, cells, strongRead)
}

// listCellInfos reads every cell's CellInfo in one List of the cells path
// and decodes the records of the given cells, or of every cell if none is
// given. It returns a NoImplementation error from a topo server that does
// not support List.
func (ts *Server) listCellInfos(ctx context.Context, cells []string, strongRead bool) (*cellInfos, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	conn := ts.globalCell
	if !strongRead {
		conn = ts.globalReadOnlyCell
	}
	cis := &cellInfos{
		infos: make(map[string]*topodatapb.CellInfo, len(cells)),
		errs:  make(map[string]error),
	}
	entries, err := conn.List(ctx, CellsPath)
	switch {
	case err == nil:
	case IsErrType(err, NoNode):
		return cis, nil
	default:
		// A failed List, including one refused as NoImplementation or
		// ResourceExhausted, is returned as is for the caller to act on.
		return nil, err
	}
	for _, entry := range entries {
		// A CellInfo key looks like /vitess/global/cells/zone1/CellInfo.
		// The prefix scan can also return other files under a cell, and
		// on some topo servers everything under a sibling path that
		// starts with "cells", such as cells_aliases.
		key := string(entry.Key)
		if path.Base(key) != CellInfoFile || path.Base(path.Dir(path.Dir(key))) != CellsPath {
			continue
		}
		cell := path.Base(path.Dir(key))
		if len(cells) > 0 && !slices.Contains(cells, cell) {
			continue
		}
		ci := &topodatapb.CellInfo{}
		if err := ci.UnmarshalVT(entry.Value); err != nil {
			cis.errs[cell] = vterrors.Wrapf(err, "invalid CellInfo at %q", key)
			continue
		}
		cis.infos[cell] = ci
	}
	return cis, nil
}

// getCellInfos prepares a Get of each of the given cells' CellInfo, run
// when the cell is first needed, on a context that wait cancels. The Gets
// run concurrently, bounded by the global connection's read semaphore, as
// the reads they stand in for did.
func (ts *Server) getCellInfos(ctx context.Context, cells []string, strongRead bool) *cellInfos {
	cells = slices.Compact(slices.Sorted(slices.Values(cells)))
	cis := &cellInfos{
		reads:      make(map[string]*cellInfoRead, len(cells)),
		ts:         ts,
		strongRead: strongRead,
	}
	cis.readCtx, cis.cancel = context.WithCancel(ctx)
	for _, cell := range cells {
		cis.reads[cell] = &cellInfoRead{done: make(chan struct{})}
	}
	return cis
}

// CreateCellInfo creates a new CellInfo with the provided content.
func (ts *Server) CreateCellInfo(ctx context.Context, cell string, ci *topodatapb.CellInfo) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Pack the content.
	contents, err := ci.MarshalVT()
	if err != nil {
		return err
	}

	// Save it.
	filePath := pathForCellInfo(cell)
	_, err = ts.globalCell.Create(ctx, filePath, contents)
	return err
}

// UpdateCellInfoFields is a high level helper method to read a CellInfo
// object, update its fields, and then write it back. If the write fails due to
// a version mismatch, it will re-read the record and retry the update.
// If the update method returns ErrNoUpdateNeeded, nothing is written,
// and nil is returned.
func (ts *Server) UpdateCellInfoFields(ctx context.Context, cell string, update func(*topodatapb.CellInfo) error) error {
	filePath := pathForCellInfo(cell)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		ci := &topodatapb.CellInfo{}

		// Read the file, unpack the contents.
		contents, version, err := ts.globalCell.Get(ctx, filePath)
		switch {
		case err == nil:
			if err := ci.UnmarshalVT(contents); err != nil {
				return err
			}
		case IsErrType(err, NoNode):
			// Nothing to do.
		default:
			return err
		}

		// Call update method.
		if err = update(ci); err != nil {
			if IsErrType(err, NoUpdateNeeded) {
				return nil
			}
			return err
		}

		// Pack and save.
		contents, err = ci.MarshalVT()
		if err != nil {
			return err
		}
		if _, err = ts.globalCell.Update(ctx, filePath, contents, version); !IsErrType(err, BadVersion) {
			// This includes the 'err=nil' case.
			return err
		}
	}
}

// DeleteCellInfo deletes the specified CellInfo.
// We first try to make sure no Shard record points to the cell,
// but we'll continue regardless if 'force' is true.
func (ts *Server) DeleteCellInfo(ctx context.Context, cell string, force bool) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	srvKeyspaces, err := ts.GetSrvKeyspaceNames(ctx, cell)
	switch {
	case err == nil:
		if len(srvKeyspaces) != 0 && !force {
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cell %v has serving keyspaces. Before deleting, delete keyspace with DeleteKeyspace, or use -force to continue anyway.", cell)
		}
	case IsErrType(err, NoNode):
		// Nothing to do.
	default:
		if !force {
			return vterrors.Wrap(err, "can't list SrvKeyspace entries in the cell; use -force flag to continue anyway (e.g. if cell-local topo was already permanently shut down)")
		}

		select {
		case <-ctx.Done():
			// If our context has expired and we got an error back from
			// GetSrvKeyspaceNames, we assume that call failed because the
			// local cell topo was down. If force=true, then we make a new
			// background context to cleanup from the global topo. Otherwise a
			// local-down-topo scenario would mean we never can delete it.
			// (see https://github.com/vitessio/vitess/issues/8220).
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), RemoteOperationTimeout)
			defer cancel()
		default:
			// Context still has some time left, no need to make a new one.
		}
	}

	filePath := pathForCellInfo(cell)
	return ts.globalCell.Delete(ctx, filePath, nil)
}

// GetKnownCells returns the list of known cells.
// For now, it just lists the 'cells' directory in the global topology server.
// TODO(alainjobart) once the cell map is migrated to this generic
// package, we can do better than this.
func (ts *Server) GetKnownCells(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Note we use the global read-only cell here, as the result
	// is not time sensitive.
	entries, err := ts.globalReadOnlyCell.ListDir(ctx, CellsPath, false /*full*/)
	if err != nil {
		return nil, err
	}
	return DirEntriesToStringArray(entries), nil
}

// ExpandCells takes a comma-separated list of cells and returns an array of cell names
// Aliases are expanded and an empty string returns all cells
func (ts *Server) ExpandCells(ctx context.Context, cells string) ([]string, error) {
	var (
		err         error
		inputCells  []string
		outputCells = sets.New[string]() // Use a set to dedupe if the input cells list includes an alias and a cell in that alias.
	)

	if cells == "" {
		inputCells, err = ts.GetCellInfoNames(ctx)
		if err != nil {
			return nil, err
		}
	} else {
		inputCells = strings.Split(cells, ",")
	}

	expandCell := func(ctx context.Context, cell string) error {
		shortCtx, cancel := context.WithTimeout(ctx, RemoteOperationTimeout)
		defer cancel()

		_, err := ts.GetCellInfo(shortCtx, cell, false /* strongRead */)
		if err != nil {
			// Not a valid cell name. Check whether it is an alias.
			shortCtx, cancel := context.WithTimeout(ctx, RemoteOperationTimeout)
			defer cancel()

			alias, err2 := ts.GetCellsAlias(shortCtx, cell, false /* strongRead */)
			if err2 != nil {
				return err // return the original err to indicate the cell does not exist
			}

			// Expand the alias cells list into the final set.
			outputCells.Insert(alias.Cells...)
			return nil
		}

		// Valid cell.
		outputCells.Insert(cell)
		return nil
	}

	for _, cell := range inputCells {
		cell2 := strings.TrimSpace(cell)
		if err := expandCell(ctx, cell2); err != nil {
			return nil, err
		}
	}

	return sets.List(outputCells), nil
}
