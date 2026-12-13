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
	"errors"
	"fmt"
	"log/slog"
	"path"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"vitess.io/vitess/go/event"
	"vitess.io/vitess/go/netutil"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/trace"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo/events"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
)

// IsTrivialTypeChange returns if this db type be trivially reassigned
// without changes to the replication graph
func IsTrivialTypeChange(oldTabletType, newTabletType topodatapb.TabletType) bool {
	switch oldTabletType {
	case topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY, topodatapb.TabletType_SPARE, topodatapb.TabletType_BACKUP, topodatapb.TabletType_EXPERIMENTAL, topodatapb.TabletType_DRAINED:
		switch newTabletType {
		case topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY, topodatapb.TabletType_SPARE, topodatapb.TabletType_BACKUP, topodatapb.TabletType_EXPERIMENTAL, topodatapb.TabletType_DRAINED:
			return true
		}
	case topodatapb.TabletType_RESTORE:
		switch newTabletType {
		case topodatapb.TabletType_SPARE:
			return true
		}
	}
	return false
}

// IsInServingGraph returns if a tablet appears in the serving graph
func IsInServingGraph(tt topodatapb.TabletType) bool {
	switch tt {
	case topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY:
		return true
	}
	return false
}

// IsRunningQueryService returns if a tablet is running the query service
func IsRunningQueryService(tt topodatapb.TabletType) bool {
	switch tt {
	case topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY, topodatapb.TabletType_EXPERIMENTAL, topodatapb.TabletType_DRAINED:
		return true
	}
	return false
}

// IsRunningUpdateStream returns if a tablet is running the update stream
// RPC service.
func IsRunningUpdateStream(tt topodatapb.TabletType) bool {
	switch tt {
	case topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY:
		return true
	}
	return false
}

// IsReplicaType returns if this type should be connected to a primary db
// and actively replicating?
// PRIMARY is not obviously (only support one level replication graph)
// BACKUP, RESTORE, DRAINED may or may not be, but we don't know for sure
func IsReplicaType(tt topodatapb.TabletType) bool {
	switch tt {
	case topodatapb.TabletType_PRIMARY, topodatapb.TabletType_BACKUP, topodatapb.TabletType_RESTORE, topodatapb.TabletType_DRAINED:
		return false
	}
	return true
}

// NewTablet create a new Tablet record with the given id, cell, and hostname.
func NewTablet(uid uint32, cell, host string) *topodatapb.Tablet {
	return &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: cell,
			Uid:  uid,
		},
		Hostname: host,
		PortMap:  make(map[string]int32),
	}
}

// TabletInfo is the container for a Tablet, read from the topology server.
type TabletInfo struct {
	version Version // node version - used to prevent stomping concurrent writes
	*topodatapb.Tablet
}

// String returns a string describing the tablet.
func (ti *TabletInfo) String() string {
	return fmt.Sprintf("Tablet{%v}", topoproto.TabletAliasString(ti.Alias))
}

// AliasString returns the string representation of the tablet alias
func (ti *TabletInfo) AliasString() string {
	return topoproto.TabletAliasString(ti.Alias)
}

// Addr returns hostname:vt port.
func (ti *TabletInfo) Addr() string {
	return netutil.JoinHostPort(ti.Hostname, int32(ti.PortMap["vt"]))
}

// MysqlAddr returns hostname:mysql port.
func (ti *TabletInfo) MysqlAddr() string {
	return netutil.JoinHostPort(ti.MysqlHostname, ti.MysqlPort)
}

// DbName is usually implied by keyspace. Having the shard information in the
// database name complicates mysql replication.
func (ti *TabletInfo) DbName() string {
	return topoproto.TabletDbName(ti.Tablet)
}

// Version returns the version of this tablet from last time it was read or
// updated.
func (ti *TabletInfo) Version() Version {
	return ti.version
}

// IsInServingGraph returns if this tablet is in the serving graph
func (ti *TabletInfo) IsInServingGraph() bool {
	return IsInServingGraph(ti.Type)
}

// IsReplicaType returns if this tablet's type is a replica
func (ti *TabletInfo) IsReplicaType() bool {
	return IsReplicaType(ti.Type)
}

// GetPrimaryTermStartTime returns the tablet's primary term start time as a Time value.
func (ti *TabletInfo) GetPrimaryTermStartTime() time.Time {
	return protoutil.TimeFromProto(ti.Tablet.PrimaryTermStartTime).UTC()
}

// NewTabletInfo returns a TabletInfo basing on tablet with the
// version set. This function should be only used by Server
// implementations.
func NewTabletInfo(tablet *topodatapb.Tablet, version Version) *TabletInfo {
	return &TabletInfo{version: version, Tablet: tablet}
}

// cellAliasEntry binds one requested tablet alias to its caller input index.
type cellAliasEntry struct {
	// alias is the tablet alias to read.
	alias *topodatapb.TabletAlias

	// index is the position of alias in the caller's input slice.
	index int
}

// cellAliasBatch groups all tablet alias reads for one cell.
type cellAliasBatch struct {
	// cell is the cell name shared by all entries in this batch.
	cell string

	// entries holds the alias reads in order of appearance.
	entries []cellAliasEntry
}

// TabletReadError wraps a cell or tablet read error with the tablet alias
// while preserving both standard error unwrapping and vterrors cause chains.
type TabletReadError struct {
	// Alias is the formatted tablet alias associated with the error.
	Alias string

	// Index is the position of the failing alias in the caller's input slice.
	Index int

	// Err is the underlying topology or context error.
	Err error
}

// Error returns the error formatted with the tablet alias.
func (e *TabletReadError) Error() string {
	return fmt.Sprintf("tablet %s: %v", e.Alias, e.Err)
}

// Unwrap returns the underlying error for errors.Is and errors.As.
func (e *TabletReadError) Unwrap() error {
	return e.Err
}

// Cause returns the underlying error for vterrors.Code and vterrors.Cause.
func (e *TabletReadError) Cause() error {
	return e.Err
}

// GetTablet is a high level function to read tablet data.
// It generates trace spans.
func (ts *Server) GetTablet(ctx context.Context, alias *topodatapb.TabletAlias) (*TabletInfo, error) {
	return ts.getTablet(ctx, alias, ts.readerForCell)
}

// getTablet reads a tablet record through the connection that connForCell
// returns for the tablet's cell.
func (ts *Server) getTablet(ctx context.Context, alias *topodatapb.TabletAlias, connForCell connForCellFunc) (*TabletInfo, error) {
	conn, err := connForCell(ctx, alias.Cell)
	if err != nil {
		log.Error("unable to get connection for cell", slog.String("cell", alias.Cell), slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		return nil, err
	}
	return readTabletFromConn(ctx, conn, alias)
}

// readTabletFromConn reads and unmarshals a single tablet record from conn.
func readTabletFromConn(ctx context.Context, conn cellReader, alias *topodatapb.TabletAlias) (*TabletInfo, error) {
	span, ctx := trace.NewSpan(ctx, "TopoServer.GetTablet")
	span.Annotate("tablet", topoproto.TabletAliasString(alias))
	defer span.Finish()

	tabletPath := path.Join(TabletsPath, topoproto.TabletAliasString(alias), TabletFile)
	data, version, err := conn.Get(ctx, tabletPath)
	if err != nil {
		log.Error("unable to read tablet record", slog.String("tablet", topoproto.TabletAliasString(alias)), slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		return nil, err
	}
	tablet := &topodatapb.Tablet{}
	if err := tablet.UnmarshalVT(data); err != nil {
		return nil, err
	}

	return &TabletInfo{
		version: version,
		Tablet:  tablet,
	}, nil
}

// GetAllTabletsByAlias reads the tablet record for each alias in aliases using
// batched CellInfo reads and bounded concurrent point Gets, returning one
// TabletInfo per alias in exact input order. If any alias is nil, it returns an
// INVALID_ARGUMENT error before reading topology. On any cell connection or
// tablet read error, it cancels remaining reads and returns the error wrapped
// with the failing tablet alias. Context and global CellInfo list errors are
// returned directly.
func (ts *Server) GetAllTabletsByAlias(ctx context.Context, aliases []*topodatapb.TabletAlias) ([]*TabletInfo, error) {
	if len(aliases) == 0 {
		return nil, nil
	}
	batches, cells, err := groupAliasesByCell(aliases)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	span, ctx := trace.NewSpan(ctx, "topo.GetAllTabletsByAlias")
	span.Annotate("num_tablets", len(aliases))
	defer span.Finish()

	readCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	cis := ts.readCellInfos(readCtx, cells, false)
	defer cis.wait()
	if cis.err != nil {
		return nil, cis.err
	}

	tablets := make([]*TabletInfo, len(aliases))
	concurrency := max(int(DefaultReadConcurrency), 1)
	connForCell := ts.connForCellInfos(cis)

	readCell := func(batch *cellAliasBatch) {
		if readCtx.Err() != nil {
			return
		}
		conn, err := connForCell(readCtx, batch.cell)
		if err != nil {
			if readCtx.Err() == nil {
				log.Error("unable to get connection for cell", slog.String("cell", batch.cell), slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			}
			cancel(&TabletReadError{
				Alias: topoproto.TabletAliasString(batch.entries[0].alias),
				Index: batch.entries[0].index,
				Err:   err,
			})
			return
		}

		var eg errgroup.Group
		eg.SetLimit(concurrency)
		for _, entry := range batch.entries {
			if readCtx.Err() != nil {
				break
			}
			eg.Go(func() error {
				if readCtx.Err() != nil {
					return nil
				}
				ti, err := readTabletFromConn(readCtx, conn, entry.alias)
				if err != nil {
					cancel(&TabletReadError{
						Alias: topoproto.TabletAliasString(entry.alias),
						Index: entry.index,
						Err:   err,
					})
					return nil
				}
				tablets[entry.index] = ti
				return nil
			})
		}
		_ = eg.Wait()
	}

	if len(batches) == 1 {
		readCell(batches[0])
	} else {
		var wg sync.WaitGroup
		wg.Add(len(batches))
		for _, batch := range batches {
			go func() {
				defer wg.Done()
				readCell(batch)
			}()
		}
		wg.Wait()
	}
	if readCtx.Err() != nil {
		return nil, context.Cause(readCtx)
	}
	return tablets, nil
}

// groupAliasesByCell validates that no alias is nil and partitions aliases by
// cell in order of first appearance, returning the batches and distinct cell
// names.
func groupAliasesByCell(aliases []*topodatapb.TabletAlias) ([]*cellAliasBatch, []string, error) {
	batchesByCell := make(map[string]*cellAliasBatch)
	batches := make([]*cellAliasBatch, 0, 1)
	cells := make([]string, 0, 1)

	for i, alias := range aliases {
		if alias == nil {
			return nil, nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "nil tablet alias in list")
		}
		batch, ok := batchesByCell[alias.Cell]
		if !ok {
			batch = &cellAliasBatch{cell: alias.Cell}
			batchesByCell[alias.Cell] = batch
			batches = append(batches, batch)
			cells = append(cells, alias.Cell)
		}
		batch.entries = append(batch.entries, cellAliasEntry{
			alias: alias,
			index: i,
		})
	}

	return batches, cells, nil
}

// readTabletsBestEffort resolves each cell connection once and reads all
// requested tablets concurrently up to DefaultReadConcurrency per cell. It
// returns a count-length slice indexed by caller input position with nil
// entries for skipped NoNode or failed reads, and returns PartialResult if any
// non-NoNode error occurs.
func readTabletsBestEffort(ctx context.Context, count int, batches []*cellAliasBatch, connForCell connForCellFunc) ([]*TabletInfo, error) {
	tablets := make([]*TabletInfo, count)
	concurrency := max(int(DefaultReadConcurrency), 1)
	if len(batches) == 1 {
		return tablets, readTabletsInCellBestEffort(ctx, batches[0], connForCell, concurrency, tablets)
	}
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		returnErr error
	)
	wg.Add(len(batches))
	for _, batch := range batches {
		go func() {
			defer wg.Done()
			if err := readTabletsInCellBestEffort(ctx, batch, connForCell, concurrency, tablets); err != nil {
				mu.Lock()
				if returnErr == nil {
					returnErr = err
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return tablets, returnErr
}

// readTabletsInCellBestEffort resolves connForCell once for batch and reads
// every tablet in batch with bounded concurrency, skipping NoNode errors and
// returning PartialResult if any non-NoNode error occurs.
func readTabletsInCellBestEffort(ctx context.Context, batch *cellAliasBatch, connForCell connForCellFunc, concurrency int, tablets []*TabletInfo) error {
	conn, err := connForCell(ctx, batch.cell)
	if err != nil {
		log.Error("unable to get connection for cell", slog.String("cell", batch.cell), slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		if !IsErrType(err, NoNode) {
			return NewError(PartialResult, batch.cell)
		}
		return nil
	}

	var (
		eg      errgroup.Group
		partial atomic.Bool
	)
	eg.SetLimit(concurrency)
	for _, entry := range batch.entries {
		if ctx.Err() != nil {
			partial.Store(true)
			break
		}
		eg.Go(func() error {
			if ctx.Err() != nil {
				partial.Store(true)
				return nil
			}
			ti, err := readTabletFromConn(ctx, conn, entry.alias)
			if err != nil {
				log.Warn("failed to get tablet", slog.String("tablet", topoproto.TabletAliasString(entry.alias)), slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
				if !IsErrType(err, NoNode) {
					partial.Store(true)
				}
				return nil
			}
			tablets[entry.index] = ti
			return nil
		})
	}
	_ = eg.Wait()
	if partial.Load() {
		return NewError(PartialResult, batch.cell)
	}
	return nil
}

// tabletMatchesFilter reports whether ti matches opt's optional keyspace and
// shard filter.
func tabletMatchesFilter(ti *TabletInfo, opt *GetTabletsByCellOptions) bool {
	if opt == nil || opt.KeyspaceShard == nil {
		return true
	}
	if opt.KeyspaceShard.Keyspace != "" && opt.KeyspaceShard.Keyspace != ti.Keyspace {
		return false
	}
	if opt.KeyspaceShard.Shard != "" && opt.KeyspaceShard.Shard != ti.Shard {
		return false
	}
	return true
}

// GetTabletAliasesByCell returns all the tablet aliases in a cell.
// It returns ErrNoNode if the cell doesn't exist.
// It returns (nil, nil) if the cell exists, but there are no tablets in it.
func (ts *Server) GetTabletAliasesByCell(ctx context.Context, cell string) ([]*topodatapb.TabletAlias, error) {
	// If the cell doesn't exist, this will return ErrNoNode.
	conn, err := ts.ConnForCell(ctx, cell)
	if err != nil {
		return nil, err
	}

	// List the directory, and parse the aliases
	children, err := conn.ListDir(ctx, TabletsPath, false /*full*/)
	if err != nil {
		if IsErrType(err, NoNode) {
			// directory doesn't exist, empty list, no error.
			return nil, nil
		}
		return nil, err
	}

	result := make([]*topodatapb.TabletAlias, len(children))
	for i, child := range children {
		result[i], err = topoproto.ParseTabletAlias(child.Name)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

// GetTabletsByCellOptions controls the behavior of
// Server.FindAllShardsInKeyspace.
type GetTabletsByCellOptions struct {
	// KeyspaceShard is the optional keyspace/shard that tablets must match.
	// An empty shard value will match all shards in the keyspace.
	KeyspaceShard *KeyspaceShard
}

// GetTabletsByCell returns all the tablets in the cell.
// It returns ErrNoNode if the cell doesn't exist.
// It returns ErrPartialResult if some tablets couldn't be read. The results in the slice are incomplete.
// It returns (nil, nil) if the cell exists, but there are no tablets in it.
func (ts *Server) GetTabletsByCell(ctx context.Context, cellAlias string, opt *GetTabletsByCellOptions) ([]*TabletInfo, error) {
	// If the cell doesn't exist, this will return ErrNoNode.
	cellConn, err := ts.ConnForCell(ctx, cellAlias)
	if err != nil {
		return nil, err
	}
	listResults, err := cellConn.List(ctx, TabletsPath)
	if err != nil || len(listResults) == 0 {
		// Currently the ZooKeeper implementation does not support scans
		// so we fall back to the more costly method of fetching the tablets one by one.
		// In the etcd case, it is possible that the response is too large. We also fall
		// back to fetching the tablets one by one in that case.
		if IsErrType(err, NoImplementation) || IsErrType(err, ResourceExhausted) {
			// Getting all the tablets individually gets all the tablet records and filters
			// them afterward. This is inefficient especially if we want to filter by
			// keyspace and shard. So, we check for that case and use the ShardReplication
			// to our advantage to reduce the number of topo calls.
			if opt != nil && opt.KeyspaceShard != nil && opt.KeyspaceShard.Keyspace != "" && opt.KeyspaceShard.Shard != "" {
				return ts.GetTabletsByShardCell(ctx, opt.KeyspaceShard.Keyspace, opt.KeyspaceShard.Shard, []string{cellAlias})
			}
			return ts.GetTabletsIndividuallyByCell(ctx, cellAlias, opt)
		}
		if IsErrType(err, NoNode) {
			return nil, nil
		}
		return nil, err
	}

	var capHint int
	if opt != nil && opt.KeyspaceShard == nil {
		capHint = len(listResults)
	}

	tablets := make([]*TabletInfo, 0, capHint)
	for n := range listResults {
		tablet := &topodatapb.Tablet{}
		if err := tablet.UnmarshalVT(listResults[n].Value); err != nil {
			return nil, err
		}
		if opt != nil && opt.KeyspaceShard != nil && opt.KeyspaceShard.Keyspace != "" {
			if opt.KeyspaceShard.Keyspace != tablet.Keyspace {
				continue
			}
			if opt.KeyspaceShard.Shard != "" && opt.KeyspaceShard.Shard != tablet.Shard {
				continue
			}
		}
		tablets = append(tablets, &TabletInfo{Tablet: tablet, version: listResults[n].Version})
	}
	return tablets, nil
}

// GetTabletsIndividuallyByCell returns a sorted list of tablets for topo servers that do not
// directly support the topoConn.List() functionality.
// It returns ErrNoNode if the cell doesn't exist.
// It returns ErrPartialResult if some tablets couldn't be read. The results in the slice are incomplete.
// It returns (nil, nil) if the cell exists, but there are no tablets in it.
func (ts *Server) GetTabletsIndividuallyByCell(ctx context.Context, cell string, opt *GetTabletsByCellOptions) ([]*TabletInfo, error) {
	// If the cell doesn't exist, this will return ErrNoNode.
	aliases, err := ts.GetTabletAliasesByCell(ctx, cell)
	if err != nil {
		return nil, err
	}
	sort.Sort(topoproto.TabletAliasList(aliases))

	var partialResultErr error
	tabletMap, err := ts.GetTabletMap(ctx, aliases, opt)
	if err != nil {
		if IsErrType(err, PartialResult) {
			partialResultErr = err
		} else {
			return nil, err
		}
	}
	tablets := make([]*TabletInfo, 0, len(aliases))
	for _, tabletAlias := range aliases {
		tabletInfo, ok := tabletMap[topoproto.TabletAliasString(tabletAlias)]
		if !ok {
			// tablet disappeared on us (GetTabletMap ignores
			// topo.ErrNoNode), just echo a warning
			log.Warn("failed to load tablet", slog.String("tablet", topoproto.TabletAliasString(tabletAlias)))
		} else {
			tablets = append(tablets, tabletInfo)
		}
	}

	return tablets, partialResultErr
}

// UpdateTablet updates the tablet data only - not associated replication paths.
// It also uses a span, and sends the event.
func (ts *Server) UpdateTablet(ctx context.Context, ti *TabletInfo) error {
	conn, err := ts.ConnForCell(ctx, ti.Alias.Cell)
	if err != nil {
		return err
	}

	span, ctx := trace.NewSpan(ctx, "TopoServer.UpdateTablet")
	span.Annotate("tablet", topoproto.TabletAliasString(ti.Alias))
	defer span.Finish()

	data, err := ti.MarshalVT()
	if err != nil {
		return err
	}
	tabletPath := path.Join(TabletsPath, topoproto.TabletAliasString(ti.Alias), TabletFile)
	newVersion, err := conn.Update(ctx, tabletPath, data, ti.version)
	if err != nil {
		return err
	}
	ti.version = newVersion

	event.Dispatch(&events.TabletChange{
		Tablet: ti.Tablet,
		Status: "updated",
	})
	return nil
}

// UpdateTabletFields is a high level helper to read a tablet record, call an
// update function on it, and then write it back. If the write fails due to
// a version mismatch, it will re-read the record and retry the update.
// If the update succeeds, it returns the updated tablet.
// If the update method returns ErrNoUpdateNeeded, nothing is written,
// and nil,nil is returned.
func (ts *Server) UpdateTabletFields(ctx context.Context, alias *topodatapb.TabletAlias, update func(*topodatapb.Tablet) error) (*topodatapb.Tablet, error) {
	span, ctx := trace.NewSpan(ctx, "TopoServer.UpdateTabletFields")
	span.Annotate("tablet", topoproto.TabletAliasString(alias))
	defer span.Finish()

	for {
		ti, err := ts.GetTablet(ctx, alias)
		if err != nil {
			return nil, err
		}
		if err = update(ti.Tablet); err != nil {
			if IsErrType(err, NoUpdateNeeded) {
				return nil, nil
			}
			return nil, err
		}
		if err = ts.UpdateTablet(ctx, ti); !IsErrType(err, BadVersion) {
			return ti.Tablet, err
		}
	}
}

// Validate makes sure a tablet is represented correctly in the topology server.
func Validate(ctx context.Context, ts *Server, tabletAlias *topodatapb.TabletAlias) error {
	// read the tablet record, make sure it parses
	tablet, err := ts.GetTablet(ctx, tabletAlias)
	if err != nil {
		return err
	}
	if !topoproto.TabletAliasEqual(tablet.Alias, tabletAlias) {
		return vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "bad tablet alias data for tablet %v: %#v", topoproto.TabletAliasString(tabletAlias), tablet.Alias)
	}

	// Validate the entry in the shard replication nodes
	si, err := ts.GetShardReplication(ctx, tablet.Alias.Cell, tablet.Keyspace, tablet.Shard)
	if err != nil {
		return err
	}

	if _, err = si.GetShardReplicationNode(tabletAlias); err != nil {
		return vterrors.Wrapf(err, "tablet %v not found in cell %v shard replication", tabletAlias, tablet.Alias.Cell)
	}

	return nil
}

// CreateTablet creates a new tablet and all associated paths for the
// replication graph.
func (ts *Server) CreateTablet(ctx context.Context, tablet *topodatapb.Tablet) error {
	conn, err := ts.ConnForCell(ctx, tablet.Alias.Cell)
	if err != nil {
		return err
	}

	data, err := tablet.MarshalVT()
	if err != nil {
		return err
	}
	tabletPath := path.Join(TabletsPath, topoproto.TabletAliasString(tablet.Alias), TabletFile)
	if _, err := conn.Create(ctx, tabletPath, data); err != nil {
		return err
	}

	if err := UpdateTabletReplicationData(ctx, ts, tablet); err != nil {
		return err
	}

	event.Dispatch(&events.TabletChange{
		Tablet: tablet,
		Status: "created",
	})

	return nil
}

// DeleteTablet wraps the underlying conn.Delete
// and dispatches the event.
func (ts *Server) DeleteTablet(ctx context.Context, tabletAlias *topodatapb.TabletAlias) error {
	conn, err := ts.ConnForCell(ctx, tabletAlias.Cell)
	if err != nil {
		return err
	}

	// get the current tablet record, if any, to log the deletion
	ti, tErr := ts.GetTablet(ctx, tabletAlias)

	tabletPath := path.Join(TabletsPath, topoproto.TabletAliasString(tabletAlias), TabletFile)
	if err := conn.Delete(ctx, tabletPath, nil); err != nil {
		return err
	}

	// Only try to log if we have the required info.
	if tErr == nil {
		// Only copy the identity info for the tablet. The rest has been deleted.
		event.Dispatch(&events.TabletChange{
			Tablet: &topodatapb.Tablet{
				Alias:    tabletAlias,
				Keyspace: ti.Keyspace,
				Shard:    ti.Shard,
			},
			Status: "deleted",
		})
	}
	return nil
}

// UpdateTabletReplicationData creates or updates the replication
// graph data for a tablet
func UpdateTabletReplicationData(ctx context.Context, ts *Server, tablet *topodatapb.Tablet) error {
	return UpdateShardReplicationRecord(ctx, ts, tablet.Keyspace, tablet.Shard, tablet.Alias)
}

// DeleteTabletReplicationData deletes replication data.
func DeleteTabletReplicationData(ctx context.Context, ts *Server, tablet *topodatapb.Tablet) error {
	return RemoveShardReplicationRecord(ctx, ts, tablet.Alias.Cell, tablet.Keyspace, tablet.Shard, tablet.Alias)
}

// GetTabletMap tries to read all the tablets in the provided list,
// and returns them in a map.
// If error is ErrPartialResult, the results in the map are
// incomplete, meaning some tablets couldn't be read.
// The map is indexed by topoproto.TabletAliasString(tablet alias).
func (ts *Server) GetTabletMap(ctx context.Context, tabletAliases []*topodatapb.TabletAlias, opt *GetTabletsByCellOptions) (map[string]*TabletInfo, error) {
	if len(tabletAliases) == 0 {
		return map[string]*TabletInfo{}, nil
	}
	batches, cells, err := groupAliasesByCell(tabletAliases)
	if err != nil {
		return nil, err
	}
	cis := ts.readCellInfos(ctx, cells, false)
	defer cis.wait()
	return getTabletMapBatches(ctx, tabletAliases, batches, opt, ts.connForCellInfos(cis))
}

// getTabletMap is GetTabletMap reading the tablets through the connections
// that connForCell returns.
func (ts *Server) getTabletMap(ctx context.Context, tabletAliases []*topodatapb.TabletAlias, opt *GetTabletsByCellOptions, connForCell connForCellFunc) (map[string]*TabletInfo, error) {
	if len(tabletAliases) == 0 {
		return map[string]*TabletInfo{}, nil
	}
	batches, _, err := groupAliasesByCell(tabletAliases)
	if err != nil {
		return nil, err
	}
	return getTabletMapBatches(ctx, tabletAliases, batches, opt, connForCell)
}

// getTabletMapBatches reads grouped tablet batches in best-effort mode and
// returns matching tablets indexed by alias string.
func getTabletMapBatches(ctx context.Context, tabletAliases []*topodatapb.TabletAlias, batches []*cellAliasBatch, opt *GetTabletsByCellOptions, connForCell connForCellFunc) (map[string]*TabletInfo, error) {
	span, ctx := trace.NewSpan(ctx, "topo.GetTabletMap")
	span.Annotate("num_tablets", len(tabletAliases))
	defer span.Finish()

	tablets, returnErr := readTabletsBestEffort(ctx, len(tabletAliases), batches, connForCell)
	tabletMap := make(map[string]*TabletInfo, len(tablets))
	for i, ti := range tablets {
		if ti == nil || !tabletMatchesFilter(ti, opt) {
			continue
		}
		tabletMap[topoproto.TabletAliasString(tabletAliases[i])] = ti
	}
	return tabletMap, returnErr
}

// GetTabletList tries to read all the tablets in the provided list,
// and returns them in a list.
// If error is ErrPartialResult, the results in the list are
// incomplete, meaning some tablets couldn't be read.
func (ts *Server) GetTabletList(ctx context.Context, tabletAliases []*topodatapb.TabletAlias, opt *GetTabletsByCellOptions) ([]*TabletInfo, error) {
	if len(tabletAliases) == 0 {
		return []*TabletInfo{}, nil
	}
	batches, cells, err := groupAliasesByCell(tabletAliases)
	if err != nil {
		return nil, err
	}
	cis := ts.readCellInfos(ctx, cells, false)
	defer cis.wait()
	return getTabletListBatches(ctx, tabletAliases, batches, opt, ts.connForCellInfos(cis))
}

// getTabletList is GetTabletList reading the tablets through the
// connections that connForCell returns.
func (ts *Server) getTabletList(ctx context.Context, tabletAliases []*topodatapb.TabletAlias, opt *GetTabletsByCellOptions, connForCell connForCellFunc) ([]*TabletInfo, error) {
	if len(tabletAliases) == 0 {
		return []*TabletInfo{}, nil
	}
	batches, _, err := groupAliasesByCell(tabletAliases)
	if err != nil {
		return nil, err
	}
	return getTabletListBatches(ctx, tabletAliases, batches, opt, connForCell)
}

// getTabletListBatches reads grouped tablet batches in best-effort mode and
// returns matching tablets in input order.
func getTabletListBatches(ctx context.Context, tabletAliases []*topodatapb.TabletAlias, batches []*cellAliasBatch, opt *GetTabletsByCellOptions, connForCell connForCellFunc) ([]*TabletInfo, error) {
	span, ctx := trace.NewSpan(ctx, "topo.GetTabletList")
	span.Annotate("num_tablets", len(tabletAliases))
	defer span.Finish()

	tablets, returnErr := readTabletsBestEffort(ctx, len(tabletAliases), batches, connForCell)
	tabletList := make([]*TabletInfo, 0, len(tablets))
	for _, ti := range tablets {
		if ti == nil || !tabletMatchesFilter(ti, opt) {
			continue
		}
		tabletList = append(tabletList, ti)
	}
	return tabletList, returnErr
}

// InitTablet creates or updates a tablet. If no parent is specified
// in the tablet, and the tablet has a replica type, we will find the
// appropriate parent. If createShardAndKeyspace is true and the
// parent keyspace or shard don't exist, they will be created.  If
// allowUpdate is true, and a tablet with the same ID exists, just update it.
// If a tablet is created as primary, and there is already a different
// primary in the shard, allowPrimaryOverride must be set.
func (ts *Server) InitTablet(ctx context.Context, tablet *topodatapb.Tablet, allowPrimaryOverride, createShardAndKeyspace, allowUpdate bool) error {
	shard, kr, err := ValidateShardName(tablet.Shard)
	if err != nil {
		return err
	}
	tablet.Shard = shard
	tablet.KeyRange = kr

	// get the shard, possibly creating it
	var si *ShardInfo

	if createShardAndKeyspace {
		// create the parent keyspace and shard if needed
		si, err = ts.GetOrCreateShard(ctx, tablet.Keyspace, tablet.Shard)
	} else {
		si, err = ts.GetShard(ctx, tablet.Keyspace, tablet.Shard)
		if IsErrType(err, NoNode) {
			return errors.New("missing parent shard, use -parent option to create it, or CreateKeyspace / CreateShard")
		}
	}

	// get the shard, checks a couple things
	if err != nil {
		return fmt.Errorf("cannot get (or create) shard %v/%v: %v", tablet.Keyspace, tablet.Shard, err)
	}
	if !key.KeyRangeEqual(si.KeyRange, tablet.KeyRange) {
		return fmt.Errorf("shard %v/%v has a different KeyRange: %v != %v", tablet.Keyspace, tablet.Shard, si.KeyRange, tablet.KeyRange)
	}
	if tablet.Type == topodatapb.TabletType_PRIMARY && si.HasPrimary() && !topoproto.TabletAliasEqual(si.PrimaryAlias, tablet.Alias) && !allowPrimaryOverride {
		// InitTablet is deprecated, so the flag has not been renamed
		return fmt.Errorf("creating this tablet would override old primary %v in shard %v/%v, use allow_master_override flag", topoproto.TabletAliasString(si.PrimaryAlias), tablet.Keyspace, tablet.Shard)
	}

	if tablet.Type == topodatapb.TabletType_PRIMARY {
		// we update primary_term_start_time even if the primary hasn't changed
		// because that means a new primary term with the same primary
		tablet.PrimaryTermStartTime = protoutil.TimeToProto(time.Now())
	}

	err = ts.CreateTablet(ctx, tablet)
	if IsErrType(err, NodeExists) && allowUpdate {
		// Try to update then
		oldTablet, err := ts.GetTablet(ctx, tablet.Alias)
		if err != nil {
			return fmt.Errorf("failed reading existing tablet %v: %v", topoproto.TabletAliasString(tablet.Alias), err)
		}

		// Check we have the same keyspace / shard, and if not,
		// require the allowDifferentShard flag.
		if oldTablet.Keyspace != tablet.Keyspace || oldTablet.Shard != tablet.Shard {
			return fmt.Errorf("old tablet has shard %v/%v. Cannot override with shard %v/%v. Delete and re-add tablet if you want to change the tablet's keyspace/shard", oldTablet.Keyspace, oldTablet.Shard, tablet.Keyspace, tablet.Shard)
		}
		oldTablet.Tablet = tablet.CloneVT()
		if err := ts.UpdateTablet(ctx, oldTablet); err != nil {
			return fmt.Errorf("failed updating tablet %v: %v", topoproto.TabletAliasString(tablet.Alias), err)
		}
		return nil
	}
	return err
}

// ParseServingTabletType parses the tablet type into the enum, and makes sure
// that the enum is of serving type (PRIMARY, REPLICA, RDONLY/BATCH).
//
// Note: This function more closely belongs in topoproto, but that would create
// a circular import between packages topo and topoproto.
func ParseServingTabletType(param string) (topodatapb.TabletType, error) {
	servedType, err := topoproto.ParseTabletType(param)
	if err != nil {
		return topodatapb.TabletType_UNKNOWN, err
	}

	if !IsInServingGraph(servedType) {
		return topodatapb.TabletType_UNKNOWN, fmt.Errorf("served_type has to be in the serving graph, not %v", param)
	}

	return servedType, nil
}
