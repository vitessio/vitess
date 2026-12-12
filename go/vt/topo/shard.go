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
	"encoding/hex"
	"errors"
	"log/slog"
	"maps"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/constants/sidecar"
	"vitess.io/vitess/go/event"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/trace"
	"vitess.io/vitess/go/vt/concurrency"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo/events"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
)

const (
	dlTablesAlreadyPresent = "one or more tables were already present in the denylist"
	dlTablesNotPresent     = "one or more tables did not exist in the denylist"
	dlNoCellsForPrimary    = "you cannot specify cells for a primary's tablet control"
)

// Functions for dealing with shard representations in topology.

// addCells will merge both cells list, settling on nil if either list is empty
func addCells(left, right []string) []string {
	if len(left) == 0 || len(right) == 0 {
		return nil
	}

	for _, cell := range right {
		if !InCellList(cell, left) {
			left = append(left, cell)
		}
	}
	return left
}

// removeCellsFromList will remove the cells from the provided list. It returns
// the new list, and a boolean that indicates the returned list is empty.
func removeCellsFromList(toRemove, fullList []string) []string {
	leftoverCells := make([]string, 0)
	for _, cell := range fullList {
		if !InCellList(cell, toRemove) {
			leftoverCells = append(leftoverCells, cell)
		}
	}
	return leftoverCells
}

// IsShardUsingRangeBasedSharding returns true if the shard name
// implies it is using range based sharding.
func IsShardUsingRangeBasedSharding(shard string) bool {
	return strings.Contains(shard, "-")
}

// ValidateShardName takes a shard name and sanitizes it, and also returns
// the KeyRange.
func ValidateShardName(shard string) (string, *topodatapb.KeyRange, error) {
	if err := validateObjectName(shard); err != nil {
		return "", nil, err
	}

	if !IsShardUsingRangeBasedSharding(shard) {
		return shard, nil, nil
	}

	parts := strings.Split(shard, "-")
	if len(parts) != 2 {
		return "", nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "invalid shardId, can only contain one '-': %v", shard)
	}

	keyRange, err := key.ParseKeyRangeParts(parts[0], parts[1])
	if err != nil {
		return "", nil, err
	}

	if len(keyRange.End) > 0 && string(keyRange.Start) >= string(keyRange.End) {
		return "", nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "out of order keys: %v is not strictly smaller than %v", hex.EncodeToString(keyRange.Start), hex.EncodeToString(keyRange.End))
	}

	return strings.ToLower(shard), keyRange, nil
}

// UpdateDeniedTablesOpts specifies options for UpdateDeniedTables.
type UpdateDeniedTablesOpts struct {
	// AllowCreate specifies whether to create a new TabletControl record if one
	// doesn't exist. If false and no record exists, the update is a no-op.
	AllowCreate bool

	// AllowReads specifies whether to allow read queries to the denied tables.
	// This is used for traffic mirroring scenarios.
	AllowReads bool

	// Cells specifies which cells to update. If nil, updates all cells.
	Cells []string

	// Remove specifies whether to remove entries. For PRIMARY tablet types,
	// this removes the specified tables from the deny list. For non-PRIMARY
	// tablet types, this removes the specified cells from the tablet control
	// record (the table list is not modified).
	Remove bool

	// Tables specifies the tables to add or remove from the deny list.
	Tables []string

	// TabletType specifies which tablet type's control record to update.
	TabletType topodatapb.TabletType
}

// ShardInfo is a meta struct that contains metadata to give the data
// more context and convenience. This is the main way we interact with a shard.
type ShardInfo struct {
	keyspace  string
	shardName string
	version   Version
	*topodatapb.Shard
}

// NewShardInfo returns a ShardInfo basing on shard with the
// keyspace / shard. This function should be only used by Server
// implementations.
func NewShardInfo(keyspace, shard string, value *topodatapb.Shard, version Version) *ShardInfo {
	return &ShardInfo{
		keyspace:  keyspace,
		shardName: shard,
		version:   version,
		Shard:     value,
	}
}

// Keyspace returns the keyspace a shard belongs to.
func (si *ShardInfo) Keyspace() string {
	return si.keyspace
}

// ShardName returns the shard name for a shard.
func (si *ShardInfo) ShardName() string {
	return si.shardName
}

// Version returns the shard version from last time it was read or updated.
func (si *ShardInfo) Version() Version {
	return si.version
}

// HasPrimary returns true if the Shard has an assigned primary.
func (si *ShardInfo) HasPrimary() bool {
	return !topoproto.TabletAliasIsZero(si.PrimaryAlias)
}

// GetPrimaryTermStartTime returns the shard's primary term start time as a Time value.
func (si *ShardInfo) GetPrimaryTermStartTime() time.Time {
	return protoutil.TimeFromProto(si.Shard.PrimaryTermStartTime).UTC()
}

// SetPrimaryTermStartTime sets the shard's primary term start time as a Time value.
func (si *ShardInfo) SetPrimaryTermStartTime(t time.Time) {
	si.PrimaryTermStartTime = protoutil.TimeToProto(t)
}

// GetShard is a high level function to read shard data.
// It generates trace spans.
func (ts *Server) GetShard(ctx context.Context, keyspace, shard string) (*ShardInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if err := ValidateKeyspaceName(keyspace); err != nil {
		return nil, err
	}

	if _, _, err := ValidateShardName(shard); err != nil {
		return nil, err
	}

	span, ctx := trace.NewSpan(ctx, "TopoServer.GetShard")
	span.Annotate("keyspace", keyspace)
	span.Annotate("shard", shard)
	defer span.Finish()

	shardPath := shardFilePath(keyspace, shard)

	data, version, err := ts.globalCell.Get(ctx, shardPath)
	if err != nil {
		return nil, err
	}

	value := &topodatapb.Shard{}
	if err = value.UnmarshalVT(data); err != nil {
		return nil, vterrors.Wrapf(err, "GetShard(%v,%v): bad shard data", keyspace, shard)
	}
	return NewShardInfo(keyspace, shard, value, version), nil
}

// updateShard updates the shard data, with the right version.
// It also creates a span, and dispatches the event.
func (ts *Server) updateShard(ctx context.Context, si *ShardInfo) error {
	span, ctx := trace.NewSpan(ctx, "TopoServer.UpdateShard")
	span.Annotate("keyspace", si.keyspace)
	span.Annotate("shard", si.shardName)
	defer span.Finish()

	if err := ctx.Err(); err != nil {
		return err
	}

	data, err := si.MarshalVT()
	if err != nil {
		return err
	}
	shardPath := shardFilePath(si.keyspace, si.shardName)
	newVersion, err := ts.globalCell.Update(ctx, shardPath, data, si.version)
	if err != nil {
		return err
	}
	si.version = newVersion

	event.Dispatch(&events.ShardChange{
		KeyspaceName: si.Keyspace(),
		ShardName:    si.ShardName(),
		Shard:        si.Shard,
		Status:       "updated",
	})
	return nil
}

// UpdateShardFields is a high level helper to read a shard record, call an
// update function on it, and then write it back. If the write fails due to
// a version mismatch, it will re-read the record and retry the update.
// If the update succeeds, it returns the updated ShardInfo.
// If the update method returns ErrNoUpdateNeeded, nothing is written,
// and nil,nil is returned.
//
// Note the callback method takes a ShardInfo, so it can get the
// keyspace and shard from it, or use all the ShardInfo methods.
func (ts *Server) UpdateShardFields(ctx context.Context, keyspace, shard string, update func(*ShardInfo) error) (*ShardInfo, error) {
	for {
		si, err := ts.GetShard(ctx, keyspace, shard)
		if err != nil {
			return nil, err
		}
		if err = update(si); err != nil {
			if IsErrType(err, NoUpdateNeeded) {
				return nil, nil
			}
			return nil, err
		}
		if err = ts.updateShard(ctx, si); !IsErrType(err, BadVersion) {
			return si, err
		}
	}
}

// CreateShard creates a new shard and tries to fill in the right information.
// This will lock the Keyspace, as we may be looking at other shard servedTypes.
// Using GetOrCreateShard is probably a better idea for most use cases.
func (ts *Server) CreateShard(ctx context.Context, keyspace, shard string) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := ValidateKeyspaceName(keyspace); err != nil {
		return err
	}

	// validate parameters
	_, keyRange, err := ValidateShardName(shard)
	if err != nil {
		return err
	}

	// Lock the keyspace, because we'll be looking at ServedTypes.
	ctx, unlock, lockErr := ts.LockKeyspace(ctx, keyspace, "CreateShard")
	if lockErr != nil {
		return lockErr
	}
	defer unlock(&err)

	value := &topodatapb.Shard{
		KeyRange: keyRange,
	}

	// Set primary as serving only if its keyrange doesn't overlap
	// with other shards. This applies to unsharded keyspaces also
	value.IsPrimaryServing = true
	sis, err := ts.FindAllShardsInKeyspace(ctx, keyspace, &FindAllShardsInKeyspaceOptions{
		// Assume that CreateShard may be called by many vttablets concurrently
		// in a large, sharded keyspace. Do not apply concurrency to avoid
		// overwhelming the toposerver.
		//
		// See: https://github.com/vitessio/vitess/pull/5436.
		Concurrency: 1,
	})
	if err != nil && !IsErrType(err, NoNode) {
		return err
	}
	for _, si := range sis {
		if si.KeyRange == nil || key.KeyRangeIntersect(si.KeyRange, keyRange) {
			value.IsPrimaryServing = false
			break
		}
	}

	// Marshal and save.
	data, err := value.MarshalVT()
	if err != nil {
		return err
	}
	shardPath := shardFilePath(keyspace, shard)
	if _, err := ts.globalCell.Create(ctx, shardPath, data); err != nil {
		// Return error as is, we need to propagate
		// ErrNodeExists for instance.
		return err
	}

	event.Dispatch(&events.ShardChange{
		KeyspaceName: keyspace,
		ShardName:    shard,
		Shard:        value,
		Status:       "created",
	})
	return nil
}

// GetOrCreateShard will return the shard object, or create one if it doesn't
// already exist. Note the shard creation is protected by a keyspace Lock.
func (ts *Server) GetOrCreateShard(ctx context.Context, keyspace, shard string) (si *ShardInfo, err error) {
	si, err = ts.GetShard(ctx, keyspace, shard)
	if !IsErrType(err, NoNode) {
		return
	}

	// Create the keyspace, if it does not already exist.
	// We store the sidecar database name in the keyspace record.
	// If not already set, then it is set to the default (_vt) by
	// the first tablet to start in the keyspace and is from
	// then on immutable. Any other tablets that try to come up in
	// this keyspace will be able to serve queries but will fail to
	// fully initialize and perform certain operations (e.g.
	// OnlineDDL or VReplication workflows) if they are using a
	// different sidecar database name.
	ksi := topodatapb.Keyspace{SidecarDbName: sidecar.GetName()}
	if err = ts.CreateKeyspace(ctx, keyspace, &ksi); err != nil && !IsErrType(err, NodeExists) {
		return nil, vterrors.Wrapf(err, "CreateKeyspace(%v) failed", keyspace)
	}

	// make sure a valid vschema has been loaded
	if err = ts.EnsureVSchema(ctx, keyspace); err != nil {
		return nil, vterrors.Wrapf(err, "EnsureVSchema(%v) failed", keyspace)
	}

	// now try to create with the lock, may already exist
	if err = ts.CreateShard(ctx, keyspace, shard); err != nil && !IsErrType(err, NodeExists) {
		return nil, vterrors.Wrapf(err, "CreateShard(%v/%v) failed", keyspace, shard)
	}

	// try to read the shard again, maybe someone created it
	// in between the original GetShard and the LockKeyspace
	return ts.GetShard(ctx, keyspace, shard)
}

// DeleteShard wraps the underlying conn.Delete
// and dispatches the event.
func (ts *Server) DeleteShard(ctx context.Context, keyspace, shard string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	shardPath := shardFilePath(keyspace, shard)
	if err := ts.globalCell.Delete(ctx, shardPath, nil); err != nil {
		return err
	}
	event.Dispatch(&events.ShardChange{
		KeyspaceName: keyspace,
		ShardName:    shard,
		Shard:        nil,
		Status:       "deleted",
	})
	return nil
}

// GetTabletControl returns the Shard_TabletControl for the given tablet type,
// or nil if it is not in the map.
func (si *ShardInfo) GetTabletControl(tabletType topodatapb.TabletType) *topodatapb.Shard_TabletControl {
	for _, tc := range si.TabletControls {
		if tc.TabletType == tabletType {
			return tc
		}
	}
	return nil
}

// UpdateDeniedTables will add or remove the listed tables
// in the shard record's TabletControl structures. Note we don't
// support a lot of the corner cases:
//   - only support one table list per shard. If we encounter a different
//     table list that the provided one, we error out.
//   - we don't support DisableQueryService at the same time as DeniedTables,
//     because it's not used in the same context (vertical vs horizontal sharding)
//
// This function should be called while holding the keyspace lock.
func (si *ShardInfo) UpdateDeniedTables(ctx context.Context, opts UpdateDeniedTablesOpts) error {
	if err := CheckKeyspaceLocked(ctx, si.keyspace); err != nil {
		return err
	}
	if opts.TabletType == topodatapb.TabletType_PRIMARY && len(opts.Cells) > 0 {
		return errors.New(dlNoCellsForPrimary)
	}
	tc := si.GetTabletControl(opts.TabletType)
	if tc == nil {
		// Handle the case where the TabletControl object is new.
		if opts.Remove {
			// We tried to remove something that doesn't exist, log a warning.
			// But we know that our work is done.
			log.Warn("Trying to remove TabletControl.DeniedTables for missing type in shard",
				slog.String("tablet_type", opts.TabletType.String()),
				slog.String("keyspace", si.keyspace),
				slog.String("shard", si.shardName),
			)
			return nil
		}

		if !opts.AllowCreate {
			// We're not creating and there's nothing to update.
			return nil
		}

		// Add constraints to the new record.
		si.TabletControls = append(si.TabletControls, &topodatapb.Shard_TabletControl{
			TabletType:   opts.TabletType,
			Cells:        opts.Cells,
			DeniedTables: opts.Tables,
			AllowReads:   opts.AllowReads,
		})
		return nil
	}

	if opts.TabletType == topodatapb.TabletType_PRIMARY {
		if err := si.updatePrimaryTabletControl(tc, opts.Remove, opts.Tables, opts.AllowReads); err != nil {
			return err
		}
		return nil
	}

	// We have an existing record, update the table lists.
	tc.AllowReads = opts.AllowReads
	if opts.Remove {
		si.removeCellsFromTabletControl(tc, opts.TabletType, opts.Cells)
	} else {
		if !slices.Equal(tc.DeniedTables, opts.Tables) {
			return vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "trying to use two different sets of denied tables for shard %v/%v: %v and %v", si.keyspace, si.shardName, tc.DeniedTables, opts.Tables)
		}
		tc.Cells = addCells(tc.Cells, opts.Cells)
	}

	return nil
}

func (si *ShardInfo) updatePrimaryTabletControl(tc *topodatapb.Shard_TabletControl, remove bool, tables []string, allowReads bool) error {
	tc.AllowReads = allowReads

	var newTables, presentTables []string
	for _, table := range tables {
		if slices.Contains(tc.DeniedTables, table) {
			presentTables = append(presentTables, table)
		} else {
			newTables = append(newTables, table)
		}
	}
	if remove {
		if len(newTables) != 0 {
			// These tables did not exist in the denied list so we don't need to remove them.
			log.Warn(dlTablesNotPresent, slog.Any("tables", newTables))
		}
		var newDenyList []string
		if len(tables) != 0 { // legacy uses
			for _, blt := range tc.DeniedTables {
				mustDelete := slices.Contains(tables, blt)
				if !mustDelete {
					newDenyList = append(newDenyList, blt)
				}
			}
		}
		tc.DeniedTables = newDenyList
		if len(tc.DeniedTables) == 0 {
			si.removeTabletTypeFromTabletControl(topodatapb.TabletType_PRIMARY)
		}
		return nil
	}
	if len(newTables) != len(tables) {
		// Some of the tables already existed in the DeniedTables list so we don't
		// need to add them.
		log.Warn(dlTablesAlreadyPresent,
			slog.Any("tables", presentTables),
			slog.Any("added_tables", append([]string{}, newTables...)))
		// We do need to merge the lists, however.
		tables = append(tables, newTables...)
		tc.DeniedTables = append(tc.DeniedTables, tables...)
		// And be sure to remove any duplicates.
		slices.Sort(tc.DeniedTables)
		tc.DeniedTables = slices.Compact(tc.DeniedTables)
		return nil
	}
	tc.DeniedTables = append(tc.DeniedTables, tables...)
	return nil
}

func (si *ShardInfo) removeTabletTypeFromTabletControl(tabletType topodatapb.TabletType) {
	var tabletControls []*topodatapb.Shard_TabletControl
	for _, tc := range si.TabletControls {
		if tc.TabletType != tabletType {
			tabletControls = append(tabletControls, tc)
		}
	}
	si.TabletControls = tabletControls
}

func (si *ShardInfo) removeCellsFromTabletControl(tc *topodatapb.Shard_TabletControl, tabletType topodatapb.TabletType, cells []string) {
	result := removeCellsFromList(cells, tc.Cells)
	if len(result) == 0 {
		// we don't have any cell left, we need to clear this record
		si.removeTabletTypeFromTabletControl(tabletType)
	} else {
		tc.Cells = result
	}
}

//
// Utility functions for shards
//

// InCellList returns true if the cell list is empty,
// or if the passed cell is in the cell list.
func InCellList(cell string, cells []string) bool {
	if len(cells) == 0 {
		return true
	}
	return slices.Contains(cells, cell)
}

// FindAllTabletAliasesInShard uses the replication graph to find all the
// tablet aliases in the given shard.
//
// It can return ErrPartialResult if some cells were not fetched,
// in which case the result only contains the cells that were fetched.
//
// The tablet aliases are sorted by cell, then by UID.
func (ts *Server) FindAllTabletAliasesInShard(ctx context.Context, keyspace, shard string) ([]*topodatapb.TabletAlias, error) {
	return ts.FindAllTabletAliasesInShardByCell(ctx, keyspace, shard, nil)
}

// FindAllTabletAliasesInShardByCell uses the replication graph to find all the
// tablet aliases in the given shard.
//
// It can return ErrPartialResult if some cells were not fetched,
// in which case the result only contains the cells that were fetched.
//
// The tablet aliases are sorted by cell, then by UID.
func (ts *Server) FindAllTabletAliasesInShardByCell(ctx context.Context, keyspace, shard string, cells []string) ([]*topodatapb.TabletAlias, error) {
	// Read the CellInfo of each of the cells once, of every cell if the
	// caller named none.
	cis := ts.readCellInfos(ctx, cells, false /*strongRead*/)
	defer cis.wait()
	return ts.findAllTabletAliasesInShardByCell(ctx, keyspace, shard, cells, cis)
}

// findAllTabletAliasesInShardByCell is FindAllTabletAliasesInShardByCell
// with the cells' CellInfo records already read: it lists the cells from
// them when the caller named none, and connects to the cells from them.
func (ts *Server) findAllTabletAliasesInShardByCell(ctx context.Context, keyspace, shard string, cells []string, cis *cellInfos) ([]*topodatapb.TabletAlias, error) {
	span, ctx := trace.NewSpan(ctx, "topo.FindAllTabletAliasesInShardbyCell")
	span.Annotate("keyspace", keyspace)
	span.Annotate("shard", shard)
	span.Annotate("num_cells", len(cells))
	defer span.Finish()

	// The caller intents to all cells
	if len(cells) == 0 {
		if cis.err != nil {
			return nil, cis.err
		}
		cells = cis.cells()
	}
	connForCell := ts.connForCellInfos(cis)

	// read the shard information to find the cells
	si, err := ts.GetShard(ctx, keyspace, shard)
	if err != nil {
		return nil, err
	}

	resultAsMap := make(map[string]*topodatapb.TabletAlias)
	if si.HasPrimary() {
		if InCellList(si.PrimaryAlias.Cell, cells) {
			resultAsMap[topoproto.TabletAliasString(si.PrimaryAlias)] = si.PrimaryAlias
		}
	}

	// read the replication graph in each cell and add all found tablets
	wg := sync.WaitGroup{}
	mutex := sync.Mutex{}
	rec := concurrency.AllErrorRecorder{}
	result := make([]*topodatapb.TabletAlias, 0, len(resultAsMap))
	for _, cell := range cells {
		wg.Add(1)
		go func(cell string) {
			defer wg.Done()
			sri, err := ts.getShardReplication(ctx, cell, keyspace, shard, connForCell)
			switch {
			case err == nil:
				mutex.Lock()
				for _, node := range sri.Nodes {
					resultAsMap[topoproto.TabletAliasString(node.TabletAlias)] = node.TabletAlias
				}
				mutex.Unlock()
			case IsErrType(err, NoNode):
				// There is no shard replication for this shard in this cell. NOOP
			default:
				rec.RecordError(vterrors.Wrapf(err, "GetShardReplication(%v, %v, %v) failed.", cell, keyspace, shard))
				return
			}
		}(cell)
	}
	wg.Wait()
	err = nil
	if rec.HasErrors() {
		log.Warn("FindAllTabletAliasesInShard: got partial result", slog.String("keyspace", keyspace), slog.String("shard", shard), slog.Any("error", rec.Error()))
		err = NewError(PartialResult, shard)
	}

	for _, a := range resultAsMap {
		result = append(result, a.CloneVT())
	}
	sort.Sort(topoproto.TabletAliasList(result))
	return result, err
}

// GetTabletsByShard returns the tablets in the given shard using all cells.
// It can return ErrPartialResult if it couldn't read all the cells, or all
// the individual tablets, in which case the result is valid, but partial.
func (ts *Server) GetTabletsByShard(ctx context.Context, keyspace, shard string) ([]*TabletInfo, error) {
	return ts.GetTabletsByShardCell(ctx, keyspace, shard, nil)
}

// GetTabletsByShardCell returns the tablets in the given shard. It can return
// ErrPartialResult if it couldn't read all the cells, or all the individual
// tablets, in which case the result is valid, but partial.
func (ts *Server) GetTabletsByShardCell(ctx context.Context, keyspace, shard string, cells []string) ([]*TabletInfo, error) {
	span, ctx := trace.NewSpan(ctx, "topo.GetTabletsByShardCell")
	span.Annotate("keyspace", keyspace)
	span.Annotate("shard", shard)
	span.Annotate("num_cells", len(cells))
	defer span.Finish()

	// Read the cells' CellInfo records once, for the replication graphs
	// and the tablet records alike.
	cis := ts.readCellInfos(ctx, cells, false /*strongRead*/)
	defer cis.wait()

	// if we get a partial result, we keep going. It most likely means
	// a cell is out of commission.
	aliases, err := ts.findAllTabletAliasesInShardByCell(ctx, keyspace, shard, cells, cis)
	if err != nil && !IsErrType(err, PartialResult) {
		return nil, err
	}

	// get the tablets for the cells we were able to reach, forward
	// ErrPartialResult from FindAllTabletAliasesInShard
	result, gerr := ts.getTabletList(ctx, aliases, nil, ts.connForCellInfos(cis))
	if gerr == nil && err != nil {
		gerr = err
	}
	return result, gerr
}

// GetTabletMapForShard returns the tablets for a shard. It can return
// ErrPartialResult if it couldn't read all the cells, or all
// the individual tablets, in which case the map is valid, but partial.
// The map is indexed by topoproto.TabletAliasString(tablet alias).
func (ts *Server) GetTabletMapForShard(ctx context.Context, keyspace, shard string) (map[string]*TabletInfo, error) {
	return ts.GetTabletMapForShardByCell(ctx, keyspace, shard, nil)
}

// GetTabletMapForShardByCell returns the tablets for a shard. It can return
// ErrPartialResult if it couldn't read all the cells, or all
// the individual tablets, in which case the map is valid, but partial.
// The map is indexed by topoproto.TabletAliasString(tablet alias).
func (ts *Server) GetTabletMapForShardByCell(ctx context.Context, keyspace, shard string, cells []string) (map[string]*TabletInfo, error) {
	// Read the cells' CellInfo records once, for the replication graphs
	// and the tablet records alike.
	cis := ts.readCellInfos(ctx, cells, false /*strongRead*/)
	defer cis.wait()

	// if we get a partial result, we keep going. It most likely means
	// a cell is out of commission.
	aliases, err := ts.findAllTabletAliasesInShardByCell(ctx, keyspace, shard, cells, cis)
	if err != nil && !IsErrType(err, PartialResult) {
		return nil, err
	}

	// get the tablets for the cells we were able to reach, forward
	// ErrPartialResult from FindAllTabletAliasesInShard
	result, gerr := ts.getTabletMap(ctx, aliases, nil, ts.connForCellInfos(cis))
	if gerr == nil && err != nil {
		gerr = err
	}
	return result, gerr
}

// GetTabletMapForShardWithCellTimeout returns the tablets of a shard like GetTabletMapForShard,
// but reads each cell with its own deadline of cellTimeout. The topology server of a cell that is
// cut off does not answer until the caller gives up: GetTabletMapForShard then spends the caller's
// whole deadline waiting for it, and the reads of the tablet records of the cells that did answer
// fail with it. Here, an unreachable cell costs at most cellTimeout, and the tablets of the other
// cells are returned with ErrPartialResult. The map is indexed by
// topoproto.TabletAliasString(tablet alias).
func (ts *Server) GetTabletMapForShardWithCellTimeout(ctx context.Context, keyspace, shard string, cellTimeout time.Duration) (map[string]*TabletInfo, error) {
	result, _, err := ts.GetTabletMapAndFailedCellsForShard(ctx, keyspace, shard, cellTimeout)
	return result, err
}

// GetTabletMapAndFailedCellsForShard is GetTabletMapForShardWithCellTimeout, and also returns the
// cells that did not answer within cellTimeout, sorted, so that the caller can tell a tablet whose
// cell's topology server does not answer from a tablet that does not exist.
func (ts *Server) GetTabletMapAndFailedCellsForShard(ctx context.Context, keyspace, shard string, cellTimeout time.Duration) (map[string]*TabletInfo, []string, error) {
	// The shard record lives in the global topology server: read it on its own, so that a shard
	// that does not exist is an error also when no cell is registered, and no read of a cell
	// reaches it.
	if _, err := ts.GetShard(ctx, keyspace, shard); err != nil {
		return nil, nil, err
	}
	cells, err := ts.GetCellInfoNames(ctx)
	if err != nil {
		return nil, nil, err
	}
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		result   = make(map[string]*TabletInfo)
		failed   []string
		firstErr error
		answered int
	)
	for _, cell := range cells {
		wg.Go(func() {
			cellCtx, cancel := context.WithTimeout(ctx, cellTimeout)
			defer cancel()
			tablets, err := ts.GetTabletMapForShardByCell(cellCtx, keyspace, shard, []string{cell})
			mu.Lock()
			defer mu.Unlock()
			maps.Copy(result, tablets)
			if err == nil {
				answered++
				return
			}
			failed = append(failed, cell)
			if firstErr == nil && !IsErrType(err, PartialResult) {
				firstErr = err
			}
		})
	}
	wg.Wait()
	if len(failed) == 0 {
		return result, nil, nil
	}
	sort.Strings(failed)
	if answered == 0 && len(result) == 0 && firstErr != nil {
		// No cell answered: for example, the shard does not exist.
		return nil, failed, firstErr
	}
	log.Warn("GetTabletMapForShardWithCellTimeout: got partial result", slog.String("keyspace", keyspace), slog.String("shard", shard), slog.String("failed_cells", strings.Join(failed, ",")))
	return result, failed, NewError(PartialResult, strings.Join(failed, ","))
}

func shardFilePath(keyspace, shard string) string {
	return path.Join(KeyspacesPath, keyspace, ShardsPath, shard, ShardFile)
}

// WatchShardData wraps the data we receive on the watch channel
// The WatchShard API guarantees exactly one of Value or Err will be set.
type WatchShardData struct {
	Value *topodatapb.Shard
	Err   error
}

// WatchShard will set a watch on the Shard object.
// It has the same contract as conn.Watch, but it also unpacks the
// contents into a Shard object
func (ts *Server) WatchShard(ctx context.Context, keyspace, shard string) (*WatchShardData, <-chan *WatchShardData, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	shardPath := shardFilePath(keyspace, shard)
	ctx, cancel := context.WithCancel(ctx)

	current, wdChannel, err := ts.globalCell.Watch(ctx, shardPath)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	value := &topodatapb.Shard{}
	if err := value.UnmarshalVT(current.Contents); err != nil {
		// Cancel the watch, drain channel.
		cancel()
		for range wdChannel {
		}
		return nil, nil, vterrors.Wrapf(err, "error unpacking initial Shard object")
	}

	changes := make(chan *WatchShardData, 10)
	// The background routine reads any event from the watch channel,
	// translates it, and sends it to the caller.
	// If cancel() is called, the underlying Watch() code will
	// send an ErrInterrupted and then close the channel. We'll
	// just propagate that back to our caller.
	go func() {
		defer cancel()
		defer close(changes)

		for wd := range wdChannel {
			if wd.Err != nil {
				// Last error value, we're done.
				// wdChannel will be closed right after
				// this, no need to do anything.
				changes <- &WatchShardData{Err: wd.Err}
				return
			}

			value := &topodatapb.Shard{}
			if err := value.UnmarshalVT(wd.Contents); err != nil {
				cancel()
				for range wdChannel {
				}
				changes <- &WatchShardData{Err: vterrors.Wrapf(err, "error unpacking Shard object")}
				return
			}

			changes <- &WatchShardData{Value: value}
		}
	}()

	return &WatchShardData{Value: value}, changes, nil
}
