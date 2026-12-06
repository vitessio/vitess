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

package vtgate

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/vt/graph"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/vindexes"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

// The full SQL error that the user sees in their vtgate connection looks like this:
// failed to update vschema as the session's version was stale; please try again (errno 1105) (sqlstate HY000) during query: ALTER VSCHEMA DROP TABLE t864
var ErrStaleVSchema = errors.New("failed to update vschema as the session's version was stale; please try again")

// VSchemaManager is used to watch for updates to the vschema and to implement
// the DDL commands to add / remove vindexes
type VSchemaManager struct {
	mu                      sync.Mutex
	currentSrvVschema       *vschemapb.SrvVSchema
	currentVschema          *vindexes.VSchema
	lastLocalSrvVSchemaTime time.Time
	peerSrvVSchemas         map[string]*vschemapb.SrvVSchema
	serv                    srvtopo.Server
	cell                    string
	subscriber              func(vschema *vindexes.VSchema, stats *VSchemaStats)
	schema                  SchemaInfo
	parser                  *sqlparser.Parser

	// onUpsertExternalClusters starts or updates peer connections before
	// publishing a new VSchema that may route to them.
	onUpsertExternalClusters func(clusters map[string]*topodatapb.ExternalVitessCluster, watchedKeyspaces map[string][]string)

	// onPruneExternalClusters tears down removed peer connections AFTER the new
	// VSchema is published so in-flight queries never see a closed peer.
	onPruneExternalClusters func(clusters map[string]*topodatapb.ExternalVitessCluster)

	// onKeyspaceRouteChanged notifies listeners after a primary keyspace routing
	// rule changes away from oldTarget so buffered queries can drain.
	onKeyspaceRouteChanged func(oldTarget topo.KeyspaceRoute)
}

// SchemaInfo is an interface to schema tracker.
type SchemaInfo interface {
	Tables(ks string) map[string]*vindexes.TableInfo
	Views(ks string) map[string]sqlparser.TableStatement
	UDFs(ks string) []string
}

// GetCurrentSrvVschema returns a copy of the latest SrvVschema from the
// topo watch
func (vm *VSchemaManager) GetCurrentSrvVschema() *vschemapb.SrvVSchema {
	vm.mu.Lock()
	defer vm.mu.Unlock()
	return vm.currentSrvVschema.CloneVT()
}

// UpdateVSchema propagates the updated vschema to the topo. The entry for
// the given keyspace is updated in the global topo, and the full SrvVSchema
// is updated in all known cells.
func (vm *VSchemaManager) UpdateVSchema(ctx context.Context, ks *topo.KeyspaceVSchemaInfo, srv *vschemapb.SrvVSchema) error {
	topoServer, err := vm.serv.GetTopoServer()
	if err != nil {
		return err
	}

	_, err = vindexes.BuildKeyspace(ks.Keyspace, vm.parser)
	if err != nil {
		return err
	}

	err = topoServer.SaveVSchema(ctx, ks)
	if err != nil {
		if topo.IsErrType(err, topo.BadVersion) {
			// Provide a more useful error message to the user.
			return ErrStaleVSchema
		}
		return err
	}

	cells, err := topoServer.GetKnownCells(ctx)
	if err != nil {
		return err
	}

	// even if one cell fails, continue to try the others
	for _, cell := range cells {
		cellErr := topoServer.UpdateSrvVSchema(ctx, cell, srv)
		if cellErr != nil {
			err = cellErr
			log.Error("error updating vschema in cell", slog.String("cell", cell), slog.Any("error", cellErr))
		}
	}
	if err != nil {
		return err
	}

	// Update all the local copy of VSchema if the topo update is successful.
	vm.VSchemaUpdate(srv, err)

	return nil
}

// VSchemaUpdate builds the VSchema from SrvVschema and call subscribers.
func (vm *VSchemaManager) VSchemaUpdate(v *vschemapb.SrvVSchema, err error) bool {
	log.Info("Received vschema update")
	transientErr := false
	switch {
	case err == nil:
		// Good case, we can try to save that value.
	case topo.IsErrType(err, topo.NoNode):
		// If the SrvVschema disappears, we need to clear our record.
		v = nil
	default:
		log.Error("SrvVschema watch error", slog.Any("error", err))
		if vschemaCounters != nil {
			vschemaCounters.Add("WatchError", 1)
		}
		transientErr = true
	}

	if v != nil && vm.onUpsertExternalClusters != nil {
		vm.onUpsertExternalClusters(v.GetExternalClusters(), watchedPeerKeyspaces(v))
	}

	var switchedTargets []topo.KeyspaceRoute
	func() {
		vm.mu.Lock()
		defer vm.mu.Unlock()

		// Preserve last-known SrvVSchema across transient watch errors so we do
		// not emit spurious route-change notifications on recovery.
		if transientErr && vm.currentSrvVschema != nil {
			if vm.subscriber != nil && vm.currentVschema != nil {
				vm.subscriber(vm.currentVschema, vSchemaStats(err, vm.currentVschema))
			}
			return
		}

		oldRoutes := primaryKeyspaceRouteMap(vm.currentSrvVschema)
		newRoutes := primaryKeyspaceRouteMap(v)
		switchedTargets = switchedKeyspaceRouteTargets(oldRoutes, newRoutes)

		vm.currentSrvVschema = v
		vschema := vm.currentVschema

		if v == nil {
			if vm.currentVschema == nil || topo.IsErrType(err, topo.NoNode) {
				vschema = vindexes.BuildVSchema(&vschemapb.SrvVSchema{}, vm.parser)
				vm.currentVschema = vschema
				vm.lastLocalSrvVSchemaTime = vschema.GetCreated()
			}
		} else {
			vschema = vm.buildAndEnhanceVSchemaLocked(v)
			vm.currentVschema = vschema
			vm.lastLocalSrvVSchemaTime = vschema.GetCreated()
		}

		if vm.subscriber != nil {
			vm.subscriber(vschema, vSchemaStats(err, vschema))
		}
	}()

	if !transientErr && vm.onPruneExternalClusters != nil {
		if v != nil {
			vm.onPruneExternalClusters(v.GetExternalClusters())
		} else if topo.IsErrType(err, topo.NoNode) {
			vm.onPruneExternalClusters(nil)
		}
	}

	if vm.onKeyspaceRouteChanged != nil {
		for _, oldTarget := range switchedTargets {
			vm.onKeyspaceRouteChanged(oldTarget)
		}
	}
	return true
}

// PeerVSchemaUpdate applies a live SrvVSchema update received from a mounted
// peer cluster and republishes the enhanced VSchema without advancing the local
// SrvVSchema timestamp observed by waitForNewerVSchema.
func (vm *VSchemaManager) PeerVSchemaUpdate(cluster string, peerSrv *vschemapb.SrvVSchema) {
	vm.mu.Lock()
	defer vm.mu.Unlock()

	if vm.peerSrvVSchemas == nil {
		vm.peerSrvVSchemas = make(map[string]*vschemapb.SrvVSchema)
	}
	if peerSrv == nil {
		delete(vm.peerSrvVSchemas, cluster)
	} else {
		vm.peerSrvVSchemas[cluster] = peerSrv.CloneVT()
	}

	if vm.currentSrvVschema == nil {
		return
	}
	vschema := vm.buildAndEnhanceVSchemaLocked(vm.currentSrvVschema)
	if !vm.lastLocalSrvVSchemaTime.IsZero() {
		vschema.SetCreated(vm.lastLocalSrvVSchemaTime)
	}
	vm.currentVschema = vschema
	if vm.subscriber != nil {
		vm.subscriber(vschema, vSchemaStats(nil, vschema))
	}
}

func watchedPeerKeyspaces(v *vschemapb.SrvVSchema) map[string][]string {
	out := make(map[string][]string)
	seen := make(map[string]map[string]bool)
	for _, rule := range v.GetKeyspaceRoutingRules().GetRules() {
		cluster := rule.GetToExternalCluster()
		ks := rule.GetToKeyspace()
		if cluster == "" || ks == "" {
			continue
		}
		if seen[cluster] == nil {
			seen[cluster] = make(map[string]bool)
		}
		if !seen[cluster][ks] {
			seen[cluster][ks] = true
			out[cluster] = append(out[cluster], ks)
		}
	}
	return out
}

// primaryKeyspaceRouteMap extracts primary-only keyspace routing rules
// (rules without an @replica or @rdonly suffix).
func primaryKeyspaceRouteMap(v *vschemapb.SrvVSchema) map[string]topo.KeyspaceRoute {
	routes := make(map[string]topo.KeyspaceRoute)
	for _, rule := range v.GetKeyspaceRoutingRules().GetRules() {
		from := rule.GetFromKeyspace()
		if strings.Contains(from, "@") {
			continue
		}
		routes[from] = topo.KeyspaceRoute{
			Keyspace:        rule.GetToKeyspace(),
			ExternalCluster: rule.GetToExternalCluster(),
		}
	}
	return routes
}

// switchedKeyspaceRouteTargets returns every previous primary destination whose
// routing changed between oldRoutes and newRoutes.
func switchedKeyspaceRouteTargets(oldRoutes, newRoutes map[string]topo.KeyspaceRoute) []topo.KeyspaceRoute {
	var switched []topo.KeyspaceRoute
	for fromKs, oldTo := range oldRoutes {
		newTo, exists := newRoutes[fromKs]
		localSelf := topo.KeyspaceRoute{Keyspace: fromKs}
		if !exists {
			if oldTo != localSelf {
				switched = append(switched, oldTo)
			}
			continue
		}
		if oldTo != newTo {
			switched = append(switched, oldTo)
		}
	}
	for fromKs, newTo := range newRoutes {
		localSelf := topo.KeyspaceRoute{Keyspace: fromKs}
		if _, hadOld := oldRoutes[fromKs]; !hadOld && newTo != localSelf {
			switched = append(switched, localSelf)
		}
	}
	return switched
}

func vSchemaStats(err error, vschema *vindexes.VSchema) *VSchemaStats {
	// Build the display version. At this point, three cases:
	// - v is nil, vschema is empty, and err is set:
	//     1. when the watch returned an error.
	//     2. when BuildVSchema failed.
	// - v is set, vschema is full, and err is nil:
	//     3. when everything worked.
	errorMessage := ""
	if err != nil {
		errorMessage = err.Error()
	}

	stats := NewVSchemaStats(vschema, errorMessage)
	return stats
}

// Rebuild will rebuild and publish the new vschema.
// This method should be called when the underlying schema has changed.
// Holding vm.mu across subscriber publication prevents an older Rebuild from
// overwriting a newer VSchemaUpdate (for example across a ClusterMigrate flip).
func (vm *VSchemaManager) Rebuild() {
	vm.mu.Lock()
	defer vm.mu.Unlock()

	v := vm.currentSrvVschema
	if v == nil {
		log.Info("No vschema to enhance")
		return
	}
	vschema := vm.buildAndEnhanceVSchemaLocked(v)
	if !vm.lastLocalSrvVSchemaTime.IsZero() {
		vschema.SetCreated(vm.lastLocalSrvVSchemaTime)
	}
	vm.currentVschema = vschema

	log.Info("Received schema update")
	if vm.subscriber != nil {
		vm.subscriber(vschema, vSchemaStats(nil, vschema))
		log.Info("Sent vschema to subscriber")
	}
}

// buildAndEnhanceVSchemaLocked builds a new VSchema with live peer schemas and
// local SchemaTracker metadata. Caller must hold vm.mu.
func (vm *VSchemaManager) buildAndEnhanceVSchemaLocked(v *vschemapb.SrvVSchema) *vindexes.VSchema {
	vschema := vindexes.BuildVSchema(v, vm.parser)
	if len(vm.peerSrvVSchemas) > 0 {
		vschema.SetExternalKeyspaceSchemas(vm.peerSrvVSchemas, vm.parser)
	}
	if vm.schema != nil {
		vm.updateFromSchema(vschema)
		markErrorIfCyclesInFk(vschema)
		vindexes.AddAdditionalGlobalTables(v, vschema)
		vindexes.RebuildRoutingRules(v, vschema, vm.parser)
	}
	return vschema
}

func (vm *VSchemaManager) updateFromSchema(vschema *vindexes.VSchema) {
	for ksName, ks := range vschema.Keyspaces {
		vm.updateViewInfo(ks, ksName)
		vm.updateTableInfo(vschema, ks, ksName)
		vm.updateUDFsInfo(ks, ksName)
	}
}

func (vm *VSchemaManager) updateViewInfo(ks *vindexes.KeyspaceSchema, ksName string) {
	views := vm.schema.Views(ksName)
	if views == nil {
		return
	}
	ks.Views = make(map[string]*vindexes.View, len(views))
	for name, def := range views {
		v := &vindexes.View{
			Name:      name,
			Keyspace:  ks.Keyspace,
			Statement: def,
		}
		ks.Views[name] = v
	}
}

func (vm *VSchemaManager) updateTableInfo(vschema *vindexes.VSchema, ks *vindexes.KeyspaceSchema, ksName string) {
	m := vm.schema.Tables(ksName)
	// Before we add the foreign key definitions in the tables, we need to make sure that all the tables
	// are created in the Vschema, so that later when we try to find the routed tables, we don't end up
	// getting dummy tables.
	for tblName, tblInfo := range m {
		setColumns(ks, tblName, tblInfo.Columns)
	}

	// Now that we have ensured that all the tables are created, we can start populating the foreign keys
	// in the tables.
	for tblName, tblInfo := range m {
		// We should only add foreign key table info to the routed tables only where the DML operations will be routed.
		rTbl, _ := vschema.FindRoutedTable(ksName, tblName, topodatapb.TabletType_PRIMARY)
		if rTbl == nil {
			log.Warn("unable to find routed table", slog.String("table", tblName), slog.String("keyspace", ksName))
			continue
		}

		// Skip adding local schema-tracker foreign keys or indexes if the table
		// is routed to a different keyspace or an external Vitess cluster.
		if rTbl.Keyspace.ExternalCluster != "" || rTbl.Keyspace.Name != ksName || rTbl.Name.String() != tblName {
			log.Warn("table routed to another table", slog.String("table", tblName), slog.String("keyspace", ksName), slog.String("routed_to", rTbl.String()))
			continue
		}

		for _, fkDef := range tblInfo.ForeignKeys {
			// Ignore internal tables as part of foreign key references.
			if schema.IsInternalOperationTableName(fkDef.ReferenceDefinition.ReferencedTable.Name.String()) {
				continue
			}
			parentTbl, err := vschema.FindRoutedTable(ksName, fkDef.ReferenceDefinition.ReferencedTable.Name.String(), topodatapb.TabletType_PRIMARY)
			if err != nil || parentTbl == nil {
				attrs := []slog.Attr{slog.String("parent_table", fkDef.ReferenceDefinition.ReferencedTable.Name.String())}
				if err != nil {
					attrs = append(attrs, slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
				}
				log.Error("error finding parent table", attrs...)
				continue
			}
			rTbl.ParentForeignKeys = append(rTbl.ParentForeignKeys, vindexes.NewParentFkInfo(parentTbl, fkDef))
			parentTbl.ChildForeignKeys = append(parentTbl.ChildForeignKeys, vindexes.NewChildFkInfo(rTbl, fkDef))
		}
		for _, idxDef := range tblInfo.Indexes {
			switch idxDef.Info.Type {
			case sqlparser.IndexTypePrimary:
				for _, idxCol := range idxDef.Columns {
					rTbl.PrimaryKey = append(rTbl.PrimaryKey, idxCol.Column)
				}
			case sqlparser.IndexTypeUnique:
				var uniqueKey []sqlparser.Expr
				for _, idxCol := range idxDef.Columns {
					if idxCol.Expression == nil {
						uniqueKey = append(uniqueKey, sqlparser.NewColName(idxCol.Column.String()))
					} else {
						uniqueKey = append(uniqueKey, idxCol.Expression)
					}
				}
				rTbl.UniqueKeys = append(rTbl.UniqueKeys, uniqueKey)
			}
		}
	}
}

// updateUDFsInfo updates the aggregate UDFs in the Vschema.
func (vm *VSchemaManager) updateUDFsInfo(ks *vindexes.KeyspaceSchema, ksName string) {
	ks.AggregateUDFs = vm.schema.UDFs(ksName)
}

func markErrorIfCyclesInFk(vschema *vindexes.VSchema) {
	for ksName, ks := range vschema.Keyspaces {
		// Only check cyclic foreign keys for keyspaces that have
		// foreign keys managed in Vitess.
		if ks.ForeignKeyMode != vschemapb.Keyspace_managed {
			continue
		}
		/*
			3 cases for creating the graph for cycle detection:
			1. ON DELETE RESTRICT ON UPDATE RESTRICT: This is the simplest case where no update/delete is required on the child table, we only need to verify whether a value exists or not. So we don't need to add any edge for this case.
			2. ON DELETE SET NULL, ON UPDATE SET NULL, ON UPDATE CASCADE: In this case having any update/delete on any of the columns in the parent side of the foreign key will make a corresponding delete/update on all the column in the child side of the foreign key. So we will add an edge from all the columns in the parent side to all the columns in the child side.
			3. ON DELETE CASCADE: This is a special case wherein a deletion on the parent table will affect all the columns in the child table irrespective of the columns involved in the foreign key! So, we'll add an edge from all the columns in the parent side of the foreign key to all the columns of the child table.
		*/
		g := graph.NewGraph[string]()
		for _, table := range ks.Tables {
			for _, cfk := range table.ChildForeignKeys {
				// Check for case 1.
				if cfk.OnUpdate.IsRestrict() && cfk.OnDelete.IsRestrict() {
					continue
				}

				childTable := cfk.Table
				var parentVertices []string
				var childVertices []string
				for _, column := range cfk.ParentColumns {
					parentVertices = append(parentVertices, sqlparser.String(sqlparser.NewColNameWithQualifier(column.String(), table.GetTableName())))
				}

				// Check for case 3.
				if cfk.OnDelete.IsCascade() {
					for _, column := range childTable.Columns {
						childVertices = append(childVertices, sqlparser.String(sqlparser.NewColNameWithQualifier(column.Name.String(), childTable.GetTableName())))
					}
				} else {
					// Case 2.
					for _, column := range cfk.ChildColumns {
						childVertices = append(childVertices, sqlparser.String(sqlparser.NewColNameWithQualifier(column.String(), childTable.GetTableName())))
					}
				}
				addCrossEdges(g, parentVertices, childVertices)
			}
		}
		hasCycle, cycle := g.HasCycles()
		if hasCycle {
			ks.Error = vterrors.VT09019(ksName, cycle)
		}
	}
}

// addCrossEdges adds the edges from all the vertices in the first list to all the vertices in the second list.
func addCrossEdges(g *graph.Graph[string], from []string, to []string) {
	for _, fromStr := range from {
		for _, toStr := range to {
			g.AddEdge(fromStr, toStr)
		}
	}
}

func setColumns(ks *vindexes.KeyspaceSchema, tblName string, columns []vindexes.Column) *vindexes.BaseTable {
	vTbl := ks.Tables[tblName]
	if vTbl == nil {
		// a table that is unknown by the vschema. we add it as a normal table
		ks.Tables[tblName] = &vindexes.BaseTable{
			Name:                    sqlparser.NewIdentifierCS(tblName),
			Keyspace:                ks.Keyspace,
			Columns:                 columns,
			ColumnListAuthoritative: true,
		}
		return ks.Tables[tblName]
	}
	// if we found the matching table and the vschema view of it is not authoritative, then we just update the columns of the table
	if !vTbl.ColumnListAuthoritative {
		vTbl.Columns = columns
		vTbl.ColumnListAuthoritative = true
	}
	return ks.Tables[tblName]
}
