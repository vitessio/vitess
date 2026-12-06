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

package clustermigrate

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"vitess.io/vitess/go/sqlescape"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vterrors"
)

func filterUserTables(raw []string) []string {
	var out []string
	for _, t := range raw {
		if !schema.IsInternalOperationTableName(t) {
			out = append(out, t)
		}
	}
	return out
}

func ensureUnshardedVSchemaTables(targetVSchema *vschemapb.Keyspace, tables []string) {
	if targetVSchema.Tables == nil {
		targetVSchema.Tables = make(map[string]*vschemapb.Table)
	}
	for _, table := range tables {
		if _, ok := targetVSchema.Tables[table]; !ok {
			targetVSchema.Tables[table] = &vschemapb.Table{}
		}
	}
}

func validateCreateRequest(req *vtctldatapb.ClusterMigrateCreateRequest) error {
	switch {
	case req.Workflow == "":
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "workflow is required")
	case req.SourceKeyspace == "":
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "source_keyspace is required")
	case req.TargetKeyspace == "":
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "target_keyspace is required")
	case req.SourceCluster == "":
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "source_cluster is required")
	case req.TargetCluster == "":
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "target_cluster is required")
	case req.SourceTopo == nil || req.SourceTopo.Server == "" || req.SourceTopo.Root == "":
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "source_topo with server and root is required")
	case req.TargetTopo == nil || req.TargetTopo.Server == "" || req.TargetTopo.Root == "":
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "target_topo with server and root is required")
	}
	if err := topo.ValidatePeerClusterName(req.SourceCluster); err != nil {
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid source_cluster: %v", err)
	}
	if err := topo.ValidatePeerClusterName(req.TargetCluster); err != nil {
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid target_cluster: %v", err)
	}
	if req.SourceTopo.TopoType == "" {
		req.SourceTopo.TopoType = "etcd2"
	}
	if req.TargetTopo.TopoType == "" {
		req.TargetTopo.TopoType = "etcd2"
	}
	return nil
}

// Create creates a cross-cluster keyspace migration with bidirectional peer
// registration, pre-warmed vtgate routing, and VReplication streams from the
// source cluster to the target cluster.
func (s *Service) Create(ctx context.Context, req *vtctldatapb.ClusterMigrateCreateRequest) (resp *vtctldatapb.WorkflowStatusResponse, err error) {
	if err := validateCreateRequest(req); err != nil {
		return nil, err
	}
	if s.createStreams == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "ClusterMigrate service has no stream creator configured")
	}

	if existing, loadErr := s.loadMeta(ctx, req.TargetKeyspace, req.Workflow); loadErr == nil && existing != nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_ALREADY_EXISTS, "ClusterMigrate workflow %s.%s already exists", req.TargetKeyspace, req.Workflow)
	}

	sourceTs, err := topo.OpenServerWithTopoConfig(req.SourceTopo)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to open source cluster %q topo", req.SourceCluster)
	}
	defer sourceTs.Close()

	sourceLockCtx, targetLockCtx, unlock, err := lockBothClusterKeyspaces(ctx, sourceTs, req.SourceCluster, req.SourceKeyspace, s.ts, req.TargetCluster, req.TargetKeyspace, "ClusterMigrateCreate", defaultTimeout+60*time.Second)
	if err != nil {
		return nil, err
	}
	defer unlock(&err)
	checkLocks := s.newLockChecker(sourceLockCtx, req.SourceKeyspace, targetLockCtx, req.TargetKeyspace)
	s = s.withFencedTMC(checkLocks)

	// Re-check existence under locks to prevent duplicate Create races.
	if existing, loadErr := s.loadMeta(ctx, req.TargetKeyspace, req.Workflow); loadErr == nil && existing != nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_ALREADY_EXISTS, "ClusterMigrate workflow %s.%s already exists", req.TargetKeyspace, req.Workflow)
	}

	targetRules, err := topotools.GetKeyspaceRouteTargets(ctx, s.ts)
	if err != nil {
		return nil, err
	}
	if r, ok := targetRules[req.TargetKeyspace]; ok && !r.IsExternal() && r.Keyspace == req.TargetKeyspace {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "target keyspace %s already has a local routing rule", req.TargetKeyspace)
	}

	rawSourceTables, err := s.getTablesInKeyspace(ctx, sourceTs, req.SourceKeyspace)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to list tables in source keyspace %s", req.SourceKeyspace)
	}
	tables := filterUserTables(rawSourceTables)
	if len(tables) == 0 {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "no user tables found in source keyspace %s", req.SourceKeyspace)
	}

	// Refuse to create from a retired or write-denied source keyspace (e.g., a
	// stale Create racing right after Complete finished and retained DeniedTables
	// on the retired source).
	sourcePrimaries, err := loadServingShardPrimaries(ctx, sourceTs, req.SourceKeyspace)
	if err != nil {
		return nil, err
	}
	if s.buggify == nil || !s.buggify.SkipCreateSourceDeniedGuard {
		if srcDenied, dErr := anyPrimaryDeniedForTables(ctx, sourceTs, req.SourceKeyspace, sourcePrimaries, tables); dErr != nil {
			return nil, dErr
		} else if srcDenied {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"source keyspace %s has DeniedTables set (retired or active migration); cannot create ClusterMigrate",
				req.SourceKeyspace)
		}
		// Refresh every source primary against current topo so any stale
		// in-memory DeniedTables left by a prior dropped reply or
		// Cancel --ignore-source-keyspace is reconciled before Create succeeds.
		for _, sp := range sourcePrimaries {
			if rErr := s.tmc.RefreshState(ctx, sp.primary.Tablet); rErr != nil {
				return nil, vterrors.Wrapf(rErr, "failed to refresh source primary %s on %s/%s",
					topoproto.TabletAliasString(sp.primary.Alias), req.SourceKeyspace, sp.shard.ShardName())
			}
		}
	}

	existingTargetTablesList, _ := s.getTablesInKeyspace(ctx, s.ts, req.TargetKeyspace)
	existingTargetSet := make(map[string]bool, len(existingTargetTablesList))
	for _, t := range existingTargetTablesList {
		existingTargetSet[t] = true
	}
	var createdTables, overlappingTargetTables []string
	for _, t := range tables {
		if !existingTargetSet[t] {
			createdTables = append(createdTables, t)
		} else {
			overlappingTargetTables = append(overlappingTargetTables, t)
		}
	}

	targetPrimaries, err := loadServingShardPrimaries(ctx, s.ts, req.TargetKeyspace)
	if err != nil {
		return nil, err
	}

	// Refuse to fence live writable tables that already exist on target (e.g.,
	// a completed target keyspace when SkipSchemaCopy is false). If overlapping
	// tables are already DeniedTables-fenced (artifacts of an earlier failed
	// Create or Cancel --keep-data), include them in createdTables so cleanup
	// drops them cleanly.
	if s.buggify == nil || !s.buggify.SkipCreateSourceDeniedGuard {
		if !req.SkipSchemaCopy && len(overlappingTargetTables) > 0 {
			dstDenied, dErr := anyPrimaryDeniedForTables(ctx, s.ts, req.TargetKeyspace, targetPrimaries, overlappingTargetTables)
			if dErr != nil {
				return nil, dErr
			}
			if !dstDenied {
				return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"target keyspace %s already has live writable table(s): %s",
					req.TargetKeyspace, strings.Join(overlappingTargetTables, ", "))
			}
			createdTables = append(createdTables, overlappingTargetTables...)
		}
	}

	if err := ensureExternalClusterRegistered(ctx, s.ts, req.SourceCluster, req.SourceTopo); err != nil {
		return nil, vterrors.Wrapf(err, "failed to register source cluster %q on target topo", req.SourceCluster)
	}
	if err := ensureExternalClusterRegistered(ctx, sourceTs, req.TargetCluster, req.TargetTopo); err != nil {
		return nil, vterrors.Wrapf(err, "failed to register target cluster %q on source topo", req.TargetCluster)
	}

	targetVSchema, err := s.ts.GetVSchema(ctx, req.TargetKeyspace)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to get target vschema for %s", req.TargetKeyspace)
	}
	var origTargetVSchema *topo.KeyspaceVSchemaInfo
	if targetVSchema != nil && !targetVSchema.Sharded {
		origTargetVSchema = &topo.KeyspaceVSchemaInfo{
			Name:     req.TargetKeyspace,
			Keyspace: targetVSchema.Keyspace.CloneVT(),
		}
		ensureUnshardedVSchemaTables(targetVSchema.Keyspace, tables)
		if err := s.ts.SaveVSchema(ctx, targetVSchema); err != nil {
			return nil, err
		}
	}

	// Roll back any partial creation artifacts if a later step fails. Drop
	// created tables and delete partial streams BEFORE lifting DeniedTables so
	// target is never left with empty writable tables after a failed Create.
	var streamsAttempted, deniedSet, routesSet bool
	defer func() {
		if err == nil {
			return
		}
		if lockErr := checkLocks(); lockErr != nil {
			s.logger.Warn("aborting create rollback because keyspace lock lease was lost",
				slog.String("target_keyspace", req.TargetKeyspace),
				slog.String("workflow", req.Workflow),
				slog.Any("error", lockErr),
			)
			return
		}
		s.logger.Warn("rolling back failed create",
			slog.String("target_keyspace", req.TargetKeyspace),
			slog.String("workflow", req.Workflow),
			slog.Any("error", err),
		)
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(targetLockCtx), 30*time.Second)
		defer cancel()
		if streamsAttempted {
			_ = s.deleteWorkflow(rbCtx, targetPrimaries, req.Workflow)
		}
		if !req.SkipSchemaCopy && len(createdTables) > 0 {
			for _, sp := range targetPrimaries {
				var droppedOnShard []string
				for _, tbl := range createdTables {
					q := fmt.Sprintf("DROP TABLE IF EXISTS %s.%s", sqlescape.EscapeID(sp.primary.DbName()), sqlescape.EscapeID(tbl))
					if _, dropErr := s.tmc.ExecuteFetchAsDba(rbCtx, sp.primary.Tablet, true, &tabletmanagerdatapb.ExecuteFetchAsDbaRequest{
						Query:                   []byte(q),
						MaxRows:                 1,
						DisableForeignKeyChecks: true,
						ReloadSchema:            true,
					}); dropErr != nil {
						s.logger.Error("create rollback failed to drop table; retaining DeniedTables on shard to prevent split-brain",
							slog.String("target_keyspace", req.TargetKeyspace),
							slog.String("shard", sp.shard.ShardName()),
							slog.String("table", tbl),
							slog.Any("error", dropErr),
						)
						if s.buggify == nil || !s.buggify.LiftDeniedOnFailedDrop {
							continue
						}
					}
					droppedOnShard = append(droppedOnShard, tbl)
				}
				// Retain DeniedTables on target after streamsAttempted so a delayed
				// in-flight ApplySchema("CREATE TABLE") from a zombie operator whose
				// lock lease expired can never create a live writable table on an
				// unfenced target shard (split-brain). Only lift DeniedTables if no
				// schema/stream RPC was ever dispatched, or under Buggify self-test.
				if deniedSet && len(droppedOnShard) > 0 && (!streamsAttempted || (s.buggify != nil && s.buggify.LiftDeniedOnFailedDrop)) {
					if clearErr := s.setDeniedTables(rbCtx, s.ts, req.TargetKeyspace, []shardPrimary{sp}, droppedOnShard, true, true); clearErr != nil {
						s.logger.Error("create rollback failed to clear DeniedTables on shard",
							slog.String("target_keyspace", req.TargetKeyspace),
							slog.String("shard", sp.shard.ShardName()),
							slog.Any("error", clearErr),
						)
					}
				}
			}
		}
		if routesSet {
			_ = deleteKeyspaceRouteTargets(rbCtx, s.ts, "ClusterMigrateCreateRollback", req.TargetKeyspace, checkLocks)
			_ = deleteKeyspaceRouteTargets(rbCtx, sourceTs, "ClusterMigrateCreateRollback", req.SourceKeyspace, checkLocks)
			_ = s.ts.RebuildSrvVSchema(rbCtx, nil)
			_ = sourceTs.RebuildSrvVSchema(rbCtx, nil)
		}
		if origTargetVSchema != nil {
			_ = s.ts.SaveVSchema(rbCtx, origTargetVSchema)
		}
		_ = s.ts.DeleteMetadata(rbCtx, metaKey(req.TargetKeyspace, req.Workflow))
		_ = s.cleanupPeerIfUnreferenced(rbCtx, s.ts, req.SourceCluster, req.TargetKeyspace, req.Workflow)
		_ = s.cleanupPeerIfUnreferenced(rbCtx, sourceTs, req.TargetCluster, req.TargetKeyspace, req.Workflow)
	}()

	// Fence target tables BEFORE creating schema/streams so target tables are
	// never momentarily writable during Create or after a partial failure.
	if err = s.setDeniedTables(targetLockCtx, s.ts, req.TargetKeyspace, targetPrimaries, tables, false, false); err != nil {
		return nil, vterrors.Wrapf(err, "failed to set initial denied tables on target keyspace %s", req.TargetKeyspace)
	}
	deniedSet = true

	onDDL := req.OnDdl
	if onDDL == "" {
		onDDL = binlogdatapb.OnDDLAction_IGNORE.String()
	}
	createDDLMode := createDDLAsCopy
	if req.SkipSchemaCopy {
		createDDLMode = ""
	} else if req.DropForeignKeys {
		createDDLMode = createDDLAsCopyDropForeignKeys
	}
	tsp := req.TabletSelectionPreference
	if tsp == tabletmanagerdatapb.TabletSelectionPreference_UNKNOWN {
		tsp = tabletmanagerdatapb.TabletSelectionPreference_INORDER
	}

	ms := &vtctldatapb.MaterializeSettings{
		Workflow:                  req.Workflow,
		MaterializationIntent:     vtctldatapb.MaterializationIntent_MOVETABLES,
		SourceKeyspace:            req.SourceKeyspace,
		TargetKeyspace:            req.TargetKeyspace,
		Cell:                      strings.Join(req.Cells, ","),
		TabletTypes:               topoproto.MakeStringTypeCSV(req.TabletTypes),
		TabletSelectionPreference: tsp,
		ExternalCluster:           req.SourceCluster,
		OnDdl:                     onDDL,
		DeferSecondaryKeys:        req.DeferSecondaryKeys,
	}
	for _, table := range tables {
		buf := sqlparser.NewTrackedBuffer(nil)
		buf.Myprintf("select * from %v", sqlparser.NewIdentifierCS(table))
		ms.TableSettings = append(ms.TableSettings, &vtctldatapb.TableMaterializeSettings{
			TargetTable:      table,
			SourceExpression: buf.String(),
			CreateDdl:        createDDLMode,
		})
	}

	createReq := &tabletmanagerdatapb.CreateVReplicationWorkflowRequest{
		Workflow:                  req.Workflow,
		Cells:                     req.Cells,
		TabletTypes:               req.TabletTypes,
		WorkflowType:              binlogdatapb.VReplicationWorkflowType_Migrate,
		DeferSecondaryKeys:        req.DeferSecondaryKeys,
		AutoStart:                 false,
		StopAfterCopy:             false,
		TabletSelectionPreference: tsp,
	}
	streamsAttempted = true
	if err = s.createStreams(ctx, sourceTs, s.tmc, ms, createReq); err != nil {
		return nil, vterrors.Wrapf(err, "failed to create VReplication streams for ClusterMigrate %s", req.Workflow)
	}

	targetCells := req.TargetCells
	if len(targetCells) == 0 {
		targetCells = req.TargetTopo.Cells
	}
	meta := &clusterMigrateMeta{
		Workflow:       req.Workflow,
		SourceKeyspace: req.SourceKeyspace,
		TargetKeyspace: req.TargetKeyspace,
		SourceCluster:  req.SourceCluster,
		TargetCluster:  req.TargetCluster,
		Tables:         tables,
		CreatedTables:  createdTables,
		SourceCells:    req.Cells,
		TargetCells:    targetCells,
		TabletTypes:    topoproto.MakeStringTypeCSV(req.TabletTypes),
	}

	// Persist metadata, clear any stale orphan journal from a prior cancelled
	// run of the same workflow name, and write per-workflow peer pre-warm markers.
	if err = s.saveMeta(ctx, meta); err != nil {
		return nil, err
	}
	if err = s.deleteJournal(ctx, req.TargetKeyspace, req.Workflow); err != nil {
		return nil, err
	}
	if err = s.ts.UpsertMetadata(ctx, peerMarkerKey(req.SourceCluster, req.TargetKeyspace, req.Workflow), req.Workflow); err != nil {
		return nil, err
	}
	if err = sourceTs.UpsertMetadata(ctx, peerMarkerKey(req.TargetCluster, req.TargetKeyspace, req.Workflow), req.Workflow); err != nil {
		return nil, err
	}

	sourceRoutes, targetRoutes := buildInitialRoutes(meta)
	if err = updateKeyspaceRouteTargets(ctx, sourceTs, "ClusterMigrateCreate", sourceRoutes, checkLocks); err != nil {
		return nil, vterrors.Wrapf(err, "failed to set initial routing rules on source cluster")
	}
	if err = updateKeyspaceRouteTargets(ctx, s.ts, "ClusterMigrateCreate", targetRoutes, checkLocks); err != nil {
		return nil, vterrors.Wrapf(err, "failed to set initial routing rules on target cluster")
	}
	routesSet = true

	if err = checkLocks(); err != nil {
		return nil, err
	}
	if err = sourceTs.RebuildSrvVSchema(ctx, nil); err != nil {
		return nil, vterrors.Wrapf(err, "failed to rebuild SrvVSchema on source cluster")
	}
	if err = checkLocks(); err != nil {
		return nil, err
	}
	if err = s.ts.RebuildSrvVSchema(ctx, nil); err != nil {
		return nil, vterrors.Wrapf(err, "failed to rebuild SrvVSchema on target cluster")
	}

	if req.AutoStart {
		if err = checkLocks(); err != nil {
			return nil, err
		}
		if err = s.startWorkflow(ctx, targetPrimaries, req.Workflow); err != nil {
			return nil, vterrors.Wrapf(err, "failed to start VReplication streams for %s", req.Workflow)
		}
	}

	s.logger.Info("created workflow",
		slog.String("source_cluster", req.SourceCluster),
		slog.String("source_keyspace", req.SourceKeyspace),
		slog.String("target_cluster", req.TargetCluster),
		slog.String("target_keyspace", req.TargetKeyspace),
		slog.String("workflow", req.Workflow),
		slog.Int("tables", len(tables)),
	)

	return s.readWorkflowStatus(ctx, targetPrimaries, req.Workflow)
}
