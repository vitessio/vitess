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
	"slices"
	"strings"
	"time"

	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/key"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

// clusterSide groups the topology server and identifiers for one side of a
// cross-cluster migration during a forward or reverse traffic switch.
type clusterSide struct {
	// ts is the topology server for this side.
	ts *topo.Server

	// keyspace is the keyspace name on this side.
	keyspace string

	// peerName is the name by which the opposite side knows this cluster.
	peerName string

	// workflow is the VReplication workflow running on this side's primaries.
	workflow string

	// cells are the cells on this side from which the opposite side streams.
	cells []string
}

// shardPrimary pairs a shard record with its primary tablet info.
type shardPrimary struct {
	// shard is the shard metadata from topo.
	shard *topo.ShardInfo

	// primary is the primary tablet metadata from topo.
	primary *topo.TabletInfo
}

func (s *Service) getTablesInKeyspace(ctx context.Context, ts *topo.Server, keyspace string) ([]string, error) {
	shards, err := ts.GetServingShards(ctx, keyspace)
	if err != nil {
		return nil, err
	}
	if len(shards) == 0 {
		return nil, fmt.Errorf("keyspace %s has no shards", keyspace)
	}
	slices.SortFunc(shards, func(a, b *topo.ShardInfo) int {
		return strings.Compare(a.ShardName(), b.ShardName())
	})

	seen := make(map[string]bool)
	var tables []string
	for _, si := range shards {
		primary := si.PrimaryAlias
		if primary == nil {
			return nil, fmt.Errorf("shard does not have a primary: %v", si.ShardName())
		}
		ti, err := ts.GetTablet(ctx, primary)
		if err != nil {
			return nil, err
		}
		schema, err := s.tmc.GetSchema(ctx, ti.Tablet, &tabletmanagerdatapb.GetSchemaRequest{Tables: []string{"/.*/"}})
		if err != nil {
			return nil, err
		}
		s.logger.Info("fetched keyspace table schema",
			slog.String("keyspace", keyspace),
			slog.String("shard", si.ShardName()),
			slog.String("primary", topoproto.TabletAliasString(primary)),
			slog.Int("table_count", len(schema.TableDefinitions)),
		)
		for _, td := range schema.TableDefinitions {
			if !seen[td.Name] {
				seen[td.Name] = true
				tables = append(tables, td.Name)
			}
		}
	}
	slices.Sort(tables)
	return tables, nil
}

func loadServingShardPrimaries(ctx context.Context, ts *topo.Server, keyspace string) ([]shardPrimary, error) {
	shards, err := ts.GetServingShards(ctx, keyspace)
	if err != nil {
		return nil, vterrors.Wrapf(err, "GetServingShards(%s) failed", keyspace)
	}
	if len(shards) == 0 {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "no serving shards found in keyspace %s", keyspace)
	}
	result := make([]shardPrimary, 0, len(shards))
	for _, si := range shards {
		if si.PrimaryAlias == nil {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "shard %s/%s has no primary", keyspace, si.ShardName())
		}
		ti, err := ts.GetTablet(ctx, si.PrimaryAlias)
		if err != nil {
			return nil, vterrors.Wrapf(err, "GetTablet(%v) failed", si.PrimaryAlias)
		}
		result = append(result, shardPrimary{shard: si, primary: ti})
	}
	slices.SortFunc(result, func(a, b shardPrimary) int {
		return strings.Compare(a.shard.ShardName(), b.shard.ShardName())
	})
	return result, nil
}

// checkClusterLocks verifies that the caller still holds valid, non-expired
// topo lock leases on the keyspace(s) locked for this migration operation.
func (s *Service) checkClusterLocks(sourceLockCtx context.Context, sourceKs string, targetLockCtx context.Context, targetKs string) error {
	if s.buggify != nil && s.buggify.SkipLeaseFencingCheck {
		return nil
	}
	if targetLockCtx != nil {
		if err := topo.CheckKeyspaceLocked(targetLockCtx, targetKs); err != nil {
			return vterrors.Wrapf(err, "target keyspace %s lock lease lost", targetKs)
		}
	}
	if sourceLockCtx != nil {
		if err := topo.CheckKeyspaceLocked(sourceLockCtx, sourceKs); err != nil {
			return vterrors.Wrapf(err, "source keyspace %s lock lease lost", sourceKs)
		}
	}
	return nil
}

func (s *Service) newLockChecker(sourceLockCtx context.Context, sourceKs string, targetLockCtx context.Context, targetKs string) func() error {
	return func() error {
		return s.checkClusterLocks(sourceLockCtx, sourceKs, targetLockCtx, targetKs)
	}
}

func canonicalTopoKey(cfg *topodatapb.TopoConfig) string {
	if cfg == nil {
		return ""
	}
	return cfg.Server + "/" + strings.TrimRight(cfg.Root, "/")
}

func lockOrderKey(topoKey, clusterAlias, keyspace string) string {
	if topoKey != "" {
		return topoKey + "::" + keyspace
	}
	return clusterAlias + "/" + keyspace
}

func lockBothClusterKeyspaces(
	ctx context.Context,
	sourceTs *topo.Server,
	sourceOrderKey, sourceKs string,
	targetTs *topo.Server,
	targetOrderKey, targetKs string,
	action string,
	ttl time.Duration,
) (sourceLockCtx context.Context, targetLockCtx context.Context, unlock func(*error), err error) {
	type lockTarget struct {
		ts       *topo.Server
		order    string
		ks       string
		isSource bool
	}
	targets := []lockTarget{
		{ts: sourceTs, order: sourceOrderKey, ks: sourceKs, isSource: true},
		{ts: targetTs, order: targetOrderKey, ks: targetKs, isSource: false},
	}
	slices.SortFunc(targets, func(a, b lockTarget) int {
		return strings.Compare(a.order, b.order)
	})

	ctx1, unlock1, err := targets[0].ts.LockKeyspace(ctx, targets[0].ks, action, topo.WithTTL(ttl))
	if err != nil {
		return nil, nil, nil, vterrors.Wrapf(err, "failed to lock keyspace %s", targets[0].ks)
	}
	ctx2, unlock2, err := targets[1].ts.LockKeyspace(ctx, targets[1].ks, action, topo.WithTTL(ttl))
	if err != nil {
		var ignored error
		unlock1(&ignored)
		return nil, nil, nil, vterrors.Wrapf(err, "failed to lock keyspace %s", targets[1].ks)
	}

	if targets[0].isSource {
		sourceLockCtx, targetLockCtx = ctx1, ctx2
	} else {
		sourceLockCtx, targetLockCtx = ctx2, ctx1
	}

	return sourceLockCtx, targetLockCtx, func(errPtr *error) {
		unlock2(errPtr)
		unlock1(errPtr)
	}, nil
}

func allPrimariesDenied(ctx context.Context, ts *topo.Server, keyspace string, primaries []shardPrimary) (bool, error) {
	for _, sp := range primaries {
		si, err := ts.GetShard(ctx, keyspace, sp.shard.ShardName())
		if err != nil {
			return false, err
		}
		denied := false
		for _, tc := range si.TabletControls {
			if tc.TabletType == topodatapb.TabletType_PRIMARY && len(tc.DeniedTables) > 0 {
				denied = true
				break
			}
		}
		if !denied {
			return false, nil
		}
	}
	return true, nil
}

func anyPrimaryDeniedForTables(ctx context.Context, ts *topo.Server, keyspace string, primaries []shardPrimary, tables []string) (bool, error) {
	want := make(map[string]bool, len(tables))
	for _, t := range tables {
		want[t] = true
	}
	for _, sp := range primaries {
		si, err := ts.GetShard(ctx, keyspace, sp.shard.ShardName())
		if err != nil {
			return false, err
		}
		for _, tc := range si.TabletControls {
			if tc.TabletType != topodatapb.TabletType_PRIMARY {
				continue
			}
			for _, dt := range tc.DeniedTables {
				if want[dt] {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

func allPrimariesDeniedForTables(ctx context.Context, ts *topo.Server, keyspace string, primaries []shardPrimary, tables []string) (bool, error) {
	if len(tables) == 0 {
		return true, nil
	}
	for _, sp := range primaries {
		si, err := ts.GetShard(ctx, keyspace, sp.shard.ShardName())
		if err != nil {
			return false, err
		}
		deniedSet := make(map[string]bool)
		for _, tc := range si.TabletControls {
			if tc.TabletType != topodatapb.TabletType_PRIMARY {
				continue
			}
			for _, dt := range tc.DeniedTables {
				deniedSet[dt] = true
			}
		}
		for _, tbl := range tables {
			if !deniedSet[tbl] {
				return false, nil
			}
		}
	}
	return true, nil
}

func (s *Service) inspectWorkflowStreams(
	ctx context.Context,
	primaries []shardPrimary,
	workflow string,
) (exists, allFrozen, anyRunning, allRunning bool, err error) {
	allFrozen = true
	allRunning = true
	for _, sp := range primaries {
		resp, err := s.tmc.ReadVReplicationWorkflow(ctx, sp.primary.Tablet, &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
			Workflow: workflow,
		})
		if err != nil {
			return false, false, false, false, err
		}
		if resp == nil || len(resp.Streams) == 0 {
			return false, false, false, false, nil
		}
		exists = true
		for _, st := range resp.Streams {
			if st.Message != frozenMessage {
				allFrozen = false
			}
			if st.State == binlogdatapb.VReplicationWorkflowState_Running {
				anyRunning = true
			} else {
				allRunning = false
			}
		}
	}
	return exists, exists && allFrozen, exists && anyRunning, exists && allRunning, nil
}

func (s *Service) verifyShardsRefreshable(ctx context.Context, ts *topo.Server, primaries []shardPrimary, force bool) error {
	eg, ectx := s.newShardErrGroup(ctx)
	for _, sp := range primaries {
		eg.Go(func() error {
			rtCtx, cancel := context.WithTimeout(s.fenceCtx(ectx, ts), shardTabletRefreshTimeout)
			defer cancel()
			isPartial, details, err := topotools.RefreshTabletsByShard(rtCtx, ts, s.tmc, sp.shard, nil, s.consoleLogger)
			if err != nil {
				return err
			}
			if isPartial {
				if !force {
					return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "partial tablet refresh on %s/%s: %v", sp.shard.Keyspace(), sp.shard.ShardName(), details)
				}
				// Even with --force (which tolerates unreachable replica/rdonly tablets),
				// the shard PRIMARY must be reachable and refreshable.
				if s.buggify == nil || !s.buggify.SkipForcePrimaryRefresh {
					if pErr := s.tmc.RefreshState(rtCtx, sp.primary.Tablet); pErr != nil {
						return vterrors.Wrapf(pErr, "primary tablet %s failed pre-flight RefreshState on %s/%s despite --force",
							topoproto.TabletAliasString(sp.primary.Alias), sp.shard.Keyspace(), sp.shard.ShardName())
					}
				}
			}
			return nil
		})
	}
	return eg.Wait()
}

func (s *Service) verifyPrimaryStillCurrent(ctx context.Context, ts *topo.Server, keyspace string, sp shardPrimary) error {
	if s.buggify != nil && s.buggify.SkipFreshPrimaryVerify {
		return nil
	}
	si, err := ts.GetShard(ctx, keyspace, sp.shard.ShardName())
	if err != nil {
		return vterrors.Wrapf(err, "failed to verify current primary for %s/%s", keyspace, sp.shard.ShardName())
	}
	if si.PrimaryAlias == nil || !topoproto.TabletAliasEqual(si.PrimaryAlias, sp.primary.Alias) {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"shard %s/%s primary changed mid-operation from %s to %s; aborting to retry against current primary",
			keyspace, sp.shard.ShardName(),
			topoproto.TabletAliasString(sp.primary.Alias),
			topoproto.TabletAliasString(si.PrimaryAlias))
	}
	return nil
}

func (s *Service) setDeniedTables(
	ctx context.Context,
	ts *topo.Server,
	keyspace string,
	primaries []shardPrimary,
	tables []string,
	remove bool,
	force bool,
	checkLocks func() error,
) error {
	eg, ectx := s.newShardErrGroup(ctx)
	for _, sp := range primaries {
		eg.Go(func() error {
			updatedSI, err := ts.UpdateShardFields(ectx, keyspace, sp.shard.ShardName(), func(si *topo.ShardInfo) error {
				// Re-check BOTH cluster lock leases inside every CAS retry
				// attempt so an expired or asymmetrically expired operator
				// cannot overwrite a competing operator's DeniedTables.
				if checkLocks != nil {
					if lockErr := checkLocks(); lockErr != nil {
						return lockErr
					}
				}
				return si.UpdateDeniedTables(ectx, topo.UpdateDeniedTablesOpts{
					AllowCreate: true,
					Remove:      remove,
					Tables:      tables,
					TabletType:  topodatapb.TabletType_PRIMARY,
				})
			})
			if err != nil {
				return err
			}
			if checkLocks != nil {
				if lockErr := checkLocks(); lockErr != nil {
					return lockErr
				}
			}
			rtCtx, cancel := context.WithTimeout(s.fenceCtx(ectx, ts), shardTabletRefreshTimeout)
			defer cancel()
			refreshShard := sp.shard
			refreshPrimary := sp.primary.Tablet
			if updatedSI != nil {
				refreshShard = updatedSI
				if updatedSI.PrimaryAlias != nil && !topoproto.TabletAliasEqual(updatedSI.PrimaryAlias, sp.primary.Alias) {
					if s.buggify == nil || !s.buggify.SkipFreshPrimaryVerify {
						ti, tErr := ts.GetTablet(rtCtx, updatedSI.PrimaryAlias)
						if tErr != nil {
							return vterrors.Wrapf(tErr, "failed to load newly promoted primary %s for %s/%s",
								topoproto.TabletAliasString(updatedSI.PrimaryAlias), keyspace, sp.shard.ShardName())
						}
						refreshPrimary = ti.Tablet
					}
				}
			}
			isPartial, details, err := topotools.RefreshTabletsByShard(rtCtx, ts, s.tmc, refreshShard, nil, s.consoleLogger)
			if err != nil {
				return err
			}
			if isPartial {
				if !force {
					return vterrors.Errorf(vtrpcpb.Code_INTERNAL,
						"partial tablet refresh after updating DeniedTables on %s/%s: %v",
						refreshShard.Keyspace(), refreshShard.ShardName(), details)
				}
				// Never allow --force to swallow a failed PRIMARY RefreshState:
				// fencing or unfencing DeniedTables must take effect on the current writer.
				if s.buggify == nil || !s.buggify.SkipForcePrimaryRefresh {
					if pErr := s.tmc.RefreshState(rtCtx, refreshPrimary); pErr != nil {
						return vterrors.Wrapf(pErr, "primary tablet %s failed RefreshState after updating DeniedTables on %s/%s despite --force",
							topoproto.TabletAliasString(refreshPrimary.Alias), refreshShard.Keyspace(), refreshShard.ShardName())
					}
				}
			}
			return nil
		})
	}
	return eg.Wait()
}

func (s *Service) collectPrimaryPositions(ctx context.Context, ts *topo.Server, keyspace string, primaries []shardPrimary) (map[string]string, error) {
	positions := make(map[string]string, len(primaries))
	for _, sp := range primaries {
		if err := s.verifyPrimaryStillCurrent(ctx, ts, keyspace, sp); err != nil {
			return nil, err
		}
		pos, err := s.tmc.PrimaryPosition(ctx, sp.primary.Tablet)
		if err != nil {
			return nil, vterrors.Wrapf(err, "PrimaryPosition(%v) failed", sp.primary.Alias)
		}
		// Re-verify PrimaryAlias after reading PrimaryPosition so a reparent
		// that happened concurrently cannot return a demoted replica's stale GTID.
		if err := s.verifyPrimaryStillCurrent(ctx, ts, keyspace, sp); err != nil {
			return nil, err
		}
		if pos == "" {
			return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "empty PrimaryPosition returned by %s on %s/%s",
				topoproto.TabletAliasString(sp.primary.Alias), keyspace, sp.shard.ShardName())
		}
		positions[sp.shard.ShardName()] = pos
	}
	return positions, nil
}

// drainInFlightTransactions executes two bounded LOCK TABLES ... READ cycles
// separated by lockTablesDelay (matching MoveTables) with a session-level
// lock_wait_timeout so an idle open transaction fails fast in MySQL without
// leaving an orphaned MDL waiter queued after rollback.
func (s *Service) drainInFlightTransactions(ctx context.Context, ts *topo.Server, keyspace string, primaries []shardPrimary, tables []string) error {
	if len(tables) == 0 {
		return nil
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "SET SESSION lock_wait_timeout = %d; LOCK TABLES ", max(int(drainTimeout.Seconds()), 1))
	for i, tbl := range tables {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(sqlescape.EscapeID(tbl))
		sb.WriteString(" READ")
	}
	sb.WriteString("; UNLOCK TABLES")
	lockStmt := sb.String()

	for cycle := range lockTablesCycles {
		if cycle > 0 {
			if err := s.sleep(ctx, lockTablesDelay); err != nil {
				return err
			}
		}
		cycleCtx, cancel := context.WithTimeout(ctx, drainTimeout)
		eg, ectx := s.newShardErrGroup(cycleCtx)
		for _, sp := range primaries {
			eg.Go(func() error {
				if err := s.verifyPrimaryStillCurrent(ectx, ts, keyspace, sp); err != nil {
					return err
				}
				if _, err := s.tmc.ExecuteMultiFetchAsDba(s.fenceCtx(ectx, ts), sp.primary.Tablet, false, &tabletmanagerdatapb.ExecuteMultiFetchAsDbaRequest{
					Sql:          []byte(lockStmt),
					MaxRows:      1,
					ReloadSchema: true,
				}); err != nil {
					return err
				}
				return s.verifyPrimaryStillCurrent(ectx, ts, keyspace, sp)
			})
		}
		err := eg.Wait()
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) waitForCatchupAndFreeze(
	ctx context.Context,
	toTs *topo.Server,
	toPrimaries []shardPrimary,
	workflow string,
	fromPositions map[string]string,
	timeout time.Duration,
) error {
	waitCtx, cancel := context.WithTimeout(s.fenceCtx(ctx, toTs), timeout)
	defer cancel()

	eg, ectx := s.newShardErrGroup(waitCtx)
	for _, sp := range toPrimaries {
		eg.Go(func() error {
			wfResp, err := s.tmc.ReadVReplicationWorkflow(ectx, sp.primary.Tablet, &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
				Workflow: workflow,
			})
			if err != nil {
				return err
			}
			if wfResp == nil || len(wfResp.Streams) == 0 {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "no VReplication streams found for workflow %s on %s", workflow, sp.shard.ShardName())
			}
			for _, stream := range wfResp.Streams {
				sourcePos, ok := fromPositions[stream.Bls.Shard]
				if !ok {
					return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "missing source position for shard %s", stream.Bls.Shard)
				}
				if err := s.tmc.VReplicationWaitForPos(ectx, sp.primary.Tablet, stream.Id, sourcePos); err != nil {
					return vterrors.Wrapf(err, "VReplicationWaitForPos(stream=%d, pos=%s) failed", stream.Id, sourcePos)
				}
				stopQuery := fmt.Sprintf("update _vt.vreplication set state='Stopped', message=%s where id=%d", sqltypes.EncodeStringSQL(frozenMessage), stream.Id)
				if _, err := s.tmc.VReplicationExec(ectx, sp.primary.Tablet, stopQuery); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return eg.Wait()
}

func buildReverseRuleFilter(table, fromKs, toKs string, fromShard, toShard *topo.ShardInfo, fromKSSchema, toKSSchema *vindexes.KeyspaceSchema, fanInAll bool) (string, error) {
	var inKeyrange string
	equalRange := !fanInAll && fromShard != nil && toShard != nil && key.KeyRangeEqual(fromShard.KeyRange, toShard.KeyRange)
	if !equalRange && fromKSSchema != nil && fromKSSchema.Keyspace != nil && fromKSSchema.Keyspace.Sharded {
		vtable, ok := fromKSSchema.Tables[table]
		if !ok {
			return "", vterrors.Errorf(vtrpcpb.Code_INTERNAL, "table %s not found in vschema for keyspace %s", table, fromKs)
		}
		if vtable.Type != vindexes.TypeReference && vtable.Type != vindexes.TypeSequence {
			if len(vtable.ColumnVindexes) == 0 || len(vtable.ColumnVindexes[0].Columns) == 0 {
				return "", vterrors.Errorf(vtrpcpb.Code_INTERNAL, "no primary vindex found for table %s in keyspace %s", table, fromKs)
			}
			cols := make([]string, len(vtable.ColumnVindexes[0].Columns))
			for i, c := range vtable.ColumnVindexes[0].Columns {
				cols[i] = sqlparser.String(c)
			}
			// vstreamer runs on toShard (in toKs). Qualify with toKs only when
			// toKs defines that vindex; otherwise pass the vindex type so
			// vstreamer resolves it natively (e.g. sharded->unsharded or renamed vindex).
			vindexRef := vtable.ColumnVindexes[0].Type
			if toKSSchema != nil && toKSSchema.Vindexes != nil {
				if _, ok := toKSSchema.Vindexes[vtable.ColumnVindexes[0].Name]; ok {
					vindexRef = toKs + "." + vtable.ColumnVindexes[0].Name
				}
			}
			inKeyrange = fmt.Sprintf(" where in_keyrange(%s, '%s', %s)",
				strings.Join(cols, ", "),
				vindexRef,
				sqltypes.EncodeStringSQL(key.KeyRangeString(fromShard.KeyRange)),
			)
		}
	}
	return fmt.Sprintf("select * from %s%s", sqlescape.EscapeID(table), inKeyrange), nil
}

func primaryVindexesDifferForTables(fromSchema, toSchema *vindexes.KeyspaceSchema, tables []string) bool {
	if fromSchema == nil || toSchema == nil || fromSchema.Keyspace == nil || toSchema.Keyspace == nil {
		return true
	}
	if fromSchema.Keyspace.Sharded != toSchema.Keyspace.Sharded {
		return true
	}
	if !fromSchema.Keyspace.Sharded {
		return false
	}
	for _, tbl := range tables {
		ft := fromSchema.Tables[tbl]
		tt := toSchema.Tables[tbl]
		if ft == nil || tt == nil {
			return true
		}
		if len(ft.ColumnVindexes) == 0 || len(tt.ColumnVindexes) == 0 {
			if len(ft.ColumnVindexes) != len(tt.ColumnVindexes) {
				return true
			}
			continue
		}
		fv, tv := ft.ColumnVindexes[0], tt.ColumnVindexes[0]
		if fv.Type != tv.Type || len(fv.Columns) != len(tv.Columns) {
			return true
		}
		for i := range fv.Columns {
			if !fv.Columns[i].Equal(tv.Columns[i]) {
				return true
			}
		}
	}
	return false
}

func parseOnDDLAction(onDDL string) binlogdatapb.OnDDLAction {
	if onDDL == "" {
		return binlogdatapb.OnDDLAction_IGNORE
	}
	if v, ok := binlogdatapb.OnDDLAction_value[strings.ToUpper(onDDL)]; ok {
		return binlogdatapb.OnDDLAction(v)
	}
	return binlogdatapb.OnDDLAction_IGNORE
}

func (s *Service) setupReverseVReplication(
	ctx context.Context,
	meta *clusterMigrateMeta,
	from, to clusterSide,
	fromPrimaries, toPrimaries []shardPrimary,
	toPositions map[string]string,
) error {
	// Validate VSchemas, GTID positions, and filter rules BEFORE deleting any
	// existing workflow on fromPrimaries so a transient GetVSchema error never
	// destroys the existing workflow pre-PoNR.
	var fromKSSchema, toKSSchema *vindexes.KeyspaceSchema
	ksvs, err := from.ts.GetVSchema(ctx, from.keyspace)
	if err != nil && !topo.IsErrType(err, topo.NoNode) {
		return vterrors.Wrapf(err, "failed to get VSchema for %s.%s", from.peerName, from.keyspace)
	}
	if ksvs != nil && ksvs.Keyspace != nil {
		fromKSSchema, err = vindexes.BuildKeyspaceSchema(ksvs.Keyspace, from.keyspace, s.env.Parser())
		if err != nil {
			return err
		}
	}
	toVS, err := to.ts.GetVSchema(ctx, to.keyspace)
	if err != nil && !topo.IsErrType(err, topo.NoNode) {
		return vterrors.Wrapf(err, "failed to get VSchema for %s.%s", to.peerName, to.keyspace)
	}
	if toVS != nil && toVS.Keyspace != nil {
		toKSSchema, err = vindexes.BuildKeyspaceSchema(toVS.Keyspace, to.keyspace, s.env.Parser())
		if err != nil {
			return err
		}
	}

	fanInAll := primaryVindexesDifferForTables(fromKSSchema, toKSSchema, meta.Tables)
	onDDL := parseOnDDLAction(meta.OnDdl)

	type plannedStream struct {
		fromSP shardPrimary
		stmt   string
	}
	var planned []plannedStream
	for _, fromSP := range fromPrimaries {
		for _, toSP := range toPrimaries {
			if !fanInAll && fromSP.shard.KeyRange != nil && toSP.shard.KeyRange != nil &&
				!key.KeyRangeIntersect(fromSP.shard.KeyRange, toSP.shard.KeyRange) {
				continue
			}

			startPos := toPositions[toSP.shard.ShardName()]
			if startPos == "" {
				return vterrors.Errorf(vtrpcpb.Code_INTERNAL,
					"missing or empty GTID position for %s/%s; refusing to create reverse VReplication without start position",
					to.keyspace, toSP.shard.ShardName())
			}

			reverseBls := &binlogdatapb.BinlogSource{
				Keyspace:        to.keyspace,
				Shard:           toSP.shard.ShardName(),
				ExternalCluster: to.peerName,
				OnDdl:           onDDL,
				Filter:          &binlogdatapb.Filter{},
			}
			for _, tbl := range meta.Tables {
				filter, err := buildReverseRuleFilter(tbl, from.keyspace, to.keyspace, fromSP.shard, toSP.shard, fromKSSchema, toKSSchema, fanInAll)
				if err != nil {
					return err
				}
				reverseBls.Filter.Rules = append(reverseBls.Filter.Rules, &binlogdatapb.Rule{
					Match:  tbl,
					Filter: filter,
				})
			}

			stmt := binlogplayer.CreateVReplicationState(
				from.workflow,
				reverseBls,
				startPos,
				binlogdatapb.VReplicationWorkflowState_Stopped,
				fromSP.primary.DbName(),
				binlogdatapb.VReplicationWorkflowType_Migrate,
				binlogdatapb.VReplicationWorkflowSubType_None,
			)
			planned = append(planned, plannedStream{fromSP: fromSP, stmt: stmt})
		}
	}

	if err := s.deleteWorkflow(ctx, from.ts, fromPrimaries, from.workflow); err != nil {
		return err
	}

	fencedFromCtx := s.fenceCtx(ctx, from.ts)
	for _, ps := range planned {
		if _, err := s.tmc.VReplicationExec(fencedFromCtx, ps.fromSP.primary.Tablet, ps.stmt); err != nil {
			return vterrors.Wrapf(err, "failed to create reverse VReplication on %s", topoproto.TabletAliasString(ps.fromSP.primary.Alias))
		}
		// Use to.cells (the destination cluster's own cells) so clusters
		// with different cell names stream cleanly in reverse.
		if len(to.cells) > 0 || meta.TabletTypes != "" {
			upd := fmt.Sprintf("update _vt.vreplication set cell=%s, tablet_types=%s where workflow=%s and db_name=%s",
				sqltypes.EncodeStringSQL(strings.Join(to.cells, ",")),
				sqltypes.EncodeStringSQL(meta.TabletTypes),
				sqltypes.EncodeStringSQL(from.workflow),
				sqltypes.EncodeStringSQL(ps.fromSP.primary.DbName()),
			)
			if _, err := s.tmc.VReplicationExec(fencedFromCtx, ps.fromSP.primary.Tablet, upd); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) startWorkflow(ctx context.Context, ts *topo.Server, primaries []shardPrimary, workflow string) error {
	fencedCtx := s.fenceCtx(ctx, ts)
	for _, sp := range primaries {
		query := fmt.Sprintf("update _vt.vreplication set state='Running', message='' where db_name=%s and workflow=%s",
			sqltypes.EncodeStringSQL(sp.primary.DbName()), sqltypes.EncodeStringSQL(workflow))
		qr, err := s.tmc.VReplicationExec(fencedCtx, sp.primary.Tablet, query)
		if err != nil {
			return err
		}
		if qr != nil && qr.RowsAffected == 0 {
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"startWorkflow affected 0 streams for workflow %s on %s/%s",
				workflow, sp.shard.Keyspace(), sp.shard.ShardName())
		}
	}
	return nil
}

func (s *Service) deleteWorkflow(ctx context.Context, ts *topo.Server, primaries []shardPrimary, workflow string) error {
	fencedCtx := s.fenceCtx(ctx, ts)
	for _, sp := range primaries {
		query := fmt.Sprintf(sqlDeleteWorkflow, sqltypes.EncodeStringSQL(sp.primary.DbName()), sqltypes.EncodeStringSQL(workflow))
		if _, err := s.tmc.VReplicationExec(fencedCtx, sp.primary.Tablet, query); err != nil {
			return err
		}
	}
	return nil
}
