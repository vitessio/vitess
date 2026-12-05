/*
Copyright 2023 The Vitess Authors.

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

package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	maps0 "maps"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/exp/maps"
	"golang.org/x/sync/errgroup"

	"vitess.io/vitess/go/ptr"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/textutil"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	"vitess.io/vitess/go/vt/schemadiff"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtctl/schematools"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const (
	createDDLAsCopy                = "copy"
	createDDLAsCopyDropConstraint  = "copy:drop_constraint"
	createDDLAsCopyDropForeignKeys = "copy:drop_foreign_keys"
	// For automatically created sequence tables, use a standard format
	// of tableName_seq.
	autoSequenceTableFormat = "%s_seq"
	getNonEmptyTableQuery   = "select 1 from %s limit 1"
)

type materializer struct {
	ctx      context.Context
	ts       *topo.Server
	sourceTs *topo.Server
	tmc      tmclient.TabletManagerClient

	ms                    *vtctldatapb.MaterializeSettings
	targetVSchema         *vindexes.KeyspaceSchema
	sourceShards          []*topo.ShardInfo
	targetShards          []*topo.ShardInfo
	isPartial             bool
	primaryVindexesDiffer bool
	workflowType          binlogdatapb.VReplicationWorkflowType

	env *vtenv.Environment
}

func (mz *materializer) getWorkflowType() binlogdatapb.VReplicationWorkflowType {
	var workflowType binlogdatapb.VReplicationWorkflowType
	switch mz.ms.MaterializationIntent {
	case vtctldatapb.MaterializationIntent_CUSTOM:
		workflowType = binlogdatapb.VReplicationWorkflowType_Materialize
	case vtctldatapb.MaterializationIntent_MOVETABLES:
		workflowType = binlogdatapb.VReplicationWorkflowType_MoveTables
	case vtctldatapb.MaterializationIntent_CREATELOOKUPINDEX:
		workflowType = binlogdatapb.VReplicationWorkflowType_CreateLookupIndex
	}
	return workflowType
}

func (mz *materializer) getWorkflowSubType() (binlogdatapb.VReplicationWorkflowSubType, error) {
	switch {
	case mz.isPartial && mz.ms.AtomicCopy:
		return binlogdatapb.VReplicationWorkflowSubType_None,
			errors.New("both atomic copy and partial mode cannot be specified for the same workflow")
	case mz.isPartial:
		return binlogdatapb.VReplicationWorkflowSubType_Partial, nil
	case mz.ms.AtomicCopy:
		return binlogdatapb.VReplicationWorkflowSubType_AtomicCopy, nil
	default:
		return binlogdatapb.VReplicationWorkflowSubType_None, nil
	}
}

func (mz *materializer) getOptionsJSON() (string, error) {
	defaultJSON := "{}"
	if mz.ms.WorkflowOptions == nil {
		return defaultJSON, nil
	}
	optionsJSON, err := json.Marshal(mz.ms.WorkflowOptions)
	if err != nil || optionsJSON == nil {
		return defaultJSON, err
	}
	return string(optionsJSON), nil
}

func (mz *materializer) createWorkflowStreams(req *tabletmanagerdatapb.CreateVReplicationWorkflowRequest) error {
	if err := validateNewWorkflow(mz.ctx, mz.ts, mz.tmc, mz.ms.TargetKeyspace, mz.ms.Workflow); err != nil {
		return err
	}

	err := mz.buildMaterializer()
	if err != nil {
		return err
	}

	var workflowSubType binlogdatapb.VReplicationWorkflowSubType
	workflowSubType, err = mz.getWorkflowSubType()
	if err != nil {
		return err
	}
	req.WorkflowSubType = workflowSubType
	optionsJSON, err := getOptionsJSON(mz.ms.GetWorkflowOptions())
	if err != nil {
		return err
	}
	req.Options = optionsJSON

	if err := mz.deploySchema(); err != nil {
		return err
	}

	return forAllShards(mz.targetShards, func(target *topo.ShardInfo) error {
		targetPrimary, err := mz.ts.GetTablet(mz.ctx, target.PrimaryAlias)
		if err != nil {
			return vterrors.Wrapf(err, "GetTablet(%v) failed", target.PrimaryAlias)
		}

		sourceShards := mz.filterSourceShards(target)
		// streamKeyRangesEqual allows us to optimize the stream for the cases
		// where while the target keyspace may be sharded, the target shard has
		// a single source shard to stream data from and the target and source
		// shard have equal key ranges. This can be done, for example, when doing
		// shard by shard migrations -- migrating a single shard at a time between
		// sharded source and sharded target keyspaces.
		streamKeyRangesEqual := len(sourceShards) == 1 && key.KeyRangeEqual(sourceShards[0].KeyRange, target.KeyRange)

		// Each tablet needs its own copy of the request as it will have a unique
		// BinlogSource.
		tabletReq := req.CloneVT()
		tabletReq.BinlogSource, err = mz.generateBinlogSources(target, sourceShards, streamKeyRangesEqual)
		if err != nil {
			return err
		}

		_, err = mz.tmc.CreateVReplicationWorkflow(mz.ctx, targetPrimary.Tablet, tabletReq)
		return err
	})
}

func (mz *materializer) getTenantClause() (*sqlparser.Expr, error) {
	return getTenantClause(mz.ms.WorkflowOptions, mz.targetVSchema, mz.env.Parser())
}

func (mz *materializer) generateBinlogSources(targetShard *topo.ShardInfo, sourceShards []*topo.ShardInfo, keyRangesEqual bool) ([]*binlogdatapb.BinlogSource, error) {
	blses := make([]*binlogdatapb.BinlogSource, 0, len(mz.sourceShards))
	for _, sourceShard := range sourceShards {
		bls := &binlogdatapb.BinlogSource{
			Keyspace:        mz.ms.SourceKeyspace,
			Shard:           sourceShard.ShardName(),
			Filter:          &binlogdatapb.Filter{},
			StopAfterCopy:   mz.ms.StopAfterCopy,
			ExternalCluster: mz.ms.ExternalCluster,
			SourceTimeZone:  mz.ms.SourceTimeZone,
			TargetTimeZone:  mz.ms.TargetTimeZone,
			OnDdl:           binlogdatapb.OnDDLAction(binlogdatapb.OnDDLAction_value[mz.ms.OnDdl]),
		}

		var tenantClause *sqlparser.Expr
		var err error
		if mz.IsMultiTenantMigration() {
			tenantClause, err = mz.getTenantClause()
			if err != nil {
				return nil, err
			}
		}

		for _, ts := range mz.ms.TableSettings {
			rule, err := mz.generateRule(ts, targetShard, tenantClause, keyRangesEqual)
			if err != nil {
				return nil, err
			}
			bls.Filter.Rules = append(bls.Filter.Rules, rule)
		}
		blses = append(blses, bls)
	}
	return blses, nil
}

func (mz *materializer) generateRule(ts *vtctldatapb.TableMaterializeSettings, targetShard *topo.ShardInfo, tenantClause *sqlparser.Expr, keyRangesEqual bool) (*binlogdatapb.Rule, error) {
	rule := &binlogdatapb.Rule{
		Match: ts.TargetTable,
	}

	if ts.SourceExpression == "" {
		return rule, nil
	}

	// Validate non-empty query.
	stmt, err := mz.env.Parser().Parse(ts.SourceExpression)
	if err != nil {
		return nil, err
	}
	sel, ok := stmt.(*sqlparser.Select)
	if !ok {
		return nil, fmt.Errorf("unrecognized statement: %s", ts.SourceExpression)
	}
	if !keyRangesEqual && mz.targetVSchema.Keyspace.Sharded && mz.targetVSchema.Tables[ts.TargetTable].Type != vindexes.TypeReference {
		cv, err := vindexes.FindBestColVindex(mz.targetVSchema.Tables[ts.TargetTable])
		if err != nil {
			return nil, err
		}
		mappedCols := make([]*sqlparser.ColName, 0, len(cv.Columns))
		for _, col := range cv.Columns {
			colName, err := matchColInSelect(col, sel)
			if err != nil {
				return nil, err
			}
			mappedCols = append(mappedCols, colName)
		}
		subExprs := make([]sqlparser.Expr, 0, len(mappedCols)+2)
		for _, mappedCol := range mappedCols {
			subExprs = append(subExprs, mappedCol)
		}
		var vindexName string
		if mz.workflowType == binlogdatapb.VReplicationWorkflowType_Migrate {
			// For a Migrate, if the TargetKeyspace name is different from the SourceKeyspace name, we need to use the
			// SourceKeyspace name to determine the vindex since the TargetKeyspace name is not known to the source.
			// Note: it is expected that the source and target keyspaces have the same vindex name and data type.
			keyspace := mz.ms.TargetKeyspace
			if mz.ms.ExternalCluster != "" {
				keyspace = mz.ms.SourceKeyspace
			}
			vindexName = fmt.Sprintf("%s.%s", keyspace, cv.Name)
		} else {
			vindexName = fmt.Sprintf("%s.%s", mz.ms.TargetKeyspace, cv.Name)
		}

		subExprs = append(subExprs, sqlparser.NewStrLiteral(vindexName))
		subExprs = append(subExprs, sqlparser.NewStrLiteral(key.KeyRangeString(targetShard.KeyRange)))
		inKeyRange := sqlparser.NewFuncExpr("in_keyrange", subExprs...)
		addFilter(sel, inKeyRange)
	}
	if tenantClause != nil {
		addFilter(sel, *tenantClause)
	}
	rule.Filter = sqlparser.String(sel)
	return rule, nil
}

func (mz *materializer) deploySchema() error {
	var sourceDDLs map[string]string
	var mu sync.Mutex

	// Auto-increment columns are typically used with unsharded MySQL tables
	// but should not generally be used with sharded ones. Because it's common
	// to use MoveTables to move table(s) from an unsharded keyspace to a
	// sharded one we automatically remove the clauses by default to prevent
	// accidents and avoid having to later do a costly ALTER TABLE operation
	// to remove them.
	// We do, however, allow the user to override this behavior and retain them.
	removeAutoInc := false
	updatedVSchema := false
	var targetVSchema *topo.KeyspaceVSchemaInfo
	if mz.workflowType == binlogdatapb.VReplicationWorkflowType_MoveTables &&
		(mz.targetVSchema != nil && mz.targetVSchema.Keyspace != nil && mz.targetVSchema.Keyspace.Sharded) &&
		(mz.ms.GetWorkflowOptions() != nil && mz.ms.GetWorkflowOptions().ShardedAutoIncrementHandling != vtctldatapb.ShardedAutoIncrementHandling_LEAVE) {
		removeAutoInc = true
		var err error
		targetVSchema, err = mz.ts.GetVSchema(mz.ctx, mz.ms.TargetKeyspace)
		if err != nil {
			return err
		}
	}

	// Check if any table being moved is already non-empty in the target keyspace.
	// Skip this check for multi-tenant migrations.
	if !mz.IsMultiTenantMigration() {
		err := mz.validateEmptyTables()
		if err != nil {
			return vterrors.Wrap(err, "failed to validate that all target tables are empty")
		}
	}

	err := forAllShards(mz.targetShards, func(target *topo.ShardInfo) error {
		allTables := []string{"/.*/"}

		hasTargetTable := map[string]bool{}
		req := &tabletmanagerdatapb.GetSchemaRequest{Tables: allTables}
		targetSchema, err := schematools.GetSchema(mz.ctx, mz.ts, mz.tmc, target.PrimaryAlias, req)
		if err != nil {
			return err
		}

		for _, td := range targetSchema.TableDefinitions {
			hasTargetTable[td.Name] = true
		}

		targetTablet, err := mz.ts.GetTablet(mz.ctx, target.PrimaryAlias)
		if err != nil {
			return err
		}

		var applyDDLs []string
		for _, ts := range mz.ms.TableSettings {
			if hasTargetTable[ts.TargetTable] {
				// Table already exists.
				continue
			}
			if ts.CreateDdl == "" {
				return fmt.Errorf("target table %s does not exist and there is no create ddl defined", ts.TargetTable)
			}

			var err error
			mu.Lock()
			if len(sourceDDLs) == 0 {
				// Only get DDLs for tables once and lazily: if we need to copy the schema from source
				// to target then we copy schemas from primaries on the source keyspace; we have found
				// use cases where the user just has a replica (no primary) in the source keyspace.
				sourceDDLs, err = getSourceTableDDLs(mz.ctx, mz.sourceTs, mz.tmc, mz.sourceShards)
			}
			mu.Unlock()
			if err != nil {
				log.Error("Error getting DDLs of source tables",
					slog.String("workflow", mz.ms.Workflow),
					slog.Any("error", err),
					slog.String("error_code", vterrors.Code(err).String()))
				return err
			}

			createDDL := ts.CreateDdl
			// Make any necessary adjustments to the create DDL.
			if removeAutoInc || createDDL == createDDLAsCopy || createDDL == createDDLAsCopyDropConstraint || createDDL == createDDLAsCopyDropForeignKeys {
				if ts.SourceExpression != "" {
					// Check for table if non-empty SourceExpression.
					sourceTableName, err := mz.env.Parser().TableFromStatement(ts.SourceExpression)
					if err != nil {
						return err
					}
					if sourceTableName.Name.String() != ts.TargetTable {
						return fmt.Errorf("source and target table names must match for copying schema: %v vs %v", sqlparser.String(sourceTableName), ts.TargetTable)
					}
				}

				ddl, ok := sourceDDLs[ts.TargetTable]
				if !ok {
					return fmt.Errorf("source table %v does not exist", ts.TargetTable)
				}

				if createDDL == createDDLAsCopyDropConstraint {
					strippedDDL, err := stripTableConstraints(ddl, mz.env.Parser())
					if err != nil {
						return err
					}

					ddl = strippedDDL
				}

				if createDDL == createDDLAsCopyDropForeignKeys {
					strippedDDL, err := stripTableForeignKeys(ddl, mz.env.Parser())
					if err != nil {
						return err
					}

					ddl = strippedDDL
				}

				if removeAutoInc {
					var replaceFunc func(columnName string) error
					if mz.ms.GetWorkflowOptions().ShardedAutoIncrementHandling == vtctldatapb.ShardedAutoIncrementHandling_REPLACE {
						replaceFunc = func(columnName string) error {
							mu.Lock()
							defer mu.Unlock()
							// At this point we've already confirmed that the table exists in the target
							// vschema.
							table := targetVSchema.Tables[ts.TargetTable]
							// Don't override or redo anything that already exists.
							if table != nil && table.AutoIncrement == nil {
								tableName, err := sqlescape.UnescapeID(ts.TargetTable)
								if err != nil {
									return err
								}
								seqTableName, err := sqlescape.EnsureEscaped(fmt.Sprintf(autoSequenceTableFormat, tableName))
								if err != nil {
									return err
								}
								if mz.ms.GetWorkflowOptions().GlobalKeyspace != "" {
									seqKeyspace, err := sqlescape.EnsureEscaped(mz.ms.WorkflowOptions.GlobalKeyspace)
									if err != nil {
										return err
									}
									seqTableName = fmt.Sprintf("%s.%s", seqKeyspace, seqTableName)
								}
								// Create a Vitess AutoIncrement definition -- which uses a sequence -- to
								// replace the MySQL auto_increment definition that we removed.
								table.AutoIncrement = &vschemapb.AutoIncrement{
									Column:   columnName,
									Sequence: seqTableName,
								}
								updatedVSchema = true
							}
							return nil
						}
					}
					ddl, err = stripAutoIncrement(ddl, mz.env.Parser(), replaceFunc)
					if err != nil {
						return err
					}
				}

				createDDL = ddl
			}

			applyDDLs = append(applyDDLs, createDDL)
		}

		if len(applyDDLs) > 0 {
			if mz.ms.AtomicCopy {
				// AtomicCopy suggests we may be interested in Foreign Key support. As such, we want to
				// normalize the source schema: ensure the order of table definitions is compatible with
				// the constraints graph. We want to first create the parents, then the children.
				// We use schemadiff to normalize the schema.
				// For now, and because this is could have wider implications, we ignore any errors in
				// reading the source schema.
				env := schemadiff.NewEnv(mz.env, mz.env.CollationEnv().DefaultConnectionCharset())
				schema, err := schemadiff.NewSchemaFromQueries(env, applyDDLs)
				if err != nil {
					log.Error("AtomicCopy: failed to normalize schema via schemadiff",
						slog.String("workflow", mz.ms.Workflow),
						slog.Any("error", err),
						slog.String("error_code", vterrors.Code(err).String()))
				} else {
					applyDDLs = schema.ToQueries()
					log.Info("AtomicCopy used, and schema was normalized via schemadiff",
						slog.String("workflow", mz.ms.Workflow),
						slog.Int("query_count", len(applyDDLs)))
				}
			}
			sql := strings.Join(applyDDLs, ";\n")

			_, err = mz.tmc.ApplySchema(mz.ctx, targetTablet.Tablet, &tmutils.SchemaChange{
				SQL:                     sql,
				Force:                   false,
				AllowReplication:        true,
				SQLMode:                 vreplication.SQLMode,
				DisableForeignKeyChecks: true,
			})
			if err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		return err
	}

	if updatedVSchema {
		return mz.ts.SaveVSchema(mz.ctx, targetVSchema)
	}

	return nil
}

func (mz *materializer) buildMaterializer() error {
	ctx := mz.ctx
	ms := mz.ms
	vschema, err := mz.ts.GetVSchema(ctx, ms.TargetKeyspace)
	if err != nil {
		return err
	}
	targetVSchema, err := vindexes.BuildKeyspaceSchema(vschema.Keyspace, ms.TargetKeyspace, mz.env.Parser())
	if err != nil {
		return err
	}
	if targetVSchema.Keyspace.Sharded {
		for _, ts := range ms.TableSettings {
			if targetVSchema.Tables[ts.TargetTable] == nil {
				return fmt.Errorf("table %s not found in vschema for keyspace %s", ts.TargetTable, ms.TargetKeyspace)
			}
		}
	}
	isPartial := false
	sourceShards, err := mz.sourceTs.GetServingShards(ctx, ms.SourceKeyspace)
	if err != nil {
		return err
	}
	if len(ms.SourceShards) > 0 {
		isPartial = true
		var sourceShards2 []*topo.ShardInfo
		for _, shard := range sourceShards {
			if slices.Contains(ms.SourceShards, shard.ShardName()) {
				sourceShards2 = append(sourceShards2, shard)
			}
		}
		sourceShards = sourceShards2
	}
	if len(sourceShards) == 0 {
		return fmt.Errorf("no source shards specified for workflow %s ", ms.Workflow)
	}

	targetShards, err := mz.ts.GetServingShards(ctx, ms.TargetKeyspace)
	if err != nil {
		return err
	}

	// For a multi-tenant migration, user can specify a subset of target shards to stream to, based
	// on the vindex they have chosen. This is to optimize the number of streams: for example, if we
	// have 256 shards and a tenant maps to a single shard we can avoid creating 255 unnecessary streams
	// that would be filtered out by the vindex anyway.
	var specifiedTargetShards []string
	switch {
	case mz.IsMultiTenantMigration():
		specifiedTargetShards = ms.WorkflowOptions.Shards
	case len(ms.SourceShards) > 0: // shard-by-shard migration
		specifiedTargetShards = ms.SourceShards
	}
	if len(specifiedTargetShards) > 0 {
		var targetShards2 []*topo.ShardInfo
		for _, shard := range targetShards {
			if slices.Contains(specifiedTargetShards, shard.ShardName()) {
				targetShards2 = append(targetShards2, shard)
			}
		}
		targetShards = targetShards2
	}
	if len(targetShards) == 0 {
		return fmt.Errorf("no target shards specified for workflow %s ", ms.Workflow)
	}

	sourceTs := mz.ts
	if ms.ExternalCluster != "" { // when the source is an external mysql cluster mounted using the Mount command
		externalTopo, err := mz.ts.OpenExternalVitessClusterServer(ctx, ms.ExternalCluster)
		if err != nil {
			return fmt.Errorf("failed to open external topo: %v", err)
		}
		sourceTs = externalTopo
	}
	differentPVs := false
	sourceVSchema, err := sourceTs.GetVSchema(ctx, ms.SourceKeyspace)
	if err != nil {
		return fmt.Errorf("failed to get source keyspace vschema: %v", err)
	}
	differentPVs = primaryVindexesDiffer(ms, sourceVSchema.Keyspace, vschema.Keyspace)

	mz.targetVSchema = targetVSchema
	mz.sourceShards = sourceShards
	mz.targetShards = targetShards
	mz.isPartial = isPartial
	mz.primaryVindexesDiffer = differentPVs
	return nil
}

// validateEmptyTables checks if all tables are empty across all target shards.
// It queries each shard's primary tablet and if any non-empty table is found,
// returns an error containing a list of non-empty tables.
func (mz *materializer) validateEmptyTables() error {
	var mu sync.Mutex
	isNonEmptyTable := map[string]bool{}

	err := forAllShards(mz.targetShards, func(shard *topo.ShardInfo) error {
		primary := shard.PrimaryAlias
		if primary == nil {
			return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "no primary tablet found for shard %s/%s", shard.Keyspace(), shard.ShardName())
		}

		ti, err := mz.ts.GetTablet(mz.ctx, primary)
		if err != nil {
			return err
		}

		eg, groupCtx := errgroup.WithContext(mz.ctx)
		eg.SetLimit(20)

		for _, ts := range mz.ms.TableSettings {
			eg.Go(func() error {
				table, err := sqlescape.EnsureEscaped(ts.TargetTable)
				if err != nil {
					return err
				}
				query := fmt.Sprintf(getNonEmptyTableQuery, table)
				res, err := mz.tmc.ExecuteFetchAsAllPrivs(groupCtx, ti.Tablet, &tabletmanagerdatapb.ExecuteFetchAsAllPrivsRequest{
					Query:   []byte(query),
					MaxRows: 1,
				})
				// Ignore table not found error
				if err != nil && !IsTableDidNotExistError(err) {
					return err
				}
				if res != nil && len(res.Rows) > 0 {
					mu.Lock()
					isNonEmptyTable[ts.TargetTable] = true
					mu.Unlock()
				}
				return nil
			})
		}
		if err = eg.Wait(); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	nonEmptyTables := maps.Keys(isNonEmptyTable)
	if len(nonEmptyTables) > 0 {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "non-empty tables found in target keyspace(%s): %s", mz.ms.TargetKeyspace, strings.Join(nonEmptyTables, ", "))
	}
	return nil
}

func (mz *materializer) startStreams(ctx context.Context) error {
	return forAllShards(mz.targetShards, func(target *topo.ShardInfo) error {
		targetPrimary, err := mz.ts.GetTablet(ctx, target.PrimaryAlias)
		if err != nil {
			return vterrors.Wrapf(err, "GetTablet(%v) failed", target.PrimaryAlias)
		}
		if _, err := mz.tmc.UpdateVReplicationWorkflow(ctx, targetPrimary.Tablet, &tabletmanagerdatapb.UpdateVReplicationWorkflowRequest{
			Workflow: mz.ms.Workflow,
			State:    ptr.Of(binlogdatapb.VReplicationWorkflowState_Running),
			// Don't change anything else, so pass simulated NULLs.
			Cells:       textutil.SimulatedNullStringSlice,
			TabletTypes: textutil.SimulatedNullTabletTypeSlice,
		}); err != nil {
			return vterrors.Wrap(err, "failed to update workflow")
		}
		return nil
	})
}

// checkTZConversion is a light-weight consistency check to validate that, if a source time zone is specified to MoveTables,
// that the current primary has the time zone loaded in order to run the convert_tz() function used by VReplication to do the
// datetime conversions. We only check the current primaries on each shard and note here that it is possible a new primary
// gets elected: in this case user will either see errors during vreplication or vdiff will report mismatches.
func (mz *materializer) checkTZConversion(ctx context.Context, tz string) error {
	err := forAllShards(mz.targetShards, func(target *topo.ShardInfo) error {
		targetPrimary, err := mz.ts.GetTablet(ctx, target.PrimaryAlias)
		if err != nil {
			return vterrors.Wrapf(err, "GetTablet(%v) failed", target.PrimaryAlias)
		}
		testDateTime := "2006-01-02 15:04:05"
		query := fmt.Sprintf("select convert_tz(%s, %s, 'UTC')", encodeString(testDateTime), encodeString(tz))
		qrproto, err := mz.tmc.ExecuteFetchAsApp(ctx, targetPrimary.Tablet, false, &tabletmanagerdatapb.ExecuteFetchAsAppRequest{
			Query:   []byte(query),
			MaxRows: 1,
		})
		if err != nil {
			return vterrors.Wrapf(err, "ExecuteFetchAsApp(%v, %s)", targetPrimary.Tablet, query)
		}
		qr := sqltypes.Proto3ToResult(qrproto)
		if gotDate, err := time.Parse(testDateTime, qr.Rows[0][0].ToString()); err != nil {
			return fmt.Errorf("unable to perform time_zone conversions from %s to UTC — value from DB was: %+v and the result of the attempt was: %s. Either the specified source time zone is invalid or the time zone tables have not been loaded on the %s tablet",
				tz, qr.Rows, gotDate, targetPrimary.Alias)
		}
		return nil
	})
	return err
}

// filterSourceShards filters out source shards that do not overlap with the
// provided target shard. This is an optimization to avoid copying unnecessary
// data between the shards. This optimization is only applied for MoveTables
// when the source and target shard have the same primary vindexes.
func (mz *materializer) filterSourceShards(targetShard *topo.ShardInfo) []*topo.ShardInfo {
	if mz.primaryVindexesDiffer || mz.ms.MaterializationIntent != vtctldatapb.MaterializationIntent_MOVETABLES {
		// Use all source shards.
		return mz.sourceShards
	}
	// Use intersecting source shards.
	var filteredSourceShards []*topo.ShardInfo
	for _, sourceShard := range mz.sourceShards {
		if !key.KeyRangeIntersect(sourceShard.KeyRange, targetShard.KeyRange) {
			continue
		}
		filteredSourceShards = append(filteredSourceShards, sourceShard)
	}
	return filteredSourceShards
}

// primaryVindexesDiffer returns true if, for any tables defined in the provided
// materialize settings, the source and target vschema definitions for those
// tables have different primary vindexes.
//
// The result of this function is used to determine whether to apply a source
// shard selection optimization in MoveTables.
func primaryVindexesDiffer(ms *vtctldatapb.MaterializeSettings, source, target *vschemapb.Keyspace) bool {
	// Unless both keyspaces are sharded, treat the answer to the question as
	// trivially false.
	if source.Sharded != target.Sharded {
		return false
	}

	// For source and target keyspaces that are sharded, we can optimize source
	// shard selection if source and target tables' primary vindexes are equal.
	//
	// To determine this, iterate over all target tables, looking for primary
	// vindexes that differ from the corresponding source table.
	for _, ts := range ms.TableSettings {
		sColumnVindexes := []*vschemapb.ColumnVindex{}
		tColumnVindexes := []*vschemapb.ColumnVindex{}
		if tt, ok := source.Tables[ts.TargetTable]; ok {
			sColumnVindexes = tt.ColumnVindexes
		}
		if tt, ok := target.Tables[ts.TargetTable]; ok {
			tColumnVindexes = tt.ColumnVindexes
		}

		// If source does not have a primary vindex, but the target does, then
		// the primary vindexes differ.
		if len(sColumnVindexes) == 0 && len(tColumnVindexes) > 0 {
			return true
		}
		// If source has a primary vindex, but the target does not, then the
		// primary vindexes differ.
		if len(sColumnVindexes) > 0 && len(tColumnVindexes) == 0 {
			return true
		}
		// If neither source nor target have any vindexes, we cannot tell
		// whether they would map rows the same way. Assume the primary
		// vindexes differ.
		if len(sColumnVindexes) == 0 && len(tColumnVindexes) == 0 {
			return true
		}

		sPrimaryVindex := sColumnVindexes[0]
		tPrimaryVindex := tColumnVindexes[0]

		// Compare source and target primary vindex columns.
		var sColumns, tColumns []string
		if sPrimaryVindex.Column != "" {
			sColumns = []string{sPrimaryVindex.Column}
		} else {
			sColumns = sPrimaryVindex.Columns
		}
		if tPrimaryVindex.Column != "" {
			tColumns = []string{tPrimaryVindex.Column}
		} else {
			tColumns = tPrimaryVindex.Columns
		}
		if len(sColumns) != len(tColumns) {
			return true
		}
		for i := 0; i < len(sColumns); i++ {
			if !strings.EqualFold(sColumns[i], tColumns[i]) {
				return true
			}
		}

		// Get source and target vindex definitions.
		spv := source.Vindexes[sColumnVindexes[0].Name]
		tpv := target.Vindexes[tColumnVindexes[0].Name]
		// If the source has vindex definition, but target does not, then the
		// target vschema is invalid. Assume the primary vindexes differ.
		if spv != nil && tpv == nil {
			return true
		}
		// If the target has vindex definition, but source does not, then the
		// source vschema is invalid. Assume the primary vindexes differ.
		if spv == nil && tpv != nil {
			return true
		}
		// If both target and source are missing vindex definitions, then both
		// are equally invalid.
		if spv == nil && tpv == nil {
			continue
		}
		// Compare source and target vindex type.
		if !strings.EqualFold(spv.Type, tpv.Type) {
			return true
		}
		// Compare source and target vindex params. Vindexes of the same type
		// can map the same row to different keyspace ids when their params
		// differ, e.g. multicol with a different column_vindex or column_bytes,
		// or cfc with different offsets.
		//
		// Vindexes that need a vcursor, such as an unowned lookup_unique, are
		// compared by type only. VStreamer cannot evaluate an in_keyrange
		// filter on them, so treating them as different would make the
		// workflow fail instead of copying from the intersecting source shards.
		if !maps0.Equal(spv.Params, tpv.Params) && !vindexNeedsVCursor(tColumnVindexes[0].Name, tpv) {
			return true
		}
	}
	return false
}

// vindexNeedsVCursor returns true if the vindex defined by vdx makes calls
// into the VCursor, e.g. a lookup vindex. It returns false if the vindex
// cannot be created.
func vindexNeedsVCursor(name string, vdx *vschemapb.Vindex) bool {
	vindex, err := vindexes.CreateVindex(vdx.Type, name, vdx.Params)
	return err == nil && vindex.NeedsVCursor()
}

func (mz *materializer) IsMultiTenantMigration() bool {
	if mz.ms.WorkflowOptions != nil && mz.ms.WorkflowOptions.TenantId != "" {
		return true
	}
	return false
}

// Add tables to _vt.copy_state table.
func (mz *materializer) insertTablesInCopyStateTable(ctx context.Context, streamsByTargetShard map[string][]*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream) error {
	var mu sync.Mutex
	return forAllShards(mz.targetShards, func(si *topo.ShardInfo) error {
		tablet, err := mz.ts.GetTablet(ctx, si.PrimaryAlias)
		if err != nil {
			return err
		}

		var streams []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream
		func() {
			mu.Lock()
			defer mu.Unlock()
			streams = streamsByTargetShard[tablet.Shard]
		}()
		if len(streams) == 0 {
			return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "failed to read workflow %s on shard %s/%s", mz.ms.Workflow, tablet.Keyspace, tablet.Shard)
		}

		var buf strings.Builder
		buf.WriteString("insert into _vt.copy_state(vrepl_id, table_name) values ")
		prefix := ""
		for _, stream := range streams {
			for _, ts := range mz.ms.TableSettings {
				fmt.Fprintf(&buf, "%s(%d, %s)", prefix, stream.Id, encodeString(ts.TargetTable))
				prefix = ", "
			}
		}
		_, err = mz.tmc.ExecuteFetchAsAllPrivs(ctx, tablet.Tablet, &tabletmanagerdatapb.ExecuteFetchAsAllPrivsRequest{
			Query: []byte(buf.String()),
		})
		if err != nil {
			return vterrors.Wrapf(err, "failed to insert tables copy state for workflow %s on shard %s/%s", mz.ms.Workflow, tablet.Keyspace, tablet.Shard)
		}
		return nil
	})
}
