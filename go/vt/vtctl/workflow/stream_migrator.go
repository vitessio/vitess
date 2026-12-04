/*
Copyright 2021 The Vitess Authors.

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
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"golang.org/x/exp/maps"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/prototext"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/concurrency"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

/*
  This file contains code that is specific to VReplication Reshard
  workflows -- which require migrating the *other* VReplication
  workflows (aside from the Reshard workflow itself) that exist in
  the keyspace from one set of shards to another when switching traffic.
*/

// StreamType is an enum representing the kind of stream.
//
// (TODO:@ajm188) This should be made package-private once the last references
// in package wrangler are removed.
type StreamType int

// StreamType values.
const (
	StreamTypeUnknown = StreamType(iota)
	StreamTypeSharded
	StreamTypeReference
)

// keyRangePlaceholder stands for the target shard's key range in the filters
// of the streams that a Reshard migrates. createTargetStreams substitutes it
// literally for each target shard.
const keyRangePlaceholder = "{{.}}"

// StreamMigrator contains information needed to migrate VReplication
// streams during Reshard workflows when the keyspace's VReplication
// workflows need to be migrated from one set of shards to another.
type StreamMigrator struct {
	streams   map[string][]*VReplicationStream
	workflows []string
	templates []*VReplicationStream
	ts        ITrafficSwitcher
	logger    logutil.Logger
	parser    *sqlparser.Parser
}

// BuildStreamMigrator creates a new StreamMigrator based on the given
// TrafficSwitcher.
func BuildStreamMigrator(ctx context.Context, ts ITrafficSwitcher, cancelMigrate bool, parser *sqlparser.Parser) (*StreamMigrator, error) {
	sm := &StreamMigrator{
		ts:     ts,
		logger: ts.Logger(),
		parser: parser,
	}

	if sm.ts.MigrationType() == binlogdatapb.MigrationType_TABLES {
		// Source streams should be stopped only for shard migrations.
		return sm, nil
	}

	var err error

	sm.streams, err = sm.readSourceStreams(ctx, cancelMigrate)
	if err != nil {
		return nil, err
	}

	// Loop executes only once.
	for _, tabletStreams := range sm.streams {
		tmpl, err := sm.templatize(ctx, tabletStreams)
		if err != nil {
			return nil, err
		}

		sm.workflows = VReplicationStreams(tmpl).Workflows()
		break
	}

	return sm, nil
}

// BuildLegacyStreamMigrator creates a new StreamMigrator based on the given
// TrafficSwitcher using the legacy VReplicationExec method.
// Note: this should be removed along with the vtctl client code / wrangler.
func BuildLegacyStreamMigrator(ctx context.Context, ts ITrafficSwitcher, cancelMigrate bool, parser *sqlparser.Parser) (*StreamMigrator, error) {
	sm := &StreamMigrator{
		ts:     ts,
		logger: ts.Logger(),
		parser: parser,
	}

	if sm.ts.MigrationType() == binlogdatapb.MigrationType_TABLES {
		// Source streams should be stopped only for shard migrations.
		return sm, nil
	}

	var err error

	sm.streams, err = sm.legacyReadSourceStreams(ctx, cancelMigrate)
	if err != nil {
		return nil, err
	}

	// Loop executes only once.
	for _, tabletStreams := range sm.streams {
		tmpl, err := sm.templatize(ctx, tabletStreams)
		if err != nil {
			return nil, err
		}

		sm.workflows = VReplicationStreams(tmpl).Workflows()
		break
	}

	return sm, nil
}

// StreamMigratorFinalize finalizes the stream migration.
//
// (TODO:@ajm88) in the original implementation, "it's a standalone function
// because it does not use the streamMigrater state". That's still true, but
// moving this to a method on StreamMigrator would provide a cleaner namespacing
// in package workflow. But, we would have to update more callers in order to
// do that (*wrangler.switcher's streamMigrateFinalize would need to change its
// signature to also take a *workflow.StreamMigrator), so we will do that in a
// second PR.
func StreamMigratorFinalize(ctx context.Context, ts ITrafficSwitcher, workflows []string) error {
	if len(workflows) == 0 {
		return nil
	}

	workflowList := stringListify(workflows)
	err := ts.ForAllSources(func(source *MigrationSource) error {
		query := fmt.Sprintf("delete from _vt.vreplication where db_name=%s and workflow in (%s)", encodeString(source.GetPrimary().DbName()), workflowList)
		_, err := ts.VReplicationExec(ctx, source.GetPrimary().Alias, query)
		return err
	})
	if err != nil {
		return err
	}

	err = ts.ForAllTargets(func(target *MigrationTarget) error {
		query := fmt.Sprintf("update _vt.vreplication set state='Running' where db_name=%s and workflow in (%s)", encodeString(target.GetPrimary().DbName()), workflowList)
		_, err := ts.VReplicationExec(ctx, target.GetPrimary().Alias, query)
		return err
	})

	return err
}

// Streams returns a deep-copy of the StreamMigrator's streams map.
func (sm *StreamMigrator) Streams() map[string][]*VReplicationStream {
	streams := make(map[string][]*VReplicationStream, len(sm.streams))

	for k, v := range sm.streams {
		streams[k] = VReplicationStreams(v).Copy().ToSlice()
	}

	return streams
}

// Templates returns a copy of the StreamMigrator's template streams.
func (sm *StreamMigrator) Templates() []*VReplicationStream {
	return VReplicationStreams(sm.templates).Copy().ToSlice()
}

// CancelStreamMigrations cancels the stream migrations.
func (sm *StreamMigrator) CancelStreamMigrations(ctx context.Context) error {
	if sm.streams == nil {
		return nil
	}
	errs := &concurrency.AllErrorRecorder{}

	if err := sm.deleteTargetStreams(ctx); err != nil {
		errs.RecordError(fmt.Errorf("could not delete target streams: %v", err))
	}

	// Restart the source streams, but leave the Reshard workflow's reverse
	// variant stopped. Online DDL migrations' streams are left alone too: the
	// migrator never stops them (see readSourceStreams), and restarting the
	// stopped stream of a complete, failed or cancelled migration would make
	// it run again until the Online DDL executor collects it.
	err := sm.ts.ForAllSources(func(source *MigrationSource) error {
		// We intend to update all but our workflow's reverse streams, so we
		// indicate that it's safe in this case using the comment diretive.
		query := fmt.Sprintf("update /*vt+ %s */ _vt.vreplication set state='Running', stop_pos=null, message='' where db_name=%s and workflow != %s and workflow_type != %d",
			vreplication.AllowUnsafeWriteCommentDirective, encodeString(source.GetPrimary().DbName()), encodeString(sm.ts.ReverseWorkflowName()),
			binlogdatapb.VReplicationWorkflowType_OnlineDDL)
		_, err := sm.ts.VReplicationExec(ctx, source.GetPrimary().Alias, query)
		return err
	})
	if err != nil {
		errs.RecordError(fmt.Errorf("could not restart source streams: %v", err))
		sm.logger.Errorf("Cancel stream migrations failed: could not restart source streams: %v", err)
	}
	if errs.HasErrors() {
		return errs.AggrError(vterrors.Aggregate)
	}
	return nil
}

// MigrateStreams migrates N streams
func (sm *StreamMigrator) MigrateStreams(ctx context.Context) error {
	if sm.streams == nil {
		return nil
	}

	if err := sm.deleteTargetStreams(ctx); err != nil {
		return err
	}

	return sm.createTargetStreams(ctx, sm.templates)
}

// LegacyStopStreams stops streams using the legacy VReplicationExec method.
// Note: this should be removed along with the vtctl client code / wrangler.
func (sm *StreamMigrator) LegacyStopStreams(ctx context.Context) ([]string, error) {
	if sm.streams == nil {
		return nil, nil
	}

	if err := sm.legacyStopSourceStreams(ctx); err != nil {
		return nil, err
	}

	positions, err := sm.syncSourceStreams(ctx)
	if err != nil {
		return nil, err
	}

	return sm.legacyVerifyStreamPositions(ctx, positions)
}

// StopStreams stops streams.
func (sm *StreamMigrator) StopStreams(ctx context.Context) ([]string, error) {
	if sm.streams == nil {
		return nil, nil
	}

	if err := sm.stopSourceStreams(ctx); err != nil {
		return nil, err
	}

	positions, err := sm.syncSourceStreams(ctx)
	if err != nil {
		return nil, err
	}

	return sm.verifyStreamPositions(ctx, positions)
}

/* tablet streams */

// readTabletStreams reads all of the VReplication workflow streams *except*
// the Reshard workflow's reverse variant using the legacy VReplicationExec
// method.
// Note: this should be removed along with the vtctl client code / wrangler.
func (sm *StreamMigrator) legacyReadTabletStreams(ctx context.Context, ti *topo.TabletInfo, constraint string) ([]*VReplicationStream, error) {
	query := fmt.Sprintf("select id, workflow, source, pos, workflow_type, workflow_sub_type, defer_secondary_keys from _vt.vreplication where db_name=%s and workflow != %s",
		encodeString(ti.DbName()), encodeString(sm.ts.ReverseWorkflowName()))
	if constraint != "" {
		query += " and " + constraint
	}

	p3qr, err := sm.ts.TabletManagerClient().VReplicationExec(ctx, ti.Tablet, query)
	if err != nil {
		return nil, err
	}

	qr := sqltypes.Proto3ToResult(p3qr)
	tabletStreams := make([]*VReplicationStream, 0, len(qr.Rows))

	for _, row := range qr.Named().Rows {
		id, err := row["id"].ToInt32()
		if err != nil {
			return nil, err
		}

		workflowName := row["workflow"].ToString()
		switch workflowName {
		case "":
			return nil, fmt.Errorf("VReplication streams must have named workflows for migration: shard: %s:%s, stream: %d",
				ti.Keyspace, ti.Shard, id)
		case sm.ts.WorkflowName():
			return nil, fmt.Errorf("VReplication stream has the same workflow name as the resharding workflow: shard: %s:%s, stream: %d",
				ti.Keyspace, ti.Shard, id)
		}

		workflowType, err := row["workflow_type"].ToInt32()
		if err != nil {
			return nil, err
		}
		workflowSubType, err := row["workflow_sub_type"].ToInt32()
		if err != nil {
			return nil, err
		}

		deferSecondaryKeys, err := row["defer_secondary_keys"].ToBool()
		if err != nil {
			return nil, err
		}

		var bls binlogdatapb.BinlogSource
		rowBytes, err := row["source"].ToBytes()
		if err != nil {
			return nil, err
		}
		if err := prototext.Unmarshal(rowBytes, &bls); err != nil {
			return nil, err
		}

		isReference, err := sm.blsIsReference(&bls)
		if err != nil {
			return nil, vterrors.Wrap(err, "blsIsReference")
		}

		if isReference {
			sm.ts.Logger().Infof("readTabletStreams: ignoring reference table %+v", &bls)
			continue
		}

		pos, err := replication.DecodePosition(row["pos"].ToString())
		if err != nil {
			return nil, err
		}

		tabletStreams = append(tabletStreams, &VReplicationStream{
			ID:                 id,
			Workflow:           workflowName,
			BinlogSource:       &bls,
			Position:           pos,
			WorkflowType:       binlogdatapb.VReplicationWorkflowType(workflowType),
			WorkflowSubType:    binlogdatapb.VReplicationWorkflowSubType(workflowSubType),
			DeferSecondaryKeys: deferSecondaryKeys,
		})
	}
	return tabletStreams, nil
}

// readTabletStreams reads all of the VReplication workflow streams *except*
// the Reshard workflow's reverse variant.
func (sm *StreamMigrator) readTabletStreams(ctx context.Context, ti *topo.TabletInfo, ids []int32, states []binlogdatapb.VReplicationWorkflowState, excludeFrozen bool) ([]*VReplicationStream, error) {
	req := &tabletmanagerdatapb.ReadVReplicationWorkflowsRequest{
		ExcludeWorkflows: []string{sm.ts.ReverseWorkflowName()},
		IncludeIds:       ids,
		IncludeStates:    states,
		ExcludeFrozen:    excludeFrozen,
	}

	res, err := sm.ts.TabletManagerClient().ReadVReplicationWorkflows(ctx, ti.Tablet, req)
	if err != nil {
		return nil, err
	}

	tabletStreams := make([]*VReplicationStream, 0, len(res.Workflows))

	for _, workflow := range res.Workflows {
		switch workflow.Workflow {
		case "":
			return nil, fmt.Errorf("VReplication streams must have named workflows for migration: shard: %s:%s",
				ti.Keyspace, ti.Shard)
		case sm.ts.WorkflowName():
			return nil, fmt.Errorf("VReplication stream has the same workflow name as the resharding workflow: shard: %s:%s",
				ti.Keyspace, ti.Shard)
		}

		for _, stream := range workflow.Streams {
			isReference, err := sm.blsIsReference(stream.Bls)
			if err != nil {
				return nil, vterrors.Wrap(err, "blsIsReference")
			}

			if isReference {
				sm.ts.Logger().Infof("readTabletStreams: ignoring reference table %+v", stream.Bls)
				continue
			}

			pos, err := replication.DecodePosition(stream.Pos)
			if err != nil {
				return nil, err
			}

			tabletStreams = append(tabletStreams, &VReplicationStream{
				ID:                 stream.Id,
				Workflow:           workflow.Workflow,
				BinlogSource:       stream.Bls,
				Position:           pos,
				WorkflowType:       workflow.WorkflowType,
				WorkflowSubType:    workflow.WorkflowSubType,
				DeferSecondaryKeys: workflow.DeferSecondaryKeys,
			})
		}
	}
	return tabletStreams, nil
}

/* source streams */

// legacyReadSourceStreams reads all of the VReplication workflow source streams using
// the legacy VReplicationExec method.
// Note: this should be removed along with the vtctl client code / wrangler.
func (sm *StreamMigrator) legacyReadSourceStreams(ctx context.Context, cancelMigrate bool) (map[string][]*VReplicationStream, error) {
	var (
		mu      sync.Mutex
		streams = make(map[string][]*VReplicationStream)
	)

	err := sm.ts.ForAllSources(func(source *MigrationSource) error {
		if !cancelMigrate {
			// This flow protects us from the following scenario: When we create streams,
			// we always do it in two phases. We start them off as Stopped, and then
			// update them to Running. If such an operation fails, we may be left with
			// lingering Stopped streams. They should actually be cleaned up by the user.
			// In the current workflow, we stop streams and restart them.
			// Once existing streams are stopped, there will be confusion about which of
			// them can be restarted because they will be no different from the lingering streams.
			// To prevent this confusion, we first check if there are any stopped streams.
			// If so, we request the operator to clean them up, or restart them before going ahead.
			// This allows us to assume that all stopped streams can be safely restarted
			// if we cancel the operation.
			stoppedStreams, err := sm.legacyReadTabletStreams(ctx, source.GetPrimary(), "state = 'Stopped' and message != 'FROZEN'")
			if err != nil {
				return err
			}

			if len(stoppedStreams) != 0 {
				return fmt.Errorf("cannot migrate until all streams are running: %s: %d", source.GetShard().ShardName(), source.GetPrimary().Alias.Uid)
			}
		}

		tabletStreams, err := sm.legacyReadTabletStreams(ctx, source.GetPrimary(), "")
		if err != nil {
			return err
		}

		if len(tabletStreams) == 0 {
			// No VReplication is running. So, we have no work to do.
			return nil
		}

		query := "select distinct vrepl_id from _vt.copy_state where vrepl_id in " + VReplicationStreams(tabletStreams).Values()
		p3qr, err := sm.ts.TabletManagerClient().VReplicationExec(ctx, source.GetPrimary().Tablet, query)
		switch {
		case err != nil:
			return err
		case len(p3qr.Rows) != 0:
			return fmt.Errorf("cannot migrate while vreplication streams in source shards are still copying: %s", source.GetShard().ShardName())
		}

		mu.Lock()
		defer mu.Unlock()
		streams[source.GetShard().ShardName()] = tabletStreams
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Validate that streams match across source shards.
	var (
		reference []*VReplicationStream
		refshard  string
		streams2  = make(map[string][]*VReplicationStream)
	)

	for k, v := range streams {
		if reference == nil {
			refshard = k
			reference = v
			continue
		}

		streams2[k] = append([]*VReplicationStream(nil), v...)
	}

	for shard, tabletStreams := range streams2 {
		for _, refStream := range reference {
			err := func() error {
				for i := 0; i < len(tabletStreams); i++ {
					vrs := tabletStreams[i]

					if refStream.Workflow == vrs.Workflow &&
						refStream.BinlogSource.Keyspace == vrs.BinlogSource.Keyspace &&
						refStream.BinlogSource.Shard == vrs.BinlogSource.Shard {
						// Delete the matched item and scan for the next stream.
						tabletStreams = append(tabletStreams[:i], tabletStreams[i+1:]...)
						return nil
					}
				}

				return fmt.Errorf("streams are mismatched across source shards: %s vs %s", refshard, shard)
			}()
			if err != nil {
				return nil, err
			}
		}

		if len(tabletStreams) != 0 {
			return nil, fmt.Errorf("streams are mismatched across source shards: %s vs %s", refshard, shard)
		}
	}

	return streams, nil
}

func (sm *StreamMigrator) readSourceStreams(ctx context.Context, cancelMigrate bool) (map[string][]*VReplicationStream, error) {
	var (
		mu      sync.Mutex
		streams = make(map[string][]*VReplicationStream)
	)

	err := sm.ts.ForAllSources(func(source *MigrationSource) error {
		if !cancelMigrate {
			// This flow protects us from the following scenario: When we create streams,
			// we always do it in two phases. We start them off as Stopped, and then
			// update them to Running. If such an operation fails, we may be left with
			// lingering Stopped streams. They should actually be cleaned up by the user.
			// In the current workflow, we stop streams and restart them.
			// Once existing streams are stopped, there will be confusion about which of
			// them can be restarted because they will be no different from the lingering streams.
			// To prevent this confusion, we first check if there are any stopped streams.
			// If so, we request the operator to clean them up, or restart them before going ahead.
			// This allows us to assume that all stopped streams can be safely restarted
			// if we cancel the operation.
			stoppedStreams, err := sm.readTabletStreams(ctx, source.GetPrimary(), nil,
				[]binlogdatapb.VReplicationWorkflowState{binlogdatapb.VReplicationWorkflowState_Stopped}, true)
			if err != nil {
				return err
			}

			// Online DDL migrations' streams are classified below, from the full
			// read: a complete, failed or cancelled migration leaves its stream
			// stopped until the Online DDL executor collects it, and that must
			// not block the switch.
			if len(withoutOnlineDDLStreams(stoppedStreams)) != 0 {
				return fmt.Errorf("cannot migrate until all streams are running: %s: %d", source.GetShard().ShardName(), source.GetPrimary().Alias.Uid)
			}
		}

		tabletStreams, err := sm.readTabletStreams(ctx, source.GetPrimary(), nil, nil, false)
		if err != nil {
			return err
		}

		tabletStreams, err = sm.excludeOnlineDDLStreams(ctx, source, tabletStreams)
		if err != nil {
			return err
		}

		if len(tabletStreams) == 0 {
			// No VReplication is running. So, we have no work to do.
			return nil
		}

		query := "select distinct vrepl_id from _vt.copy_state where vrepl_id in " + VReplicationStreams(tabletStreams).Values()
		p3qr, err := sm.ts.TabletManagerClient().VReplicationExec(ctx, source.GetPrimary().Tablet, query)
		switch {
		case err != nil:
			return err
		case len(p3qr.Rows) != 0:
			return fmt.Errorf("cannot migrate while vreplication streams in source shards are still copying: %s", source.GetShard().ShardName())
		}

		mu.Lock()
		defer mu.Unlock()
		streams[source.GetShard().ShardName()] = tabletStreams
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Validate that streams match across source shards.
	var (
		reference []*VReplicationStream
		refshard  string
		streams2  = make(map[string][]*VReplicationStream)
	)

	for k, v := range streams {
		if reference == nil {
			refshard = k
			reference = v
			continue
		}

		streams2[k] = append([]*VReplicationStream(nil), v...)
	}

	for shard, tabletStreams := range streams2 {
		for _, refStream := range reference {
			err := func() error {
				for i := 0; i < len(tabletStreams); i++ {
					vrs := tabletStreams[i]

					if refStream.Workflow == vrs.Workflow &&
						refStream.BinlogSource.Keyspace == vrs.BinlogSource.Keyspace &&
						refStream.BinlogSource.Shard == vrs.BinlogSource.Shard {
						// Delete the matched item and scan for the next stream.
						tabletStreams = append(tabletStreams[:i], tabletStreams[i+1:]...)
						return nil
					}
				}

				return fmt.Errorf("streams are mismatched across source shards: %s vs %s", refshard, shard)
			}()
			if err != nil {
				return nil, err
			}
		}

		if len(tabletStreams) != 0 {
			return nil, fmt.Errorf("streams are mismatched across source shards: %s vs %s", refshard, shard)
		}
	}

	return streams, nil
}

// withoutOnlineDDLStreams returns the streams that do not belong to an Online DDL migration.
func withoutOnlineDDLStreams(streams []*VReplicationStream) []*VReplicationStream {
	kept := make([]*VReplicationStream, 0, len(streams))
	for _, vrs := range streams {
		if vrs.WorkflowType != binlogdatapb.VReplicationWorkflowType_OnlineDDL {
			kept = append(kept, vrs)
		}
	}
	return kept
}

// excludeOnlineDDLStreams removes the Online DDL migrations' streams from the
// source shard's streams, as they are never migrated to the target shards. Each
// migration is classified once, from its status in the shard's schema_migrations
// table: a complete, failed or cancelled migration leaves its stream stopped
// until the Online DDL executor collects it, so the stream is dropped and
// logged; a migration in any other status is still running on the source
// shard, and resharding under it is refused with an error that names it. Each
// source shard classifies its own rows: a migration that the executor has
// already collected on one shard, but not yet on another, is simply absent from
// the first shard's streams.
func (sm *StreamMigrator) excludeOnlineDDLStreams(ctx context.Context, source *MigrationSource, tabletStreams []*VReplicationStream) ([]*VReplicationStream, error) {
	uuids := make([]string, 0)
	seen := make(map[string]bool)
	for _, vrs := range tabletStreams {
		if vrs.WorkflowType == binlogdatapb.VReplicationWorkflowType_OnlineDDL && !seen[vrs.Workflow] {
			seen[vrs.Workflow] = true
			uuids = append(uuids, vrs.Workflow)
		}
	}
	if len(uuids) == 0 {
		return tabletStreams, nil
	}

	shard := source.GetShard().ShardName()
	migrations, err := sm.readOnlineDDLMigrations(ctx, source.GetPrimary().Tablet, uuids)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to read the status of the Online DDL migrations with vreplication streams on source shard %s", shard)
	}

	kept := make([]*VReplicationStream, 0, len(tabletStreams))
	for _, vrs := range tabletStreams {
		if vrs.WorkflowType != binlogdatapb.VReplicationWorkflowType_OnlineDDL {
			kept = append(kept, vrs)
			continue
		}
		migration, ok := migrations[vrs.Workflow]
		switch {
		case !ok:
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"cannot migrate: vreplication stream %d on source shard %s belongs to Online DDL migration %s, which has no schema_migrations record",
				vrs.ID, shard, vrs.Workflow)
		case migration.pendingTabletFailureRetry():
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"cannot migrate while Online DDL migration %s is failed on source shard %s after a tablet failure and about to be retried: wait for the retry to start, then for it to complete (or cancel it once it runs), and retry",
				vrs.Workflow, shard)
		case migration.isTerminal():
			sm.logger.Infof("Not migrating vreplication stream %d on source shard %s: it belongs to Online DDL migration %s, which is %s, and it is waiting to be collected",
				vrs.ID, shard, vrs.Workflow, migration.status)
		default:
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"cannot migrate while Online DDL migration %s is %s on source shard %s: wait for it to complete, or cancel it, and retry",
				vrs.Workflow, migration.status, shard)
		}
	}
	return kept, nil
}

// onlineDDLMigration is what the stream migrator reads about an Online DDL
// migration from a shard's schema_migrations table.
type onlineDDLMigration struct {
	status        schema.OnlineDDLStatus
	tabletFailure bool
	retries       int64
}

// isTerminal reports whether the migration is done, successfully or not. These
// are the statuses whose artifacts, the vreplication stream among them, the
// Online DDL executor collects.
func (m onlineDDLMigration) isTerminal() bool {
	switch m.status {
	case schema.OnlineDDLStatusComplete, schema.OnlineDDLStatusFailed, schema.OnlineDDLStatusCancelled:
		return true
	}
	return false
}

// pendingTabletFailureRetry reports whether the migration failed because its
// tablet failed and has not been retried yet. The Online DDL executor retries
// such a migration on its next tick (see retryTabletFailureMigrations and
// sqlWhereTabletFailure), so it is about to run again on this shard, and its
// stopped stream must be treated like a running migration's.
func (m onlineDDLMigration) pendingTabletFailureRetry() bool {
	return m.status == schema.OnlineDDLStatusFailed && m.tabletFailure && m.retries == 0
}

// readOnlineDDLMigrations reads the given Online DDL migrations from the
// schema_migrations table on the given tablet, keyed by migration UUID. A
// migration with no record is absent from the result.
func (sm *StreamMigrator) readOnlineDDLMigrations(ctx context.Context, tablet *topodatapb.Tablet, uuids []string) (map[string]onlineDDLMigration, error) {
	sidecarDBName, err := sm.ts.TopoServer().GetSidecarDBName(ctx, tablet.Keyspace)
	if err != nil {
		return nil, err
	}
	query := fmt.Sprintf("select migration_uuid, migration_status, tablet_failure, retries from %s.schema_migrations where migration_uuid in (%s)",
		sqlparser.String(sqlparser.NewIdentifierCS(sidecarDBName)), stringListify(uuids))
	p3qr, err := sm.ts.TabletManagerClient().ExecuteFetchAsDba(ctx, tablet, true, &tabletmanagerdatapb.ExecuteFetchAsDbaRequest{
		Query:   []byte(query),
		MaxRows: uint64(len(uuids)),
	})
	if err != nil {
		return nil, err
	}
	migrations := make(map[string]onlineDDLMigration, len(uuids))
	for _, row := range sqltypes.Proto3ToResult(p3qr).Named().Rows {
		uuid := row.AsString("migration_uuid", "")
		if uuid == "" {
			return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected row in schema_migrations: %v", row)
		}
		migrations[uuid] = onlineDDLMigration{
			status:        schema.OnlineDDLStatus(row.AsString("migration_status", "")),
			tabletFailure: row.AsBool("tablet_failure", false),
			retries:       row.AsInt64("retries", 0),
		}
	}
	return migrations, nil
}

// legacyStopSourceStreams stops the source streams using the legacy VReplicationExec
// method.
// Note: this should be removed along with the vtctl client code / wrangler.
func (sm *StreamMigrator) legacyStopSourceStreams(ctx context.Context) error {
	var (
		mu             sync.Mutex
		stoppedStreams = make(map[string][]*VReplicationStream)
	)

	err := sm.ts.ForAllSources(func(source *MigrationSource) error {
		tabletStreams := sm.streams[source.GetShard().ShardName()]
		if len(tabletStreams) == 0 {
			return nil
		}

		query := "update _vt.vreplication set state='Stopped', message='for cutover' where id in " + VReplicationStreams(tabletStreams).Values()
		_, err := sm.ts.TabletManagerClient().VReplicationExec(ctx, source.GetPrimary().Tablet, query)
		if err != nil {
			return err
		}

		tabletStreams, err = sm.legacyReadTabletStreams(ctx, source.GetPrimary(), "id in "+VReplicationStreams(tabletStreams).Values())
		if err != nil {
			return err
		}

		mu.Lock()
		defer mu.Unlock()
		stoppedStreams[source.GetShard().ShardName()] = tabletStreams

		return nil
	})
	if err != nil {
		return err
	}

	sm.streams = stoppedStreams
	return nil
}

func (sm *StreamMigrator) stopSourceStreams(ctx context.Context) error {
	var (
		mu             sync.Mutex
		stoppedStreams = make(map[string][]*VReplicationStream)
	)

	err := sm.ts.ForAllSources(func(source *MigrationSource) error {
		shard := source.GetShard().ShardName()
		tabletStreams := sm.streams[shard]
		if len(tabletStreams) == 0 {
			return nil
		}

		// For intra-keyspace materialize workflows where the source and target are both
		// the keyspace that is being resharded, we need to wait for those to catchup as
		// well. New writes have already been blocked on the source, but the materialization
		// workflow(s) still need to catchup with writes that happened just before writes
		// were stopped on the source.
		eg, egCtx := errgroup.WithContext(ctx)
		for _, vrs := range tabletStreams {
			if vrs.BinlogSource == nil { // Should never happen
				return fmt.Errorf("no binlog source is defined for workflow %s", vrs.Workflow)
			}
			if vrs.WorkflowType == binlogdatapb.VReplicationWorkflowType_Materialize && vrs.BinlogSource.Keyspace == sm.ts.TargetKeyspaceName() {
				eg.Go(func() error {
					sourceTablet := source.primary.CloneVT()
					if sourceTablet.Shard != vrs.BinlogSource.Shard {
						si, err := sm.ts.TopoServer().GetTabletMapForShard(egCtx, vrs.BinlogSource.GetKeyspace(), vrs.BinlogSource.GetShard())
						if err != nil {
							return err
						}
						for _, tablet := range si {
							if tablet.GetType() == topodatapb.TabletType_PRIMARY {
								sourceTablet = tablet.CloneVT()
								break
							}
						}
					}
					if sourceTablet == nil {
						return fmt.Errorf("no primary tablet found for materialization workflow %s and its stream from the binary log source %s/%s",
							vrs.Workflow, vrs.BinlogSource.GetKeyspace(), vrs.BinlogSource.GetShard())
					}
					pos, err := sm.ts.TabletManagerClient().PrimaryPosition(egCtx, sourceTablet)
					if err != nil {
						return err
					}
					sm.ts.Logger().Infof("Waiting for intra-keyspace materialization workflow %s on %v/%v to reach position %v for stream source from %s/%s, starting from position %s on tablet %s",
						vrs.Workflow, source.primary.Keyspace, source.primary.Shard, pos, vrs.BinlogSource.Keyspace, vrs.BinlogSource.Shard, vrs.Position, topoproto.TabletAliasString(source.primary.Alias))
					if err := sm.ts.TabletManagerClient().VReplicationWaitForPos(egCtx, source.primary.Tablet, vrs.ID, pos); err != nil {
						return err
					}
					return nil
				})
			}
		}
		if err := eg.Wait(); err != nil {
			var xtra string
			if errors.Is(err, context.DeadlineExceeded) {
				xtra = " (increase the --timeout value if needed)"
			}
			return vterrors.Errorf(vtrpcpb.Code_CANCELED, "error waiting for intra-keyspace materialization workflow %s to catch up%s: %v",
				tabletStreams[0].Workflow, xtra, err)
		}

		query := "update _vt.vreplication set state='Stopped', message='for cutover' where id in " + VReplicationStreams(tabletStreams).Values()
		_, err := sm.ts.TabletManagerClient().VReplicationExec(ctx, source.GetPrimary().Tablet, query)
		if err != nil {
			return err
		}

		tabletStreams, err = sm.readTabletStreams(ctx, source.GetPrimary(), VReplicationStreams(tabletStreams).IDs(), nil, false)
		if err != nil {
			return err
		}

		mu.Lock()
		defer mu.Unlock()
		stoppedStreams[source.GetShard().ShardName()] = tabletStreams

		return nil
	})
	if err != nil {
		return err
	}

	sm.streams = stoppedStreams
	return nil
}

func (sm *StreamMigrator) syncSourceStreams(ctx context.Context) (map[string]replication.Position, error) {
	stopPositions := make(map[string]replication.Position)

	for _, tabletStreams := range sm.streams {
		for _, vrs := range tabletStreams {
			key := fmt.Sprintf("%s:%s", vrs.BinlogSource.Keyspace, vrs.BinlogSource.Shard)
			if pos, ok := stopPositions[key]; !ok || vrs.Position.AtLeast(pos) {
				sm.ts.Logger().Infof("syncSourceStreams setting stopPositions +%s %+v %d", key, vrs.Position, vrs.ID)
				stopPositions[key] = vrs.Position
			}
		}
	}

	var (
		wg        sync.WaitGroup
		allErrors concurrency.AllErrorRecorder
	)

	for shard, tabletStreams := range sm.streams {
		for _, vrs := range tabletStreams {
			key := fmt.Sprintf("%s:%s", vrs.BinlogSource.Keyspace, vrs.BinlogSource.Shard)
			pos := stopPositions[key]
			sm.ts.Logger().Infof("syncSourceStreams before go func +%s %+v %d", key, pos, vrs.ID)

			if vrs.Position.Equal(pos) {
				continue
			}

			wg.Add(1)
			go func(vrs *VReplicationStream, shard string, pos replication.Position) {
				defer wg.Done()
				sm.ts.Logger().Infof("syncSourceStreams beginning of go func %s %s %+v %d", shard, vrs.BinlogSource.Shard, pos, vrs.ID)

				si, err := sm.ts.TopoServer().GetShard(ctx, sm.ts.SourceKeyspaceName(), shard)
				if err != nil {
					allErrors.RecordError(err)
					return
				}

				primary, err := sm.ts.TopoServer().GetTablet(ctx, si.PrimaryAlias)
				if err != nil {
					allErrors.RecordError(err)
					return
				}
				comment := ""
				if vrs.WorkflowType == binlogdatapb.VReplicationWorkflowType_Materialize && vrs.BinlogSource.Keyspace == sm.ts.TargetKeyspaceName() {
					// For intra-keyspace materializations in a keyspace that's being
					// resharded, we don't have serving tablets on the workflow's current
					// target side. So we instruct the VReplication engine and controller
					// on the target tablets to include non-serving tablets in their
					// search for source tablets to stream from as we migrate and setup
					// these intra-keyspace materializations on the current target side
					// that we're preparing to switch traffic to.
					comment = fmt.Sprintf("/*vt+ %s=1 */ ", vreplication.IncludeNonServingTabletsCommentDirective)
				}
				query := fmt.Sprintf("update %s_vt.vreplication set state='Running', stop_pos=%s, message='synchronizing for cutover' where id=%d",
					comment, encodeString(replication.EncodePosition(pos)), vrs.ID)
				if _, err := sm.ts.TabletManagerClient().VReplicationExec(ctx, primary.Tablet, query); err != nil {
					allErrors.RecordError(err)
					return
				}

				sm.ts.Logger().Infof("Waiting for keyspace:shard: %v:%v, position %v", sm.ts.SourceKeyspaceName(), shard, pos)
				if err := sm.ts.TabletManagerClient().VReplicationWaitForPos(ctx, primary.Tablet, vrs.ID, replication.EncodePosition(pos)); err != nil {
					allErrors.RecordError(err)
					return
				}

				sm.ts.Logger().Infof("Position for keyspace:shard: %v:%v reached", sm.ts.SourceKeyspaceName(), shard)
			}(vrs, shard, pos)
		}
	}

	wg.Wait()

	return stopPositions, allErrors.AggrError(vterrors.Aggregate)
}

// legacyVerifyStreamPositions verifies the stream positions using the legacy
// VReplicationExec method.
// Note: this should be removed along with the vtctl client code / wrangler.
func (sm *StreamMigrator) legacyVerifyStreamPositions(ctx context.Context, stopPositions map[string]replication.Position) ([]string, error) {
	var (
		mu             sync.Mutex
		stoppedStreams = make(map[string][]*VReplicationStream)
	)

	err := sm.ts.ForAllSources(func(source *MigrationSource) error {
		tabletStreams := sm.streams[source.GetShard().ShardName()]
		if len(tabletStreams) == 0 {
			return nil
		}

		tabletStreams, err := sm.legacyReadTabletStreams(ctx, source.GetPrimary(), "id in "+VReplicationStreams(tabletStreams).Values())
		if err != nil {
			return err
		}

		mu.Lock()
		defer mu.Unlock()
		stoppedStreams[source.GetShard().ShardName()] = tabletStreams

		return nil
	})
	if err != nil {
		return nil, err
	}

	// This is not really required because it's not used later.
	// But we keep it up-to-date for good measure.
	sm.streams = stoppedStreams

	var (
		oneSet    []*VReplicationStream
		allErrors concurrency.AllErrorRecorder
	)

	for _, tabletStreams := range stoppedStreams {
		if oneSet == nil {
			oneSet = tabletStreams
		}

		for _, vrs := range tabletStreams {
			key := fmt.Sprintf("%s:%s", vrs.BinlogSource.Keyspace, vrs.BinlogSource.Shard)
			if pos := stopPositions[key]; !vrs.Position.Equal(pos) {
				allErrors.RecordError(fmt.Errorf("%s: stream %d position: %s does not match %s", key, vrs.ID, replication.EncodePosition(vrs.Position), replication.EncodePosition(pos)))
			}
		}
	}

	if allErrors.HasErrors() {
		return nil, allErrors.AggrError(vterrors.Aggregate)
	}

	sm.templates, err = sm.templatize(ctx, oneSet)
	if err != nil {
		// Unreachable: we've already templatized this before.
		return nil, err
	}

	return VReplicationStreams(sm.templates).Workflows(), allErrors.AggrError(vterrors.Aggregate)
}

func (sm *StreamMigrator) verifyStreamPositions(ctx context.Context, stopPositions map[string]replication.Position) ([]string, error) {
	var (
		mu             sync.Mutex
		stoppedStreams = make(map[string][]*VReplicationStream)
	)

	err := sm.ts.ForAllSources(func(source *MigrationSource) error {
		tabletStreams := sm.streams[source.GetShard().ShardName()]
		if len(tabletStreams) == 0 {
			return nil
		}

		tabletStreams, err := sm.readTabletStreams(ctx, source.GetPrimary(), VReplicationStreams(tabletStreams).IDs(), nil, false)
		if err != nil {
			return err
		}

		mu.Lock()
		defer mu.Unlock()
		stoppedStreams[source.GetShard().ShardName()] = tabletStreams

		return nil
	})
	if err != nil {
		return nil, err
	}

	// This is not really required because it's not used later.
	// But we keep it up-to-date for good measure.
	sm.streams = stoppedStreams

	var (
		oneSet    []*VReplicationStream
		allErrors concurrency.AllErrorRecorder
	)

	for _, tabletStreams := range stoppedStreams {
		if oneSet == nil {
			oneSet = tabletStreams
		}

		for _, vrs := range tabletStreams {
			key := fmt.Sprintf("%s:%s", vrs.BinlogSource.Keyspace, vrs.BinlogSource.Shard)
			if pos := stopPositions[key]; !vrs.Position.Equal(pos) {
				allErrors.RecordError(fmt.Errorf("%s: stream %d position: %s does not match %s", key, vrs.ID, replication.EncodePosition(vrs.Position), replication.EncodePosition(pos)))
			}
		}
	}

	if allErrors.HasErrors() {
		return nil, allErrors.AggrError(vterrors.Aggregate)
	}

	sm.templates, err = sm.templatize(ctx, oneSet)
	if err != nil {
		// Unreachable: we've already templatized this before.
		return nil, err
	}

	return VReplicationStreams(sm.templates).Workflows(), allErrors.AggrError(vterrors.Aggregate)
}

/* target streams */

func (sm *StreamMigrator) createTargetStreams(ctx context.Context, tmpl []*VReplicationStream) error {
	if len(tmpl) == 0 {
		return nil
	}

	return sm.ts.ForAllTargets(func(target *MigrationTarget) error {
		ig := vreplication.NewInsertGenerator(binlogdatapb.VReplicationWorkflowState_Stopped, target.GetPrimary().DbName())
		tabletStreams := VReplicationStreams(tmpl).Copy().ToSlice()
		var err error

		keyRange := key.KeyRangeString(target.GetShard().GetKeyRange())
		addStreamRow := func(vrs *VReplicationStream) {
			for _, rule := range vrs.BinlogSource.Filter.Rules {
				// The filter can contain user defined schema text, such as
				// table names, so it is never interpreted as a template: only
				// the placeholder that templatizeRule put in is substituted.
				rule.Filter = strings.ReplaceAll(rule.Filter, keyRangePlaceholder, keyRange)
			}

			ig.AddRow(vrs.Workflow, vrs.BinlogSource, replication.EncodePosition(vrs.Position), "", "",
				vrs.WorkflowType, vrs.WorkflowSubType, vrs.DeferSecondaryKeys, "")
		}

		var intraKeyspaceStreams map[string]bool

		for _, vrs := range tabletStreams {
			// If we have an intra-keyspace materialization workflow, we need to
			// create the streams from each target shard to each target shard
			// rather than simply copying the streams from the source shards.
			if vrs.WorkflowType == binlogdatapb.VReplicationWorkflowType_Materialize && vrs.BinlogSource.Keyspace == sm.ts.TargetKeyspaceName() {
				if intraKeyspaceStreams == nil {
					intraKeyspaceStreams = make(map[string]bool)
				}
				targets := maps.Values(sm.ts.Targets())
				sort.Slice(targets, func(i, j int) bool {
					return key.KeyRangeLess(targets[i].GetShard().GetKeyRange(), targets[j].GetShard().GetKeyRange())
				})
				for _, st := range targets {
					stream := *vrs // Copy
					stream.BinlogSource.Shard = st.GetShard().ShardName()
					key := fmt.Sprintf("%s:%s/%s:%s/%s", stream.Workflow, target.si.Keyspace(), target.GetShard().ShardName(), st.GetShard().Keyspace(), st.GetShard().ShardName())
					if intraKeyspaceStreams[key] {
						continue // We've already created the stream.
					}
					pos, err := sm.ts.TabletManagerClient().PrimaryPosition(ctx, st.primary.Tablet)
					if err != nil {
						return err
					}
					sm.ts.Logger().Infof("Setting position for intra-keyspace materialization workflow %s on %v/%v to %v on tablet %s",
						stream.Workflow, st.primary.Keyspace, st.primary.Shard, pos, topoproto.TabletAliasString(st.primary.Alias))
					stream.Position, err = binlogplayer.DecodePosition(pos)
					if err != nil {
						return err
					}
					intraKeyspaceStreams[key] = true
					addStreamRow(&stream)
				}
				continue
			}
			addStreamRow(vrs)
		}

		_, err = sm.ts.VReplicationExec(ctx, target.GetPrimary().GetAlias(), ig.String())
		return err
	})
}

func (sm *StreamMigrator) deleteTargetStreams(ctx context.Context) error {
	if len(sm.workflows) == 0 {
		return nil
	}

	workflows := stringListify(sm.workflows)
	err := sm.ts.ForAllTargets(func(target *MigrationTarget) error {
		query := fmt.Sprintf("delete from _vt.vreplication where db_name=%s and workflow in (%s)", encodeString(target.GetPrimary().DbName()), workflows)
		_, err := sm.ts.VReplicationExec(ctx, target.GetPrimary().Alias, query)
		return err
	})
	if err != nil {
		sm.logger.Warningf("Could not delete migrated streams: %v", err)
	}

	return err
}

/* templatizing */

func (sm *StreamMigrator) templatize(ctx context.Context, tabletStreams []*VReplicationStream) ([]*VReplicationStream, error) {
	var shardedStreams []*VReplicationStream

	tabletStreams = VReplicationStreams(tabletStreams).Copy().ToSlice()
	for _, vrs := range tabletStreams {
		streamType := StreamTypeUnknown

		for _, rule := range vrs.BinlogSource.Filter.Rules {
			typ, err := sm.templatizeRule(ctx, vrs.BinlogSource, rule)
			if err != nil {
				return nil, err
			}

			switch typ {
			case StreamTypeSharded:
				if streamType == StreamTypeReference {
					return nil, fmt.Errorf("cannot migrate streams with a mix of reference and sharded tables: %v", vrs.BinlogSource)
				}
				streamType = StreamTypeSharded
			case StreamTypeReference:
				if streamType == StreamTypeSharded {
					return nil, fmt.Errorf("cannot migrate streams with a mix of reference and sharded tables: %v", vrs.BinlogSource)
				}
				streamType = StreamTypeReference
			}
		}

		if streamType == StreamTypeSharded {
			shardedStreams = append(shardedStreams, vrs)
		}
	}

	return shardedStreams, nil
}

// templatizeRule replaces keyrange values with keyRangePlaceholder, which
// createTargetStreams then substitutes with each target shard's key range.
func (sm *StreamMigrator) templatizeRule(ctx context.Context, bls *binlogdatapb.BinlogSource, rule *binlogdatapb.Rule) (StreamType, error) {
	vtable, ok := sm.ts.SourceKeyspaceSchema().Tables[rule.Match]
	if !ok && !schema.IsInternalOperationTableName(rule.Match) {
		return StreamTypeUnknown, fmt.Errorf("table %v not found in vschema", rule.Match)
	}

	if vtable != nil && vtable.Type == vindexes.TypeReference {
		return StreamTypeReference, nil
	}

	switch {
	case rule.Filter == "":
		return StreamTypeUnknown, fmt.Errorf("rule %v does not have a select expression in vreplication", rule)
	case key.IsValidKeyRange(rule.Filter):
		rule.Filter = keyRangePlaceholder
		return StreamTypeSharded, nil
	case rule.Filter == vreplication.ExcludeStr:
		return StreamTypeUnknown, fmt.Errorf("unexpected rule in vreplication: %v", rule)
	default:
		if err := sm.templatizeKeyRange(ctx, bls, rule); err != nil {
			return StreamTypeUnknown, err
		}

		return StreamTypeSharded, nil
	}
}

func (sm *StreamMigrator) templatizeKeyRange(ctx context.Context, bls *binlogdatapb.BinlogSource, rule *binlogdatapb.Rule) error {
	statement, err := sm.parser.Parse(rule.Filter)
	if err != nil {
		return err
	}

	sel, ok := statement.(*sqlparser.Select)
	if !ok {
		return fmt.Errorf("unexpected query: %v", rule.Filter)
	}

	var expr sqlparser.Expr
	if sel.Where != nil {
		expr = sel.Where.Expr
	}

	exprs := sqlparser.SplitAndExpression(nil, expr)
	for _, subexpr := range exprs {
		funcExpr, ok := subexpr.(*sqlparser.FuncExpr)
		if !ok || !funcExpr.Name.EqualString("in_keyrange") {
			continue
		}

		// in_keyrange takes either just the key range, or all of the vindex
		// columns followed by the vindex and the key range, the same forms
		// that VStreamer accepts. The key range is always the last argument.
		var krExpr sqlparser.Expr
		switch n := len(funcExpr.Exprs); {
		case n == 1:
			krExpr = funcExpr.Exprs[0]
		case n >= 3:
			krExpr = funcExpr.Exprs[n-1]
		default:
			return fmt.Errorf("unexpected in_keyrange parameters: %v", sqlparser.String(funcExpr))
		}

		val, ok := krExpr.(*sqlparser.Literal)
		if !ok {
			return fmt.Errorf("unexpected in_keyrange parameters: %v", sqlparser.String(funcExpr))
		}

		val.Val = keyRangePlaceholder
		return setTemplatizedFilter(rule, statement)
	}

	// There was no in_keyrange expression. Create a new one.
	vtable := sm.ts.SourceKeyspaceSchema().Tables[rule.Match]
	cv := vtable.ColumnVindexes[0]
	args := make([]sqlparser.Expr, 0, len(cv.Columns)+2)
	for _, col := range cv.Columns {
		// The filter runs against the source table, whose column can have
		// a different name than the target table's vindex column.
		colName, err := matchColInSelect(col, sel)
		if err != nil {
			return err
		}
		args = append(args, &sqlparser.ColName{Name: colName.Name})
	}
	vindexName, err := sm.inKeyrangeVindexName(ctx, bls, vtable, cv)
	if err != nil {
		return err
	}
	args = append(args, sqlparser.NewStrLiteral(vindexName), sqlparser.NewStrLiteral(keyRangePlaceholder))
	sel.AddWhere(sqlparser.NewFuncExpr("in_keyrange", args...))
	return setTemplatizedFilter(rule, statement)
}

// inKeyrangeVindexName returns the name by which the source VStreamer of the
// stream with binlog source bls finds the vindex cv of table vtable.
func (sm *StreamMigrator) inKeyrangeVindexName(ctx context.Context, bls *binlogdatapb.BinlogSource, vtable *vindexes.BaseTable, cv *vindexes.ColumnVindex) (string, error) {
	// Name the vindex by its keyspace qualified name, as the materializer
	// does for the forward streams, so that VStreamer builds it with its
	// params. A vindex built from its type alone has no params.
	if bls.ExternalCluster == "" {
		return fmt.Sprintf("%s.%s", vtable.Keyspace.Name, cv.Name), nil
	}
	// A stream from an external cluster only sees that cluster's vschema,
	// where this keyspace's qualified name may not resolve. A single-column
	// vindex without params keeps the type name used before, for
	// compatibility. VStreamer first looks that name up as a vindex name in
	// the external vschema, so it can be ambiguous or resolve to another
	// vindex there, and only creates the vindex from its type if no vindex
	// has that name. Any other vindex cannot be created from its type, so it
	// is expected in the external keyspace under the same name, as the
	// materializer expects.
	if len(cv.Columns) == 1 {
		vschema, err := sm.ts.TopoServer().GetVSchema(ctx, vtable.Keyspace.Name)
		if err != nil {
			return "", vterrors.Wrapf(err, "failed to get the vschema for keyspace %s", vtable.Keyspace.Name)
		}
		if len(vschema.GetVindexes()[cv.Name].GetParams()) == 0 {
			return cv.Type, nil
		}
	}
	return fmt.Sprintf("%s.%s", bls.Keyspace, cv.Name), nil
}

// setTemplatizedFilter sets rule's filter to statement, into which exactly one
// keyRangePlaceholder was put. The filter can contain user defined schema
// text, such as table names, so it is refused if its final text has any "{{"
// besides the placeholder's: only the placeholder may be substituted. The
// final text is checked because formatting can turn an escaped "\{\{" in a
// string into "{{".
func setTemplatizedFilter(rule *binlogdatapb.Rule, statement sqlparser.Statement) error {
	filter := sqlparser.String(statement)
	if strings.Count(filter, "{{") != 1 {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"cannot migrate queries that contain '{{' in their string: %s", rule.Filter)
	}
	rule.Filter = filter
	return nil
}

/* misc */

func (sm *StreamMigrator) blsIsReference(bls *binlogdatapb.BinlogSource) (bool, error) {
	streamType := StreamTypeUnknown
	for _, rule := range bls.Filter.Rules {
		typ, err := sm.identifyRuleType(rule)
		if err != nil {
			return false, err
		}

		switch typ {
		case StreamTypeSharded:
			if streamType == StreamTypeReference {
				return false, fmt.Errorf("cannot reshard streams with a mix of reference and sharded tables: %v", bls)
			}

			streamType = StreamTypeSharded
		case StreamTypeReference:
			if streamType == StreamTypeSharded {
				return false, fmt.Errorf("cannot reshard streams with a mix of reference and sharded tables: %v", bls)
			}

			streamType = StreamTypeReference
		}
	}

	return streamType == StreamTypeReference, nil
}

func (sm *StreamMigrator) identifyRuleType(rule *binlogdatapb.Rule) (StreamType, error) {
	vtable, ok := sm.ts.SourceKeyspaceSchema().Tables[rule.Match]
	if !ok && !schema.IsInternalOperationTableName(rule.Match) {
		return 0, fmt.Errorf("table %v not found in vschema", rule.Match)
	}

	if vtable != nil && vtable.Type == vindexes.TypeReference {
		return StreamTypeReference, nil
	}

	// In this case, 'sharded' means that it's not a reference
	// table. We don't care about any other subtleties.
	return StreamTypeSharded, nil
}

func stringListify(ss []string) string {
	var buf strings.Builder

	prefix := ""
	for _, s := range ss {
		fmt.Fprintf(&buf, "%s%s", prefix, encodeString(s))
		prefix = ", "
	}

	return buf.String()
}
