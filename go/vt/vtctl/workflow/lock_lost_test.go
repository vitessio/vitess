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

package workflow

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/ptr"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// loseKeyspaceLocks makes every keyspace lock report that it was lost, as an
// expired etcd lease does: the lock's Check fails from now on.
func loseKeyspaceLocks(factory *memorytopo.Factory) {
	factory.AddOperationError(memorytopo.CheckLock, "^keyspaces/",
		errors.New("lock lease expired"))
}

// newLockLostTestEnv returns a test env with one MoveTables workflow, wf1,
// that moves table t1 from the sourceks keyspace to the targetks keyspace.
func newLockLostTestEnv(t *testing.T, ctx context.Context, sourceKs, targetKs *testKeyspace) *testEnv {
	t.Helper()
	env := newTestEnv(t, ctx, defaultCellName, sourceKs, targetKs)
	t.Cleanup(env.close)
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		"t1": {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   "t1",
				Schema: "CREATE TABLE t1 (id BIGINT, PRIMARY KEY (id))",
			}},
		},
	}
	return env
}

// TestMoveTablesSwitchReadsStopsWhenKeyspaceLockIsLost confirms that switching
// a MoveTables workflow's read traffic does not change the routing rules once
// its keyspace locks are lost, as the shard (Reshard) path already refuses to.
func TestMoveTablesSwitchReadsStopsWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKs.KeyspaceName, &queryResult{
		query:  "/select vrepl_id, table_name, lastpk from _vt.copy_state.*",
		result: &querypb.QueryResult{},
	})
	for range targetKs.ShardNames { // One journal read per stream.
		env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
			query:  "/select val from _vt.resharding_journal.*",
			result: &querypb.QueryResult{},
		})
	}
	rrBefore, err := env.ts.GetRoutingRules(ctx)
	require.NoError(t, err)

	loseKeyspaceLocks(env.topoFactory)
	_, err = env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:    targetKs.KeyspaceName,
		Workflow:    "wf1",
		Direction:   int32(DirectionForward),
		TabletTypes: roTabletTypes,
	})

	rrAfter, rrErr := env.ts.GetRoutingRules(ctx)
	require.NoError(t, rrErr)
	assert.Equal(t, rrBefore.String(), rrAfter.String(),
		"the routing rules changed after the keyspace locks were lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesCompleteKeepsSourceTablesWhenKeyspaceLockIsLost confirms that
// completing a MoveTables workflow does not drop the source tables once its
// keyspace locks are lost.
func TestMoveTablesCompleteKeepsSourceTablesWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	env.tmc.frozen.Store(true)
	var dropped atomic.Bool
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
		query:  "drop table `vt_sourceks`.`t1`",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(_ context.Context, _ *topodatapb.Tablet, _ string) {
			dropped.Store(true)
		},
	})
	env.updateTableRoutingRules(t, ctx, nil, []string{"t1"},
		sourceKs.KeyspaceName, targetKs.KeyspaceName, targetKs.KeyspaceName)

	loseKeyspaceLocks(env.topoFactory)
	_, err := env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
		TargetKeyspace: targetKs.KeyspaceName,
		Workflow:       "wf1",
	})

	assert.False(t, dropped.Load(), "the source table was dropped after the keyspace locks were lost: %v", err)
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesCancelKeepsTargetTablesWhenKeyspaceLockIsLost confirms that
// cancelling a MoveTables workflow does not drop the target tables once its
// keyspace locks are lost.
func TestMoveTablesCancelKeepsTargetTablesWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	var dropped atomic.Bool
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKs.KeyspaceName, &queryResult{
		query:  "drop table `vt_targetks`.`t1`",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(_ context.Context, _ *topodatapb.Tablet, _ string) {
			dropped.Store(true)
		},
	})

	loseKeyspaceLocks(env.topoFactory)
	_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKs.KeyspaceName,
		Workflow: "wf1",
	})

	assert.False(t, dropped.Load(), "the target table was dropped after the keyspace locks were lost: %v", err)
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesCancelKeepsRoutingRulesWhenKeyspaceLockIsLost confirms that
// cancelling a MoveTables workflow with --keep-data does not delete the
// routing rules once its keyspace locks are lost.
func TestMoveTablesCancelKeepsRoutingRulesWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	// The routing rules that MoveTables create leaves in place: all traffic
	// still goes to the source keyspace.
	env.updateTableRoutingRules(t, ctx, nil, []string{"t1"},
		sourceKs.KeyspaceName, targetKs.KeyspaceName, sourceKs.KeyspaceName)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
		query:  "delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'",
		result: &querypb.QueryResult{},
	})
	rrBefore, err := env.ts.GetRoutingRules(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, rrBefore.Rules)

	loseKeyspaceLocks(env.topoFactory)
	_, err = env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKs.KeyspaceName,
		Workflow: "wf1",
		KeepData: ptr.Of(true),
	})

	rrAfter, rrErr := env.ts.GetRoutingRules(ctx)
	require.NoError(t, rrErr)
	assert.Equal(t, rrBefore.String(), rrAfter.String(),
		"the routing rules changed after the keyspace locks were lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesMirrorTrafficStopsWhenKeyspaceLockIsLost confirms that
// mirroring a MoveTables workflow's traffic does not change the mirror rules
// once its keyspace lock is lost.
func TestMoveTablesMirrorTrafficStopsWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	mrBefore, err := env.ts.GetMirrorRules(ctx)
	require.NoError(t, err)

	loseKeyspaceLocks(env.topoFactory)
	_, err = env.ws.WorkflowMirrorTraffic(ctx, &vtctldatapb.WorkflowMirrorTrafficRequest{
		Keyspace:    targetKs.KeyspaceName,
		Workflow:    "wf1",
		TabletTypes: roTabletTypes,
		Percent:     50,
	})

	mrAfter, mrErr := env.ts.GetMirrorRules(ctx)
	require.NoError(t, mrErr)
	assert.Equal(t, mrBefore.String(), mrAfter.String(),
		"the mirror rules changed after the keyspace lock was lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestCancelMigrationStopsWhenKeyspaceLockIsLost confirms that rolling back a
// failed write switch does not restart the forward streams or delete the
// reverse ones once its keyspace locks are lost: another vtctld may have
// taken them and switched the traffic in the meantime.
func TestCancelMigrationStopsWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)
	sm, err := BuildStreamMigrator(ctx, ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	env.tmc.expectVRQuery(startingTargetTabletUID,
		"update _vt.vreplication set state='Running', message='' where db_name='vt_targetks' and workflow='wf1'",
		&sqltypes.Result{})
	env.tmc.expectVRQuery(startingSourceTabletUID,
		"delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'",
		&sqltypes.Result{})
	ctx, _, err = env.ts.LockKeyspace(ctx, targetKs.KeyspaceName, "test")
	require.NoError(t, err)
	ctx, _, err = env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
	require.NoError(t, err)

	loseKeyspaceLocks(env.topoFactory)
	err = ts.cancelMigration(ctx, sm)

	assert.Len(t, env.tmc.vrQueries[startingTargetTabletUID], 1, "the forward streams were restarted after the keyspace locks were lost")
	assert.Len(t, env.tmc.vrQueries[startingSourceTabletUID], 1, "the reverse streams were deleted after the keyspace locks were lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesCreateSkipsCleanupWhenKeyspaceLockIsLost confirms that a
// failed MoveTables create does not delete the workflow's streams once its
// target keyspace lock is lost: another vtctld may have taken it and be
// working on the workflow.
func TestMoveTablesCreateSkipsCleanupWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	ms := &vtctldatapb.MaterializeSettings{
		Workflow:       "workflow",
		SourceKeyspace: "sourceks",
		TargetKeyspace: "targetks",
		TableSettings: []*vtctldatapb.TableMaterializeSettings{{
			TargetTable:      "t1",
			SourceExpression: "select * from t1",
		}},
	}
	env := newTestMaterializerEnv(t, ctx, ms, []string{"-"}, []string{"-"})
	defer env.close()
	err := env.ws.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name: ms.TargetKeyspace,
		Keyspace: &vschemapb.Keyspace{
			Sharded:  true,
			Vindexes: map[string]*vschemapb.Vindex{"hash": {Type: "hash"}},
			Tables: map[string]*vschemapb.Table{
				"t1": {ColumnVindexes: []*vschemapb.ColumnVindex{{Name: "hash", Column: "id"}}},
			},
		},
	})
	require.NoError(t, err)
	env.tmc.expectFetchAsAllPrivsQuery(startingTargetTabletUID, getNonEmptyTable, &sqltypes.Result{})
	env.tmc.expectVRQuery(startingSourceTabletUID,
		fmt.Sprintf(sqlDeleteWorkflow, encodeString("vt_sourceks"), encodeString(ReverseWorkflowName(ms.Workflow))),
		&sqltypes.Result{})
	env.tmc.expectVRQuery(startingTargetTabletUID,
		fmt.Sprintf(sqlDeleteWorkflow, encodeString("vt_targetks"), encodeString(ms.Workflow)),
		&sqltypes.Result{})
	// The first read finds the streams that the create made. The second one
	// fails, which makes the create clean up, after the lock is lost.
	var reads atomic.Int32
	env.tmc.readVReplicationWorkflow = func(_ context.Context, _ *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
		if reads.Add(1) == 1 {
			return &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
				Workflow:     req.Workflow,
				WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
				Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{{
					Id: 1,
					Bls: &binlogdatapb.BinlogSource{
						Keyspace: ms.SourceKeyspace,
						Shard:    "-",
						Filter: &binlogdatapb.Filter{
							Rules: []*binlogdatapb.Rule{{Match: "t1", Filter: "select * from t1"}},
						},
					},
				}},
			}, nil
		}
		loseKeyspaceLocks(env.topoFactory)
		return nil, errors.New("read vreplication failed")
	}

	_, err = env.ws.MoveTablesCreate(ctx, &vtctldatapb.MoveTablesCreateRequest{
		Workflow:       ms.Workflow,
		SourceKeyspace: ms.SourceKeyspace,
		TargetKeyspace: ms.TargetKeyspace,
		IncludeTables:  []string{"t1"},
	})

	assert.Len(t, env.tmc.vrQueries[startingSourceTabletUID], 1, "the reverse streams were deleted after the keyspace lock was lost")
	assert.Len(t, env.tmc.vrQueries[startingTargetTabletUID], 1, "the streams were deleted after the keyspace lock was lost")
	require.ErrorContains(t, err, "lock was lost")
}
