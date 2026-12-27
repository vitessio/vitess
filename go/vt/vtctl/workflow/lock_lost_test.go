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
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/ptr"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/textutil"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topotools"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	logutilpb "vitess.io/vitess/go/vt/proto/logutil"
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

// loseKeyspaceLock makes the lock on the given keyspace alone report that it
// was lost.
func loseKeyspaceLock(factory *memorytopo.Factory, keyspace string) {
	factory.AddOperationError(memorytopo.CheckLock, "^keyspaces/"+keyspace+"(/|$)",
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

// newReshardLockLostTestEnv returns a test env with one Reshard workflow,
// wf1, that splits shard 0 of the ks keyspace into shards -80 and 80-.
func newReshardLockLostTestEnv(t *testing.T, ctx context.Context) *testEnv {
	t.Helper()
	sourceKs := &testKeyspace{KeyspaceName: "ks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "ks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	env.tmc.schema["ks.t1"] = env.tmc.schema["t1"]
	req := &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{Workflow: "wf1"}
	env.tmc.expectReadVReplicationWorkflowRequest(startingSourceTabletUID, &readVReplicationWorkflowRequestResponse{
		req: req,
		res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{},
	})
	for i := range targetKs.ShardNames {
		env.tmc.expectReadVReplicationWorkflowRequest(uint32(startingTargetTabletUID+i*tabletUIDStep), &readVReplicationWorkflowRequestResponse{
			req: req,
			res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
				Workflow:     "wf1",
				WorkflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
				Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{{
					Id: 1,
					Bls: &binlogdatapb.BinlogSource{
						Keyspace: sourceKs.KeyspaceName,
						Shard:    "0",
						Filter: &binlogdatapb.Filter{
							Rules: []*binlogdatapb.Rule{{Match: "t1", Filter: "-80"}},
						},
					},
				}},
			},
		})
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

	// Lost while the workflow is checked to have completed.
	loseKeyspaceLocksOn(env, "ReadVReplicationWorkflow")
	_, err := env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
		TargetKeyspace: targetKs.KeyspaceName,
		Workflow:       "wf1",
	})

	assert.False(t, dropped.Load(), "the source table was dropped after the keyspace locks were lost: %v", err)
	require.ErrorContains(t, err, "lock was lost")
}

// loseKeyspaceLocksOn makes the keyspace locks get lost during the first call
// of the given tablet RPC made while the target keyspace is locked, so the
// operation stalls part way through as in the issue: the RPC itself still
// succeeds.
func loseKeyspaceLocksOn(env *testEnv, rpc string) {
	env.tmc.rpcHook = func(ctx context.Context, name string) {
		if name == rpc && topo.CheckKeyspaceLocked(ctx, env.targetKeyspace.KeyspaceName) == nil {
			loseKeyspaceLocks(env.topoFactory)
		}
	}
}

// TestMoveTablesCancelKeepsTargetTablesWhenKeyspaceLockIsLost confirms that
// cancelling a MoveTables workflow does not drop the target tables once its
// keyspace locks are lost while the workflow is being stopped.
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

	loseKeyspaceLocksOn(env, "UpdateVReplicationWorkflow")
	_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKs.KeyspaceName,
		Workflow: "wf1",
	})

	assert.False(t, dropped.Load(), "the target table was dropped after the keyspace locks were lost: %v", err)
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesCancelKeepsRoutingRulesWhenKeyspaceLockIsLost confirms that
// cancelling a MoveTables workflow with --keep-data does not delete the
// reverse streams or the routing rules once its keyspace locks are lost
// while the workflow is being stopped.
func TestMoveTablesCancelKeepsRoutingRulesWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	// The routing rules that MoveTables create leaves in place: all traffic
	// still goes to the source keyspace.
	env.updateTableRoutingRules(t, ctx, nil, []string{"t1"},
		sourceKs.KeyspaceName, targetKs.KeyspaceName, sourceKs.KeyspaceName)
	var reverseDeleted atomic.Bool
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
		query:  "delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			reverseDeleted.Store(true)
		},
	})
	rrBefore, err := env.ts.GetRoutingRules(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, rrBefore.Rules)

	loseKeyspaceLocksOn(env, "UpdateVReplicationWorkflow")
	_, err = env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKs.KeyspaceName,
		Workflow: "wf1",
		KeepData: ptr.Of(true),
	})

	assert.False(t, reverseDeleted.Load(), "the reverse streams were deleted after the keyspace locks were lost")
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
	// A partial MoveTables leaves the denied tables alone, so the first check
	// is the only one before the streams are deleted.
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial=%t", partial), func(t *testing.T) {
			testMoveTablesCreateSkipsCleanupWhenKeyspaceLockIsLost(t, partial)
		})
	}
}

func testMoveTablesCreateSkipsCleanupWhenKeyspaceLockIsLost(t *testing.T, partial bool) {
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

	var sourceShards []string
	if partial {
		sourceShards = []string{"-"}
	}
	_, err = env.ws.MoveTablesCreate(ctx, &vtctldatapb.MoveTablesCreateRequest{
		Workflow:       ms.Workflow,
		SourceKeyspace: ms.SourceKeyspace,
		TargetKeyspace: ms.TargetKeyspace,
		IncludeTables:  []string{"t1"},
		SourceShards:   sourceShards,
	})

	assert.Len(t, env.tmc.vrQueries[startingSourceTabletUID], 1, "the reverse streams were deleted after the keyspace lock was lost")
	assert.Len(t, env.tmc.vrQueries[startingTargetTabletUID], 1, "the streams were deleted after the keyspace lock was lost")
	require.ErrorContains(t, err, "skipped cleanup of workflow artifacts")
	require.ErrorContains(t, err, "lock was lost")
}

// recordingSwitcher records the cleanup steps that dropArtifacts and
// dropRelatedArtifacts run.
type recordingSwitcher struct {
	iswitcher
	steps []string
}

func (r *recordingSwitcher) dropSourceReverseVReplicationStreams(context.Context) error {
	r.steps = append(r.steps, "reverse streams")
	return nil
}

func (r *recordingSwitcher) dropTargetVReplicationStreams(context.Context) error {
	r.steps = append(r.steps, "target streams")
	return nil
}

func (r *recordingSwitcher) deleteRoutingRules(context.Context) error {
	r.steps = append(r.steps, "routing rules")
	return nil
}

func (r *recordingSwitcher) deleteShardRoutingRules(context.Context) error {
	r.steps = append(r.steps, "shard routing rules")
	return nil
}

// deleteKeyspaceRoutingRules checks the locks itself, after waiting for the
// routing rules lock.
func (r *recordingSwitcher) deleteKeyspaceRoutingRules(_ context.Context, validateLocks func() error) error {
	r.steps = append(r.steps, "keyspace routing rules")
	return validateLocks()
}

// TestDropArtifactsStopsWhenKeyspaceLockIsLost confirms that the artifact
// cleanup helpers recheck the keyspace locks before each step that can still
// be rerun, and run no further step once the locks are lost there. Once a step
// that can't be rerun is done, they carry on with the remaining steps instead.
func TestDropArtifactsStopsWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	s := &Server{}
	testCases := []struct {
		name  string
		steps []string // In order. A lock check runs before each but the first.
		// How many steps can still stop on a lost lock: once the step after
		// them has run, a rerun can't find the workflow, so they carry on.
		stopsDuring int
		drop        func(sw iswitcher, validateLocks func() error) error
	}{
		{
			name:  "dropArtifacts",
			steps: []string{"reverse streams", "target streams", "routing rules", "shard routing rules", "keyspace routing rules"},
			// A rerun can't find the workflow once its target streams are deleted.
			stopsDuring: 1,
			drop: func(sw iswitcher, validateLocks func() error) error {
				return s.dropArtifacts(ctx, false, sw, validateLocks)
			},
		},
		{
			name:        "dropRelatedArtifacts",
			steps:       []string{"reverse streams", "routing rules", "shard routing rules", "keyspace routing rules"},
			stopsDuring: 4,
			drop: func(sw iswitcher, validateLocks func() error) error {
				return s.dropRelatedArtifacts(ctx, false, sw, validateLocks)
			},
		},
	}
	for _, tc := range testCases {
		// Lose the locks during each step in turn.
		for lostBefore := 1; lostBefore <= len(tc.steps); lostBefore++ {
			t.Run(fmt.Sprintf("%s/during %s", tc.name, tc.steps[lostBefore-1]), func(t *testing.T) {
				sw := &recordingSwitcher{}
				validateLocks := func() error {
					if len(sw.steps) >= lostBefore {
						return errors.New("keyspace lock was lost")
					}
					return nil
				}

				err := tc.drop(sw, validateLocks)

				if lostBefore > tc.stopsDuring {
					require.NoError(t, err)
					assert.Equal(t, tc.steps, sw.steps, "cleanup did not carry on past the step that can't be rerun")
					return
				}
				assert.Equal(t, tc.steps[:lostBefore], sw.steps, "cleanup steps ran after the keyspace locks were lost")
				require.ErrorContains(t, err, "lock was lost")
			})
		}
	}
}

// TestReshardCancelKeepsTargetTablesWhenKeyspaceLockIsLost confirms that
// cancelling a Reshard workflow does not drop the target shards' tables once
// its keyspace lock is lost while the workflow is being stopped.
func TestReshardCancelKeepsTargetTablesWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	env := newReshardLockLostTestEnv(t, ctx)
	var dropped atomic.Bool
	for _, shard := range env.targetKeyspace.ShardNames {
		tablet := env.tablets[env.targetKeyspace.KeyspaceName][startingTargetTabletUID+slices.Index(env.targetKeyspace.ShardNames, shard)*tabletUIDStep]
		env.tmc.vrQueries[int(tablet.Alias.Uid)] = append(env.tmc.vrQueries[int(tablet.Alias.Uid)], &queryResult{
			query:  "drop table `vt_ks`.`t1`",
			result: &querypb.QueryResult{},
			beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
				dropped.Store(true)
			},
		})
	}

	loseKeyspaceLocksOn(env, "UpdateVReplicationWorkflow")
	_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: env.targetKeyspace.KeyspaceName,
		Workflow: "wf1",
	})

	assert.False(t, dropped.Load(), "the target tables were dropped after the keyspace locks were lost: %v", err)
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesCompleteKeepDataKeepsArtifactsWhenKeyspaceLockIsLost confirms
// that completing a MoveTables workflow with --keep-data does not delete the
// workflow's streams or routing rules once its keyspace locks are lost.
func TestMoveTablesCompleteKeepDataKeepsArtifactsWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	env.tmc.frozen.Store(true)
	var reverseDeleted atomic.Bool
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
		query:  "delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			reverseDeleted.Store(true)
		},
	})
	env.updateTableRoutingRules(t, ctx, nil, []string{"t1"},
		sourceKs.KeyspaceName, targetKs.KeyspaceName, targetKs.KeyspaceName)
	rrBefore, err := env.ts.GetRoutingRules(ctx)
	require.NoError(t, err)

	// Lost while the workflow is checked to have completed.
	loseKeyspaceLocksOn(env, "ReadVReplicationWorkflow")
	_, err = env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
		TargetKeyspace: targetKs.KeyspaceName,
		Workflow:       "wf1",
		KeepData:       ptr.Of(true),
	})

	assert.False(t, reverseDeleted.Load(), "the reverse streams were deleted after the keyspace locks were lost")
	rrAfter, rrErr := env.ts.GetRoutingRules(ctx)
	require.NoError(t, rrErr)
	assert.Equal(t, rrBefore.String(), rrAfter.String(),
		"the routing rules changed after the keyspace locks were lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesCompleteDryRunDoesNotCheckKeyspaceLocks confirms that a dry
// run, which takes no keyspace locks, is not stopped by the lock checks.
func TestMoveTablesCompleteDryRunDoesNotCheckKeyspaceLocks(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	env.tmc.frozen.Store(true)
	env.updateTableRoutingRules(t, ctx, nil, []string{"t1"},
		sourceKs.KeyspaceName, targetKs.KeyspaceName, targetKs.KeyspaceName)

	res, err := env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
		TargetKeyspace: targetKs.KeyspaceName,
		Workflow:       "wf1",
		DryRun:         true,
	})

	require.NoError(t, err)
	require.NotEmpty(t, res.DryRunResults)
}

// TestReshardCompleteKeepsSourceShardsWhenKeyspaceLockIsLost confirms that
// completing a Reshard workflow does not delete the source shards once its
// keyspace locks are lost.
func TestReshardCompleteKeepsSourceShardsWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	env := newReshardLockLostTestEnv(t, ctx)
	ts, _, err := env.ws.getWorkflowState(ctx, env.targetKeyspace.KeyspaceName, "wf1")
	require.NoError(t, err)
	require.Equal(t, binlogdatapb.MigrationType_SHARDS, ts.MigrationType())

	loseKeyspaceLocks(env.topoFactory)
	_, err = env.ws.dropSources(ctx, ts, DropTable, false, false, true /* force */, false)

	_, shardErr := env.ts.GetShard(ctx, env.sourceKeyspace.KeyspaceName, "0")
	require.NoError(t, shardErr, "the source shard was deleted after the keyspace locks were lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesSwitchReadsKeepsMirrorRulesWhenKeyspaceLockIsLost confirms
// that switching the reads of a MoveTables workflow whose reads are mirrored
// does not remove the mirror rules once its keyspace locks are lost.
func TestMoveTablesSwitchReadsKeepsMirrorRulesWhenKeyspaceLockIsLost(t *testing.T) {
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
	err := env.ts.SaveMirrorRules(ctx, &vschemapb.MirrorRules{
		Rules: []*vschemapb.MirrorRule{
			{FromTable: "sourceks.t1@replica", ToTable: "targetks.t1", Percent: 50},
			{FromTable: "sourceks.t1@rdonly", ToTable: "targetks.t1", Percent: 50},
		},
	})
	require.NoError(t, err)
	mrBefore, err := env.ts.GetMirrorRules(ctx)
	require.NoError(t, err)

	loseKeyspaceLocks(env.topoFactory)
	_, err = env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:    targetKs.KeyspaceName,
		Workflow:    "wf1",
		Direction:   int32(DirectionForward),
		TabletTypes: roTabletTypes,
	})

	mrAfter, mrErr := env.ts.GetMirrorRules(ctx)
	require.NoError(t, mrErr)
	assert.Equal(t, mrBefore.String(), mrAfter.String(),
		"the mirror rules changed after the keyspace locks were lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestCancelMigrationStopsWhenKeyspaceLockIsLostPartWay confirms that rolling
// back a failed write switch runs no further step once its keyspace locks are
// lost part way through it, except that it still restarts the source streams
// once the migrated streams were deleted from the target.
func TestCancelMigrationStopsWhenKeyspaceLockIsLostPartWay(t *testing.T) {
	steps := []string{"delete migrated streams", "restart source streams", "restart target streams", "delete reverse streams"}
	testCases := []struct {
		lostDuring string // The RPC or step during which the locks are lost.
		ran        int    // How many of the steps run.
	}{
		{lostDuring: "before", ran: 0},
		{lostDuring: "RefreshState", ran: 0},
		{lostDuring: "delete migrated streams", ran: 2},
		{lostDuring: "restart source streams", ran: 2},
		{lostDuring: "restart target streams", ran: 3},
	}
	for _, tc := range testCases {
		t.Run(tc.lostDuring, func(t *testing.T) {
			ctx := t.Context()
			sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
			targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
			env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
			ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
			require.NoError(t, err)
			ts.migrationType = binlogdatapb.MigrationType_SHARDS
			sm, err := BuildStreamMigrator(ctx, ts, false, sqlparser.NewTestParser())
			require.NoError(t, err)
			sm.workflows = []string{"wf2"} // A migrated stream to delete from the target.

			ran := make(map[string]*atomic.Bool, len(steps))
			expect := func(tabletID int, step, query string) {
				ran[step] = &atomic.Bool{}
				env.tmc.mu.Lock()
				defer env.tmc.mu.Unlock()
				env.tmc.vrQueries[tabletID] = append(env.tmc.vrQueries[tabletID], &queryResult{
					query:  query,
					result: &querypb.QueryResult{},
					beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
						ran[step].Store(true)
						if step == tc.lostDuring {
							loseKeyspaceLocks(env.topoFactory)
						}
					},
				})
			}
			expect(startingTargetTabletUID, steps[0],
				"delete from _vt.vreplication where db_name='vt_targetks' and workflow in ('wf2')")
			expect(startingSourceTabletUID, steps[1],
				"update /*vt+ ALLOW_UNSAFE_VREPLICATION_WRITE */ _vt.vreplication set state='Running', stop_pos=null, message='' where db_name='vt_sourceks' and workflow != 'wf1_reverse' and workflow_type != 5")
			expect(startingTargetTabletUID, steps[2],
				"update _vt.vreplication set state='Running', message='' where db_name='vt_targetks' and workflow='wf1'")
			expect(startingSourceTabletUID, steps[3],
				"delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'")
			var refreshed atomic.Bool
			env.tmc.rpcHook = func(_ context.Context, rpc string) {
				if rpc == "RefreshState" {
					refreshed.Store(true)
					if tc.lostDuring == rpc {
						loseKeyspaceLocks(env.topoFactory)
					}
				}
			}
			ctx, _, err = env.ts.LockKeyspace(ctx, targetKs.KeyspaceName, "test")
			require.NoError(t, err)
			ctx, _, err = env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
			require.NoError(t, err)

			if tc.lostDuring == "before" {
				loseKeyspaceLocks(env.topoFactory)
			}
			err = ts.cancelMigration(ctx, sm)

			assert.Equal(t, tc.lostDuring != "before", refreshed.Load(), "whether the source shards' access was changed")
			for i, step := range steps {
				assert.Equal(t, i < tc.ran, ran[step].Load(), "step %q", step)
			}
			require.ErrorContains(t, err, "lock was lost")
		})
	}
}

// TestMoveTablesCancelDoesNotStopWorkflowWhenKeyspaceLockIsLost confirms that
// cancelling a MoveTables workflow does not stop its streams once its
// keyspace locks are lost: another vtctld may be running the workflow.
func TestMoveTablesCancelDoesNotStopWorkflowWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	var stopped atomic.Bool
	env.tmc.rpcHook = func(_ context.Context, rpc string) {
		if rpc == "UpdateVReplicationWorkflow" {
			stopped.Store(true)
		}
	}

	loseKeyspaceLocks(env.topoFactory)
	_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKs.KeyspaceName,
		Workflow: "wf1",
	})

	assert.False(t, stopped.Load(), "the workflow was stopped after the keyspace locks were lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestMoveTablesCreateRestoresVSchemaWhenKeyspaceLockIsLost confirms that a
// failed MoveTables create restores the target keyspace's original VSchema
// before it deletes the workflow's artifacts, so that the VSchema and the
// routing rules stay consistent once the target keyspace lock is lost during
// the cleanup. Lost while the reverse streams are deleted, the cleanup stops
// before the target streams and the routing rules, so the workflow can still be
// cancelled. Lost while the target streams are deleted, a rerun could no longer
// find the workflow, so it carries on and removes the routing rules.
func TestMoveTablesCreateRestoresVSchemaWhenKeyspaceLockIsLost(t *testing.T) {
	testCases := []struct {
		name          string
		lostOnReverse bool // Lose the lock while the reverse streams are deleted, else the target streams.
	}{
		{name: "lost deleting the reverse streams", lostOnReverse: true},
		{name: "lost deleting the target streams"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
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
			// An unsharded target, whose VSchema the create changes.
			err := env.ws.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
				Name:     ms.TargetKeyspace,
				Keyspace: &vschemapb.Keyspace{},
			})
			require.NoError(t, err)
			vschemaBefore, err := env.ws.ts.GetVSchema(ctx, ms.TargetKeyspace)
			require.NoError(t, err)
			env.tmc.expectFetchAsAllPrivsQuery(startingTargetTabletUID, getNonEmptyTable, &sqltypes.Result{})
			var vschemaAtCleanup string
			env.tmc.vrQueries[startingSourceTabletUID] = append(env.tmc.vrQueries[startingSourceTabletUID], &queryResult{
				query:  fmt.Sprintf(sqlDeleteWorkflow, encodeString("vt_sourceks"), encodeString(ReverseWorkflowName(ms.Workflow))),
				result: &querypb.QueryResult{},
				beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
					if vs, err := env.ws.ts.GetVSchema(ctx, ms.TargetKeyspace); err == nil {
						vschemaAtCleanup = vs.String()
					}
					if tc.lostOnReverse {
						loseKeyspaceLocks(env.topoFactory)
					}
				},
			})
			var targetDeleted atomic.Bool
			env.tmc.vrQueries[startingTargetTabletUID] = append(env.tmc.vrQueries[startingTargetTabletUID], &queryResult{
				query:  fmt.Sprintf(sqlDeleteWorkflow, encodeString("vt_targetks"), encodeString(ms.Workflow)),
				result: &querypb.QueryResult{},
				beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
					targetDeleted.Store(true)
					if !tc.lostOnReverse {
						loseKeyspaceLocks(env.topoFactory)
					}
				},
			})
			// The first read finds the streams that the create made. The second one
			// fails, which makes the create clean up.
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
				return nil, errors.New("read vreplication failed")
			}

			_, err = env.ws.MoveTablesCreate(ctx, &vtctldatapb.MoveTablesCreateRequest{
				Workflow:       ms.Workflow,
				SourceKeyspace: ms.SourceKeyspace,
				TargetKeyspace: ms.TargetKeyspace,
				IncludeTables:  []string{"t1"},
			})

			require.ErrorContains(t, err, "read vreplication failed")
			assert.Equal(t, vschemaBefore.String(), vschemaAtCleanup,
				"the target VSchema was not restored before the streams were deleted")
			vs, vsErr := env.ws.ts.GetVSchema(ctx, ms.TargetKeyspace)
			require.NoError(t, vsErr)
			assert.Equal(t, vschemaBefore.String(), vs.String(), "the target VSchema was not restored")
			rr, rrErr := env.ws.ts.GetRoutingRules(ctx)
			require.NoError(t, rrErr)
			if tc.lostOnReverse {
				assert.False(t, targetDeleted.Load(), "the target streams were deleted after the keyspace lock was lost")
				assert.NotEmpty(t, rr.Rules, "the routing rules were deleted after the keyspace lock was lost")
				require.ErrorContains(t, err, "lock was lost")
				return
			}
			assert.True(t, targetDeleted.Load(), "the target streams were not deleted")
			assert.Empty(t, rr.Rules, "the routing rules were left behind")
			assert.NotContains(t, err.Error(), "skipped", "the cleanup stopped after the point of no return")
		})
	}
}

// TestStopTargetStreamsKeepsWorkflowConfig confirms that stopping a workflow's
// streams changes only their state, and leaves their cells, tablet types and
// tablet selection preference as they are: nil lists would clear the first two,
// and a nil preference would drop an in-order one.
func TestStopTargetStreamsKeepsWorkflowConfig(t *testing.T) {
	ctx := t.Context()
	env := newLockLostTestEnv(t, ctx,
		&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
		&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}})
	ts, _, err := env.ws.getWorkflowState(ctx, "targetks", "wf1")
	require.NoError(t, err)
	env.tmc.AddUpdateVReplicationWorkflowRequestResponse(startingTargetTabletUID, &updateVReplicationWorkflowRequestResponse{
		req: &tabletmanagerdatapb.UpdateVReplicationWorkflowRequest{
			Workflow:    "wf1",
			State:       ptr.Of(binlogdatapb.VReplicationWorkflowState_Stopped),
			Cells:       textutil.SimulatedNullStringSlice,
			TabletTypes: textutil.SimulatedNullTabletTypeSlice,
			// Keeps an in-order tablet selection preference.
			TabletSelectionPreference: ptr.Of(tabletmanagerdatapb.TabletSelectionPreference_UNKNOWN),
		},
		res: &tabletmanagerdatapb.UpdateVReplicationWorkflowResponse{Result: &querypb.QueryResult{RowsAffected: 1}},
	})

	require.NoError(t, ts.stopTargetStreams(ctx))
}

// TestMoveTablesKeepDataStopsWhenKeyspaceLockIsLostDeletingReverseStreams
// confirms that cancelling or completing a MoveTables workflow with
// --keep-data deletes nothing more once its keyspace locks are lost while its
// reverse streams are being deleted.
func TestMoveTablesKeepDataStopsWhenKeyspaceLockIsLostDeletingReverseStreams(t *testing.T) {
	testCases := []struct {
		name       string
		complete   bool // Complete, rather than cancel, the workflow.
		rulesTo    string
		dropTarget bool // Whether the operation deletes the target streams.
	}{
		{name: "cancel", rulesTo: "sourceks"},
		{name: "complete", complete: true, rulesTo: "targetks", dropTarget: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
			targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
			env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
			env.tmc.frozen.Store(tc.complete)
			env.updateTableRoutingRules(t, ctx, nil, []string{"t1"},
				sourceKs.KeyspaceName, targetKs.KeyspaceName, tc.rulesTo)
			env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
				query:  "delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'",
				result: &querypb.QueryResult{},
				beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
					loseKeyspaceLocks(env.topoFactory)
				},
			})
			var targetDeleted atomic.Bool
			if tc.dropTarget {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKs.KeyspaceName, &queryResult{
					query:  "delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'",
					result: &querypb.QueryResult{},
					beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
						targetDeleted.Store(true)
					},
				})
			}
			rrBefore, err := env.ts.GetRoutingRules(ctx)
			require.NoError(t, err)
			require.NotEmpty(t, rrBefore.Rules)

			if tc.complete {
				_, err = env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
					TargetKeyspace: targetKs.KeyspaceName,
					Workflow:       "wf1",
					KeepData:       ptr.Of(true),
				})
			} else {
				_, err = env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKs.KeyspaceName,
					Workflow: "wf1",
					KeepData: ptr.Of(true),
				})
			}

			assert.False(t, targetDeleted.Load(), "the target streams were deleted after the keyspace locks were lost")
			rrAfter, rrErr := env.ts.GetRoutingRules(ctx)
			require.NoError(t, rrErr)
			assert.Equal(t, rrBefore.String(), rrAfter.String(),
				"the routing rules changed after the keyspace locks were lost")
			require.ErrorContains(t, err, "lock was lost")
		})
	}
}

// TestMoveTablesCreateSkipsCleanupWhenKeyspaceLockIsLostRefreshingTablets
// confirms that a failed MoveTables create does not go on to delete the
// workflow's artifacts once its target keyspace lock is lost while the
// cleanup refreshes the target tablets after removing the denied tables.
func TestMoveTablesCreateSkipsCleanupWhenKeyspaceLockIsLostRefreshingTablets(t *testing.T) {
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
	// The tablet refresh skips tablets with no hostname.
	for _, tablet := range env.tablets {
		if tablet.Keyspace == ms.TargetKeyspace {
			_, err := env.ws.ts.UpdateTabletFields(ctx, tablet.Alias, func(tablet *topodatapb.Tablet) error {
				tablet.Hostname = "localhost"
				return nil
			})
			require.NoError(t, err)
		}
	}
	env.tmc.expectFetchAsAllPrivsQuery(startingTargetTabletUID, getNonEmptyTable, &sqltypes.Result{})
	var reverseDeleted, deleted atomic.Bool
	env.tmc.vrQueries[startingSourceTabletUID] = append(env.tmc.vrQueries[startingSourceTabletUID], &queryResult{
		query:  fmt.Sprintf(sqlDeleteWorkflow, encodeString("vt_sourceks"), encodeString(ReverseWorkflowName(ms.Workflow))),
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			reverseDeleted.Store(true)
		},
	})
	env.tmc.vrQueries[startingTargetTabletUID] = append(env.tmc.vrQueries[startingTargetTabletUID], &queryResult{
		query:  fmt.Sprintf(sqlDeleteWorkflow, encodeString("vt_targetks"), encodeString(ms.Workflow)),
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			deleted.Store(true)
		},
	})
	// The first read finds the streams that the create made. The second one
	// fails, which makes the create clean up, and the lock is then lost
	// while the cleanup refreshes the target tablets.
	var reads, refreshes atomic.Int32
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
		env.tmc.refreshStateHook = func() {
			refreshes.Add(1)
			loseKeyspaceLocks(env.topoFactory)
		}
		return nil, errors.New("read vreplication failed")
	}

	_, err := env.ws.MoveTablesCreate(ctx, &vtctldatapb.MoveTablesCreateRequest{
		Workflow:       ms.Workflow,
		SourceKeyspace: ms.SourceKeyspace,
		TargetKeyspace: ms.TargetKeyspace,
		IncludeTables:  []string{"t1"},
	})

	require.Positive(t, refreshes.Load(), "the cleanup did not refresh the target tablets")
	assert.False(t, reverseDeleted.Load(), "the reverse streams were deleted after the keyspace lock was lost")
	assert.False(t, deleted.Load(), "the streams were deleted after the keyspace lock was lost")
	require.ErrorContains(t, err, "skipped cleanup of workflow artifacts")
	require.ErrorContains(t, err, "lock was lost")
}

// TestRemoveTablesStopsWhenKeyspaceLockIsLost confirms that removing a
// workflow's tables drops or renames no more tables, and leaves the VSchema
// as it is, once either keyspace lock is lost during one of the table drops.
func TestRemoveTablesStopsWhenKeyspaceLockIsLost(t *testing.T) {
	testCases := []struct {
		name      string
		keyspace  string
		shards    bool
		loseOn    string
		remove    func(ctx context.Context, ts *trafficSwitcher, validateLocks func() error) error
		wantQuery string
	}{
		{
			name:     "drop source tables, first table",
			keyspace: "sourceks",
			loseOn:   "t1",
			remove: func(ctx context.Context, ts *trafficSwitcher, validateLocks func() error) error {
				return ts.removeSourceTables(ctx, DropTable, validateLocks)
			},
			wantQuery: "drop table `vt_sourceks`.`%s`",
		},
		{
			name:     "drop source tables, last table",
			keyspace: "sourceks",
			loseOn:   "t2",
			remove: func(ctx context.Context, ts *trafficSwitcher, validateLocks func() error) error {
				return ts.removeSourceTables(ctx, DropTable, validateLocks)
			},
			wantQuery: "drop table `vt_sourceks`.`%s`",
		},
		{
			name:     "rename source tables, first table",
			keyspace: "sourceks",
			loseOn:   "t1",
			remove: func(ctx context.Context, ts *trafficSwitcher, validateLocks func() error) error {
				return ts.removeSourceTables(ctx, RenameTable, validateLocks)
			},
			wantQuery: "rename table `vt_sourceks`.`%[1]s` TO `vt_sourceks`.`_%[1]s_old`",
		},
		{
			name:     "drop target tables, first table",
			keyspace: "targetks",
			loseOn:   "t1",
			remove: func(ctx context.Context, ts *trafficSwitcher, validateLocks func() error) error {
				return ts.removeTargetTables(ctx, validateLocks)
			},
			wantQuery: "drop table `vt_targetks`.`%s`",
		},
		{
			name:     "drop target tables, last table",
			keyspace: "targetks",
			loseOn:   "t2",
			remove: func(ctx context.Context, ts *trafficSwitcher, validateLocks func() error) error {
				return ts.removeTargetTables(ctx, validateLocks)
			},
			wantQuery: "drop table `vt_targetks`.`%s`",
		},
		{
			name:     "drop target shards' tables, first table",
			keyspace: "targetks",
			shards:   true,
			loseOn:   "t1",
			remove: func(ctx context.Context, ts *trafficSwitcher, validateLocks func() error) error {
				return ts.removeTargetTables(ctx, validateLocks)
			},
			wantQuery: "drop table `vt_targetks`.`%s`",
		},
	}
	// Check the locks before every table, rather than reusing a recent check.
	disableLockCheckReuse(t)
	for _, tc := range testCases {
		for _, lose := range []string{"sourceks", "targetks"} {
			t.Run(tc.name+", "+lose+" lock lost", func(t *testing.T) {
				ctx := t.Context()
				sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
				targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
				env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
				ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
				require.NoError(t, err)
				ts.tables = []string{"t1", "t2"}
				if tc.shards {
					ts.migrationType = binlogdatapb.MigrationType_SHARDS
					for _, table := range ts.tables {
						env.tmc.schema[sourceKs.KeyspaceName+"."+table] = &tabletmanagerdatapb.SchemaDefinition{
							TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{Name: table}},
						}
					}
				}
				// Unsharded keyspaces, whose VSchema the removal changes.
				err = env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
					Name: tc.keyspace,
					Keyspace: &vschemapb.Keyspace{Tables: map[string]*vschemapb.Table{
						"t1": {}, "t2": {},
					}},
				})
				require.NoError(t, err)
				vschemaBefore, err := env.ts.GetVSchema(ctx, tc.keyspace)
				require.NoError(t, err)
				var removed []string
				for _, table := range ts.tables {
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.keyspace, &queryResult{
						query:  fmt.Sprintf(tc.wantQuery, table),
						result: &querypb.QueryResult{},
						beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
							removed = append(removed, table)
							if table == tc.loseOn {
								loseKeyspaceLock(env.topoFactory, lose)
							}
						},
					})
				}
				ctx, _, err = env.ts.LockKeyspace(ctx, targetKs.KeyspaceName, "test")
				require.NoError(t, err)
				ctx, _, err = env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
				require.NoError(t, err)

				err = tc.remove(ctx, ts, func() error { return checkKeyspaceLocksHeld(ctx, ts, false, false) })

				wantRemoved := []string{"t1"}
				if tc.loseOn == "t2" {
					wantRemoved = []string{"t1", "t2"}
				}
				assert.Equal(t, wantRemoved, removed, "tables were removed after the keyspace lock was lost")
				vschemaAfter, vsErr := env.ts.GetVSchema(ctx, tc.keyspace)
				require.NoError(t, vsErr)
				assert.Equal(t, vschemaBefore.String(), vschemaAfter.String(),
					"the VSchema changed after the keyspace lock was lost")
				require.ErrorContains(t, err, lose+" keyspace lock was lost")
			})
		}
	}
}

// TestDeleteKeyspaceRoutingRulesStopsWhenKeyspaceLockIsLost confirms that
// deleting a multi-tenant workflow's keyspace routing rules leaves them as they
// are once the keyspace lock is lost while waiting for the routing rules lock.
func TestDeleteKeyspaceRoutingRulesStopsWhenKeyspaceLockIsLost(t *testing.T) {
	for _, lose := range []string{"sourceks", "targetks"} {
		t.Run(lose+" lock lost", func(t *testing.T) {
			ctx := t.Context()
			sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
			targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
			env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
			ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
			require.NoError(t, err)
			ts.options = &vtctldatapb.WorkflowOptions{TenantId: "1"}
			err = topotools.UpdateKeyspaceRoutingRules(ctx, env.ts, "test",
				func(_ context.Context, rules *map[string]string) error {
					(*rules)[sourceKs.KeyspaceName] = targetKs.KeyspaceName
					return nil
				})
			require.NoError(t, err)
			rulesBefore, err := topotools.GetKeyspaceRoutingRules(ctx, env.ts)
			require.NoError(t, err)
			lockCtx, _, err := env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
			require.NoError(t, err)
			lockCtx, _, err = env.ts.LockKeyspace(lockCtx, targetKs.KeyspaceName, "test")
			require.NoError(t, err)
			// Another caller holds the routing rules lock while the lease expires.
			_, unlockRoutingRules, err := env.ts.LockRoutingRules(ctx, "test")
			require.NoError(t, err)
			errCh := make(chan error, 1)
			locksBefore := env.topoFactory.GetCallStats().Counts()["Lock"]
			go func() {
				errCh <- ts.deleteKeyspaceRoutingRules(lockCtx, func() error { return checkKeyspaceLocksHeld(lockCtx, ts, false, false) })
			}()
			// Wait until the update has asked for the routing rules lock, so that the
			// keyspace lock is lost after any check made before that.
			require.Eventually(t, func() bool {
				return env.topoFactory.GetCallStats().Counts()["Lock"] > locksBefore
			}, 10*time.Second, time.Millisecond)
			loseKeyspaceLock(env.topoFactory, lose)
			unlockRoutingRules(&err)
			require.NoError(t, err)
			err = <-errCh

			rulesAfter, rrErr := topotools.GetKeyspaceRoutingRules(ctx, env.ts)
			require.NoError(t, rrErr)
			assert.Equal(t, rulesBefore, rulesAfter, "the keyspace routing rules were deleted after the keyspace lock was lost")
			require.ErrorContains(t, err, lose+" keyspace lock was lost")
		})
	}
}

// TestCheckKeyspaceLocksHeldChecksEachLockedKeyspace confirms that a lost lock
// on either keyspace is noticed, and that a keyspace that was not locked is
// not checked.
func TestCheckKeyspaceLocksHeldChecksEachLockedKeyspace(t *testing.T) {
	testCases := []struct {
		name                 string
		reshard              bool
		ignoreSourceKeyspace bool
		lose                 string
		wantErr              string
	}{
		{name: "both locks held"},
		{name: "source lock lost", lose: "sourceks", wantErr: "sourceks keyspace lock was lost"},
		{name: "target lock lost", lose: "targetks", wantErr: "targetks keyspace lock was lost"},
		{name: "source not locked", ignoreSourceKeyspace: true},
		{name: "source not locked, target lock lost", ignoreSourceKeyspace: true, lose: "targetks", wantErr: "targetks keyspace lock was lost"},
		{name: "reshard lock held", reshard: true},
		{name: "reshard lock lost", reshard: true, lose: "ks", wantErr: "ks keyspace lock was lost"},
		{name: "reshard source ignored, lock lost", reshard: true, ignoreSourceKeyspace: true, lose: "ks", wantErr: "ks keyspace lock was lost"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var env *testEnv
			if tc.reshard {
				env = newReshardLockLostTestEnv(t, ctx)
			} else {
				env = newLockLostTestEnv(t, ctx,
					&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
					&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}})
			}
			ts, _, err := env.ws.getWorkflowState(ctx, env.targetKeyspace.KeyspaceName, "wf1")
			require.NoError(t, err)
			ctx, _, err = env.ts.LockKeyspace(ctx, ts.TargetKeyspaceName(), "test")
			require.NoError(t, err)
			if !tc.ignoreSourceKeyspace && ts.SourceKeyspaceName() != ts.TargetKeyspaceName() {
				ctx, _, err = env.ts.LockKeyspace(ctx, ts.SourceKeyspaceName(), "test")
				require.NoError(t, err)
			}
			if tc.lose != "" {
				loseKeyspaceLock(env.topoFactory, tc.lose)
			}

			err = checkKeyspaceLocksHeld(ctx, ts, tc.ignoreSourceKeyspace, false)

			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

// TestMoveTablesCancelWithoutSourceLockKeepsTargetTablesWhenKeyspaceLockIsLost
// confirms that cancelling a MoveTables workflow whose source keyspace is not
// locked does not drop the target tables once the target keyspace lock is lost
// while the workflow is being stopped.
func TestMoveTablesCancelWithoutSourceLockKeepsTargetTablesWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)
	var dropped atomic.Bool
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKs.KeyspaceName, &queryResult{
		query:  "drop table `vt_targetks`.`t1`",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			dropped.Store(true)
		},
	})
	env.tmc.rpcHook = func(ctx context.Context, rpc string) {
		if rpc == "UpdateVReplicationWorkflow" && topo.CheckKeyspaceLocked(ctx, targetKs.KeyspaceName) == nil {
			loseKeyspaceLock(env.topoFactory, targetKs.KeyspaceName)
		}
	}

	_, err = env.ws.dropTargets(ctx, ts, false, false, false, IgnoreSourceKeyspace())

	assert.False(t, dropped.Load(), "the target tables were dropped after the target keyspace lock was lost: %v", err)
	require.ErrorContains(t, err, "targetks keyspace lock was lost")
}

// TestKeyspaceRoutingRulesUpdateStopsWhenKeyspaceLockIsLost confirms that a
// multi-tenant workflow's read switch and create leave the keyspace routing
// rules as they are once a keyspace lock that they hold is lost while they wait
// for the routing rules lock.
func TestKeyspaceRoutingRulesUpdateStopsWhenKeyspaceLockIsLost(t *testing.T) {
	const sourceKs, targetKs = "sourceks", "targetks"
	switchReads := func(ctx context.Context, env *testEnv, ts *trafficSwitcher) error {
		return (&switcher{s: env.ws, ts: ts}).switchKeyspaceReads(ctx, roTabletTypes)
	}
	create := func(ctx context.Context, env *testEnv, _ *trafficSwitcher) error {
		return env.ws.setupInitialRoutingRules(ctx,
			&vtctldatapb.MoveTablesCreateRequest{Workflow: "wf1", SourceKeyspace: sourceKs, TargetKeyspace: targetKs},
			&materializer{ms: &vtctldatapb.MaterializeSettings{WorkflowOptions: &vtctldatapb.WorkflowOptions{TenantId: "1"}}},
			[]string{"t1"})
	}
	testCases := []struct {
		name   string
		locked []string
		lose   string // No lock is lost when empty.
		update func(ctx context.Context, env *testEnv, ts *trafficSwitcher) error
	}{
		{name: "switch reads, locks held", locked: []string{sourceKs, targetKs}, update: switchReads},
		{name: "switch reads, source lock lost", locked: []string{sourceKs, targetKs}, lose: sourceKs, update: switchReads},
		{name: "switch reads, target lock lost", locked: []string{sourceKs, targetKs}, lose: targetKs, update: switchReads},
		// A create locks only the target keyspace.
		{name: "create, lock held", locked: []string{targetKs}, update: create},
		{name: "create, target lock lost", locked: []string{targetKs}, lose: targetKs, update: create},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			env := newLockLostTestEnv(t, ctx,
				&testKeyspace{KeyspaceName: sourceKs, ShardNames: []string{"0"}},
				&testKeyspace{KeyspaceName: targetKs, ShardNames: []string{"0"}})
			ts, _, err := env.ws.getWorkflowState(ctx, targetKs, "wf1")
			require.NoError(t, err)
			err = topotools.UpdateKeyspaceRoutingRules(ctx, env.ts, "test",
				func(_ context.Context, rules *map[string]string) error {
					(*rules)["otherks"] = "otherks"
					return nil
				})
			require.NoError(t, err)
			rulesBefore, err := topotools.GetKeyspaceRoutingRules(ctx, env.ts)
			require.NoError(t, err)
			lockCtx := ctx
			for _, keyspace := range tc.locked {
				lockCtx, _, err = env.ts.LockKeyspace(lockCtx, keyspace, "test")
				require.NoError(t, err)
			}
			// Another caller holds the routing rules lock while the lease expires.
			_, unlockRoutingRules, err := env.ts.LockRoutingRules(ctx, "test")
			require.NoError(t, err)
			errCh := make(chan error, 1)
			locksBefore := env.topoFactory.GetCallStats().Counts()["Lock"]
			go func() {
				errCh <- tc.update(lockCtx, env, ts)
			}()
			// Wait until the update has asked for the routing rules lock, so that the
			// keyspace lock is lost after any check made before that.
			require.Eventually(t, func() bool {
				return env.topoFactory.GetCallStats().Counts()["Lock"] > locksBefore
			}, 10*time.Second, time.Millisecond)
			if tc.lose != "" {
				loseKeyspaceLock(env.topoFactory, tc.lose)
			}
			unlockRoutingRules(&err)
			require.NoError(t, err)
			err = <-errCh

			rulesAfter, rrErr := topotools.GetKeyspaceRoutingRules(ctx, env.ts)
			require.NoError(t, rrErr)
			if tc.lose == "" {
				require.NoError(t, err)
				assert.NotEqual(t, rulesBefore, rulesAfter, "the keyspace routing rules were not updated")
				return
			}
			assert.Equal(t, rulesBefore, rulesAfter, "the keyspace routing rules changed after the keyspace lock was lost")
			require.ErrorContains(t, err, tc.lose+" keyspace lock was lost")
		})
	}
}

// TestRestoreReverseVReplicationStopsWhenKeyspaceLockIsLost confirms that
// restoring the original workflow of a canceled ReverseTraffic neither
// recreates nor freezes its streams once the keyspace locks are lost while they
// are being read, and does not freeze them once the locks are lost while they
// are being recreated.
func TestRestoreReverseVReplicationStopsWhenKeyspaceLockIsLost(t *testing.T) {
	const (
		deleteStreams = "delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'"
		createStream  = "/insert into _vt.vreplication.*wf1_reverse"
		freezeStreams = "update _vt.vreplication set message = 'FROZEN' where db_name='vt_sourceks' and workflow='wf1_reverse'"
	)
	testCases := []struct {
		name    string
		missing bool   // The streams were already deleted.
		lostOn  string // The query during which the locks are lost; the read if empty.
		wantRan []string
	}{
		{name: "reading, streams missing", missing: true},
		{name: "reading, streams in place"},
		{name: "recreating", missing: true, lostOn: createStream, wantRan: []string{deleteStreams, createStream}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
			targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
			env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
			ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
			require.NoError(t, err)
			queries := []string{freezeStreams}
			if tc.missing {
				env.tmc.expectReadVReplicationWorkflowRequest(startingSourceTabletUID, &readVReplicationWorkflowRequestResponse{
					req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{Workflow: "wf1_reverse"},
					res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{},
				})
				queries = []string{deleteStreams, createStream, freezeStreams}
			}
			var ran []string
			for _, query := range queries {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
					query:  query,
					result: &querypb.QueryResult{},
					beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
						ran = append(ran, query)
						if query == tc.lostOn {
							loseKeyspaceLocks(env.topoFactory)
						}
					},
				})
			}
			if tc.lostOn == "" {
				loseKeyspaceLocksOn(env, "ReadVReplicationWorkflow")
			}
			ctx, _, err = env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
			require.NoError(t, err)
			ctx, _, err = env.ts.LockKeyspace(ctx, targetKs.KeyspaceName, "test")
			require.NoError(t, err)

			err = ts.restoreReverseVReplication(ctx)

			assert.Equal(t, tc.wantRan, ran, "the original workflow was changed after the keyspace locks were lost")
			require.ErrorContains(t, err, "lock was lost")
		})
	}
}

// TestMigrateCompleteWhenKeyspaceLockIsLost confirms that completing a Migrate
// workflow neither deletes its streams nor changes the target VSchema once the
// target keyspace lock is lost before the streams are deleted, so it can be run
// again. Once the streams are deleted a rerun can't find the workflow, so it
// carries on and adds the tables to the target VSchema even if the lock is lost.
func TestMigrateCompleteWhenKeyspaceLockIsLost(t *testing.T) {
	testCases := []struct {
		name        string
		lostDeleted bool // Lose the lock while the streams are deleted, else before.
	}{
		{name: "before the streams are deleted"},
		{name: "while the streams are deleted", lostDeleted: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
			targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
			env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
			ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
			require.NoError(t, err)
			var deleted atomic.Bool
			env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKs.KeyspaceName, &queryResult{
				query:  "delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'",
				result: &querypb.QueryResult{},
				beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
					deleted.Store(true)
					if tc.lostDeleted {
						loseKeyspaceLocks(env.topoFactory)
					}
				},
			})
			vschemaBefore, err := env.ts.GetVSchema(ctx, targetKs.KeyspaceName)
			require.NoError(t, err)
			require.NotContains(t, vschemaBefore.Tables, "t1")

			if !tc.lostDeleted {
				loseKeyspaceLocks(env.topoFactory)
			}
			_, err = env.ws.finalizeMigrateWorkflow(ctx, ts, "t1", false, true, false, false)

			vschemaAfter, vsErr := env.ts.GetVSchema(ctx, targetKs.KeyspaceName)
			require.NoError(t, vsErr)
			if tc.lostDeleted {
				require.NoError(t, err)
				assert.Contains(t, vschemaAfter.Tables, "t1", "the tables were not added to the target VSchema")
				return
			}
			assert.False(t, deleted.Load(), "the streams were deleted after the keyspace lock was lost")
			assert.Equal(t, vschemaBefore.String(), vschemaAfter.String(),
				"the target VSchema changed after the keyspace lock was lost")
			require.ErrorContains(t, err, "targetks keyspace lock was lost")
		})
	}
}

// TestMigrateCompleteDryRunDoesNotCheckKeyspaceLocks confirms that a Migrate
// complete dry run, which takes no keyspace locks, is not stopped by the lock
// check.
func TestMigrateCompleteDryRunDoesNotCheckKeyspaceLocks(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)

	res, err := env.ws.finalizeMigrateWorkflow(ctx, ts, "t1", false, true, false, true /* dryRun */)

	require.NoError(t, err)
	require.NotEmpty(t, *res)
}

// TestMigrateCancelDryRunDoesNotStopStreams confirms that a Migrate cancel dry
// run sends no RPC that would stop the streams.
func TestMigrateCancelDryRunDoesNotStopStreams(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)
	var stopped atomic.Bool
	env.tmc.rpcHook = func(_ context.Context, rpc string) {
		if rpc == "UpdateVReplicationWorkflow" {
			stopped.Store(true)
		}
	}

	res, err := env.ws.finalizeMigrateWorkflow(ctx, ts, "", true /* cancel */, false, false, true /* dryRun */)

	require.NoError(t, err)
	require.NotEmpty(t, *res)
	assert.False(t, stopped.Load(), "the dry run stopped the streams")
}

// TestMoveTablesKeepsTablesWhenOtherKeyspaceLockIsLost confirms that cancelling
// or completing a MoveTables workflow drops no tables once only the lock on the
// other keyspace, the one whose tables are not being dropped, is lost.
func TestMoveTablesKeepsTablesWhenOtherKeyspaceLockIsLost(t *testing.T) {
	testCases := []struct {
		name     string
		lose     string
		loseOn   string
		keyspace string // The keyspace whose tables are dropped.
		run      func(ctx context.Context, env *testEnv) error
	}{
		{
			name:     "cancel, source lock lost",
			lose:     "sourceks",
			loseOn:   "UpdateVReplicationWorkflow",
			keyspace: "targetks",
			run: func(ctx context.Context, env *testEnv) error {
				_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: "targetks",
					Workflow: "wf1",
				})
				return err
			},
		},
		{
			name:     "complete, target lock lost",
			lose:     "targetks",
			loseOn:   "ReadVReplicationWorkflow",
			keyspace: "sourceks",
			run: func(ctx context.Context, env *testEnv) error {
				_, err := env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
					TargetKeyspace: "targetks",
					Workflow:       "wf1",
				})
				return err
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			env := newLockLostTestEnv(t, ctx,
				&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
				&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}})
			if tc.keyspace == "sourceks" { // The workflow is complete: its writes are switched.
				env.tmc.frozen.Store(true)
				env.updateTableRoutingRules(t, ctx, nil, []string{"t1"}, "sourceks", "targetks", "targetks")
			}
			var dropped atomic.Bool
			env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.keyspace, &queryResult{
				query:  fmt.Sprintf("drop table `vt_%s`.`t1`", tc.keyspace),
				result: &querypb.QueryResult{},
				beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
					dropped.Store(true)
				},
			})
			env.tmc.rpcHook = func(ctx context.Context, rpc string) {
				if rpc == tc.loseOn && topo.CheckKeyspaceLocked(ctx, tc.lose) == nil {
					loseKeyspaceLock(env.topoFactory, tc.lose)
				}
			}

			err := tc.run(ctx, env)

			assert.False(t, dropped.Load(), "the tables were dropped after the %s keyspace lock was lost: %v", tc.lose, err)
			require.ErrorContains(t, err, tc.lose+" keyspace lock was lost")
		})
	}
}

// TestReshardCancelKeepsTargetTablesWhenKeyspaceLockIsLostReadingSchema
// confirms that cancelling a Reshard workflow drops no tables once the keyspace
// lock is lost while the schema, which tells which tables to drop, is being
// read.
func TestReshardCancelKeepsTargetTablesWhenKeyspaceLockIsLostReadingSchema(t *testing.T) {
	ctx := t.Context()
	env := newReshardLockLostTestEnv(t, ctx)
	ts, _, err := env.ws.getWorkflowState(ctx, "ks", "wf1")
	require.NoError(t, err)
	var dropped atomic.Bool
	env.tmc.expectVRQueryResultOnKeyspaceTablets("ks", &queryResult{
		query:  "/drop table .*",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			dropped.Store(true)
		},
	})
	loseKeyspaceLocksOn(env, "GetSchema")

	_, err = env.ws.dropTargets(ctx, ts, false, false, false)

	assert.False(t, dropped.Load(), "the target tables were dropped after the keyspace lock was lost: %v", err)
	require.ErrorContains(t, err, "ks keyspace lock was lost")
}

// TestMoveTablesKeepsVSchemaWhenOtherKeyspaceLockIsLostDroppingTables confirms
// that cancelling or completing a MoveTables workflow leaves the VSchema as it
// is once only the lock on the other keyspace, the one whose tables are not
// being dropped, is lost during the table drop. Without a lock on the source
// keyspace, a cancel neither checks it nor stops.
func TestMoveTablesKeepsVSchemaWhenOtherKeyspaceLockIsLostDroppingTables(t *testing.T) {
	cancelWorkflow := func(ctx context.Context, env *testEnv, opts ...WorkflowActionOption) error {
		ts, _, err := env.ws.getWorkflowState(ctx, "targetks", "wf1")
		if err != nil {
			return err
		}
		_, err = env.ws.dropTargets(ctx, ts, false, true, false, opts...)
		return err
	}
	testCases := []struct {
		name     string
		keyspace string // The keyspace whose tables are dropped.
		lose     string
		run      func(ctx context.Context, env *testEnv) error
		wantErr  string
	}{
		{
			name:     "cancel",
			keyspace: "targetks",
			lose:     "sourceks",
			run:      func(ctx context.Context, env *testEnv) error { return cancelWorkflow(ctx, env) },
			wantErr:  "sourceks keyspace lock was lost",
		},
		{
			name:     "cancel, source not locked",
			keyspace: "targetks",
			lose:     "sourceks",
			run: func(ctx context.Context, env *testEnv) error {
				return cancelWorkflow(ctx, env, IgnoreSourceKeyspace())
			},
		},
		{
			name:     "complete",
			keyspace: "sourceks",
			lose:     "targetks",
			run: func(ctx context.Context, env *testEnv) error {
				_, err := env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
					TargetKeyspace: "targetks",
					Workflow:       "wf1",
				})
				return err
			},
			wantErr: "targetks keyspace lock was lost",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			env := newLockLostTestEnv(t, ctx,
				&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
				&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}})
			if tc.keyspace == "sourceks" { // The workflow is complete: its writes are switched.
				env.tmc.frozen.Store(true)
				env.updateTableRoutingRules(t, ctx, nil, []string{"t1"}, "sourceks", "targetks", "targetks")
			}
			err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
				Name:     tc.keyspace,
				Keyspace: &vschemapb.Keyspace{Tables: map[string]*vschemapb.Table{"t1": {}}},
			})
			require.NoError(t, err)
			var dropped atomic.Bool
			env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.keyspace, &queryResult{
				query:  fmt.Sprintf("drop table `vt_%s`.`t1`", tc.keyspace),
				result: &querypb.QueryResult{},
				beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
					dropped.Store(true)
					loseKeyspaceLock(env.topoFactory, tc.lose)
				},
			})

			err = tc.run(ctx, env)

			require.True(t, dropped.Load(), "the table was not dropped: %v", err)
			vschema, vsErr := env.ts.GetVSchema(ctx, tc.keyspace)
			require.NoError(t, vsErr)
			if tc.wantErr == "" {
				require.NoError(t, err)
				assert.Empty(t, vschema.Tables)
				return
			}
			assert.Contains(t, vschema.Tables, "t1", "the VSchema changed after the %s keyspace lock was lost", tc.lose)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// TestMigrateCancelKeepsStreamsAndVSchemaWhenKeyspaceLockIsLostDroppingTables
// confirms that cancelling a Migrate workflow stops its streams before
// dropping the target tables, and leaves the streams and the target VSchema in
// place once the target keyspace lock is lost during the table drop, so that
// the cancel can be run again.
func TestMigrateCancelKeepsStreamsAndVSchemaWhenKeyspaceLockIsLostDroppingTables(t *testing.T) {
	ctx := t.Context()
	env := newLockLostTestEnv(t, ctx,
		&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
		&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}})
	ts, _, err := env.ws.getWorkflowState(ctx, "targetks", "wf1")
	require.NoError(t, err)
	err = env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name:     "targetks",
		Keyspace: &vschemapb.Keyspace{Tables: map[string]*vschemapb.Table{"t1": {}}},
	})
	require.NoError(t, err)
	var stopped, dropped, deleted atomic.Bool
	env.tmc.rpcHook = func(_ context.Context, rpc string) {
		if rpc == "UpdateVReplicationWorkflow" {
			stopped.Store(true)
		}
	}
	env.tmc.expectVRQueryResultOnKeyspaceTablets("targetks", &queryResult{
		query:  "drop table `vt_targetks`.`t1`",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			assert.True(t, stopped.Load(), "the table was dropped before the streams were stopped")
			dropped.Store(true)
			loseKeyspaceLocks(env.topoFactory)
		},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets("targetks", &queryResult{
		query:  "delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			deleted.Store(true)
		},
	})

	_, err = env.ws.finalizeMigrateWorkflow(ctx, ts, "", true /* cancel */, false, false, false)

	require.True(t, dropped.Load(), "the table was not dropped: %v", err)
	assert.False(t, deleted.Load(), "the streams were deleted after the keyspace lock was lost")
	vschema, vsErr := env.ts.GetVSchema(ctx, "targetks")
	require.NoError(t, vsErr)
	assert.Contains(t, vschema.Tables, "t1", "the VSchema changed after the keyspace lock was lost")
	require.ErrorContains(t, err, "targetks keyspace lock was lost")
}

// TestMoveTablesKeepsDeniedTablesWhenOtherKeyspaceLockIsLost confirms that
// cancelling or completing a MoveTables workflow leaves a keyspace's denied
// tables as they are once only the lock on the other keyspace is lost during
// the RPCs before they would be removed.
func TestMoveTablesKeepsDeniedTablesWhenOtherKeyspaceLockIsLost(t *testing.T) {
	cancelWorkflow := func(ctx context.Context, env *testEnv) error {
		_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{Keyspace: "targetks", Workflow: "wf1"})
		return err
	}
	completeWorkflow := func(ctx context.Context, env *testEnv) error {
		_, err := env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{TargetKeyspace: "targetks", Workflow: "wf1"})
		return err
	}
	testCases := []struct {
		name          string
		dropped       string // The keyspace whose tables are dropped.
		loseOnDrop    bool   // Lose the lock during the table drop instead of the tablet refresh.
		lose          string
		run           func(ctx context.Context, env *testEnv) error
		wantDenied    []string
		wantNotDenied []string
	}{
		{
			name:          "cancel, source lock lost refreshing source tablets",
			dropped:       "targetks",
			lose:          "sourceks",
			run:           cancelWorkflow,
			wantDenied:    []string{"targetks"},
			wantNotDenied: []string{"sourceks"},
		},
		{
			name:       "cancel, target lock lost dropping tables",
			dropped:    "targetks",
			loseOnDrop: true,
			lose:       "targetks",
			run:        cancelWorkflow,
			wantDenied: []string{"sourceks", "targetks"},
		},
		{
			name:          "complete, source lock lost refreshing source tablets",
			dropped:       "sourceks",
			lose:          "sourceks",
			run:           completeWorkflow,
			wantDenied:    []string{"targetks"},
			wantNotDenied: []string{"sourceks"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			env := newLockLostTestEnv(t, ctx,
				&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
				&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}})
			if tc.dropped == "sourceks" { // The workflow is complete: its writes are switched.
				env.tmc.frozen.Store(true)
				env.updateTableRoutingRules(t, ctx, nil, []string{"t1"}, "sourceks", "targetks", "targetks")
			}
			// A cancel leaves a sharded target's VSchema alone, so nothing
			// checks the locks between the last drop and the denied tables.
			err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
				Name:     "targetks",
				Keyspace: &vschemapb.Keyspace{Sharded: true},
			})
			require.NoError(t, err)
			for _, keyspace := range []string{"sourceks", "targetks"} {
				lockCtx, unlock, err := env.ts.LockKeyspace(ctx, keyspace, "test")
				require.NoError(t, err)
				_, err = env.ts.UpdateShardFields(lockCtx, keyspace, "0", func(si *topo.ShardInfo) error {
					return si.UpdateDeniedTables(lockCtx, topo.UpdateDeniedTablesOpts{
						AllowCreate: true,
						Tables:      []string{"t1"},
						TabletType:  topodatapb.TabletType_PRIMARY,
					})
				})
				unlock(&err)
				require.NoError(t, err)
			}
			env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.dropped, &queryResult{
				query:  fmt.Sprintf("drop table `vt_%s`.`t1`", tc.dropped),
				result: &querypb.QueryResult{},
				beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
					if tc.loseOnDrop {
						loseKeyspaceLock(env.topoFactory, tc.lose)
					}
				},
			})
			env.tmc.rpcHook = func(ctx context.Context, rpc string) {
				if !tc.loseOnDrop && rpc == "RefreshState" && topo.CheckKeyspaceLocked(ctx, tc.lose) == nil {
					loseKeyspaceLock(env.topoFactory, tc.lose)
				}
			}

			err = tc.run(ctx, env)

			denied := func(keyspace string) bool {
				si, err := env.ts.GetShard(ctx, keyspace, "0")
				require.NoError(t, err)
				control := si.GetTabletControl(topodatapb.TabletType_PRIMARY)
				return control != nil && slices.Contains(control.DeniedTables, "t1")
			}
			for _, keyspace := range tc.wantDenied {
				assert.True(t, denied(keyspace), "the %s denied tables were removed after the %s keyspace lock was lost: %v", keyspace, tc.lose, err)
			}
			for _, keyspace := range tc.wantNotDenied {
				assert.False(t, denied(keyspace), "the %s denied tables were not removed: %v", keyspace, err)
			}
			require.ErrorContains(t, err, tc.lose+" keyspace lock was lost")
		})
	}
}

// disableLockCheckReuse makes every lock check in the per-table loops reach the
// topo server, rather than reusing a recent successful check, until the test
// ends.
func disableLockCheckReuse(t *testing.T) {
	window := lockCheckReuseWindow
	lockCheckReuseWindow = 0
	t.Cleanup(func() { lockCheckReuseWindow = window })
}

// TestReuseRecentLockCheck confirms that a successful lock check is reused
// within the reuse window, and that a failed one is not.
func TestReuseRecentLockCheck(t *testing.T) {
	var checks int
	var lockErr error
	check := reuseRecentLockCheck(func() error {
		checks++
		return lockErr
	})

	require.NoError(t, check())
	require.NoError(t, check())
	assert.Equal(t, 1, checks, "a recent successful check was not reused")

	disableLockCheckReuse(t)
	lockErr = errors.New("keyspace lock was lost")
	require.ErrorContains(t, check(), "lock was lost")
	require.ErrorContains(t, check(), "lock was lost")
	assert.Equal(t, 3, checks, "a failed check was reused")
}

// TestRemoveTablesReusesRecentLockCheck confirms that the per-table lock
// checks reuse a recent successful check, so a table may still be dropped
// right after the lock is lost, but that the VSchema update after the drops
// checks the locks itself and is skipped.
func TestRemoveTablesReusesRecentLockCheck(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)
	ts.tables = []string{"t1", "t2"}
	err = env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name: targetKs.KeyspaceName,
		Keyspace: &vschemapb.Keyspace{Tables: map[string]*vschemapb.Table{
			"t1": {}, "t2": {},
		}},
	})
	require.NoError(t, err)
	vschemaBefore, err := env.ts.GetVSchema(ctx, targetKs.KeyspaceName)
	require.NoError(t, err)
	var removed []string
	for _, table := range ts.tables {
		env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKs.KeyspaceName, &queryResult{
			query:  fmt.Sprintf("drop table `vt_targetks`.`%s`", table),
			result: &querypb.QueryResult{},
			beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
				removed = append(removed, table)
				if table == "t1" {
					loseKeyspaceLock(env.topoFactory, targetKs.KeyspaceName)
				}
			},
		})
	}
	ctx, _, err = env.ts.LockKeyspace(ctx, targetKs.KeyspaceName, "test")
	require.NoError(t, err)
	ctx, _, err = env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
	require.NoError(t, err)

	err = ts.removeTargetTables(ctx, func() error { return checkKeyspaceLocksHeld(ctx, ts, false, false) })

	assert.Equal(t, []string{"t1", "t2"}, removed, "the check before t2 did not reuse the check before t1")
	vschemaAfter, vsErr := env.ts.GetVSchema(ctx, targetKs.KeyspaceName)
	require.NoError(t, vsErr)
	assert.Equal(t, vschemaBefore.String(), vschemaAfter.String(),
		"the VSchema changed after the keyspace lock was lost")
	require.ErrorContains(t, err, "targetks keyspace lock was lost")
}

// TestMoveTablesCompleteCarriesOnWhenKeyspaceLockIsLostDeletingStreams confirms
// that completing a MoveTables workflow finishes once the keyspace locks are
// lost while its target streams are being deleted: a rerun could no longer
// find the workflow to clean up its routing rules.
func TestMoveTablesCompleteCarriesOnWhenKeyspaceLockIsLostDeletingStreams(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	env.tmc.frozen.Store(true)
	env.updateTableRoutingRules(t, ctx, nil, []string{"t1"},
		sourceKs.KeyspaceName, targetKs.KeyspaceName, targetKs.KeyspaceName)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
		query:  "drop table `vt_sourceks`.`t1`",
		result: &querypb.QueryResult{},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKs.KeyspaceName, &queryResult{
		query:  "delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'",
		result: &querypb.QueryResult{},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKs.KeyspaceName, &queryResult{
		query:  "delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			loseKeyspaceLocks(env.topoFactory)
		},
	})
	rrBefore, err := env.ts.GetRoutingRules(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, rrBefore.Rules)

	_, err = env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
		TargetKeyspace: targetKs.KeyspaceName,
		Workflow:       "wf1",
	})

	require.NoError(t, err)
	rrAfter, rrErr := env.ts.GetRoutingRules(ctx)
	require.NoError(t, rrErr)
	assert.Empty(t, rrAfter.Rules, "the routing rules were left behind")
}

// TestReshardCompleteCarriesOnWhenKeyspaceLockIsLostDeletingSourceShards
// confirms that completing a Reshard workflow finishes once the keyspace lock
// is lost while its source shards are being deleted: a rerun could no longer
// find them.
func TestReshardCompleteCarriesOnWhenKeyspaceLockIsLostDeletingSourceShards(t *testing.T) {
	ctx := t.Context()
	env := newReshardLockLostTestEnv(t, ctx)
	ts, _, err := env.ws.getWorkflowState(ctx, env.targetKeyspace.KeyspaceName, "wf1")
	require.NoError(t, err)
	require.Equal(t, binlogdatapb.MigrationType_SHARDS, ts.MigrationType())
	// The traffic is switched: the source shard no longer serves.
	require.NoError(t, env.ts.DeleteSrvKeyspace(ctx, defaultCellName, "ks"))
	// dropSourceShards logs each shard that it deleted.
	ts.logger = logutil.NewCallbackLogger(func(e *logutilpb.Event) {
		if strings.HasPrefix(e.Value, "Deleted shard") {
			loseKeyspaceLocks(env.topoFactory)
		}
	})
	env.tmc.expectVRQuery(startingSourceTabletUID,
		"delete from _vt.vreplication where db_name = 'vt_ks' and workflow = 'wf1_reverse'",
		&sqltypes.Result{})
	var deleted atomic.Int32
	for i := range env.targetKeyspace.ShardNames {
		uid := startingTargetTabletUID + i*tabletUIDStep
		env.tmc.vrQueries[uid] = append(env.tmc.vrQueries[uid], &queryResult{
			query:  "delete from _vt.vreplication where db_name = 'vt_ks' and workflow = 'wf1'",
			result: &querypb.QueryResult{},
			beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
				deleted.Add(1)
			},
		})
	}

	_, err = env.ws.dropSources(ctx, ts, DropTable, false, false, true /* force */, false)

	require.NoError(t, err)
	_, shardErr := env.ts.GetShard(ctx, env.sourceKeyspace.KeyspaceName, "0")
	require.True(t, topo.IsErrType(shardErr, topo.NoNode), "the source shard was not deleted: %v", shardErr)
	assert.EqualValues(t, len(env.targetKeyspace.ShardNames), deleted.Load(), "the target streams were not deleted")
}

// TestSwitchWritesKeepsMirrorRulesWhenKeyspaceLockIsLost confirms that
// switching the writes of a MoveTables workflow whose writes are mirrored
// does not remove the primary mirror rules once its keyspace locks are lost.
func TestSwitchWritesKeepsMirrorRulesWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	ts, state, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)
	err = env.ts.SaveMirrorRules(ctx, &vschemapb.MirrorRules{
		Rules: []*vschemapb.MirrorRule{
			{FromTable: "sourceks.t1", ToTable: "targetks.t1", Percent: 50},
		},
	})
	require.NoError(t, err)
	mrBefore, err := env.ts.GetMirrorRules(ctx)
	require.NoError(t, err)
	state.WritesMirrored = true

	loseKeyspaceLocks(env.topoFactory)
	_, _, err = env.ws.switchWrites(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:    targetKs.KeyspaceName,
		Workflow:    "wf1",
		Direction:   int32(DirectionForward),
		TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
	}, ts, state, time.Second, false)

	mrAfter, mrErr := env.ts.GetMirrorRules(ctx)
	require.NoError(t, mrErr)
	assert.Equal(t, mrBefore.String(), mrAfter.String(),
		"the mirror rules changed after the keyspace locks were lost")
	require.ErrorContains(t, err, "lock was lost")
}

// TestCancelMigrationRevertsSourceDeniedTablesWhenTargetLockIsLost confirms
// that rolling back a failed write switch still removes the source's denied
// tables and refreshes the source tablets when only the target keyspace lock
// is lost: the target's failure does not cancel the source's update.
func TestCancelMigrationRevertsSourceDeniedTablesWhenTargetLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)
	sm, err := BuildStreamMigrator(ctx, ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	lockCtx, unlock, err := env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
	require.NoError(t, err)
	_, err = env.ts.UpdateShardFields(lockCtx, sourceKs.KeyspaceName, "0", func(si *topo.ShardInfo) error {
		return si.UpdateDeniedTables(lockCtx, topo.UpdateDeniedTablesOpts{
			AllowCreate: true,
			Tables:      []string{"t1"},
			TabletType:  topodatapb.TabletType_PRIMARY,
		})
	})
	unlock(&err)
	require.NoError(t, err)
	// Slow down the source tablet refresh so that it runs after the target
	// side has failed.
	env.tmc.refreshStateDelay = 100 * time.Millisecond
	var refreshed atomic.Bool
	env.tmc.rpcHook = func(_ context.Context, rpc string) {
		if rpc == "RefreshState" {
			refreshed.Store(true)
		}
	}
	ctx, _, err = env.ts.LockKeyspace(ctx, targetKs.KeyspaceName, "test")
	require.NoError(t, err)
	ctx, _, err = env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
	require.NoError(t, err)

	loseKeyspaceLock(env.topoFactory, targetKs.KeyspaceName)
	err = ts.cancelMigration(ctx, sm)

	assert.True(t, refreshed.Load(), "the source tablets were not refreshed")
	si, shardErr := env.ts.GetShard(ctx, sourceKs.KeyspaceName, "0")
	require.NoError(t, shardErr)
	control := si.GetTabletControl(topodatapb.TabletType_PRIMARY)
	assert.False(t, control != nil && slices.Contains(control.DeniedTables, "t1"), "the source denied tables were not removed")
	require.ErrorContains(t, err, "targetks keyspace lock was lost")
}

// TestMigrateCancelKeepDataKeepsStreamsWhenKeyspaceLockIsLost confirms that
// cancelling a Migrate workflow with --keep-data does not delete its streams
// once the target keyspace lock is lost while they are being stopped, so that
// the cancel can be run again.
func TestMigrateCancelKeepDataKeepsStreamsWhenKeyspaceLockIsLost(t *testing.T) {
	ctx := t.Context()
	env := newLockLostTestEnv(t, ctx,
		&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
		&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}})
	ts, _, err := env.ws.getWorkflowState(ctx, "targetks", "wf1")
	require.NoError(t, err)
	var deleted atomic.Bool
	env.tmc.expectVRQueryResultOnKeyspaceTablets("targetks", &queryResult{
		query:  "delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			deleted.Store(true)
		},
	})
	loseKeyspaceLocksOn(env, "UpdateVReplicationWorkflow")

	_, err = env.ws.finalizeMigrateWorkflow(ctx, ts, "", true /* cancel */, true /* keepData */, false, false)

	assert.False(t, deleted.Load(), "the streams were deleted after the keyspace lock was lost")
	require.ErrorContains(t, err, "targetks keyspace lock was lost")
}

// TestCancelMigrationKeepsTargetDeniedTablesWhenSourceLockIsLost confirms that
// rolling back a failed write switch does not add the denied tables back on
// the target once the source keyspace lock is lost, even though the target
// lock is still held: another vtctld may have taken the workflow and switched
// the writes to the target, which the denied tables would then block.
func TestCancelMigrationKeepsTargetDeniedTablesWhenSourceLockIsLost(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)
	sm, err := BuildStreamMigrator(ctx, ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	denied := func(keyspace string) bool {
		si, err := env.ts.GetShard(ctx, keyspace, "0")
		require.NoError(t, err)
		control := si.GetTabletControl(topodatapb.TabletType_PRIMARY)
		return control != nil && slices.Contains(control.DeniedTables, "t1")
	}
	require.False(t, denied(targetKs.KeyspaceName))
	ctx, _, err = env.ts.LockKeyspace(ctx, targetKs.KeyspaceName, "test")
	require.NoError(t, err)
	ctx, _, err = env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
	require.NoError(t, err)

	loseKeyspaceLock(env.topoFactory, sourceKs.KeyspaceName)
	err = ts.cancelMigration(ctx, sm)

	assert.False(t, denied(targetKs.KeyspaceName), "the target denied tables were added back after the source keyspace lock was lost")
	require.ErrorContains(t, err, "sourceks keyspace lock was lost")
}

// afterGetFactory is a memorytopo factory whose connections call afterGet
// once a Get of the given path has returned.
type afterGetFactory struct {
	*memorytopo.Factory
	path     string
	afterGet func()
}

func (f *afterGetFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	conn, err := f.Factory.Create(cell, serverAddr, root)
	if err != nil {
		return nil, err
	}
	return &afterGetConn{Conn: conn, factory: f}, nil
}

type afterGetConn struct {
	topo.Conn
	factory *afterGetFactory
}

func (c *afterGetConn) Get(ctx context.Context, filePath string) ([]byte, topo.Version, error) {
	data, version, err := c.Conn.Get(ctx, filePath)
	if filePath == c.factory.path {
		c.factory.afterGet()
	}
	return data, version, err
}

// TestCancelMigrationKeepsTargetDeniedTablesWhenSourceLockIsLostDuringUpdate
// confirms that rolling back a failed write switch does not add the denied
// tables back on the target once the source keyspace lock is lost after the
// first check in cancelMigration passed: between reading the target shard and
// updating it.
func TestCancelMigrationKeepsTargetDeniedTablesWhenSourceLockIsLostDuringUpdate(t *testing.T) {
	ctx := t.Context()
	sourceKs := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
	targetKs := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
	env := newLockLostTestEnv(t, ctx, sourceKs, targetKs)
	var armed, lost atomic.Bool
	hooked, err := topo.NewWithFactory(&afterGetFactory{
		Factory: env.topoFactory,
		path:    "keyspaces/targetks/shards/0/Shard",
		afterGet: func() {
			if armed.Load() && !lost.Swap(true) {
				loseKeyspaceLock(env.topoFactory, sourceKs.KeyspaceName)
			}
		},
	}, "", "")
	require.NoError(t, err)
	env.ws.ts = hooked
	ts, _, err := env.ws.getWorkflowState(ctx, targetKs.KeyspaceName, "wf1")
	require.NoError(t, err)
	sm, err := BuildStreamMigrator(ctx, ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	ctx, _, err = env.ts.LockKeyspace(ctx, targetKs.KeyspaceName, "test")
	require.NoError(t, err)
	ctx, _, err = env.ts.LockKeyspace(ctx, sourceKs.KeyspaceName, "test")
	require.NoError(t, err)

	armed.Store(true)
	err = ts.cancelMigration(ctx, sm)

	require.True(t, lost.Load(), "the target shard was not read")
	require.NoError(t, topo.CheckKeyspaceLocked(ctx, targetKs.KeyspaceName), "the target keyspace lock was lost")
	si, shardErr := env.ts.GetShard(ctx, targetKs.KeyspaceName, "0")
	require.NoError(t, shardErr)
	control := si.GetTabletControl(topodatapb.TabletType_PRIMARY)
	assert.False(t, control != nil && slices.Contains(control.DeniedTables, "t1"),
		"the target denied tables were added back after the source keyspace lock was lost")
	require.ErrorContains(t, err, "sourceks keyspace lock was lost")
}
