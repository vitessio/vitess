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
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

type testTrafficSwitcher struct {
	trafficSwitcher
	sourceKeyspaceSchema *vindexes.KeyspaceSchema
}

func (tts *testTrafficSwitcher) SourceKeyspaceSchema() *vindexes.KeyspaceSchema {
	return tts.sourceKeyspaceSchema
}

func TestReverseWorkflowName(t *testing.T) {
	tests := []struct {
		in  string
		out string
	}{
		{
			in:  "aa",
			out: "aa_reverse",
		},
		{
			in:  "aa_reverse",
			out: "aa",
		},
		{
			in:  "aa_reverse_aa",
			out: "aa_reverse_aa_reverse",
		},
	}
	for _, test := range tests {
		got := ReverseWorkflowName(test.in)
		assert.Equal(t, test.out, got)
	}
}

// TestSwitchTrafficPositionHandling confirms that if any writes are somehow
// executed against the source between the stop source writes and wait for
// catchup steps, that we have the correct position and do not lose the write(s).
func TestTrafficSwitchPositionHandling(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)
	sw := &switcher{ts: ts, s: env.ws}

	lockCtx, sourceUnlock, lockErr := sw.lockKeyspace(ctx, ts.SourceKeyspaceName(), "test")
	require.NoError(t, lockErr)
	ctx = lockCtx
	defer sourceUnlock(&err)
	lockCtx, targetUnlock, lockErr := sw.lockKeyspace(ctx, ts.TargetKeyspaceName(), "test")
	require.NoError(t, lockErr)
	ctx = lockCtx
	defer targetUnlock(&err)

	err = ts.stopSourceWrites(ctx)
	require.NoError(t, err)

	// Now we simulate a write on the source.
	newPosition := position[:strings.LastIndex(position, "-")+1]
	oldSeqNo, err := strconv.Atoi(position[strings.LastIndex(position, "-")+1:])
	require.NoError(t, err)
	newPosition = fmt.Sprintf("%s%d", newPosition, oldSeqNo+1)
	env.tmc.setPrimaryPosition(env.tablets[sourceKeyspaceName][startingSourceTabletUID], newPosition)

	// And confirm that we picked up the new position.
	err = ts.gatherSourcePositions(ctx)
	require.NoError(t, err)
	err = ts.ForAllSources(func(ms *MigrationSource) error {
		require.Equal(t, newPosition, ms.Position)
		return nil
	})
	require.NoError(t, err)
}

func TestAddTenantFilter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name: targetKeyspaceName,
		Keyspace: &vschema.Keyspace{
			MultiTenantSpec: &vschema.MultiTenantSpec{
				TenantIdColumnName: "tenant_id",
				TenantIdColumnType: sqltypes.Int64,
			},
		},
	})
	require.NoError(t, err)

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)

	ts.options.TenantId = "123"

	filter, err := ts.addTenantFilter(ctx, fmt.Sprintf("select * from %s where id < 5", tableName))
	require.NoError(t, err)
	assert.Equal(t, "select * from t1 where tenant_id = 123 and id < 5", filter)
}

func TestChangeShardRouting(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)

	err = env.ws.ts.UpdateSrvKeyspace(ctx, "cell", targetKeyspaceName, &topodatapb.SrvKeyspace{
		Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
			{
				ShardReferences: []*topodatapb.ShardReference{
					{
						Name: "0",
					},
				},
			},
		},
	})
	require.NoError(t, err)

	err = env.ws.ts.UpdateSrvKeyspace(ctx, "cell", sourceKeyspaceName, &topodatapb.SrvKeyspace{
		Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
			{
				ShardReferences: []*topodatapb.ShardReference{
					{
						Name: "0",
					},
				},
			},
		},
	})
	require.NoError(t, err)

	ctx, _, err = env.ws.ts.LockShard(ctx, targetKeyspaceName, "0", "targetks0")
	require.NoError(t, err)

	ctx, _, err = env.ws.ts.LockKeyspace(ctx, targetKeyspaceName, "targetks0")
	require.NoError(t, err)

	err = ts.changeShardRouting(ctx)
	require.NoError(t, err)

	sourceShardInfo, err := env.ws.ts.GetShard(ctx, sourceKeyspaceName, "0")
	require.NoError(t, err)
	assert.False(t, sourceShardInfo.IsPrimaryServing, "source shard shouldn't have it's primary serving after changeShardRouting() is called.")

	targetShardInfo, err := env.ws.ts.GetShard(ctx, targetKeyspaceName, "0")
	require.NoError(t, err)
	assert.True(t, targetShardInfo.IsPrimaryServing, "target shard should have it's primary serving after changeShardRouting() is called.")
}

func TestAddParticipatingTablesToKeyspace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)

	err = ts.addParticipatingTablesToKeyspace(ctx, sourceKeyspaceName, "")
	require.NoError(t, err)

	vs, err := env.ts.GetVSchema(ctx, sourceKeyspaceName)
	require.NoError(t, err)
	assert.NotNil(t, vs.Tables["t1"])
	assert.Empty(t, vs.Tables["t1"])

	specs := `{"t1":{"column_vindexes":[{"column":"col1","name":"v1"}, {"column":"col2","name":"v2"}]},"t2":{"column_vindexes":[{"column":"col2","name":"v2"}]}}`
	err = ts.addParticipatingTablesToKeyspace(ctx, sourceKeyspaceName, specs)
	require.NoError(t, err)

	vs, err = env.ts.GetVSchema(ctx, sourceKeyspaceName)
	require.NoError(t, err)
	require.NotNil(t, vs.Tables["t1"])
	require.NotNil(t, vs.Tables["t2"])
	assert.Len(t, vs.Tables["t1"].ColumnVindexes, 2)
	assert.Len(t, vs.Tables["t2"].ColumnVindexes, 1)
}

func TestCancelMigration_TABLES(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: "sourceks",
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: "targetks",
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	testCases := []struct {
		name string
		// reverse cancels a ReverseTraffic: a forward switch of the reverse
		// workflow, whose own reverse workflow is the original one.
		reverse bool
		// sourceShards are the source keyspace's shards; the default is "0".
		sourceShards []string
		// originalStreams are the original workflow's streams that the
		// target tablet still has; nil leaves them all in place.
		originalStreams []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream
		// The queries cancelMigration must run on each tablet, in order.
		queries map[int][]string
	}{
		{
			name: "SwitchTraffic",
			queries: map[int][]string{
				200: {"update _vt.vreplication set state='Running', message='' where db_name='vt_targetks' and workflow='wf1'"},
				100: {"delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'"},
			},
		},
		{
			// The original workflow must be frozen again, not deleted.
			name:    "ReverseTraffic",
			reverse: true,
			queries: map[int][]string{
				100: {"update _vt.vreplication set state='Running', message='' where db_name='vt_sourceks' and workflow='wf1_reverse'"},
				200: {"update _vt.vreplication set message = 'FROZEN' where db_name='vt_targetks' and workflow='wf1'"},
			},
		},
		{
			// The original workflow's rows must be recreated, then frozen.
			name:            "ReverseTraffic after the original workflow's rows were deleted",
			reverse:         true,
			originalStreams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{},
			queries: map[int][]string{
				100: {"update _vt.vreplication set state='Running', message='' where db_name='vt_sourceks' and workflow='wf1_reverse'"},
				200: {
					"delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'",
					"/insert into _vt.vreplication.*'wf1'.*",
					"update _vt.vreplication set message = 'FROZEN' where db_name='vt_targetks' and workflow='wf1'",
				},
			},
		},
		{
			// Two source shards merged into one target shard give the original
			// workflow one row per source shard on it. If the switch had
			// recreated only one of them, all of them must be recreated.
			name:            "ReverseTraffic after only some of the original workflow's rows were recreated",
			reverse:         true,
			sourceShards:    []string{"-80", "80-"},
			originalStreams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{{Id: 1}},
			queries: map[int][]string{
				100: {"update _vt.vreplication set state='Running', message='' where db_name='vt_sourceks' and workflow='wf1_reverse'"},
				110: {"update _vt.vreplication set state='Running', message='' where db_name='vt_sourceks' and workflow='wf1_reverse'"},
				200: {
					"delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'",
					"/insert into _vt.vreplication.*'wf1'.*",
					"/insert into _vt.vreplication.*'wf1'.*",
					"update _vt.vreplication set message = 'FROZEN' where db_name='vt_targetks' and workflow='wf1'",
				},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := ctx
			sourceKeyspace := *sourceKeyspace
			if tc.sourceShards != nil {
				sourceKeyspace.ShardNames = tc.sourceShards
			}
			env := newTestEnv(t, ctx, defaultCellName, &sourceKeyspace, targetKeyspace)
			defer env.close()
			env.tmc.schema = schema

			keyspace, workflow := targetKeyspace.KeyspaceName, workflowName
			if tc.reverse {
				env.tmc.reverse.Store(true)
				keyspace, workflow = sourceKeyspace.KeyspaceName, ReverseWorkflowName(workflowName)
			}
			ts, _, err := env.ws.getWorkflowState(ctx, keyspace, workflow)
			require.NoError(t, err)

			sm, err := BuildStreamMigrator(ctx, ts, false, sqlparser.NewTestParser())
			require.NoError(t, err)

			if tc.originalStreams != nil {
				env.tmc.expectReadVReplicationWorkflowRequest(200, &readVReplicationWorkflowRequestResponse{
					req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{Workflow: workflowName},
					res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{Streams: tc.originalStreams},
				})
			}
			for tabletID, queries := range tc.queries {
				for _, query := range queries {
					env.tmc.expectVRQuery(tabletID, query, &sqltypes.Result{})
				}
			}

			ctx, _, err = env.ts.LockKeyspace(ctx, targetKeyspace.KeyspaceName, "test")
			require.NoError(t, err)

			ctx, _, err = env.ts.LockKeyspace(ctx, sourceKeyspace.KeyspaceName, "test")
			require.NoError(t, err)

			err = topo.CheckKeyspaceLocked(ctx, ts.targetKeyspace)
			require.NoError(t, err)

			err = topo.CheckKeyspaceLocked(ctx, ts.sourceKeyspace)
			require.NoError(t, err)

			err = ts.cancelMigration(ctx, sm)
			require.NoError(t, err)

			// Expect the queries to be cleared
			for tabletID := range tc.queries {
				assert.Empty(t, env.tmc.vrQueries[tabletID])
			}
		})
	}
}

// TestCreateReverseVReplicationBuildError confirms that when the reverse
// streams cannot be built, the existing ones are not deleted first.
func TestCreateReverseVReplicationBuildError(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	sourceKeyspace := &testKeyspace{
		KeyspaceName: "sourceks",
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: "targetks",
		ShardNames:   []string{"0"},
	}
	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		"t1": {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{Name: "t1", Schema: "CREATE TABLE t1 (id BIGINT, PRIMARY KEY (id))"},
			},
		},
	}
	// The reverse filter for t1 needs its vindex in the sharded source
	// keyspace's vschema, which does not have it.
	require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name:     sourceKeyspace.KeyspaceName,
		Keyspace: &vschema.Keyspace{Sharded: true},
	}))

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspace.KeyspaceName, "wf1")
	require.NoError(t, err)

	// No queries are expected, so deleting the reverse streams would fail
	// with a different error.
	err = ts.createReverseVReplication(ctx)
	require.ErrorContains(t, err, "table t1 not found in vschema")
}

func TestCancelMigration_SHARDS(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: "sourceks",
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: "targetks",
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspace.KeyspaceName, workflowName)
	require.NoError(t, err)
	ts.migrationType = binlogdata.MigrationType_SHARDS

	sm, err := BuildStreamMigrator(ctx, ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)

	env.tmc.expectVRQuery(100, "update /*vt+ ALLOW_UNSAFE_VREPLICATION_WRITE */ _vt.vreplication set state='Running', stop_pos=null, message='' where db_name='vt_sourceks' and workflow != 'wf1_reverse' and workflow_type != 5", &sqltypes.Result{})
	env.tmc.expectVRQuery(200, "update _vt.vreplication set state='Running', message='' where db_name='vt_targetks' and workflow='wf1'", &sqltypes.Result{})
	env.tmc.expectVRQuery(100, "delete from _vt.vreplication where db_name = 'vt_sourceks' and workflow = 'wf1_reverse'", &sqltypes.Result{})

	ctx, _, err = env.ts.LockKeyspace(ctx, targetKeyspace.KeyspaceName, "test")
	require.NoError(t, err)

	ctx, _, err = env.ts.LockKeyspace(ctx, sourceKeyspace.KeyspaceName, "test")
	require.NoError(t, err)

	err = topo.CheckKeyspaceLocked(ctx, ts.targetKeyspace)
	require.NoError(t, err)

	err = topo.CheckKeyspaceLocked(ctx, ts.sourceKeyspace)
	require.NoError(t, err)

	err = ts.cancelMigration(ctx, sm)
	require.NoError(t, err)

	// Expect the queries to be cleared
	assert.Empty(t, env.tmc.vrQueries[100])
	assert.Empty(t, env.tmc.vrQueries[200])
}

func TestDeleteRoutingRulesPreservesUnrelated(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)

	rules := map[string][]string{
		tableName:                            {fmt.Sprintf("%s.%s", sourceKeyspaceName, tableName)},
		tableName + "@replica":               {fmt.Sprintf("%s.%s", sourceKeyspaceName, tableName)},
		sourceKeyspaceName + "." + tableName: {fmt.Sprintf("%s.%s", sourceKeyspaceName, tableName)},
		targetKeyspaceName + "." + tableName: {fmt.Sprintf("%s.%s", sourceKeyspaceName, tableName)},
		"unrelated":                          {"otherks.unrelated"},
	}
	require.NoError(t, topotools.SaveRoutingRules(ctx, env.ts, rules))

	err = ts.deleteRoutingRules(ctx)
	require.NoError(t, err)

	got, err := topotools.GetRoutingRules(ctx, env.ts)
	require.NoError(t, err)
	require.Equal(t, map[string][]string{
		"unrelated": {"otherks.unrelated"},
	}, got)
}

func TestDeleteMirrorRulesPreservesUnrelated(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)

	rules := map[string]map[string]float32{
		sourceKeyspaceName + "." + tableName: {
			targetKeyspaceName + "." + tableName: 100,
			"other_target." + tableName:          50,
		},
		sourceKeyspaceName + "." + tableName + "@replica": {
			targetKeyspaceName + "." + tableName: 100,
		},
		sourceKeyspaceName + "." + tableName + "@rdonly": {
			targetKeyspaceName + "." + tableName: 100,
		},
		"otherks.unrelated": {
			"anotherks.unrelated": 25,
		},
	}
	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, rules))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))

	err = ts.deleteMirrorRules(ctx)
	require.NoError(t, err)

	got, err := topotools.GetMirrorRules(ctx, env.ts)
	require.NoError(t, err)
	require.Equal(t, map[string]map[string]float32{
		sourceKeyspaceName + "." + tableName: {
			"other_target." + tableName: 50,
		},
		"otherks.unrelated": {
			"anotherks.unrelated": 25,
		},
	}, got)

	srvVSchema, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
	require.NoError(t, err)
	require.Equal(t, got, topotools.GetMirrorRulesMap(srvVSchema.GetMirrorRules()))
}

func TestDeleteMirrorRulesRebuildsOnRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)

	rules := map[string]map[string]float32{
		sourceKeyspaceName + "." + tableName: {targetKeyspaceName + "." + tableName: 100},
	}
	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, rules))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))

	rebuildErr := errors.New("cell unavailable")
	env.topoFactory.AddOperationError(memorytopo.Update, topo.SrvVSchemaFile, rebuildErr)

	// First attempt: the global save succeeds but the per-cell update fails.
	require.ErrorContains(t, ts.deleteMirrorRules(ctx), rebuildErr.Error())
	got, err := topotools.GetMirrorRules(ctx, env.ts)
	require.NoError(t, err)
	require.Empty(t, got)
	srv, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
	require.NoError(t, err)
	require.NotEmpty(t, srv.GetMirrorRules().GetRules())

	// Retry: nothing is left to remove globally, but the cell update must still
	// run and fail, rather than report success and let the caller delete the
	// streams.
	require.ErrorContains(t, ts.deleteMirrorRules(ctx), rebuildErr.Error())
}

// TestDeleteMirrorRulesSkipsCellsWithoutRules verifies that deleteMirrorRules
// removes the workflow's rules from the global topology without rebuilding any
// cell when no cell's SrvVSchema still contains them.
func TestDeleteMirrorRulesSkipsCellsWithoutRules(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"0"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	// Mirror rules exist only in the global topology; no cell's SrvVSchema has
	// them, so deleteMirrorRules must not rebuild any cell.
	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		"sourceks.t1": {"targetks.t1": 100},
	}))
	env.topoFactory.AddOperationError(memorytopo.Update, topo.SrvVSchemaFile, errors.New("cell unavailable"))

	require.NoError(t, ts.deleteMirrorRules(ctx))

	got, err := topotools.GetMirrorRules(ctx, env.ts)
	require.NoError(t, err)
	require.Empty(t, got)
}

// TestDeleteMirrorRulesFailsOnMissingCellSrvVSchema verifies that a missing
// cell SrvVSchema fails deleteMirrorRules instead of being skipped or rebuilt
// from global topology (which could publish unsafe target routes or an
// unrestored vschema).
func TestDeleteMirrorRulesFailsOnMissingCellSrvVSchema(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"0"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))
	require.NoError(t, env.ts.DeleteSrvVSchema(ctx, defaultCellName))

	err := ts.deleteMirrorRules(ctx)
	require.ErrorContains(t, err, "failed to update SrvVSchema in cell")
	require.ErrorContains(t, err, "node doesn't exist")
}

// TestDeleteMirrorRulesFailsOnCellSrvVSchemaReadError verifies that a failure
// to read a cell's SrvVSchema fails deleteMirrorRules instead of being ignored,
// since the cancellation must not proceed while a cell may still mirror.
func TestDeleteMirrorRulesFailsOnCellSrvVSchemaReadError(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"0"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		"sourceks.t1": {"targetks.t1": 100},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))

	readErr := errors.New("cell read failed")
	env.topoFactory.AddOperationError(memorytopo.Get, topo.SrvVSchemaFile, readErr)

	err := ts.deleteMirrorRules(ctx)
	require.ErrorContains(t, err, readErr.Error())
	require.ErrorContains(t, err, "failed to update SrvVSchema in cell")
}

// TestDeleteMirrorRulesOnlyUpdatesCellsWithRules verifies that
// deleteMirrorRules only updates cells whose SrvVSchema still contains the
// workflow's mirror rules, leaving other cells and the affected cell's other
// fields untouched.
func TestDeleteMirrorRulesOnlyUpdatesCellsWithRules(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	sourceKeyspace := &testKeyspace{
		KeyspaceName: "sourceks",
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: "targetks",
		ShardNames:   []string{"0"},
	}
	env := newTestEnvWithCells(t, ctx, []string{defaultCellName, "cell2"}, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		"t1": {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   "t1",
				Schema: "CREATE TABLE t1 (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))",
			}},
		},
	}

	// Put an unrelated mirror rule in cell2's SrvVSchema, which has none of the
	// workflow's rules and must be left untouched.
	require.NoError(t, env.ts.UpdateSrvVSchema(ctx, "cell2", &vschema.SrvVSchema{
		RoutingRules: &vschema.RoutingRules{},
		MirrorRules: &vschema.MirrorRules{
			Rules: []*vschema.MirrorRule{{FromTable: "otherks.t1", ToTable: "anotherks.t1", Percent: 50}},
		},
	}))
	require.NoError(t, topotools.SaveRoutingRules(ctx, env.ts, map[string][]string{
		"t1@rdonly": {"otherks.t1"},
	}))
	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		"sourceks.t1": {"targetks.t1": 100},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, []string{defaultCellName}))

	ts, _, err := env.ws.getWorkflowState(ctx, "targetks", "wf1")
	require.NoError(t, err)
	require.NoError(t, ts.deleteMirrorRules(ctx))

	cell1SrvVSchema, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
	require.NoError(t, err)
	require.Empty(t, cell1SrvVSchema.GetMirrorRules().GetRules())
	require.Equal(t, map[string][]string{
		"t1@rdonly": {"otherks.t1"},
	}, topotools.GetRoutingRulesMap(cell1SrvVSchema.GetRoutingRules()))

	cell2SrvVSchema, err := env.ts.GetSrvVSchema(ctx, "cell2")
	require.NoError(t, err)
	require.Equal(t, map[string]map[string]float32{
		"otherks.t1": {"anotherks.t1": 50},
	}, topotools.GetMirrorRulesMap(cell2SrvVSchema.GetMirrorRules()))
}

// TestDeleteMirrorRulesSkipsReshard verifies that deleteMirrorRules is a no-op
// for Reshard workflows even if matching mirror rules exist.
func TestDeleteMirrorRulesSkipsReshard(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"0"}, "targetks", []string{"80-"}, "wf1")
	defer env.close()
	ts.migrationType = binlogdata.MigrationType_SHARDS

	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		"sourceks.t1": {"targetks.t1": 100},
	}))
	env.topoFactory.AddOperationError(memorytopo.Update, topo.SrvVSchemaFile, errors.New("should not rebuild"))

	require.NoError(t, ts.removeMirrorRules(ctx))
	require.NoError(t, ts.deleteMirrorRules(ctx))

	got, err := topotools.GetMirrorRules(ctx, env.ts)
	require.NoError(t, err)
	require.Equal(t, map[string]map[string]float32{
		"sourceks.t1": {"targetks.t1": 100},
	}, got)
}

// TestDeleteMirrorRulesSaveError verifies that deleteMirrorRules surfaces a
// SaveMirrorRules failure and leaves the existing rules intact.
func TestDeleteMirrorRulesSaveError(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"0"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		"sourceks.t1": {"targetks.t1": 100},
		"otherks.t1":  {"anotherks.t1": 25},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))

	saveErr := errors.New("mirror rules update failed")
	env.topoFactory.AddOperationError(memorytopo.Update, topo.MirrorRulesFile, saveErr)
	require.ErrorContains(t, ts.deleteMirrorRules(ctx), saveErr.Error())

	got, err := topotools.GetMirrorRules(ctx, env.ts)
	require.NoError(t, err)
	require.Equal(t, map[string]map[string]float32{
		"sourceks.t1": {"targetks.t1": 100},
		"otherks.t1":  {"anotherks.t1": 25},
	}, got)
}

// TestDeleteMirrorRulesSkipsPartialAndMultiTenant verifies that mirror-rule
// cleanup is skipped for partial and multi-tenant workflows, which cannot have
// mirror rules, even when a cell's SrvVSchema is missing.
func TestDeleteMirrorRulesSkipsPartialAndMultiTenant(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"0"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	require.NoError(t, env.ts.DeleteSrvVSchema(ctx, defaultCellName))

	ts.isPartialMigration = true
	require.NoError(t, ts.deleteMirrorRules(ctx))
	dr := switcherDryRun{ts: ts, drLog: NewLogRecorder()}
	require.NoError(t, dr.deleteMirrorRules(ctx))
	ts.isPartialMigration = false

	ts.options = &vtctldatapb.WorkflowOptions{TenantId: "123"}
	require.NoError(t, ts.deleteMirrorRules(ctx))
	require.NoError(t, dr.deleteMirrorRules(ctx))
}

func TestDeleteShardRoutingRulesPreservesUnrelated(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)
	ts.isPartialMigration = true

	require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, map[string]string{
		fmt.Sprintf("%s.%s", targetKeyspaceName, "0"): sourceKeyspaceName,
		"otherks.0": "otherks",
	}))

	err = ts.deleteShardRoutingRules(ctx)
	require.NoError(t, err)

	got, err := topotools.GetShardRoutingRules(ctx, env.ts)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"otherks.0": "otherks",
	}, got)
}

func TestDeleteKeyspaceRoutingRulesPreservesUnrelated(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		},
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)
	ts.options = &vtctldatapb.WorkflowOptions{TenantId: "tenant"}

	rules := map[string]string{
		sourceKeyspaceName:              targetKeyspaceName,
		sourceKeyspaceName + "@replica": targetKeyspaceName,
		sourceKeyspaceName + "@rdonly":  targetKeyspaceName,
		"otherks":                       "otherks",
	}
	require.NoError(t, topotools.UpdateKeyspaceRoutingRules(ctx, env.ts, "test", func(ctx context.Context, existing *map[string]string) error {
		maps.Copy((*existing), rules)
		return nil
	}))

	err = ts.deleteKeyspaceRoutingRules(ctx)
	require.NoError(t, err)

	got, err := topotools.GetKeyspaceRoutingRules(ctx, env.ts)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"otherks": "otherks",
	}, got)
}
