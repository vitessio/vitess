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

// TestCreateReverseVReplicationMessage checks that the streams are inserted frozen
// only when recreating the original workflow, and that starting them unfreezes them.
func TestCreateReverseVReplicationMessage(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse=%t", reverse), func(t *testing.T) {
			ctx := t.Context()
			sourceKeyspace := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
			targetKeyspace := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
			env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
			defer env.close()
			env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
				"t1": {TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					{Name: "t1", Schema: "CREATE TABLE t1 (id BIGINT, PRIMARY KEY (id))"},
				}},
			}
			env.tmc.reverse.Store(reverse)
			keyspace, workflow := "targetks", "wf1"
			tabletID, dbname, reverseWorkflow := 100, "vt_sourceks", "wf1_reverse"
			if reverse {
				keyspace, workflow = "sourceks", "wf1_reverse"
				tabletID, dbname, reverseWorkflow = 200, "vt_targetks", "wf1"
			}
			ts, _, err := env.ws.getWorkflowState(ctx, keyspace, workflow)
			require.NoError(t, err)
			env.tmc.expectVRQuery(tabletID, fmt.Sprintf(sqlDeleteWorkflow, encodeString(dbname), encodeString(reverseWorkflow)), &sqltypes.Result{})
			// Give every target a position and use a non-default sub type, so that
			// dropping either from the insert is detected.
			position := "MySQL56/9d10e6ec-07a0-11ee-ae73-8e53f4cf3083:1-97"
			require.NoError(t, ts.ForAllTargets(func(target *MigrationTarget) error {
				target.Position = position
				return nil
			}))
			ts.workflowSubType = binlogdata.VReplicationWorkflowSubType_Partial
			var insertQuery string
			env.tmc.vrQueries[tabletID] = append(env.tmc.vrQueries[tabletID], &queryResult{
				query:  "/insert into _vt.vreplication.*",
				result: sqltypes.ResultToProto3(&sqltypes.Result{}),
				beforeReturnHook: func(_ context.Context, _ *topodatapb.Tablet, query string) {
					insertQuery = query
				},
			})
			require.NoError(t, ts.createReverseVReplication(ctx))
			stmt, err := env.ws.SQLParser().Parse(insertQuery)
			require.NoError(t, err)
			insert := stmt.(*sqlparser.Insert)
			rows := insert.Rows.(sqlparser.Values)
			require.Len(t, rows, 1)
			messageFound := false
			for i, column := range insert.Columns {
				switch column.String() {
				case "message":
					messageFound = true
					assert.Equal(t, "'FROZEN'", sqlparser.String(rows[0][i]))
				case "state":
					assert.Equal(t, "'Stopped'", sqlparser.String(rows[0][i]))
				case "pos":
					assert.Equal(t, encodeString(position), sqlparser.String(rows[0][i]))
				case "workflow_type":
					assert.Equal(t, strconv.Itoa(int(ts.workflowType)), sqlparser.String(rows[0][i]))
				case "workflow_sub_type":
					assert.Equal(t, strconv.Itoa(int(ts.workflowSubType)), sqlparser.String(rows[0][i]))
				}
			}
			assert.Equal(t, reverse, messageFound)
			env.tmc.expectVRQuery(tabletID, fmt.Sprintf("update _vt.vreplication set state='Running', message='' where db_name=%s and workflow=%s",
				encodeString(dbname), encodeString(reverseWorkflow)), &sqltypes.Result{})
			require.NoError(t, ts.startReverseVReplication(ctx))
			assert.Empty(t, env.tmc.vrQueries[tabletID])
		})
	}
}

// TestReverseTrafficFrozenMessageWithoutReverseReplication checks that the frozen
// message is cleared only once the reversal commits.
func TestReverseTrafficFrozenMessageWithoutReverseReplication(t *testing.T) {
	for _, loseLock := range []bool{false, true} {
		t.Run(fmt.Sprintf("loseLock=%t", loseLock), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			sourceKeyspace := &testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}}
			targetKeyspace := &testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}}
			env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
			defer env.close()
			env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
				"t1": {TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					{Name: "t1", Schema: "CREATE TABLE t1 (id BIGINT, PRIMARY KEY (id))"},
				}},
			}
			env.tmc.reverse.Store(true)
			ts, state, err := env.ws.getWorkflowState(ctx, "sourceks", "wf1_reverse")
			require.NoError(t, err)

			env.tmc.expectVRQuery(200, "/select val from _vt.resharding_journal where id=", &sqltypes.Result{})
			for range lockTablesCycles {
				env.tmc.expectVRQuery(200, "LOCK TABLES `t1` READ", &sqltypes.Result{})
			}
			env.tmc.expectVRQuery(100, "/update _vt.vreplication.*stopped for cutover.*", &sqltypes.Result{})
			env.tmc.expectVRQuery(200, "delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'", &sqltypes.Result{})
			var insertQuery string
			env.tmc.vrQueries[200] = append(env.tmc.vrQueries[200], &queryResult{
				query:  "/insert into _vt.vreplication.*",
				result: sqltypes.ResultToProto3(&sqltypes.Result{}),
				beforeReturnHook: func(_ context.Context, _ *topodatapb.Tablet, query string) {
					insertQuery = query
					if loseLock {
						env.topoFactory.AddOperationError(memorytopo.CheckLock, "^keyspaces/", errors.New("lock lease expired"))
					}
				},
			})
			if !loseLock {
				env.tmc.expectVRQuery(200, "/insert into _vt.resharding_journal.*", &sqltypes.Result{})
				// Successful reversal must clear the temporary marker, but must
				// not start replication when it was explicitly disabled.
				env.tmc.expectVRQuery(200, "update _vt.vreplication set message='' where db_name='vt_targetks' and workflow='wf1'", &sqltypes.Result{})
				env.tmc.expectVRQuery(100, "update _vt.vreplication set message = 'FROZEN' where db_name='vt_sourceks' and workflow='wf1_reverse'", &sqltypes.Result{})
			}
			_, _, err = env.ws.switchWrites(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
				EnableReverseReplication: false,
			}, ts, state, 30*time.Second, false)
			if loseLock {
				require.ErrorContains(t, err, "locks were lost: targetks keyspace lock was lost: lock lease expired")
				require.NotContains(t, err.Error(), "cancel migration failed")
			} else {
				require.NoError(t, err)
			}
			assert.Contains(t, insertQuery, "message")
			assert.Contains(t, insertQuery, "'FROZEN'")
			// In the lock-loss case no journal, rollback, or unfreeze query is
			// expected after the insert.
			assert.Empty(t, env.tmc.vrQueries[100])
			assert.Empty(t, env.tmc.vrQueries[200])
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
