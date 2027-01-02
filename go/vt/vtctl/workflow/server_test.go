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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/ptr"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/textutil"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	allTabletTypes = []topodatapb.TabletType{
		topodatapb.TabletType_PRIMARY,
		topodatapb.TabletType_REPLICA,
		topodatapb.TabletType_RDONLY,
	}

	roTabletTypes = []topodatapb.TabletType{
		topodatapb.TabletType_REPLICA,
		topodatapb.TabletType_RDONLY,
	}
)

type fakeTMC struct {
	tmclient.TabletManagerClient
	vrepQueriesByTablet map[string]map[string]*querypb.QueryResult
}

func (fake *fakeTMC) VReplicationExec(ctx context.Context, tablet *topodatapb.Tablet, query string) (*querypb.QueryResult, error) {
	alias := topoproto.TabletAliasString(tablet.Alias)
	tabletQueries, ok := fake.vrepQueriesByTablet[alias]
	if !ok {
		return nil, fmt.Errorf("no query map registered on fake for %s", alias)
	}

	p3qr, ok := tabletQueries[query]
	if !ok {
		return nil, fmt.Errorf("no result on fake for query %q on tablet %s", query, alias)
	}

	return p3qr, nil
}

func TestCheckReshardingJournalExistsOnTablet(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
	}
	journal := &binlogdatapb.Journal{
		Id:            1,
		MigrationType: binlogdatapb.MigrationType_SHARDS,
		Tables:        []string{"t1", "t2"},
	}
	journalBytes, err := prototext.Marshal(journal)
	require.NoError(t, err, "could not marshal journal %+v into bytes", journal)

	// get some bytes that will fail to unmarshal into a binlogdatapb.Journal
	tabletBytes, err := prototext.Marshal(tablet)
	require.NoError(t, err, "could not marshal tablet %+v into bytes", tablet)

	p3qr := sqltypes.ResultToProto3(sqltypes.MakeTestResult([]*querypb.Field{
		{
			Name: "val",
			Type: querypb.Type_BLOB,
		},
	}, string(journalBytes)))

	tests := []struct {
		name        string
		tablet      *topodatapb.Tablet
		result      *querypb.QueryResult
		journal     *binlogdatapb.Journal
		shouldExist bool
		shouldErr   bool
	}{
		{
			name:        "journal exists",
			tablet:      tablet,
			result:      p3qr,
			shouldExist: true,
			journal:     journal,
		},
		{
			name:        "journal does not exist",
			tablet:      tablet,
			result:      sqltypes.ResultToProto3(sqltypes.MakeTestResult(nil)),
			journal:     &binlogdatapb.Journal{},
			shouldExist: false,
		},
		{
			name:   "cannot unmarshal into journal",
			tablet: tablet,
			result: sqltypes.ResultToProto3(sqltypes.MakeTestResult([]*querypb.Field{
				{
					Name: "val",
					Type: querypb.Type_BLOB,
				},
			}, string(tabletBytes))),
			shouldErr: true,
		},
		{
			name: "VReplicationExec fails on tablet",
			tablet: &topodatapb.Tablet{ // Here we use a different tablet to force the fake to return an error
				Alias: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tmc := &fakeTMC{
				vrepQueriesByTablet: map[string]map[string]*querypb.QueryResult{
					topoproto.TabletAliasString(tablet.Alias): { // always use the tablet shared by these tests cases
						"select val from _vt.resharding_journal where id=1": tt.result,
					},
				},
			}

			ws := NewServer(vtenv.NewTestEnv(), nil, tmc)
			journal, exists, err := ws.CheckReshardingJournalExistsOnTablet(ctx, tt.tablet, 1)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)

			existAssertionMsg := "expected journal to "
			if tt.shouldExist {
				existAssertionMsg += "already exist on tablet"
			} else {
				existAssertionMsg += "not exist"
			}

			assert.Equal(t, tt.shouldExist, exists, existAssertionMsg)
			utils.MustMatch(t, tt.journal, journal, "journal in resharding_journal did not match")
		})
	}
}

func TestMoveTablesComplete(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	table1Name := "t1"
	table2Name := "t1_2"
	table3Name := "t1_3"
	tableTemplate := "CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"
	lockName := fmt.Sprintf("%s/%s", targetKeyspaceName, workflowName)
	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		table1Name: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   table1Name,
					Schema: fmt.Sprintf(tableTemplate, table1Name),
				},
			},
		},
		table2Name: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   table2Name,
					Schema: fmt.Sprintf(tableTemplate, table2Name),
				},
			},
		},
		table3Name: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   table3Name,
					Schema: fmt.Sprintf(tableTemplate, table3Name),
				},
			},
		},
	}

	// logs is set by the case that checks what is logged.
	var logs *logtest.Logs

	testcases := []struct {
		name                            string
		sourceKeyspace, targetKeyspace  *testKeyspace
		preFunc                         func(t *testing.T, env *testEnv)
		req                             *vtctldatapb.MoveTablesCompleteRequest
		expectedSourceQueries           []*queryResult
		expectedTargetQueries           []*queryResult
		readVReplicationWorkflowRequest *readVReplicationWorkflowRequestResponse
		trafficNotSwitched              bool
		want                            *vtctldatapb.MoveTablesCompleteResponse
		wantErr                         string
		postFunc                        func(t *testing.T, env *testEnv)
	}{
		{
			name: "basic",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace: targetKeyspaceName,
				Workflow:       workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", sourceKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", sourceKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", sourceKeyspaceName, table3Name),
					result: &querypb.QueryResult{},
				},
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						targetKeyspaceName, workflowName),
					result: &querypb.QueryResult{},
				},
			},
			want: &vtctldatapb.MoveTablesCompleteResponse{
				Summary: fmt.Sprintf("Successfully completed the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
			},
		},
		{
			name: "keep routing rules and data",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace:   targetKeyspaceName,
				Workflow:         workflowName,
				KeepRoutingRules: true,
				KeepData:         new(true),
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						targetKeyspaceName, workflowName),
					result: &querypb.QueryResult{},
				},
			},
			postFunc: func(t *testing.T, env *testEnv) {
				env.confirmRoutingAllTablesToTarget(t)
			},
			want: &vtctldatapb.MoveTablesCompleteResponse{
				Summary: fmt.Sprintf("Successfully completed the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
			},
		},
		{
			name: "rename tables",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace: targetKeyspaceName,
				Workflow:       workflowName,
				RenameTables:   true,
			},
			expectedSourceQueries: []*queryResult{
				{
					query:  fmt.Sprintf("rename table `vt_%s`.`%s` TO `vt_%s`.`_%s_old`", sourceKeyspaceName, table1Name, sourceKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("rename table `vt_%s`.`%s` TO `vt_%s`.`_%s_old`", sourceKeyspaceName, table2Name, sourceKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("rename table `vt_%s`.`%s` TO `vt_%s`.`_%s_old`", sourceKeyspaceName, table3Name, sourceKeyspaceName, table3Name),
					result: &querypb.QueryResult{},
				},
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						targetKeyspaceName, workflowName),
					result: &querypb.QueryResult{},
				},
			},
			want: &vtctldatapb.MoveTablesCompleteResponse{
				Summary: fmt.Sprintf("Successfully completed the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
			},
		},
		{
			name: "ignore source keyspace",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace:       targetKeyspaceName,
				Workflow:             workflowName,
				IgnoreSourceKeyspace: true,
			},
			preFunc: func(t *testing.T, env *testEnv) {
				err := env.ts.DeleteKeyspace(ctx, sourceKeyspaceName)
				require.NoError(t, err)
			},
			postFunc: func(t *testing.T, env *testEnv) {
				err := env.ts.CreateKeyspace(ctx, sourceKeyspaceName, &topodatapb.Keyspace{})
				require.NoError(t, err)
			},
			expectedTargetQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						targetKeyspaceName, workflowName),
					result: &querypb.QueryResult{},
				},
			},
			want: &vtctldatapb.MoveTablesCompleteResponse{
				Summary: fmt.Sprintf("Successfully completed the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
			},
		},
		{
			// Mirrors the "migrate reverse workflow..." case in TestWorkflowDelete but for
			// the MoveTablesComplete (non-cancel) finalize path. With cancel=false the
			// TypeMigrate branch never drops data, but we still want to confirm that the
			// resolved keep-data default plumbs the warning through on the response.
			name: "migrate reverse workflow defaults keep-data and returns warning",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace: targetKeyspaceName,
				Workflow:       workflowName + "_reverse",
			},
			expectedTargetQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						targetKeyspaceName, workflowName+"_reverse"),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName + "_reverse",
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName + "_reverse",
					WorkflowType: binlogdatapb.VReplicationWorkflowType_Migrate,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{Match: table1Name},
										{Match: table2Name},
									},
								},
							},
						},
					},
				},
			},
			want: &vtctldatapb.MoveTablesCompleteResponse{
				Summary: fmt.Sprintf("Successfully completed the %s workflow in the %s keyspace",
					workflowName+"_reverse", targetKeyspaceName),
				Warnings: []string{
					fmt.Sprintf("Workflow %s is a reverse workflow; keeping data by default. Explicitly set keep_data=false or pass --keep-data=false to remove the data.", workflowName+"_reverse"),
				},
			},
			// The TypeMigrate complete path does not clean up the routing rules seeded
			// by the test runner, so override the default post checks with a no-op.
			postFunc: func(t *testing.T, env *testEnv) {},
		},
		{
			// Verify that callers can still force the destructive path on a reverse
			// workflow by passing keep_data=false explicitly, and that the warning is
			// suppressed in that case so the response matches the legacy shape.
			name: "migrate reverse workflow with explicit keep-data=false returns no warning",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace: targetKeyspaceName,
				Workflow:       workflowName + "_reverse",
				KeepData:       new(false),
			},
			expectedTargetQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						targetKeyspaceName, workflowName+"_reverse"),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName + "_reverse",
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName + "_reverse",
					WorkflowType: binlogdatapb.VReplicationWorkflowType_Migrate,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{Match: table1Name},
										{Match: table2Name},
									},
								},
							},
						},
					},
				},
			},
			want: &vtctldatapb.MoveTablesCompleteResponse{
				Summary: fmt.Sprintf("Successfully completed the %s workflow in the %s keyspace",
					workflowName+"_reverse", targetKeyspaceName),
			},
			postFunc: func(t *testing.T, env *testEnv) {},
		},
		{
			name: "named lock held",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace:   targetKeyspaceName,
				Workflow:         workflowName,
				KeepRoutingRules: true,
			},
			preFunc: func(t *testing.T, env *testEnv) {
				_, _, err := env.ts.LockName(ctx, lockName, "test")
				require.NoError(t, err)
				topo.LockTimeout = 500 * time.Millisecond
			},
			postFunc: func(t *testing.T, env *testEnv) {
				topo.LockTimeout = 45 * time.Second // reset it to the default
			},
			wantErr: fmt.Sprintf("failed to lock the %s workflow: deadline exceeded: internal/named_locks/%s", lockName, lockName),
		},
		{
			name: "traffic not switched",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace: targetKeyspaceName,
				Workflow:       workflowName,
			},
			trafficNotSwitched: true,
			preFunc: func(t *testing.T, env *testEnv) {
				logs = logtest.Capture(t, slog.LevelInfo)
			},
			postFunc: func(t *testing.T, env *testEnv) {
				// The workflow unlock sees that the complete was refused.
				record := logs.Record(t, "Unlocking for action with error")
				require.Equal(t, lockName, record["resource"])
				require.Equal(t, ErrWorkflowCompleteNotFullySwitched.Error(), record["error"])
			},
			wantErr: ErrWorkflowCompleteNotFullySwitched.Error(),
		},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			require.NotNil(t, tc.sourceKeyspace)
			require.NotNil(t, tc.targetKeyspace)
			require.NotNil(t, tc.req)
			env := newTestEnv(t, ctx, defaultCellName, tc.sourceKeyspace, tc.targetKeyspace)
			defer env.close()
			env.tmc.schema = schema
			env.tmc.frozen.Store(true)
			if tc.expectedSourceQueries != nil {
				require.NotNil(t, env.tablets[tc.sourceKeyspace.KeyspaceName])
				for _, eq := range tc.expectedSourceQueries {
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, eq)
				}
			}
			if tc.expectedTargetQueries != nil {
				require.NotNil(t, env.tablets[tc.targetKeyspace.KeyspaceName])
				for _, eq := range tc.expectedTargetQueries {
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, eq)
				}
			}
			if tc.readVReplicationWorkflowRequest != nil {
				targetTablets := env.tablets[tc.targetKeyspace.KeyspaceName]
				require.NotNil(t, targetTablets)
				for _, tablet := range targetTablets {
					env.tmc.expectReadVReplicationWorkflowRequest(tablet.Alias.Uid, tc.readVReplicationWorkflowRequest)
				}
			}
			if tc.preFunc != nil {
				tc.preFunc(t, env)
			}
			// Setup the routing rules as they would be after having previously done SwitchTraffic,
			// unless the traffic is not switched.
			trafficKeyspaceName := tc.targetKeyspace.KeyspaceName
			if tc.trafficNotSwitched {
				trafficKeyspaceName = tc.sourceKeyspace.KeyspaceName
			}
			env.updateTableRoutingRules(t, ctx, nil, []string{table1Name, table2Name, table3Name},
				tc.sourceKeyspace.KeyspaceName, tc.targetKeyspace.KeyspaceName, trafficKeyspaceName)
			got, err := env.ws.MoveTablesComplete(ctx, tc.req)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, got, "Server.MoveTablesComplete() = %v, want %v", got, tc.want)
			}
			if tc.postFunc != nil {
				tc.postFunc(t, env)
			} else { // Default post checks
				// Confirm that we have no routing rules.
				rr, err := env.ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				require.Zero(t, rr.Rules)

				// Confirm that we have no mirror rules.
				mr, err := env.ts.GetMirrorRules(ctx)
				require.NoError(t, err)
				require.Zero(t, mr.Rules)

				// Confirm that we have no shard tablet controls, which is where
				// DeniedTables live.
				for _, keyspace := range []*testKeyspace{tc.sourceKeyspace, tc.targetKeyspace} {
					for _, shardName := range keyspace.ShardNames {
						checkDenyList(t, env.ts, keyspace.KeyspaceName, shardName, nil, false)
					}
				}
			}
		})
	}
}

func TestWorkflowDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	table1Name := "t1"
	table2Name := "t1_2"
	table3Name := "t1_3"
	tableTemplate := "CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"
	lockName := fmt.Sprintf("%s/%s", targetKeyspaceName, workflowName)
	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		table1Name: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   table1Name,
					Schema: fmt.Sprintf(tableTemplate, table1Name),
				},
			},
		},
		table2Name: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   table2Name,
					Schema: fmt.Sprintf(tableTemplate, table2Name),
				},
			},
		},
		table3Name: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   table3Name,
					Schema: fmt.Sprintf(tableTemplate, table3Name),
				},
			},
		},
	}

	testcases := []struct {
		name                            string
		sourceKeyspace, targetKeyspace  *testKeyspace
		preFunc                         func(t *testing.T, env *testEnv)
		req                             *vtctldatapb.WorkflowDeleteRequest
		expectedSourceQueries           []*queryResult
		expectedTargetQueries           []*queryResult
		readVReplicationWorkflowRequest *readVReplicationWorkflowRequestResponse
		want                            *vtctldatapb.WorkflowDeleteResponse
		wantErr                         string
		postFunc                        func(t *testing.T, env *testEnv)
		expectedLogs                    []string
	}{
		{
			name: "delete workflow",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table3Name),
					result: &querypb.QueryResult{},
				},
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
		},
		{
			name: "delete workflow with only reads switched",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table3Name),
					result: &querypb.QueryResult{},
				},
			},
			preFunc: func(t *testing.T, env *testEnv) {
				// Setup the routing rules as they would be after having previously done SwitchTraffic
				// for replica and rdonly tablets.
				env.updateTableRoutingRules(t, ctx, roTabletTypes, []string{table1Name, table2Name, table3Name},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
		},
		{
			name: "delete workflow with writes switched",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			preFunc: func(t *testing.T, env *testEnv) {
				// Setup the routing rules as they would be after having previously
				// done SwitchTraffic with for all tablet types.
				env.updateTableRoutingRules(t, ctx, allTabletTypes, []string{table1Name, table2Name, table3Name},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
			},
			wantErr: ErrWorkflowDeleteWritesSwitched.Error(),
			postFunc: func(t *testing.T, env *testEnv) {
				// Clear out the routing rules we put in place.
				err := env.ts.SaveRoutingRules(ctx, &vschemapb.RoutingRules{})
				require.NoError(t, err)
			},
		},
		{
			name: "missing table",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
					// We don't care that the cell and tablet info is off in the error message, only that
					// it contains the expected SQL error we'd encounter when attempting to drop a table
					// that doesn't exist. That will then cause this error to be non-fatal and the workflow
					// delete work will continue.
					err: fmt.Errorf("rpc error: code = Unknown desc = TabletManager.ExecuteFetchAsDba on cell-01: rpc error: code = Unknown desc = Unknown table 'vt_%s.%s' (errno 1051) (sqlstate 42S02) during query: drop table `vt_%s`.`%s`",
						targetKeyspaceName, table2Name, targetKeyspaceName, table2Name),
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table3Name),
					result: &querypb.QueryResult{},
				},
			},
			expectedLogs: []string{ // Confirm that the custom logger is working as expected
				fmt.Sprintf("Table `%s` did not exist when attempting to remove it", table2Name),
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
		},
		{
			name: "multi-tenant workflow",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName,
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName,
					WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
					Options:      `{"tenant_id": "1"}`,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{
											Match:  "t1",
											Filter: "select * from t1 where tenant_id = 1",
										},
									},
								},
							},
						},
					},
				},
			},
			preFunc: func(t *testing.T, env *testEnv) {
				err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
					Name: targetKeyspaceName,
					Keyspace: &vschemapb.Keyspace{
						Sharded: true,
						MultiTenantSpec: &vschemapb.MultiTenantSpec{
							TenantIdColumnName: "tenant_id",
							TenantIdColumnType: sqltypes.Int64,
						},
					},
				})
				require.NoError(t, err)
				// Multi-tenant workflows cannot have mirror rules, so cancel
				// must not require a readable SrvVSchema in every cell.
				require.NoError(t, env.ts.DeleteSrvVSchema(ctx, defaultCellName))
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
		},
		{
			name: "multi-tenant workflow with keep-data",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
				KeepData: new(true),
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
		},
		{
			name: "multi-tenant reshard",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName,
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName,
					WorkflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
					Options:      `{"tenant_id": "1"}`,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{
											Match:  "t1",
											Filter: "select * from t1 where tenant_id = 1",
										},
									},
								},
							},
						},
					},
				},
			},
			preFunc: func(t *testing.T, env *testEnv) {
				err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
					Name: targetKeyspaceName,
					Keyspace: &vschemapb.Keyspace{
						Sharded: true,
						MultiTenantSpec: &vschemapb.MultiTenantSpec{
							TenantIdColumnName: "tenant_id",
							TenantIdColumnType: sqltypes.Int64,
						},
					},
				})
				require.NoError(t, err)
			},
			wantErr: "unsupported workflow type \"Reshard\" for multi-tenant migration",
		},
		{
			name: "multi-tenant workflow without predicate",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName,
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName,
					WorkflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
					Options:      `{"tenant_id": "1"}`,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{
											Match:  "t1",
											Filter: "select * from t1 where tenant_id = 1",
										},
									},
								},
							},
						},
					},
				},
			},
			preFunc: func(t *testing.T, env *testEnv) {
				err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
					Name: targetKeyspaceName,
					Keyspace: &vschemapb.Keyspace{
						Sharded: true,
						MultiTenantSpec: &vschemapb.MultiTenantSpec{
							TenantIdColumnName: "tenant_id",
							TenantIdColumnType: sqltypes.Int64,
						},
					},
				})
				require.NoError(t, err)
			},
			wantErr: "unsupported workflow type \"Reshard\" for multi-tenant migration",
		},
		{
			name: "multi-tenant workflow without multi-tenant-spec in vschema",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName,
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName,
					WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
					Options:      `{"tenant_id": "1"}`,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{
											Match:  "t1",
											Filter: "select * from t1 where tenant_id = 1",
										},
									},
								},
							},
						},
					},
				},
			},
			wantErr: "failed to fully delete all migrated data for tenant 1, please retry the operation: failed to build delete filter: target keyspace not defined, or it does not have multi-tenant spec",
		},
		{
			name: "missing denied table entries",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			preFunc: func(t *testing.T, env *testEnv) {
				lockCtx, targetUnlock, lockErr := env.ts.LockKeyspace(ctx, targetKeyspaceName, "test")
				require.NoError(t, lockErr)
				var err error
				defer require.NoError(t, err)
				defer targetUnlock(&err)
				for _, shard := range env.targetKeyspace.ShardNames {
					_, err := env.ts.UpdateShardFields(lockCtx, targetKeyspaceName, shard, func(si *topo.ShardInfo) error {
						// So t1_2 and t1_3 do not exist in the denied table list when we go
						// to remove t1, t1_2, and t1_3.
						return si.UpdateDeniedTables(lockCtx, topo.UpdateDeniedTablesOpts{
							AllowCreate: true,
							Tables:      []string{table1Name, "t2", "t3"},
							TabletType:  topodatapb.TabletType_PRIMARY,
						})
					})
					require.NoError(t, err)
				}
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table3Name),
					result: &querypb.QueryResult{},
				},
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
			postFunc: func(t *testing.T, env *testEnv) {
				for _, shard := range env.targetKeyspace.ShardNames {
					si, err := env.ts.GetShard(ctx, targetKeyspaceName, shard)
					require.NoError(t, err)
					require.NotNil(t, si)
					tc := si.GetTabletControl(topodatapb.TabletType_PRIMARY)
					require.NotNil(t, tc)
					require.Equal(t, []string{"t2", "t3"}, tc.DeniedTables)
				}
			},
		},
		{
			name: "migrate reverse workflow defaults keep-data and returns warning",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName + "_reverse",
			},
			expectedTargetQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						targetKeyspaceName, workflowName+"_reverse"),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName + "_reverse",
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName + "_reverse",
					WorkflowType: binlogdatapb.VReplicationWorkflowType_Migrate,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{Match: table1Name},
										{Match: table2Name},
									},
								},
							},
						},
					},
				},
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName+"_reverse", targetKeyspaceName),
				Warnings: []string{
					fmt.Sprintf("Workflow %s is a reverse workflow; keeping data by default. Explicitly set keep_data=false or pass --keep-data=false to remove the data.", workflowName+"_reverse"),
				},
			},
		},
		{
			// Pins the pre-existing behavior for a non-reverse TypeMigrate delete when
			// keep_data is omitted: we must still take the destructive path (no
			// warning, target tables removed) so the resolver does not accidentally
			// flip the default for regular workflows.
			name: "migrate non-reverse workflow with keep-data nil drops data without warning",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			expectedTargetQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						targetKeyspaceName, workflowName),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName,
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName,
					WorkflowType: binlogdatapb.VReplicationWorkflowType_Migrate,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{Match: table1Name},
										{Match: table2Name},
									},
								},
							},
						},
					},
				},
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
			},
		},
		{
			// Exercises the multi-tenant branch (server.go:~1667) which also gates on
			// !keepData. On a _reverse workflow the resolver must set keepData=true,
			// which must skip the deleteTenantData path. Any unexpected DELETE
			// issued to the target tablets would fail the query mock.
			name: "multi-tenant reverse workflow defaults keep-data and skips tenant data deletion",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName + "_reverse",
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName+"_reverse")),
					result: &querypb.QueryResult{},
				},
			},
			readVReplicationWorkflowRequest: &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName + "_reverse",
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName + "_reverse",
					WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
					Options:      `{"tenant_id": "1"}`,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{
										{
											Match:  "t1",
											Filter: "select * from t1 where tenant_id = 1",
										},
									},
								},
							},
						},
					},
				},
			},
			preFunc: func(t *testing.T, env *testEnv) {
				err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
					Name: targetKeyspaceName,
					Keyspace: &vschemapb.Keyspace{
						Sharded: true,
						MultiTenantSpec: &vschemapb.MultiTenantSpec{
							TenantIdColumnName: "tenant_id",
							TenantIdColumnType: sqltypes.Int64,
						},
					},
				})
				require.NoError(t, err)
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName+"_reverse", targetKeyspaceName),
				Warnings: []string{
					fmt.Sprintf("Workflow %s is a reverse workflow; keeping data by default. Explicitly set keep_data=false or pass --keep-data=false to remove the data.", workflowName+"_reverse"),
				},
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
		},
		{
			name: "named lock held",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
			},
			preFunc: func(t *testing.T, env *testEnv) {
				_, _, err := env.ts.LockName(ctx, lockName, "test")
				require.NoError(t, err)
				topo.LockTimeout = 500 * time.Millisecond
			},
			postFunc: func(t *testing.T, env *testEnv) {
				topo.LockTimeout = 45 * time.Second // reset it to the default
			},
			wantErr: fmt.Sprintf("failed to lock the %s workflow: deadline exceeded: internal/named_locks/%s", lockName, lockName),
		},
		{
			name: "delete workflow removes mirror rules and preserves unrelated",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace: targetKeyspaceName,
				Workflow: workflowName,
				KeepData: ptr.Of(false),
			},
			preFunc: func(t *testing.T, env *testEnv) {
				mirrorRules := map[string]map[string]float32{
					sourceKeyspaceName + "." + table1Name:              {targetKeyspaceName + "." + table1Name: 100},
					sourceKeyspaceName + "." + table1Name + "@replica": {targetKeyspaceName + "." + table1Name: 100},
					sourceKeyspaceName + "." + table1Name + "@rdonly":  {targetKeyspaceName + "." + table1Name: 100},
					sourceKeyspaceName + "." + table2Name:              {targetKeyspaceName + "." + table2Name: 50},
					"otherks.other":                                    {"anotherks.other": 25},
				}
				require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, mirrorRules))
				require.NoError(t, env.ts.RebuildSrvVSchema(ctx, []string{defaultCellName}))
			},
			postFunc: func(t *testing.T, env *testEnv) {
				mrMap, err := topotools.GetMirrorRules(ctx, env.ts)
				require.NoError(t, err)
				require.Equal(t, map[string]map[string]float32{
					"otherks.other": {"anotherks.other": 25},
				}, mrMap)

				srvVSchema, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
				require.NoError(t, err)
				require.Equal(t, map[string]map[string]float32{
					"otherks.other": {"anotherks.other": 25},
				}, topotools.GetMirrorRulesMap(srvVSchema.GetMirrorRules()))

				rr, err := env.ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				require.Zero(t, rr.Rules)
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table3Name),
					result: &querypb.QueryResult{},
				},
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
		},
		{
			name: "delete workflow with keep routing rules still removes mirror rules",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowDeleteRequest{
				Keyspace:         targetKeyspaceName,
				Workflow:         workflowName,
				KeepData:         ptr.Of(false),
				KeepRoutingRules: true,
			},
			preFunc: func(t *testing.T, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{table1Name, table2Name, table3Name},
					sourceKeyspaceName, targetKeyspaceName, sourceKeyspaceName)
				mirrorRules := map[string]map[string]float32{
					sourceKeyspaceName + "." + table1Name:              {targetKeyspaceName + "." + table1Name: 100},
					sourceKeyspaceName + "." + table1Name + "@replica": {targetKeyspaceName + "." + table1Name: 100},
				}
				require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, mirrorRules))
				require.NoError(t, env.ts.RebuildSrvVSchema(ctx, []string{defaultCellName}))
			},
			postFunc: func(t *testing.T, env *testEnv) {
				mr, err := env.ts.GetMirrorRules(ctx)
				require.NoError(t, err)
				require.Empty(t, mr.Rules)

				srvVSchema, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
				require.NoError(t, err)
				require.Empty(t, srvVSchema.GetMirrorRules().GetRules())

				rr, err := topotools.GetRoutingRules(ctx, env.ts)
				require.NoError(t, err)
				require.NotEmpty(t, rr)
			},
			expectedSourceQueries: []*queryResult{
				{
					query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
						sourceKeyspaceName, ReverseWorkflowName(workflowName)),
					result: &querypb.QueryResult{},
				},
			},
			expectedTargetQueries: []*queryResult{
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table1Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table2Name),
					result: &querypb.QueryResult{},
				},
				{
					query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, table3Name),
					result: &querypb.QueryResult{},
				},
			},
			want: &vtctldatapb.WorkflowDeleteResponse{
				Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
					workflowName, targetKeyspaceName),
				Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID},
						Deleted: true,
					},
					{
						Tablet:  &topodatapb.TabletAlias{Cell: defaultCellName, Uid: startingTargetTabletUID + tabletUIDStep},
						Deleted: true,
					},
				},
			},
		},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			require.NotNil(t, tc.sourceKeyspace)
			require.NotNil(t, tc.targetKeyspace)
			require.NotNil(t, tc.req)
			env := newTestEnv(t, ctx, defaultCellName, tc.sourceKeyspace, tc.targetKeyspace)
			defer env.close()
			memlogger := logutil.NewMemoryLogger()
			defer memlogger.Clear()
			env.ws.options.logger = memlogger
			env.tmc.schema = schema
			if tc.expectedSourceQueries != nil {
				require.NotNil(t, env.tablets[tc.sourceKeyspace.KeyspaceName])
				for _, eq := range tc.expectedSourceQueries {
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, eq)
				}
			}
			if tc.expectedTargetQueries != nil {
				require.NotNil(t, env.tablets[tc.targetKeyspace.KeyspaceName])
				for _, eq := range tc.expectedTargetQueries {
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, eq)
				}
			}
			if tc.readVReplicationWorkflowRequest != nil {
				targetTablets := env.tablets[tc.targetKeyspace.KeyspaceName]
				require.NotNil(t, targetTablets)
				for _, tablet := range targetTablets {
					env.tmc.expectReadVReplicationWorkflowRequest(tablet.Alias.Uid, tc.readVReplicationWorkflowRequest)
				}
			}
			if tc.preFunc != nil {
				tc.preFunc(t, env)
			}
			got, err := env.ws.WorkflowDelete(ctx, tc.req)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, got, "Server.WorkflowDelete() = %v, want %v", got, tc.want)
			}
			if tc.postFunc != nil {
				tc.postFunc(t, env)
			} else { // Default post checks
				// Confirm that we have no routing rules.
				rr, err := env.ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				require.Zero(t, rr.Rules)

				// Confirm that we have no mirror rules.
				mr, err := env.ts.GetMirrorRules(ctx)
				require.NoError(t, err)
				require.Zero(t, mr.Rules)

				// Confirm that we have no shard tablet controls, which is where
				// DeniedTables live.
				for _, keyspace := range []*testKeyspace{tc.sourceKeyspace, tc.targetKeyspace} {
					for _, shardName := range keyspace.ShardNames {
						checkDenyList(t, env.ts, keyspace.KeyspaceName, shardName, nil, false)
					}
				}
			}
			logs := memlogger.String()
			// Confirm that the custom logger was passed on to the trafficSwitcher.
			for _, expectedLog := range tc.expectedLogs {
				require.Contains(t, logs, expectedLog)
			}
		})
	}
}

// TestWorkflowDeleteAfterConcurrentSwitchTraffic confirms that WorkflowDelete
// refuses to delete a workflow whose writes were switched while it waited for
// the workflow lock, which SwitchTraffic holds while it switches traffic.
func TestWorkflowDeleteAfterConcurrentSwitchTraffic(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tables := []string{"t1", "t1_2", "t1_3"}
	sourceKeyspace := &testKeyspace{
		KeyspaceName: "sourceks",
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: "targetks",
		ShardNames:   []string{"-80", "80-"},
	}
	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	t.Cleanup(env.close)
	env.tmc.schema = make(map[string]*tabletmanagerdatapb.SchemaDefinition, len(tables))
	for _, table := range tables {
		env.tmc.schema[table] = &tabletmanagerdatapb.SchemaDefinition{
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   table,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", table),
			}},
		}
	}

	// Hold the workflow lock the way SwitchTraffic does while it switches traffic.
	lockName := fmt.Sprintf("%s/%s", targetKeyspace.KeyspaceName, workflowName)
	_, unlock, err := env.ts.LockName(ctx, lockName, "WorkflowSwitchTraffic")
	require.NoError(t, err)
	lockNameCalls := env.topoFactory.GetCallStats().Counts()["LockName"]

	type deleteResult struct {
		resp *vtctldatapb.WorkflowDeleteResponse
		err  error
	}
	results := make(chan deleteResult, 1)
	go func() {
		resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace: targetKeyspace.KeyspaceName,
			Workflow: workflowName,
		})
		results <- deleteResult{resp: resp, err: err}
	}()

	// Wait until WorkflowDelete waits for the workflow lock.
	assert.Eventually(t, func() bool {
		return env.topoFactory.GetCallStats().Counts()["LockName"] > lockNameCalls
	}, 30*time.Second, 10*time.Millisecond)

	// Switch writes, then release the lock as SwitchTraffic does when it finishes.
	env.updateTableRoutingRules(t, ctx, allTabletTypes, tables,
		sourceKeyspace.KeyspaceName, targetKeyspace.KeyspaceName, targetKeyspace.KeyspaceName)
	unlock(&err)
	require.NoError(t, err)

	res := <-results
	require.ErrorIs(t, res.err, ErrWorkflowDeleteWritesSwitched)
	require.Nil(t, res.resp)

	// The routing rules that send traffic to the target are still in place.
	rr, err := env.ts.GetRoutingRules(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, rr.Rules)
}

type recordingTMClient struct {
	*testTMClient
	executeFetchAsDbaCalls atomic.Int64
	updateWorkflowCalls    atomic.Int64
	deleteWorkflowCalls    atomic.Int64
}

func (r *recordingTMClient) ExecuteFetchAsDba(ctx context.Context, tablet *topodatapb.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteFetchAsDbaRequest) (*querypb.QueryResult, error) {
	r.executeFetchAsDbaCalls.Add(1)
	return r.testTMClient.ExecuteFetchAsDba(ctx, tablet, usePool, req)
}

func (r *recordingTMClient) UpdateVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.UpdateVReplicationWorkflowRequest) (*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse, error) {
	r.updateWorkflowCalls.Add(1)
	return r.testTMClient.UpdateVReplicationWorkflow(ctx, tablet, req)
}

func (r *recordingTMClient) DeleteVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.DeleteVReplicationWorkflowRequest) (*tabletmanagerdatapb.DeleteVReplicationWorkflowResponse, error) {
	r.deleteWorkflowCalls.Add(1)
	return r.testTMClient.DeleteVReplicationWorkflow(ctx, tablet, req)
}

func TestWorkflowDeletePartialMoveTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	tableName := "t1"
	sourceKsName := "sourceks"
	targetKsName := "targetks"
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

	mockPartialStreams := func(env *testEnv, reqKeyspace, streamSourceKeyspace, wfName string, activeShards ...string) {
		for _, tablet := range env.tablets[reqKeyspace] {
			var streams []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream
			if slices.Contains(activeShards, tablet.Shard) {
				streams = []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
					{
						Id: 1,
						Bls: &binlogdatapb.BinlogSource{
							Keyspace: streamSourceKeyspace,
							Shard:    tablet.Shard,
							Tables:   []string{tableName},
							Filter: &binlogdatapb.Filter{
								Rules: []*binlogdatapb.Rule{
									{
										Match:  tableName,
										Filter: "select * from " + tableName,
									},
								},
							},
						},
					},
				}
			}
			env.tmc.expectReadVReplicationWorkflowRequest(tablet.Alias.Uid, &readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: wfName,
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:        wfName,
					WorkflowType:    binlogdatapb.VReplicationWorkflowType_MoveTables,
					WorkflowSubType: binlogdatapb.VReplicationWorkflowSubType_Partial,
					Streams:         streams,
				},
			})
		}
	}

	tabletUIDForShard := func(env *testEnv, keyspace, shard string) int {
		for uid, tablet := range env.tablets[keyspace] {
			if tablet.Shard == shard {
				return uid
			}
		}
		t.Fatalf("no tablet found for %s/%s", keyspace, shard)
		return 0
	}

	// assertRejectedWithoutCleanupWithCheck seeds target VSchema, table routing rules,
	// and shard denied tables, runs an optional pre-delete hook, calls
	// WorkflowDelete, checks the returned error, and verifies that neither target
	// tables nor topo artifacts were touched.
	assertRejectedWithoutCleanupWithCheck := func(t *testing.T, env *testEnv, req *vtctldatapb.WorkflowDeleteRequest,
		vschemaKs, deniedKs, deniedShard string, initialRules map[string]string,
		beforeDelete func(), checkErr func(error),
	) {
		t.Helper()
		require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: vschemaKs,
			Keyspace: &vschemapb.Keyspace{
				Sharded: true,
				Tables:  map[string]*vschemapb.Table{tableName: {}},
			},
		}))
		// Shard-switch cases retain the default MoveTables Create table rules.
		seededRoutingRules := map[string][]string{
			tableName:                      {sourceKsName + "." + tableName},
			sourceKsName + "." + tableName: {sourceKsName + "." + tableName},
			targetKsName + "." + tableName: {sourceKsName + "." + tableName},
		}
		// Only the all-shards/table-routing case has no shard routing rules.
		if len(initialRules) == 0 {
			seededRoutingRules = map[string][]string{
				tableName:                      {targetKsName + "." + tableName},
				sourceKsName + "." + tableName: {targetKsName + "." + tableName},
			}
		}
		env.saveRoutingRules(t, seededRoutingRules)
		lockCtx, unlockKs, err := env.ts.LockKeyspace(ctx, deniedKs, "test")
		require.NoError(t, err)
		_, err = env.ts.UpdateShardFields(lockCtx, deniedKs, deniedShard, func(si *topo.ShardInfo) error {
			return si.UpdateDeniedTables(lockCtx, topo.UpdateDeniedTablesOpts{
				AllowCreate: true,
				Tables:      []string{tableName},
				TabletType:  topodatapb.TabletType_PRIMARY,
			})
		})
		unlockKs(&err)
		require.NoError(t, err)
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, initialRules))

		recTMC := &recordingTMClient{testTMClient: env.tmc}
		env.ws.tmc = recTMC
		env.topoFactory.GetCallStats().ResetAll()
		if beforeDelete != nil {
			beforeDelete()
		}

		resp, err := env.ws.WorkflowDelete(ctx, req)
		checkErr(err)
		require.Nil(t, resp)

		require.Zero(t, recTMC.executeFetchAsDbaCalls.Load(), "expected no drop table / DBA queries when delete is refused")
		require.Zero(t, recTMC.updateWorkflowCalls.Load(), "expected no workflow state updates when delete is refused")
		require.Zero(t, recTMC.deleteWorkflowCalls.Load(), "expected no workflow deletions when delete is refused")

		topoCounts := env.topoFactory.GetCallStats().Counts()
		require.Zero(t, topoCounts["Lock"], "expected no keyspace locks when delete is refused")
		require.Zero(t, topoCounts["Update"], "expected no topo updates when delete is refused")
		require.Zero(t, topoCounts["Delete"], "expected no topo deletes when delete is refused")
		require.Zero(t, topoCounts["Create"], "expected no topo creates when delete is refused")

		gotVSchema, err := env.ts.GetVSchema(ctx, vschemaKs)
		require.NoError(t, err)
		require.Contains(t, gotVSchema.Tables, tableName)

		gotRoutingRules, err := topotools.GetRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, seededRoutingRules, gotRoutingRules)

		gotShardRules, err := topotools.GetShardRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, initialRules, gotShardRules)

		checkDenyList(t, env.ts, deniedKs, deniedShard, []string{tableName}, false)
	}

	// assertRejectedWithoutCleanup runs assertRejectedWithoutCleanupWithCheck
	// expecting ErrWorkflowDeleteWritesSwitched.
	assertRejectedWithoutCleanup := func(t *testing.T, env *testEnv, req *vtctldatapb.WorkflowDeleteRequest,
		vschemaKs, deniedKs, deniedShard string, initialRules map[string]string,
	) {
		t.Helper()
		assertRejectedWithoutCleanupWithCheck(t, env, req, vschemaKs, deniedKs, deniedShard, initialRules, nil, func(err error) {
			require.ErrorIs(t, err, ErrWorkflowDeleteWritesSwitched)
		})
	}

	t.Run("refuses delete when workflow shard has switched writes", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")
		initialRules := map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
		}
		assertRejectedWithoutCleanup(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace: targetKsName,
			Workflow: wfName,
		}, targetKsName, sourceKsName, "80-", initialRules)
	})

	t.Run("refuses delete when workflow owns two shards and only one has switched", func(t *testing.T) {
		fourShards := []string{"-40", "40-80", "80-c0", "c0-"}
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: fourShards},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: fourShards},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partialFirstHalf"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "-40", "40-80")
		initialRules := map[string]string{
			sourceKsName + ".-40":   targetKsName,
			targetKsName + ".40-80": sourceKsName,
			targetKsName + ".80-c0": sourceKsName,
			targetKsName + ".c0-":   sourceKsName,
		}
		assertRejectedWithoutCleanup(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace: targetKsName,
			Workflow: wfName,
		}, targetKsName, sourceKsName, "-40", initialRules)
	})

	t.Run("refuses delete when workflow shard has switched writes with IgnoreSourceKeyspace", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")
		initialRules := map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
		}
		assertRejectedWithoutCleanup(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			IgnoreSourceKeyspace: true,
		}, targetKsName, sourceKsName, "80-", initialRules)
	})

	t.Run("refuses delete when source exists with IgnoreSourceKeyspace and KeepData", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")

		initialRules := map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
		}

		assertRejectedWithoutCleanup(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			KeepData:             ptr.Of(true),
			IgnoreSourceKeyspace: true,
		}, targetKsName, sourceKsName, "80-", initialRules)
	})

	t.Run("refuses delete with IgnoreSourceKeyspace and KeepRoutingRules without KeepData", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")

		initialRules := map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
		}

		assertRejectedWithoutCleanup(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			KeepData:             ptr.Of(false),
			KeepRoutingRules:     true,
			IgnoreSourceKeyspace: true,
		}, targetKsName, sourceKsName, "80-", initialRules)
	})

	t.Run("refuses delete with KeepData and KeepRoutingRules without IgnoreSourceKeyspace", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")

		initialRules := map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
		}

		assertRejectedWithoutCleanup(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:         targetKsName,
			Workflow:         wfName,
			KeepData:         ptr.Of(true),
			KeepRoutingRules: true,
		}, targetKsName, sourceKsName, "80-", initialRules)
	})

	t.Run("refuses delete when source keyspace check returns a non-NoNode topo error", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")

		initialRules := map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
		}
		topoErr := errors.New("injected topo error")
		assertRejectedWithoutCleanupWithCheck(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			IgnoreSourceKeyspace: true,
		}, targetKsName, sourceKsName, "80-", initialRules, func() {
			env.topoFactory.AddOperationError(memorytopo.Get, "^keyspaces/"+sourceKsName+"/Keyspace$", topoErr)
		}, func(err error) {
			require.ErrorContains(t, err, "failed to check source keyspace "+sourceKsName)
			require.ErrorContains(t, err, topoErr.Error())
		})
	})

	t.Run("allows delete when source exists with IgnoreSourceKeyspace KeepData and KeepRoutingRules", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")
		require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: targetKsName,
			Keyspace: &vschemapb.Keyspace{
				Sharded: true,
				Tables:  map[string]*vschemapb.Table{tableName: {}},
			},
		}))
		initialTableRules := map[string][]string{
			tableName:                      {targetKsName + "." + tableName},
			sourceKsName + "." + tableName: {targetKsName + "." + tableName},
		}
		env.saveRoutingRules(t, initialTableRules)
		initialShardRules := map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
		}
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, initialShardRules))
		// The source keyspace still exists, but the moved shard's source
		// tablets are gone, so the _reverse workflow can no longer be used.
		env.deleteTablet(env.tablets[sourceKsName][tabletUIDForShard(env, sourceKsName, "80-")])

		recTMC := &recordingTMClient{testTMClient: env.tmc}
		env.ws.tmc = recTMC

		// Without --keep-routing-rules the delete is refused and the error
		// names the flags needed while the source keyspace still exists.
		resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			KeepData:             ptr.Of(true),
			IgnoreSourceKeyspace: true,
		})
		require.ErrorIs(t, err, ErrWorkflowDeleteWritesSwitched)
		require.Contains(t, err.Error(), "--keep-routing-rules")
		require.Nil(t, resp)
		require.Zero(t, recTMC.deleteWorkflowCalls.Load(), "expected no workflow deletions when delete is refused")

		resp, err = env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			KeepData:             ptr.Of(true),
			KeepRoutingRules:     true,
			IgnoreSourceKeyspace: true,
		})
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.Zero(t, recTMC.executeFetchAsDbaCalls.Load(), "expected no drop table / DBA queries with KeepData")
		require.NotZero(t, recTMC.deleteWorkflowCalls.Load(), "expected the target workflow to be deleted")

		_, err = env.ts.GetKeyspace(ctx, sourceKsName)
		require.NoError(t, err, "expected the source keyspace to be left in place")

		gotVSchema, err := env.ts.GetVSchema(ctx, targetKsName)
		require.NoError(t, err)
		require.Contains(t, gotVSchema.Tables, tableName)

		gotRoutingRules, err := topotools.GetRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, initialTableRules, gotRoutingRules)

		gotShardRules, err := topotools.GetShardRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, initialShardRules, gotShardRules)
	})

	t.Run("refuses delete after source keyspace deletion without KeepData and names --keep-data", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")
		require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: targetKsName,
			Keyspace: &vschemapb.Keyspace{
				Sharded: true,
				Tables:  map[string]*vschemapb.Table{tableName: {}},
			},
		}))
		initialTableRules := map[string][]string{
			tableName:                      {targetKsName + "." + tableName},
			sourceKsName + "." + tableName: {targetKsName + "." + tableName},
		}
		env.saveRoutingRules(t, initialTableRules)
		initialShardRules := map[string]string{
			targetKsName + ".80-": sourceKsName,
			sourceKsName + ".80-": targetKsName,
			"otherks.80-":         targetKsName,
		}
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, initialShardRules))
		// Simulate the source keyspace having already been deleted.
		require.NoError(t, env.ts.DeleteKeyspace(ctx, sourceKsName))

		recTMC := &recordingTMClient{testTMClient: env.tmc}
		env.ws.tmc = recTMC

		resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			KeepData:             ptr.Of(false),
			IgnoreSourceKeyspace: true,
		})
		require.ErrorIs(t, err, ErrWorkflowDeleteWritesSwitched)
		require.Contains(t, err.Error(), "--keep-data")
		require.Contains(t, err.Error(), "already switched write traffic")
		require.Nil(t, resp)

		require.Zero(t, recTMC.executeFetchAsDbaCalls.Load(), "expected no drop table / DBA queries when delete is refused")
		require.Zero(t, recTMC.updateWorkflowCalls.Load(), "expected no workflow state updates when delete is refused")
		require.Zero(t, recTMC.deleteWorkflowCalls.Load(), "expected no workflow deletions when delete is refused")

		gotVSchema, err := env.ts.GetVSchema(ctx, targetKsName)
		require.NoError(t, err)
		require.Contains(t, gotVSchema.Tables, tableName)

		gotRoutingRules, err := topotools.GetRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, initialTableRules, gotRoutingRules)

		gotShardRules, err := topotools.GetShardRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, initialShardRules, gotShardRules)
	})

	t.Run("allows delete after source keyspace deletion with IgnoreSourceKeyspace and KeepData", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")
		require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: targetKsName,
			Keyspace: &vschemapb.Keyspace{
				Sharded: true,
				Tables:  map[string]*vschemapb.Table{tableName: {}},
			},
		}))
		env.saveRoutingRules(t, map[string][]string{
			tableName:                      {targetKsName + "." + tableName},
			sourceKsName + "." + tableName: {targetKsName + "." + tableName},
		})
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, map[string]string{
			targetKsName + ".80-": sourceKsName,
			sourceKsName + ".80-": targetKsName,
			"otherks.80-":         targetKsName,
		}))
		// Simulate the source keyspace having already been deleted.
		require.NoError(t, env.ts.DeleteKeyspace(ctx, sourceKsName))

		resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			KeepData:             ptr.Of(true),
			IgnoreSourceKeyspace: true,
		})
		require.NoError(t, err)
		require.NotNil(t, resp)

		gotVSchema, err := env.ts.GetVSchema(ctx, targetKsName)
		require.NoError(t, err)
		require.Contains(t, gotVSchema.Tables, tableName)

		gotRoutingRules, err := topotools.GetRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Empty(t, gotRoutingRules)

		gotShardRules, err := topotools.GetShardRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, map[string]string{
			sourceKsName + ".80-": targetKsName,
			"otherks.80-":         targetKsName,
		}, gotShardRules)
	})

	t.Run("allows delete after source keyspace deletion with IgnoreSourceKeyspace KeepData and KeepRoutingRules", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partial80Dash"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "80-")
		require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: targetKsName,
			Keyspace: &vschemapb.Keyspace{
				Sharded: true,
				Tables:  map[string]*vschemapb.Table{tableName: {}},
			},
		}))
		initialTableRules := map[string][]string{
			tableName:                      {targetKsName + "." + tableName},
			sourceKsName + "." + tableName: {targetKsName + "." + tableName},
		}
		env.saveRoutingRules(t, initialTableRules)
		initialShardRules := map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
		}
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, initialShardRules))
		// Simulate the source keyspace having already been deleted.
		require.NoError(t, env.ts.DeleteKeyspace(ctx, sourceKsName))

		resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			KeepData:             ptr.Of(true),
			KeepRoutingRules:     true,
			IgnoreSourceKeyspace: true,
		})
		require.NoError(t, err)
		require.NotNil(t, resp)

		gotVSchema, err := env.ts.GetVSchema(ctx, targetKsName)
		require.NoError(t, err)
		require.Contains(t, gotVSchema.Tables, tableName)

		gotRoutingRules, err := topotools.GetRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, initialTableRules, gotRoutingRules)

		gotShardRules, err := topotools.GetShardRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, initialShardRules, gotShardRules)
	})

	t.Run("refuses delete when all shards are listed with IgnoreSourceKeyspace and table routing switched", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partialAllShards"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "-80", "80-")
		// Simulate SwitchTraffic having updated table routing rules (via
		// assertRejectedWithoutCleanup) while shard routing rules are empty.
		assertRejectedWithoutCleanup(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			IgnoreSourceKeyspace: true,
		}, targetKsName, sourceKsName, "-80", map[string]string{})
	})

	t.Run("refuses delete when all shards are listed, table routing is switched, and target self-rule exists", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partialAllShards"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "-80", "80-")
		require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: targetKsName,
			Keyspace: &vschemapb.Keyspace{
				Sharded: true,
				Tables:  map[string]*vschemapb.Table{tableName: {}},
			},
		}))
		// Simulate a second MoveTables created from targetks to another keyspace,
		// adding targetks.t1 -> targetks.t1 while sourceks.t1 -> targetks.t1 is active.
		tableRules := map[string][]string{
			tableName:                      {targetKsName + "." + tableName},
			sourceKsName + "." + tableName: {targetKsName + "." + tableName},
			targetKsName + "." + tableName: {targetKsName + "." + tableName},
		}
		env.saveRoutingRules(t, tableRules)
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, map[string]string{}))

		recTMC := &recordingTMClient{testTMClient: env.tmc}
		env.ws.tmc = recTMC
		env.topoFactory.GetCallStats().ResetAll()

		resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			IgnoreSourceKeyspace: true,
		})
		require.ErrorIs(t, err, ErrWorkflowDeleteWritesSwitched)
		require.Nil(t, resp)

		require.Zero(t, recTMC.executeFetchAsDbaCalls.Load(), "expected no drop table / DBA queries when delete is refused")
		require.Zero(t, recTMC.updateWorkflowCalls.Load(), "expected no workflow state updates when delete is refused")
		require.Zero(t, recTMC.deleteWorkflowCalls.Load(), "expected no workflow deletions when delete is refused")

		gotRoutingRules, err := topotools.GetRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, tableRules, gotRoutingRules)
	})

	t.Run("refuses delete when reading routing rules fails with a topo error", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partialAllShards"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "-80", "80-")
		require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: targetKsName,
			Keyspace: &vschemapb.Keyspace{
				Sharded: true,
				Tables:  map[string]*vschemapb.Table{tableName: {}},
			},
		}))
		env.saveRoutingRules(t, map[string][]string{
			tableName:                      {targetKsName + "." + tableName},
			sourceKsName + "." + tableName: {targetKsName + "." + tableName},
		})
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, map[string]string{}))

		recTMC := &recordingTMClient{testTMClient: env.tmc}
		env.ws.tmc = recTMC
		env.topoFactory.GetCallStats().ResetAll()
		topoErr := errors.New("injected routing rules error")
		env.topoFactory.AddOperationError(memorytopo.Get, "^RoutingRules$", topoErr)

		resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			IgnoreSourceKeyspace: true,
		})
		require.ErrorIs(t, err, topoErr)
		require.Nil(t, resp)

		require.Zero(t, recTMC.executeFetchAsDbaCalls.Load(), "expected no drop table / DBA queries when reading routing rules fails")
		require.Zero(t, recTMC.updateWorkflowCalls.Load(), "expected no workflow state updates when reading routing rules fails")
		require.Zero(t, recTMC.deleteWorkflowCalls.Load(), "expected no workflow deletions when reading routing rules fails")

		topoCounts := env.topoFactory.GetCallStats().Counts()
		require.Zero(t, topoCounts["Lock"], "expected no keyspace locks when reading routing rules fails")
		require.Zero(t, topoCounts["Update"], "expected no topo updates when reading routing rules fails")
		require.Zero(t, topoCounts["Delete"], "expected no topo deletes when reading routing rules fails")
		require.Zero(t, topoCounts["Create"], "expected no topo creates when reading routing rules fails")

		gotVSchema, err := env.ts.GetVSchema(ctx, targetKsName)
		require.NoError(t, err)
		require.Contains(t, gotVSchema.Tables, tableName)
	})

	t.Run("allows delete of unswitched workflow when sibling shard or unrelated keyspace is switched", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partialDash80"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "-80")
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, map[string]string{
			targetKsName + ".-80": sourceKsName,
			sourceKsName + ".80-": targetKsName,
			"otherks.-80":         targetKsName,
		}))

		sourceUID := tabletUIDForShard(env, sourceKsName, "-80")
		targetUID := tabletUIDForShard(env, targetKsName, "-80")
		env.tmc.expectVRQuery(sourceUID,
			fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'", sourceKsName, ReverseWorkflowName(wfName)),
			&sqltypes.Result{},
		)
		env.tmc.expectVRQuery(targetUID,
			fmt.Sprintf("drop table `vt_%s`.`%s`", targetKsName, tableName),
			&sqltypes.Result{},
		)

		resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace: targetKsName,
			Workflow: wfName,
		})
		require.NoError(t, err)
		require.NotNil(t, resp)

		gotRules, err := topotools.GetShardRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, map[string]string{
			sourceKsName + ".80-": targetKsName,
			"otherks.-80":         targetKsName,
		}, gotRules)
	})

	t.Run("reverse partial workflow allows delete when traffic is on target and refuses when reversed back to source", func(t *testing.T) {
		reverseWf := "partial80Dash_reverse"

		// Case 1: Traffic switched back to sourceks -> sourceks:80- is serving live writes, so refuse.
		envRefuse := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(envRefuse.close)
		envRefuse.tmc.schema = schema
		mockPartialStreams(envRefuse, sourceKsName, targetKsName, reverseWf, "80-")
		assertRejectedWithoutCleanup(t, envRefuse, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace: sourceKsName,
			Workflow: reverseWf,
			KeepData: ptr.Of(false),
		}, sourceKsName, targetKsName, "80-", map[string]string{
			targetKsName + ".80-": sourceKsName,
		})

		// Case 2: Traffic is on targetks -> sourceks:80- is old source, so allow cleanup
		// even when default MoveTables Create table routing rules still map targetks.t1 -> sourceks.t1.
		envAllow := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(envAllow.close)
		envAllow.tmc.schema = schema
		mockPartialStreams(envAllow, sourceKsName, targetKsName, reverseWf, "80-")
		envAllow.saveRoutingRules(t, map[string][]string{
			tableName:                      {sourceKsName + "." + tableName},
			sourceKsName + "." + tableName: {sourceKsName + "." + tableName},
			targetKsName + "." + tableName: {sourceKsName + "." + tableName},
		})
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, envAllow.ts, map[string]string{
			sourceKsName + ".80-": targetKsName,
		}))

		targetUID := tabletUIDForShard(envAllow, targetKsName, "80-")
		sourceUID := tabletUIDForShard(envAllow, sourceKsName, "80-")
		envAllow.tmc.expectVRQuery(targetUID,
			fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'", targetKsName, ReverseWorkflowName(reverseWf)),
			&sqltypes.Result{},
		)
		envAllow.tmc.expectVRQuery(sourceUID,
			fmt.Sprintf("drop table `vt_%s`.`%s`", sourceKsName, tableName),
			&sqltypes.Result{},
		)

		resp, err := envAllow.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace: sourceKsName,
			Workflow: reverseWf,
			KeepData: ptr.Of(false),
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
	})

	// legacyCreateRules returns the table routing rules that the legacy
	// MoveTables Create writes. Unlike the current MoveTables create, it never
	// writes the <source>.<table> rule for primary traffic.
	legacyCreateRules := func() map[string][]string {
		toSource := []string{sourceKsName + "." + tableName}
		rules := make(map[string][]string)
		for _, typ := range []string{"", "@replica", "@rdonly"} {
			rules[tableName+typ] = toSource
			rules[targetKsName+"."+tableName+typ] = toSource
		}
		rules[sourceKsName+"."+tableName+"@replica"] = toSource
		rules[sourceKsName+"."+tableName+"@rdonly"] = toSource
		return rules
	}

	// assertRejectedWithRules seeds the given table and shard routing rules,
	// runs WorkflowDelete expecting refusal, and verifies that nothing was
	// dropped, updated or deleted and that the rules were left as they were.
	assertRejectedWithRules := func(t *testing.T, env *testEnv, req *vtctldatapb.WorkflowDeleteRequest,
		tableRules map[string][]string, shardRules map[string]string,
	) {
		t.Helper()
		env.saveRoutingRules(t, tableRules)
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, shardRules))

		recTMC := &recordingTMClient{testTMClient: env.tmc}
		env.ws.tmc = recTMC

		resp, err := env.ws.WorkflowDelete(ctx, req)
		require.ErrorIs(t, err, ErrWorkflowDeleteWritesSwitched)
		require.Nil(t, resp)

		require.Zero(t, recTMC.executeFetchAsDbaCalls.Load(), "expected no drop table / DBA queries when delete is refused")
		require.Zero(t, recTMC.updateWorkflowCalls.Load(), "expected no workflow state updates when delete is refused")
		require.Zero(t, recTMC.deleteWorkflowCalls.Load(), "expected no workflow deletions when delete is refused")

		gotRoutingRules, err := topotools.GetRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, tableRules, gotRoutingRules)

		gotShardRules, err := topotools.GetShardRoutingRules(ctx, env.ts)
		require.NoError(t, err)
		require.Equal(t, shardRules, gotShardRules)
	}

	// A partial MoveTables is finished by canceling its _reverse workflow after
	// the cutover. With the rules that the legacy MoveTables Create writes, the
	// table routing rules look switched from the _reverse workflow's side, but
	// the shard routing rules send its shard to its source keyspace.
	for _, ignoreSourceKeyspace := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse partial workflow created with the legacy client allows delete after the cutover, IgnoreSourceKeyspace=%t", ignoreSourceKeyspace), func(t *testing.T) {
			reverseWf := "partial80Dash_reverse"
			env := newTestEnv(t, ctx, defaultCellName,
				&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
				&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
			)
			t.Cleanup(env.close)
			env.tmc.schema = schema
			mockPartialStreams(env, sourceKsName, targetKsName, reverseWf, "80-")
			env.saveRoutingRules(t, legacyCreateRules())
			require.NoError(t, topotools.SaveShardRoutingRules(ctx, env.ts, map[string]string{
				targetKsName + ".-80": sourceKsName,
				sourceKsName + ".80-": targetKsName,
			}))

			if !ignoreSourceKeyspace {
				env.tmc.expectVRQuery(tabletUIDForShard(env, targetKsName, "80-"),
					fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'", targetKsName, ReverseWorkflowName(reverseWf)),
					&sqltypes.Result{},
				)
			}
			env.tmc.expectVRQuery(tabletUIDForShard(env, sourceKsName, "80-"),
				fmt.Sprintf("drop table `vt_%s`.`%s`", sourceKsName, tableName),
				&sqltypes.Result{},
			)

			resp, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
				Keyspace:             sourceKsName,
				Workflow:             reverseWf,
				KeepData:             ptr.Of(false),
				IgnoreSourceKeyspace: ignoreSourceKeyspace,
			})
			require.NoError(t, err)
			require.NotNil(t, resp)
		})
	}

	t.Run("reverse partial workflow created with the legacy client refuses delete when reversed back to source", func(t *testing.T) {
		reverseWf := "partial80Dash_reverse"
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema
		mockPartialStreams(env, sourceKsName, targetKsName, reverseWf, "80-")
		assertRejectedWithRules(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace: sourceKsName,
			Workflow: reverseWf,
			KeepData: ptr.Of(false),
		}, legacyCreateRules(), map[string]string{
			targetKsName + ".-80": sourceKsName,
			targetKsName + ".80-": sourceKsName,
		})
	})

	// The table routing check is only skipped when the shard routing rules send
	// all of the _reverse workflow's target shards to its source keyspace.
	t.Run("reverse workflow refuses delete when table routing is switched and only one of its shards is routed to its source", func(t *testing.T) {
		reverseWf := "partialAllShards_reverse"
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema
		mockPartialStreams(env, sourceKsName, targetKsName, reverseWf, "-80", "80-")
		// Table routing rules switched to the _reverse workflow's target.
		assertRejectedWithRules(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             sourceKsName,
			Workflow:             reverseWf,
			IgnoreSourceKeyspace: true,
		}, map[string][]string{
			tableName:                      {sourceKsName + "." + tableName},
			targetKsName + "." + tableName: {sourceKsName + "." + tableName},
		}, map[string]string{
			sourceKsName + ".80-": targetKsName,
		})
	})

	// The table routing check is never skipped for a forward workflow, even
	// when the default shard routing rules still send all of its target shards
	// to its source keyspace.
	t.Run("refuses delete when all shards are listed and table routing is switched with default shard routing rules", func(t *testing.T) {
		env := newTestEnv(t, ctx, defaultCellName,
			&testKeyspace{KeyspaceName: sourceKsName, ShardNames: []string{"-80", "80-"}},
			&testKeyspace{KeyspaceName: targetKsName, ShardNames: []string{"-80", "80-"}},
		)
		t.Cleanup(env.close)
		env.tmc.schema = schema

		wfName := "partialAllShards"
		mockPartialStreams(env, targetKsName, sourceKsName, wfName, "-80", "80-")
		assertRejectedWithRules(t, env, &vtctldatapb.WorkflowDeleteRequest{
			Keyspace:             targetKsName,
			Workflow:             wfName,
			IgnoreSourceKeyspace: true,
		}, map[string][]string{
			tableName:                      {targetKsName + "." + tableName},
			sourceKsName + "." + tableName: {targetKsName + "." + tableName},
		}, map[string]string{
			targetKsName + ".-80": sourceKsName,
			targetKsName + ".80-": sourceKsName,
		})
	})
}

func TestMoveTablesTrafficSwitching(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"
	vrID := 1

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

	copyTableQR := &queryResult{
		query: fmt.Sprintf("select vrepl_id, table_name, lastpk from _vt.copy_state where vrepl_id in (%d) and id in (select max(id) from _vt.copy_state where vrepl_id in (%d) group by vrepl_id, table_name)",
			vrID, vrID),
		result: &querypb.QueryResult{},
	}
	journalQR := &queryResult{
		query:  "/select val from _vt.resharding_journal.*",
		result: &querypb.QueryResult{},
	}
	// The journal that an earlier attempt at switching writes created.
	journal, err := prototext.Marshal(&binlogdatapb.Journal{
		Id:            1,
		MigrationType: binlogdatapb.MigrationType_TABLES,
		Tables:        []string{tableName},
	})
	require.NoError(t, err)
	journalExistsQR := &queryResult{
		query: "/select val from _vt.resharding_journal.*",
		result: sqltypes.ResultToProto3(sqltypes.MakeTestResult([]*querypb.Field{
			{Name: "val", Type: querypb.Type_BLOB},
		}, string(journal))),
	}
	lockTableQR := &queryResult{
		query:  fmt.Sprintf("LOCK TABLES `%s` READ", tableName),
		result: &querypb.QueryResult{},
	}
	cutoverQR := &queryResult{
		query:  "/update _vt.vreplication set state='Stopped', message='stopped for cutover' where id=.*",
		result: &querypb.QueryResult{},
	}
	createWFQR := &queryResult{
		query:  "/insert into _vt.vreplication.*",
		result: &querypb.QueryResult{},
	}
	deleteWFQR := &queryResult{
		query:  fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'", targetKeyspaceName, workflowName),
		result: &querypb.QueryResult{},
	}
	deleteReverseWFQR := &queryResult{
		query:  fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'", sourceKeyspaceName, ReverseWorkflowName(workflowName)),
		result: &querypb.QueryResult{},
	}
	createReverseWFQR := &queryResult{
		query:  "/insert into _vt.vreplication.*_reverse.*",
		result: &querypb.QueryResult{},
	}
	createJournalQR := &queryResult{
		query:  "/insert into _vt.resharding_journal.*",
		result: &querypb.QueryResult{},
	}
	freezeWFQR := &queryResult{
		query:  fmt.Sprintf("update _vt.vreplication set message = 'FROZEN' where db_name='vt_%s' and workflow='%s'", targetKeyspaceName, workflowName),
		result: &querypb.QueryResult{},
	}
	freezeReverseWFQR := &queryResult{
		query:  fmt.Sprintf("update _vt.vreplication set message = 'FROZEN' where db_name='vt_%s' and workflow='%s'", sourceKeyspaceName, ReverseWorkflowName(workflowName)),
		result: &querypb.QueryResult{},
	}
	// Canceling a forward switch restarts the workflow and deletes the
	// reverse one.
	restartWFQR := &queryResult{
		query:  fmt.Sprintf("update _vt.vreplication set state='Running', message='' where db_name='vt_%s' and workflow='%s'", targetKeyspaceName, workflowName),
		result: &querypb.QueryResult{},
	}

	hasDeniedTableEntry := func(si *topo.ShardInfo) bool {
		if si == nil || len(si.TabletControls) == 0 {
			return false
		}
		for _, tc := range si.TabletControls {
			return slices.Equal(tc.DeniedTables, []string{tableName})
		}
		return false
	}

	// For the cases that initialize sequences, the target table uses one in
	// an unsharded sequence keyspace, whose vschema doesn't define it yet.
	sequenceKeyspaceName := "global-ks"
	sequenceTableName := "t1_seq"
	sequenceTabletUID := 300
	setUpSequence := func(t *testing.T, env *testEnv, sequence string) {
		err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: targetKeyspaceName,
			Keyspace: &vschemapb.Keyspace{
				Sharded:  true,
				Vindexes: map[string]*vschemapb.Vindex{"hash": {Type: "hash"}},
				Tables: map[string]*vschemapb.Table{
					tableName: {
						ColumnVindexes: []*vschemapb.ColumnVindex{{Column: "id", Name: "hash"}},
						AutoIncrement:  &vschemapb.AutoIncrement{Column: "id", Sequence: sequence},
					},
				},
			},
		})
		require.NoError(t, err)
		env.addTablet(t, ctx, sequenceTabletUID, sequenceKeyspaceName, "0", topodatapb.TabletType_PRIMARY, true)
		require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))
	}

	// duringLockWait holds the lock on keyspace, which the switch takes second,
	// until the switch waits for it and run has returned.
	duringLockWait := func(t *testing.T, env *testEnv, keyspace string, run func()) {
		_, unlock, err := env.ts.LockKeyspace(ctx, keyspace, "other action")
		require.NoError(t, err)
		// Only the keyspace locks that a switch takes have a TTL.
		lockCalls := func() int64 {
			return env.topoFactory.GetCallStats().Counts()["LockWithTTL"]
		}
		waitCalls := lockCalls() + 2
		done := make(chan struct{})
		go func() {
			defer close(done)
			assert.Eventually(t, func() bool {
				return lockCalls() >= waitCalls
			}, 30*time.Second, 10*time.Millisecond, "the switch didn't wait for the lock")
			run()
			var err error
			unlock(&err)
			assert.NoError(t, err)
		}()
		t.Cleanup(func() { <-done })
	}
	// loseKeyspaceLock makes the lock on lost, which the switch takes first, fail
	// its checks once the switch waits for the lock on waited, as when etcd didn't
	// answer the checks that keep it alive, so that it expired during that wait.
	loseKeyspaceLock := func(lost, waited string) func(t *testing.T, env *testEnv) {
		return func(t *testing.T, env *testEnv) {
			duringLockWait(t, env, waited, func() {
				env.topoFactory.AddOperationError(memorytopo.CheckLock,
					"^keyspaces/"+lost+"$", topo.NewError(topo.NoNode, "lease"))
			})
		}
	}
	// expireLocks runs the switch on a topo server whose keyspace locks expire
	// after leaseTTL at most, over the same data as the test environment's.
	expireLocks := func(t *testing.T, env *testEnv, leaseTTL time.Duration) {
		leaseTS, err := topo.NewWithFactory(
			&leaseFactory{Factory: env.topoFactory, ttl: leaseTTL},
			"" /* serverAddress */, "" /* root */)
		require.NoError(t, err)
		t.Cleanup(leaseTS.Close)
		env.ws = NewServer(vtenv.NewTestEnv(), leaseTS, env.tmc)
	}
	// outlastLeaseDuringLockWait makes the wait for the lock on keyspace, which
	// the switch takes second, last for twice the lease of the lock that it takes
	// first.
	outlastLeaseDuringLockWait := func(keyspace string) func(t *testing.T, env *testEnv) {
		return func(t *testing.T, env *testEnv) {
			const leaseTTL = time.Second
			defaultInterval := keyspaceLockKeepAliveInterval
			keyspaceLockKeepAliveInterval = leaseTTL / 10
			t.Cleanup(func() { keyspaceLockKeepAliveInterval = defaultInterval })
			expireLocks(t, env, leaseTTL)
			duringLockWait(t, env, keyspace, func() { <-time.After(2 * leaseTTL) })
		}
	}
	// completeDuringLockWait deletes the reverse workflow's streams on the first
	// source shard, as Complete does on every shard after it drops the source
	// tables, while the switch waits for the source keyspace lock. By then the
	// switch has read the workflow. With more source shards, the Complete is one
	// that failed to delete the streams on the others. The switch locks the target
	// keyspace first, as it is the source of the reverse workflow.
	completeDuringLockWait := func(t *testing.T, env *testEnv) {
		duringLockWait(t, env, sourceKeyspaceName, func() {
			env.tmc.expectReadVReplicationWorkflowRequest(startingSourceTabletUID,
				&readVReplicationWorkflowRequestResponse{
					req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
						Workflow: ReverseWorkflowName(workflowName),
					},
					res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{},
				})
		})
	}
	// checkChangedNothing checks that a ReverseTraffic failed with wantErr, and
	// that it changed no routing rules and no denied tables.
	checkChangedNothing := func(
		wantErr string,
	) func(t *testing.T, env *testEnv, err error) {
		return func(t *testing.T, env *testEnv, err error) {
			require.ErrorContains(t, err, wantErr)
			rr, err := env.ts.GetRoutingRules(ctx)
			require.NoError(t, err)
			require.NotEmpty(t, rr.Rules)
			for _, rule := range rr.Rules {
				require.Equal(t, []string{targetKeyspaceName + "." + tableName}, rule.ToTables)
			}
			for _, ks := range []*testKeyspace{env.sourceKeyspace, env.targetKeyspace} {
				for _, shardName := range ks.ShardNames {
					si, err := env.ts.GetShard(ctx, ks.KeyspaceName, shardName)
					require.NoError(t, err)
					require.False(t, hasDeniedTableEntry(si),
						"denied tables in %s/%s", ks.KeyspaceName, shardName)
				}
			}
		}
	}

	// slowReadsLockTTL is the keyspace locks' TTL in the case with slow reads.
	const slowReadsLockTTL = 2 * time.Second

	completedErr := fmt.Sprintf("failed to check the workflow's streams after locking the keyspaces: "+
		"no streams found in keyspace %s for %s", sourceKeyspaceName, ReverseWorkflowName(workflowName))

	partlyCompletedErr := fmt.Sprintf("failed to check the workflow's streams after locking the keyspaces: "+
		"the streams in keyspace %s for %s were on shards -80,80- and are now on shards 80-",
		sourceKeyspaceName, ReverseWorkflowName(workflowName))

	testcases := []struct {
		name                           string
		sourceKeyspace, targetKeyspace *testKeyspace
		req                            *vtctldatapb.WorkflowSwitchTrafficRequest
		multiTenant                    bool
		preFunc                        func(env *testEnv)
		// setUp, when set, runs after preFunc.
		setUp func(t *testing.T, env *testEnv)
		// check, when set, runs after the switch, whether or not it failed.
		check func(t *testing.T, env *testEnv, err error)
		// expectQueries, when set, replaces the default expected queries.
		expectQueries func(env *testEnv, source, target *testKeyspace)
		want          *vtctldatapb.WorkflowSwitchTrafficResponse
		wantErr       bool
		// wantCanceled means that the failed switch must have been canceled,
		// leaving writes on the source.
		wantCanceled bool
		// wantRefreshWarnings means that the forced partial refreshes of the
		// failing source and target tablets must be logged.
		wantRefreshWarnings bool
	}{
		{
			name: "basic forward",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionForward),
				TabletTypes: allTabletTypes,
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("SwitchTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "Reads Not Switched. Writes Not Switched",
				CurrentState: "All Reads Switched. Writes Switched",
			},
		},
		{
			name: "forward for read-only tablets with a lock wait that outlasts the lease",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionForward),
				TabletTypes: roTabletTypes,
			},
			setUp: outlastLeaseDuringLockWait(targetKeyspaceName),
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("SwitchTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "Reads Not Switched. Writes Not Switched",
				CurrentState: "All Reads Switched. Writes Not Switched",
			},
		},
		{
			name: "forward for primary tablets with a lock wait that outlasts the lease",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionForward),
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
			},
			setUp: outlastLeaseDuringLockWait(targetKeyspaceName),
			expectQueries: func(env *testEnv, source, target *testKeyspace) {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, copyTableQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, cutoverQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, journalQR)
				for range target.ShardNames { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, lockTableQR)
				}
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, deleteReverseWFQR)
				for range target.ShardNames { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, createReverseWFQR)
				}
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, createJournalQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, freezeWFQR)
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("SwitchTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "Reads Not Switched. Writes Not Switched",
				CurrentState: "Reads Not Switched. Writes Switched",
			},
		},
		{
			// Reading the shards one at a time under the keyspace locks, which
			// nothing renews then, would outlast the locks' TTL.
			name: "forward for read-only tablets with slow reads of many shards",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames: []string{
					"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-",
				},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionForward),
				TabletTypes: roTabletTypes,
				Timeout:     protoutil.DurationToProto(slowReadsLockTTL),
			},
			setUp: func(t *testing.T, env *testEnv) {
				expireLocks(t, env, slowReadsLockTTL)
				// The eight reads take 1.6 times the TTL in total.
				env.tmc.readVReplicationWorkflowDelay = slowReadsLockTTL / 5
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("SwitchTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "Reads Not Switched. Writes Not Switched",
				CurrentState: "All Reads Switched. Writes Not Switched",
			},
		},
		{
			name: "forward with sequence initialization",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:                  targetKeyspaceName,
				Workflow:                  workflowName,
				Direction:                 int32(DirectionForward),
				TabletTypes:               allTabletTypes,
				InitializeTargetSequences: true,
			},
			setUp: func(t *testing.T, env *testEnv) {
				setUpSequence(t, env, fmt.Sprintf("`%s`.`%s`", sequenceKeyspaceName, sequenceTableName))
				// VTGate uses the table names in a vschema as they are, so
				// this entry, whose name is in backticks, doesn't define the
				// backing table.
				err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
					Name: sequenceKeyspaceName,
					Keyspace: &vschemapb.Keyspace{Tables: map[string]*vschemapb.Table{
						fmt.Sprintf("`%s`", sequenceTableName): {Type: "sequence"},
					}},
				})
				require.NoError(t, err)
				// The target shards report different maxima, and the highest
				// one initializes the sequence.
				for i, maxValue := range []int64{5, 7} {
					env.tmc.expectGetMaxValueForSequencesRequest(uint32(startingTargetTabletUID+i*tabletUIDStep), &getMaxValueForSequencesRequestResponse{
						req: &tabletmanagerdatapb.GetMaxValueForSequencesRequest{
							Sequences: []*tabletmanagerdatapb.GetMaxValueForSequencesRequest_SequenceMetadata{{
								BackingTableName:        sequenceTableName,
								UsingColEscaped:         "`id`",
								UsingTableNameEscaped:   fmt.Sprintf("`%s`", tableName),
								UsingTableDbNameEscaped: fmt.Sprintf("`vt_%s`", targetKeyspaceName),
							}},
						},
						res: &tabletmanagerdatapb.GetMaxValueForSequencesResponse{
							MaxValuesBySequenceTable: map[string]int64{sequenceTableName: maxValue},
						},
					})
				}
				env.tmc.expectUpdateSequenceTablesRequest(uint32(sequenceTabletUID), &tabletmanagerdatapb.UpdateSequenceTablesRequest{
					Sequences: []*tabletmanagerdatapb.UpdateSequenceTablesRequest_SequenceMetadata{{
						BackingTableName:   sequenceTableName,
						BackingTableDbName: "vt_" + sequenceKeyspaceName,
						MaxValue:           7,
					}},
				})
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("SwitchTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "Reads Not Switched. Writes Not Switched",
				CurrentState: "All Reads Switched. Writes Switched",
			},
			check: func(t *testing.T, env *testEnv, _ error) {
				// The backing table is added to the sequence keyspace's vschema
				// under its raw name, and the switch's routing rebuild
				// publishes it, so VTGate resolves the target table's sequence
				// to it.
				kvs, err := env.ts.GetVSchema(ctx, sequenceKeyspaceName)
				require.NoError(t, err)
				assert.Equal(t, map[string]*vschemapb.Table{
					fmt.Sprintf("`%s`", sequenceTableName): {Type: "sequence"},
					sequenceTableName:                      {Type: "sequence"},
				}, kvs.Tables)
				srvVSchema, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
				require.NoError(t, err)
				vschema := vindexes.BuildVSchema(srvVSchema, env.ws.SQLParser())
				targetVSchema := vschema.Keyspaces[targetKeyspaceName]
				require.NoError(t, targetVSchema.Error)
				usingTable := targetVSchema.Tables[tableName]
				require.NotNil(t, usingTable)
				require.NotNil(t, usingTable.AutoIncrement)
				assert.Equal(t, vindexes.TypeSequence, usingTable.AutoIncrement.Sequence.Type)
				// Both maxima were read, and the sequence was initialized.
				env.tmc.mu.Lock()
				defer env.tmc.mu.Unlock()
				assert.Empty(t, env.tmc.getMaxValueForSequencesRequests)
				assert.Empty(t, env.tmc.updateSequenceTablesRequests)
			},
		},
		{
			name: "forward with sequence initialization that fails to create the backing table",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:                  targetKeyspaceName,
				Workflow:                  workflowName,
				Direction:                 int32(DirectionForward),
				TabletTypes:               allTabletTypes,
				InitializeTargetSequences: true,
			},
			setUp: func(t *testing.T, env *testEnv) {
				// No keyspace defines the unqualified sequence, so it's created
				// in the workflow's global keyspace, which fails.
				setUpSequence(t, env, sequenceTableName)
				env.tmc.expectReadVReplicationWorkflowRequestOnTargetTablets(&readVReplicationWorkflowRequestResponse{
					req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{Workflow: workflowName},
					res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
						Workflow:     workflowName,
						WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
						Options:      fmt.Sprintf(`{"global_keyspace": %q}`, sequenceKeyspaceName),
						Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Tables:   []string{tableName},
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{{Match: tableName, Filter: "select * from " + tableName}},
								},
							},
						}},
					},
				})
				env.tmc.expectApplySchemaRequest(uint32(sequenceTabletUID), &applySchemaRequestResponse{
					matchSqlOnly: true,
					change:       &tmutils.SchemaChange{SQL: fmt.Sprintf("/create table if not exists `%s`", sequenceTableName)},
					err:          errors.New("create failed"),
				})
			},
			// Only the queries that switching reads runs, and the journal check
			// of switching writes, as the failure comes before switching writes
			// runs any other.
			expectQueries: func(env *testEnv, source, target *testKeyspace) {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, copyTableQR)
				// Switching reads and switching writes each check the journal.
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, journalQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, journalQR)
			},
			wantErr: true,
			check: func(t *testing.T, env *testEnv, err error) {
				require.ErrorContains(t, err, fmt.Sprintf("failed to prepare the sequences used in the %s keyspace", targetKeyspaceName))
				require.ErrorContains(t, err, "create failed")
				// The switch failed before writes stopped, so the source still
				// takes them, and nothing was added to a vschema.
				si, err := env.ts.GetShard(ctx, sourceKeyspaceName, "0")
				require.NoError(t, err)
				assert.False(t, hasDeniedTableEntry(si))
				kvs, err := env.ts.GetVSchema(ctx, sequenceKeyspaceName)
				require.NoError(t, err)
				assert.Empty(t, kvs.Tables)
				env.tmc.mu.Lock()
				defer env.tmc.mu.Unlock()
				assert.Empty(t, env.tmc.applySchemaRequests[uint32(sequenceTabletUID)])
				for tabletID, queries := range env.tmc.vrQueries {
					assert.Empty(t, queries, "queries not run on tablet %d", tabletID)
				}
			},
		},
		{
			// An earlier attempt created the journal, so this one only finishes
			// the switch. Preparing the sequences would fail, as in the case
			// above, but it isn't attempted.
			name: "forward with sequence initialization after the journal was created",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:                  targetKeyspaceName,
				Workflow:                  workflowName,
				Direction:                 int32(DirectionForward),
				TabletTypes:               allTabletTypes,
				InitializeTargetSequences: true,
			},
			setUp: func(t *testing.T, env *testEnv) {
				setUpSequence(t, env, sequenceTableName)
				env.tmc.expectReadVReplicationWorkflowRequestOnTargetTablets(&readVReplicationWorkflowRequestResponse{
					req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{Workflow: workflowName},
					res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
						Workflow:     workflowName,
						WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
						Options:      fmt.Sprintf(`{"global_keyspace": %q}`, sequenceKeyspaceName),
						Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Tables:   []string{tableName},
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{{Match: tableName, Filter: "select * from " + tableName}},
								},
							},
						}},
					},
				})
				env.tmc.expectApplySchemaRequest(uint32(sequenceTabletUID), &applySchemaRequestResponse{
					matchSqlOnly: true,
					change:       &tmutils.SchemaChange{SQL: fmt.Sprintf("/create table if not exists `%s`", sequenceTableName)},
					err:          errors.New("create failed"),
				})
			},
			expectQueries: func(env *testEnv, source, target *testKeyspace) {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, copyTableQR)
				// Switching reads and switching writes each check the journal.
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, journalExistsQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, journalExistsQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, freezeWFQR)
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("SwitchTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "Reads Not Switched. Writes Not Switched",
				CurrentState: "All Reads Switched. Writes Switched",
			},
			check: func(t *testing.T, env *testEnv, _ error) {
				// The sequences weren't prepared: no backing table was created
				// and nothing was added to a vschema.
				kvs, err := env.ts.GetVSchema(ctx, sequenceKeyspaceName)
				require.NoError(t, err)
				assert.Empty(t, kvs.Tables)
				env.tmc.mu.Lock()
				defer env.tmc.mu.Unlock()
				assert.Len(t, env.tmc.applySchemaRequests[uint32(sequenceTabletUID)], 1)
				// The rest of the switch ran, through freezing the workflow.
				for tabletID, queries := range env.tmc.vrQueries {
					assert.Empty(t, queries, "queries not run on tablet %d", tabletID)
				}
			},
		},
		{
			name: "basic backward",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: allTabletTypes,
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("ReverseTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "All Reads Switched. Writes Switched",
				CurrentState: "Reads Not Switched. Writes Not Switched",
			},
		},
		{
			// An older release let SwitchTraffic switch a Materialize
			// workflow; reversing it must still work after an upgrade.
			name: "backward for a Materialize workflow whose traffic was switched",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: allTabletTypes,
			},
			preFunc: func(env *testEnv) {
				workflowType := binlogdatapb.VReplicationWorkflowType_Materialize
				env.tmc.workflowType = &workflowType
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("ReverseTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "All Reads Switched. Writes Switched",
				CurrentState: "Reads Not Switched. Writes Not Switched",
			},
		},
		{
			// The backward exemption must not reach a Materialize workflow
			// through its _reverse workflow: the redirect would load the
			// original workflow and switch its traffic forward again.
			name: "backward through the _reverse workflow of a reversed Materialize workflow",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    sourceKeyspaceName,
				Workflow:    workflowName + reverseSuffix,
				Direction:   int32(DirectionBackward),
				TabletTypes: allTabletTypes,
			},
			preFunc: func(env *testEnv) {
				workflowType := binlogdatapb.VReplicationWorkflowType_Materialize
				env.tmc.workflowType = &workflowType
			},
			setUp: func(t *testing.T, env *testEnv) {
				env.tmc.reverse.Store(true)
				// The routing rules as they are after the traffic was
				// switched and then reversed: back on the source.
				env.updateTableRoutingRules(t, ctx, allTabletTypes, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, sourceKeyspaceName)
			},
			expectQueries: func(env *testEnv, source, target *testKeyspace) {},
			check: func(t *testing.T, env *testEnv, err error) {
				require.EqualError(t, err, "invalid action for Materialize workflow: SwitchTraffic")
				require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
				rr, err := env.ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				for _, rule := range rr.Rules {
					require.Equal(t, []string{sourceKeyspaceName + "." + tableName}, rule.ToTables, "routing rule for %s", rule.FromTable)
				}
				for _, keyspace := range []string{sourceKeyspaceName, targetKeyspaceName} {
					shards, err := env.ts.GetShardNames(ctx, keyspace)
					require.NoError(t, err)
					for _, shardName := range shards {
						si, err := env.ts.GetShard(ctx, keyspace, shardName)
						require.NoError(t, err)
						require.False(t, hasDeniedTableEntry(si), "denied tables in %s/%s", keyspace, shardName)
					}
				}
			},
			wantErr: true,
		},
		{
			name: "backward for read-only tablets",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: roTabletTypes,
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("ReverseTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "All Reads Switched. Writes Not Switched",
				CurrentState: "Reads Not Switched. Writes Not Switched",
			},
		},
		{
			// Writes are not switched, so the source keyspace is locked first.
			name: "backward for read-only tablets with a lost keyspace lock",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: roTabletTypes,
			},
			setUp:   loseKeyspaceLock(sourceKeyspaceName, targetKeyspaceName),
			check:   checkChangedNothing(sourceKeyspaceName + " keyspace lock was lost"),
			wantErr: true,
		},
		{
			// Writes are switched, so the reverse workflow is switched, and its
			// source, the target keyspace, is locked first.
			name: "backward with a lost keyspace lock",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: allTabletTypes,
			},
			setUp:   loseKeyspaceLock(targetKeyspaceName, sourceKeyspaceName),
			check:   checkChangedNothing(targetKeyspaceName + " keyspace lock was lost"),
			wantErr: true,
		},
		{
			// As above, but only the write switch runs.
			name: "backward for primary tablets with a lost keyspace lock",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
			},
			setUp:   loseKeyspaceLock(targetKeyspaceName, sourceKeyspaceName),
			check:   checkChangedNothing(targetKeyspaceName + " keyspace lock was lost"),
			wantErr: true,
		},
		{
			// Writes are switched too, so the reverse workflow is switched.
			name: "backward for read-only tablets with a workflow completed during the lock wait",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: roTabletTypes,
			},
			setUp: func(t *testing.T, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, allTabletTypes, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				completeDuringLockWait(t, env)
			},
			expectQueries: func(env *testEnv, source, target *testKeyspace) {
				env.tmc.reverse.Store(true)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, copyTableQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, journalQR)
			},
			check:   checkChangedNothing(completedErr),
			wantErr: true,
		},
		{
			// Writes are switched too, so the reverse workflow is switched.
			name: "backward for read-only tablets with a workflow partly completed during the lock wait",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: roTabletTypes,
			},
			setUp: func(t *testing.T, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, allTabletTypes, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				completeDuringLockWait(t, env)
			},
			expectQueries: func(env *testEnv, source, target *testKeyspace) {
				env.tmc.reverse.Store(true)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, copyTableQR)
				for range source.ShardNames { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, journalQR)
				}
			},
			check:   checkChangedNothing(partlyCompletedErr),
			wantErr: true,
		},
		{
			// Only the write switch runs.
			name: "backward for primary tablets with a workflow completed during the lock wait",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
			},
			setUp:   completeDuringLockWait,
			check:   checkChangedNothing(completedErr),
			wantErr: true,
		},
		{
			// Only the write switch runs.
			name: "backward for primary tablets with a workflow partly completed during the lock wait",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
			},
			setUp:   completeDuringLockWait,
			check:   checkChangedNothing(partlyCompletedErr),
			wantErr: true,
		},
		{
			name: "backward for multi-tenant workflow and read-only tablets",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: roTabletTypes,
			},
			multiTenant: true,
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("ReverseTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "All Reads Switched. Writes Not Switched",
				CurrentState: "Reads Not Switched. Writes Not Switched",
			},
		},
		{
			name: "backward for multi-tenant workflow for all tablet types",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			multiTenant: true,
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: allTabletTypes,
			},
			wantErr: true,
		},
		{
			name: "forward with tablet refresh error",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionForward),
				TabletTypes: allTabletTypes,
			},
			preFunc: func(env *testEnv) {
				env.tmc.SetRefreshStateError(env.tablets[sourceKeyspaceName][startingSourceTabletUID], errors.New("tablet refresh error"))
				env.tmc.SetRefreshStateError(env.tablets[targetKeyspaceName][startingTargetTabletUID], errors.New("tablet refresh error"))
			},
			wantErr: true,
		},
		{
			name: "forward with tablet refresh error and force",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionForward),
				TabletTypes: allTabletTypes,
				Force:       true,
			},
			preFunc: func(env *testEnv) {
				env.tmc.SetRefreshStateError(env.tablets[sourceKeyspaceName][startingSourceTabletUID], errors.New("tablet refresh error"))
				env.tmc.SetRefreshStateError(env.tablets[targetKeyspaceName][startingTargetTabletUID], errors.New("tablet refresh error"))
			},
			want: &vtctldatapb.WorkflowSwitchTrafficResponse{
				Summary:      fmt.Sprintf("SwitchTraffic was successful for workflow %s.%s", targetKeyspaceName, workflowName),
				StartState:   "Reads Not Switched. Writes Not Switched",
				CurrentState: "All Reads Switched. Writes Switched",
			},
			wantRefreshWarnings: true,
		},
		{
			name: "forward with an error reading the source positions",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionForward),
				TabletTypes: allTabletTypes,
			},
			preFunc: func(env *testEnv) {
				env.tmc.setPrimaryPositionError(env.tablets[sourceKeyspaceName][startingSourceTabletUID], errors.New("position read failed"))
			},
			expectQueries: func(env *testEnv, source, target *testKeyspace) {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, copyTableQR)
				for i := 0; i < len(target.ShardNames); i++ { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, journalQR)
				}
				for i := 0; i < len(target.ShardNames); i++ { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, lockTableQR)
				}
				env.tmc.expectVRQueryResultOnKeyspaceTablets(target.KeyspaceName, restartWFQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(source.KeyspaceName, deleteReverseWFQR)
			},
			wantErr:      true,
			wantCanceled: true,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			require.NotNil(t, tc.sourceKeyspace)
			require.NotNil(t, tc.targetKeyspace)
			require.NotNil(t, tc.req)
			env := newTestEnv(t, ctx, defaultCellName, tc.sourceKeyspace, tc.targetKeyspace)
			defer env.close()
			env.tmc.schema = schema

			if tc.expectQueries != nil {
				tc.expectQueries(env, tc.sourceKeyspace, tc.targetKeyspace)
			} else if tc.req.Direction == int32(DirectionForward) {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, copyTableQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, cutoverQR)
				for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, journalQR)
				}
				for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, lockTableQR)
				}
				env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, deleteReverseWFQR)
				for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, createReverseWFQR)
				}
				env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, createJournalQR)
				env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, freezeWFQR)
			} else {
				env.tmc.reverse.Store(true)
				// Setup the routing rules as they would be after having previously done SwitchTraffic.
				env.updateTableRoutingRules(t, ctx, tc.req.TabletTypes, []string{tableName},
					tc.sourceKeyspace.KeyspaceName, tc.targetKeyspace.KeyspaceName, tc.targetKeyspace.KeyspaceName)
				if !slices.Contains(tc.req.TabletTypes, topodatapb.TabletType_PRIMARY) {
					for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, journalQR)
					}
				} else {
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, copyTableQR)
					for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, journalQR)
					}
					for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, lockTableQR)
					}
					for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, cutoverQR)
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, deleteWFQR)
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, createWFQR)
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, createJournalQR)
					}
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, freezeReverseWFQR)
				}
			}

			if tc.preFunc != nil {
				tc.preFunc(env)
			}
			if tc.setUp != nil {
				tc.setUp(t, env)
			}

			if tc.multiTenant {
				rwr := &readVReplicationWorkflowRequestResponse{
					req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
						Workflow: workflowName,
					},
					res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
						WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
						Options:      `{"tenant_id": "1"}`, // This is all we need for it to be considered a multi-tenant workflow
						Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
							{
								Id: 1,
								Bls: &binlogdatapb.BinlogSource{
									Keyspace: sourceKeyspaceName,
									Shard:    "0",
									Filter: &binlogdatapb.Filter{
										Rules: []*binlogdatapb.Rule{
											{
												Match:  "t1",
												Filter: "select * from t1",
											},
										},
									},
								},
							},
						},
					},
				}
				env.tmc.expectReadVReplicationWorkflowRequestOnTargetTablets(rwr)
				// Multi-tenant workflows also use keyspace routing rules. So we set those
				// up as if we've already switched the traffic.
				if tc.req.Direction == int32(DirectionBackward) {
					err := changeKeyspaceRouting(ctx, env.ts, tc.req.TabletTypes, tc.sourceKeyspace.KeyspaceName,
						tc.targetKeyspace.KeyspaceName, "SwitchTraffic")
					require.NoError(t, err)
				}
			}

			logs := logtest.Capture(t, slog.LevelInfo)
			got, err := env.ws.WorkflowSwitchTraffic(ctx, tc.req)
			if tc.check != nil {
				defer tc.check(t, env, err)
			}
			if tc.wantErr {
				require.Error(t, err)
				if tc.wantCanceled {
					require.ErrorContains(t, err, "failed to gather replication positions")
					require.NotContains(t, err.Error(), "cancel migration failed")
					// Writes are back on the source, and every expected
					// query, including the cancel's, was run.
					for _, keyspace := range []*testKeyspace{tc.sourceKeyspace, tc.targetKeyspace} {
						for _, shardName := range keyspace.ShardNames {
							si, err := env.ts.GetShard(ctx, keyspace.KeyspaceName, shardName)
							require.NoError(t, err)
							require.Equal(t, keyspace == tc.targetKeyspace, hasDeniedTableEntry(si), "denied tables in %s/%s", keyspace.KeyspaceName, shardName)
						}
					}
					for tabletID, queries := range env.tmc.vrQueries {
						require.Empty(t, queries, "queries not run on tablet %d", tabletID)
					}
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want.String(), got.String(), "Server.WorkflowSwitchTraffic() = %v, want %v", got, tc.want)

			if tc.wantRefreshWarnings {
				refreshed := make(map[string]bool)
				for _, record := range logs.Records(t) {
					msg := record["msg"]
					if msg != "failed to successfully refresh all tablets in the source shard" &&
						msg != "failed to successfully refresh all tablets in the target shard" {
						continue
					}
					assert.Equal(t, "WARN", record["level"])
					assert.Equal(t, workflowName, record["workflow"])
					assert.Contains(t, record["partial_refresh_details"], "tablet refresh error")
					// The refresh RPC failed but the topo read didn't, so there
					// is no error to log.
					assert.NotContains(t, record, "error")
					refreshed[fmt.Sprintf("%s %s/%s", msg, record["keyspace"], record["shard"])] = true
				}
				assert.True(t, refreshed["failed to successfully refresh all tablets in the source shard "+sourceKeyspaceName+"/0"], refreshed)
				assert.True(t, refreshed["failed to successfully refresh all tablets in the target shard "+targetKeyspaceName+"/-80"], refreshed)
			}

			if tc.multiTenant { // Confirm the keyspace routing rules
				gotKrrs, err := env.ts.GetKeyspaceRoutingRules(ctx)
				require.NoError(t, err)
				sort.Slice(gotKrrs.Rules, func(i, j int) bool {
					return gotKrrs.Rules[i].FromKeyspace < gotKrrs.Rules[j].FromKeyspace
				})
				expectedKrrs := &vschemapb.KeyspaceRoutingRules{}
				for _, tabletType := range tc.req.TabletTypes {
					suffix := ""
					if tabletType != topodatapb.TabletType_PRIMARY {
						suffix = "@" + strings.ToLower(tabletType.String())
					}
					toKs, fromKs := tc.sourceKeyspace.KeyspaceName, tc.targetKeyspace.KeyspaceName
					if tc.req.Direction == int32(DirectionBackward) {
						fromKs, toKs = toKs, fromKs
					}
					expectedKrrs.Rules = append(expectedKrrs.Rules, &vschemapb.KeyspaceRoutingRule{
						FromKeyspace: fromKs + suffix,
						ToKeyspace:   toKs,
					})
				}
				sort.Slice(expectedKrrs.Rules, func(i, j int) bool {
					return expectedKrrs.Rules[i].FromKeyspace < expectedKrrs.Rules[j].FromKeyspace
				})
				require.Equal(t, expectedKrrs.String(), gotKrrs.String())
			} else { // Confirm the [table] routing rules
				rr, err := env.ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				for _, rr := range rr.Rules {
					_, rrTabletType, found := strings.Cut(rr.FromTable, "@")
					if !found { // No @<tablet_type> is primary
						rrTabletType = topodatapb.TabletType_PRIMARY.String()
					}
					tabletType, err := topoproto.ParseTabletType(rrTabletType)
					require.NoError(t, err)

					var to string
					if slices.Contains(tc.req.TabletTypes, tabletType) {
						to = fmt.Sprintf("%s.%s", tc.targetKeyspace.KeyspaceName, tableName)
						if tc.req.Direction == int32(DirectionBackward) {
							to = fmt.Sprintf("%s.%s", tc.sourceKeyspace.KeyspaceName, tableName)
						}
					} else {
						to = fmt.Sprintf("%s.%s", tc.sourceKeyspace.KeyspaceName, tableName)
						if tc.req.Direction == int32(DirectionBackward) {
							to = fmt.Sprintf("%s.%s", tc.targetKeyspace.KeyspaceName, tableName)
						}
					}
					for _, tt := range rr.ToTables {
						require.Equal(t, to, tt, "Additional info: tablet type: %s, rr.FromTable: %s, rr.ToTables: %v, to string: %s",
							tabletType.String(), rr.FromTable, rr.ToTables, to)
					}
				}
			}

			// Confirm that we have the expected denied tables entries.
			if slices.Contains(tc.req.TabletTypes, topodatapb.TabletType_PRIMARY) {
				for _, keyspace := range []*testKeyspace{tc.sourceKeyspace, tc.targetKeyspace} {
					for _, shardName := range keyspace.ShardNames {
						si, err := env.ts.GetShard(ctx, keyspace.KeyspaceName, shardName)
						require.NoError(t, err)
						switch {
						case keyspace == tc.sourceKeyspace && tc.req.Direction == int32(DirectionForward):
							require.True(t, hasDeniedTableEntry(si))
						case keyspace == tc.sourceKeyspace && tc.req.Direction == int32(DirectionBackward):
							require.False(t, hasDeniedTableEntry(si))
						case keyspace == tc.targetKeyspace && tc.req.Direction == int32(DirectionForward):
							require.False(t, hasDeniedTableEntry(si))
						case keyspace == tc.targetKeyspace && tc.req.Direction == int32(DirectionBackward):
							require.True(t, hasDeniedTableEntry(si))
						}
					}
				}
			}
		})
	}
}

// TestCanSwitchRefreshesShardsConcurrently confirms that the tablet refresh done before
// switching traffic refreshes the shards concurrently, so it does not fail when refreshing
// the shards one at a time would take longer than shardTabletRefreshTimeout.
func TestCanSwitchRefreshesShardsConcurrently(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*shardTabletRefreshTimeout)
	defer cancel()

	workflowName := "wf1"
	tableName := "t1"
	targetShards, err := key.GenerateShardRanges(16, 0)
	require.NoError(t, err)
	sourceKeyspace := &testKeyspace{
		KeyspaceName: "sourceks",
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: "targetks",
		ShardNames:   targetShards,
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
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspace.KeyspaceName, &queryResult{
		query:  "/select vrepl_id, table_name, lastpk from _vt.copy_state.*",
		result: &querypb.QueryResult{},
	})
	// Refreshing the target shards one at a time takes 1.6 times the timeout.
	env.tmc.refreshStateDelay = shardTabletRefreshTimeout / 10

	ts, err := env.ws.buildTrafficSwitcher(ctx, targetKeyspace.KeyspaceName, workflowName)
	require.NoError(t, err)
	reason, err := env.ws.canSwitch(ctx, ts, 30, nil)
	require.NoError(t, err)
	require.Empty(t, reason)
}

func TestMoveTablesSwitchWritesCompletesAfterCancelOnFreeze(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	const (
		workflowName       = "wf1"
		tableName          = "t1"
		sourceKeyspaceName = "sourceks"
		targetKeyspaceName = "targetks"
	)

	env := newTestEnv(t, ctx, defaultCellName, &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}, &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	})
	defer env.close()

	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}

	journalQR := &queryResult{
		query:  "/select val from _vt.resharding_journal.*",
		result: &querypb.QueryResult{},
	}
	lockTableQR := &queryResult{
		query:  fmt.Sprintf("LOCK TABLES `%s` READ", tableName),
		result: &querypb.QueryResult{},
	}
	cutoverQR := &queryResult{
		query:  "/update _vt.vreplication set state='Stopped', message='stopped for cutover' where id=.*",
		result: &querypb.QueryResult{},
	}
	deleteReverseWFQR := &queryResult{
		query:  fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'", sourceKeyspaceName, ReverseWorkflowName(workflowName)),
		result: &querypb.QueryResult{},
	}
	createReverseWFQR := &queryResult{
		query:  "/insert into _vt.vreplication.*_reverse.*",
		result: &querypb.QueryResult{},
	}
	createJournalQR := &queryResult{
		query:  "/insert into _vt.resharding_journal.*",
		result: &querypb.QueryResult{},
	}
	freezeWFQR := &queryResult{
		query: fmt.Sprintf("update _vt.vreplication set message = 'FROZEN' where db_name='vt_%s' and workflow='%s'", targetKeyspaceName, workflowName),
		beforeReturnHook: func(context.Context, *topodatapb.Tablet, string) {
			cancel()
		},
		returnContextErr: true,
	}

	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, cutoverQR)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, journalQR)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, lockTableQR)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, lockTableQR)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, deleteReverseWFQR)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, createReverseWFQR)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, createJournalQR)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, freezeWFQR)

	ts, state, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)

	_, _, err = env.ws.switchWrites(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace: targetKeyspaceName,
		Workflow: workflowName,
	}, ts, state, time.Second, false)
	require.NoError(t, err)

	rules, err := topotools.GetRoutingRules(t.Context(), env.ts)
	require.NoError(t, err)
	require.Equal(t, []string{targetKeyspaceName + "." + tableName}, rules[tableName])
	require.Equal(t, []string{targetKeyspaceName + "." + tableName}, rules[sourceKeyspaceName+"."+tableName])

	sourceShard, err := env.ts.GetShard(t.Context(), sourceKeyspaceName, "0")
	require.NoError(t, err)
	require.Len(t, sourceShard.TabletControls, 1)
	require.Equal(t, []string{tableName}, sourceShard.TabletControls[0].DeniedTables)

	targetShard, err := env.ts.GetShard(t.Context(), targetKeyspaceName, "0")
	require.NoError(t, err)
	require.Empty(t, targetShard.TabletControls)

	tsAfter, stateAfter, err := env.ws.getWorkflowState(t.Context(), targetKeyspaceName, workflowName)
	require.NoError(t, err)
	require.True(t, stateAfter.WritesSwitched, "expected writes to remain switched after the original context was canceled")
	require.True(t, tsAfter.frozen, "expected the target workflow to be frozen even though the original context was canceled")
}

func TestWorkflowSwitchTrafficFailsForInvalidMoveTablesSourceKeyspace(t *testing.T) {
	ctx := t.Context()

	const (
		workflowName       = "wf1"
		tableName          = "t1"
		sourceKeyspaceName = "sourceks"
		targetKeyspaceName = "targetks"
	)

	env := newTestEnv(t, ctx, defaultCellName, &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   []string{"0"},
	}, &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"0"},
	})
	defer env.close()

	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}

	env.tmc.expectReadVReplicationWorkflowRequestOnTargetTablets(&readVReplicationWorkflowRequestResponse{
		req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
			Workflow: workflowName,
		},
		res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
			Workflow:     workflowName,
			WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
			Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{{
				Id: 1,
				Bls: &binlogdatapb.BinlogSource{
					Keyspace: targetKeyspaceName,
					Shard:    "0",
					Filter: &binlogdatapb.Filter{
						Rules: []*binlogdatapb.Rule{{
							Match: tableName,
						}},
					},
				},
			}},
		},
	})

	_, err := env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:    targetKeyspaceName,
		Workflow:    workflowName,
		TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
		Direction:   int32(DirectionForward),
	})
	require.EqualError(t, err, fmt.Sprintf("workflow %s.%s is invalid: MoveTables source keyspace matches target keyspace (%s)", targetKeyspaceName, workflowName, targetKeyspaceName))
}

// TestValidateMigrationWorkflowType pins the allow-list of workflow types that
// SwitchTraffic and Complete accept, and the error code for every other type,
// including any type added to the proto later.
func TestValidateMigrationWorkflowType(t *testing.T) {
	allowed := map[binlogdatapb.VReplicationWorkflowType]bool{
		binlogdatapb.VReplicationWorkflowType_MoveTables: true,
		binlogdatapb.VReplicationWorkflowType_Reshard:    true,
		binlogdatapb.VReplicationWorkflowType_Migrate:    true,
	}
	for value, name := range binlogdatapb.VReplicationWorkflowType_name {
		workflowType := binlogdatapb.VReplicationWorkflowType(value)
		t.Run(name, func(t *testing.T) {
			err := validateMigrationWorkflowType(&trafficSwitcher{workflowType: workflowType}, "SwitchTraffic")
			if allowed[workflowType] {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: SwitchTraffic", name))
			require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		})
	}
}

// TestWorkflowSwitchTrafficRejectsNonMigrationWorkflows ensures that
// SwitchTraffic and Complete refuse Materialize and CreateLookupIndex
// workflows. They replicate into tables that are not a migration target, so
// switching them would route the table's traffic onto the materialized copy
// and freeze the streams, and the denied tables the switch sets would survive
// a later Materialize cancel.
func TestWorkflowSwitchTrafficRejectsNonMigrationWorkflows(t *testing.T) {
	const (
		workflowName       = "wf1"
		tableName          = "t1"
		sourceKeyspaceName = "sourceks"
		targetKeyspaceName = "targetks"
	)

	for _, workflowType := range []binlogdatapb.VReplicationWorkflowType{
		binlogdatapb.VReplicationWorkflowType_Materialize,
		binlogdatapb.VReplicationWorkflowType_CreateLookupIndex,
		binlogdatapb.VReplicationWorkflowType_OnlineDDL,
	} {
		t.Run(workflowType.String(), func(t *testing.T) {
			ctx := t.Context()
			env := newTestEnv(t, ctx, defaultCellName, &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			}, &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"0"},
			})
			t.Cleanup(env.close)

			env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
				tableName: {
					TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
						Name:   tableName,
						Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
					}},
				},
			}
			expectReadOf := func(workflow string) {
				env.tmc.expectReadVReplicationWorkflowRequestOnTargetTablets(&readVReplicationWorkflowRequestResponse{
					req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
						Workflow: workflow,
					},
					res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
						Workflow:     workflow,
						WorkflowType: workflowType,
						Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{{
							Id: 1,
							Bls: &binlogdatapb.BinlogSource{
								Keyspace: sourceKeyspaceName,
								Shard:    "0",
								Filter: &binlogdatapb.Filter{
									Rules: []*binlogdatapb.Rule{{
										Match: tableName,
									}},
								},
							},
						}},
					},
				})
			}
			expectRead := func() { expectReadOf(workflowName) }

			expectRead()
			_, err := env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Direction:   int32(DirectionForward),
			})
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: SwitchTraffic", workflowType))

			// A direction that is neither forward nor backward skips the
			// backward redirect and would switch writes forward.
			expectRead()
			_, err = env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Direction:   int32(DirectionBackward) + 1,
			})
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: SwitchTraffic", workflowType))

			// A backward request that names the _reverse workflow would be
			// redirected to the original workflow and switch it forward, so it
			// is checked as well. The check uses the workflow name rather than
			// IsReverse, which getWorkflowState does not set for
			// CreateLookupIndex workflows.
			reverseWorkflowName := workflowName + reverseSuffix
			expectReadOf(reverseWorkflowName)
			_, err = env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    reverseWorkflowName,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Direction:   int32(DirectionBackward),
			})
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: SwitchTraffic", workflowType))
			require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

			expectRead()
			_, err = env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
				TargetKeyspace: targetKeyspaceName,
				Workflow:       workflowName,
			})
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: Complete", workflowType))

			expectRead()
			_, err = env.ws.WorkflowMirrorTraffic(ctx, &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Percent:     50,
			})
			require.ErrorContains(t, err, "workflow: MirrorTraffic")
			require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

			rr, err := env.ts.GetRoutingRules(ctx)
			require.NoError(t, err)
			require.Empty(t, rr.Rules, "no routing rules may be written for a rejected workflow")
			mr, err := env.ts.GetMirrorRules(ctx)
			require.NoError(t, err)
			require.Empty(t, mr.Rules, "no mirror rules may be written for a rejected workflow")
		})
	}
}

func TestMoveTablesTrafficSwitchingDryRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	workflowName := "wf1"
	table1Name := "t1"
	table2Name := "a1"
	tables := []string{table1Name, table2Name}
	sort.Strings(tables)
	tablesStr := strings.Join(tables, ",")
	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"
	vrID := 1
	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		table1Name: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   table1Name,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", table1Name),
				},
			},
		},
		table2Name: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   table2Name,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", table2Name),
				},
			},
		},
	}
	copyTableQR := &queryResult{
		query: fmt.Sprintf("select vrepl_id, table_name, lastpk from _vt.copy_state where vrepl_id in (%d) and id in (select max(id) from _vt.copy_state where vrepl_id in (%d) group by vrepl_id, table_name)",
			vrID, vrID),
		result: &querypb.QueryResult{},
	}
	journalQR := &queryResult{
		query:  "/select val from _vt.resharding_journal.*",
		result: &querypb.QueryResult{},
	}
	lockTableQR := &queryResult{
		query:  fmt.Sprintf("LOCK TABLES `%s` READ,`%s` READ", table2Name, table1Name),
		result: &querypb.QueryResult{},
	}

	// A target vschema whose table uses a qualified auto_increment sequence
	// in an unsharded keyspace whose vschema doesn't define it yet.
	sequenceKeyspaceName := "global-ks"
	targetVSchemaWithSequence := &vschemapb.Keyspace{
		Sharded: true,
		Tables: map[string]*vschemapb.Table{
			table1Name: {
				AutoIncrement: &vschemapb.AutoIncrement{
					Column:   "id",
					Sequence: fmt.Sprintf("`%s`.`t1_seq`", sequenceKeyspaceName),
				},
			},
			table2Name: {},
		},
	}

	testcases := []struct {
		name                           string
		sourceKeyspace, targetKeyspace *testKeyspace
		targetVSchema                  *vschemapb.Keyspace
		req                            *vtctldatapb.WorkflowSwitchTrafficRequest
		want                           []string
	}{
		{
			name: "basic forward",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionForward),
				TabletTypes: allTabletTypes,
				DryRun:      true,
			},
			want: []string{
				"Lock keyspace " + sourceKeyspaceName,
				"Lock keyspace " + targetKeyspaceName,
				fmt.Sprintf("Switch reads for tables [%s] to keyspace %s for tablet types [REPLICA,RDONLY]", tablesStr, targetKeyspaceName),
				fmt.Sprintf("Routing rules for tables [%s] will be updated", tablesStr),
				"Unlock keyspace " + targetKeyspaceName,
				"Unlock keyspace " + sourceKeyspaceName,
				"Lock keyspace " + sourceKeyspaceName,
				"Lock keyspace " + targetKeyspaceName,
				fmt.Sprintf("Stop writes on keyspace %s for tables [%s]: [keyspace:%s;shard:-80;position:%s,keyspace:%s;shard:80-;position:%s]",
					sourceKeyspaceName, tablesStr, sourceKeyspaceName, position, sourceKeyspaceName, position),
				"Wait for vreplication on stopped streams to catchup for up to 30s",
				"Create reverse vreplication workflow " + ReverseWorkflowName(workflowName),
				"Create journal entries on source databases",
				fmt.Sprintf("Enable writes on keyspace %s for tables [%s]", targetKeyspaceName, tablesStr),
				fmt.Sprintf("Switch routing from keyspace %s to keyspace %s", sourceKeyspaceName, targetKeyspaceName),
				fmt.Sprintf("Routing rules for tables [%s] will be updated", tablesStr),
				fmt.Sprintf("Switch writes completed, freeze and delete vreplication streams on: [tablet:%d,tablet:%d]", startingTargetTabletUID, startingTargetTabletUID+tabletUIDStep),
				fmt.Sprintf("Mark vreplication streams frozen on: [keyspace:%s;shard:-80;tablet:%d;workflow:%s;dbname:vt_%s,keyspace:%s;shard:80-;tablet:%d;workflow:%s;dbname:vt_%s]",
					targetKeyspaceName, startingTargetTabletUID, workflowName, targetKeyspaceName, targetKeyspaceName, startingTargetTabletUID+tabletUIDStep, workflowName, targetKeyspaceName),
				"Unlock keyspace " + targetKeyspaceName,
				"Unlock keyspace " + sourceKeyspaceName,
			},
		},
		{
			name: "forward with sequence initialization",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			targetVSchema: targetVSchemaWithSequence,
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:                  targetKeyspaceName,
				Workflow:                  workflowName,
				Direction:                 int32(DirectionForward),
				TabletTypes:               allTabletTypes,
				DryRun:                    true,
				InitializeTargetSequences: true,
			},
			want: []string{
				"Lock keyspace " + sourceKeyspaceName,
				"Lock keyspace " + targetKeyspaceName,
				fmt.Sprintf("Switch reads for tables [%s] to keyspace %s for tablet types [REPLICA,RDONLY]", tablesStr, targetKeyspaceName),
				fmt.Sprintf("Routing rules for tables [%s] will be updated", tablesStr),
				"Unlock keyspace " + targetKeyspaceName,
				"Unlock keyspace " + sourceKeyspaceName,
				"Lock keyspace " + sourceKeyspaceName,
				"Lock keyspace " + targetKeyspaceName,
				fmt.Sprintf("Sequence backing tables [%s.t1_seq] will be added to the vschema of their keyspace", sequenceKeyspaceName),
				fmt.Sprintf("Stop writes on keyspace %s for tables [%s]: [keyspace:%s;shard:0;position:%s]",
					sourceKeyspaceName, tablesStr, sourceKeyspaceName, position),
				"Wait for vreplication on stopped streams to catchup for up to 30s",
				"Create reverse vreplication workflow " + ReverseWorkflowName(workflowName),
				"The following sequence backing tables used by tables being moved will be initialized:",
				"\tBacking table: t1_seq, will be created, new value 1",
				"Create journal entries on source databases",
				fmt.Sprintf("Enable writes on keyspace %s for tables [%s]", targetKeyspaceName, tablesStr),
				fmt.Sprintf("Switch routing from keyspace %s to keyspace %s", sourceKeyspaceName, targetKeyspaceName),
				fmt.Sprintf("Routing rules for tables [%s] will be updated", tablesStr),
				fmt.Sprintf("Switch writes completed, freeze and delete vreplication streams on: [tablet:%d,tablet:%d]", startingTargetTabletUID, startingTargetTabletUID+tabletUIDStep),
				fmt.Sprintf("Mark vreplication streams frozen on: [keyspace:%s;shard:-80;tablet:%d;workflow:%s;dbname:vt_%s,keyspace:%s;shard:80-;tablet:%d;workflow:%s;dbname:vt_%s]",
					targetKeyspaceName, startingTargetTabletUID, workflowName, targetKeyspaceName, targetKeyspaceName, startingTargetTabletUID+tabletUIDStep, workflowName, targetKeyspaceName),
				"Unlock keyspace " + targetKeyspaceName,
				"Unlock keyspace " + sourceKeyspaceName,
			},
		},
		{
			name: "basic backward",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: allTabletTypes,
				DryRun:      true,
			},
			want: []string{
				"Lock keyspace " + targetKeyspaceName,
				"Lock keyspace " + sourceKeyspaceName,
				fmt.Sprintf("Switch reads for tables [%s] to keyspace %s for tablet types [REPLICA,RDONLY]", tablesStr, sourceKeyspaceName),
				fmt.Sprintf("Routing rules for tables [%s] will be updated", tablesStr),
				"Unlock keyspace " + sourceKeyspaceName,
				"Unlock keyspace " + targetKeyspaceName,
				"Lock keyspace " + targetKeyspaceName,
				"Lock keyspace " + sourceKeyspaceName,
				fmt.Sprintf("Stop writes on keyspace %s for tables [%s]: [keyspace:%s;shard:-80;position:%s,keyspace:%s;shard:80-;position:%s]",
					targetKeyspaceName, tablesStr, targetKeyspaceName, position, targetKeyspaceName, position),
				"Wait for vreplication on stopped streams to catchup for up to 30s",
				"Create reverse vreplication workflow " + workflowName,
				"Create journal entries on source databases",
				fmt.Sprintf("Enable writes on keyspace %s for tables [%s]", sourceKeyspaceName, tablesStr),
				fmt.Sprintf("Switch routing from keyspace %s to keyspace %s", targetKeyspaceName, sourceKeyspaceName),
				fmt.Sprintf("Routing rules for tables [%s] will be updated", tablesStr),
				fmt.Sprintf("Switch writes completed, freeze and delete vreplication streams on: [tablet:%d,tablet:%d]", startingSourceTabletUID, startingSourceTabletUID+tabletUIDStep),
				fmt.Sprintf("Mark vreplication streams frozen on: [keyspace:%s;shard:-80;tablet:%d;workflow:%s;dbname:vt_%s,keyspace:%s;shard:80-;tablet:%d;workflow:%s;dbname:vt_%s]",
					sourceKeyspaceName, startingSourceTabletUID, ReverseWorkflowName(workflowName), sourceKeyspaceName, sourceKeyspaceName, startingSourceTabletUID+tabletUIDStep, ReverseWorkflowName(workflowName), sourceKeyspaceName),
				"Unlock keyspace " + sourceKeyspaceName,
				"Unlock keyspace " + targetKeyspaceName,
			},
		},
		{
			name: "backward for read-only tablets",
			sourceKeyspace: &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			targetKeyspace: &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			},
			req: &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:    targetKeyspaceName,
				Workflow:    workflowName,
				Direction:   int32(DirectionBackward),
				TabletTypes: roTabletTypes,
				DryRun:      true,
			},
			want: []string{
				"Lock keyspace " + sourceKeyspaceName,
				"Lock keyspace " + targetKeyspaceName,
				fmt.Sprintf("Switch reads for tables [%s] to keyspace %s for tablet types [REPLICA,RDONLY]", tablesStr, sourceKeyspaceName),
				fmt.Sprintf("Routing rules for tables [%s] will be updated", tablesStr),
				fmt.Sprintf("Serving VSchema will be rebuilt for the %s keyspace", sourceKeyspaceName),
				"Unlock keyspace " + targetKeyspaceName,
				"Unlock keyspace " + sourceKeyspaceName,
			},
		},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			require.NotNil(t, tc.sourceKeyspace)
			require.NotNil(t, tc.targetKeyspace)
			require.NotNil(t, tc.req)
			env := newTestEnv(t, ctx, defaultCellName, tc.sourceKeyspace, tc.targetKeyspace)
			defer env.close()
			env.tmc.schema = schema
			if tc.targetVSchema != nil {
				err := env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{Name: tc.targetKeyspace.KeyspaceName, Keyspace: tc.targetVSchema})
				require.NoError(t, err)
				env.addTablet(t, ctx, 300, sequenceKeyspaceName, "0", topodatapb.TabletType_PRIMARY, true)
				require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))
				// The backing table doesn't exist yet either.
				env.tmc.expectVRQueryResultOnKeyspaceTablets(sequenceKeyspaceName, &queryResult{
					query: "/select next_id from `vt_global-ks`.`t1_seq`.*",
					err:   sqlerror.NewSQLError(sqlerror.ERNoSuchTable, sqlerror.SSUnknownTable, "Table 'vt_global-ks.t1_seq' doesn't exist"),
				})
			}
			if tc.req.Direction == int32(DirectionForward) {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, copyTableQR)
				for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, journalQR)
				}
				for i := 0; i < len(tc.targetKeyspace.ShardNames); i++ { // Per stream
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, lockTableQR)
				}
			} else {
				env.tmc.reverse.Store(true)
				// Setup the routing rules as they would be after having previously done SwitchTraffic.
				env.updateTableRoutingRules(t, ctx, tc.req.TabletTypes, tables,
					tc.sourceKeyspace.KeyspaceName, tc.targetKeyspace.KeyspaceName, tc.targetKeyspace.KeyspaceName)
				if !slices.Contains(tc.req.TabletTypes, topodatapb.TabletType_PRIMARY) {
					for i := 0; i < len(tc.sourceKeyspace.ShardNames); i++ { // Per stream
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, journalQR)
					}
				} else {
					env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.sourceKeyspace.KeyspaceName, copyTableQR)
					for i := 0; i < len(tc.sourceKeyspace.ShardNames); i++ { // Per stream
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, journalQR)
					}
					for i := 0; i < len(tc.sourceKeyspace.ShardNames); i++ { // Per stream
						env.tmc.expectVRQueryResultOnKeyspaceTablets(tc.targetKeyspace.KeyspaceName, lockTableQR)
					}
				}
			}
			got, err := env.ws.WorkflowSwitchTraffic(ctx, tc.req)
			require.NoError(t, err)

			require.Equal(t, tc.want, got.DryRunResults, "Server.WorkflowSwitchTraffic(DryRun:true) = %v, want %v", got.DryRunResults, tc.want)
			if tc.targetVSchema != nil {
				// A dry run changes no vschema.
				kvs, err := env.ts.GetVSchema(ctx, sequenceKeyspaceName)
				require.NoError(t, err)
				assert.Empty(t, kvs.Tables)
			}
		})
	}
}

func TestMirrorTraffic(t *testing.T) {
	ctx := t.Context()
	sourceKs := "source"
	sourceShards := []string{"-"}
	targetKs := "target"
	targetShards := []string{"-80", "80-"}
	otherKs := "otherks"
	table1 := "table1"
	table2 := "table2"
	workflow := "src2target"

	mirrorRules := map[string]map[string]float32{}
	routingRules := map[string][]string{
		fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {fmt.Sprintf("%s.%s", targetKs, table1)},
		fmt.Sprintf("%s.%s@rdonly", sourceKs, table2): {fmt.Sprintf("%s.%s", targetKs, table2)},
	}

	tabletTypes := []topodatapb.TabletType{
		topodatapb.TabletType_PRIMARY,
		topodatapb.TabletType_REPLICA,
		topodatapb.TabletType_RDONLY,
	}

	initialRoutingRules := map[string][]string{
		fmt.Sprintf("%s.%s", sourceKs, table1):         {fmt.Sprintf("%s.%s", sourceKs, table1)},
		fmt.Sprintf("%s.%s", sourceKs, table2):         {fmt.Sprintf("%s.%s", sourceKs, table2)},
		fmt.Sprintf("%s.%s@replica", sourceKs, table1): {fmt.Sprintf("%s.%s@replica", sourceKs, table1)},
		fmt.Sprintf("%s.%s@replica", sourceKs, table2): {fmt.Sprintf("%s.%s@replica", sourceKs, table2)},
		fmt.Sprintf("%s.%s@rdonly", sourceKs, table1):  {fmt.Sprintf("%s.%s@rdonly", sourceKs, table1)},
		fmt.Sprintf("%s.%s@rdonly", sourceKs, table2):  {fmt.Sprintf("%s.%s@rdonly", sourceKs, table2)},
	}

	tests := []struct {
		name string

		req            *vtctldatapb.WorkflowMirrorTrafficRequest
		mirrorRules    map[string]map[string]float32
		routingRules   map[string][]string
		setup          func(*testing.T, context.Context, *testMaterializerEnv)
		sourceKeyspace string
		sourceShards   []string
		targetKeyspace string
		targetShards   []string

		wantMirrorTrafficErr           string
		wantMirrorRules                map[string]map[string]float32
		wantDeniedTables               []string
		wantAllowReadsFromDeniedTables bool
		wantWorkflowStateErr           string
		wantReadsMirrored              bool
		wantWritesMirrored             bool
	}{
		{
			name: "no such keyspace",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    "no_ks",
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			wantMirrorTrafficErr: "FindAllShardsInKeyspace(no_ks): GetKeyspace: node doesn't exist: keyspaces/no_ks/Keyspace",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "no such workflow",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    "no_workflow",
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				te.tmc.readVReplicationWorkflow = func(
					ctx context.Context,
					tablet *topodatapb.Tablet,
					request *tabletmanagerdatapb.ReadVReplicationWorkflowRequest,
				) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
					return nil, nil
				}
			},
			wantMirrorTrafficErr: "no streams found in keyspace target for no_workflow",
			wantMirrorRules:      make(map[string]map[string]float32),
			wantWorkflowStateErr: "no streams found in keyspace target",
		},
		{
			name: "cannot mirror traffic for migrate workflows",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    "migrate",
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				te.tmc.readVReplicationWorkflow = createReadVReplicationWorkflowFunc(t, binlogdatapb.VReplicationWorkflowType_Migrate, nil, te.tmc.keyspace, sourceShards, []string{table1, table2})
			},
			wantMirrorTrafficErr: "invalid action for Migrate workflow: MirrorTraffic",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "cannot mirror traffic for reshard workflows",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    sourceKs,
				Workflow:    "reshard",
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			sourceKeyspace: sourceKs,
			sourceShards:   []string{"-80", "80-"},
			targetKeyspace: sourceKs,
			targetShards:   []string{"-55", "55-aa", "55-"},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				te.tmc.readVReplicationWorkflow = createReadVReplicationWorkflowFunc(t, binlogdatapb.VReplicationWorkflowType_Reshard, nil, sourceKs, []string{"-80", "80-"}, []string{table1, table2})
			},
			wantMirrorTrafficErr: "invalid action for Reshard workflow: MirrorTraffic",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "cannot mirror traffic for materialize workflows",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				te.tmc.readVReplicationWorkflow = createReadVReplicationWorkflowFunc(t, binlogdatapb.VReplicationWorkflowType_Materialize, nil, te.tmc.keyspace, sourceShards, []string{table1, table2})
			},
			wantMirrorTrafficErr: "invalid action for Materialize workflow: MirrorTraffic",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			// An older release let MirrorTraffic write mirror rules for a
			// Materialize workflow; a zero percent must still remove them.
			name: "percent zero removes the mirror rules of a materialize workflow",
			mirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
			},
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Percent:     0.0,
			},
			routingRules: initialRoutingRules,
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				te.tmc.readVReplicationWorkflow = createReadVReplicationWorkflowFunc(t, binlogdatapb.VReplicationWorkflowType_Materialize, nil, te.tmc.keyspace, sourceShards, []string{table1, table2})
			},
			wantMirrorRules: make(map[string]map[string]float32),
		},
		{
			name: "cannot mirror rdonly traffic after switch rdonly traffic",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			routingRules: map[string][]string{
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {fmt.Sprintf("%s.%s@rdonly", targetKs, table1)},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table2): {fmt.Sprintf("%s.%s@rdonly", targetKs, table2)},
			},
			wantMirrorTrafficErr: "cannot mirror [rdonly] traffic for workflow src2target at this time: traffic for those tablet types is switched",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "cannot mirror replica traffic after switch replica traffic",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			routingRules: map[string][]string{
				fmt.Sprintf("%s.%s@replica", sourceKs, table1): {fmt.Sprintf("%s.%s@replica", targetKs, table1)},
				fmt.Sprintf("%s.%s@replica", sourceKs, table2): {fmt.Sprintf("%s.%s@replica", targetKs, table2)},
			},
			wantMirrorTrafficErr: "cannot mirror [replica] traffic for workflow src2target at this time: traffic for those tablet types is switched",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "cannot mirror write traffic after switch traffic",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			routingRules: map[string][]string{
				fmt.Sprintf("%s.%s", sourceKs, table1): {fmt.Sprintf("%s.%s", targetKs, table1)},
				fmt.Sprintf("%s.%s", sourceKs, table2): {fmt.Sprintf("%s.%s", targetKs, table2)},
			},
			wantMirrorTrafficErr: "cannot mirror [primary] traffic for workflow src2target at this time: traffic for those tablet types is switched",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "does not mirror traffic for partial move tables",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				te.tmc.readVReplicationWorkflow = func(
					ctx context.Context,
					tablet *topodatapb.Tablet,
					request *tabletmanagerdatapb.ReadVReplicationWorkflowRequest,
				) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
					if tablet.Shard != "-80" {
						return nil, nil
					}
					return &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
						Workflow:     request.Workflow,
						WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
						Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
							{
								Id: 1,
								Bls: &binlogdatapb.BinlogSource{
									Keyspace: sourceKs,
									Shard:    "-80",
									Filter: &binlogdatapb.Filter{
										Rules: []*binlogdatapb.Rule{
											{Match: table1},
											{Match: table2},
										},
									},
								},
							},
						},
					}, nil
				}
			},
			sourceShards:         []string{"-80", "80-"},
			targetShards:         []string{"-80", "80-"},
			wantMirrorTrafficErr: "invalid action for partial migration: MirrorTraffic",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "does not mirror traffic for multi-tenant move tables",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				te.tmc.readVReplicationWorkflow = createReadVReplicationWorkflowFunc(t, binlogdatapb.VReplicationWorkflowType_MoveTables, &vtctldatapb.WorkflowOptions{TenantId: "123"}, te.tmc.keyspace, sourceShards, []string{table1, table2})
			},
			wantMirrorTrafficErr: "invalid action for multi-tenant migration: MirrorTraffic",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "does not mirror traffic for reverse move tables",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow + "_reverse",
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			wantMirrorTrafficErr: "invalid action for reverse workflow: MirrorTraffic",
			wantMirrorRules:      make(map[string]map[string]float32),
		},
		{
			name: "ok",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				setupDeniedTables(t, ctx, te, []string{table1, table2})
			},
			routingRules: initialRoutingRules,
			wantMirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s@replica", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
				fmt.Sprintf("%s.%s@replica", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
			},
			wantDeniedTables:               []string{table1, table2},
			wantAllowReadsFromDeniedTables: true,
			wantReadsMirrored:              true,
			wantWritesMirrored:             true,
		},
		{
			name: "ok @primary tablet type",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				setupDeniedTables(t, ctx, te, []string{table1, table2})
			},
			routingRules: initialRoutingRules,
			wantMirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
			},
			wantDeniedTables:               []string{table1, table2},
			wantAllowReadsFromDeniedTables: true,
			wantReadsMirrored:              false,
			wantWritesMirrored:             true,
		},
		{
			name: "ok @replica tablet type",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				setupDeniedTables(t, ctx, te, []string{table1, table2})
			},
			routingRules: initialRoutingRules,
			wantMirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s@replica", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s@replica", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
			},
			wantDeniedTables:               []string{table1, table2},
			wantAllowReadsFromDeniedTables: true,
			wantReadsMirrored:              true,
			wantWritesMirrored:             false,
		},
		{
			name: "ok @rdonly tablet type",
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY},
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				setupDeniedTables(t, ctx, te, []string{table1, table2})
			},
			routingRules: initialRoutingRules,
			wantMirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
			},
			wantDeniedTables:               []string{table1, table2},
			wantAllowReadsFromDeniedTables: true,
			wantReadsMirrored:              true,
			wantWritesMirrored:             false,
		},
		{
			name: "percent zero preserves other mirror targets",
			mirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
					fmt.Sprintf("%s.%s", otherKs, table1):  25.0,
				},
				fmt.Sprintf("%s.%s", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
			},
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Percent:     0.0,
			},
			routingRules: initialRoutingRules,
			wantMirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s", sourceKs, table1): {
					fmt.Sprintf("%s.%s", otherKs, table1): 25.0,
				},
			},
		},
		{
			name: "removing one read mirror type preserves AllowReads when another read type remains",
			mirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s@replica", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s@replica", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 25.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 25.0,
				},
			},
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
				Percent:     0.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				setupDeniedTables(t, ctx, te, []string{table1, table2})
			},
			routingRules: initialRoutingRules,
			wantMirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 25.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 25.0,
				},
			},
			wantDeniedTables:               []string{table1, table2},
			wantAllowReadsFromDeniedTables: true,
			wantReadsMirrored:              true,
			wantWritesMirrored:             false,
		},
		{
			name: "does not overwrite unrelated mirror rules",
			mirrorRules: map[string]map[string]float32{
				"other_source.table2": {
					targetKs + ".table2": 25.0,
				},
			},
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			setup: func(t *testing.T, ctx context.Context, te *testMaterializerEnv) {
				setupDeniedTables(t, ctx, te, []string{table1, table2})
			},
			routingRules: initialRoutingRules,
			wantMirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s@replica", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 50.0,
				},
				fmt.Sprintf("%s.%s", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
				fmt.Sprintf("%s.%s@replica", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table2): {
					fmt.Sprintf("%s.%s", targetKs, table2): 50.0,
				},
				"other_source.table2": {
					targetKs + ".table2": 25.0,
				},
			},
			wantDeniedTables:               []string{table1, table2},
			wantAllowReadsFromDeniedTables: true,
			wantReadsMirrored:              true,
			wantWritesMirrored:             true,
		},
		{
			name: "does not overwrite when some but not all mirror rules already exist",
			mirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 25.0,
				},
				fmt.Sprintf("%s.%s@replica", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 25.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 25.0,
				},
			},
			routingRules: initialRoutingRules,
			req: &vtctldatapb.WorkflowMirrorTrafficRequest{
				Keyspace:    targetKs,
				Workflow:    workflow,
				TabletTypes: tabletTypes,
				Percent:     50.0,
			},
			wantMirrorTrafficErr: "wrong number of pre-existing mirror rules",
			wantMirrorRules: map[string]map[string]float32{
				fmt.Sprintf("%s.%s", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 25.0,
				},
				fmt.Sprintf("%s.%s@replica", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 25.0,
				},
				fmt.Sprintf("%s.%s@rdonly", sourceKs, table1): {
					fmt.Sprintf("%s.%s", targetKs, table1): 25.0,
				},
			},
			wantReadsMirrored:  true, // due to pre-existing mirror rules
			wantWritesMirrored: true, // due to pre-existing mirror rules
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.mirrorRules == nil {
				tt.mirrorRules = mirrorRules
			}
			if tt.routingRules == nil {
				tt.routingRules = routingRules
			}
			if tt.sourceKeyspace == "" {
				tt.sourceKeyspace = sourceKs
			}
			if tt.sourceShards == nil {
				tt.sourceShards = sourceShards
			}
			if tt.targetKeyspace == "" {
				tt.targetKeyspace = targetKs
			}
			if tt.targetShards == nil {
				tt.targetShards = targetShards
			}

			te := newTestMaterializerEnv(t, ctx, &vtctldatapb.MaterializeSettings{
				SourceKeyspace: tt.sourceKeyspace,
				TargetKeyspace: tt.targetKeyspace,
				Workflow:       workflow,
				TableSettings: []*vtctldatapb.TableMaterializeSettings{
					{
						TargetTable:      table1,
						SourceExpression: "select * from " + table1,
					},
					{
						TargetTable:      table2,
						SourceExpression: "select * from " + table2,
					},
				},
			}, tt.sourceShards, tt.targetShards)

			require.NoError(t, topotools.SaveMirrorRules(ctx, te.topoServ, tt.mirrorRules))
			require.NoError(t, topotools.SaveRoutingRules(ctx, te.topoServ, tt.routingRules))
			require.NoError(t, te.topoServ.RebuildSrvVSchema(ctx, []string{te.cell}))

			if tt.setup != nil {
				tt.setup(t, ctx, te)
			}

			got, err := te.ws.WorkflowMirrorTraffic(ctx, tt.req)
			if tt.wantMirrorTrafficErr != "" {
				require.EqualError(t, err, tt.wantMirrorTrafficErr)
			} else {
				require.NoError(t, err)
				require.NotNil(t, got)
			}

			mr, err := topotools.GetMirrorRules(ctx, te.topoServ)
			require.NoError(t, err)
			wantMirrorRules := tt.mirrorRules
			if tt.wantMirrorRules != nil {
				wantMirrorRules = tt.wantMirrorRules
			}
			require.Equal(t, wantMirrorRules, mr)

			for _, shard := range tt.targetShards {
				checkDenyList(t, te.topoServ, tt.targetKeyspace, shard, tt.wantDeniedTables, tt.wantAllowReadsFromDeniedTables)
			}

			_, ws, err := te.ws.getWorkflowState(ctx, tt.targetKeyspace, workflow)
			if tt.wantWorkflowStateErr != "" {
				require.ErrorContains(t, err, tt.wantWorkflowStateErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.wantReadsMirrored, ws.ReadsMirrored)
				require.Equal(t, tt.wantWritesMirrored, ws.WritesMirrored)
			}
		})
	}
}

// setupDeniedTables creates denied table records on the target shards.
// This simulates the state that would exist after MoveTables creates the workflow.
func setupDeniedTables(t *testing.T, ctx context.Context, te *testMaterializerEnv, tables []string) {
	t.Helper()
	targetKs := te.ms.TargetKeyspace
	lockCtx, unlock, lockErr := te.topoServ.LockKeyspace(ctx, targetKs, "test")
	require.NoError(t, lockErr)
	var unlockErr error
	defer func() {
		unlock(&unlockErr)
		require.NoError(t, unlockErr)
	}()
	for _, shard := range te.targets {
		_, err := te.topoServ.UpdateShardFields(lockCtx, targetKs, shard, func(si *topo.ShardInfo) error {
			return si.UpdateDeniedTables(lockCtx, topo.UpdateDeniedTablesOpts{
				AllowCreate: true,
				Tables:      tables,
				TabletType:  topodatapb.TabletType_PRIMARY,
			})
		})
		require.NoError(t, err)
	}
}

func createReadVReplicationWorkflowFunc(t *testing.T, workflowType binlogdatapb.VReplicationWorkflowType, workflowOptions *vtctldatapb.WorkflowOptions, sourceKeyspace string, sourceShards []string, sourceTables []string) readVReplicationWorkflowFunc {
	return func(ctx context.Context, tablet *topodatapb.Tablet, request *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
		streams := make([]*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream, 0)
		for i, shard := range sourceShards {
			if shard == tablet.Shard {
				return nil, nil
			}
			rules := make([]*binlogdatapb.Rule, len(sourceTables))
			for i, table := range sourceTables {
				rules[i] = &binlogdatapb.Rule{Match: table}
			}
			streams = append(streams, &tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
				Id: int32(i + 1),
				Bls: &binlogdatapb.BinlogSource{
					Keyspace: sourceKeyspace,
					Shard:    shard,
					Filter:   &binlogdatapb.Filter{Rules: rules},
				},
			})
		}

		var err error
		var options []byte
		if workflowOptions != nil {
			options, err = json.Marshal(workflowOptions)
			require.NoError(t, err)
		}

		return &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
			Workflow:     request.Workflow,
			Options:      string(options),
			WorkflowType: workflowType,
			Streams:      streams,
		}, nil
	}
}

// Test checks that we don't include logs from non-existent streams in the result.
// Ensures that we just skip the logs from non-existent streams and include the rest.
func TestGetWorkflowsStreamLogs(t *testing.T) {
	ctx := t.Context()

	sourceKeyspace := "source_keyspace"
	targetKeyspace := "target_keyspace"
	workflow := "test_workflow"

	sourceShards := []string{"-"}
	targetShards := []string{"-"}

	te := newTestMaterializerEnv(t, ctx, &vtctldatapb.MaterializeSettings{
		SourceKeyspace: sourceKeyspace,
		TargetKeyspace: targetKeyspace,
		Workflow:       workflow,
		TableSettings: []*vtctldatapb.TableMaterializeSettings{
			{
				TargetTable:      "table1",
				SourceExpression: "select * from " + "table1",
			},
			{
				TargetTable:      "table2",
				SourceExpression: "select * from " + "table2",
			},
		},
	}, sourceShards, targetShards)

	logResult := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("id|vrepl_id|type|state|message|created_at|updated_at|count", "int64|int64|varchar|varchar|varchar|varchar|varchar|int64"),
		"1|0|State Change|Running|test message for non-existent 1|2006-01-02 15:04:05|2006-01-02 15:04:05|1",
		"2|0|State Change|Stopped|test message for non-existent 2|2006-01-02 15:04:06|2006-01-02 15:04:06|1",
		"3|1|State Change|Running|log message|2006-01-02 15:04:07|2006-01-02 15:04:07|1",
	)

	te.tmc.expectVRQuery(200, "select vrepl_id, table_name, lastpk from _vt.copy_state where vrepl_id in (1) and id in (select max(id) from _vt.copy_state where vrepl_id in (1) group by vrepl_id, table_name)", &sqltypes.Result{})
	te.tmc.expectVRQuery(200, "select id from _vt.vreplication where db_name = 'vt_target_keyspace' and workflow = 'test_workflow'", &sqltypes.Result{})
	te.tmc.expectVRQuery(200, "select id, vrepl_id, type, state, message, created_at, updated_at, `count` from _vt.vreplication_log where vrepl_id in (1) order by vrepl_id asc, id asc", logResult)

	res, err := te.ws.GetWorkflows(ctx, &vtctldatapb.GetWorkflowsRequest{
		Keyspace:    targetKeyspace,
		Workflow:    workflow,
		IncludeLogs: true,
	})
	require.NoError(t, err)

	assert.Len(t, res.Workflows, 1)
	assert.NotNil(t, res.Workflows[0].ShardStreams["-/cell-0000000200"])
	assert.Len(t, res.Workflows[0].ShardStreams["-/cell-0000000200"].Streams, 1)

	gotLogs := res.Workflows[0].ShardStreams["-/cell-0000000200"].Streams[0].Logs

	// The non-existent stream logs shouldn't be part of the result
	assert.Len(t, gotLogs, 1)
	assert.Equal(t, "log message", gotLogs[0].Message)
	assert.Equal(t, "Running", gotLogs[0].State)
	assert.Equal(t, int64(3), gotLogs[0].Id)
}

func TestWorkflowStatus(t *testing.T) {
	ctx := t.Context()

	sourceKeyspace := "source_keyspace"
	targetKeyspace := "target_keyspace"
	workflow := "test_workflow"

	sourceShards := []string{"-"}
	targetShards := []string{"-"}

	te := newTestMaterializerEnv(t, ctx, &vtctldatapb.MaterializeSettings{
		SourceKeyspace: sourceKeyspace,
		TargetKeyspace: targetKeyspace,
		Workflow:       workflow,
		TableSettings: []*vtctldatapb.TableMaterializeSettings{
			{
				TargetTable:      "table1", // Already finished copying
				SourceExpression: "select * from " + "table1",
			},
			{
				TargetTable:      "table2", // In progress
				SourceExpression: "select * from " + "table2",
			},
			{
				TargetTable:      "table3", // Not started
				SourceExpression: "select * from " + "table3",
			},
		},
	}, sourceShards, targetShards)

	// We don't specify table1 here as we finished copying it already.
	// table1 should still be returned in the copy status though.
	tablesResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields("table_name", "varchar"), "table2", "table3")
	te.tmc.expectVRQuery(200, "select distinct table_name from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = 1", tablesResult)

	tablesTargetCopyResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields("table_name|table_rows|data_length", "varchar|int64|int64"), "table1|100|1000", "table2|100|250", "table3|0|16")
	te.tmc.expectVRQuery(200, "select table_name, table_rows, data_length from information_schema.tables where table_schema = 'vt_target_keyspace' and table_name in ('table1','table2','table3')", tablesTargetCopyResult)

	tablesSourceCopyResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields("table_name|table_rows|data_length", "varchar|int64|int64"), "table1|100|1000", "table2|200|500", "table3|5000|32000")
	te.tmc.expectVRQuery(100, "select table_name, table_rows, data_length from information_schema.tables where table_schema = 'vt_source_keyspace' and table_name in ('table1','table2','table3')", tablesSourceCopyResult)

	te.tmc.expectVRQuery(200, "select vrepl_id, table_name, lastpk from _vt.copy_state where vrepl_id in (1) and id in (select max(id) from _vt.copy_state where vrepl_id in (1) group by vrepl_id, table_name)", &sqltypes.Result{})

	res, err := te.ws.WorkflowStatus(ctx, &vtctldatapb.WorkflowStatusRequest{
		Keyspace: targetKeyspace,
		Workflow: workflow,
		Shards:   targetShards,
	})

	require.NoError(t, err)

	require.NotNil(t, res.TableCopyState)

	stateTable1 := res.TableCopyState["table1"]
	stateTable2 := res.TableCopyState["table2"]
	stateTable3 := res.TableCopyState["table3"]
	require.NotNil(t, stateTable1)
	require.NotNil(t, stateTable2)
	require.NotNil(t, stateTable3)

	assert.Equal(t, int64(100), stateTable1.RowsTotal)
	assert.Equal(t, int64(100), stateTable1.RowsCopied)
	assert.Equal(t, float32(100), stateTable1.RowsPercentage)
	assert.Equal(t, vtctldatapb.TableCopyPhase_COMPLETE, stateTable1.Phase)
	assert.Equal(t, int64(200), stateTable2.RowsTotal)
	assert.Equal(t, int64(100), stateTable2.RowsCopied)
	assert.Equal(t, float32(50), stateTable2.RowsPercentage)
	assert.Equal(t, vtctldatapb.TableCopyPhase_IN_PROGRESS, stateTable2.Phase)
	assert.Equal(t, int64(5000), stateTable3.RowsTotal)
	assert.Equal(t, int64(0), stateTable3.RowsCopied)
	assert.Equal(t, float32(0), stateTable3.RowsPercentage)
	assert.Equal(t, vtctldatapb.TableCopyPhase_NOT_STARTED, stateTable3.Phase)
}

func TestDeleteShard(t *testing.T) {
	ctx := t.Context()

	sourceKeyspace := &testKeyspace{"source_keyspace", []string{"-"}}
	targetKeyspace := &testKeyspace{"target_keyspace", []string{"-"}}

	te := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer te.close()

	// Verify that shard exists.
	si, err := te.ts.GetShard(ctx, targetKeyspace.KeyspaceName, targetKeyspace.ShardNames[0])
	require.NoError(t, err)
	require.NotNil(t, si)

	// Expect to fail if recursive is false.
	err = te.ws.DeleteShard(ctx, targetKeyspace.KeyspaceName, targetKeyspace.ShardNames[0], false, true)
	require.ErrorContains(t, err, "shard target_keyspace/- still has 1 tablets in cell")

	// Should not throw error if given keyspace or shard is invalid.
	err = te.ws.DeleteShard(ctx, "invalid_keyspace", "-", false, true)
	require.NoError(t, err)

	// Successful shard delete.
	err = te.ws.DeleteShard(ctx, targetKeyspace.KeyspaceName, targetKeyspace.ShardNames[0], true, true)
	require.NoError(t, err)

	// Check if the shard was deleted.
	_, err = te.ts.GetShard(ctx, targetKeyspace.KeyspaceName, targetKeyspace.ShardNames[0])
	assert.ErrorContains(t, err, "node doesn't exist")
}

// TestCopySchemaShard confirms that the source schema is copied to the target
// shard. Template syntax in the source schema, which anyone able to run DDL can
// put there (e.g. in a comment, a column name or a default value), is copied
// literally and is never evaluated, and it cannot crash the process. A table
// definition that is more than one statement is refused.
func TestCopySchemaShard(t *testing.T) {
	plainSchema := "create table t1(id bigint(20) unsigned auto_increment, msg varchar(64), " +
		"primary key (id)) Engine=InnoDB;"
	testCases := []struct {
		name        string
		tableSchema string
		wantSQL     string
		wantErr     string
	}{
		{
			name:        "plain",
			tableSchema: plainSchema,
			wantSQL:     plainSchema,
		},
		{
			name: "template actions",
			tableSchema: "CREATE TABLE `t1` (\n" +
				"  `{{.}}` bigint NOT NULL COMMENT '{{printf \"%c\" 39}}',\n" +
				"  `msg` varchar(64) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`{{.}}`)\n" +
				") ENGINE=InnoDB COMMENT='{{printf \"%c\" 39}}; SELECT 1; -- '",
			wantSQL: "CREATE TABLE `vt_target_keyspace`.`t1` (\n" +
				"  `{{.}}` bigint NOT NULL COMMENT '{{printf \"%c\" 39}}',\n" +
				"  `msg` varchar(64) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`{{.}}`)\n" +
				") ENGINE=InnoDB COMMENT='{{printf \"%c\" 39}}; SELECT 1; -- '",
		},
		{
			name: "malformed actions",
			tableSchema: "CREATE TABLE `t1` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `msg` varchar(64) DEFAULT '}}{{ end }}',\n" +
				"  PRIMARY KEY (`id`)\n" +
				") ENGINE=InnoDB COMMENT='{{'",
			wantSQL: "CREATE TABLE `vt_target_keyspace`.`t1` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  `msg` varchar(64) DEFAULT '}}{{ end }}',\n" +
				"  PRIMARY KEY (`id`)\n" +
				") ENGINE=InnoDB COMMENT='{{'",
		},
		{
			name: "multiple statements",
			tableSchema: "CREATE TABLE `t1` (\n" +
				"  `id` bigint NOT NULL,\n" +
				"  PRIMARY KEY (`id`)\n" +
				") ENGINE=InnoDB COMMENT=''; SELECT 1; -- '",
			wantErr: "tables on the destination are not the cause",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()

			sourceKeyspace := &testKeyspace{"source_keyspace", []string{"-"}}
			targetKeyspace := &testKeyspace{"target_keyspace", []string{"-"}}

			te := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
			t.Cleanup(te.close)

			te.tmc.schema[sourceKeyspace.KeyspaceName+".t1"] = &tabletmanagerdatapb.SchemaDefinition{
				DatabaseSchema: "CREATE DATABASE {{.DatabaseName}}",
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					{
						Name:    "t1",
						Schema:  tc.tableSchema,
						Columns: []string{"id", "msg"},
						Type:    tmutils.TableBaseTable,
					},
				},
			}

			te.tmc.expectApplySchemaRequest(200, &applySchemaRequestResponse{
				change: &tmutils.SchemaChange{
					SQL:              "CREATE DATABASE `vt_target_keyspace`",
					AllowReplication: true,
					SQLMode:          vreplication.SQLMode,
				},
			})
			if tc.wantErr == "" {
				te.tmc.expectApplySchemaRequest(200, &applySchemaRequestResponse{
					change: &tmutils.SchemaChange{
						SQL:              tc.wantSQL,
						AllowReplication: true,
						SQLMode:          vreplication.SQLMode,
					},
				})
			}

			sourceTablet := te.tablets[sourceKeyspace.KeyspaceName][100]
			err := te.ws.CopySchemaShard(ctx, sourceTablet.Alias, []string{"/.*/"}, nil, false, targetKeyspace.KeyspaceName, "-", 1*time.Second, true)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Empty(t, te.tmc.applySchemaRequests[200])
		})
	}
}

func TestValidateShardsHaveVReplicationPermissions(t *testing.T) {
	ctx := t.Context()

	sourceKeyspace := &testKeyspace{"source_keyspace", []string{"-"}}
	targetKeyspace := &testKeyspace{"target_keyspace", []string{"-80", "80-"}}

	te := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer te.close()

	si1, err := te.ts.GetShard(ctx, targetKeyspace.KeyspaceName, targetKeyspace.ShardNames[0])
	require.NoError(t, err)
	si2, err := te.ts.GetShard(ctx, targetKeyspace.KeyspaceName, targetKeyspace.ShardNames[1])
	require.NoError(t, err)

	testcases := []struct {
		name                string
		response            *validateVReplicationPermissionsResponse
		expectedErrContains string
	}{
		{
			name: "tmc error",
			response: &validateVReplicationPermissionsResponse{
				err: errors.New("tmc throws error"),
			},
			expectedErrContains: "tmc throws error",
		},
		{
			name: "no permissions",
			response: &validateVReplicationPermissionsResponse{
				res: &tabletmanagerdatapb.ValidateVReplicationPermissionsResponse{
					User:  "vt_test_user",
					Ok:    false,
					Error: "vt_test_user does not have the required set of permissions",
				},
			},
			expectedErrContains: "vt_test_user does not have the required set of permissions",
		},
		{
			name: "success",
			response: &validateVReplicationPermissionsResponse{
				res: &tabletmanagerdatapb.ValidateVReplicationPermissionsResponse{
					User: "vt_filtered",
					Ok:   true,
				},
			},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			te.tmc.expectValidateVReplicationPermissionsResponse(200, tc.response)
			te.tmc.expectValidateVReplicationPermissionsResponse(210, tc.response)
			err = te.ws.validateShardsHaveVReplicationPermissions(ctx, targetKeyspace.KeyspaceName, []*topo.ShardInfo{si1, si2})
			if tc.expectedErrContains == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.expectedErrContains)
		})
	}
}

func TestWorkflowUpdate(t *testing.T) {
	ctx := t.Context()

	sourceKeyspace := &testKeyspace{"source_keyspace", []string{"-"}}
	targetKeyspace := &testKeyspace{"target_keyspace", []string{"-80", "80-"}}

	te := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer te.close()

	req := &vtctldatapb.WorkflowUpdateRequest{
		Keyspace: targetKeyspace.KeyspaceName,
		TabletRequest: &tabletmanagerdatapb.UpdateVReplicationWorkflowRequest{
			Workflow: "wf1",
			State:    binlogdatapb.VReplicationWorkflowState_Running.Enum(),
		},
	}

	testcases := []struct {
		name     string
		shards   []string
		response map[uint32]*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse
		err      map[uint32]error

		// Match the tablet `changed` field from response.
		expectedResponse    map[uint32]bool
		expectedUIDs        []uint32
		expectedErrContains string
	}{
		{
			name: "one tablet stream changed",
			response: map[uint32]*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse{
				200: {
					Result: &querypb.QueryResult{
						RowsAffected: 1,
					},
				},
				210: {
					Result: &querypb.QueryResult{
						RowsAffected: 0,
					},
				},
			},
			expectedResponse: map[uint32]bool{
				200: true,
				210: false,
			},
		},
		{
			name: "two tablet stream changed",
			response: map[uint32]*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse{
				200: {
					Result: &querypb.QueryResult{
						RowsAffected: 1,
					},
				},
				210: {
					Result: &querypb.QueryResult{
						RowsAffected: 2,
					},
				},
			},
			expectedResponse: map[uint32]bool{
				200: true,
				210: true,
			},
		},
		{
			name: "tablet throws error",
			err: map[uint32]error{
				200: errors.New("test error from 200"),
			},
			expectedErrContains: "test error from 200",
		},
		{
			name:         "single shard -80",
			shards:       []string{"-80"},
			expectedUIDs: []uint32{200},
		},
		{
			name:         "single shard 80-",
			shards:       []string{"80-"},
			expectedUIDs: []uint32{210},
		},
		{
			name:         "both shards",
			shards:       []string{"-80", "80-"},
			expectedUIDs: []uint32{200, 210},
		},
		{
			name:         "repeated shard",
			shards:       []string{"-80", "-80"},
			expectedUIDs: []uint32{200},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			req.TabletRequest.Shards = tc.shards
			// Add responses
			for tabletID, resp := range tc.response {
				te.tmc.AddUpdateVReplicationWorkflowRequestResponse(tabletID, &updateVReplicationWorkflowRequestResponse{
					req: req.TabletRequest,
					res: resp,
				})
			}
			// Add errors
			for tabletID, err := range tc.err {
				te.tmc.AddUpdateVReplicationWorkflowRequestResponse(tabletID, &updateVReplicationWorkflowRequestResponse{
					req: req.TabletRequest,
					err: err,
				})
			}

			res, err := te.ws.WorkflowUpdate(ctx, req)
			if tc.expectedErrContains != "" {
				assert.ErrorContains(t, err, tc.expectedErrContains)
				return
			}

			require.NoError(t, err)
			if len(tc.expectedUIDs) > 0 {
				gotUIDs := make([]uint32, 0, len(res.Details))
				for _, det := range res.Details {
					gotUIDs = append(gotUIDs, det.Tablet.Uid)
				}
				slices.Sort(gotUIDs)
				wantUIDs := append([]uint32(nil), tc.expectedUIDs...)
				slices.Sort(wantUIDs)
				require.Equal(t, wantUIDs, gotUIDs)
			}
			for tabletID, changed := range tc.expectedResponse {
				i := slices.IndexFunc(res.Details, func(det *vtctldatapb.WorkflowUpdateResponse_TabletInfo) bool {
					return det.Tablet.Uid == tabletID
				})
				assert.NotEqual(t, -1, i)
				assert.Equal(t, changed, res.Details[i].Changed)
			}
		})
	}
}

func TestFinalizeMigrateWorkflow(t *testing.T) {
	ctx := t.Context()

	workflowName := "wf1"
	tableName1 := "t1"
	tableName2 := "t2"

	sourceKeyspace := &testKeyspace{"source_keyspace", []string{"-"}}
	targetKeyspace := &testKeyspace{"target_keyspace", []string{"-80", "80-"}}

	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName1: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName1,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName1),
				},
			},
		},
		tableName2: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName2,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName2),
				},
			},
		},
	}

	testcases := []struct {
		name          string
		expectQueries []string
		cancel        bool
		keepData      bool
	}{
		{
			name: "cancel false, keepData true",
			expectQueries: []string{
				"delete from _vt.vreplication where db_name = 'vt_target_keyspace' and workflow = 'wf1'",
			},
			cancel:   false,
			keepData: true,
		},
		{
			name: "cancel true, keepData false",
			expectQueries: []string{
				"delete from _vt.vreplication where db_name = 'vt_target_keyspace' and workflow = 'wf1'",
				"drop table `vt_target_keyspace`.`t1`",
				"drop table `vt_target_keyspace`.`t2`",
			},
			cancel:   true,
			keepData: false,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			te := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
			defer te.close()
			te.tmc.schema = schema

			ts, _, err := te.ws.getWorkflowState(ctx, targetKeyspace.KeyspaceName, workflowName)
			require.NoError(t, err)

			for _, q := range tc.expectQueries {
				te.tmc.expectVRQuery(200, q, nil)
				te.tmc.expectVRQuery(210, q, nil)
			}

			var warnings []string
			_, err = te.ws.finalizeMigrateWorkflow(ctx, ts, "", tc.cancel, tc.keepData, false, false, &warnings)
			require.NoError(t, err)
			require.Empty(t, warnings)

			ks, err := te.ts.GetSrvVSchema(ctx, "cell")
			require.NoError(t, err)
			assert.NotNil(t, ks.Keyspaces[targetKeyspace.KeyspaceName])

			// Expect tables to be present in the VSchema if cancel was false.
			if !tc.cancel {
				assert.Len(t, ks.Keyspaces[targetKeyspace.KeyspaceName].Tables, 2)
				assert.NotNil(t, ks.Keyspaces[targetKeyspace.KeyspaceName].Tables[tableName1])
				assert.NotNil(t, ks.Keyspaces[targetKeyspace.KeyspaceName].Tables[tableName2])
			} else {
				assert.Empty(t, ks.Keyspaces[targetKeyspace.KeyspaceName].Tables)
				assert.Nil(t, ks.Keyspaces[targetKeyspace.KeyspaceName].Tables[tableName1])
				assert.Nil(t, ks.Keyspaces[targetKeyspace.KeyspaceName].Tables[tableName2])
			}

			// Expect queries to be used.
			assert.Empty(t, te.tmc.applySchemaRequests[200])
			assert.Empty(t, te.tmc.applySchemaRequests[210])
		})
	}
}

func TestMaterializeAddTables(t *testing.T) {
	ctx := t.Context()

	sourceKeyspace := &testKeyspace{"source_keyspace", []string{"-"}}
	targetKeyspace := &testKeyspace{"target_keyspace", []string{"-80", "80-"}}

	te := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer te.close()

	tableName1 := "t1"
	tableName2 := "t2"
	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName1: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName1,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName1),
				},
			},
		},
		// This will be used in deploySchema().
		fmt.Sprintf("%s.%s", sourceKeyspace.KeyspaceName, tableName2): {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName2,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName2),
				},
			},
		},
	}
	te.tmc.schema = schema

	testcases := []struct {
		name                                          string
		request                                       *vtctldatapb.WorkflowAddTablesRequest
		expectApplySchemaRequest                      bool
		addUpdateVReplicationWorkflowRequestResponses []*updateVReplicationWorkflowRequestResponse
		expectedErrContains                           string
	}{
		{
			name: "success",
			request: &vtctldatapb.WorkflowAddTablesRequest{
				Workflow: "wf",
				Keyspace: targetKeyspace.KeyspaceName,
				TableSettings: []*vtctldatapb.TableMaterializeSettings{
					{
						TargetTable: "t2",
					},
				},
				MaterializationIntent: vtctldatapb.MaterializationIntent_REFERENCE,
			},
			addUpdateVReplicationWorkflowRequestResponses: []*updateVReplicationWorkflowRequestResponse{
				{
					req: &tabletmanagerdatapb.UpdateVReplicationWorkflowRequest{
						Workflow: "wf",
						State:    ptr.Of(binlogdatapb.VReplicationWorkflowState_Stopped),
					},
				},
				{
					req: &tabletmanagerdatapb.UpdateVReplicationWorkflowRequest{
						Workflow: "wf",
						State:    ptr.Of(binlogdatapb.VReplicationWorkflowState_Running),
						FilterRules: []*binlogdatapb.Rule{
							{
								Match:  "t2",
								Filter: "select * from t2",
							},
						},
					},
				},
			},
			expectApplySchemaRequest: true,
		},
		{
			name: "rule already exists error",
			request: &vtctldatapb.WorkflowAddTablesRequest{
				Workflow: "wf",
				Keyspace: targetKeyspace.KeyspaceName,
				TableSettings: []*vtctldatapb.TableMaterializeSettings{
					{
						TargetTable: "t1",
					},
				},
				MaterializationIntent: vtctldatapb.MaterializationIntent_REFERENCE,
			},
			expectedErrContains: "rule for table t1 already exists",
		},
		{
			name: "source table doesn't exist error",
			request: &vtctldatapb.WorkflowAddTablesRequest{
				Workflow: "wf",
				Keyspace: targetKeyspace.KeyspaceName,
				TableSettings: []*vtctldatapb.TableMaterializeSettings{
					{
						TargetTable: "t3",
					},
				},
				MaterializationIntent: vtctldatapb.MaterializationIntent_REFERENCE,
			},
			addUpdateVReplicationWorkflowRequestResponses: []*updateVReplicationWorkflowRequestResponse{
				{
					req: &tabletmanagerdatapb.UpdateVReplicationWorkflowRequest{
						Workflow: "wf",
						State:    ptr.Of(binlogdatapb.VReplicationWorkflowState_Stopped),
					},
				},
				{
					req: &tabletmanagerdatapb.UpdateVReplicationWorkflowRequest{
						Workflow: "wf",
						State:    ptr.Of(binlogdatapb.VReplicationWorkflowState_Running),
						// Don't change anything else, so pass simulated NULLs.
						Cells:       textutil.SimulatedNullStringSlice,
						TabletTypes: textutil.SimulatedNullTabletTypeSlice,
					},
				},
			},
			expectedErrContains: "source table t3",
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.expectApplySchemaRequest {
				te.tmc.expectApplySchemaRequest(200, &applySchemaRequestResponse{
					change: &tmutils.SchemaChange{
						SQL:                     "/create table t2",
						Force:                   false,
						AllowReplication:        true,
						SQLMode:                 vreplication.SQLMode,
						DisableForeignKeyChecks: true,
					},
					matchSqlOnly: true,
				})
				te.tmc.expectApplySchemaRequest(210, &applySchemaRequestResponse{
					change: &tmutils.SchemaChange{
						SQL:                     "/create table t2",
						Force:                   false,
						AllowReplication:        true,
						SQLMode:                 vreplication.SQLMode,
						DisableForeignKeyChecks: true,
					},
					matchSqlOnly: true,
				})
			}
			for _, reqres := range tc.addUpdateVReplicationWorkflowRequestResponses {
				te.tmc.AddUpdateVReplicationWorkflowRequestResponse(200, reqres)
				te.tmc.AddUpdateVReplicationWorkflowRequestResponse(210, reqres)
			}
			err := te.ws.WorkflowAddTables(ctx, tc.request)
			if tc.expectedErrContains == "" {
				require.NoError(t, err)
				assert.Empty(t, te.tmc.applySchemaRequests[200])
				assert.Empty(t, te.tmc.applySchemaRequests[210])
				assert.Empty(t, te.tmc.updateVReplicationWorklowRequests[200])
				assert.Empty(t, te.tmc.updateVReplicationWorklowRequests[210])
				return
			}
			require.ErrorContains(t, err, tc.expectedErrContains)
			assert.Empty(t, te.tmc.applySchemaRequests[200])
			assert.Empty(t, te.tmc.applySchemaRequests[210])
			assert.Empty(t, te.tmc.updateVReplicationWorklowRequests[200])
			assert.Empty(t, te.tmc.updateVReplicationWorklowRequests[210])
		})
	}
}

func TestMoveTablesPreventsSourceEqualsTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	ts := memorytopo.NewServer(ctx, "cell1")

	_, err := NewServer(vtenv.NewTestEnv(), ts, nil).MoveTablesCreate(ctx, &vtctldatapb.MoveTablesCreateRequest{
		SourceKeyspace: "ks1",
		TargetKeyspace: "ks1",
		Workflow:       "wf1",
	})

	require.ErrorContains(t, err, "source and target keyspace must be different for MoveTables workflows")
}

// TestCreateRejectsEmptyWorkflowName ensures that every workflow create
// refuses an empty workflow name. The tablet manager rejects an empty name
// when a workflow is read or deleted, so the vtctldclient commands cannot
// cancel or delete streams created under it.
func TestCreateRejectsEmptyWorkflowName(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	ts := memorytopo.NewServer(ctx, "cell1")
	ws := NewServer(vtenv.NewTestEnv(), ts, nil)

	_, err := ws.MoveTablesCreate(ctx, &vtctldatapb.MoveTablesCreateRequest{
		SourceKeyspace: "ks1",
		TargetKeyspace: "ks2",
		AllTables:      true,
	})
	require.ErrorContains(t, err, "workflow name cannot be empty", "MoveTables")

	_, err = ws.MigrateCreate(ctx, &vtctldatapb.MigrateCreateRequest{
		SourceKeyspace: "ks1",
		TargetKeyspace: "ks2",
		MountName:      "ext1",
		AllTables:      true,
	})
	require.ErrorContains(t, err, "workflow name cannot be empty", "Migrate")

	_, err = ws.ReshardCreate(ctx, &vtctldatapb.ReshardCreateRequest{
		Keyspace:     "ks1",
		SourceShards: []string{"0"},
		TargetShards: []string{"-80", "80-"},
	})
	require.ErrorContains(t, err, "workflow name cannot be empty", "Reshard")

	err = ws.Materialize(ctx, &vtctldatapb.MaterializeSettings{
		SourceKeyspace: "ks1",
		TargetKeyspace: "ks2",
		TableSettings: []*vtctldatapb.TableMaterializeSettings{{
			TargetTable:      "t1",
			SourceExpression: "select * from t1",
		}},
	})
	require.ErrorContains(t, err, "workflow name cannot be empty", "Materialize")

	_, err = ws.LookupVindexCreate(ctx, &vtctldatapb.LookupVindexCreateRequest{
		Keyspace: "ks1",
		Vindex:   &vschemapb.Keyspace{},
	})
	require.ErrorContains(t, err, "workflow name cannot be empty", "LookupVindex")
}

func TestMigrateAllowsSourceEqualsTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	ts := memorytopo.NewServer(ctx, "cell1")

	_, err := NewServer(vtenv.NewTestEnv(), ts, nil).MigrateCreate(ctx, &vtctldatapb.MigrateCreateRequest{
		SourceKeyspace: "ks1",
		TargetKeyspace: "ks1",
		Workflow:       "wf1",
		MountName:      "ext1",
	})
	require.NotContains(t, err.Error(), "source and target keyspace must be different for MoveTables workflows")
}

type failingMirrorRuleSwitcher struct {
	switcherDryRun
	deleteMirrorRulesErr error
	droppedSourceStreams bool
	droppedTargetStreams bool
}

func (f *failingMirrorRuleSwitcher) deleteMirrorRules(context.Context) error {
	return f.deleteMirrorRulesErr
}

func (f *failingMirrorRuleSwitcher) dropSourceReverseVReplicationStreams(context.Context) error {
	f.droppedSourceStreams = true
	return nil
}

func (f *failingMirrorRuleSwitcher) dropTargetVReplicationStreams(context.Context) error {
	f.droppedTargetStreams = true
	return nil
}

func TestDropArtifactsDeletesMirrorRulesBeforeStreams(t *testing.T) {
	s := &Server{}
	wantErr := errors.New("mirror rules topo error")

	t.Run("deleteMirrorRules failure stops before deleting streams", func(t *testing.T) {
		sw := &failingMirrorRuleSwitcher{deleteMirrorRulesErr: wantErr}
		err := s.dropArtifacts(t.Context(), false, sw)
		require.ErrorIs(t, err, wantErr)
		assert.False(t, sw.droppedSourceStreams, "source reverse streams must not be deleted when deleteMirrorRules fails")
		assert.False(t, sw.droppedTargetStreams, "target streams must not be deleted when deleteMirrorRules fails")
	})

	t.Run("skipMirrorRules deletes streams without touching mirror rules", func(t *testing.T) {
		sw := &failingMirrorRuleSwitcher{deleteMirrorRulesErr: wantErr}
		// keepRoutingRules=true skips the routing-rule cleanup, which is not
		// under test here and needs a fully populated switcher.
		err := s.dropArtifacts(t.Context(), true, sw, skipMirrorRules())
		require.NoError(t, err)
		assert.True(t, sw.droppedSourceStreams)
		assert.True(t, sw.droppedTargetStreams)
	})
}

// TestWorkflowDeleteStopsMirroringBeforeDroppingTargetTables verifies that
// WorkflowDelete removes the workflow's mirror rules before it drops the
// target tables. If the mirror-rule cleanup fails, the cancel must fail
// before any table is dropped, so that mirrored reads never hit tables that
// no longer exist (the orphaned-rules state from issue #22352), and the
// workflow remains available for a retry.
func TestWorkflowDeleteStopsMirroringBeforeDroppingTargetTables(t *testing.T) {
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
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}

	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		sourceKeyspaceName + "." + tableName:              {targetKeyspaceName + "." + tableName: 100},
		sourceKeyspaceName + "." + tableName + "@replica": {targetKeyspaceName + "." + tableName: 100},
		sourceKeyspaceName + "." + tableName + "@rdonly":  {targetKeyspaceName + "." + tableName: 100},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, []string{defaultCellName}))

	// Make the per-cell SrvVSchema rebuild fail so that deleteMirrorRules
	// fails. No drop table queries are expected below: the cancel must fail
	// before it reaches removeTargetTables.
	rebuildErr := errors.New("cell unavailable")
	env.topoFactory.AddOperationError(memorytopo.Update, topo.SrvVSchemaFile, rebuildErr)

	recTMC := &recordingTMClient{testTMClient: env.tmc}
	env.ws.tmc = recTMC

	_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKeyspaceName,
		Workflow: workflowName,
		KeepData: ptr.Of(false),
	})
	require.ErrorContains(t, err, rebuildErr.Error())
	require.NotContains(t, err.Error(), "does not expect any more queries")
	require.NotContains(t, err.Error(), "drop table")
	require.Zero(t, recTMC.updateWorkflowCalls.Load(), "workflow must not be stopped before mirror-rule cleanup succeeds")

	// The workflow's streams were not deleted, so the cancel can be retried:
	// gathering the workflow state still finds the stream and its copy
	// progress.
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
		query:  "/select distinct table_name from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = \\d+",
		result: &querypb.QueryResult{},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
		query:  "/select vrepl_id, table_name, lastpk from _vt.copy_state where vrepl_id in \\(\\d+\\)",
		result: &querypb.QueryResult{},
	})
	_, err = env.ws.WorkflowStatus(ctx, &vtctldatapb.WorkflowStatusRequest{
		Keyspace: targetKeyspaceName,
		Workflow: workflowName,
	})
	require.NoError(t, err)

	// The global mirror rules were still removed before the rebuild failed;
	// only the per-cell SrvVSchema copies may be stale until a rebuild
	// succeeds.
	mrs, err := topotools.GetMirrorRules(ctx, env.ts)
	require.NoError(t, err)
	require.Empty(t, mrs)
}

// TestWorkflowDeleteDoesNotPublishPartialSwitchToOtherCells verifies that a
// cancel after SwitchTraffic --cells only updates cells that still carry the
// workflow's mirror rules: a cell whose SrvVSchema never got the switch or the
// rules must keep its existing routing while the target tables are dropped.
func TestWorkflowDeleteDoesNotPublishPartialSwitchToOtherCells(t *testing.T) {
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
	env := newTestEnvWithCells(t, ctx, []string{defaultCellName, "cell2"}, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}

	// Seed a matching mirror rule only in the first cell's SrvVSchema.
	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		sourceKeyspaceName + "." + tableName: {targetKeyspaceName + "." + tableName: 100},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, []string{defaultCellName}))

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)
	// Simulate SwitchTraffic --cells=<defaultCellName> for replica reads: the
	// global routing rules point at the target and only the first cell's
	// SrvVSchema is rebuilt.
	require.NoError(t, ts.switchTableReads(ctx,
		[]string{defaultCellName},
		[]topodatapb.TabletType{topodatapb.TabletType_REPLICA},
		true, DirectionForward))

	cell2BeforeSrvVSchema, err := env.ts.GetSrvVSchema(ctx, "cell2")
	require.NoError(t, err)
	cell2BeforeRoutingRules := topotools.GetRoutingRulesMap(cell2BeforeSrvVSchema.GetRoutingRules())

	var (
		cell1RoutingRules map[string][]string
		cell1MirrorRules  map[string]map[string]float32
		cell2RoutingRules map[string][]string
		cell2MirrorRules  map[string]map[string]float32
		hookErr           error
	)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
		query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, tableName),
		result: &querypb.QueryResult{},
		beforeReturnHook: func(ctx context.Context, _ *topodatapb.Tablet, _ string) {
			cell1SrvVSchema, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
			if err != nil {
				hookErr = err
				return
			}
			cell2SrvVSchema, err := env.ts.GetSrvVSchema(ctx, "cell2")
			if err != nil {
				hookErr = err
				return
			}
			cell1RoutingRules = topotools.GetRoutingRulesMap(cell1SrvVSchema.GetRoutingRules())
			cell1MirrorRules = topotools.GetMirrorRulesMap(cell1SrvVSchema.GetMirrorRules())
			cell2RoutingRules = topotools.GetRoutingRulesMap(cell2SrvVSchema.GetRoutingRules())
			cell2MirrorRules = topotools.GetMirrorRulesMap(cell2SrvVSchema.GetMirrorRules())
		},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
		query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
			sourceKeyspaceName, ReverseWorkflowName(workflowName)),
		result: &querypb.QueryResult{},
	})

	_, err = env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKeyspaceName,
		Workflow: workflowName,
		KeepData: ptr.Of(false),
	})
	require.NoError(t, err)
	require.NoError(t, hookErr)
	require.Empty(t, cell1MirrorRules, "cell1's mirror rules should be removed before drop table")
	require.Empty(t, cell2MirrorRules)
	assert.Equal(t, []string{targetKeyspaceName + "." + tableName},
		cell1RoutingRules[tableName+"@replica"], "cell1's switched read route should be preserved")
	require.Equal(t, cell2BeforeRoutingRules, cell2RoutingRules, "cell2's routing rules should be unchanged")
	for key, targets := range cell2RoutingRules {
		for _, target := range targets {
			assert.False(t, strings.HasPrefix(target, targetKeyspaceName+"."),
				"cell2 routing rule %q points at target %q while target tables are being dropped", key, target)
		}
	}
}

// TestWorkflowDeleteMirroredPartialSwitchPreservesRouting verifies that
// cancel updates mirror-bearing cells in place, removing the workflow's mirror
// rules while preserving each cell's routing rules, including unrelated
// destinations and disabled (empty) rules.
func TestWorkflowDeleteMirroredPartialSwitchPreservesRouting(t *testing.T) {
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
	env := newTestEnvWithCells(t, ctx, []string{defaultCellName, "cell2"}, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}

	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		sourceKeyspaceName + "." + tableName:              {targetKeyspaceName + "." + tableName: 100},
		sourceKeyspaceName + "." + tableName + "@replica": {targetKeyspaceName + "." + tableName: 100},
		sourceKeyspaceName + "." + tableName + "@rdonly":  {targetKeyspaceName + "." + tableName: 100},
	}))
	require.NoError(t, topotools.SaveRoutingRules(ctx, env.ts, map[string][]string{
		tableName + "@rdonly":                            {"otherks.t1"},
		sourceKeyspaceName + "." + tableName + "@rdonly": {},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)
	// Simulate SwitchTraffic --cells=<defaultCellName> for replica reads while
	// the workflow still has mirror rules: only the first cell's SrvVSchema is
	// rebuilt, while both cells still contain the workflow's mirror rules.
	require.NoError(t, ts.switchTableReads(ctx,
		[]string{defaultCellName},
		[]topodatapb.TabletType{topodatapb.TabletType_REPLICA},
		true, DirectionForward))

	var (
		cell1RoutingRules map[string][]string
		cell1MirrorRules  map[string]map[string]float32
		cell2RoutingRules map[string][]string
		cell2MirrorRules  map[string]map[string]float32
		hookErr           error
	)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
		query:  fmt.Sprintf("drop table `vt_%s`.`%s`", targetKeyspaceName, tableName),
		result: &querypb.QueryResult{},
		beforeReturnHook: func(ctx context.Context, _ *topodatapb.Tablet, _ string) {
			cell1SrvVSchema, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
			if err != nil {
				hookErr = err
				return
			}
			cell2SrvVSchema, err := env.ts.GetSrvVSchema(ctx, "cell2")
			if err != nil {
				hookErr = err
				return
			}
			cell1RoutingRules = topotools.GetRoutingRulesMap(cell1SrvVSchema.GetRoutingRules())
			cell1MirrorRules = topotools.GetMirrorRulesMap(cell1SrvVSchema.GetMirrorRules())
			cell2RoutingRules = topotools.GetRoutingRulesMap(cell2SrvVSchema.GetRoutingRules())
			cell2MirrorRules = topotools.GetMirrorRulesMap(cell2SrvVSchema.GetMirrorRules())
		},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
		query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
			sourceKeyspaceName, ReverseWorkflowName(workflowName)),
		result: &querypb.QueryResult{},
	})

	_, err = env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKeyspaceName,
		Workflow: workflowName,
		KeepData: ptr.Of(false),
	})
	require.NoError(t, err)
	require.NoError(t, hookErr)
	require.Empty(t, cell1MirrorRules, "cell1's mirror rules should be cleared before drop table")
	require.Empty(t, cell2MirrorRules, "cell2's mirror rules should be cleared before drop table")

	// cell2 keeps its pre-existing rdonly rules only: the unrelated destination
	// and the disabled (empty) rule are both preserved.
	assert.Equal(t, []string{"otherks.t1"}, cell2RoutingRules[tableName+"@rdonly"])
	assert.Empty(t, cell2RoutingRules[sourceKeyspaceName+"."+tableName+"@rdonly"])
	assert.NotContains(t, cell2RoutingRules, tableName+"@replica")
	assert.Len(t, cell2RoutingRules, 2)

	// cell1 keeps its switched replica rules, the unrelated rdonly rule, and the
	// disabled (empty) rule.
	assert.Equal(t, []string{targetKeyspaceName + "." + tableName}, cell1RoutingRules[tableName+"@replica"])
	assert.Equal(t, []string{targetKeyspaceName + "." + tableName}, cell1RoutingRules[sourceKeyspaceName+"."+tableName+"@replica"])
	assert.Equal(t, []string{targetKeyspaceName + "." + tableName}, cell1RoutingRules[targetKeyspaceName+"."+tableName+"@replica"])
	assert.Equal(t, []string{"otherks.t1"}, cell1RoutingRules[tableName+"@rdonly"])
	assert.Empty(t, cell1RoutingRules[sourceKeyspaceName+"."+tableName+"@rdonly"])
}

// TestWorkflowDeleteKeepDataFailurePreservesUnswitchedCellRouting verifies
// that a keep-data cancel which stops the workflow but fails to delete the
// reverse streams does not leave an unswitched mirror-bearing cell routing
// reads to the target.
func TestWorkflowDeleteKeepDataFailurePreservesUnswitchedCellRouting(t *testing.T) {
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
	env := newTestEnvWithCells(t, ctx, []string{defaultCellName, "cell2"}, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}

	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		sourceKeyspaceName + "." + tableName:              {targetKeyspaceName + "." + tableName: 100},
		sourceKeyspaceName + "." + tableName + "@replica": {targetKeyspaceName + "." + tableName: 100},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)
	require.NoError(t, ts.switchTableReads(ctx,
		[]string{defaultCellName},
		[]topodatapb.TabletType{topodatapb.TabletType_REPLICA},
		true, DirectionForward))

	streamsErr := errors.New("delete reverse streams failed")
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
		query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
			sourceKeyspaceName, ReverseWorkflowName(workflowName)),
		err: streamsErr,
	})

	_, err = env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
		Keyspace: targetKeyspaceName,
		Workflow: workflowName,
		KeepData: ptr.Of(true),
	})
	require.ErrorContains(t, err, streamsErr.Error())

	cell2SrvVSchema, err := env.ts.GetSrvVSchema(ctx, "cell2")
	require.NoError(t, err)
	require.Empty(t, topotools.GetMirrorRulesMap(cell2SrvVSchema.GetMirrorRules()))
	require.Empty(t, topotools.GetRoutingRulesMap(cell2SrvVSchema.GetRoutingRules()),
		"cell2 should keep its existing routing and not be pointed at the target")

	cell1SrvVSchema, err := env.ts.GetSrvVSchema(ctx, defaultCellName)
	require.NoError(t, err)
	require.Empty(t, topotools.GetMirrorRulesMap(cell1SrvVSchema.GetMirrorRules()))
}

// TestReshardCompleteDoesNotRebuildMirrorRulesBeforeDeletingStreams verifies
// that a Reshard complete with a per-cell SrvVSchema update error still
// deletes the workflow's streams: Reshard has no mirror rules, so the cleanup
// must not attempt a cell rebuild after the source shards have already been
// removed.
func TestReshardCompleteDoesNotRebuildMirrorRulesBeforeDeletingStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	keyspaceName := "ks"
	workflowName := "wf1"
	tableName := "t1"
	sourceKeyspace := &testKeyspace{
		KeyspaceName: keyspaceName,
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: keyspaceName,
		ShardNames:   []string{"-80", "80-"},
	}
	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	defer env.close()
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}
	env.tmc.workflowType = ptr.Of(binlogdatapb.VReplicationWorkflowType_Reshard)

	readReq := &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{Workflow: workflowName}
	// The source shard has no streams, only the target shards do.
	env.tmc.expectReadVReplicationWorkflowRequest(uint32(startingSourceTabletUID), &readVReplicationWorkflowRequestResponse{
		req: readReq,
		res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
			Workflow:     workflowName,
			WorkflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
		},
	})
	targetResp := &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
		Workflow:     workflowName,
		WorkflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
		Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{{
			Id: 1,
			Bls: &binlogdatapb.BinlogSource{
				Keyspace: keyspaceName,
				Shard:    "0",
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{Match: tableName}},
				},
			},
		}},
	}
	for _, uid := range []uint32{startingTargetTabletUID, startingTargetTabletUID + tabletUIDStep} {
		env.tmc.expectReadVReplicationWorkflowRequest(uid, &readVReplicationWorkflowRequestResponse{
			req: readReq,
			res: targetResp,
		})
	}

	// Writes have been switched to the target shards, so the source shard is
	// no longer served and the target shards are now the serving shards.
	_, err := env.ts.UpdateShardFields(ctx, keyspaceName, "0", func(si *topo.ShardInfo) error {
		si.IsPrimaryServing = false
		return nil
	})
	require.NoError(t, err)
	initSrvKeyspace(t, env.ts, keyspaceName, []string{"-80", "80-"}, []string{"-80", "80-"}, []string{defaultCellName})

	ts, _, err := env.ws.getWorkflowState(ctx, keyspaceName, workflowName)
	require.NoError(t, err)
	require.Equal(t, binlogdatapb.MigrationType_SHARDS, ts.MigrationType())

	// Seed mirror rules in the global topo and in the cell so a missing
	// Reshard skip would attempt a rebuild before deleting the streams.
	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		keyspaceName + "." + tableName: {keyspaceName + "." + tableName: 100},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))

	rebuildErr := errors.New("cell unavailable")
	env.topoFactory.AddOperationError(memorytopo.Update, topo.SrvVSchemaFile, rebuildErr)

	env.tmc.expectVRQuery(startingSourceTabletUID,
		fmt.Sprintf(sqlDeleteWorkflow, encodeString("vt_"+keyspaceName), encodeString(ReverseWorkflowName(workflowName))),
		&sqltypes.Result{})
	for _, uid := range []int{startingTargetTabletUID, startingTargetTabletUID + tabletUIDStep} {
		env.tmc.expectVRQuery(uid,
			fmt.Sprintf(sqlDeleteWorkflow, encodeString("vt_"+keyspaceName), encodeString(workflowName)),
			&sqltypes.Result{})
	}

	_, err = env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
		TargetKeyspace:   keyspaceName,
		Workflow:         workflowName,
		KeepData:         ptr.Of(false),
		KeepRoutingRules: true,
	})
	require.ErrorContains(t, err, rebuildErr.Error())

	env.tmc.mu.Lock()
	sourceQueriesLeft := len(env.tmc.vrQueries[startingSourceTabletUID])
	firstTargetQueriesLeft := len(env.tmc.vrQueries[startingTargetTabletUID])
	secondTargetQueriesLeft := len(env.tmc.vrQueries[startingTargetTabletUID+tabletUIDStep])
	env.tmc.mu.Unlock()
	require.Zero(t, sourceQueriesLeft, "source reverse streams should have been deleted")
	require.Zero(t, firstTargetQueriesLeft, "target streams on the first target shard should have been deleted")
	require.Zero(t, secondTargetQueriesLeft, "target streams on the second target shard should have been deleted")

	// Mirror rule cleanup was skipped for the Reshard workflow.
	mrs, err := topotools.GetMirrorRules(ctx, env.ts)
	require.NoError(t, err)
	require.Equal(t, map[string]map[string]float32{
		keyspaceName + "." + tableName: {keyspaceName + "." + tableName: 100},
	}, mrs)
}

// TestWorkflowSwitchTrafficReportsMultiTenantReloadError verifies that when
// reloading the state of a multi-tenant migration fails after its traffic has
// switched, the response reports the reload error.
func TestWorkflowSwitchTrafficReportsMultiTenantReloadError(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	env := newTestEnv(t, ctx, defaultCellName,
		&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
		&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}},
	)
	t.Cleanup(env.close)
	require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name: "targetks",
		Keyspace: &vschemapb.Keyspace{
			MultiTenantSpec: &vschemapb.MultiTenantSpec{TenantIdColumnName: "tenant_id", TenantIdColumnType: querypb.Type_INT64},
		},
	}))
	for range lockTablesCycles {
		env.tmc.expectVRQuery(startingSourceTabletUID, "LOCK TABLES `t1` READ", &sqltypes.Result{})
	}

	tmc := &hookTMClient{
		TabletManagerClient: env.tmc,
		onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
			resp := makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"})
			resp.Options = `{"tenant_id":"1"}`
			return resp, nil
		},
		onVReplicationExec: func(ctx context.Context, tablet *topodatapb.Tablet, query string) (*querypb.QueryResult, error) {
			lastSwitchStep := strings.Contains(query, "message = 'FROZEN'")
			if lastSwitchStep {
				env.topoFactory.AddOperationError(memorytopo.Get, topo.MirrorRulesFile, errors.New("injected mirror rules reload error"))
			}
			return &querypb.QueryResult{}, nil
		},
	}
	ws := NewServer(vtenv.NewTestEnv(), env.ts, tmc)

	resp, err := ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:    "targetks",
		Workflow:    "mt_tenant_wf",
		TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
		Direction:   int32(DirectionForward),
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Contains(t, resp.CurrentState, "Error reloading workflow state after switching traffic:")
	assert.Contains(t, resp.CurrentState, "injected mirror rules reload error")
}
