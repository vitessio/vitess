/*
Copyright 2024 The Vitess Authors.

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
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

func setupMoveTables(t *testing.T, ctx context.Context) *testEnv {
	schema := map[string]*tabletmanagerdata.SchemaDefinition{
		"t1": {
			TableDefinitions: []*tabletmanagerdata.TableDefinition{
				{
					Name:   "t1",
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", "t1"),
				},
			},
		},
	}
	sourceKeyspace := &testKeyspace{
		KeyspaceName: "source",
		ShardNames:   []string{"0"},
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: "target",
		ShardNames:   []string{"0"},
	}
	te := newTestEnv(t, ctx, "zone1", sourceKeyspace, targetKeyspace)
	te.tmc.schema = schema
	var wfs tabletmanagerdata.ReadVReplicationWorkflowsResponse
	id := int32(1)
	wfs.Workflows = append(wfs.Workflows, &tabletmanagerdata.ReadVReplicationWorkflowResponse{
		Workflow:     "wf1",
		WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
	}, &tabletmanagerdata.ReadVReplicationWorkflowResponse{
		Workflow:     "wf2",
		WorkflowType: binlogdatapb.VReplicationWorkflowType_MoveTables,
	})
	wfs.Workflows[0].Streams = append(wfs.Workflows[0].Streams, &tabletmanagerdata.ReadVReplicationWorkflowResponse_Stream{
		Id: id,
		Bls: &binlogdatapb.BinlogSource{
			Keyspace: te.sourceKeyspace.KeyspaceName,
			Shard:    "0",
			Filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{
					{Match: "t1", Filter: "select * from t1"},
				},
			},
			Tables: []string{"t1"},
		},
		Pos:   position,
		State: binlogdatapb.VReplicationWorkflowState_Running,
	})

	workflowKey := te.tmc.GetWorkflowKey("target", "wf1")
	workflowResponses := []*tabletmanagerdata.ReadVReplicationWorkflowsResponse{
		nil,                                // this is the response for getting stopped workflows
		&wfs, &wfs, &wfs, &wfs, &wfs, &wfs, // return the full list for subsequent GetWorkflows calls
	}
	for _, resp := range workflowResponses {
		te.tmc.AddVReplicationWorkflowsResponse(workflowKey, resp)
	}
	te.tmc.readVReplicationWorkflowRequests[200] = &readVReplicationWorkflowRequestResponse{
		req: &tabletmanagerdata.ReadVReplicationWorkflowRequest{
			Workflow: "wf1",
		},
	}
	te.updateTableRoutingRules(t, ctx, nil, []string{"t1"},
		"source", te.targetKeyspace.KeyspaceName, "source")
	return te
}

// TestWorkflowStateMoveTables tests the logic used to determine the state of a MoveTables workflow based on the
// routing rules. We setup two workflows with the same table in both source and target keyspaces.
func TestWorkflowStateMoveTables(t *testing.T) {
	ctx := context.Background()
	te := setupMoveTables(t, ctx)
	require.NotNil(t, te)
	type testCase struct {
		name                   string
		wf1SwitchedTabletTypes []topodatapb.TabletType
		wf1ExpectedState       string
		// Simulate a second workflow to validate that the logic used to determine the state of the first workflow
		// from the routing rules is not affected by the presence of other workflows in different states.
		wf2SwitchedTabletTypes []topodatapb.TabletType
	}
	testCases := []testCase{
		{
			name:                   "switch reads",
			wf1SwitchedTabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
			wf1ExpectedState:       "All Reads Switched. Writes Not Switched",
			wf2SwitchedTabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
		},
		{
			name:                   "switch writes",
			wf1SwitchedTabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
			wf1ExpectedState:       "Reads Not Switched. Writes Switched",
			wf2SwitchedTabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
		},
		{
			name:                   "switch reads and writes",
			wf1SwitchedTabletTypes: defaultTabletTypes,
			wf1ExpectedState:       "All Reads Switched. Writes Switched",
		},
		{
			name:                   "switch rdonly only",
			wf1SwitchedTabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY},
			wf1ExpectedState:       "Reads partially switched. Replica not switched. All Rdonly Reads Switched. Writes Not Switched",
			wf2SwitchedTabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
		},
		{
			name:                   "switch replica only",
			wf1SwitchedTabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
			wf1ExpectedState:       "Reads partially switched. All Replica Reads Switched. Rdonly not switched. Writes Not Switched",
			wf2SwitchedTabletTypes: defaultTabletTypes,
		},
	}
	tables := []string{"t1"}

	getStateString := func(targetKeyspace, wfName string) string {
		tsw, state, err := te.ws.getWorkflowState(ctx, targetKeyspace, wfName)
		require.NoError(t, err)
		require.NotNil(t, tsw)
		require.NotNil(t, state)
		return state.String()
	}
	require.Equal(t, "Reads Not Switched. Writes Not Switched", getStateString("target", "wf1"))

	resetRoutingRules := func() {
		te.updateTableRoutingRules(t, ctx, nil, tables,
			"source", te.targetKeyspace.KeyspaceName, "source")
		te.updateTableRoutingRules(t, ctx, nil, tables,
			"source2", "target2", "source2")
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resetRoutingRules()
			te.updateTableRoutingRules(t, ctx, tc.wf1SwitchedTabletTypes, tables,
				"source", te.targetKeyspace.KeyspaceName, te.targetKeyspace.KeyspaceName)
			te.updateTableRoutingRules(t, ctx, tc.wf2SwitchedTabletTypes, tables,
				"source2", "target2", "target2")
			require.Equal(t, tc.wf1ExpectedState, getStateString("target", "wf1"))
		})
	}
}

// TestGetCellsWithShardReadsSwitched tests that a shard's reads count as
// switched in a cell only once the shard is no longer referenced in the
// SrvKeyspace partition, or once its own tablet control has the query service
// disabled.
func TestGetCellsWithShardReadsSwitched(t *testing.T) {
	const (
		cell     = "zone1"
		keyspace = "ks"
		shard    = "-80"
	)

	shardReferences := func(shards ...string) []*topodatapb.ShardReference {
		refs := make([]*topodatapb.ShardReference, 0, len(shards))
		for _, name := range shards {
			_, keyRange, err := topo.ValidateShardName(name)
			require.NoError(t, err)
			refs = append(refs, &topodatapb.ShardReference{Name: name, KeyRange: keyRange})
		}
		return refs
	}
	tabletControl := func(name string, queryServiceDisabled bool) *topodatapb.ShardTabletControl {
		_, keyRange, err := topo.ValidateShardName(name)
		require.NoError(t, err)
		return &topodatapb.ShardTabletControl{Name: name, KeyRange: keyRange, QueryServiceDisabled: queryServiceDisabled}
	}

	testCases := []struct {
		name           string
		shardRefs      []*topodatapb.ShardReference
		tabletControls []*topodatapb.ShardTabletControl
		wantSwitched   bool
	}{
		{
			name:      "shard referenced and no tablet controls",
			shardRefs: shardReferences("-80", "80-"),
		},
		{
			name:      "shard referenced and its tablet control has the query service enabled",
			shardRefs: shardReferences("-80", "80-"),
			tabletControls: []*topodatapb.ShardTabletControl{
				tabletControl("-80", false),
			},
		},
		{
			// Another workflow in the keyspace, which splits 80- into 80-c0
			// and c0-, has switched its reads.
			name:      "shard referenced and tablet controls for other shards only",
			shardRefs: shardReferences("-80", "80-c0", "c0-"),
			tabletControls: []*topodatapb.ShardTabletControl{
				tabletControl("80-", true),
				tabletControl("80-c0", false),
				tabletControl("c0-", false),
			},
		},
		{
			name:      "shard referenced and its tablet control has the query service disabled",
			shardRefs: shardReferences("-80", "80-"),
			tabletControls: []*topodatapb.ShardTabletControl{
				tabletControl("-80", true),
				tabletControl("-40", false),
				tabletControl("40-80", false),
			},
			wantSwitched: true,
		},
		{
			name:      "shard not referenced and its tablet control has the query service disabled",
			shardRefs: shardReferences("-40", "40-80", "80-"),
			tabletControls: []*topodatapb.ShardTabletControl{
				tabletControl("-80", true),
				tabletControl("-40", false),
				tabletControl("40-80", false),
			},
			wantSwitched: true,
		},
		{
			name:         "shard not referenced and no tablet controls",
			shardRefs:    shardReferences("-40", "40-80", "80-"),
			wantSwitched: true,
		},
	}

	_, keyRange, err := topo.ValidateShardName(shard)
	require.NoError(t, err)
	si := topo.NewShardInfo(keyspace, shard, &topodatapb.Shard{KeyRange: keyRange}, nil)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, cell)
			t.Cleanup(ts.Close)
			ws := NewServer(vtenv.NewTestEnv(), ts, nil)

			tabletTypes := []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}
			srvKeyspace := &topodatapb.SrvKeyspace{}
			for _, tabletType := range tabletTypes {
				srvKeyspace.Partitions = append(srvKeyspace.Partitions, &topodatapb.SrvKeyspace_KeyspacePartition{
					ServedType:          tabletType,
					ShardReferences:     tc.shardRefs,
					ShardTabletControls: tc.tabletControls,
				})
			}
			require.NoError(t, ts.UpdateSrvKeyspace(ctx, cell, keyspace, srvKeyspace))

			for _, tabletType := range tabletTypes {
				cellsSwitched, cellsNotSwitched, err := ws.GetCellsWithShardReadsSwitched(ctx, keyspace, si, tabletType)
				require.NoError(t, err)
				if tc.wantSwitched {
					assert.Equal(t, []string{cell}, cellsSwitched, "cells switched for %s", tabletType)
					assert.Empty(t, cellsNotSwitched, "cells not switched for %s", tabletType)
				} else {
					assert.Empty(t, cellsSwitched, "cells switched for %s", tabletType)
					assert.Equal(t, []string{cell}, cellsNotSwitched, "cells not switched for %s", tabletType)
				}
			}
		})
	}
}

// TestIgnoreSourceKeyspaceWithinOneKeyspace verifies that a workflow within one
// keyspace whose source shards are gone can be deleted with
// --ignore-source-keyspace when nothing needs the source shards, and that the
// flag fails with INVALID_ARGUMENT before the workflow is stopped otherwise.
func TestIgnoreSourceKeyspaceWithinOneKeyspace(t *testing.T) {
	deleteWorkflow := func(keepData *bool) func(context.Context, *testEnv, string) error {
		return func(ctx context.Context, env *testEnv, workflow string) error {
			_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
				Keyspace:             "ks",
				Workflow:             workflow,
				KeepData:             keepData,
				IgnoreSourceKeyspace: true,
			})
			return err
		}
	}
	complete := func(ctx context.Context, env *testEnv, workflow string) error {
		_, err := env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
			TargetKeyspace:       "ks",
			Workflow:             workflow,
			IgnoreSourceKeyspace: true,
		})
		return err
	}

	unsharded, sharded := []string{"0"}, []string{"-80", "80-"}
	tests := []struct {
		name         string
		workflow     string
		workflowType binlogdatapb.VReplicationWorkflowType
		sourceShards []string
		targetShards []string
		run          func(context.Context, *testEnv, string) error
		wantErr      string
	}{
		{
			name:         "delete Reshard",
			workflow:     "wf",
			workflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
			sourceShards: unsharded,
			targetShards: sharded,
			run:          deleteWorkflow(nil),
			wantErr:      "cannot read the state of workflow ks.wf without its source shards",
		},
		{
			name:         "complete Reshard",
			workflow:     "wf",
			workflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
			sourceShards: unsharded,
			targetShards: sharded,
			run:          complete,
			wantErr:      "cannot read the state of workflow ks.wf without its source shards",
		},
		{
			name:         "delete reverse Reshard and its data",
			workflow:     "wf_reverse",
			workflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
			sourceShards: sharded,
			targetShards: unsharded,
			run:          deleteWorkflow(new(false)),
			wantErr:      "cannot drop the target tables of workflow ks.wf_reverse without its source shards",
		},
		{
			name:         "delete reverse Reshard",
			workflow:     "wf_reverse",
			workflowType: binlogdatapb.VReplicationWorkflowType_Reshard,
			sourceShards: sharded,
			targetShards: unsharded,
			run:          deleteWorkflow(nil),
		},
		{
			name:         "delete lookup vindex backfill",
			workflow:     "lookup_wf",
			workflowType: binlogdatapb.VReplicationWorkflowType_CreateLookupIndex,
			sourceShards: unsharded,
			targetShards: sharded,
			run:          deleteWorkflow(nil),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			env := newTestEnv(t, ctx, defaultCellName,
				&testKeyspace{KeyspaceName: "ks", ShardNames: unsharded},
				&testKeyspace{KeyspaceName: "ks", ShardNames: sharded})
			t.Cleanup(env.close)
			tmc := &workflowChangeCountingTMClient{testTMClient: env.tmc}
			env.ws.tmc = tmc

			for _, tablet := range env.tablets["ks"] {
				if !slices.Contains(tt.targetShards, tablet.Shard) {
					continue
				}
				res := &tabletmanagerdata.ReadVReplicationWorkflowResponse{Workflow: tt.workflow, WorkflowType: tt.workflowType}
				for i, shard := range tt.sourceShards {
					res.Streams = append(res.Streams, &tabletmanagerdata.ReadVReplicationWorkflowResponse_Stream{
						Id: int32(i + 1),
						Bls: &binlogdatapb.BinlogSource{
							Keyspace: "ks",
							Shard:    shard,
							Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/.*"}}},
						},
					})
				}
				env.tmc.expectReadVReplicationWorkflowRequest(tablet.Alias.Uid, &readVReplicationWorkflowRequestResponse{
					req: &tabletmanagerdata.ReadVReplicationWorkflowRequest{Workflow: tt.workflow},
					res: res,
				})
			}
			for _, shard := range tt.sourceShards {
				require.NoError(t, env.ws.DeleteShard(ctx, "ks", shard, true, true))
			}

			err := tt.run(ctx, env, tt.workflow)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
				assert.Zero(t, tmc.stopped.Load())
				assert.Zero(t, tmc.deleted.Load())
				return
			}
			require.NoError(t, err)
			assert.EqualValues(t, len(tt.targetShards), tmc.deleted.Load())
		})
	}
}

// workflowChangeCountingTMClient counts the tablets on which a workflow is
// stopped or deleted.
type workflowChangeCountingTMClient struct {
	*testTMClient

	// stopped is the number of UpdateVReplicationWorkflow calls.
	stopped atomic.Int32

	// deleted is the number of DeleteVReplicationWorkflow calls.
	deleted atomic.Int32
}

func (tmc *workflowChangeCountingTMClient) UpdateVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdata.UpdateVReplicationWorkflowRequest) (*tabletmanagerdata.UpdateVReplicationWorkflowResponse, error) {
	tmc.stopped.Add(1)
	return tmc.testTMClient.UpdateVReplicationWorkflow(ctx, tablet, req)
}

func (tmc *workflowChangeCountingTMClient) DeleteVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdata.DeleteVReplicationWorkflowRequest) (*tabletmanagerdata.DeleteVReplicationWorkflowResponse, error) {
	tmc.deleted.Add(1)
	return tmc.testTMClient.DeleteVReplicationWorkflow(ctx, tablet, req)
}
