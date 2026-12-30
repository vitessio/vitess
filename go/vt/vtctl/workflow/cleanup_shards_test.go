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
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// changeRecordingTMClient records the shards whose tablets are asked to change
// tables or workflows. Each target shard in streamShards has one stream, from
// the source shard with the same name or the unsharded source, and the others
// have none.
type changeRecordingTMClient struct {
	*testTMClient
	streamShards []string

	mu      sync.Mutex
	changed map[string]bool
}

func (c *changeRecordingTMClient) record(tablet *topodatapb.Tablet) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.changed[fmt.Sprintf("%s/%s", tablet.Keyspace, tablet.Shard)] = true
}

func (c *changeRecordingTMClient) ReadVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
	res, err := c.testTMClient.ReadVReplicationWorkflow(ctx, tablet, req)
	if err != nil {
		return nil, err
	}
	res.Streams = slices.DeleteFunc(res.Streams, func(stream *tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream) bool {
		return (stream.Bls.Shard != tablet.Shard && stream.Bls.Shard != "0") || !slices.Contains(c.streamShards, tablet.Shard)
	})
	return res, nil
}

func (c *changeRecordingTMClient) ExecuteFetchAsDba(ctx context.Context, tablet *topodatapb.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteFetchAsDbaRequest) (*querypb.QueryResult, error) {
	c.record(tablet)
	return &querypb.QueryResult{}, nil
}

func (c *changeRecordingTMClient) VReplicationExec(ctx context.Context, tablet *topodatapb.Tablet, query string) (*querypb.QueryResult, error) {
	c.record(tablet)
	return &querypb.QueryResult{}, nil
}

func (c *changeRecordingTMClient) UpdateVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.UpdateVReplicationWorkflowRequest) (*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse, error) {
	c.record(tablet)
	return &tabletmanagerdatapb.UpdateVReplicationWorkflowResponse{Result: &querypb.QueryResult{}}, nil
}

func (c *changeRecordingTMClient) DeleteVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.DeleteVReplicationWorkflowRequest) (*tabletmanagerdatapb.DeleteVReplicationWorkflowResponse, error) {
	c.record(tablet)
	return c.testTMClient.DeleteVReplicationWorkflow(ctx, tablet, req)
}

// TestCleanupShards confirms that WorkflowDelete and MoveTablesComplete refuse,
// before they change anything, a list of shards that leaves out a shard with
// streams or has an unknown one, and that they accept the other lists.
func TestCleanupShards(t *testing.T) {
	const (
		missingErr = "(missing: 80-); this operation cleans up the workflow on all of its shards"
		unknownErr = "shard nope not found in keyspace targetks"
	)
	all := []string{"-80", "80-"}
	everything := []string{"sourceks/-80", "sourceks/80-", "targetks/-80", "targetks/80-"}
	migrate := binlogdatapb.VReplicationWorkflowType_Migrate
	lookup := binlogdatapb.VReplicationWorkflowType_CreateLookupIndex

	tests := []struct {
		name         string
		complete     bool
		dryRun       bool
		keep         bool
		unsharded    bool // The source keyspace, which otherwise has the same shards as the target.
		workflowType *binlogdatapb.VReplicationWorkflowType
		streamShards []string
		shards       []string
		shardErr     error // Returned when the record of the shard 80- is read on its own.
		wantCode     vtrpcpb.Code
		wantErr      string
		wantChanged  []string
	}{
		{name: "delete, no shards", streamShards: all, wantChanged: everything},
		{name: "delete, all shards", streamShards: all, shards: []string{"80-", "-80"}, wantChanged: everything},
		{name: "delete, subset", streamShards: all, shards: []string{"-80"}, wantCode: vtrpcpb.Code_FAILED_PRECONDITION, wantErr: missingErr},
		{name: "delete, subset, keeping data and rules", keep: true, streamShards: all, shards: []string{"-80"}, wantCode: vtrpcpb.Code_FAILED_PRECONDITION, wantErr: missingErr},
		{name: "delete, subset of a Migrate", workflowType: &migrate, streamShards: all, shards: []string{"-80"}, wantCode: vtrpcpb.Code_FAILED_PRECONDITION, wantErr: missingErr},
		{name: "delete, unknown shard", streamShards: all, shards: []string{"-80", "80-", "nope"}, wantCode: vtrpcpb.Code_NOT_FOUND, wantErr: unknownErr},
		{name: "delete, malformed shard", streamShards: all, shards: []string{"-80", "80-", "-8"}, wantCode: vtrpcpb.Code_INVALID_ARGUMENT, wantErr: `invalid shard name "-8"`},
		{name: "delete, unreadable shard", streamShards: []string{"-80"}, shards: all, shardErr: vterrors.New(vtrpcpb.Code_UNAVAILABLE, "topo is down"), wantCode: vtrpcpb.Code_UNAVAILABLE, wantErr: "failed to read shard targetks/80-"},
		{name: "delete, all shards, unsharded source", unsharded: true, streamShards: all, shards: all, wantChanged: []string{"sourceks/0", "targetks/-80", "targetks/80-"}},
		{name: "delete, subset, unsharded source", unsharded: true, streamShards: all, shards: []string{"-80"}, wantCode: vtrpcpb.Code_FAILED_PRECONDITION, wantErr: missingErr},
		{name: "delete, only shard with streams", streamShards: []string{"80-"}, shards: []string{"80-"}, wantChanged: []string{"sourceks/80-", "targetks/80-"}},
		{name: "delete, retry with a shard that has no streams left", streamShards: []string{"80-"}, shards: all, wantChanged: []string{"sourceks/80-", "targetks/-80", "targetks/80-"}},
		{name: "delete, only a shard that has no streams left", streamShards: []string{"80-"}, shards: []string{"-80"}, wantCode: vtrpcpb.Code_FAILED_PRECONDITION, wantErr: missingErr},
		{name: "delete, subset of a LookupVindex", workflowType: &lookup, streamShards: all, shards: []string{"-80"}, wantChanged: []string{"targetks/-80"}},
		{name: "complete, no shards", complete: true, streamShards: all, wantChanged: everything},
		{name: "complete, all shards", complete: true, streamShards: all, shards: all, wantChanged: everything},
		{name: "complete, subset", complete: true, streamShards: all, shards: []string{"-80"}, wantCode: vtrpcpb.Code_FAILED_PRECONDITION, wantErr: missingErr},
		{name: "complete, subset, dry run", complete: true, dryRun: true, streamShards: all, shards: []string{"-80"}, wantCode: vtrpcpb.Code_FAILED_PRECONDITION, wantErr: missingErr},
		{name: "complete, subset of a Migrate", complete: true, workflowType: &migrate, streamShards: all, shards: []string{"-80"}, wantCode: vtrpcpb.Code_FAILED_PRECONDITION, wantErr: missingErr},
		{name: "complete, unknown shard", complete: true, streamShards: all, shards: []string{"-80", "80-", "nope"}, wantCode: vtrpcpb.Code_NOT_FOUND, wantErr: unknownErr},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			sourceShards := all
			if tc.unsharded {
				sourceShards = []string{"0"}
			}
			env := newTestEnv(t, ctx, defaultCellName,
				&testKeyspace{KeyspaceName: "sourceks", ShardNames: sourceShards},
				&testKeyspace{KeyspaceName: "targetks", ShardNames: all})
			t.Cleanup(env.close)
			env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
				"t1": {TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{Name: "t1"}}},
			}
			env.tmc.workflowType = tc.workflowType
			env.tmc.frozen.Store(tc.complete)
			servingKeyspace := "sourceks"
			if tc.complete {
				servingKeyspace = "targetks"
			}
			env.updateTableRoutingRules(t, ctx, nil, []string{"t1"}, "sourceks", "targetks", servingKeyspace)
			rulesBefore, err := env.ts.GetRoutingRules(ctx)
			require.NoError(t, err)

			if tc.shardErr != nil {
				env.topoFactory.AddOperationError(memorytopo.Get, "targetks/shards/80-/Shard", tc.shardErr)
			}
			tmc := &changeRecordingTMClient{testTMClient: env.tmc, streamShards: tc.streamShards, changed: map[string]bool{}}
			ws := NewServer(vtenv.NewTestEnv(), env.ts, tmc)
			if tc.complete {
				_, err = ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
					TargetKeyspace: "targetks", Workflow: "wf1", Shards: tc.shards, DryRun: tc.dryRun,
				})
			} else {
				_, err = ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: "targetks", Workflow: "wf1", Shards: tc.shards, KeepData: &tc.keep, KeepRoutingRules: tc.keep,
				})
			}

			tmc.mu.Lock()
			defer tmc.mu.Unlock()
			var changed []string
			for shard := range tmc.changed {
				changed = append(changed, shard)
			}
			assert.ElementsMatch(t, tc.wantChanged, changed)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			assert.Equal(t, tc.wantCode, vterrors.Code(err))
			rulesAfter, err := env.ts.GetRoutingRules(ctx)
			require.NoError(t, err)
			assert.ElementsMatch(t, rulesBefore.Rules, rulesAfter.Rules)
		})
	}
}
