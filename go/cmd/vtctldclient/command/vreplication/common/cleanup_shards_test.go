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

package common_test

import (
	"context"
	"slices"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"vitess.io/vitess/go/cmd/vtctldclient/command"
	"vitess.io/vitess/go/cmd/vtctldclient/command/vreplication/common"
	"vitess.io/vitess/go/vt/vtctl/vtctldclient"

	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// shardsRecordingClient records the shards of each cleanup request.
type shardsRecordingClient struct {
	vtctldclient.VtctldClient
	requests [][]string
}

func (c *shardsRecordingClient) WorkflowDelete(ctx context.Context, req *vtctldatapb.WorkflowDeleteRequest, _ ...grpc.CallOption) (*vtctldatapb.WorkflowDeleteResponse, error) {
	c.requests = append(c.requests, req.Shards)
	return &vtctldatapb.WorkflowDeleteResponse{}, nil
}

func (c *shardsRecordingClient) MoveTablesComplete(ctx context.Context, req *vtctldatapb.MoveTablesCompleteRequest, _ ...grpc.CallOption) (*vtctldatapb.MoveTablesCompleteResponse, error) {
	c.requests = append(c.requests, req.Shards)
	return &vtctldatapb.MoveTablesCompleteResponse{}, nil
}

// TestCleanupCommandsShards confirms that the commands that clean up a workflow
// send --shards, so that the server can refuse an incomplete list, and that they
// refuse an empty value, which the server would take as all of the shards.
func TestCleanupCommandsShards(t *testing.T) {
	root := command.Root
	oldClient, oldCtx := common.GetClient(), common.GetCommandCtx()
	oldPreRun, oldPostRun := root.PersistentPreRunE, root.PersistentPostRunE
	t.Cleanup(func() {
		common.SetClient(oldClient)
		common.SetCommandCtx(oldCtx)
		root.PersistentPreRunE, root.PersistentPostRunE = oldPreRun, oldPostRun
		root.SetArgs(nil)
	})
	root.PersistentPreRunE, root.PersistentPostRunE = nil, nil // They connect to a vtctld.
	common.SetCommandCtx(t.Context())

	commands := map[string][]string{
		"MoveTables cancel":   {"MoveTables", "--target-keyspace=ks", "cancel", "--workflow=wf"},
		"MoveTables complete": {"MoveTables", "--target-keyspace=ks", "complete", "--workflow=wf"},
		"Workflow delete":     {"Workflow", "--keyspace=ks", "delete", "--workflow=wf"},
	}
	tests := []struct {
		name    string
		flag    []string
		want    []string
		wantErr string
	}{
		{name: "not specified"},
		{name: "list", flag: []string{"--shards=-80,80-"}, want: []string{"-80", "80-"}},
		{name: "empty", flag: []string{"--shards="}, wantErr: "--shards was specified without any shards"},
	}
	for name, args := range commands {
		for _, tc := range tests {
			t.Run(name+", "+tc.name, func(t *testing.T) {
				client := &shardsRecordingClient{}
				common.SetClient(client)
				root.SetArgs(append(slices.Clip(args), tc.flag...))
				cmd, err := root.ExecuteC()
				shards := cmd.Flags().Lookup("shards")
				require.NotNil(t, shards)
				t.Cleanup(func() { // The commands are global.
					shards.Changed = false
					require.NoError(t, shards.Value.(pflag.SliceValue).Replace(nil))
				})
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					require.Empty(t, client.requests)
					return
				}
				require.NoError(t, err)
				require.Len(t, client.requests, 1)
				require.ElementsMatch(t, tc.want, client.requests[0])
			})
		}
	}
}
