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

package common

import (
	"context"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"vitess.io/vitess/go/vt/vtctl/vtctldclient"

	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// capturingCompleteClient records the MoveTablesComplete request.
type capturingCompleteClient struct {
	vtctldclient.VtctldClient
	req *vtctldatapb.MoveTablesCompleteRequest
}

func (c *capturingCompleteClient) MoveTablesComplete(ctx context.Context, req *vtctldatapb.MoveTablesCompleteRequest, _ ...grpc.CallOption) (*vtctldatapb.MoveTablesCompleteResponse, error) {
	c.req = req
	return &vtctldatapb.MoveTablesCompleteResponse{}, nil
}

// TestCommandCompletePassesShards confirms that complete sends --shards, so that
// the server can refuse a list that leaves out some of the workflow's shards.
func TestCommandCompletePassesShards(t *testing.T) {
	oldClient, oldCtx, oldFormat := client, commandCtx, BaseOptions.Format
	t.Cleanup(func() {
		client, commandCtx, BaseOptions.Format = oldClient, oldCtx, oldFormat
		CompleteOptions.Shards = nil
	})
	fake := &capturingCompleteClient{}
	SetClient(fake)
	SetCommandCtx(t.Context())
	BaseOptions.Format = "text"

	cmd := &cobra.Command{Use: "complete"}
	AddCleanupShardsFlag(cmd, &CompleteOptions.Shards)
	require.NoError(t, cmd.ParseFlags([]string{"--shards=-80,80-"}))
	require.NoError(t, commandComplete(cmd, nil))

	require.NotNil(t, fake.req)
	require.Equal(t, []string{"-80", "80-"}, fake.req.Shards)
}
