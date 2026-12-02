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

package command_test

import (
	"context"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/cmd/vtctldclient/command"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/vtctl/localvtctldclient"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtctlservicepb "vitess.io/vitess/go/vt/proto/vtctlservice"
)

type recordingBufferPoolServer struct {
	vtctlservicepb.UnimplementedVtctldServer

	loads    []*vtctldatapb.LoadBufferPoolPagesFromPrimaryRequest
	restarts []*vtctldatapb.RestartWithBufferPoolPrewarmRequest
	statuses []*vtctldatapb.GetBufferPoolPageLoadStatusRequest
}

func (s *recordingBufferPoolServer) LoadBufferPoolPagesFromPrimary(_ context.Context, req *vtctldatapb.LoadBufferPoolPagesFromPrimaryRequest) (*vtctldatapb.LoadBufferPoolPagesFromPrimaryResponse, error) {
	s.loads = append(s.loads, req)
	return &vtctldatapb.LoadBufferPoolPagesFromPrimaryResponse{}, nil
}

func (s *recordingBufferPoolServer) RestartWithBufferPoolPrewarm(_ context.Context, req *vtctldatapb.RestartWithBufferPoolPrewarmRequest) (*vtctldatapb.RestartWithBufferPoolPrewarmResponse, error) {
	s.restarts = append(s.restarts, req)
	return &vtctldatapb.RestartWithBufferPoolPrewarmResponse{}, nil
}

func (s *recordingBufferPoolServer) GetBufferPoolPageLoadStatus(_ context.Context, req *vtctldatapb.GetBufferPoolPageLoadStatusRequest) (*vtctldatapb.GetBufferPoolPageLoadStatusResponse, error) {
	s.statuses = append(s.statuses, req)
	return &vtctldatapb.GetBufferPoolPageLoadStatusResponse{
		Status: &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{},
	}, nil
}

func resetBufferPoolFlags(t *testing.T, cmds ...*cobra.Command) {
	t.Helper()

	for _, cmd := range cmds {
		for _, name := range []string{"mysql-shutdown-timeout", "load-timeout"} {
			flag := cmd.Flags().Lookup(name)
			require.NotNil(t, flag)
			require.NoError(t, flag.Value.Set(flag.DefValue))
			flag.Changed = false
		}
	}
}

// TestBufferPoolCommands checks that the timeout flags reach the requests, that an unset, zero or
// negative timeout stays unset so that the tablet uses its default, and that the alias reaches
// each request.
func TestBufferPoolCommands(t *testing.T) {
	resetAll := func() {
		resetBufferPoolFlags(t, command.LoadBufferPoolPagesFromPrimary,
			command.RestartWithBufferPoolPrewarm)
	}
	originalProtocol := command.VtctldClientProtocol
	resetAll()
	command.VtctldClientProtocol = "local"
	t.Cleanup(func() {
		command.Root.SetArgs(nil)
		command.VtctldClientProtocol = originalProtocol
		resetAll()
	})

	server := &recordingBufferPoolServer{}
	localvtctldclient.SetServer(server)

	run := func(args ...string) {
		t.Helper()
		command.Root.SetArgs(args)
		require.NoError(t, command.Root.Execute())
	}

	run("LoadBufferPoolPagesFromPrimary",
		"--mysql-shutdown-timeout", "30s", "--load-timeout", "2h", "zone1-0000000100")
	run("RestartWithBufferPoolPrewarm",
		"--mysql-shutdown-timeout", "45s", "--load-timeout", "3h", "zone1-0000000101")
	run("GetBufferPoolPageLoadStatus", "zone1-0000000102")

	require.Len(t, server.loads, 1)
	assert.Equal(t, uint32(100), server.loads[0].TabletAlias.Uid)
	assert.Equal(t, protoutil.DurationToProto(30*time.Second), server.loads[0].MysqlShutdownTimeout)
	assert.Equal(t, protoutil.DurationToProto(2*time.Hour), server.loads[0].LoadTimeout)

	require.Len(t, server.restarts, 1)
	assert.Equal(t, uint32(101), server.restarts[0].TabletAlias.Uid)
	assert.Equal(t, protoutil.DurationToProto(45*time.Second), server.restarts[0].MysqlShutdownTimeout)
	assert.Equal(t, protoutil.DurationToProto(3*time.Hour), server.restarts[0].LoadTimeout)

	require.Len(t, server.statuses, 1)
	assert.Equal(t, uint32(102), server.statuses[0].TabletAlias.Uid)

	// No flags, then explicit zeros: both leave the fields unset.
	resetAll()
	run("LoadBufferPoolPagesFromPrimary", "zone1-0000000100")
	run("RestartWithBufferPoolPrewarm",
		"--mysql-shutdown-timeout", "0", "--load-timeout", "0", "zone1-0000000101")

	require.Len(t, server.loads, 2)
	assert.Nil(t, server.loads[1].MysqlShutdownTimeout)
	assert.Nil(t, server.loads[1].LoadTimeout)
	require.Len(t, server.restarts, 2)
	assert.Nil(t, server.restarts[1].MysqlShutdownTimeout)
	assert.Nil(t, server.restarts[1].LoadTimeout)

	// A negative timeout is also left unset.
	resetAll()
	run("LoadBufferPoolPagesFromPrimary",
		"--mysql-shutdown-timeout=-1s", "--load-timeout=-1s", "zone1-0000000100")
	require.Len(t, server.loads, 3)
	assert.Nil(t, server.loads[2].MysqlShutdownTimeout)
	assert.Nil(t, server.loads[2].LoadTimeout)

	// A bad alias fails before any request is sent.
	resetAll()
	for _, name := range []string{
		"LoadBufferPoolPagesFromPrimary", "RestartWithBufferPoolPrewarm", "GetBufferPoolPageLoadStatus",
	} {
		command.Root.SetArgs([]string{name, "not-an-alias"})
		require.Error(t, command.Root.Execute(), name)
	}
	assert.Len(t, server.loads, 3)
	assert.Len(t, server.restarts, 2)
	assert.Len(t, server.statuses, 1)
}
