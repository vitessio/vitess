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

package cluster

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeVtctldClient returns a VtctldClientProcess that runs a shell script in place of
// vtctldclient. The script ignores its arguments.
func fakeVtctldClient(t *testing.T, script string) *VtctldClientProcess {
	binary := filepath.Join(t.TempDir(), "vtctldclient")
	require.NoError(t, os.WriteFile(binary, []byte("#!/bin/sh\n"+script), 0o755))
	return &VtctldClientProcess{Binary: binary, Server: "localhost:0", Quiet: true}
}

func TestExecuteCommandWithOutputContextKillsCommand(t *testing.T) {
	// The script's child keeps the output pipe open after the script is killed.
	client := fakeVtctldClient(t, "echo started\nsleep 30\n")
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	start := time.Now()
	out, err := client.ExecuteCommandWithOutputContext(ctx, "ReverseTraffic")
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.Contains(t, out, "started")
	assert.Less(t, elapsed, 15*time.Second, "the command was not killed when the context timed out")
}

func TestExecuteCommandWithOutputWithoutDeadline(t *testing.T) {
	client := fakeVtctldClient(t, "sleep 1\necho \"done $*\"\n")

	out, err := client.ExecuteCommandWithOutput("Workflow", "show")
	require.NoError(t, err)
	assert.Contains(t, out, "done")
	assert.True(t, strings.HasSuffix(strings.TrimSpace(out), "Workflow show"), "unexpected output: %s", out)
}

func TestExecuteCommandWithOutputContextStopsRetrying(t *testing.T) {
	attempts := filepath.Join(t.TempDir(), "attempts")
	client := fakeVtctldClient(t, "echo x >> "+attempts+"\necho 'Deadlock found when trying to get lock; try restarting transaction'\nexit 1\n")
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := client.ExecuteCommandWithOutputContext(ctx, "Workflow")
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.Less(t, elapsed, 5*time.Second, "the retries did not stop when the context timed out")
	data, err := os.ReadFile(attempts)
	require.NoError(t, err)
	// Without the context, the command is retried 10 times, one second apart.
	assert.LessOrEqual(t, strings.Count(string(data), "x"), 2)
}
