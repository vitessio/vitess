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

package vttest

import (
	"maps"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo/zk2topo"
)

// TestVtcomboProcessZkFlags checks that vtcombo gets each of vttestserver's
// --topo-zk-auth-file and --topo-zk-tls-* flags that is set when it uses an
// external topology, so that both authenticate as the same identity and dial
// ZooKeeper the same way, and that it gets none of them otherwise.
func TestVtcomboProcessZkFlags(t *testing.T) {
	authFlags := map[string]string{"topo-zk-auth-file": "/path/to/zk-auth"}
	tlsFlags := map[string]string{
		"topo-zk-tls-cert": "/path/to/zk-cert",
		"topo-zk-tls-key":  "/path/to/zk-key",
		"topo-zk-tls-ca":   "/path/to/zk-ca",
	}
	allFlags := maps.Clone(authFlags)
	maps.Copy(allFlags, tlsFlags)
	tests := []struct {
		name          string
		zkFlags       map[string]string
		externalTopo  string
		wantForwarded bool
	}{
		{
			name:          "external topo with auth file",
			zkFlags:       authFlags,
			externalTopo:  "zk2",
			wantForwarded: true,
		},
		{
			name:          "external topo with TLS",
			zkFlags:       tlsFlags,
			externalTopo:  "zk2",
			wantForwarded: true,
		},
		{
			name:          "external topo with auth file and TLS",
			zkFlags:       allFlags,
			externalTopo:  "zk2",
			wantForwarded: true,
		},
		{
			name:          "external topo with only a TLS cert",
			zkFlags:       map[string]string{"topo-zk-tls-cert": "/path/to/zk-cert"},
			externalTopo:  "zk2",
			wantForwarded: true,
		},
		{name: "external topo without zk flags", externalTopo: "zk2"},
		{name: "zk flags without external topo", zkFlags: allFlags},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setZkFlags(t, tt.zkFlags)
			env := &LocalTestEnv{BasePort: 1, TmpPath: t.TempDir()}
			mysqlManager := &Mysqlctl{Directory: env.TmpPath, UID: 1}
			config := &Config{
				ExternalTopoImplementation:      tt.externalTopo,
				ExternalTopoGlobalServerAddress: "localhost:2181",
				ExternalTopoGlobalRoot:          "/vitess/global",
			}

			vt, err := VtcomboProcess(env, config, mysqlManager)
			require.NoError(t, err)

			// Collect every --topo-zk-* flag that vtcombo gets, with the
			// argument after it as its value.
			got := map[string]string{}
			for i, arg := range vt.ExtraArgs {
				if !strings.HasPrefix(arg, "--topo-zk-") {
					continue
				}
				require.Less(t, i+1, len(vt.ExtraArgs), "vtcombo args: %v", vt.ExtraArgs)
				got[strings.TrimPrefix(arg, "--")] = vt.ExtraArgs[i+1]
			}
			want := map[string]string{}
			if tt.wantForwarded {
				want = tt.zkFlags
			}
			assert.Equal(t, want, got, "vtcombo args: %v", vt.ExtraArgs)
		})
	}
}

// setZkFlags sets this process's --topo-zk-auth-file and --topo-zk-tls-*
// flags to the given values, and those not given to "", as vttestserver's
// flag parsing does, until the test ends.
func setZkFlags(t *testing.T, values map[string]string) {
	fs := pflag.NewFlagSet("vtprocess_test", pflag.ContinueOnError)
	zk2topo.RegisterFlags(fs)
	names := []string{"topo-zk-auth-file", "topo-zk-tls-cert", "topo-zk-tls-key", "topo-zk-tls-ca"}
	for name := range values {
		require.Contains(t, names, name)
	}
	for _, name := range names {
		zkFlag := fs.Lookup(name)
		require.NotNil(t, zkFlag, name)
		previous := zkFlag.Value.String()
		require.NoError(t, fs.Set(name, values[name]))
		t.Cleanup(func() {
			assert.NoError(t, fs.Set(name, previous))
		})
	}
}

// TestWaitTerminateAfterPrematureExit verifies that WaitTerminate returns
// promptly when the underlying process has already exited during WaitStart.
//
// Regression test: previously, a premature exit during WaitStart drained the
// exit channel but left vtp.proc non-nil, so WaitTerminate would send SIGTERM
// to a dead pid, time out after 10s, and then block forever on a second read
// from the now-empty exit channel — surfacing as a 10-minute test timeout in
// CI whenever vtcombo failed to start (e.g. transient port collisions).
func TestWaitTerminateAfterPrematureExit(t *testing.T) {
	falsePath, err := exec.LookPath("false")
	if err != nil {
		t.Skipf("`false` command not available: %v", err)
	}

	vtp := &VtProcess{
		Name:        "exits-immediately",
		Binary:      falsePath,
		BindAddress: "127.0.0.1",
		Port:        1,
	}

	startErr := vtp.WaitStart()
	require.ErrorContains(t, startErr, "exited prematurely")

	done := make(chan error, 1)
	go func() {
		done <- vtp.WaitTerminate()
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		require.Fail(t, "WaitTerminate hung after a premature exit during WaitStart")
	}
}
