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

package zk2topo

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/z-division/go-zookeeper/zk"

	"vitess.io/vitess/go/testfiles"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/zkctl"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// testLogs collects the JSON records logged through go/vt/log. Writes are
// serialized, as the code under test can log from its own goroutines.
type testLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// captureLogs logs JSON records at the info level and above to a testLogs for
// the rest of the test. It replaces the process-wide logger, so it can't be
// used in parallel tests.
func captureLogs(t *testing.T) *testLogs {
	t.Helper()
	l := &testLogs{}
	handler := slog.NewJSONHandler(l, &slog.HandlerOptions{Level: slog.LevelInfo})
	saved := log.SwapLogger(slog.New(handler))
	t.Cleanup(func() { log.SwapLogger(saved) })
	return l
}

func (l *testLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// String returns the records logged so far, one JSON object per line.
func (l *testLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// Record returns the single record logged so far with msg.
func (l *testLogs) Record(t *testing.T, msg string) map[string]any {
	t.Helper()
	var found []map[string]any
	dec := json.NewDecoder(strings.NewReader(l.String()))
	for dec.More() {
		var record map[string]any
		require.NoError(t, dec.Decode(&record))
		if record["msg"] == msg {
			found = append(found, record)
		}
	}
	require.Len(t, found, 1, "expected a single %q log record", msg)
	return found[0]
}

// getConnWithUnusableAuthFile calls getConn on a ZkConn whose address is a
// listener that never answers, and checks that it fails without dialing and
// caches no session. It returns getConn's error.
func getConnWithUnusableAuthFile(t *testing.T) error {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })
	c := Connect(listener.Addr().String())

	_, getConnErr := c.getConn(t.Context())
	require.Error(t, getConnErr)
	c.mu.Lock()
	cached := c.conn != nil
	c.mu.Unlock()
	assert.False(t, cached, "getConn must not cache a session with an unusable auth file")

	// dialZk returns once the TCP connection is up, so a dial would have
	// left a connection to accept by the time getConn returned. The
	// deadline only bounds the wait for nothing to arrive, so a short one
	// cannot flake.
	require.NoError(t, listener.SetDeadline(time.Now().Add(100*time.Millisecond)))
	conn, err := listener.Accept()
	if err == nil {
		require.NoError(t, conn.Close())
		require.FailNow(t, "getConn must not dial with an unusable auth file")
	}
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	return getConnErr
}

// TestGetConnFailsOnMalformedAuthFile checks that each kind of malformed auth
// file fails getConn before it dials, with FAILED_PRECONDITION, and that
// neither the error nor the logs contain the file's contents.
func TestGetConnFailsOnMalformedAuthFile(t *testing.T) {
	const (
		formatHint = "expected format <scheme>:<auth>"
		digestHint = "expected format digest:<user>:<password> with a non-empty user and password"
	)
	tests := []struct {
		name     string
		contents string
		hint     string
	}{
		{name: "no scheme", contents: "digest user/secret-sentinel\n", hint: formatHint},
		{name: "digest without credential", contents: "digest:\n", hint: digestHint},
		{name: "digest without password", contents: "digest:secret-sentinel\n", hint: digestHint},
		{name: "digest with empty password", contents: "digest:secret-sentinel:\n", hint: digestHint},
		// The CR of a CRLF line ending is not a password.
		{name: "digest with CRLF and empty password", contents: "digest:secret-sentinel:\r\n", hint: digestHint},
		{name: "digest with empty user", contents: "digest::secret-sentinel\n", hint: digestHint},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setAuthFile(t, tt.contents)
			// If readAuthFile let the file through, getConn would dial a
			// listener that never answers and block, so fail fast instead.
			_, _, readErr := readAuthFile()
			require.Error(t, readErr, "readAuthFile must reject %q", tt.contents)

			logs := captureLogs(t)
			err := getConnWithUnusableAuthFile(t)
			require.ErrorContains(t, err, tt.hint)
			assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
			assert.NotContains(t, err.Error(), "secret-sentinel")

			record := logs.Record(t, "failed to parse topo-zk-auth-file contents, "+tt.hint)
			assert.Equal(t, "ERROR", record["level"])
			assert.Equal(t, authFile, record["path"])
			assert.NotContains(t, logs.String(), "secret-sentinel")
		})
	}
}

func TestGetConnFailsOnUnreadableAuthFile(t *testing.T) {
	oldAuthFile := authFile
	authFile = filepath.Join(t.TempDir(), "does-not-exist")
	t.Cleanup(func() { authFile = oldAuthFile })

	// A configured but unusable auth file must fail getConn before it
	// opens a session.
	err := getConnWithUnusableAuthFile(t)
	require.ErrorContains(t, err, "failed to read topo-zk-auth-file")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
}

// TestReadAuthFile checks the scheme and credential that readAuthFile returns
// when no auth file is set, and for well-formed files: trailing line endings,
// CRLF included, are dropped, so the identity matches
// `addauth digest <user>:<password>` in zkCli.sh, and the credential keeps
// any colons in the password.
func TestReadAuthFile(t *testing.T) {
	oldAuthFile := authFile
	t.Cleanup(func() { authFile = oldAuthFile })

	t.Run("not configured", func(t *testing.T) {
		authFile = ""
		scheme, auth, err := readAuthFile()
		require.NoError(t, err)
		assert.Empty(t, scheme)
		assert.Empty(t, auth)
		require.NoError(t, maybeAddAuth(nil, scheme, auth))
	})

	tests := []struct {
		name     string
		contents string
		scheme   string
		auth     string
	}{
		{name: "digest", contents: "digest:user:pass", scheme: "digest", auth: "user:pass"},
		{name: "digest with LF", contents: "digest:user:pass\n", scheme: "digest", auth: "user:pass"},
		{name: "digest with CRLF and colons in password", contents: "digest:user:pa:ss\r\n", scheme: "digest", auth: "user:pa:ss"},
		{name: "other scheme", contents: "other:credential\r\n", scheme: "other", auth: "credential"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setAuthFile(t, tt.contents)

			scheme, auth, err := readAuthFile()
			require.NoError(t, err)
			assert.Equal(t, tt.scheme, scheme)
			assert.Equal(t, tt.auth, string(auth))
		})
	}
}

func TestACL(t *testing.T) {
	oldAuthFile := authFile
	t.Cleanup(func() { authFile = oldAuthFile })

	perms := []int32{PermFile, PermDirectory, zk.PermAdmin | zk.PermDelete | zk.PermRead}

	t.Run("no auth file", func(t *testing.T) {
		authFile = ""
		for _, p := range perms {
			assert.Equal(t, zk.WorldACL(p), ACL(p))
		}
	})

	t.Run("auth file", func(t *testing.T) {
		authFile = filepath.Join(t.TempDir(), "auth")
		for _, p := range perms {
			aclv := ACL(p)
			require.Len(t, aclv, 1)
			assert.Equal(t, zk.AuthACL(p), aclv)
			for _, acl := range aclv {
				assert.NotEqual(t, "world", acl.Scheme, "znode ACL must not grant access to world when auth is configured")
			}
		}
	})
}

func TestZkConnClosedOnDisconnect(t *testing.T) {
	if testing.Short() || os.Getenv("CI") == "true" {
		t.Skip("skipping integration test in short mode and in CI (it's too flaky).")
	}

	zkd, serverAddr := zkctl.StartLocalZk(testfiles.GoVtTopoZk2topoZkID, testfiles.GoVtTopoZk2topoPort)
	defer func() {
		var lastErr error
		for range 3 {
			if lastErr = zkd.Teardown(); lastErr == nil {
				return
			}
			time.Sleep(1 * time.Second)
		}
		if lastErr != nil {
			t.Logf("zkd.Teardown failed after retries: %v", lastErr)
		}
	}()

	conn := Connect(serverAddr)
	defer conn.Close()

	_, _, err := conn.Get(context.Background(), "/")
	require.NoError(t, err, "Get() failed")

	require.True(t, conn.conn.State().IsConnected(), "Connection not connected")

	oldConn := conn.conn

	// force a disconnect
	err = zkd.Shutdown()
	require.NoError(t, err)
	err = zkd.Start()
	require.NoError(t, err)

	// do another get to trigger a new connection
	require.Eventually(t, func() bool {
		_, _, err = conn.Get(context.Background(), "/")
		return err == nil
	}, 10*time.Second, 100*time.Millisecond)

	// Check that old connection is closed
	_, _, err = oldConn.Get("/")
	require.ErrorContains(t, err, "zookeeper is closing")

	require.Equal(t, zk.StateDisconnected, oldConn.State(), "Connection is not in disconnected state")
}
