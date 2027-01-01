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
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/z-division/go-zookeeper/zk"

	"vitess.io/vitess/go/testfiles"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/zkctl"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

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

			logs := logtest.Capture(t, slog.LevelInfo)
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

// TestWithRetryDoesNotRetryUnusableAuthFile checks that withRetry returns an
// unusable auth file's error on the first attempt: a retry cannot succeed
// until the file is fixed, and would only add the retry backoff to every topo
// call.
func TestWithRetryDoesNotRetryUnusableAuthFile(t *testing.T) {
	oldAuthFile := authFile
	authFile = filepath.Join(t.TempDir(), "does-not-exist")
	t.Cleanup(func() { authFile = oldAuthFile })

	c := Connect("127.0.0.1:0")
	retriesBefore := zkConnAcquisitionRetry.Get()
	err := c.withRetry(t.Context(), func(conn *zk.Conn) error {
		require.FailNow(t, "withRetry must not run the action without a session")
		return nil
	})
	require.ErrorContains(t, err, "failed to read topo-zk-auth-file")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	assert.Equal(t, retriesBefore, zkConnAcquisitionRetry.Get(), "withRetry must not retry an unusable auth file")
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

	_, _, err := conn.Get(t.Context(), "/")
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
		_, _, err = conn.Get(t.Context(), "/")
		return err == nil
	}, 10*time.Second, 100*time.Millisecond)

	// Check that old connection is closed
	_, _, err = oldConn.Get("/")
	require.ErrorContains(t, err, "zookeeper is closing")

	require.Equal(t, zk.StateDisconnected, oldConn.State(), "Connection is not in disconnected state")
}

// TestDialZkRequiresTLS13 checks that the ZooKeeper client offers only
// TLS 1.3, so that a server limited to TLS 1.2, as ZooKeeper before 3.9 is
// by default, refuses its handshake. The server records the handshake
// result, so no ZooKeeper is needed.
func TestDialZkRequiresTLS13(t *testing.T) {
	root := t.TempDir()
	tlstest.CreateCA(root)
	tlstest.CreateSignedCert(root, tlstest.CA, "01", "server", "localhost")
	tlstest.CreateSignedCert(root, tlstest.CA, "02", "client", "client")
	serverCert, err := tls.LoadX509KeyPair(filepath.Join(root, "server-cert.pem"),
		filepath.Join(root, "server-key.pem"))
	require.NoError(t, err)
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		MinVersion:   tls.VersionTLS12,
		MaxVersion:   tls.VersionTLS12,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	oldCertPath, oldKeyPath, oldCAPath := certPath, keyPath, caPath
	t.Cleanup(func() { certPath, keyPath, caPath = oldCertPath, oldKeyPath, oldCAPath })
	certPath = filepath.Join(root, "client-cert.pem")
	keyPath = filepath.Join(root, "client-key.pem")
	caPath = filepath.Join(root, "ca-cert.pem")

	// The goroutine records the first handshake and exits; closing the
	// listener at cleanup ends a wait for a connection that never came.
	handshakeErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			handshakeErr <- err
			return
		}
		defer conn.Close()
		handshakeErr <- conn.(*tls.Conn).Handshake()
	}()

	// dialZk retries until its context ends, so cancel it once the server
	// has seen a handshake, and wait for it to return.
	ctx, cancel := context.WithCancel(t.Context())
	dialErr := make(chan error, 1)
	go func() {
		_, _, err := dialZk(ctx, listener.Addr().String())
		dialErr <- err
	}()
	select {
	case err := <-handshakeErr:
		// 0x0304 is TLS 1.3, the only version that the client offers.
		require.ErrorContains(t, err, "client offered only unsupported versions: [304]",
			"the server must refuse the handshake, not accept TLS 1.2")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the ZooKeeper client never attempted a TLS handshake")
	}
	cancel()
	select {
	case err := <-dialErr:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "dialZk did not return after its context was canceled")
	}
}
