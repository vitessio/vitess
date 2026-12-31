/*
Copyright 2019 The Vitess Authors.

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

package etcd2topo

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/testfiles"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/log/logtest"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/test"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// startEtcd starts an etcd subprocess, and waits for it to be ready.
func startEtcd(t *testing.T, clientPort, peerPort int) (string, *exec.Cmd) {
	// Create a temporary directory.
	dataDir := t.TempDir()

	name := "vitess_unit_test"
	clientAddr := fmt.Sprintf("http://localhost:%v", clientPort)
	peerAddr := fmt.Sprintf("http://localhost:%v", peerPort)
	initialCluster := fmt.Sprintf("%v=%v", name, peerAddr)

	cmd := exec.Command("etcd",
		"-name", name,
		"-advertise-client-urls", clientAddr,
		"-initial-advertise-peer-urls", peerAddr,
		"-listen-client-urls", clientAddr,
		"-listen-peer-urls", peerAddr,
		"-initial-cluster", initialCluster,
		"-data-dir", dataDir)
	err := cmd.Start()
	require.NoError(t, err)

	// Create a client to connect to the created etcd.
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{clientAddr},
		DialTimeout: 5 * time.Second,
	})
	require.NoErrorf(t, err, "newCellClient(%v) failed", clientAddr)
	defer cli.Close()

	// Wait until we can list "/", or timeout.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	start := time.Now()
	for {
		if _, err := cli.Get(ctx, "/"); err == nil {
			break
		}
		if time.Since(start) > 10*time.Second {
			require.FailNow(t, "Failed to start etcd daemon in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Cleanup(func() {
		// log error
		if err := cmd.Process.Kill(); err != nil {
			log.Error(fmt.Sprintf("cmd.Process.Kill() failed : %v", err))
		}
		// log error
		if err := cmd.Wait(); err != nil {
			log.Error(fmt.Sprintf("cmd.wait() failed : %v", err))
		}
	})

	return clientAddr, cmd
}

// startEtcdWithTLS starts an etcd subprocess with TLS setup, and waits for it to be ready.
func startEtcdWithTLS(t *testing.T) (string, *tlstest.ClientServerKeyPairs) {
	// Create a temporary directory.
	dataDir := t.TempDir()

	name := "vitess_unit_test"
	clientAddr := fmt.Sprintf("https://localhost:%v", testfiles.GoVtTopoEtcd2topoTLSPort)
	peerAddr := fmt.Sprintf("https://localhost:%v", testfiles.GoVtTopoEtcd2topoTLSPeerPort)
	initialCluster := fmt.Sprintf("%v=%v", name, peerAddr)

	certs := tlstest.CreateClientServerCertPairs(dataDir)

	cmd := exec.Command("etcd",
		"-name", name,
		"-advertise-client-urls", clientAddr,
		"-initial-advertise-peer-urls", peerAddr,
		"-listen-client-urls", clientAddr,
		"-listen-peer-urls", peerAddr,
		"-initial-cluster", initialCluster,
		"-cert-file", certs.ServerCert,
		"-key-file", certs.ServerKey,
		"-trusted-ca-file", certs.ClientCA,
		"-peer-trusted-ca-file", certs.ClientCA,
		"-peer-cert-file", certs.ServerCert,
		"-peer-key-file", certs.ServerKey,
		"-client-cert-auth",
		"-data-dir", dataDir)

	cmd.Stderr = os.Stderr
	cmd.Stdout = os.Stdout
	err := cmd.Start()
	require.NoError(t, err)

	tlsConfig, err := newTLSConfig(clientAddr, certs.ClientCert, certs.ClientKey, certs.ServerCA)
	require.NoError(t, err)
	require.Equal(t, uint16(tls.VersionTLS13), tlsConfig.MinVersion)

	var cli *clientv3.Client
	// Create client
	start := time.Now()
	for {
		// Create a client to connect to the created etcd.
		cli, err = clientv3.New(clientv3.Config{
			Endpoints:   []string{clientAddr},
			TLS:         tlsConfig,
			DialTimeout: 5 * time.Second,
		})
		if err == nil {
			break
		}
		t.Logf("error establishing client for etcd tls test: %v", err)
		if time.Since(start) > 60*time.Second {
			require.FailNow(t, "failed to start client for etcd tls test in time")
		}
		time.Sleep(100 * time.Millisecond)
	}
	defer cli.Close()

	// Wait until we can list "/", or timeout.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	start = time.Now()
	for {
		if _, err := cli.Get(ctx, "/"); err == nil {
			break
		}
		if time.Since(start) > 60*time.Second {
			require.FailNow(t, "failed to start etcd daemon in time")
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Cleanup(func() {
		// log error
		if err := cmd.Process.Kill(); err != nil {
			log.Error(fmt.Sprintf("cmd.Process.Kill() failed : %v", err))
		}
		// log error
		if err := cmd.Wait(); err != nil {
			log.Error(fmt.Sprintf("cmd.wait() failed : %v", err))
		}
	})

	return clientAddr, &certs
}

// TestNewServerAgainstUnreachableEtcd ensures a topo server cannot be
// constructed against an etcd address nobody is listening on: the error must
// surface at construction time, so a misconfigured or unreachable topo
// address is reported at startup rather than as timeouts on later topo
// operations.
func TestNewServerAgainstUnreachableEtcd(t *testing.T) {
	// Reserve a port and close the listener again, so nothing is listening
	// at the address.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	require.NoError(t, listener.Close())

	s, err := NewServer("http://"+addr, "/vitess")
	if s != nil {
		s.Close()
	}
	require.Error(t, err, "NewServer should fail when no etcd is reachable at the given address")
}

// TestRevokeLeaseLogsFailure revokes a lease at an etcd address nobody is
// listening on.
func TestRevokeLeaseLogsFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	require.NoError(t, listener.Close())

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{"http://" + addr}})
	require.NoError(t, err)
	defer cli.Close()

	oldTimeout := topo.RemoteOperationTimeout
	topo.RemoteOperationTimeout = 100 * time.Millisecond
	t.Cleanup(func() { topo.RemoteOperationTimeout = oldTimeout })

	logs := logtest.Capture(t, slog.LevelInfo)
	revokeLease(t.Context(), cli, 42, "/vitess/locks/42")

	record := logs.Record(t, "Revoke failed, may have left the key behind")
	assert.Equal(t, "WARN", record["level"])
	assert.EqualValues(t, 42, record["lease_id"])
	assert.Equal(t, "/vitess/locks/42", record["path"])
	assert.NotEmpty(t, record["error"])
}

// TestConvertLostConnection checks that a lost connection is reported as a
// timeout, with what is wrong with the connection.
func TestConvertLostConnection(t *testing.T) {
	err := convertError(status.Error(codes.Unavailable, "connection refused"), "/vitess/key")
	require.True(t, topo.IsErrType(err, topo.Timeout), "unexpected error: %v", err)
	require.EqualError(t, err, "deadline exceeded: /vitess/key: connection refused")
}

func TestEtcd2TLS(t *testing.T) {
	// Start a single etcd in the background.
	clientAddr, certs := startEtcdWithTLS(t)

	testIndex := 0
	testRoot := fmt.Sprintf("/test-%v", testIndex)

	// Without a client certificate, an endpoint whose scheme makes the etcd
	// client use TLS still gets the TLS 1.3 minimum, and a bare or http://
	// endpoint gets no TLS config.
	tlsEndpoints := []string{
		"https://localhost:2379", "HTTPS://localhost:2379", "unixs:///tmp/etcd.sock",
	}
	for _, endpoint := range tlsEndpoints {
		tlsConfig, err := newTLSConfig(endpoint, "", "", "")
		require.NoError(t, err)
		require.NotNil(t, tlsConfig, endpoint)
		require.Equal(t, uint16(tls.VersionTLS13), tlsConfig.MinVersion, endpoint)
	}
	for _, endpoint := range []string{"localhost:2379", "http://localhost:2379"} {
		tlsConfig, err := newTLSConfig(endpoint, "", "", "")
		require.NoError(t, err)
		require.Nil(t, tlsConfig, endpoint)
	}

	// Create the server on the new root.
	server, err := NewServerWithOpts(clientAddr, testRoot, certs.ClientCert, certs.ClientKey, certs.ServerCA)
	require.NoError(t, err)
	defer server.Close()

	testCtx := t.Context()
	testKey := "testkey"
	testVal := "testval"
	_, err = server.Create(testCtx, testKey, []byte(testVal))
	require.NoError(t, err)
	val, _, err := server.Get(testCtx, testKey)
	require.NoError(t, err)
	require.Equalf(t, testVal, string(val), "Value returned doesn't match %s, err: %v", testVal, err)
}

func TestEtcd2Topo(t *testing.T) {
	// Start a single etcd in the background.
	clientAddr, _ := startEtcd(t, testfiles.GoVtTopoEtcd2topoPort, testfiles.GoVtTopoEtcd2topoPeerPort)

	testIndex := 0
	newServer := func() *topo.Server {
		// Each test will use its own sub-directories.
		testRoot := fmt.Sprintf("/test-%v", testIndex)
		testIndex++

		// Create the server on the new root.
		ts, err := topo.OpenServer("etcd2", clientAddr, path.Join(testRoot, topo.GlobalCell))
		require.NoError(t, err)

		// Create the CellInfo.
		if err := ts.CreateCellInfo(t.Context(), test.LocalCellName, &topodatapb.CellInfo{
			ServerAddress: clientAddr,
			Root:          path.Join(testRoot, test.LocalCellName),
		}); err != nil {
			require.NoError(t, err)
		}

		return ts
	}

	// Run the TopoServerTestSuite tests.
	ctx := t.Context()
	test.TopoServerTestSuite(t, ctx, func() *topo.Server {
		return newServer()
	}, []string{})

	// Run etcd-specific tests.
	ts := newServer()
	testKeyspaceLock(t, ts)
	ts.Close()
}

// TestEtcd2TopoGetTabletsPartialResults confirms that GetTablets handles partial results
// correctly when etcd2 is used along with the normal vtctldclient <-> vtctld client/server
// path.
func TestEtcd2TopoGetTabletsPartialResults(t *testing.T) {
	ctx := t.Context()
	cells := []string{"cell1", "cell2"}
	root := "/vitess"
	// Start three etcd instances in the background. One will serve the global topo data
	// while the other two will serve the cell topo data.
	globalClientAddr, _ := startEtcd(t, testfiles.GoVtTopoEtcd2topoPort, testfiles.GoVtTopoEtcd2topoPeerPort)
	cellPorts := [...]struct {
		client, peer int
	}{
		{testfiles.GoVtTopoEtcd2topoCell1Port, testfiles.GoVtTopoEtcd2topoCell1PeerPort},
		{testfiles.GoVtTopoEtcd2topoCell2Port, testfiles.GoVtTopoEtcd2topoCell2PeerPort},
	}
	require.Len(t, cellPorts, len(cells))
	cellClientAddrs := make([]string, len(cells))
	cellClientCmds := make([]*exec.Cmd, len(cells))
	cellTSs := make([]*topo.Server, len(cells))
	for i := range cells {
		addr, cmd := startEtcd(t, cellPorts[i].client, cellPorts[i].peer)
		cellClientAddrs[i] = addr
		cellClientCmds[i] = cmd
	}

	// Setup the global topo server.
	globalTS, err := topo.OpenServer("etcd2", globalClientAddr, path.Join(root, topo.GlobalCell))
	require.NoError(t, err, "OpenServer() failed for global topo server: %v", err)

	// Setup the cell topo servers.
	for i, cell := range cells {
		cellTSs[i], err = topo.OpenServer("etcd2", cellClientAddrs[i], path.Join(root, topo.GlobalCell))
		require.NoError(t, err, "OpenServer() failed for cell %s topo server: %v", cell, err)
	}

	// Create the CellInfo and Tablet records/keys.
	for i, cell := range cells {
		err = globalTS.CreateCellInfo(ctx, cell, &topodatapb.CellInfo{
			ServerAddress: cellClientAddrs[i],
			Root:          path.Join(root, cell),
		})
		require.NoError(t, err, "CreateCellInfo() failed in global cell for cell %s: %v", cell, err)
		ta := &topodatapb.TabletAlias{
			Cell: cell,
			Uid:  uint32(100 + i),
		}
		err = globalTS.CreateTablet(ctx, &topodatapb.Tablet{Alias: ta})
		require.NoError(t, err, "CreateTablet() failed in cell %s: %v", cell, err)
	}

	// This returns stdout and stderr lines as a slice of strings along with the command error.
	getTablets := func(strict bool) ([]string, []string, error) {
		cmd := exec.Command("vtctldclient", "--server", "internal", "--topo-implementation", "etcd2", "--topo-global-server-address", globalClientAddr, "GetTablets", fmt.Sprintf("--strict=%t", strict))
		var stdout, stderr strings.Builder
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		// Trim any leading and trailing newlines so we don't have an empty string at
		// either end of the slices which throws off the logical number of lines produced.
		var stdoutLines, stderrLines []string
		if stdout.Len() > 0 { // Otherwise we'll have a 1 element slice with an empty string
			stdoutLines = strings.Split(strings.Trim(stdout.String(), "\n"), "\n")
		}
		if stderr.Len() > 0 { // Otherwise we'll have a 1 element slice with an empty string
			stderrLines = strings.Split(strings.Trim(stderr.String(), "\n"), "\n")
		}
		return stdoutLines, stderrLines, err
	}

	// Execute the vtctldclient command.
	stdout, stderr, err := getTablets(false)
	require.NoError(t, err, "Unexpected error: %v, output: %s", err, strings.Join(stdout, "\n"))
	// We get each of the single tablets in each cell.
	require.Len(t, stdout, len(cells))
	// Filter out gRPC transport warnings emitted by the etcd v3.6 client
	// during connection establishment.
	stderr = slices.DeleteFunc(stderr, func(line string) bool {
		return strings.Contains(line, "grpc: addrConn.createTransport failed to connect")
	})

	// And no error message.
	require.Empty(t, stderr, "Unexpected error message: %s", strings.Join(stderr, "\n"))

	// Stop the last cell topo server.
	cmd := cellClientCmds[len(cells)-1]
	require.NotNil(t, cmd)
	err = cmd.Process.Kill()
	require.NoError(t, err)
	_ = cmd.Wait()

	// Execute the vtctldclient command to get partial results.
	stdout, stderr, err = getTablets(false)
	require.NoError(t, err, "Unexpected error: %v, output: %s", err, strings.Join(stdout, "\n"))
	// We get partial results, missing the tablet from the last cell.
	require.Len(t, stdout, len(cells)-1, "Unexpected output: %s", strings.Join(stdout, "\n"))
	// We get an error message for the cell that was unreachable.
	require.NotEmpty(t, stderr, "Unexpected error message: %s", strings.Join(stderr, "\n"))

	// Execute the vtctldclient command with strict enabled.
	_, stderr, err = getTablets(true)
	require.Error(t, err) // We get an error
	// We still get an error message printed to the console for the cell that was unreachable.
	require.NotEmpty(t, stderr, "Unexpected error message: %s", strings.Join(stderr, "\n"))

	globalTS.Close()
	for _, cellTS := range cellTSs {
		cellTS.Close()
	}
}

// TestEtcd2TopoServerClosed tests that operations on a closed server return
// appropriate errors instead of panicking due to nil pointer dereference.
func TestEtcd2TopoServerClosed(t *testing.T) {
	// Start a single etcd in the background.
	clientAddr, _ := startEtcd(t, testfiles.GoVtTopoEtcd2topoPort, testfiles.GoVtTopoEtcd2topoPeerPort)

	testRoot := "/test-closed"

	// Create the server on the new root.
	ts, err := topo.OpenServer("etcd2", clientAddr, path.Join(testRoot, topo.GlobalCell))
	require.NoError(t, err, "OpenServer() failed: %v", err)

	// Create the CellInfo first.
	ctx := t.Context()
	err = ts.CreateCellInfo(ctx, "test_cell", &topodatapb.CellInfo{
		ServerAddress: clientAddr,
		Root:          path.Join(testRoot, "test_cell"),
	})
	require.NoError(t, err, "CreateCellInfo() failed: %v", err)

	// Get the connection for the cell
	conn, err := ts.ConnForCell(ctx, "test_cell")
	require.NoError(t, err, "ConnForCell() failed: %v", err)

	// Test that operations work before closing
	testPath := "test_key"
	testContents := []byte("test_value")

	_, err = conn.Create(ctx, testPath, testContents)
	require.NoError(t, err, "Create() before close should succeed")

	// Close the connection
	ts.Close()

	// Test that operations return appropriate errors after closing
	_, err = conn.Create(ctx, "another_key", testContents)
	require.Error(t, err, "Create() after close should fail")
	require.True(t, topo.IsErrType(err, topo.Interrupted), "Error should be topo.Interrupted, got: %v", err)

	_, _, err = conn.Get(ctx, testPath)
	require.Error(t, err, "Get() after close should fail")
	require.True(t, topo.IsErrType(err, topo.Interrupted), "Error should be topo.Interrupted, got: %v", err)

	_, err = conn.GetVersion(ctx, testPath, 1)
	require.Error(t, err, "GetVersion() after close should fail")
	require.True(t, topo.IsErrType(err, topo.Interrupted), "Error should be topo.Interrupted, got: %v", err)

	err = conn.Delete(ctx, testPath, nil)
	require.Error(t, err, "Delete() after close should fail")
	require.True(t, topo.IsErrType(err, topo.Interrupted), "Error should be topo.Interrupted, got: %v", err)

	_, err = conn.List(ctx, "/")
	require.Error(t, err, "List() after close should fail")
	require.True(t, topo.IsErrType(err, topo.Interrupted), "Error should be topo.Interrupted, got: %v", err)

	_, err = conn.Update(ctx, testPath, testContents, nil)
	require.Error(t, err, "Update() after close should fail")
	require.True(t, topo.IsErrType(err, topo.Interrupted), "Error should be topo.Interrupted, got: %v", err)

	// Test watch operations after close
	_, _, err = conn.Watch(ctx, testPath)
	require.Error(t, err, "Watch() after close should fail")
	require.True(t, topo.IsErrType(err, topo.Interrupted), "Error should be topo.Interrupted, got: %v", err)

	_, _, err = conn.WatchRecursive(ctx, "/")
	require.Error(t, err, "WatchRecursive() after close should fail")
	require.True(t, topo.IsErrType(err, topo.Interrupted), "Error should be topo.Interrupted, got: %v", err)
}

// leaselessKV clears the lease from Get responses. With keysOnly set, it
// only does so for keys-only reads, as etcd 3.7+ servers do.
type leaselessKV struct {
	clientv3.KV
	keysOnly bool
}

func (kv leaselessKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	resp, err := kv.KV.Get(ctx, key, opts...)
	if err == nil && (!kv.keysOnly || clientv3.OpGet(key, opts...).IsKeysOnly()) {
		for _, item := range resp.Kvs {
			item.Lease = 0
		}
	}
	return resp, err
}

// newLeaselessServer starts etcd and returns a Server whose reads go through
// leaselessKV, with a held lock on the "ks" directory.
func newLeaselessServer(t *testing.T, root string, keysOnly bool) *Server {
	clientAddr, _ := startEtcd(t, testfiles.GoVtTopoEtcd2topoPort, testfiles.GoVtTopoEtcd2topoPeerPort)

	s, err := NewServer(clientAddr, root)
	require.NoError(t, err)
	t.Cleanup(s.Close)
	s.cli.KV = leaselessKV{KV: s.cli.KV, keysOnly: keysOnly}

	ctx := t.Context()
	_, err = s.Create(ctx, "ks/Keyspace", []byte{})
	require.NoError(t, err)

	lock, err := s.Lock(ctx, "ks", "holder")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Unlock(context.Background()) })
	return s
}

// TestEtcd2TopoListErrors checks that List reports the etcd client's errors as
// topo errors, as Get and ListDir do, so that callers can match on the topo
// error type.
func TestEtcd2TopoListErrors(t *testing.T) {
	clientAddr, _ := startEtcd(t, testfiles.GoVtTopoEtcd2topoPort, testfiles.GoVtTopoEtcd2topoPeerPort)

	// Use the etcd2topo connection directly: the topo.Server layer
	// (StatsConn) returns a done context's own error before it reaches
	// the backend, which is not what this test is about.
	conn, err := NewServer(clientAddr, "/test-list-errors")
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	ctx := t.Context()
	_, err = conn.Create(ctx, "dir/key", []byte("value"))
	require.NoError(t, err)

	t.Run("cancelled context", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := conn.List(cancelled, "dir")
		require.Error(t, err)
		assert.True(t, topo.IsErrType(err, topo.Interrupted), "expected topo.Interrupted, got %v", err)
	})

	t.Run("expired deadline", func(t *testing.T) {
		expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
		t.Cleanup(cancel)
		_, err := conn.List(expired, "dir")
		require.Error(t, err)
		assert.True(t, topo.IsErrType(err, topo.Timeout), "expected topo.Timeout, got %v", err)
	})

	t.Run("missing prefix", func(t *testing.T) {
		_, err := conn.List(ctx, "missing")
		require.Error(t, err)
		assert.True(t, topo.IsErrType(err, topo.NoNode), "expected topo.NoNode, got %v", err)
	})

	// The etcd server's own errors, which a real etcd doesn't return on demand.
	conn.cli.KV = failingKV{KV: conn.cli.KV, errs: map[string]error{
		"/test-list-errors/too-many-requests": rpctypes.ErrTooManyRequests,
		"/test-list-errors/no-leader":         rpctypes.ErrNoLeader,
	}}

	t.Run("resource exhausted", func(t *testing.T) {
		_, err := conn.List(ctx, "too-many-requests")
		require.Error(t, err)
		assert.True(t, topo.IsErrType(err, topo.ResourceExhausted), "expected topo.ResourceExhausted, got %v", err)
	})

	t.Run("unavailable", func(t *testing.T) {
		_, err := conn.List(ctx, "no-leader")
		require.Error(t, err)
		assert.True(t, topo.IsErrType(err, topo.Timeout), "expected topo.Timeout, got %v", err)
	})
}

// failingKV fails the Get of each key in errs with that key's error.
type failingKV struct {
	clientv3.KV
	errs map[string]error
}

func (kv failingKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if err, ok := kv.errs[key]; ok {
		return nil, err
	}
	return kv.KV.Get(ctx, key, opts...)
}

// TestEtcd2TopoListDirEphemeralWithoutKeysOnlyLeases checks that a full
// ListDir reports a held lock as ephemeral when keys-only reads return no
// lease, as on etcd 3.7+ servers.
func TestEtcd2TopoListDirEphemeralWithoutKeysOnlyLeases(t *testing.T) {
	s := newLeaselessServer(t, "/test-listdir-keys-only", true /*keysOnly*/)

	entries, err := s.ListDir(t.Context(), "ks", true /*full*/)
	require.NoError(t, err)
	i := slices.IndexFunc(entries, func(e topo.DirEntry) bool { return e.Name == locksPath })
	require.GreaterOrEqual(t, i, 0, "ListDir should return %v, got: %v", locksPath, entries)
	require.True(t, entries[i].Ephemeral, "ListDir should report %v as ephemeral", locksPath)
}

// TestEtcd2TopoTryLockWithoutLeases checks that TryLock fails fast on a held
// lock without relying on reads to return leases, and that the failed
// attempt leaves no lock file behind.
func TestEtcd2TopoTryLockWithoutLeases(t *testing.T) {
	root := "/test-trylock-without-leases"
	s := newLeaselessServer(t, root, false /*keysOnly*/)

	ctx := t.Context()
	tryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err := s.TryLock(tryCtx, "ks", "contender")
	require.True(t, topo.IsErrType(err, topo.NodeExists), "TryLock should return NodeExists, got: %v", err)

	resp, err := s.cli.Get(ctx, path.Join(root, "ks", locksPath)+"/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	require.EqualValues(t, 1, resp.Count, "only the holder's lock file should remain")
}

// testKeyspaceLock tests etcd-specific heartbeat (TTL).
// Note TTL granularity is in seconds, even though the API uses time.Duration.
// So we have to wait a long time in these tests.
func testKeyspaceLock(t *testing.T, ts *topo.Server) {
	ctx := t.Context()
	keyspacePath := path.Join(topo.KeyspacesPath, "test_keyspace")
	if err := ts.CreateKeyspace(ctx, "test_keyspace", &topodatapb.Keyspace{}); err != nil {
		require.NoError(t, err)
	}

	conn, err := ts.ConnForCell(ctx, topo.GlobalCell)
	require.NoError(t, err)

	// Long TTL, unlock before lease runs out.
	leaseTTL = 1000
	lockDescriptor, err := conn.Lock(ctx, keyspacePath, "ttl")
	require.NoError(t, err)
	if err := lockDescriptor.Unlock(ctx); err != nil {
		require.NoError(t, err)
	}

	// Short TTL, make sure it doesn't expire.
	leaseTTL = 1
	lockDescriptor, err = conn.Lock(ctx, keyspacePath, "short ttl")
	require.NoError(t, err)
	time.Sleep(2 * time.Second)
	if err := lockDescriptor.Unlock(ctx); err != nil {
		require.NoError(t, err)
	}
}
