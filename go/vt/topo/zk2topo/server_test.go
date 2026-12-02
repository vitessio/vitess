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

package zk2topo

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/z-division/go-zookeeper/zk"

	"vitess.io/vitess/go/testfiles"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/test"
	"vitess.io/vitess/go/vt/zkctl"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

func TestZk2Topo(t *testing.T) {
	if testing.Short() || os.Getenv("CI") == "true" {
		t.Skip("skipping integration test in short mode and in CI (it's too flaky).")
	}

	// Start a real single ZK daemon, and close it after all tests are done.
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

	// Run these before the suite: zk2topo does not implement List, so the
	// suite's List check skips the rest of this test.
	t.Run("rejected auth file", func(t *testing.T) {
		testRejectedAuthFile(t, serverAddr)
	})
	t.Run("auth file ACLs", func(t *testing.T) {
		testAuthFileACLs(t, serverAddr)
	})

	// Run the test suite.
	testIndex := 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	test.TopoServerTestSuite(t, ctx, func() *topo.Server {
		// Each test will use its own sub-directories.
		// The directories will be created when used the first time.
		testRoot := fmt.Sprintf("/test-%v", testIndex)
		testIndex++

		globalRoot := path.Join(testRoot, topo.GlobalCell)
		cellRoot := path.Join(testRoot, test.LocalCellName)

		// Note we exercise the observer feature here by passing in
		// the same server twice, with a "|" separator.
		ts, err := topo.OpenServer("zk2", serverAddr+"|"+serverAddr, globalRoot)
		require.NoError(t, err, "OpenServer() failed")
		// We retry creating the cell info until we no longer get a connection error.
		timeout := time.After(15 * time.Second)
		for {
			err = ts.CreateCellInfo(context.Background(), test.LocalCellName, &topodatapb.CellInfo{
				ServerAddress: serverAddr,
				Root:          cellRoot,
			})
			if err == nil {
				break
			}
			select {
			case <-timeout:
				t.Fatalf("Timedout creating cell info - %v", err)
				return nil
			default:
				require.ErrorContainsf(t, err, "could not connect to a server", "Received an error that isn't a connection error")
				time.Sleep(1 * time.Second)
			}
		}

		return ts
	}, []string{})
}

// setAuthFile points --topo-zk-auth-file at a new file with the given
// contents for the rest of the test.
func setAuthFile(t *testing.T, contents string) {
	oldAuthFile := authFile
	t.Cleanup(func() { authFile = oldAuthFile })
	authFile = filepath.Join(t.TempDir(), "auth")
	require.NoError(t, os.WriteFile(authFile, []byte(contents), 0o600))
}

// testRejectedAuthFile checks that a session whose AddAuth the server
// rejects is closed rather than cached, so no caller can use it
// unauthenticated.
func testRejectedAuthFile(t *testing.T, serverAddr string) {
	// The server rejects AddAuth for an unknown scheme.
	setAuthFile(t, "bogus:credential\n")
	rejected := Connect(serverAddr)
	t.Cleanup(func() { assert.NoError(t, rejected.Close()) })

	_, err := rejected.getConn(t.Context())
	want := "failed to add auth from topo-zk-auth-file: " + zk.ErrAuthFailed.Error()
	require.EqualError(t, err, want)
	rejected.mu.Lock()
	cached := rejected.conn != nil
	rejected.mu.Unlock()
	assert.False(t, cached, "a session that failed to authenticate must not be cached")
}

// testAuthFileACLs checks that, with --topo-zk-auth-file set, every znode a
// Server creates (a file and its parent directories, a lock node and its
// directory, an election directory and proposal) carries a single digest
// ACL for the auth file's identity: a new session with that identity can
// read it, and an anonymous session or one with another identity cannot.
// It also checks that the identity can release its lock, and that a session
// replacing a dropped one authenticates.
func testAuthFileACLs(t *testing.T, serverAddr string) {
	ctx := t.Context()
	setAuthFile(t, "digest:vitess:secret\n")

	const root = "/test-auth"
	zs := NewServer(serverAddr, root)
	t.Cleanup(zs.Close)
	_, err := zs.Create(ctx, "keyspaces/ks/Keyspace", []byte("keyspace"))
	require.NoError(t, err)
	lock, err := zs.Lock(ctx, "keyspaces/ks", "lock")
	require.NoError(t, err)
	zkLock, ok := lock.(*zkLockDescriptor)
	require.True(t, ok, "lock descriptor type: %T", lock)
	lp, err := zs.NewLeaderParticipation("primary", "id")
	require.NoError(t, err)
	_, err = lp.WaitForLeadership()
	require.NoError(t, err)
	// Cleanups run last in, first out: stop before zs.Close.
	t.Cleanup(lp.Stop)
	electionDir := path.Join(root, electionsPath, "primary")
	proposals, _, err := zs.conn.Children(ctx, electionDir)
	require.NoError(t, err)
	require.Len(t, proposals, 1)

	dirACL := zk.DigestACL(PermDirectory, "vitess", "secret")
	fileACL := zk.DigestACL(PermFile, "vitess", "secret")
	nodes := []struct {
		path string
		aclv []zk.ACL
	}{
		{root, dirACL},
		{path.Join(root, "keyspaces"), dirACL},
		{path.Join(root, "keyspaces/ks"), dirACL},
		{path.Join(root, "keyspaces/ks/Keyspace"), fileACL},
		{path.Join(root, "keyspaces/ks", locksPath), dirACL},
		{path.Join(root, zkLock.nodePath), fileACL},
		{path.Join(root, electionsPath), dirACL},
		{electionDir, dirACL},
		{path.Join(electionDir, proposals[0]), fileACL},
	}

	// owner authenticates from authFile, as another Vitess component would.
	owner := Connect(serverAddr)
	t.Cleanup(func() { assert.NoError(t, owner.Close()) })
	anonymous, _, err := dialZk(ctx, serverAddr)
	require.NoError(t, err)
	t.Cleanup(anonymous.Close)
	stranger, _, err := dialZk(ctx, serverAddr)
	require.NoError(t, err)
	t.Cleanup(stranger.Close)
	require.NoError(t, stranger.AddAuth("digest", []byte("other:secret")))

	for _, node := range nodes {
		aclv, _, err := owner.GetACL(ctx, node.path)
		require.NoError(t, err, node.path)
		assert.Equal(t, node.aclv, aclv, node.path)
		_, _, err = owner.Get(ctx, node.path)
		require.NoError(t, err, node.path)
		_, _, err = anonymous.Get(node.path)
		require.ErrorIs(t, err, zk.ErrNoAuth, node.path)
		_, _, err = stranger.Get(node.path)
		require.ErrorIs(t, err, zk.ErrNoAuth, node.path)
	}

	// The restricted ACLs still let the identity release its lock.
	require.NoError(t, lock.Unlock(ctx))
	checkReplacementSession(t, owner, root)
}

// checkReplacementSession drops c's session and checks that the session
// that replaces it authenticates again, by reading zkPath, which only the
// auth file's identity can read.
func checkReplacementSession(t *testing.T, c *ZkConn, zkPath string) {
	c.mu.Lock()
	first := c.conn
	// As handleSessionEvents does when a session ends.
	c.conn = nil
	c.mu.Unlock()
	require.NotNil(t, first, "no session to drop")
	first.Close()

	_, _, err := c.Get(t.Context(), zkPath)
	require.NoError(t, err, "the replacement session must authenticate")
}

func TestHasObservers(t *testing.T) {
	s1, s2, ok := hasObservers("s1:p1,s2:p2")
	if ok {
		t.Errorf("hasObservers(s1:p1,s2:p2): got unexpected %v %v %v", s1, s2, ok)
	}

	s1, s2, ok = hasObservers("s1:p1,s2:p2|o1:p1,o2:p2")
	if !ok || s1 != "s1:p1,s2:p2" || s2 != "o1:p1,o2:p2" {
		t.Errorf("hasObservers(s1:p1,s2:p2|o1:p1,o2:p2): got unexpected %v %v %v", s1, s2, ok)
	}
}
