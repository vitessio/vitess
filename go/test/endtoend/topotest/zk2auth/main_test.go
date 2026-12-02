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

// Package zk2auth tests a cluster on a zk2 topology whose components all
// authenticate with --topo-zk-auth-file, and a vttest cluster, as
// vttestserver runs it, in the same ZooKeeper. It also checks that an auth
// file that the server rejects fails topology calls.
package zk2auth

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/z-division/go-zookeeper/zk"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/utils"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topo/zk2topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttest"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vttestpb "vitess.io/vitess/go/vt/proto/vttest"
)

const (
	authUser     = "vitess"
	authPassword = "zk2auth-secret"

	keyspaceName = "customer"
	shardName    = "0"
	electionName = "zk2auth"

	// The vttest cluster has its own global root and cell, under
	// vttestRoot, so that its keyspace and tablets stay apart from the
	// cluster's.
	vttestRoot       = "/vitess/vttest"
	vttestGlobalRoot = vttestRoot + "/global"
	vttestCell       = "vttest"
	vttestKeyspace   = "vttest"

	// maxZnodes bounds the walk of the topology. A cluster this size has
	// fewer than 100 znodes.
	maxZnodes = 10000
)

var (
	clusterInstance *cluster.LocalProcessCluster
	cell            = "zone1"
	hostname        = "localhost"
	schemaSQL       = `create table t1 (id bigint not null, primary key (id)) engine=InnoDB`
	vschema         = `{"sharded": false, "tables": {"t1": {}}}`
)

func TestMain(m *testing.M) {
	flag.Parse()

	exitCode := func() int {
		clusterInstance = cluster.NewCluster(cell, hostname)
		defer clusterInstance.Teardown()
		clusterInstance.TopoFlavor = "zk2"

		authFile := path.Join(clusterInstance.CurrentVTDATAROOT, "zk-auth")
		authInfo := fmt.Sprintf("digest:%s:%s\n", authUser, authPassword)
		if err := os.WriteFile(authFile, []byte(authInfo), 0o600); err != nil {
			log.Error(err.Error())
			return 1
		}
		// Every component that uses the topology authenticates as the same
		// identity, starting with the vtctldclient --server internal
		// bootstrap that StartTopo runs.
		authArg := "--topo-zk-auth-file=" + authFile
		clusterInstance.VtctldClientExtraArgs = []string{authArg}
		clusterInstance.VtctldExtraArgs = []string{authArg}
		clusterInstance.VtTabletExtraArgs = []string{authArg}
		clusterInstance.VtGateExtraArgs = []string{authArg}
		clusterInstance.VTOrcExtraArgs = []string{authArg}
		// So does this process, for the in-process topo server that the
		// cluster opens, for the vttest cluster, which passes it on to
		// vtcombo as vttestserver does, and for the checks below.
		flags := pflag.NewFlagSet("zk2auth", pflag.ContinueOnError)
		zk2topo.RegisterFlags(flags)
		if err := flags.Parse([]string{authArg}); err != nil {
			log.Error(err.Error())
			return 1
		}

		if err := clusterInstance.StartTopo(); err != nil {
			log.Error(err.Error())
			return 1
		}
		keyspace := &cluster.Keyspace{
			Name:      keyspaceName,
			SchemaSQL: schemaSQL,
			VSchema:   vschema,
		}
		// A replica, so that the test can reparent the shard.
		err := clusterInstance.StartUnshardedKeyspace(*keyspace, 1, false, clusterInstance.Cell)
		if err != nil {
			log.Error(err.Error())
			return 1
		}
		if err := clusterInstance.StartVtgate(); err != nil {
			log.Error(err.Error())
			return 1
		}

		vttestCluster, err := startVttest()
		if vttestCluster != nil {
			// Setup leaves MySQL running if vtcombo fails to start, so tear
			// down whether it succeeded or not. The error is only logged:
			// with an external topology, vtcombo can crash while it shuts
			// down.
			defer func() {
				if err := vttestCluster.TearDown(); err != nil {
					log.Error(err.Error())
				}
			}()
		}
		if err != nil {
			log.Error(err.Error())
			return 1
		}

		return m.Run()
	}()
	os.Exit(exitCode)
}

// startVttest starts a vttest cluster with an external zk2 topology, in its
// own global root and cell, as vttestserver does with
// --external-topo-implementation=zk2. vtcombo then creates its keyspace and
// tablet records in the same ZooKeeper as the cluster's, and TestAuthFileACLs
// checks their ACLs. It returns a nil cluster if it fails before Setup.
func startVttest() (*vttest.LocalCluster, error) {
	// Topoctl creates a missing cell with an empty root, which zk2 can't
	// use, so add the cell with a root first, as an operator would. Topoctl
	// leaves an existing cell alone.
	vtctldClient := clusterInstance.VtctldClientProcess
	vtctldClient.TopoGlobalRoot = vttestGlobalRoot
	vtctldClient.TopoRootPath = vttestRoot + "/"
	if err := vtctldClient.AddCellInfo(vttestCell); err != nil {
		return nil, err
	}

	var config vttest.Config
	config.Topology = &vttestpb.VTTestTopology{
		Cells: []string{vttestCell},
		Keyspaces: []*vttestpb.Keyspace{{
			Name:   vttestKeyspace,
			Shards: []*vttestpb.Shard{{Name: shardName}},
			// The primary, and the one rdonly that vtcombo always adds.
			ReplicaCount: 1,
		}},
	}
	config.ExternalTopoImplementation = "zk2"
	config.ExternalTopoGlobalServerAddress = vtctldClient.TopoGlobalAddress
	config.ExternalTopoGlobalRoot = vttestGlobalRoot
	vttestCluster := &vttest.LocalCluster{Config: config}
	return vttestCluster, vttestCluster.Setup()
}

// TestAuthFileACLs checks that a cluster whose components all use the same
// --topo-zk-auth-file works, and that every znode the cluster creates is
// accessible only to that identity. It writes through vtgate, reparents the
// shard, which takes the shard lock, and writes again through vtgate. Then,
// holding the shard lock and an election's leadership so that their znodes
// exist, it walks every znode outside ZooKeeper's own /zookeeper tree,
// the vttest cluster's included, and checks that its only ACL is the auth
// file's digest identity and that an anonymous session cannot read it.
func TestAuthFileACLs(t *testing.T) {
	ctx := t.Context()
	vtParams := mysql.ConnParams{Host: hostname, Port: clusterInstance.VtgateMySQLPort}
	conn, err := mysql.Connect(ctx, &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	// insert ignore, so that the test can run more than once.
	utils.Exec(t, conn, "insert ignore into t1(id) values (1)")

	tablets := clusterInstance.Keyspaces[0].Shards[0].Vttablets
	require.Len(t, tablets, 2)
	err = clusterInstance.VtctldClientProcess.PlannedReparentShard(keyspaceName, shardName,
		tablets[1].Alias)
	require.NoError(t, err)
	// vtgate sends the write to the new primary once its health check sees
	// it. A retried insert that already succeeded is ignored.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := conn.ExecuteFetch("insert ignore into t1(id) values (2)", 1, false)
		assert.NoError(c, err)
	}, 30*time.Second, time.Second)
	utils.AssertMatches(t, conn, "select id from t1 order by id", "[[INT64(1)] [INT64(2)]]")

	// Releasing a lock or leaving an election deletes its znodes, so hold
	// both while walking. Nothing in the cluster runs an election.
	ts, err := topo.OpenServer("zk2", clusterInstance.VtctldClientProcess.TopoGlobalAddress,
		clusterInstance.VtctldClientProcess.TopoGlobalRoot)
	require.NoError(t, err)
	t.Cleanup(ts.Close)
	_, unlock, err := ts.LockShard(ctx, keyspaceName, shardName, "TestAuthFileACLs")
	require.NoError(t, err)
	leadElection(t, ts)
	checked := checkZnodeACLs(t)
	t.Logf("checked the ACLs of %d znodes", len(checked))
	var unlockErr error
	unlock(&unlockErr)
	require.NoError(t, unlockErr)

	checkWalkReached(t, checked, tablets)
}

// TestRejectedAuthFile checks that when the server rejects the auth file's
// credential, a topology call fails with the AddAuth error, rather than going
// on with a session that isn't authenticated. It points this process's
// --topo-zk-auth-file at a file whose scheme the server doesn't know, which
// the server rejects, and lists the cells through a new topo server.
func TestRejectedAuthFile(t *testing.T) {
	rejectedAuthFile := path.Join(t.TempDir(), "zk-auth")
	err := os.WriteFile(rejectedAuthFile, []byte("bogus:credential\n"), 0o600)
	require.NoError(t, err)
	flags := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
	zk2topo.RegisterFlags(flags)
	authFile := zk2topo.AuthFile()
	require.NotEmpty(t, authFile, "TestMain sets the auth file")
	require.NoError(t, flags.Set("topo-zk-auth-file", rejectedAuthFile))
	t.Cleanup(func() {
		assert.NoError(t, flags.Set("topo-zk-auth-file", authFile))
	})

	// A new topo server has no session yet, so the call opens one with the
	// rejected credential.
	ts, err := topo.OpenServer("zk2", clusterInstance.VtctldClientProcess.TopoGlobalAddress,
		clusterInstance.VtctldClientProcess.TopoGlobalRoot)
	require.NoError(t, err)
	t.Cleanup(ts.Close)
	_, err = ts.GetCellInfoNames(t.Context())
	want := "failed to add auth from topo-zk-auth-file: " + zk.ErrAuthFailed.Error()
	require.EqualError(t, err, want)
}

// TestDeleteRecursiveACL checks that when DeleteRecursive fails partway, the
// directory it leaves behind is still accessible only to the auth file's
// identity. Before deleting a directory's children, DeleteRecursive replaces
// the directory's ACL, so this ACL is the one the directory keeps. The child
// directory's ACL lacks the admin permission, so DeleteRecursive cannot
// replace it and fails.
func TestDeleteRecursiveACL(t *testing.T) {
	ctx := t.Context()
	addr := clusterInstance.VtctldClientProcess.TopoGlobalAddress
	// owner authenticates from the auth file, as every component does.
	owner := zk2topo.Connect(addr)
	t.Cleanup(func() { assert.NoError(t, owner.Close()) })
	anonymous := connectAnonymous(t, addr)

	const top = "/zk2auth-delete-recursive"
	child := path.Join(top, "child")
	grandchild := path.Join(child, "grandchild")
	_, err := owner.Create(ctx, top, nil, 0, zk2topo.ACL(zk.PermAll))
	require.NoError(t, err)
	_, err = owner.Create(ctx, child, nil, 0, zk2topo.ACL(zk.PermRead|zk.PermCreate|zk.PermDelete))
	require.NoError(t, err)
	_, err = owner.Create(ctx, grandchild, nil, 0, zk2topo.ACL(zk.PermAll))
	require.NoError(t, err)
	// The ACLs that DeleteRecursive leaves still let the owner delete
	// these, deepest first. t.Context is canceled before cleanups run.
	cleanupCtx := context.WithoutCancel(ctx)
	t.Cleanup(func() {
		for _, zkPath := range []string{grandchild, child, top} {
			err := owner.Delete(cleanupCtx, zkPath, -1)
			if !errors.Is(err, zk.ErrNoNode) {
				assert.NoError(t, err, zkPath)
			}
		}
	})

	err = zk2topo.DeleteRecursive(ctx, owner, top, -1)
	require.Error(t, err)
	require.Equal(t, zk.ErrNoAuth, vterrors.RootCause(err), "DeleteRecursive error: %v", err)
	wantACL := zk.DigestACL(zk.PermAll, authUser, authPassword)[0]
	assert.True(t, checkZnodeACL(t, owner, anonymous, top, wantACL), "%s was deleted", top)
}

// leadElection takes part in an election in the global topology, and waits
// until it leads, which it does until the test ends.
func leadElection(t *testing.T, ts *topo.Server) {
	globalConn, err := ts.ConnForCell(t.Context(), topo.GlobalCell)
	require.NoError(t, err)
	lp, err := globalConn.NewLeaderParticipation(electionName, "TestAuthFileACLs")
	require.NoError(t, err)
	_, err = lp.WaitForLeadership()
	require.NoError(t, err)
	// Stop waits for the leadership to end, so it runs only after
	// WaitForLeadership succeeds, and before ts.Close.
	t.Cleanup(lp.Stop)
}

// checkWalkReached checks that checkZnodeACLs checked the records that the
// cluster's components and the vttest cluster's vtcombo create, and the
// znodes of the test's lock and election, so that its checks cannot pass on
// an empty tree.
func checkWalkReached(t *testing.T, checked map[string]bool, tablets []*cluster.Vttablet) {
	globalRoot := clusterInstance.VtctldClientProcess.TopoGlobalRoot
	cellRoot := clusterInstance.VtctldClientProcess.TopoRootPath + cell
	keyspaceDir := path.Join(globalRoot, topo.KeyspacesPath, keyspaceName)
	shardDir := path.Join(keyspaceDir, topo.ShardsPath, shardName)
	locksDir := path.Join(shardDir, "locks")
	electionDir := path.Join(globalRoot, "elections", electionName)
	// vtcombo numbers its tablets from 1, starting with the primary.
	vttestPrimary := topoproto.TabletAliasString(&topodatapb.TabletAlias{Cell: vttestCell, Uid: 1})
	want := []string{
		// The vtctldclient --server internal bootstrap creates this one.
		path.Join(globalRoot, topo.CellsPath, cell, topo.CellInfoFile),
		path.Join(keyspaceDir, topo.KeyspaceFile),
		path.Join(keyspaceDir, topo.VSchemaFile),
		path.Join(shardDir, topo.ShardFile),
		path.Join(cellRoot, topo.KeyspacesPath, keyspaceName, topo.SrvKeyspaceFile),
		locksDir,
		electionDir,
		// vtcombo creates these two, in the global topology and in its cell.
		path.Join(vttestGlobalRoot, topo.KeyspacesPath, vttestKeyspace, topo.KeyspaceFile),
		path.Join(vttestRoot, vttestCell, topo.TabletsPath, vttestPrimary, topo.TabletFile),
	}
	for _, tablet := range tablets {
		want = append(want, path.Join(cellRoot, topo.TabletsPath, tablet.Alias, topo.TabletFile))
	}
	for _, zkPath := range want {
		assert.True(t, checked[zkPath], "znode %s was not checked", zkPath)
	}

	lockNodes, proposals := 0, 0
	for zkPath := range checked {
		switch path.Dir(zkPath) {
		case locksDir:
			lockNodes++
		case electionDir:
			proposals++
		}
	}
	assert.Positive(t, lockNodes, "no lock znode was checked in %s", locksDir)
	assert.Equal(t, 1, proposals, "election proposals checked in %s", electionDir)
}

// checkZnodeACLs walks every znode in the topology server, apart from the
// root and ZooKeeper's own /zookeeper tree, and checks its ACL and that an
// anonymous session cannot read it. It returns the znodes it checked.
func checkZnodeACLs(t *testing.T) map[string]bool {
	ctx := t.Context()
	addr := clusterInstance.VtctldClientProcess.TopoGlobalAddress
	// owner authenticates from the auth file, as every component does.
	owner := zk2topo.Connect(addr)
	t.Cleanup(func() { assert.NoError(t, owner.Close()) })
	anonymous := connectAnonymous(t, addr)
	// Only the scheme and the identity are compared: directories and files
	// have different permissions.
	wantACL := zk.DigestACL(zk.PermAll, authUser, authPassword)[0]

	checked := make(map[string]bool)
	pending := []string{"/"}
	for visited := 0; len(pending) > 0; visited++ {
		require.Less(t, visited, maxZnodes, "too many znodes to walk")
		zkPath := pending[len(pending)-1]
		pending = pending[:len(pending)-1]

		children, _, err := owner.Children(ctx, zkPath)
		if errors.Is(err, zk.ErrNoNode) {
			// An ephemeral znode, such as a lock, went away.
			continue
		}
		require.NoError(t, err, zkPath)
		for _, child := range children {
			childPath := path.Join(zkPath, child)
			if childPath != "/zookeeper" {
				pending = append(pending, childPath)
			}
		}
		if zkPath == "/" {
			continue
		}
		if checkZnodeACL(t, owner, anonymous, zkPath, wantACL) {
			checked[zkPath] = true
		}
	}
	return checked
}

// checkZnodeACL checks that zkPath's only ACL is for wantACL's identity and
// that anonymous cannot read it. It returns false if the znode went away.
func checkZnodeACL(t *testing.T, owner *zk2topo.ZkConn, anonymous *zk.Conn, zkPath string,
	wantACL zk.ACL,
) bool {
	aclv, _, err := owner.GetACL(t.Context(), zkPath)
	if errors.Is(err, zk.ErrNoNode) {
		return false
	}
	require.NoError(t, err, zkPath)
	require.Len(t, aclv, 1, "znode %s ACL: %v", zkPath, aclv)
	assert.Equal(t, wantACL.Scheme, aclv[0].Scheme, "znode %s ACL: %v", zkPath, aclv)
	assert.Equal(t, wantACL.ID, aclv[0].ID, "znode %s ACL: %v", zkPath, aclv)

	_, _, err = anonymous.Get(zkPath)
	if errors.Is(err, zk.ErrNoNode) {
		return false
	}
	assert.ErrorIs(t, err, zk.ErrNoAuth, "anonymous read of znode %s", zkPath)
	return true
}

// connectAnonymous returns a ZooKeeper session that has not authenticated.
func connectAnonymous(t *testing.T, addr string) *zk.Conn {
	conn, _, err := zk.Connect([]string{addr}, 30*time.Second)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	require.Eventually(t, func() bool {
		return conn.State() == zk.StateHasSession
	}, 30*time.Second, 100*time.Millisecond, "no ZooKeeper session")
	return conn
}
