/*
Copyright 2021 The Vitess Authors.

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

package servingchange

import (
	"flag"
	"os"
	"testing"
	"time"

	"vitess.io/vitess/go/test/endtoend/utils"

	"github.com/stretchr/testify/assert"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/test/endtoend/cluster"
)

var (
	clusterInstance *cluster.LocalProcessCluster
	vtParams        mysql.ConnParams
	keyspaceName    = "ks"
	cell            = "zone1"
	hostname        = "localhost"
	sqlSchema       = `create table test(id bigint primary key)Engine=InnoDB;`

	vSchema = `
		{	
			"sharded":true,
			"vindexes": {
				"hash_index": {
					"type": "hash"
				}
			},	
			"tables": {
				"test":{
					"column_vindexes": [
						{
							"column": "id",
							"name": "hash_index"
						}
					]
				}
			}
		}
	`
)

func TestMain(m *testing.M) {
	flag.Parse()

	exitCode := func() int {
		clusterInstance = cluster.NewCluster(cell, hostname)
		defer clusterInstance.Teardown()

		// Start topo server
		if err := clusterInstance.StartTopo(); err != nil {
			return 1
		}

		// Start keyspace
		keyspace := &cluster.Keyspace{
			Name:      keyspaceName,
			SchemaSQL: sqlSchema,
			VSchema:   vSchema,
		}
		if err := clusterInstance.StartKeyspace(*keyspace, []string{"-80", "80-"}, 1, true, clusterInstance.Cell); err != nil {
			return 1
		}

		// Start vtgate
		clusterInstance.VtGateExtraArgs = []string{"--lock-heartbeat-time", "2s"}
		if err := clusterInstance.StartVtgate(); err != nil {
			return 1
		}

		vtParams = mysql.ConnParams{
			Host: clusterInstance.Hostname,
			Port: clusterInstance.VtgateMySQLPort,
		}
		return m.Run()
	}()
	os.Exit(exitCode)
}

func TestServingChange(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "use @rdonly")
	utils.Exec(t, conn, "set sql_mode = ''")

	// to see rdonly is available and
	// also this will create reserved connection on rdonly on -80 and 80- shards.
	_, err = utils.ExecAllowError(t, conn, "select * from test")
	for err != nil {
		_, err = utils.ExecAllowError(t, conn, "select * from test")
	}

	// changing rdonly tablet to spare (non serving).
	rdonlyTablet := clusterInstance.Keyspaces[0].Shards[0].Rdonly()
	err = clusterInstance.VtctldClientProcess.ExecuteCommand("ChangeTabletType", rdonlyTablet.Alias, "replica")
	require.NoError(t, err)
	rdonlyTablet.Type = "replica"

	// this should fail as there is no rdonly present
	_, err = utils.ExecAllowError(t, conn, "select * from test")
	require.Error(t, err)

	// changing replica tablet to rdonly to make rdonly available for serving.
	replicaTablet := clusterInstance.Keyspaces[0].Shards[0].Replica()
	err = clusterInstance.VtctldClientProcess.ExecuteCommand("ChangeTabletType", replicaTablet.Alias, "rdonly")
	require.NoError(t, err)
	replicaTablet.Type = "rdonly"

	// to see/make the new rdonly available
	err = clusterInstance.VtctldClientProcess.ExecuteCommand("PingTablet", replicaTablet.Alias)
	require.NoError(t, err)

	// this should pass now as there is rdonly present
	_, err = utils.ExecAllowError(t, conn, "select * from test")
	assert.NoError(t, err)
}

func TestServingChangeStreaming(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "set workload = olap")
	utils.Exec(t, conn, "use @rdonly")
	utils.Exec(t, conn, "set sql_mode = ''")

	// to see rdonly is available and
	// also this will create reserved connection on rdonly on -80 and 80- shards.
	_, err = utils.ExecAllowError(t, conn, "select * from test")
	for err != nil {
		_, err = utils.ExecAllowError(t, conn, "select * from test")
	}

	// changing rdonly tablet to spare (non serving).
	rdonlyTablet := clusterInstance.Keyspaces[0].Shards[0].Rdonly()
	err = clusterInstance.VtctldClientProcess.ExecuteCommand("ChangeTabletType", rdonlyTablet.Alias, "replica")
	require.NoError(t, err)
	rdonlyTablet.Type = "replica"

	// this should fail as there is no rdonly present
	_, err = utils.ExecAllowError(t, conn, "select * from test")
	require.Error(t, err)

	// The mid-stream error must surface to the client via an ERR packet without
	// tearing down the connection — a subsequent query on the same conn must succeed.
	_, err = utils.ExecAllowError(t, conn, "select 1")
	require.NoError(t, err, "streaming connection must survive a mid-stream error")

	// changing replica tablet to rdonly to make rdonly available for serving.
	replicaTablet := clusterInstance.Keyspaces[0].Shards[0].Replica()
	err = clusterInstance.VtctldClientProcess.ExecuteCommand("ChangeTabletType", replicaTablet.Alias, "rdonly")
	require.NoError(t, err)
	replicaTablet.Type = "rdonly"

	// to see/make the new rdonly available
	err = clusterInstance.VtctldClientProcess.ExecuteCommand("PingTablet", replicaTablet.Alias)
	require.NoError(t, err)

	// this should pass now as there is rdonly present
	_, err = utils.ExecAllowError(t, conn, "select * from test")
	assert.NoError(t, err)
}

// TestTabletTypePool checks a target that names a pool of tablet types
// against real vttablets, which only accept their own tablet type.
func TestTabletTypePool(t *testing.T) {
	shard := clusterInstance.Keyspaces[0].Shards[0]
	replica, rdonly := shard.Replica(), shard.Rdonly()
	require.NotNil(t, replica)
	require.NotNil(t, rdonly)
	byPort := map[int64]*cluster.Vttablet{
		int64(replica.MySQLPort): replica,
		int64(rdonly.MySQLPort):  rdonly,
	}
	changeType := func(tablet *cluster.Vttablet, tabletType string) {
		t.Helper()
		require.NoError(t, clusterInstance.VtctldClientProcess.ExecuteCommand("ChangeTabletType", tablet.Alias, tabletType))
		tablet.Type = tabletType
	}
	waitForServing := func(tabletType string, count int) {
		t.Helper()
		require.NoError(t, clusterInstance.VtgateProcess.WaitForStatusOfTabletInShard(keyspaceName+".-80."+tabletType, count, 30*time.Second))
	}
	defer func() {
		changeType(replica, "replica")
		changeType(rdonly, "rdonly")
		waitForServing("replica", 1)
		waitForServing("rdonly", 1)
	}()

	connect := func() *mysql.Conn {
		t.Helper()
		conn, err := mysql.Connect(t.Context(), &vtParams)
		require.NoError(t, err)
		utils.Exec(t, conn, "use `"+keyspaceName+":-80@replica,rdonly`")
		return conn
	}
	servedByConn := func(conn *mysql.Conn) *cluster.Vttablet {
		t.Helper()
		qr := utils.Exec(t, conn, "select @@port")
		port, err := qr.Rows[0][0].ToInt64()
		require.NoError(t, err)
		tablet := byPort[port]
		require.NotNil(t, tablet, "served by mysqld on port %d", port)
		return tablet
	}
	// sqlMode reads sql_mode from MySQL. VTGate answers `select @@sql_mode`
	// from the session itself, which would not show the setting reached the
	// tablet.
	sqlMode := func(conn *mysql.Conn) string {
		t.Helper()
		qr := utils.Exec(t, conn, "select variable_value from performance_schema.session_variables where variable_name = 'sql_mode'")
		return qr.Rows[0][0].ToString()
	}

	// VTGate's startup only waits for the primary.
	waitForServing("replica", 1)
	waitForServing("rdonly", 1)

	conn := connect()
	defer conn.Close()
	servedBy := func() *cluster.Vttablet {
		t.Helper()
		return servedByConn(conn)
	}

	// Queries reach both tablet types.
	served := map[*cluster.Vttablet]bool{}
	for i := 0; i < 200 && len(served) < 2; i++ {
		served[servedBy()] = true
	}
	assert.True(t, served[replica], "no query reached the replica")
	assert.True(t, served[rdonly], "no query reached the rdonly tablet")

	// startOnRdonly starts a read-only transaction on conn, again until its
	// first query lands on the rdonly tablet. The balancer picks the tablet,
	// and only a transaction on the rdonly tablet ends by alias under a type
	// other than the target's first.
	startOnRdonly := func() {
		t.Helper()
		for range 50 {
			utils.Exec(t, conn, "start transaction read only")
			if servedBy() == rdonly {
				return
			}
			utils.Exec(t, conn, "rollback")
		}
		require.FailNow(t, "no read-only transaction landed on the rdonly tablet")
	}

	// A read-only transaction stays on one tablet, and commits there.
	startOnRdonly()
	for range 5 {
		assert.Equal(t, rdonly, servedBy())
	}
	utils.Exec(t, conn, "commit")

	// One also rolls back there.
	startOnRdonly()
	for range 5 {
		assert.Equal(t, rdonly, servedBy())
	}
	utils.Exec(t, conn, "rollback")

	// A SET reserves a connection, which stays on one tablet. Closing the
	// session releases it there. The session is opened again until its
	// reserved connection lands on the rdonly tablet, so the release runs
	// by alias under RDONLY.
	{
		var conn *mysql.Conn
		for range 50 {
			conn = connect()
			utils.Exec(t, conn, "set sql_mode = ''")
			if servedByConn(conn) == rdonly {
				break
			}
			conn.Close()
			conn = nil
		}
		require.NotNil(t, conn, "no reserved connection landed on the rdonly tablet")
		held := servedByConn(conn)
		for range 5 {
			assert.Equal(t, held, servedByConn(conn))
		}
		assert.Empty(t, sqlMode(conn))
		releases := releaseCount(t, held)
		conn.Close()
		assert.Eventually(t, func() bool {
			return releaseCount(t, held) > releases
		}, 30*time.Second, 100*time.Millisecond)
	}

	// The reserved connection's tablet changes to the pool's other type. The
	// tablet rejects the type the reservation was made with, so VTGate runs
	// the query through the pool again with the session's settings. A SELECT
	// doesn't need a reserved connection for them: the tablet applies them
	// to a pooled connection.
	utils.Exec(t, conn, "set sql_mode = ''")
	held := servedBy()
	otherType := "replica"
	if held.Type == "replica" {
		otherType = "rdonly"
	}
	reservedConnID := connectionID(t, conn)
	require.Equal(t, reservedConnID, connectionID(t, conn))
	changeType(held, otherType)
	waitForServing(otherType, 2)
	assert.Empty(t, sqlMode(conn))
	// The tablet keeps the reserved connection, settings and all, across the
	// type change. A new MySQL connection shows the tablet rejected the old
	// type, and VTGate didn't use that connection again.
	assert.NotEqual(t, reservedConnID, connectionID(t, conn))

	// One tablet leaves the pool. The session's queries reach the other
	// tablet, still with its settings.
	other := replica
	if held == replica {
		other = rdonly
	}
	changeType(held, "spare")
	waitForServing(otherType, 1)
	assert.Equal(t, other, servedBy())
	assert.Empty(t, sqlMode(conn))
}

// releaseCount returns how many Release calls the tablet has served.
func releaseCount(t *testing.T, tablet *cluster.Vttablet) float64 {
	t.Helper()
	vars := tablet.VttabletProcess.GetVars()
	require.NotNil(t, vars)
	queries, _ := vars["Queries"].(map[string]any)
	histograms, _ := queries["Histograms"].(map[string]any)
	release, _ := histograms["RELEASE"].(map[string]any)
	count, _ := release["Count"].(float64)
	return count
}

// connectionID identifies the MySQL connection that serves conn's queries on
// the shard, by its mysqld's port and its connection ID, which is unique only
// within one mysqld. Both come from one query, so they name one connection.
func connectionID(t *testing.T, conn *mysql.Conn) string {
	t.Helper()
	qr := utils.Exec(t, conn, "select @@port, connection_id()")
	return qr.Rows[0][0].ToString() + "/" + qr.Rows[0][1].ToString()
}
