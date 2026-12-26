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
		// The reserved connection orphaned by the tablet type change is
		// normally reclaimed by the transaction killer after the transaction
		// timeout. Keep it comfortably above the 30s polling budget so the
		// test proves the immediate Release reaches the tablet first.
		clusterInstance.VtTabletExtraArgs = []string{"--queryserver-config-transaction-timeout", "120s"}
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

	// Target the shard whose rdonly tablet this test changes, so the reserved
	// connection is held exactly on the tablet the assertions read.
	utils.Exec(t, conn, "use `ks:-80@rdonly`")
	// A temporary table pins a reserved connection on the tablet, unlike a
	// session system variable, which vtgate can carry in a SET_VAR hint.
	utils.Exec(t, conn, "create temporary table serving_change_tmp(id bigint)")

	// to see rdonly is available; the select runs on the reserved connection
	// the temporary table pinned above.
	_, err = utils.ExecAllowError(t, conn, "select * from test")
	for err != nil {
		_, err = utils.ExecAllowError(t, conn, "select * from test")
	}

	// changing rdonly tablet to spare (non serving).
	rdonlyTablet := clusterInstance.Keyspaces[0].Shards[0].Rdonly()
	// Baseline before the type change, so the assertions below cannot be
	// satisfied by releases from the setup or an earlier attempt.
	releaseCountBefore := tabletQueryCount(t, rdonlyTablet, "RELEASE")
	reservedBefore := tabletActiveReservedCount(t, rdonlyTablet)
	require.Positive(t, reservedBefore, "the setup should have reserved a connection on the old tablet")

	err = clusterInstance.VtctldClientProcess.ExecuteCommand("ChangeTabletType", rdonlyTablet.Alias, "replica")
	require.NoError(t, err)
	rdonlyTablet.Type = "replica"

	// this should fail as there is no rdonly present
	_, err = utils.ExecAllowError(t, conn, "select * from test")
	require.Error(t, err)

	// The failed query dropped the reserved connection on the old tablet,
	// which changed type to replica. vtgate must release it on the old tablet
	// before resetting the shard session, and the tablet must accept the
	// release even though its type changed. Wait for a new RELEASE well before
	// the reserved connection could time out and the transaction killer would
	// have to reclaim it (asserted to stay at 0).
	require.Eventually(t, func() bool {
		return tabletQueryCount(t, rdonlyTablet, "RELEASE") > releaseCountBefore
	}, 30*time.Second, 100*time.Millisecond,
		"the old tablet should have received a Release for the dropped reserved connection")
	assert.Less(t, tabletActiveReservedCount(t, rdonlyTablet), reservedBefore,
		"the reserved connection should be closed on the old tablet")
	assert.Zero(t, tabletKillCounter(t, rdonlyTablet, "ReservedConnection"),
		"the transaction killer must not have had to kill the reserved connection")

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

// tabletQueryCount reads the Count of one plan-type histogram out of the
// published Queries timing var on the tablet's /debug/vars, e.g. RELEASE.
func tabletQueryCount(t *testing.T, tablet *cluster.Vttablet, planType string) int {
	t.Helper()
	vars := tablet.VttabletProcess.GetVars()
	require.NotNil(t, vars)
	queries, _ := vars["Queries"].(map[string]any)
	histograms, _ := queries["Histograms"].(map[string]any)
	entry, _ := histograms[planType].(map[string]any)
	count, _ := entry["Count"].(float64)
	return int(count)
}

// tabletKillCounter reads one query-type counter out of the published Kills
// var on the tablet's /debug/vars.
func tabletKillCounter(t *testing.T, tablet *cluster.Vttablet, queryType string) int {
	t.Helper()
	vars := tablet.VttabletProcess.GetVars()
	require.NotNil(t, vars)
	kills, _ := vars["Kills"].(map[string]any)
	count, _ := kills[queryType].(float64)
	return int(count)
}

// tabletActiveReservedCount reads the published UserActiveReservedCount var on
// the tablet, summed over all callers: the reserved connections currently held
// there, whether or not they are in a transaction.
func tabletActiveReservedCount(t *testing.T, tablet *cluster.Vttablet) int {
	t.Helper()
	vars := tablet.VttabletProcess.GetVars()
	require.NotNil(t, vars)
	byCaller, _ := vars["UserActiveReservedCount"].(map[string]any)
	total := 0
	for _, count := range byCaller {
		value, ok := count.(float64)
		require.True(t, ok, "unexpected UserActiveReservedCount value %v", count)
		total += int(value)
	}
	return total
}
