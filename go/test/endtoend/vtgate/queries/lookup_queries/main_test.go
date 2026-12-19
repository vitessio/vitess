/*
Copyright 2022 The Vitess Authors.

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

package vtgate

import (
	_ "embed"
	"flag"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/endtoend/utils"

	"vitess.io/vitess/go/vt/vtgate/planbuilder"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/test/endtoend/cluster"
)

var (
	clusterInstance *cluster.LocalProcessCluster
	vtParams        mysql.ConnParams
	mysqlParams     mysql.ConnParams
	shardedKs       = "ks"

	shardedKsShards = []string{"-19a0", "19a0-20", "20-20c0", "20c0-"}
	Cell            = "test"
	//go:embed schema.sql
	shardedSchemaSQL string

	//go:embed vschema.json
	shardedVSchema string
)

func TestMain(m *testing.M) {
	flag.Parse()

	exitCode := func() int {
		clusterInstance = cluster.NewCluster(Cell, "localhost")
		defer clusterInstance.Teardown()

		// Start topo server
		err := clusterInstance.StartTopo()
		if err != nil {
			return 1
		}

		// Start keyspace
		sKs := &cluster.Keyspace{
			Name:      shardedKs,
			SchemaSQL: shardedSchemaSQL,
			VSchema:   shardedVSchema,
		}

		err = clusterInstance.StartKeyspace(*sKs, shardedKsShards, 0, false, clusterInstance.Cell)
		if err != nil {
			return 1
		}

		err = clusterInstance.VtctldClientProcess.ExecuteCommand("RebuildVSchemaGraph")
		if err != nil {
			return 1
		}

		// Start vtgate
		clusterInstance.VtGatePlannerVersion = planbuilder.Gen4 // enable Gen4 planner.
		err = clusterInstance.StartVtgate()
		if err != nil {
			return 1
		}
		vtParams = mysql.ConnParams{
			Host: clusterInstance.Hostname,
			Port: clusterInstance.VtgateMySQLPort,
		}

		conn, closer, err := utils.NewMySQL(clusterInstance, shardedKs, shardedSchemaSQL)
		if err != nil {
			fmt.Println(err)
			return 1
		}
		defer closer()
		mysqlParams = conn
		return m.Run()
	}()
	os.Exit(exitCode)
}

func start(t *testing.T) (utils.MySQLCompare, func()) {
	mcmp, err := utils.NewMySQLCompare(t, vtParams, mysqlParams)
	require.NoError(t, err)
	deleteAll := func() {
		_, _ = utils.ExecAllowError(t, mcmp.VtConn, "set workload = oltp")

		tables := []string{"user", "lookup", "lookup_unique"}
		for _, table := range tables {
			_, _ = mcmp.ExecAndIgnore("delete from " + table)
		}
		utils.Exec(t, mcmp.MySQLConn, "delete from ref")
		for _, shard := range clusterInstance.Keyspaces[0].Shards {
			_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("delete from ref", shardedKs, true)
			require.NoError(t, err)
		}
	}

	deleteAll()

	return mcmp, func() {
		deleteAll()
		mcmp.Close()
	}
}

func TestLookupQueries(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec(`insert into user 
    (id, lookup,   lookup_unique) values 
	(1, 'apa',    'apa'), 
	(2, 'apa',    'bandar'), 
	(3, 'monkey', 'monkey')`)

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)

			mcmp.AssertMatches("select id from user where lookup = 'apa'", "[[INT64(1)] [INT64(2)]]")
			mcmp.AssertMatches("select id from user where lookup = 'not there'", "[]")
			mcmp.AssertMatchesNoOrder("select id from user where lookup in ('apa', 'monkey')", "[[INT64(1)] [INT64(2)] [INT64(3)]]")
			mcmp.AssertMatches("select count(*) from user where lookup in ('apa', 'monkey')", "[[INT64(3)]]")

			mcmp.AssertMatches("select id from user where lookup_unique = 'apa'", "[[INT64(1)]]")
			mcmp.AssertMatches("select id from user where lookup_unique = 'not there'", "[]")
			mcmp.AssertMatchesNoOrder("select id from user where lookup_unique in ('apa', 'bandar')", "[[INT64(1)] [INT64(2)]]")
			mcmp.AssertMatches("select count(*) from user where lookup_unique in ('apa', 'monkey', 'bandar')", "[[INT64(3)]]")
		})
	}
}

// The non-planable lookup resolves IN itself. A miss must still bind the list
// for any-shard execution and return reference rows in either workload mode.
func TestReferenceUnionLookupMissINValues(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (100)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (100)", shardedKs, true)
		require.NoError(t, err)
	}
	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			mcmp.AssertMatches("select id from ref union all select id from user where lookup_non_planable in ('not there', 'also missing')", "[[INT64(100)]]")
			mcmp.AssertMatches("select id from ref union select id from user where lookup_non_planable in ('not there', 'also missing')", "[[INT64(100)]]")
			mcmp.AssertMatches("select id from ref where id in (select id from (select id from ref union all select id from user where lookup_non_planable in ('not there', 'also missing')) x)", "[[INT64(100)]]")
			mcmp.AssertMatches("select id from ref where id in (select id from (select id from ref union all select id from user where lookup_unique = 'not there') x)", "[[INT64(100)]]")
			mcmp.AssertMatches("select id from user where lookup_non_planable in ('not there', 'also missing')", "[]")
		})
	}
}
