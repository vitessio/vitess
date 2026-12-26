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
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/utils"
)

type consolidatorTestCase struct {
	tabletType           string
	tabletProcess        *cluster.VttabletProcess
	query                string
	expectConsolidations bool
}

var (
	clusterInstance *cluster.LocalProcessCluster
	vtParams        mysql.ConnParams
	KeyspaceName    = "ks"
	Cell            = "test"
	SchemaSQL       = `create table t1(
	id1 bigint,
	id2 bigint,
	primary key(id1)
) Engine=InnoDB;`

	VSchema = `
{
  "sharded": false,
  "vindexes": {
    "hash": {
      "type": "hash"
    }
  },
  "tables": {
    "t1": {}
  }
}`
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
		keyspace := &cluster.Keyspace{
			Name:      KeyspaceName,
			SchemaSQL: SchemaSQL,
			VSchema:   VSchema,
		}
		if err := clusterInstance.StartKeyspace(
			*keyspace,
			[]string{"-"},
			1, /*creates 1 replica tablet in addition to primary*/
			false,
			clusterInstance.Cell,
		); err != nil {
			return 1
		}

		// Start vtgate
		if err := clusterInstance.StartVtgate(); err != nil {
			return 1
		}

		vtParams = mysql.ConnParams{
			Host: clusterInstance.Hostname,
			Port: clusterInstance.VtgateMySQLPort,
		}

		conn, err := mysql.Connect(context.Background(), &vtParams)
		if err != nil {
			return 1
		}
		defer conn.Close()

		// Insert some test data.
		_, err = conn.ExecuteFetch(`insert into t1(id1, id2) values (1, 1)`, 1000, true)
		if err != nil {
			return 1
		}
		defer func() {
			conn.ExecuteFetch(`use @primary`, 1000, true)
			conn.ExecuteFetch(`delete from t1`, 1000, true)
		}()

		return m.Run()
	}()
	os.Exit(exitCode)
}

func TestConsolidatorEnabledByDefault(t *testing.T) {
	testConsolidator(t, []consolidatorTestCase{
		{
			"@primary",
			clusterInstance.Keyspaces[0].Shards[0].PrimaryTablet().VttabletProcess,
			`select id2 from t1 where sleep(2) = 0 order by id1 asc limit 1`,
			true,
		},
		{
			"@replica",
			clusterInstance.Keyspaces[0].Shards[0].Replica().VttabletProcess,
			`select id2 from t1 where sleep(2) = 0 order by id1 asc limit 1`,
			true,
		},
	})
}

func TestConsolidatorEnabledWithDirective(t *testing.T) {
	testConsolidator(t, []consolidatorTestCase{
		{
			"@primary",
			clusterInstance.Keyspaces[0].Shards[0].PrimaryTablet().VttabletProcess,
			`select /*vt+ CONSOLIDATOR=enabled */ id2 from t1 where sleep(2) = 0 order by id1 asc limit 1`,
			true,
		},
		{
			"@replica",
			clusterInstance.Keyspaces[0].Shards[0].Replica().VttabletProcess,
			`select /*vt+ CONSOLIDATOR=enabled */ id2 from t1 where sleep(2) = 0 order by id1 asc limit 1`,
			true,
		},
	})
}

func TestConsolidatorDisabledWithDirective(t *testing.T) {
	testConsolidator(t, []consolidatorTestCase{
		{
			"@primary",
			clusterInstance.Keyspaces[0].Shards[0].PrimaryTablet().VttabletProcess,
			`select /*vt+ CONSOLIDATOR=disabled */ id2 from t1 where sleep(2) = 0 order by id1 asc limit 1`,
			false,
		},
		{
			"@replica",
			clusterInstance.Keyspaces[0].Shards[0].Replica().VttabletProcess,
			`select /*vt+ CONSOLIDATOR=disabled */ id2 from t1 where sleep(2) = 0 order by id1 asc limit 1`,
			false,
		},
	})
}

func TestConsolidatorEnabledReplicasWithDirective(t *testing.T) {
	testConsolidator(t, []consolidatorTestCase{
		{
			"@primary",
			clusterInstance.Keyspaces[0].Shards[0].PrimaryTablet().VttabletProcess,
			`select /*vt+ CONSOLIDATOR=enabled_replicas */ id2 from t1 where sleep(2) = 0 order by id1 asc limit 1`,
			false,
		},
		{
			"@replica",
			clusterInstance.Keyspaces[0].Shards[0].Replica().VttabletProcess,
			`select /*vt+ CONSOLIDATOR=enabled_replicas */ id2 from t1 where sleep(2) = 0 order by id1 asc limit 1`,
			true,
		},
	})
}

// TestConsolidatorWithConnectionSettings checks that reads that run with different session settings aren't
// consolidated, and that reads with the same settings still are. VTGate can't put time_zone in a SET_VAR hint, so it
// sends these reads with the session's settings, and vttablet runs them on a pool connection with those settings.
// A read that joined another one with a different time zone would get the other one's result.
func TestConsolidatorWithConnectionSettings(t *testing.T) {
	const query = `select id2, from_unixtime(0) from t1 where sleep(2) = 0 order by id1 asc limit 1`
	primary := clusterInstance.Keyspaces[0].Shards[0].PrimaryTablet().VttabletProcess
	// settingsConsolidations counts the consolidations of this query with connection settings, whose keys start
	// with the settings.
	settingsConsolidations := func(t *testing.T) int {
		consolidations, err := primary.GetConsolidations()
		require.NoError(t, err)
		total := 0
		for key, count := range consolidations {
			if strings.HasPrefix(key, "/* settings ") && strings.Contains(key, "from_unixtime") {
				total += count
			}
		}
		return total
	}
	// readConcurrently runs the query at once on a connection for each time zone, and returns the value of
	// from_unixtime(0) that each connection got.
	readConcurrently := func(t *testing.T, workload string, timeZones ...string) []string {
		conns := make([]*mysql.Conn, len(timeZones))
		for i, timeZone := range timeZones {
			conn, err := mysql.Connect(t.Context(), &vtParams)
			require.NoError(t, err)
			t.Cleanup(conn.Close)
			utils.Exec(t, conn, "use @primary")
			utils.Exec(t, conn, "set workload = "+workload)
			utils.Exec(t, conn, fmt.Sprintf("set time_zone = '%s'", timeZone))
			conns[i] = conn
		}
		values := make([]string, len(conns))
		errs := make(chan error, len(conns))
		var wg sync.WaitGroup
		for i, conn := range conns {
			wg.Go(func() {
				qr, err := conn.ExecuteFetch(query, 1000, true)
				if err == nil && len(qr.Rows) == 1 {
					values[i] = qr.Rows[0][1].ToString()
				}
				errs <- err
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
		return values
	}

	t.Run("different time zones", func(t *testing.T) {
		values := readConcurrently(t, "oltp", "+00:00", "+05:00")
		assert.Equal(t, []string{"1970-01-01 00:00:00", "1970-01-01 05:00:00"}, values)
	})
	t.Run("same time zone", func(t *testing.T) {
		before := settingsConsolidations(t)
		values := readConcurrently(t, "oltp", "+05:00", "+05:00")
		assert.Equal(t, []string{"1970-01-01 05:00:00", "1970-01-01 05:00:00"}, values)
		assert.Greater(t, settingsConsolidations(t), before, "the reads with the same time zone weren't consolidated")
	})
	// The stream consolidator doesn't record on the consolidations page, so only the values are checked.
	t.Run("different time zones, olap", func(t *testing.T) {
		values := readConcurrently(t, "olap", "+00:00", "+05:00")
		assert.Equal(t, []string{"1970-01-01 00:00:00", "1970-01-01 05:00:00"}, values)
	})
}

func testConsolidator(t *testing.T, testCases []consolidatorTestCase) {
	for _, testCase := range testCases {
		t.Run(fmt.Sprintf("%s%s", testCase.query, testCase.tabletType), func(t *testing.T) {
			// Create a connection.
			conn1, err := mysql.Connect(t.Context(), &vtParams)
			require.NoError(t, err)
			utils.Exec(t, conn1, "use "+testCase.tabletType)
			defer conn1.Close()

			// Create another connection.
			conn2, err := mysql.Connect(t.Context(), &vtParams)
			require.NoError(t, err)
			utils.Exec(t, conn2, "use "+testCase.tabletType)
			defer conn2.Close()

			// Create a channel for query results.
			qrCh := make(chan *sqltypes.Result, 2)
			defer close(qrCh)

			execAsync := func(conn *mysql.Conn, query string, qrCh chan *sqltypes.Result) {
				go func() {
					qrCh <- utils.Exec(t, conn, query)
				}()
			}

			// Check initial consolidations.
			consolidations, err := testCase.tabletProcess.GetConsolidations()
			require.NoError(t, err, "Failed to get consolidations.")
			count := consolidations[testCase.query]

			// Send two identical async queries in quick succession.
			execAsync(conn1, testCase.query, qrCh)
			execAsync(conn2, testCase.query, qrCh)

			// Wait for results, verify they are the same.
			qr1 := <-qrCh
			qr2 := <-qrCh
			diff := cmp.Diff(fmt.Sprintf("%v", qr1.Rows), fmt.Sprintf("%v", qr2.Rows))
			require.Empty(t, diff, "Expected query results to be equal but they are different.")

			// Verify the query was (or was not) consolidated.
			consolidations, err = testCase.tabletProcess.GetConsolidations()
			require.NoError(t, err, "Failed to get consolidations.")
			if testCase.expectConsolidations {
				require.Greater(
					t,
					consolidations[testCase.query],
					count,
					"Expected query `%s` to be consolidated on %s tablet.",
					testCase.query,
					testCase.tabletType,
				)
			} else {
				require.Equal(
					t,
					count,
					consolidations[testCase.query],
					"Did not expect query `%s` to be consolidated on %s tablet.",
					testCase.query,
					testCase.tabletType,
				)
			}
		})
	}
}
