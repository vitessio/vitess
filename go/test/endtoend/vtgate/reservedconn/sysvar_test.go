/*
Copyright 2020 The Vitess Authors.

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

package reservedconn

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/utils"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
)

func TestSetSysVarSingle(t *testing.T) {
	ctx := t.Context()
	type queriesWithExpectations struct {
		name, expr string
		expected   []string
	}

	queries := []queriesWithExpectations{{
		name:     "default_storage_engine", // ignored
		expr:     "INNODB",
		expected: []string{`[[VARCHAR("InnoDB")]]`},
	}, {
		name:     "character_set_client", // check and ignored
		expr:     "utf8mb4",
		expected: []string{`[[VARCHAR("utf8mb4")]]`, `[[VARCHAR("utf8")]]`},
	}, {
		name:     "character_set_client", // ignored so will keep the actual value
		expr:     "@charvar",
		expected: []string{`[[VARCHAR("utf8mb4")]]`, `[[VARCHAR("utf8")]]`},
	}, {
		name:     "time_zone", // use reserved conn; an identifier value is the string of its name, keyword or not
		expr:     "SYSTEM",
		expected: []string{`[[VARCHAR("SYSTEM")]]`},
	}, {
		name:     "sql_mode", // use reserved conn
		expr:     "''",
		expected: []string{`[[VARCHAR("")]]`},
	}, {
		name:     "sql_mode", // use reserved conn
		expr:     `concat(@@sql_mode,"NO_ZERO_DATE")`,
		expected: []string{`[[VARCHAR("NO_ZERO_DATE")]]`},
	}, {
		name:     "sql_mode", // use reserved conn
		expr:     "@@sql_mode",
		expected: []string{`[[VARCHAR("NO_ZERO_DATE")]]`},
	}, {
		name:     "SQL_SAFE_UPDATES", // use reserved conn
		expr:     "1",
		expected: []string{"[[INT64(1)]]"},
	}, {
		name:     "sql_auto_is_null", // ignored so will keep the actual value
		expr:     "on",
		expected: []string{`[[INT64(0)]]`},
	}, {
		name:     "sql_notes", // use reserved conn
		expr:     "off",
		expected: []string{"[[INT64(0)]]"},
	}}

	conn, err := mysql.Connect(ctx, &vtParams)

	require.NoError(t, err)
	defer conn.Close()

	for i, q := range queries {
		query := fmt.Sprintf("set %s = %s", q.name, q.expr)
		t.Run(fmt.Sprintf("%d-%s", i, query), func(t *testing.T) {
			utils.Exec(t, conn, query)
			utils.AssertMatchesAny(t, conn, "select @@"+q.name, q.expected...)
		})
	}
}

func TestSetSystemVariable(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "set session sql_mode = 'NO_ZERO_DATE', session default_week_format = 1")
	q := `select str_to_date('00/00/0000', '%m/%d/%Y'), WEEK('2008-02-20')`
	utils.AssertMatches(t, conn, q, `[[NULL INT64(8)]]`)

	utils.AssertMatches(t, conn, "select @@sql_mode", `[[VARCHAR("NO_ZERO_DATE")]]`)
	utils.Exec(t, conn, "set @@sql_mode = '', session default_week_format = 0")

	utils.AssertMatches(t, conn, q, `[[DATE("0000-00-00") INT64(7)]]`)

	utils.Exec(t, conn, "SET @@SESSION.sql_mode = CONCAT(CONCAT(@@sql_mode, ',STRICT_ALL_TABLES'), ',NO_AUTO_VALUE_ON_ZERO'),  @@SESSION.sql_auto_is_null = 0, @@SESSION.wait_timeout = 2147483")
	utils.AssertMatches(t, conn, "select @@sql_mode", `[[VARCHAR(",STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO")]]`)
}

func TestSetSystemVarWithTxFailure(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "insert into test (id, val1) values (80, null)")

	// before changing any settings, let's confirm sql_safe_updates value
	utils.AssertMatches(t, conn, `select @@sql_safe_updates from test where id = 80`, `[[INT64(0)]]`)

	utils.Exec(t, conn, "set sql_safe_updates = 1")
	utils.Exec(t, conn, "begin")

	qr := utils.Exec(t, conn, "select connection_id() from test where id = 80")

	// kill the mysql connection shard which has transaction open.
	vttablet1 := clusterInstance.Keyspaces[0].Shards[0].PrimaryTablet() // 80-
	vttablet1.VttabletProcess.QueryTablet("kill "+qr.Rows[0][0].ToString(), keyspaceName, false)

	// transaction fails on commit - we should no longer be in a transaction
	_, err = conn.ExecuteFetch("commit", 1, true)
	require.Error(t, err)

	// we still want to have our system setting applied
	utils.AssertMatches(t, conn, `select @@sql_safe_updates`, `[[INT64(1)]]`)
}

func TestSetSystemVarWithConnectionTimeout(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()
	utils.Exec(t, conn, "delete from test")

	utils.Exec(t, conn, "insert into test (id, val1) values (80, null)")
	utils.Exec(t, conn, "set sql_safe_updates = 1")
	utils.AssertMatches(t, conn, "select @@sql_safe_updates from test where id = 80", "[[INT64(1)]]")

	// Connection timeout.
	time.Sleep(10 * time.Second)

	// connection has timed out, but vtgate will recreate the connection for us
	utils.AssertMatches(t, conn, "select @@sql_safe_updates from test where id = 80", "[[INT64(1)]]")
}

func TestSetSystemVariableAndThenSuccessfulTx(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()
	utils.Exec(t, conn, "delete from test")

	utils.Exec(t, conn, "set sql_safe_updates = 1")
	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "insert into test (id, val1) values (80, null)")
	utils.Exec(t, conn, "commit")
	utils.AssertMatches(t, conn, "select id, val1 from test", "[[INT64(80) NULL]]")
	utils.AssertMatches(t, conn, "select @@sql_safe_updates", "[[INT64(1)]]")
}

func TestSetSystemVariableAndThenSuccessfulAutocommitDML(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()
	utils.Exec(t, conn, `delete from test`)

	utils.Exec(t, conn, `set sql_safe_updates = 1`)

	utils.Exec(t, conn, `insert into test (id, val1) values (80, null)`)
	utils.AssertMatches(t, conn, `select id, val1 from test`, `[[INT64(80) NULL]]`)
	utils.AssertMatches(t, conn, `select @@sql_safe_updates`, `[[INT64(1)]]`)

	utils.Exec(t, conn, `update test set val2 = 2 where val1 is null`)
	utils.AssertMatches(t, conn, `select id, val1, val2 from test`, `[[INT64(80) NULL INT32(2)]]`)
	utils.AssertMatches(t, conn, `select @@sql_safe_updates`, `[[INT64(1)]]`)

	utils.Exec(t, conn, `update test set val1 = 'text' where val1 is null`)
	utils.AssertMatches(t, conn, `select id, val1, val2 from test`, `[[INT64(80) VARCHAR("text") INT32(2)]]`)
	utils.AssertMatches(t, conn, `select @@sql_safe_updates`, `[[INT64(1)]]`)

	utils.Exec(t, conn, `delete from test where val1 = 'text'`)
	utils.AssertMatches(t, conn, `select id, val1, val2 from test`, `[]`)
	utils.AssertMatches(t, conn, `select @@sql_safe_updates`, `[[INT64(1)]]`)
}

// This test ensures that when autocommit is disabled, `SET` commands do not
// cause an implicit transaction to be started.
//
// We test this via `set session transaction isolation level` because
// changing the session transaction isolation level affects only the next
// transaction that's started.
func TestSetSystemVariableWithAutocommitDisabled(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()

	conn2, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn2.Close()

	utils.Exec(t, conn1, "delete from test")
	utils.Exec(t, conn1, "delete from test_vdx")

	utils.Exec(t, conn1, "set autocommit = 0")

	utils.Exec(t, conn1, "set session transaction isolation level read uncommitted")
	utils.AssertMatches(t, conn1, "select @@transaction_isolation", `[[VARCHAR("READ-UNCOMMITTED")]]`)

	utils.Exec(t, conn2, "begin")
	utils.Exec(t, conn2, "insert into test (id, val1) values (80, null)")

	utils.AssertMatches(t, conn1, "select id from test where id = 80", `[[INT64(80)]]`)
}

func TestStartTxAndSetSystemVariableAndThenSuccessfulCommit(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()
	utils.Exec(t, conn, "delete from test")

	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "set sql_safe_updates = 1")
	utils.Exec(t, conn, "insert into test (id, val1) values (54, null)")
	utils.Exec(t, conn, "commit")
	utils.AssertMatches(t, conn, "select id, val1 from test", "[[INT64(54) NULL]]")
	utils.AssertMatches(t, conn, "select @@sql_safe_updates", "[[INT64(1)]]")
}

func TestSetSystemVarAutocommitWithConnError(t *testing.T) {
	if clusterInstance.HasPartialKeyspaces {
		t.Skip("For partial keyspaces, kill is called on the source keyspace but queries execute on the target, so this test will fail")
	}
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "delete from test")
	utils.Exec(t, conn, "insert into test (id, val1) values (1, null), (4, null)")

	utils.Exec(t, conn, "set sql_safe_updates = 1") // this should force us into a reserved connection
	utils.AssertMatches(t, conn, "select id from test order by id", "[[INT64(1)] [INT64(4)]]")
	qr := utils.Exec(t, conn, "select connection_id() from test where id = 1")

	// kill the mysql connection shard which has transaction open.
	vttablet1 := clusterInstance.Keyspaces[0].Shards[0].PrimaryTablet() // -80
	_, err = vttablet1.VttabletProcess.QueryTablet("kill "+qr.Rows[0][0].ToString(), keyspaceName, false)
	require.NoError(t, err)

	// first query to 80- shard should pass
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 4", "[[INT64(4) NULL]]")

	// first query to -80 shard will fail, but vtgate will auto-retry for us
	utils.Exec(t, conn, "insert into test (id, val1) values (2, null)")
	utils.AssertMatches(t, conn, "select id from test where id = 2", "[[INT64(2)]]")
	utils.AssertMatches(t, conn, "select id, @@sql_safe_updates from test where id = 2", "[[INT64(2) INT64(1)]]")
}

func TestSetSystemVarInTxWithConnError(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "delete from test")
	utils.Exec(t, conn, "insert into test (id, val1) values (1, null), (4, null)")

	utils.Exec(t, conn, "set sql_safe_updates = 1") // this should force us into a reserved connection
	qr := utils.Exec(t, conn, "select connection_id() from test where id = 4")
	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "insert into test (id, val1) values (2, null)")

	// kill the mysql connection shard which has transaction open.
	vttablet1 := clusterInstance.Keyspaces[0].Shards[1].PrimaryTablet() // 80-
	_, err = vttablet1.VttabletProcess.QueryTablet("kill "+qr.Rows[0][0].ToString(), keyspaceName, false)
	require.NoError(t, err)

	// query to -80 shard should pass and remain in transaction.
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 2", "[[INT64(2) NULL]]")
	utils.Exec(t, conn, "rollback")
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 2", "[]")

	// first query to -80 shard will fail, but vtgate should retry once and succeed the second time
	utils.Exec(t, conn, "select @@sql_safe_updates from test where id = 4")

	// subsequent queries on 80- will pass
	utils.AssertMatches(t, conn, "select id, @@sql_safe_updates from test where id = 4", "[[INT64(4) INT64(1)]]")
}

func BenchmarkReservedConnFieldQuery(b *testing.B) {
	conn, err := mysql.Connect(context.Background(), &vtParams)
	require.NoError(b, err)
	defer conn.Close()

	utils.Exec(b, conn, "delete from test")
	utils.Exec(b, conn, "insert into test (id, val1) values (1, 'toto'), (4, 'tata')")

	// set sql_mode to empty to force the use of reserved connection
	utils.Exec(b, conn, "set sql_mode = ''")
	utils.AssertMatches(b, conn, "select 	@@sql_mode", `[[VARCHAR("")]]`)

	for b.Loop() {
		utils.Exec(b, conn, "select id, val1 from test")
	}
}

func TestEnableSystemSettings(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	// test set @@enable_system_settings to false and true
	utils.Exec(t, conn, "set enable_system_settings = false")
	utils.AssertMatches(t, conn, `select @@enable_system_settings`, `[[INT64(0)]]`)
	utils.Exec(t, conn, "set enable_system_settings = true")
	utils.AssertMatches(t, conn, `select @@enable_system_settings`, `[[INT64(1)]]`)

	// prepare the @@sql_mode variable
	utils.Exec(t, conn, "set sql_mode = 'NO_ZERO_DATE'")
	utils.AssertMatches(t, conn, "select 	@@sql_mode", `[[VARCHAR("NO_ZERO_DATE")]]`)

	// check disabling @@enable_system_settings
	utils.Exec(t, conn, "set enable_system_settings = false")
	utils.Exec(t, conn, "set sql_mode = ''")                                          // attempting to set @@sql_mode to an empty string
	utils.AssertMatches(t, conn, "select 	@@sql_mode", `[[VARCHAR("NO_ZERO_DATE")]]`) // @@sql_mode did not change

	// check enabling @@enable_system_settings
	utils.Exec(t, conn, "set enable_system_settings = true")
	utils.Exec(t, conn, "set sql_mode = ''")                              // changing @@sql_mode to empty string
	utils.AssertMatches(t, conn, "select 	@@sql_mode", `[[VARCHAR("")]]`) // @@sql_mode did change
}

// Tests type consitency through multiple queries
func TestSystemVariableType(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "delete from test")
	utils.Exec(t, conn, "insert into test (id, val1, val2, val3) values (1, null, 0, 0)")

	// regardless of the "from", the select @@autocommit should return the same type
	query1 := "select @@autocommit"
	query2 := "select @@autocommit from test"

	utils.Exec(t, conn, "set autocommit = false")
	assertResponseMatch(t, conn, query1, query2)

	utils.Exec(t, conn, "set autocommit = true")
	assertResponseMatch(t, conn, query1, query2)
}

func TestSysvarSocket(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	qr := utils.Exec(t, conn, "select @@socket")
	assert.Contains(t, fmt.Sprintf("%v", qr.Rows), "mysql.sock")

	_, err = utils.ExecAllowError(t, conn, "set socket = '/any/path'")
	require.Error(t, err)
	sqlErr, ok := err.(*sqlerror.SQLError)
	require.True(t, ok, "not a mysql error: %T", err)
	assert.Equal(t, sqlerror.ERIncorrectGlobalLocalVar, sqlErr.Number())
	assert.Equal(t, sqlerror.SSUnknownSQLState, sqlErr.SQLState())
	assert.Equal(t, "VT03010: variable 'socket' is a read only variable (errno 1238) (sqlstate HY000) during query: set socket = '/any/path'", sqlErr.Error())
}

func TestReservedConnInStreaming(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()
	utils.Exec(t, conn, "delete from test")

	utils.Exec(t, conn, "set workload = olap")
	utils.Exec(t, conn, "set sql_safe_updates = 1")
	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "insert into test (id, val1) values (80, null)")
	utils.Exec(t, conn, "commit")
	utils.AssertMatches(t, conn, "select id, val1 from test", "[[INT64(80) NULL]]")
	utils.AssertMatches(t, conn, "select @@sql_safe_updates", "[[INT64(1)]]")
}

func TestUnifiedOlapAndOltp(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "delete from test")
	checkOltpAndOlapInterchangingTx(t, conn)

	// modify some system settings to active reserved connection use.
	utils.Exec(t, conn, "set sql_safe_updates = 1")

	utils.Exec(t, conn, "delete from test")
	checkOltpAndOlapInterchangingTx(t, conn)
}

func checkOltpAndOlapInterchangingTx(t *testing.T, conn *mysql.Conn) {
	// start transaction in execute
	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "insert into test (id, val1) values (80, null)")

	// move to streaming
	utils.Exec(t, conn, "set workload = olap")

	// checking data in streaming
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 80", "[[INT64(80) NULL]]")

	// rollback the tx
	utils.Exec(t, conn, "rollback")
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 80", "[]")

	// move back to oltp
	utils.Exec(t, conn, "set workload = oltp")
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 80", "[]")

	// move to streaming and start transaction
	utils.Exec(t, conn, "set workload = olap")
	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "insert into test (id, val1) values (80, null)")

	// checking data in streaming
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 80", "[[INT64(80) NULL]]")

	// move back to oltp and commit the tx
	utils.Exec(t, conn, "set workload = oltp")
	utils.Exec(t, conn, "commit")

	// check in oltp
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 80", "[[INT64(80) NULL]]")

	// check in olap
	utils.Exec(t, conn, "set workload = oltp")
	utils.AssertMatches(t, conn, "select id, val1 from test where id = 80", "[[INT64(80) NULL]]")
}

func TestSysVarTxIsolation(t *testing.T) {
	t.Run("returns the default isolation level if unchanged", func(t *testing.T) {
		conn, err := mysql.Connect(t.Context(), &vtParams)
		require.NoError(t, err)
		defer conn.Close()

		utils.Exec(t, conn, "delete from test")
		utils.Exec(t, conn, "delete from test_vdx")

		// default from mysql
		utils.AssertMatches(t, conn, "select @@transaction_isolation", `[[VARCHAR("REPEATABLE-READ")]]`)
		// ensuring it goes to mysql
		utils.AssertContains(t, conn, "select @@transaction_isolation, connection_id()", `REPEATABLE-READ`)
		// second run, ensuring it has the same value.
		utils.AssertContains(t, conn, "select @@transaction_isolation, connection_id()", `REPEATABLE-READ`)

		// Switch to shard targeting
		utils.Exec(t, conn, "use `"+keyspaceName+":-80`")

		utils.AssertMatches(t, conn, "select @@transaction_isolation", `[[VARCHAR("REPEATABLE-READ")]]`)
		utils.AssertContains(t, conn, "select @@transaction_isolation, connection_id()", `REPEATABLE-READ`)
		utils.AssertContains(t, conn, "select @@transaction_isolation, connection_id()", `REPEATABLE-READ`)
	})

	t.Run("allows changing the isolation level via special syntax", func(t *testing.T) {
		conn, err := mysql.Connect(t.Context(), &vtParams)
		require.NoError(t, err)
		defer conn.Close()

		utils.Exec(t, conn, "delete from test")
		utils.Exec(t, conn, "delete from test_vdx")

		// setting to different value.
		utils.Exec(t, conn, "set session transaction isolation level read committed")

		utils.AssertMatches(t, conn, "select @@transaction_isolation", `[[VARCHAR("READ-COMMITTED")]]`)
		utils.AssertContains(t, conn, "select @@transaction_isolation, connection_id()", `READ-COMMITTED`)
		utils.AssertContains(t, conn, "select @@transaction_isolation, connection_id()", `READ-COMMITTED`)

		// Switch to shard targeting
		utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
		utils.AssertMatches(t, conn, "select @@transaction_isolation", `[[VARCHAR("READ-COMMITTED")]]`)

		utils.Exec(t, conn, "set session transaction isolation level read uncommitted")
		utils.AssertMatches(t, conn, "select @@transaction_isolation", `[[VARCHAR("READ-UNCOMMITTED")]]`)
	})

	t.Run("allows changing the isolation level via session variable", func(t *testing.T) {
		conn, err := mysql.Connect(t.Context(), &vtParams)
		require.NoError(t, err)
		defer conn.Close()

		utils.Exec(t, conn, "delete from test")
		utils.Exec(t, conn, "delete from test_vdx")

		// setting to different value.
		utils.Exec(t, conn, "set @@session.transaction_isolation = 'read-committed'")

		utils.AssertMatches(t, conn, "select @@transaction_isolation", `[[VARCHAR("READ-COMMITTED")]]`)
		utils.AssertContains(t, conn, "select @@transaction_isolation, connection_id()", `READ-COMMITTED`)
		utils.AssertContains(t, conn, "select @@transaction_isolation, connection_id()", `READ-COMMITTED`)

		// Switch to shard targeting
		utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
		utils.AssertMatches(t, conn, "select @@transaction_isolation", `[[VARCHAR("READ-COMMITTED")]]`)

		utils.Exec(t, conn, "set @@session.transaction_isolation = 'read-uncommitted'")
		utils.AssertMatches(t, conn, "select @@transaction_isolation", `[[VARCHAR("READ-UNCOMMITTED")]]`)
	})
}

// TestSysVarInnodbWaitTimeout tests the innodb_lock_wait_timeout system variable
func TestSysVarInnodbWaitTimeout(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	// default from mysql
	utils.AssertMatches(t, conn, "select @@innodb_lock_wait_timeout", `[[UINT64(20)]]`)
	utils.AssertMatches(t, conn, "select @@global.innodb_lock_wait_timeout", `[[UINT64(20)]]`)
	// ensuring it goes to mysql
	utils.AssertContains(t, conn, "select @@innodb_lock_wait_timeout", `UINT64(20)`)
	utils.AssertContains(t, conn, "select @@global.innodb_lock_wait_timeout", `UINT64(20)`)

	// setting to different value.
	utils.Exec(t, conn, "set @@innodb_lock_wait_timeout = 120")
	utils.AssertMatches(t, conn, "select @@innodb_lock_wait_timeout", `[[INT64(120)]]`)
	// ensuring it goes to mysql
	utils.AssertContains(t, conn, "select @@global.innodb_lock_wait_timeout, connection_id()", `UINT64(20)`)
	utils.AssertContains(t, conn, "select @@innodb_lock_wait_timeout, connection_id()", `INT64(120)`)
	// second run, to ensuring the setting is applied on the session and not just on next query after settings.
	utils.AssertContains(t, conn, "select @@innodb_lock_wait_timeout, connection_id()", `INT64(120)`)

	// changing setting to different value.
	utils.Exec(t, conn, "set @@innodb_lock_wait_timeout = 240")
	utils.AssertMatches(t, conn, "select @@innodb_lock_wait_timeout", `[[INT64(240)]]`)
	// ensuring it goes to mysql
	utils.AssertContains(t, conn, "select @@global.innodb_lock_wait_timeout, connection_id()", `UINT64(20)`)
	utils.AssertContains(t, conn, "select @@innodb_lock_wait_timeout, connection_id()", `INT64(240)`)
	// second run, to ensuring the setting is applied on the session and not just on next query after settings.
	utils.AssertContains(t, conn, "select @@innodb_lock_wait_timeout, connection_id()", `INT64(240)`)
}

// TestImplicitTxOnAutocommitOff verifies that vtgate only starts implicit
// transactions for statements that access real table data when autocommit=0,
// matching MySQL's behavior.
func TestImplicitTxOnAutocommitOff(t *testing.T) {
	tests := []struct {
		name     string
		query    string
		startsTx bool
	}{
		{
			name:     "SELECT from real table starts tx",
			query:    "select id from test where id = 1",
			startsTx: true,
		},
		{
			name:     "SELECT @@variable does not start tx",
			query:    "select @@autocommit",
			startsTx: false,
		},
		{
			name:     "SELECT 1 does not start tx",
			query:    "select 1",
			startsTx: false,
		},
		{
			name:     "SELECT from dual does not start tx",
			query:    "select 1 from dual",
			startsTx: false,
		},
		{
			name:     "INSERT starts tx",
			query:    "insert into test (id, val1) values (999, null)",
			startsTx: true,
		},
		{
			name:     "UPDATE starts tx",
			query:    "update test set val1 = 'x' where id = 999",
			startsTx: true,
		},
		{
			name:     "DELETE starts tx",
			query:    "delete from test where id = 999",
			startsTx: true,
		},
		{
			name:     "SET variable does not start tx",
			query:    "set sql_safe_updates = 1",
			startsTx: false,
		},
		{
			name:     "COMMIT does not start tx",
			query:    "commit",
			startsTx: false,
		},
		{
			name:     "ROLLBACK does not start tx",
			query:    "rollback",
			startsTx: false,
		},
		// SHOW commands that start implicit transactions (access information_schema / data dictionaries):
		{
			name:     "SHOW TABLES starts tx",
			query:    "show tables",
			startsTx: true,
		},
		{
			name:     "SHOW DATABASES starts tx",
			query:    "show databases",
			startsTx: true,
		},
		{
			name:     "SHOW COLUMNS starts tx",
			query:    "show columns from test",
			startsTx: true,
		},
		{
			name:     "SHOW INDEX starts tx",
			query:    "show index from test",
			startsTx: true,
		},
		{
			name:     "SHOW TABLE STATUS starts tx",
			query:    "show table status",
			startsTx: true,
		},
		{
			name:     "SHOW TRIGGERS starts tx",
			query:    "show triggers",
			startsTx: true,
		},
		{
			name:     "SHOW CHARSET starts tx",
			query:    "show charset",
			startsTx: true,
		},
		{
			name:     "SHOW COLLATION starts tx",
			query:    "show collation",
			startsTx: true,
		},
		{
			name:     "SHOW FUNCTION STATUS starts tx",
			query:    "show function status",
			startsTx: true,
		},
		{
			name:     "SHOW PROCEDURE STATUS starts tx",
			query:    "show procedure status",
			startsTx: true,
		},
		// SHOW commands that do NOT start implicit transactions (read server state only):
		{
			name:     "SHOW VARIABLES does not start tx",
			query:    "show variables like 'version'",
			startsTx: false,
		},
		{
			name:     "SHOW SESSION VARIABLES does not start tx",
			query:    "show session variables like 'version'",
			startsTx: false,
		},
		{
			name:     "SHOW GLOBAL VARIABLES does not start tx",
			query:    "show global variables like 'version'",
			startsTx: false,
		},
		{
			name:     "SHOW STATUS does not start tx",
			query:    "show status like 'Uptime'",
			startsTx: false,
		},
		{
			name:     "SHOW GLOBAL STATUS does not start tx",
			query:    "show global status like 'Uptime'",
			startsTx: false,
		},
		{
			name:     "SHOW WARNINGS does not start tx",
			query:    "show warnings",
			startsTx: false,
		},
		{
			name:     "SHOW ENGINES does not start tx",
			query:    "show engines",
			startsTx: false,
		},
		{
			name:     "SHOW PLUGINS does not start tx",
			query:    "show plugins",
			startsTx: false,
		},
		{
			name:     "SHOW PRIVILEGES does not start tx",
			query:    "show privileges",
			startsTx: false,
		},
		{
			name:     "SHOW OPEN TABLES does not start tx",
			query:    "show open tables",
			startsTx: false,
		},
		// ShowCreate commands do not start implicit transactions.
		{
			name:     "SHOW CREATE TABLE does not start tx",
			query:    "show create table test",
			startsTx: false,
		},
		{
			name:     "SHOW CREATE DATABASE does not start tx",
			query:    "show create database " + keyspaceName,
			startsTx: false,
		},
		// Server-state SHOW commands are sent to MySQL as-is and do not start implicit transactions.
		{
			name:     "SHOW PROCESSLIST does not start tx",
			query:    "show processlist",
			startsTx: false,
		},
		{
			name:     "SHOW BINARY LOGS does not start tx",
			query:    "show binary logs",
			startsTx: false,
		},
		{
			name:     "SHOW GRANTS does not start tx",
			query:    "show grants",
			startsTx: false,
		},
		{
			name:     "SHOW ERRORS does not start tx",
			query:    "show errors",
			startsTx: false,
		},
		{
			name:     "SHOW EVENTS does not start tx",
			query:    "show events",
			startsTx: false,
		},
		{
			name:     "SHOW PROFILES does not start tx",
			query:    "show profiles",
			startsTx: false,
		},
		{
			name:     "SHOW REPLICA STATUS does not start tx",
			query:    "show replica status",
			startsTx: false,
		},
		{
			name:     "SHOW ENGINE INNODB STATUS does not start tx",
			query:    "show engine innodb status",
			startsTx: false,
		},
		{
			name:     "SHOW ENGINE ALL STATUS does not start tx",
			query:    "show engine all status",
			startsTx: false,
		},
		// Vitess-specific SHOW commands are handled internally by vtgate
		// and should not start implicit transactions.
		{
			name:     "SHOW VITESS_TABLETS does not start tx",
			query:    "show vitess_tablets",
			startsTx: false,
		},
		{
			name:     "SHOW VITESS_SHARDS does not start tx",
			query:    "show vitess_shards",
			startsTx: false,
		},
		{
			name:     "SHOW VITESS_TARGET does not start tx",
			query:    "show vitess_target",
			startsTx: false,
		},
		{
			name:     "SHOW VSCHEMA TABLES does not start tx",
			query:    "show vschema tables",
			startsTx: false,
		},
		{
			name:     "SHOW VSCHEMA KEYSPACES does not start tx",
			query:    "show vschema keyspaces",
			startsTx: false,
		},
		{
			name:     "SHOW VSCHEMA VINDEXES does not start tx",
			query:    "show vschema vindexes",
			startsTx: false,
		},
		{
			name:     "SHOW KEYSPACES does not start tx",
			query:    "show keyspaces",
			startsTx: false,
		},
		{
			name:     "SHOW VITESS_MIGRATIONS does not start tx",
			query:    "show vitess_migrations",
			startsTx: false,
		},
		{
			name:     "SHOW VITESS_REPLICATION_STATUS does not start tx",
			query:    "show vitess_replication_status",
			startsTx: false,
		},
		{
			name:     "SHOW GLOBAL GTID_EXECUTED does not start tx",
			query:    "show global gtid_executed",
			startsTx: false,
		},
		{
			name:     "SHOW GLOBAL VGTID_EXECUTED does not start tx",
			query:    "show global vgtid_executed",
			startsTx: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := mysql.Connect(t.Context(), &vtParams)
			require.NoError(t, err)
			defer conn.Close()

			utils.Exec(t, conn, "delete from test")
			utils.Exec(t, conn, "delete from test_vdx")

			utils.Exec(t, conn, "set autocommit = 0")

			result := utils.Exec(t, conn, tc.query)

			inTx := result.StatusFlags&mysql.ServerStatusInTrans != 0
			if tc.startsTx {
				assert.True(t, inTx, "expected %q to start an implicit transaction", tc.query)
			} else {
				assert.False(t, inTx, "expected %q to NOT start an implicit transaction", tc.query)
			}
		})
	}

	t.Run("ROLLBACK TO SAVEPOINT returns an error when no transaction has been started", func(t *testing.T) {
		conn, err := mysql.Connect(t.Context(), &vtParams)
		require.NoError(t, err)
		defer conn.Close()

		utils.Exec(t, conn, "set autocommit = 0")

		_, err = utils.ExecAllowError(t, conn, "ROLLBACK TO SAVEPOINT sp1")
		require.Error(t, err)
		sqlErr, ok := err.(*sqlerror.SQLError)
		require.True(t, ok, "not a mysql error: %T", err)
		assert.Equal(t, sqlerror.ERSPDoesNotExist, sqlErr.Number())
		assert.Equal(t, sqlerror.SSClientError, sqlErr.SQLState())
		assert.Contains(t, sqlErr.Error(), "SAVEPOINT does not exist: ROLLBACK TO SAVEPOINT sp1 (errno 1305) (sqlstate 42000)")

		result := utils.Exec(t, conn, "select 1")
		inTx := result.StatusFlags&mysql.ServerStatusInTrans != 0
		assert.False(t, inTx, "expected ROLLBACK TO SAVEPOINT to not start a transaction")
	})

	t.Run("RELEASE SAVEPOINT returns an error when no transaction has been started", func(t *testing.T) {
		conn, err := mysql.Connect(t.Context(), &vtParams)
		require.NoError(t, err)
		defer conn.Close()

		utils.Exec(t, conn, "set autocommit = 0")

		_, err = utils.ExecAllowError(t, conn, "RELEASE SAVEPOINT sp1")
		require.Error(t, err)
		sqlErr, ok := err.(*sqlerror.SQLError)
		require.True(t, ok, "not a mysql error: %T", err)
		assert.Equal(t, sqlerror.ERSPDoesNotExist, sqlErr.Number())
		assert.Equal(t, sqlerror.SSClientError, sqlErr.SQLState())
		assert.Contains(t, sqlErr.Error(), "SAVEPOINT does not exist: RELEASE SAVEPOINT sp1 (errno 1305) (sqlstate 42000)")

		result := utils.Exec(t, conn, "select 1")
		inTx := result.StatusFlags&mysql.ServerStatusInTrans != 0
		assert.False(t, inTx, "expected RELEASE SAVEPOINT to not start a transaction")
	})
}

// connValue reads a variable from the MySQL connection that serves the
// session's current target, with the connection's id. vtgate answers
// @@variable from the session's settings, so the value comes from
// performance_schema, which only MySQL can answer.
func connValue(t *testing.T, conn *mysql.Conn, variable string) (value, connID string) {
	t.Helper()
	qr := utils.Exec(t, conn, "select variable_value, connection_id() from performance_schema.variables_by_thread where thread_id = ps_current_thread_id() and variable_name = '"+variable+"'")
	require.Len(t, qr.Rows, 1)
	return qr.Rows[0][0].ToString(), qr.Rows[0][1].ToString()
}

// TestTargetedSetReachesOtherConnections: a SET under one shard target
// reaches the reserved connection the session holds on another shard before
// its next query, and the temporary table on that connection survives.
func TestTargetedSetReachesOtherConnections(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	utils.Exec(t, conn, "create temporary table catchup_temp(id bigint primary key)")
	utils.Exec(t, conn, "insert into catchup_temp(id) values (1)")
	before, connID := connValue(t, conn, "time_zone")
	require.NotEqual(t, "+01:00", before)

	utils.Exec(t, conn, "use `"+keyspaceName+":80-`")
	utils.Exec(t, conn, "set time_zone = '+01:00'")

	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	value, id := connValue(t, conn, "time_zone")
	assert.Equal(t, "+01:00", value)
	assert.Equal(t, connID, id, "the same reserved connection")
	utils.AssertMatches(t, conn, "select id from catchup_temp", "[[INT64(1)]]")
}

// TestTargetedSetRefusedWithNoConnection: a targeted SET on a session with
// no connection on the target reaches MySQL, so a value MySQL refuses fails
// the SET and the session's next query works.
func TestTargetedSetRefusedWithNoConnection(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	_, err = utils.ExecAllowError(t, conn, "set time_zone = 'No/Such_Zone'")
	require.ErrorContains(t, err, "Unknown or incorrect time zone")
	utils.Exec(t, conn, "select id from test")
	utils.Exec(t, conn, "set time_zone = '+01:00'")
	value, _ := connValue(t, conn, "time_zone")
	assert.Equal(t, "+01:00", value)
}

// TestTargetedSetRefusedAfterTransactionEnds: a transaction's shard session
// stays in a reserved session after the transaction ends, with no connection.
// MySQL still refuses a targeted SET there, and the next query works.
func TestTargetedSetRefusedAfterTransactionEnds(t *testing.T) {
	for _, end := range []string{"commit", "rollback"} {
		t.Run(end, func(t *testing.T) {
			conn, err := mysql.Connect(t.Context(), &vtParams)
			require.NoError(t, err)
			t.Cleanup(conn.Close)

			utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
			utils.Exec(t, conn, "create temporary table ended_tx(id bigint)")
			utils.Exec(t, conn, "use `"+keyspaceName+":80-`")
			utils.Exec(t, conn, "begin")
			utils.Exec(t, conn, "select id from test")
			utils.Exec(t, conn, end)
			_, err = utils.ExecAllowError(t, conn, "set time_zone = 'No/Such_Zone'")
			require.ErrorContains(t, err, "Unknown or incorrect time zone")
			utils.Exec(t, conn, "select id from test")
		})
	}
}

// TestCatchUpInsideTransaction: a reserved connection that holds a
// transaction catches up inside it, MySQL accepts transaction_isolation there,
// and the connection holds the value after the commit.
func TestCatchUpInsideTransaction(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	utils.Exec(t, conn, "delete from test where id in (701, 705)")

	// A temporary table reserves a connection on each shard. Without one, the
	// tablet runs a transaction with settings on its settings pool and applies
	// the session's settings to it on every query.
	connIDs := map[string]string{}
	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
		utils.Exec(t, conn, "create temporary table catchup_tx(id bigint)")
		_, connIDs[shard] = connValue(t, conn, "transaction_isolation")
	}
	utils.Exec(t, conn, "use "+keyspaceName)
	// MySQL refuses explicit_defaults_for_timestamp inside a transaction even
	// when unchanged, so a catch-up inside one sends only what changed in it
	utils.Exec(t, conn, "set explicit_defaults_for_timestamp = 0")
	utils.Exec(t, conn, "begin")
	// the hash vindex maps 701 to -80 and 705 to 80-
	utils.Exec(t, conn, "insert into test(id) values (701), (705)")
	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	utils.Exec(t, conn, "set @@session.transaction_isolation = 'read-committed'")
	utils.Exec(t, conn, "use "+keyspaceName)
	utils.AssertMatches(t, conn, "select count(*) from test where id in (701, 705)", "[[INT64(2)]]")
	utils.Exec(t, conn, "set time_zone = '+01:00'")
	utils.AssertMatches(t, conn, "select count(*) from test where id in (701, 705)", "[[INT64(2)]]")

	utils.Exec(t, conn, "use `"+keyspaceName+":80-`")
	value, id := connValue(t, conn, "transaction_isolation")
	assert.Equal(t, "READ-COMMITTED", value)
	assert.Equal(t, connIDs["80-"], id, "the same reserved connection")

	utils.Exec(t, conn, "use "+keyspaceName)
	utils.Exec(t, conn, "commit")
	utils.Exec(t, conn, "delete from test where id in (701, 705)")
}

// TestFlagVariableCatchUp: SETs of different optimizer_switch flags all reach
// the reserved connection on -80 and the settings pool on 80-, as MySQL
// merges each assignment into the current flags. The settings pool applies
// the stored value to 80-'s query. An empty assignment changes nothing, and
// a binary string merges like any other.
func TestFlagVariableCatchUp(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	utils.Exec(t, conn, "create temporary table catchup_flags(id bigint)")
	utils.Exec(t, conn, "use "+keyspaceName)
	utils.Exec(t, conn, "set optimizer_switch = 'index_merge=off'")
	utils.Exec(t, conn, "set optimizer_switch = ''")
	utils.Exec(t, conn, "set optimizer_switch = binary 'mrr=off'")

	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
		value, _ := connValue(t, conn, "optimizer_switch")
		assert.Contains(t, value, "index_merge=off", shard)
		assert.Contains(t, value, "mrr=off", shard)
	}
}

// TestFlagVariableMergesOnSettingsPool: a reserved session that holds no
// reserved connection runs on the tablet's settings pool, which applies the
// stored list, so a SET merges into it as MySQL does.
func TestFlagVariableMergesOnSettingsPool(t *testing.T) {
	session := grpcSession(t, keyspaceName)
	grpcExec(t, session, "set optimizer_trace = 'enabled=on'")
	grpcExec(t, session, "select 1 from dual")
	grpcExec(t, session, "set optimizer_trace = 'one_line=on'")
	value, _ := grpcConnValue(t, session, "optimizer_trace")
	assert.Contains(t, value, "enabled=on")
	assert.Contains(t, value, "one_line=on")
	require.True(t, session.SessionPb().InReservedConn)
	for _, ss := range session.SessionPb().ShardSessions {
		assert.Zero(t, ss.ReservedId, ss.Target.Shard)
	}
}

// TestSetExplicitDefaultsInTransaction: a SET of explicit_defaults_for_timestamp
// inside a transaction fails with MySQL's 1766, stores nothing, and leaves
// the transaction and the connections' values as they were.
func TestSetExplicitDefaultsInTransaction(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	utils.Exec(t, conn, "delete from test where id in (702, 706)")

	before := map[string]string{}
	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
		utils.Exec(t, conn, "create temporary table explicit_tx(id bigint)")
		before[shard], _ = connValue(t, conn, "explicit_defaults_for_timestamp")
	}
	utils.Exec(t, conn, "use "+keyspaceName)
	utils.Exec(t, conn, "begin")
	// the hash vindex maps 702 to -80 and 706 to 80-
	utils.Exec(t, conn, "insert into test(id) values (702), (706)")
	_, err = utils.ExecAllowError(t, conn, "set explicit_defaults_for_timestamp = 1 - @@explicit_defaults_for_timestamp")
	require.ErrorContains(t, err, "(errno 1766)")
	utils.AssertMatches(t, conn, "select count(*) from test where id in (702, 706)", "[[INT64(2)]]")
	utils.Exec(t, conn, "commit")

	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
		value, _ := connValue(t, conn, "explicit_defaults_for_timestamp")
		assert.Equal(t, before[shard], value, shard)
	}
	utils.Exec(t, conn, "use "+keyspaceName)
	utils.Exec(t, conn, "delete from test where id in (702, 706)")

	// The marks rely on two MySQL facts. 1766 depends only on an open
	// transaction, not on what ran in it.
	tablet := clusterInstance.Keyspaces[0].Shards[0].PrimaryTablet()
	direct, err := utils.GetMySQLConn(tablet, "vt_"+keyspaceName)
	require.NoError(t, err)
	defer direct.Close()
	utils.Exec(t, direct, "begin")
	_, err = direct.ExecuteFetch("set explicit_defaults_for_timestamp = 1", 1, false)
	require.ErrorContains(t, err, "(errno 1766)")
	utils.Exec(t, direct, "rollback")

	// A list of flags that starts with default resets every other flag to
	// the global value in one assignment.
	global := utils.Exec(t, direct, "select @@global.optimizer_switch").Rows[0][0].ToString()
	require.Contains(t, global, "mrr_cost_based=on")
	require.Contains(t, global, "index_merge=on")
	utils.Exec(t, direct, "set optimizer_switch = 'mrr_cost_based=off'")
	utils.Exec(t, direct, "set optimizer_switch = 'default,index_merge=off'")
	session := utils.Exec(t, direct, "select @@session.optimizer_switch").Rows[0][0].ToString()
	assert.Equal(t, strings.Replace(global, "index_merge=on", "index_merge=off", 1), session)
}

// TestSetBeforeTransaction: a SET of explicit_defaults_for_timestamp in a
// transaction, on a reserved connection that was behind in its catch-up
// and isn't in the transaction yet, fails with 1766. The SET opens the
// transaction on the connection first, with the session's settings, so the
// value doesn't reach it in the catch-up, and the transaction carries on.
// The connection has the session's value after the rollback.
func TestSetBeforeTransaction(t *testing.T) {
	for _, targeted := range []bool{true, false} {
		t.Run(fmt.Sprintf("targeted=%v", targeted), func(t *testing.T) {
			conn, err := mysql.Connect(t.Context(), &vtParams)
			require.NoError(t, err)
			t.Cleanup(conn.Close)

			utils.Exec(t, conn, "set explicit_defaults_for_timestamp = 0")
			utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
			utils.Exec(t, conn, "create temporary table before_tx(id bigint)")
			// a SET on 80- leaves -80's reserved connection behind
			utils.Exec(t, conn, "use `"+keyspaceName+":80-`")
			utils.Exec(t, conn, "set default_week_format = 1")

			if targeted {
				utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
			} else {
				utils.Exec(t, conn, "use "+keyspaceName)
			}
			utils.Exec(t, conn, "begin")
			_, err = utils.ExecAllowError(t, conn, "set explicit_defaults_for_timestamp = 1")
			require.ErrorContains(t, err, "(errno 1766)")
			utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
			value, _ := connValue(t, conn, "explicit_defaults_for_timestamp")
			assert.Equal(t, "OFF", value, "the transaction keeps the session's value")
			utils.Exec(t, conn, "rollback")

			value, _ = connValue(t, conn, "explicit_defaults_for_timestamp")
			assert.Equal(t, "OFF", value)
		})
	}
}

// TestTargetedSetOpensTransaction: a targeted SET of
// explicit_defaults_for_timestamp in a transaction that hasn't reached the
// target yet opens the transaction there with the session's value, on the
// settings pool, and then fails with 1766. The transaction carries on with
// the session's value.
func TestTargetedSetOpensTransaction(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	utils.Exec(t, conn, "set explicit_defaults_for_timestamp = 0")
	utils.Exec(t, conn, "use `"+keyspaceName+":80-`")
	utils.Exec(t, conn, "begin")
	_, err = utils.ExecAllowError(t, conn, "set explicit_defaults_for_timestamp = 1")
	require.ErrorContains(t, err, "(errno 1766)")
	value, _ := connValue(t, conn, "explicit_defaults_for_timestamp")
	assert.Equal(t, "OFF", value)
	utils.Exec(t, conn, "rollback")
}

// TestInvalidReservedConnValueRecovers is #21150: a fresh session stores a
// value MySQL refuses, every query that reserves a connection fails with
// MySQL's error, and a corrective SET gets through and fixes the session.
// The probe compares the value with the variable's, so it stores '1x', which
// compares as 1, and not 'not-a-number', which compares as 0. vtgate answers
// select 1 itself, so the queries read a table.
func TestInvalidReservedConnValueRecovers(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	utils.Exec(t, conn, "set @@default_week_format = '1x'")
	_, err = utils.ExecAllowError(t, conn, "select id from test where id = 1")
	require.ErrorContains(t, err, "(errno 1232)")
	utils.Exec(t, conn, "set @@default_week_format = 1")
	utils.Exec(t, conn, "select id from test where id = 1")
}

// threadValue reads a variable of the MySQL connection connID, through a
// direct connection to the tablet's MySQL.
func threadValue(t *testing.T, direct *mysql.Conn, connID, variable string) string {
	t.Helper()
	qr := utils.Exec(t, direct, "select v.variable_value from performance_schema.variables_by_thread v join performance_schema.threads th on th.thread_id = v.thread_id where th.processlist_id = "+connID+" and v.variable_name = '"+variable+"'")
	require.Len(t, qr.Rows, 1)
	return qr.Rows[0][0].ToString()
}

// grpcSession returns a gRPC session with system settings enabled, which
// lets a test store a value the session's connections never checked, as a
// session that moved between vtgates can carry.
func grpcSession(t *testing.T, target string) *vtgateconn.VTGateSession {
	t.Helper()
	conn, err := cluster.DialVTGate(t.Context(), t.Name(), fmt.Sprintf("%s:%d", clusterInstance.Hostname, clusterInstance.VtgateGrpcPort), "", "")
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	session := conn.Session(target, nil)
	session.SessionPb().EnableSystemSettings = true
	// A gRPC session lives with the client, so closing the transport keeps
	// its reserved connections until the session is closed. The test's
	// context is done by the time cleanup runs.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = session.CloseSession(ctx)
	})
	return session
}

func grpcExec(t *testing.T, session *vtgateconn.VTGateSession, query string) *sqltypes.Result {
	t.Helper()
	qr, err := session.Execute(t.Context(), query, nil, false)
	require.NoError(t, err, query)
	return qr
}

// storeUnchecked stores a value in the session with no RPC, at a new version.
func storeUnchecked(session *vtgateconn.VTGateSession, name, value string) {
	pb := session.SessionPb()
	pb.SystemVariables[name] = value
	pb.SettingsVersion++
	pb.SystemVariableVersions[name] = pb.SettingsVersion
}

// grpcConnValue reads a variable of the MySQL connection that serves the
// session's target, with the connection's id.
func grpcConnValue(t *testing.T, session *vtgateconn.VTGateSession, variable string) (value, connID string) {
	t.Helper()
	qr := grpcExec(t, session, "select variable_value, connection_id() from performance_schema.variables_by_thread where thread_id = ps_current_thread_id() and variable_name = '"+variable+"'")
	require.Len(t, qr.Rows, 1)
	return qr.Rows[0][0].ToString(), qr.Rows[0][1].ToString()
}

// TestCombinedCatchUpFallsBack: when MySQL refuses a reserved connection's
// combined catch-up, each variable is sent alone. The accepted one applies,
// the query fails with MySQL's error, and a corrective SET recovers.
func TestCombinedCatchUpFallsBack(t *testing.T) {
	session := grpcSession(t, keyspaceName+":80-")
	grpcExec(t, session, "create temporary table fallback_temp(id bigint)")
	_, connID := grpcConnValue(t, session, "sql_safe_updates")
	grpcExec(t, session, "set sql_safe_updates = 0")
	grpcExec(t, session, "set time_zone = '+00:00'")

	storeUnchecked(session, "sql_safe_updates", "1")
	storeUnchecked(session, "time_zone", "'No/Such_Zone'")
	_, err := session.Execute(t.Context(), "select id from fallback_temp", nil, false)
	require.ErrorContains(t, err, "Unknown or incorrect time zone")

	direct, err := utils.GetMySQLConn(clusterInstance.Keyspaces[0].Shards[1].PrimaryTablet(), "vt_"+keyspaceName)
	require.NoError(t, err)
	defer direct.Close()
	assert.Equal(t, "ON", threadValue(t, direct, connID, "sql_safe_updates"), "applied alone")
	assert.Equal(t, "+00:00", threadValue(t, direct, connID, "time_zone"))

	grpcExec(t, session, "set time_zone = '+01:00'")
	grpcExec(t, session, "select id from fallback_temp")
	value, id := grpcConnValue(t, session, "time_zone")
	assert.Equal(t, "+01:00", value)
	assert.Equal(t, connID, id)
}

// TestSetRunsAfterRefusedCatchUp: a SET's send first catches up a
// connection that was behind. When MySQL refuses another variable, the SET
// runs anyway, and the connection stays behind, so a query fails with the
// refusal until a corrective SET.
func TestSetRunsAfterRefusedCatchUp(t *testing.T) {
	session := grpcSession(t, keyspaceName+":-80")
	grpcExec(t, session, "create temporary table behind_temp(id bigint)")
	grpcExec(t, session, "set default_week_format = 1")
	grpcExec(t, session, "set time_zone = '+00:00'")

	storeUnchecked(session, "time_zone", "'No/Such_Zone'")
	grpcExec(t, session, "set default_week_format = 2")
	_, err := session.Execute(t.Context(), "select id from behind_temp", nil, false)
	require.ErrorContains(t, err, "Unknown or incorrect time zone")

	grpcExec(t, session, "set time_zone = '+00:00'")
	grpcExec(t, session, "select id from behind_temp")
	value, _ := grpcConnValue(t, session, "default_week_format")
	assert.Equal(t, "2", value)
}

// TestStreamingCatchUp: a streaming query brings a behind reserved connection
// up to the session's settings before it runs.
func TestStreamingCatchUp(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	utils.Exec(t, conn, "create temporary table stream_temp(id bigint)")
	utils.Exec(t, conn, "set time_zone = '+00:00'")
	utils.Exec(t, conn, "use `"+keyspaceName+":-80@replica`")
	utils.Exec(t, conn, "set time_zone = '+01:00'")
	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	utils.Exec(t, conn, "set workload = olap")
	utils.Exec(t, conn, "select id from stream_temp")
	value, _ := connValue(t, conn, "time_zone")
	assert.Equal(t, "+01:00", value)
}

// TestSettingsPoolTransactionBadSet: in a transaction with no reserved
// connection, a SET of a value MySQL refuses fails with its error and stores
// nothing, and the transaction and the session keep working. A value MySQL
// accepts doesn't stay on the pooled connections after the commit.
func TestSettingsPoolTransactionBadSet(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	utils.Exec(t, conn, "delete from test where id in (703, 707)")

	utils.Exec(t, conn, "set sql_safe_updates = 0")
	utils.Exec(t, conn, "begin")
	// the hash vindex maps 703 to -80 and 707 to 80-
	utils.Exec(t, conn, "insert into test(id) values (703), (707)")
	_, err = utils.ExecAllowError(t, conn, "set time_zone = 'No/Such_Zone'")
	require.ErrorContains(t, err, "Unknown or incorrect time zone")
	utils.AssertMatches(t, conn, "select count(*) from test where id in (703, 707)", "[[INT64(2)]]")
	utils.Exec(t, conn, "set time_zone = '+05:00'")
	utils.AssertMatches(t, conn, "select count(*) from test where id in (703, 707)", "[[INT64(2)]]")
	utils.Exec(t, conn, "commit")
	utils.Exec(t, conn, "delete from test where id in (703, 707)")

	// the transaction ran on the tablet's transaction pool, so the check
	// does too
	other, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer other.Close()
	utils.Exec(t, other, "set sql_safe_updates = 0")
	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, other, "use `"+keyspaceName+":"+shard+"`")
		for range 5 {
			utils.Exec(t, other, "begin")
			value, _ := connValue(t, other, "time_zone")
			assert.NotEqual(t, "+05:00", value, shard)
			utils.Exec(t, other, "rollback")
		}
	}
}

// TestSettingsPoolTransactionPartlyRefusedSet: in a transaction with no
// reserved connection, a SET that -80 accepts and 80- refuses fails, and the
// session keeps the value, so -80's connection matches the session and 80-
// refuses the value again on its next statement, until a corrective SET.
// After the commit, the value doesn't reach another session through the
// tablet's pool.
func TestSettingsPoolTransactionPartlyRefusedSet(t *testing.T) {
	addTestZone(t)
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	utils.Exec(t, conn, "delete from test where id in (703, 707)")
	utils.Exec(t, conn, "set sql_safe_updates = 0")
	utils.Exec(t, conn, "begin")
	// the hash vindex maps 703 to -80 and 707 to 80-
	utils.Exec(t, conn, "insert into test(id) values (703), (707)")
	_, err = utils.ExecAllowError(t, conn, "set time_zone = 'Test/Zone'")
	require.ErrorContains(t, err, "Unknown or incorrect time zone")
	utils.AssertMatches(t, conn, "select @@time_zone", `[[VARCHAR("Test/Zone")]]`)
	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	value, _ := connValue(t, conn, "time_zone")
	assert.Equal(t, "Test/Zone", value, "-80's connection matches the session")
	utils.Exec(t, conn, "use `"+keyspaceName+":80-`")
	_, err = utils.ExecAllowError(t, conn, "select id from test where id = 707")
	require.ErrorContains(t, err, "Unknown or incorrect time zone")
	utils.Exec(t, conn, "use "+keyspaceName)

	utils.Exec(t, conn, "set time_zone = '+05:00'")
	utils.AssertMatches(t, conn, "select count(*) from test where id in (703, 707)", "[[INT64(2)]]")
	utils.Exec(t, conn, "commit")
	utils.Exec(t, conn, "delete from test where id in (703, 707)")

	other, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer other.Close()
	utils.Exec(t, other, "set sql_safe_updates = 0")
	utils.Exec(t, other, "use `"+keyspaceName+":-80`")
	for range 10 {
		utils.Exec(t, other, "begin")
		value, _ := connValue(t, other, "time_zone")
		assert.NotEqual(t, "Test/Zone", value)
		assert.NotEqual(t, "+05:00", value)
		utils.Exec(t, other, "rollback")
	}
}

// addTestZone adds the time zone Test/Zone to -80's MySQL only, so 80-
// refuses it.
func addTestZone(t *testing.T) {
	addZone(t, 0, "Test/Zone", 9999)
}

// addZone adds the time zone name to the MySQL of the keyspace's shard at
// index shard only, so the other shard refuses it.
func addZone(t *testing.T, shard int, name string, id int) {
	direct, err := utils.GetMySQLConn(clusterInstance.Keyspaces[0].Shards[shard].PrimaryTablet(), "")
	require.NoError(t, err)
	t.Cleanup(direct.Close)
	for _, sql := range []string{
		"set sql_log_bin = 0",
		fmt.Sprintf("insert into mysql.time_zone (Time_zone_id, Use_leap_seconds) values (%d, 'N')", id),
		fmt.Sprintf("insert into mysql.time_zone_name (Name, Time_zone_id) values ('%s', %d)", name, id),
		fmt.Sprintf("insert into mysql.time_zone_transition_type (Time_zone_id, Transition_type_id, Offset, Is_DST, Abbreviation) values (%d, 0, 3600, 0, 'TST')", id),
	} {
		utils.Exec(t, direct, sql)
	}
	t.Cleanup(func() {
		for _, table := range []string{"time_zone_transition_type", "time_zone_name", "time_zone"} {
			utils.Exec(t, direct, fmt.Sprintf("delete from mysql.%s where Time_zone_id = %d", table, id))
		}
	})
}

// TestRollbackToSavepointWithRefusedCatchUp: a ROLLBACK TO SAVEPOINT runs on
// each shard's connection in the transaction without its catch-up, so a
// shard whose MySQL refuses the session's time zone still rolls back, and
// the commit keeps no row the rollback undid.
func TestRollbackToSavepointWithRefusedCatchUp(t *testing.T) {
	addTestZone(t)
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	utils.Exec(t, conn, "delete from test where id in (701, 705)")

	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
		utils.Exec(t, conn, "create temporary table savepoint_temp(id bigint)")
	}
	utils.Exec(t, conn, "use "+keyspaceName)
	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "savepoint sp")
	// the hash vindex maps 701 to -80 and 705 to 80-
	utils.Exec(t, conn, "insert into test(id) values (701), (705)")
	// only -80 has Test/Zone
	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	utils.Exec(t, conn, "set time_zone = 'Test/Zone'")
	utils.Exec(t, conn, "use "+keyspaceName)
	utils.Exec(t, conn, "rollback to savepoint sp")
	utils.Exec(t, conn, "commit")

	other, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(other.Close)
	utils.AssertMatches(t, other, "select count(*) from test where id in (701, 705)", "[[INT64(0)]]")
}

// TestCorrectiveSetInTransaction: a reserved connection that is behind on a
// value its MySQL refuses joins the session's transaction for a corrective
// SET. The query that opens the transaction there belongs to the SET, so it
// runs after the refused catch-up, the SET goes through, and every
// connection gets its value.
func TestCorrectiveSetInTransaction(t *testing.T) {
	addTestZone(t)
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	utils.Exec(t, conn, "set time_zone = '+00:00'")
	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
		utils.Exec(t, conn, "create temporary table corrective_tx(id bigint)")
	}
	// -80 accepts Test/Zone, and 80-'s connection is left behind on it
	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	utils.Exec(t, conn, "set time_zone = 'Test/Zone'")
	utils.Exec(t, conn, "use "+keyspaceName)

	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "set time_zone = '+05:00'")
	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
		utils.Exec(t, conn, "select id from corrective_tx")
		value, _ := connValue(t, conn, "time_zone")
		assert.Equal(t, "+05:00", value, shard)
	}
	utils.Exec(t, conn, "rollback")
}

// TestAcceptedSettingSkippedInTransaction: 80-'s connection is behind on
// explicit_defaults_for_timestamp and on a time zone its MySQL refuses. A
// corrective SET in a transaction catches it up before the transaction
// opens there, and MySQL accepts explicit_defaults_for_timestamp alone.
// The next query in the transaction doesn't send that variable again,
// which MySQL refuses in a transaction whatever the value, so it runs.
func TestAcceptedSettingSkippedInTransaction(t *testing.T) {
	addTestZone(t)
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	utils.Exec(t, conn, "set time_zone = '+00:00'")
	for _, shard := range []string{"-80", "80-"} {
		utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
		utils.Exec(t, conn, "create temporary table accepted_tx(id bigint)")
	}
	utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
	utils.Exec(t, conn, "set explicit_defaults_for_timestamp = 0")
	// only -80 has Test/Zone
	utils.Exec(t, conn, "set time_zone = 'Test/Zone'")
	utils.Exec(t, conn, "use "+keyspaceName)

	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "set time_zone = '+05:00'")
	utils.Exec(t, conn, "use `"+keyspaceName+":80-`")
	utils.Exec(t, conn, "select id from accepted_tx")
	value, _ := connValue(t, conn, "explicit_defaults_for_timestamp")
	assert.Equal(t, "OFF", value)
	value, _ = connValue(t, conn, "time_zone")
	assert.Equal(t, "+05:00", value)
	utils.Exec(t, conn, "rollback")
}

// TestSetVarOnReservedConnections: on a vtgate that advertises MySQL
// 8.0, a SET of a variable a SET_VAR hint carries goes to the reserved
// connections. A value MySQL refuses fails the SET, and the reserved
// connection keeps working. An accepted value reaches a reserved connection.
// The lock connection doesn't get the SET, and catches up before its next
// lock function. With only a lock connection, a refused value doesn't fail
// that function, so release_lock() releases the lock.
func TestSetVarOnReservedConnections(t *testing.T) {
	connect := func(t *testing.T) *mysql.Conn {
		conn, err := mysql.Connect(t.Context(), &vtParams80)
		require.NoError(t, err)
		t.Cleanup(conn.Close)
		return conn
	}
	t.Run("refused with only a lock connection", func(t *testing.T) {
		conn := connect(t)
		utils.AssertMatches(t, conn, "select get_lock('setvar_lock', 1) from dual", "[[INT64(1)]]")
		utils.Exec(t, conn, "set optimizer_switch = 'bogus=on'")
		utils.AssertMatches(t, conn, "select release_lock('setvar_lock') from dual", "[[INT64(1)]]")
	})
	t.Run("unchecked list replaced", func(t *testing.T) {
		conn := connect(t)
		// no statement checks the first list, and the second replaces it
		utils.Exec(t, conn, "set optimizer_switch = 'bogus=on'")
		utils.Exec(t, conn, "set optimizer_switch = 'index_merge=off'")
		value, _ := connValue(t, conn, "optimizer_switch")
		assert.Contains(t, value, "index_merge=off", "MySQL ignores a hint with a bad flag")
		utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
		utils.Exec(t, conn, "create temporary table setvar_replaced(id bigint)")
		value, _ = connValue(t, conn, "optimizer_switch")
		assert.Contains(t, value, "index_merge=off")
	})
	t.Run("reserved connection", func(t *testing.T) {
		conn := connect(t)
		utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
		utils.Exec(t, conn, "create temporary table setvar_temp(id bigint primary key)")
		// the SETs target the keyspace, so they take the SET_VAR path
		utils.Exec(t, conn, "use "+keyspaceName)
		_, err := utils.ExecAllowError(t, conn, "set optimizer_switch = 'bogus=on'")
		require.ErrorContains(t, err, "can't be set to the value")
		utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
		utils.Exec(t, conn, "select id from setvar_temp")
		utils.Exec(t, conn, "use "+keyspaceName)
		utils.Exec(t, conn, "set optimizer_switch = 'index_merge=off'")
		utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
		value, _ := connValue(t, conn, "optimizer_switch")
		assert.Contains(t, value, "index_merge=off")
		utils.Exec(t, conn, "select id from setvar_temp")
	})
}

// TestSetRefusedWithoutPrivilege: vt_app lacks SESSION_VARIABLES_ADMIN, so
// MySQL refuses a set of min_examined_row_limit with 1227. The refused SET
// applies nothing, so the reserved connections keep working after it, and a
// later SET works, also on a connection that was behind at the refused SET.
func TestSetRefusedWithoutPrivilege(t *testing.T) {
	connect := func(t *testing.T) *mysql.Conn {
		conn, err := mysql.Connect(t.Context(), &vtParams)
		require.NoError(t, err)
		t.Cleanup(conn.Close)
		return conn
	}
	t.Run("connections at the session's settings", func(t *testing.T) {
		conn := connect(t)
		for _, shard := range []string{"-80", "80-"} {
			utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
			utils.Exec(t, conn, "create temporary table no_privilege(id bigint)")
		}
		utils.Exec(t, conn, "use "+keyspaceName)
		_, err := utils.ExecAllowError(t, conn, "set min_examined_row_limit = 10")
		require.ErrorContains(t, err, "SESSION_VARIABLES_ADMIN")
		for _, shard := range []string{"-80", "80-"} {
			utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
			utils.AssertMatches(t, conn, "select count(*) from no_privilege", "[[INT64(0)]]")
		}
		utils.Exec(t, conn, "use "+keyspaceName)
		utils.Exec(t, conn, "set time_zone = '+01:00'")
		for _, shard := range []string{"-80", "80-"} {
			utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
			utils.AssertMatches(t, conn, "select count(*) from no_privilege", "[[INT64(0)]]")
			value, _ := connValue(t, conn, "time_zone")
			assert.Equal(t, "+01:00", value, shard)
		}
	})
	t.Run("a connection behind", func(t *testing.T) {
		conn := connect(t)
		for _, shard := range []string{"-80", "80-"} {
			utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
			utils.Exec(t, conn, "create temporary table no_privilege(id bigint)")
		}
		// a targeted SET reaches -80 only, so 80- is behind
		utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
		utils.Exec(t, conn, "set sort_buffer_size = 300000")
		utils.Exec(t, conn, "use "+keyspaceName)
		_, err := utils.ExecAllowError(t, conn, "set min_examined_row_limit = 10")
		require.ErrorContains(t, err, "SESSION_VARIABLES_ADMIN")
		for _, shard := range []string{"-80", "80-"} {
			utils.Exec(t, conn, "use `"+keyspaceName+":"+shard+"`")
			utils.AssertMatches(t, conn, "select count(*) from no_privilege", "[[INT64(0)]]")
			value, _ := connValue(t, conn, "sort_buffer_size")
			assert.Equal(t, "300000", value, shard)
		}
		utils.Exec(t, conn, "use "+keyspaceName)
		utils.Exec(t, conn, "set min_examined_row_limit = 0")
		utils.Exec(t, conn, "use `"+keyspaceName+":80-`")
		utils.AssertMatches(t, conn, "select count(*) from no_privilege", "[[INT64(0)]]")
	})
}

// TestCatchUpSendsSQLModeFirst: a connection in a strict sql_mode catches up
// to a session that set a non-strict one and then a value MySQL accepts only
// outside strict mode. MySQL refuses the combined set, as it checks the value
// in the connection's strict mode, so each variable goes alone, sql_mode
// first, and the query runs.
func TestCatchUpSendsSQLModeFirst(t *testing.T) {
	session := grpcSession(t, keyspaceName+":-80")
	grpcExec(t, session, "create temporary table strict_temp1(id bigint)")
	grpcExec(t, session, "use `"+keyspaceName+":80-`")
	grpcExec(t, session, "create temporary table strict_temp2(id bigint)")
	grpcExec(t, session, "use "+keyspaceName)
	grpcExec(t, session, "set sql_mode = 'STRICT_ALL_TABLES'")
	grpcExec(t, session, "use `"+keyspaceName+":-80`")
	grpcExec(t, session, "set sql_mode = ''")
	grpcExec(t, session, "set default_week_format = 8")
	grpcExec(t, session, "use `"+keyspaceName+":80-`")

	grpcExec(t, session, "select id from strict_temp2")
	value, _ := grpcConnValue(t, session, "default_week_format")
	assert.Equal(t, "7", value, "MySQL truncates the value outside strict mode")
}

// TestCorrectiveSetOfExpression: the session stores a time_zone MySQL
// refuses, and -80, which holds keyspace ID 0 and so runs the probe of an
// untargeted SET, still holds '+00:00'. A corrective SET of an expression
// runs the probe after the refused catch-up, and judges the value against
// the stored one rather than -80's own, so it stores '+00:00' instead of
// reporting no change, and the next query runs.
func TestCorrectiveSetOfExpression(t *testing.T) {
	session := grpcSession(t, keyspaceName+":-80")
	grpcExec(t, session, "create temporary table expr_temp(id bigint)")
	grpcExec(t, session, "use "+keyspaceName)
	grpcExec(t, session, "set time_zone = '+00:00'")

	storeUnchecked(session, "time_zone", "'No/Such_Zone'")
	grpcExec(t, session, "set time_zone = concat('+00', ':00')")
	assert.Equal(t, "'+00:00'", session.SessionPb().SystemVariables["time_zone"])

	grpcExec(t, session, "use `"+keyspaceName+":-80`")
	grpcExec(t, session, "select id from expr_temp")
	value, _ := grpcConnValue(t, session, "time_zone")
	assert.Equal(t, "+00:00", value)
}

// TestSetOfEqualValueInSingleTransaction: a SINGLE transaction that wrote to
// one shard and read another sets sql_mode to the stored modes in another
// order, and time_zone to an expression of the stored value or another
// spelling of it. The probe counts each as no change, as on main, so nothing
// is sent, and the SET doesn't make the transaction write to the second
// shard.
func TestSetOfEqualValueInSingleTransaction(t *testing.T) {
	// 701 and 705 are on different shards, as are 703 and 707
	for name, sets := range map[string][4]string{
		"sql_mode":           {"set sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION'", "set sql_mode = 'NO_ENGINE_SUBSTITUTION,STRICT_ALL_TABLES'", "701", "705"},
		"time_zone":          {"set time_zone = '+1:00'", "set time_zone = concat('+01', ':00')", "703", "707"},
		"time_zone spelling": {"set time_zone = '+1:00'", "set time_zone = '+01:00'", "703", "707"},
	} {
		t.Run(name, func(t *testing.T) {
			session := grpcSession(t, keyspaceName)
			session.SessionPb().TransactionMode = vtgatepb.TransactionMode_SINGLE
			grpcExec(t, session, sets[0])
			grpcExec(t, session, "begin")
			grpcExec(t, session, "insert into test(id) values ("+sets[2]+")")
			grpcExec(t, session, "select id from test where id = "+sets[3])
			grpcExec(t, session, sets[1])
			grpcExec(t, session, "rollback")
		})
	}
}

// TestSetOfEqualValueBehindOnAnotherVariable: -80, which holds keyspace ID
// 0 and so runs the probe of an untargeted SET, is behind on a time_zone its
// MySQL refuses, but holds explicit_defaults_for_timestamp. In a
// transaction, a SET of that variable to an expression MySQL counts as
// equal is decided by the probe, so vtgate doesn't send it, which MySQL
// would refuse in a transaction whatever the value.
func TestSetOfEqualValueBehindOnAnotherVariable(t *testing.T) {
	session := grpcSession(t, keyspaceName+":-80")
	grpcExec(t, session, "create temporary table equal_behind(id bigint)")
	grpcExec(t, session, "use "+keyspaceName)
	grpcExec(t, session, "set explicit_defaults_for_timestamp = 0")
	storeUnchecked(session, "time_zone", "'No/Such_Zone'")

	grpcExec(t, session, "begin")
	grpcExec(t, session, "set explicit_defaults_for_timestamp = concat('of', 'f')")
	assert.Equal(t, "0", session.SessionPb().SystemVariables["explicit_defaults_for_timestamp"])
	grpcExec(t, session, "rollback")
}

// TestSetOfEqualSpellingInTransaction: in a transaction, a reserved
// connection holds the session's explicit_defaults_for_timestamp. A SET of
// another spelling of the same value is decided by the probe, which MySQL
// answers with no row, so vtgate doesn't send the set, which MySQL would
// refuse in a transaction whatever the value.
func TestSetOfEqualSpellingInTransaction(t *testing.T) {
	for _, values := range [][2]string{{"0", "'off'"}, {"0", "0.0"}, {"'OFF'", "0"}} {
		t.Run(values[0]+" then "+values[1], func(t *testing.T) {
			conn, err := mysql.Connect(t.Context(), &vtParams)
			require.NoError(t, err)
			t.Cleanup(conn.Close)
			utils.Exec(t, conn, "use `"+keyspaceName+":-80`")
			utils.Exec(t, conn, "create temporary table equal_spelling(id bigint)")
			utils.Exec(t, conn, "use "+keyspaceName)
			utils.Exec(t, conn, "set explicit_defaults_for_timestamp = "+values[0])
			utils.Exec(t, conn, "begin")
			utils.Exec(t, conn, "select id from test where id = 1")
			utils.Exec(t, conn, "set explicit_defaults_for_timestamp = "+values[1])
			utils.Exec(t, conn, "rollback")
		})
	}
}

// TestSetInUnjoinedTransaction: the session stores
// explicit_defaults_for_timestamp, and its transaction hasn't reached -80,
// which holds keyspace ID 0 and so runs the probe of an untargeted SET. The
// probe opens the transaction there with the session's settings. A SET of
// another spelling of the stored value changes nothing and stores nothing
// new.
func TestSetInUnjoinedTransaction(t *testing.T) {
	for name, prep := range unjoinedPreps() {
		t.Run(name, func(t *testing.T) {
			session := grpcSession(t, keyspaceName)
			grpcExec(t, session, "set explicit_defaults_for_timestamp = 0")
			for _, query := range prep {
				grpcExec(t, session, query)
			}
			grpcExec(t, session, "set explicit_defaults_for_timestamp = 0.0")
			assert.Equal(t, "0", session.SessionPb().SystemVariables["explicit_defaults_for_timestamp"])
			grpcExec(t, session, "select id from test where id = 703")
			grpcExec(t, session, "rollback")
		})
	}
}

// TestSetChangeInUnjoinedTransaction: the session stores
// explicit_defaults_for_timestamp, and its transaction hasn't reached -80,
// which runs the probe of an untargeted SET. A SET of another value fails
// with MySQL's 1766 and keeps the stored value, also when the session has no
// reserved connection and the probe runs on the tablet's settings pool.
func TestSetChangeInUnjoinedTransaction(t *testing.T) {
	for name, prep := range unjoinedPreps() {
		if !slices.Contains(prep, "begin") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			session := grpcSession(t, keyspaceName)
			grpcExec(t, session, "set explicit_defaults_for_timestamp = 0")
			for _, query := range prep {
				grpcExec(t, session, query)
			}
			_, err := session.Execute(t.Context(), "set explicit_defaults_for_timestamp = 1", nil, false)
			require.ErrorContains(t, err, "(errno 1766)")
			assert.Equal(t, "0", session.SessionPb().SystemVariables["explicit_defaults_for_timestamp"])
			grpcExec(t, session, "rollback")
		})
	}
}

// unjoinedPreps returns queries, by name, that leave a session without a
// transaction on -80.
func unjoinedPreps() map[string][]string {
	return map[string][]string{
		"no transaction":          {},
		"transaction":             {"begin"},
		"transaction on 80-":      {"begin", "select id from test where id = 707"},
		"reserved connection 80-": {"use `" + keyspaceName + ":80-`", "create temporary table unjoined(id bigint)", "use " + keyspaceName, "begin"},
		"reserved connection -80": {"use `" + keyspaceName + ":-80`", "create temporary table unjoined(id bigint)", "use " + keyspaceName, "begin"},
	}
}

// TestSetWithProbeShardBehind: both shards hold reserved connections, and a
// targeted SET of explicit_defaults_for_timestamp leaves one behind on it.
// In a transaction, an untargeted SET of another spelling of the stored
// value reaches neither as a set, and the connection that was behind gets
// the value in its catch-up before its next query.
func TestSetWithProbeShardBehind(t *testing.T) {
	for _, shards := range [][2]string{{"-80", "80-"}, {"80-", "-80"}} {
		holder, behind := shards[0], shards[1]
		t.Run("behind "+behind, func(t *testing.T) {
			session := grpcSession(t, keyspaceName)
			for _, shard := range []string{behind, holder} {
				grpcExec(t, session, "use `"+keyspaceName+":"+shard+"`")
				grpcExec(t, session, "create temporary table probe_behind(id bigint)")
			}
			grpcExec(t, session, "set explicit_defaults_for_timestamp = 0")
			grpcExec(t, session, "use "+keyspaceName)
			grpcExec(t, session, "begin")
			grpcExec(t, session, "set explicit_defaults_for_timestamp = 'off'")
			grpcExec(t, session, "use `"+keyspaceName+":"+behind+"`")
			value, _ := grpcConnValue(t, session, "explicit_defaults_for_timestamp")
			assert.Equal(t, "OFF", value)
			grpcExec(t, session, "rollback")
		})
	}
}

// TestSetVarAfterHintedValue: on a vtgate that advertises MySQL 8.0, a
// session with no reserved connection carries sql_safe_updates in a SET_VAR
// hint. The probe would run without the hint and read the connection's own
// value, so a SET back to that value is decided in vtgate, and reaches the
// next query.
func TestSetVarAfterHintedValue(t *testing.T) {
	for _, inTransaction := range []bool{false, true} {
		t.Run(fmt.Sprintf("in transaction=%v", inTransaction), func(t *testing.T) {
			conn, err := mysql.Connect(t.Context(), &vtParams80)
			require.NoError(t, err)
			t.Cleanup(conn.Close)
			utils.Exec(t, conn, "set sql_safe_updates = 1")
			if inTransaction {
				utils.Exec(t, conn, "begin")
				utils.Exec(t, conn, "select id from test where id = 703")
			}
			value, _ := connValue(t, conn, "sql_safe_updates")
			require.Equal(t, "ON", value)
			utils.Exec(t, conn, "set sql_safe_updates = 0")
			value, _ = connValue(t, conn, "sql_safe_updates")
			assert.Equal(t, "OFF", value)
			utils.Exec(t, conn, "rollback")
		})
	}
}

// TestSetRefusedByProbe: MySQL refuses the probe of an emoji time zone with
// 1267, as it can't compare it with @@time_zone. The settings it replays
// work, so the SET fails with that error and keeps the stored value, and
// the next query runs.
func TestSetRefusedByProbe(t *testing.T) {
	session := grpcSession(t, keyspaceName)
	grpcExec(t, session, "set time_zone = '+01:00'")
	_, err := session.Execute(t.Context(), "set time_zone = '🕐'", nil, false)
	require.ErrorContains(t, err, "(errno 1267)")
	assert.Equal(t, "'+01:00'", session.SessionPb().SystemVariables["time_zone"])
	grpcExec(t, session, "select id from test where id = 703")
}

// TestSettingsPoolTransactionProbeShardRefuses: in a transaction with no
// reserved connection, a SET that 80- accepts and -80 refuses fails, and the
// session keeps the value. -80 holds keyspace ID 0 and so runs the probe of
// the corrective SET, which fails there as each of its statements does with
// the stored value, so the corrective SET's value is decided in vtgate and
// the transaction carries on.
func TestSettingsPoolTransactionProbeShardRefuses(t *testing.T) {
	addZone(t, 1, "Other/Zone", 9998)
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	utils.Exec(t, conn, "delete from test where id in (703, 707)")
	utils.Exec(t, conn, "set sql_safe_updates = 0")
	utils.Exec(t, conn, "begin")
	// the hash vindex maps 703 to -80 and 707 to 80-
	utils.Exec(t, conn, "insert into test(id) values (703), (707)")
	_, err = utils.ExecAllowError(t, conn, "set time_zone = 'Other/Zone'")
	require.ErrorContains(t, err, "Unknown or incorrect time zone")
	utils.AssertMatches(t, conn, "select @@time_zone", `[[VARCHAR("Other/Zone")]]`)

	utils.Exec(t, conn, "set time_zone = '+05:00'")
	utils.AssertMatches(t, conn, "select count(*) from test where id in (703, 707)", "[[INT64(2)]]")
	utils.Exec(t, conn, "rollback")
}
