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

package misc

import (
	"database/sql"
	_ "embed"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/vt/sqlparser"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/endtoend/utils"
)

func start(t *testing.T) (utils.MySQLCompare, func()) {
	mcmp, err := utils.NewMySQLCompare(t, vtParams, mysqlParams)
	require.NoError(t, err)

	deleteAll := func() {
		tables := []string{"t1", "tbl", "unq_idx", "nonunq_idx", "tbl_enum_set", "uks.unsharded", "all_types", "cte_text"}
		for _, table := range tables {
			_, _ = mcmp.ExecAndIgnore("delete from " + table)
		}
	}

	deleteAll()

	return mcmp, func() {
		deleteAll()
		mcmp.Close()
	}
}

func TestBitVals(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (0,0)")

	mcmp.AssertMatches(`select b'1001', 0x9, B'010011011010'`, `[[VARBINARY("\t") VARBINARY("\t") VARBINARY("\x04\xda")]]`)
	mcmp.AssertMatches(`select b'1001', 0x9, B'010011011010' from t1`, `[[VARBINARY("\t") VARBINARY("\t") VARBINARY("\x04\xda")]]`)
	mcmp.AssertMatchesNoCompare(`select 1 + b'1001', 2 + 0x9, 3 + B'010011011010'`, `[[INT64(10) UINT64(11) INT64(1245)]]`, `[[INT64(10) UINT64(11) INT64(1245)]]`)
	mcmp.AssertMatchesNoCompare(`select 1 + b'1001', 2 + 0x9, 3 + B'010011011010' from t1`, `[[INT64(10) UINT64(11) INT64(1245)]]`, `[[INT64(10) UINT64(11) INT64(1245)]]`)
}

// TestTimeFunctionWithPrecision tests that inserting data with NOW(1) works as intended.
func TestTimeFunctionWithPrecision(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (1, NOW(1))")
	mcmp.Exec("insert into t1(id1, id2) values (2, NOW(2))")
	mcmp.Exec("insert into t1(id1, id2) values (3, NOW())")
}

func TestHexVals(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (0,0)")

	mcmp.AssertMatches(`select x'09', 0x9`, `[[VARBINARY("\t") VARBINARY("\t")]]`)
	mcmp.AssertMatches(`select X'09', 0x9 from t1`, `[[VARBINARY("\t") VARBINARY("\t")]]`)
	mcmp.AssertMatches(`select 1 + x'09', 2 + 0x9`, `[[UINT64(10) UINT64(11)]]`)
	mcmp.AssertMatches(`select 1 + X'09', 2 + 0x9 from t1`, `[[UINT64(10) UINT64(11)]]`)
}

func TestDateTimeTimestampVals(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.AssertMatches(`select date'2022-08-03'`, `[[DATE("2022-08-03")]]`)
	mcmp.AssertMatches(`select time'12:34:56'`, `[[TIME("12:34:56")]]`)
	mcmp.AssertMatches(`select timestamp'2012-12-31 11:30:45'`, `[[DATETIME("2012-12-31 11:30:45")]]`)
}

func TestInvalidDateTimeTimestampVals(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	_, err := mcmp.ExecAllowAndCompareError(`select date'2022'`, utils.CompareOptions{})
	require.Error(t, err)
	_, err = mcmp.ExecAllowAndCompareError(`select time'12:34:56:78'`, utils.CompareOptions{})
	require.Error(t, err)
	_, err = mcmp.ExecAllowAndCompareError(`select timestamp'2022'`, utils.CompareOptions{})
	require.Error(t, err)
}

// TestIntervalWithMathFunctions tests that the Interval keyword can be used with math functions.
func TestIntervalWithMathFunctions(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	// Set the time zone explicitly to UTC, otherwise the output of FROM_UNIXTIME is going to be dependent
	// on the time zone of the system.
	mcmp.Exec("SET time_zone = '+00:00'")
	mcmp.AssertMatches("select '2020-01-01' + interval month(date_sub(FROM_UNIXTIME(1234), interval 1 month))-1 month", `[[CHAR("2020-12-01")]]`)
	mcmp.AssertMatches("select date_add(MIN(FROM_UNIXTIME(1673444922)),interval -DAYOFWEEK(MIN(FROM_UNIXTIME(1673444922)))+1 DAY)", `[[DATETIME("2023-01-08 13:48:42")]]`)
}

// TestCast tests the queries that contain the cast function.
func TestCast(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.AssertMatches("select cast('2023-01-07 12:34:56' as date) limit 1", `[[DATE("2023-01-07")]]`)
	mcmp.AssertMatches("select cast('2023-01-07 12:34:56' as date)", `[[DATE("2023-01-07")]]`)
	mcmp.AssertMatches("select cast('3.2' as float)", `[[FLOAT32(3.2)]]`)
	mcmp.AssertMatches("select cast('3.2' as double)", `[[FLOAT64(3.2)]]`)
	mcmp.AssertMatches("select cast('3.2' as unsigned)", `[[UINT64(3)]]`)
}

// TestSetAndGetLastInsertID tests that the last_insert_id function works as intended when used with different arguments.
func TestSetAndGetLastInsertID(t *testing.T) {
	notZero := 1
	checkQuery := func(i string, workload string, tx bool, mcmp utils.MySQLCompare) {
		for _, val := range []int{notZero, 0, notZero * 2} {
			query := fmt.Sprintf(i, val)
			name := fmt.Sprintf("%s - %s", workload, query)
			if tx {
				name = "tx - " + name
			}
			mcmp.Run(name, func(mcmp *utils.MySQLCompare) {
				mcmp.Exec(query)
				mcmp.Exec("select last_insert_id()")
				t := mcmp.AsT()
				if t.Failed() {
					t.Log(mcmp.VExplain(query))
				}
			})
		}
		// we need this value to be not zero, and then we keep changing it so different queries don't interact with each other
		notZero++
	}

	queries := []string{
		"select last_insert_id(%d)",
		"select last_insert_id(%d), id1, id2 from t1 limit 1",
		"select last_insert_id(%d), id1, id2 from t1 where 1 = 2",
		"select 12 from t1 where last_insert_id(%d)",
		"update t1 set id2 = last_insert_id(%d) where id1 = 1",
		"update t1 set id2 = last_insert_id(%d) where id1 = 2",
		"update t1 set id2 = 88 where id1 = last_insert_id(%d)",
		"delete from t1 where id1 = last_insert_id(%d)",
		"select id2, last_insert_id(count(*)) from t1 where %d group by id2",
		"set @x = last_insert_id(%d)",
	}

	for _, workload := range []string{"olap", "oltp"} {
		for _, tx := range []bool{true, false} {
			mcmp, closer := start(t)
			_, err := mcmp.VtConn.ExecuteFetch("set workload = "+workload, 1000, false)
			require.NoError(t, err)
			if tx {
				_, err := mcmp.VtConn.ExecuteFetch("begin", 1000, false)
				require.NoError(t, err)
			}

			// Insert a few rows for UPDATE tests
			mcmp.Exec("insert into t1 (id1, id2) values (1, 10)")

			for _, query := range queries {
				checkQuery(query, workload, tx, mcmp)
			}
			closer()
		}
	}
}

func TestSetAndGetLastInsertIDWithInsertUnsharded(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	tests := []string{
		"insert into uks.unsharded(id1, id2) values (last_insert_id(%d),12)",
		"insert into uks.unsharded(id1, id2) select last_insert_id(%d), 453",
	}

	i := 0
	getVal := func() int {
		defer func() { i++ }()
		return i
	}

	runTests := func(mcmp *utils.MySQLCompare) {
		for _, test := range tests {
			lastInsertID := getVal()
			query := fmt.Sprintf(test, lastInsertID)

			stmt, err := sqlparser.NewTestParser().Parse(query)
			require.NoError(mcmp.AsT(), err)
			sqlparser.RemoveKeyspaceIgnoreSysSchema(stmt)

			mcmp.ExecVitessAndMySQLDifferentQueries(query, sqlparser.String(stmt))
			mcmp.Exec("select last_insert_id()")
		}
	}

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			_, err := mcmp.VtConn.ExecuteFetch("set workload = "+workload, 1, false)
			require.NoError(t, err)
			runTests(mcmp)

			// run the queries again, but inside a transaction this time
			mcmp.Exec("begin")
			runTests(mcmp)
			mcmp.Exec("commit")
		})
	}

	// Now test to set the last insert id to 0, see that it has changed correctly even if the value is 0
	mcmp.ExecVitessAndMySQLDifferentQueries(
		"insert into uks.unsharded(id1, id2) values (last_insert_id(0),12)",
		"insert into unsharded(id1, id2) values (last_insert_id(0),12)",
	)
	mcmp.Exec("select last_insert_id()")
}

func TestSetAndGetLastInsertIDWithInsert(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	tests := []string{
		"insert into t1(id1, id2) values (last_insert_id(%d) ,%d)",
		"insert into t1(id1, id2) values (%d, last_insert_id(%d))",
		"insert into t1(id1, id2) select last_insert_id(%d), %d",
		"insert into t1(id1, id2) select last_insert_id(id1+%d), 12 from t1 where 1 > %d",
	}

	i := 0
	getVal := func() int {
		defer func() { i++ }()
		return i
	}

	runTests := func(mcmp *utils.MySQLCompare) {
		for _, test := range tests {
			query := fmt.Sprintf(test, getVal(), getVal())
			mcmp.Exec(query)
			mcmp.Exec("select last_insert_id()")
		}
	}

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			_, err := mcmp.VtConn.ExecuteFetch("set workload = "+workload, 1, false)
			require.NoError(t, err)
			runTests(mcmp)

			// run the queries again, but inside a transaction this time
			mcmp.Exec("begin")
			runTests(mcmp)
			mcmp.Exec("commit")
		})
	}
}

// TestVindexHints tests that vindex hints work as intended.
func TestVindexHints(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into tbl(id, unq_col, nonunq_col) values (1,0,10), (2,10,10), (3,4,20), (4,30,20), (5,40,10)")
	mcmp.AssertMatches("select id, unq_col, nonunq_col from tbl where unq_col = 10 and id = 2 and nonunq_col in (10, 20)", "[[INT64(2) INT64(10) INT64(10)]]")

	// Verify that without any vindex hints, the query plan uses a hash vindex.
	res, err := mcmp.VtConn.ExecuteFetch("vexplain plan select id, unq_col, nonunq_col from tbl where unq_col = 10 and id = 2 and nonunq_col in (10, 20)", 100, false)
	require.NoError(t, err)
	require.Contains(t, fmt.Sprintf("%v", res.Rows), "hash")

	// Now we make the query explicitly use the unique lookup vindex.
	// We make sure the query still works.
	res, err = mcmp.VtConn.ExecuteFetch("select id, unq_col, nonunq_col from tbl USE VINDEX (unq_vdx) where unq_col = 10 and id = 2 and nonunq_col in (10, 20)", 100, false)
	require.NoError(t, err)
	require.Equal(t, "[[INT64(2) INT64(10) INT64(10)]]", fmt.Sprintf("%v", res.Rows))
	// Verify that we are using the unq_vdx, that we requested explicitly.
	res, err = mcmp.VtConn.ExecuteFetch("vexplain plan select id, unq_col, nonunq_col from tbl USE VINDEX (unq_vdx) where unq_col = 10 and id = 2 and nonunq_col in (10, 20)", 100, false)
	require.NoError(t, err)
	require.Contains(t, fmt.Sprintf("%v", res.Rows), "unq_vdx")

	// Now we make the query explicitly refuse two of the three vindexes.
	// We make sure the query still works.
	res, err = mcmp.VtConn.ExecuteFetch("select id, unq_col, nonunq_col from tbl IGNORE VINDEX (hash, unq_vdx) where unq_col = 10 and id = 2 and nonunq_col in (10, 20)", 100, false)
	require.NoError(t, err)
	require.Equal(t, "[[INT64(2) INT64(10) INT64(10)]]", fmt.Sprintf("%v", res.Rows))
	// Verify that we are using the nonunq_vdx, which is the only one left to be used.
	res, err = mcmp.VtConn.ExecuteFetch("vexplain plan select id, unq_col, nonunq_col from tbl IGNORE VINDEX (hash, unq_vdx) where unq_col = 10 and id = 2 and nonunq_col in (10, 20)", 100, false)
	require.NoError(t, err)
	require.Contains(t, fmt.Sprintf("%v", res.Rows), "nonunq_vdx")
}

func TestOuterJoinWithPredicate(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	// This test uses a predicate on the outer side.
	// These can't be pushed down to MySQL and have
	// to be evaluated on the vtgate, so we are checking
	// that evalengine handles the predicate correctly

	mcmp.Exec("insert into t1(id1, id2) values (0,0), (1,10), (2,20), (3,30), (4,40)")

	mcmp.AssertMatchesNoOrder("select A.id1, B.id2 from t1 as A left join t1 as B on A.id1*10 = B.id2 WHERE B.id2 BETWEEN 20 AND 30",
		`[[INT64(2) INT64(20)] [INT64(3) INT64(30)]]`)
	mcmp.AssertMatchesNoOrder("select A.id1, B.id2 from t1 as A left join t1 as B on A.id1*10 = B.id2 WHERE B.id2 NOT BETWEEN 20 AND 30",
		`[[INT64(0) INT64(0)] [INT64(1) INT64(10)] [INT64(4) INT64(40)]]`)
}

// This test ensures that we support PREPARE statement with 65530 parameters.
// It opens a MySQL connection using the go-mysql driver and execute a select query
// it then checks the result contains the proper rows and that it's not failing.
func TestHighNumberOfParams(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1) values (0), (1), (2), (3), (4)")

	paramCount := 65530

	// create the value and argument slices used to build the prepare stmt
	var vals []any
	var params []string
	for i := range paramCount {
		vals = append(vals, i)
		params = append(params, "?")
	}

	// connect to the vitess cluster
	db, err := sql.Open("mysql", fmt.Sprintf("@tcp(%s:%v)/%s", vtParams.Host, vtParams.Port, vtParams.DbName))
	require.NoError(t, err)
	defer db.Close()

	// run the query
	r, err := db.Query(fmt.Sprintf("SELECT id1 FROM t1 WHERE id1 in (%s) ORDER BY id1 ASC", strings.Join(params, ", ")), vals...)
	require.NoError(t, err)
	defer r.Close()

	// check the results we got, we should get 5 rows with each: 0, 1, 2, 3, 4
	// count is the row number we are currently visiting, also correspond to the
	// column value we expect.
	count := 0
	for r.Next() {
		j := -1
		err := r.Scan(&j)
		require.NoError(t, err)
		require.Equal(t, j, count)
		count++
	}
	require.Equal(t, 5, count)
}

// TestPreparedStatementInOLAP verifies that streaming prepared statements
// return correct binary-encoded rows when result fields are only sent in the
// first chunk.
func TestPreparedStatementInOLAP(t *testing.T) {
	_, closer := start(t)
	defer closer()

	// Use the binary protocol by disabling client-side parameter interpolation.
	db, err := sql.Open("mysql", fmt.Sprintf("@tcp(%s:%v)/%s?interpolateParams=false", vtParams.Host, vtParams.Port, vtParams.DbName))
	require.NoError(t, err)
	defer db.Close()

	// Pin a single connection so the session variable persists across operations.
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()

	// Seed test data and switch to OLAP streaming mode.
	_, err = conn.ExecContext(t.Context(), "delete from t1")
	require.NoError(t, err)
	_, err = conn.ExecContext(t.Context(), "insert into t1(id1, id2) values (1, 2)")
	require.NoError(t, err)
	_, err = conn.ExecContext(t.Context(), "set workload = olap")
	require.NoError(t, err)

	// Select 7 columns: the null bitmap crosses a byte boundary at this count,
	// making corruption from missing fields visible.
	stmt, err := conn.PrepareContext(t.Context(), "select id1, id2, id1, id2, id1, id2, id1 from t1 where id1 = ?")
	require.NoError(t, err)
	defer stmt.Close()

	// Verify every column decoded correctly; corruption would show as NULL or
	// wrong values.
	var c1, c2, c3, c4, c5, c6, c7 int64
	err = stmt.QueryRow(1).Scan(&c1, &c2, &c3, &c4, &c5, &c6, &c7)
	require.NoError(t, err)
	require.Equal(t, int64(1), c1)
	require.Equal(t, int64(2), c2)
	require.Equal(t, int64(1), c3)
	require.Equal(t, int64(2), c4)
	require.Equal(t, int64(1), c5)
	require.Equal(t, int64(2), c6)
	require.Equal(t, int64(1), c7)
}

func TestSlowQueryStatusFlagsComQueryOKOnlyOLAPEndToEnd(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (1, 2)")

	_, err := mcmp.VtConn.ExecuteFetch("set workload = olap", 1000, false)
	require.NoError(t, err)

	slowQueryMetric := "UPDATE.Passthrough.PRIMARY"
	initialSlowQueries := vtgateMetricValue(t, "SlowQueries", slowQueryMetric)
	query := "update /* slow_e2e */ t1 set id2 = id2 + sleep(0.05) where id1 = 1"
	result, err := mcmp.VtConn.ExecuteFetch(query, 1000, true)
	require.NoError(t, err)
	assert.Empty(t, result.Fields)
	assert.NotZero(t, result.StatusFlags&mysql.ServerQueryWasSlow)
	assert.Greater(t, vtgateMetricValue(t, "SlowQueries", slowQueryMetric), initialSlowQueries)
	assertVtgateMetricsLineContains(t, "vtgate_slow_queries", `query="UPDATE"`, `plan="Passthrough"`, `tablet="PRIMARY"`)
	assertQueryLogLineContains(t, "slow_e2e", "\ttrue\t")
}

func vtgateMetricValue(t *testing.T, metric, key string) float64 {
	t.Helper()

	vars := clusterInstance.VtgateProcess.GetVars()
	require.NotNil(t, vars)

	values, ok := vars[metric].(map[string]any)
	require.True(t, ok, "%s is not a map", metric)

	if raw, ok := values[key]; ok {
		value, ok := raw.(float64)
		require.True(t, ok, "%s value is not a number", metric)
		return value
	}
	return 0
}

func assertQueryLogLineContains(t *testing.T, queryMarker string, substrings ...string) {
	t.Helper()

	assert.Eventually(t, func() bool {
		data, err := os.ReadFile(clusterInstance.VtgateProcess.FileToLogQueries)
		if err != nil {
			return false
		}
		for line := range strings.SplitSeq(string(data), "\n") {
			if !strings.Contains(line, queryMarker) {
				continue
			}
			matched := true
			for _, substring := range substrings {
				matched = matched && strings.Contains(line, substring)
			}
			if matched {
				return true
			}
		}
		return false
	}, 5*time.Second, 100*time.Millisecond)
}

func assertVtgateMetricsLineContains(t *testing.T, metric string, substrings ...string) {
	t.Helper()

	status, metrics, err := clusterInstance.VtgateProcess.MakeAPICall("metrics")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	assert.Contains(t, metrics, metric)

	for line := range strings.SplitSeq(metrics, "\n") {
		if !strings.Contains(line, metric) {
			continue
		}
		matched := true
		for _, substring := range substrings {
			matched = matched && strings.Contains(line, substring)
		}
		if matched {
			return
		}
	}
	assert.Failf(t, "missing vtgate metric line", "%s did not include labels %v", metric, substrings)
}

func TestPrepareStatements(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (0,0), (1,0), (2,0)")

	// prepare query with equal sharding key
	mcmp.Exec(`prepare prep_pk from 'select count(*) from t1 where id1 = ?'`)
	mcmp.AssertMatches(`execute prep_pk using @id1`, `[[INT64(0)]]`)
	mcmp.Exec(`set @id1 = 1`)
	mcmp.AssertMatches(`execute prep_pk using @id1`, `[[INT64(1)]]`)

	// prepare query with equal non sharding key
	mcmp.Exec(`prepare prep_non_pk from 'select id1, id2 from t1 where id2 = ?'`)
	mcmp.Exec(`set @id2 = 0`)
	mcmp.AssertMatches(`execute prep_non_pk using @id1`, `[]`)
	mcmp.AssertMatchesNoOrder(`execute prep_non_pk using @id2`, `[[INT64(0) INT64(0)] [INT64(1) INT64(0)] [INT64(2) INT64(0)]]`)

	// prepare query with in on sharding key
	mcmp.Exec(`prepare prep_in_pk from 'select id1, id2 from t1 where id1 in (?, ?)'`)
	mcmp.AssertMatches(`execute prep_in_pk using @id1, @id1`, `[[INT64(1) INT64(0)]]`)
	mcmp.AssertMatchesNoOrder(`execute prep_in_pk using @id1, @id2`, `[[INT64(0) INT64(0)] [INT64(1) INT64(0)]]`)

	// Fail by providing wrong number of arguments
	_, err := mcmp.ExecAllowAndCompareError(`execute prep_in_pk using @id1, @id1, @id`, utils.CompareOptions{})
	incorrectCount := "VT03025: Incorrect arguments to EXECUTE"
	require.ErrorContains(t, err, incorrectCount)
	_, err = mcmp.ExecAllowAndCompareError(`execute prep_in_pk using @id1`, utils.CompareOptions{})
	require.ErrorContains(t, err, incorrectCount)
	_, err = mcmp.ExecAllowAndCompareError(`execute prep_in_pk`, utils.CompareOptions{})
	require.ErrorContains(t, err, incorrectCount)

	mcmp.Exec(`prepare prep_art from 'select 1+?, 10/?'`)
	mcmp.Exec(`set @x1 = 1, @x2 = 2.0, @x3 = "v", @x4 = 9999999999999999999999999999`)

	// We are not matching types and precision with mysql at the moment, so not comparing with `mcmp`
	// This is because of the difference in how MySQL executes a raw query with literal values and
	// the PREPARE/EXEC way that is missing type info at the PREPARE stage
	utils.AssertMatches(t, mcmp.VtConn, `execute prep_art using @x1, @x1`, `[[INT64(2) DECIMAL(10.0000)]]`)
	utils.AssertMatches(t, mcmp.VtConn, `execute prep_art using @x2, @x2`, `[[DECIMAL(3.0) DECIMAL(5.0000)]]`)
	utils.AssertMatches(t, mcmp.VtConn, `execute prep_art using @x3, @x3`, `[[FLOAT64(1) NULL]]`)
	utils.AssertMatches(t, mcmp.VtConn, `execute prep_art using @x4, @x4`, `[[DECIMAL(10000000000000000000000000000) DECIMAL(0.0000)]]`)

	mcmp.Exec(`select 1+1, 10/1 from t1 limit 1`)
	mcmp.Exec(`select 1+2.0, 10/2.0 from t1 limit 1`)
	mcmp.Exec(`select 1+'v', 10/'v' from t1 limit 1`)
	mcmp.Exec(`select 1+9999999999999999999999999999, 10/9999999999999999999999999999 from t1 limit 1`)

	mcmp.Exec("deallocate prepare prep_art")
	_, err = mcmp.ExecAllowAndCompareError(`execute prep_art using @id1, @id1`, utils.CompareOptions{})
	require.ErrorContains(t, err, "VT09011: Unknown prepared statement handler (prep_art) given to EXECUTE")

	_, err = mcmp.ExecAllowAndCompareError("deallocate prepare prep_art", utils.CompareOptions{})
	assert.ErrorContains(t, err, "VT09011: Unknown prepared statement handler (prep_art) given to DEALLOCATE PREPARE")
}

// TestBuggyOuterJoin validates inconsistencies around outer joins, adding these tests to stop regressions.
func TestBuggyOuterJoin(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (1,2), (42,5), (5, 42)")
	mcmp.Exec("select t1.id1, t2.id1 from t1 left join t1 as t2 on t2.id1 = t2.id2")
}

func TestLeftJoinUsingUnsharded(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	utils.Exec(t, mcmp.VtConn, "insert into uks.unsharded(id1) values (1),(2),(3),(4),(5)")
	utils.Exec(t, mcmp.VtConn, "select * from uks.unsharded as A left join uks.unsharded as B using(id1)")
}

// TestAnalyze executes different analyze statement and validates that they run successfully.
func TestAnalyze(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			utils.Exec(t, mcmp.VtConn, "analyze table t1")
			utils.Exec(t, mcmp.VtConn, "analyze table uks.unsharded")
			utils.Exec(t, mcmp.VtConn, "analyze table mysql.user")
		})
	}
}

// TestTransactionModeVar executes SELECT on `transaction_mode` variable
func TestTransactionModeVar(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	tcases := []struct {
		setStmt string
		expRes  string
	}{{
		expRes: `[[VARCHAR("MULTI")]]`,
	}, {
		setStmt: `set transaction_mode = single`,
		expRes:  `[[VARCHAR("SINGLE")]]`,
	}, {
		setStmt: `set transaction_mode = multi`,
		expRes:  `[[VARCHAR("MULTI")]]`,
	}, {
		setStmt: `set transaction_mode = twopc`,
		expRes:  `[[VARCHAR("TWOPC")]]`,
	}}

	for _, tcase := range tcases {
		mcmp.Run(tcase.setStmt, func(mcmp *utils.MySQLCompare) {
			if tcase.setStmt != "" {
				utils.Exec(t, mcmp.VtConn, tcase.setStmt)
			}
			utils.AssertMatches(t, mcmp.VtConn, "select @@transaction_mode", tcase.expRes)
		})
	}
}

// TestAliasesInOuterJoinQueries tests that aliases work in queries that have outer join clauses.
func TestAliasesInOuterJoinQueries(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	// Insert data into the 2 tables
	mcmp.Exec("insert into t1(id1, id2) values (1,2), (42,5), (5, 42)")
	mcmp.Exec("insert into tbl(id, unq_col, nonunq_col) values (1,2,3), (2,5,3), (3, 42, 2)")

	// Check that the select query works as intended and verifying the column names as well.
	mcmp.ExecWithColumnCompare("select t1.id1 as t0, t1.id1 as t1, tbl.unq_col as col from t1 left outer join tbl on t1.id2 = tbl.nonunq_col")
	mcmp.ExecWithColumnCompare("select t1.id1 as t0, t1.id1 as t1, tbl.unq_col as col from t1 left outer join tbl on t1.id2 = tbl.nonunq_col order by t1.id2 limit 2")
	mcmp.ExecWithColumnCompare("select t1.id1 as t0, t1.id1 as t1, tbl.unq_col as col from t1 left outer join tbl on t1.id2 = tbl.nonunq_col order by t1.id2 limit 2 offset 2")
	mcmp.ExecWithColumnCompare("select t1.id1 as t0, t1.id1 as t1, count(*) as leCount from t1 left outer join tbl on t1.id2 = tbl.nonunq_col group by 1, t1")
	mcmp.ExecWithColumnCompare("select t.id1, t.id2, derived.unq_col from t1 t join (select id, unq_col, nonunq_col from tbl) as derived on t.id2 = derived.nonunq_col")
	mcmp.ExecWithColumnCompare("select * from t1 t left join tbl on t.id1 = 666 and t.id2 = tbl.id")
}

func TestJoinTypes(t *testing.T) {
	columns := []string{
		"id",
		"msg",
		"keyspace_id",
		"tinyint_unsigned",
		"bool_signed",
		"smallint_unsigned",
		"mediumint_unsigned",
		"int_unsigned",
		"float_unsigned",
		"double_unsigned",
		"decimal_unsigned",
		"t_date",
		"t_datetime",
		"t_datetime_micros",
		"t_time",
		"t_timestamp",
		"c8",
		"c16",
		"c24",
		"c32",
		"c40",
		"c48",
		"c56",
		"c63",
		"c64",
		"json_col",
		"text_col",
		"data",
		"tinyint_min",
		"tinyint_max",
		"tinyint_pos",
		"tinyint_neg",
		"smallint_min",
		"smallint_max",
		"smallint_pos",
		"smallint_neg",
		"medint_min",
		"medint_max",
		"medint_pos",
		"medint_neg",
		"int_min",
		"int_max",
		"int_pos",
		"int_neg",
		"bigint_min",
		"bigint_max",
		"bigint_pos",
		"bigint_neg",
	}

	mcmp, closer := start(t)
	defer closer()

	// Insert data into the 2 tables
	mcmp.Exec("insert into t1(id1, id2) values (1,2), (42,5), (5, 42)")
	mcmp.Exec("insert into all_types(id) values (1)")

	for _, mode := range []string{"oltp", "olap"} {
		mcmp.Run(mode, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+mode)
			// No result from the RHS, but the RHS uses LHS's values in a few places
			// There used to be instances where the query sent to vttablet looked like this:
			//
			// "select tbl.unq_col + tbl.id + :t1_id1 /* INT64 */ as col from tbl where 1 != 1"
			// {"t1_id1": {"type": "NULL_TYPE", "value": ""}, "t1_id2": {"type": "NULL_TYPE", "value": ""}, "tbl_id": {"type": "INT64", "value": 90}}
			//
			// Because we were hardcoding the join vars to NULL when sending the RHS field query iff there were no results from the RHS
			// leading to DECIMAL/FLOAT64 types returned by MySQL as we are doing "tbl.unq_col + null + null"

			for _, column := range columns {
				query := fmt.Sprintf("select t1.id1 as t0, tbl.%s+tbl.id+t1.id1 as col from t1 join all_types tbl where tbl.id > 90", column)
				mcmp.Run(column, func(mcmp *utils.MySQLCompare) {
					mcmp.ExecWithColumnCompare(query)
				})
			}
		})
	}
}

func TestAlterTableWithView(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	// Test that create/alter view works and the output is as expected
	mcmp.Exec(`use ks_misc`)
	mcmp.Exec(`create view v1 as select * from t1`)
	var viewDef string
	utils.WaitForVschemaCondition(t, clusterInstance.VtgateProcess, keyspaceName, func(t *testing.T, ksMap map[string]any) bool {
		views, ok := ksMap["views"]
		if !ok {
			return false
		}
		viewsMap := views.(map[string]any)
		view, ok := viewsMap["v1"]
		if ok {
			viewDef = view.(string)
		}
		return ok
	}, "Waiting for view creation")
	mcmp.Exec(`insert into t1(id1, id2) values (1, 1)`)
	mcmp.AssertMatches("select * from v1", `[[INT64(1) INT64(1)]]`)

	// alter table add column
	mcmp.Exec(`alter table t1 add column test bigint`)
	time.Sleep(10 * time.Second)
	mcmp.Exec(`alter view v1 as select * from t1`)

	waitForChange := func(t *testing.T, ksMap map[string]any) bool {
		// wait for the view definition to change
		views := ksMap["views"]
		viewsMap := views.(map[string]any)
		newView := viewsMap["v1"]
		if newView.(string) == viewDef {
			return false
		}
		viewDef = newView.(string)
		return true
	}
	utils.WaitForVschemaCondition(t, clusterInstance.VtgateProcess, keyspaceName, waitForChange, "Waiting for alter view")

	mcmp.AssertMatches("select * from v1", `[[INT64(1) INT64(1) NULL]]`)

	// alter table remove column
	mcmp.Exec(`alter table t1 drop column test`)
	mcmp.Exec(`alter view v1 as select * from t1`)

	utils.WaitForVschemaCondition(t, clusterInstance.VtgateProcess, keyspaceName, waitForChange, "Waiting for alter view")

	mcmp.AssertMatches("select * from v1", `[[INT64(1) INT64(1)]]`)
}

//go:embed join_output1.json
var expJoinOutput1 string

//go:embed join_output2.json
var expJoinOutput2 string

// TestStraightJoin tests that Vitess respects the ordering of join in a STRAIGHT JOIN query.
func TestStraightJoin(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into tbl(id, unq_col, nonunq_col) values (1,0,10), (2,10,10), (3,4,20), (4,30,20), (5,40,10)")
	mcmp.Exec(`insert into t1(id1, id2) values (10, 11), (20, 13)`)

	mcmp.AssertMatchesNoOrder("select tbl.unq_col, tbl.nonunq_col, t1.id2 from t1 join tbl where t1.id1 = tbl.nonunq_col",
		`[[INT64(0) INT64(10) INT64(11)] [INT64(10) INT64(10) INT64(11)] [INT64(4) INT64(20) INT64(13)] [INT64(40) INT64(10) INT64(11)] [INT64(30) INT64(20) INT64(13)]]`,
	)
	// Verify that in a normal join query, vitess joins tbl with t1.
	res, err := mcmp.VtConn.ExecuteFetch("vexplain plan select tbl.unq_col, tbl.nonunq_col, t1.id2 from t1 join tbl where t1.id1 = tbl.nonunq_col", 100, false)
	require.NoError(t, err)
	require.Len(t, res.Rows, 1)
	require.JSONEq(t, expJoinOutput1, res.Rows[0][0].ToString())

	// Test the same query with a straight join
	mcmp.AssertMatchesNoOrder("select tbl.unq_col, tbl.nonunq_col, t1.id2 from t1 straight_join tbl where t1.id1 = tbl.nonunq_col",
		`[[INT64(0) INT64(10) INT64(11)] [INT64(10) INT64(10) INT64(11)] [INT64(4) INT64(20) INT64(13)] [INT64(40) INT64(10) INT64(11)] [INT64(30) INT64(20) INT64(13)]]`,
	)
	// Verify that in a straight join query, vitess joins t1 with tbl.
	res, err = mcmp.VtConn.ExecuteFetch("vexplain plan select tbl.unq_col, tbl.nonunq_col, t1.id2 from t1 straight_join tbl where t1.id1 = tbl.nonunq_col", 100, false)
	require.NoError(t, err)
	require.Len(t, res.Rows, 1)
	require.JSONEq(t, expJoinOutput2, res.Rows[0][0].ToString())
}

func TestFailingOuterJoinInOLAP(t *testing.T) {
	// This query was returning different results in MySQL and Vitess
	mcmp, closer := start(t)
	defer closer()

	// Insert data into the 2 tables
	mcmp.Exec("insert into t1(id1, id2) values (1,2), (5, 42)")
	mcmp.Exec("insert into tbl(id, unq_col, nonunq_col) values (1,2,3), (2,5,3)")

	utils.Exec(t, mcmp.VtConn, "set workload = olap")

	// This query was
	mcmp.Exec("select t1.id1 from t1 left join tbl on t1.id2 = tbl.nonunq_col")
}

func TestColumnAliases(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (0,0), (1,1)")
	mcmp.ExecWithColumnCompare(`select a as k from (select count(*) as a from t1) t`)
}

func TestHandleNullableColumn(t *testing.T) {
	require.NoError(t,
		utils.WaitForAuthoritative(t, keyspaceName, "tbl", clusterInstance.VtgateProcess.ReadVSchema))
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (0,0), (1,1), (2,2)")
	mcmp.Exec("insert into tbl(id, unq_col, nonunq_col) values (0,0,0), (1,1,6)")
	// This query tests that we handle nullable columns correctly
	// tbl.nonunq_col is not nullable according to the schema, but because of the left join, it can be NULL
	mcmp.ExecWithColumnCompare(`select * from t1 left join tbl on t1.id2 = tbl.id where t1.id1 = 6 or tbl.nonunq_col = 6`)
}

func TestEnumSetVals(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()
	require.NoError(t, utils.WaitForAuthoritative(t, keyspaceName, "tbl_enum_set", clusterInstance.VtgateProcess.ReadVSchema))

	mcmp.Exec("insert into tbl_enum_set(id, enum_col, set_col) values (1, 'medium', 'a,b,e'), (2, 'small', 'e,f,g'), (3, 'large', 'c'), (4, 'xsmall', 'a,b'), (5, 'medium', 'a,d')")

	mcmp.AssertMatches("select id, enum_col, cast(enum_col as signed) from tbl_enum_set order by enum_col, id", `[[INT64(4) ENUM("xsmall") INT64(1)] [INT64(2) ENUM("small") INT64(2)] [INT64(1) ENUM("medium") INT64(3)] [INT64(5) ENUM("medium") INT64(3)] [INT64(3) ENUM("large") INT64(4)]]`)
	mcmp.AssertMatches("select id, set_col, cast(set_col as unsigned) from tbl_enum_set order by set_col, id", `[[INT64(4) SET("a,b") UINT64(3)] [INT64(3) SET("c") UINT64(4)] [INT64(5) SET("a,d") UINT64(9)] [INT64(1) SET("a,b,e") UINT64(19)] [INT64(2) SET("e,f,g") UINT64(112)]]`)

	// An ENUM used in a numeric context must use MySQL's 1-based ordinal
	// (xsmall=1 ... xlarge=5), and a SET its bitmap value. These compare Vitess
	// against MySQL directly so any divergence in the numeric conversion fails.
	mcmp.Exec("select id, enum_col + 0 from tbl_enum_set order by id")
	mcmp.Exec("select id, enum_col + 1 from tbl_enum_set order by id")
	mcmp.Exec("select id, cast(enum_col as unsigned) from tbl_enum_set order by id")
	mcmp.Exec("select id from tbl_enum_set where enum_col = 3 order by id")
	mcmp.Exec("select id, enum_col from tbl_enum_set where enum_col > 2 order by enum_col, id")
	mcmp.Exec("select id, set_col + 0 from tbl_enum_set order by id")
	mcmp.Exec("select max(cast(enum_col as signed)) from tbl_enum_set")
}

func TestTimeZones(t *testing.T) {
	testCases := []struct {
		name         string
		targetTZ     string
		expectedDiff time.Duration
	}{
		{"UTC to +08:00", "+08:00", 8 * time.Hour},
		{"UTC to -08:00", "-08:00", -8 * time.Hour},
		{"UTC to +05:30", "+05:30", 5*time.Hour + 30*time.Minute},
		{"UTC to -05:45", "-05:45", -(5*time.Hour + 45*time.Minute)},
		{"UTC to +09:00", "+09:00", 9 * time.Hour},
		{"UTC to -12:00", "-12:00", -12 * time.Hour},
	}

	// Connect to Vitess
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Set the initial time zone and get the time
			utils.Exec(t, conn, "set time_zone = '+00:00'")
			rs1 := utils.Exec(t, conn, "select now()")

			// Set the target time zone and get the time
			utils.Exec(t, conn, fmt.Sprintf("set time_zone = '%s'", tc.targetTZ))
			rs2 := utils.Exec(t, conn, "select now()")

			// Parse the times from the query result
			layout := "2006-01-02 15:04:05" // MySQL default datetime format
			time1, err := time.Parse(layout, rs1.Rows[0][0].ToString())
			require.NoError(t, err)
			time2, err := time.Parse(layout, rs2.Rows[0][0].ToString())
			require.NoError(t, err)

			// Calculate the actual difference between time2 and time1
			actualDiff := time2.Sub(time1)
			allowableDeviation := time.Second // allow up to 1-second difference

			// Use a range to allow for slight variations
			require.InDeltaf(t, tc.expectedDiff.Seconds(), actualDiff.Seconds(), allowableDeviation.Seconds(),
				"time2 should be approximately %v after time1, within 1 second tolerance\n%v vs %v", tc.expectedDiff, time1, time2)
		})
	}
}

// TestSemiJoin tests that the semi join works as intended.
func TestSemiJoin(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	for i := 1; i <= 1000; i++ {
		mcmp.Exec(fmt.Sprintf("insert into t1(id1, id2) values (%d, %d)", i, 2*i))
		mcmp.Exec(fmt.Sprintf("insert into tbl(id, unq_col, nonunq_col) values (%d, %d, %d)", i, 2*i, 3*i))
	}

	// Test that the semi join works as intended
	for _, mode := range []string{"oltp", "olap"} {
		mcmp.Run(mode, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+mode)

			mcmp.Exec("select id1, id2 from t1 where exists (select id from tbl where nonunq_col = t1.id2) order by id1")
		})
	}
}

// TestTabletTypeRouting tests that the tablet type routing works as intended.
func TestTabletTypeRouting(t *testing.T) {
	// We are gonna configure the routing rules to send the query for a replica
	// tablet in ks_misc.t1 to a table in a different keyspace (uks). Since uks
	// is started with 0 replica tablets (see TestMain), the replica-side query
	// will fail with "no healthy tablet available" for the uks keyspace —
	// which is the signal that the @replica routing rule fired and rewrote the
	// target keyspace correctly. The primary-side query still reaches ks_misc.t1.
	routingRules := `{"rules": [
	{
	"from_table": "ks_misc.t1@replica",
	"to_tables": ["uks.unknown"]
	}
]}`
	err := clusterInstance.VtctldClientProcess.ApplyRoutingRules(routingRules)
	require.NoError(t, err)
	defer func() {
		// Clear the routing rules after the test.
		err = clusterInstance.VtctldClientProcess.ApplyRoutingRules("{}")
		require.NoError(t, err)
	}()

	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (0,0)")

	vtConn := mcmp.VtConn
	// We first verify that querying the primary tablet goes to the t1 table.
	utils.Exec(t, vtConn, "use ks_misc@primary")
	utils.AssertMatches(t, vtConn, "select * from ks_misc.t1", `[[INT64(0) INT64(0)]]`)
	// Now we change the connection's target
	utils.Exec(t, vtConn, "use ks_misc@replica")
	// We verify that the replica-side query is redirected to uks by the routing rule.
	_, err = utils.ExecAllowError(t, vtConn, "select * from ks_misc.t1")
	require.Error(t, err)
	require.ErrorContains(t, err, "uks")
	require.ErrorContains(t, err, "replica")
}

// TestJoinMixedCaseExpr tests that join condition with expression from both table having in clause is handled correctly.
func TestJoinMixedCaseExpr(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec(`insert into all_types(id, int_unsigned) values (1, 1), (2, 2), (3,3), (4,4), (10,5), (20, 6)`)
	mcmp.Exec(`prepare prep_pk from 'SELECT t1.id from all_types t1 join all_types t2 on t1.int_unsigned = (case when t2.int_unsigned in (1, 2, 3) then 1 when t2.int_unsigned = 4 then 10 else 20 end)'`)
	mcmp.AssertMatches(`execute prep_pk`, `[[INT64(1)] [INT64(1)] [INT64(1)]]`)
}

// TestOlapInsertSelectMultiChunk runs an insert-select over the streaming
// (OLAP) path where the scatter select delivers one chunk of rows per shard
// stream. No chunk's insert may claim the session's autocommit approval: the
// approval can be claimed only once per statement, so the first chunk's
// single-shard insert would run as an autocommit and mark the session
// 'autocommitted', and the next chunk's insert would then fail with VT13001
// ("unexpected 'autocommitted' state in transaction").
//
// The shape of the statement matters to keep the bug reachable: the target
// table differs from the source (a self-referencing insert-select is forced
// onto the buffered path) and has no sequence and no owned lookup vindex
// (those execute their own statements in between, which takes the approval
// away and hides the bug), and the seed rows are chosen so that each source
// shard's rows map to a single target shard, which is what makes a chunk's
// insert eligible for autocommit.
func TestOlapInsertSelectMultiChunk(t *testing.T) {
	mcmp, closer := start(t)
	t.Cleanup(closer)

	// id1 1 and 2 live on shard -80 and their id2 values map to 80-;
	// id1 4 and 6 live on shard 80- and their id2 values map to -80.
	mcmp.Exec("insert into t1(id1, id2) values (1,7), (2,8), (4,9), (6,10)")

	utils.Exec(t, mcmp.VtConn, "set workload = olap")
	mcmp.Exec("insert into all_types(id, int_unsigned) select id2, id1 from t1")

	utils.Exec(t, mcmp.VtConn, "set workload = oltp")
	mcmp.AssertMatches("select id, int_unsigned from all_types order by id",
		`[[INT64(7) INT32(1)] [INT64(8) INT32(2)] [INT64(9) INT32(4)] [INT64(10) INT32(6)]]`)
}

// TestOlapErrorAfterFields verifies that a streamed (OLAP) query whose error
// arrives mid result set - after the field packets were already sent, like a
// recursive CTE aborting with ER_CTE_MAX_RECURSION_DEPTH while producing rows -
// returns the error promptly. The tablet's streaming path used to try to drain
// the already-terminated result set, blocking forever on the MySQL connection
// and leaving the client waiting indefinitely.
func TestOlapErrorAfterFields(t *testing.T) {
	mcmp, closer := start(t)
	t.Cleanup(closer)

	utils.Exec(t, mcmp.VtConn, "set workload = olap")

	query := "with recursive cte as (select 1 as n union all select n + 1 from cte) select * from cte"
	errCh := make(chan error, 1)
	go func() {
		_, err := mcmp.VtConn.ExecuteFetch(query, 1000, false)
		errCh <- err
	}()

	select {
	case err := <-errCh:
		require.ErrorContains(t, err, "Recursive query aborted")
	case <-time.After(60 * time.Second):
		require.FailNow(t, "the streamed query did not return",
			"the tablet is stuck draining a result set that already ended with an error packet")
	}

	// The error ended the result set cleanly, so the connection stays usable.
	utils.AssertMatches(t, mcmp.VtConn, "select 1", "[[INT64(1)]]")
}

// requireRecurseCTE checks that vtgate evaluates the recursive CTEs itself. A CTE that is merged into
// one route is deduplicated by MySQL, so it would pass the comparison without testing vtgate.
func requireRecurseCTE(t *testing.T, mcmp *utils.MySQLCompare, queries ...string) {
	t.Helper()
	for _, query := range queries {
		require.Contains(t, mcmp.VExplain(query), "RecurseCTE", query)
	}
}

// TestRecursiveCTEUnionDistinct checks that an unmerged UNION DISTINCT
// recursive CTE deduplicates like MySQL, including on cyclic data.
func TestRecursiveCTEUnionDistinct(t *testing.T) {
	mcmp, closer := start(t)
	t.Cleanup(closer)

	// id1 -> id2: 1 -> 2 -> 3 -> 1 is a cycle, 4 -> 1 reaches 1 twice, 5 and 6 lead to NULL.
	mcmp.Exec("insert into t1(id1, id2) values (1, 2), (2, 3), (3, 1), (4, 1), (5, null), (6, null)")

	queries := []string{
		`with recursive cte as (select id1 as node from t1 where id1 in (1, 4)
			union select t.id2 from t1 t inner join cte on t.id1 = cte.node)
			select node from cte order by node`,
		// the same with a comma join
		`with recursive cte as (select id1 as node from t1 where id1 in (1, 4)
			union select t.id2 from t1 t, cte where t.id1 = cte.node)
			select node from cte order by node`,
		// a comma join with two predicates on the CTE alone
		`with recursive cte as (select id1 as node, 1 as lvl from t1 where id1 = 1
			union select t.id2, cte.lvl + 1 from t1 t, cte where t.id1 = cte.node and cte.lvl < 5 and cte.node > 0)
			select node, lvl from cte`,
		`with recursive cte as (select id2 as node from t1 where id1 in (5, 6)
			union select t.id2 from t1 t inner join cte on t.id1 = cte.node)
			select node from cte`,
		// the seed leaves prev NULL, so 1 is reached again with prev 3, which isn't a duplicate
		`with recursive cte as (select id1 as node, cast(null as signed) as prev from t1 where id1 = 1
			union select t.id2, cte.node from t1 t inner join cte on t.id1 = cte.node)
			select node, prev from cte`,
		// two columns with the same expression in the seed
		`with recursive cte(root, node) as (select id1, id1 from t1 where id1 = 4
			union select cte.root, t.id2 from t1 t inner join cte on t.id1 = cte.node)
			select root, node from cte`,
		`with recursive cte as (select id1 as node, 0 as depth, 0 as score from t1 where id1 = 4
			union all select t.id2, cte.depth + 1, cte.score + 2 from t1 t inner join cte on t.id1 = cte.node where cte.depth < 3)
			select node, depth, score from cte order by depth`,
		// the seed selects node + 1 as another column, which isn't node + 1 in the term
		`with recursive cte(node, root) as (select id1, id1 + 1 from t1 where id1 = 4
			union select t.id2, cte.root from t1 t inner join cte on t.id1 = cte.node)
			select node + 1 from cte`,
	}

	requireRecurseCTE(t, &mcmp, queries...)

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			_, err := mcmp.VtConn.ExecuteFetch("set workload = "+workload, 1, false)
			require.NoError(t, err)
			for _, query := range queries {
				mcmp.Exec(query)
			}
		})
	}
}

// TestRecursiveCTEUnionDistinctParents checks that an unmerged UNION DISTINCT
// recursive CTE doesn't spend a LIMIT on duplicates, and that it gives its
// parent only its own columns.
func TestRecursiveCTEUnionDistinctParents(t *testing.T) {
	require.NoError(t, utils.WaitForAuthoritative(t, keyspaceName, "t1", clusterInstance.VtgateProcess.ReadVSchema))
	mcmp, closer := start(t)
	t.Cleanup(closer)

	// All the rows are in shard -80, and the seed reads 2 twice, so a limit pushed to the routes could miss 3.
	mcmp.Exec("insert into t1(id1, id2) values (1, 2), (2, 2), (3, 3)")

	queries := []string{
		`with recursive cte as (select id2 as node from t1
			union select t.id2 from t1 t inner join cte on t.id1 = cte.node)
			select node from cte limit 2`,
		// vtgate can't type quote(), so the CTE has a weight string to drop
		`with recursive cte as (select id2 as node, quote(id2) as q from t1
			union select t.id2, quote(t.id2) from t1 t inner join cte on t.id1 = cte.node)
			select node, q from cte union all select id1, quote(id1) from t1`,
	}

	requireRecurseCTE(t, &mcmp, queries...)

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			_, err := mcmp.VtConn.ExecuteFetch("set workload = "+workload, 1, false)
			require.NoError(t, err)
			for _, query := range queries {
				mcmp.Exec(query)
			}
		})
	}
}

// TestRecursiveCTEUnionDistinctCollations checks that an unmerged UNION DISTINCT recursive CTE
// compares text in the collation of the CTE's columns, like MySQL does. With the table's types
// loaded, vtgate compares the columns in their collation. It can't type quote(), so that
// column is compared by its weight strings.
func TestRecursiveCTEUnionDistinctCollations(t *testing.T) {
	require.NoError(t, utils.WaitForAuthoritative(t, keyspaceName, "cte_text", clusterInstance.VtgateProcess.ReadVSchema))
	mcmp, closer := start(t)
	t.Cleanup(closer)

	// ids 1 and 2 differ in case only, and ids 3 and 4 in case and accents, so whether they
	// are duplicates depends on the collation. Ids 1 and 2 link to 2, and ids 3 and 4 to 4.
	mcmp.Exec(`insert into cte_text(id, nxt, ci, bin, lat) values
		(1, 2, 'a', 'a', 'a'), (2, 2, 'A', 'A', 'A'),
		(3, 4, 'é', 'é', 'e'), (4, 4, 'E', 'E', 'E')`)

	queries := map[string]string{
		// the term selects the table's column
		"table column": `with recursive cte as (select nxt, %[1]s from cte_text where id = %[2]d
			union select t.nxt, t.%[1]s from cte_text t join cte on t.id = cte.nxt)
			select nxt, %[1]s from cte`,
		// the term only passes on the CTE's column, and the parent orders by it
		"pass through": `with recursive cte as (select nxt, %[1]s from cte_text where id = %[2]d
			union select t.nxt, cte.%[1]s from cte_text t join cte on t.id = cte.nxt)
			select nxt from cte order by %[1]s`,
		// the same without a type, so the term takes the weight string of the previous row
		"untyped pass through": `with recursive cte as (select nxt, quote(%[1]s) as s from cte_text where id = %[2]d
			union select t.nxt, cte.s from cte_text t join cte on t.id = cte.nxt)
			select nxt, s from cte`,
	}

	// a term column without a type is compared by its bytes, which still catches a repeat of the seed's row
	repeat := `with recursive cte as (select nxt, quote(ci) as s from cte_text where id = 2
		union select t.nxt, quote(t.ci) from cte_text t join cte on t.id = cte.nxt)
		select nxt, s from cte`
	requireRecurseCTE(t, &mcmp, repeat)

	for name, query := range queries {
		requireRecurseCTE(t, &mcmp, fmt.Sprintf(query, "ci", 1))
		// only a column without a type takes the weight string of the previous row
		plan := mcmp.VExplain(fmt.Sprintf(query, "ci", 1))
		if name == "untyped pass through" {
			assert.Contains(t, plan, "TermFromCTE", name)
		} else {
			assert.NotContains(t, plan, "TermFromCTE", name)
		}
	}

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			_, err := mcmp.VtConn.ExecuteFetch("set workload = "+workload, 1, false)
			require.NoError(t, err)
			mcmp.Exec(repeat)
			for _, column := range []string{"ci", "bin", "lat"} {
				for _, seed := range []int{1, 3} {
					for name, query := range queries {
						mcmp.Run(fmt.Sprintf("%s %s %d", column, name, seed), func(mcmp *utils.MySQLCompare) {
							mcmp.Exec(fmt.Sprintf(query, column, seed))
						})
					}
				}
			}
		})
	}
}

// TestRecursiveCTEUnionDistinctInsert checks that an INSERT from an unmerged UNION DISTINCT recursive
// CTE inserts only the CTE's own columns, without the weight string that deduplicates quote(),
// which vtgate can't type.
func TestRecursiveCTEUnionDistinctInsert(t *testing.T) {
	require.NoError(t, utils.WaitForAuthoritative(t, keyspaceName, "cte_text", clusterInstance.VtgateProcess.ReadVSchema))
	mcmp, closer := start(t)
	t.Cleanup(closer)

	// id 1 links to 2, and 2 to itself, so the term reads id 2 twice
	mcmp.Exec("insert into cte_text(id, nxt, ci) values (1, 2, 'a'), (2, 2, 'A')")

	query := `insert into cte_text(id, nxt, ci)
		with recursive cte as (select id + 10 as id, nxt, quote(ci) as s from cte_text where id = 1
			union select t.id + 10, t.nxt, cte.s from cte_text t join cte on t.id = cte.nxt)
		select id, nxt, s from cte`
	plan := mcmp.VExplain(query)
	require.Contains(t, plan, "RecurseCTE")
	require.Contains(t, plan, "weight_string(dt.c2)")

	mcmp.Exec(query)
	mcmp.Exec("select id, nxt, ci from cte_text order by id")
}

// TestRecursiveCTEUnionDistinctTypes checks that an unmerged UNION DISTINCT recursive CTE
// deduplicates BIT and GEOMETRY values, which are compared by their bytes, and values that MySQL
// converts to the type of the CTE's column, like MySQL does.
func TestRecursiveCTEUnionDistinctTypes(t *testing.T) {
	require.NoError(t, utils.WaitForAuthoritative(t, keyspaceName, "cte_text", clusterInstance.VtgateProcess.ReadVSchema))
	mcmp, closer := start(t)
	t.Cleanup(closer)

	// ids 1 and 2 have the same values and link to 2, so the CTE's rows repeat
	mcmp.Exec(`insert into cte_text(id, nxt, bt, bt2, pt, d) values
		(1, 2, b'1', b'10', ST_GeomFromText('POINT(1 1)'), '2023-01-01'),
		(2, 2, b'1', b'10', ST_GeomFromText('POINT(1 1)'), '2023-01-01')`)

	columnQueries := map[string]string{
		"table column": `with recursive cte as (select nxt, %[1]s from cte_text where id = 1
			union select t.nxt, t.%[1]s from cte_text t join cte on t.id = cte.nxt)
			select nxt, %[1]s from cte`,
		"pass through": `with recursive cte as (select nxt, %[1]s from cte_text where id = 1
			union select t.nxt, cte.%[1]s from cte_text t join cte on t.id = cte.nxt)
			select nxt, %[1]s from cte`,
		"under union all": `with recursive cte as (select nxt, %[1]s from cte_text where id = 1
			union select t.nxt, t.%[1]s from cte_text t join cte on t.id = cte.nxt)
			select nxt, %[1]s from cte union all select nxt, %[1]s from cte_text`,
	}
	queries := map[string]string{
		// the term repeats a column and the seed doesn't
		"repeated in the term": `with recursive cte as (select nxt, bt, bt2 from cte_text where id = 1
			union select t.nxt, t.bt, t.bt from cte_text t join cte on t.id = cte.nxt)
			select nxt, bt, bt2 from cte`,
		// MySQL stores 2.5 as 3 in the CTE's integer column
		"rounded value": `with recursive cte as (select nxt from cte_text where id = 1
			union select t.nxt + 0.5 from cte_text t join cte on t.id = cte.nxt)
			select nxt from cte`,
		"rounded text": `with recursive cte as (select nxt from cte_text where id = 1
			union select concat(t.nxt, '.5') from cte_text t join cte on t.id = cte.nxt)
			select nxt from cte`,
		// vtgate can't type json_value(), and MySQL returns the DATE that the term passes on as text
		"untyped date pass through": `with recursive cte as (
				select nxt, json_value(json_object('v', d), '$.v' returning date) as v from cte_text where id = 1
			union select t.nxt, cte.v from cte_text t join cte on t.id = cte.nxt)
			select nxt, v from cte`,
		// the parent reads the weight string, so the term is compared by its bytes
		"untyped date pass through and order": `with recursive cte as (
				select nxt, json_value(json_object('v', d), '$.v' returning date) as v from cte_text where id = 1
			union select t.nxt, cte.v from cte_text t join cte on t.id = cte.nxt)
			select nxt, v from cte order by v`,
	}
	for _, column := range []string{"bt", "pt"} {
		for name, query := range columnQueries {
			queries[column+" "+name] = fmt.Sprintf(query, column)
		}
	}

	for _, query := range queries {
		requireRecurseCTE(t, &mcmp, query)
	}

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			_, err := mcmp.VtConn.ExecuteFetch("set workload = "+workload, 1, false)
			require.NoError(t, err)
			for name, query := range queries {
				mcmp.Run(name, func(mcmp *utils.MySQLCompare) {
					mcmp.Exec(query)
				})
			}
		})
	}
}

// TestDistinctUnknownTypes checks that DISTINCT and UNION deduplicate the values of a column that
// vtgate can't type like MySQL does: text by MySQL's weight_string(), a DECIMAL, whose
// weight_string() is NULL, as a number, and a DATE by its value.
func TestDistinctUnknownTypes(t *testing.T) {
	require.NoError(t, utils.WaitForAuthoritative(t, keyspaceName, "cte_text", clusterInstance.VtgateProcess.ReadVSchema))
	mcmp, closer := start(t)
	t.Cleanup(closer)

	// 'a' and 'A' differ in case only, so whether they are duplicates depends on the collation. Ids 1
	// and 4 are in different shards, so the group with nxt 1 has another date in each.
	mcmp.Exec(`insert into cte_text(id, nxt, ci, bin, amt, d) values
		(1, 1, 'a', 'a', 4.50, '2023-01-01'), (2, 2, 'A', 'A', 4.50, '2023-01-01'),
		(3, 3, 'abc', 'abc', 5.50, '2024-01-01'), (4, 1, 'xyz', 'xyz', 6.50, '2024-01-01')`)

	// vtgate can't type quote() or json_value(), or an aggregate of them, so it deduplicates these rows itself
	queries := []string{
		"select distinct quote(ci) from cte_text",
		"select distinct quote(bin) from cte_text",
		"select quote(ci) from cte_text union select quote(ci) from cte_text where id > 2",
		"select distinct json_value(json_object('v', amt), '$.v' returning decimal(5, 2)) from cte_text",
		"select distinct max(json_value(json_object('v', d), '$.v' returning date)) from cte_text group by nxt",
		"select distinct min(json_value(json_object('v', d), '$.v' returning date)) from cte_text group by nxt",
	}
	for _, query := range queries {
		require.Contains(t, mcmp.VExplain(query), `"Distinct"`, query)
	}

	for _, workload := range []string{"olap", "oltp"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			_, err := mcmp.VtConn.ExecuteFetch("set workload = "+workload, 1, false)
			require.NoError(t, err)
			for _, query := range queries {
				mcmp.Exec(query)
			}
		})
	}
}
