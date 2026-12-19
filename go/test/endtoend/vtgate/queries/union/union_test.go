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

package union

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/test/endtoend/utils"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func start(t *testing.T) (utils.MySQLCompare, func()) {
	mcmp, err := utils.NewMySQLCompare(t, vtParams, mysqlParams)
	require.NoError(t, err)

	deleteAll := func() {
		_, _ = utils.ExecAllowError(t, mcmp.VtConn, "set workload = oltp")

		tables := []string{"t1", "t1_id2_idx", "t2", "t2_id4_idx", "ref"}
		for _, table := range tables {
			_, _ = mcmp.ExecAndIgnore("delete from " + table)
		}
		for _, shard := range clusterInstance.Keyspaces[0].Shards {
			_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("delete from ref", keyspaceName, true)
			require.NoError(t, err)
		}
	}

	deleteAll()

	return mcmp, func() {
		deleteAll()
		mcmp.Close()
	}
}

func TestUnionDistinct(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (1, 1), (2, 2), (3,3), (4,4)")
	mcmp.Exec("insert into t2(id3, id4) values (2, 3), (3, 4), (4,4), (5,5)")

	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			mcmp.AssertMatches("select 1 union select null", "[[INT64(1)] [NULL]]")
			mcmp.AssertMatches("select null union select null", "[[NULL]]")
			mcmp.AssertMatches("select * from (select 1 as col union select 2) as t", "[[INT64(1)] [INT64(2)]]")

			// test with real data coming from mysql
			mcmp.AssertMatches("select id1 from t1 where id1 = 1 union select id1 from t1 where id1 = 5", "[[INT64(1)]]")
			mcmp.AssertMatchesNoOrder("select id1 from t1 where id1 = 1 union select id1 from t1 where id1 = 4", "[[INT64(1)] [INT64(4)]]")
			mcmp.AssertMatchesNoOrder("select id1 from t1 where id1 = 1 union select 452 union select id1 from t1 where id1 = 4", "[[INT64(1)] [INT64(452)] [INT64(4)]]")
			mcmp.AssertMatchesNoOrder("select id1, id2 from t1 union select 827, 452 union select id3,id4 from t2",
				"[[INT64(4) INT64(4)] [INT64(1) INT64(1)] [INT64(2) INT64(2)] [INT64(3) INT64(3)] [INT64(827) INT64(452)] [INT64(2) INT64(3)] [INT64(3) INT64(4)] [INT64(5) INT64(5)]]")
			mcmp.AssertMatches("select 1 from dual where 1 IN (select 1 as col union select 2)", "[[INT64(1)]]")
			mcmp.AssertMatches("select 1 from dual union select id1 from t1 where id1 in (null)", "[[INT64(1)]]")
			mcmp.AssertMatches("select id1 from t1 where id1 in (null) union select 1 from dual", "[[INT64(1)]]")
			mcmp.AssertMatches(`SELECT 1 from t1 UNION SELECT 2 from t1`, `[[INT64(1)] [INT64(2)]]`)
			mcmp.AssertMatches(`SELECT 5 from t1 UNION SELECT 6 from t1`, `[[INT64(5)] [INT64(6)]]`)
			mcmp.AssertMatchesNoOrder(`SELECT id1 from t1 UNION SELECT id2 from t1`, `[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)]]`)
			mcmp.AssertMatchesNoOrder(`SELECT 1 from t1 UNION SELECT id2 from t1`, `[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)]]`)
			mcmp.AssertMatchesNoOrder(`SELECT 5 from t1 UNION SELECT id2 from t1`, `[[INT64(5)] [INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)]]`)
			mcmp.AssertMatchesNoOrder(`SELECT id1 from t1 UNION SELECT 2 from t1`, `[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)]]`)
			mcmp.AssertMatchesNoOrder(`SELECT id1 from t1 UNION SELECT 5 from t1`, `[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)] [INT64(5)]]`)
			mcmp.Exec(`select curdate() from t1 union select 3 from t1`)
			mcmp.Exec(`select curdate() from t1 union select id1 from t1`)
		})
	}
}

func TestUnionDistinctNumericCoercionLimit(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values (9007199254740992, 9007199254740992), (9007199254740993, 9007199254740993), (9007199254740994, 9007199254740994)")
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (9007199254740992), (9007199254740993), (9007199254740994)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (9007199254740992), (9007199254740993), (9007199254740994)", keyspaceName, true)
		require.NoError(t, err)
	}

	query := "select distinct id from (select distinct id from ref union all select distinct cast(id1 as double) as id from t1) dt limit 2"
	require.Contains(t, mcmp.VExplain(query), "Concatenate", "the regression must exercise a split UNION in VTGate")
	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			result := mcmp.Exec(query)
			assert.Len(t, result.Rows, 2, "DISTINCT must see values after UNION type coercion before applying LIMIT")
		})
	}
}

func TestUnionAggregateLimitPreservesInputs(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	insertRef := "insert into ref(id) values (1), (2)"
	utils.Exec(t, mcmp.MySQLConn, insertRef)
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet(insertRef, keyspaceName, true)
		require.NoError(t, err)
	}
	mcmp.Exec("insert into t1(id1, id2) values (3, 3), (4, 4)")
	for _, query := range []string{
		"select sum(id) from (select id from ref union all select id1 as id from t1) t having sum(id) > 0 limit 1",
		"select sum(id) + 1 from (select id from ref union all select id1 as id from t1) t limit 1",
	} {
		for _, workload := range []string{"oltp", "olap"} {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			vtResult, err := mcmp.VtConn.ExecuteFetch(query, 10, true)
			require.NoError(t, err, query)
			mysqlResult, err := mcmp.MySQLConn.ExecuteFetch(query, 10, true)
			require.NoError(t, err, query)
			utils.CompareVitessAndMySQLResults(t, query, mcmp.VtConn, vtResult, mysqlResult, utils.CompareOptions{})
		}
	}
}

func TestUnionAll(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into t1(id1, id2) values(1, 1), (2, 2)")
	mcmp.Exec("insert into t2(id3, id4) values(3, 3), (4, 4)")

	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			// union all between two selectuniqueequal
			mcmp.AssertMatches("select id1 from t1 where id1 = 1 union all select id1 from t1 where id1 = 4", "[[INT64(1)]]")

			// union all between two different tables
			mcmp.AssertMatchesNoOrder("(select id1,id2 from t1 order by id1) union all (select id3,id4 from t2 order by id3)",
				"[[INT64(1) INT64(1)] [INT64(2) INT64(2)] [INT64(3) INT64(3)] [INT64(4) INT64(4)]]")

			// union all between two different tables
			result := mcmp.Exec("(select id1,id2 from t1) union all (select id3,id4 from t2)")
			assert.Len(t, result.Rows, 4)

			// union all between two different tables
			mcmp.AssertMatchesNoOrder("select tbl2.id1 FROM  ((select id1 from t1 order by id1 limit 5) union all (select id1 from t1 order by id1 desc limit 5)) as tbl1 INNER JOIN t1 as tbl2  ON tbl1.id1 = tbl2.id1",
				"[[INT64(1)] [INT64(2)] [INT64(2)] [INT64(1)]]")

			// this test is quite good at uncovering races in the Concatenate engine primitive. make it run many times
			// see: https://github.com/vitessio/vitess/issues/15434
			for range 100 {
				// union all between two select unique in tables
				mcmp.AssertMatchesNoOrder("select id1 from t1 where id1 in (1, 2, 3, 4, 5, 6, 7, 8) union all select id1 from t1 where id1 in (1, 2, 3, 4, 5, 6, 7, 8)",
					"[[INT64(1)] [INT64(2)] [INT64(1)] [INT64(2)]]")
			}

			// 4 tables union all
			mcmp.AssertMatchesNoOrder("select id1, id2 from t1 where id1 = 1 union all select id3,id4 from t2 where id3 = 3 union all select id1, id2 from t1 where id1 = 2 union all select id3,id4 from t2 where id3 = 4",
				"[[INT64(1) INT64(1)] [INT64(2) INT64(2)] [INT64(3) INT64(3)] [INT64(4) INT64(4)]]")
		})
	}
	mcmp.Run("union push down", func(mcmp *utils.MySQLCompare) {
		mcmp.Exec(`
select sum(case when col = 1 then 1 else 0 end) 
from (
	select id1 as col from t1 
	union all 
	select id3 as col from t2
) as t`)
		mcmp.Exec(`
select sum(id1+id2+foo) 
from (
	select id1, id2, id1+id2 as foo from t1 
	union all 
	select id3, id4, id4*id4 from t2
	union all 
	select id3, id4, id1+id4 from t1 join t2 on id3 + 1 = id1
) as t`)
	})
}

// Ordered split UNIONs must preserve sort helpers and avoid treating arm-local
// constants as ORDER BY column positions, in both execution modes.
func TestUnionAllOrderedLimitPushdown(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)

	mcmp.Exec("insert into t1(id1, id2) values (1, -1), (2, -2), (20, -20), (21, -21), (22, -22), (23, -23), (24, -24), (25, -25)")
	mcmp.Exec("insert into t2(id3, id4) values (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)")
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (100), (101), (102)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (100), (101), (102)", keyspaceName, true)
		require.NoError(t, err)
	}

	require.NoError(t, utils.WaitForColumn(t, clusterInstance.VtgateProcess, keyspaceName, "t1", "name"))
	mcmp.Exec("update t1 set name = case id1 when 1 then 'abcdefghijklmnopq_z' when 2 then 'abcdefghijklmnopq_a' else 'm' end")
	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			mcmp.Exec("select name as x from t1 where id1 = 1 union all select name from t1 where id1 = 2 order by x limit 3")
			mcmp.Exec("select 1 as c from dual union all select count(*) from t1 order by c limit 3")
			mcmp.Exec("select * from (select count(*) c from t1 union all select count(*) from t2) t order by c limit 10")
			mcmp.Exec("select * from (select count(*) c from t1 union all select 7 from dual) t order by c limit 10")
			for _, second := range []string{"id2", "5"} {
				mcmp.Exec("select id1 as a, " + second + " as id1 from t1 union all select id3, id4 from t2 order by a limit 3")
			}
			for _, second := range []string{
				"select cast(id3 as signed) from t2",
				"(select cast(id3 as signed) from t2 order by cast(id3 as signed) limit 1)",
				"select cast(id as signed) from ref",
			} {
				// UNION ORDER BY ordinals are parameterized before planning in
				// normalized execution. Use the expression's output name here;
				// the planner regression covers the original ORDER BY 1 too.
				mcmp.ExecWithColumnCompare("select cast(id1 as signed) from t1 union all " + second + " order by `cast(id1 as signed)` limit 3")
			}
			// The outer ordering must not change which rows an arm's LIMIT selects.
			for _, query := range []string{
				"(select id1 as id from t1 order by id1 desc limit 2) union all (select id3 from t2) order by id limit 3",
				"(select id1 as id from t1 order by id1 desc limit 1, 2) union all (select id3 from t2) order by id limit 1, 3",
				"(select id1 as id from t1 order by id1 limit 2) union all (select id3 from t2) order by id desc limit 3",
				"(select id from ref order by id desc limit 1) union all (select id1 from t1) order by id desc limit 3",
				"(select id from ref order by id desc limit 1, 1) union all (select id1 from t1) order by id desc limit 3",
			} {
				mcmp.Exec(query)
			}
			mcmp.AssertMatchesNoOrder("(select id from ref order by id desc limit 1) union all (select id1 from t1) limit 100", "[[INT64(102)] [INT64(1)] [INT64(2)] [INT64(20)] [INT64(21)] [INT64(22)] [INT64(23)] [INT64(24)] [INT64(25)]]")

			// Split literal arms can report INT32 where MySQL's native UNION
			// reports INT64. Compare ordered numeric values for these rank keys.
			for _, query := range []string{
				"select 0 as ord, id1 as id from t1 where id1 = 1 union all select 1, id3 from t2 where id3 = 3 order by ord limit 3",
				"select 0 as ord, id1 as id from t1 where id1 = 1 union all select 1, id3 from t2 order by ord, id limit 3",
				"select 100 as ord, id1 as id from t1 where id1 = 1 union all select 1, id3 from t2 order by ord, id limit 3",
			} {
				actual := utils.Exec(t, mcmp.VtConn, query)
				expected := utils.Exec(t, mcmp.MySQLConn, query)
				require.Len(mcmp.AsT(), actual.Rows, len(expected.Rows))
				for i, row := range actual.Rows {
					require.Len(mcmp.AsT(), row, len(expected.Rows[i]))
					for j, value := range row {
						require.Equal(mcmp.AsT(), expected.Rows[i][j].ToString(), value.ToString())
					}
				}
			}
		})
	}
	utils.Exec(t, mcmp.VtConn, "set workload = oltp")

	mcmp.AssertMatches(
		"select id1 as id from t1 union all select id3 from t2 order by id limit 3",
		"[[INT64(1)] [INT64(2)] [INT64(3)]]",
	)
	mcmp.AssertMatches(
		"select id1 as id from t1 union all select id3 from t2 order by id desc limit 3",
		"[[INT64(25)] [INT64(24)] [INT64(23)]]",
	)
	mcmp.AssertMatches(
		"select 'All' as name from dual union all select cast(id1 as char) as name from t1 order by name",
		`[[VARCHAR("1")] [VARCHAR("2")] [VARCHAR("20")] [VARCHAR("21")] [VARCHAR("22")] [VARCHAR("23")] [VARCHAR("24")] [VARCHAR("25")] [VARCHAR("All")]]`,
	)
	mcmp.AssertMatches(
		"select cast(id1 as signed) as id from t1 union all select cast(id3 as signed) from t2 union select cast(id1 as signed) from t1 order by id limit 5",
		"[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)] [INT64(5)]]",
	)
	mcmp.AssertMatches(
		"select cast(id1 as signed) as id from t1 union all select cast(0 as signed) from dual order by id limit 5",
		"[[INT64(0)] [INT64(1)] [INT64(2)] [INT64(20)] [INT64(21)]]",
	)
	mcmp.AssertMatches(
		"select id1 as id from t1 union all select id3 from t2 union select id1 from t1 order by id limit 5",
		"[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)] [INT64(5)]]",
	)

	// Mixed UNION ALL and UNION must remain executable with or without ORDER BY.
	for _, query := range []string{
		"select id1 as id from t1 union all select id3 from t2 union select id1 from t1 limit 5",
		"select id1 as id from t1 union all select id3 from t2 union select id1 from t1 order by id limit 5",
	} {
		result := utils.Exec(t, mcmp.VtConn, query)
		assert.Len(t, result.Rows, 5)
	}

	// UNION's result collation is resolved from all arms before the final sort.
	mcmp.Exec("select convert(_utf8mb4'z' using utf8mb4) union all select convert(_latin1'a' using latin1) order by 1 limit 1")
}

func TestReferenceUnionAllRowsReturnedOnce(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	defer closer()

	// Seed the same reference row on both shards, as expected for a reference table.
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (100)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (100)", keyspaceName, true)
		require.NoError(t, err)
	}
	mcmp.Exec("insert into t1(id1, id2, name) values (1, 1, 'a'), (2, 2, 'A')")

	mcmp.AssertMatchesNoOrder(
		"select id from ref union all select id1 from t1",
		"[[INT64(100)] [INT64(1)] [INT64(2)]]",
	)
	mcmp.AssertMatches(
		"select cast(id as signed) as id from ref union all select cast(id1 as signed) from t1 union select cast(id1 as signed) from t1 order by id limit 5",
		"[[INT64(1)] [INT64(2)] [INT64(100)]]",
	)
	mcmp.AssertMatches(
		"select cast(id as signed) as id from ref union all select cast(id1 as signed) from t1 order by id limit 5",
		"[[INT64(1)] [INT64(2)] [INT64(100)]]",
	)
	mcmp.AssertMatchesNoOrder(
		"select id from ref union all select id1 from t1 where id1 = 1 union all select id1 from t1",
		"[[INT64(100)] [INT64(1)] [INT64(1)] [INT64(2)]]",
	)
	mcmp.AssertMatchesNoOrder(
		"select id1 from t1 where id1 = 1 union all select id from ref union all select id1 from t1",
		"[[INT64(1)] [INT64(100)] [INT64(1)] [INT64(2)]]",
	)
	mcmp.AssertMatchesNoOrder(
		"select 200 from dual union all select id1 from t1 where id1 = 1 union all select id1 from t1",
		"[[INT64(200)] [INT64(1)] [INT64(1)] [INT64(2)]]",
	)
	mcmp.AssertMatchesNoOrder(
		"select 1 from dual where exists (select 1 from t1 where id1 = 1) union all select id1 from t1",
		"[[INT64(1)] [INT64(1)] [INT64(2)]]",
	)
	mcmp.AssertMatchesNoOrder(
		"select r.id from ref r left join t1 u on u.id1 = r.id",
		"[[INT64(100)]]",
	)
	mcmp.AssertMatchesNoOrder(
		"select r.id from ref r left join t1 u on u.id1 = r.id union all select id1 from t1",
		"[[INT64(100)] [INT64(1)] [INT64(2)]]",
	)

	// UNION ALL keeps the reference and sharded inputs on separate routes, so
	// VTGate sorts their rows. Keep real table inputs so MySQL's own sort does
	// not hide an incorrect field-collation fallback in VTGate.
	utils.Exec(t, mcmp.MySQLConn, "update ref set name = 'B' where id = 100")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("update ref set name = 'B' where id = 100", keyspaceName, true)
		require.NoError(t, err)
	}
	mcmp.AssertMatches(
		"select name from ref union all select name from t1 order by name",
		"[[VARBINARY(\"A\")] [VARBINARY(\"B\")] [VARBINARY(\"a\")]]",
	)
	mcmp.AssertMatches(
		"select name from ref union select name from t1 order by name",
		"[[VARBINARY(\"A\")] [VARBINARY(\"B\")] [VARBINARY(\"a\")]]",
	)

	// The reference arm has more rows than the LIMIT, and its local first rows
	// are not the first rows of the complete UNION result.
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (101), (102), (103), (104), (105), (106)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (101), (102), (103), (104), (105), (106)", keyspaceName, true)
		require.NoError(t, err)
	}
	mcmp.Exec("insert into t1(id1, id2) values (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)")
	mcmp.AssertMatches(
		"select cast(id as signed) as id from ref union all select cast(id1 as signed) from t1 order by id desc limit 5",
		"[[INT64(106)] [INT64(105)] [INT64(104)] [INT64(103)] [INT64(102)]]",
	)
	// More than five distinct values expose an unordered limit below the sort.
	mcmp.AssertMatches(
		"select cast(id as signed) as id from ref union all select cast(id1 as signed) from t1 union select cast(id1 as signed) from t1 order by id limit 5",
		"[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)] [INT64(5)]]",
	)
	// Each shard has enough copies of 1 to exhaust a pushed LIMIT before
	// VTGate can deduplicate. Later rows must remain available to the sort.
	mcmp.Exec("insert into t2(id3, id4) values (1,1),(2,1),(3,1),(4,1),(5,1),(6,1),(7,1),(8,1),(9,1),(10,1),(11,1),(12,1),(13,1),(14,1),(15,1),(16,1),(17,1),(18,1),(19,1),(20,1),(21,2),(22,3),(23,4),(24,5),(25,6)")
	for _, workload := range []string{"oltp", "olap"} {
		utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
		mcmp.AssertMatches(
			"select distinct id from (select id4 as id from t2 union all select id from ref) t order by id limit 5",
			"[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)] [INT64(5)]]",
		)
	}
	result := utils.Exec(t, mcmp.VtConn, "select id1 from t1 union all select id3 from t2 union select id1 from t1 limit 5")
	assert.Len(t, result.Rows, 5)
}

func TestUnion(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()
	mcmp.Exec("insert into t1(id1, id2) values(1, 1), (2, 2)")

	mcmp.AssertMatches(`SELECT 1 UNION SELECT 1 UNION SELECT 1`, `[[INT64(1)]]`)
	mcmp.AssertMatches(`SELECT 1,'a' UNION SELECT 1,'a' UNION SELECT 1,'a' ORDER BY 1`, `[[INT64(1) VARCHAR("a")]]`)
	mcmp.AssertMatches(`SELECT 1,'z' UNION SELECT 2,'q' UNION SELECT 3,'b' ORDER BY 2`, `[[INT64(3) VARCHAR("b")] [INT64(2) VARCHAR("q")] [INT64(1) VARCHAR("z")]]`)
	mcmp.AssertMatches(`SELECT 1,'a' UNION ALL SELECT 1,'a' UNION ALL SELECT 1,'a' ORDER BY 1`, `[[INT64(1) VARCHAR("a")] [INT64(1) VARCHAR("a")] [INT64(1) VARCHAR("a")]]`)
	mcmp.AssertMatches(`(SELECT 1,'a') UNION ALL (SELECT 1,'a') UNION ALL (SELECT 1,'a') ORDER BY 1`, `[[INT64(1) VARCHAR("a")] [INT64(1) VARCHAR("a")] [INT64(1) VARCHAR("a")]]`)
	mcmp.AssertMatches(`(SELECT 1,'a') ORDER BY 1`, `[[INT64(1) VARCHAR("a")]]`)
	mcmp.AssertMatches(`(SELECT 1,'a' order by 1) union (SELECT 1,'a' ORDER BY 1)`, `[[INT64(1) VARCHAR("a")]]`)
	mcmp.AssertMatches(`(SELECT id2,'a' from t1 where id1 = 1) union (SELECT 'a',id2 from t1 where id1 = 2)`, `[[VARCHAR("1") VARCHAR("a")] [VARCHAR("a") VARCHAR("2")]]`)
}

// Reference and dual seeds must be returned once when a correlated recursive
// term is empty, even though resetting that term's routing produces Scatter.
func TestRecursiveUnionAllSeedReturnedOnceWithEmptyTerm(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (100)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (100)", keyspaceName, true)
		require.NoError(t, err)
	}
	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			for _, seed := range []string{"select id from ref", "select 100 as id from dual"} {
				query := "with recursive c as (" + seed + " union all select u.id1 from t1 u join c on u.id1 = c.id) select id from c"
				mcmp.AssertMatches(query, "[[INT64(100)]]")
				mcmp.AssertMatches(query+" union all select id1 from t1", "[[INT64(100)]]")
			}
		})
	}
}

func TestRecursiveUnionAllCoercesTermToSeedType(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)

	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (1)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (1)", keyspaceName, true)
		require.NoError(t, err)
	}
	mcmp.Exec("insert into t1(id1, id2, name) values (1, 1, 'ab')")

	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			numericQuery := "with recursive c as (select id from ref union all select u.id1 + 0.5 from c join t1 u on u.id1 = c.id where c.id < 2) select id from c order by id"
			require.Contains(t, mcmp.VExplain(numericQuery), "RecurseCTE", "the regression must exercise VTGate recursion")
			mcmp.AssertMatches(numericQuery, "[[INT64(1)] [INT64(2)]]")

			widthQuery := "with recursive c as (select cast(id as char(1)) as n from ref union all select u.name from c join t1 u on u.id1 = cast(c.n as unsigned) where c.n = '1') select n from c"
			require.Contains(t, mcmp.VExplain(widthQuery), "RecurseCTE", "the regression must exercise VTGate recursion")
			_, vtErr := mcmp.VtConn.ExecuteFetch(widthQuery, 100, true)
			_, mysqlErr := mcmp.MySQLConn.ExecuteFetch(widthQuery, 100, true)
			var vtSQLError, mysqlSQLError *sqlerror.SQLError
			require.ErrorAs(t, vtErr, &vtSQLError)
			require.ErrorAs(t, mysqlErr, &mysqlSQLError)
			assert.Equal(t, sqlerror.ERDataTooLong, vtSQLError.Number())
			assert.Equal(t, mysqlSQLError.Number(), vtSQLError.Number())
		})
	}
}

// Each arm fits the configured 2000-row budget; buffering both in a serialized
// OLAP session must fail before retaining their combined 2002 rows.
func TestSerializedUnionStreamMemoryLimit(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	const count = 1001
	refValues, userValues := make([]string, count), make([]string, count)
	for i := range count {
		refValues[i] = fmt.Sprintf("(%d)", i+1)
		userValues[i] = fmt.Sprintf("(%d, %d)", i+1, i+1)
	}
	mcmp.Exec("insert into t1(id1, id2) values " + strings.Join(userValues, ","))
	insert := "insert into ref(id) values " + strings.Join(refValues, ",")
	utils.Exec(t, mcmp.MySQLConn, insert)
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet(insert, keyspaceName, true)
		require.NoError(t, err)
	}
	utils.Exec(t, mcmp.VtConn, "set workload = olap")
	t.Cleanup(func() { mcmp.Exec("rollback") })
	query := "select id from ref union all select id1 from t1"
	for _, tc := range []struct{ name, query string }{
		{"small chunks", query},
		// Each shard sends many 32 KiB chunks. Delaying the written row at
		// the end of each scan keeps its MySQL fetch active at overflow.
		{"active tablet stream", "select id, repeat('x', 1024) from ref union all select t.id1, concat(repeat('x', 1024), if(t.id1 = 2001, sleep(0.1), 0)) from t1 t join ref r on r.id <= 10"},
	} {
		mcmp.Run(tc.name, func(mcmp *utils.MySQLCompare) {
			t := mcmp.AsT()
			mcmp.Exec("begin")
			mcmp.Exec("insert into t1(id1, id2) values (2001, 2001)")
			_, err := mcmp.VtConn.ExecuteFetch(tc.query, 20000, true)
			require.ErrorContains(t, err, "in-memory row count exceeded allowed limit of 2000")
			var mysqlErr *sqlerror.SQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, sqlerror.ERNetPacketTooLarge, mysqlErr.Number())
			// The failed SELECT must preserve both the transaction and earlier writes.
			mcmp.AssertMatches("select id2 from t1 where id1 = 2001", "[[INT64(2001)]]")
			mcmp.Exec("commit")
			mcmp.AssertMatches("select id2 from t1 where id1 = 2001", "[[INT64(2001)]]")
			mcmp.Exec("delete from t1 where id1 = 2001")
		})
	}
	mcmp.Exec("rollback")
	mcmp.Exec("begin")
	override := strings.Replace(query, "select id", "select /*vt+ IGNORE_MAX_MEMORY_ROWS=1 */ id", 1)
	result, err := mcmp.VtConn.ExecuteFetch(override, count*2, true)
	require.NoError(t, err)
	require.Len(t, result.Rows, count*2)
}

// A recursive CTE memory failure must leave an OLAP transaction usable.
func TestRecursiveStreamMemoryLimitPreservesTransaction(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	const count = 2001
	values := make([]string, count)
	for i := range count {
		values[i] = fmt.Sprintf("(%d)", i+1)
	}
	insert := "insert into ref(id) values " + strings.Join(values, ",")
	utils.Exec(t, mcmp.MySQLConn, insert)
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet(insert, keyspaceName, true)
		require.NoError(t, err)
	}
	utils.Exec(t, mcmp.VtConn, "set workload = olap")
	mcmp.Exec("begin")
	t.Cleanup(func() { mcmp.Exec("rollback") })
	mcmp.Exec("insert into t1(id1, id2) values (2001, 2001)")
	query := "with recursive c as (select id from ref union all select u.id1 from t1 u join c on u.id1 = c.id) select id from c"
	_, err := mcmp.VtConn.ExecuteFetch(query, 20000, true)
	require.ErrorContains(mcmp.AsT(), err, "in-memory row count exceeded allowed limit of 2000")
	var mysqlErr *sqlerror.SQLError
	require.ErrorAs(mcmp.AsT(), err, &mysqlErr)
	require.Equal(mcmp.AsT(), sqlerror.ERNetPacketTooLarge, mysqlErr.Number())
	// The memory error must not roll back the earlier write or abort the session.
	mcmp.AssertMatches("select id2 from t1 where id1 = 2001", "[[INT64(2001)]]")
	mcmp.Exec("commit")
	mcmp.AssertMatches("select id2 from t1 where id1 = 2001", "[[INT64(2001)]]")
	mcmp.Exec("delete from t1 where id1 = 2001")
}

// A cyclic term must stop at a WHERE depth guard for split recursive seeds,
// with the same results as an equivalent guard in the JOIN's ON clause.
func TestRecursiveWhereDepthGuard(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	mcmp.Exec("insert into t1(id1,id2) values (1,2),(2,3),(3,1)")
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (1)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (1)", keyspaceName, true)
		require.NoError(t, err)
	}
	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(mcmp.AsT(), mcmp.VtConn, "set workload = "+workload)
			// Explicit BIGINT seeds give both engines identical field types.
			for _, seed := range []string{"select id as n, cast(0 as signed) as lvl from ref", "select cast(1 as signed) as n, cast(0 as signed) as lvl from dual", "select id1 as n, cast(0 as signed) as lvl from t1 where id1 = 1"} {
				for _, guard := range []string{" where c.lvl < 5", " and c.lvl < 5"} {
					query := "with recursive c as (" + seed + " union all select u.id1, c.lvl + 1 from c join t1 u on u.id2 + 0 = c.n" + guard + ") select n,lvl from c order by lvl"
					mcmp.AssertMatches(query, "[[INT64(1) INT64(0)] [INT64(3) INT64(1)] [INT64(2) INT64(2)] [INT64(1) INT64(3)] [INT64(3) INT64(4)] [INT64(2) INT64(5)]]")
				}
			}
		})
	}
}

// A reference seed routed through VTGate recursion must return all of its rows
// even when its cardinality exceeds the recursion depth limit.
func TestRecursiveReferenceSeedLargerThanDepthLimit(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	const count = 1001
	values := make([]string, count)
	for i := range count {
		values[i] = "(" + strconv.Itoa(i+1) + ")"
	}
	insert := "insert into ref(id) values " + strings.Join(values, ",")
	utils.Exec(t, mcmp.MySQLConn, insert)
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet(insert, keyspaceName, true)
		require.NoError(t, err)
	}
	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			// The shared Exec helper caps fetched rows at 1000.
			query := "with recursive c as (select id from ref union all select u.id1 from t1 u join c on u.id1 = c.id) select id from c order by id"
			result, err := mcmp.VtConn.ExecuteFetch(query, count, true)
			require.NoError(mcmp.AsT(), err)
			expected, err := mcmp.MySQLConn.ExecuteFetch(query, count, true)
			require.NoError(mcmp.AsT(), err)
			utils.CompareVitessAndMySQLResults(mcmp.AsT(), query, mcmp.VtConn, result, expected, utils.CompareOptions{})
			require.Len(mcmp.AsT(), result.Rows, count)
		})
	}
}

// Branching reference-seeded recursion must honor the row and work bounds.
// Buffered rows reach the memory limit first; streaming reaches the work cap.
// The row override must not lift that independent work cap.
func TestRecursiveReferenceBranchingHonorsResourceLimits(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (1)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (1)", keyspaceName, true)
		require.NoError(t, err)
	}
	values := make([]string, 0, 22)
	for parent := 1; parent < 12; parent++ {
		values = append(values, "("+strconv.Itoa(2*parent-1)+","+strconv.Itoa(parent)+")", "("+strconv.Itoa(2*parent)+","+strconv.Itoa(parent)+")")
	}
	mcmp.Exec("insert into t2(id3, id4) values " + strings.Join(values, ","))
	// Two term rows per input produce 4095 rows over twelve levels, safely
	// bounded even when testing a binary without the row-budget guard.
	query := "with recursive c as (select id from ref union all select u.id4+1 from t2 u join c on u.id4 = c.id) select id from c"
	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			_, err := mcmp.VtConn.ExecuteFetch(query, 10000, true)
			if workload == "oltp" {
				require.ErrorContains(mcmp.AsT(), err, "in-memory row count exceeded allowed limit of 2000")
				var mysqlErr *sqlerror.SQLError
				require.ErrorAs(mcmp.AsT(), err, &mysqlErr)
				require.Equal(mcmp.AsT(), sqlerror.ERNetPacketTooLarge, mysqlErr.Number())
			} else {
				require.ErrorContains(mcmp.AsT(), err, "VT09030")
			}
			override := strings.Replace(query, "select id from c", "select /*vt+ IGNORE_MAX_MEMORY_ROWS=1 */ id from c", 1)
			_, err = mcmp.VtConn.ExecuteFetch(override, 10000, true)
			require.ErrorContains(mcmp.AsT(), err, "VT09030")
		})
	}
}

// A finite recursive query with four rows per level stays below the live
// frontier budget, but must honor the work bound scaled to its three seed rows.
// The row-memory override cannot bypass that independent 3000-term bound.
func TestRecursiveStreamingWorkBudget(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (1), (2), (3)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (1), (2), (3)", keyspaceName, true)
		require.NoError(t, err)
	}
	// Keep the fixture below the row budget so normal DML cleanup fits.
	values := make([]string, 1001)
	for i := range 1000 {
		values[i] = fmt.Sprintf("(%d,%d)", i+1, i+1)
	}
	// One extra edge branches the first seed, then the frontier stays at four.
	values[1000] = "(1001,1)"
	mcmp.Exec("insert into t2(id3,id4) values " + strings.Join(values, ","))
	utils.Exec(t, mcmp.VtConn, "set workload = olap")
	query := "with recursive c as (select id from ref union all select u.id4+1 from t2 u join c on u.id4 = c.id) select id from c"
	for _, workload := range []string{"oltp", "olap"} {
		utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
		override := strings.Replace(query, "select id from c", "select /*vt+ IGNORE_MAX_MEMORY_ROWS=1 */ id from c", 1)
		_, err := mcmp.VtConn.ExecuteFetch(override, 10000, true)
		require.ErrorContains(t, err, "VT09030")
		allowed := strings.Replace(override, "u.id4 = c.id", "u.id4 = c.id where u.id4 <= 750", 1)
		result, err := mcmp.VtConn.ExecuteFetch(allowed, 10000, true)
		require.NoError(t, err)
		expected, err := mcmp.MySQLConn.ExecuteFetch(allowed, 10000, true)
		require.NoError(t, err)
		utils.CompareVitessAndMySQLResults(t, allowed, mcmp.VtConn, result, expected, utils.CompareOptions{})
		require.Len(t, result.Rows, 3000)
	}
}

// An UPDATE target does not exempt independent scalar subqueries from
// preserving the left side of a dual/reference outer join.
func TestDMLScalarSubqueryPreservesOuterJoinRows(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	mcmp.Exec("insert into t1(id1,id2) values (1,1)")
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (100)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (100)", keyspaceName, true)
		require.NoError(t, err)
	}
	// Arithmetic on the indexed column forces Scatter rather than a lookup
	// miss, whose no-route fallback can otherwise hide duplicated left rows.
	for _, query := range []string{
		"update t1 set id2 = (select count(*) from (select 1 as x from dual) d left join t2 m on m.id4 + 1 = 5) where id1 = 1",
		"update t1 set id2 = (select count(*) from ref r left join t2 m on m.id4 + 1 = r.id) where id1 = 1",
	} {
		mcmp.Exec(query)
		mcmp.AssertMatches("select id2 from t1 where id1 = 1", "[[INT64(1)]]")
	}
}

// Recursive DISTINCT must either execute on one shard with MySQL's
// deduplication or fail at planning, never silently run as UNION ALL in VTGate.
func TestRecursiveDistinctReferenceSeeds(t *testing.T) {
	utils.SkipIfBinaryIsBelowVersion(t, 25, "vtgate")
	mcmp, closer := start(t)
	t.Cleanup(closer)
	utils.Exec(t, mcmp.MySQLConn, "insert into ref(id) values (100)")
	for _, shard := range clusterInstance.Keyspaces[0].Shards {
		_, err := shard.PrimaryTablet().VttabletProcess.QueryTablet("insert into ref(id) values (100)", keyspaceName, true)
		require.NoError(t, err)
	}
	mcmp.Exec("insert into t1(id1,id2) values (1,1)")
	for _, workload := range []string{"oltp", "olap"} {
		mcmp.Run(workload, func(mcmp *utils.MySQLCompare) {
			utils.Exec(t, mcmp.VtConn, "set workload = "+workload)
			for _, seed := range []string{"select id from ref", "select 100 as id from dual"} {
				query := "with recursive c as (" + seed + " union select u.id1 from t1 u join c on u.id1 = c.id) select id from c"
				_, err := mcmp.VtConn.ExecuteFetch(query, 1000, true)
				require.ErrorContains(mcmp.AsT(), err, "VT12001")
				require.ErrorContains(mcmp.AsT(), err, "recursive UNION DISTINCT")
				safe := strings.Replace(query, "u.id1 = c.id", "u.id1 = 1", 1)
				mcmp.AssertMatchesNoOrder(safe, "[[INT64(100)] [INT64(1)]]")
				mcmp.AssertMatchesNoOrder(safe+" union all select id1 from t1", "[[INT64(100)] [INT64(1)] [INT64(1)]]")
			}
		})
	}
}
