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
	"testing"

	"vitess.io/vitess/go/test/endtoend/utils"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func start(t *testing.T) (utils.MySQLCompare, func()) {
	mcmp, err := utils.NewMySQLCompare(t, vtParams, mysqlParams)
	require.NoError(t, err)

	deleteAll := func() {
		_, _ = utils.ExecAllowError(t, mcmp.VtConn, "set workload = oltp")

		tables := []string{"t1", "t1_id2_idx", "t2", "t2_id4_idx", "u1", "u2"}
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

// TestUnionArmsOfDifferentWidths covers union queries whose inputs are planned
// wider than the union's own columns: a distinct arm carries the weight_string
// columns its dedup needs, a recursive CTE arm keeps the columns the recursion
// joins on, and an ApplyJoin arm carries its join columns. The planner trims the
// wider arms to the union's own visible width (its select list plus the columns
// pushed above it), so the Concatenate sees equal widths. The projection above
// the union resolves its select expressions by position, so a literal in the
// select list reads the value each arm supplies instead of one of the constant
// padding slots that Union.GetColumns appends up to the widest input. The
// results therefore match MySQL.
func TestUnionArmsOfDifferentWidths(t *testing.T) {
	mcmp, closer := start(t)
	defer closer()

	mcmp.Exec("insert into u1(id, name, manager_id) values(1, 'root', null), (2, 'alice', 1), (3, 'bob', 1), (4, 'carol', 2)")
	mcmp.Exec("insert into u2(id, name) values(10, 'alice'), (11, 'dave')")

	// a recursive CTE arm keeps the id column the recursion joins on; the wider CTE
	// arm is trimmed to the union's own columns (issue #21960)
	mcmp.AssertMatchesNoOrder(`with recursive cte as (select name, id from u1 where manager_id is null union all select e.name, e.id from u1 e inner join cte on e.manager_id = cte.id) select name from cte union all select name from u2`,
		`[[VARCHAR("root")] [VARCHAR("alice")] [VARCHAR("bob")] [VARCHAR("carol")] [VARCHAR("alice")] [VARCHAR("dave")]]`)

	// the distinct arm carries the weight_string column its dedup needs (issue #21995)
	mcmp.AssertMatchesNoOrder(`select name from u1 union select name from u2 union all select name from u1`,
		`[[VARCHAR("root")] [VARCHAR("alice")] [VARCHAR("bob")] [VARCHAR("carol")] [VARCHAR("dave")] [VARCHAR("root")] [VARCHAR("alice")] [VARCHAR("bob")] [VARCHAR("carol")]]`)

	// an ApplyJoin arm next to a distinct arm that carries extra columns
	mcmp.AssertMatchesNoOrder(`select name from u1 union select name from u2 union all select a.name from u1 a join u2 b on a.name = b.name`,
		`[[VARCHAR("root")] [VARCHAR("alice")] [VARCHAR("bob")] [VARCHAR("carol")] [VARCHAR("dave")] [VARCHAR("alice")]]`)

	// MySQL returns the distinct names of u1 and u2 followed by u2's rows with the
	// literal 1. Every arm keeps its own literal column, so the projection above
	// the union reads per-arm literals and vitess returns the same rows as MySQL.
	mcmp.AssertMatchesNoOrder(`select name, 0 from u1 union select name, 0 from u2 union all select name, 1 from u2`,
		`[[VARCHAR("root") INT64(0)] [VARCHAR("alice") INT64(0)] [VARCHAR("bob") INT64(0)] [VARCHAR("carol") INT64(0)] [VARCHAR("dave") INT64(0)] [VARCHAR("alice") INT64(1)] [VARCHAR("dave") INT64(1)]]`)

	// A limited, ordered arm adds its own sort columns, so every arm is wider than
	// the union's select list. The projection above the union resolves its columns
	// by position, so it reads the literal each arm supplies instead of the sort
	// column, and the query returns the same rows as MySQL.
	mcmp.AssertMatchesNoOrder(`select name, 0 from u1 union select name, 0 from u2 union all (select name, 1 from u1 order by id limit 10)`,
		`[[VARCHAR("root") INT64(0)] [VARCHAR("alice") INT64(0)] [VARCHAR("bob") INT64(0)] [VARCHAR("carol") INT64(0)] [VARCHAR("dave") INT64(0)] [VARCHAR("root") INT64(1)] [VARCHAR("alice") INT64(1)] [VARCHAR("bob") INT64(1)] [VARCHAR("carol") INT64(1)]]`)

	// An outer LIMIT sits above the union; it must not bypass the trim, which still
	// narrows each arm below the Limit before concatenation (issue #22059).
	mcmp.AssertMatchesNoOrder(`select name from u1 union select name from u2 union all select name from u1 limit 100`,
		`[[VARCHAR("root")] [VARCHAR("alice")] [VARCHAR("bob")] [VARCHAR("carol")] [VARCHAR("dave")] [VARCHAR("root")] [VARCHAR("alice")] [VARCHAR("bob")] [VARCHAR("carol")]]`)

	// A distinct union over a recursive CTE whose seed carries an extra constant
	// column: the padding slot that Union.GetColumns appends must not become a
	// DISTINCT comparison, or the checks reference a column the trim removes.
	mcmp.AssertMatchesNoOrder(`with recursive cte as (select id, 0 as extra from u1 where manager_id is null union all select e.id, 0 from u1 e inner join cte on e.manager_id = cte.id) select id from cte union select id from cte`,
		`[[INT64(1)] [INT64(2)] [INT64(3)] [INT64(4)]]`)
}
