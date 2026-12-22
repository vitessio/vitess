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

package planbuilder

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/tableacl"
)

func TestBuildPermissions(t *testing.T) {
	tcases := []struct {
		input        string
		output       []Permission
		undetermined bool
	}{{
		input: "select * from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		input: "select * from t1 union select * from t2",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.READER,
		}, {
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "insert into t values()",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.WRITER,
		}},
	}, {
		input: "update t set a=1",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.WRITER,
		}},
	}, {
		input: "delete from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.WRITER,
		}},
	}, {
		input:  "set a=1",
		output: nil,
	}, {
		// A SET forwards its expressions to MySQL, which evaluates any
		// subquery in them, so those reads are checked.
		input: "set @v = (select v from secret limit 1)",
		output: []Permission{{
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		input: "set @a = 1, @b = (select count(*) from secret), @@sql_select_limit = (select n from other limit 1)",
		output: []Permission{{
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "other",
			Role:      tableacl.READER,
		}},
	}, {
		input:  "show variables like 'a%'",
		output: nil,
	}, {
		// A WHERE with no subquery reads nothing.
		input:  "show variables where Variable_name like 'a%'",
		output: nil,
	}, {
		// A SHOW forwards its WHERE clause to MySQL, which evaluates any
		// subquery in it, so those reads are checked. The SHOW's own subject
		// (the table of SHOW COLUMNS FROM t) stays unchecked as before.
		input: "show tables where Tables_in_d = (select name from secret limit 1)",
		output: []Permission{{
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		input: "show columns from t where Field in (select c from secret)",
		output: []Permission{{
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		input: "show status where Variable_name = (select v from secret where id = (select max(id) from other))",
		output: []Permission{{
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "other",
			Role:      tableacl.READER,
		}},
	}, {
		// A plain EXPLAIN, in any format, and DESCRIBE carry the explained
		// statement's permissions: MySQL reads const tables and evaluates
		// uncorrelated subqueries while it optimizes, and the plan shows the
		// outcome ("Impossible WHERE"), so an EXPLAIN answers a yes/no
		// question about the data. This is also the shape VEXPLAIN MYSQLPLAN
		// issues against every resolved shard.
		input: "describe select * from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		input: "explain format = json select * from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		input: "explain format = tree select * from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		input: "explain select 1 from dual where (select v from secret where id = 1) = 'guess'",
		output: []Permission{{
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		input: "explain update t set a = 1 where id in (select id from s)",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.WRITER,
		}, {
			TableName: "s",
			Role:      tableacl.READER,
		}},
	}, {
		// EXPLAIN ANALYZE executes the statement it explains, so it carries
		// that statement's permissions, the top-level split between READER
		// and WRITER included.
		input: "explain analyze select * from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		input: "explain analyze update t set a = 1 where id in (select id from s)",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.WRITER,
		}, {
			TableName: "s",
			Role:      tableacl.READER,
		}},
	}, {
		input: "explain analyze insert into t select * from s",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.WRITER,
		}, {
			TableName: "s",
			Role:      tableacl.READER,
		}},
	}, {
		input: "explain analyze delete from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.WRITER,
		}},
	}, {
		// A VALUES statement is explainable too; it reads only through the
		// subqueries in its rows.
		input:  "explain analyze values row(1, 2)",
		output: nil,
	}, {
		input: "explain analyze values row((select a from t))",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// A bare CREATE TABLE is a partial parse (the grammar keeps only the
		// prefix), indistinguishable from `create table t (select ...)`, so it
		// is flagged; MySQL rejects the bare form anyway.
		input: "create table t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.ADMIN,
		}},
		undetermined: true,
	}, {
		input: "rename table t1 to t2",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "t2",
			Role:      tableacl.ADMIN,
		}},
	}, {
		input: "flush tables t1, t2",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "t2",
			Role:      tableacl.ADMIN,
		}},
	}, {
		input: "drop table t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.ADMIN,
		}},
	}, {
		input:        "repair t",
		output:       nil,
		undetermined: true,
	}, {
		input: "select (select a from t2) from t1",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.READER,
		}, {
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "insert into t1 values((select a from t2), 1)",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.WRITER,
		}, {
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "update t1 set a = (select b from t2)",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.WRITER,
		}, {
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "delete from t1 where a = (select b from t2)",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.WRITER,
		}, {
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "select * from t1, t2",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.READER,
		}, {
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "select * from (t1, t2)",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.READER,
		}, {
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "update t1 join t2 on a=b set c=d",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.WRITER,
		}, {
			TableName: "t2",
			Role:      tableacl.WRITER,
		}},
	}, {
		input: "update (select * from t1) as a join t2 on a=b set c=d",
		output: []Permission{{
			TableName: "t2",
			Role:      tableacl.WRITER,
		}, {
			TableName: "t1", // derived table in update or delete needs reader permission as they cannot be modified.
		}},
	}, {
		input: "select next 10 values from seq",
		output: []Permission{{
			TableName: "seq",
			Role:      tableacl.WRITER,
		}},
	}, {
		input: "with t as (select count(*) as a from user) select a from t",
		output: []Permission{{
			TableName: "user",
			Role:      tableacl.READER,
		}},
	}, {
		input: "with d as (select id, count(*) as a from user) select d.a from music join d on music.user_id = d.id group by 1",
		output: []Permission{{
			TableName: "music",
			Role:      tableacl.READER,
		}, {
			TableName: "user",
			Role:      tableacl.READER,
		}},
	}, {
		input: "WITH t1 AS ( SELECT id FROM t2 ) SELECT * FROM t1 JOIN ks.t1 AS t3",
		output: []Permission{{
			TableName: "t2",
			Role:      tableacl.READER,
		}, {
			TableName: "t1",
			Role:      tableacl.READER,
		}},
	}, {
		input: "WITH RECURSIVE t1 (n) AS ( SELECT id from t2 UNION ALL SELECT n + 1 FROM t1 WHERE n < 5 ) SELECT * FROM t1 JOIN t1 AS t3",
		output: []Permission{{
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		// A parenthesized arm's WITH stays visible to the arms after it.
		input: "(with t1 as (select count(*) as a from user) select a from t1) union  select * from t1",
		output: []Permission{{
			TableName: "user",
			Role:      tableacl.READER,
		}},
	}, {
		// A non-recursive CTE is not visible inside its own definition, so the
		// reference in the CTE body is the real base table and must require a
		// READER permission. See GHSA-mv22-c3rp-c6m4.
		input: "with secret as (select * from secret) select * from secret",
		output: []Permission{{
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		// A non-recursive CTE that shadows a real table only shadows it for the
		// consumer, not for the CTE's own body.
		input: "with t as (select * from t where id in (select id from u)) select * from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}, {
			TableName: "u",
			Role:      tableacl.READER,
		}},
	}, {
		// An earlier sibling CTE is visible inside a later sibling's body and
		// carries no permission; the real table it wraps does.
		input: "with a as (select * from real1), b as (select * from a) select * from b",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// A recursive CTE may reference itself, so the self-reference in its own
		// body is the CTE and carries no permission.
		input: "with recursive t as (select * from real1 union all select * from t) select * from t",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// The consumer query sees its CTEs everywhere in its own block, not
		// only in the top-level FROM: a derived table reading the CTE carries
		// no permission, even if a base table of the same name exists.
		input: "with t as (select * from real1) select * from (select * from t) as s",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// A scalar subquery in the consumer's select list sees the CTE.
		input: "with t as (select * from real1) select (select max(id) from t) from real2",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// A subquery in the consumer's WHERE sees the CTE.
		input: "with t as (select * from real1) select * from real2 where id in (select id from t)",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// Both arms of a union see the CTE declared on the union.
		input: "with t as (select * from real1) select * from t union select * from t",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// A subquery in a DELETE's WHERE sees the CTE declared on the DELETE.
		input: "with t as (select * from real1) delete from real2 where id in (select id from t)",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.WRITER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// From the first parenthesized union arm that declares its own WITH
		// onward, MySQL no longer resolves the union's leading CTEs: a
		// same-named reference there is the real table and requires its
		// permission. The arms before that one still see the leading CTEs.
		input: "with t as (select * from real1) select * from t union all (with t as (select * from t) select * from t)",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// The arm's own WITH need not shadow anything for the leading CTEs to
		// become invisible; the arm's consumer reads the real table.
		input: "with t as (select * from real1) select * from t union all (with s as (select 1 as id) select * from t)",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// A plain arm after the arm with the WITH reads the real table too,
		// while the plain arm before it still reads the CTE.
		input: "with t as (select * from real1) select * from t union all (with s as (select 1 as id) select id from s) union all (select * from t)",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// The union's own ORDER BY is walked too, with the enclosing scopes.
		input: "with t as (select id from real1) select id from t union all (with s as (select 1 as id) select id from s) order by (select max(id) from real2)",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}},
	}, {
		// The ORDER BY of a parenthesized union arm sees the CTEs its last
		// arm saw, here the leading one.
		input: "with t as (select id from real1) select id from t union all (select id from real2 union all select id from real2 order by (select max(id) from t))",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}},
	}, {
		// From an arm with its own WITH onward, that WITH's names replace the
		// leading CTEs for the later arms and the union's own ORDER BY.
		input: "select id from real1 union all (with c as (select id from secret) select id from c) union all select id from c order by (select max(id) from c)",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		// A later arm with its own WITH replaces them again.
		input: "select id from real1 union all (with c as (select id from secret) select id from c) union all (with d as (select id from real2) select id from d) union all select id from c",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "c",
			Role:      tableacl.READER,
		}},
	}, {
		// A parenthesized nested union with its own WITH leaves behind
		// whatever its chain ended with.
		input: "(with c as (select id from secret) select id from c union all (with d as (select id from real2) select id from d)) union all select id from d union all select id from c",
		output: []Permission{{
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "c",
			Role:      tableacl.READER,
		}},
	}, {
		// A nested union without a WITH is transparent: an arm with its own
		// WITH inside it replaces the leading CTEs for the arms after it.
		input: "with c as (select id from real1) select id from c union all ((with e as (select id from real2) select id from e) union all select id from c)",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "c",
			Role:      tableacl.READER,
		}},
	}, {
		// ON DUPLICATE KEY UPDATE sees the CTEs the inserted rows' last arm
		// saw: the SELECT's own WITH here, and the WITH arm's names once an
		// arm declares one.
		input: "insert into tgt(id, x) with t as (select 1 as id) select id, id from t on duplicate key update x = (select max(id) from t)",
		output: []Permission{{
			TableName: "tgt",
			Role:      tableacl.WRITER,
		}},
	}, {
		input: "insert into tgt(id, x) with t as (select id from real1) select 1, id from t union all (with s as (select 1 as id) select 1, id from s) on duplicate key update x = (select max(x) from t)",
		output: []Permission{{
			TableName: "tgt",
			Role:      tableacl.WRITER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// Same with an arm declaring its own WITH elsewhere in the chain.
		input: "with t as (select id from real1) select id from t union all (select id from real2 union all select id from real2 order by (select max(id) from secret)) union all (with s as (select 1 as id) select id from s)",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		// A union's own ORDER BY sees its leading CTEs while no arm has hidden
		// them, and so does the ORDER BY of a parenthesized single-select arm.
		input: "with t as (select id from real1) select id from t union all select id from real2 order by (select max(id) from t)",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "with t as (select id from real1) select id from t union all (select id from real2 order by (select max(id) from t))",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}},
	}, {
		// A union inside a derived table sees the consumer's CTEs in its own
		// ORDER BY; it is not a union arm.
		input: "with t as (select id from real1) select * from (select id from real2 union all select id from real2 order by (select max(id) from t)) as d",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// When the arm with the WITH comes first, no arm sees the leading CTEs:
		// both t are table t. The leading t is never used, so real1 isn't read.
		input: "with t as (select * from real1) (with s as (select 1 as id) select * from t) union all select * from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}, {
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// Only the union's own leading WITH is affected. A CTE from an
		// enclosing query block stays visible in every arm, including inside
		// the arm's own CTE bodies.
		input: "with t as (select * from real1), s as (select * from t union all (with t as (select * from t) select * from t)) select * from s",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// Same for a union inside a derived table of the consumer.
		input: "with t as (select * from real1) select * from (select * from t union all (with s as (select 1 as id) select * from t)) as d",
		output: []Permission{{
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// A CTE joined into a multi-table UPDATE is a read source, never a
		// write target; it carries no WRITER permission of its own.
		input: "with t as (select * from real1) update real2 join t on real2.id = t.id set real2.x = 8",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.WRITER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// Same for a multi-table DELETE, in both syntaxes.
		input: "with t as (select * from real1) delete real2 from real2 join t on real2.id = t.id",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.WRITER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// MySQL refuses a CTE as the target of an UPDATE or DELETE, so a
		// same-named CTE derives no WRITER for the shadowed table: nothing can
		// be written through that name. The body's read still needs READER.
		input: "with t as (select * from t) delete from t",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		input: "with t as (select * from t) update t set x = 1",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		input: "with t as (select * from real1) delete from real2 using real2 join t on real2.id = t.id",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.WRITER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// A later sibling is not visible in an earlier body, so the
		// reference there is the real table. The CTE b is never used, so real1
		// isn't read.
		input: "with a as (select * from b), b as (select * from real1) select * from a",
		output: []Permission{{
			TableName: "b",
			Role:      tableacl.READER,
		}},
	}, {
		// A nested WITH inside a CTE's own body does not make the outer CTE
		// visible to itself either.
		input: "with a as (with b as (select * from a) select * from b) select * from a",
		output: []Permission{{
			TableName: "a",
			Role:      tableacl.READER,
		}},
	}, {
		// The self-reference is closed on INSERT ... SELECT as well.
		input: "insert into real2 with real1 as (select * from real1) select * from real1",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.WRITER,
		}, {
			TableName: "real1",
			Role:      tableacl.READER,
		}},
	}, {
		// And on a WITH declared by a derived table or an IN subquery.
		input: "select * from (with t as (select * from t) select * from t) as d",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		input: "select * from real2 where id in (with t as (select id from t) select id from t)",
		output: []Permission{{
			TableName: "real2",
			Role:      tableacl.READER,
		}, {
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// Statements whose tables the parser discards derive no permission
		// and are flagged instead, so the executor can fail closed on them.
		input:        "do (select * from t)",
		undetermined: true,
	}, {
		input:        "optimize table t",
		undetermined: true,
	}, {
		input:        "call proc()",
		undetermined: true,
	}, {
		input:        "load data infile 'x' into table t",
		undetermined: true,
	}, {
		// CREATE TABLE ... AS SELECT copies the selected rows at creation:
		// ADMIN on the new table is not enough, the source is read.
		input: "create table ct as select id from secret",
		output: []Permission{{
			TableName: "ct",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		// The SELECT is walked with full CTE scoping: a CTE name is not a
		// table, the base table it reads is.
		input: "create table ct as with t as (select id from secret) select id from t",
		output: []Permission{{
			TableName: "ct",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		input: "create table ct as select a.id from a join secret b on a.id = b.id",
		output: []Permission{{
			TableName: "ct",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "a",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		input: "create table ct as (select id from secret) union (select id from other)",
		output: []Permission{{
			TableName: "ct",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "other",
			Role:      tableacl.READER,
		}},
	}, {
		// With a column list, the parser keeps the table options alongside
		// the SELECT, so they are checked as in any other CREATE TABLE.
		// MySQL 8.0 and 8.4 refuse a UNION option with a SELECT; the check
		// doesn't rely on that.
		input: "create table m (id int) union=(secret) select id from other",
		output: []Permission{{
			TableName: "m",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "other",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.WRITER,
		}},
	}, {
		input: "create table f (id int) connection = 'x' select id from other",
		output: []Permission{{
			TableName: "f",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "other",
			Role:      tableacl.READER,
		}},
		undetermined: true,
	}, {
		// A CREATE TABLE the parser could not fully parse is forwarded to
		// MySQL as the client's raw text, so its source tables are unknown:
		// it must be flagged like any other opaque statement, not derived from
		// the prefix the parser kept. MySQL accepts each of these and copies
		// the rows.
		input:        "create table ct (select id from secret)",
		output:       []Permission{{TableName: "ct", Role: tableacl.ADMIN}},
		undetermined: true,
	}, {
		input:        "create table ct as table secret",
		output:       []Permission{{TableName: "ct", Role: tableacl.ADMIN}},
		undetermined: true,
	}, {
		// The parser keeps a truncated SELECT here (the first arm only), which
		// would derive READER on secret and miss other; flagged instead.
		input:        "create table ct as select id from secret except select id from other",
		output:       []Permission{{TableName: "ct", Role: tableacl.ADMIN}},
		undetermined: true,
	}, {
		// Here the parser also keeps the column list, so the table options
		// are checked as well, and finding no CONNECTION among them must not
		// clear the flag.
		input:        "create table ct (id int) select id from secret except select id from other",
		output:       []Permission{{TableName: "ct", Role: tableacl.ADMIN}},
		undetermined: true,
	}, {
		// A valid CREATE TABLE in syntax the grammar lacks (MySQL 8.0.21's
		// START TRANSACTION clause) is the same prefix-only parse, so it is
		// flagged too: the tablet cannot tell it from a row-copying form. The
		// exempt ACL is the way to run it under strict table ACL.
		input:        "create table t (id int) start transaction",
		output:       []Permission{{TableName: "t", Role: tableacl.ADMIN}},
		undetermined: true,
	}, {
		// A SERIAL column is parsed, so its CREATE TABLE is fully parsed and its
		// table set is known: drizzle-kit creates its migrations table this way.
		input:  "create table if not exists __drizzle_migrations (id serial primary key, hash text not null, created_at bigint)",
		output: []Permission{{TableName: "__drizzle_migrations", Role: tableacl.ADMIN}},
	}, {
		// A SERIAL DEFAULT VALUE column attribute is parsed too.
		input:  "create table t (id int serial default value)",
		output: []Permission{{TableName: "t", Role: tableacl.ADMIN}},
	}, {
		// A partially parsed ALTER TABLE is forwarded to MySQL as the
		// client's raw text, so the planner can't see what its unparsed tail
		// names, and it is flagged. The parser keeps only `alter table t`
		// here, so the UNION option derives no permission. MySQL 8.0 and 8.4
		// refuse this statement; the flag doesn't rely on that.
		input: "alter table t order by id, union = (secret)",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.ADMIN,
		}},
		undetermined: true,
	}, {
		input: "alter table t bogus",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.ADMIN,
		}},
		undetermined: true,
	}, {
		// The parser builds an ALTER TABLE for CREATE INDEX, so a partially
		// parsed CREATE INDEX is forwarded as raw text and flagged the same way.
		input: "create index i on t (c) bogus",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.ADMIN,
		}},
		undetermined: true,
	}, {
		// A MERGE table reads and writes the tables its UNION option names,
		// as the tablet's MySQL user, whenever it is queried, and the ACL then
		// sees only the MERGE table's name. So defining it requires READER
		// and WRITER on each of them.
		input: "create table m (id int) engine=merge union=(secret, other) insert_method=last",
		output: []Permission{{
			TableName: "m",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.WRITER,
		}, {
			TableName: "other",
			Role:      tableacl.READER,
		}, {
			TableName: "other",
			Role:      tableacl.WRITER,
		}},
	}, {
		// A repeated UNION option: the parser keeps both and MySQL binds only
		// the last. Every table named is checked, whichever one MySQL binds.
		input: "create table m (id int) engine=merge union=(a) union=(secret)",
		output: []Permission{{
			TableName: "m",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "a",
			Role:      tableacl.READER,
		}, {
			TableName: "a",
			Role:      tableacl.WRITER,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.WRITER,
		}},
	}, {
		input: "alter table m union=(otherdb.secret)",
		output: []Permission{{
			TableName: "m",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.WRITER,
		}},
	}, {
		input: "alter table m add column c int, engine=merge, union=(secret)",
		output: []Permission{{
			TableName: "m",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.WRITER,
		}},
	}, {
		// In an ALTER TABLE, a comma splits a repeated UNION option into two
		// groups of table options. MySQL binds the last; each group is checked.
		input: "alter table m union=(a), union=(secret)",
		output: []Permission{{
			TableName: "m",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "a",
			Role:      tableacl.READER,
		}, {
			TableName: "a",
			Role:      tableacl.WRITER,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.WRITER,
		}},
	}, {
		// A FEDERATED table sends every read and write to the table that its
		// CONNECTION string names, which can be on this same server, and the
		// string can't be checked by name, so it is flagged. The engine the
		// statement names, if any, doesn't reliably tell which one MySQL
		// uses, so it is flagged whatever the engine.
		input:        "create table f (id int) connection = 'x'",
		output:       []Permission{{TableName: "f", Role: tableacl.ADMIN}},
		undetermined: true,
	}, {
		// A later option in the same list doesn't clear the flag.
		input:        "create table f (id int) connection = 'x' engine = innodb",
		output:       []Permission{{TableName: "f", Role: tableacl.ADMIN}},
		undetermined: true,
	}, {
		// An ALTER TABLE can set table options in more than one place; a
		// later group doesn't clear the flag.
		input:        "alter table f CONNECTION = 'x', add column c int, engine = innodb",
		output:       []Permission{{TableName: "f", Role: tableacl.ADMIN}},
		undetermined: true,
	}, {
		// CREATE TABLE ... LIKE copies a MERGE source's UNION list, and the
		// statement doesn't show whether the source is a MERGE table. So the
		// source requires READER and WRITER, as a UNION table does.
		input: "create table t like m",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "m",
			Role:      tableacl.READER,
		}, {
			TableName: "m",
			Role:      tableacl.WRITER,
		}},
	}, {
		// EXCHANGE PARTITION swaps rows both ways: the named table's rows
		// move into a partition of the altered table, and that partition's
		// rows move into the named table. So both tables require ADMIN,
		// READER and WRITER.
		input: "alter table p exchange partition p0 with table secret",
		output: []Permission{{
			TableName: "p",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.WRITER,
		}, {
			TableName: "p",
			Role:      tableacl.READER,
		}, {
			TableName: "p",
			Role:      tableacl.WRITER,
		}},
	}, {
		// CREATE VIEW reads nothing at creation time, but the view reads its
		// source tables as the tablet's MySQL user whenever it is queried,
		// and the ACL then sees only the view's name, so the source is
		// checked when the view is defined, as MySQL requires SELECT on it.
		input: "create view v as select id from secret",
		output: []Permission{{
			TableName: "v",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		input: "create or replace view v as select a.id from a join secret b on a.id = b.id",
		output: []Permission{{
			TableName: "v",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "a",
			Role:      tableacl.READER,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		input: "alter view v as select id from secret",
		output: []Permission{{
			TableName: "v",
			Role:      tableacl.ADMIN,
		}, {
			TableName: "secret",
			Role:      tableacl.READER,
		}},
	}, {
		// c is used where the inner x is visible, so c's definition reads the
		// inner x, whose definition reads c. c is hidden there, as its
		// definition is being walked, so that c is table c.
		input:  "with x as (select 1 a), c as (select * from x) select * from (with x as (select * from c) select * from c) d",
		output: []Permission{{TableName: "c", Role: tableacl.READER}},
	}, {
		// u is used where the inner c is visible, so u's definition reads the
		// inner c, whose definition reads u. u is hidden there, as its
		// definition is being walked, so that u is table u.
		input:  "with u as (select a from c) select * from (with c as (select a from u) select a from u) d",
		output: []Permission{{TableName: "u", Role: tableacl.READER}},
	}, {
		// As above, with an outer x that reads t. The outer x is never used,
		// so t isn't read.
		input:  "with x as (select a from t), c as (select * from x) select * from (with x as (select * from c) select * from c) as d",
		output: []Permission{{TableName: "c", Role: tableacl.READER}},
	}, {
		// c is used where the inner t is visible, so c's definition reads the
		// CTE t, which reads no table.
		input:  "with c as (select a from t) select a from (with t as (select 5 a) select a from c) d",
		output: nil,
	}, {
		// A RECURSIVE CTE that uses itself reads its own rows, no table.
		input:  "with recursive r as (select 1 a union all select a+1 from r where a < 3 union all select a+2 from r where a < 2) select * from r",
		output: nil,
	}, {
		input: "with recursive r as (select a from t1 union all select r.a+1 from r join t2 on t2.a = r.a where r.a < 3) select * from r",
		output: []Permission{{
			TableName: "t1",
			Role:      tableacl.READER,
		}, {
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		input: "with recursive r as (select 1 a union all select a+1 from r where a < (select max(a) from t2)) select * from r",
		output: []Permission{{
			TableName: "t2",
			Role:      tableacl.READER,
		}},
	}, {
		// So does a use where more CTEs are visible than where the walk of its
		// definition started.
		input:  "with recursive r as (select 1 a union all (with x as (select 1 b) select a+1 from r, x where a < 3)) select * from r",
		output: nil,
	}, {
		// Only the last visible CTE of a RECURSIVE clause is the one whose
		// definition is being walked. c is an earlier one, so r's definition
		// reads t through it.
		input: "with recursive c as (select a from t), r as (select 1 a union all select a from c) select a from r",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// c is used from inside r's definition, where r is visible as the CTE
		// whose definition is being walked, and then from the second arm,
		// where r is visible as an ordinary CTE. The same CTEs are visible at
		// both uses, but only the second walks r's definition, where c is
		// hidden, so that c is table c. (MySQL rejects this statement, as r
		// uses itself through another CTE.)
		input: "with c as (select * from r) select * from (with recursive r as (select 1 a union all select a+1 from c where a < 3) select * from r union all select * from c) d",
		output: []Permission{{
			TableName: "c",
			Role:      tableacl.READER,
		}},
	}, {
		// An UPDATE's own WITH clause is visible in its subqueries, where c is
		// used. The inner t is visible there, so c's definition reads u. The
		// inner d isn't visible in the WHERE, so that d is table d.
		input: "with c as (select a from t) update tgt set a = (with t as (select a from u), d as (select a from r) select max(a) from c) where exists (select a from d)",
		output: []Permission{{
			TableName: "tgt",
			Role:      tableacl.WRITER,
		}, {
			TableName: "u",
			Role:      tableacl.READER,
		}, {
			TableName: "d",
			Role:      tableacl.READER,
		}},
	}, {
		// A VALUES statement's own WITH clause is visible in its rows, where
		// c is used, and not outside it, where u is table u.
		input: "select 1 from (with c as (select a from t), u as (select 1 a) values row((select max(a) from c))) x join (select a from u) y",
		output: []Permission{{
			TableName: "t",
			Role:      tableacl.READER,
		}, {
			TableName: "u",
			Role:      tableacl.READER,
		}},
	}, {
		// The WITH clause of an INSERT's UNION is visible in its ON DUPLICATE
		// KEY UPDATE.
		input: "insert into tgt(a) with c as (select a from t) select 1 a union all select 2 on duplicate key update a = (select max(a) from c)",
		output: []Permission{{
			TableName: "tgt",
			Role:      tableacl.WRITER,
		}, {
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// c is used in d1, where the inner t is visible, and in d2, where
		// it isn't: the same definition reads s1 at the first use and t at
		// the second.
		input: "with c as (select a from t) select * from (with t as (select a from s1) select a from c) d1 join (select a from c) d2",
		output: []Permission{{
			TableName: "s1",
			Role:      tableacl.READER,
		}, {
			TableName: "t",
			Role:      tableacl.READER,
		}},
	}, {
		// Two different CTEs named d, each walked once with the same CTEs
		// visible. c is used where the outer d is visible. In c's first arm,
		// d is the outer d, which reads the CTE e, which reads the inner d,
		// which reads table d: both d are hidden there. c's second arm walks
		// e again, with the outer d visible: e reads the inner d, which reads
		// the outer d, which reads table e, as e is hidden there.
		input: "with c as (with e as (with d as (select 1 a from d) select 1 a from d) select 1 a from d union all select 1 a from e) select 1 from (with d as (select 1 a from e) select 1 a from c) t",
		output: []Permission{{
			TableName: "d",
			Role:      tableacl.READER,
		}, {
			TableName: "e",
			Role:      tableacl.READER,
		}},
	}}

	for _, tcase := range tcases {
		t.Run(tcase.input, func(t *testing.T) {
			stmt, err := sqlparser.NewTestParser().Parse(tcase.input)
			require.NoError(t, err)
			got, undetermined := BuildPermissions(stmt)
			utils.MustMatch(t, tcase.output, got)
			utils.MustMatch(t, tcase.undetermined, undetermined)
		})
	}
}

// TestBuildPermissionsCTEResolutionWork checks what counts towards
// maxCTEResolutionWork and maxCTENesting: a statement that stays within them
// gets the tables it reads however large it is, and one that goes past them is
// undetermined.
func TestBuildPermissionsCTEResolutionWork(t *testing.T) {
	build := func(t *testing.T, query string) ([]Permission, bool) {
		t.Helper()
		stmt, err := sqlparser.NewTestParser().Parse(query)
		require.NoError(t, err)
		return BuildPermissions(stmt)
	}
	reader := func(tables ...string) (permissions []Permission) {
		for _, table := range tables {
			permissions = append(permissions, Permission{TableName: table, Role: tableacl.READER})
		}
		return permissions
	}
	// repeat returns n strings made by f, separated by sep.
	repeat := func(n int, sep string, f func(i int) string) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = f(i)
		}
		return strings.Join(parts, sep)
	}
	// tables returns "t, t, ..., t", n times: each costs the number of WITH
	// clauses visible when the definition that names it is walked again.
	tables := func(n int) string {
		return strings.Repeat("t, ", n-1) + "t"
	}

	t.Run("large definition used once", func(t *testing.T) {
		// c's definition alone would cost more than the limit allows, but it
		// is walked only once, which is free.
		permissions, undetermined := build(t, fmt.Sprintf("with c as (select 1 from %s) select * from c", tables(maxCTEResolutionWork+1)))
		assert.False(t, undetermined)
		assert.Equal(t, reader("t"), permissions)
	})

	t.Run("large expression walked again", func(t *testing.T) {
		// c is used in 33 places with different CTEs visible, so its
		// definition is walked 33 times. Its WHERE is large, but names no
		// table, so walking it again costs nothing.
		where := repeat(20000, " or ", func(int) string { return "a = 1" })
		columns := repeat(33, ", ", func(i int) string {
			return fmt.Sprintf("(with d as (select %d k) select count(*) from c, d where a < k)", i)
		})
		permissions, undetermined := build(t, fmt.Sprintf("with c as (select a from t where %s) select %s", where, columns))
		assert.False(t, undetermined)
		assert.Equal(t, reader("t"), permissions)
	})

	t.Run("nested definitions walked again", func(t *testing.T) {
		// c's definition is a chain of 60 nested WITH clauses, and c is used
		// in two places with different CTEs visible, so every definition of
		// the chain is walked twice. Walking one doesn't enter the ones nested
		// in it, so each is charged once, not once for every level around it.
		query := "select * from t"
		for i := range 60 {
			query = fmt.Sprintf("with a%d as (%s) select * from a%d, %s", i, query, i, tables(200))
		}
		query = fmt.Sprintf("with c as (%s) select * from (with x as (select 1) select * from c) d1, (with y as (select 1) select * from c) d2", query)
		permissions, undetermined := build(t, query)
		assert.False(t, undetermined)
		assert.Equal(t, reader("t"), permissions)
	})

	t.Run("same CTEs visible", func(t *testing.T) {
		// Each a_i uses a_(i-1) twice, so a8 uses a0 256 times, always with
		// the same CTEs visible. Walking a0's definition at every use would
		// take more than the limit allows; it is walked once, and reads table
		// c through the inner x, as in TestBuildPermissions.
		chain := repeat(8, ", ", func(i int) string {
			return fmt.Sprintf("a%d as (select * from a%d join a%d b)", i+1, i, i)
		})
		permissions, undetermined := build(t, fmt.Sprintf("with x as (select 1 a), c as (select * from x), a0 as (select * from (with x as (select * from c) select * from c) d, %s), %s select * from a8", tables(5000), chain))
		assert.False(t, undetermined)
		assert.Equal(t, reader("t", "c"), permissions)
	})

	t.Run("many CTEs in one WITH clause", func(t *testing.T) {
		// A large WITH clause is searched through an index of its names. A
		// definition still sees only the CTEs before its own: c5 uses c4, and
		// c7 uses table c8.
		ctes := repeat(100, ", ", func(i int) string {
			switch i {
			case 4:
				return "c4 as (select 1 from t)"
			case 5:
				return "c5 as (select 1 from c4)"
			case 7:
				return "c7 as (select 1 from c8)"
			}
			return fmt.Sprintf("c%d as (select 1)", i)
		})
		permissions, undetermined := build(t, fmt.Sprintf("with %s select 1 from c5, c7, c8, c99, c100", ctes))
		assert.False(t, undetermined)
		assert.Equal(t, reader("t", "c8", "c100"), permissions)
	})

	t.Run("work runs out", func(t *testing.T) {
		// c is used in 300 places with different CTEs visible, so its
		// definition is walked 300 times, which costs more than the limit
		// allows.
		uses := repeat(300, ", ", func(i int) string {
			return fmt.Sprintf("(with d%d as (select 1) select * from c) x%d", i, i)
		})
		_, undetermined := build(t, fmt.Sprintf("with c as (select 1 from %s) select 1 from %s", tables(2000), uses))
		assert.True(t, undetermined)
	})

	// nest wraps "select 1 from <innermost>" in n derived tables, each with a
	// WITH clause of its own and from in its FROM.
	nest := func(n int, innermost, from string) string {
		query := "select 1 from " + innermost
		for i := range n {
			query = fmt.Sprintf("with w%d as (select 1) select 1 from (%s) e%d%s", i, query, i, from)
		}
		return query
	}

	t.Run("many uses under nested WITH clauses", func(t *testing.T) {
		// c is used 4000 times under 300 nested WITH clauses, always with
		// the same CTEs visible, so its definition is walked once. Looking
		// it up at each use still takes the visible clauses into account,
		// and adds up past the limit.
		uses := repeat(4000, ", ", func(int) string { return "c" })
		_, undetermined := build(t, fmt.Sprintf("with c as (select a from t) select * from (%s) d", nest(300, uses, "")))
		assert.True(t, undetermined)
	})

	t.Run("WITH clauses walked again under nested WITH clauses", func(t *testing.T) {
		// c is used at each of 300 nested levels, with different CTEs visible
		// at each, and its definition has 40 WITH clauses. Adding one of them
		// to the visible ones takes all of those into account every time the
		// definition is walked, and adds up past the limit.
		clauses := repeat(40, ", ", func(i int) string {
			return fmt.Sprintf("(with d%d as (select 1) select 1) x%d", i, i)
		})
		_, undetermined := build(t, fmt.Sprintf("with c as (select 1 from %s) select * from (%s) d", clauses, nest(300, "c", ", c")))
		assert.True(t, undetermined)
	})

	t.Run("nesting", func(t *testing.T) {
		// Each a_i uses a_(i-1), so walking the last one's definition walks
		// all n, each inside the one before. MySQL 8.0 and 8.4 run this
		// statement with up to 63 CTEs.
		chain := func(n int) string {
			ctes := repeat(n-1, ", ", func(i int) string {
				return fmt.Sprintf("a%d as (select a from a%d)", i+1, i)
			})
			return fmt.Sprintf("with a0 as (select a from t), %s select a from a%d", ctes, n-1)
		}
		permissions, undetermined := build(t, chain(maxCTENesting))
		assert.False(t, undetermined)
		assert.Equal(t, reader("t"), permissions)

		permissions, undetermined = build(t, chain(maxCTENesting+1))
		assert.True(t, undetermined)
		assert.Empty(t, permissions)
	})
}
