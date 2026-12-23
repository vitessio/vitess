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

package schemadiff

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/sqlparser"
)

const (
	// loopB is a foreign key loop together with a table a that references b.
	loopB = "create table b (id int primary key, a_id int, key a (a_id), constraint b_a foreign key (a_id) references a (id));"

	// loopCD is a pair of tables that reference each other.
	loopCD = "create table c (id int primary key, d_id int, key d (d_id), constraint c_d foreign key (d_id) references d (id)); create table d (id int primary key, c_id int, key c (c_id), constraint d_c foreign key (c_id) references c (id));"
)

// describeDiffs returns a short description of each diff, e.g. "CREATE TABLE t".
func describeDiffs(diffs []EntityDiff) []string {
	descriptions := []string{}
	for _, diff := range diffs {
		words := strings.Fields(diff.CanonicalStatementString())
		descriptions = append(descriptions, strings.Join([]string{words[0], words[1], diff.EntityName()}, " "))
	}
	return descriptions
}

// TestOrderedDiffs validates the order of diffs, or else the ones that conflict.
func TestOrderedDiffs(t *testing.T) {
	const (
		child        = "create table child (id int primary key, a_id int, key a (a_id));"
		childWithFK  = "create table child (id int primary key, a_id int, key a (a_id), constraint child_a foreign key (a_id) references a (id));"
		loop         = "create table a (id int primary key, b_id int, key b (b_id), constraint a_b foreign key (b_id) references b (id));" + loopB
		linkedLoops  = "create table a (id int primary key, b_id int, c_id int, key b (b_id), key c (c_id), constraint a_b foreign key (b_id) references b (id), constraint a_c foreign key (c_id) references c (id));" + loopB + loopCD
		parent       = "create table parent (id int primary key);"
		moveNameFrom = parent + "create table a (id int primary key, x int, key x (x)); create table b (id int primary key, x int, key x (x), constraint moved foreign key (x) references parent (id));"
		moveNameTo   = parent + "create table a (id int primary key, x int, key x (x), constraint moved foreign key (x) references parent (id)); create table b (id int primary key, x int, key x (x), constraint b_c foreign key (x) references c (id));" + loopCD
		threeWayLoop = "create table a (id int primary key, x int, key x (x), constraint a_b foreign key (x) references b (id)); create table b (id int primary key, x int, key x (x), constraint b_c foreign key (x) references c (id)); create table c (id int primary key, x int, key x (x), constraint c_a foreign key (x) references a (id));"
	)
	tt := []struct {
		name       string
		from       string
		to         string
		fkStrategy int
		expect     []string

		// expectConflicting are the diffs due to which there's no valid order.
		expectConflicting []string
	}{
		{
			name:       "table references a new loop",
			from:       child,
			to:         childWithFK + loop,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE a", "CREATE TABLE b", "ALTER TABLE child"},
		},
		{
			name:       "table references a new loop that references another new loop",
			from:       child,
			to:         childWithFK + linkedLoops,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE c", "CREATE TABLE d", "CREATE TABLE a", "CREATE TABLE b", "ALTER TABLE child"},
		},
		{
			name:       "linked loops, create table first",
			from:       child,
			to:         childWithFK + linkedLoops,
			fkStrategy: ForeignKeyCheckStrategyCreateTableFirst,
			expect:     []string{"CREATE TABLE c", "CREATE TABLE d", "CREATE TABLE a", "CREATE TABLE b", "ALTER TABLE child"},
		},
		{
			name:              "linked loops, strict",
			from:              child,
			to:                childWithFK + linkedLoops,
			fkStrategy:        ForeignKeyCheckStrategyStrict,
			expectConflicting: []string{"CREATE TABLE a", "CREATE TABLE b"},
		},
		{
			name:       "table no longer references a dropped loop",
			from:       childWithFK + loop,
			to:         child,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"ALTER TABLE child", "DROP TABLE b", "DROP TABLE a"},
		},
		{
			name:       "loop of three tables",
			to:         threeWayLoop,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE a", "CREATE TABLE b", "CREATE TABLE c"},
		},
		{
			name:              "loop of three tables, create table first",
			to:                threeWayLoop,
			fkStrategy:        ForeignKeyCheckStrategyCreateTableFirst,
			expectConflicting: []string{"CREATE TABLE a", "CREATE TABLE b", "CREATE TABLE c"},
		},
		{
			name:       "constraint name moves to a table that is otherwise unrelated",
			from:       moveNameFrom,
			to:         moveNameTo,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE c", "CREATE TABLE d", "ALTER TABLE b", "ALTER TABLE a"},
		},
		{
			name:       "view reads from a dropped table that is replaced by a view",
			from:       loop + "create table t (id int primary key);",
			to:         "create table t (id int primary key); create view b as select id from t; create view v as select id from b;",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP TABLE a", "DROP TABLE b", "CREATE VIEW b", "CREATE VIEW v"},
		},
		{
			name:       "view selects all columns of a table that can only be altered later",
			from:       "create table t0 (id int primary key); create table t1 (id int primary key, x int, key x (x), constraint t1_t0 foreign key (x) references t0 (id)); create table t2 (id int primary key, x int, key x (x), constraint t2_t1 foreign key (x) references t1 (x));",
			to:         "create table t1 (id int primary key); create view v as select * from t1; create view t2 as select * from t1;",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP TABLE t2", "ALTER TABLE t1", "DROP TABLE t0", "CREATE VIEW t2", "CREATE VIEW v"},
		},
		{
			name:       "view that selects all columns precedes the table change if its old definition reads a dropped column",
			from:       "create table t (id int primary key, x int); create view v as select x from t;",
			to:         "create table t (id int primary key); create view v as select * from t;",
			fkStrategy: ForeignKeyCheckStrategyStrict,
			expect:     []string{"ALTER VIEW v", "ALTER TABLE t"},
		},
		{
			name:       "drop loop that references another dropped table",
			from:       "create table parent (id int primary key); create table a (id int primary key, a int, b int, key a (a), key b (b), constraint a_a foreign key (a) references parent (id), constraint a_b foreign key (b) references b (id)); create table b (id int primary key, b int, key b (b), constraint b_b foreign key (b) references a (id)); create view v as select * from parent;",
			to:         "",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP VIEW v", "DROP TABLE b", "DROP TABLE a", "DROP TABLE parent"},
		},
		{
			name:       "drop linked loops",
			from:       "create table a (id int primary key, x int, key x (x), constraint a_d foreign key (x) references d (id)); create table b (id int primary key, x int, key x (x), constraint b_c foreign key (x) references c (id)); create table c (id int primary key, x int, y int, key x (x), key y (y), constraint c_b foreign key (x) references b (id), constraint c_d foreign key (y) references d (id)); create table d (id int primary key, x int, key x (x), constraint d_a foreign key (x) references a (id));",
			to:         "",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP TABLE c", "DROP TABLE b", "DROP TABLE d", "DROP TABLE a"},
		},
		{
			name:       "views replace a dropped loop and a dropped table",
			from:       "create table a (id int primary key, a int, key a (a), constraint a_a foreign key (a) references b (id)); create table b (id int primary key, b int, key b (b), constraint b_b foreign key (b) references a (id)); create table t (id int primary key);",
			to:         "create view b as select * from source; create table source (id int primary key, x int); create view t as select id from b; create table unrelated (id int primary key, y int);",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE source", "DROP TABLE t", "DROP TABLE a", "DROP TABLE b", "CREATE VIEW b", "CREATE VIEW t", "CREATE TABLE unrelated"},
		},
		{
			name:       "strict order that requires backtracking",
			from:       "create table t2 (id int primary key, z_id int, key z (z_id)); create table t9 (id int primary key, x int, a int, key a (a), constraint n foreign key (a) references t9 (id)); create view w as select * from t9; create view v as select id from w;",
			to:         "create table k (id int primary key); create table z (id int primary key, a int, key a (a), constraint n foreign key (a) references k (id)); create table t2 (id int primary key, z_id int, x int, key z (z_id), constraint t2_z foreign key (z_id) references z (id)); create table t9 (id int primary key, a int, key a (a), constraint t9_k foreign key (a) references k (id)); create view w as select id, x from t2; create view v as select x from w;",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE k", "ALTER TABLE t9", "CREATE TABLE z", "ALTER TABLE t2", "ALTER VIEW w", "ALTER VIEW v"},
		},
		{
			name:       "views select all columns of an altered table that is in a loop with a dropped table",
			from:       "create table t (id int primary key, a int, key a (a), constraint t_u foreign key (a) references u (c)); create table u (id int primary key, c int, key c (c), constraint u_t foreign key (c) references t (a));",
			to:         "create table t (id int primary key); create view v as select * from t; create view u as select * from v;",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP TABLE u", "ALTER TABLE t", "CREATE VIEW v", "CREATE VIEW u"},
		},
		{
			name:       "view selects all columns of a table that references a loop, unrelated view can't wait",
			from:       "create table t1 (id int primary key, a_id int, key a (a_id)); create table u (id int primary key, x int); create view uv as select x from u;",
			to:         "create table t1 (id int primary key, a_id int, extra int, key a (a_id), constraint t1_a foreign key (a_id) references a (id)); create view s as select * from t1; create table u (id int primary key); create view uv as select * from u;" + loop,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE a", "CREATE TABLE b", "ALTER TABLE t1", "CREATE VIEW s", "ALTER VIEW uv", "ALTER TABLE u"},
		},
		{
			name:              "loop of tables that replace views, strict",
			from:              "create table t (id int primary key); create view v as select id from t; create view a as select id from v; create view b as select id from v;",
			to:                loop,
			fkStrategy:        ForeignKeyCheckStrategyStrict,
			expectConflicting: []string{"DROP VIEW a", "DROP VIEW b", "CREATE TABLE a", "CREATE TABLE b"},
		},
		{
			name:       "loop of tables that replace views, ignore",
			from:       "create table t (id int primary key); create view v as select id from t; create view a as select id from v; create view b as select id from v;",
			to:         loop,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP VIEW a", "DROP VIEW b", "DROP VIEW v", "DROP TABLE t", "CREATE TABLE a", "CREATE TABLE b"},
		},
		{
			name:       "loop of new tables and an altered table",
			from:       "create table t (id int primary key);",
			to:         "create table t (id int primary key, x int, key x (x), constraint t_u foreign key (x) references u (id)); create table u (id int primary key, x int, key x (x), constraint u_v foreign key (x) references v (id)); create table v (id int primary key, x int, key x (x), constraint v_t foreign key (x) references t (x));",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE u", "ALTER TABLE t", "CREATE TABLE v"},
		},
		{
			name:              "altered tables reference each other's new column",
			from:              "create table a (id int primary key); create table b (id int primary key);",
			to:                "create table a (id int primary key, x int, y int, key x (x), key y (y), constraint a_b foreign key (y) references b (x)); create table b (id int primary key, x int, y int, key x (x), key y (y), constraint b_a foreign key (y) references a (x));",
			fkStrategy:        ForeignKeyCheckStrategyIgnore,
			expectConflicting: []string{"ALTER TABLE a", "ALTER TABLE b"},
		},
		{
			name:              "loop with a new table where the altered table must come first",
			from:              "create table a (id int primary key, x int, key x (x), constraint shared foreign key (x) references a (id));",
			to:                "create table a (id int primary key, x int, key x (x), constraint a_b foreign key (x) references b (id)); create table b (id int primary key, x int, key x (x), constraint shared foreign key (x) references a (id));",
			fkStrategy:        ForeignKeyCheckStrategyCreateTableFirst,
			expectConflicting: []string{"ALTER TABLE a", "CREATE TABLE b"},
		},
		{
			name:   "view reads through a view that selects all columns",
			from:   "create table a (id int primary key, x int); create table c (id int primary key, x int); create view b as select id from e; create view e as select * from a;",
			to:     "create table a (id int primary key); create table c (id int primary key, x int); create view b as select x from e; create view e as select x from c;",
			expect: []string{"ALTER VIEW b", "ALTER VIEW e", "ALTER TABLE a"},
		},
		{
			name:   "unqualified column moves between joined tables",
			from:   "create table t1 (id int primary key, c int); create table t2 (id int primary key, p_id int); create view v as select t1.id from t1; create view w as select t1.c from t1;",
			to:     "create table t1 (id int primary key); create table t2 (id int primary key, p_id int, c int, key p (p_id), constraint t2_p foreign key (p_id) references p (id)); create table p (id int primary key); create view v as select c from t1 join t2; create view w as select t1.id from t1;",
			expect: []string{"ALTER VIEW w", "ALTER TABLE t1", "CREATE TABLE p", "ALTER TABLE t2", "ALTER VIEW v"},
		},
		{
			name:   "altered view reads from a view that replaces a renamed table",
			from:   "create table x (id int primary key); create view v as select 1 as id from dual;",
			to:     "create table y (id int primary key); create view x as select id from y; create view v as select id from x;",
			expect: []string{"RENAME TABLE x", "CREATE VIEW x", "ALTER VIEW v"},
		},
		{
			name:   "new view reads from a view that replaces a renamed table",
			from:   "create table x (id int primary key);",
			to:     "create table y (id int primary key); create view x as select id from y; create view a as select id from x;",
			expect: []string{"RENAME TABLE x", "CREATE VIEW x", "CREATE VIEW a"},
		},
		{
			name:   "new view reads from a renamed table",
			from:   "create table t (id int primary key);",
			to:     "create table u (id int primary key); create view a as select * from u;",
			expect: []string{"RENAME TABLE t", "CREATE VIEW a"},
		},
		{
			name:   "tables reference each other's column, one of which has yet to be indexed",
			from:   "create table a (id int primary key, x int, key x (x)); create table b (id int primary key, x int);",
			to:     "create table a (id int primary key, x int, key x (x), constraint a_b foreign key (x) references b (x)); create table b (id int primary key, x int, key x (x), constraint b_a foreign key (x) references a (id));",
			expect: []string{"ALTER TABLE b", "ALTER TABLE a"},
		},
		{
			name:   "new table references a table that replaces a view that can't be dropped yet",
			from:   "create table t (id int primary key, x int); create view p as select id from t; create view v as select x from t join p;",
			to:     "create table t (id int primary key); create table p (id int primary key); create table c (id int primary key, p_id int, key p (p_id), constraint c_p foreign key (p_id) references p (id)); create view v as select * from t;",
			expect: []string{"ALTER VIEW v", "DROP VIEW p", "ALTER TABLE t", "CREATE TABLE p", "CREATE TABLE c"},
		},
		{
			name:   "new view reads from a table that replaces a view",
			from:   "create table t (id int primary key); create view x as select id from t; create view w as select id from x;",
			to:     "create table t (id int primary key); create table x (id int primary key); create view v as select id from x; create view z as select id from t; create view w as select id from z;",
			expect: []string{"CREATE VIEW z", "ALTER VIEW w", "DROP VIEW x", "CREATE TABLE x", "CREATE VIEW v"},
		},
		{
			name:              "table replaces a view that another view selects all columns from",
			from:              "create table t (id int primary key); create view w as select * from v; create view v as select t.* from t join t as t2;",
			to:                "create view w as select * from v; create table v (id int primary key, x bigint);",
			expectConflicting: []string{"DROP VIEW v", "CREATE TABLE v"},
		},
		{
			name:   "check constraint name moves to another table",
			from:   "create table a (id int primary key, b_id int, key b (b_id), constraint a_b foreign key (b_id) references b (id), constraint chk check (id > 0)); create table b (id int primary key);",
			to:     "create table a (id int primary key, b_id int, key b (b_id), constraint a_b foreign key (b_id) references b (id)); create table b (id int primary key, constraint chk check (id > 0));",
			expect: []string{"ALTER TABLE a", "ALTER TABLE b"},
		},
		{
			name:       "diff that keeps foreign keys valid precedes those that can't",
			from:       "create table child (id int primary key, constraint chk check (id > 0));",
			to:         "create table child (id int primary key, a_id int, key a (a_id), constraint child_a foreign key (a_id) references a (id)); create table a (id int primary key, p_id int, key p (p_id), constraint a_p foreign key (p_id) references parent (id), constraint chk check (id > 0)); create table parent (id int primary key);",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE parent", "ALTER TABLE child", "CREATE TABLE a"},
		},
		{
			name:       "referenced table is dropped only once it is no longer referenced",
			from:       "create table child (id int primary key, p_id int, key p (p_id), constraint child_p foreign key (p_id) references a (id), constraint chk check (id > 0)); create table a (id int primary key);",
			to:         "create table child (id int primary key, p_id int, key p (p_id), constraint child_p foreign key (p_id) references b (id)); create table b (id int primary key, x int, constraint chk check (id > 0));",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"ALTER TABLE child", "CREATE TABLE b", "DROP TABLE a"},
		},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			env := NewTestEnv()
			from, err := NewSchemaFromSQL(env, tc.from)
			require.NoError(t, err)
			to, err := NewSchemaFromSQL(env, tc.to)
			require.NoError(t, err)
			schemaDiff, err := from.SchemaDiff(to, &DiffHints{ForeignKeyCheckStrategy: tc.fkStrategy, TableRenameStrategy: TableRenameHeuristicStatement})
			require.NoError(t, err)
			orderedDiffs, err := schemaDiff.OrderedDiffs(t.Context())
			if len(tc.expectConflicting) > 0 {
				var impossibleOrderErr *ImpossibleApplyDiffOrderError
				require.ErrorAs(t, err, &impossibleOrderErr)
				assert.ElementsMatch(t, tc.expectConflicting, describeDiffs(impossibleOrderErr.ConflictingDiffs))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expect, describeDiffs(orderedDiffs))
		})
	}
}

// TestOrderedDiffsInvalidSchema validates changes to or from a schema with invalid foreign keys.
func TestOrderedDiffsInvalidSchema(t *testing.T) {
	const child = "create table x (id int primary key, a int, b int, key a (a), key b (b), constraint x_p foreign key (a) references p (id), constraint x_q foreign key (b) references q (id));"
	tt := []struct {
		name       string
		from       string
		to         string
		fkStrategy int
		expect     []string

		// expectConflicting are the diffs due to which there's no valid order.
		expectConflicting []string
	}{
		{
			name:       "no changes",
			from:       child,
			to:         child,
			fkStrategy: ForeignKeyCheckStrategyStrict,
			expect:     []string{},
		},
		{
			name:       "create the missing tables",
			from:       child,
			to:         child + "create table p (id int primary key); create table q (id int primary key);",
			fkStrategy: ForeignKeyCheckStrategyCreateTableFirst,
			expect:     []string{"CREATE TABLE p", "CREATE TABLE q"},
		},
		{
			name:       "create three missing tables",
			from:       "create table x (id int primary key, a int, key a (a), constraint x_p foreign key (a) references p (id), constraint x_q foreign key (a) references q (id), constraint x_r foreign key (a) references r (id));",
			to:         "create table x (id int primary key, a int, key a (a), constraint x_p foreign key (a) references p (id), constraint x_q foreign key (a) references q (id), constraint x_r foreign key (a) references r (id)); create table p (id int primary key); create table q (id int primary key); create table r (id int primary key);",
			fkStrategy: ForeignKeyCheckStrategyCreateTableFirst,
			expect:     []string{"CREATE TABLE p", "CREATE TABLE q", "CREATE TABLE r"},
		},
		{
			name:       "drop tables where one lacks a referenced index",
			from:       "create table a (id int primary key, k int); create table c (id int primary key, k int, key k (k), constraint c_a foreign key (k) references a (k)); create table b (id int primary key, k int, key k (k), constraint b_c foreign key (k) references c (id));",
			to:         "create table a (id int primary key, k int);",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP TABLE c", "DROP TABLE b"},
		},
		{
			name:              "create a table without the tables it references",
			from:              "",
			to:                child,
			fkStrategy:        ForeignKeyCheckStrategyIgnore,
			expectConflicting: []string{"CREATE TABLE x"},
		},
	}
	parse := func(t *testing.T, sql string) *Schema {
		env := NewTestEnv()
		statements, err := env.Parser().ParseMultipleIgnoreEmpty(sql)
		require.NoError(t, err)
		schema := newEmptySchema(env)
		for _, statement := range statements {
			table, err := NewCreateTableEntity(env, statement.(*sqlparser.CreateTable))
			require.NoError(t, err)
			schema.tables = append(schema.tables, table)
		}
		_ = schema.normalize(&DiffHints{ForeignKeyCheckStrategy: ForeignKeyCheckStrategyIgnore})
		return schema
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			schemaDiff, err := parse(t, tc.from).SchemaDiff(parse(t, tc.to), &DiffHints{ForeignKeyCheckStrategy: tc.fkStrategy})
			require.NoError(t, err)
			orderedDiffs, err := schemaDiff.OrderedDiffs(t.Context())
			if len(tc.expectConflicting) > 0 {
				var impossibleOrderErr *ImpossibleApplyDiffOrderError
				require.ErrorAs(t, err, &impossibleOrderErr)
				assert.ElementsMatch(t, tc.expectConflicting, describeDiffs(impossibleOrderErr.ConflictingDiffs))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expect, describeDiffs(orderedDiffs))
		})
	}
}

// TestOrderedDiffsSubsequentDiffs validates that multiple diffs of a table remain in sequence.
func TestOrderedDiffsSubsequentDiffs(t *testing.T) {
	env := NewTestEnv()
	from, err := NewSchemaFromSQL(env, "create table child (id int primary key, a_id int, x text, y text, key a (a_id));")
	require.NoError(t, err)
	to, err := NewSchemaFromSQL(env, "create table child (id int primary key, a_id int, x text, y text, key a (a_id), fulltext key x (x), fulltext key y (y), constraint child_a foreign key (a_id) references a (id));"+
		"create table a (id int primary key, b_id int, key b (b_id), constraint a_b foreign key (b_id) references b (id));"+loopB)
	require.NoError(t, err)
	schemaDiff, err := from.SchemaDiff(to, &DiffHints{ForeignKeyCheckStrategy: ForeignKeyCheckStrategyIgnore})
	require.NoError(t, err)
	orderedDiffs, err := schemaDiff.OrderedDiffs(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"CREATE TABLE a", "CREATE TABLE b", "ALTER TABLE child", "ALTER TABLE child"}, describeDiffs(orderedDiffs))
	assert.Contains(t, orderedDiffs[2].CanonicalStatementString(), "ADD FULLTEXT KEY `x`")
	assert.Contains(t, orderedDiffs[3].CanonicalStatementString(), "ADD FULLTEXT KEY `y`")
}

// TestSelectAllSourceNames validates that we find the entities that a view reads with SELECT *.
func TestSelectAllSourceNames(t *testing.T) {
	tt := []struct {
		query  string
		expect []string
	}{
		{query: "select id from t"},
		{query: "select count(*) from t"},
		{query: "select * from t", expect: []string{"t"}},
		{query: "select * from t as x", expect: []string{"t"}},
		{query: "select * from t join (u join v)", expect: []string{"t", "u", "v"}},
		{query: "select t.* from t join u", expect: []string{"t"}},
		{query: "select x.* from t as x join u as X", expect: []string{"t"}},
		{query: "select id from t where exists (select * from u)", expect: []string{"u"}},
		{query: "select * from (select id from t) as d"},
		{query: "select id from (select * from t) as d", expect: []string{"t"}},
		{query: "select id from t union select * from u", expect: []string{"u"}},
		{query: "with c as (select * from t) select * from c", expect: []string{"t"}},
	}
	for _, tc := range tt {
		t.Run(tc.query, func(t *testing.T) {
			env := NewTestEnv()
			statement, err := env.Parser().ParseStrictDDL("create view v as " + tc.query)
			require.NoError(t, err)
			view, err := NewCreateViewEntity(env, statement.(*sqlparser.CreateView))
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.expect, selectAllSourceNames(view.Create()))
		})
	}
}

// TestOrderedDiffsManyRelatedViews validates that ordering is fast with many unrelated views.
func TestOrderedDiffsManyRelatedViews(t *testing.T) {
	var views strings.Builder
	for i := range 30 {
		fmt.Fprintf(&views, "create view n%d as select t.id from t join s on t.id = s.id;", i)
	}
	const s = "create table s (id int primary key);"
	tt := []struct {
		name              string
		from              string
		to                string
		expectConflicting []string
	}{
		{
			name: "view selects all columns of a table that can only be altered later than the view",
			from: s + "create table t (id int primary key, x int); create view v as select x from t;",
			to:   s + "create table t (id int primary key); create view v as select * from t;" + views.String(),
		},
		{
			name:              "view over a loop",
			from:              s + "create table t (id int primary key);",
			to:                s + "create table t (id int primary key); create view v as select t.id from t join a on t.id = a.id;" + "create table a (id int primary key, b_id int, key b (b_id), constraint a_b foreign key (b_id) references b (id));" + loopB + views.String(),
			expectConflicting: []string{"CREATE TABLE a", "CREATE TABLE b"},
		},
		{
			name:              "column moves between joined tables",
			from:              s + "create table t (id int primary key, x int); create table u (id int primary key); create view v as select x from t join u;",
			to:                s + "create table t (id int primary key); create table u (id int primary key, x int); create view v as select x from t join u;" + views.String(),
			expectConflicting: []string{"ALTER TABLE t", "ALTER TABLE u"},
		},
		{
			name:              "column moves between joined tables of a derived table",
			from:              s + "create table t (id int primary key, x int); create table u (uid int primary key); create view v as select x from (select * from t join u) as d;",
			to:                s + "create table t (id int primary key); create table u (uid int primary key, x int); create view v as select x from (select * from t join u) as d;" + views.String(),
			expectConflicting: []string{"ALTER TABLE t", "ALTER TABLE u"},
		},
		{
			name: "view groups by a column that another view starts to select",
			from: s + "create table t (id int primary key, x int); create table u (id int primary key, x int); create view v as select * from t; create view w as select count(*) from v group by id;",
			to:   s + "create table t (id int primary key); create table u (id int primary key, x int); create view v as select x from u; create view w as select count(*) from v group by x;" + views.String(),
		},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			env := NewTestEnv()
			from, err := NewSchemaFromSQL(env, tc.from)
			require.NoError(t, err)
			to, err := NewSchemaFromSQL(env, tc.to)
			require.NoError(t, err)
			schemaDiff, err := from.SchemaDiff(to, EmptyDiffHints())
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			orderedDiffs, err := schemaDiff.OrderedDiffs(ctx)
			if len(tc.expectConflicting) == 0 {
				require.NoError(t, err)
				assert.Len(t, orderedDiffs, len(schemaDiff.UnorderedDiffs()))
				return
			}
			var impossibleOrderErr *ImpossibleApplyDiffOrderError
			require.ErrorAs(t, err, &impossibleOrderErr)
			assert.ElementsMatch(t, tc.expectConflicting, describeDiffs(impossibleOrderErr.ConflictingDiffs))
		})
	}
}

// TestOrderedDiffsManyRelatedTables validates that ordering is fast with many related tables.
func TestOrderedDiffsManyRelatedTables(t *testing.T) {
	const lookups = 30
	var columns, constraints, tables strings.Builder
	for i := range lookups {
		fmt.Fprintf(&columns, ", l%d int, key l%d (l%d)", i, i, i)
		fmt.Fprintf(&constraints, ", constraint a_l%d foreign key (l%d) references lookup%d (id)", i, i, i)
		fmt.Fprintf(&tables, "create table lookup%d (id int primary key);", i)
	}
	env := NewTestEnv()
	to, err := NewSchemaFromSQL(env, tables.String()+loopB+
		"create table a (id int primary key, b_id int, key b (b_id)"+columns.String()+", constraint a_b foreign key (b_id) references b (id)"+constraints.String()+");")
	require.NoError(t, err)

	for _, tc := range []struct {
		name          string
		fkStrategy    int
		expectOrdered bool
	}{
		{name: "strict", fkStrategy: ForeignKeyCheckStrategyStrict},
		{name: "ignore", fkStrategy: ForeignKeyCheckStrategyIgnore, expectOrdered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schemaDiff, err := newEmptySchema(env).SchemaDiff(to, &DiffHints{ForeignKeyCheckStrategy: tc.fkStrategy})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			orderedDiffs, err := schemaDiff.OrderedDiffs(ctx)
			if !tc.expectOrdered {
				var impossibleOrderErr *ImpossibleApplyDiffOrderError
				require.ErrorAs(t, err, &impossibleOrderErr)
				assert.ElementsMatch(t, []string{"CREATE TABLE a", "CREATE TABLE b"}, describeDiffs(impossibleOrderErr.ConflictingDiffs))
				return
			}
			require.NoError(t, err)
			assert.Len(t, orderedDiffs, lookups+2)
		})
	}
}

// TestOrderedDiffsManyForeignKeyLoops validates that ordering is fast with many foreign key loops.
func TestOrderedDiffsManyForeignKeyLoops(t *testing.T) {
	const loops = 15
	createTable := func(name, parent string) string {
		return fmt.Sprintf("create table %s (id int primary key, i int, key i (i), constraint %s_fk foreign key (i) references %s (id));", name, name, parent)
	}
	var tables strings.Builder
	for i := range loops {
		left, right := fmt.Sprintf("left%d", i), fmt.Sprintf("right%d", i)
		tables.WriteString(createTable(left, right) + createTable(right, left))
	}
	tables.WriteString(createTable("a", "b") + createTable("b", "c") + createTable("c", "a"))
	env := NewTestEnv()
	to, err := NewSchemaFromSQL(env, tables.String())
	require.NoError(t, err)
	schemaDiff, err := newEmptySchema(env).SchemaDiff(to, &DiffHints{ForeignKeyCheckStrategy: ForeignKeyCheckStrategyCreateTableFirst})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err = schemaDiff.OrderedDiffs(ctx)
	var impossibleOrderErr *ImpossibleApplyDiffOrderError
	require.ErrorAs(t, err, &impossibleOrderErr)
	assert.ElementsMatch(t, []string{"CREATE TABLE a", "CREATE TABLE b", "CREATE TABLE c"}, describeDiffs(impossibleOrderErr.ConflictingDiffs))
}

func TestOrderedDiffsContext(t *testing.T) {
	env := NewTestEnv()
	to, err := NewSchemaFromSQL(env, "create table a (id int primary key);")
	require.NoError(t, err)
	schemaDiff, err := newEmptySchema(env).SchemaDiff(to, EmptyDiffHints())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = schemaDiff.OrderedDiffs(ctx)
	require.ErrorIs(t, err, context.Canceled)
}
