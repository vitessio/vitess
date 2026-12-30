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
)

const (
	// loopB is a table b that forms a foreign key loop with a table a that references it.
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

// assertOrderedDiffs validates the order of the diffs between two schemas, or else the ones that conflict.
// If neither are expected, then it only validates that there is an order.
func assertOrderedDiffs(t *testing.T, from, to *Schema, hints *DiffHints, expect, expectConflicting []string) {
	t.Helper()
	schemaDiff, err := from.SchemaDiff(to, hints)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	orderedDiffs, err := schemaDiff.OrderedDiffs(ctx)
	if len(expectConflicting) > 0 {
		var impossibleOrderErr *ImpossibleApplyDiffOrderError
		require.ErrorAs(t, err, &impossibleOrderErr)
		assert.ElementsMatch(t, expectConflicting, describeDiffs(impossibleOrderErr.ConflictingDiffs))
		return
	}
	require.NoError(t, err)
	if len(expect) == 0 {
		assert.Len(t, orderedDiffs, len(schemaDiff.UnorderedDiffs()))
		return
	}
	assert.Equal(t, expect, describeDiffs(orderedDiffs))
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
			name:       "table references a new loop of three tables",
			from:       child,
			to:         childWithFK + threeWayLoop,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE a", "CREATE TABLE b", "CREATE TABLE c", "ALTER TABLE child"},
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
			name:       "table no longer references a dropped loop",
			from:       childWithFK + loop,
			to:         child,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"ALTER TABLE child", "DROP TABLE b", "DROP TABLE a"},
		},
		{
			name:       "constraint name moves to a table that is otherwise unrelated",
			from:       moveNameFrom,
			to:         moveNameTo,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE c", "CREATE TABLE d", "ALTER TABLE b", "ALTER TABLE a"},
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
			expect:     []string{"CREATE TABLE source", "DROP TABLE t", "CREATE TABLE unrelated", "DROP TABLE a", "DROP TABLE b", "CREATE VIEW b", "CREATE VIEW t"},
		},
		{
			name:       "strict order that requires backtracking",
			from:       "create table t2 (id int primary key, z_id int, key z (z_id)); create table t9 (id int primary key, x int, a int, key a (a), constraint n foreign key (a) references t9 (id)); create view w as select * from t9; create view v as select id from w;",
			to:         "create table k (id int primary key); create table z (id int primary key, a int, key a (a), constraint n foreign key (a) references k (id)); create table t2 (id int primary key, z_id int, x int, key z (z_id), constraint t2_z foreign key (z_id) references z (id)); create table t9 (id int primary key, a int, key a (a), constraint t9_k foreign key (a) references k (id)); create view w as select id, x from t2; create view v as select x from w;",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE k", "ALTER TABLE t9", "CREATE TABLE z", "ALTER TABLE t2", "ALTER VIEW w", "ALTER VIEW v"},
		},
		{
			name:       "loop of tables that replace views",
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
			to:     "create table t (id int primary key); create table p (id int primary key); create table c (id int primary key, p_id int, key p (p_id), constraint c_p foreign key (p_id) references p (id)); create view v as select id from t;",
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
			name:              "two pairs of tables swap check constraint names",
			from:              "create table a (id int primary key, constraint c1 check (id > 0)); create table b (id int primary key, constraint c2 check (id > 0)); create table c (id int primary key, constraint c3 check (id > 0)); create table d (id int primary key, constraint c4 check (id > 0));",
			to:                "create table a (id int primary key, constraint c2 check (id > 0)); create table b (id int primary key, constraint c1 check (id > 0)); create table c (id int primary key, constraint c4 check (id > 0)); create table d (id int primary key, constraint c3 check (id > 0));",
			expectConflicting: []string{"ALTER TABLE a", "ALTER TABLE b", "ALTER TABLE c", "ALTER TABLE d"},
		},
		{
			name:       "diff that keeps foreign keys valid precedes an alter that has to reference a missing table",
			from:       "create table child (id int primary key, constraint chk check (id > 0));",
			to:         "create table child (id int primary key, a_id int, key a (a_id), constraint child_a foreign key (a_id) references a (id)); create table a (id int primary key, p_id int, key p (p_id), constraint a_p foreign key (p_id) references parent (id), constraint chk check (id > 0)); create table parent (id int primary key);",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE parent", "ALTER TABLE child", "CREATE TABLE a"},
		},
		{
			name:       "referenced table is renamed",
			from:       "create table customers (id int primary key); create table orders (id int primary key, customer_id int, key customer (customer_id), constraint orders_customer foreign key (customer_id) references customers (id));",
			to:         "create table clients (id int primary key); create table orders (id int primary key, customer_id int, key customer (customer_id), constraint orders_client foreign key (customer_id) references clients (id));",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"RENAME TABLE customers", "ALTER TABLE orders"},
		},
		{
			name:       "referenced table is replaced while the table that it references is altered",
			from:       "create table users (id int primary key, ext_id int not null, org_id int, unique key ext_id (ext_id), key org_id (org_id), constraint users_org foreign key (org_id) references orgs (id)); create table orgs (id int primary key, owner_id int, key owner_id (owner_id), constraint orgs_owner foreign key (owner_id) references users (ext_id)); create table orders (id int primary key, user_id int, key user_id (user_id), constraint orders_user foreign key (user_id) references users (id)); create table items (id int primary key, order_id int, key order_id (order_id), constraint items_order foreign key (order_id) references orders (id));",
			to:         "create table users (id bigint primary key, ext_id int not null, org_id int, unique key ext_id (ext_id), key org_id (org_id), constraint users_org foreign key (org_id) references orgs (id)); create table orgs (id int primary key, owner_id int, key owner_id (owner_id), constraint orgs_owner foreign key (owner_id) references users (ext_id)); create table orders_v2 (id int primary key, user_id bigint, key user_id (user_id), constraint orders_v2_user foreign key (user_id) references users (id)); create table items (id int primary key, order_id int, key order_id (order_id), constraint items_order_v2 foreign key (order_id) references orders_v2 (id));",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP TABLE orders", "ALTER TABLE users", "CREATE TABLE orders_v2", "ALTER TABLE items"},
		},
		{
			name:       "referenced table is dropped only after an alter that has to reference a missing table",
			from:       "create table child (id int primary key, p_id int, key p (p_id), constraint child_p foreign key (p_id) references a (id), constraint chk check (id > 0)); create table a (id int primary key);",
			to:         "create table child (id int primary key, p_id int, key p (p_id), constraint child_p foreign key (p_id) references b (id)); create table b (id int primary key, x int, constraint chk check (id > 0));",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"ALTER TABLE child", "CREATE TABLE b", "DROP TABLE a"},
		},
		{
			name:              "referenced column changes its type, unrelated table",
			from:              "create table p (id int primary key); create table c (id int primary key, p_id int, key p (p_id), constraint c_p foreign key (p_id) references p (id));",
			to:                "create table p (id bigint primary key); create table c (id int primary key, p_id bigint, key p (p_id), constraint c_p foreign key (p_id) references p (id)); create table z (id int primary key);",
			fkStrategy:        ForeignKeyCheckStrategyIgnore,
			expectConflicting: []string{"ALTER TABLE p", "ALTER TABLE c"},
		},
		{
			name:              "referenced column and its index are replaced, unrelated table",
			from:              "create table p (id int primary key, x int, key x (x)); create table c (id int primary key, p_x int, key p (p_x), constraint c_p foreign key (p_x) references p (x));",
			to:                "create table p (id int primary key, x int, y int, key y (y)); create table c (id int primary key, p_x int, key p (p_x), constraint c_p foreign key (p_x) references p (y)); create table z (id int primary key);",
			expectConflicting: []string{"ALTER TABLE p", "ALTER TABLE c"},
		},
		{
			name:              "tables swap foreign key names, unrelated table",
			from:              "create table p (id int primary key); create table a (id int primary key, x int, key x (x), constraint n1 foreign key (x) references p (id)); create table b (id int primary key, x int, key x (x), constraint n2 foreign key (x) references p (id));",
			to:                "create table p (id int primary key); create table a (id int primary key, x int, key x (x), constraint n2 foreign key (x) references p (id)); create table b (id int primary key, x int, key x (x), constraint n1 foreign key (x) references p (id)); create table z (id int primary key);",
			expectConflicting: []string{"ALTER TABLE a", "ALTER TABLE b"},
		},
		{
			name:   "views replace tables that others reference",
			from:   "create table a (id int primary key); create table b (id int primary key, x int, key x (x), constraint b_x foreign key (x) references a (id)); create table d (id int primary key, x int, key x (x), constraint d_x foreign key (x) references b (id)); create table e (id int primary key, x int, key x (x), constraint e_x foreign key (x) references a (id));",
			to:     "create table e (id int primary key); create view d as select id from b; create view c as select b.id from b join a; create view a as select id from b; create view b as select id from e;",
			expect: []string{"ALTER TABLE e", "DROP TABLE d", "DROP TABLE b", "DROP TABLE a", "CREATE VIEW b", "CREATE VIEW a", "CREATE VIEW d", "CREATE VIEW c"},
		},
		{
			name:       "loop is dropped only once it is no longer referenced",
			from:       "create table b (id int primary key, x int, key x (x), constraint b_x foreign key (x) references d (id)); create table d (id int primary key, y int, key y (y), constraint d_y foreign key (y) references b (id)); create table e (id int primary key, y int, key y (y), constraint e_y foreign key (y) references b (id), constraint chk check (id > 0));",
			to:         "create table c (id int primary key, constraint chk check (id > 0)); create table e (id int primary key, x int, key x (x), constraint e_x foreign key (x) references c (id));",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"ALTER TABLE e", "CREATE TABLE c", "DROP TABLE d", "DROP TABLE b"},
		},
		{
			name:       "conflict between diffs of which some may already leave foreign keys invalid, alters have to reference a missing table",
			from:       "create table a (id int primary key); create table c (id int primary key); create view b as select id from c;",
			to:         "create table a (id int primary key, x int, key x (x), y int, key y (y), constraint a_b foreign key (y) references b (id)); create table c (id int primary key, x int, key x (x), constraint c_b foreign key (x) references b (id)); create table b (id int primary key, x int, y int, constraint b_a foreign key (x) references a (x), constraint b_c foreign key (y) references c (x));",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP VIEW b", "ALTER TABLE a", "ALTER TABLE c", "CREATE TABLE b"},
		},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			from, err := NewSchemaFromSQL(NewTestEnv(), tc.from)
			require.NoError(t, err)
			to, err := NewSchemaFromSQL(NewTestEnv(), tc.to)
			require.NoError(t, err)
			hints := &DiffHints{ForeignKeyCheckStrategy: tc.fkStrategy, TableRenameStrategy: TableRenameHeuristicStatement}
			assertOrderedDiffs(t, from, to, hints, tc.expect, tc.expectConflicting)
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
	parse := func(sql string) *Schema {
		schema, _ := NewSchemaFromSQL(NewTestEnv(), sql)
		return schema
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			assertOrderedDiffs(t, parse(tc.from), parse(tc.to), &DiffHints{ForeignKeyCheckStrategy: tc.fkStrategy}, tc.expect, tc.expectConflicting)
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

// TestOrderedDiffsManyRelatedViews validates that ordering is fast with many views that aren't part of the conflict.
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
			assertOrderedDiffs(t, from, to, EmptyDiffHints(), nil, tc.expectConflicting)
		})
	}
}

// TestOrderedDiffsViewOverManyAlteredTables validates that altered tables that a view reads from only conflict if they
// can affect the error.
func TestOrderedDiffsViewOverManyAlteredTables(t *testing.T) {
	const tables = 16
	var before, after, join strings.Builder
	for i := range tables {
		fmt.Fprintf(&before, "create table t%d (id int primary key);", i)
		fmt.Fprintf(&after, "create table t%d (id int primary key, extra int);", i)
		fmt.Fprintf(&join, " join t%d", i)
	}
	tt := []struct {
		name              string
		from              string
		to                string
		expectConflicting []string
	}{
		{
			name:              "column that the view reads is replaced",
			from:              "create table u (id int primary key, a int); create view v as select u.a from u",
			to:                "create table u (id int primary key, b int); create view v as select u.b from u",
			expectConflicting: []string{"ALTER TABLE u", "ALTER VIEW v"},
		},
		{
			name:              "view replaces a table that the view reads",
			from:              "create table w (id int primary key); create table u (id int primary key); create view v as select u.id from u",
			to:                "create table w (id int primary key); create view u as select id from w; create view v as select u.id from u",
			expectConflicting: []string{"DROP TABLE u", "CREATE VIEW u"},
		},
		{
			name:              "column that the view reads moves to another table",
			from:              "create table u (id int primary key, `key` int); create table w (id int primary key); create view v as select `key` from w join u",
			to:                "create table u (id int primary key); create table w (id int primary key, `key` int); create view v as select `key` from w join u",
			expectConflicting: []string{"ALTER TABLE u", "ALTER TABLE w"},
		},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			env := NewTestEnv()
			from, err := NewSchemaFromSQL(env, before.String()+tc.from+join.String())
			require.NoError(t, err)
			to, err := NewSchemaFromSQL(env, after.String()+tc.to+join.String())
			require.NoError(t, err)
			assertOrderedDiffs(t, from, to, EmptyDiffHints(), nil, tc.expectConflicting)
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

	assertOrderedDiffs(t, newEmptySchema(env), to, &DiffHints{ForeignKeyCheckStrategy: ForeignKeyCheckStrategyStrict}, nil, []string{"CREATE TABLE a", "CREATE TABLE b"})
	assertOrderedDiffs(t, newEmptySchema(env), to, &DiffHints{ForeignKeyCheckStrategy: ForeignKeyCheckStrategyIgnore}, nil, nil)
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
	hints := &DiffHints{ForeignKeyCheckStrategy: ForeignKeyCheckStrategyCreateTableFirst}
	assertOrderedDiffs(t, newEmptySchema(env), to, hints, nil, []string{"CREATE TABLE a", "CREATE TABLE b", "CREATE TABLE c"})
}

// TestOrderedDiffsCanceledContext validates that ordering stops if the context is canceled.
func TestOrderedDiffsCanceledContext(t *testing.T) {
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
