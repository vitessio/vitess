/*
Copyright 2023 The Vitess Authors.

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
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
)

const (
	// loopB references table a. Together with a table a that references b, it's a foreign key loop.
	loopB = "create table b (id int primary key, a_id int, key a (a_id), constraint b_a foreign key (a_id) references a (id));"

	// loopCD is a pair of tables that reference each other.
	loopCD = "create table c (id int primary key, d_id int, key d (d_id), constraint c_d foreign key (d_id) references d (id)); create table d (id int primary key, c_id int, key c (c_id), constraint d_c foreign key (c_id) references c (id));"
)

func TestSchemaDiff(t *testing.T) {
	ctx := t.Context()
	createQueries := []string{
		"create table t1 (id int primary key, info int not null);",
		"create table t2 (id int primary key, ts timestamp);",
		"create view v1 as select id from t1",
	}
	tt := []struct {
		name                  string
		fromQueries           []string
		toQueries             []string
		expectDiffs           int
		expectDeps            int
		sequential            bool
		conflictingDiffs      int
		entityOrder           []string // names of tables/views in expected diff order
		mysqlServerVersion    string
		instantCapability     InstantDDLCapability
		fkStrategy            int
		expectError           string
		expectOrderedError    string
		expectRelatedFKTables []string
	}{
		{
			name:              "no change",
			toQueries:         createQueries,
			entityOrder:       []string{},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "three unrelated changes",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, ts timestamp);",
				"create table t2 (id int primary key, ts timestamp, v varchar);",
				"create view v1 as select id from t1",
				"create view v2 as select 1 from dual",
			},
			expectDiffs:       3,
			entityOrder:       []string{"t1", "t2", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "two identical tables, one with explicit charset, one without",
			fromQueries: []string{
				"create table foobar (id int primary key, foo varchar(64) character set utf8mb3 collate utf8mb3_bin)",
			},
			toQueries: []string{
				"create table foobar (id int primary key, foo varchar(64) collate utf8mb3_bin)",
			},
			entityOrder:       []string{},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},

		{
			name: "instant DDL possible on 8.0.32",
			toQueries: []string{
				"create table t1 (id int primary key, ts timestamp, info int not null);",
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select id from t1",
			},
			expectDiffs:       1,
			entityOrder:       []string{"t1"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "instant DDL impossible on 8.0.17",
			toQueries: []string{
				"create table t1 (id int primary key, ts timestamp, info int not null);",
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select id from t1",
			},
			mysqlServerVersion: "8.0.17",
			expectDiffs:        1,
			entityOrder:        []string{"t1"},
			instantCapability:  InstantDDLCapabilityImpossible,
		},
		{
			name: "three unrelated changes 2",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, v varchar);",
				"create view v2 as select 1 from dual",
			},
			expectDiffs:       3,
			entityOrder:       []string{"v1", "t2", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		// Subsequent
		{
			name: "add one fulltext key",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, v varchar, fulltext key ftk1 (v));",
				"create view v1 as select id from t1",
			},
			expectDiffs:       1,
			expectDeps:        0,
			entityOrder:       []string{"t2"},
			instantCapability: InstantDDLCapabilityImpossible,
		},
		{
			// MySQL limitation: you cannot add two FULLTEXT keys in a single statement. `schemadiff` complies
			// with that limitation and turns such a request into two distinct statements.
			name: "add two fulltext keys",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, v varchar, fulltext key ftk1 (v), fulltext key ftk2 (v));",
				"create view v1 as select id from t1",
			},
			expectDiffs:       2,
			expectDeps:        1,
			sequential:        true,
			entityOrder:       []string{"t2", "t2"},
			instantCapability: InstantDDLCapabilityImpossible,
		},
		{
			name: "add partition",
			fromQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp) partition by range (id) (partition p0 values less than (0), partition p1 values less than (1));",
				"create view v1 as select id from t1",
			},
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp) partition by range (id) (partition p0 values less than (0), partition p1 values less than (1), partition p2 values less than (2));",
				"create view v1 as select id from t1",
			},
			expectDiffs:       1,
			expectDeps:        0,
			entityOrder:       []string{"t2"},
			instantCapability: InstantDDLCapabilityImpossible,
		},
		{
			// In MySQL, you cannot ALTER TABLE ADD COLUMN ..., ADD PARTITION in a single statement
			name: "add column, add partition",
			fromQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp) partition by range (id) (partition p0 values less than (0), partition p1 values less than (1));",
				"create view v1 as select id from t1",
			},
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, v varchar) partition by range (id) (partition p0 values less than (0), partition p1 values less than (1), partition p2 values less than (2));",
				"create view v1 as select id from t1",
			},
			expectDiffs:       2,
			expectDeps:        1,
			sequential:        true,
			entityOrder:       []string{"t2", "t2"},
			instantCapability: InstantDDLCapabilityImpossible,
		},
		{
			name: "add view",
			toQueries: append(
				createQueries,
				"create view v2 as select id from t2",
			),
			expectDiffs:       1,
			entityOrder:       []string{"v2"},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "add view with over and keyword table",
			toQueries: append(
				createQueries,
				"create table `order` (id int primary key, info int not null);",
				"create view v2 as SELECT *, ROW_NUMBER() OVER(PARTITION BY info) AS row_num1, ROW_NUMBER() OVER(PARTITION BY info ORDER BY id) AS row_num2 FROM `order`;",
			),
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"order", "v2"},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "add view, alter table",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, v varchar);",
				"create view v1 as select id from t1",
				"create view v2 as select id from t2",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"t2", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "alter view, alter table",
			toQueries: []string{
				"create table t1 (the_id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select the_id from t1",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"t1", "v1"},
			conflictingDiffs:  2,
			instantCapability: InstantDDLCapabilityImpossible,
		},
		{
			name: "alter table, add view",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, v varchar);",
				"create view v1 as select id from t1",
				"create view v2 as select id, v from t2",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"t2", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "create view depending on 2 tables, alter table",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, v varchar);",
				"create view v1 as select id from t1",
				"create view v2 as select info, v from t1, t2",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"t2", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "create view depending on 2 tables, alter other table",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, dt datetime);",
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select id from t1",
				// "create view v2 as select id from t1",
				"create view v2 as select info, ts from t1, t2",
				// "create view v2 as select info, ts from t1, t2",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"t1", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "create view depending on 2 tables, alter both tables",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, dt datetime);",
				"create table t2 (id int primary key, ts timestamp, v varchar);",
				"create view v1 as select id from t1",
				"create view v2 as select info, ts from t1, t2",
			},
			expectDiffs:       3,
			expectDeps:        2,
			entityOrder:       []string{"t1", "t2", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "alter view depending on 2 tables, uses new column, alter tables",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, dt datetime);",
				"create table t2 (id int primary key, ts timestamp, v varchar);",
				"create view v1 as select id from t1",
				"create view v2 as select info, v from t1, t2",
			},
			expectDiffs:       3,
			expectDeps:        2,
			entityOrder:       []string{"t1", "t2", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "drop view",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp);",
			},
			expectDiffs:       1,
			expectDeps:        0,
			entityOrder:       []string{"v1"},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "drop view, alter dependent table",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, dt datetime);",
				"create table t2 (id int primary key, ts timestamp);",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"v1", "t1"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "drop view, drop dependent table",
			toQueries: []string{
				"create table t2 (id int primary key, ts timestamp);",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"v1", "t1"},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "drop view, drop unrelated table",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
			},
			expectDiffs:       2,
			expectDeps:        0,
			entityOrder:       []string{"v1", "t2"},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "alter view, drop table",
			toQueries: []string{
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select id from t2",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"v1", "t1"},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "alter view, add view",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select id, info from t1",
				"create view v2 as select info from v1",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"v1", "v2"},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "alter view, add view, 2",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select id, ts from v2",
				"create view v2 as select id, ts from t2",
			},
			expectDiffs:       2,
			expectDeps:        1,
			entityOrder:       []string{"v2", "v1"},
			instantCapability: InstantDDLCapabilityIrrelevant,
		},
		{
			name: "alter table, alter view, add view",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, v varchar);",
				"create view v1 as select ts from t2",
				"create view v2 as select v from t2",
			},
			expectDiffs:       3,
			expectDeps:        2,
			entityOrder:       []string{"t2", "v1", "v2"},
			instantCapability: InstantDDLCapabilityPossible,
		},
		{
			name: "alter table, alter view, impossible sequence",
			fromQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create view v1 as select id, info from t1",
			},
			toQueries: []string{
				"create table t1 (id int primary key, newcol int not null);",
				"create view v1 as select id, newcol from t1",
			},
			expectDiffs:       2,
			expectDeps:        1,
			conflictingDiffs:  2,
			instantCapability: InstantDDLCapabilityPossible,
		},

		// FKs
		{
			name: "create table with fk",
			toQueries: append(
				createQueries,
				"create table t3 (id int primary key, ts timestamp, t1_id int, foreign key (t1_id) references t1 (id) on delete no action);",
			),
			expectDiffs:           1,
			entityOrder:           []string{"t3"},
			instantCapability:     InstantDDLCapabilityIrrelevant,
			expectRelatedFKTables: []string{"t1", "t3"},
		},
		{
			name: "create two tables with fk",
			toQueries: append(
				createQueries,
				"create table tp (id int primary key, info int not null);",
				"create table t3 (id int primary key, ts timestamp, tp_id int, foreign key (tp_id) references tp (id) on delete no action);",
			),
			expectDiffs:           2,
			expectDeps:            1,
			entityOrder:           []string{"tp", "t3"},
			sequential:            true,
			instantCapability:     InstantDDLCapabilityIrrelevant,
			expectRelatedFKTables: []string{"tp", "t3"},
		},
		{
			name: "create two tables valid fk cycle",
			toQueries: append(
				createQueries,
				"create table t11 (id int primary key, i int, constraint f1101 foreign key (i) references t12 (id) on delete restrict);",
				"create table t12 (id int primary key, i int, constraint f1201 foreign key (i) references t11 (id) on delete set null);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			sequential:            true,
			fkStrategy:            ForeignKeyCheckStrategyStrict,
			expectOrderedError:    "no valid applicable order for diffs",
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "create two tables valid fk cycle, fk ignore",
			toQueries: append(
				createQueries,
				"create table t12 (id int primary key, i int, constraint f1201 foreign key (i) references t11 (id) on delete set null);",
				"create table t11 (id int primary key, i int, constraint f1101 foreign key (i) references t12 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			entityOrder:           []string{"t11", "t12"}, // Note that the tables were reordered lexicographically
			sequential:            true,
			instantCapability:     InstantDDLCapabilityIrrelevant,
			fkStrategy:            ForeignKeyCheckStrategyIgnore,
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "two table cycle with create, strict",
			fromQueries: append(
				createQueries,
				"create table t11 (id int primary key, i0 int);",
			),
			toQueries: append(
				createQueries,
				"create table t12 (id int primary key, i int, constraint f1201 foreign key (i) references t11 (i) on delete set null);",
				"create table t11 (id int primary key, i0 int, i int, key (i), constraint f1101 foreign key (i) references t12 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			sequential:            true,
			instantCapability:     InstantDDLCapabilityIrrelevant,
			fkStrategy:            ForeignKeyCheckStrategyStrict,
			expectOrderedError:    "no valid applicable order for diffs",
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "two table cycle with create, strict, changed lexicographic order",
			fromQueries: append(
				createQueries,
				"create table t12 (id int primary key, i0 int);",
			),
			toQueries: append(
				createQueries,
				"create table t11 (id int primary key, i int, constraint f1201 foreign key (i) references t12 (i) on delete set null);",
				"create table t12 (id int primary key, i0 int, i int, key (i), constraint f1101 foreign key (i) references t11 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			sequential:            true,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyStrict,
			expectOrderedError:    "no valid applicable order for diffs",
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "two table cycle with create, ignore",
			fromQueries: append(
				createQueries,
				"create table t11 (id int primary key, i0 int);",
			),
			toQueries: append(
				createQueries,
				"create table t12 (id int primary key, i int, constraint f1201 foreign key (i) references t11 (i) on delete set null);",
				"create table t11 (id int primary key, i0 int, i int, key (i), constraint f1101 foreign key (i) references t12 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			entityOrder:           []string{"t11", "t12"},
			sequential:            true,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyIgnore,
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "two table cycle with create, ignore, changed lexicographic order",
			fromQueries: append(
				createQueries,
				"create table t12 (id int primary key, i0 int);",
			),
			toQueries: append(
				createQueries,
				"create table t11 (id int primary key, i int, constraint f1201 foreign key (i) references t12 (i) on delete set null);",
				"create table t12 (id int primary key, i0 int, i int, key (i), constraint f1101 foreign key (i) references t11 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			entityOrder:           []string{"t12", "t11"},
			sequential:            true,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyIgnore,
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "two table cycle with create, existing column, ignore",
			fromQueries: append(
				createQueries,
				"create table t12 (id int primary key, i int, key (i));",
			),
			toQueries: append(
				createQueries,
				"create table t11 (id int primary key, i int, constraint f1201 foreign key (i) references t12 (i) on delete set null);",
				"create table t12 (id int primary key, i int, key (i), constraint f1101 foreign key (i) references t11 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			entityOrder:           []string{"t11", "t12"},
			sequential:            true,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyIgnore,
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "two table cycle with create, existing column, changed lexicographic order, ignore",
			fromQueries: append(
				createQueries,
				"create table t11 (id int primary key, i int, key (i));",
			),
			toQueries: append(
				createQueries,
				"create table t12 (id int primary key, i int, constraint f1201 foreign key (i) references t11 (i) on delete set null);",
				"create table t11 (id int primary key, i int, key (i), constraint f1101 foreign key (i) references t12 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			entityOrder:           []string{"t12", "t11"},
			sequential:            true,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyIgnore,
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "two table cycle with create, create table first",
			fromQueries: append(
				createQueries,
				"create table t12 (id int primary key, i int, key (i));",
			),
			toQueries: append(
				createQueries,
				"create table t11 (id int primary key, i int, constraint f1201 foreign key (i) references t12 (i) on delete set null);",
				"create table t12 (id int primary key, i int, key (i), constraint f1101 foreign key (i) references t11 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			entityOrder:           []string{"t11", "t12"},
			sequential:            true,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyCreateTableFirst,
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "two table cycle with create, changed lexicographic order, create table first",
			fromQueries: append(
				createQueries,
				"create table t11 (id int primary key, i int, key (i));",
			),
			toQueries: append(
				createQueries,
				"create table t12 (id int primary key, i int, constraint f1201 foreign key (i) references t11 (i) on delete set null);",
				"create table t11 (id int primary key, i int, key (i), constraint f1101 foreign key (i) references t12 (id) on delete restrict);",
			),
			expectDiffs:           2,
			expectDeps:            2,
			entityOrder:           []string{"t12", "t11"},
			sequential:            true,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyCreateTableFirst,
			expectRelatedFKTables: []string{"t11", "t12"},
		},
		{
			name: "add FK",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, t1_id int, foreign key (t1_id) references t1 (id) on delete no action);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           1,
			expectDeps:            0,
			entityOrder:           []string{"t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add FK pointing to new table",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, tp_id int, foreign key (tp_id) references tp (id) on delete no action);",
				"create table tp (id int primary key, info int not null);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			entityOrder:           []string{"tp", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"tp", "t2"},
		},
		{
			name: "add two valid fk cycle references",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, i int, constraint f1 foreign key (i) references t2 (id) on delete restrict);",
				"create table t2 (id int primary key, ts timestamp,      i int, constraint f2 foreign key (i) references t1 (id) on delete set null);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            2,
			sequential:            false,
			fkStrategy:            ForeignKeyCheckStrategyStrict,
			entityOrder:           []string{"t1", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add a table and a valid fk cycle references",
			toQueries: []string{
				"create table t0 (id int primary key, info int not null, i int, constraint f1 foreign key (i) references t2 (id) on delete restrict);",
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp,      i int, constraint f2 foreign key (i) references t0 (id) on delete set null);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            2,
			sequential:            true,
			fkStrategy:            ForeignKeyCheckStrategyStrict,
			entityOrder:           []string{"t0", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t0", "t2"},
		},
		{
			name: "add a table and a valid fk cycle references, lelxicographically desc",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp,      i int, constraint f2 foreign key (i) references t9 (id) on delete set null);",
				"create table t9 (id int primary key, info int not null, i int, constraint f1 foreign key (i) references t2 (id) on delete restrict);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            2,
			sequential:            true,
			fkStrategy:            ForeignKeyCheckStrategyStrict,
			entityOrder:           []string{"t9", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t2", "t9"},
		},
		{
			name: "add FK, unrelated alter",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, key info_idx(info));",
				"create table t2 (id int primary key, ts timestamp, t1_id int, foreign key (t1_id) references t1 (id) on delete no action);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			entityOrder:           []string{"t1", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add FK, add unrelated column",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, dt datetime);",
				"create table t2 (id int primary key, ts timestamp, t1_id int, foreign key (t1_id) references t1 (id) on delete no action);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			entityOrder:           []string{"t1", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add FK, alter unrelated column",
			toQueries: []string{
				"create table t1 (id int primary key, info bigint not null);",
				"create table t2 (id int primary key, ts timestamp, t1_id int, foreign key (t1_id) references t1 (id) on delete no action);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			entityOrder:           []string{"t1", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add FK, alter referenced column",
			toQueries: []string{
				"create table t1 (id bigint primary key, info bigint not null);",
				"create table t2 (id int primary key, ts timestamp, t1_id bigint, foreign key (t1_id) references t1 (id) on delete no action);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			entityOrder:           []string{"t1", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add column. create FK table referencing new column",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, p int, key p_idx (p));",
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select id from t1",
				"create table t3 (id int primary key, ts timestamp, t1_p int, foreign key (t1_p) references t1 (p) on delete no action);",
			},
			expectDiffs:           2,
			expectDeps:            1,
			entityOrder:           []string{"t1", "t3"},
			sequential:            true,
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t3"},
		},
		{
			name: "add column. add FK referencing new column",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, p int, key p_idx (p));",
				"create table t2 (id int primary key, ts timestamp, t1_p int, foreign key (t1_p) references t1 (p) on delete no action);",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			entityOrder:           []string{"t1", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add column. add FK referencing new column, alphabetically desc",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, t2_p int, foreign key (t2_p) references t2 (p) on delete no action);",
				"create table t2 (id int primary key, ts timestamp, p int, key p_idx (p));",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			entityOrder:           []string{"t2", "t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add index on parent. add FK to index column",
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, key info_idx(info));",
				"create table t2 (id int primary key, ts timestamp, t1_info int not null, constraint parent_info_fk foreign key (t1_info) references t1 (info));",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			entityOrder:           []string{"t1", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add index on parent with existing index. add FK to index column",
			fromQueries: []string{
				"create table t1 (id int primary key, info int not null, key existing_info_idx(info));",
				"create table t2 (id int primary key, ts timestamp);",
				"create view v1 as select id from t1",
			},
			toQueries: []string{
				"create table t1 (id int primary key, info int not null, key existing_info_idx(info), key info_idx(info));",
				"create table t2 (id int primary key, ts timestamp, t1_info int not null, constraint parent_info_fk foreign key (t1_info) references t1 (info));",
				"create view v1 as select id from t1",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            false,
			entityOrder:           []string{"t1", "t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "modify fk column types, fail",
			fromQueries: []string{
				"create table t1 (id int primary key);",
				"create table t2 (id int primary key, ts timestamp, t1_id int, foreign key (t1_id) references t1 (id) on delete no action);",
			},
			toQueries: []string{
				"create table t1 (id bigint primary key);",
				"create table t2 (id int primary key, ts timestamp, t1_id bigint, foreign key (t1_id) references t1 (id) on delete no action);",
			},
			expectDiffs:           2,
			expectDeps:            0,
			sequential:            false,
			conflictingDiffs:      2,
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add hierarchical constraints",
			fromQueries: []string{
				"create table t1 (id int primary key, ref int, key ref_idx (ref));",
				"create table t2 (id int primary key, ref int, key ref_idx (ref));",
				"create table t3 (id int primary key, ref int, key ref_idx (ref));",
				"create table t4 (id int primary key, ref int, key ref_idx (ref));",
				"create table t5 (id int primary key, ref int, key ref_idx (ref));",
			},
			toQueries: []string{
				"create table t1 (id int primary key, ref int, key ref_idx (ref));",
				"create table t2 (id int primary key, ref int, key ref_idx (ref), foreign key (ref) references t1 (id) on delete no action);",
				"create table t3 (id int primary key, ref int, key ref_idx (ref), foreign key (ref) references t2 (id) on delete no action);",
				"create table t4 (id int primary key, ref int, key ref_idx (ref), foreign key (ref) references t3 (id) on delete no action);",
				"create table t5 (id int primary key, ref int, key ref_idx (ref), foreign key (ref) references t1 (id) on delete no action);",
			},
			expectDiffs:           4,
			expectDeps:            2, // t2<->t3, t3<->t4
			sequential:            false,
			entityOrder:           []string{"t2", "t3", "t4", "t5"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2", "t3", "t4", "t5"},
		},
		{
			name: "drop fk",
			fromQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, t1_id int, foreign key (t1_id) references t1 (id) on delete no action);",
				"create view v1 as select id from t1",
			},
			toQueries:             createQueries,
			expectDiffs:           1,
			expectDeps:            0,
			entityOrder:           []string{"t2"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "drop fk, drop table",
			fromQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, t1_id int, foreign key (t1_id) references t1 (id) on delete no action);",
			},
			toQueries: []string{
				"create table t2 (id int primary key, ts timestamp, t1_id int);",
			},
			expectDiffs:           2,
			expectDeps:            1,
			entityOrder:           []string{"t2", "t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "drop fk, drop column",
			fromQueries: []string{
				"create table t1 (id int primary key, info int not null, p int, key p_idx (p));",
				"create table t2 (id int primary key, ts timestamp, t1_p int, foreign key (t1_p) references t1 (p) on delete no action);",
			},
			toQueries: []string{
				"create table t1 (id int primary key, info int not null);",
				"create table t2 (id int primary key, ts timestamp, t1_p int);",
			},
			expectDiffs:           2,
			expectDeps:            1,
			entityOrder:           []string{"t2", "t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "reverse fk",
			fromQueries: []string{
				"create table t1 (id int primary key, p int, key p_idx (p));",
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t1 (p) on delete no action);",
			},
			toQueries: []string{
				"create table t1 (id int primary key, p int, key p_idx (p), foreign key (p) references t2 (p) on delete no action);",
				"create table t2 (id int primary key, p int, key p_idx (p));",
			},
			expectDiffs:           2,
			expectDeps:            2,
			entityOrder:           []string{"t2", "t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add and drop FK, add and drop column, impossible order",
			fromQueries: []string{
				"create table t1 (id int primary key, p int, key p_idx (p));",
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t1 (p) on delete no action);",
			},
			toQueries: []string{
				"create table t1 (id int primary key, q int, key q_idx (q));",
				"create table t2 (id int primary key, q int, key q_idx (q), foreign key (q) references t1 (q) on delete no action);",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			conflictingDiffs:      2,
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add and drop FK, add and drop column, impossible order even with create table first strategy",
			fromQueries: []string{
				"create table t1 (id int primary key, p int, key p_idx (p));",
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t1 (p) on delete no action);",
			},
			toQueries: []string{
				"create table t1 (id int primary key, q int, key q_idx (q));",
				"create table t2 (id int primary key, q int, key q_idx (q), foreign key (q) references t1 (q) on delete no action);",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			conflictingDiffs:      2,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyCreateTableFirst,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add and drop FK, add and drop column, impossible order even with ignore strategy",
			fromQueries: []string{
				"create table t1 (id int primary key, p int, key p_idx (p));",
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t1 (p) on delete no action);",
			},
			toQueries: []string{
				"create table t1 (id int primary key, q int, key q_idx (q));",
				"create table t2 (id int primary key, q int, key q_idx (q), foreign key (q) references t1 (q) on delete no action);",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			conflictingDiffs:      2,
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyIgnore,
			expectRelatedFKTables: []string{"t1", "t2"},
		},
		{
			name: "add and drop FK, add and drop respective tables, fk strict",
			fromQueries: []string{
				"create table t1 (id int primary key, p int, key p_idx (p));",
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t1 (p) on delete no action);",
			},
			toQueries: []string{
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t3 (p) on delete no action);",
				"create table t3 (id int primary key, p int, key p_idx (p));",
			},
			expectDiffs:           3,
			expectDeps:            2, // [alter t2]/[drop t1], [alter t2]/[create t3]
			sequential:            true,
			entityOrder:           []string{"t3", "t2", "t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyStrict,
			expectRelatedFKTables: []string{"t1", "t2", "t3"},
		},
		{
			name: "add and drop FK, add and drop respective tables, fk create table first",
			fromQueries: []string{
				"create table t1 (id int primary key, p int, key p_idx (p));",
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t1 (p) on delete no action);",
			},
			toQueries: []string{
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t3 (p) on delete no action);",
				"create table t3 (id int primary key, p int, key p_idx (p));",
			},
			expectDiffs:           3,
			expectDeps:            2, // [alter t2]/[drop t1], [alter t2]/[create t3]
			sequential:            true,
			entityOrder:           []string{"t3", "t2", "t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyCreateTableFirst,
			expectRelatedFKTables: []string{"t1", "t2", "t3"},
		},
		{
			name: "add and drop FK, add and drop respective tables, fk ignore",
			fromQueries: []string{
				"create table t1 (id int primary key, p int, key p_idx (p));",
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t1 (p) on delete no action);",
			},
			toQueries: []string{
				"create table t2 (id int primary key, p int, key p_idx (p), foreign key (p) references t3 (p) on delete no action);",
				"create table t3 (id int primary key, p int, key p_idx (p));",
			},
			expectDiffs:           3,
			expectDeps:            2, // [alter t2]/[drop t1], [alter t2]/[create t3]
			sequential:            true,
			entityOrder:           []string{"t3", "t2", "t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			fkStrategy:            ForeignKeyCheckStrategyIgnore,
			expectRelatedFKTables: []string{"t1", "t2", "t3"},
		},
		{
			name: "two identical foreign keys in table, drop one",
			fromQueries: []string{
				"create table parent (id int primary key)",
				"create table t1 (id int primary key, i int, key i_idex (i), constraint f1 foreign key (i) references parent(id), constraint f2 foreign key (i) references parent(id))",
			},
			toQueries: []string{
				"create table parent (id int primary key)",
				"create table t1 (id int primary key, i int, key i_idex (i), constraint f1 foreign key (i) references parent(id))",
			},
			expectDiffs:           1,
			expectDeps:            0,
			entityOrder:           []string{"t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "parent"},
		},
		{
			name: "add two foreign key references",
			fromQueries: []string{
				"CREATE TABLE t1 (id bigint NOT NULL, name varchar(255), PRIMARY KEY (id))",
			},
			toQueries: []string{
				"CREATE TABLE t1 (id bigint NOT NULL, name varchar(255), PRIMARY KEY (id), KEY idx_name (name))",
				"CREATE TABLE t3 (id bigint NOT NULL, name varchar(255), t1_id bigint, PRIMARY KEY (id), KEY t1_id (t1_id), KEY nameidx (name), CONSTRAINT t3_ibfk_1 FOREIGN KEY (t1_id) REFERENCES t1 (id) ON DELETE CASCADE ON UPDATE CASCADE, CONSTRAINT t3_ibfk_2 FOREIGN KEY (name) REFERENCES t1 (name) ON DELETE CASCADE ON UPDATE CASCADE)",
			},
			expectDiffs:           2,
			expectDeps:            1,
			sequential:            true,
			entityOrder:           []string{"t1", "t3"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t3"},
		},
		{
			name: "modify parent of fk table",
			fromQueries: []string{
				"CREATE TABLE t1 (id bigint NOT NULL, name varchar(255), PRIMARY KEY (id))",
				"CREATE TABLE t3 (id bigint NOT NULL, name varchar(255), t1_id bigint, PRIMARY KEY (id), KEY t1_id (t1_id), KEY nameidx (name), CONSTRAINT t3_ibfk_1 FOREIGN KEY (t1_id) REFERENCES t1 (id) ON DELETE CASCADE ON UPDATE CASCADE)",
			},
			toQueries: []string{
				"CREATE TABLE t1 (id bigint NOT NULL, name varchar(255), PRIMARY KEY (id), KEY idx_name (name))",
				"CREATE TABLE t3 (id bigint NOT NULL, name varchar(255), t1_id bigint, PRIMARY KEY (id), KEY t1_id (t1_id), KEY nameidx (name), CONSTRAINT t3_ibfk_1 FOREIGN KEY (t1_id) REFERENCES t1 (id) ON DELETE CASCADE ON UPDATE CASCADE)",
			},
			expectDiffs:           1,
			expectDeps:            0,
			sequential:            false,
			entityOrder:           []string{"t1"},
			instantCapability:     InstantDDLCapabilityImpossible,
			expectRelatedFKTables: []string{"t1", "t3"},
		},
	}
	baseHints := &DiffHints{
		RangeRotationStrategy: RangeRotationDistinctStatements,
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			vtenv, err := vtenv.New(vtenv.Options{
				MySQLServerVersion: tc.mysqlServerVersion,
			})
			require.NoError(t, err)
			env := NewEnv(vtenv, collations.CollationUtf8mb4ID)

			if tc.fromQueries == nil {
				tc.fromQueries = createQueries
			}
			fromSchema, err := NewSchemaFromQueries(env, tc.fromQueries)
			require.NoError(t, err)
			require.NotNil(t, fromSchema)

			toSchema, err := NewSchemaFromQueries(env, tc.toQueries)
			require.NoError(t, err)
			require.NotNil(t, toSchema)

			hints := *baseHints
			hints.ForeignKeyCheckStrategy = tc.fkStrategy
			schemaDiff, err := fromSchema.SchemaDiff(toSchema, &hints)
			if tc.expectError != "" {
				assert.ErrorContains(t, err, tc.expectError)
				return
			}
			require.NoError(t, err)

			allDiffs := schemaDiff.UnorderedDiffs()
			allDiffsStatements := []string{}
			for _, diff := range allDiffs {
				allDiffsStatements = append(allDiffsStatements, diff.CanonicalStatementString())
			}
			assert.Lenf(t, allDiffs, tc.expectDiffs, "found diffs: %v", allDiffsStatements)

			deps := schemaDiff.AllDependencies()
			depsKeys := []string{}
			for _, dep := range deps {
				depsKeys = append(depsKeys, dep.hashKey())
			}
			assert.Lenf(t, deps, tc.expectDeps, "found %v deps: %v", len(depsKeys), depsKeys)
			assert.Equal(t, tc.sequential, schemaDiff.HasSequentialExecutionDependencies())

			relatedFKTables := schemaDiff.RelatedForeignKeyTables()
			for name, e := range relatedFKTables {
				require.NotNil(t, e)
				assert.Equal(t, name, e.Name())
			}
			assert.ElementsMatch(t, tc.expectRelatedFKTables, maps.Keys(relatedFKTables))

			orderedDiffs, err := schemaDiff.OrderedDiffs(ctx)
			if tc.expectOrderedError != "" {
				assert.ErrorContains(t, err, tc.expectOrderedError)
				return
			}
			if tc.conflictingDiffs > 0 {
				require.Error(t, err)
				impossibleOrderErr, ok := err.(*ImpossibleApplyDiffOrderError)
				assert.True(t, ok)
				conflictingDiffsStatements := []string{}
				for _, diff := range impossibleOrderErr.ConflictingDiffs {
					conflictingDiffsStatements = append(conflictingDiffsStatements, diff.CanonicalStatementString())
				}
				assert.Lenf(t, impossibleOrderErr.ConflictingDiffs, tc.conflictingDiffs, "found conflicting diffs: %+v\n diff statements=%+v", conflictingDiffsStatements, allDiffsStatements)
			} else {
				require.NoErrorf(t, err, "Unordered diffs: %v", allDiffsStatements)
			}
			diffStatementStrings := []string{}
			for _, diff := range orderedDiffs {
				diffStatementStrings = append(diffStatementStrings, diff.CanonicalStatementString())
			}
			if tc.conflictingDiffs == 0 {
				// validate that the order of diffs is as expected (we don't check for the full diff statement,
				// just for the order of affected tables/views)
				require.NotNil(t, tc.entityOrder) // making sure we explicitly specified expected order
				assert.Lenf(t, orderedDiffs, len(tc.entityOrder), "expected %d diffs/entities per %v", len(tc.entityOrder), tc.entityOrder)
				diffEntities := []string{}
				for _, diff := range orderedDiffs {
					diffEntities = append(diffEntities, diff.EntityName())
				}
				assert.Equalf(t, tc.entityOrder, diffEntities, "diffs: %v", strings.Join(diffStatementStrings, ";\n"))
			}
			for _, diff := range orderedDiffs {
				s := diff.CanonicalStatementString()
				// Internal integrity, while we're here: see that the equivalence relation has entries for all diffs.
				_, err := schemaDiff.r.ElementClass(s)
				require.NoError(t, err)
			}
			instantCapability := schemaDiff.InstantDDLCapability()
			assert.Equal(t, tc.instantCapability, instantCapability, "for instant capability")
		})
	}
}

// TestOrderedDiffsForeignKeyLoops validates the order of diffs around foreign key loops, which can't be applied one by one
// while keeping the schema valid.
func TestOrderedDiffsForeignKeyLoops(t *testing.T) {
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
		// expect lists the diffs in their expected order. An empty list means that there's no valid order.
		expect []string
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
			name:       "linked loops, strict",
			from:       child,
			to:         childWithFK + linkedLoops,
			fkStrategy: ForeignKeyCheckStrategyStrict,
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
			name:       "loop of three tables, create table first",
			to:         threeWayLoop,
			fkStrategy: ForeignKeyCheckStrategyCreateTableFirst,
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
			name:       "view selects all columns of a table that can only be altered later than the view",
			from:       "create table t (id int primary key, x int); create view v as select x from t;",
			to:         "create table t (id int primary key); create view v as select * from t;",
			fkStrategy: ForeignKeyCheckStrategyStrict,
			expect:     []string{"ALTER VIEW v", "ALTER TABLE t"},
		},
		{
			name:       "drop loop that references another dropped table",
			from:       "create table e0 (id int primary key); create table e1 (id int primary key, a int, b int, key a (a), key b (b), constraint e1_a foreign key (a) references e0 (id), constraint e1_b foreign key (b) references e4 (id)); create table e4 (id int primary key, b int, key b (b), constraint e4_b foreign key (b) references e1 (id)); create view e5 as select * from e0;",
			to:         "",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP VIEW e5", "DROP TABLE e4", "DROP TABLE e1", "DROP TABLE e0"},
		},
		{
			name:       "drop linked loops",
			from:       "create table e0 (id int primary key, b int, key b (b), constraint e0_b foreign key (b) references e4 (id)); create table e1 (id int primary key, b int, key b (b), constraint e1_b foreign key (b) references e3 (id)); create table e3 (id int primary key, a int, b int, key a (a), key b (b), constraint e3_a foreign key (a) references e1 (id), constraint e3_b foreign key (b) references e4 (id)); create table e4 (id int primary key, b int, key b (b), constraint e4_b foreign key (b) references e0 (id));",
			to:         "",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"DROP TABLE e3", "DROP TABLE e1", "DROP TABLE e4", "DROP TABLE e0"},
		},
		{
			name:       "views replace a dropped loop and a dropped table",
			from:       "create table e0 (id int primary key, a int, key a (a), constraint e0_a foreign key (a) references e1 (id)); create table e1 (id int primary key, b int, key b (b), constraint e1_b foreign key (b) references e0 (id)); create table e4 (id int primary key);",
			to:         "create view e1 as select * from e3; create table e3 (id int primary key, x int); create view e4 as select id from e1; create table e5 (id int primary key, y int);",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
			expect:     []string{"CREATE TABLE e3", "DROP TABLE e4", "DROP TABLE e0", "DROP TABLE e1", "CREATE VIEW e1", "CREATE VIEW e4", "CREATE TABLE e5"},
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
			name:       "loop of tables that replace views, strict",
			from:       "create table t (id int primary key); create view v as select id from t; create view a as select id from v; create view b as select id from v;",
			to:         loop,
			fkStrategy: ForeignKeyCheckStrategyStrict,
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
			name:       "altered tables reference each other's new column",
			from:       "create table a (id int primary key); create table b (id int primary key);",
			to:         "create table a (id int primary key, x int, y int, key x (x), key y (y), constraint a_b foreign key (y) references b (x)); create table b (id int primary key, x int, y int, key x (x), key y (y), constraint b_a foreign key (y) references a (x));",
			fkStrategy: ForeignKeyCheckStrategyIgnore,
		},
		{
			name:       "loop with a new table where the altered table must come first",
			from:       "create table a (id int primary key, x int, key x (x), constraint shared foreign key (x) references a (id));",
			to:         "create table a (id int primary key, x int, key x (x), constraint a_b foreign key (x) references b (id)); create table b (id int primary key, x int, key x (x), constraint shared foreign key (x) references a (id));",
			fkStrategy: ForeignKeyCheckStrategyCreateTableFirst,
		},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			env := NewTestEnv()
			from, err := NewSchemaFromSQL(env, tc.from)
			require.NoError(t, err)
			to, err := NewSchemaFromSQL(env, tc.to)
			require.NoError(t, err)
			schemaDiff, err := from.SchemaDiff(to, &DiffHints{ForeignKeyCheckStrategy: tc.fkStrategy})
			require.NoError(t, err)

			orderedDiffs, err := schemaDiff.OrderedDiffs(t.Context())
			if len(tc.expect) == 0 {
				var impossibleOrderErr *ImpossibleApplyDiffOrderError
				require.ErrorAs(t, err, &impossibleOrderErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expect, describeDiffs(orderedDiffs))
		})
	}
}

// TestOrderedDiffsBacktrack validates changes for which applying any applicable diff can lead to a dead end.
func TestOrderedDiffsBacktrack(t *testing.T) {
	tt := []struct {
		name   string
		from   string
		to     string
		expect []string
	}{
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
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			env := NewTestEnv()
			from, err := NewSchemaFromSQL(env, tc.from)
			require.NoError(t, err)
			to, err := NewSchemaFromSQL(env, tc.to)
			require.NoError(t, err)
			schemaDiff, err := from.SchemaDiff(to, &DiffHints{TableRenameStrategy: TableRenameHeuristicStatement})
			require.NoError(t, err)
			orderedDiffs, err := schemaDiff.OrderedDiffs(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tc.expect, describeDiffs(orderedDiffs))
		})
	}
}

// TestOrderedDiffsInvalidSchema validates diffs from and to a schema with foreign keys that aren't valid.
func TestOrderedDiffsInvalidSchema(t *testing.T) {
	const child = "create table x (id int primary key, a int, b int, key a (a), key b (b), constraint x_p foreign key (a) references p (id), constraint x_q foreign key (b) references q (id));"
	tt := []struct {
		name       string
		from       string
		to         string
		fkStrategy int
		expect     []string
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
			name:       "create a table without the tables it references",
			from:       "",
			to:         child,
			fkStrategy: ForeignKeyCheckStrategyIgnore,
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
			if tc.expect == nil {
				var impossibleOrderErr *ImpossibleApplyDiffOrderError
				require.ErrorAs(t, err, &impossibleOrderErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expect, describeDiffs(orderedDiffs))
		})
	}
}

// describeDiffs returns the verb, type and name of the entity of each diff, e.g. "CREATE TABLE t".
func describeDiffs(diffs []EntityDiff) []string {
	descriptions := []string{}
	for _, diff := range diffs {
		words := strings.Fields(diff.CanonicalStatementString())
		descriptions = append(descriptions, strings.Join([]string{words[0], words[1], diff.EntityName()}, " "))
	}
	return descriptions
}

// TestOrderedDiffsSubsequentDiffs validates that multiple diffs of the same table remain in sequence, also if the first one
// has to wait for another diff.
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

// TestSelectAllSourceNames validates that we find the entities from which a view selects all columns.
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
		{query: "select X.* from t as x join u as y", expect: []string{"t"}},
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

// TestOrderedDiffsManyRelatedViews validates that views that aren't part of a conflict don't affect how long it takes to find
// an order, or to find that there is none.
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

// TestOrderedDiffsManyRelatedTables validates that finding an order remains feasible with many related diffs.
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
				assert.Len(t, impossibleOrderErr.ConflictingDiffs, 2)
				return
			}
			require.NoError(t, err)
			assert.Len(t, orderedDiffs, lookups+2)
		})
	}
}

// TestOrderedDiffsManyForeignKeyLoops validates that loops that can be created don't affect how long it takes to find that
// another loop can't be.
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

// TestSchemaDiffForeignKeyShadowConflict validates detection of "shadow table" foreign key conflicts:
// a foreign key present in the source schema survives on the OnlineDDL held table while the referenced
// parent is concurrently altered into an incompatible signature in the same batch. Such a batch must be
// rejected when ForeignKeyShadowConflictStrategyReject is set, and left untouched otherwise.
func TestSchemaDiffForeignKeyShadowConflict(t *testing.T) {
	ctx := t.Context()
	tt := []struct {
		name           string
		fromQueries    []string
		toQueries      []string
		reject         bool // set ForeignKeyShadowConflictStrategyReject
		expectConflict bool // expect an impossible-execution dependency and a rejected OrderedDiffs
	}{
		{
			name: "drop fk on child, change referenced column type on parent",
			fromQueries: []string{
				"create table parent (id int primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			toQueries: []string{
				"create table parent (id varchar(32) primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id))",
			},
			reject:         true,
			expectConflict: true,
		},
		{
			name: "drop fk on child, drop referenced column on parent",
			fromQueries: []string{
				"create table parent (id int primary key, ref int, key ref_idx (ref))",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (ref))",
			},
			toQueries: []string{
				"create table parent (id int primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id))",
			},
			reject:         true,
			expectConflict: true,
		},
		{
			name: "drop fk on child, drop referenced index on parent",
			fromQueries: []string{
				"create table parent (id int primary key, ref int, key ref_idx (ref))",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (ref))",
			},
			toQueries: []string{
				"create table parent (id int primary key, ref int)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id))",
			},
			reject:         true,
			expectConflict: true,
		},
		{
			name: "drop child table, change referenced column type on parent",
			fromQueries: []string{
				"create table parent (id int primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			toQueries: []string{
				"create table parent (id varchar(32) primary key)",
			},
			reject:         true,
			expectConflict: true,
		},
		{
			name: "drop child table, drop parent table: reclaimable by GC, not rejected",
			fromQueries: []string{
				"create table parent (id int primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			toQueries:      []string{},
			reject:         true,
			expectConflict: false,
		},
		{
			name: "drop fk on child, change referenced column collation on parent",
			fromQueries: []string{
				"create table parent (id varchar(32) charset utf8mb4 collate utf8mb4_bin primary key)",
				"create table child (id int primary key, parent_id varchar(32) charset utf8mb4 collate utf8mb4_bin, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			toQueries: []string{
				"create table parent (id varchar(32) charset utf8mb4 collate utf8mb4_general_ci primary key)",
				"create table child (id int primary key, parent_id varchar(32) charset utf8mb4 collate utf8mb4_bin, key parent_id_idx (parent_id))",
			},
			reject:         true,
			expectConflict: true,
		},
		{
			name: "lockstep type change on both parent and child, fk preserved",
			fromQueries: []string{
				"create table parent (id int primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			toQueries: []string{
				"create table parent (id varchar(32) primary key)",
				"create table child (id int primary key, parent_id varchar(32), key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			reject:         true,
			expectConflict: true,
		},
		{
			name: "same conflict but strategy not set: not rejected",
			fromQueries: []string{
				"create table parent (id int primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			toQueries: []string{
				"create table parent (id varchar(32) primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id))",
			},
			reject:         false,
			expectConflict: false,
		},
		{
			name: "parent altered compatibly, child untouched: not rejected",
			fromQueries: []string{
				"create table parent (id int primary key)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			toQueries: []string{
				"create table parent (id int primary key, extra int)",
				"create table child (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			reject:         true,
			expectConflict: false,
		},
		{
			name: "self-referencing fk, referenced column type change: not rejected",
			fromQueries: []string{
				"create table t (id int primary key, parent_id int, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references t (id))",
			},
			toQueries: []string{
				"create table t (id bigint primary key, parent_id bigint, key parent_id_idx (parent_id), constraint f foreign key (parent_id) references t (id))",
			},
			reject:         true,
			expectConflict: false,
		},
		{
			name: "char to varchar lockstep stays fk-compatible: not rejected",
			fromQueries: []string{
				"create table parent (id char(32) primary key)",
				"create table child (id int primary key, parent_id char(32), key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			toQueries: []string{
				"create table parent (id varchar(32) primary key)",
				"create table child (id int primary key, parent_id varchar(32), key parent_id_idx (parent_id), constraint f foreign key (parent_id) references parent (id))",
			},
			reject:         true,
			expectConflict: false,
		},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			venv, err := vtenv.New(vtenv.Options{})
			require.NoError(t, err)
			env := NewEnv(venv, collations.CollationUtf8mb4ID)

			fromSchema, err := NewSchemaFromQueries(env, tc.fromQueries)
			require.NoError(t, err)
			toSchema, err := NewSchemaFromQueries(env, tc.toQueries)
			require.NoError(t, err)

			hints := &DiffHints{RangeRotationStrategy: RangeRotationDistinctStatements}
			if tc.reject {
				hints.ForeignKeyShadowConflictStrategy = ForeignKeyShadowConflictStrategyReject
			}
			schemaDiff, err := fromSchema.SchemaDiff(toSchema, hints)
			require.NoError(t, err)

			assert.Equal(t, tc.expectConflict, schemaDiff.HasImpossibleExecutionDependencies())

			_, err = schemaDiff.OrderedDiffs(ctx)
			if tc.expectConflict {
				require.Error(t, err)
				var conflictErr *ForeignKeyShadowConflictError
				require.ErrorAs(t, err, &conflictErr)
				// The error must name the referenced column; it must never render an empty identifier.
				assert.NotContains(t, err.Error(), "``")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestDiffFiles diffs two schema files on the local file system. It requires the $TEST_SCHEMADIFF_DIFF_FILES
// environment variable to be set to a comma-separated list of two file paths, e.g. "/tmp/from.sql,/tmp/to.sql".
// If the variable is unspecified, the test is skipped. It is useful for ad-hoc testing of schema diffs.
// The way to run this test is:
// ```sh
// $ TEST_SCHEMADIFF_DIFF_FILES=/tmp/1.sql,/tmp/2.sql go test -v -count=1 -run TestDiffFiles ./go/vt/schemadiff/
// ```
func TestDiffFiles(t *testing.T) {
	ctx := t.Context()

	envName := "TEST_SCHEMADIFF_DIFF_FILES"
	filesVar := os.Getenv(envName)
	if filesVar == "" {
		t.Skipf("no diff files specified in $%s", envName)
	}
	files := strings.Split(filesVar, ",")
	require.Len(t, files, 2, "expecting two files in $%s: <file1>,<file2>", envName)
	fromSchemaSQL, err := os.ReadFile(files[0])
	require.NoError(t, err)
	toSchemaSQL, err := os.ReadFile(files[1])
	require.NoError(t, err)

	env := NewTestEnv()
	fromSchema, err := NewSchemaFromSQL(env, string(fromSchemaSQL))
	require.NoError(t, err)
	toSchema, err := NewSchemaFromSQL(env, string(toSchemaSQL))
	require.NoError(t, err)

	hints := &DiffHints{RangeRotationStrategy: RangeRotationDistinctStatements}
	schemaDiff, err := fromSchema.SchemaDiff(toSchema, hints)
	require.NoError(t, err)
	t.Logf("diff length: %v", len(schemaDiff.UnorderedDiffs()))
	orderedDiffs, err := schemaDiff.OrderedDiffs(ctx)
	require.NoError(t, err)
	t.Logf("ordered diffs length: %v", len(orderedDiffs))
	for _, diff := range orderedDiffs {
		fmt.Printf("%s;\n", diff.CanonicalStatementString())
	}
}
