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

package maintained

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/sqlparser"
)

func TestClassifyDDL(t *testing.T) {
	all := ddlTarget{dbName: "db", table: "t", all: true}
	cols := ddlTarget{dbName: "db", table: "t", cols: []string{"Amount"}}
	cases := []struct {
		sql    string
		target ddlTarget
		want   ddlAction
	}{
		// Other tables.
		{"alter table u add column x int", all, ddlIgnore},
		{"truncate table u", all, ddlIgnore},
		{"drop table u", all, ddlIgnore},
		{"truncate table other.t", all, ddlIgnore},
		{"create table T (id int)", all, ddlIgnore}, // table names are case-sensitive
		// TRUNCATE empties the value.
		{"truncate table t", all, ddlTruncate},
		{"truncate table db.t", all, ddlTruncate},
		// The table goes away, or is replaced.
		{"drop table u, t", all, ddlDrop},
		{"rename table t to t_old", all, ddlDrop},
		{"alter table t rename to t2", all, ddlDrop},
		{"rename table t to _vt_hld_x, _vt_vrp_y to t", all, ddlInvalidate}, // online DDL cut-over
		{"rename table u to t", all, ddlInvalidate},
		{"alter table u rename to t", all, ddlInvalidate},
		{"create table t (id int)", all, ddlInvalidate},
		// Options that change no rows or columns.
		{"alter table t add index i (id)", all, ddlIgnore},
		{"alter table t drop index i", all, ddlIgnore},
		{"alter table t rename index i to j", all, ddlIgnore},
		{"alter table t comment 'x'", all, ddlIgnore},
		{"alter table t engine = innodb", all, ddlIgnore},
		{"alter table t force", all, ddlIgnore},
		{"alter table t alter column c set default 1", all, ddlIgnore},
		{"alter table t add constraint fk foreign key (p) references p (id)", all, ddlIgnore},
		{"alter table t add partition (partition p9 values less than (900))", all, ddlIgnore},
		{"alter table t reorganize partition p0 into (partition p0 values less than (10), partition p1 values less than (20))", all, ddlIgnore},
		{"alter table t partition by hash (id) partitions 4", all, ddlIgnore},
		// Row-changing partition operations.
		{"alter table t truncate partition p0", all, ddlInvalidate},
		{"alter table t drop partition p0", all, ddlInvalidate},
		{"alter table t exchange partition p0 with table u", all, ddlInvalidate},
		{"alter table u exchange partition p0 with table t", all, ddlInvalidate},
		{"alter table u exchange partition p0 with table db.t", all, ddlInvalidate},
		{"alter table u exchange partition p0 with table other.t", all, ddlIgnore},
		{"alter table t discard tablespace", all, ddlInvalidate},
		{"alter table t import tablespace", all, ddlInvalidate},
		// Cascading foreign keys.
		{"alter table t add constraint fk foreign key (p) references p (id) on delete cascade", all, ddlInvalidate},
		{"alter table t add constraint fk foreign key (p) references p (id) on update set null", cols, ddlInvalidate},
		// Charset conversion rewrites text columns.
		{"alter table t convert to character set latin1", cols, ddlInvalidate},
		// Columns: an all-columns value cares about every one.
		{"alter table t add column x int", all, ddlInvalidate},
		{"alter table t drop column x", all, ddlInvalidate},
		{"alter table t modify column x bigint", all, ddlInvalidate},
		{"alter table t alter column x set invisible", all, ddlInvalidate},
		// A value that reads named columns cares only about those.
		{"alter table t add column x int", cols, ddlIgnore},
		{"alter table t drop column x", cols, ddlIgnore},
		{"alter table t drop column amount", cols, ddlInvalidate}, // column names are case-insensitive
		{"alter table t modify column AMOUNT bigint", cols, ddlInvalidate},
		{"alter table t change column amount amt bigint", cols, ddlInvalidate},
		{"alter table t rename column amount to amt", cols, ddlInvalidate},
		{"alter table t alter column amount set invisible", cols, ddlInvalidate},
		{"alter table t add index i (id), drop column amount", cols, ddlInvalidate},
		// Other DDL naming the table isn't trusted.
		{"create view t as select 1", all, ddlInvalidate},
	}
	parser := sqlparser.NewTestParser()
	for _, tc := range cases {
		stmt, err := parser.Parse(tc.sql)
		require.NoError(t, err, tc.sql)
		got, reason := classifyDDL(stmt, tc.target)
		assert.Equalf(t, tc.want, got, "%s", tc.sql)
		if got == ddlIgnore || got == ddlTruncate {
			assert.Equal(t, ReasonNone, reason, tc.sql)
		} else {
			assert.NotEqual(t, ReasonNone, reason, tc.sql)
		}
	}

	got, reason := classifyDDL(nil, all)
	assert.Equal(t, ddlInvalidate, got)
	assert.Equal(t, ReasonUnparseableDDL, reason)
}
