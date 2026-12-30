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

package planbuilder

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/vtenv"
)

func TestFunctionsCalled(t *testing.T) {
	parser := vtenv.NewTestEnv().Parser()
	onlyF := []FunctionCall{{Name: "f"}}

	tests := []struct {
		query string
		want  []FunctionCall
	}{{
		query: "select 1 from t",
	}, {
		query: "select f(), p.g(), F(), f() from a",
		want:  []FunctionCall{{Name: "f"}, {Qualifier: "p", Name: "g"}, {Name: "F"}},
	}, {
		query: "select `readsécret`()",
		want:  []FunctionCall{{Name: "readsécret"}},
	}, {
		// MySQL ships the sys functions, and database names are case-sensitive.
		query: "select sys.format_bytes(1), SYS.evil()",
		want:  []FunctionCall{{Qualifier: "SYS", Name: "evil"}},
	}, {
		// sqlparser prints the first call as st_endpoint(1), which MySQL has built in.
		query: "select endpoint(1), `endpoint`(1)",
		want:  []FunctionCall{{Name: "endpoint"}},
	}, {
		query: "select concat(f()), sys.quote_identifier(g())",
		want:  []FunctionCall{{Name: "concat"}, {Name: "f"}, {Name: "g"}},
	}, {
		// MySQL 8.4 no longer has this function, so it can be a stored one there.
		query: "select WAIT_UNTIL_SQL_THREAD_AFTER_GTIDS(f())",
		want:  []FunctionCall{{Name: "wait_until_sql_thread_after_gtids"}, {Name: "f"}},
	}, {
		// MySQL 8 has no SQL_CACHE option, so there it is a name.
		query: "select sql_cache (1, 2)",
		want:  []FunctionCall{{Name: "sql_cache"}},
	}, {
		query: "select sql_no_cache (1)",
	}, {
		query: "select count(*), a member of (j), sum(a) over w from t window w as (order by f())",
		want:  onlyF,
	}, {
		query: "select a from t where a in (select f() from u)",
		want:  onlyF,
	}, {
		query: "with c as (select f() as x) select x from c",
		want:  onlyF,
	}, {
		query: "select a from t union select f()",
		want:  onlyF,
	}, {
		query: "select t.a from t join u on t.a = f()",
		want:  onlyF,
	}, {
		query: "select a from t group by f()",
		want:  onlyF,
	}, {
		query: "select a from t group by a having a = f()",
		want:  onlyF,
	}, {
		query: "select a from t order by f()",
		want:  onlyF,
	}, {
		query: "select a from t limit f()",
		want:  onlyF,
	}, {
		query: "select x from json_table(f(), '$[*]' columns (x int path '$')) as jt",
		want:  onlyF,
	}, {
		query: "insert into t(a) values (f())",
		want:  onlyF,
	}, {
		query: "insert into t(a) values (1) on duplicate key update a = f()",
		want:  onlyF,
	}, {
		query: "update t set a = f()",
		want:  onlyF,
	}, {
		query: "delete from t where a = f()",
		want:  onlyF,
	}, {
		query: "set @@time_zone = f()",
		want:  onlyF,
	}, {
		query: "show tables where f() = 1",
		want:  onlyF,
	}, {
		query: "explain select f()",
		want:  onlyF,
	}, {
		query: "create view v as select f()",
		want:  onlyF,
	}, {
		query: "create table t as select f()",
		want:  onlyF,
	}}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			statement, err := parser.Parse(tt.query)
			require.NoError(t, err)
			assert.Equal(t, tt.want, FunctionsCalled(statement))
		})
	}
}

func TestSettingFunctionsCalled(t *testing.T) {
	settings := []string{
		"set @@time_zone = f()",
		"set @@sql_safe_updates = 1, @a = 'g()'",
		"set @@time_zone = f(), @@time_zone = p . h /* c */ (1), @a = q(), @b = sys.k()",
		// MySQL has built in only the first of these.
		"set @a = now(), @b = now (), @c = now/* c */(), @d = `now`(), @e = `now` ()",
		// sqlparser reads the first as st_endpoint, and MySQL doesn't.
		"set @a = endpoint(1), @b = `m n`(1)",
		// MySQL's own words are listed too, and it says that they are.
		"set @c = 1 in ((2)), @d = (3)",
	}
	want := []FunctionCall{
		{Name: "f"},
		{Qualifier: "p", Name: "h", Spaced: true},
		{Name: "q"},
		{Name: "now"},
		{Name: "now", Spaced: true},
		{Name: "now", Quoted: true},
		{Name: "now", Quoted: true, Spaced: true},
		{Name: "endpoint"},
		{Name: "m n", Quoted: true},
		{Name: "in", Spaced: true},
	}
	assert.Equal(t, want, SettingFunctionsCalled(settings, vtenv.NewTestEnv().Parser()))
}
