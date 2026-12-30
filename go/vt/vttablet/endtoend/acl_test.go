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

package endtoend

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vttablet/endtoend/framework"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/rules"

	querypb "vitess.io/vitess/go/vt/proto/query"
)

func TestTableACL(t *testing.T) {
	client := framework.NewClient()

	aclErr := "command denied to user 'dev' for table"
	// Statements whose table set the tablet cannot determine are denied to any
	// caller the ACL does not exempt, whatever that caller's table grants: a
	// CALL runs an opaque procedure body, DO can carry a table-reading
	// subquery, and LOAD DATA writes a table the parser discards.
	undeterminedErr := "command denied to user 'dev' for a table set that cannot be determined"
	// A stored function reads and writes whatever its definer can, so a call to one
	// is denied too. The client creates none: its parser rejects their bodies.
	createACLFunctions(t)
	storedFuncErr := undeterminedErr + ": it calls function "
	execCases := []struct {
		query string
		err   string
	}{{
		query: "select * from vitess_acl_no_access where key1=1",
		err:   aclErr,
	}, {
		query: "delete from vitess_acl_no_access where key1=1",
		err:   aclErr,
	}, {
		query: "alter table vitess_acl_no_access comment 'comment'",
		err:   aclErr,
	}, {
		query: "select * from vitess_acl_read_only where key1=1",
	}, {
		query: "delete from vitess_acl_read_only where key1=1",
		err:   aclErr,
	}, {
		query: "alter table vitess_acl_read_only comment 'comment'",
		err:   aclErr,
	}, {
		query: "select * from vitess_acl_read_write where key1=1",
	}, {
		query: "delete from vitess_acl_read_write where key1=1",
	}, {
		query: "alter table vitess_acl_read_write comment 'comment'",
		err:   aclErr,
	}, {
		query: "select * from vitess_acl_admin where key1=1",
	}, {
		query: "delete from vitess_acl_admin where key1=1",
	}, {
		query: "alter table vitess_acl_admin comment 'comment'",
	}, {
		query: "select * from vitess_acl_unmatched where key1=1",
	}, {
		query: "delete from vitess_acl_unmatched where key1=1",
	}, {
		query: "alter table vitess_acl_unmatched comment 'comment'",
	}, {
		query: "select * from vitess_acl_all_user_read_only where key1=1",
	}, {
		query: "delete from vitess_acl_all_user_read_only where key1=1",
		err:   aclErr,
	}, {
		query: "alter table vitess_acl_all_user_read_only comment 'comment'",
		err:   aclErr,
	}, {
		query: "select * from vitess_acl_read_only, vitess_acl_no_access",
		err:   aclErr,
	}, {
		query: "delete from vitess_acl_read_write where key1=(select key1 from vitess_acl_no_access)",
		err:   aclErr,
	}, {
		query: "delete from vitess_acl_read_write where key1=(select key1 from vitess_acl_read_only)",
	}, {
		query: "update vitess_acl_read_write join vitess_acl_read_only on 1!=1 set key1=1",
		err:   aclErr,
	}, {
		query: "call proc_dml()",
		err:   undeterminedErr,
	}, {
		query: "do (select intval from vitess_test limit 1)",
		err:   undeterminedErr,
	}, {
		query: "select read_no_access()",
		err:   storedFuncErr + "'read_no_access'",
	}, {
		// MySQL compares function names without accents too.
		query: "select `reàd_no_access`()",
		err:   storedFuncErr + "'reàd_no_access'",
	}, {
		query: "select vttest.read_no_access()",
		err:   storedFuncErr + "'vttest.read_no_access'",
	}, {
		query: "select write_no_access()",
		err:   storedFuncErr + "'write_no_access'",
	}, {
		query: "select * from vitess_acl_read_only where read_no_access() = 1",
		err:   storedFuncErr,
	}, {
		query: "update vitess_acl_read_write set key2 = read_no_access()",
		err:   storedFuncErr,
	}, {
		query: "explain select read_no_access()",
		err:   storedFuncErr,
	}, {
		// MySQL has no endpoint function: without the quotes, the tablet sends
		// st_endpoint, which it does have.
		query: "select `endpoint`(1)",
		err:   storedFuncErr + "'endpoint'",
	}, {
		// MySQL 8 dropped the SQL_CACHE option, and takes this for a call.
		query: "select sql_cache (1, 2)",
		err:   storedFuncErr + "'sql_cache'",
	}, {
		// Only the qualified name reaches a stored function that has the name of
		// a built-in one.
		query: "select vttest.abs(1)",
		err:   storedFuncErr + "'vttest.abs'",
	}, {
		query: "select abs(1)",
	}, {
		query: "select upper('a'), now(), count(*), json_extract('{\"a\": 1}', '$.a') from vitess_acl_read_only",
	}, {
		query: "select sys.quote_identifier('a')",
	}, {
		// Denied before it reaches MySQL, so the file need not exist.
		query: "load data infile '/nonexistent' into table vitess_test",
		err:   undeterminedErr,
	}, {
		// Reads embedded in statements that are not SELECTs are checked on the
		// tables they read: the caller has ADMIN on vitess_acl_admin and no
		// grant on vitess_acl_no_access. Each denied statement is stopped
		// before MySQL, so vitess_acl_admin is never recreated.
		query: "create table vitess_acl_admin as select key1 from vitess_acl_no_access",
		err:   aclErr,
	}, {
		query: "create table vitess_acl_admin as select key1 from vitess_acl_read_only",
		err:   "already exists",
	}, {
		// A CREATE TABLE the parser only partially parses is forwarded as raw
		// text, so its source is unknown and it is denied outright.
		query: "create table vitess_acl_admin (select key1 from vitess_acl_no_access)",
		err:   undeterminedErr,
	}, {
		query: "explain analyze select key1 from vitess_acl_no_access",
		err:   aclErr,
	}, {
		query: "explain analyze select key1 from vitess_acl_read_only",
	}, {
		// A plain EXPLAIN reads too: MySQL evaluates parts of the statement
		// while it optimizes and the plan shows the outcome.
		query: "explain select key1 from vitess_acl_no_access",
		err:   aclErr,
	}, {
		query: "explain format = tree select key1 from vitess_acl_read_only",
	}, {
		query: "show tables where Tables_in_vttest in (select 'x' from vitess_acl_no_access)",
		err:   aclErr,
	}, {
		query: "show tables where Tables_in_vttest in (select 'x' from vitess_acl_read_only)",
	}, {
		// DDL that binds a table to another one needs READER and WRITER on
		// that other table: a CREATE TABLE ... LIKE source, which can carry
		// a MERGE table's UNION list, and a table that UNION names. The
		// caller has only READER on vitess_acl_read_only, and READER and
		// WRITER on vitess_acl_read_write. MySQL accepts UNION on an InnoDB
		// table and ignores it.
		query: "create table vitess_acl_admin like vitess_acl_read_only",
		err:   aclErr,
	}, {
		query: "create table vitess_acl_admin like vitess_acl_read_write",
		err:   "already exists",
	}, {
		query: "alter table vitess_acl_admin union = (vitess_acl_read_only)",
		err:   aclErr,
	}, {
		query: "alter table vitess_acl_admin union = (vitess_acl_read_write)",
	}, {
		// EXCHANGE PARTITION swaps rows between the two tables, so it needs
		// ADMIN, READER and WRITER on both; the caller has no ADMIN on
		// vitess_acl_read_write. MySQL refuses the allowed one, as the two
		// tables' columns differ, so no rows move.
		query: "alter table vitess_part exchange partition p0 with table vitess_acl_read_write",
		err:   aclErr,
	}, {
		query: "alter table vitess_part exchange partition p0 with table vitess_acl_admin",
		err:   "Tables have different definitions",
	}, {
		// An ALTER TABLE the parser only partially parses, such as an ORDER
		// BY on its own, is forwarded as raw text, and a CONNECTION string
		// can bind the table to one the ACL can't name, so both are denied
		// outright.
		query: "alter table vitess_acl_admin order by key1",
		err:   undeterminedErr,
	}, {
		query: "alter table vitess_acl_admin connection = 'x'",
		err:   undeterminedErr,
	}}

	for _, tcase := range execCases {
		_, err := client.Execute(tcase.query, nil)
		if tcase.err == "" {
			require.NoError(t, err, tcase.query)
			continue
		}
		require.ErrorContains(t, err, tcase.err, tcase.query)
	}

	// A SET statement runs on a reserved connection and is checked on the
	// tables its subqueries read. ReserveExecute hands back the reservation
	// with the error, as it does for any failed statement.
	_, err := client.ReserveExecute("set @v = (select key1 from vitess_acl_no_access limit 1)", nil, nil)
	require.ErrorContains(t, err, aclErr)
	require.NoError(t, client.Release())
	_, err = client.ReserveExecute("set @v = (select key1 from vitess_acl_read_only limit 1)", nil, nil)
	require.NoError(t, err)
	require.NoError(t, client.Release())

	// A connection setting is applied with no table ACL check, so one that
	// carries a subquery is refused whatever it reads: on the settings-pool
	// path a plain query takes, and on the reservation a lock function forces.
	subquerySetting := "set @@sql_select_limit = (select count(*) from vitess_acl_read_only)"
	settingErr := "connection setting must not contain a subquery"
	_, err = client.ReserveExecute("select 1", []string{subquerySetting}, nil)
	require.ErrorContains(t, err, settingErr)
	_, err = client.ReserveExecute("select get_lock('acl', 0)", []string{subquerySetting}, nil)
	require.ErrorContains(t, err, settingErr)

	// A setting can't call a stored function either. MySQL's error for a bad time zone
	// quotes the value, so it would show what the function returned.
	settingCases := []struct {
		setting string
		err     string
	}{{
		setting: "set @@time_zone = hidden_zone()",
		err:     "connection setting must not call function 'hidden_zone', which is not built into MySQL",
	}, {
		// sqlparser takes this for st_endpoint, and MySQL calls the stored function.
		setting: "set @@time_zone = endpoint(1)",
		err:     "connection setting must not call function 'endpoint'",
	}, {
		// MySQL calls its own now only without quotes and space.
		setting: "set @@time_zone = `now`()",
		err:     "connection setting must not call function 'now'",
	}, {
		setting: "set @@time_zone = now ()",
		err:     "connection setting must not call function 'now'",
	}, {
		setting: "set @@time_zone = `concat` ('+', '00:00')",
	}, {
		setting: "set @@sql_select_limit = if (1 in (1), 10, year(now()))",
	}}
	for _, tcase := range settingCases {
		for _, query := range []string{"select 1", "select get_lock('acl', 0)"} {
			_, err := client.ReserveExecute(query, []string{tcase.setting}, nil)
			if tcase.err == "" {
				require.NoError(t, err, "%s; %s", tcase.setting, query)
				continue
			}
			require.ErrorContains(t, err, tcase.err, "%s; %s", tcase.setting, query)
			assert.NotContains(t, err.Error(), "'hidden'", "%s; %s", tcase.setting, query)
		}
		if tcase.err == "" { // The lock function reserved a connection.
			require.NoError(t, client.Release())
		}
	}

	// A denied call did not run, and a caller that the ACL exempts can still make one.
	exemptClient := framework.NewExemptClient()
	qr, err := exemptClient.Execute("select read_no_access(), abs(-1)", nil)
	require.NoError(t, err)
	assert.Equal(t, `[[INT64(42) INT64(1)]]`, fmt.Sprintf("%v", qr.Rows))

	streamCases := []struct {
		query string
		err   string
	}{{
		query: "select * from vitess_acl_no_access where key1=1",
		err:   aclErr,
	}, {
		query: "select * from vitess_acl_read_only where key1=1",
	}, {
		query: "select * from vitess_acl_read_write where key1=1",
	}, {
		query: "select * from vitess_acl_admin where key1=1",
	}, {
		query: "select * from vitess_acl_unmatched where key1=1",
	}, {
		query: "select * from vitess_acl_all_user_read_only where key1=1",
	}, {
		query: "select read_no_access()",
		err:   storedFuncErr + "'read_no_access'",
	}, {
		query: "select abs(1)",
	}, {
		query: "call proc_dml()",
		err:   undeterminedErr,
	}, {
		// LOAD DATA streams through its own entry point (streamDML); it is
		// denied before it reaches MySQL, so the file need not exist.
		query: "load data infile '/nonexistent' into table vitess_test",
		err:   undeterminedErr,
	}}
	for _, tcase := range streamCases {
		_, err := client.StreamExecute(tcase.query, nil)
		if tcase.err == "" {
			require.NoError(t, err)
			continue
		}
		assert.ErrorContains(t, err, tcase.err)
	}
}

// createACLFunctions creates the stored functions that TestTableACL calls, directly in
// MySQL, and drops them when the test ends. vitess_acl_no_access gets the one row that
// they read.
func createACLFunctions(t *testing.T) {
	t.Helper()
	functions := []struct{ name, definition string }{
		{"read_no_access", "() returns bigint reads sql data return (select max(key1) from vitess_acl_no_access)"},
		{"write_no_access", "() returns bigint deterministic modifies sql data begin insert into vitess_acl_no_access(key1) values (43); return 43; end"},
		{"hidden_zone", "() returns varchar(10) no sql return 'hidden'"},
		{"endpoint", "(x int) returns varchar(10) no sql return 'hidden'"},
		{"now", "() returns varchar(10) no sql return 'hidden'"},
		{"sql_cache", "(a int, b int) returns bigint reads sql data return (select max(key1) from vitess_acl_no_access)"},
		{"abs", "(x int) returns bigint no sql return -42"},
	}
	create := []string{"insert into vitess_acl_no_access(key1) values (42)"}
	drop := []string{"delete from vitess_acl_no_access"}
	for _, f := range functions {
		create = append(create, "create function vttest."+f.name+f.definition)
		drop = append(drop, "drop function if exists vttest."+f.name)
	}
	t.Cleanup(func() {
		assert.NoError(t, cluster.Execute(drop, "vttest"))
		// The first reload after a denied call drops the cached plans, which other
		// tests read, so don't leave it to happen during one of them.
		assert.NoError(t, framework.Server.ReloadSchema(context.WithoutCancel(t.Context())))
	})
	require.NoError(t, cluster.Execute(create, "vttest"))
}

var rulesJSON = []byte(`[{
	"Name": "r1",
	"Description": "disallow bindvar 'asdfg'",
	"BindVarConds":[{
		"Name": "asdfg",
		"OnAbsent": false,
		"Operator": ""
	}]
}]`)

func TestQueryRules(t *testing.T) {
	rules := rules.New()
	err := rules.UnmarshalJSON(rulesJSON)
	require.NoError(t, err)
	err = framework.Server.SetQueryRules("endtoend", rules)
	want := "Rule source identifier endtoend is not valid"
	require.EqualErrorf(t, err, want, "Error: %v, want %s", err, want)

	framework.Server.RegisterQueryRuleSource("endtoend")
	defer framework.Server.UnRegisterQueryRuleSource("endtoend")
	err = framework.Server.SetQueryRules("endtoend", rules)
	require.NoError(t, err)

	rulesJSON := compacted(framework.FetchURL("/debug/query_rules"))
	want = compacted(`{
		"endtoend":[{
			"Description": "disallow bindvar 'asdfg'",
			"Name": "r1",
			"BindVarConds":[{
				"Name": "asdfg",
				"OnAbsent": false,
				"Operator": ""
			}],
			"Action": "FAIL"
		}]
	}`)
	assert.Equalf(t, want, rulesJSON, "/debug/query_rules:\n%v, want\n%s", rulesJSON, want)

	client := framework.NewClient()
	query := "select * from vitess_test where intval=:asdfg"
	bv := map[string]*querypb.BindVariable{"asdfg": sqltypes.Int64BindVariable(1)}
	_, err = client.Execute(query, bv)
	want = "disallowed due to rule: disallow bindvar 'asdfg' (CallerID: dev)"
	require.EqualErrorf(t, err, want, "Error: %v, want %s", err, want)
	_, err = client.StreamExecute(query, bv)
	want = "disallowed due to rule: disallow bindvar 'asdfg' (CallerID: dev)"
	require.EqualErrorf(t, err, want, "Error: %v, want %s", err, want)

	err = framework.Server.SetQueryRules("endtoend", nil)
	require.NoError(t, err)
	_, err = client.Execute(query, bv)
	if !assert.NoError(t, err) {
		return
	}
}

func compacted(in string) string {
	dst := bytes.NewBuffer(nil)
	err := json.Compact(dst, []byte(in))
	if err != nil {
		panic(err)
	}
	return dst.String()
}
