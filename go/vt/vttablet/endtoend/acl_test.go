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
	"encoding/json"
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
		query: "call proc_dml()",
		err:   undeterminedErr,
	}, {
		// On this branch the streaming planner refuses LOAD DATA before any
		// ACL check runs, so a streaming LOAD DATA is already fail-closed
		// here; the undetermined-table denial for LOAD DATA is pinned on the
		// non-streaming path above. The file need not exist either way.
		query: "load data infile '/nonexistent' into table vitess_test",
		err:   "not allowed for streaming",
	}}
	for _, tcase := range streamCases {
		_, err := client.StreamExecute(tcase.query, nil)
		if tcase.err == "" {
			if err != nil {
				t.Error(err)
			}
			continue
		}
		assert.ErrorContains(t, err, tcase.err)
	}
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
	if err != nil {
		t.Error(err)
		return
	}
	err = framework.Server.SetQueryRules("endtoend", rules)
	want := "Rule source identifier endtoend is not valid"
	if err == nil || err.Error() != want {
		t.Errorf("Error: %v, want %s", err, want)
	}

	framework.Server.RegisterQueryRuleSource("endtoend")
	defer framework.Server.UnRegisterQueryRuleSource("endtoend")
	err = framework.Server.SetQueryRules("endtoend", rules)
	if err != nil {
		t.Error(err)
		return
	}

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
	if rulesJSON != want {
		t.Errorf("/debug/query_rules:\n%v, want\n%s", rulesJSON, want)
	}

	client := framework.NewClient()
	query := "select * from vitess_test where intval=:asdfg"
	bv := map[string]*querypb.BindVariable{"asdfg": sqltypes.Int64BindVariable(1)}
	_, err = client.Execute(query, bv)
	want = "disallowed due to rule: disallow bindvar 'asdfg' (CallerID: dev)"
	if err == nil || err.Error() != want {
		t.Errorf("Error: %v, want %s", err, want)
	}
	_, err = client.StreamExecute(query, bv)
	want = "disallowed due to rule: disallow bindvar 'asdfg' (CallerID: dev)"
	if err == nil || err.Error() != want {
		t.Errorf("Error: %v, want %s", err, want)
	}

	err = framework.Server.SetQueryRules("endtoend", nil)
	if err != nil {
		t.Error(err)
		return
	}
	_, err = client.Execute(query, bv)
	if err != nil {
		t.Error(err)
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
