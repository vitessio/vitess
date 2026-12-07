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

package vtgate

import (
	"context"
	"fmt"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_flag "vitess.io/vitess/go/internal/flag"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/streamlog"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/discovery"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/logstats"
	_ "vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

func TestSelectNext(t *testing.T) {
	executor, _, _, sbclookup, _ := createExecutorEnv(t)

	query := "select next :n values from user_seq"
	bv := map[string]*querypb.BindVariable{"n": sqltypes.Int64BindVariable(2)}
	wantQueries := []*querypb.BoundQuery{{
		Sql:           query,
		BindVariables: map[string]*querypb.BindVariable{"n": sqltypes.Int64BindVariable(2)},
	}}

	// Autocommit
	session := econtext.NewAutocommitSession(&vtgatepb.Session{})
	_, err := executorExecSession(t.Context(), executor, session, query, bv)
	require.NoError(t, err)

	utils.MustMatch(t, wantQueries, sbclookup.Queries)
	assert.Zero(t, sbclookup.BeginCount.Load())
	assert.Zero(t, sbclookup.ReserveCount.Load())
	sbclookup.Queries = nil

	// Txn
	session = econtext.NewAutocommitSession(&vtgatepb.Session{})
	session.Session.InTransaction = true
	_, err = executorExecSession(t.Context(), executor, session, query, bv)
	require.NoError(t, err)

	utils.MustMatch(t, wantQueries, sbclookup.Queries)
	assert.Zero(t, sbclookup.BeginCount.Load())
	assert.Zero(t, sbclookup.ReserveCount.Load())
	sbclookup.Queries = nil

	// Reserve
	session = econtext.NewAutocommitSession(&vtgatepb.Session{})
	session.Session.InReservedConn = true
	_, err = executorExecSession(t.Context(), executor, session, query, bv)
	require.NoError(t, err)

	utils.MustMatch(t, wantQueries, sbclookup.Queries)
	assert.Zero(t, sbclookup.BeginCount.Load())
	assert.Zero(t, sbclookup.ReserveCount.Load())
	sbclookup.Queries = nil

	// Reserve and Txn
	session = econtext.NewAutocommitSession(&vtgatepb.Session{})
	session.Session.InReservedConn = true
	session.Session.InTransaction = true
	_, err = executorExecSession(t.Context(), executor, session, query, bv)
	require.NoError(t, err)

	utils.MustMatch(t, wantQueries, sbclookup.Queries)
	assert.Zero(t, sbclookup.BeginCount.Load())
	assert.Zero(t, sbclookup.ReserveCount.Load())
}

func TestSelectDBA(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnv(t)

	query := "select * from INFORMATION_SCHEMA.foo"
	_, err := executor.Execute(t.Context(), nil, "TestSelectDBA",
		econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"}),
		query, map[string]*querypb.BindVariable{},
		false)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{Sql: query, BindVariables: map[string]*querypb.BindVariable{}}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	sbc1.Queries = nil
	query = "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES ist WHERE ist.table_schema = 'performance_schema' AND ist.table_name = 'foo'"
	_, err = executor.Execute(t.Context(), nil, "TestSelectDBA",
		econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"}),
		query, map[string]*querypb.BindVariable{},
		false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select count(*) from INFORMATION_SCHEMA.`TABLES` as ist where ist.table_schema = :__vtschemaname /* VARCHAR */ and ist.`table_name` = :ist_table_name /* VARCHAR */",
		BindVariables: map[string]*querypb.BindVariable{
			"__vtschemaname": sqltypes.StringBindVariable("performance_schema"),
			"ist_table_name": sqltypes.StringBindVariable("foo"),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	sbc1.Queries = nil
	query = "select 1 from information_schema.table_constraints where constraint_schema = 'vt_ks' and table_name = 'user'"
	_, err = executor.Execute(t.Context(), nil, "TestSelectDBA",
		econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"}),
		query, map[string]*querypb.BindVariable{},
		false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select 1 from information_schema.table_constraints where `constraint_schema` = :__vtschemaname /* VARCHAR */ and `table_name` = :table_name /* VARCHAR */",
		BindVariables: map[string]*querypb.BindVariable{
			"__vtschemaname": sqltypes.StringBindVariable("vt_ks"),
			"table_name":     sqltypes.StringBindVariable("user"),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	sbc1.Queries = nil
	query = "select 1 from information_schema.table_constraints where constraint_schema = 'vt_ks'"
	_, err = executor.Execute(t.Context(), nil, "TestSelectDBA",
		econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"}),
		query, map[string]*querypb.BindVariable{},
		false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select 1 from information_schema.table_constraints where `constraint_schema` = :__vtschemaname /* VARCHAR */",
		BindVariables: map[string]*querypb.BindVariable{
			"__vtschemaname": sqltypes.StringBindVariable("vt_ks"),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
}

func TestSystemVariablesMySQLBelow80(t *testing.T) {
	executor, sbc1, _, _, _ := createCustomExecutor(t, "{}", "5.7.0")
	executor.config.Normalize = true
	setVarEnabled = true

	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, TargetString: "TestExecutor"})

	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "orig", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "new", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar(""),
			sqltypes.NewVarChar("only_full_group_by"),
		}},
	}})

	_, err := executorExecSession(t.Context(), executor, session, "set @@sql_mode = only_full_group_by", map[string]*querypb.BindVariable{})
	require.NoError(t, err)

	_, err = executorExecSession(t.Context(), executor, session, "select 1 from information_schema.table", map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	require.True(t, session.InReservedConn())

	wantQueries := []*querypb.BoundQuery{
		{Sql: "select @@sql_mode orig, 'only_full_group_by' new"},
		{Sql: "set sql_mode = 'only_full_group_by'", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
		{Sql: "select /*+ SET_VAR(sql_mode = 'only_full_group_by') */ :vtg1 /* INT64 */ from information_schema.`table`", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
	}
	require.Len(t, sbc1.Queries, len(wantQueries))
	utils.MustMatch(t, wantQueries, sbc1.Queries)
}

func TestSystemVariablesWithSetVarDisabled(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnv(t)
	executor.config.Normalize = true
	executor.vConfig.SetVarEnabled = false
	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, TargetString: "TestExecutor"})

	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "orig", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "new", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar(""),
			sqltypes.NewVarChar("only_full_group_by"),
		}},
	}})

	_, err := executorExecSession(t.Context(), executor, session, "set @@sql_mode = only_full_group_by", map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	require.True(t, session.InReservedConn())

	_, err = executorExecSession(t.Context(), executor, session, "select 1 from information_schema.table", map[string]*querypb.BindVariable{})
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{
		{Sql: "select @@sql_mode orig, 'only_full_group_by' new"},
		{Sql: "set sql_mode = 'only_full_group_by'", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
		{Sql: "select :vtg1 /* INT64 */ from information_schema.`table`", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
	}

	utils.MustMatch(t, wantQueries, sbc1.Queries)
}

func TestDeniedSystemVariablesWithSetVarHint(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnv(t)
	executor.vConfig.DeniedSystemVariables = map[string]struct{}{"unique_checks": {}}
	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, TargetString: "TestExecutor"})

	_, err := executorExecSession(t.Context(), executor, session, "select /*+ SET_VAR(unique_checks=0) */ 1 from user", map[string]*querypb.BindVariable{})
	require.Error(t, err)
	assert.Equal(t, "VT12001: unsupported: system setting: unique_checks", err.Error())
	assert.Equal(t, vtrpcpb.Code_UNIMPLEMENTED, vterrors.Code(err))
	assert.Empty(t, sbc1.Queries)
}

func TestSetSystemVariablesTx(t *testing.T) {
	executor, sbc1, _, _, _ := createCustomExecutor(t, "{}", "8.0.1")
	executor.config.Normalize = true

	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, TargetString: "TestExecutor"})

	_, err := executor.Execute(t.Context(), nil, "TestBegin", session, "begin", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	_, err = executor.Execute(t.Context(), nil, "TestSelect", session, "select 1 from information_schema.table", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.NotZero(t, session.ShardSessions)

	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "orig", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "new", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar(""),
			sqltypes.NewVarChar("only_full_group_by"),
		}},
	}})

	_, err = executor.Execute(t.Context(), nil, "TestSetStmt", session, "set @@sql_mode = only_full_group_by", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())

	_, err = executor.Execute(t.Context(), nil, "TestSelect", session, "select 1 from information_schema.table", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	_, err = executor.Execute(t.Context(), nil, "TestCommit", session, "commit", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())

	require.Zero(t, session.ShardSessions)

	wantQueries := []*querypb.BoundQuery{
		{Sql: "select :vtg1 /* INT64 */ from information_schema.`table`", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
		{Sql: "select @@sql_mode orig, 'only_full_group_by' new"},
		{Sql: "select /*+ SET_VAR(sql_mode = 'only_full_group_by') */ :vtg1 /* INT64 */ from information_schema.`table`", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
	}

	utils.MustMatch(t, wantQueries, sbc1.Queries)
}

func TestSetSystemVariables(t *testing.T) {
	executor, _, _, lookup, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, TargetString: KsTestUnsharded, SystemVariables: map[string]string{}})

	// Set @@sql_mode and execute a select statement. We should have SET_VAR in the select statement

	lookup.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "orig", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "new", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar(""),
			sqltypes.NewVarChar("only_full_group_by"),
		}},
	}})
	_, err := executor.Execute(t.Context(), nil, "TestSetStmt", session, "set @@sql_mode = only_full_group_by", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	_, err = executor.Execute(t.Context(), nil, "TestSelect", session, "select 1 from information_schema.table", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())
	wantQueries := []*querypb.BoundQuery{
		{Sql: "select @@sql_mode orig, 'only_full_group_by' new"},
		{Sql: "select /*+ SET_VAR(sql_mode = 'only_full_group_by') */ :vtg1 /* INT64 */ from information_schema.`table`", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
	}
	utils.MustMatch(t, wantQueries, lookup.Queries)
	lookup.Queries = nil

	// Execute a select with a comment that needs a query hint

	_, err = executor.Execute(t.Context(), nil, "TestSelect", session, "select /* comment */ 1 from information_schema.table", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())
	wantQueries = []*querypb.BoundQuery{
		{Sql: "select /*+ SET_VAR(sql_mode = 'only_full_group_by') */ /* comment */ :vtg1 /* INT64 */ from information_schema.`table`", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
	}
	utils.MustMatch(t, wantQueries, lookup.Queries)
	lookup.Queries = nil

	lookup.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "sql_safe_updates", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar("0"),
		}},
	}})
	_, err = executor.Execute(t.Context(), nil, "TestSetStmt", session, "set @@sql_safe_updates = 0", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())
	wantQueries = []*querypb.BoundQuery{
		{Sql: "select 0 from dual where @@sql_safe_updates != 0"},
	}
	utils.MustMatch(t, wantQueries, lookup.Queries)
	lookup.Queries = nil

	_, err = executor.Execute(t.Context(), nil, "TestSetStmt", session, "set @var = @@sql_mode", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())
	require.Nil(t, lookup.Queries)
	require.Equal(t, "only_full_group_by", string(session.UserDefinedVariables["var"].GetValue()))

	lookup.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "max_tmp_tables", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar("4"),
		}},
	}})
	_, err = executor.Execute(t.Context(), nil, "TestSetStmt", session, "set @x = @@sql_mode, @y = @@max_tmp_tables", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())
	wantQueries = []*querypb.BoundQuery{
		{Sql: "select @@max_tmp_tables from dual", BindVariables: map[string]*querypb.BindVariable{"__vtsql_mode": sqltypes.StringBindVariable("only_full_group_by")}},
	}
	utils.MustMatch(t, wantQueries, lookup.Queries)
	require.Equal(t, "only_full_group_by", string(session.UserDefinedVariables["var"].GetValue()))
	require.Equal(t, "only_full_group_by", string(session.UserDefinedVariables["x"].GetValue()))
	require.Equal(t, "4", string(session.UserDefinedVariables["y"].GetValue()))
	lookup.Queries = nil

	// Set system variable that is not supported by SET_VAR
	// We expect the next select to not have any SET_VAR query hint, instead it will use set statements

	lookup.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "max_tmp_tables", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar("1"),
		}},
	}})
	_, err = executor.Execute(t.Context(), nil, "TestSetStmt", session, "set @@max_tmp_tables = 1", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.True(t, session.InReservedConn())

	_, err = executor.Execute(t.Context(), nil, "TestSelect", session, "select 1 from information_schema.table", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	wantQueries = []*querypb.BoundQuery{
		{Sql: "select 1 from dual where @@max_tmp_tables != 1"},
		{Sql: "set max_tmp_tables = '1', sql_mode = 'only_full_group_by', sql_safe_updates = '0'", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
		// we don't need the set_var since we are in a reserved connection, but since the plan is in the cache, we'll use it
		{Sql: "select /*+ SET_VAR(sql_mode = 'only_full_group_by') SET_VAR(sql_safe_updates = '0') */ :vtg1 /* INT64 */ from information_schema.`table`", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
	}

	utils.MustMatch(t, wantQueries, lookup.Queries)
}

// A statement may carry several optimizer hint comments; MySQL honors the first and
// reads the rest as ordinary comments. The session's SET_VAR hint joins the first one
// and the statement goes through instead of failing.
func TestSetVarWithSeveralOptimizerHintComments(t *testing.T) {
	executor, _, _, lookup, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, TargetString: KsTestUnsharded, SystemVariables: map[string]string{"sql_mode": "'only_full_group_by'"}})

	_, err := executor.Execute(t.Context(), nil, "TestSelect", session, "select /*+ MAX_EXECUTION_TIME(100) */ /*+ NO_BKA(t) */ id from main1", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())
	wantQueries := []*querypb.BoundQuery{
		{Sql: "select /*+ MAX_EXECUTION_TIME(100) SET_VAR(sql_mode = 'only_full_group_by') */ /*+ NO_BKA(t) */ id from main1", BindVariables: map[string]*querypb.BindVariable{}},
	}
	utils.MustMatch(t, wantQueries, lookup.Queries)
}

func TestSetSystemVariablesCommentTerminatorFallsBackToReservedConn(t *testing.T) {
	executor, _, _, lookup, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, TargetString: KsTestUnsharded, SystemVariables: map[string]string{}})

	// optimizer_switch is a plain string variable, so the validation select
	// echoes the client-controlled literal back verbatim.
	injected := "x */ group_concat(table_name) from information_schema.tables where 1=1 -- "
	lookup.SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("optimizer_switch", "varchar"),
		injected,
	)})
	_, err := executor.Execute(t.Context(), nil, "TestSetStmt", session, "set @@optimizer_switch = '"+injected+"'", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.True(t, session.InReservedConn())

	_, err = executor.Execute(t.Context(), nil, "TestSelect", session, "select 1 from information_schema.table", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	// The value must reach the tablet only as a quoted literal in a SET
	// statement, never inside a SET_VAR hint where "*/" would end the comment.
	wantQueries := []*querypb.BoundQuery{
		{Sql: "select '" + injected + "' from dual where @@optimizer_switch != '" + injected + "'"},
		{Sql: "set optimizer_switch = '" + injected + "'", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
		{Sql: "select :vtg1 /* INT64 */ from information_schema.`table`", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
	}
	utils.MustMatch(t, wantQueries, lookup.Queries)
}

func TestSetSystemVariablesWithSetVarInvalidSQLMode(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, SystemVariables: map[string]string{}})

	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "orig", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "new", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar("only_full_group_by"),
			sqltypes.NewVarChar(""),
		}},
	}})

	_, err := executor.Execute(t.Context(), nil, "TestSetStmt", session, "set @@sql_mode = ''", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.False(t, session.InReservedConn())

	_, err = executor.Execute(t.Context(), nil, "TestSelect", session, "select age, city from user group by age", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{
		{Sql: "select @@sql_mode orig, '' new"},
		{Sql: "select /*+ SET_VAR(sql_mode = ' ') */ age, city, weight_string(age) from `user` group by age, weight_string(age) order by age asc"},
	}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	_, err = executor.Execute(t.Context(), nil, "TestSelect", session, "select age, city+1 from user group by age", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{
		{Sql: "select @@sql_mode orig, '' new"},
		{Sql: "select /*+ SET_VAR(sql_mode = ' ') */ age, city, weight_string(age) from `user` group by age, weight_string(age) order by age asc"},
		{Sql: "select /*+ SET_VAR(sql_mode = ' ') */ age, city + :vtg1 /* INT64 */, weight_string(age) from `user` group by age, weight_string(age) order by age asc", BindVariables: map[string]*querypb.BindVariable{"vtg1": {Type: sqltypes.Int64, Value: []byte("1")}}},
	}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	require.Equal(t, "''", session.SystemVariables["sql_mode"])
}

func TestSelectVindexFunc(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnv(t)

	query := "select * from hash_index where id = 1"
	session := econtext.NewAutocommitSession(&vtgatepb.Session{})
	_, err := executor.Execute(t.Context(), nil, "TestSelectVindexFunc", session, query, nil, false)
	require.ErrorContains(t, err, "VT09005: no database selected")

	session.TargetString = KsTestSharded
	_, err = executor.Execute(t.Context(), nil, "TestSelectVindexFunc", session, query, nil, false)
	require.NoError(t, err)
}

func TestCreateTableValidTimestamp(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor", SystemVariables: map[string]string{"sql_mode": "ALLOW_INVALID_DATES"}})

	query := "create table aa(t timestamp default 0)"
	_, err := executor.Execute(t.Context(), nil, "TestSelect", session, query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	assert.True(t, session.InReservedConn())

	wantQueries := []*querypb.BoundQuery{
		{Sql: "set sql_mode = ALLOW_INVALID_DATES", BindVariables: map[string]*querypb.BindVariable{}},
		{Sql: "create table aa (\n\tt timestamp default 0\n)", BindVariables: map[string]*querypb.BindVariable{}},
	}

	utils.MustMatch(t, wantQueries, sbc1.Queries)
}

func TestGen4SelectDBA(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	query := "select * from INFORMATION_SCHEMA.TABLE_CONSTRAINTS"
	_, err := executor.Execute(t.Context(), nil, "TestSelectDBA",
		econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"}),
		query, map[string]*querypb.BindVariable{},
		false)
	require.NoError(t, err)
	expected := "select `CONSTRAINT_CATALOG`, `CONSTRAINT_SCHEMA`, `CONSTRAINT_NAME`, TABLE_SCHEMA, `TABLE_NAME`, CONSTRAINT_TYPE, `ENFORCED` from INFORMATION_SCHEMA.TABLE_CONSTRAINTS"
	wantQueries := []*querypb.BoundQuery{{Sql: expected, BindVariables: map[string]*querypb.BindVariable{}}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	sbc1.Queries = nil
	query = "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES ist WHERE ist.table_schema = 'performance_schema' AND ist.table_name = 'foo'"
	_, err = executor.Execute(t.Context(), nil, "TestSelectDBA",
		econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"}),
		query, map[string]*querypb.BindVariable{},
		false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select count(*) from INFORMATION_SCHEMA.`TABLES` as ist where ist.table_schema = :__vtschemaname /* VARCHAR */ and ist.`table_name` = :ist_table_name1 /* VARCHAR */",
		BindVariables: map[string]*querypb.BindVariable{
			"ist_table_schema": sqltypes.StringBindVariable("performance_schema"),
			"__vtschemaname":   sqltypes.StringBindVariable("performance_schema"),
			"ist_table_name":   sqltypes.StringBindVariable("foo"),
			"ist_table_name1":  sqltypes.StringBindVariable("foo"),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	sbc1.Queries = nil
	query = "select 1 from information_schema.table_constraints where constraint_schema = 'vt_ks' and table_name = 'user'"
	_, err = executor.Execute(t.Context(), nil, "TestSelectDBA",
		econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"}),
		query, map[string]*querypb.BindVariable{},
		false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select :vtg1 /* INT64 */ from information_schema.table_constraints where `constraint_schema` = :__vtschemaname /* VARCHAR */ and `table_name` = :table_name1 /* VARCHAR */",
		BindVariables: map[string]*querypb.BindVariable{
			"vtg1":              sqltypes.Int64BindVariable(1),
			"constraint_schema": sqltypes.StringBindVariable("vt_ks"),
			"table_name":        sqltypes.StringBindVariable("user"),
			"__vtschemaname":    sqltypes.StringBindVariable("vt_ks"),
			"table_name1":       sqltypes.StringBindVariable("user"),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	sbc1.Queries = nil
	query = "select 1 from information_schema.table_constraints where constraint_schema = 'vt_ks'"
	_, err = executor.Execute(t.Context(), nil, "TestSelectDBA", econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"}), query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select :vtg1 /* INT64 */ from information_schema.table_constraints where `constraint_schema` = :__vtschemaname /* VARCHAR */",
		BindVariables: map[string]*querypb.BindVariable{
			"vtg1":              sqltypes.Int64BindVariable(1),
			"constraint_schema": sqltypes.StringBindVariable("vt_ks"),
			"__vtschemaname":    sqltypes.StringBindVariable("vt_ks"),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	sbc1.Queries = nil
	query = "select t.table_schema,t.table_name,c.column_name,c.column_type from tables t join columns c on c.table_schema = t.table_schema and c.table_name = t.table_name where t.table_schema = 'TestExecutor' and c.table_schema = 'TestExecutor' order by t.table_schema,t.table_name,c.column_name"
	_, err = executorExecSession(t.Context(), executor,
		econtext.NewSafeSession(&vtgatepb.Session{TargetString: "information_schema"}),
		query, map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select t.table_schema, t.`table_name`, c.`column_name`, c.column_type from information_schema.`tables` as t, information_schema.`columns` as c where t.table_schema = :__vtschemaname /* VARCHAR */ and c.table_schema = :__vtschemaname /* VARCHAR */ and c.table_schema = t.table_schema and c.`table_name` = t.`table_name` order by t.table_schema asc, t.`table_name` asc, c.`column_name` asc",
		BindVariables: map[string]*querypb.BindVariable{
			"t_table_schema":        sqltypes.StringBindVariable("TestExecutor"),
			"__replacevtschemaname": sqltypes.Int64BindVariable(1),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
}

func TestUnsharded(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select id from music_user_map where id = 1", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from music_user_map where id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbclookup.Queries)
}

func TestUnshardedComments(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "/* leading */ select id from music_user_map where id = 1 /* trailing */", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "/* leading */ select id from music_user_map where id = 1 /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbclookup.Queries)

	_, err = executorExec(ctx, executor, session, "update music_user_map set id = 1 /* trailing */", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "/* leading */ select id from music_user_map where id = 1 /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "update music_user_map set id = 1 /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	assertQueries(t, sbclookup, wantQueries)

	sbclookup.Queries = nil
	_, err = executorExec(ctx, executor, session, "delete from music_user_map /* trailing */", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "delete from music_user_map /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	assertQueries(t, sbclookup, wantQueries)

	sbclookup.Queries = nil
	_, err = executorExec(ctx, executor, session, "insert into music_user_map values (1) /* trailing */", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "insert into music_user_map values (1) /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	assertQueries(t, sbclookup, wantQueries)
}

func TestStreamUnsharded(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select id from music_user_map where id = 1"
	result, err := executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantResult := sandboxconn.StreamRowResult
	if !result.Equal(wantResult) {
		diff := cmp.Diff(wantResult, result)
		assert.Failf(t, "result mismatch", "result: %+v, want %+v\ndiff: %s", result, wantResult, diff)
	}
	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", sql, 1)
}

func TestStreamBuffering(t *testing.T) {
	executor, _, _, sbclookup, _ := createExecutorEnv(t)

	// This test is similar to TestStreamUnsharded except that it returns a Result > 10 bytes,
	// such that the splitting of the Result into multiple Result responses gets tested.
	sbclookup.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewVarChar("01234567890123456789"),
		}, {
			sqltypes.NewInt32(2),
			sqltypes.NewVarChar("12345678901234567890"),
		}},
	}})

	var results []*sqltypes.Result
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}

	err := executor.StreamExecute(
		t.Context(),
		nil,
		"TestStreamBuffering",
		econtext.NewSafeSession(session),
		"select id from music_user_map where id = 1",
		nil,
		false,
		func(qr *sqltypes.Result) error {
			results = append(results, qr)
			return nil
		},
	)
	require.NoError(t, err)
	wantResults := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
	}, {
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewVarChar("01234567890123456789"),
		}},
	}, {
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(2),
			sqltypes.NewVarChar("12345678901234567890"),
		}},
	}}
	utils.MustMatch(t, wantResults, results)
}

func TestStreamLimitOffset(t *testing.T) {
	returnRows := map[string][]sqltypes.Row{
		"-20": [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewVarChar("1234"),
			sqltypes.NULL,
		}, {
			sqltypes.NewInt32(4),
			sqltypes.NewVarChar("4567"),
			sqltypes.NULL,
		}},
		"40-60": [][]sqltypes.Value{{
			sqltypes.NewInt32(2),
			sqltypes.NewVarChar("2345"),
			sqltypes.NULL,
		}},
		"80-a0": [][]sqltypes.Value{{
			sqltypes.NewInt32(3),
			sqltypes.NewVarChar("3456"),
			sqltypes.NULL,
		}},
	}

	executor, _ := createExecutorEnvCallback(t, createExecutorConfig(),
		func(shard, ks string, tabletType topodatapb.TabletType, conn *sandboxconn.SandboxConn) {
			if ks == KsTestSharded {
				conn.SetResults([]*sqltypes.Result{{
					Fields: []*querypb.Field{
						{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
						{Name: "textcol", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
						{Name: "weight_string(id)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
					},
					Rows: returnRows[shard],
				}})
			}
		})

	results := make(chan *sqltypes.Result, 10)
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	err := executor.StreamExecute(
		t.Context(),
		nil,
		"TestStreamLimitOffset",
		econtext.NewSafeSession(session),
		"select id, textcol from user order by id limit 2 offset 2",
		nil,
		false,
		func(qr *sqltypes.Result) error {
			results <- qr
			return nil
		},
	)
	close(results)
	require.NoError(t, err)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "textcol", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},

		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(3),
			sqltypes.NewVarChar("3456"),
		}, {
			sqltypes.NewInt32(4),
			sqltypes.NewVarChar("4567"),
		}},
	}
	var gotResults []*sqltypes.Result
	for r := range results {
		gotResults = append(gotResults, r)
	}
	res := gotResults[0]
	for i := 1; i < len(gotResults); i++ {
		res.Rows = append(res.Rows, gotResults[i].Rows...)
	}
	utils.MustMatch(t, wantResult, res, "")
}

func TestSelectLastInsertId(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := &vtgatepb.Session{
		TargetString: "@primary",
		LastInsertId: 52,
	}
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select last_insert_id()"
	result, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "last_insert_id()", Type: sqltypes.Uint64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewUint64(52),
		}},
	}
	require.NoError(t, err)
	utils.MustMatch(t, wantResult, result, "Mismatch")
}

func TestSelectSystemVariables(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := &vtgatepb.Session{
		TargetString: "@primary",
		ReadAfterWrite: &vtgatepb.ReadAfterWrite{
			ReadAfterWriteGtid:    "a fine gtid",
			ReadAfterWriteTimeout: 13,
			SessionTrackGtids:     true,
		},
	}
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select @@autocommit, @@client_found_rows, @@skip_query_plan_cache, @@enable_system_settings, " +
		"@@sql_select_limit, @@transaction_mode, @@workload, @@read_after_write_gtid, " +
		"@@read_after_write_timeout, @@session_track_gtids, @@ddl_strategy, @@migration_context, @@socket, @@query_timeout, " +
		"@@transaction_timeout"

	result, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "@@autocommit", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@client_found_rows", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@skip_query_plan_cache", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@enable_system_settings", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@sql_select_limit", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@transaction_mode", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "@@workload", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "@@read_after_write_gtid", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "@@read_after_write_timeout", Type: sqltypes.Float64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@session_track_gtids", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "@@ddl_strategy", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "@@migration_context", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "@@socket", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "@@query_timeout", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@transaction_timeout", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			// the following are the uninitialised session values
			sqltypes.NewInt64(0),
			sqltypes.NewInt64(0),
			sqltypes.NewInt64(0),
			sqltypes.NewInt64(0),
			sqltypes.NewInt64(0),
			sqltypes.NewVarChar("MULTI"),
			sqltypes.NewVarChar(""),
			// these have been set at the beginning of the test
			sqltypes.NewVarChar("a fine gtid"),
			sqltypes.NewFloat64(13),
			sqltypes.NewVarChar("own_gtid"),
			sqltypes.NewVarChar(""),
			sqltypes.NewVarChar(""),
			sqltypes.NewVarChar(""),
			sqltypes.NewInt64(0),
			sqltypes.NewInt64(0),
		}},
	}
	require.NoError(t, err)
	utils.MustMatch(t, wantResult, result, "Mismatch")
}

func TestSelectInitializedVitessAwareVariable(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	session := &vtgatepb.Session{
		TargetString:         "@primary",
		Autocommit:           true,
		EnableSystemSettings: true,
		QueryTimeout:         75,
	}

	sql := "select @@autocommit, @@enable_system_settings, @@query_timeout"

	result, err := executorExec(ctx, executor, session, sql, nil)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "@@autocommit", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@enable_system_settings", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "@@query_timeout", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(1),
			sqltypes.NewInt64(1),
			sqltypes.NewInt64(75),
		}},
	}
	require.NoError(t, err)
	utils.MustMatch(t, wantResult, result, "Mismatch")
}

func TestSelectUserDefinedVariable(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select @foo"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	result, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "@foo", Type: sqltypes.Null, Charset: collations.CollationBinaryID},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NULL,
		}},
	}
	utils.MustMatch(t, wantResult, result, "Mismatch")

	session = &vtgatepb.Session{UserDefinedVariables: createMap([]string{"foo"}, []any{"bar"})}
	result, err = executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	wantResult = &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "@foo", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar("bar"),
		}},
	}
	utils.MustMatch(t, wantResult, result, "Mismatch")
}

// TestSelectUserDefinedVariableValidation pins that a user-defined variable
// taken from the session is validated the same way as a request bind variable
// before it is sent to a tablet. The session travels over the wire with the
// request, so its variables are as caller-controlled as the request's.
func TestSelectUserDefinedVariableValidation(t *testing.T) {
	malformed := sqltypes.HexNumBindVariable([]byte("1; drop table main1 #"))
	wellFormed := sqltypes.HexNumBindVariable([]byte("0x41"))

	t.Run("malformed referenced variable is rejected before reaching the tablet", func(t *testing.T) {
		executor, _, _, sbclookup, ctx := createExecutorEnv(t)
		session := &vtgatepb.Session{
			TargetString:         "@primary",
			UserDefinedVariables: map[string]*querypb.BindVariable{"x": malformed},
		}
		_, err := executorExec(ctx, executor, session, "select id from main1 where id = @x", nil)
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "@x")
		require.ErrorContains(t, err, "invalid HEXNUM literal")
		assert.Empty(t, sbclookup.Queries)
	})

	t.Run("well-formed referenced variable is sent", func(t *testing.T) {
		executor, _, _, sbclookup, ctx := createExecutorEnv(t)
		session := &vtgatepb.Session{
			TargetString:         "@primary",
			UserDefinedVariables: map[string]*querypb.BindVariable{"x": wellFormed},
		}
		_, err := executorExec(ctx, executor, session, "select id from main1 where id = @x", nil)
		require.NoError(t, err)
		require.Len(t, sbclookup.Queries, 1)
		assert.Equal(t, wellFormed, sbclookup.Queries[0].BindVariables["__vtudvx"])
	})

	t.Run("malformed referenced variable is rejected on the streaming path", func(t *testing.T) {
		executor, _, _, sbclookup, ctx := createExecutorEnv(t)
		session := econtext.NewSafeSession(&vtgatepb.Session{
			TargetString:         "@primary",
			UserDefinedVariables: map[string]*querypb.BindVariable{"x": malformed},
		})
		err := executor.StreamExecute(ctx, nil, "TestExecuteStream", session, "select id from main1 where id = @x", nil, false, func(*sqltypes.Result) error { return nil })
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "@x")
		require.ErrorContains(t, err, "invalid HEXNUM literal")
		assert.Empty(t, sbclookup.Queries)
	})

	t.Run("malformed variable evaluated by vtgate itself is rejected, not panicked on", func(t *testing.T) {
		// select @x never reaches a tablet: vtgate's evalengine decodes the
		// payload, and on the merge base a HEXNUM without its prefix panicked.
		executor, _, _, _, ctx := createExecutorEnv(t)
		session := &vtgatepb.Session{
			TargetString:         "@primary",
			UserDefinedVariables: map[string]*querypb.BindVariable{"x": malformed},
		}
		var err error
		require.NotPanics(t, func() {
			_, err = executorExec(ctx, executor, session, "select @x", nil)
		})
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "@x")
		require.ErrorContains(t, err, "invalid HEXNUM literal")
	})

	t.Run("malformed unreferenced variable does not affect the query", func(t *testing.T) {
		executor, _, _, sbclookup, ctx := createExecutorEnv(t)
		session := &vtgatepb.Session{
			TargetString:         "@primary",
			UserDefinedVariables: map[string]*querypb.BindVariable{"y": malformed},
		}
		_, err := executorExec(ctx, executor, session, "select id from main1 where id = 1", nil)
		require.NoError(t, err)
		require.Len(t, sbclookup.Queries, 1)
	})

	t.Run("malformed variable passed to execute ... using is rejected", func(t *testing.T) {
		executor, _, _, sbclookup, ctx := createExecutorEnv(t)
		session := econtext.NewSafeSession(&vtgatepb.Session{
			TargetString:         "@primary",
			UserDefinedVariables: map[string]*querypb.BindVariable{"x": malformed},
		})
		_, err := executorExecSession(ctx, executor, session, "prepare s from 'select id from main1 where id = ?'", nil)
		require.NoError(t, err)
		require.Empty(t, sbclookup.Queries)
		_, err = executorExecSession(ctx, executor, session, "execute s using @x", nil)
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		require.ErrorContains(t, err, "@x")
		require.ErrorContains(t, err, "invalid HEXNUM literal")
		assert.Empty(t, sbclookup.Queries)
	})
}

// TestSelectTupleWithNonLiteralMembers pins that a tuple vtgate evaluates
// itself is returned rather than panicked on when a member is a value the
// evalengine produces but sqltypes.NewValue has no arm for: a float overflow
// (+Inf is not a SQL literal), a NULL (a nil eval) and a nested tuple.
// evalTuple.ToRawBytes used to rebuild each member with NewValue and panic on
// its error. The members are evalengine output, not caller bytes, and are
// trusted the way the scalar path trusts them.
func TestSelectTupleWithNonLiteralMembers(t *testing.T) {
	testcases := []struct {
		sql  string
		want sqltypes.Value
	}{{
		sql:  "select (1e308*10, 1)",
		want: sqltypes.TestTuple(sqltypes.NewFloat64(math.Inf(1)), sqltypes.NewInt64(1)),
	}, {
		sql:  "select (null, 1)",
		want: sqltypes.TestTuple(sqltypes.NULL, sqltypes.NewInt64(1)),
	}, {
		sql:  "select ((1, 2), 3)",
		want: sqltypes.TestTuple(sqltypes.TestTuple(sqltypes.NewInt64(1), sqltypes.NewInt64(2)), sqltypes.NewInt64(3)),
	}}
	for _, tc := range testcases {
		t.Run(tc.sql, func(t *testing.T) {
			executor, _, _, _, ctx := createExecutorEnv(t)
			session := &vtgatepb.Session{TargetString: "@primary"}

			var result *sqltypes.Result
			var err error
			require.NotPanics(t, func() {
				result, err = executorExec(ctx, executor, session, tc.sql, nil)
			})
			require.NoError(t, err)
			require.Len(t, result.Rows, 1)
			require.Len(t, result.Rows[0], 1)
			assert.Equal(t, tc.want, result.Rows[0][0])
		})
	}
}

func TestFoundRows(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	// run this extra query so we can assert on the number of rows found
	_, err := executorExec(ctx, executor, session, "select 42", map[string]*querypb.BindVariable{})
	require.NoError(t, err)

	sql := "select found_rows()"
	result, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "found_rows()", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(1),
		}},
	}
	require.NoError(t, err)
	utils.MustMatch(t, wantResult, result, "Mismatch")
}

func TestRowCount(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select 42", map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	testRowCount(t, ctx, executor, session, -1)

	_, err = executorExec(ctx, executor, session, "delete from user where id in (42, 24)", map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	testRowCount(t, ctx, executor, session, 2)
}

func testRowCount(t *testing.T, ctx context.Context, executor *Executor, session *vtgatepb.Session, wantRowCount int64) {
	t.Helper()
	result, err := executorExec(ctx, executor, session, "select row_count()", map[string]*querypb.BindVariable{})
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "row_count()", Type: sqltypes.Int64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(wantRowCount),
		}},
	}
	require.NoError(t, err)
	utils.MustMatch(t, wantResult, result, "Mismatch")
}

func TestSelectLastInsertIdInUnion(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := &vtgatepb.Session{
		TargetString: "@primary",
		LastInsertId: 52,
	}

	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(52),
		}},
	}}
	sbc1.SetResults(result1)

	sql := "select last_insert_id() as id union select last_insert_id() as id"
	got, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(52),
		}},
	}
	utils.MustMatch(t, wantResult, got, "mismatch")
}

func TestSelectLastInsertIdInWhere(t *testing.T) {
	executor, _, _, lookup, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select id from music_user_map where id = last_insert_id()"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from music_user_map where id = :__lastInsertId",
		BindVariables: map[string]*querypb.BindVariable{"__lastInsertId": sqltypes.Uint64BindVariable(0)},
	}}

	assert.Equal(t, wantQueries, lookup.Queries)
}

func TestLastInsertIDInVirtualTable(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		}},
	}}
	sbc1.SetResults(result1)
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select * from (select last_insert_id()) as t", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select `last_insert_id()` from (select :__lastInsertId as `last_insert_id()` from dual) as t",
		BindVariables: map[string]*querypb.BindVariable{"__lastInsertId": sqltypes.Uint64BindVariable(0)},
	}}

	assert.Equal(t, wantQueries, sbc1.Queries)
}

func TestLastInsertIDInSubQueryExpression(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := &vtgatepb.Session{
		TargetString: "@primary",
		LastInsertId: 12345,
	}
	rs, err := executorExec(ctx, executor, session, "select (select last_insert_id()) as x", nil)
	require.NoError(t, err)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "x", Type: sqltypes.Uint64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewUint64(12345),
		}},
	}
	utils.MustMatch(t, rs, wantResult, "Mismatch")

	// the query will get rewritten into a simpler query that can be run entirely on the vtgate
	assert.Empty(t, sbc1.Queries)
	assert.Empty(t, sbc2.Queries)
}

func TestSelectDatabase(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	sql := "select database()"
	session := &vtgatepb.Session{
		TargetString: "TestExecutor@primary",
	}

	result, err := executorExec(t.Context(), executor, session, sql, map[string]*querypb.BindVariable{})
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "database()", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar("TestExecutor@primary"),
		}},
	}
	require.NoError(t, err)
	utils.MustMatch(t, wantResult, result, "Mismatch")
}

func TestSelectBindvars(t *testing.T) {
	executor, sbc1, sbc2, lookup, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	lookup.SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("b|a", "varbinary|varbinary"),
		"foo1|1",
	), sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("b|a", "varbinary|varbinary"),
		"foo2|1",
	)})

	sql := "select id from `user` where id = :id"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{
		"id": sqltypes.Int64BindVariable(1),
	})
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from `user` where id = :id",
		BindVariables: map[string]*querypb.BindVariable{"id": sqltypes.Int64BindVariable(1)},
	}}
	utils.MustMatch(t, sbc1.Queries, wantQueries)
	assert.Empty(t, sbc2.Queries)
	sbc1.Queries = nil
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", sql, 1)

	// Test with StringBindVariable
	sql = "select id from `user` where `name` in (:name1, :name2)"
	_, err = executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{
		"name1": sqltypes.StringBindVariable("foo1"),
		"name2": sqltypes.StringBindVariable("foo2"),
	})
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id from `user` where `name` in ::__vals",
		BindVariables: map[string]*querypb.BindVariable{
			"name1":  sqltypes.StringBindVariable("foo1"),
			"name2":  sqltypes.StringBindVariable("foo2"),
			"__vals": sqltypes.TestBindVariable([]any{"foo1", "foo2"}),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	sbc1.Queries = nil
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from `user` where `name` in (:name1, :name2)", 3)

	// Test with BytesBindVariable
	sql = "select id from `user` where `name` in (:name1, :name2)"
	_, err = executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{
		"name1": sqltypes.BytesBindVariable([]byte("foo1")),
		"name2": sqltypes.BytesBindVariable([]byte("foo2")),
	})
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id from `user` where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{
			"__vals": sqltypes.TestBindVariable([]any{[]byte("foo1"), []byte("foo2")}),
			"name1":  sqltypes.BytesBindVariable([]byte("foo1")),
			"name2":  sqltypes.BytesBindVariable([]byte("foo2")),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", sql, 3)

	// Test no match in the lookup vindex
	sbc1.Queries = nil
	lookup.Queries = nil
	lookup.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "user_id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		RowsAffected: 0,
		InsertID:     0,
		Rows:         [][]sqltypes.Value{},
	}})

	sql = "select id from user where name = :name"
	_, err = executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{
		"name": sqltypes.StringBindVariable("nonexistent"),
	})
	require.NoError(t, err)

	// When there are no matching rows in the vindex, vtgate still needs the field info
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id from `user` where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{
			"name": sqltypes.StringBindVariable("nonexistent"),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	vars, err := sqltypes.BuildBindVariable([]any{sqltypes.NewVarChar("nonexistent")})
	require.NoError(t, err)
	wantLookupQueries := []*querypb.BoundQuery{{
		Sql: "select `name`, user_id from name_user_map where `name` in ::name",
		BindVariables: map[string]*querypb.BindVariable{
			"name": vars,
		},
	}}

	utils.MustMatch(t, wantLookupQueries, lookup.Queries)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from `user` where `name` = :name", 2)
}

func TestSelectEqual(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select id from user where id = 1", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from `user` where id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	if sbc2.Queries != nil {
		assert.Failf(t, "sbc2.Queries not nil", "sbc2.Queries: %+v, want nil\n", sbc2.Queries)
	}
	sbc1.Queries = nil

	_, err = executorExec(ctx, executor, session, "select id from user where id = 3", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select id from `user` where id = 3",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)
	if execCount := sbc1.ExecCount.Load(); execCount != 1 {
		assert.Failf(t, "wrong ExecCount", "sbc1.ExecCount: %v, want 1\n", execCount)
	}
	if sbc1.Queries != nil {
		assert.Failf(t, "sbc1.Queries not nil", "sbc1.Queries: %+v, want nil\n", sbc1.Queries)
	}
	sbc2.Queries = nil

	_, err = executorExec(ctx, executor, session, "select id from user where id = '3'", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select id from `user` where id = '3'",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)
	if execCount := sbc1.ExecCount.Load(); execCount != 1 {
		assert.Failf(t, "wrong ExecCount", "sbc1.ExecCount: %v, want 1\n", execCount)
	}
	if sbc1.Queries != nil {
		assert.Failf(t, "sbc1.Queries not nil", "sbc1.Queries: %+v, want nil\n", sbc1.Queries)
	}
	sbc2.Queries = nil

	sbclookup.SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("b|a", "varbinary|varbinary"),
		"foo|1",
	)})
	_, err = executorExec(ctx, executor, session, "select id from user where name = 'foo'", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select id from `user` where `name` = 'foo'",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	vars, err := sqltypes.BuildBindVariable([]any{sqltypes.NewVarChar("foo")})
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select `name`, user_id from name_user_map where `name` in ::name",
		BindVariables: map[string]*querypb.BindVariable{
			"name": vars,
		},
	}}
	utils.MustMatch(t, wantQueries, sbclookup.Queries)
}

func TestSelectINFromOR(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select 1 from user where id = 1 and name = 'apa' or id = 2 and name = 'toto'", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql: "select 1 from `user` where id in ::__vals and (id = 1 or `name` = 'toto') and (`name` = 'apa' or id = 2) and `name` in ('apa', 'toto')",
		BindVariables: map[string]*querypb.BindVariable{
			"__vals": sqltypes.TestBindVariable([]any{int64(1), int64(2)}),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
}

func TestSelectDual(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select @@aa.bb from dual", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select @@`aa.bb` from dual",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
}

func TestSelectComments(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "/* leading */ select id from user where id = 1 /* trailing */", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "/* leading */ select id from `user` where id = 1 /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	if sbc2.Queries != nil {
		assert.Failf(t, "sbc2.Queries not nil", "sbc2.Queries: %+v, want nil\n", sbc2.Queries)
	}
	sbc1.Queries = nil
}

func TestSelectNormalize(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "/* leading */ select id from user where id = 1 /* trailing */", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql: "/* leading */ select id from `user` where id = :id /* INT64 */ /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{
			"id": sqltypes.TestBindVariable(int64(1)),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	if sbc2.Queries != nil {
		assert.Failf(t, "sbc2.Queries not nil", "sbc2.Queries: %+v, want nil\n", sbc2.Queries)
	}
	sbc1.Queries = nil

	// Force the query to go to the "wrong" shard and ensure that normalization still happens
	session.TargetString = "TestExecutor/40-60"
	_, err = executorExec(ctx, executor, session, "/* leading */ select id from user where id = 1 /* trailing */", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "/* leading */ select id from `user` where id = :id /* INT64 */ /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{
			"id": sqltypes.TestBindVariable(int64(1)),
		},
	}}
	require.Empty(t, sbc1.Queries)
	utils.MustMatch(t, wantQueries, sbc2.Queries, "sbc2.Queries")
	sbc2.Queries = nil
}

func TestSelectCaseSensitivity(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select Id from user where iD = 1", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select Id from `user` where iD = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	if sbc2.Queries != nil {
		assert.Failf(t, "sbc2.Queries not nil", "sbc2.Queries: %+v, want nil\n", sbc2.Queries)
	}
	sbc1.Queries = nil
}

func TestStreamSelectEqual(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)

	sql := "select id from user where id = 1"
	result, err := executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantResult := sandboxconn.StreamRowResult
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)
}

func TestSelectKeyRange(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select krcol_unique, krcol from keyrange_table where krcol = 1", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select krcol_unique, krcol from keyrange_table where krcol = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	if sbc2.Queries != nil {
		assert.Failf(t, "sbc2.Queries not nil", "sbc2.Queries: %+v, want nil\n", sbc2.Queries)
	}
	sbc1.Queries = nil
}

func TestSelectKeyRangeUnique(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select krcol_unique, krcol from keyrange_table where krcol_unique = 1", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select krcol_unique, krcol from keyrange_table where krcol_unique = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	if sbc2.Queries != nil {
		assert.Failf(t, "sbc2.Queries not nil", "sbc2.Queries: %+v, want nil\n", sbc2.Queries)
	}
	sbc1.Queries = nil
}

func TestSelectIN(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	// Constant in IN clause is just a number, not a bind variable.
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, "select id from user where id in (1)", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from `user` where id in (1)",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	if sbc2.Queries != nil {
		assert.Failf(t, "sbc2.Queries not nil", "sbc2.Queries: %+v, want nil\n", sbc2.Queries)
	}

	// Constants in IN clause are just numbers, not bind variables.
	// They result in two different queries on two shards.
	sbc1.Queries = nil
	sbc2.Queries = nil
	_, err = executorExec(ctx, executor, session, "select id from user where id in (1, 3)", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id from `user` where id in ::__vals",
		BindVariables: map[string]*querypb.BindVariable{
			"__vals": sqltypes.TestBindVariable([]any{int64(1)}),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id from `user` where id in ::__vals",
		BindVariables: map[string]*querypb.BindVariable{
			"__vals": sqltypes.TestBindVariable([]any{int64(3)}),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)

	// In is a bind variable list, that will end up on two shards.
	// This is using []any for the bind variable list.
	sbc1.Queries = nil
	sbc2.Queries = nil
	_, err = executorExec(ctx, executor, session, "select id from user where id in ::vals", map[string]*querypb.BindVariable{
		"vals": sqltypes.TestBindVariable([]any{int64(1), int64(3)}),
	})
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id from `user` where id in ::__vals",
		BindVariables: map[string]*querypb.BindVariable{
			"__vals": sqltypes.TestBindVariable([]any{int64(1)}),
			"vals":   sqltypes.TestBindVariable([]any{int64(1), int64(3)}),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id from `user` where id in ::__vals",
		BindVariables: map[string]*querypb.BindVariable{
			"__vals": sqltypes.TestBindVariable([]any{int64(3)}),
			"vals":   sqltypes.TestBindVariable([]any{int64(1), int64(3)}),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)

	// Convert a non-list bind variable.
	sbc1.Queries = nil
	sbc2.Queries = nil
	sbclookup.SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("b|a", "varbinary|varbinary"),
		"foo|1",
	)})
	_, err = executorExec(ctx, executor, session, "select id from user where name = 'foo'", nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select id from `user` where `name` = 'foo'",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	vars, err := sqltypes.BuildBindVariable([]any{sqltypes.NewVarChar("foo")})
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select `name`, user_id from name_user_map where `name` in ::name",
		BindVariables: map[string]*querypb.BindVariable{
			"name": vars,
		},
	}}
	utils.MustMatch(t, wantQueries, sbclookup.Queries)
}

func TestStreamSelectIN(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	sql := "select id from user where id in (1)"
	result, err := executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantResult := sandboxconn.StreamRowResult
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)

	sql = "select id from user where id in (1, 3)"
	result, err = executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantResult = &sqltypes.Result{
		Fields: sandboxconn.StreamRowResult.Fields,
		Rows: [][]sqltypes.Value{
			sandboxconn.StreamRowResult.Rows[0],
			sandboxconn.StreamRowResult.Rows[0],
		},
		RowsAffected: 0,
	}
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)

	sql = "select id from user where name = 'foo'"
	result, err = executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantResult = sandboxconn.StreamRowResult
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)

	vars, err := sqltypes.BuildBindVariable([]any{sqltypes.NewVarChar("foo")})
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql: "select `name`, user_id from name_user_map where `name` in ::name",
		BindVariables: map[string]*querypb.BindVariable{
			"name": vars,
		},
	}}
	utils.MustMatch(t, wantQueries, sbclookup.Queries)
}

// TestSelectListArg tests list arg filter with select query
func TestSelectListArg(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}

	tupleBV := &querypb.BindVariable{
		Type:   querypb.Type_TUPLE,
		Values: []*querypb.Value{sqltypes.ValueToProto(sqltypes.TestTuple(sqltypes.NewInt64(1), sqltypes.NewVarChar("a")))},
	}
	bvMap := map[string]*querypb.BindVariable{"vals": tupleBV}
	_, err := executorExec(ctx, executor, session, "select id from user where (id, col) in ::vals", bvMap)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from `user` where (id, col) in ::vals",
		BindVariables: bvMap,
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	assert.Nil(t, sbc2.Queries, "sbc2.Queries: %+v, want nil", sbc2.Queries)

	sbc1.Queries = nil
	// get c0-e0 sandbox connection.
	tbh, err := executor.scatterConn.gateway.hc.GetTabletHealthByAlias(&topodatapb.TabletAlias{
		Cell: "aa",
		Uid:  7,
	})
	require.NoError(t, err)
	sbc := tbh.Conn.(*sandboxconn.SandboxConn)
	sbc.Queries = nil

	_, err = executorExec(ctx, executor, session, "select id from multicol_tbl where (cola, colb) in ::vals", bvMap)
	require.NoError(t, err)

	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select id from multicol_tbl where (cola, colb) in ::vals",
		BindVariables: bvMap,
	}}
	utils.MustMatch(t, wantQueries, sbc.Queries)
	assert.Nil(t, sbc1.Queries, "sbc1.Queries: %+v, want nil", sbc2.Queries)
	assert.Nil(t, sbc2.Queries, "sbc2.Queries: %+v, want nil", sbc2.Queries)

	tupleBV.Values[0] = sqltypes.ValueToProto(sqltypes.TestTuple(sqltypes.NewInt64(1), sqltypes.NewInt64(42), sqltypes.NewVarChar("a")))
	sbc.Queries = nil
	_, err = executorExec(ctx, executor, session, "select id from multicol_tbl where (cola, colx, colb) in ::vals", bvMap)
	require.NoError(t, err)

	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select id from multicol_tbl where (cola, colx, colb) in ::vals",
		BindVariables: bvMap,
	}}
	utils.MustMatch(t, wantQueries, sbc.Queries)
	assert.Nil(t, sbc1.Queries, "sbc1.Queries: %+v, want nil", sbc2.Queries)
	assert.Nil(t, sbc2.Queries, "sbc2.Queries: %+v, want nil", sbc2.Queries)

	tupleBV.Values[0] = sqltypes.ValueToProto(sqltypes.TestTuple(sqltypes.NewVarChar("a"), sqltypes.NewInt64(42), sqltypes.NewInt64(1)))
	sbc.Queries = nil
	_, err = executorExec(ctx, executor, session, "select id from multicol_tbl where (colb, colx, cola) in ::vals", bvMap)
	require.NoError(t, err)

	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select id from multicol_tbl where (colb, colx, cola) in ::vals",
		BindVariables: bvMap,
	}}
	utils.MustMatch(t, wantQueries, sbc.Queries)
	assert.Nil(t, sbc1.Queries, "sbc1.Queries: %+v, want nil", sbc2.Queries)
	assert.Nil(t, sbc2.Queries, "sbc2.Queries: %+v, want nil", sbc2.Queries)
}

func createExecutor(ctx context.Context, serv *sandboxTopo, cell string, resolver *Resolver) *Executor {
	queryLogger := streamlog.New[*logstats.LogStats]("VTGate", queryLogBufferSize)
	plans := DefaultPlanCache()
	ex := NewExecutor(ctx, vtenv.NewTestEnv(), serv, cell, resolver, createExecutorConfig(), false, plans, nil, querypb.ExecuteOptions_Gen4, NewDynamicViperConfig())
	ex.SetQueryLogger(queryLogger)
	return ex
}

func TestSelectScatter(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select id from `user`"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, sql, nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from `user`",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", sql, 8)
}

func TestSelectScatterPartial(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}

	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	// Fail 1 of N without the directive fails the whole operation
	conns[2].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	results, err := executorExec(ctx, executor, session, "select id from `user`", nil)
	wantErr := "TestExecutor.40-60.primary"
	require.ErrorContainsf(t, err, wantErr, "want error %v, got %v", wantErr, err)
	if vterrors.Code(err) != vtrpcpb.Code_RESOURCE_EXHAUSTED {
		assert.Failf(t, "wrong error code", "want error code Code_RESOURCE_EXHAUSTED, but got %v", vterrors.Code(err))
	}
	if results != nil {
		assert.Failf(t, "results not nil", "want nil results, got %v", results)
	}
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from `user`", 8)

	// Fail 1 of N with the directive succeeds with 7 rows
	results, err = executorExec(ctx, executor, session, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user", nil)
	require.NoError(t, err)
	if results == nil || len(results.Rows) != 7 {
		assert.Failf(t, "wrong number of results", "want 7 results, got %v", results)
	}
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from `user`", 8)

	// When all shards fail, the execution should also fail
	conns[0].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[1].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[3].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[4].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[5].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[6].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[7].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000

	_, err = executorExec(ctx, executor, session, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user", nil)
	require.Error(t, err)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from `user`", 8)

	_, err = executorExec(ctx, executor, session, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user order by id", nil)
	require.Error(t, err)
}

func TestSelectScatterPartialOLAP(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}

	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	// Fail 1 of N without the directive fails the whole operation
	conns[2].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	results, err := executorStream(ctx, executor, "select id from `user`")
	require.EqualError(t, err, "target: TestExecutor.40-60.primary: RESOURCE_EXHAUSTED error")
	assert.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err))
	assert.Nil(t, results)
	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select id from `user`", 8)

	// Fail 1 of N with the directive succeeds with 7 rows
	results, err = executorStream(ctx, executor, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user")
	require.NoError(t, err)
	assert.Len(t, results.Rows, 7)
	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from `user`", 8)

	// If all shards fail, the operation should also fail
	conns[0].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[1].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[3].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[4].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[5].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[6].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000
	conns[7].MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1000

	_, err = executorStream(ctx, executor, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user")
	require.Error(t, err)
	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from `user`", 8)

	_, err = executorStream(ctx, executor, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user order by id")
	require.Error(t, err)
}

func TestSelectScatterPartialOLAP2(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}

	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	// Fail 1 of N without the directive fails the whole operation
	tablet0 := conns[2].Tablet()
	ths := hc.GetHealthyTabletStats(&querypb.Target{
		Keyspace:   tablet0.GetKeyspace(),
		Shard:      tablet0.GetShard(),
		TabletType: tablet0.GetType(),
	})
	sbc0Th := ths[0]
	sbc0Th.Serving = false

	results, err := executorStream(ctx, executor, "select id from `user`")
	require.Error(t, err)
	target := &querypb.Target{
		Keyspace:   "TestExecutor",
		Shard:      "40-60",
		TabletType: topodatapb.TabletType_PRIMARY,
	}
	assert.Contains(t, err.Error(), fmt.Sprintf(`no healthy tablet available for '%s'`, target.String()))
	assert.Equal(t, vtrpcpb.Code_UNAVAILABLE, vterrors.Code(err))
	assert.Nil(t, results)
	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select id from `user`", 8)

	// Fail 1 of N with the directive succeeds with 7 rows
	results, err = executorStream(ctx, executor, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user")
	require.NoError(t, err)
	assert.Len(t, results.Rows, 7)
	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from `user`", 8)

	// order by
	results, err = executorStream(ctx, executor, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user order by id")
	require.NoError(t, err)
	assert.Len(t, results.Rows, 7)
	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from `user` order by id asc", 8)

	// order by and limit
	results, err = executorStream(ctx, executor, "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from user order by id limit 5")
	require.NoError(t, err)
	assert.Len(t, results.Rows, 5)
	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select /*vt+ SCATTER_ERRORS_AS_WARNINGS=1 */ id from `user` order by id asc limit 5", 8)
}

func TestStreamSelectScatter(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	for _, shard := range shards {
		_ = hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	sql := "select id from `user`"
	result, err := executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantResult := &sqltypes.Result{
		Fields: sandboxconn.SingleRowResult.Fields,
		Rows: [][]sqltypes.Value{
			sandboxconn.StreamRowResult.Rows[0],
			sandboxconn.StreamRowResult.Rows[0],
			sandboxconn.StreamRowResult.Rows[0],
			sandboxconn.StreamRowResult.Rows[0],
			sandboxconn.StreamRowResult.Rows[0],
			sandboxconn.StreamRowResult.Rows[0],
			sandboxconn.StreamRowResult.Rows[0],
			sandboxconn.StreamRowResult.Rows[0],
		},
	}
	utils.MustMatch(t, wantResult, result)
}

// TestSelectScatterOrderBy will run an ORDER BY query that will scatter out to 8 shards and return the 8 rows (one per shard) sorted.
func TestSelectScatterOrderBy(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "col2", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "weight_string(col2)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(1),
				// i%4 ensures that there are duplicates across shards.
				// This will allow us to test that cross-shard ordering
				// still works correctly.
				sqltypes.NewInt32(int32(i % 4)),
				sqltypes.NULL,
			}},
		}})
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	query := "select col1, col2 from user order by col2 desc"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	gotResult, err := executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select col1, col2, weight_string(col2) from `user` order by `user`.col2 desc",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col2", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
	}
	for i := range 4 {
		// There should be a duplicate for each row returned.
		for range 2 {
			row := []sqltypes.Value{
				sqltypes.NewInt32(1),
				sqltypes.NewInt32(int32(3 - i)),
			}
			wantResult.Rows = append(wantResult.Rows, row)
		}
	}
	utils.MustMatch(t, wantResult, gotResult)
}

// TestSelectScatterOrderByVarChar will run an ORDER BY query that will scatter out to 8 shards and return the 8 rows (one per shard) sorted.
func TestSelectScatterOrderByVarChar(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "textcol", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
				{Name: "weight_string(textcol)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(1),
				// i%4 ensures that there are duplicates across shards.
				// This will allow us to test that cross-shard ordering
				// still works correctly.
				sqltypes.NewVarChar(strconv.Itoa(i % 4)),
				sqltypes.NewVarBinary(strconv.Itoa(i % 4)),
			}},
		}})
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	query := "select col1, textcol from user order by textcol desc"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	gotResult, err := executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select col1, textcol, weight_string(textcol) from `user` order by `user`.textcol desc",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "textcol", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
		InsertID: 0,
	}
	for i := range 4 {
		// There should be a duplicate for each row returned.
		for range 2 {
			row := []sqltypes.Value{
				sqltypes.NewInt32(1),
				sqltypes.NewVarChar(strconv.Itoa(3 - i)),
			}
			wantResult.Rows = append(wantResult.Rows, row)
		}
	}
	utils.MustMatch(t, wantResult, gotResult)
}

func TestStreamSelectScatterOrderBy(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "weight_string(col)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(1),
				sqltypes.NewInt32(int32(i % 4)),
				sqltypes.NULL,
			}},
		}})
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	query := "select id, col from user order by col desc"
	gotResult, err := executorStream(ctx, executor, query)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id, col, weight_string(col) from `user` order by `user`.col desc",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}
	for i := range 4 {
		row := []sqltypes.Value{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(int32(3 - i)),
		}
		wantResult.Rows = append(wantResult.Rows, row, row)
	}
	utils.MustMatch(t, wantResult, gotResult)
}

func TestStreamSelectScatterOrderByVarChar(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "textcol", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
				{Name: "weight_string(textcol)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(1),
				sqltypes.NewVarChar(strconv.Itoa(i % 4)),
				sqltypes.NewVarBinary(strconv.Itoa(i % 4)),
			}},
		}})
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	query := "select id, textcol from user order by textcol desc"
	gotResult, err := executorStream(ctx, executor, query)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id, textcol, weight_string(textcol) from `user` order by `user`.textcol desc",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "textcol", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
		},
	}
	for i := range 4 {
		row := []sqltypes.Value{
			sqltypes.NewInt32(1),
			sqltypes.NewVarChar(strconv.Itoa(3 - i)),
		}
		wantResult.Rows = append(wantResult.Rows, row, row)
	}
	utils.MustMatch(t, wantResult, gotResult)
}

// TestSelectScatterAggregate will run an aggregate query that will scatter out to 8 shards and return 4 aggregated rows.
func TestSelectScatterAggregate(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "sum(foo)", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "weight_string(col)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(int32(i % 4)),
				sqltypes.NewInt32(int32(i)),
				sqltypes.NULL,
			}},
		}})
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	query := "select col, sum(foo) from user group by col"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	gotResult, err := executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select col, sum(foo), weight_string(col) from `user` group by col, weight_string(col) order by col asc",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "sum(foo)", Type: sqltypes.Decimal, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
	}
	for i := range 4 {
		row := []sqltypes.Value{
			sqltypes.NewInt32(int32(i)),
			sqltypes.NewDecimal(strconv.Itoa(i*2 + 4)),
		}
		wantResult.Rows = append(wantResult.Rows, row)
	}
	utils.MustMatch(t, wantResult, gotResult)
}

func TestStreamSelectScatterAggregate(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "sum(foo)", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "weight_string(col)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(int32(i % 4)),
				sqltypes.NewInt32(int32(i)),
				sqltypes.NULL,
			}},
		}})
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	query := "select col, sum(foo) from user group by col"
	gotResult, err := executorStream(ctx, executor, query)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select col, sum(foo), weight_string(col) from `user` group by col, weight_string(col) order by col asc",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "sum(foo)", Type: sqltypes.Decimal, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}
	for i := range 4 {
		row := []sqltypes.Value{
			sqltypes.NewInt32(int32(i)),
			sqltypes.NewDecimal(strconv.Itoa(i*2 + 4)),
		}
		wantResult.Rows = append(wantResult.Rows, row)
	}
	utils.MustMatch(t, wantResult, gotResult)
}

// TestSelectScatterLimit will run a limit query (ordered for consistency) against
// a scatter route and verify that the limit primitive works as intended.
func TestSelectScatterLimit(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "col2", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "weight_string(col2)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(1),
				sqltypes.NewInt32(int32(i % 4)),
				sqltypes.NULL,
			}},
		}})
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	query := "select col1, col2 from user order by col2 desc limit 3"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	gotResult, err := executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select col1, col2, weight_string(col2) from `user` order by `user`.col2 desc limit 3",
		BindVariables: map[string]*querypb.BindVariable{"__upper_limit": sqltypes.Int64BindVariable(3)},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col2", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
	}
	wantResult.Rows = append(wantResult.Rows,
		[]sqltypes.Value{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		},
		[]sqltypes.Value{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		},
		[]sqltypes.Value{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(2),
		})

	utils.MustMatch(t, wantResult, gotResult)
}

// TestStreamSelectScatterLimit will run a streaming limit query (ordered for consistency) against
// a scatter route and verify that the limit primitive works as intended.
func TestStreamSelectScatterLimit(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "col2", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "weight_string(col2)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(1),
				sqltypes.NewInt32(int32(i % 4)),
				sqltypes.NULL,
			}},
		}})
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	query := "select col1, col2 from user order by col2 desc limit 3"
	gotResult, err := executorStream(ctx, executor, query)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select col1, col2, weight_string(col2) from `user` order by `user`.col2 desc limit 3",
		BindVariables: map[string]*querypb.BindVariable{"__upper_limit": sqltypes.Int64BindVariable(3)},
	}}
	for _, conn := range conns {
		utils.MustMatch(t, wantQueries, conn.Queries)
	}

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col2", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}
	wantResult.Rows = append(wantResult.Rows,
		[]sqltypes.Value{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		},
		[]sqltypes.Value{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		},
		[]sqltypes.Value{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(2),
		})

	utils.MustMatch(t, wantResult, gotResult)
}

// TODO(sougou): stream and non-stream testing are very similar.
// Could reuse code,
func TestSimpleJoin(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select u1.id, u2.id from user u1 join user u2 where u1.id = 1 and u2.id = 3"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	result, err := executorExec(ctx, executor, session, sql, nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id from `user` as u1 where u1.id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select u2.id from `user` as u2 where u2.id = 3",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			sandboxconn.SingleRowResult.Fields[0],
			sandboxconn.SingleRowResult.Fields[0],
		},
		Rows: [][]sqltypes.Value{
			{
				sandboxconn.SingleRowResult.Rows[0][0],
				sandboxconn.SingleRowResult.Rows[0][0],
			},
		},
	}
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)

	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select u1.id, u2.id from `user` as u1 join `user` as u2 where u1.id = 1 and u2.id = 3", 2)
}

func TestJoinComments(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select u1.id, u2.id from user u1 join user u2 where u1.id = 1 and u2.id = 3 /* trailing */"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, sql, nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id from `user` as u1 where u1.id = 1 /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select u2.id from `user` as u2 where u2.id = 3 /* trailing */",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)

	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select u1.id, u2.id from `user` as u1 join `user` as u2 where u1.id = 1 and u2.id = 3 /* trailing */", 2)
}

func TestSimpleJoinStream(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select u1.id, u2.id from user u1 join user u2 where u1.id = 1 and u2.id = 3"
	result, err := executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id from `user` as u1 where u1.id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select u2.id from `user` as u2 where u2.id = 3",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			sandboxconn.SingleRowResult.Fields[0],
			sandboxconn.SingleRowResult.Fields[0],
		},
		Rows: [][]sqltypes.Value{
			{
				sandboxconn.SingleRowResult.Rows[0][0],
				sandboxconn.SingleRowResult.Rows[0][0],
			},
		},
		RowsAffected: 0,
	}
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)

	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select u1.id, u2.id from `user` as u1 join `user` as u2 where u1.id = 1 and u2.id = 3", 2)
}

func TestVarJoin(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		}},
	}}
	sbc1.SetResults(result1)
	sql := "select u1.id, u2.id from user u1 join user u2 on u2.id = u1.col where u1.id = 1"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, sql, nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id, u1.col from `user` as u1 where u1.id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	// We have to use string representation because bindvars type is too complex.
	want := []*querypb.BoundQuery{{
		Sql:           "select u2.id from `user` as u2 where u2.id = :u1_col",
		BindVariables: map[string]*querypb.BindVariable{"u1_col": sqltypes.Int32BindVariable(3)},
	}}
	utils.MustMatch(t, want, sbc2.Queries)

	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select u1.id, u2.id from `user` as u1 join `user` as u2 on u2.id = u1.col where u1.id = 1", 2)
}

func TestVarJoinStream(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		}},
	}}
	sbc1.SetResults(result1)
	sql := "select u1.id, u2.id from user u1 join user u2 on u2.id = u1.col where u1.id = 1"
	_, err := executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id, u1.col from `user` as u1 where u1.id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	// We have to use string representation because bindvars type is too complex.
	want := []*querypb.BoundQuery{{
		Sql:           "select u2.id from `user` as u2 where u2.id = :u1_col",
		BindVariables: map[string]*querypb.BindVariable{"u1_col": sqltypes.Int32BindVariable(3)},
	}}
	utils.MustMatch(t, want, sbc2.Queries)

	testQueryLog(t, executor, logChan, "TestExecuteStream", "SELECT", "select u1.id, u2.id from `user` as u1 join `user` as u2 on u2.id = u1.col where u1.id = 1", 2)
}

func TestLeftJoin(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)
	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		}},
	}}
	emptyResult := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}}
	sbc1.SetResults(result1)
	sbc2.SetResults(emptyResult)
	sql := "select u1.id, u2.id from user u1 left join user u2 on u2.id = u1.col where u1.id = 1"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	result, err := executorExec(ctx, executor, session, sql, nil)
	require.NoError(t, err)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			sandboxconn.SingleRowResult.Fields[0],
			sandboxconn.SingleRowResult.Fields[0],
		},
		Rows: [][]sqltypes.Value{
			{
				sandboxconn.SingleRowResult.Rows[0][0],
				{},
			},
		},
	}
	assert.True(t, result.Equal(wantResult), "result: \n%+v, want \n%+v", result, wantResult)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select u1.id, u2.id from `user` as u1 left join `user` as u2 on u2.id = u1.col where u1.id = 1", 2)
}

func TestLeftJoinStream(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		}},
	}}
	emptyResult := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}}
	sbc1.SetResults(result1)
	sbc2.SetResults(emptyResult)
	result, err := executorStream(ctx, executor, "select u1.id, u2.id from user u1 left join user u2 on u2.id = u1.col where u1.id = 1")
	require.NoError(t, err)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			sandboxconn.SingleRowResult.Fields[0],
			sandboxconn.SingleRowResult.Fields[0],
		},
		Rows: [][]sqltypes.Value{
			{
				sandboxconn.SingleRowResult.Rows[0][0],
				{},
			},
		},
		RowsAffected: 0,
	}
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)
}

func TestEmptyJoin(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnv(t)
	// Empty result requires a field query for the second part of join,
	// which is sent to shard 0.
	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}, {
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}})
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	result, err := executorExec(ctx, executor, session, "select u1.id, u2.id from user u1 join user u2 on u2.id = u1.col where u1.id = 1", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id, u1.col from `user` as u1 where u1.id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql: "select u2.id from `user` as u2 where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{
			"u1_col": sqltypes.Int32BindVariable(0),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)
}

func TestEmptyJoinStream(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnv(t)
	// Empty result requires a field query for the second part of join,
	// which is sent to shard 0.
	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}, {
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}})
	result, err := executorStream(ctx, executor, "select u1.id, u2.id from user u1 join user u2 on u2.id = u1.col where u1.id = 1")
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id, u1.col from `user` as u1 where u1.id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql: "select u2.id from `user` as u2 where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{
			"u1_col": sqltypes.Int32BindVariable(0),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)
}

func TestEmptyJoinRecursive(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnv(t)
	// Make sure it also works recursively.
	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}, {
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}, {
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}})
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	result, err := executorExec(ctx, executor, session, "select u1.id, u2.id, u3.id from user u1 join (user u2 join user u3 on u3.id = u2.col) where u1.id = 1", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id from `user` as u1 where u1.id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "select u2.id, u2.col from `user` as u2 where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql: "select u3.id from `user` as u3 where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{
			"u2_col": sqltypes.NullBindVariable,
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)
}

func TestEmptyJoinRecursiveStream(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnv(t)
	// Make sure it also works recursively.
	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}, {
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}, {
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}})
	result, err := executorStream(ctx, executor, "select u1.id, u2.id, u3.id from user u1 join (user u2 join user u3 on u3.id = u2.col) where u1.id = 1")
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select u1.id from `user` as u1 where u1.id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "select u2.id, u2.col from `user` as u2 where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql: "select u3.id from `user` as u3 where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{
			"u2_col": sqltypes.NullBindVariable,
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}
	assert.True(t, result.Equal(wantResult), "result: %+v, want %+v", result, wantResult)
}

func TestCrossShardDerivedTable(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id1", Type: sqltypes.Int32},
			{Name: "col", Type: sqltypes.Int32},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		}},
	}}
	sbc1.SetResults(result1)
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	result, err := executorExec(ctx, executor, session, "select id1 from (select u1.id id1, u2.id from user u1 join user u2 on u2.id = u1.col where u1.id = 1) as t", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select t.id1, t.`u1.col` from (select u1.id as id1, u1.col as `u1.col` from `user` as u1 where u1.id = 1) as t",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select 1 from (select u2.id from `user` as u2 where u2.id = :u1_col) as t",
		BindVariables: map[string]*querypb.BindVariable{"u1_col": sqltypes.Int32BindVariable(3)},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)

	wantResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields("id1", "int32"), "1")
	assert.Equal(t, wantResult, result)
}

func TestSubQueryAndQueryWithLimit(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnv(t)
	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		}},
	}}
	result2 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(111),
			sqltypes.NewInt32(333),
		}},
	}}
	sbc1.SetResults(result1)
	sbc2.SetResults(result2)

	exec(executor, econtext.NewSafeSession(&vtgatepb.Session{
		TargetString: "@primary",
	}), "select id1, id2 from t1 where id1 >= ( select id1 from t1 order by id1 asc limit 1) limit 100")
	require.Len(t, sbc1.Queries, 2)
	require.Len(t, sbc2.Queries, 2)

	// sub query is evaluated first, and sees a limit of 1
	assert.Equal(t, sqltypes.Int64BindVariable(1), sbc1.Queries[0].BindVariables["__upper_limit"])
	assert.Equal(t, sqltypes.Int64BindVariable(1), sbc2.Queries[0].BindVariables["__upper_limit"])

	// outer limit is only applied to the outer query
	assert.Equal(t, sqltypes.Int64BindVariable(100), sbc1.Queries[1].BindVariables["__upper_limit"])
	assert.Equal(t, sqltypes.Int64BindVariable(100), sbc2.Queries[1].BindVariables["__upper_limit"])
}

func TestSelectUsingMultiEqualOnLookupColumn(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, _ := createExecutorEnv(t)

	// No results on shard `-20` (`sbc1`), but some lookup results on shard `40-60` (`sbc2`)
	sbclookup.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "lu_col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "keyspace_id", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(2),
			sqltypes.MakeTrusted(sqltypes.VarBinary, []byte("\x45")),
		}},
	}})

	sbc1.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "nv_lu_col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "other", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID},
		},
		Rows: [][]sqltypes.Value{},
	}})

	sbc2.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "nv_lu_col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "other", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(2),
			sqltypes.NewVarChar("baz"),
		}},
	}})

	result, err := exec(executor, econtext.NewSafeSession(&vtgatepb.Session{
		TargetString: KsTestSharded,
	}), "select nv_lu_col, other from t2_lookup WHERE (nv_lu_col = 1 AND other = 'bar') OR (nv_lu_col = 2 AND other = 'baz') OR (nv_lu_col = 3 AND other = 'qux') OR (nv_lu_col = 4 AND other = 'brz') OR (nv_lu_col = 5 AND other = 'brz')")

	require.NoError(t, err)

	require.Empty(t, sbc1.Queries)
	require.Len(t, sbc2.Queries, 1)

	require.Equal(t, []*querypb.BoundQuery{{
		Sql:           "select nv_lu_col, other from t2_lookup where nv_lu_col = 1 and other = 'bar' or nv_lu_col = 2 and other = 'baz' or nv_lu_col = 3 and other = 'qux' or nv_lu_col = 4 and other = 'brz' or nv_lu_col = 5 and other = 'brz'",
		BindVariables: map[string]*querypb.BindVariable{},
	}}, sbc2.Queries)

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "nv_lu_col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "other", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(2),
			sqltypes.NewVarChar("baz"),
		}},
	}
	require.Equal(t, wantResult, result)
}

func TestCrossShardSubqueryStream(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
			sqltypes.NewInt32(3),
		}},
	}}
	sbc1.SetResults(result1)
	result, err := executorStream(ctx, executor, "select id1 from (select u1.id id1, u2.id from user u1 join user u2 on u2.id = u1.col where u1.id = 1) as t")
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select t.id1, t.`u1.col` from (select u1.id as id1, u1.col as `u1.col` from `user` as u1 where u1.id = 1) as t",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantQueries = []*querypb.BoundQuery{{
		Sql:           "select 1 from (select u2.id from `user` as u2 where u2.id = :u1_col) as t",
		BindVariables: map[string]*querypb.BindVariable{"u1_col": sqltypes.Int32BindVariable(3)},
	}}
	utils.MustMatch(t, wantQueries, sbc2.Queries)

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "id1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),
		}},
	}
	assert.Equal(t, wantResult, result)
}

func TestCrossShardDerivedTableGetFields(t *testing.T) {
	executor, sbc1, _, sbclookup, ctx := createExecutorEnv(t)
	sbclookup.SetResults([]*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}})
	result1 := []*sqltypes.Result{{
		Fields: []*querypb.Field{
			{Name: "id1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}}
	sbc1.SetResults(result1)
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	result, err := executorExec(ctx, executor, session, "select main1.col, t.id1 from main1 join (select u1.id id1, u2.id from user u1 join user u2 on u2.id = u1.col where u1.id = 1) as t", nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select t.id1, t.`u1.col` from (select u1.id as id1, u1.col as `u1.col` from `user` as u1 where 1 != 1) as t where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql: "select 1 from (select u2.id from `user` as u2 where 1 != 1) as t where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{
			"u1_col": sqltypes.NullBindVariable,
		},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)

	wantResult := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "col", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "id1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		},
	}
	assert.Equal(t, wantResult, result)
}

func TestSelectBindvarswithPrepare(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select id from `user` where id = ?"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, paramsCount, err := executorPrepare(ctx, executor, session, sql)
	require.NoError(t, err)
	assert.EqualValues(t, 1, paramsCount)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from `user` where 1 != 1",
		BindVariables: map[string]*querypb.BindVariable{"v1": sqltypes.NullBindVariable},
	}}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	assert.Empty(t, sbc2.Queries)
}

func TestPrepareWithCTE(t *testing.T) {
	testcases := []struct {
		name        string
		sql         string
		paramsCount uint16
	}{{
		name:        "recursive cte select",
		sql:         "with recursive rec as (select id from main1 where id = ? union all select id + 1 from rec where id < ?) select id from rec",
		paramsCount: 2,
	}, {
		name:        "cte update",
		sql:         "with cte as (select id from main1 where id = ?) update simple set name = ? where id in (select id from cte)",
		paramsCount: 2,
	}, {
		name:        "cte delete",
		sql:         "with cte as (select id from main1 where id = ?) delete from simple where id in (select id from cte)",
		paramsCount: 1,
	}}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			executor, _, _, _, ctx := createExecutorEnv(t)
			session := &vtgatepb.Session{TargetString: KsTestUnsharded}

			_, paramsCount, err := executorPrepare(ctx, executor, session, tc.sql)
			require.NoError(t, err)
			require.Equal(t, tc.paramsCount, paramsCount)
		})
	}
}

// A statement whose first keyword Preview does not recognize but that parses to
// a type prepare cannot count parameters for (DO discards its expression list)
// must be rejected rather than reported to the client as a zero-parameter
// success, which would defer a parameter-count mismatch to execution time.
func TestPrepareUnknownParseableStatementRejected(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)
	session := &vtgatepb.Session{TargetString: KsTestUnsharded}

	_, paramsCount, err := executorPrepare(ctx, executor, session, "do ?")
	require.Error(t, err)
	require.Zero(t, paramsCount)
}

// Preparing a statement whose first keyword Preview does not recognize and that
// fails to parse must clear session warnings, like every other non-SHOW
// statement, so a later SHOW WARNINGS does not report stale warnings.
func TestPrepareClearsWarningsOnParseError(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)
	session := econtext.NewSafeSession(&vtgatepb.Session{
		TargetString: KsTestUnsharded,
		Warnings:     []*querypb.QueryWarning{{Code: 234, Message: "oh noes"}},
	})

	_, _, err := executor.Prepare(ctx, "TestExecute", session, "bad select id from t1")
	require.Error(t, err)
	require.Empty(t, session.Warnings)
}

// A statement whose first keyword Preview does not recognize and that fails to
// parse has no known statement type, so its query log record reports the
// statement type as unknown rather than leaving the field empty.
func TestPrepareParseErrorLogsUnknownStatementType(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded})

	logChan := executor.queryLogger.Subscribe("Test")
	t.Cleanup(func() { executor.queryLogger.Unsubscribe(logChan) })

	_, _, err := executor.Prepare(ctx, "TestExecute", session, "bad select id from t1")
	require.Error(t, err)

	logStats := getQueryLog(logChan)
	require.NotNil(t, logStats)
	require.Equal(t, "UNKNOWN", logStats.StmtType)
}

func assertOptimizedPlanCondition(t *testing.T, executor *Executor, sql string, condition ...engine.Condition) *engine.PlanSwitcher {
	var plan *engine.Plan
	executor.ForEachPlan(func(p *engine.Plan) bool {
		if p.Original == sql {
			plan = p
			return false
		}
		return true
	})
	assert.NotNil(t, plan, "plan not found")
	sp, ok := plan.Instructions.(*engine.PlanSwitcher)
	require.True(t, ok, "specialized plan not created")
	require.Len(t, sp.Conditions, len(condition), "specialized plan conditions count mismatch")
	for i, cond := range condition {
		assert.Equal(t, cond.A, sp.Conditions[i].A)
		assert.Equal(t, cond.B, sp.Conditions[i].B)
	}
	return sp
}

func TestOptimizedPlan(t *testing.T) {
	// This test verifies that the executor is able to use the deferred optimisation
	// technique to create a specialized plan, but only when the conditions are met.
	executor, _, _, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	twoTableJoin := "select count(*) from `user` u1 join user u2 where u1.id = ? and u2.id = ?"
	threeTableJoin := "select count(*) from `user` u1, `user` u2, `user` u3 where u1.id = ? and u2.id = ? and u3.id = ?"
	unionQuery := "select col, count(*) from (select col from `user` where id = ? union select foo from `user` where id = ?) x group by col"
	queryWithSubQ := "select col from `user` where id = ? and exists (select 1 from `user` where id = ?)"

	type testCase struct {
		name           string
		query          string
		v1, v2, v3     int
		expectedShards int
	}

	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
	tests := []testCase{{
		name:           "Same value is pass-through to single shard",
		query:          twoTableJoin,
		v1:             1,
		v2:             1,
		expectedShards: 1,
	}, {
		name:           "Different values are sent to multiple shards",
		query:          twoTableJoin,
		v1:             1,
		v2:             2,
		expectedShards: 2,
	}, {
		name:           "Equal values, but different than the first, still pass-through",
		query:          twoTableJoin,
		v1:             200,
		v2:             200,
		expectedShards: 1,
	}, {
		name:           "Three equal values can be pushed down to a single query",
		query:          threeTableJoin,
		v1:             3,
		v2:             3,
		v3:             3,
		expectedShards: 1,
	}, {
		name:           "Different values means we can't push down to a single query1",
		query:          threeTableJoin,
		v1:             1,
		v2:             2,
		v3:             3,
		expectedShards: 3,
	}, {
		name:           "Different values means we can't push down to a single query2",
		query:          threeTableJoin,
		v1:             1,
		v2:             1,
		v3:             2,
		expectedShards: 3,
	}, {
		name:           "Different values means we can't push down to a single query3",
		query:          threeTableJoin,
		v1:             1,
		v2:             2,
		v3:             1,
		expectedShards: 3,
	}, {
		name:           "Different values means we can't push down to a single query4",
		query:          threeTableJoin,
		v1:             3,
		v2:             1,
		v3:             1,
		expectedShards: 3,
	}, {
		name:           "Same values - pass-through - union",
		query:          unionQuery,
		v1:             1,
		v2:             1,
		expectedShards: 1,
	}, {
		name:           "Different values - baseline plan - union",
		query:          unionQuery,
		v1:             54,
		v2:             22,
		expectedShards: 2,
	}, {
		name:           "Same values but different - pass through - union",
		query:          unionQuery,
		v1:             54,
		v2:             54,
		expectedShards: 1,
	}, {
		name:           "Same values - pass-through - sub query",
		query:          queryWithSubQ,
		v1:             1,
		v2:             1,
		expectedShards: 1,
	}, {
		name:           "Different values - baseline plan - sub query",
		query:          queryWithSubQ,
		v1:             54,
		v2:             22,
		expectedShards: 2,
	}, {
		name:           "Same values but different - pass through - sub query",
		query:          queryWithSubQ,
		v1:             54,
		v2:             54,
		expectedShards: 1,
	}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bv := map[string]*querypb.BindVariable{
				"v1": sqltypes.Int64BindVariable(int64(tc.v1)),
				"v2": sqltypes.Int64BindVariable(int64(tc.v2)),
				"v3": sqltypes.Int64BindVariable(int64(tc.v3)),
			}

			_, err := executor.Execute(ctx, nil, "TestExecute", session, tc.query, bv, true)
			require.NoError(t, err)
			testQueryLog(t, executor, logChan, "TestExecute", "SELECT", tc.query, tc.expectedShards)
		})
	}
	assertOptimizedPlanCondition(t, executor, twoTableJoin, engine.Condition{A: "v1", B: "v2"})
	assertOptimizedPlanCondition(t, executor, threeTableJoin, engine.Condition{A: "v1", B: "v2"}, engine.Condition{A: "v3", B: "v1"})
}

// TestOnlyOptimizedPlan tests that a query errors on generic planning but succeeds on specialized planning.
func TestOnlyOptimizedPlan(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select col, trim((select user_name from user where id = ?)) val from user where id = ? group by col order by val"
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
	bv := map[string]*querypb.BindVariable{
		"v1": sqltypes.Int64BindVariable(1),
		"v2": sqltypes.Int64BindVariable(2),
	}
	_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, bv, true)
	require.ErrorContains(t, err, "VT12001: unsupported: subquery with aggregation in order by")
	testQueryLog(t, executor, logChan, "TestExecute", "", sql, 0)

	bv = map[string]*querypb.BindVariable{
		"v1": sqltypes.Int64BindVariable(3),
		"v2": sqltypes.Int64BindVariable(3),
	}
	_, err = executor.Execute(ctx, nil, "TestExecute", session, sql, bv, true)
	require.NoError(t, err)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", sql, 1)
	sp := assertOptimizedPlanCondition(t, executor, sql, engine.Condition{A: "v1", B: "v2"})
	require.NotNil(t, sp)
	require.ErrorContains(t, sp.BaselineErr, "VT12001: unsupported: subquery with aggregation in order by")
}

// TestPrepareWithUnsupportedQuery tests that the fields returned by the query on unsupported query.
func TestPrepareWithUnsupportedQuery(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	sql := "select a, b, c, row_number() over (partition by x) from user where c1 = ? and c2 = ?"
	session := econtext.NewAutocommitSession(&vtgatepb.Session{})
	fields, paramsCount, err := executorPrepare(ctx, executor, session.Session, sql)
	require.NoError(t, err)
	assert.EqualValues(t, 2, paramsCount)
	wantFields := []*querypb.Field{
		{Name: "a", Type: querypb.Type_NULL_TYPE},
		{Name: "b", Type: querypb.Type_NULL_TYPE},
		{Name: "c", Type: querypb.Type_NULL_TYPE},
		{Name: "row_number() over (partition by x)", Type: querypb.Type_NULL_TYPE},
	}
	require.Equal(t, wantFields, fields)

	sql = "select row_number over" // this is a syntax error. It should return an error.
	_, _, err = executorPrepare(ctx, executor, session.Session, sql)
	require.ErrorContains(t, err, "syntax error")
}

func TestSelectDatabasePrepare(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	sql := "select database()"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, paramsCount, err := executorPrepare(ctx, executor, session, sql)
	require.NoError(t, err)
	assert.Zero(t, paramsCount)
}

func TestSelectWithUnionAll(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	sql := "select id from user where id in (1, 2, 3) union all select id from user where id in (1, 2, 3)"
	bv, _ := sqltypes.BuildBindVariable([]int64{1, 2, 3})
	bv1, _ := sqltypes.BuildBindVariable([]int64{1, 2})
	bv2, _ := sqltypes.BuildBindVariable([]int64{3})
	sbc1WantQueries := []*querypb.BoundQuery{{
		Sql: "select id from `user` where id in ::__vals union all select id from `user` where id in ::vtg1",
		BindVariables: map[string]*querypb.BindVariable{
			"__vals": bv1,
			"vtg1":   bv,
		},
	}}
	sbc2WantQueries := []*querypb.BoundQuery{{
		Sql: "select id from `user` where id in ::__vals union all select id from `user` where id in ::vtg1",
		BindVariables: map[string]*querypb.BindVariable{
			"__vals": bv2,
			"vtg1":   bv,
		},
	}}
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	utils.MustMatch(t, sbc1WantQueries, sbc1.Queries, "sbc1")
	utils.MustMatch(t, sbc2WantQueries, sbc2.Queries, "sbc2")

	// Reset
	sbc1.Queries = nil
	sbc2.Queries = nil

	_, err = executorStream(ctx, executor, sql)
	require.NoError(t, err)
	utils.MustMatch(t, sbc1WantQueries, sbc1.Queries, "sbc1")
	utils.MustMatch(t, sbc2WantQueries, sbc2.Queries, "sbc2")
}

func TestSelectLock(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnv(t)
	session := econtext.NewSafeSession(nil)
	session.Session.InTransaction = true
	session.ShardSessions = []*vtgatepb.Session_ShardSession{{
		Target: &querypb.Target{
			Keyspace:   "TestExecutor",
			Shard:      "-20",
			TabletType: topodatapb.TabletType_PRIMARY,
		},
		TransactionId: 12345,
		TabletAlias:   sbc1.Tablet().Alias,
	}}

	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select get_lock('lock name', 10) from dual",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	wantSession := &vtgatepb.Session{
		InTransaction: true,
		ShardSessions: []*vtgatepb.Session_ShardSession{{
			Target: &querypb.Target{
				Keyspace:   "TestExecutor",
				Shard:      "-20",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			TransactionId: 12345,
			TabletAlias:   sbc1.Tablet().Alias,
		}},
		LockSession: &vtgatepb.Session_ShardSession{
			Target:      &querypb.Target{Keyspace: "TestExecutor", Shard: "-20", TabletType: topodatapb.TabletType_PRIMARY},
			TabletAlias: sbc1.Tablet().Alias,
			ReservedId:  1,
		},
		AdvisoryLock: map[string]int64{"lock name": 1},
		FoundRows:    1,
		RowCount:     -1,
	}

	_, err := exec(executor, session, "select get_lock('lock name', 10) from dual")
	require.NoError(t, err)
	wantSession.LastLockHeartbeat = session.LastLockHeartbeat // copying as this is current timestamp value.
	utils.MustMatch(t, wantSession, session.Session, "")
	utils.MustMatch(t, wantQueries, sbc1.Queries, "")

	wantQueries = append(wantQueries, &querypb.BoundQuery{
		Sql:           "select release_lock('lock name') from dual",
		BindVariables: map[string]*querypb.BindVariable{},
	})
	wantSession.AdvisoryLock = nil
	wantSession.LockSession = nil

	_, err = exec(executor, session, "select release_lock('lock name') from dual")
	require.NoError(t, err)
	wantSession.LastLockHeartbeat = session.LastLockHeartbeat // copying as this is current timestamp value.
	utils.MustMatch(t, wantQueries, sbc1.Queries, "")
	utils.MustMatch(t, wantSession, session.Session, "")
}

func TestLockReserve(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnv(t)

	// no connection should be reserved for these queries.
	tcases := []string{
		"select is_free_lock('lock name') from dual",
		"select is_used_lock('lock name') from dual",
		"select release_all_locks() from dual",
		"select release_lock('lock name') from dual",
	}

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	for _, sql := range tcases {
		t.Run(sql, func(t *testing.T) {
			_, err := exec(executor, session, sql)
			require.NoError(t, err)
			require.Nil(t, session.LockSession)
		})
	}

	// get_lock should reserve a connection.
	_, err := exec(executor, session, "select get_lock('lock name', 10) from dual")
	require.NoError(t, err)
	require.NotNil(t, session.LockSession)
}

func TestSelectFromInformationSchema(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnv(t)
	session := econtext.NewSafeSession(nil)

	// check failure when trying to query two keyspaces
	_, err := exec(executor, session, "SELECT B.TABLE_NAME FROM INFORMATION_SCHEMA.TABLES AS A, INFORMATION_SCHEMA.COLUMNS AS B WHERE A.TABLE_SCHEMA = 'TestExecutor' AND A.TABLE_SCHEMA = 'TestXBadSharding'")
	require.Error(t, err)
	require.Contains(t, err.Error(), "specifying two different database in the query is not supported")

	// we pick a keyspace and query for table_schema = database(). should be routed to the picked keyspace
	session.TargetString = "TestExecutor"
	_, err = exec(executor, session, "SELECT * FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = database()")
	require.NoError(t, err)
	assert.Equal(t, []string{"select TABLE_CATALOG, TABLE_SCHEMA, `TABLE_NAME`, TABLE_TYPE, `ENGINE`, VERSION, `ROW_FORMAT`, TABLE_ROWS, `AVG_ROW_LENGTH`, DATA_LENGTH, MAX_DATA_LENGTH, INDEX_LENGTH, DATA_FREE, `AUTO_INCREMENT`, CREATE_TIME, UPDATE_TIME, CHECK_TIME, TABLE_COLLATION, `CHECKSUM`, CREATE_OPTIONS, TABLE_COMMENT from INFORMATION_SCHEMA.`TABLES` where TABLE_SCHEMA = database()"},
		sbc1.StringQueries())

	// `USE TestXBadSharding` and then query info_schema about TestExecutor - should target TestExecutor and not use the default keyspace
	sbc1.Queries = nil
	session.TargetString = "TestXBadSharding"
	_, err = exec(executor, session, "SELECT * FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'TestExecutor'")
	require.NoError(t, err)
	assert.Equal(t, []string{"select TABLE_CATALOG, TABLE_SCHEMA, `TABLE_NAME`, TABLE_TYPE, `ENGINE`, VERSION, `ROW_FORMAT`, TABLE_ROWS, `AVG_ROW_LENGTH`, DATA_LENGTH, MAX_DATA_LENGTH, INDEX_LENGTH, DATA_FREE, `AUTO_INCREMENT`, CREATE_TIME, UPDATE_TIME, CHECK_TIME, TABLE_COLLATION, `CHECKSUM`, CREATE_OPTIONS, TABLE_COMMENT from INFORMATION_SCHEMA.`TABLES` where TABLE_SCHEMA = :__vtschemaname /* VARCHAR */"},
		sbc1.StringQueries())
}

func TestStreamOrderByWithMultipleResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := utils.LeakCheckContext(t)

		// Special setup: Don't use createExecutorEnv.
		cell := "aa"
		hc := discovery.NewFakeHealthCheck(nil)
		u := createSandbox(KsTestUnsharded)
		s := createSandbox(KsTestSharded)
		s.VSchema = executorVSchema
		u.VSchema = unshardedVSchema
		serv := newSandboxForCells(ctx, []string{cell})
		resolver := newTestResolver(ctx, hc, serv, cell)
		shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
		count := 1
		for _, shard := range shards {
			sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
			sbc.SetResults([]*sqltypes.Result{
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|col|weight_string(id)", "int32|int32|varchar"), fmt.Sprintf("%d|%d|NULL", count, count)),
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|col|weight_string(id)", "int32|int32|varchar"), fmt.Sprintf("%d|%d|NULL", count+10, count)),
			})
			count++
		}
		queryLogger := streamlog.New[*logstats.LogStats]("VTGate", queryLogBufferSize)
		plans := DefaultPlanCache()
		executor := NewExecutor(ctx, vtenv.NewTestEnv(), serv, cell, resolver, createExecutorConfigWithNormalizer(), false, plans, nil, querypb.ExecuteOptions_Gen4, NewDynamicViperConfig())
		executor.SetQueryLogger(queryLogger)
		defer executor.Close()

		// some sleep for all goroutines to start
		synctest.Wait()
		before := runtime.NumGoroutine()

		query := "select id, col from user order by id"
		gotResult, err := executorStream(ctx, executor, query)
		require.NoError(t, err)

		wantResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|col", "int32|int32"),
			"1|1", "2|2", "3|3", "4|4", "5|5", "6|6", "7|7", "8|8", "11|1", "12|2", "13|3", "14|4", "15|5", "16|6", "17|7", "18|8")
		assert.Equal(t, fmt.Sprintf("%v", wantResult.Rows), fmt.Sprintf("%v", gotResult.Rows))

		// some sleep to close all goroutines.
		synctest.Wait()
		assert.GreaterOrEqual(t, before, runtime.NumGoroutine(), "left open goroutines lingering")
	})
}

func TestStreamOrderByLimitWithMultipleResults(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	count := 1
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{
			sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|col|weight_string(id)", "int32|int32|varchar"), fmt.Sprintf("%d|%d|NULL", count, count)),
			sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|col|weight_string(id)", "int32|int32|varchar"), fmt.Sprintf("%d|%d|NULL", count+10, count)),
		})
		count++
	}
	queryLogger := streamlog.New[*logstats.LogStats]("VTGate", queryLogBufferSize)
	plans := DefaultPlanCache()
	executor := NewExecutor(ctx, vtenv.NewTestEnv(), serv, cell, resolver, createExecutorConfigWithNormalizer(), false, plans, nil, querypb.ExecuteOptions_Gen4, NewDynamicViperConfig())
	executor.SetQueryLogger(queryLogger)
	defer executor.Close()
	// some sleep for all goroutines to start
	time.Sleep(100 * time.Millisecond)
	before := runtime.NumGoroutine()

	query := "select id, col from user order by id limit 2"
	gotResult, err := executorStream(ctx, executor, query)
	require.NoError(t, err)

	wantResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|col", "int32|int32"), "1|1", "2|2")
	utils.MustMatch(t, wantResult, gotResult)
	// some sleep to close all goroutines.
	time.Sleep(100 * time.Millisecond)
	assert.GreaterOrEqual(t, before, runtime.NumGoroutine(), "left open goroutines lingering")
}

func TestSelectScatterFails(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	sess := &vtgatepb.Session{}
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)

	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		sbc.SetResults([]*sqltypes.Result{{
			Fields: []*querypb.Field{
				{Name: "col1", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "col2", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "weight_string(col2)", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			},
			InsertID: 0,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt32(1),
				sqltypes.NewInt32(int32(i % 4)),
				sqltypes.NULL,
			}},
		}})
	}

	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()
	executor.config.AllowScatter = false
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	_, err := executorExec(ctx, executor, sess, "select id from `user`", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "scatter")

	// Run the test again, to ensure it behaves the same for a cached query
	_, err = executorExec(ctx, executor, sess, "select id from `user`", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "scatter")

	_, err = executorExec(ctx, executor, sess, "select /*vt+ ALLOW_SCATTER */ id from user", nil)
	require.NoError(t, err)

	_, err = executorExec(ctx, executor, sess, "begin", nil)
	require.NoError(t, err)

	_, err = executorExec(ctx, executor, sess, "commit", nil)
	require.NoError(t, err)

	_, err = executorExec(ctx, executor, sess, "savepoint a", nil)
	require.NoError(t, err)
}

func TestGen4SelectStraightJoin(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})
	query := "select u.id from user u straight_join user2 u2 on u.id = u2.id"
	_, err := executor.Execute(t.Context(), nil,
		"TestGen4SelectStraightJoin",
		session,
		query, map[string]*querypb.BindVariable{},
		false)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{
		{
			Sql:           "select u.id from `user` as u straight_join user2 as u2 on u.id = u2.id",
			BindVariables: map[string]*querypb.BindVariable{},
		},
	}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	require.Empty(t, session.Warnings)
}

func TestGen4MultiColumnVindexEqual(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})
	query := "select * from user_region where cola = 1 and colb = 2"
	_, err := executor.Execute(t.Context(), nil, "TestGen4MultiColumnVindex", session, query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where cola = :cola /* INT64 */ and colb = :colb /* INT64 */",
			BindVariables: map[string]*querypb.BindVariable{
				"cola": sqltypes.Int64BindVariable(1),
				"colb": sqltypes.Int64BindVariable(2),
			},
		},
	}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	require.Nil(t, sbc2.Queries)

	sbc1.Queries = nil

	query = "select * from user_region where cola = 17984 and colb = 1"
	_, err = executor.Execute(t.Context(), nil, "TestGen4MultiColumnVindex", session, query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where cola = :cola /* INT64 */ and colb = :colb /* INT64 */",
			BindVariables: map[string]*querypb.BindVariable{
				"cola": sqltypes.Int64BindVariable(17984),
				"colb": sqltypes.Int64BindVariable(1),
			},
		},
	}
	utils.MustMatch(t, wantQueries, sbc2.Queries)
	require.Nil(t, sbc1.Queries)
}

func TestGen4MultiColumnVindexIn(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})
	query := "select * from user_region where cola IN (1,17984) and colb IN (2,3,4)"
	_, err := executor.Execute(t.Context(), nil, "TestGen4MultiColumnVindex", session, query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	bv1, _ := sqltypes.BuildBindVariable([]int64{1})
	bv2, _ := sqltypes.BuildBindVariable([]int64{17984})
	bvtg1, _ := sqltypes.BuildBindVariable([]int64{1, 17984})
	bvtg2, _ := sqltypes.BuildBindVariable([]int64{2, 3, 4})
	wantQueries := []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where cola in ::__vals0 and colb in ::__vals1",
			BindVariables: map[string]*querypb.BindVariable{
				"__vals0": bv1,
				"__vals1": bvtg2,
				"vtg1":    bvtg1,
				"vtg2":    bvtg2,
			},
		},
	}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantQueries = []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where cola in ::__vals0 and colb in ::__vals1",
			BindVariables: map[string]*querypb.BindVariable{
				"__vals0": bv2,
				"__vals1": bvtg2,
				"vtg1":    bvtg1,
				"vtg2":    bvtg2,
			},
		},
	}
	utils.MustMatch(t, wantQueries, sbc2.Queries)
}

func TestGen4MultiColMixedColComparision(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})
	query := "select * from user_region where colb = 2 and cola IN (1,17984)"
	_, err := executor.Execute(t.Context(), nil, "TestGen4MultiColMixedColComparision", session, query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	bvtg1 := sqltypes.Int64BindVariable(2)
	bvtg2, _ := sqltypes.BuildBindVariable([]int64{1, 17984})
	vals0sbc1, _ := sqltypes.BuildBindVariable([]int64{1})
	vals0sbc2, _ := sqltypes.BuildBindVariable([]int64{17984})
	wantQueries := []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where colb = :colb /* INT64 */ and cola in ::__vals0",
			BindVariables: map[string]*querypb.BindVariable{
				"__vals0": vals0sbc1,
				"colb":    bvtg1,
				"vtg1":    bvtg2,
			},
		},
	}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	wantQueries = []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where colb = :colb /* INT64 */ and cola in ::__vals0",
			BindVariables: map[string]*querypb.BindVariable{
				"__vals0": vals0sbc2,
				"colb":    bvtg1,
				"vtg1":    bvtg2,
			},
		},
	}
	utils.MustMatch(t, wantQueries, sbc2.Queries)
}

func TestGen4MultiColBestVindexSel(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})
	query := "select * from user_region where colb = 2 and cola IN (1,17984) and cola = 1"
	_, err := executor.Execute(t.Context(), nil, "TestGen4MultiColBestVindexSel", session, query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	bvtg2, _ := sqltypes.BuildBindVariable([]int64{1, 17984})
	wantQueries := []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where colb = :colb /* INT64 */ and cola in ::vtg1 and cola = :cola /* INT64 */",
			BindVariables: map[string]*querypb.BindVariable{
				"colb": sqltypes.Int64BindVariable(2),
				"vtg1": bvtg2,
				"cola": sqltypes.Int64BindVariable(1),
			},
		},
	}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	require.Nil(t, sbc2.Queries)

	// reset
	sbc1.Queries = nil

	query = "select * from user_region where colb in (10,20) and cola IN (1,17984) and cola = 1 and colb = 2"
	_, err = executor.Execute(t.Context(), nil, "TestGen4MultiColBestVindexSel", session, query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	bvtg1, _ := sqltypes.BuildBindVariable([]int64{10, 20})
	wantQueries = []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where colb in ::vtg1 and cola in ::vtg2 and cola = :cola /* INT64 */ and colb = :colb /* INT64 */",
			BindVariables: map[string]*querypb.BindVariable{
				"vtg1": bvtg1,
				"vtg2": bvtg2,
				"cola": sqltypes.Int64BindVariable(1),
				"colb": sqltypes.Int64BindVariable(2),
			},
		},
	}
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	require.Nil(t, sbc2.Queries)
}

func TestGen4MultiColMultiEqual(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})
	query := "select * from user_region where (cola,colb) in ((17984,2),(17984,3))"
	_, err := executor.Execute(t.Context(), nil, "TestGen4MultiColMultiEqual", session, query, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{
		{
			Sql: "select * from user_region where (cola, colb) in ((:vtg1 /* INT64 */, :vtg2 /* INT64 */), (:vtg1 /* INT64 */, :vtg3 /* INT64 */))",
			BindVariables: map[string]*querypb.BindVariable{
				"vtg1": sqltypes.Int64BindVariable(17984),
				"vtg2": sqltypes.Int64BindVariable(2),
				"vtg3": sqltypes.Int64BindVariable(3),
			},
		},
	}
	require.Nil(t, sbc1.Queries)
	utils.MustMatch(t, wantQueries, sbc2.Queries)
}

func TestGen4SelectUnqualifiedReferenceTable(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	query := "select * from zip_detail"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{
		{
			Sql:           query,
			BindVariables: map[string]*querypb.BindVariable{},
		},
	}
	utils.MustMatch(t, wantQueries, sbclookup.Queries)
	require.Nil(t, sbc1.Queries)
	require.Nil(t, sbc2.Queries)
}

func TestGen4SelectQualifiedReferenceTable(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	query := fmt.Sprintf("select * from %s.zip_detail", KsTestSharded)
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{
		{
			Sql:           "select * from zip_detail",
			BindVariables: map[string]*querypb.BindVariable{},
		},
	}
	require.Nil(t, sbclookup.Queries)
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	require.Nil(t, sbc2.Queries)
}

func TestGen4JoinUnqualifiedReferenceTable(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	query := "select * from user join zip_detail on user.zip_detail_id = zip_detail.id"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{
		{
			Sql:           "select * from `user`, zip_detail where `user`.zip_detail_id = zip_detail.id",
			BindVariables: map[string]*querypb.BindVariable{},
		},
	}
	require.Nil(t, sbclookup.Queries)
	utils.MustMatch(t, wantQueries, sbc1.Queries)
	utils.MustMatch(t, wantQueries, sbc2.Queries)

	sbc1.Queries = nil
	sbc2.Queries = nil

	query = "select * from simple join zip_detail on simple.zip_detail_id = zip_detail.id"
	_, err = executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{
		{
			Sql:           "select * from `simple` join zip_detail on `simple`.zip_detail_id = zip_detail.id",
			BindVariables: map[string]*querypb.BindVariable{},
		},
	}
	utils.MustMatch(t, wantQueries, sbclookup.Queries)
	require.Nil(t, sbc1.Queries)
	require.Nil(t, sbc2.Queries)
}

func TestGen4CrossShardJoinQualifiedReferenceTable(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	query := "select user.id from user join TestUnsharded.zip_detail on user.zip_detail_id = TestUnsharded.zip_detail.id"
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	_, err := executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)

	shardedWantQueries := []*querypb.BoundQuery{
		{
			Sql:           "select `user`.id from `user`, zip_detail where `user`.zip_detail_id = zip_detail.id",
			BindVariables: map[string]*querypb.BindVariable{},
		},
	}
	require.Nil(t, sbclookup.Queries)
	utils.MustMatch(t, shardedWantQueries, sbc1.Queries)
	utils.MustMatch(t, shardedWantQueries, sbc2.Queries)

	sbclookup.Queries = nil
	sbc1.Queries = nil
	sbc2.Queries = nil

	query = "select simple.id from simple join TestExecutor.zip_detail on simple.zip_detail_id = TestExecutor.zip_detail.id"
	_, err = executorExec(ctx, executor, session, query, nil)
	require.NoError(t, err)
	unshardedWantQueries := []*querypb.BoundQuery{
		{
			Sql:           "select `simple`.id from `simple` join zip_detail on `simple`.zip_detail_id = zip_detail.id",
			BindVariables: map[string]*querypb.BindVariable{},
		},
	}
	utils.MustMatch(t, unshardedWantQueries, sbclookup.Queries)
	require.Nil(t, sbc1.Queries)
	require.Nil(t, sbc2.Queries)
}

func TestRegionRange(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "regioncell"
	ks := "TestExecutor"
	hc := discovery.NewFakeHealthCheck(nil)
	s := createSandbox(ks)
	s.ShardSpec = "-20-20a0-"
	s.VSchema = executorVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-20a0", "20a0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, ks, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	tcases := []struct {
		regionID          int
		noOfShardsTouched int
	}{{
		regionID:          31,
		noOfShardsTouched: 1,
	}, {
		regionID:          32,
		noOfShardsTouched: 2,
	}, {
		regionID:          33,
		noOfShardsTouched: 1,
	}}
	for _, tcase := range tcases {
		t.Run(strconv.Itoa(tcase.regionID), func(t *testing.T) {
			sql := fmt.Sprintf("select * from user_region where cola = %d", tcase.regionID)
			_, err := executor.Execute(t.Context(), nil, "TestRegionRange", econtext.NewAutocommitSession(&vtgatepb.Session{}), sql, nil, false)
			require.NoError(t, err)
			count := 0
			for _, sbc := range conns {
				count = count + len(sbc.Queries)
				sbc.Queries = nil
			}
			require.Equal(t, tcase.noOfShardsTouched, count)
		})
	}
}

func TestMultiCol(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createLegacyExecutorEnv.
	cell := "multicol"
	ks := "TestMultiCol"
	hc := discovery.NewFakeHealthCheck(nil)
	s := createSandbox(ks)
	s.ShardSpec = "-20-20a0-"
	s.VSchema = multiColVschema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-20a0", "20a0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, ks, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	tcases := []struct {
		cola, colb, colc int
		shards           []string
	}{{
		cola: 202, colb: 1, colc: 1,
		shards: []string{"-20"},
	}, {
		cola: 203, colb: 1, colc: 1,
		shards: []string{"20-20a0"},
	}, {
		cola: 204, colb: 1, colc: 1,
		shards: []string{"20a0-"},
	}}

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	for _, tcase := range tcases {
		t.Run(fmt.Sprintf("%d_%d_%d", tcase.cola, tcase.colb, tcase.colc), func(t *testing.T) {
			sql := fmt.Sprintf("select * from multicoltbl where cola = %d and colb = %d and colc = '%d'", tcase.cola, tcase.colb, tcase.colc)
			_, err := executor.Execute(ctx, nil, "TestMultiCol", session, sql, nil, false)
			require.NoError(t, err)
			var shards []string
			for _, sbc := range conns {
				if len(sbc.Queries) > 0 {
					shards = append(shards, sbc.Tablet().Shard)
					sbc.Queries = nil
				}
			}
			require.Equal(t, tcase.shards, shards)
		})
	}
}

var multiColVschema = `
{
	"sharded": true,
	"vindexes": {
		"multicol_vdx": {
			"type": "multicol",
			"params": {
				"column_count": "3",
				"column_bytes": "1,3,4",
				"column_vindex": "hash,binary,unicode_loose_xxhash"
			}
        }
	},
	"tables": {
		"multicoltbl": {
			"column_vindexes": [
				{
					"columns": ["cola","colb","colc"],
					"name": "multicol_vdx"
				}
			]
		}
	}
}
`

func TestMultiColPartial(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createLegacyExecutorEnv.
	cell := "multicol"
	ks := "TestMultiCol"
	hc := discovery.NewFakeHealthCheck(nil)
	s := createSandbox(ks)
	s.ShardSpec = "-20-20a0c0-"
	s.VSchema = multiColVschema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-20a0c0", "20a0c0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, ks, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	tcases := []struct {
		where  string
		shards []string
	}{{
		where:  "cola = 252",
		shards: []string{"-20"},
	}, {
		where:  "cola = 289",
		shards: []string{"20a0c0-"},
	}, {
		where:  "cola = 606",
		shards: []string{"20-20a0c0", "20a0c0-"},
	}, {
		where:  "cola = 606 and colb = _binary '\x1f'",
		shards: []string{"20-20a0c0"},
	}, {
		where:  "cola = 606 and colb = _binary '\xa0'",
		shards: []string{"20-20a0c0", "20a0c0-"},
	}, {
		where:  "cola = 606 and colb = _binary '\xa1'",
		shards: []string{"20a0c0-"},
	}}

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	for _, tcase := range tcases {
		t.Run(tcase.where, func(t *testing.T) {
			sql := "select * from multicoltbl where " + tcase.where
			_, err := executor.Execute(ctx, nil, "TestMultiCol", session, sql, nil, false)
			require.NoError(t, err)
			var shards []string
			for _, sbc := range conns {
				if len(sbc.Queries) > 0 {
					shards = append(shards, sbc.Tablet().Shard)
					sbc.Queries = nil
				}
			}
			require.Equal(t, tcase.shards, shards)
		})
	}
}

func TestSelectAggregationNoData(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, KsTestSharded, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	tcases := []struct {
		sql         string
		sandboxRes  *sqltypes.Result
		expSandboxQ string
		expField    []*querypb.Field
		expRow      string
	}{
		{
			sql:         `select count(distinct col) from user`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col", "int64")),
			expSandboxQ: "select col, weight_string(col) from `user` group by col, weight_string(col) order by col asc",
			expField:    []*querypb.Field{{Name: "count(distinct col)", Type: querypb.Type_INT64}},
			expRow:      `[[INT64(0)]]`,
		},
		{
			sql:         `select count(*) from user`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("count(*)", "int64"), "0"),
			expSandboxQ: "select count(*) from `user`",
			expField:    []*querypb.Field{{Name: "count(*)", Type: querypb.Type_INT64}},
			expRow:      `[[INT64(0)]]`,
		},
		{
			sql:         `select col, count(*) from user group by col`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col|count(*)", "int64|int64")),
			expSandboxQ: "select col, count(*), weight_string(col) from `user` group by col, weight_string(col) order by col asc",
			expField:    []*querypb.Field{{Name: "col", Type: querypb.Type_INT64}, {Name: "count(*)", Type: querypb.Type_INT64}},
			expRow:      `[]`,
		},
		{
			sql:         `select col, count(*) from user group by col limit 2`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col|count(*)", "int64|int64")),
			expSandboxQ: "select col, count(*), weight_string(col) from `user` group by col, weight_string(col) order by col asc",
			expField:    []*querypb.Field{{Name: "col", Type: querypb.Type_INT64}, {Name: "count(*)", Type: querypb.Type_INT64}},
			expRow:      `[]`,
		},
		{
			sql:         `select count(*) from (select col1, col2 from user limit 2) x`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|1", "int64|int64|int64")),
			expSandboxQ: "select 1 from (select col1, col2 from `user`) as x limit 2",
			expField:    []*querypb.Field{{Name: "count(*)", Type: querypb.Type_INT64, Charset: 63, Flags: 32769}},
			expRow:      `[[INT64(0)]]`,
		},
		{
			sql:         `select col2, count(*) from (select col1, col2 from user limit 2) x group by col2`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|1|weight_string(col2)", "int64|int64|int64|varbinary")),
			expSandboxQ: "select x.col1, x.col2, weight_string(x.col2) from (select col1, col2 from `user`) as x limit 2",
			expField:    []*querypb.Field{{Name: "col2", Type: querypb.Type_INT64, Charset: 63, Flags: 32768}, {Name: "count(*)", Type: querypb.Type_INT64, Charset: 63, Flags: 32769}},
			expRow:      `[]`,
		},
	}

	for _, tc := range tcases {
		t.Run(tc.sql, func(t *testing.T) {
			for _, sbc := range conns {
				sbc.SetResults([]*sqltypes.Result{tc.sandboxRes})
				sbc.Queries = nil
			}
			session := &vtgatepb.Session{
				TargetString: "@primary",
			}
			qr, err := executorExec(ctx, executor, session, tc.sql, nil)
			require.NoError(t, err)
			require.Equal(t, tc.expField, qr.Fields)
			assert.Equal(t, tc.expRow, fmt.Sprintf("%v", qr.Rows))
			require.Len(t, conns[0].Queries, 1)
			assert.Equal(t, tc.expSandboxQ, conns[0].Queries[0].Sql)
		})
	}
}

func TestSelectAggregationData(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, KsTestSharded, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	tcases := []struct {
		sql         string
		sandboxRes  *sqltypes.Result
		expSandboxQ string
		expField    []*querypb.Field
		expRow      string
	}{
		{
			sql:         `select count(distinct col) from user`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col|weight_string(col)", "int64|varbinary"), "1|NULL", "2|NULL", "2|NULL", "3|NULL"),
			expSandboxQ: "select col, weight_string(col) from `user` group by col, weight_string(col) order by col asc",
			expField:    []*querypb.Field{{Name: "count(distinct col)", Type: querypb.Type_INT64}},
			expRow:      `[[INT64(3)]]`,
		},
		{
			sql:         `select count(*) from user`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("count(*)", "int64"), "3"),
			expSandboxQ: "select count(*) from `user`",
			expField:    []*querypb.Field{{Name: "count(*)", Type: querypb.Type_INT64}},
			expRow:      `[[INT64(24)]]`,
		},
		{
			sql:         `select col, count(*) from user group by col`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col|count(*)|weight_string(col)", "int64|int64|varbinary"), "1|3|NULL"),
			expSandboxQ: "select col, count(*), weight_string(col) from `user` group by col, weight_string(col) order by col asc",
			expField:    []*querypb.Field{{Name: "col", Type: querypb.Type_INT64}, {Name: "count(*)", Type: querypb.Type_INT64}},
			expRow:      `[[INT64(1) INT64(24)]]`,
		},
		{
			sql:         `select col, count(*) from user group by col limit 2`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col|count(*)|weight_string(col)", "int64|int64|varbinary"), "1|2|NULL", "2|1|NULL", "3|4|NULL"),
			expSandboxQ: "select col, count(*), weight_string(col) from `user` group by col, weight_string(col) order by col asc",
			expField:    []*querypb.Field{{Name: "col", Type: querypb.Type_INT64}, {Name: "count(*)", Type: querypb.Type_INT64}},
			expRow:      `[[INT64(1) INT64(16)] [INT64(2) INT64(8)]]`,
		},
		{
			sql:         `select count(*) from (select col1, col2 from user limit 2) x`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|1", "int64|int64|int64"), "100|200|1", "200|300|1"),
			expSandboxQ: "select 1 from (select col1, col2 from `user`) as x limit 2",
			expField:    []*querypb.Field{{Name: "count(*)", Type: querypb.Type_INT64, Charset: 63, Flags: 32769}},
			expRow:      `[[INT64(2)]]`,
		},
		{
			sql:         `select col2, count(*) from (select col1, col2 from user limit 9) x group by col2`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|1|weight_string(col2)", "int64|int64|int64|varbinary"), "100|3|1|NULL", "200|2|1|NULL"),
			expSandboxQ: "select x.col1, x.col2, weight_string(x.col2) from (select col1, col2 from `user`) as x limit 9",
			expField:    []*querypb.Field{{Name: "col2", Type: querypb.Type_INT64, Charset: 63, Flags: 32768}, {Name: "count(*)", Type: querypb.Type_INT64, Charset: 63, Flags: 32769}},
			expRow:      `[[INT64(2) INT64(4)] [INT64(3) INT64(5)]]`,
		},
		{
			sql:         `select count(col1) from (select id, col1 from user limit 2) x`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|col1", "int64|varchar"), "1|a", "2|b"),
			expSandboxQ: "select x.id, x.col1 from (select id, col1 from `user`) as x limit 2",
			expField:    []*querypb.Field{{Name: "count(col1)", Type: querypb.Type_INT64}},
			expRow:      `[[INT64(2)]]`,
		},
		{
			sql:         `select count(col1), col2 from (select col2, col1 from user limit 9) x group by col2`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col2|col1|weight_string(col2)", "int64|varchar|varbinary"), "3|a|NULL", "2|b|NULL"),
			expSandboxQ: "select x.col2, x.col1, weight_string(x.col2) from (select col2, col1 from `user`) as x limit 9",
			expField:    []*querypb.Field{{Name: "count(col1)", Type: querypb.Type_INT64}, {Name: "col2", Type: querypb.Type_INT64}},
			expRow:      `[[INT64(4) INT64(2)] [INT64(5) INT64(3)]]`,
		},
		{
			sql:         `select col1, count(col2) from (select col1, col2 from user limit 9) x group by col1`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|weight_string(col1)", "varchar|int64|varbinary"), "a|1|a", "b|null|b"),
			expSandboxQ: "select x.col1, x.col2, weight_string(x.col1) from (select col1, col2 from `user`) as x limit 9",
			expField:    []*querypb.Field{{Name: "col1", Type: querypb.Type_VARCHAR}, {Name: "count(col2)", Type: querypb.Type_INT64}},
			expRow:      `[[VARCHAR("a") INT64(5)] [VARCHAR("b") INT64(0)]]`,
		},
		{
			sql:         `select col1, count(col2) from (select col1, col2 from user limit 32) x group by col1`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|weight_string(col1)", "varchar|int64|varbinary"), "null|1|null", "null|null|null", "a|1|a", "b|null|b"),
			expSandboxQ: "select x.col1, x.col2, weight_string(x.col1) from (select col1, col2 from `user`) as x limit 32",
			expField:    []*querypb.Field{{Name: "col1", Type: querypb.Type_VARCHAR}, {Name: "count(col2)", Type: querypb.Type_INT64}},
			expRow:      `[[NULL INT64(8)] [VARCHAR("a") INT64(8)] [VARCHAR("b") INT64(0)]]`,
		},
		{
			sql:         `select col1, sum(col2) from (select col1, col2 from user limit 4) x group by col1`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|weight_string(col1)", "varchar|int64|varbinary"), "a|3|a"),
			expSandboxQ: "select x.col1, x.col2, weight_string(x.col1) from (select col1, col2 from `user`) as x limit 4",
			expField:    []*querypb.Field{{Name: "col1", Type: querypb.Type_VARCHAR}, {Name: "sum(col2)", Type: querypb.Type_DECIMAL}},
			expRow:      `[[VARCHAR("a") DECIMAL(12)]]`,
		},
		{
			sql:         `select col1, sum(col2) from (select col1, col2 from user limit 4) x group by col1`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|weight_string(col1)", "varchar|varchar|varbinary"), "a|2|a"),
			expSandboxQ: "select x.col1, x.col2, weight_string(x.col1) from (select col1, col2 from `user`) as x limit 4",
			expField:    []*querypb.Field{{Name: "col1", Type: querypb.Type_VARCHAR}, {Name: "sum(col2)", Type: querypb.Type_FLOAT64}},
			expRow:      `[[VARCHAR("a") FLOAT64(8)]]`,
		},
		{
			sql:         `select col1, sum(col2) from (select col1, col2 from user limit 4) x group by col1`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|weight_string(col1)", "varchar|varchar|varbinary"), "a|x|a"),
			expSandboxQ: "select x.col1, x.col2, weight_string(x.col1) from (select col1, col2 from `user`) as x limit 4",
			expField:    []*querypb.Field{{Name: "col1", Type: querypb.Type_VARCHAR}, {Name: "sum(col2)", Type: querypb.Type_FLOAT64}},
			expRow:      `[[VARCHAR("a") FLOAT64(0)]]`,
		},
		{
			sql:         `select col1, sum(col2) from (select col1, col2 from user limit 4) x group by col1`,
			sandboxRes:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("col1|col2|weight_string(col1)", "varchar|varchar|varbinary"), "a|null|a"),
			expSandboxQ: "select x.col1, x.col2, weight_string(x.col1) from (select col1, col2 from `user`) as x limit 4",
			expField:    []*querypb.Field{{Name: "col1", Type: querypb.Type_VARCHAR}, {Name: "sum(col2)", Type: querypb.Type_FLOAT64}},
			expRow:      `[[VARCHAR("a") NULL]]`,
		},
	}

	for _, tc := range tcases {
		t.Run(tc.sql, func(t *testing.T) {
			for _, sbc := range conns {
				sbc.SetResults([]*sqltypes.Result{tc.sandboxRes})
				sbc.Queries = nil
			}
			session := &vtgatepb.Session{
				TargetString: "@primary",
			}
			qr, err := executorExec(ctx, executor, session, tc.sql, nil)
			require.NoError(t, err)
			require.Equal(t, tc.expField, qr.Fields)
			assert.Equal(t, tc.expRow, fmt.Sprintf("%v", qr.Rows))
			require.Len(t, conns[0].Queries, 1)
			assert.Equal(t, tc.expSandboxQ, conns[0].Queries[0].Sql)
		})
	}
}

func TestSelectAggregationRandom(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	var conns []*sandboxconn.SandboxConn
	for _, shard := range shards {
		sbc := hc.AddTestTablet(cell, shard, 1, KsTestSharded, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		conns = append(conns, sbc)

		sbc.SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("a|b", "int64|int64"),
			"null|null",
		)})
	}

	conns[0].SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("a|b", "int64|int64"),
		"10|1",
	)})

	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()
	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	rs, err := executor.Execute(t.Context(), nil, "TestSelectCFC", session, "select /*vt+ PLANNER=gen4 */ A.a, A.b, (A.a / A.b) as c from (select sum(a) as a, sum(b) as b from user) A", nil, false)
	require.NoError(t, err)
	assert.Equal(t, `[[DECIMAL(10) DECIMAL(1) DECIMAL(10.0000)]]`, fmt.Sprintf("%v", rs.Rows))
}

func TestSelectDateTypes(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	qr, err := executor.Execute(t.Context(), nil, "TestSelectDateTypes", session, "select '2020-01-01' + interval month(date_sub(FROM_UNIXTIME(1234), interval 1 month))-1 month", nil, false)
	require.NoError(t, err)
	require.Equal(t, sqltypes.Char, qr.Fields[0].Type)
	require.Equal(t, `[[CHAR("2020-12-01")]]`, fmt.Sprintf("%v", qr.Rows))
}

func TestSelectHexAndBit(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	qr, err := executor.Execute(t.Context(), nil, "TestSelectHexAndBit", session, "select 0b1001, b'1001', 0x9, x'09'", nil, false)
	require.NoError(t, err)
	require.Equal(t, `[[VARBINARY("\t") VARBINARY("\t") VARBINARY("\t") VARBINARY("\t")]]`, fmt.Sprintf("%v", qr.Rows))

	qr, err = executor.Execute(t.Context(), nil, "TestSelectHexAndBit", session, "select 1 + 0b1001, 1 + b'1001', 1 + 0x9, 1 + x'09'", nil, false)
	require.NoError(t, err)
	require.Equal(t, `[[INT64(10) INT64(10) UINT64(10) UINT64(10)]]`, fmt.Sprintf("%v", qr.Rows))
}

// TestSelectCFC tests validates that cfc vindex plan gets cached and same plan is getting reused.
// This also validates that cache_size is able to calculate the cfc vindex plan size.
func TestSelectCFC(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	_, err := executor.Execute(t.Context(), nil, "TestSelectCFC", session, "select /*vt+ PLANNER=gen4 */ c2 from tbl_cfc where c1 like 'A%'", nil, false)
	require.NoError(t, err)

	timeout := time.After(30 * time.Second)
	for {
		select {
		case <-timeout:
			require.Fail(t, "not able to cache a plan within 30 seconds.")
		case <-time.After(5 * time.Millisecond):
			// should be able to find cache entry before the timeout.
			cacheItems := executor.debugCacheEntries()
			for _, item := range cacheItems {
				if strings.Contains(item.Original, "c2 from tbl_cfc where c1 like") {
					return
				}
			}
		}
	}
}

func TestSelectView(t *testing.T) {
	executor, sbc, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	// add the view to local vschema
	err := executor.vschema.AddView(KsTestSharded, "user_details_view", "select user.id, user_extra.col from user join user_extra on user.id = user_extra.user_id", executor.vm.parser)
	require.NoError(t, err)

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	_, err = executor.Execute(t.Context(), nil, "TestSelectView", session, "select * from user_details_view", nil, false)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           "select id, col from (select `user`.id, user_extra.col from `user`, user_extra where `user`.id = user_extra.user_id) as user_details_view",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, wantQueries, sbc.Queries)

	sbc.Queries = nil
	_, err = executor.Execute(t.Context(), nil, "TestSelectView", session, "select * from user_details_view where id = 2", nil, false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id, col from (select `user`.id, user_extra.col from `user`, user_extra where `user`.id = :id /* INT64 */ and `user`.id = user_extra.user_id) as user_details_view",
		BindVariables: map[string]*querypb.BindVariable{
			"id": sqltypes.Int64BindVariable(2),
		},
	}}
	utils.MustMatch(t, wantQueries, sbc.Queries)

	sbc.Queries = nil
	_, err = executor.Execute(t.Context(), nil, "TestSelectView", session, "select * from user_details_view where id in (1,2,3,4,5)", nil, false)
	require.NoError(t, err)
	bvtg1, _ := sqltypes.BuildBindVariable([]int64{1, 2, 3, 4, 5})
	bvals, _ := sqltypes.BuildBindVariable([]int64{1, 2})
	wantQueries = []*querypb.BoundQuery{{
		Sql: "select id, col from (select `user`.id, user_extra.col from `user`, user_extra where `user`.id in ::__vals and `user`.id = user_extra.user_id) as user_details_view",
		BindVariables: map[string]*querypb.BindVariable{
			"vtg1":   bvtg1,
			"__vals": bvals,
		},
	}}
	utils.MustMatch(t, wantQueries, sbc.Queries)
}

func TestNewWarmingReadsSemaphore(t *testing.T) {
	tests := []struct {
		name        string
		concurrency int
		wantFit     int64 // weight that should fit via TryAcquire
		wantReject  int64 // weight that should be rejected via TryAcquire
	}{
		{
			name:        "zero concurrency blocks all",
			concurrency: 0,
			wantReject:  1,
		},
		{
			name:        "negative concurrency blocks all",
			concurrency: -1,
			wantReject:  1,
		},
		{
			name:        "concurrency 1 fits priority 0",
			concurrency: 1,
			wantFit:     engine.WarmingReadsBaseWeight, // 100
			wantReject:  1,                             // no room left
		},
		{
			name:        "concurrency 500 fits 500 priority-0 reads",
			concurrency: 500,
			wantFit:     500 * engine.WarmingReadsBaseWeight,
			wantReject:  1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sem := newWarmingReadsSemaphore(tc.concurrency)
			require.NotNil(t, sem)
			if tc.wantFit > 0 {
				require.True(t, sem.TryAcquire(tc.wantFit), "expected TryAcquire(%d) to succeed", tc.wantFit)
			}
			if tc.wantReject > 0 {
				require.False(t, sem.TryAcquire(tc.wantReject), "expected TryAcquire(%d) to fail", tc.wantReject)
			}
		})
	}
}

func TestWarmingReads(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	executor, primary, replica := createExecutorEnvWithPrimaryReplicaConn(t, ctx, 100)

	executor.config.Normalize = true
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded})
	// Since queries on the replica will run in a separate go-routine, we need synchronization for the Queries field in the sandboxconn.
	replica.RequireQueriesLocking()

	_, err := executor.Execute(ctx, nil, "TestWarmingReads", session, "select age, city from user", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{
		{Sql: "select age, city from `user`"},
	}
	utils.MustMatch(t, wantQueries, primary.GetQueries())
	primary.ClearQueries()

	waitUntilQueryCount(t, replica, 1)
	wantQueriesReplica := []*querypb.BoundQuery{
		{Sql: "select age, city from `user`/* warming read */"},
	}
	utils.MustMatch(t, wantQueriesReplica, replica.GetQueries())
	replicaOptions := replica.GetOptions()
	require.Len(t, replicaOptions, 1)
	assert.True(t, replicaOptions[0].GetNoResult(), "warming read should set NoResult option")
	replica.ClearOptions()
	replica.ClearQueries()

	_, err = executor.Execute(ctx, nil, "TestWarmingReads", session, "select age, city from user /* already has a comment */ ", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{
		{Sql: "select age, city from `user` /* already has a comment */"},
	}
	utils.MustMatch(t, wantQueries, primary.GetQueries())
	primary.ClearQueries()

	waitUntilQueryCount(t, replica, 1)
	wantQueriesReplica = []*querypb.BoundQuery{
		{Sql: "select age, city from `user` /* already has a comment *//* warming read */"},
	}
	utils.MustMatch(t, wantQueriesReplica, replica.GetQueries())
	replica.ClearQueries()

	_, err = executor.Execute(ctx, nil, "TestSelect", session, "insert into user (age, city) values (5, 'Boston')", map[string]*querypb.BindVariable{}, false)
	waitUntilQueryCount(t, replica, 0)
	require.NoError(t, err)
	require.Nil(t, replica.GetQueries())

	_, err = executor.Execute(ctx, nil, "TestWarmingReads", session, "update user set age=5 where city='Boston'", map[string]*querypb.BindVariable{}, false)
	waitUntilQueryCount(t, replica, 0)
	require.NoError(t, err)
	require.Nil(t, replica.GetQueries())

	_, err = executor.Execute(ctx, nil, "TestWarmingReads", session, "delete from user where city='Boston'", map[string]*querypb.BindVariable{}, false)
	waitUntilQueryCount(t, replica, 0)
	require.NoError(t, err)
	require.Nil(t, replica.GetQueries())
	primary.ClearQueries()

	executor, primary, replica = createExecutorEnvWithPrimaryReplicaConn(t, ctx, 0)
	replica.RequireQueriesLocking()
	_, err = executor.Execute(ctx, nil, "TestWarmingReads", session, "select age, city from user", map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantQueries = []*querypb.BoundQuery{
		{Sql: "select age, city from `user`"},
	}
	utils.MustMatch(t, wantQueries, primary.GetQueries())
	waitUntilQueryCount(t, replica, 0)
	require.Nil(t, replica.GetQueries())
}

// waitUntilQueryCount waits until the number of queries run on the tablet reach the specified count.
func waitUntilQueryCount(t *testing.T, tab *sandboxconn.SandboxConn, count int) {
	t.Helper()
	timeout := time.After(1 * time.Second)
	for {
		select {
		case <-timeout:
			require.Failf(t, "timeout waiting for query count", "Timed out waiting for tablet %v query count to reach %v", topoproto.TabletAliasString(tab.Tablet().Alias), count)
		default:
			time.Sleep(10 * time.Millisecond)
			if len(tab.GetQueries()) == count {
				return
			}
		}
	}
}

func TestMain(m *testing.M) {
	_flag.ParseFlagsForTest()
	os.Exit(m.Run())
}

func TestStreamJoinQuery(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Special setup: Don't use createExecutorEnv.
	cell := "aa"
	hc := discovery.NewFakeHealthCheck(nil)
	u := createSandbox(KsTestUnsharded)
	s := createSandbox(KsTestSharded)
	s.VSchema = executorVSchema
	u.VSchema = unshardedVSchema
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	for _, shard := range shards {
		_ = hc.AddTestTablet(cell, shard, 1, "TestExecutor", shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	defer executor.Close()

	sql := "select u.foo, u.apa, ue.bar, ue.apa from user u join user_extra ue on u.foo = ue.bar"
	result, err := executorStream(ctx, executor, sql)
	require.NoError(t, err)
	wantResult := &sqltypes.Result{
		Fields: append(sandboxconn.SingleRowResult.Fields, sandboxconn.SingleRowResult.Fields...),
	}
	wantRow := append(sandboxconn.StreamRowResult.Rows[0], sandboxconn.StreamRowResult.Rows[0]...)
	for range 64 {
		wantResult.Rows = append(wantResult.Rows, wantRow)
	}
	require.Len(t, result.Rows, len(wantResult.Rows))
	for idx := range 64 {
		utils.MustMatch(t, wantResult.Rows[idx], result.Rows[idx], "mismatched on: ", strconv.Itoa(idx))
	}
}

// TestSysVarGlobalAndSession tests that global and session variables are set correctly.
// It also tests that setting a global variable does not affect the session variable and vice versa.
// Also, test what happens on running select @@global and select @@session for a system variable.
func TestSysVarGlobalAndSession(t *testing.T) {
	executor, sbc1, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{EnableSystemSettings: true, SystemVariables: map[string]string{}})

	sbc1.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("innodb_lock_wait_timeout", "uint64"), "20"),
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("innodb_lock_wait_timeout", "uint64"), "20"),
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("1", "int64")),
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("new", "uint64"), "40"),
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("reserve_execute", "uint64")),
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("@@global.innodb_lock_wait_timeout", "uint64"), "20"),
	})
	qr, err := executorExecSession(t.Context(), executor, session,
		"select @@innodb_lock_wait_timeout", nil)
	require.NoError(t, err)
	require.Equal(t, `[[UINT64(20)]]`, fmt.Sprintf("%v", qr.Rows))

	qr, err = executorExecSession(t.Context(), executor, session,
		"select @@global.innodb_lock_wait_timeout", nil)
	require.NoError(t, err)
	require.Equal(t, `[[UINT64(20)]]`, fmt.Sprintf("%v", qr.Rows))

	_, err = executorExecSession(t.Context(), executor, session,
		"set @@global.innodb_lock_wait_timeout = 120", nil)
	require.NoError(t, err)
	require.Empty(t, session.SystemVariables["innodb_lock_wait_timeout"])

	_, err = executorExecSession(t.Context(), executor, session,
		"set @@innodb_lock_wait_timeout = 40", nil)
	require.NoError(t, err)
	require.Equal(t, "40", session.SystemVariables["innodb_lock_wait_timeout"])

	qr, err = executorExecSession(t.Context(), executor, session,
		"select @@innodb_lock_wait_timeout", nil)
	require.NoError(t, err)
	require.Equal(t, `[[INT64(40)]]`, fmt.Sprintf("%v", qr.Rows))

	qr, err = executorExecSession(t.Context(), executor, session,
		"select @@global.innodb_lock_wait_timeout", nil)
	require.NoError(t, err)
	require.Equal(t, `[[UINT64(20)]]`, fmt.Sprintf("%v", qr.Rows))
}

func BenchmarkSelectMirror(b *testing.B) {
	ctx := context.Background()
	cell := "aa"
	sql := fmt.Sprintf("select id from %s.user where id = 1", KsTestUnsharded)

	currentSandboxMirrorRules := sandboxMirrorRules
	b.Cleanup(func() {
		setSandboxMirrorRules(currentSandboxMirrorRules)
	})

	// Don't use createExecutorEnv. Doesn't work with benchmarks because of
	// utils.EnsureNoLeak.
	createBenchmarkExecutor := func(b *testing.B) (context.Context, *Executor) {
		ctx, cancel := context.WithCancel(ctx)
		b.Cleanup(cancel)
		hc := discovery.NewFakeHealthCheck(nil)
		u := createSandbox(KsTestUnsharded)
		s := createSandbox(KsTestSharded)
		s.VSchema = executorVSchema
		u.VSchema = unshardedVSchema
		serv := newSandboxForCells(ctx, []string{cell})
		resolver := newTestResolver(ctx, hc, serv, cell)
		shards := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
		for _, shard := range shards {
			hc.AddTestTablet(cell, shard, 1, KsTestSharded, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		}
		hc.AddTestTablet(cell, "0", 1, KsTestUnsharded, "0", topodatapb.TabletType_PRIMARY, true, 1, nil)
		return ctx, createExecutor(ctx, serv, cell, resolver)
	}

	for _, percent := range []float32{0, 1, 5, 10, 25, 50, 100} {
		b.Run(fmt.Sprintf("mirror %.2f%%", percent), func(b *testing.B) {
			setSandboxMirrorRules(fmt.Sprintf(`{
				"rules": [
					{
						"from_table": "%s.user",
						"to_table": "%s.user",
						"percent": %.2f
					}
				]
			}`, KsTestUnsharded, KsTestSharded, percent))

			ctx, executor := createBenchmarkExecutor(b)
			session := &vtgatepb.Session{
				TargetString: "@primary",
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				executorExec(ctx, executor, session, sql, nil)
			}
			b.StopTimer()
		})
	}
}

// setupTabletTypePool returns an executor for keyspace ks, whose shard -20
// has a primary, a replica and an rdonly tablet. Sandbox tablets reject a
// target that names another tablet type, or a pool, as vttablet would.
func setupTabletTypePool(t *testing.T, ks string) (context.Context, *Executor, *discovery.FakeHealthCheck, *sandboxconn.SandboxConn, *sandboxconn.SandboxConn, *sandboxconn.SandboxConn) {
	ctx := utils.LeakCheckContext(t)
	cell := "pool"
	hc := discovery.NewFakeHealthCheck(nil)
	t.Cleanup(func() { _ = hc.Close() })
	_ = createSandbox(ks)
	t.Cleanup(func() {
		sandboxMu.Lock()
		delete(ksToSandbox, ks)
		sandboxMu.Unlock()
	})
	serv := newSandboxForCells(ctx, []string{cell})
	resolver := newTestResolver(ctx, hc, serv, cell)
	primary := hc.AddTestTablet(cell, "primary", 1, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	replica := hc.AddTestTablet(cell, "replica", 2, ks, "-20", topodatapb.TabletType_REPLICA, true, 1, nil)
	rdonly := hc.AddTestTablet(cell, "rdonly", 3, ks, "-20", topodatapb.TabletType_RDONLY, true, 1, nil)
	// vttablet seeds its transaction and reserved IDs from the clock, so two
	// tablets don't hand out the same ID. Keep the sandbox tablets apart too.
	for i, sbc := range []*sandboxconn.SandboxConn{primary, replica, rdonly} {
		sbc.TransactionID.Store(int64(i) * 1000)
		sbc.ReserveID.Store(int64(i) * 1000)
	}
	executor := createExecutor(ctx, serv, cell, resolver)
	t.Cleanup(executor.Close)
	return ctx, executor, hc, primary, replica, rdonly
}

func TestSelectTabletTypePool(t *testing.T) {
	ks := "TestTabletTypePool"
	ctx, executor, _, primary, replica, rdonly := setupTabletTypePool(t, ks)

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})
	for _, target := range []string{ks + ":-20@replica,rdonly", ks + ":-20@rdonly,replica"} {
		primary.ExecCount.Store(0)
		replica.ExecCount.Store(0)
		rdonly.ExecCount.Store(0)

		_, err := executor.Execute(ctx, nil, "TestExecute", session, "use `"+target+"`", nil, false)
		require.NoError(t, err)
		for range 100 {
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "select id from t", nil, false)
			require.NoError(t, err)
		}

		assert.Zero(t, primary.ExecCount.Load(), target)
		assert.Positive(t, replica.ExecCount.Load(), target)
		assert.Positive(t, rdonly.ExecCount.Load(), target)
		assert.EqualValues(t, 100, replica.ExecCount.Load()+rdonly.ExecCount.Load(), target)
	}

	_, err := executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@replica,primary`", nil, false)
	require.ErrorContains(t, err, "unsupported tablet type pool replica,primary: only replica,rdonly is supported")
}

func TestTabletTypePoolReadOnlyTransaction(t *testing.T) {
	ks := "TestTabletTypePoolTx"
	ctx, executor, _, primary, replica, rdonly := setupTabletTypePool(t, ks)

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})
	_, err := executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@replica,rdonly`", nil, false)
	require.NoError(t, err)

	// Each transaction stays on the tablet that served its first query, and
	// commits there with that tablet's own type. Rollbacks do the same.
	for i := range 40 {
		end := "commit"
		if i%2 == 1 {
			end = "rollback"
		}
		replicaExecs, rdonlyExecs := replica.ExecCount.Load(), rdonly.ExecCount.Load()
		for _, sql := range []string{"start transaction read only", "select id from t", "select id from t", "select id from t", end} {
			_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
			require.NoError(t, err, sql)
		}
		served := []int64{replica.ExecCount.Load() - replicaExecs, rdonly.ExecCount.Load() - rdonlyExecs}
		assert.ElementsMatch(t, []int64{0, 3}, served)
	}

	assert.Zero(t, primary.ExecCount.Load())
	assert.EqualValues(t, 20, replica.CommitCount.Load()+rdonly.CommitCount.Load())
	assert.EqualValues(t, 20, replica.RollbackCount.Load()+rdonly.RollbackCount.Load())
	assert.Positive(t, replica.CommitCount.Load()+replica.RollbackCount.Load())
	assert.Positive(t, rdonly.CommitCount.Load()+rdonly.RollbackCount.Load())
}

func TestTabletTypePoolReservedConnection(t *testing.T) {
	ks := "TestTabletTypePoolReserved"
	ctx, executor, _, primary, replica, rdonly := setupTabletTypePool(t, ks)

	// A reserved connection stays on the tablet that served its first query,
	// and is released there with that tablet's own type.
	for range 20 {
		session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
		_, err := executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@replica,rdonly`", nil, false)
		require.NoError(t, err)
		replicaExecs, rdonlyExecs := replica.ExecCount.Load(), rdonly.ExecCount.Load()
		for range 3 {
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "select id from t", nil, false)
			require.NoError(t, err)
		}
		served := []int64{replica.ExecCount.Load() - replicaExecs, rdonly.ExecCount.Load() - rdonlyExecs}
		assert.ElementsMatch(t, []int64{0, 3}, served)
		// The shard session names the tablet's own type, and no pool.
		require.Len(t, session.ShardSessions, 1)
		shardSession := session.ShardSessions[0]
		wantType := topodatapb.TabletType_REPLICA
		if shardSession.TabletAlias.Uid == rdonly.Tablet().Alias.Uid {
			wantType = topodatapb.TabletType_RDONLY
		}
		assert.Equal(t, wantType, shardSession.Target.TabletType)
		assert.Empty(t, shardSession.Target.TabletTypes)
		require.NoError(t, executor.CloseSession(ctx, session))
	}

	assert.Zero(t, primary.ExecCount.Load())
	assert.EqualValues(t, 20, replica.ReleaseCount.Load()+rdonly.ReleaseCount.Load())
	assert.Positive(t, replica.ReleaseCount.Load())
	assert.Positive(t, rdonly.ReleaseCount.Load())
}

// A reserved connection on a tablet whose type leaves the pool, such as a
// replica promoted to primary, is not served by that tablet again. The tablet
// rejects the pool's first type, so vtgate reserves a new connection.
func TestTabletTypePoolTabletLeavesPool(t *testing.T) {
	ks := "TestTabletTypePoolLeaves"
	ctx, executor, hc, primary, replica, rdonly := setupTabletTypePool(t, ks)

	// Only the replica can serve the pool until it is promoted.
	rdonlyHealth, err := hc.GetTabletHealthByAlias(rdonly.Tablet().Alias)
	require.NoError(t, err)
	rdonlyHealth.Serving = false

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	_, err = executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@replica,rdonly`", nil, false)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, nil, "TestExecute", session, "select id from t", nil, false)
	require.NoError(t, err)
	require.EqualValues(t, 1, replica.ExecCount.Load())

	// Promote the replica, and make the rdonly tablet serve the pool again.
	replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
	require.NoError(t, err)
	replicaHealth.Target.TabletType = topodatapb.TabletType_PRIMARY
	replica.Tablet().Type = topodatapb.TabletType_PRIMARY
	primaryHealth, err := hc.GetTabletHealthByAlias(primary.Tablet().Alias)
	require.NoError(t, err)
	primaryHealth.Serving = false
	rdonlyHealth.Serving = true

	for range 5 {
		_, err = executor.Execute(ctx, nil, "TestExecute", session, "select id from t", nil, false)
		require.NoError(t, err)
	}

	// The promoted tablet saw one more query, the one it rejected.
	assert.EqualValues(t, 2, replica.ExecCount.Load())
	assert.EqualValues(t, 5, rdonly.ExecCount.Load())

	// vtgate reserved one new connection, kept it in the session for every
	// later query, and releases it when the session closes.
	assert.EqualValues(t, 1, rdonly.ReserveCount.Load())
	require.Len(t, session.ShardSessions, 1)
	require.NoError(t, executor.CloseSession(ctx, session))
	assert.EqualValues(t, 1, rdonly.ReleaseCount.Load())
}

// TestTabletTypePoolTabletLeavesPoolStreaming is TestTabletTypePoolTabletLeavesPool
// for a reserved OLAP session, whose queries stream.
func TestTabletTypePoolTabletLeavesPoolStreaming(t *testing.T) {
	ks := "TestTabletTypePoolLeavesStream"
	ctx, executor, hc, primary, replica, rdonly := setupTabletTypePool(t, ks)

	// Only the replica can serve the pool until it is promoted.
	rdonlyHealth, err := hc.GetTabletHealthByAlias(rdonly.Tablet().Alias)
	require.NoError(t, err)
	rdonlyHealth.Serving = false

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	_, err = executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@replica,rdonly`", nil, false)
	require.NoError(t, err)
	session.Options = &querypb.ExecuteOptions{Workload: querypb.ExecuteOptions_OLAP}
	stream := func() error {
		return executor.StreamExecute(ctx, nil, "TestExecuteStream", session, "select id from t", nil, false, func(*sqltypes.Result) error { return nil })
	}
	require.NoError(t, stream())
	require.EqualValues(t, 1, replica.ExecCount.Load())

	// Promote the replica, and make the rdonly tablet serve the pool again.
	replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
	require.NoError(t, err)
	replicaHealth.Target.TabletType = topodatapb.TabletType_PRIMARY
	replica.Tablet().Type = topodatapb.TabletType_PRIMARY
	primaryHealth, err := hc.GetTabletHealthByAlias(primary.Tablet().Alias)
	require.NoError(t, err)
	primaryHealth.Serving = false
	rdonlyHealth.Serving = true

	for range 5 {
		require.NoError(t, stream())
	}

	// The promoted tablet saw one more query, the one it rejected.
	assert.EqualValues(t, 2, replica.ExecCount.Load())
	assert.EqualValues(t, 5, rdonly.ExecCount.Load())
	assert.Zero(t, primary.ExecCount.Load())

	// vtgate reserved one new connection, kept it in the session for every
	// later query, and releases it when the session closes.
	assert.EqualValues(t, 1, rdonly.ReserveCount.Load())
	require.Len(t, session.ShardSessions, 1)
	require.NoError(t, executor.CloseSession(ctx, session))
	assert.EqualValues(t, 1, rdonly.ReleaseCount.Load())
}

// A reserved connection made through a pool can't serve a target that names
// one tablet type, even the pool's first type: it may be on a tablet of the
// other type. vtgate reserves a new connection for that target, and keeps the
// pool's connection in the session, so closing the session releases both.
func TestTabletTypePoolReservedConnectionSwitchToSingleType(t *testing.T) {
	for _, tc := range []struct {
		pool, single string
	}{
		{pool: "replica,rdonly", single: "replica"},
		{pool: "rdonly,replica", single: "rdonly"},
	} {
		t.Run(tc.pool, func(t *testing.T) {
			ks := "TestTabletTypePoolSwitch" + tc.single
			ctx, executor, hc, primary, replica, rdonly := setupTabletTypePool(t, ks)

			// The pool's connection goes to the tablet whose type the single
			// target doesn't name.
			pooled, other := rdonly, replica
			if tc.single == "rdonly" {
				pooled, other = replica, rdonly
			}
			otherHealth, err := hc.GetTabletHealthByAlias(other.Tablet().Alias)
			require.NoError(t, err)
			otherHealth.Serving = false

			session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@"+tc.pool+"`", nil, false)
			require.NoError(t, err)
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "select id from t", nil, false)
			require.NoError(t, err)
			require.EqualValues(t, 1, pooled.ExecCount.Load())

			otherHealth.Serving = true
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@"+tc.single+"`", nil, false)
			require.NoError(t, err)
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "select id from t", nil, false)
			require.NoError(t, err)

			// The pooled tablet saw no query for the single target.
			assert.EqualValues(t, 1, pooled.ExecCount.Load())
			assert.EqualValues(t, 1, other.ExecCount.Load())
			assert.Len(t, session.ShardSessions, 2)

			require.NoError(t, executor.CloseSession(ctx, session))
			assert.EqualValues(t, 1, pooled.ReleaseCount.Load())
			assert.EqualValues(t, 1, other.ReleaseCount.Load())
			assert.Zero(t, primary.ExecCount.Load())
		})
	}
}

// A reserved connection made through a pool serves a target that names its
// tablet's own type, and the other way around.
func TestTabletTypePoolReservedConnectionSharedWithSingleType(t *testing.T) {
	ks := "TestTabletTypePoolShared"
	ctx, executor, hc, _, replica, rdonly := setupTabletTypePool(t, ks)

	// Only the replica can serve the pool.
	rdonlyHealth, err := hc.GetTabletHealthByAlias(rdonly.Tablet().Alias)
	require.NoError(t, err)
	rdonlyHealth.Serving = false

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	exec := func(sql string) {
		t.Helper()
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		require.NoError(t, err, sql)
	}
	exec("use `" + ks + ":-20@replica,rdonly`")
	exec("select id from t")
	exec("use `" + ks + ":-20@replica`")
	exec("select id from t")
	exec("use `" + ks + ":-20@rdonly,replica`")
	exec("select id from t")

	assert.EqualValues(t, 3, replica.ExecCount.Load())
	assert.EqualValues(t, 1, replica.ReserveCount.Load())
	require.Len(t, session.ShardSessions, 1)
	require.NoError(t, executor.CloseSession(ctx, session))
	assert.EqualValues(t, 1, replica.ReleaseCount.Load())
}

// A shard session names its tablet's type when it was made. If the tablet
// changes to the pool's other type, the tablet rejects the shard session's
// type, as it would for a target that names that one type: a reserved
// connection is made again, and a transaction fails.
func TestTabletTypePoolTabletChangesTypeWithinPool(t *testing.T) {
	for _, tc := range []struct {
		name  string
		begin bool
	}{
		{name: "reserved connection"},
		{name: "read-only transaction", begin: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ks := "TestTabletTypePoolChanges"
			if tc.begin {
				ks += "Tx"
			}
			ctx, executor, hc, _, replica, rdonly := setupTabletTypePool(t, ks)

			// Only the rdonly tablet can serve the pool.
			replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
			require.NoError(t, err)
			replicaHealth.Serving = false

			session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: !tc.begin})
			exec := func(sql string) error {
				_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
				return err
			}
			require.NoError(t, exec("use `"+ks+":-20@replica,rdonly`"))
			if tc.begin {
				require.NoError(t, exec("start transaction read only"))
			}
			require.NoError(t, exec("select id from t"))
			require.EqualValues(t, 1, rdonly.ExecCount.Load())

			// The rdonly tablet becomes a replica, still in the pool.
			rdonlyHealth, err := hc.GetTabletHealthByAlias(rdonly.Tablet().Alias)
			require.NoError(t, err)
			rdonlyHealth.Target.TabletType = topodatapb.TabletType_REPLICA
			rdonly.Tablet().Type = topodatapb.TabletType_REPLICA

			err = exec("select id from t")
			if tc.begin {
				require.ErrorContains(t, err, "VT15001")
				return
			}
			require.NoError(t, err)
			// The tablet rejected the shard session's type, then served the
			// connection reserved again through the pool.
			assert.EqualValues(t, 3, rdonly.ExecCount.Load())
			assert.EqualValues(t, 2, rdonly.ReserveCount.Load())
			require.Len(t, session.ShardSessions, 1)
			assert.Equal(t, topodatapb.TabletType_REPLICA, session.ShardSessions[0].Target.TabletType)
		})
	}
}

// A reserved connection whose tablet leaves the healthcheck is reserved again
// on another tablet in the pool.
func TestTabletTypePoolTabletLeavesHealthcheck(t *testing.T) {
	ks := "TestTabletTypePoolGone"
	ctx, executor, hc, _, replica, rdonly := setupTabletTypePool(t, ks)

	// Only the rdonly tablet can serve the pool.
	replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
	require.NoError(t, err)
	replicaHealth.Serving = false

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	exec := func(sql string) {
		t.Helper()
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		require.NoError(t, err, sql)
	}
	exec("use `" + ks + ":-20@replica,rdonly`")
	exec("select id from t")
	require.EqualValues(t, 1, rdonly.ExecCount.Load())

	hc.RemoveTablet(rdonly.Tablet())
	replicaHealth.Serving = true
	exec("select id from t")

	assert.EqualValues(t, 1, rdonly.ExecCount.Load())
	assert.EqualValues(t, 1, replica.ExecCount.Load())
	require.Len(t, session.ShardSessions, 1)
	assert.Equal(t, replica.Tablet().Alias.Uid, session.ShardSessions[0].TabletAlias.Uid)
	assert.Equal(t, topodatapb.TabletType_REPLICA, session.ShardSessions[0].Target.TabletType)
}

// A lock session made through a pool names its tablet's own type, so later
// lock calls reach that tablet by alias with a type it accepts.
func TestTabletTypePoolLockSession(t *testing.T) {
	ks := "TestTabletTypePoolLock"
	ctx, executor, hc, _, _, _ := setupTabletTypePool(t, ks)
	// Lock functions run in the TestExecutor keyspace.
	replica := hc.AddTestTablet("pool", "lockreplica", 4, KsTestSharded, "-20", topodatapb.TabletType_REPLICA, true, 1, nil)
	rdonly := hc.AddTestTablet("pool", "lockrdonly", 5, KsTestSharded, "-20", topodatapb.TabletType_RDONLY, true, 1, nil)
	rdonly.ReserveID.Store(5000)

	// Only the rdonly tablet can serve the pool.
	replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
	require.NoError(t, err)
	replicaHealth.Serving = false

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})
	exec := func(sql string) {
		t.Helper()
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		require.NoError(t, err, sql)
	}
	exec("use `" + ks + "@replica,rdonly`")
	exec("select get_lock('lock name', 10) from dual")
	require.NotNil(t, session.LockSession)
	assert.Equal(t, topodatapb.TabletType_RDONLY, session.LockSession.Target.TabletType)
	assert.Empty(t, session.LockSession.Target.TabletTypes)

	// The replica serves the pool again, but lock calls stay on the lock
	// session's tablet.
	replicaHealth.Serving = true
	exec("select is_used_lock('lock name') from dual")
	exec("select get_lock('other lock', 10) from dual")
	exec("select release_lock('lock name') from dual")
	assert.EqualValues(t, 1, rdonly.ReserveCount.Load())
	assert.Zero(t, replica.ExecCount.Load())
	assert.EqualValues(t, 4, rdonly.ExecCount.Load())
}

// typeChangingConn runs during while a begin or a reservation is in flight on
// the tablet, after the tablet accepted it.
type typeChangingConn struct {
	*sandboxconn.SandboxConn
	during func()
}

func (c *typeChangingConn) BeginExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, query string, bindVars map[string]*querypb.BindVariable, reservedID int64, options *querypb.ExecuteOptions) (queryservice.TransactionState, *sqltypes.Result, error) {
	state, qr, err := c.SandboxConn.BeginExecute(ctx, session, target, preQueries, query, bindVars, reservedID, options)
	c.during()
	return state, qr, err
}

func (c *typeChangingConn) ReserveExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, query string, bindVars map[string]*querypb.BindVariable, transactionID int64, options *querypb.ExecuteOptions) (queryservice.ReservedState, *sqltypes.Result, error) {
	state, qr, err := c.SandboxConn.ReserveExecute(ctx, session, target, preQueries, query, bindVars, transactionID, options)
	c.during()
	return state, qr, err
}

// A shard session made through a pool names the type its tablet accepted the
// call with, even if the healthcheck sees the tablet change type before vtgate
// records the shard session.
func TestTabletTypePoolTabletChangesDuringCall(t *testing.T) {
	for _, tc := range []struct {
		name  string
		begin bool
		// changedTo is the type the healthcheck sees the tablet change to.
		changedTo topodatapb.TabletType
	}{
		{name: "transaction, tablet promoted", begin: true, changedTo: topodatapb.TabletType_PRIMARY},
		{name: "reserved connection, tablet changes to the pool's other type", changedTo: topodatapb.TabletType_REPLICA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ks := "TestTabletTypePoolDuringCall"
			ctx, executor, hc, _, replica, rdonly := setupTabletTypePool(t, ks)

			// Only the changing rdonly tablet can serve the pool.
			for _, sbc := range []*sandboxconn.SandboxConn{replica, rdonly} {
				th, err := hc.GetTabletHealthByAlias(sbc.Tablet().Alias)
				require.NoError(t, err)
				th.Serving = false
			}
			var conn *typeChangingConn
			hc.AddFakeTablet("pool", "changing", 4, ks, "-20", topodatapb.TabletType_RDONLY, true, 1, nil, func(tablet *topodatapb.Tablet) queryservice.QueryService {
				conn = &typeChangingConn{SandboxConn: sandboxconn.NewSandboxConn(tablet)}
				return conn
			})
			conn.TransactionID.Store(4000)
			conn.ReserveID.Store(4000)
			changed := false
			conn.during = func() {
				if !changed {
					changed = true
					th, err := hc.GetTabletHealthByAlias(conn.Tablet().Alias)
					require.NoError(t, err)
					th.Target.TabletType = tc.changedTo
				}
			}

			session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: !tc.begin})
			exec := func(sql string) {
				t.Helper()
				_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
				require.NoError(t, err, sql)
			}
			exec("use `" + ks + ":-20@replica,rdonly`")
			if tc.begin {
				exec("start transaction read only")
			}
			exec("select id from t")

			require.True(t, changed)
			require.Len(t, session.ShardSessions, 1)
			assert.Equal(t, conn.Tablet().Alias.Uid, session.ShardSessions[0].TabletAlias.Uid)
			assert.Equal(t, topodatapb.TabletType_RDONLY, session.ShardSessions[0].Target.TabletType)
			assert.Empty(t, session.ShardSessions[0].Target.TabletTypes)
		})
	}
}

// A tablet can hold two shard sessions with different types, one made before
// it changed type and one after. When the tablet rejects the older one's type,
// vtgate drops that one and uses the other, which still serves the pool: it
// neither reserves again on every query nor keeps two shard sessions for one
// target.
func TestTabletTypePoolResetFailedShardSession(t *testing.T) {
	ks := "TestTabletTypePoolResetFailed"
	ctx, executor, hc, _, replica, rdonly := setupTabletTypePool(t, ks)

	// Only the rdonly tablet can serve the pool, or the replica type.
	replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
	require.NoError(t, err)
	replicaHealth.Serving = false

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	exec := func(sql string) {
		t.Helper()
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		require.NoError(t, err, sql)
	}
	exec("use `" + ks + ":-20@replica,rdonly`")
	exec("select id from t")
	require.EqualValues(t, 1, rdonly.ReserveCount.Load())

	// The rdonly tablet becomes a replica, and gets a shard session for the
	// replica type too.
	rdonlyHealth, err := hc.GetTabletHealthByAlias(rdonly.Tablet().Alias)
	require.NoError(t, err)
	rdonlyHealth.Target.TabletType = topodatapb.TabletType_REPLICA
	rdonly.Tablet().Type = topodatapb.TabletType_REPLICA
	exec("use `" + ks + ":-20@replica`")
	exec("select id from t")
	require.EqualValues(t, 2, rdonly.ReserveCount.Load())
	require.Len(t, session.ShardSessions, 2)

	// The pool matches the shard session made with the rdonly type first. The
	// tablet rejects that type once, and vtgate drops that shard session.
	exec("use `" + ks + ":-20@replica,rdonly`")
	for range 5 {
		exec("select id from t")
	}
	assert.EqualValues(t, 2, rdonly.ReserveCount.Load())
	require.Len(t, session.ShardSessions, 1)
	assert.Equal(t, topodatapb.TabletType_REPLICA, session.ShardSessions[0].Target.TabletType)

	// The dropped shard session's connection isn't released:
	// https://github.com/vitessio/vitess/issues/22336.
	require.NoError(t, executor.CloseSession(ctx, session))
	assert.EqualValues(t, 1, rdonly.ReleaseCount.Load())
}

// A target that names a pool can match two shard sessions for a shard, one
// made for each type. In a transaction, it uses the one that holds the
// transaction, so the transaction stays on one tablet.
func TestTabletTypePoolTransactionUsesItsShardSession(t *testing.T) {
	ks := "TestTabletTypePoolTxSession"
	ctx, executor, hc, _, replica, rdonly := setupTabletTypePool(t, ks)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	exec := func(sql string) {
		t.Helper()
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		require.NoError(t, err, sql)
	}
	exec("use `" + ks + ":-20@replica`")
	exec("select id from t")
	exec("use `" + ks + ":-20@rdonly`")
	exec("select id from t")
	require.Len(t, session.ShardSessions, 2)

	// The replica leaves the healthcheck. The transaction's first query finds
	// the replica's shard session first, drops it, and begins on the rdonly
	// type's shard session, which still serves the pool.
	hc.RemoveTablet(replica.Tablet())
	exec("use `" + ks + ":-20@replica,rdonly`")
	exec("start transaction read only")
	exec("select id from t")
	exec("select id from t")

	require.Len(t, session.ShardSessions, 1)
	assert.Equal(t, topodatapb.TabletType_RDONLY, session.ShardSessions[0].Target.TabletType)
	assert.NotZero(t, session.ShardSessions[0].TransactionId)
	assert.EqualValues(t, 1, rdonly.ReserveCount.Load())
	exec("commit")
	assert.EqualValues(t, 1, rdonly.CommitCount.Load())
}

// When a pool matches two shard sessions for a shard and the first one's
// connection is lost, vtgate uses the other one instead of reserving a new
// connection. Otherwise the session would hold two shard sessions for one
// target, and a SET would reach only the first.
func TestTabletTypePoolLostConnectionUsesOtherShardSession(t *testing.T) {
	ks := "TestTabletTypePoolLostOther"
	ctx, executor, _, _, replica, rdonly := setupTabletTypePool(t, ks)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	exec := func(sql string) {
		t.Helper()
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		require.NoError(t, err, sql)
	}
	exec("use `" + ks + ":-20@replica`")
	exec("select id from t")
	exec("use `" + ks + ":-20@rdonly`")
	exec("select id from t")
	require.Len(t, session.ShardSessions, 2)

	// The pool matches the replica's shard session first, and its connection
	// is lost.
	exec("use `" + ks + ":-20@replica,rdonly`")
	replica.MustFailCodes[vtrpcpb.Code_UNAVAILABLE] = 1
	exec("select id from t")

	assert.EqualValues(t, 1, replica.ReserveCount.Load())
	assert.EqualValues(t, 1, rdonly.ReserveCount.Load())
	assert.EqualValues(t, 2, rdonly.ExecCount.Load())
	require.Len(t, session.ShardSessions, 1)
	assert.Equal(t, topodatapb.TabletType_RDONLY, session.ShardSessions[0].Target.TabletType)
}

// A targeted SET under a pool runs on one of the session's shard sessions on
// the shard. Each of the others, such as one made for each tablet type of the
// pool, catches up on its next query, under the pool or under one type. Under
// the pool, an rdonly shard session catches up with its own tablet type.
func TestTabletTypePoolTargetedSetCatchesUpEveryShardSession(t *testing.T) {
	ks := "TestTabletTypePoolSet"
	ctx, executor, _, _, replica, rdonly := setupTabletTypePool(t, ks)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true, EnableSystemSettings: true})
	exec := func(sql string) {
		t.Helper()
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		require.NoError(t, err, sql)
	}
	exec("use `" + ks + ":-20@replica`")
	exec("select id from t")
	exec("use `" + ks + ":-20@rdonly`")
	exec("select id from t")
	require.Len(t, session.ShardSessions, 2)

	exec("use `" + ks + ":-20@replica,rdonly`")
	for _, sbc := range []*sandboxconn.SandboxConn{replica, rdonly} {
		sbc.SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("time_zone", "varchar"), "+01:00")})
	}
	exec("set time_zone = '+01:00'")
	sent(replica)
	sent(rdonly)
	reservedID := func(sbc *sandboxconn.SandboxConn) int64 {
		for _, ss := range session.ShardSessions {
			if topoproto.TabletAliasEqual(ss.TabletAlias, sbc.Tablet().Alias) {
				return ss.ReservedId
			}
		}
		return 0
	}

	// Under the pool, the replica's connection fails, and the query runs on
	// the rdonly shard session, which catches up with its own tablet type.
	rdonlyID := reservedID(rdonly)
	replica.MustFailCodes[vtrpcpb.Code_UNAVAILABLE] = 1
	exec("select id from t")
	assert.Equal(t, []sentQuery{
		{sql: "set time_zone = '+01:00'", reservedID: rdonlyID},
		{sql: "select id from t", reservedID: rdonlyID},
	}, sent(rdonly))

	// Under one type, the replica gets the settings too.
	sent(replica)
	exec("use `" + ks + ":-20@replica`")
	exec("select id from t")
	queries := sent(replica)
	require.NotEmpty(t, queries)
	assert.Equal(t, "set time_zone = '+01:00'", queries[0].sql)
	assert.Equal(t, sentQuery{sql: "select id from t", reservedID: reservedID(replica)}, queries[len(queries)-1])
}

// A session pinned to a tablet alias stays on that tablet. If the tablet
// leaves the healthcheck, its reserved connection fails instead of moving to
// another tablet, which the pinned session couldn't use afterwards.
func TestReservedConnectionPinnedTabletLeavesHealthcheck(t *testing.T) {
	ks := "TestReservedPinned"
	ctx, executor, hc, _, replica, _ := setupTabletTypePool(t, ks)
	otherReplica := hc.AddTestTablet("pool", "otherreplica", 4, ks, "-20", topodatapb.TabletType_REPLICA, true, 1, nil)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	exec := func(sql string) error {
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		return err
	}
	require.NoError(t, exec("use `"+ks+":-20@replica|"+topoproto.TabletAliasString(replica.Tablet().Alias)+"`"))
	require.NoError(t, exec("select id from t"))
	require.EqualValues(t, 1, replica.ReserveCount.Load())

	hc.RemoveTablet(replica.Tablet())
	for range 2 {
		require.Error(t, exec("select id from t"))
	}
	assert.Zero(t, otherReplica.ExecCount.Load())
	assert.Zero(t, otherReplica.ReserveCount.Load())
	require.Len(t, session.ShardSessions, 1)
	assert.Equal(t, replica.Tablet().Alias.Uid, session.ShardSessions[0].TabletAlias.Uid)
}

// A shard session made through a pool names the type of the tablet that
// served it, for every action that makes one, streaming or not. Only the
// rdonly tablet serves the pool, whose first type is the replica type.
func TestTabletTypePoolShardSessionTypeOfEachAction(t *testing.T) {
	for _, tc := range []struct {
		name            string
		olap            bool
		reserved, begin bool
	}{
		{name: "begin", begin: true},
		{name: "reserve", reserved: true},
		{name: "reserve and begin", reserved: true, begin: true},
		{name: "streaming begin", olap: true, begin: true},
		{name: "streaming reserve", olap: true, reserved: true},
		{name: "streaming reserve and begin", olap: true, reserved: true, begin: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ks := "TestTabletTypePoolAction" + strings.ReplaceAll(tc.name, " ", "")
			ctx, executor, hc, _, replica, rdonly := setupTabletTypePool(t, ks)

			replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
			require.NoError(t, err)
			replicaHealth.Serving = false

			session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: tc.reserved})
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@replica,rdonly`", nil, false)
			require.NoError(t, err)
			if tc.begin {
				_, err = executor.Execute(ctx, nil, "TestExecute", session, "start transaction read only", nil, false)
				require.NoError(t, err)
			}
			if tc.olap {
				session.Options = &querypb.ExecuteOptions{Workload: querypb.ExecuteOptions_OLAP}
				err = executor.StreamExecute(ctx, nil, "TestExecuteStream", session, "select id from t", nil, false, func(*sqltypes.Result) error { return nil })
			} else {
				_, err = executor.Execute(ctx, nil, "TestExecute", session, "select id from t", nil, false)
			}
			require.NoError(t, err)

			require.Len(t, session.ShardSessions, 1)
			shardSession := session.ShardSessions[0]
			assert.Equal(t, rdonly.Tablet().Alias.Uid, shardSession.TabletAlias.Uid)
			assert.Equal(t, topodatapb.TabletType_RDONLY, shardSession.Target.TabletType)
			assert.Empty(t, shardSession.Target.TabletTypes)
			assert.Equal(t, tc.begin, shardSession.TransactionId != 0)
			assert.Equal(t, tc.reserved, shardSession.ReservedId != 0)
		})
	}
}

// A transaction that begins on a lost reserved connection reserves and begins
// again through the pool. The new shard session names the type of the tablet
// that served it, which need not be the lost connection's tablet.
func TestTabletTypePoolBeginOnLostReservedConnection(t *testing.T) {
	for _, olap := range []bool{false, true} {
		t.Run(fmt.Sprintf("olap=%t", olap), func(t *testing.T) {
			ks := fmt.Sprintf("TestTabletTypePoolBeginLost%t", olap)
			ctx, executor, hc, _, replica, rdonly := setupTabletTypePool(t, ks)

			replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
			require.NoError(t, err)
			replicaHealth.Serving = false

			session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "use `"+ks+":-20@replica,rdonly`", nil, false)
			require.NoError(t, err)
			if olap {
				session.Options = &querypb.ExecuteOptions{Workload: querypb.ExecuteOptions_OLAP}
			}
			query := func() error {
				if olap {
					return executor.StreamExecute(ctx, nil, "TestExecuteStream", session, "select id from t", nil, false, func(*sqltypes.Result) error { return nil })
				}
				_, err := executor.Execute(ctx, nil, "TestExecute", session, "select id from t", nil, false)
				return err
			}
			require.NoError(t, query())
			require.EqualValues(t, 1, rdonly.ReserveCount.Load())

			// The rdonly tablet loses the connection, and only the replica
			// serves the pool now.
			_, err = executor.Execute(ctx, nil, "TestExecute", session, "start transaction read only", nil, false)
			require.NoError(t, err)
			rdonly.MustFailCodes[vtrpcpb.Code_UNAVAILABLE] = 1
			rdonlyHealth, err := hc.GetTabletHealthByAlias(rdonly.Tablet().Alias)
			require.NoError(t, err)
			rdonlyHealth.Serving = false
			replicaHealth.Serving = true
			require.NoError(t, query())
			assert.EqualValues(t, 1, rdonly.ReserveCount.Load())
			assert.EqualValues(t, 1, replica.ReserveCount.Load())

			require.Len(t, session.ShardSessions, 1)
			shardSession := session.ShardSessions[0]
			assert.NotZero(t, shardSession.TransactionId)
			assert.Equal(t, replica.Tablet().Alias.Uid, shardSession.TabletAlias.Uid)
			assert.Equal(t, topodatapb.TabletType_REPLICA, shardSession.Target.TabletType)
			assert.Empty(t, shardSession.Target.TabletTypes)
		})
	}
}

// A session pinned to a tablet alias stays on that tablet when the tablet
// rejects its reserved connection's type, rather than reserving again on
// another tablet that the pinned session couldn't use afterwards.
func TestReservedConnectionPinnedTabletChangesType(t *testing.T) {
	ks := "TestReservedPinnedType"
	ctx, executor, hc, _, replica, _ := setupTabletTypePool(t, ks)
	otherReplica := hc.AddTestTablet("pool", "otherreplica", 4, ks, "-20", topodatapb.TabletType_REPLICA, true, 1, nil)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	exec := func(sql string) error {
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		return err
	}
	require.NoError(t, exec("use `"+ks+":-20@replica|"+topoproto.TabletAliasString(replica.Tablet().Alias)+"`"))
	require.NoError(t, exec("select id from t"))
	require.EqualValues(t, 1, replica.ReserveCount.Load())

	// The pinned tablet becomes an rdonly tablet.
	replicaHealth, err := hc.GetTabletHealthByAlias(replica.Tablet().Alias)
	require.NoError(t, err)
	replicaHealth.Target.TabletType = topodatapb.TabletType_RDONLY
	replica.Tablet().Type = topodatapb.TabletType_RDONLY

	for range 2 {
		require.ErrorContains(t, exec("select id from t"), "wrong tablet type")
	}
	assert.Zero(t, otherReplica.ReserveCount.Load())
	assert.Zero(t, otherReplica.ExecCount.Load())
	require.Len(t, session.ShardSessions, 1)
	assert.Equal(t, replica.Tablet().Alias.Uid, session.ShardSessions[0].TabletAlias.Uid)
}

// A shard session of a tablet type this vtgate doesn't allow, such as one
// carried from another vtgate, is refused, under a pool or its own type,
// rather than reached by alias past --allowed-tablet-types.
func TestTabletTypePoolDisallowedShardSession(t *testing.T) {
	ks := "TestTabletTypePoolDisallowed"
	ctx, executor, _, _, replica, rdonly := setupTabletTypePool(t, ks)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, InReservedConn: true})
	exec := func(sql string) error {
		_, err := executor.Execute(ctx, nil, "TestExecute", session, sql, nil, false)
		return err
	}
	require.NoError(t, exec("use `"+ks+":-20@rdonly`"))
	require.NoError(t, exec("select id from t"))
	require.EqualValues(t, 1, rdonly.ExecCount.Load())

	discovery.AllowedTabletTypes = []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA}
	defer func() { discovery.AllowedTabletTypes = nil }()

	for _, target := range []string{"replica,rdonly", "rdonly"} {
		require.NoError(t, exec("use `"+ks+":-20@"+target+"`"))
		require.ErrorContains(t, exec("select id from t"), "not part of the allowed tablet types", target)
	}
	assert.EqualValues(t, 1, rdonly.ExecCount.Load())
	assert.Zero(t, replica.ExecCount.Load())
}
