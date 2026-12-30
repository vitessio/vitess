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

package tabletserver

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/streamlog"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/sync2"
	"vitess.io/vitess/go/vt/callerid"
	"vitess.io/vitess/go/vt/callinfo"
	"vitess.io/vitess/go/vt/callinfo/fakecallinfo"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sidecardb"
	"vitess.io/vitess/go/vt/tableacl"
	"vitess.io/vitess/go/vt/tableacl/simpleacl"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/planbuilder"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/rules"
	eschema "vitess.io/vitess/go/vt/vttablet/tabletserver/schema"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tx"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/txthrottler"

	querypb "vitess.io/vitess/go/vt/proto/query"
	tableaclpb "vitess.io/vitess/go/vt/proto/tableacl"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// TestQueryExecutorRefusesVersionedCommentInClientText checks that VTTablet
// refuses client text with a versioned comment for each plan that it sends to
// MySQL as written. The parser and the server can disagree on whether a
// versioned comment applies, so MySQL could run a statement other than the
// one VTTablet planned.
func TestQueryExecutorRefusesVersionedCommentInClientText(t *testing.T) {
	testcases := []struct {
		query    string
		planWant string
		// inTxOnly is set for plans that only run in a transaction.
		inTxOnly bool
		// inTxErr overrides the error expected in a transaction.
		inTxErr string
	}{
		{query: "show /*!99999 select 1 */ grants", planWant: "OtherRead"},
		{query: "repair /*!99999 select 1 */ table test_table", planWant: "OtherAdmin"},
		{query: "alter table test_table /*!99999 select 1 */ foo", planWant: "DDL", inTxErr: "DDL statement executed inside a transaction"},
		// The parser reads this as a partial DDL, so VTTablet sends it as
		// written, and only the raw-text check keeps the MariaDB comment from
		// reaching MySQL.
		{query: "alter table test_table /*M! rename to secret */ foo", planWant: "DDL", inTxErr: "DDL statement executed inside a transaction"},
		{query: "load data /*!99999 select 1 */ infile 'x' into table test_table", planWant: "Load"},
		{query: "unlock /*!99999 select 1 */ tables", planWant: "UnlockTables", inTxOnly: true},
	}
	for _, tcase := range testcases {
		t.Run(tcase.query, func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			t.Cleanup(db.Close)
			db.AddQuery(tcase.query, &sqltypes.Result{})
			ctx := t.Context()
			tsv := newTestTabletServer(ctx, noFlags, db)
			t.Cleanup(tsv.StopService)

			if !tcase.inTxOnly {
				qre := newTestQueryExecutor(ctx, tsv, tcase.query, 0)
				assert.Equal(t, tcase.planWant, qre.plan.PlanID.String())
				_, err := qre.Execute()
				require.ErrorContains(t, err, "versioned comments are not supported")

				qre = newTestQueryExecutorStreaming(ctx, tsv, tcase.query, 0)
				err = qre.Stream(func(*sqltypes.Result) error { return nil })
				require.ErrorContains(t, err, "versioned comments are not supported")
			}

			target := tsv.sm.Target()
			state, err := tsv.Begin(ctx, nil, target, nil)
			require.NoError(t, err)
			qre := newTestQueryExecutor(ctx, tsv, tcase.query, state.TransactionID)
			assert.Equal(t, tcase.planWant, qre.plan.PlanID.String())
			_, err = qre.Execute()
			inTxErr := tcase.inTxErr
			if inTxErr == "" {
				inTxErr = "versioned comments are not supported"
			}
			require.ErrorContains(t, err, inTxErr)
			_, err = tsv.Rollback(ctx, target, state.TransactionID)
			require.NoError(t, err)

			assert.Zero(t, db.GetQueryCalledNum(tcase.query), "query log: %s", db.QueryLog())
		})
	}
}

// TestQueryExecutorSendsShowEngineAsParsed checks that VTTablet sends SHOW
// ENGINE as generated from the parsed statement, not as the client wrote it,
// so that it doesn't refuse the versioned comment in the form that Percona
// Toolkit and innotop send.
func TestQueryExecutorSendsShowEngineAsParsed(t *testing.T) {
	testcases := []struct {
		query string
		want  string
	}{
		{query: "show /*!40100 ENGINE*/ INNODB STATUS", want: "show engine `INNODB` status"},
		{query: "show engine innodb /*!99999 select 1 */ status", want: "show engine `innodb` status"},
		{query: "show engine innodb mutex /*M! , 1 */", want: "show engine `innodb` mutex"},
	}
	for _, tcase := range testcases {
		t.Run(tcase.query, func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			t.Cleanup(db.Close)
			db.AddQuery(tcase.want, &sqltypes.Result{})
			ctx := t.Context()
			tsv := newTestTabletServer(ctx, noFlags, db)
			t.Cleanup(tsv.StopService)

			qre := newTestQueryExecutor(ctx, tsv, tcase.query, 0)
			assert.Equal(t, "OtherRead", qre.plan.PlanID.String())
			_, err := qre.Execute()
			require.NoError(t, err)

			qre = newTestQueryExecutorStreaming(ctx, tsv, tcase.query, 0)
			require.NoError(t, qre.Stream(func(*sqltypes.Result) error { return nil }))

			target := tsv.sm.Target()
			state, err := tsv.Begin(ctx, nil, target, nil)
			require.NoError(t, err)
			qre = newTestQueryExecutor(ctx, tsv, tcase.query, state.TransactionID)
			_, err = qre.Execute()
			require.NoError(t, err)
			_, err = tsv.Rollback(ctx, target, state.TransactionID)
			require.NoError(t, err)

			assert.Equal(t, 3, db.GetQueryCalledNum(tcase.want), "query log: %s", db.QueryLog())
		})
	}
}

// TestCheckForwardedText checks which comment markers make VTTablet refuse
// text that it would send to MySQL as written.
func TestCheckForwardedText(t *testing.T) {
	for sql, refused := range map[string]bool{
		"show grants":                         false,
		"show /* plain */ grants":             false,
		"show /*+ hint */ grants":             false,
		"show /*!99999 select 1 */ grants":    true,
		"show /*M! , (select 1) */ grants":    true,
		"show /*M!, (select 1) */ grants":     true,
		"show /*M!100000 select 1 */ grants":  true,
		"load data infile 'x/*!y' into table": true,
	} {
		t.Run(sql, func(t *testing.T) {
			err := checkForwardedText(sql)
			if !refused {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "versioned comments are not supported")
			assert.Equal(t, vterrors.NotSupportedYet, vterrors.ErrState(err))
		})
	}
}

// TestQueryExecutorOnlineDDLBeforeForwardedTextCheck checks that execDDL hands
// an online DDL statement to the online DDL branch before it checks the
// statement's text for versioned comments: a migration is submitted from the
// parsed statement, never sent to MySQL as written. With online DDL disabled
// here, the statement gets online DDL's own error rather than the versioned
// comment refusal. (With online DDL enabled, SubmitMigration would refuse this
// partially parsed statement anyway.)
func TestQueryExecutorOnlineDDLBeforeForwardedTextCheck(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	t.Cleanup(db.Close)
	ctx := t.Context()
	tsv := newTestTabletServer(ctx, disableOnlineDDL, db)
	t.Cleanup(tsv.StopService)

	uuid, err := schema.CreateOnlineDDLUUID()
	require.NoError(t, err)
	directive := func(value string) string {
		return strconv.Quote(hex.EncodeToString([]byte(value)))
	}
	query := fmt.Sprintf("alter /*vt+ uuid=%s context=%s table=%s strategy=%s options=%s */ table test_table /*!99999 select 1 */ foo",
		directive(uuid), directive("test"), directive("test_table"), directive("vitess"), directive(""))
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	assert.Equal(t, "DDL", qre.plan.PlanID.String())
	_, err = qre.Execute()
	require.EqualError(t, err, "online DDL is disabled")
}

func TestQueryExecutorPlans(t *testing.T) {
	type dbResponse struct {
		query  string
		result *sqltypes.Result
	}

	dmlResult := &sqltypes.Result{
		RowsAffected: 1,
	}
	fields := sqltypes.MakeTestFields("a|b", "int64|varchar")
	selectResult := sqltypes.MakeTestResult(fields, "1|aaa")
	emptyResult := &sqltypes.Result{}

	// The queries are run both in and outside a transaction.
	testcases := []struct {
		// input is the input query.
		input string
		// passThrough specifies if planbuilder.PassthroughDML must be set.
		passThrough bool
		inDMLExec   bool
		// dbResponses specifies the list of queries and responses to add to the fake db.
		dbResponses []dbResponse
		// resultWant is the result we want.
		resultWant *sqltypes.Result
		// planWant is the PlanType we want to see built.
		planWant string
		// logWant is the log of queries we expect to be executed.
		logWant string
		// inTxWant is the query log we expect if we're in a transation.
		// If empty, then we should expect the same as logWant.
		inTxWant string
		// errorWant is the error we expect to get, if any, and should be nil if no error should be returned
		errorWant    string
		onlyInTxErr  bool
		outsideTxErr bool
		// TxThrottler allows the test case to override the transaction throttler
		txThrottler txthrottler.TxThrottler
	}{
		{
			input: "select * from t",
			dbResponses: []dbResponse{{
				query:  "select * from t limit 10001",
				result: selectResult,
			}},
			resultWant: selectResult,
			planWant:   "Select",
			logWant:    "select * from t limit 10001",
			inTxWant:   "select * from t limit 10001",
		}, {
			input: "select * from t limit 1",
			dbResponses: []dbResponse{{
				query:  "select * from t limit 1",
				result: selectResult,
			}},
			resultWant: selectResult,
			planWant:   "Select",
			logWant:    "select * from t limit 1",
			inTxWant:   "select * from t limit 1",
		}, {
			// vtgate sends release_lock as a plain execute when the session
			// holds no locks; it must run on a pooled connection like an
			// ordinary select.
			input: "select release_lock('foo') from dual",
			dbResponses: []dbResponse{{
				query:  "select release_lock('foo') from dual limit 10001",
				result: selectResult,
			}},
			resultWant: selectResult,
			planWant:   "SelectLockFunc",
			logWant:    "select release_lock('foo') from dual limit 10001",
			inTxWant:   "select release_lock('foo') from dual limit 10001",
		}, {
			input: "show engines",
			dbResponses: []dbResponse{{
				query:  "show engines",
				result: dmlResult,
			}},
			resultWant: dmlResult,
			planWant:   "Show",
			logWant:    "show engines",
		}, {
			input: "repair t",
			dbResponses: []dbResponse{{
				query:  "repair t",
				result: dmlResult,
			}},
			resultWant: dmlResult,
			planWant:   "OtherAdmin",
			logWant:    "repair t",
		}, {
			input: "insert into test_table(a) values(1)",
			dbResponses: []dbResponse{{
				query:  "insert into test_table(a) values (1)",
				result: dmlResult,
			}},
			resultWant: dmlResult,
			planWant:   "Insert",
			logWant:    "insert into test_table(a) values (1)",
		}, {
			input: "replace into test_table(a) values(1)",
			dbResponses: []dbResponse{{
				query:  "replace into test_table(a) values (1)",
				result: dmlResult,
			}},
			resultWant: dmlResult,
			planWant:   "Insert",
			logWant:    "replace into test_table(a) values (1)",
		}, {
			input: "update test_table set a=1",
			dbResponses: []dbResponse{{
				query:  "update test_table set a = 1 limit 10001",
				result: dmlResult,
			}},
			resultWant: dmlResult,
			planWant:   "UpdateLimit",
			// The UpdateLimit query will not use autocommit because
			// it needs to roll back on failure.
			logWant:  "begin; update test_table set a = 1 limit 10001; commit",
			inTxWant: "update test_table set a = 1 limit 10001",
		}, {
			input:       "select a, b from test_table",
			passThrough: true,
			inDMLExec:   true,
			dbResponses: []dbResponse{{
				query:  "select a, b from test_table",
				result: selectResult,
			}},
			resultWant:   selectResult,
			planWant:     "SelectNoLimit",
			logWant:      "select a, b from test_table",
			outsideTxErr: true,
			errorWant:    "[BUG] SelectNoLimit unexpected plan type",
		}, {
			input:       "update test_table set a=1",
			passThrough: true,
			dbResponses: []dbResponse{{
				query:  "update test_table set a = 1",
				result: dmlResult,
			}},
			resultWant: dmlResult,
			planWant:   "Update",
			logWant:    "update test_table set a = 1",
		}, {
			input: "delete from test_table",
			dbResponses: []dbResponse{{
				query:  "delete from test_table limit 10001",
				result: dmlResult,
			}},
			resultWant: dmlResult,
			planWant:   "DeleteLimit",
			// The DeleteLimit query will not use autocommit because
			// it needs to roll back on failure.
			logWant:  "begin; delete from test_table limit 10001; commit",
			inTxWant: "delete from test_table limit 10001",
		}, {
			input:       "delete from test_table",
			passThrough: true,
			dbResponses: []dbResponse{{
				query:  "delete from test_table",
				result: dmlResult,
			}},
			resultWant: dmlResult,
			planWant:   "Delete",
			logWant:    "delete from test_table",
		}, {
			input: "alter table test_table add zipcode int",
			dbResponses: []dbResponse{{
				query:  "alter table test_table add column zipcode int",
				result: dmlResult,
			}},
			resultWant:  dmlResult,
			planWant:    "DDL",
			logWant:     "alter table test_table add column zipcode int",
			onlyInTxErr: true,
			errorWant:   "DDL statement executed inside a transaction",
		}, {
			// Temporary-table DDL gets no implicit commit in MySQL, so unlike
			// ordinary DDL it is allowed inside an open transaction and runs
			// on the transaction's connection.
			input: "create temporary table temp_t(id bigint)",
			dbResponses: []dbResponse{{
				query:  "create temporary table temp_t (\n\tid bigint\n)",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "DDL",
			logWant:    "create temporary table temp_t (\n\tid bigint\n)",
			inTxWant:   "create temporary table temp_t (\n\tid bigint\n)",
		}, {
			input: "savepoint a",
			dbResponses: []dbResponse{{
				query:  "savepoint a",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "Savepoint",
			logWant:    "savepoint a",
			inTxWant:   "savepoint a",
		}, {
			input: "create index a on user(id)",
			dbResponses: []dbResponse{{
				query:  "alter table `user` add key a (id)",
				result: emptyResult,
			}},
			resultWant:  emptyResult,
			planWant:    "DDL",
			logWant:     "alter table `user` add key a (id)",
			inTxWant:    "alter table `user` add key a (id)",
			onlyInTxErr: true,
			errorWant:   "DDL statement executed inside a transaction",
		}, {
			input: "create index a on user(id1 + id2)",
			dbResponses: []dbResponse{{
				query:  "create index a on user(id1 + id2)",
				result: emptyResult,
			}},
			resultWant:  emptyResult,
			planWant:    "DDL",
			logWant:     "create index a on user(id1 + id2)",
			inTxWant:    "create index a on user(id1 + id2)",
			onlyInTxErr: true,
			errorWant:   "DDL statement executed inside a transaction",
		}, {
			// Savepoint statements are sent as Vitess parsed them, so a
			// comment that MySQL would lex differently never reaches it.
			input: "savepoint /*!99999 select 1 */ a",
			dbResponses: []dbResponse{{
				query:  "savepoint a",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "Savepoint",
			logWant:    "savepoint a",
			inTxWant:   "savepoint a",
		}, {
			input: "ROLLBACK work to SAVEPOINT /*!99999 select 1 */ a",
			dbResponses: []dbResponse{{
				query:  "rollback to a",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "RollbackSavepoint",
			logWant:    "rollback to a",
			inTxWant:   "rollback to a",
		}, {
			input: "RELEASE savepoint /*!99999 select 1 */ a",
			dbResponses: []dbResponse{{
				query:  "release savepoint a",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "Release",
			logWant:    "release savepoint a",
			inTxWant:   "release savepoint a",
		}, {
			// FLUSH is sent as generated from the AST, as on the streaming
			// path, so a versioned comment in the client's text is fine.
			input: "flush /*!99999 select 1 */ tables test_table",
			dbResponses: []dbResponse{{
				query:  "flush tables test_table",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "Flush",
			logWant:    "flush tables test_table",
			inTxWant:   "flush tables test_table",
		}, {
			input: "show create database db_name",
			dbResponses: []dbResponse{{
				query:  "show create database ks",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "Show",
			logWant:    "show create database ks",
		}, {
			input: "show create database mysql",
			dbResponses: []dbResponse{{
				query:  "show create database mysql",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "Show",
			logWant:    "show create database mysql",
		}, {
			input: "show create table mysql.user",
			dbResponses: []dbResponse{{
				query:  "show create table mysql.`user`",
				result: emptyResult,
			}},
			resultWant: emptyResult,
			planWant:   "Show",
			logWant:    "show create table mysql.`user`",
		}, {
			input: "update test_table set a=1",
			dbResponses: []dbResponse{{
				query:  "update test_table set a = 1 limit 10001",
				result: dmlResult,
			}},
			errorWant:   "Transaction throttled",
			txThrottler: &mockTxThrottler{true},
		}, {
			input:       "update test_table set a=1",
			passThrough: true,
			dbResponses: []dbResponse{{
				query:  "update test_table set a = 1 limit 10001",
				result: dmlResult,
			}},
			errorWant:   "Transaction throttled",
			txThrottler: &mockTxThrottler{true},
		},
	}
	for _, tcase := range testcases {
		t.Run(tcase.input, func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			defer db.Close()
			for _, dbr := range tcase.dbResponses {
				db.AddQuery(dbr.query, dbr.result)
			}
			ctx := t.Context()
			tsv := newTestTabletServer(ctx, noFlags, db)
			if tcase.txThrottler != nil {
				tsv.txThrottler = tcase.txThrottler
			}
			tsv.config.DB.DBName = "ks"
			defer tsv.StopService()

			tsv.SetPassthroughDMLs(tcase.passThrough)

			// Test outside a transaction.
			qre := newTestQueryExecutorWithRowsLimit(ctx, tsv, tcase.input, 0, tcase.passThrough && tcase.inDMLExec)
			got, err := qre.Execute()
			if tcase.outsideTxErr || (tcase.errorWant != "" && !tcase.onlyInTxErr) {
				require.EqualError(t, err, tcase.errorWant)
			} else {
				require.NoError(t, err, tcase.input)
				assert.Equal(t, tcase.resultWant, got, tcase.input)
				assert.Equal(t, tcase.planWant, qre.logStats.PlanType, tcase.input)
				assert.Equal(t, tcase.logWant, qre.logStats.RewrittenSQL(), tcase.input)
			}
			// Wait for the existing query to be processed by the cache
			time.Sleep(100 * time.Millisecond)

			// Test inside a transaction.
			target := tsv.sm.Target()
			state, err := tsv.Begin(ctx, nil, target, nil)
			if !tcase.outsideTxErr && tcase.errorWant != "" && !tcase.onlyInTxErr {
				require.EqualError(t, err, tcase.errorWant)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, state.TabletAlias, "alias should not be nil")
			assert.Equal(t, tsv.alias, state.TabletAlias, "Wrong alias returned by Begin")
			defer tsv.Commit(ctx, target, state.TransactionID)

			qre = newTestQueryExecutorWithRowsLimit(ctx, tsv, tcase.input, state.TransactionID, tcase.passThrough && tcase.inDMLExec)
			got, err = qre.Execute()
			if tcase.onlyInTxErr {
				require.EqualError(t, err, tcase.errorWant)
				return
			}
			require.NoError(t, err, tcase.input)
			assert.Equal(t, tcase.resultWant, got, "in tx: %v", tcase.input)
			assert.Equal(t, tcase.planWant, qre.logStats.PlanType, "in tx: %v", tcase.input)
			want := tcase.logWant
			if tcase.inTxWant != "" {
				want = tcase.inTxWant
			}
			assert.Equal(t, want, qre.logStats.RewrittenSQL(), "in tx: %v", tcase.input)
		})
	}
}

func TestQueryExecutorQueryAnnotation(t *testing.T) {
	type dbResponse struct {
		query  string
		result *sqltypes.Result
	}

	fields := sqltypes.MakeTestFields("a|b", "int64|varchar")
	selectResult := sqltypes.MakeTestResult(fields, "1|aaa")

	testcases := []struct {
		// input is the input query.
		input string
		// passThrough specifies if planbuilder.PassthroughDML must be set.
		passThrough bool
		// dbResponses specifes the list of queries and responses to add to the fake db.
		dbResponses []dbResponse
		// resultWant is the result we want.
		resultWant *sqltypes.Result
		// planWant is the PlanType we want to see built.
		planWant string
		// logWant is the log of queries we expect to be executed.
		logWant string
		// If empty, then we should expect the same as logWant.
		inTxWant string
		// principal is the effective caller principal. If empty, the
		// immediate caller username is used in the annotation.
		principal string
	}{{
		input: "select * from t",
		dbResponses: []dbResponse{{
			query:  "select * from t limit 10001",
			result: selectResult,
		}, {
			query:  "/* u1@PRIMARY */ select * from t limit 10001",
			result: selectResult,
		}},
		resultWant: selectResult,
		planWant:   "Select",
		logWant:    "/* u1@PRIMARY */ select * from t limit 10001",
		inTxWant:   "/* u1@PRIMARY */ select * from t limit 10001",
	}, {
		input: "select * from t",
		dbResponses: []dbResponse{{
			query:  "select * from t limit 10001",
			result: selectResult,
		}, {
			query:  "/* app-user_1@example.com@PRIMARY */ select * from t limit 10001",
			result: selectResult,
		}},
		resultWant: selectResult,
		planWant:   "Select",
		logWant:    "/* app-user_1@example.com@PRIMARY */ select * from t limit 10001",
		principal:  "app-user_1@example.com",
	}, {
		// A principal that closes the comment must not replace the query: its
		// "*/" is escaped.
		input: "select * from t",
		dbResponses: []dbResponse{{
			query:  "select * from t limit 10001",
			result: selectResult,
		}, {
			query:  "/* *\\/ select * from secret -- @PRIMARY */ select * from t limit 10001",
			result: selectResult,
		}},
		resultWant: selectResult,
		planWant:   "Select",
		logWant:    "/* *\\/ select * from secret -- @PRIMARY */ select * from t limit 10001",
		principal:  "*/ select * from secret -- ",
	}}
	for _, tcase := range testcases {
		t.Run(tcase.input, func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			defer db.Close()
			for _, dbr := range tcase.dbResponses {
				db.AddQuery(dbr.query, dbr.result)
			}
			callerID := &querypb.VTGateCallerID{
				Username: "u1",
			}
			var effectiveCallerID *vtrpcpb.CallerID
			if tcase.principal != "" {
				effectiveCallerID = &vtrpcpb.CallerID{Principal: tcase.principal}
			}
			ctx := callerid.NewContext(t.Context(), effectiveCallerID, callerID)
			tsv := newTestTabletServer(ctx, noFlags, db)
			tsv.config.DB.DBName = "ks"
			tsv.config.AnnotateQueries = true
			defer tsv.StopService()

			tsv.SetPassthroughDMLs(tcase.passThrough)

			// Test outside a transaction.
			qre := newTestQueryExecutor(ctx, tsv, tcase.input, 0)
			got, err := qre.Execute()
			require.NoError(t, err, tcase.input)
			assert.Equal(t, tcase.resultWant, got, tcase.input)
			assert.Equal(t, tcase.planWant, qre.logStats.PlanType, tcase.input)
			assert.Equal(t, tcase.logWant, qre.logStats.RewrittenSQL(), tcase.input)

			// Wait for the existing query to be processed by the cache
			time.Sleep(100 * time.Millisecond)

			// Test inside a transaction.
			target := tsv.sm.Target()
			state, err := tsv.Begin(ctx, nil, target, nil)
			require.NoError(t, err)
			require.NotNil(t, state.TabletAlias, "alias should not be nil")
			assert.Equal(t, tsv.alias, state.TabletAlias, "Wrong alias returned by Begin")
			defer tsv.Commit(ctx, target, state.TransactionID)

			qre = newTestQueryExecutor(ctx, tsv, tcase.input, state.TransactionID)
			got, err = qre.Execute()
			require.NoError(t, err, tcase.input)
			assert.Equal(t, tcase.resultWant, got, "in tx: %v", tcase.input)
			assert.Equal(t, tcase.planWant, qre.logStats.PlanType, "in tx: %v", tcase.input)
			want := tcase.logWant
			if tcase.inTxWant != "" {
				want = tcase.inTxWant
			}
			assert.Equal(t, want, qre.logStats.RewrittenSQL(), "in tx: %v", tcase.input)
		})
	}
}

// TestQueryExecutorSelectImpossible is separate because it's a special case
// because the "in transaction" case is a no-op.
func TestQueryExecutorSelectImpossible(t *testing.T) {
	type dbResponse struct {
		query  string
		result *sqltypes.Result
	}

	fields := sqltypes.MakeTestFields("a|b", "int64|varchar")
	fieldResult := sqltypes.MakeTestResult(fields)

	testcases := []struct {
		input       string
		dbResponses []dbResponse
		resultWant  *sqltypes.Result
		planWant    string
		logWant     string
		inTxWant    string
	}{{
		input: "select * from t where 1 != 1",
		dbResponses: []dbResponse{{
			query:  "select * from t where 1 != 1 limit 10001",
			result: fieldResult,
		}},
		resultWant: fieldResult,
		planWant:   "SelectImpossible",
		logWant:    "select * from t where 1 != 1 limit 10001",
		inTxWant:   "select * from t where 1 != 1 limit 10001",
	}}
	for _, tcase := range testcases {
		func() {
			db := setUpQueryExecutorTest(t)
			defer db.Close()
			for _, dbr := range tcase.dbResponses {
				db.AddQuery(dbr.query, dbr.result)
			}
			ctx := t.Context()
			tsv := newTestTabletServer(ctx, noFlags, db)
			defer tsv.StopService()

			qre := newTestQueryExecutor(ctx, tsv, tcase.input, 0)
			got, err := qre.Execute()
			require.NoError(t, err, tcase.input)
			assert.Equal(t, tcase.resultWant, got, tcase.input)
			assert.Equal(t, tcase.planWant, qre.logStats.PlanType, tcase.input)
			assert.Equal(t, tcase.logWant, qre.logStats.RewrittenSQL(), tcase.input)
			target := tsv.sm.Target()
			state, err := tsv.Begin(ctx, nil, target, nil)
			require.NoError(t, err)
			require.NotNil(t, state.TabletAlias, "alias should not be nil")
			assert.Equal(t, tsv.alias, state.TabletAlias, "Wrong tablet alias from Begin")
			defer tsv.Commit(ctx, target, state.TransactionID)

			qre = newTestQueryExecutor(ctx, tsv, tcase.input, state.TransactionID)
			got, err = qre.Execute()
			require.NoError(t, err, tcase.input)
			assert.Equal(t, tcase.resultWant, got, "in tx: %v", tcase.input)
			assert.Equal(t, tcase.planWant, qre.logStats.PlanType, "in tx: %v", tcase.input)
			assert.Equal(t, tcase.inTxWant, qre.logStats.RewrittenSQL(), "in tx: %v", tcase.input)
		}()
	}
}

// TestDisableOnlineDDL checks whether disabling online DDLs throws the correct error or not
func TestDisableOnlineDDL(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	query := "ALTER VITESS_MIGRATION CANCEL ALL"

	db.SetNeverFail(true)
	defer db.SetNeverFail(false)

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)

	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	_, err := qre.Execute()
	require.NoError(t, err)
	tsv.StopService()

	tsv = newTestTabletServer(ctx, disableOnlineDDL, db)
	defer tsv.StopService()

	qre = newTestQueryExecutor(ctx, tsv, query, 0)
	_, err = qre.Execute()
	require.EqualError(t, err, "online DDL is disabled")
}

func TestExecDDLSchemaTableCountLimit(t *testing.T) {
	type setup struct {
		// limit is what we set the dynamic flag to.
		limit int
		// preloadedTables are tables we install in the schema engine before
		// the test runs (representing the "current" set on disk).
		preloadedTables []string
		// query is the DDL to execute.
		query string
		// wantErrContains is non-empty if we expect a rejection from our gate.
		// When empty we expect the gate to let the request through.
		wantErrContains string
	}
	cases := []struct {
		name string
		setup
	}{
		{
			name:            "below_limit_create_passes_gate",
			limit:           10,
			preloadedTables: []string{"a", "b"},
			query:           "create table c (id int primary key)",
		},
		{
			name:            "at_limit_plain_create_rejected",
			limit:           2,
			preloadedTables: []string{"a", "b"},
			query:           "create table c (id int primary key)",
			wantErrContains: "schema engine table limit of 2 reached",
		},
		{
			name:            "at_limit_create_view_rejected",
			limit:           2,
			preloadedTables: []string{"a", "b"},
			query:           "create view c as select 1 from dual",
			wantErrContains: "schema engine table limit of 2 reached",
		},
		{
			name:            "at_limit_if_not_exists_on_existing_passes",
			limit:           2,
			preloadedTables: []string{"a", "b"},
			query:           "create table if not exists a (id int primary key)",
		},
		{
			name:            "at_limit_create_on_existing_passes_gate",
			limit:           2,
			preloadedTables: []string{"a", "b"},
			query:           "create table a (id int primary key)",
		},
		{
			name:            "at_limit_temporary_passes",
			limit:           2,
			preloadedTables: []string{"a", "b"},
			query:           "create temporary table c (id int primary key)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			defer db.Close()
			// Register a pattern so any CREATE TABLE DDL that reaches MySQL
			// returns an empty success result rather than an "unsupported
			// query" error.  The deferred schema reload may still encounter
			// errors for unregistered queries (e.g. SHOW CREATE TABLE), but
			// those errors are only logged – they do not propagate back
			// through execDDL.
			db.AddQueryPattern("create.*", &sqltypes.Result{})

			ctx := t.Context()
			tsv := newTestTabletServer(ctx, noFlags, db)
			defer tsv.StopService()

			// Reset the engine's table set so TableCount() exactly equals
			// len(preloadedTables) when the gate runs. The deferred schema reload
			// after Execute will repopulate the engine — that is fine, it happens
			// after the gate check.
			tsv.se.ResetTablesForTests()

			// Override the dynamic flag for this test only, restoring
			// whatever value was in effect at entry.
			originalLimit := eschema.MaxTableCount()
			eschema.SetMaxTableCount(tc.limit)
			t.Cleanup(func() { eschema.SetMaxTableCount(originalLimit) })

			// Add the preloaded tables into the schema engine.
			for _, name := range tc.preloadedTables {
				tsv.se.SetTableForTests(eschema.NewTable(name, eschema.NoType))
			}

			qre := newTestQueryExecutor(ctx, tsv, tc.query, 0)
			_, err := qre.Execute()

			if tc.wantErrContains == "" {
				// Either the request passed our gate (success) or it failed
				// downstream for unrelated reasons; what matters is that the
				// error is NOT our limit error.
				if err != nil {
					assert.NotContains(t, err.Error(), "schema engine table limit")
				}
			} else {
				require.Error(t, err)
				require.ErrorContains(t, err, tc.wantErrContains)
				assert.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err))
			}
		})
	}
}

func TestExecDDLSchemaTableCountLimitIgnoresSyntheticDual(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	db.AddQueryPattern("create.*", &sqltypes.Result{})

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()

	originalLimit := eschema.MaxTableCount()
	eschema.SetMaxTableCount(4)
	t.Cleanup(func() { eschema.SetMaxTableCount(originalLimit) })

	// The test schema starts with 3 real tables plus Vitess's synthetic dual.
	// Creating a fourth real table should be allowed when the limit is 4.
	qre := newTestQueryExecutor(ctx, tsv, "create table c (id int primary key)", 0)
	_, err := qre.Execute()
	if err != nil {
		assert.NotContains(t, err.Error(), "schema engine table limit")
	}
}

func TestQueryExecutorLimitFailure(t *testing.T) {
	type dbResponse struct {
		query  string
		result *sqltypes.Result
	}

	dmlResult := &sqltypes.Result{
		RowsAffected: 3,
	}
	fields := sqltypes.MakeTestFields("a|b", "int64|varchar")
	fieldResult := sqltypes.MakeTestResult(fields)
	selectResult := sqltypes.MakeTestResult(fields, "1|aaa", "2|bbb", "3|ccc")

	// The queries are run both in and outside a transaction.
	testcases := []struct {
		input        string
		dbResponses  []dbResponse
		err          string
		logWant      string
		inTxWant     string
		testRollback bool
	}{{
		input: "select * from t",
		dbResponses: []dbResponse{{
			query:  "select * from t where 1 != 1",
			result: fieldResult,
		}, {
			query:  "select * from t limit 3",
			result: selectResult,
		}},
		err:      "count exceeded",
		logWant:  "select * from t limit 3",
		inTxWant: "select * from t limit 3",
	}, {
		input: "update test_table set a=1",
		dbResponses: []dbResponse{{
			query:  "update test_table set a = 1 limit 3",
			result: dmlResult,
		}},
		err:          "count exceeded",
		logWant:      "begin; update test_table set a = 1 limit 3; rollback",
		inTxWant:     "update test_table set a = 1 limit 3; rollback",
		testRollback: true,
	}, {
		input: "delete from test_table",
		dbResponses: []dbResponse{{
			query:  "delete from test_table limit 3",
			result: dmlResult,
		}},
		err:          "count exceeded",
		logWant:      "begin; delete from test_table limit 3; rollback",
		inTxWant:     "delete from test_table limit 3; rollback",
		testRollback: true,
	}, {
		// There should be no rollback on normal failures.
		input:       "update test_table set a=1",
		dbResponses: nil,
		err:         "not supported",
		logWant:     "begin; update test_table set a = 1 limit 3; rollback",
		inTxWant:    "update test_table set a = 1 limit 3",
	}, {
		// There should be no rollback on normal failures.
		input:       "delete from test_table",
		dbResponses: nil,
		err:         "not supported",
		logWant:     "begin; delete from test_table limit 3; rollback",
		inTxWant:    "delete from test_table limit 3",
	}}
	for i, tcase := range testcases {
		t.Run(fmt.Sprintf("%d - %s", i, tcase.input), func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			defer db.Close()
			for _, dbr := range tcase.dbResponses {
				db.AddQuery(dbr.query, dbr.result)
			}
			ctx := callerid.NewContext(t.Context(), callerid.NewEffectiveCallerID("a", "b", "c"), callerid.NewImmediateCallerID("d"))
			tsv := newTestTabletServer(ctx, smallResultSize, db)
			defer tsv.StopService()

			tsv.SetPassthroughDMLs(false)

			// Test outside a transaction.
			qre := newTestQueryExecutor(ctx, tsv, tcase.input, 0)
			_, err := qre.Execute()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tcase.err)
			assert.Equal(t, tcase.logWant, qre.logStats.RewrittenSQL(), tcase.input)

			// Test inside a transaction.
			target := tsv.sm.Target()
			state, err := tsv.Begin(ctx, nil, target, nil)
			require.NoError(t, err)
			require.NotNil(t, state.TabletAlias, "alias should not be nil")
			assert.Equal(t, tsv.alias, state.TabletAlias, "Wrong tablet alias from Begin")
			defer tsv.Commit(ctx, target, state.TransactionID)

			qre = newTestQueryExecutor(ctx, tsv, tcase.input, state.TransactionID)
			_, err = qre.Execute()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tcase.err)

			want := tcase.logWant
			if tcase.inTxWant != "" {
				want = tcase.inTxWant
			}
			assert.Equal(t, want, qre.logStats.RewrittenSQL(), "in tx: %v", tcase.input)

			if !tcase.testRollback {
				return
			}
			// Ensure transaction was rolled back.
			conn, err := tsv.te.txPool.GetAndLock(ctx, state.TransactionID, "")
			require.NoError(t, err)
			defer conn.Release(tx.TxClose)

			require.False(t, conn.IsInTransaction(), "connection is still in a transaction")
		})
	}
}

func TestQueryExecutorPlanPassSelectWithLockOutsideATransaction(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	query := "select * from test_table for update"
	want := &sqltypes.Result{
		Fields: getTestTableFields(),
		Rows:   [][]sqltypes.Value{},
	}
	db.AddQuery(query, want)
	db.AddQuery("select * from test_table limit 10001 for update", &sqltypes.Result{
		Fields: getTestTableFields(),
	})
	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	defer tsv.StopService()
	assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
	_, err := qre.Execute()
	assert.NoError(t, err)
}

func TestQueryExecutorPlanNextval(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	selQuery := "select next_id, cache from seq where id = 0 for update"
	db.AddQuery(selQuery, &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.Int64},
			{Type: sqltypes.Int64},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(1),
			sqltypes.NewInt64(3),
		}},
	})
	updateQuery := "update seq set next_id = 4 where id = 0"
	db.AddQuery(updateQuery, &sqltypes.Result{})
	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()
	qre := newTestQueryExecutor(ctx, tsv, "select next value from seq", 0)
	assert.Equal(t, planbuilder.PlanNextval, qre.plan.PlanID)
	got, err := qre.Execute()
	require.NoError(t, err)
	want := &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "nextval",
			Type: sqltypes.Int64,
		}},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(1),
		}},
	}
	assert.Equal(t, want, got)

	// At this point, NextVal==2, LastVal==4.
	// So, a single value gen should not cause a db access.
	db.DeleteQuery(selQuery)
	qre = newTestQueryExecutor(ctx, tsv, "select next 1 values from seq", 0)
	got, err = qre.Execute()
	require.NoError(t, err)
	want = &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "nextval",
			Type: sqltypes.Int64,
		}},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(2),
		}},
	}
	require.Truef(t, got.Equal(want), "qre.Execute() =\n%#v, want:\n%#v", got, want)

	// NextVal==3, LastVal==4
	// Let's try the next 2 values.
	db.AddQuery(selQuery, &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.Int64},
			{Type: sqltypes.Int64},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(4),
			sqltypes.NewInt64(3),
		}},
	})
	updateQuery = "update seq set next_id = 7 where id = 0"
	db.AddQuery(updateQuery, &sqltypes.Result{})
	qre = newTestQueryExecutor(ctx, tsv, "select next 2 values from seq", 0)
	got, err = qre.Execute()
	require.NoError(t, err)
	want = &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "nextval",
			Type: sqltypes.Int64,
		}},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(3),
		}},
	}
	require.Truef(t, got.Equal(want), "qre.Execute() =\n%#v, want:\n%#v", got, want)

	// NextVal==5, LastVal==7
	// Let's try jumping a full cache range.
	db.AddQuery(selQuery, &sqltypes.Result{
		Fields: []*querypb.Field{
			{Type: sqltypes.Int64},
			{Type: sqltypes.Int64},
		},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(7),
			sqltypes.NewInt64(3),
		}},
	})
	updateQuery = "update seq set next_id = 13 where id = 0"
	db.AddQuery(updateQuery, &sqltypes.Result{})
	qre = newTestQueryExecutor(ctx, tsv, "select next 6 values from seq", 0)
	got, err = qre.Execute()
	require.NoError(t, err)
	want = &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "nextval",
			Type: sqltypes.Int64,
		}},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(5),
		}},
	}
	require.Truef(t, got.Equal(want), "qre.Execute() =\n%#v, want:\n%#v", got, want)
}

// VTGate fetches sequence values outside the user's transaction and rolls the transaction
// back when an explicit fetch is rejected, so the query throttler must not reject them.
func TestQueryExecutorThrottlerSkipsNextval(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	t.Cleanup(db.Close)
	db.AddQuery("select next_id, cache from seq where id = 0 for update", &sqltypes.Result{
		Fields: []*querypb.Field{{Type: sqltypes.Int64}, {Type: sqltypes.Int64}},
		Rows:   [][]sqltypes.Value{{sqltypes.NewInt64(1), sqltypes.NewInt64(3)}},
	})
	db.AddQuery("update seq set next_id = 4 where id = 0", &sqltypes.Result{})
	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	t.Cleanup(tsv.StopService)
	enableAlwaysThrottle(t, tsv)

	_, err := newTestQueryExecutor(ctx, tsv, "select * from test_table", 0).Execute()
	require.Equal(t, vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.Code(err), "the query throttler must reject other statements")

	qre := newTestQueryExecutor(ctx, tsv, "select next value from seq", 0)
	require.Equal(t, planbuilder.PlanNextval, qre.plan.PlanID)
	_, err = qre.Execute()
	require.NoError(t, err)
}

// TestQueryExecutorPlanNextvalCommitFailureKeepsCache verifies that a failed
// refill COMMIT leaves the sequence cache unchanged and that the next call
// refills the cache from the sequence table.
func TestQueryExecutorPlanNextvalCommitFailureKeepsCache(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	t.Cleanup(db.Close)

	db.AddQuery("select next_id, cache from seq where id = 0 for update", &sqltypes.Result{
		Fields: []*querypb.Field{{Type: sqltypes.Int64}, {Type: sqltypes.Int64}},
		Rows:   [][]sqltypes.Value{{sqltypes.NewInt64(1), sqltypes.NewInt64(3)}},
	})
	db.AddQuery("update seq set next_id = 4 where id = 0", &sqltypes.Result{})

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	t.Cleanup(tsv.StopService)

	db.AddRejectedQuery("commit", errors.New("commit failed"))
	qre := newTestQueryExecutor(ctx, tsv, "select next value from seq", 0)
	_, err := qre.Execute()
	require.ErrorContains(t, err, "commit failed")

	// Check that the cache stays empty. The table still holds next_id = 1.
	seq := qre.plan.Table.SequenceInfo
	require.Zero(t, seq.NextVal)
	require.Zero(t, seq.LastVal)

	// Make the retry read next_id = 4 from the table. A stale cache returns 1.
	db.AddQuery("select next_id, cache from seq where id = 0 for update", &sqltypes.Result{
		Fields: []*querypb.Field{{Type: sqltypes.Int64}, {Type: sqltypes.Int64}},
		Rows:   [][]sqltypes.Value{{sqltypes.NewInt64(4), sqltypes.NewInt64(3)}},
	})
	db.AddQuery("update seq set next_id = 7 where id = 0", &sqltypes.Result{})
	db.DeleteRejectedQuery("commit")

	qre = newTestQueryExecutor(ctx, tsv, "select next value from seq", 0)
	got, err := qre.Execute()
	require.NoError(t, err)

	want := &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "nextval",
			Type: sqltypes.Int64,
		}},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(4),
		}},
	}
	require.Truef(t, got.Equal(want), "qre.Execute() =\n%#v, want:\n%#v", got, want)
}

// TestQueryExecutorPlanNextvalPartialRefillCommitFailureKeepsCache verifies
// that a failed refill COMMIT on a non-empty cache leaves the cached range
// unchanged. The refill starts from the cached last value, which equals the
// next_id in the sequence table.
func TestQueryExecutorPlanNextvalPartialRefillCommitFailureKeepsCache(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	t.Cleanup(db.Close)

	db.AddQuery("select next_id, cache from seq where id = 0 for update", &sqltypes.Result{
		Fields: []*querypb.Field{{Type: sqltypes.Int64}, {Type: sqltypes.Int64}},
		Rows:   [][]sqltypes.Value{{sqltypes.NewInt64(1), sqltypes.NewInt64(3)}},
	})
	db.AddQuery("update seq set next_id = 4 where id = 0", &sqltypes.Result{})

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	t.Cleanup(tsv.StopService)

	// Use up the cached range [1, 4). The table now holds next_id = 4.
	for range 3 {
		qre := newTestQueryExecutor(ctx, tsv, "select next value from seq", 0)
		_, err := qre.Execute()
		require.NoError(t, err)
	}

	db.AddQuery("select next_id, cache from seq where id = 0 for update", &sqltypes.Result{
		Fields: []*querypb.Field{{Type: sqltypes.Int64}, {Type: sqltypes.Int64}},
		Rows:   [][]sqltypes.Value{{sqltypes.NewInt64(4), sqltypes.NewInt64(3)}},
	})
	db.AddQuery("update seq set next_id = 7 where id = 0", &sqltypes.Result{})
	db.AddRejectedQuery("commit", errors.New("commit failed"))

	qre := newTestQueryExecutor(ctx, tsv, "select next value from seq", 0)
	_, err := qre.Execute()
	require.ErrorContains(t, err, "commit failed")

	// Check that the cache keeps the used up range. A stale cache holds LastVal = 7.
	seq := qre.plan.Table.SequenceInfo
	require.EqualValues(t, 4, seq.NextVal)
	require.EqualValues(t, 4, seq.LastVal)
}

func TestQueryExecutorMessageStreamACL(t *testing.T) {
	ctx := t.Context()
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group02",
			TableNamesOrPrefixes: []string{"msg"},
			Readers:              []string{"u2"},
			Writers:              []string{"u1"},
		}},
	}
	if err := tableacl.InitFromProto(config); err != nil {
		require.NoError(t, err)
	}

	db := setUpQueryExecutorTest(t)
	defer db.Close()

	tsv := newTestTabletServer(ctx, enableStrictTableACL, db)
	defer tsv.StopService()

	plan, err := tsv.qe.GetMessageStreamPlan("msg")
	require.NoError(t, err)

	callerID := &querypb.VTGateCallerID{
		Username: "u1",
	}
	ctx = callerid.NewContext(ctx, nil, callerID)
	qre := &QueryExecutor{
		ctx:      ctx,
		query:    "stream from msg",
		plan:     plan,
		logStats: tabletenv.NewLogStats(ctx, "TestQueryExecutor", streamlog.NewQueryLogConfigForTest()),
		tsv:      tsv,
	}

	// Should not fail because u1 has permission.
	err = qre.MessageStream(func(qr *sqltypes.Result) error {
		return io.EOF
	})
	require.NoError(t, err)

	callerID = &querypb.VTGateCallerID{
		Username: "u2",
		Groups:   []string{"non-admin"},
	}
	qre.ctx = callerid.NewContext(t.Context(), nil, callerID)
	// Should fail because u2 does not have permission.
	err = qre.MessageStream(func(qr *sqltypes.Result) error {
		return io.EOF
	})

	require.EqualError(t, err, `MessageStream command denied to user 'u2', in groups [non-admin], for table 'msg' (ACL check error)`)
	require.Equalf(t, vtrpcpb.Code_PERMISSION_DENIED, vterrors.Code(err), "qre.Execute: %v, want %v", vterrors.Code(err), vtrpcpb.Code_PERMISSION_DENIED)
}

func TestQueryExecutorTableAcl(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	query := "select * from test_table limit 1000"
	want := &sqltypes.Result{
		Fields: getTestTableFields(),
	}
	db.AddQuery(query, want)
	db.AddQuery("select * from test_table where 1 != 1", &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	username := "u2"
	callerID := &querypb.VTGateCallerID{
		Username: username,
	}
	ctx := callerid.NewContext(t.Context(), nil, callerID)
	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group01",
			TableNamesOrPrefixes: []string{"test_table"},
			Readers:              []string{username},
		}},
	}
	if err := tableacl.InitFromProto(config); err != nil {
		require.NoError(t, err)
	}

	tsv := newTestTabletServer(ctx, noFlags, db)
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	defer tsv.StopService()
	assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
	got, err := qre.Execute()
	require.NoError(t, err)
	require.Truef(t, got.Equal(want), "qre.Execute() = %v, want: %v", got, want)
}

func TestQueryExecutorTableAclNoPermission(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	query := "select * from test_table limit 1000"
	want := &sqltypes.Result{
		Fields: getTestTableFields(),
	}
	db.AddQuery(query, want)
	db.AddQuery("select * from test_table where 1 != 1", &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	username := "u2"
	callerID := &querypb.VTGateCallerID{
		Username: username,
	}
	ctx := callerid.NewContext(t.Context(), nil, callerID)
	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group02",
			TableNamesOrPrefixes: []string{"test_table"},
			Readers:              []string{"superuser"},
		}},
	}

	if err := tableacl.InitFromProto(config); err != nil {
		require.NoError(t, err)
	}
	// without enabling Config.StrictTableAcl
	tsv := newTestTabletServer(ctx, noFlags, db)
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
	got, err := qre.Execute()
	require.NoError(t, err)
	require.Truef(t, got.Equal(want), "qre.Execute() = %v, want: %v", got, want)
	tsv.StopService()

	// enable Config.StrictTableAcl
	tsv = newTestTabletServer(ctx, enableStrictTableACL, db)
	qre = newTestQueryExecutor(ctx, tsv, query, 0)
	defer tsv.StopService()
	assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
	// query should fail because current user do not have read permissions
	_, err = qre.Execute()
	require.Error(t, err, "got: nil, want: error")
	require.Equalf(t, vtrpcpb.Code_PERMISSION_DENIED, vterrors.Code(err), "qre.Execute: %v, want %v", vterrors.Code(err), vtrpcpb.Code_PERMISSION_DENIED)
}

// TestQueryExecutorTableAclPassthroughDenied covers statements whose table set
// the planner cannot determine (DO, CALL, REPAIR, OPTIMIZE, LOAD DATA). They are
// forwarded to MySQL as opaque text and can still read or modify tables — a
// table-reading subquery inside DO, a stored procedure body, LOAD DATA's target
// table — but BuildPermissions derives no permissions for them, so before this
// fix the ACL loop had nothing to check and let any authenticated caller run
// them under strict table ACL, bypassing the table ACL entirely
// (GHSA-w6mx-2f8x-pqf4). Under strict ACL these must now be denied for a
// non-exempt caller; an exempt caller, a dry run, and strict ACL off must
// still run them. The one non-exempt caller that may run them is one holding
// every role in a table group covering every table ("%"), and then only DO and
// a partially parsed CREATE TABLE among those here: CALL and LOAD DATA can act
// beyond any table, so they stay denied for it.
func TestQueryExecutorTableAclPassthroughDenied(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	t.Cleanup(db.Close)

	// The opaque statements never reach the backend under strict ACL (they are
	// denied first), but the exempt, dry-run and non-strict cases execute them,
	// so the fake backend must answer all three passthrough shapes.
	db.AddQueryPattern("(?is)do .*", &sqltypes.Result{})
	db.AddQueryPattern("(?is)call .*", &sqltypes.Result{})
	db.AddQueryPattern("(?is)load data .*", &sqltypes.Result{})
	db.AddQueryPattern("(?is)create table .*", &sqltypes.Result{})

	// A subquery-reading DO, a stored-procedure CALL, and a LOAD DATA: one per
	// tablet plan type whose statement the parser leaves opaque.
	// allTablesRuns tells whether a caller holding every role on every table
	// may run the statement. A CALL can run a SQL SECURITY DEFINER procedure
	// with its definer's privileges, and LOAD DATA INFILE reads files on the
	// server, neither of which table ACL grants, so both stay exempt-only.
	// A stored function is as opaque as a DO: the statement that calls it names none of
	// the tables that it reads and writes.
	const undetermined = "for a table set that cannot be determined (ACL check error)"
	const callsFunction = "for a table set that cannot be determined: " +
		"it calls function 'f', which is not built into MySQL (ACL check error)"
	db.AddRejectedQuery(functionCheckQuery("f"), sqlerror.NewSQLError(sqlerror.ERSPDoesNotExist, sqlerror.SSClientError, "FUNCTION does not exist"))
	db.AddQuery("select f() from dual limit 10001", &sqltypes.Result{})
	cases := []struct {
		name          string
		query         string
		sent          string // what the backend sees
		planID        planbuilder.PlanType
		allTablesRuns bool
		denial        string
	}{
		{"do with table subquery", "do (select email from test_table where pk = 3 limit 1)", "do (select email from test_table where pk = 3 limit 1)", planbuilder.PlanOtherAdmin, true, undetermined},
		{"select with stored function", "select f()", "select f() from dual limit 10001", planbuilder.PlanSelect, true, callsFunction},
		{"call stored procedure", "call test_proc()", "call test_proc()", planbuilder.PlanCallProc, false, undetermined},
		// LOAD DATA is the same gap on the write side: the parser discards
		// everything after LOAD DATA, and the stock init_db.sql grants vt_app
		// the FILE privilege, so a server-side INFILE into a denied table runs.
		{"load data into table", "load data infile '/var/lib/mysql-files/x.csv' into table test_table", "load data infile '/var/lib/mysql-files/x.csv' into table test_table", planbuilder.PlanLoad, false, undetermined},
	}

	// test_table is readable only by "superuser"; the caller "u2" is in no group.
	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group02",
			TableNamesOrPrefixes: []string{"test_table"},
			Readers:              []string{"superuser"},
		}},
	}
	require.NoError(t, tableacl.InitFromProto(config))
	callerID := &querypb.VTGateCallerID{Username: "u2", Groups: []string{"eng", "beta"}}
	ctx := callerid.NewContext(t.Context(), nil, callerID)

	// allTablesConfig has a single group covering every table ("%"), the only
	// group a "%" entry allows: u4 holds every role in it, u3 is a reader and a
	// writer, and u5 only an ADMIN. The roles are granted separately, so u5
	// cannot read.
	allTablesConfig := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "all",
			TableNamesOrPrefixes: []string{"%"},
			Readers:              []string{"u3", "u4"},
			Writers:              []string{"u3", "u4"},
			Admins:               []string{"u4", "u5"},
		}},
	}
	// useAllTablesConfig switches the table ACL to allTablesConfig for one
	// sub-case and restores config when it ends.
	useAllTablesConfig := func(t *testing.T) {
		t.Helper()
		require.NoError(t, tableacl.InitFromProto(allTablesConfig))
		t.Cleanup(func() { require.NoError(t, tableacl.InitFromProto(config)) })
	}
	adminCtx := callerid.NewContext(t.Context(), nil, &querypb.VTGateCallerID{Username: "u4"})

	// newServer starts a tablet server for one sub-case and stops it when that
	// sub-case ends, whether or not its assertions pass, so a failure cannot
	// leak the server into the next one.
	newServer := func(t *testing.T, flags executorFlags) *TabletServer {
		t.Helper()
		tsv := newTestTabletServer(ctx, flags, db)
		t.Cleanup(tsv.StopService)
		return tsv
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The denial has no table to name, so it is recorded under a table
			// label no unquoted table name can share (and no group), rather
			// than a blank.
			statsKey := strings.Join([]string{"undetermined-table-set", "", tc.planID.String(), "u2"}, ".")

			t.Run("strict table ACL denies", func(t *testing.T) {
				// The caller has no grants and the statement's table set is
				// unknown, so it must be denied.
				tsv := newServer(t, enableStrictTableACL)
				qre := newTestQueryExecutor(ctx, tsv, tc.query, 0)
				require.Equal(t, tc.planID, qre.plan.PlanID)
				require.True(t, qre.plan.TablesUndetermined, "the planner must flag the statement's table set as undetermined")
				deniedBefore := tsv.stats.TableaclDenied.Counts()[statsKey]
				calledBefore := db.GetQueryCalledNum(tc.sent)
				_, err := qre.Execute()
				require.Error(t, err, "an authenticated caller with no grants must not run an opaque statement under strict table ACL")
				// Denied means denied before execution: the backend must not have
				// seen the statement at all.
				assert.Equal(t, calledBefore, db.GetQueryCalledNum(tc.sent), "the backend must not see a statement the ACL denied")
				assert.Equal(t, vtrpcpb.Code_PERMISSION_DENIED, vterrors.Code(err))
				// The denial names the caller's groups like a per-table one does.
				require.EqualError(t, err, tc.planID.String()+" command denied to user 'u2', in groups [eng, beta], "+tc.denial)
				assert.Equal(t, deniedBefore+1, tsv.stats.TableaclDenied.Counts()[statsKey], "the denial must be counted under the undetermined-table key")
			})

			t.Run("exempt caller runs", func(t *testing.T) {
				// The escape hatch the gate relies on is applied before it.
				tsv := newServer(t, enableStrictTableACL)
				f, err := tableacl.GetCurrentACLFactory()
				require.NoError(t, err)
				tsv.qe.exemptACL, err = f.New([]string{"exempt-acl"})
				require.NoError(t, err)
				exemptCtx := callerid.NewContext(t.Context(), nil, &querypb.VTGateCallerID{Username: "exempt-acl"})
				qre := newTestQueryExecutor(exemptCtx, tsv, tc.query, 0)
				calledBefore := db.GetQueryCalledNum(tc.sent)
				_, err = qre.Execute()
				require.NoError(t, err, "an exempt caller must still be able to run the statement under strict table ACL")
				assert.Equal(t, calledBefore+1, db.GetQueryCalledNum(tc.sent), "the statement must reach the backend")
			})

			t.Run("dry run only records", func(t *testing.T) {
				tsv := newServer(t, enableStrictTableACL)
				tsv.qe.enableTableACLDryRun = true
				qre := newTestQueryExecutor(ctx, tsv, tc.query, 0)
				pseudoBefore := tsv.stats.TableaclPseudoDenied.Counts()[statsKey]
				calledBefore := db.GetQueryCalledNum(tc.sent)
				logs := logtest.Capture(t, slog.LevelWarn)
				_, err := qre.Execute()
				require.NoError(t, err, "a dry run must not enforce the ACL")
				// The log names the function, which the counter can't.
				records := slices.DeleteFunc(logs.Records(t), func(record map[string]any) bool {
					return record["logger"] != "functionDryRun"
				})
				if tc.denial != callsFunction {
					assert.Empty(t, records)
				} else if assert.Len(t, records, 1) {
					assert.Equal(t, "f", records[0]["function"])
					assert.Equal(t, tc.planID.String(), records[0]["plan_type"])
					assert.Equal(t, "u2", records[0]["user"])
					assert.Equal(t, []any{"eng", "beta"}, records[0]["groups"])
				}
				assert.Equal(t, calledBefore+1, db.GetQueryCalledNum(tc.sent), "the statement must reach the backend")
				assert.Equal(t, pseudoBefore+1, tsv.stats.TableaclPseudoDenied.Counts()[statsKey], "a dry run must count the denial under the undetermined-table key")
			})

			t.Run("strict table ACL off runs", func(t *testing.T) {
				tsv := newServer(t, noFlags)
				qre := newTestQueryExecutor(ctx, tsv, tc.query, 0)
				calledBefore := db.GetQueryCalledNum(tc.sent)
				_, err := qre.Execute()
				require.NoError(t, err, "with strict table ACL off the statement must still run")
				assert.Equal(t, calledBefore+1, db.GetQueryCalledNum(tc.sent), "the statement must reach the backend")
			})

			// A caller holding every role in a group that covers every table may
			// do anything to any table the statement could touch, so its
			// unknown table set does not matter. One that lacks a role does not.
			t.Run("a caller with every role on every table", func(t *testing.T) {
				useAllTablesConfig(t)
				tsv := newServer(t, enableStrictTableACL)
				qre := newTestQueryExecutor(adminCtx, tsv, tc.query, 0)
				require.True(t, qre.plan.TablesUndetermined)
				if !tc.allTablesRuns {
					calledBefore := db.GetQueryCalledNum(tc.sent)
					_, err := qre.Execute()
					require.EqualError(t, err, tc.planID.String()+" command denied to user 'u4' "+tc.denial)
					assert.Equal(t, calledBefore, db.GetQueryCalledNum(tc.sent), "the backend must not see a statement the ACL denied")
					return
				}
				allowedKey := strings.Join([]string{"undetermined-table-set", "", tc.planID.String(), "u4"}, ".")
				allowedBefore := tsv.stats.TableaclAllowed.Counts()[allowedKey]
				calledBefore := db.GetQueryCalledNum(tc.sent)
				_, err := qre.Execute()
				require.NoError(t, err, "a caller with every role on every table must be able to run the statement under strict table ACL")
				assert.Equal(t, calledBefore+1, db.GetQueryCalledNum(tc.sent), "the statement must reach the backend")
				assert.Equal(t, allowedBefore+1, tsv.stats.TableaclAllowed.Counts()[allowedKey], "the access must be counted as allowed, under the same empty table group as a denial")
			})

			// A dry run records what enforcement would do, so the access of a
			// caller holding every role on every table is allowed, not a
			// pseudo-denial.
			if tc.allTablesRuns {
				t.Run("a dry run counts a caller with every role on every table as allowed", func(t *testing.T) {
					useAllTablesConfig(t)
					tsv := newServer(t, enableStrictTableACL)
					tsv.qe.enableTableACLDryRun = true
					qre := newTestQueryExecutor(adminCtx, tsv, tc.query, 0)
					key := strings.Join([]string{"undetermined-table-set", "", tc.planID.String(), "u4"}, ".")
					allowedBefore := tsv.stats.TableaclAllowed.Counts()[key]
					pseudoBefore := tsv.stats.TableaclPseudoDenied.Counts()[key]
					_, err := qre.Execute()
					require.NoError(t, err)
					assert.Equal(t, allowedBefore+1, tsv.stats.TableaclAllowed.Counts()[key], "the access must be counted as allowed")
					assert.Equal(t, pseudoBefore, tsv.stats.TableaclPseudoDenied.Counts()[key], "the access must not be counted as a pseudo-denial")
				})
			}

			for _, user := range []string{"u3", "u5"} {
				t.Run("a caller lacking a role on every table is denied/"+user, func(t *testing.T) {
					useAllTablesConfig(t)
					tsv := newServer(t, enableStrictTableACL)
					userCtx := callerid.NewContext(t.Context(), nil, &querypb.VTGateCallerID{Username: user})
					qre := newTestQueryExecutor(userCtx, tsv, tc.query, 0)
					// The series keeps the empty table group it shipped with,
					// so an alert on it still matches with a "%" group.
					deniedKey := strings.Join([]string{"undetermined-table-set", "", tc.planID.String(), user}, ".")
					deniedBefore := tsv.stats.TableaclDenied.Counts()[deniedKey]
					calledBefore := db.GetQueryCalledNum(tc.sent)
					_, err := qre.Execute()
					require.EqualError(t, err, tc.planID.String()+" command denied to user '"+user+"' "+tc.denial)
					assert.Equal(t, calledBefore, db.GetQueryCalledNum(tc.sent), "the backend must not see a statement the ACL denied")
					assert.Equal(t, deniedBefore+1, tsv.stats.TableaclDenied.Counts()[deniedKey], "the denial must be counted under an empty table group")
				})
			}
		})
	}

	// A CREATE TABLE the parser only partially parses names the table it
	// creates, but its body is opaque and may copy rows from other tables. A
	// caller holding every role in a group covering every table may read those
	// tables too, so the statement runs for it.
	t.Run("a partially parsed CREATE TABLE runs for a caller with every role on every table", func(t *testing.T) {
		useAllTablesConfig(t)
		const query = "create table ct (select pk from test_table)"
		tsv := newServer(t, enableStrictTableACL)
		qre := newTestQueryExecutor(adminCtx, tsv, query, 0)
		require.Equal(t, planbuilder.PlanDDL, qre.plan.PlanID)
		require.True(t, qre.plan.TablesUndetermined)
		calledBefore := db.GetQueryCalledNum(query)
		_, err := qre.Execute()
		require.NoError(t, err)
		assert.Equal(t, calledBefore+1, db.GetQueryCalledNum(query), "the statement must reach the backend")
	})

	// An ADMIN alone passes the check on the table a partially parsed CREATE
	// TABLE names, so only the undetermined check keeps it from reading
	// test_table through the statement's opaque body.
	t.Run("a partially parsed CREATE TABLE is denied for a caller that is only an admin", func(t *testing.T) {
		useAllTablesConfig(t)
		const query = "create table ct (select pk from test_table)"
		tsv := newServer(t, enableStrictTableACL)
		userCtx := callerid.NewContext(t.Context(), nil, &querypb.VTGateCallerID{Username: "u5"})
		qre := newTestQueryExecutor(userCtx, tsv, query, 0)
		require.True(t, qre.plan.TablesUndetermined)
		calledBefore := db.GetQueryCalledNum(query)
		_, err := qre.Execute()
		require.EqualError(t, err, "DDL command denied to user 'u5' for a table set that cannot be determined (ACL check error)")
		assert.Equal(t, calledBefore, db.GetQueryCalledNum(query), "the backend must not see a statement the ACL denied")
	})

	// A plan checks every table against the configuration it was built with,
	// like the tables it names in plan.Authorized; a reload clears the plan
	// cache instead. So a statement planned under the "%" group still runs
	// after a reload that removed it, rather than mix the two configurations.
	t.Run("the group covering every table is resolved when the plan is built", func(t *testing.T) {
		useAllTablesConfig(t)
		const query = "do (select email from test_table where pk = 3 limit 1)"
		tsv := newServer(t, enableStrictTableACL)
		qre := newTestQueryExecutor(adminCtx, tsv, query, 0)
		require.True(t, qre.plan.TablesUndetermined)
		require.NoError(t, tableacl.InitFromProto(config))
		_, err := qre.Execute()
		require.NoError(t, err, "the plan must be checked against the configuration it was built with")
	})

	// With strict table ACL and its dry run off, a call costs no query to MySQL.
	t.Run("a function is not checked with strict table ACL off", func(t *testing.T) {
		tsv := newServer(t, noFlags)
		setups := db.GetQueryCalledNum(functionCheckSetupQuery)
		qre := newTestQueryExecutor(ctx, tsv, "select f()", 0)
		_, err := qre.Execute()
		require.NoError(t, err)
		assert.False(t, qre.plan.TablesUndetermined)

		// A change of the loadable functions doesn't drop the cached plans either.
		schema := tsv.qe.schema.Load()
		tsv.qe.schemaChanged(schema.tables, nil, nil, nil, true)
		assert.Equal(t, schema.epoch, tsv.qe.schema.Load().epoch)
		assert.Nil(t, tsv.qe.functions.refreshing)
		assert.Equal(t, setups, db.GetQueryCalledNum(functionCheckSetupQuery))
	})

	// When MySQL gives no answer, only a caller that a stored function would be denied
	// to is refused, and the plan isn't cached, so the next try asks again.
	t.Run("a function that cannot be checked", func(t *testing.T) {
		useAllTablesConfig(t)
		const query = "select upper('a')"
		check := functionCheckQuery("upper")
		db.AddQuery("select upper('a') from dual limit 10001", &sqltypes.Result{})
		db.AddRejectedQuery(check, sqlerror.NewSQLError(sqlerror.ERServerShutdown, sqlerror.SSNetError, "Server shutdown in progress"))
		t.Cleanup(func() { db.DeleteRejectedQuery(check) })
		tsv := newServer(t, enableStrictTableACL)
		f, err := tableacl.GetCurrentACLFactory()
		require.NoError(t, err)
		tsv.qe.exemptACL, err = f.New([]string{"exempt-acl"})
		require.NoError(t, err)

		newExecutors := map[string]func(context.Context) *QueryExecutor{
			"execute": func(ctx context.Context) *QueryExecutor { return newTestQueryExecutor(ctx, tsv, query, 0) },
			"stream":  func(ctx context.Context) *QueryExecutor { return newTestQueryExecutorStreaming(ctx, tsv, query, 0) },
		}
		for name, newExecutor := range newExecutors {
			err := newExecutor(ctx).checkPermissions()
			require.ErrorContains(t, err, "cannot tell whether function 'upper' is built into MySQL", name)
			// With UNAVAILABLE, VTGate would take the tablet for gone and drop the
			// session's reserved connection, with its temporary tables.
			assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err), name)
			exemptCtx := callerid.NewContext(t.Context(), nil, &querypb.VTGateCallerID{Username: "exempt-acl"})
			require.NoError(t, newExecutor(exemptCtx).checkPermissions(), name)
			require.NoError(t, newExecutor(adminCtx).checkPermissions(), name)
			require.NoError(t, newExecutor(tabletenv.LocalContext()).checkPermissions(), name)
		}
		dryRun := newServer(t, enableTableACLDryRun)
		require.NoError(t, newTestQueryExecutor(ctx, dryRun, query, 0).checkPermissions())

		db.AddRejectedQuery(check, sqlerror.NewSQLError(sqlerror.ERWrongParamcountToNativeFct, sqlerror.SSUnknownSQLState, "Incorrect parameter count"))
		for name, newExecutor := range newExecutors {
			require.NoError(t, newExecutor(ctx).checkPermissions(), name)
		}
	})

	// The tablet asks about common functions before it serves and keeps the answers, so
	// a query that calls one doesn't depend on a new connection to MySQL.
	t.Run("a common function while MySQL refuses connections", func(t *testing.T) {
		db.AddQuery(functionCheckQuery("lower"), &sqltypes.Result{})
		tsv := newServer(t, enableStrictTableACL)
		db.EnableConnFail()
		t.Cleanup(db.DisableConnFail)
		const query = "select lower('a')"
		require.NoError(t, newTestQueryExecutor(ctx, tsv, query, 0).checkPermissions())

		tables := tsv.qe.schema.Load().tables
		altered := []*eschema.Table{tables["test_table"]}
		tsv.qe.schemaChanged(tables, nil, altered, nil, true)
		require.NoError(t, newTestQueryExecutor(ctx, tsv, query, 0).checkPermissions())
	})

	// The answer is cached with the plan. A denial must not outlive a schema reload,
	// because a loadable function can have been created since, and a plan or a connection
	// setting that is allowed must not outlive a change of the loadable functions.
	t.Run("a schema reload drops the plans and settings with an old answer", func(t *testing.T) {
		const query = "select udf()"
		check := functionCheckQuery("udf")
		notFound := sqlerror.NewSQLError(sqlerror.ERSPDoesNotExist, sqlerror.SSClientError, "FUNCTION does not exist")
		db.AddRejectedQuery(check, notFound)
		tsv := newServer(t, enableStrictTableACL)
		for range 2 { // The cache doesn't keep a plan the first time it sees the query.
			require.ErrorContains(t, newTestQueryExecutor(ctx, tsv, query, 0).checkPermissions(), "it calls function 'udf'")
		}
		// A plan that skips the cache doesn't ask MySQL each time.
		checks := db.GetQueryCalledNum(check)
		for range 2 {
			plan, err := tsv.qe.GetPlan(ctx, tabletenv.NewLogStats(ctx, "test", streamlog.QueryLogConfig{}), query, true, false)
			require.NoError(t, err)
			assert.Equal(t, "udf", plan.StoredFunction)
		}
		assert.Equal(t, checks, db.GetQueryCalledNum(check))

		db.DeleteRejectedQuery(check)
		db.AddQuery(check, &sqltypes.Result{})
		require.ErrorContains(t, newTestQueryExecutor(ctx, tsv, query, 0).checkPermissions(), "it calls function 'udf'")

		tsv.qe.schemaChanged(tsv.qe.schema.Load().tables, nil, nil, nil, false)
		for range 2 {
			require.NoError(t, newTestQueryExecutor(ctx, tsv, query, 0).checkPermissions())
		}

		// A reload that changes no answer keeps the setting: a pooled connection that has
		// it applied would need a reset for another one.
		settings := []string{"set @@time_zone = udf()"}
		allowed, err := tsv.qe.GetConnSetting(ctx, settings)
		require.NoError(t, err)
		tsv.qe.schemaChanged(tsv.qe.schema.Load().tables, nil, nil, nil, true)
		refreshEnded := func() bool {
			functions := tsv.qe.functions
			functions.mu.Lock()
			defer functions.mu.Unlock()
			return functions.refreshing == nil
		}
		require.Eventually(t, refreshEnded, 30*time.Second, 10*time.Millisecond)
		kept, err := tsv.qe.GetConnSetting(ctx, settings)
		require.NoError(t, err)
		assert.Same(t, allowed, kept)

		// The reverse: a stored function has replaced the loadable one. The tablet asks
		// MySQL in the background.
		db.AddRejectedQuery(check, notFound)
		tsv.qe.schemaChanged(tsv.qe.schema.Load().tables, nil, nil, nil, true)
		denied := func(c *assert.CollectT) {
			err := newTestQueryExecutor(ctx, tsv, query, 0).checkPermissions()
			require.ErrorContains(c, err, "it calls function 'udf'")
			_, err = tsv.qe.GetConnSetting(ctx, settings)
			assert.ErrorContains(c, err, "must not call function 'udf'")
		}
		assert.EventuallyWithT(t, denied, 30*time.Second, 10*time.Millisecond)
		assert.NotEmpty(t, tsv.qe.schema.Load().tables, "the tables stay")

		// A stored function replaces a loadable one, and a reload runs, while MySQL's
		// answer to the first check is on its way. Neither cache may keep that answer.
		replaceDuringCheck := func(name string) {
			check := functionCheckQuery(name)
			db.AddQuery(check, &sqltypes.Result{})
			db.SetBeforeFunc(check, func() {
				db.AddRejectedQuery(check, notFound)
				tsv.qe.schemaChanged(tsv.qe.schema.Load().tables, nil, nil, nil, true)
			})
		}
		replaceDuringCheck("udf_in_query")
		for range 2 {
			err := newTestQueryExecutor(ctx, tsv, "select udf_in_query()", 0).checkPermissions()
			require.ErrorContains(t, err, "it calls function 'udf_in_query'")
		}
		replaceDuringCheck("udf_in_setting")
		for range 2 {
			_, err := tsv.qe.GetConnSetting(ctx, []string{"set @@time_zone = udf_in_setting()"})
			require.ErrorContains(t, err, "must not call function 'udf_in_setting'")
		}
	})
}

// TestQueryExecutorTableAclCTEBypass guards against GHSA-mv22-c3rp-c6m4: a
// non-recursive CTE that shares its name with a real table used to suppress the
// table's READER permission, letting a user denied READER read the table by
// wrapping it in a same-named CTE. The wrapped read must be denied just like a
// plain read.
func TestQueryExecutorTableAclCTEBypass(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	t.Cleanup(db.Close)

	username := "u2"
	callerID := &querypb.VTGateCallerID{Username: username}
	ctx := callerid.NewContext(t.Context(), nil, callerID)
	// u2 is not a reader of test_table; only superuser is.
	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group01",
			TableNamesOrPrefixes: []string{"test_table"},
			Readers:              []string{"superuser"},
		}},
	}
	require.NoError(t, tableacl.InitFromProto(config))

	tsv := newTestTabletServer(ctx, enableStrictTableACL, db)
	t.Cleanup(tsv.StopService)

	query := "with test_table as (select * from test_table) select * from test_table"
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	require.NotEmpty(t, qre.plan.Permissions, "a permission must be derived for the real table read inside the CTE body")
	_, err := qre.Execute()
	require.Error(t, err, "CTE-wrapped read of test_table must not bypass the ACL")
	require.Equalf(t, vtrpcpb.Code_PERMISSION_DENIED, vterrors.Code(err), "qre.Execute: %v, want %v", vterrors.Code(err), vtrpcpb.Code_PERMISSION_DENIED)
}

// TestQueryExecutorTableAclEmbeddedReads covers statements whose main effect
// is not a read but which execute one embedded in them: CREATE TABLE ... AS
// SELECT copies the source rows, EXPLAIN ANALYZE runs the statement it
// explains, and SHOW ... WHERE and SET evaluate the subqueries in their
// expressions. Before this fix the planner derived no permission for the tables
// that read touches, so a caller with ADMIN on a table they may create, or
// with nothing at all, could read a table they are denied READER on. The
// read's tables must now be checked like a plain SELECT's: denied for a
// non-exempt caller under strict ACL, and the statement must not reach the
// backend; an exempt caller, a dry run, and strict ACL off still run it.
func TestQueryExecutorTableAclEmbeddedReads(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	db.AddQueryPattern("(?is)create table .*", &sqltypes.Result{})
	db.AddQueryPattern("(?is)create view .*", &sqltypes.Result{})
	db.AddQueryPattern("(?is)alter table .*", &sqltypes.Result{})
	db.AddQueryPattern("(?is)explain .*", &sqltypes.Result{})
	db.AddQueryPattern("(?is)show variables .*", &sqltypes.Result{})
	db.AddQueryPattern("(?is)set @v = .*", &sqltypes.Result{})

	// A fully parsed CREATE TABLE ... AS SELECT is denied on the source table.
	// A form the parser only partially parses (it keeps the CREATE TABLE
	// prefix and the executor forwards the raw text) is denied on the
	// undetermined table set instead, as MySQL still copies the rows. One of
	// each: the per-shape classification is pinned in TestBuildPermissions.
	// A MERGE table's UNION=(...) and an EXCHANGE PARTITION hand the caller
	// the rows of the table they name, so they are denied on it too, and a
	// partially parsed ALTER TABLE, forwarded as raw text, fails closed.
	// CREATE TABLE ... LIKE copies a MERGE source's UNION list, so it is
	// denied on its source. A FEDERATED table's CONNECTION string names the
	// table it reads and writes only inside a string, so it fails closed.
	// A SET only executes on a transaction or reserved connection, so its
	// case runs inside a transaction.
	cases := []struct {
		name         string
		query        string
		planID       planbuilder.PlanType
		undetermined bool
		inTx         bool
		// denials is how many pseudo-denials a dry run records under
		// statsKey: one for each permission on test_table that the caller
		// fails, or, for an undetermined table set, one for the set.
		denials int
	}{
		{"create table as select", "create table ct as select pk from test_table", planbuilder.PlanDDL, false, false, 1},
		{"create table with a parenthesized select", "create table ct (select pk from test_table)", planbuilder.PlanDDL, true, false, 1},
		{"explain analyze select", "explain analyze select pk from test_table", planbuilder.PlanSelect, false, false, 1},
		{"explain select", "explain select pk from test_table", planbuilder.PlanSelect, false, false, 1},
		{"create view as select", "create view ct as select pk from test_table", planbuilder.PlanDDL, false, false, 1},
		{"create merge table over the source", "create table ct (\n\tpk int\n) engine merge,\n  union (test_table)", planbuilder.PlanDDL, false, false, 2},
		{"alter table onto a merge union over the source", "alter table ct union (test_table)", planbuilder.PlanDDL, false, false, 2},
		{"create table like the source", "create table ct like test_table", planbuilder.PlanDDL, false, false, 2},
		{"alter table exchanging a partition with the source", "alter table ct exchange partition p with table test_table", planbuilder.PlanDDL, false, false, 3},
		{"partially parsed alter table naming the source", "alter table ct order by pk, union = (test_table)", planbuilder.PlanDDL, true, false, 1},
		{"create federated table with a connection string", "create table ct (\n\tpk int\n) engine federated,\n  connection 'x'", planbuilder.PlanDDL, true, false, 1},
		{"show with a subquery in its filter", "show variables where Variable_name in (select email from test_table)", planbuilder.PlanShow, false, false, 1},
		{"set with a subquery", "set @v = (select email from test_table limit 1)", planbuilder.PlanSet, false, true, 1},
	}

	// test_table is readable only by "superuser". The caller "u2" has ADMIN on
	// ct (the table it creates) and nothing on test_table: exactly the caller
	// the CREATE TABLE ... AS SELECT bypass served.
	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group02",
			TableNamesOrPrefixes: []string{"test_table"},
			Readers:              []string{"superuser"},
		}, {
			Name:                 "group03",
			TableNamesOrPrefixes: []string{"ct"},
			Admins:               []string{"u2"},
		}},
	}
	require.NoError(t, tableacl.InitFromProto(config))
	callerID := &querypb.VTGateCallerID{Username: "u2", Groups: []string{"eng", "beta"}}
	ctx := callerid.NewContext(t.Context(), nil, callerID)

	newServer := func(t *testing.T, flags executorFlags) *TabletServer {
		t.Helper()
		tsv := newTestTabletServer(ctx, flags, db)
		t.Cleanup(tsv.StopService)
		return tsv
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// connID is the transaction the statement runs in, if it needs
			// one, rolled back before the server stops so that the stop does
			// not wait out its grace period.
			connID := func(t *testing.T, tsv *TabletServer) int64 {
				if !tc.inTx {
					return 0
				}
				txID := newTransaction(tsv, nil)
				t.Cleanup(func() {
					_, err := tsv.Rollback(ctx, tsv.sm.Target(), txID)
					assert.NoError(t, err)
				})
				return txID
			}
			statsKey := strings.Join([]string{"test_table", "group02", tc.planID.String(), "u2"}, ".")
			wantErr := tc.planID.String() + " command denied to user 'u2', in groups [eng, beta], for table 'test_table' (ACL check error)"
			if tc.undetermined {
				statsKey = strings.Join([]string{"undetermined-table-set", "", tc.planID.String(), "u2"}, ".")
				wantErr = tc.planID.String() + " command denied to user 'u2', in groups [eng, beta], for a table set that cannot be determined (ACL check error)"
			}

			t.Run("strict table ACL denies", func(t *testing.T) {
				tsv := newServer(t, enableStrictTableACL)
				qre := newTestQueryExecutor(ctx, tsv, tc.query, connID(t, tsv))
				require.Equal(t, tc.planID, qre.plan.PlanID)
				require.Equal(t, tc.undetermined, qre.plan.TablesUndetermined)
				deniedBefore := tsv.stats.TableaclDenied.Counts()[statsKey]
				calledBefore := db.GetQueryCalledNum(tc.query)
				_, err := qre.Execute()
				require.Error(t, err, "a caller denied READER on the source must not run a statement that reads it")
				assert.Equal(t, calledBefore, db.GetQueryCalledNum(tc.query), "the backend must not see a statement the ACL denied")
				assert.Equal(t, vtrpcpb.Code_PERMISSION_DENIED, vterrors.Code(err))
				require.EqualError(t, err, wantErr)
				assert.Equal(t, deniedBefore+1, tsv.stats.TableaclDenied.Counts()[statsKey], "the denial must be counted under the right label")
			})

			t.Run("exempt caller runs", func(t *testing.T) {
				tsv := newServer(t, enableStrictTableACL)
				f, err := tableacl.GetCurrentACLFactory()
				require.NoError(t, err)
				tsv.qe.exemptACL, err = f.New([]string{"exempt-acl"})
				require.NoError(t, err)
				exemptCtx := callerid.NewContext(t.Context(), nil, &querypb.VTGateCallerID{Username: "exempt-acl"})
				qre := newTestQueryExecutor(exemptCtx, tsv, tc.query, connID(t, tsv))
				calledBefore := db.GetQueryCalledNum(tc.query)
				_, err = qre.Execute()
				require.NoError(t, err, "an exempt caller must still be able to run the statement under strict table ACL")
				assert.Equal(t, calledBefore+1, db.GetQueryCalledNum(tc.query), "the statement must reach the backend")
			})

			t.Run("dry run only records", func(t *testing.T) {
				tsv := newServer(t, enableStrictTableACL)
				tsv.qe.enableTableACLDryRun = true
				qre := newTestQueryExecutor(ctx, tsv, tc.query, connID(t, tsv))
				pseudoBefore := tsv.stats.TableaclPseudoDenied.Counts()[statsKey]
				calledBefore := db.GetQueryCalledNum(tc.query)
				_, err := qre.Execute()
				require.NoError(t, err, "a dry run must not enforce the ACL")
				assert.Equal(t, calledBefore+1, db.GetQueryCalledNum(tc.query), "the statement must reach the backend")
				assert.Equal(t, pseudoBefore+int64(tc.denials), tsv.stats.TableaclPseudoDenied.Counts()[statsKey], "a dry run must count each denial under the right label")
			})

			t.Run("strict table ACL off runs", func(t *testing.T) {
				tsv := newServer(t, noFlags)
				qre := newTestQueryExecutor(ctx, tsv, tc.query, connID(t, tsv))
				calledBefore := db.GetQueryCalledNum(tc.query)
				_, err := qre.Execute()
				require.NoError(t, err, "with strict table ACL off the statement must still run")
				assert.Equal(t, calledBefore+1, db.GetQueryCalledNum(tc.query), "the statement must reach the backend")
			})

			if !tc.undetermined {
				return
			}

			// The planner still derived ADMIN on ct for the flagged form. That
			// permission is checked before the statement fails closed, so a
			// caller lacking it is denied on ct by name, and a dry run records
			// both the ct denial and the undetermined one.
			u3 := &querypb.VTGateCallerID{Username: "u3"}
			u3Ctx := callerid.NewContext(t.Context(), nil, u3)
			ctKey := strings.Join([]string{"ct", "group03", tc.planID.String(), "u3"}, ".")
			undeterminedKey := strings.Join([]string{"undetermined-table-set", "", tc.planID.String(), "u3"}, ".")

			t.Run("strict table ACL denies on the derived table first", func(t *testing.T) {
				tsv := newServer(t, enableStrictTableACL)
				qre := newTestQueryExecutor(u3Ctx, tsv, tc.query, connID(t, tsv))
				deniedBefore := tsv.stats.TableaclDenied.Counts()[ctKey]
				undeterminedBefore := tsv.stats.TableaclDenied.Counts()[undeterminedKey]
				calledBefore := db.GetQueryCalledNum(tc.query)
				_, err := qre.Execute()
				require.EqualError(t, err, tc.planID.String()+" command denied to user 'u3' for table 'ct' (ACL check error)")
				assert.Equal(t, calledBefore, db.GetQueryCalledNum(tc.query), "the backend must not see a statement the ACL denied")
				assert.Equal(t, deniedBefore+1, tsv.stats.TableaclDenied.Counts()[ctKey], "the denial must be counted against ct")
				assert.Equal(t, undeterminedBefore, tsv.stats.TableaclDenied.Counts()[undeterminedKey], "a statement denied on a named table must not also be counted as undetermined")
			})

			t.Run("dry run records the derived table and the undetermined set", func(t *testing.T) {
				tsv := newServer(t, enableStrictTableACL)
				tsv.qe.enableTableACLDryRun = true
				qre := newTestQueryExecutor(u3Ctx, tsv, tc.query, connID(t, tsv))
				ctBefore := tsv.stats.TableaclPseudoDenied.Counts()[ctKey]
				undeterminedBefore := tsv.stats.TableaclPseudoDenied.Counts()[undeterminedKey]
				_, err := qre.Execute()
				require.NoError(t, err, "a dry run must not enforce the ACL")
				assert.Equal(t, ctBefore+1, tsv.stats.TableaclPseudoDenied.Counts()[ctKey], "a dry run must record the ct denial")
				assert.Equal(t, undeterminedBefore+1, tsv.stats.TableaclPseudoDenied.Counts()[undeterminedKey], "a dry run must record the undetermined denial too")
			})
		})
	}
}

func TestQueryExecutorTableAclDualTableExempt(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	defer db.Close()

	callerID := &querypb.VTGateCallerID{
		Username: "basic_username",
	}
	ctx := callerid.NewContext(t.Context(), nil, callerID)

	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{},
	}

	if err := tableacl.InitFromProto(config); err != nil {
		require.NoError(t, err)
	}

	// enable Config.StrictTableAcl
	tsv := newTestTabletServer(ctx, enableStrictTableACL, db)
	query := "select * from test_table where 1 != 1"
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	defer tsv.StopService()
	assert.Equal(t, planbuilder.PlanSelectImpossible, qre.plan.PlanID)
	// query should fail because nobody has read access to test_table
	_, err := qre.Execute()
	require.Equalf(t, vtrpcpb.Code_PERMISSION_DENIED, vterrors.Code(err), "qre.Execute: %v, want %v", vterrors.Code(err), vtrpcpb.Code_PERMISSION_DENIED)

	require.EqualError(t, err, `SelectImpossible command denied to user 'basic_username' for table 'test_table' (ACL check error)`)

	// table acl should be ignored when querying against dual table
	query = "select @@version_comment from dual limit 1"
	ctx = callerid.NewContext(t.Context(), nil, callerID)
	qre = newTestQueryExecutor(ctx, tsv, query, 0)
	_, err = qre.Execute()
	require.NoError(t, err)

	query = "(select 0 as x from dual where 1 != 1) union (select 1 as y from dual where 1 != 1)"
	ctx = callerid.NewContext(t.Context(), nil, callerID)
	qre = newTestQueryExecutor(ctx, tsv, query, 0)
	_, err = qre.Execute()
	require.NoError(t, err)
}

// TestQueryExecutorTableAclUserTableNamedDual verifies that a real user table
// named `dual` (referenced via backticks per the parser) is subject to ACL like
// any other table — it does NOT inherit the placeholder-dual ACL bypass.
func TestQueryExecutorTableAclUserTableNamedDual(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	defer db.Close()

	// Add a real user table named `dual` to the schema fixtures. The default
	// setUpQueryExecutorTest doesn't include it; we layer it on top.
	db.AddQuery(mysql.BaseShowTables, &sqltypes.Result{
		Fields: mysql.BaseShowTablesFields,
		Rows: [][]sqltypes.Value{
			mysql.BaseShowTablesRow("test_table", false, ""),
			mysql.BaseShowTablesRow("seq", false, "vitess_sequence"),
			mysql.BaseShowTablesRow("msg", false, "vitess_message,vt_ack_wait=30,vt_purge_after=120,vt_batch_size=1,vt_cache_size=10,vt_poller_interval=30"),
			mysql.BaseShowTablesRow("dual", false, ""),
		},
	})
	db.AddQuery(mysql.BaseShowPrimary, &sqltypes.Result{
		Fields: mysql.ShowPrimaryFields,
		Rows: [][]sqltypes.Value{
			mysql.ShowPrimaryRow("test_table", "pk"),
			mysql.ShowPrimaryRow("seq", "id"),
			mysql.ShowPrimaryRow("msg", "id"),
			mysql.ShowPrimaryRow("dual", "pk"),
		},
	})
	db.MockQueriesForTable("dual", &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "pk",
			Type: sqltypes.Int32,
		}},
	})

	username := "basic_username"
	callerID := &querypb.VTGateCallerID{Username: username}
	ctx := callerid.NewContext(context.Background(), nil, callerID)

	// ACL config exists but does not authorize this caller for the `dual` table.
	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group01",
			TableNamesOrPrefixes: []string{"test_table"},
			Readers:              []string{username},
		}},
	}
	require.NoErrorf(t, tableacl.InitFromProto(config), "unable to load tableacl config")

	tsv := newTestTabletServer(ctx, enableStrictTableACL, db)
	defer tsv.StopService()

	// Backtick-quoted form references the user table (post-#19579), not the
	// placeholder. ACL must apply.
	query := "select * from `dual` limit 1000"
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	_, err := qre.Execute()
	require.Error(t, err, "ACL should deny access to user table `dual`")
	require.Equalf(t, vtrpcpb.Code_PERMISSION_DENIED, vterrors.Code(err), "qre.Execute: %v, want %v", vterrors.Code(err), vtrpcpb.Code_PERMISSION_DENIED)
	assert.EqualError(t, err, `Select command denied to user 'basic_username' for table 'dual' (ACL check error)`)
}

func TestQueryExecutorTableAclExemptACL(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	query := "select * from test_table limit 1000"
	want := &sqltypes.Result{
		Fields: getTestTableFields(),
		Rows:   [][]sqltypes.Value{},
	}
	db.AddQuery(query, want)
	db.AddQuery("select * from test_table where 1 != 1", &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	username := "u2"
	callerID := &querypb.VTGateCallerID{
		Username: username,
		Groups:   []string{"eng", "beta"},
	}
	ctx := callerid.NewContext(t.Context(), nil, callerID)

	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group02",
			TableNamesOrPrefixes: []string{"test_table"},
			Readers:              []string{"u1"},
		}},
	}

	if err := tableacl.InitFromProto(config); err != nil {
		require.NoError(t, err)
	}

	// enable Config.StrictTableAcl
	tsv := newTestTabletServer(ctx, enableStrictTableACL, db)
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	defer tsv.StopService()
	assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
	// query should fail because current user do not have read permissions
	_, err := qre.Execute()
	require.Equalf(t, vtrpcpb.Code_PERMISSION_DENIED, vterrors.Code(err), "qre.Execute: %v, want %v", vterrors.Code(err), vtrpcpb.Code_PERMISSION_DENIED)
	require.EqualError(t, err, `Select command denied to user 'u2', in groups [eng, beta], for table 'test_table' (ACL check error)`)

	// table acl should be ignored since this is an exempt user.
	username = "exempt-acl"
	f, _ := tableacl.GetCurrentACLFactory()
	if tsv.qe.exemptACL, err = f.New([]string{username}); err != nil {
		require.NoError(t, err)
	}
	callerID = &querypb.VTGateCallerID{
		Username: username,
	}
	ctx = callerid.NewContext(t.Context(), nil, callerID)

	qre = newTestQueryExecutor(ctx, tsv, query, 0)
	_, err = qre.Execute()
	require.NoError(t, err, "qre.Execute: nil, want: error")
}

func TestQueryExecutorTableAclDryRun(t *testing.T) {
	aclName := fmt.Sprintf("simpleacl-test-%d", rand.Int64())
	tableacl.Register(aclName, &simpleacl.Factory{})
	tableacl.SetDefaultACL(aclName)
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	query := "select * from test_table limit 1000"
	want := &sqltypes.Result{
		Fields: getTestTableFields(),
		Rows:   [][]sqltypes.Value{},
	}
	db.AddQuery(query, want)
	db.AddQuery("select * from test_table where 1 != 1", &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	username := "u2"
	callerID := &querypb.VTGateCallerID{
		Username: username,
	}
	ctx := callerid.NewContext(t.Context(), nil, callerID)

	config := &tableaclpb.Config{
		TableGroups: []*tableaclpb.TableGroupSpec{{
			Name:                 "group02",
			TableNamesOrPrefixes: []string{"test_table"},
			Readers:              []string{"u1"},
		}},
	}

	if err := tableacl.InitFromProto(config); err != nil {
		require.NoError(t, err)
	}

	tableACLStatsKey := strings.Join([]string{
		"test_table",
		"group02",
		planbuilder.PlanSelect.String(),
		username,
	}, ".")
	// enable Config.StrictTableAcl
	tsv := newTestTabletServer(ctx, enableStrictTableACL, db)
	tsv.qe.enableTableACLDryRun = true
	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	defer tsv.StopService()
	assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
	beforeCount := tsv.stats.TableaclPseudoDenied.Counts()[tableACLStatsKey]
	// query should fail because current user do not have read permissions
	_, err := qre.Execute()
	require.NoError(t, err)
	afterCount := tsv.stats.TableaclPseudoDenied.Counts()[tableACLStatsKey]
	require.Equalf(t, beforeCount+1, afterCount, "table acl pseudo denied count should increase by one. got: %d, want: %d", afterCount, beforeCount+1)
}

func TestQueryExecutorDenyListQRFail(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	query := "select * from test_table where name = 1 limit 1000"
	expandedQuery := "select pk from test_table use index (`index`) where name = 1 limit 1000"
	expected := &sqltypes.Result{
		Fields: getTestTableFields(),
	}
	db.AddQuery(query, expected)
	db.AddQuery(expandedQuery, expected)

	db.AddQuery("select * from test_table where 1 != 1", &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	bannedAddr := "127.0.0.1"
	bannedUser := "u2"

	alterRule := rules.NewQueryRule("disable update", "disable update", rules.QRFail)
	alterRule.SetIPCond(bannedAddr)
	alterRule.SetUserCond(bannedUser)
	alterRule.SetQueryCond("select.*")
	alterRule.AddPlanCond(planbuilder.PlanSelect)
	alterRule.AddTableCond("test_table")

	rulesName := "denyListRulesQRFail"
	rules := rules.New()
	rules.Add(alterRule)

	callInfo := &fakecallinfo.FakeCallInfo{
		Remote: bannedAddr,
		User:   bannedUser,
	}
	ctx := callinfo.NewContext(t.Context(), callInfo)
	tsv := newTestTabletServer(ctx, noFlags, db)
	tsv.qe.queryRuleSources.UnRegisterSource(rulesName)
	tsv.qe.queryRuleSources.RegisterSource(rulesName)
	defer tsv.qe.queryRuleSources.UnRegisterSource(rulesName)

	if err := tsv.qe.queryRuleSources.SetRules(rulesName, rules); err != nil {
		require.NoError(t, err)
	}

	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	defer tsv.StopService()

	assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
	// execute should fail because query has a table which is part of the denylist
	_, err := qre.Execute()
	require.Equalf(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err), "qre.Execute: %v, want %v", vterrors.Code(err), vtrpcpb.Code_INVALID_ARGUMENT)
}

func TestQueryExecutorDenyListQRRetry(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	query := "select * from test_table where name = 1 limit 1000"
	expandedQuery := "select pk from test_table use index (`index`) where name = 1 limit 1000"
	expected := &sqltypes.Result{
		Fields: getTestTableFields(),
	}
	db.AddQuery(query, expected)
	db.AddQuery(expandedQuery, expected)

	db.AddQuery("select * from test_table where 1 != 1", &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	bannedAddr := "127.0.0.1"
	bannedUser := "x"

	alterRule := rules.NewQueryRule("disable update", "disable update", rules.QRFailRetry)
	alterRule.SetIPCond(bannedAddr)
	alterRule.SetUserCond(bannedUser)
	alterRule.SetQueryCond("select.*")
	alterRule.AddPlanCond(planbuilder.PlanSelect)
	alterRule.AddTableCond("test_table")

	rulesName := "denyListRulesQRRetry"
	rules := rules.New()
	rules.Add(alterRule)

	callInfo := &fakecallinfo.FakeCallInfo{
		Remote: bannedAddr,
		User:   bannedUser,
	}
	ctx := callinfo.NewContext(t.Context(), callInfo)
	tsv := newTestTabletServer(ctx, noFlags, db)
	tsv.qe.queryRuleSources.UnRegisterSource(rulesName)
	tsv.qe.queryRuleSources.RegisterSource(rulesName)
	defer tsv.qe.queryRuleSources.UnRegisterSource(rulesName)

	if err := tsv.qe.queryRuleSources.SetRules(rulesName, rules); err != nil {
		require.NoError(t, err)
	}

	qre := newTestQueryExecutor(ctx, tsv, query, 0)
	defer tsv.StopService()

	assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
	_, err := qre.Execute()
	require.Equalf(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err), "tsv.qe.queryRuleSources.SetRules: %v, want %v", vterrors.Code(err), vtrpcpb.Code_FAILED_PRECONDITION)
}

func TestReplaceSchemaName(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()

	queryFmt := "select * from information_schema.`schema_name` where `schema_name` = %s"
	inQuery := fmt.Sprintf(queryFmt, ":"+sqltypes.BvSchemaName)
	wantQuery := fmt.Sprintf(queryFmt, fmt.Sprintf(
		"'%s' limit %d",
		db.Name(),
		10001,
	))
	wantQueryStream := fmt.Sprintf(queryFmt, fmt.Sprintf(
		"'%s'",
		db.Name(),
	))

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()

	db.AddQuery(wantQuery, &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	db.AddQuery(wantQueryStream, &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	// Test non streaming execute.
	{
		qre := newTestQueryExecutor(ctx, tsv, inQuery, 0)
		assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
		// Any value other than nil should cause QueryExecutor to replace the
		// schema name.
		qre.bindVars[sqltypes.BvReplaceSchemaName] = sqltypes.NullBindVariable
		_, err := qre.Execute()
		require.NoError(t, err)
		_, ok := qre.bindVars[sqltypes.BvSchemaName]
		require.True(t, ok)
	}

	// Test streaming execute.
	{
		qre := newTestQueryExecutorStreaming(ctx, tsv, inQuery, 0)
		// Stream only replaces schema name when plan is PlanSelect.
		assert.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)
		// Any value other than nil should cause QueryExecutor to replace the
		// schema name.
		qre.bindVars[sqltypes.BvReplaceSchemaName] = sqltypes.NullBindVariable
		err := qre.Stream(func(_ *sqltypes.Result) error {
			_, ok := qre.bindVars[sqltypes.BvSchemaName]
			require.True(t, ok)
			return nil
		})
		require.NoError(t, err)
	}
}

// A SELECT carrying a lock function can also reference an information_schema
// table rewritten by vtgate, so both execution paths must resolve
// :__vtschemaname before the query reaches MySQL. Lock functions require a
// reserved connection, so both paths run on a transaction connection here.
func TestReplaceSchemaNameSelectLockFunc(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()

	queryFmt := "select get_lock('vt_lock', 10) from information_schema.`schema_name` where `schema_name` = %s"
	inQuery := fmt.Sprintf(queryFmt, ":"+sqltypes.BvSchemaName)
	wantQueryExec := fmt.Sprintf(queryFmt, fmt.Sprintf(
		"'%s' limit %d",
		db.Name(),
		10001,
	))
	wantQueryStream := fmt.Sprintf(queryFmt, fmt.Sprintf(
		"'%s'",
		db.Name(),
	))

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()

	db.AddQuery(wantQueryExec, &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	db.AddQuery(wantQueryStream, &sqltypes.Result{
		Fields: getTestTableFields(),
	})

	target := tsv.sm.Target()

	// Test non streaming execute.
	{
		txID := newTransaction(tsv, nil)
		defer func() { _, _ = tsv.Rollback(ctx, target, txID) }()
		qre := newTestQueryExecutor(ctx, tsv, inQuery, txID)
		require.Equal(t, planbuilder.PlanSelectLockFunc, qre.plan.PlanID)
		qre.bindVars[sqltypes.BvReplaceSchemaName] = sqltypes.NullBindVariable
		_, err := qre.Execute()
		require.NoError(t, err)
		require.Contains(t, qre.bindVars, sqltypes.BvSchemaName)
	}

	// Test streaming execute.
	{
		txID := newTransaction(tsv, nil)
		defer func() { _, _ = tsv.Rollback(ctx, target, txID) }()
		qre := newTestQueryExecutorStreaming(ctx, tsv, inQuery, txID)
		require.Equal(t, planbuilder.PlanSelectLockFunc, qre.plan.PlanID)
		qre.bindVars[sqltypes.BvReplaceSchemaName] = sqltypes.NullBindVariable
		err := qre.Stream(func(_ *sqltypes.Result) error { return nil })
		require.NoError(t, err)
		require.Contains(t, qre.bindVars, sqltypes.BvSchemaName)
	}
}

// TestQueryExecutorStreamDML verifies that DML executed on the streaming path
// (StreamExecute) runs through the same transactional machinery as Execute and
// delivers its single result through the callback. Before the fix for #19561
// and #19564, BuildStreaming rejected DML outright and Stream had no DML
// handling, so DML in OLAP mode could not start an implicit transaction.
func TestQueryExecutorStreamDML(t *testing.T) {
	dmlResult := &sqltypes.Result{RowsAffected: 1}

	testcases := []struct {
		input     string
		dbQuery   string
		planWant  planbuilder.PlanType
		inTxQuery string
	}{
		{
			input:    "insert into test_table(a) values(1)",
			dbQuery:  "insert into test_table(a) values (1)",
			planWant: planbuilder.PlanInsert,
		},
		{
			input:    "update test_table set a=1",
			dbQuery:  "update test_table set a = 1 limit 10001",
			planWant: planbuilder.PlanUpdateLimit,
		},
		{
			input:    "delete from test_table where pk = 1",
			dbQuery:  "delete from test_table where pk = 1 limit 10001",
			planWant: planbuilder.PlanDeleteLimit,
		},
	}

	for _, tcase := range testcases {
		t.Run(tcase.input, func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			defer db.Close()
			db.AddQuery(tcase.dbQuery, dmlResult)
			ctx := t.Context()
			tsv := newTestTabletServer(ctx, noFlags, db)
			defer tsv.StopService()

			// Run the DML outside a transaction (autocommit).
			qre := newTestQueryExecutorStreaming(ctx, tsv, tcase.input, 0)
			require.Equal(t, tcase.planWant, qre.plan.PlanID)

			var got *sqltypes.Result
			err := qre.Stream(func(result *sqltypes.Result) error {
				got = result
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, dmlResult, got)
			// The streamed DML result must be reflected in the query log,
			// just like the non-streaming Execute path.
			assert.Equal(t, int(dmlResult.RowsAffected), qre.logStats.RowsAffected)

			// Run the DML inside an existing transaction.
			target := tsv.sm.Target()
			state, err := tsv.Begin(ctx, nil, target, nil)
			require.NoError(t, err)
			defer tsv.Commit(ctx, target, state.TransactionID)

			qre = newTestQueryExecutorStreaming(ctx, tsv, tcase.input, state.TransactionID)
			got = nil
			err = qre.Stream(func(result *sqltypes.Result) error {
				got = result
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, dmlResult, got)
		})
	}
}

// TestQueryExecutorStreamDMLErrorStatsOnPermissionDenied verifies that a streamed
// DML rejected by checkPermissions (a QRFail query rule) still records per-table
// error stats, matching the non-streaming Execute path. The permission and request
// throttler checks run early, before the DML reaches the database, so streamDML's
// stats defer must be registered ahead of them to record these rejections.
func TestQueryExecutorStreamDMLErrorStatsOnPermissionDenied(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()

	query := "insert into test_table(a) values(1)"

	bannedAddr := "127.0.0.1"
	bannedUser := "u2"

	denyRule := rules.NewQueryRule("disable insert", "disable insert", rules.QRFail)
	denyRule.SetIPCond(bannedAddr)
	denyRule.SetUserCond(bannedUser)
	denyRule.AddPlanCond(planbuilder.PlanInsert)
	denyRule.AddTableCond("test_table")

	rulesName := "denyListStreamDMLQRFail"
	qrs := rules.New()
	qrs.Add(denyRule)

	callInfo := &fakecallinfo.FakeCallInfo{
		Remote: bannedAddr,
		User:   bannedUser,
	}
	ctx := callinfo.NewContext(t.Context(), callInfo)
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()
	tsv.qe.queryRuleSources.UnRegisterSource(rulesName)
	tsv.qe.queryRuleSources.RegisterSource(rulesName)
	defer tsv.qe.queryRuleSources.UnRegisterSource(rulesName)
	require.NoError(t, tsv.qe.queryRuleSources.SetRules(rulesName, qrs))

	qre := newTestQueryExecutorStreaming(ctx, tsv, query, 0)
	require.Equal(t, planbuilder.PlanInsert, qre.plan.PlanID)

	errCountBefore := tsv.qe.queryErrorCounts.Counts()["test_table.Insert"]
	err := qre.Stream(func(*sqltypes.Result) error { return nil })
	require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

	errCountAfter := tsv.qe.queryErrorCounts.Counts()["test_table.Insert"]
	assert.Equal(t, errCountBefore+1, errCountAfter,
		"streamed DML rejected by checkPermissions must record per-table error stats like Execute")
}

// TestQueryExecutorStreamErrorStatsOnPermissionDenied verifies that a streamed
// SELECT rejected by checkPermissions (a QRFail query rule) still records
// per-table error stats, matching the non-streaming Execute path. Stream's
// stats defer reads the named error return, so it observes the rejections from
// the permission and request throttler checks even though they run before any
// query execution; this test pins the defer being registered ahead of those
// checks.
func TestQueryExecutorStreamErrorStatsOnPermissionDenied(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()

	query := "select * from test_table"

	bannedAddr := "127.0.0.1"
	bannedUser := "u2"

	denyRule := rules.NewQueryRule("disable select", "disable select", rules.QRFail)
	denyRule.SetIPCond(bannedAddr)
	denyRule.SetUserCond(bannedUser)
	denyRule.AddPlanCond(planbuilder.PlanSelect)
	denyRule.AddTableCond("test_table")

	rulesName := "denyListStreamSelectQRFail"
	qrs := rules.New()
	qrs.Add(denyRule)

	callInfo := &fakecallinfo.FakeCallInfo{
		Remote: bannedAddr,
		User:   bannedUser,
	}
	ctx := callinfo.NewContext(t.Context(), callInfo)
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()
	tsv.qe.queryRuleSources.UnRegisterSource(rulesName)
	tsv.qe.queryRuleSources.RegisterSource(rulesName)
	defer tsv.qe.queryRuleSources.UnRegisterSource(rulesName)
	require.NoError(t, tsv.qe.queryRuleSources.SetRules(rulesName, qrs))

	qre := newTestQueryExecutorStreaming(ctx, tsv, query, 0)
	require.Equal(t, planbuilder.PlanSelect, qre.plan.PlanID)

	errCountBefore := tsv.qe.queryErrorCounts.Counts()["test_table.Select"]
	err := qre.Stream(func(*sqltypes.Result) error { return nil })
	require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

	errCountAfter := tsv.qe.queryErrorCounts.Counts()["test_table.Select"]
	assert.Equal(t, errCountBefore+1, errCountAfter,
		"streamed SELECT rejected by checkPermissions must record per-table error stats like Execute")
}

// TestQueryExecutorStreamDMLAppliesQueryTimeout verifies that autocommit DML on
// the streaming path runs under the query timeout, like the non-streaming
// Execute path. StreamExecute leaves the request timeout unset when there is no
// transaction (transactionID == 0), so without applying it for DML a stuck
// INSERT/UPDATE/DELETE would run without a query deadline.
func TestQueryExecutorStreamDMLAppliesQueryTimeout(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()

	query := "insert into test_table(a) values(1)"
	db.AddQuery("insert into test_table(a) values (1)", &sqltypes.Result{RowsAffected: 1})

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()

	qre := newTestQueryExecutorStreaming(ctx, tsv, query, 0)
	require.Equal(t, planbuilder.PlanInsert, qre.plan.PlanID)

	// Precondition: the executor context starts without a deadline. The unit test
	// bypasses StreamExecute, which is where a transaction's timeout is set.
	_, ok := qre.ctx.Deadline()
	require.False(t, ok)

	err := qre.Stream(func(*sqltypes.Result) error { return nil })
	require.NoError(t, err)

	// streamDML must have bounded the autocommit DML with the query timeout,
	// mirroring Execute's loadQueryTimeoutWithTxAndOptions(0, options).
	deadline, ok := qre.ctx.Deadline()
	require.True(t, ok, "autocommit streamed DML must run under the query timeout, like Execute")
	assert.LessOrEqual(t, time.Until(deadline), tsv.loadQueryTimeout(),
		"the deadline must come from the query timeout")
}

func TestQueryExecutorShouldConsolidate(t *testing.T) {
	testCases := []struct {
		// whether or not the consolidator is enabled by default on the tablet
		consolidatorEnabledByDefault bool
		// query-specific consolidator override, unspecified by default
		consolidatorExecuteOption querypb.ExecuteOptions_Consolidator
		// whether or not the consolidator is waiting on the results of an
		// identical running query
		consolidatorHasIdenticalQuery bool
		// whether or not the query should be consolidated
		expectConsolidate bool
		// whether or not the query should be exec'd (= sent to db)
		expectExec bool
		// query to run
		input string
	}{
		{
			consolidatorEnabledByDefault:  true,
			consolidatorExecuteOption:     querypb.ExecuteOptions_CONSOLIDATOR_UNSPECIFIED,
			consolidatorHasIdenticalQuery: false,
			expectConsolidate:             true,
			expectExec:                    true,
			input:                         "select * from t limit 10001",
		},
		{
			consolidatorEnabledByDefault:  true,
			consolidatorExecuteOption:     querypb.ExecuteOptions_CONSOLIDATOR_UNSPECIFIED,
			consolidatorHasIdenticalQuery: true,
			expectConsolidate:             true,
			expectExec:                    false,
			input:                         "select * from t limit 10001",
		},
		{
			consolidatorEnabledByDefault:  true,
			consolidatorExecuteOption:     querypb.ExecuteOptions_CONSOLIDATOR_DISABLED,
			consolidatorHasIdenticalQuery: true,
			expectConsolidate:             false,
			expectExec:                    true,
			input:                         "select * from t limit 10001",
		},
		{
			consolidatorEnabledByDefault:  false,
			consolidatorExecuteOption:     querypb.ExecuteOptions_CONSOLIDATOR_DISABLED,
			consolidatorHasIdenticalQuery: true,
			expectConsolidate:             false,
			expectExec:                    true,
			input:                         "select * from t limit 10001",
		},
		{
			consolidatorEnabledByDefault:  false,
			consolidatorExecuteOption:     querypb.ExecuteOptions_CONSOLIDATOR_ENABLED,
			consolidatorHasIdenticalQuery: false,
			expectConsolidate:             true,
			expectExec:                    true,
			input:                         "select * from t limit 10001",
		},
		{
			consolidatorEnabledByDefault:  false,
			consolidatorExecuteOption:     querypb.ExecuteOptions_CONSOLIDATOR_ENABLED,
			consolidatorHasIdenticalQuery: true,
			expectConsolidate:             true,
			expectExec:                    false,
			input:                         "select * from t limit 10001",
		},
	}
	for _, tcase := range testCases {
		name := fmt.Sprintf("table-consolidator:%t;query-consolidator:%v;identical-query:%t",
			tcase.consolidatorEnabledByDefault, tcase.consolidatorExecuteOption, tcase.consolidatorHasIdenticalQuery)
		t.Run(name, func(t *testing.T) {
			// Set up fake db, tablet server (with fake consolidator), and executor.

			db := setUpQueryExecutorTest(t)
			defer db.Close()

			ctx := t.Context()
			flags := noFlags
			if tcase.consolidatorEnabledByDefault {
				flags = enableConsolidator
			}

			tsv := newTestTabletServer(ctx, flags, db)
			defer tsv.StopService()

			fakeConsolidator := sync2.NewFakeConsolidator()
			tsv.qe.consolidator = fakeConsolidator

			qre := newTestQueryExecutor(t.Context(), tsv, tcase.input, 0)
			qre.options = &querypb.ExecuteOptions{Consolidator: tcase.consolidatorExecuteOption}

			result := &sqltypes.Result{
				Fields: getTestTableFields(),
			}

			// Set up consolidator pre-conditions.

			fakePendingResult := &sync2.FakePendingResult{Consolidator: fakeConsolidator}
			fakePendingResult.SetResult(result)
			fakeConsolidator.CreateReturn = &sync2.FakeConsolidatorCreateReturn{
				Created:       !tcase.consolidatorHasIdenticalQuery,
				PendingResult: fakePendingResult,
			}

			// Set up database query/response.

			db.AddQuery(tcase.input, result)

			// Execute query.

			_, err := qre.Execute()
			require.NoError(t, err)

			// Verify expectations.

			if tcase.expectConsolidate {
				require.Len(t, fakeConsolidator.CreateCalls, 1)
				require.Len(t, fakeConsolidator.CreateReturns, 1)
				if tcase.consolidatorHasIdenticalQuery {
					require.Equal(t, 0, fakePendingResult.BroadcastCalls)
					require.Equal(t, 1, fakePendingResult.WaitCalls)
				} else {
					require.Equal(t, 1, fakePendingResult.BroadcastCalls)
					require.Equal(t, 0, fakePendingResult.WaitCalls)
				}
			} else {
				require.Empty(t, fakeConsolidator.CreateCalls)
			}

			if tcase.expectExec {
				require.Equal(t, 1, db.GetQueryCalledNum(tcase.input))
			} else {
				require.Equal(t, 0, db.GetQueryCalledNum(tcase.input))
			}

			db.VerifyAllExecutedOrFail()
		})
	}
}

func TestQueryExecutorConsolidatorWaiterCapFallback(t *testing.T) {
	// Test that when the consolidator waiter cap is reached, queries fall back
	// to independent execution instead of returning empty results.

	db := setUpQueryExecutorTest(t)
	defer db.Close()

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, enableConsolidator, db)
	defer tsv.StopService()

	// Set a waiter cap of 1
	tsv.config.ConsolidatorQueryWaiterCap = 1

	fakeConsolidator := sync2.NewFakeConsolidator()
	tsv.qe.consolidator = fakeConsolidator

	input := "select * from t limit 10001"
	result := &sqltypes.Result{
		Fields: getTestTableFields(),
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt32(1),   // pk
			sqltypes.NewInt32(100), // name
			sqltypes.NewInt32(200), // addr
		}},
	}

	// Set up consolidator to simulate an identical query already running (Created=false)
	fakePendingResult := &sync2.FakePendingResult{Consolidator: fakeConsolidator}
	fakePendingResult.SetResult(result)
	// Start with waiter count above the cap (2 > 1), so the condition fails
	fakePendingResult.WaiterCount = 2
	fakeConsolidator.SetTotalWaiterCount(2)

	fakeConsolidator.CreateReturn = &sync2.FakeConsolidatorCreateReturn{
		Created:       false, // Simulate identical query already running
		PendingResult: fakePendingResult,
	}

	// Set up database query/response for fallback execution
	db.AddQuery(input, result)

	qre := newTestQueryExecutor(t.Context(), tsv, input, 0)
	qre.options = &querypb.ExecuteOptions{Consolidator: querypb.ExecuteOptions_CONSOLIDATOR_ENABLED}

	// Execute query
	actualResult, err := qre.Execute()
	require.NoError(t, err)
	require.NotNil(t, actualResult)

	// Verify we got the correct result (not empty)
	require.Equal(t, result.Fields, actualResult.Fields)
	require.Equal(t, result.Rows, actualResult.Rows)

	// Verify consolidator was attempted
	require.Len(t, fakeConsolidator.CreateCalls, 1)

	// Verify we did NOT wait (because waiter cap was exceeded)
	require.Equal(t, 0, fakePendingResult.WaitCalls)

	// Verify we did NOT broadcast (because we're not the original)
	require.Equal(t, 0, fakePendingResult.BroadcastCalls)

	// Verify AddWaiterCounter was called once with -1 (cleanup)
	require.Len(t, fakePendingResult.AddWaiterCounterCalls, 1)
	require.Equal(t, int64(-1), fakePendingResult.AddWaiterCounterCalls[0])

	// Verify fallback executed the query independently
	require.Equal(t, 1, db.GetQueryCalledNum(input))

	db.VerifyAllExecutedOrFail()
}

func TestQueryExecutorConsolidatorRejectOnCap(t *testing.T) {
	tests := []struct {
		name            string
		rejectOnCap     bool
		wantErr         bool
		wantErrCode     vtrpcpb.Code
		wantErrMsg      string
		wantDBQueries   int
		wantWaitCalls   int
		wantCounterArgs []int64
	}{
		{
			name:            "reject enabled",
			rejectOnCap:     true,
			wantErr:         true,
			wantErrCode:     vtrpcpb.Code_RESOURCE_EXHAUSTED,
			wantErrMsg:      "consolidator waiter cap exceeded",
			wantDBQueries:   0,
			wantWaitCalls:   0,
			wantCounterArgs: []int64{-1},
		},
		{
			name:            "reject disabled falls back to independent execution",
			rejectOnCap:     false,
			wantErr:         false,
			wantDBQueries:   1,
			wantWaitCalls:   0,
			wantCounterArgs: []int64{-1},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			defer db.Close()

			ctx := context.Background()
			tsv := newTestTabletServer(ctx, enableConsolidator, db)
			defer tsv.StopService()

			tsv.config.ConsolidatorQueryWaiterCap = 1
			tsv.config.ConsolidatorRejectOnCap = tc.rejectOnCap

			fakeConsolidator := sync2.NewFakeConsolidator()
			tsv.qe.consolidator = fakeConsolidator

			input := "select * from t limit 10001"
			result := &sqltypes.Result{
				Fields: getTestTableFields(),
				Rows: [][]sqltypes.Value{{
					sqltypes.NewInt32(1),
					sqltypes.NewInt32(100),
					sqltypes.NewInt32(200),
				}},
			}

			fakePendingResult := &sync2.FakePendingResult{Consolidator: fakeConsolidator}
			fakePendingResult.SetResult(result)
			fakePendingResult.WaiterCount = 2
			fakeConsolidator.SetTotalWaiterCount(2)

			fakeConsolidator.CreateReturn = &sync2.FakeConsolidatorCreateReturn{
				Created:       false,
				PendingResult: fakePendingResult,
			}

			db.AddQuery(input, result)

			qre := newTestQueryExecutor(context.Background(), tsv, input, 0)
			qre.options = &querypb.ExecuteOptions{Consolidator: querypb.ExecuteOptions_CONSOLIDATOR_ENABLED}

			got, err := qre.Execute()
			if tc.wantErr {
				require.Error(t, err)
				assert.Equal(t, tc.wantErrCode, vterrors.Code(err))
				require.ErrorContains(t, err, tc.wantErrMsg)
			} else {
				require.NoError(t, err)
				require.NotNil(t, got)
			}

			require.Len(t, fakeConsolidator.CreateCalls, 1)
			require.Equal(t, tc.wantWaitCalls, fakePendingResult.WaitCalls)
			require.Equal(t, 0, fakePendingResult.BroadcastCalls)

			require.Len(t, fakePendingResult.AddWaiterCounterCalls, len(tc.wantCounterArgs))
			for i, wantArg := range tc.wantCounterArgs {
				require.Equal(t, wantArg, fakePendingResult.AddWaiterCounterCalls[i])
			}

			require.Equal(t, tc.wantDBQueries, db.GetQueryCalledNum(input))
		})
	}
}

func TestGetConnectionLogStats(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()

	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	input := "select * from test_table limit 1"

	// getConn() happy path
	qre := newTestQueryExecutor(ctx, tsv, input, 0)
	conn, err := qre.getConn()
	require.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Positive(t, qre.logStats.WaitingForConnection)

	// getStreamConn() happy path
	qre = newTestQueryExecutor(ctx, tsv, input, 0)
	conn, err = qre.getStreamConn()
	require.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Positive(t, qre.logStats.WaitingForConnection)

	// Close the db connection to induce connection errors
	db.Close()

	// getConn() error path
	qre = newTestQueryExecutor(ctx, tsv, input, 0)
	_, err = qre.getConn()
	require.Error(t, err)
	assert.Positive(t, qre.logStats.WaitingForConnection)

	// getStreamConn() error path
	qre = newTestQueryExecutor(ctx, tsv, input, 0)
	_, err = qre.getStreamConn()
	require.Error(t, err)
	assert.Positive(t, qre.logStats.WaitingForConnection)
}

type executorFlags int64

const (
	noFlags              executorFlags = 0
	enableStrictTableACL               = 1 << iota
	smallTxPool
	noTwopc
	shortTwopcAge
	smallResultSize
	disableOnlineDDL
	enableConsolidator
	enableTableACLDryRun
)

// newTestQueryExecutor uses a package level variable testTabletServer defined in tabletserver_test.go
// A SET statement whose sql_mode value cannot be judged at plan time (non-constant
// expression) is executed and the applied value is read back and validated, so a
// non-constant expression cannot put a dedicated connection into a mode vtgate
// rejects. On violation the previous sql_mode is restored, making the failed SET a
// no-op; the connection is only closed if the restore itself fails.
func TestQueryExecutorSetSQLModeVerify(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()

	const readQuery = "select @@sql_mode"
	const prevMode = "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES"
	const appliedMode = "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ONLY_FULL_GROUP_BY,ANSI"
	const restoreQuery = "set sql_mode = '" + prevMode + "'"
	modeResult := func(mode string) *sqltypes.Result {
		return sqltypes.MakeTestResult(sqltypes.MakeTestFields("@@sql_mode", "varchar"), mode)
	}

	setQuery := "set @@sql_mode = concat('AN', 'SI')"
	db.AddQuery(setQuery, &sqltypes.Result{})

	// a supported applied value passes the verification
	db.AddQuery(readQuery, modeResult(prevMode))
	txID := newTransaction(tsv, nil)
	qre := newTestQueryExecutor(ctx, tsv, setQuery, txID)
	require.Equal(t, planbuilder.PlanSet, qre.plan.PlanID)
	require.True(t, qre.plan.VerifySQLMode)
	_, err := qre.Execute()
	require.NoError(t, err)
	_, err = tsv.Rollback(ctx, tsv.sm.Target(), txID)
	require.NoError(t, err)

	// an unsupported applied value fails with vtgate's error and restores the previous
	// mode. The exact-match entry serves the snapshot read; the callback swaps in the
	// applied mode for the read-back after the SET executed.
	db.AddQuery(restoreQuery, &sqltypes.Result{})
	db.AddQueryPatternWithCallback("select @@sql_mode", modeResult(prevMode), func(string) {
		db.AddQuery(readQuery, modeResult(appliedMode))
	})
	db.DeleteQuery(readQuery)
	txID = newTransaction(tsv, nil)
	qre = newTestQueryExecutor(ctx, tsv, setQuery, txID)
	_, err = qre.Execute()
	require.EqualError(t, err, "setting the ANSI sql_mode is unsupported")
	require.Equal(t, 1, db.GetQueryCalledNum(restoreQuery))

	// the restore kept the connection usable: the transaction is still alive
	constQuery := "set @@sql_mode = 'STRICT_TRANS_TABLES'"
	db.AddQuery(constQuery, &sqltypes.Result{})
	qre = newTestQueryExecutor(ctx, tsv, constQuery, txID)
	require.False(t, qre.plan.VerifySQLMode)
	_, err = qre.Execute()
	require.NoError(t, err)
	_, err = tsv.Rollback(ctx, tsv.sm.Target(), txID)
	require.NoError(t, err)

	// when the restore itself fails, the connection is closed rather than left running
	// under the unsupported mode: the transaction is gone
	db.DeleteQuery(restoreQuery)
	db.AddRejectedQuery(restoreQuery, errRejected)
	db.DeleteQuery(readQuery)
	txID = newTransaction(tsv, nil)
	qre = newTestQueryExecutor(ctx, tsv, setQuery, txID)
	_, err = qre.Execute()
	require.EqualError(t, err, "setting the ANSI sql_mode is unsupported")
	qre = newTestQueryExecutor(ctx, tsv, constQuery, txID)
	_, err = qre.Execute()
	require.Error(t, err)

	// a read-back that does not decode as MySQL modes fails the same way: a constant
	// with an unknown mode name is rejected at plan time, and an expression producing
	// one must not fare better just because it cannot be judged. The single-assignment
	// restore keeps the connection usable.
	db.ClearQueryPattern()
	db.AddQuery(readQuery, modeResult("EMPTY_STRING_IS_NULL,STRICT_TRANS_TABLES"))
	unknownRestore := "set sql_mode = 'EMPTY_STRING_IS_NULL,STRICT_TRANS_TABLES'"
	db.AddQuery(unknownRestore, &sqltypes.Result{})
	txID = newTransaction(tsv, nil)
	qre = newTestQueryExecutor(ctx, tsv, setQuery, txID)
	_, err = qre.Execute()
	require.EqualError(t, err, "Variable 'sql_mode' can't be set to the value of 'EMPTY_STRING_IS_NULL'")
	require.Equal(t, 1, db.GetQueryCalledNum(unknownRestore))
	_, err = tsv.Rollback(ctx, tsv.sm.Target(), txID)
	require.NoError(t, err)

	// constant assignments are judged at plan time and need no read-back: with no
	// registered result for the read, any read would fail the statement
	db.DeleteQuery(readQuery)
	txID = newTransaction(tsv, nil)
	defer func() { _, _ = tsv.Rollback(ctx, tsv.sm.Target(), txID) }()
	qre = newTestQueryExecutor(ctx, tsv, constQuery, txID)
	_, err = qre.Execute()
	require.NoError(t, err)

	// a multi-assignment SET with a non-constant sql_mode is rejected at plan time: its
	// other assignments would already be applied by the time the mode can be judged,
	// while MySQL applies none of a SET's assignments when the statement fails
	multiSetQuery := "set @@sql_safe_updates = 1, @@sql_mode = concat('AN', 'SI')"
	_, err = tsv.qe.GetPlan(ctx, tabletenv.NewLogStats(ctx, "TestQueryExecutor", streamlog.NewQueryLogConfigForTest()), multiSetQuery, false, false)
	require.EqualError(t, err, "non-constant sql_mode value in a multi-assignment SET: "+multiSetQuery)

	// a failed read-back of the applied value undoes the statement as well: without
	// the read-back there is no telling what mode the connection is in
	db.ClearQueryPattern()
	db.DeleteQuery(readQuery)
	db.DeleteRejectedQuery(restoreQuery)
	db.AddQuery(restoreQuery, &sqltypes.Result{})
	db.AddQueryPatternWithCallback("select @@sql_mode", modeResult(prevMode), func(string) {
		db.AddRejectedQuery(readQuery, errRejected)
	})
	txID = newTransaction(tsv, nil)
	qre = newTestQueryExecutor(ctx, tsv, setQuery, txID)
	_, err = qre.Execute()
	require.ErrorContains(t, err, errRejected.Error())
	// re-registering restoreQuery reset its counter, so this is the one restore call
	require.Equal(t, 1, db.GetQueryCalledNum(restoreQuery))
	// the restore kept the connection usable: the transaction is still alive
	db.DeleteRejectedQuery(readQuery)
	qre = newTestQueryExecutor(ctx, tsv, constQuery, txID)
	_, err = qre.Execute()
	require.NoError(t, err)
	_, err = tsv.Rollback(ctx, tsv.sm.Target(), txID)
	require.NoError(t, err)

	// and when that restore fails too, the connection is closed
	db.ClearQueryPattern()
	db.DeleteQuery(readQuery)
	db.DeleteQuery(restoreQuery)
	db.AddRejectedQuery(restoreQuery, errRejected)
	db.AddQueryPatternWithCallback("select @@sql_mode", modeResult(prevMode), func(string) {
		db.AddRejectedQuery(readQuery, errRejected)
	})
	txID = newTransaction(tsv, nil)
	qre = newTestQueryExecutor(ctx, tsv, setQuery, txID)
	_, err = qre.Execute()
	require.ErrorContains(t, err, errRejected.Error())
	db.DeleteRejectedQuery(readQuery)
	qre = newTestQueryExecutor(ctx, tsv, constQuery, txID)
	_, err = qre.Execute()
	require.Error(t, err)
}

// A true reservation (get_lock, DDL) applies its settings by executing them directly on
// the tainted connection, without going through the settings pool's BuildSettingQuery —
// the sql_mode validation must hold on that path too.
func TestReserveSettingsRejectUnsupportedSQLModes(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	ctx := t.Context()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()

	_, _, err := tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{"set sql_mode = 'ANSI'"})
	require.EqualError(t, err, "setting the ANSI sql_mode is unsupported")

	// the reservation settings are applied with no verification afterwards, so values
	// that cannot be judged upfront are rejected: non-constant sql_mode expressions,
	// strings that do not parse, and statements that are not SET statements
	_, _, err = tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{"set sql_mode = concat('AN', 'SI')"})
	require.EqualError(t, err, "non-constant sql_mode value in connection settings")
	_, _, err = tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{"this is not SQL"})
	require.ErrorContains(t, err, "failed to parse connection setting at position 1")
	_, _, err = tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{"select 1 from dual"})
	require.EqualError(t, err, "connection setting at position 1 is not a SET statement")

	validSetting := "set sql_mode = 'STRICT_TRANS_TABLES'"
	db.AddQuery(validSetting, &sqltypes.Result{})
	connID, _, err := tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{validSetting})
	require.NoError(t, err)
	require.NoError(t, tsv.te.Release(ctx, connID))
}

// A connection starts out in a character set Vitess can parse safely, and a
// session must not be able to switch it to one it cannot: not through a SET
// statement sent to the query service, and not through connection settings,
// which a VTGate gRPC client controls through its session's system variables.
// Connection settings refuse any character set change, on the settings-pool
// path and on either reservation path, since undoing one restores the server's
// global character set.
func TestSettingsRejectUnsafeConnectionCharsets(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	t.Cleanup(db.Close)
	ctx := t.Context()
	tsv := newTestTabletServer(ctx, enableStrictTableACL, db)
	t.Cleanup(tsv.StopService)

	assertSettingRefused := func(t *testing.T, setting string) {
		const settingsErr = "the connection character set cannot be changed through connection settings"
		_, _, err := tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{setting})
		require.ErrorContains(t, err, settingsErr)
		_, err = tsv.te.Reserve(ctx, &querypb.ExecuteOptions{}, 0, []string{setting})
		require.ErrorContains(t, err, settingsErr)
		_, err = tsv.qe.GetConnSetting(ctx, []string{setting})
		require.ErrorContains(t, err, settingsErr)
	}

	for _, setting := range []string{"set character_set_client = 'gbk'", "set names 'sjis'", "set collation_connection = 'cp932_japanese_ci'"} {
		t.Run(setting, func(t *testing.T) {
			assertSettingRefused(t, setting)
			_, err := tsv.Execute(ctx, nil, tsv.sm.Target(), setting, nil, 0, 0, nil)
			require.ErrorContains(t, err, "unsupported connection character set")
			assert.Zero(t, db.GetQueryCalledNum(setting), "a rejected setting must not reach the backend")
		})
	}

	// even a safe character set is refused as a connection setting
	safeSetting := "set character_set_client = 'utf8mb4'"
	assertSettingRefused(t, safeSetting)
	assert.Zero(t, db.GetQueryCalledNum(safeSetting), "a refused setting must not reach the backend")

	// a user-defined variable named like a connection character set variable
	// changes no connection setting, so a reserved connection may assign it
	userVariableSetting := "set @charset = 'latin1'"
	db.AddQuery(userVariableSetting, &sqltypes.Result{})
	connID, _, err := tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{userVariableSetting})
	require.NoError(t, err)
	require.NoError(t, tsv.te.Release(ctx, connID))
	connID, err = tsv.te.Reserve(ctx, &querypb.ExecuteOptions{}, 0, []string{userVariableSetting})
	require.NoError(t, err)
	require.NoError(t, tsv.te.Release(ctx, connID))
	assert.Equal(t, 2, db.GetQueryCalledNum(userVariableSetting), "the pre-query must reach the backend on both reservation paths")
}

// A setting is applied with no table ACL check, so under strict table ACL one
// that could read a table through a subquery or a stored function is rejected
// before it reaches the backend, on the settings-pool path and on both
// reservation paths alike.
// Without strict table ACL there is nothing for the check to protect, and a
// vtgate from before the value was sent still sends a targeted session's SET
// expression as written, so the setting is accepted as it always was. A table
// ACL dry run accepts it too, as it lets through any request the ACL would deny.
func TestSettingsUnderStrictTableACL(t *testing.T) {
	subquerySetting := "set @@sql_select_limit = (select count(*) from test_table)"
	settingErr := "connection setting must not contain a subquery"

	t.Run("strict table ACL rejects", func(t *testing.T) {
		db := setUpQueryExecutorTest(t)
		defer db.Close()
		ctx := t.Context()
		tsv := newTestTabletServer(ctx, enableStrictTableACL, db)
		defer tsv.StopService()

		_, _, err := tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{subquerySetting})
		require.EqualError(t, err, settingErr)
		_, err = tsv.te.Reserve(ctx, &querypb.ExecuteOptions{}, 0, []string{subquerySetting})
		require.EqualError(t, err, settingErr)
		_, err = tsv.qe.GetConnSetting(ctx, []string{subquerySetting})
		require.EqualError(t, err, settingErr)
		assert.Zero(t, db.GetQueryCalledNum(subquerySetting), "a rejected setting must not reach the backend")
	})

	for _, tc := range []struct {
		name  string
		flags executorFlags
	}{
		{"without strict table ACL the setting is applied", noFlags},
		{"a strict table ACL dry run applies the setting", enableStrictTableACL | enableTableACLDryRun},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := setUpQueryExecutorTest(t)
			defer db.Close()
			ctx := t.Context()
			tsv := newTestTabletServer(ctx, tc.flags, db)
			defer tsv.StopService()
			db.AddQuery(subquerySetting, &sqltypes.Result{})

			connID, _, err := tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{subquerySetting})
			require.NoError(t, err)
			require.NoError(t, tsv.te.Release(ctx, connID))
			connID, err = tsv.te.Reserve(ctx, &querypb.ExecuteOptions{}, 0, []string{subquerySetting})
			require.NoError(t, err)
			require.NoError(t, tsv.te.Release(ctx, connID))
			assert.Equal(t, 2, db.GetQueryCalledNum(subquerySetting), "the setting is applied to each reserved connection")
			_, err = tsv.qe.GetConnSetting(ctx, []string{subquerySetting})
			require.NoError(t, err)
		})
	}

	functionSetting := "set @@time_zone = f()"
	functionErr := "connection setting must not call function 'f', which is not built into MySQL"
	notFound := sqlerror.NewSQLError(sqlerror.ERSPDoesNotExist, sqlerror.SSClientError, "FUNCTION does not exist")
	shutdown := sqlerror.NewSQLError(sqlerror.ERServerShutdown, sqlerror.SSNetError, "Server shutdown in progress")
	// applySettings applies settings on each path that takes them, and returns the errors.
	applySettings := func(t *testing.T, tsv *TabletServer, settings ...string) map[string]error {
		ctx, options, errs := t.Context(), &querypb.ExecuteOptions{}, map[string]error{}
		connID, _, err := tsv.te.ReserveBegin(ctx, options, settings)
		errs["ReserveBegin"] = err
		if err == nil {
			require.NoError(t, tsv.te.Release(ctx, connID))
		}
		connID, err = tsv.te.Reserve(ctx, options, 0, settings)
		errs["Reserve"] = err
		if err == nil {
			require.NoError(t, tsv.te.Release(ctx, connID))
		}
		_, errs["GetConnSetting"] = tsv.qe.GetConnSetting(ctx, settings)
		return errs
	}

	t.Run("strict table ACL rejects a stored function", func(t *testing.T) {
		db := setUpQueryExecutorTest(t)
		defer db.Close()
		tsv := newTestTabletServer(t.Context(), enableStrictTableACL, db)
		defer tsv.StopService()

		db.AddRejectedQuery(functionCheckQuery("f"), notFound)
		for path, err := range applySettings(t, tsv, functionSetting) {
			require.EqualError(t, err, functionErr, path)
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err), path)
		}
		for path, err := range applySettings(t, tsv, functionSetting, subquerySetting) {
			require.EqualError(t, err, settingErr, path)
		}
		// sqlparser takes endpoint for st_endpoint, but MySQL can have a stored endpoint.
		db.AddRejectedQuery(functionCheckQuery("endpoint"), notFound)
		for path, err := range applySettings(t, tsv, "set @@time_zone = endpoint(1)") {
			require.ErrorContains(t, err, "must not call function 'endpoint'", path)
		}
		db.AddRejectedQuery(functionCheckQuery("f"), shutdown)
		tsv.qe.functions.forgetStored()
		for path, err := range applySettings(t, tsv, functionSetting) {
			require.EqualError(t, err, "cannot tell whether function 'f' is built into MySQL", path)
		}
		assert.Zero(t, db.GetQueryCalledNum(functionSetting), "a rejected setting must not reach the backend")

		// Without the checker, a setting can't be checked, so none may be applied.
		tsv.te.functions = nil
		_, err := tsv.te.Reserve(t.Context(), &querypb.ExecuteOptions{}, 0, []string{functionSetting})
		require.ErrorContains(t, err, "VT13001")
	})

	t.Run("a dry run applies and logs a stored function", func(t *testing.T) {
		db := setUpQueryExecutorTest(t)
		defer db.Close()
		db.AddQuery(functionSetting, &sqltypes.Result{})
		origLogger := logSettingFunctionDryRun
		t.Cleanup(func() { logSettingFunctionDryRun = origLogger })
		for _, flags := range []executorFlags{enableTableACLDryRun, enableStrictTableACL | enableTableACLDryRun} {
			tsv := newTestTabletServer(t.Context(), flags, db)
			defer tsv.StopService()
			for _, reply := range []error{notFound, shutdown} {
				db.AddRejectedQuery(functionCheckQuery("f"), reply)
				tsv.qe.functions.forgetStored()
				before := db.GetQueryCalledNum(functionSetting)
				resetLog := func() {
					logSettingFunctionDryRun = logutil.NewThrottledLogger("SettingFunctionDryRun", time.Minute)
				}
				resetLog()
				for path, err := range applySettings(t, tsv, functionSetting) {
					require.NoError(t, err, path)
				}
				assert.False(t, logSettingFunctionDryRun.GetLastLogTime().IsZero())
				assert.Equal(t, before+2, db.GetQueryCalledNum(functionSetting))

				// A reservation logs too, and not only the settings pool.
				resetLog()
				connID, err := tsv.te.Reserve(t.Context(), &querypb.ExecuteOptions{}, 0, []string{functionSetting})
				require.NoError(t, err)
				require.NoError(t, tsv.te.Release(t.Context(), connID))
				assert.False(t, logSettingFunctionDryRun.GetLastLogTime().IsZero())
			}
		}
	})

	// the dry run logs a setting with a subquery only once the rest of the
	// settings validation has passed, so a setting rejected for another reason
	// is never logged as allowed
	t.Run("the dry run logs only a setting it applies", func(t *testing.T) {
		db := setUpQueryExecutorTest(t)
		defer db.Close()
		ctx := t.Context()
		tsv := newTestTabletServer(ctx, enableStrictTableACL|enableTableACLDryRun, db)
		defer tsv.StopService()
		db.AddQuery(subquerySetting, &sqltypes.Result{})

		origLogger := logSettingSubqueryDryRun
		t.Cleanup(func() { logSettingSubqueryDryRun = origLogger })
		resetLog := func() {
			logSettingSubqueryDryRun = logutil.NewThrottledLogger("SettingSubqueryDryRun", time.Minute)
		}
		logged := func() bool { return !logSettingSubqueryDryRun.GetLastLogTime().IsZero() }

		sqlModeSetting := "set @@sql_mode = (select 'ANSI' from dual)"
		sqlModeErr := "non-constant sql_mode value in connection settings"
		resetLog()
		_, _, err := tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{sqlModeSetting})
		require.ErrorContains(t, err, sqlModeErr)
		_, err = tsv.te.Reserve(ctx, &querypb.ExecuteOptions{}, 0, []string{sqlModeSetting})
		require.ErrorContains(t, err, sqlModeErr)
		_, err = tsv.qe.GetConnSetting(ctx, []string{sqlModeSetting})
		require.ErrorContains(t, err, sqlModeErr)
		_, err = tsv.qe.GetConnSetting(ctx, []string{"set @@global.max_connections = (select 1)"})
		require.ErrorContains(t, err, "session scope expected")
		assert.False(t, logged(), "a setting rejected by the rest of the validation must not be logged as allowed")

		resetLog()
		connID, _, err := tsv.te.ReserveBegin(ctx, &querypb.ExecuteOptions{}, []string{subquerySetting})
		require.NoError(t, err)
		require.NoError(t, tsv.te.Release(ctx, connID))
		assert.True(t, logged(), "ReserveBegin must log the setting it lets through")

		resetLog()
		connID, err = tsv.te.Reserve(ctx, &querypb.ExecuteOptions{}, 0, []string{subquerySetting})
		require.NoError(t, err)
		require.NoError(t, tsv.te.Release(ctx, connID))
		assert.True(t, logged(), "Reserve must log the setting it lets through")

		resetLog()
		_, err = tsv.qe.GetConnSetting(ctx, []string{subquerySetting})
		require.NoError(t, err)
		assert.True(t, logged(), "GetConnSetting must log the setting it lets through")
	})

	// the dry run logs the setting it lets through, and with
	// --sanitize-log-messages only the variables it sets, never its values
	t.Run("the dry run log of a setting is sanitized", func(t *testing.T) {
		parser := sqlparser.NewTestParser()
		secretSetting := "set @@sql_select_limit = (select count(*) from test_table where token = 'secret')"
		assert.Equal(t, secretSetting, settingForLog(secretSetting, false, parser))
		assert.Equal(t, "set @@sql_select_limit [values REDACTED]", settingForLog(secretSetting, true, parser))
		assert.Equal(t, "[REDACTED]", settingForLog("not a setting 'secret'", true, parser))
	})
}

func newTestTabletServer(ctx context.Context, flags executorFlags, db *fakesqldb.DB) *TabletServer {
	cfg := tabletenv.NewDefaultConfig()
	cfg.OltpReadPool.Size = 100
	if flags&smallTxPool > 0 {
		cfg.TxPool.Size = 3
	} else {
		cfg.TxPool.Size = 100
	}
	if flags&enableStrictTableACL > 0 {
		cfg.StrictTableACL = true
	} else {
		cfg.StrictTableACL = false
	}
	cfg.EnableTableACLDryRun = flags&enableTableACLDryRun > 0
	if flags&disableOnlineDDL > 0 {
		cfg.EnableOnlineDDL = false
	} else {
		cfg.EnableOnlineDDL = true
	}
	if flags&noTwopc > 0 {
		cfg.TwoPCAbandonAge = 0
	} else if flags&shortTwopcAge > 0 {
		cfg.TwoPCAbandonAge = 500 * time.Millisecond
	} else {
		cfg.TwoPCAbandonAge = 10 * time.Second
	}
	if flags&smallResultSize > 0 {
		cfg.Oltp.MaxRows = 2
	}
	if flags&enableConsolidator > 0 {
		cfg.Consolidator = tabletenv.Enable
	} else {
		cfg.Consolidator = tabletenv.Disable
	}
	dbconfigs := newDBConfigs(db)
	cfg.DB = dbconfigs
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	tsv := NewTabletServer(ctx, vtenv.NewTestEnv(), "TabletServerTest", cfg, memorytopo.NewServer(ctx, ""), &topodatapb.TabletAlias{}, srvTopoCounts)
	target := &querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	err := tsv.StartService(target, dbconfigs, nil /* mysqld */)
	if err != nil {
		panic(err)
	}
	return tsv
}

func newTransaction(tsv *TabletServer, options *querypb.ExecuteOptions) int64 {
	target := tsv.sm.Target()
	state, err := tsv.Begin(context.Background(), nil, target, options)
	if err != nil {
		panic(vterrors.Wrap(err, "failed to start a transaction"))
	}
	return state.TransactionID
}

func newTestQueryExecutor(ctx context.Context, tsv *TabletServer, sql string, txID int64) *QueryExecutor {
	return newTestQueryExecutorWithRowsLimit(ctx, tsv, sql, txID, false)
}

func newTestQueryExecutorWithRowsLimit(ctx context.Context, tsv *TabletServer, sql string, txID int64, noRowsLimit bool) *QueryExecutor {
	logStats := tabletenv.NewLogStats(ctx, "TestQueryExecutor", streamlog.NewQueryLogConfigForTest())
	plan, err := tsv.qe.GetPlan(ctx, logStats, sql, false, noRowsLimit)
	if err != nil {
		panic(err)
	}
	return newQueryExec(ctx, tsv, sql, txID, plan, logStats)
}

func newTestQueryExecutorStreaming(ctx context.Context, tsv *TabletServer, sql string, txID int64) *QueryExecutor {
	logStats := tabletenv.NewLogStats(ctx, "TestQueryExecutorStreaming", streamlog.NewQueryLogConfigForTest())
	plan, err := tsv.qe.GetStreamPlan(ctx, logStats, sql, false)
	if err != nil {
		panic(err)
	}
	return newQueryExec(ctx, tsv, sql, txID, plan, logStats)
}

func newQueryExec(ctx context.Context, tsv *TabletServer, sql string, txID int64, plan *TabletPlan, logStats *tabletenv.LogStats) *QueryExecutor {
	return &QueryExecutor{
		ctx:      ctx,
		query:    sql,
		bindVars: make(map[string]*querypb.BindVariable),
		connID:   txID,
		plan:     plan,
		logStats: logStats,
		tsv:      tsv,
	}
}

func setUpQueryExecutorTest(t *testing.T) *fakesqldb.DB {
	db := fakesqldb.New(t)
	initQueryExecutorTestDB(db)
	return db
}

const baseShowTablesWithSizesPattern = `SELECT t\.table_name.*SUM\(i\.file_size\).*`

func initQueryExecutorTestDB(db *fakesqldb.DB) {
	addQueryExecutorSupportedQueries(db)
	db.AddQuery(functionCheckSetupQuery, &sqltypes.Result{})
	db.AddQueryPattern(baseShowTablesWithSizesPattern, &sqltypes.Result{
		Fields: mysql.BaseShowTablesWithSizesFields,
		Rows: [][]sqltypes.Value{
			mysql.BaseShowTablesWithSizesRow("test_table", false, ""),
			mysql.BaseShowTablesWithSizesRow("seq", false, "vitess_sequence"),
			mysql.BaseShowTablesWithSizesRow("msg", false, "vitess_message,vt_ack_wait=30,vt_purge_after=120,vt_batch_size=1,vt_cache_size=10,vt_poller_interval=30"),
		},
	})
	db.AddQuery(mysql.BaseShowTables,
		&sqltypes.Result{
			Fields: mysql.BaseShowTablesFields,
			Rows: [][]sqltypes.Value{
				mysql.BaseShowTablesRow("test_table", false, ""),
				mysql.BaseShowTablesRow("seq", false, "vitess_sequence"),
				mysql.BaseShowTablesRow("msg", false, "vitess_message,vt_ack_wait=30,vt_purge_after=120,vt_batch_size=1,vt_cache_size=10,vt_poller_interval=30"),
			},
		})
	db.AddQuery("show status like 'Innodb_rows_read'", sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"Variable_name|Value",
		"varchar|int64"),
		"Innodb_rows_read|0",
	))
	sidecardb.AddSchemaInitQueries(db, true, sqlparser.NewTestParser())
}

func getTestTableFields() []*querypb.Field {
	return []*querypb.Field{
		{Name: "pk", Type: sqltypes.Int32},
		{Name: "name", Type: sqltypes.Int32},
		{Name: "addr", Type: sqltypes.Int32},
	}
}

func addQueryExecutorSupportedQueries(db *fakesqldb.DB) {
	queryResultMap := map[string]*sqltypes.Result{
		// queries for schema info
		"select unix_timestamp()": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewInt32(1427325875)},
			},
		},
		"select @@global.sql_mode": {
			Fields: []*querypb.Field{{
				Type: sqltypes.VarChar,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("STRICT_TRANS_TABLES")},
			},
		},
		"select @@autocommit": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("1")},
			},
		},
		"select @@sql_auto_is_null": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("0")},
			},
		},
		"select @@global.lower_case_table_names": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Int64,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewInt64(0)},
			},
		},
		"select @@version_comment from dual where 1 != 1": {
			Fields: []*querypb.Field{{
				Type: sqltypes.VarChar,
			}},
		},
		"select @@version_comment from dual limit 1": {
			Fields: []*querypb.Field{{
				Type: sqltypes.VarChar,
			}},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewVarBinary("fakedb server")},
			},
		},
		"select 0 as x from dual where 1 != 1 union select 1 as y from dual where 1 != 1": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{},
		},
		"select 0 as x from dual where 1 != 1 union select 1 as y from dual where 1 != 1 limit 10001": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}},
			Rows: [][]sqltypes.Value{},
		},
		"select * from t where 1 != 1 limit 10001": {
			Fields: []*querypb.Field{{
				Type: sqltypes.Uint64,
			}, {
				Type: sqltypes.VarChar,
			}},
			Rows: [][]sqltypes.Value{},
		},
		mysql.BaseShowPrimary: {
			Fields: mysql.ShowPrimaryFields,
			Rows: [][]sqltypes.Value{
				mysql.ShowPrimaryRow("test_table", "pk"),
				mysql.ShowPrimaryRow("seq", "id"),
				mysql.ShowPrimaryRow("msg", "id"),
			},
		},
		"begin":                                {},
		"commit":                               {},
		"rollback":                             {},
		fmt.Sprintf(readAllRedo, "_vt", "_vt"): {},
	}

	sidecardb.AddSchemaInitQueries(db, true, sqlparser.NewTestParser())
	for query, result := range queryResultMap {
		db.AddQuery(query, result)
	}
	db.MockQueriesForTable("test_table", &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "pk",
			Type: sqltypes.Int32,
		}, {
			Name: "name",
			Type: sqltypes.Int32,
		}, {
			Name: "addr",
			Type: sqltypes.Int32,
		}},
	})
	db.MockQueriesForTable("seq", &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "id",
			Type: sqltypes.Int32,
		}, {
			Name: "next_id",
			Type: sqltypes.Int64,
		}, {
			Name: "cache",
			Type: sqltypes.Int64,
		}, {
			Name: "increment",
			Type: sqltypes.Int64,
		}},
	})
	db.MockQueriesForTable("msg", &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "id",
			Type: sqltypes.Int64,
		}, {
			Name: "priority",
			Type: sqltypes.Int64,
		}, {
			Name: "time_next",
			Type: sqltypes.Int64,
		}, {
			Name: "epoch",
			Type: sqltypes.Int64,
		}, {
			Name: "time_acked",
			Type: sqltypes.Int64,
		}, {
			Name: "message",
			Type: sqltypes.Int64,
		}},
	})
}

func TestQueryExecSchemaReloadCount(t *testing.T) {
	type dbResponse struct {
		query  string
		result *sqltypes.Result
	}

	dmlResult := &sqltypes.Result{
		RowsAffected: 1,
	}
	fields := sqltypes.MakeTestFields("a|b", "int64|varchar")
	selectResult := sqltypes.MakeTestResult(fields, "1|aaa")
	emptyResult := &sqltypes.Result{}

	// The queries are run both in and outside a transaction.
	testcases := []struct {
		// input is the input query.
		input string
		// dbResponses specifies the list of queries and responses to add to the fake db.
		dbResponses       []dbResponse
		schemaReloadCount int
	}{{
		input: "select * from t",
		dbResponses: []dbResponse{{
			query:  `select \* from t.*`,
			result: selectResult,
		}},
	}, {
		input: "insert into t values(1, 'aaa')",
		dbResponses: []dbResponse{{
			query:  "insert.*",
			result: dmlResult,
		}},
	}, {
		input: "create table t(a int, b varchar(64))",
		dbResponses: []dbResponse{{
			query:  "create.*",
			result: emptyResult,
		}},
		schemaReloadCount: 1,
	}, {
		input: "drop table t",
		dbResponses: []dbResponse{{
			query:  "drop.*",
			result: dmlResult,
		}},
		schemaReloadCount: 1,
	}, {
		input: "create table t(a int, b varchar(64))",
		dbResponses: []dbResponse{{
			query:  "create.*",
			result: emptyResult,
		}},
		schemaReloadCount: 1,
	}, {
		input: "drop table t",
		dbResponses: []dbResponse{{
			query:  "drop.*",
			result: dmlResult,
		}},
		schemaReloadCount: 1,
	}}
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	tsv := newTestTabletServer(t.Context(), noFlags, db)
	tsv.config.DB.DBName = "ks"
	defer tsv.StopService()
	for _, tcase := range testcases {
		t.Run(tcase.input, func(t *testing.T) {
			// reset the schema reload metric before running the test.
			tsv.se.SchemaReloadTimings.Reset()
			for _, dbr := range tcase.dbResponses {
				db.AddQueryPattern(dbr.query, dbr.result)
			}

			qre := newTestQueryExecutor(t.Context(), tsv, tcase.input, 0)
			_, err := qre.Execute()
			require.NoError(t, err)
			assert.EqualValues(t, tcase.schemaReloadCount, qre.tsv.se.SchemaReloadTimings.Counts()["TabletServerTest.SchemaReload"], "got: %v", qre.tsv.se.SchemaReloadTimings.Counts())
		})
	}
}

type mockTxThrottler struct {
	throttle bool
}

func (m mockTxThrottler) InitDBConfig(target *querypb.Target) {
	panic("implement me")
}

func (m mockTxThrottler) Open() (err error) {
	return nil
}

func (m mockTxThrottler) Close() {
}

func (m mockTxThrottler) Throttle(priority int, workload string) (result bool) {
	return m.throttle
}

// TestExecCallProcDiscardsConn pins the fix for vitessio/vitess#21046: a CALL on
// a pooled connection may leave session state behind (a SET SESSION or a
// temporary table inside the procedure body is invisible to the tablet's
// statement classification), so the connection is closed after the CALL rather
// than returned to the pool — on success, after a statement error, and after
// draining a multi-resultset — and the CALL's own outcome is what the caller
// sees.
func TestExecCallProcDiscardsConn(t *testing.T) {
	ctx := t.Context()
	query := "call test_proc()"
	newExecutor := func(t *testing.T) (*fakesqldb.DB, *TabletServer) {
		db := setUpQueryExecutorTest(t)
		t.Cleanup(db.Close)
		tsv := newTestTabletServer(ctx, noFlags, db)
		t.Cleanup(tsv.StopService)
		return db, tsv
	}
	// The MySQL connection the CALL ran on must be gone from the server's side
	// afterwards, so no later borrower can ever be handed it.
	callConnDiscarded := func(t *testing.T, db *fakesqldb.DB, tsv *TabletServer) {
		t.Helper()
		callConns := db.QueryConnIDs(query)
		require.Len(t, callConns, 1, "the CALL must have run once")
		// Counted first: the discard is recorded before the CALL returns, so a
		// regression fails here immediately rather than after the wait below.
		require.EqualValues(t, 1, tsv.qe.conns.Metrics.DiscardedByCallerCount(), "the discarded connection must be counted")
		require.Eventually(t, func() bool { return !db.IsConnectionOpen(callConns[0]) },
			30*time.Second, 10*time.Millisecond, "the connection a CALL ran on must be closed, not returned to the pool")
	}

	t.Run("success", func(t *testing.T) {
		db, tsv := newExecutor(t)
		db.AddQuery(query, &sqltypes.Result{})
		qre := newTestQueryExecutor(ctx, tsv, query, 0)
		require.Equal(t, planbuilder.PlanCallProc, qre.plan.PlanID)

		_, err := qre.Execute()
		require.NoError(t, err)
		callConnDiscarded(t, db, tsv)
	})
	t.Run("statement error", func(t *testing.T) {
		// A procedure that dirtied the session and then failed (a SIGNAL, a
		// typo'd name) leaves the same residue as one that succeeded, and the
		// caller sees the procedure's error.
		db, tsv := newExecutor(t)
		db.AddRejectedQuery(query, errors.New("procedure failed"))
		qre := newTestQueryExecutor(ctx, tsv, query, 0)

		_, err := qre.Execute()
		require.ErrorContains(t, err, "procedure failed")
		callConnDiscarded(t, db, tsv)
	})
	t.Run("a CALL that never reached MySQL keeps its connection", func(t *testing.T) {
		// A missing bind variable fails the CALL before any statement is sent,
		// so the connection's session is untouched and must not be discarded:
		// malformed requests must not churn connections.
		db, tsv := newExecutor(t)
		// Warm exactly one pool connection; an idle pool hands the most recently
		// returned connection out first, so the same id afterwards proves the
		// CALL did not cost it.
		const next = "select 1 from dual limit 10001"
		db.AddQuery(next, &sqltypes.Result{})
		_, err := newTestQueryExecutor(ctx, tsv, "select 1 from dual", 0).Execute()
		require.NoError(t, err)
		warmConns := db.QueryConnIDs(next)
		require.Len(t, warmConns, 1)

		qre := newTestQueryExecutor(ctx, tsv, "call test_proc(:missing)", 0)
		require.Equal(t, planbuilder.PlanCallProc, qre.plan.PlanID)
		_, err = qre.Execute()
		require.ErrorContains(t, err, "missing bind var")
		assert.NotContains(t, db.QueryLog(), "call test_proc(", "nothing must have reached MySQL")
		assert.Zero(t, tsv.qe.conns.Metrics.DiscardedByCallerCount(), "a CALL that was never sent must not cost the connection")

		_, err = newTestQueryExecutor(ctx, tsv, "select 1 from dual", 0).Execute()
		require.NoError(t, err)
		afterConns := db.QueryConnIDs(next)
		require.Len(t, afterConns, 2)
		assert.Equal(t, warmConns[0], afterConns[1], "the connection must still be the one the pool had")
	})
	t.Run("a timed-out CALL is discarded and counted", func(t *testing.T) {
		// A query timeout kills only the query on a pooled connection, leaving
		// it open — so the CALL policy is what discards it, and that is counted.
		db, tsv := newExecutor(t)
		db.AddQuery(query, &sqltypes.Result{})
		execCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		// Cancelled from inside the CALL rather than on a deadline that could
		// expire while the plan is built or the connection borrowed: by the
		// time this runs the fake has recorded the connection the CALL is on,
		// and the pause holds it there while the kill lands.
		db.SetBeforeFunc(query, func() {
			cancel()
			time.Sleep(100 * time.Millisecond)
		})
		db.AddQueryPattern(`kill query \d+`, &sqltypes.Result{})
		qre := newTestQueryExecutor(execCtx, tsv, query, 0)

		_, err := qre.Execute()
		require.Error(t, err)
		callConnDiscarded(t, db, tsv)
	})
	t.Run("an appdebug connection is not counted as a discard", func(t *testing.T) {
		// The appdebug caller gets a standalone connection that Recycle closes
		// after every query regardless of the CALL policy: no pool member is
		// lost, so nothing must be counted against the pool.
		db, tsv := newExecutor(t)
		db.AddQuery(query, &sqltypes.Result{})
		debugParams, err := tsv.config.DB.AppDebugWithDB().MysqlParams()
		require.NoError(t, err)
		debugUser := debugParams.Uname
		require.NotEmpty(t, debugUser)
		debugCtx := callerid.NewContext(ctx, callerid.NewEffectiveCallerID("p", "c", "sc"), callerid.NewImmediateCallerID(debugUser))
		qre := newTestQueryExecutor(debugCtx, tsv, query, 0)

		_, err = qre.Execute()
		require.NoError(t, err)
		require.Len(t, db.QueryConnIDs(query), 1)
		assert.Zero(t, tsv.qe.conns.Metrics.DiscardedByCallerCount(), "an appdebug connection is never a pool member, so it must not count as a discard")
	})
	t.Run("streaming discard is attributed to the streaming pool", func(t *testing.T) {
		db, tsv := newExecutor(t)
		db.AddQuery(query, &sqltypes.Result{})
		qre := newTestQueryExecutorStreaming(ctx, tsv, query, 0)
		require.Equal(t, planbuilder.PlanCallProc, qre.plan.PlanID)

		err := qre.Stream(func(*sqltypes.Result) error { return nil })
		require.NoError(t, err)
		callConns := db.QueryConnIDs(query)
		require.Len(t, callConns, 1)
		require.EqualValues(t, 1, tsv.qe.streamConns.Metrics.DiscardedByCallerCount(), "the discard must be counted on the streaming pool")
		require.Zero(t, tsv.qe.conns.Metrics.DiscardedByCallerCount(), "and not on the OLTP pool")
		require.Eventually(t, func() bool { return !db.IsConnectionOpen(callConns[0]) },
			30*time.Second, 10*time.Millisecond, "the streaming connection a CALL ran on must be closed")

		// A streaming CALL that fails with the procedure's own error also
		// costs its connection, and that discard must be counted like the
		// buffered path counts it.
		db.AddRejectedQuery(query, errors.New("procedure failed"))
		err = newTestQueryExecutorStreaming(ctx, tsv, query, 0).Stream(func(*sqltypes.Result) error { return nil })
		require.ErrorContains(t, err, "procedure failed")
		assert.EqualValues(t, 2, tsv.qe.streamConns.Metrics.DiscardedByCallerCount(), "a failed streaming CALL's discard must be counted too")
	})
}

// TestExecProcKeepsReservedConn pins the scope of the post-CALL discard: on a
// reserved or transaction connection the session belongs to the caller, and
// closing it would destroy that caller's own SETs and temporary tables. A
// transaction's connection is discarded only once the transaction releases it
// (see TestCallInTransactionDiscardsConnOnRelease).
func TestExecProcKeepsReservedConn(t *testing.T) {
	ctx := t.Context()
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()
	query := "call test_proc()"
	db.AddQuery(query, &sqltypes.Result{})

	conn, err := tsv.te.txPool.scp.NewConn(ctx, &querypb.ExecuteOptions{}, nil)
	require.NoError(t, err)
	defer conn.Unlock()
	qre := newTestQueryExecutor(ctx, tsv, query, conn.ReservedID())
	_, err = qre.execProc(conn)
	require.NoError(t, err)
	assert.False(t, conn.IsClosed(), "a CALL on a reserved connection must keep the caller's own session")
	assert.Zero(t, tsv.qe.conns.Metrics.DiscardedByCallerCount())
}

// TestCallInTransactionDiscardsConnOnRelease pins the fix for
// vitessio/vitess#21063, the transaction twin of #21046: a procedure called
// inside a transaction can leave session state behind on the transaction's
// connection (a SET SESSION, a temporary table), which the pool cannot see, so
// the connection is discarded when the transaction releases it rather than
// recycled for the next transaction, however the transaction ends and whatever
// the CALL's outcome. The CALL itself keeps the transaction's connection.
func TestCallInTransactionDiscardsConnOnRelease(t *testing.T) {
	query := "call test_proc()"
	// fakesqldb does not track transactions, so the CALL's reply reports the
	// open transaction MySQL would report; without it, the tablet would take
	// the CALL for one that ended the transaction
	inTx := &sqltypes.Result{StatusFlags: sqltypes.ServerStatusInTrans}
	target := &querypb.Target{TabletType: topodatapb.TabletType_PRIMARY}
	setup := func(t *testing.T) (*fakesqldb.DB, *TabletServer) {
		db := setUpQueryExecutorTest(t)
		t.Cleanup(db.Close)
		tsv := newTestTabletServer(t.Context(), noFlags, db)
		t.Cleanup(tsv.StopService)
		return db, tsv
	}
	discarded := func(tsv *TabletServer) int64 {
		return tsv.te.txPool.scp.conns.Metrics.DiscardedByCallerCount()
	}
	// The MySQL connection the CALL ran on must be gone from the server's side
	// once the transaction ended, so no later transaction can be handed it.
	callConnDiscarded := func(t *testing.T, db *fakesqldb.DB, tsv *TabletServer) {
		t.Helper()
		callConns := db.QueryConnIDs(query)
		require.Len(t, callConns, 1, "the CALL must have run once")
		require.EqualValues(t, 1, discarded(tsv), "the discarded connection must be counted")
		require.Eventually(t, func() bool { return !db.IsConnectionOpen(callConns[0]) },
			30*time.Second, 10*time.Millisecond, "the connection a CALL ran on must be closed, not returned to the pool")
	}

	t.Run("CALL, then commit", func(t *testing.T) {
		ctx := t.Context()
		db, tsv := setup(t)
		db.AddQuery(query, inTx)
		state, err := tsv.Begin(ctx, nil, target, nil)
		require.NoError(t, err)

		_, err = tsv.Execute(ctx, nil, target, query, nil, state.TransactionID, 0, nil)
		require.NoError(t, err)
		assert.Zero(t, discarded(tsv), "the CALL keeps the transaction's connection")

		_, err = tsv.Commit(ctx, target, state.TransactionID)
		require.NoError(t, err)
		callConnDiscarded(t, db, tsv)
	})
	t.Run("streamed CALL, then rollback", func(t *testing.T) {
		ctx := t.Context()
		db, tsv := setup(t)
		db.AddQuery(query, inTx)
		state, err := tsv.Begin(ctx, nil, target, nil)
		require.NoError(t, err)

		err = tsv.StreamExecute(ctx, nil, target, query, nil, state.TransactionID, 0, nil, func(*sqltypes.Result) error { return nil })
		require.NoError(t, err)

		_, err = tsv.Rollback(ctx, target, state.TransactionID)
		require.NoError(t, err)
		callConnDiscarded(t, db, tsv)
	})
	t.Run("CALL returning rows, then commit", func(t *testing.T) {
		ctx := t.Context()
		db, tsv := setup(t)
		rows := sqltypes.MakeTestResult(sqltypes.MakeTestFields("a", "int64"), "1")
		rows.StatusFlags = sqltypes.ServerStatusInTrans
		db.AddQuery(query, rows)
		state, err := tsv.Begin(ctx, nil, target, nil)
		require.NoError(t, err)

		qr, err := tsv.Execute(ctx, nil, target, query, nil, state.TransactionID, 0, nil)
		require.NoError(t, err)
		require.Len(t, qr.Rows, 1)

		_, err = tsv.Commit(ctx, target, state.TransactionID)
		require.NoError(t, err)
		callConnDiscarded(t, db, tsv)
	})
	t.Run("streamed CALL whose client went away", func(t *testing.T) {
		// a failed stream closes the transaction's connection right away; that
		// loss is not the discard policy's, so the release does not count it
		ctx := t.Context()
		db, tsv := setup(t)
		rows := sqltypes.MakeTestResult(sqltypes.MakeTestFields("a", "int64"), "1")
		rows.StatusFlags = sqltypes.ServerStatusInTrans
		db.AddQuery(query, rows)
		state, err := tsv.Begin(ctx, nil, target, nil)
		require.NoError(t, err)

		err = tsv.StreamExecute(ctx, nil, target, query, nil, state.TransactionID, 0, nil, func(*sqltypes.Result) error { return errors.New("client went away") })
		require.ErrorContains(t, err, "client went away")

		// the stream released the closed connection as it returned, which ended
		// the transaction, so there is nothing left to roll back
		_, err = tsv.Rollback(ctx, target, state.TransactionID)
		require.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(err), "the failed stream must have ended the transaction")
		assert.Zero(t, discarded(tsv), "a connection already closed must not be counted as discarded")
	})
	t.Run("failed CALL, then commit", func(t *testing.T) {
		// a procedure that dirtied the session and then failed leaves the same
		// residue as one that succeeded, and the transaction stays usable
		ctx := t.Context()
		db, tsv := setup(t)
		db.AddRejectedQuery(query, errors.New("procedure failed"))
		state, err := tsv.Begin(ctx, nil, target, nil)
		require.NoError(t, err)

		_, err = tsv.Execute(ctx, nil, target, query, nil, state.TransactionID, 0, nil)
		require.ErrorContains(t, err, "procedure failed")

		_, err = tsv.Commit(ctx, target, state.TransactionID)
		require.NoError(t, err)
		callConnDiscarded(t, db, tsv)
	})
	t.Run("a CALL that never reached MySQL keeps the connection", func(t *testing.T) {
		// a missing bind variable fails the CALL before any statement is sent,
		// so the session is untouched and the connection goes back to the pool
		ctx := t.Context()
		db, tsv := setup(t)
		state, err := tsv.Begin(ctx, nil, target, nil)
		require.NoError(t, err)

		_, err = tsv.Execute(ctx, nil, target, "call test_proc(:missing)", nil, state.TransactionID, 0, nil)
		require.ErrorContains(t, err, "missing bind var")
		assert.NotContains(t, db.QueryLog(), "call test_proc(", "nothing must have reached MySQL")

		_, err = tsv.Commit(ctx, target, state.TransactionID)
		require.NoError(t, err)
		assert.Zero(t, discarded(tsv), "a CALL that was never sent must not cost the connection")
	})
}

// TestExecProcClosesConnOnError verifies that a failed CALL on a reserved
// connection closes that connection. A stored procedure can start a
// transaction that Vitess does not track; since a reserved-connection timeout
// now kills only the query (KILL QUERY) and leaves the connection open, the
// connection must be closed on any CALL error so no untracked transaction (and
// its locks) survives to be kept alive by the heartbeat.
func TestExecProcClosesConnOnError(t *testing.T) {
	ctx := t.Context()
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	tsv := newTestTabletServer(ctx, noFlags, db)
	defer tsv.StopService()

	// Reserve a connection. The real caller unlocks it after the CALL returns;
	// once closed, Unlock releases it from the pool so shutdown can drain.
	conn, err := tsv.te.txPool.scp.NewConn(ctx, &querypb.ExecuteOptions{}, nil)
	require.NoError(t, err)
	defer conn.Unlock()
	require.False(t, conn.IsClosed())

	// A CALL that the server rejects.
	query := "call test_proc()"
	db.AddRejectedQuery(query, errors.New("procedure failed"))

	qre := newTestQueryExecutor(ctx, tsv, query, conn.ReservedID())
	require.Equal(t, planbuilder.PlanCallProc, qre.plan.PlanID)

	_, err = qre.execProc(conn)
	require.Error(t, err)
	require.True(t, conn.IsClosed(), "a reserved connection must be closed when its CALL fails, so no untracked transaction survives")

	// Inside a Vitess-tracked transaction the hazard does not exist: a query
	// timeout still kills the whole connection (ExecOnce insideTxn), so no
	// untracked in-proc transaction can outlive it. A benign CALL error — a
	// SIGNAL from the procedure, a typo'd name — must therefore leave the
	// transaction usable, exactly as it does on a direct MySQL connection.
	txConn, _, _, err := tsv.te.txPool.Begin(ctx, &querypb.ExecuteOptions{}, false, 0, nil)
	require.NoError(t, err)
	defer txConn.Release(tx.TxRollback)
	require.True(t, txConn.IsInTransaction())

	qreTx := newTestQueryExecutor(ctx, tsv, query, txConn.ReservedID())
	_, err = qreTx.execProc(txConn)
	require.Error(t, err)
	require.False(t, txConn.IsClosed(), "a benign CALL error inside a tracked transaction must not destroy the transaction")
}

// TestExecStreamSQLTimeoutConnFateByPlan verifies the streaming stateful path
// shares the buffered path's timeout decision: a timed-out safe statement
// (reads) keeps the reserved connection (KILL QUERY only), while a statement
// whose interruption could leave unrecorded session state (SET) loses the
// whole connection — otherwise a half-applied streaming SET would survive on a
// connection the temp-table keepalive then pins alive.
func TestExecStreamSQLTimeoutConnFateByPlan(t *testing.T) {
	db := setUpQueryExecutorTest(t)
	defer db.Close()
	tsv := newTestTabletServer(t.Context(), noFlags, db)
	defer tsv.StopService()

	db.AddQueryPattern(`kill query \d+`, &sqltypes.Result{})
	db.AddQueryPattern(`kill \d+`, &sqltypes.Result{})
	db.AddQuery(resetLastIDQuery, &sqltypes.Result{})

	cases := []struct {
		sql               string
		keepsConn         bool
		fetchLastInsertID bool
	}{
		{"select 1", true, false},
		{"set @@sql_mode = ''", false, false},
		// A safe plan carrying fetch_last_insert_id still loses the
		// connection: MySQL retains a last_insert_id(expr) assignment after
		// KILL QUERY, and the error return skips the post-exec fetch that
		// keeps the vtgate session in sync with the connection.
		{"select last_insert_id(42)", false, true},
		// DML normally keeps the connection (rows roll back atomically), but
		// a mutating lock function reached through DML can be granted or
		// released just as the kill lands — lock state the session never
		// recorded — so the connection is lost.
		{"update test_table set name = 1 where get_lock('foo', 10) = 1", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			db.AddQuery(tc.sql, &sqltypes.Result{})
			db.SetBeforeFunc(tc.sql, func() {
				// Outlasts the context deadline so the statement is interrupted.
				time.Sleep(1 * time.Second)
			})

			conn, err := tsv.te.txPool.scp.NewConn(t.Context(), &querypb.ExecuteOptions{}, nil)
			require.NoError(t, err)
			defer conn.Unlock()

			execCtx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			qre := newTestQueryExecutorStreaming(execCtx, tsv, tc.sql, conn.ReservedID())
			if tc.fetchLastInsertID {
				if qre.options == nil {
					qre.options = &querypb.ExecuteOptions{}
				}
				qre.options.FetchLastInsertId = true
			}
			err = qre.execStreamSQL(conn.UnderlyingDBConn(), true /* isStateful */, false /* insideTxn */, tc.sql, func(*sqltypes.Result) error { return nil })
			require.Error(t, err)
			if tc.keepsConn {
				require.False(t, conn.IsClosed(), "a timed-out safe streaming statement must keep its connection")
			} else {
				require.True(t, conn.IsClosed(), "a timed-out unsafe streaming statement must lose its connection")
			}
		})
	}
}

// TestPlanKeepsConnOnTimeout pins which plan types may keep their stateful
// connection when a timeout kills only the query: reads and DML (whose kill
// leaves no session state behind), and nothing else — a killed SET or lock
// function can leave session state the session never recorded, which the
// temp-table keepalive would then preserve indefinitely.
func TestPlanKeepsConnOnTimeout(t *testing.T) {
	safe := []planbuilder.PlanType{
		planbuilder.PlanSelect, planbuilder.PlanSelectImpossible, planbuilder.PlanSelectNoLimit, planbuilder.PlanShow,
		planbuilder.PlanInsert, planbuilder.PlanUpdate, planbuilder.PlanDelete, planbuilder.PlanInsertMessage,
		planbuilder.PlanUpdateLimit, planbuilder.PlanDeleteLimit,
	}
	for _, id := range safe {
		assert.True(t, planKeepsConnOnTimeout(id), "%s must keep its connection on a query timeout", id)
	}
	unsafe := []planbuilder.PlanType{
		planbuilder.PlanSet, planbuilder.PlanSelectLockFunc, planbuilder.PlanCallProc,
		planbuilder.PlanDDL, planbuilder.PlanLoad, planbuilder.PlanFlush,
		planbuilder.PlanOtherRead, planbuilder.PlanOtherAdmin, planbuilder.PlanUnlockTables,
	}
	for _, id := range unsafe {
		assert.False(t, planKeepsConnOnTimeout(id), "%s must lose its connection on a query timeout", id)
	}

	// fetch_last_insert_id overrides a safe plan: the killed statement can
	// retain a last_insert_id on the connection that the skipped post-exec
	// fetch never reported to the vtgate session.
	qre := &QueryExecutor{
		plan:    &TabletPlan{Plan: &planbuilder.Plan{PlanID: planbuilder.PlanSelect}},
		options: &querypb.ExecuteOptions{FetchLastInsertId: true},
	}
	assert.False(t, qre.keepsConnOnTimeout(), "fetch_last_insert_id must lose the connection on a query timeout")
	qre.options.FetchLastInsertId = false
	assert.True(t, qre.keepsConnOnTimeout(), "a safe plan without fetch_last_insert_id keeps the connection")

	// A mutating lock function in DML overrides the plan type the same way:
	// the rows roll back under KILL QUERY but the lock grant or release can
	// race the kill, leaving lock state the session never recorded.
	qre = &QueryExecutor{
		plan:    &TabletPlan{Plan: &planbuilder.Plan{PlanID: planbuilder.PlanUpdate, KillsConnOnTimeout: true}},
		options: &querypb.ExecuteOptions{},
	}
	assert.False(t, qre.keepsConnOnTimeout(), "DML with a mutating lock function must lose the connection on a query timeout")
}
