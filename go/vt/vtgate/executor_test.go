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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/google/go-cmp/cmp"
	"github.com/google/safehtml/template"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/streamlog"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/srvtopo/fakesrvtopo"
	"vitess.io/vitess/go/vt/topo/topoproto"

	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/callerid"
	"vitess.io/vitess/go/vt/discovery"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/buffer"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/logstats"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vtgate/vschemaacl"
	"vitess.io/vitess/go/vt/vtgate/vtgateservice"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

type fakeResolver struct {
	gw            srvtopo.Gateway
	resolveShards []*srvtopo.ResolvedShard
}

func (f *fakeResolver) GetGateway() srvtopo.Gateway {
	return f.gw
}

func (f *fakeResolver) ResolveDestinations(ctx context.Context, keyspace string, tabletType topodatapb.TabletType, ids []*querypb.Value, destinations []key.ShardDestination) ([]*srvtopo.ResolvedShard, [][]*querypb.Value, error) {
	return f.resolveShards, nil, nil
}

func (f *fakeResolver) ResolveDestinationsMultiCol(ctx context.Context, keyspace string, tabletType topodatapb.TabletType, ids [][]sqltypes.Value, destinations []key.ShardDestination) ([]*srvtopo.ResolvedShard, [][][]sqltypes.Value, error) {
	panic("implement me")
}

var _ econtext.Resolver = (*fakeResolver)(nil)

func TestPlanKey(t *testing.T) {
	// TestPlanKey verifies that buildPlanKey produces the expected PlanKey.DebugString
	// values under different target, shard, and SET_VAR comment conditions.
	ks1 := &vindexes.Keyspace{Name: "ks1"}
	ks1Schema := &vindexes.KeyspaceSchema{Keyspace: ks1}
	vschemaWith1KS := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			ks1.Name: ks1Schema,
		},
	}

	type testCase struct {
		targetString          string
		expectedPlanPrefixKey string
		resolvedShard         []*srvtopo.ResolvedShard
		setVarComment         string
	}

	tests := []testCase{{
		targetString:          "",
		expectedPlanPrefixKey: "CurrentKeyspace: ks1, TabletType: PRIMARY, Destination: , Query: SELECT 1, SetVarComment: , Collation: 255",
	}, {
		setVarComment:         "sEtVaRcOmMeNt",
		expectedPlanPrefixKey: "CurrentKeyspace: ks1, TabletType: PRIMARY, Destination: , Query: SELECT 1, SetVarComment: sEtVaRcOmMeNt, Collation: 255",
	}, {
		targetString:          "ks1@replica",
		expectedPlanPrefixKey: "CurrentKeyspace: ks1, TabletType: REPLICA, Destination: , Query: SELECT 1, SetVarComment: , Collation: 255",
	}, {
		targetString:          "ks1:-80",
		expectedPlanPrefixKey: "CurrentKeyspace: ks1, TabletType: PRIMARY, Destination: DestinationShard(-80), Query: SELECT 1, SetVarComment: , Collation: 255",
	}, {
		targetString: "ks1[deadbeef]",
		resolvedShard: []*srvtopo.ResolvedShard{
			{Target: &querypb.Target{Keyspace: "ks1", Shard: "-66"}},
			{Target: &querypb.Target{Keyspace: "ks1", Shard: "66-"}},
		},
		expectedPlanPrefixKey: "CurrentKeyspace: ks1, TabletType: PRIMARY, Destination: -66,66-, Query: SELECT 1, SetVarComment: , Collation: 255",
	}}
	cfg := econtext.VCursorConfig{
		Collation:         collations.CollationUtf8mb4ID,
		DefaultTabletType: topodatapb.TabletType_PRIMARY,
	}

	e, _, _, _, ctx := createExecutorEnv(t)
	e.vschema = vschemaWith1KS
	for i, tc := range tests {
		t.Run(fmt.Sprintf("%d#%s", i, tc.targetString), func(t *testing.T) {
			ss := econtext.NewSafeSession(&vtgatepb.Session{TargetString: tc.targetString})
			resolver := &fakeResolver{resolveShards: tc.resolvedShard}
			vc, _ := econtext.NewVCursorImpl(ss, makeComments(""), e, nil, e.vm, e.VSchema(), resolver, nil, nullResultsObserver{}, cfg, nil)
			key := buildPlanKey(ctx, vc, "SELECT 1", tc.setVarComment)
			require.Equal(t, tc.expectedPlanPrefixKey, key.DebugString(), "test case %d", i)
		})
	}
}

func TestExecutorResultsExceeded(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelInfo)
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	save := warnMemoryRows
	warnMemoryRows = 3
	defer func() { warnMemoryRows = save }()

	// The logger is throttled and shared by the whole package, so use a fresh
	// one to make sure the warning is emitted here.
	savedLogger := exceedMemoryRowsLogger
	exceedMemoryRowsLogger = logutil.NewThrottledLogger("ExceedMemoryRows", time.Minute)
	t.Cleanup(func() { exceedMemoryRowsLogger = savedLogger })

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary"})

	initial := warnings.Counts()["ResultsExceeded"]

	result1 := sqltypes.MakeTestResult(sqltypes.MakeTestFields("col", "int64"), "1")
	result2 := sqltypes.MakeTestResult(sqltypes.MakeTestFields("col", "int64"), "1", "2", "3", "4")
	sbclookup.SetResults([]*sqltypes.Result{result1, result2})

	_, err := executorExecSession(ctx, executor, session, "select * from main1", nil)
	require.NoError(t, err)
	assert.Equal(t, initial, warnings.Counts()["ResultsExceeded"], "warnings count")

	const msg = "query exceeds warning threshold of max memory rows"
	_, err = executorExecSession(ctx, executor, session, "select * from main1 where name = 'rows-sentinel'", nil)
	require.NoError(t, err)
	assert.Equal(t, initial+1, warnings.Counts()["ResultsExceeded"], "warnings count")
	record := logs.Record(t, msg)
	assert.Equal(t, "WARN", record["level"])
	assert.Contains(t, record["query"], "main1")
	assert.NotContains(t, logs.String(), "rows-sentinel")

	logs.Reset()
	exceedMemoryRowsLogger = logutil.NewThrottledLogger("ExceedMemoryRows", time.Minute)
	sbclookup.SetResults([]*sqltypes.Result{result2})
	err = executor.StreamExecute(ctx, nil, "TestExecutorResultsExceeded", session, "select * from main1 where name = 'rows-sentinel'", nil, false, func(*sqltypes.Result) error { return nil })
	require.NoError(t, err)
	record = logs.Record(t, msg)
	assert.Equal(t, "WARN", record["level"])
	assert.Contains(t, record["query"], "main1")
	assert.NotContains(t, logs.String(), "rows-sentinel")
}

func TestExecutorMaxMemoryRowsExceeded(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	save := maxMemoryRows
	maxMemoryRows = 3
	defer func() { maxMemoryRows = save }()

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary"})
	result := sqltypes.MakeTestResult(sqltypes.MakeTestFields("col", "int64"), "1", "2", "3", "4")
	fn := func(r *sqltypes.Result) error {
		return nil
	}
	testCases := []struct {
		query string
		err   string
	}{
		{"select /*vt+ IGNORE_MAX_MEMORY_ROWS=1 */ * from main1", ""},
		{"select * from main1", "in-memory row count exceeded allowed limit of 3"},
	}

	for _, test := range testCases {
		sbclookup.SetResults([]*sqltypes.Result{result})
		stmt, err := sqlparser.NewTestParser().Parse(test.query)
		require.NoError(t, err)

		_, err = executorExecSession(ctx, executor, session, test.query, nil)
		if sqlparser.IgnoreMaxMaxMemoryRowsDirective(stmt) {
			require.NoError(t, err, "no error when DirectiveIgnoreMaxMemoryRows is provided")
		} else {
			assert.EqualError(t, err, test.err, "maxMemoryRows limit exceeded")
		}

		sbclookup.SetResults([]*sqltypes.Result{result})
		err = executor.StreamExecute(ctx, nil, "TestExecutorMaxMemoryRowsExceeded", session, test.query, nil, false, fn)
		require.NoError(t, err, "maxMemoryRows limit does not apply to StreamExecute")
	}
}

func TestExecutorTransactionsNoAutoCommit(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary", SessionUUID: "suuid"})

	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	// begin.
	_, err := executorExecSession(ctx, executor, session, "begin", nil)
	require.NoError(t, err)
	wantSession := &vtgatepb.Session{InTransaction: true, TargetString: "@primary", SessionUUID: "suuid"}
	utils.MustMatch(t, wantSession, session.Session, "session")
	assert.EqualValues(t, 0, sbclookup.CommitCount.Load(), "commit count")
	logStats := testQueryLog(t, executor, logChan, "TestExecute", "BEGIN", "begin", 0)
	assert.EqualValues(t, 0, logStats.CommitTime, "logstats: expected zero CommitTime")
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")

	// commit.
	_, err = executorExecSession(ctx, executor, session, "select id from main1", nil)
	require.NoError(t, err)
	logStats = testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from main1", 1)
	assert.EqualValues(t, 0, logStats.CommitTime, "logstats: expected zero CommitTime")
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")

	_, err = executorExecSession(t.Context(), executor, session, "commit", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{TargetString: "@primary", SessionUUID: "suuid"}
	assert.Truef(t, proto.Equal(session.Session, wantSession), "begin: %v, want %v", session.Session, wantSession)
	assert.EqualValues(t, 1, sbclookup.CommitCount.Load(), "commit count")
	logStats = testQueryLog(t, executor, logChan, "TestExecute", "COMMIT", "commit", 1)
	assert.NotZero(t, logStats.CommitTime)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")

	// rollback.
	_, err = executorExecSession(ctx, executor, session, "begin", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "select id from main1", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "rollback", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{TargetString: "@primary", SessionUUID: "suuid"}
	utils.MustMatch(t, wantSession, session.Session, "session")
	assert.EqualValues(t, 1, sbclookup.RollbackCount.Load(), "rollback count")
	_ = testQueryLog(t, executor, logChan, "TestExecute", "BEGIN", "begin", 0)
	_ = testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from main1", 1)
	logStats = testQueryLog(t, executor, logChan, "TestExecute", "ROLLBACK", "rollback", 1)
	assert.NotZero(t, logStats.CommitTime)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")

	// CloseSession doesn't log anything
	err = executor.CloseSession(ctx, session)
	require.NoError(t, err)
	logStats = getQueryLog(logChan)
	assert.Nil(t, logStats, "logstats: expected nil")

	// Prevent use of non-primary if in_transaction is on.
	session = econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary", InTransaction: true})
	_, err = executorExecSession(ctx, executor, session, "use @replica", nil)
	require.EqualError(t, err, `can't execute the given command because you have an active transaction`)
}

func TestDirectTargetRewrites(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	session := &vtgatepb.Session{
		TargetString:    "TestUnsharded/0@primary",
		Autocommit:      true,
		TransactionMode: vtgatepb.TransactionMode_MULTI,
	}
	sql := "select database()"

	_, err := executorExec(ctx, executor, session, sql, map[string]*querypb.BindVariable{})
	require.NoError(t, err)
	assertQueries(t, sbclookup, []*querypb.BoundQuery{{
		Sql:           "select :__vtdbname as `database()` from dual",
		BindVariables: map[string]*querypb.BindVariable{"__vtdbname": sqltypes.StringBindVariable("TestUnsharded/0@primary")},
	}})
}

func TestExecutorTransactionsAutoCommit(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary", Autocommit: true, SessionUUID: "suuid"})

	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	// begin.
	_, err := executorExecSession(ctx, executor, session, "begin", nil)
	require.NoError(t, err)
	wantSession := &vtgatepb.Session{InTransaction: true, TargetString: "@primary", Autocommit: true, SessionUUID: "suuid"}
	utils.MustMatch(t, wantSession, session.Session, "session")
	commitCount := sbclookup.CommitCount.Load()
	assert.Equalf(t, int64(0), commitCount, "want 0, got %d", commitCount)
	logStats := testQueryLog(t, executor, logChan, "TestExecute", "BEGIN", "begin", 0)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")

	// commit.
	_, err = executorExecSession(ctx, executor, session, "select id from main1", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "commit", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{TargetString: "@primary", Autocommit: true, SessionUUID: "suuid"}
	utils.MustMatch(t, wantSession, session.Session, "session")
	assert.EqualValues(t, 1, sbclookup.CommitCount.Load())

	logStats = testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from main1", 1)
	assert.EqualValues(t, 0, logStats.CommitTime)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")
	logStats = testQueryLog(t, executor, logChan, "TestExecute", "COMMIT", "commit", 1)
	assert.NotEqual(t, 0, logStats.CommitTime)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")

	// rollback.
	_, err = executorExecSession(ctx, executor, session, "begin", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "select id from main1", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "rollback", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{TargetString: "@primary", Autocommit: true, SessionUUID: "suuid"}
	utils.MustMatch(t, wantSession, session.Session, "session")
	rollbackCount := sbclookup.RollbackCount.Load()
	assert.Equalf(t, int64(1), rollbackCount, "want 1, got %d", rollbackCount)
	_ = testQueryLog(t, executor, logChan, "TestExecute", "BEGIN", "begin", 0)
	_ = testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from main1", 1)
	logStats = testQueryLog(t, executor, logChan, "TestExecute", "ROLLBACK", "rollback", 1)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")
}

func TestExecutorTransactionsAutoCommitStreaming(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	oltpOptions := &querypb.ExecuteOptions{Workload: querypb.ExecuteOptions_OLTP}
	session := econtext.NewSafeSession(&vtgatepb.Session{
		TargetString: "@primary",
		Autocommit:   true,
		Options:      oltpOptions,
		SessionUUID:  "suuid",
	})

	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	var results []*sqltypes.Result

	// begin.
	err := executor.StreamExecute(ctx, nil, "TestExecute", session, "begin", nil, false, func(result *sqltypes.Result) error {
		results = append(results, result)
		return nil
	})

	require.Len(t, results, 1, "should get empty result from begin")
	assert.Empty(t, results[0].Rows, "should get empty result from begin")

	require.NoError(t, err)
	wantSession := &vtgatepb.Session{
		InTransaction: true,
		TargetString:  "@primary",
		Autocommit:    true,
		Options:       oltpOptions,
		SessionUUID:   "suuid",
	}
	utils.MustMatch(t, wantSession, session.Session, "session")
	assert.Zero(t, sbclookup.CommitCount.Load())
	logStats := testQueryLog(t, executor, logChan, "TestExecute", "BEGIN", "begin", 0)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")

	// commit.
	_, err = executorExecSession(ctx, executor, session, "select id from main1", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "commit", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{TargetString: "@primary", Autocommit: true, Options: oltpOptions, SessionUUID: "suuid"}
	utils.MustMatch(t, wantSession, session.Session, "session")
	assert.EqualValues(t, 1, sbclookup.CommitCount.Load())

	logStats = testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from main1", 1)
	assert.EqualValues(t, 0, logStats.CommitTime)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")
	logStats = testQueryLog(t, executor, logChan, "TestExecute", "COMMIT", "commit", 1)
	assert.NotEqual(t, 0, logStats.CommitTime)
	assert.Equal(t, "suuid", logStats.SessionUUID, "logstats: expected non-empty SessionUUID")

	// rollback.
	_, err = executorExecSession(ctx, executor, session, "begin", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "select id from main1", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "rollback", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{TargetString: "@primary", Autocommit: true, Options: oltpOptions, SessionUUID: "suuid"}
	utils.MustMatch(t, wantSession, session.Session, "session")
	assert.EqualValues(t, 1, sbclookup.RollbackCount.Load())
}

func TestExecutorDeleteMetadata(t *testing.T) {
	vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers("%"))
	defer func() {
		vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers(""))
	}()

	executor, _, _, _, ctx := createExecutorEnv(t)
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary", Autocommit: true})

	set := "set @@vitess_metadata.app_v1= '1'"
	_, err := executorExecSession(ctx, executor, session, set, nil)
	require.NoError(t, err, "%s error: %v", set, err)

	show := `show vitess_metadata variables like 'app\\_%'`
	result, _ := executorExecSession(ctx, executor, session, show, nil)
	assert.Len(t, result.Rows, 1)

	// Fails if deleting key that doesn't exist
	delQuery := "set @@vitess_metadata.doesn't_exist=''"
	_, err = executorExecSession(ctx, executor, session, delQuery, nil)
	assert.True(t, topo.IsErrType(err, topo.NoNode))

	// Delete existing key, show should fail given the node doesn't exist
	delQuery = "set @@vitess_metadata.app_v1=''"
	_, err = executorExecSession(ctx, executor, session, delQuery, nil)
	require.NoError(t, err)

	show = `show vitess_metadata variables like 'app\\_%'`
	_, err = executorExecSession(ctx, executor, session, show, nil)
	assert.True(t, topo.IsErrType(err, topo.NoNode))
}

func TestExecutorAutocommit(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary"})

	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	// autocommit = 0
	startCount := sbclookup.CommitCount.Load()
	_, err := executorExecSession(ctx, executor, session, "select id from main1", nil)
	require.NoError(t, err)
	wantSession := &vtgatepb.Session{TargetString: "@primary", InTransaction: true, FoundRows: 1, RowCount: -1}
	testSession := session.CloneVT()
	testSession.ShardSessions = nil
	utils.MustMatch(t, wantSession, testSession, "session does not match for autocommit=0")

	logStats := testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from main1", 1)
	assert.Zerof(t, logStats.CommitTime, "logstats: expected zero CommitTime")
	assert.NotZerof(t, logStats.RowsReturned, "logstats: expected non-zero RowsReturned")

	// autocommit = 1
	_, err = executorExecSession(ctx, executor, session, "set autocommit=1", nil)
	require.NoError(t, err)
	_ = testQueryLog(t, executor, logChan, "TestExecute", "SET", "set @@autocommit = 1", 0)

	// Setting autocommit=1 commits existing transaction.
	got, want := sbclookup.CommitCount.Load(), startCount+1
	assert.Equalf(t, want, got, "Commit count: %d, want %d", got, want)

	_, err = executorExecSession(ctx, executor, session, "update main1 set id=1", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{Autocommit: true, TargetString: "@primary", FoundRows: 0, RowCount: 1}
	utils.MustMatch(t, wantSession, session.Session, "session does not match for autocommit=1")

	logStats = testQueryLog(t, executor, logChan, "TestExecute", "UPDATE", "update main1 set id = 1", 1)
	assert.NotZero(t, logStats.CommitTime, "logstats: expected non-zero CommitTime")
	assert.NotEqual(t, uint64(0), logStats.RowsAffected, "logstats: expected non-zero RowsAffected")

	// autocommit = 1, "begin"
	session.ResetTx()
	startCount = sbclookup.CommitCount.Load()
	_, err = executorExecSession(ctx, executor, session, "begin", nil)
	require.NoError(t, err)
	_ = testQueryLog(t, executor, logChan, "TestExecute", "BEGIN", "begin", 0)

	_, err = executorExecSession(ctx, executor, session, "update main1 set id=1", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{InTransaction: true, Autocommit: true, TargetString: "@primary", FoundRows: 0, RowCount: 1}
	testSession = session.CloneVT()
	testSession.ShardSessions = nil
	utils.MustMatch(t, wantSession, testSession, "session does not match for autocommit=1")
	got, want = sbclookup.CommitCount.Load(), startCount
	assert.Equalf(t, want, got, "Commit count: %d, want %d", got, want)

	logStats = testQueryLog(t, executor, logChan, "TestExecute", "UPDATE", "update main1 set id = 1", 1)
	assert.Zerof(t, logStats.CommitTime, "logstats: expected zero CommitTime")
	assert.NotZerof(t, logStats.RowsAffected, "logstats: expected non-zero RowsAffected")

	_, err = executorExecSession(ctx, executor, session, "commit", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{Autocommit: true, TargetString: "@primary"}
	assert.True(t, proto.Equal(session.Session, wantSession), "autocommit=1: %v, want %v", session.Session, wantSession)
	got, want = sbclookup.CommitCount.Load(), startCount+1
	assert.Equalf(t, want, got, "Commit count: %d, want %d", got, want)
	_ = testQueryLog(t, executor, logChan, "TestExecute", "COMMIT", "commit", 1)

	// transition autocommit from 0 to 1 in the middle of a transaction.
	startCount = sbclookup.CommitCount.Load()
	session = econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary"})
	_, err = executorExecSession(ctx, executor, session, "begin", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "update main1 set id=1", nil)
	require.NoError(t, err)
	got, want = sbclookup.CommitCount.Load(), startCount
	assert.Equalf(t, want, got, "Commit count: %d, want %d", got, want)
	_, err = executorExecSession(ctx, executor, session, "set autocommit=1", nil)
	require.NoError(t, err)
	wantSession = &vtgatepb.Session{Autocommit: true, TargetString: "@primary"}
	assert.True(t, proto.Equal(session.Session, wantSession), "autocommit=1: %v, want %v", session.Session, wantSession)
	got, want = sbclookup.CommitCount.Load(), startCount+1
	assert.Equalf(t, want, got, "Commit count: %d, want %d", got, want)
}

func TestExecutorShowColumns(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: ""})

	queries := []string{
		"SHOW COLUMNS FROM `user` in `TestExecutor`",
		"show columns from `user` in `TestExecutor`",
		"ShOw CoLuMnS fRoM `user` iN `TestExecutor`",
		"SHOW columns FROM `user` in `TestExecutor`",
	}
	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			_, err := executorExecSession(ctx, executor, session, query, nil)
			require.NoError(t, err)

			wantQueries := []*querypb.BoundQuery{{
				Sql:           "show columns from `user`",
				BindVariables: map[string]*querypb.BindVariable{},
			}}

			assert.Equal(t, wantQueries, sbc1.Queries, "sbc1.Queries")
			assert.Empty(t, sbc1.BatchQueries, "sbc1.BatchQueries")
			assert.Empty(t, sbc2.Queries, "sbc2.Queries")
			assert.Empty(t, sbc2.BatchQueries, "sbc2.BatchQueries")
			assert.Empty(t, sbclookup.Queries, "sbclookup.Queries")
			assert.Empty(t, sbclookup.BatchQueries, "sbclookup.BatchQueries")

			sbc1.Queries = nil
			sbc2.Queries = nil
			sbclookup.Queries = nil
			sbc1.BatchQueries = nil
			sbc2.BatchQueries = nil
			sbclookup.BatchQueries = nil
		})
	}
}

func sortString(w string) string {
	s := strings.Split(w, "")
	sort.Strings(s)
	return strings.Join(s, "")
}

func assertMatchesNoOrder(t *testing.T, expected, got string) {
	t.Helper()
	assert.Equalf(t, sortString(expected), sortString(got), "for query: expected \n%s \nbut actual \n%s", expected, got)
}

func TestExecutorShow(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})

	for _, query := range []string{"show vitess_keyspaces", "show keyspaces"} {
		qr, err := executorExecSession(ctx, executor, session, query, nil)
		require.NoError(t, err)
		assertMatchesNoOrder(t, `[[VARCHAR("TestUnsharded")] [VARCHAR("TestMultiCol")] [VARCHAR("TestXBadVSchema")] [VARCHAR("TestXBadSharding")] [VARCHAR("TestExecutor")]]`, fmt.Sprintf("%v", qr.Rows))
	}

	for _, query := range []string{"show databases", "show DATABASES", "show schemas", "show SCHEMAS"} {
		qr, err := executorExecSession(ctx, executor, session, query, nil)
		require.NoError(t, err)
		// Showing default tables (5+4[default])
		assertMatchesNoOrder(t, `[[VARCHAR("TestUnsharded")] [VARCHAR("TestMultiCol")] [VARCHAR("TestXBadVSchema")] [VARCHAR("TestXBadSharding")] [VARCHAR("TestExecutor")]] [VARCHAR("information_schema")] [VARCHAR("mysql")] [VARCHAR("sys")] [VARCHAR("performance_schema")]`, fmt.Sprintf("%v", qr.Rows))
	}

	_, err := executorExecSession(ctx, executor, session, "show variables", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "show collation", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "show collation where `Charset` = 'utf8' and `Collation` = 'utf8_bin'", nil)
	require.NoError(t, err)

	_, err = executorExecSession(ctx, executor, session, "use @primary", nil)
	require.NoError(t, err)
	_, err = executorExecSession(ctx, executor, session, "show tables", nil)
	require.EqualError(t, err, econtext.ErrNoKeyspace.Error(), "'show tables' should fail without a keyspace")
	assert.Empty(t, sbclookup.Queries, "sbclookup unexpectedly has queries already")

	showResults := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "Tables_in_keyspace", Type: sqltypes.VarChar, Charset: uint32(collations.SystemCollation.Collation)},
		},
		RowsAffected: 1,
		InsertID:     0,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewVarChar("some_table"),
		}},
	}
	sbclookup.SetResults([]*sqltypes.Result{showResults})

	query := fmt.Sprintf("show tables from %v", KsTestUnsharded)
	qr, err := executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)

	assert.Len(t, sbclookup.Queries, 1, "Tablet should have received one 'show' query. Instead received: %v", sbclookup.Queries)
	lastQuery := sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	want := "show tables"
	assert.Equal(t, want, lastQuery, "Got: %v, want %v", lastQuery, want)

	wantqr := showResults
	utils.MustMatch(t, wantqr, qr, "unexpected results running query: "+query)

	wantErrNoTable := "table unknown_table not found"
	_, err = executorExecSession(ctx, executor, session, "show create table unknown_table", nil)
	require.EqualErrorf(t, err, wantErrNoTable, "Got: %v. Want: %v", err, wantErrNoTable)

	// SHOW CREATE table using vschema to find keyspace.
	_, err = executorExecSession(ctx, executor, session, "show create table user_seq", nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	wantQuery := "show create table user_seq"
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	// SHOW CREATE table with query-provided keyspace
	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show create table %v.unknown", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	wantQuery = "show create table `unknown`"
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	// SHOW KEYS with two different syntax
	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show keys from %v.unknown", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	wantQuery = "show indexes from `unknown`"
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show keys from unknown from %v", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	// SHOW INDEX with two different syntax
	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show index from %v.unknown", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show index from unknown from %v", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	// SHOW INDEXES with two different syntax
	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show indexes from %v.unknown", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show indexes from unknown from %v", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	// SHOW EXTENDED {INDEX | INDEXES | KEYS}
	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show extended index from unknown from %v", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show extended indexes from unknown from %v", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show extended keys from unknown from %v", KsTestUnsharded), nil)
	require.NoError(t, err)
	lastQuery = sbclookup.Queries[len(sbclookup.Queries)-1].Sql
	assert.Equal(t, wantQuery, lastQuery, "Got: %v. Want: %v", lastQuery, wantQuery)

	// Set destination keyspace in session
	session.TargetString = KsTestUnsharded
	_, err = executorExecSession(ctx, executor, session, "show create table unknown", nil)
	require.NoError(t, err)

	_, err = executorExecSession(ctx, executor, session, "show full columns from table1", nil)
	require.NoError(t, err)

	// Reset target string so other tests dont fail.
	session.TargetString = "@primary"
	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show full columns from unknown from %v", KsTestUnsharded), nil)
	require.NoError(t, err)

	for _, query := range []string{"show charset like 'utf8%'", "show character set like 'utf8%'"} {
		qr, err := executorExecSession(ctx, executor, session, query, nil)
		require.NoError(t, err)
		wantqr := &sqltypes.Result{
			Fields: append(buildVarCharFields("Charset", "Description", "Default collation"), &querypb.Field{Name: "Maxlen", Type: sqltypes.Uint32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_NOT_NULL_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG | querypb.MySqlFlag_NO_DEFAULT_VALUE_FLAG)}),
			Rows: [][]sqltypes.Value{
				append(buildVarCharRow(
					"utf8mb3",
					"UTF-8 Unicode",
					"utf8mb3_general_ci"),
					sqltypes.NewUint32(3)),
				append(buildVarCharRow(
					"utf8mb4",
					"UTF-8 Unicode",
					collations.MySQL8().LookupName(collations.MySQL8().DefaultConnectionCharset())),
					sqltypes.NewUint32(4)),
			},
		}

		utils.MustMatch(t, wantqr, qr, query)
	}

	for _, query := range []string{"show charset like '%foo'", "show character set like 'foo%'", "show charset like 'foo%'", "show character set where charset like '%foo'", "show charset where charset = '%foo'"} {
		qr, err := executorExecSession(ctx, executor, session, query, nil)
		require.NoError(t, err)
		wantqr := &sqltypes.Result{
			Fields:       append(buildVarCharFields("Charset", "Description", "Default collation"), &querypb.Field{Name: "Maxlen", Type: sqltypes.Uint32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_NOT_NULL_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG | querypb.MySqlFlag_NO_DEFAULT_VALUE_FLAG)}),
			RowsAffected: 0,
		}

		utils.MustMatch(t, wantqr, qr, query)
	}

	for _, query := range []string{"show charset like 'utf8mb3'", "show character set like 'utf8mb3'", "show charset where charset = 'utf8mb3'", "show character set where charset = 'utf8mb3'"} {
		qr, err := executorExecSession(ctx, executor, session, query, nil)
		require.NoError(t, err)
		wantqr := &sqltypes.Result{
			Fields: append(buildVarCharFields("Charset", "Description", "Default collation"), &querypb.Field{Name: "Maxlen", Type: sqltypes.Uint32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_NOT_NULL_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG | querypb.MySqlFlag_NO_DEFAULT_VALUE_FLAG)}),
			Rows: [][]sqltypes.Value{
				append(buildVarCharRow(
					"utf8mb3",
					"UTF-8 Unicode",
					"utf8mb3_general_ci"),
					sqltypes.NewUint32(3)),
			},
		}

		utils.MustMatch(t, wantqr, qr, query)
	}

	for _, query := range []string{"show charset like 'utf8mb4'", "show character set like 'utf8mb4'", "show charset where charset = 'utf8mb4'", "show character set where charset = 'utf8mb4'"} {
		qr, err := executorExecSession(ctx, executor, session, query, nil)
		require.NoError(t, err)
		wantqr := &sqltypes.Result{
			Fields: append(buildVarCharFields("Charset", "Description", "Default collation"), &querypb.Field{Name: "Maxlen", Type: sqltypes.Uint32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_NOT_NULL_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG | querypb.MySqlFlag_NO_DEFAULT_VALUE_FLAG)}),
			Rows: [][]sqltypes.Value{
				append(buildVarCharRow(
					"utf8mb4",
					"UTF-8 Unicode",
					collations.MySQL8().LookupName(collations.MySQL8().DefaultConnectionCharset())),
					sqltypes.NewUint32(4)),
			},
		}
		utils.MustMatch(t, wantqr, qr, query)
	}

	for _, query := range []string{"show character set where foo like '%foo'"} {
		_, err := executorExecSession(ctx, executor, session, query, nil)
		require.Error(t, err)
	}

	query = "show engines"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Engine", "Support", "Comment", "Transactions", "XA", "Savepoints"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow(
				"InnoDB",
				"DEFAULT",
				"Supports transactions, row-level locking, and foreign keys",
				"YES",
				"YES",
				"YES"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show plugins"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Name", "Status", "Type", "Library", "License"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow(
				"InnoDB",
				"ACTIVE",
				"STORAGE ENGINE",
				"NULL",
				"GPL"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	for _, sql := range []string{"show session status", "show session status like 'Ssl_cipher'"} {
		qr, err = executorExecSession(ctx, executor, session, sql, nil)
		require.NoError(t, err)
		wantqr = &sqltypes.Result{
			Fields: []*querypb.Field{
				{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
				{Name: "value", Type: sqltypes.VarChar, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			},
			Rows: [][]sqltypes.Value{
				{sqltypes.NewInt32(1), sqltypes.NewVarChar("foo")},
			},
		}

		utils.MustMatch(t, wantqr, qr, sql)
	}

	// Test SHOW FULL COLUMNS FROM where query has a qualifier
	_, err = executorExecSession(ctx, executor, session, fmt.Sprintf("show full columns from %v.table1", KsTestUnsharded), nil)
	require.NoError(t, err)

	query = "show vitess_shards"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)

	// Just test for first & last.
	qr.Rows = [][]sqltypes.Value{qr.Rows[0], qr.Rows[len(qr.Rows)-1]}
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Shards"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("TestExecutor/-20"),
			buildVarCharRow("TestXBadVSchema/e0-"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vitess_shards like 'TestExecutor/%'"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)

	// Just test for first & last.
	qr.Rows = [][]sqltypes.Value{qr.Rows[0], qr.Rows[len(qr.Rows)-1]}
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Shards"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("TestExecutor/-20"),
			buildVarCharRow("TestExecutor/e0-"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vitess_shards like 'TestExec%/%'"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)

	// Just test for first & last.
	qr.Rows = [][]sqltypes.Value{qr.Rows[0], qr.Rows[len(qr.Rows)-1]}
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Shards"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("TestExecutor/-20"),
			buildVarCharRow("TestExecutor/e0-"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vitess_replication_status"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	qr.Rows = [][]sqltypes.Value{}
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Keyspace", "Shard", "TabletType", "Alias", "Hostname", "ReplicationSource", "ReplicationHealth", "ReplicationLag", "ThrottlerStatus"),
		Rows:   [][]sqltypes.Value{},
	}
	utils.MustMatch(t, wantqr, qr, query)
	query = "show vitess_replication_status like 'x'"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	qr.Rows = [][]sqltypes.Value{}
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Keyspace", "Shard", "TabletType", "Alias", "Hostname", "ReplicationSource", "ReplicationHealth", "ReplicationLag", "ThrottlerStatus"),
		Rows:   [][]sqltypes.Value{},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vitess_tablets"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	// Just test for first & last.
	qr.Rows = [][]sqltypes.Value{qr.Rows[0], qr.Rows[len(qr.Rows)-1]}
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Cell", "Keyspace", "Shard", "TabletType", "State", "Alias", "Hostname", "PrimaryTermStartTime"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("aa", "TestExecutor", "-20", "PRIMARY", "SERVING", "aa-0000000001", "-20", "1970-01-01T00:00:01Z"),
			buildVarCharRow("aa", "TestUnsharded", "0", "REPLICA", "SERVING", "aa-0000000010", "2", "1970-01-01T00:00:01Z"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vitess_tablets like 'x'"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Cell", "Keyspace", "Shard", "TabletType", "State", "Alias", "Hostname", "PrimaryTermStartTime"),
		Rows:   [][]sqltypes.Value{},
	}
	utils.MustMatch(t, wantqr, qr, fmt.Sprintf("%q should be empty", query))

	query = "show vitess_tablets like '-20%'"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Cell", "Keyspace", "Shard", "TabletType", "State", "Alias", "Hostname", "PrimaryTermStartTime"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("aa", "TestExecutor", "-20", "PRIMARY", "SERVING", "aa-0000000001", "-20", "1970-01-01T00:00:01Z"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vschema vindexes"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Keyspace", "Name", "Type", "Params", "Owner"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("TestExecutor", "cfc", "cfc", "", ""),
			buildVarCharRow("TestExecutor", "hash_index", "hash", "", ""),
			buildVarCharRow("TestExecutor", "idx1", "hash", "", ""),
			buildVarCharRow("TestExecutor", "idx_noauto", "hash", "", "noauto_table"),
			buildVarCharRow("TestExecutor", "insert_ignore_idx", "lookup_hash", "from=fromcol; table=ins_lookup; to=tocol", "insert_ignore_test"),
			buildVarCharRow("TestExecutor", "keyspace_id", "numeric", "", ""),
			buildVarCharRow("TestExecutor", "krcol_unique_vdx", "keyrange_lookuper_unique", "", ""),
			buildVarCharRow("TestExecutor", "krcol_vdx", "keyrange_lookuper", "", ""),
			buildVarCharRow("TestExecutor", "multicol_vdx", "multicol", "column_count=2; column_vindex=xxhash,binary", ""),
			buildVarCharRow("TestExecutor", "music_user_map", "lookup_hash_unique", "from=music_id; table=music_user_map; to=user_id", "music"),
			buildVarCharRow("TestExecutor", "name_lastname_keyspace_id_map", "lookup", "from=name,lastname; table=name_lastname_keyspace_id_map; to=keyspace_id", "user2"),
			buildVarCharRow("TestExecutor", "name_user_map", "lookup_hash", "from=name; table=name_user_map; to=user_id", "user"),
			buildVarCharRow("TestExecutor", "regional_vdx", "region_experimental", "region_bytes=1", ""),
			buildVarCharRow("TestExecutor", "t1_lkp_vdx", "consistent_lookup_unique", "from=unq_col; table=t1_lkp_idx; to=keyspace_id", "t1"),
			buildVarCharRow("TestExecutor", "t2_erl_lu_vdx", "lookup_unique", "from=erl_lu_col; read_lock=exclusive; table=TestUnsharded.erl_lu_idx; to=keyspace_id", "t2_lookup"),
			buildVarCharRow("TestExecutor", "t2_lu_vdx", "lookup_hash_unique", "from=lu_col; table=TestUnsharded.lu_idx; to=keyspace_id", "t2_lookup"),
			buildVarCharRow("TestExecutor", "t2_nrl_lu_vdx", "lookup_unique", "from=nrl_lu_col; read_lock=none; table=TestUnsharded.nrl_lu_idx; to=keyspace_id", "t2_lookup"),
			buildVarCharRow("TestExecutor", "t2_nv_lu_vdx", "lookup_unique", "from=nv_lu_col; no_verify=true; table=TestUnsharded.nv_lu_idx; to=keyspace_id", "t2_lookup"),
			buildVarCharRow("TestExecutor", "t2_srl_lu_vdx", "lookup_unique", "from=srl_lu_col; read_lock=shared; table=TestUnsharded.srl_lu_idx; to=keyspace_id", "t2_lookup"),
			buildVarCharRow("TestExecutor", "t2_wo_lu_vdx", "lookup_unique", "from=wo_lu_col; table=TestUnsharded.wo_lu_idx; to=keyspace_id; write_only=true", "t2_lookup"),
			buildVarCharRow("TestMultiCol", "multicol_vdx", "multicol", "column_bytes=1,3,4; column_count=3; column_vindex=hash,binary,unicode_loose_xxhash", ""),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vschema vindexes on TestExecutor.user"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Columns", "Name", "Type", "Params", "Owner"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("Id", "hash_index", "hash", "", ""),
			buildVarCharRow("name", "name_user_map", "lookup_hash", "from=name; table=name_user_map; to=user_id", "user"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vschema vindexes on user"
	_, err = executorExecSession(ctx, executor, session, query, nil)
	wantErr := econtext.ErrNoKeyspace.Error()
	require.EqualError(t, err, wantErr, query)

	query = "show vschema vindexes on TestExecutor.garbage"
	_, err = executorExecSession(ctx, executor, session, query, nil)
	wantErr = "VT05005: table 'garbage' does not exist in keyspace 'TestExecutor'"
	require.EqualError(t, err, wantErr, query)

	query = "show vschema vindexes on user"
	session.TargetString = "TestExecutor"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Columns", "Name", "Type", "Params", "Owner"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("Id", "hash_index", "hash", "", ""),
			buildVarCharRow("name", "name_user_map", "lookup_hash", "from=name; table=name_user_map; to=user_id", "user"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vschema vindexes on user2"
	session.TargetString = "TestExecutor"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Columns", "Name", "Type", "Params", "Owner"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("id", "hash_index", "hash", "", ""),
			buildVarCharRow("name, lastname", "name_lastname_keyspace_id_map", "lookup", "from=name,lastname; table=name_lastname_keyspace_id_map; to=keyspace_id", "user2"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vschema vindexes on garbage"
	_, err = executorExecSession(ctx, executor, session, query, nil)
	wantErr = "VT05005: table 'garbage' does not exist in keyspace 'TestExecutor'"
	require.EqualError(t, err, wantErr, query)

	query = "show warnings"
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "Level", Type: sqltypes.VarChar, Charset: uint32(collations.SystemCollation.Collation)},
			{Name: "Code", Type: sqltypes.Uint16, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
			{Name: "Message", Type: sqltypes.VarChar, Charset: uint32(collations.SystemCollation.Collation)},
		},
		Rows: [][]sqltypes.Value{},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show warnings"
	session.Warnings = []*querypb.QueryWarning{}
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "Level", Type: sqltypes.VarChar, Charset: uint32(collations.SystemCollation.Collation)},
			{Name: "Code", Type: sqltypes.Uint16, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
			{Name: "Message", Type: sqltypes.VarChar, Charset: uint32(collations.SystemCollation.Collation)},
		},
		Rows: [][]sqltypes.Value{},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show warnings"
	session.Warnings = []*querypb.QueryWarning{
		{Code: uint32(sqlerror.ERBadTable), Message: "bad table"},
		{Code: uint32(sqlerror.EROutOfResources), Message: "ks/-40: query timed out"},
	}
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "Level", Type: sqltypes.VarChar, Charset: uint32(collations.SystemCollation.Collation)},
			{Name: "Code", Type: sqltypes.Uint16, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
			{Name: "Message", Type: sqltypes.VarChar, Charset: uint32(collations.SystemCollation.Collation)},
		},

		Rows: [][]sqltypes.Value{
			{sqltypes.NewVarChar("Warning"), sqltypes.NewUint32(uint32(sqlerror.ERBadTable)), sqltypes.NewVarChar("bad table")},
			{sqltypes.NewVarChar("Warning"), sqltypes.NewUint32(uint32(sqlerror.EROutOfResources)), sqltypes.NewVarChar("ks/-40: query timed out")},
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	// Make sure we get an error if one of the keyspaces is in a bad state
	getSandbox(KsTestSharded).SrvKeyspaceMustFail++
	query = "show vitess_shards"
	_, err = executorExecSession(ctx, executor, session, query, nil)
	require.ErrorContains(t, err, "keyspace TestExecutor fetch error")

	// Running it again should pass
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	// Just test for first & last.
	qr.Rows = [][]sqltypes.Value{qr.Rows[0], qr.Rows[len(qr.Rows)-1]}
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Shards"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("TestExecutor/-20"),
			buildVarCharRow("TestXBadVSchema/e0-"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query+", with a bad keyspace")

	query = "show vschema tables"
	session = econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded})
	qr, err = executorExecSession(ctx, executor, session, query, nil)
	require.NoError(t, err)
	wantqr = &sqltypes.Result{
		Fields: buildVarCharFields("Tables"),
		Rows: [][]sqltypes.Value{
			buildVarCharRow("erl_lu_idx"),
			buildVarCharRow("ins_lookup"),
			buildVarCharRow("lu_idx"),
			buildVarCharRow("main1"),
			buildVarCharRow("music_user_map"),
			buildVarCharRow("name_lastname_keyspace_id_map"),
			buildVarCharRow("name_user_map"),
			buildVarCharRow("nrl_lu_idx"),
			buildVarCharRow("nv_lu_idx"),
			buildVarCharRow("simple"),
			buildVarCharRow("srl_lu_idx"),
			buildVarCharRow("user_msgs"),
			buildVarCharRow("user_seq"),
			buildVarCharRow("wo_lu_idx"),
			buildVarCharRow("zip_detail"),
		},
	}
	utils.MustMatch(t, wantqr, qr, query)

	query = "show vschema tables"
	session = econtext.NewSafeSession(&vtgatepb.Session{})
	_, err = executorExecSession(ctx, executor, session, query, nil)
	want = econtext.ErrNoKeyspace.Error()
	require.EqualError(t, err, want, query)

	query = "show 10"
	_, err = executorExecSession(ctx, executor, session, query, nil)
	want = "syntax error at position 8 near '10'"
	require.EqualError(t, err, want, query)

	query = "show vschema tables"
	session = econtext.NewSafeSession(&vtgatepb.Session{TargetString: "no_such_keyspace"})
	_, err = executorExecSession(ctx, executor, session, query, nil)
	want = "VT05003: unknown database 'no_such_keyspace' in vschema"
	require.EqualError(t, err, want, query)

	query = "show vitess_migrations"
	_, err = executorExecSession(ctx, executor, session, query, nil)
	want = "VT05003: unknown database 'no_such_keyspace' in vschema"
	require.EqualError(t, err, want, query)

	query = "show vitess_migrations from ks like '9748c3b7_7fdb_11eb_ac2c_f875a4d24e90'"
	_, err = executorExecSession(ctx, executor, session, query, nil)
	want = "VT05003: unknown database 'ks' in vschema"
	assert.EqualError(t, err, want, query)
}

func TestExecutorShowTargeted(t *testing.T) {
	executor, _, sbc2, _, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor/40-60"})

	queries := []string{
		"show databases",
		"show variables like 'read_only'",
		"show collation",
		"show collation where `Charset` = 'utf8' and `Collation` = 'utf8_bin'",
		"show tables",
		fmt.Sprintf("show tables from %v", KsTestUnsharded),
		"show create table user_seq",
		"show full columns from table1",
		"show plugins",
		"show warnings",
	}

	for _, sql := range queries {
		_, err := executorExecSession(ctx, executor, session, sql, nil)
		require.NoError(t, err)
		assert.NotEmpty(t, sbc2.Queries, "Tablet should have received 'show' query")
		lastQuery := sbc2.Queries[len(sbc2.Queries)-1].Sql
		assert.Equal(t, sql, lastQuery, "Got: %v, want %v", lastQuery, sql)
	}
}

func TestExecutorShowFromSystemSchema(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "mysql"})

	_, err := executorExecSession(ctx, executor, session, "show tables", nil)
	require.NoError(t, err)
}

func TestExecutorUse(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, TargetString: "@primary"})

	stmts := []string{
		"use TestExecutor",
		"use `TestExecutor:-80@primary`",
	}
	want := []string{
		"TestExecutor",
		"TestExecutor:-80@primary",
	}
	for i, stmt := range stmts {
		_, err := executorExecSession(ctx, executor, session, stmt, nil)
		require.NoError(t, err)
		wantSession := &vtgatepb.Session{Autocommit: true, TargetString: want[i], RowCount: -1}
		utils.MustMatch(t, wantSession, session.Session, "session does not match")
	}

	_, err := executorExec(ctx, executor, &vtgatepb.Session{}, "use 1", nil)
	wantErr := "syntax error at position 6 near '1'"
	require.EqualErrorf(t, err, wantErr, "got: %v, want %v", err, wantErr)

	_, err = executorExec(ctx, executor, &vtgatepb.Session{}, "use UnexistentKeyspace", nil)
	require.EqualError(t, err, "VT05003: unknown database 'UnexistentKeyspace' in vschema")
}

func TestExecutorComment(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)

	stmts := []string{
		"/*! SET autocommit=1*/",
		"/*!50708 SET @x=5000*/",
	}
	wantResult := &sqltypes.Result{}

	for _, stmt := range stmts {
		gotResult, err := executorExec(ctx, executor, &vtgatepb.Session{TargetString: KsTestUnsharded}, stmt, nil)
		require.NoError(t, err)
		assert.True(t, gotResult.Equal(wantResult), "Exec %s: %v, want %v", stmt, gotResult, wantResult)
	}
}

func TestExecutorDDL(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	type cnts struct {
		Sbc1Cnt      int64
		Sbc2Cnt      int64
		SbcLookupCnt int64
	}

	tcs := []struct {
		targetStr string

		hasNoKeyspaceErr bool
		shardQueryCnt    int
		wantCnts         cnts
	}{
		{
			targetStr:        "",
			hasNoKeyspaceErr: true,
		},
		{
			targetStr:     KsTestUnsharded,
			shardQueryCnt: 1,
			wantCnts: cnts{
				Sbc1Cnt:      0,
				Sbc2Cnt:      0,
				SbcLookupCnt: 1,
			},
		},
		{
			targetStr:     "TestExecutor",
			shardQueryCnt: 8,
			wantCnts: cnts{
				Sbc1Cnt:      1,
				Sbc2Cnt:      1,
				SbcLookupCnt: 0,
			},
		},
		{
			targetStr:     "TestExecutor/-20",
			shardQueryCnt: 1,
			wantCnts: cnts{
				Sbc1Cnt:      1,
				Sbc2Cnt:      0,
				SbcLookupCnt: 0,
			},
		},
	}

	stmts := []string{
		"create table t2(id bigint primary key)",
		"alter table t2 add primary key (id)",
		"rename table t2 to t3",
		"truncate table t2",
		"drop table t2",
		`create table test_partitioned (
			id bigint,
			date_create int,
			primary key(id)
		) Engine=InnoDB	/*!50100 PARTITION BY RANGE (date_create)
		  (PARTITION p2018_06_14 VALUES LESS THAN (1528959600) ENGINE = InnoDB,
		   PARTITION p2018_06_15 VALUES LESS THAN (1529046000) ENGINE = InnoDB,
		   PARTITION p2018_06_16 VALUES LESS THAN (1529132400) ENGINE = InnoDB,
		   PARTITION p2018_06_17 VALUES LESS THAN (1529218800) ENGINE = InnoDB)*/`,
	}

	for _, stmt := range stmts {
		for _, tc := range tcs {
			sbc1.ExecCount.Store(0)
			sbc2.ExecCount.Store(0)
			sbclookup.ExecCount.Store(0)
			stmtType := "DDL"
			_, err := executorExec(ctx, executor, &vtgatepb.Session{TargetString: tc.targetStr}, stmt, nil)
			if tc.hasNoKeyspaceErr {
				require.EqualError(t, err, econtext.ErrNoKeyspace.Error(), "expect query to fail: %q", stmt)
				stmtType = "" // For error case, plan is not generated to query log will not contain any stmtType.
			} else {
				require.NoError(t, err, "did not expect error for query: %q", stmt)
			}

			diff := cmp.Diff(tc.wantCnts, cnts{
				Sbc1Cnt:      sbc1.ExecCount.Load(),
				Sbc2Cnt:      sbc2.ExecCount.Load(),
				SbcLookupCnt: sbclookup.ExecCount.Load(),
			})
			assert.Emptyf(t, diff, "stmt: %s\ntc: %+v\n-want,+got:\n%s", stmt, tc, diff)

			testQueryLog(t, executor, logChan, "TestExecute", stmtType, stmt, tc.shardQueryCnt)
		}
	}

	stmts2 := []struct {
		input  string
		hasErr bool
	}{
		{input: "create table t1(id bigint primary key)", hasErr: false},
		{input: "drop table t1", hasErr: false},
		{input: "drop table t2", hasErr: true},
		{input: "drop view t1", hasErr: false},
		{input: "drop view t2", hasErr: true},
		{input: "alter view t1 as select * from t1", hasErr: false},
		{input: "alter view t2 as select * from t1", hasErr: true},
	}

	for _, stmt := range stmts2 {
		t.Run(stmt.input, func(t *testing.T) {
			sbc1.ExecCount.Store(0)
			sbc2.ExecCount.Store(0)
			sbclookup.ExecCount.Store(0)
			_, err := executorExec(ctx, executor, &vtgatepb.Session{TargetString: ""}, stmt.input, nil)
			if stmt.hasErr {
				require.EqualError(t, err, econtext.ErrNoKeyspace.Error(), "expect query to fail")
				testQueryLog(t, executor, logChan, "TestExecute", "", stmt.input, 0)
			} else {
				require.NoError(t, err)
				testQueryLog(t, executor, logChan, "TestExecute", "DDL", stmt.input, 8)
			}
		})
	}
}

func TestExecutorDDLFk(t *testing.T) {
	stmts := []string{
		"create table t1(id bigint primary key, foreign key (id) references t2(id))",
		"alter table t2 add foreign key (id) references t1(id) on delete cascade",
	}

	for _, stmt := range stmts {
		for _, mode := range []string{"allow", "disallow"} {
			t.Run(stmt+mode, func(t *testing.T) {
				executor, _, _, sbc, ctx := createExecutorEnv(t)
				sbc.ExecCount.Store(0)
				executor.vConfig.ForeignKeyMode = fkMode(mode)
				_, err := executorExec(ctx, executor, &vtgatepb.Session{TargetString: KsTestUnsharded}, stmt, nil)
				if mode == "allow" {
					require.NoError(t, err)
					require.EqualValues(t, 1, sbc.ExecCount.Load())
				} else {
					require.Error(t, err)
					require.Contains(t, err.Error(), "foreign key constraints are not allowed")
				}
			})
		}
	}
}

func TestExecutorAlterVSchemaKeyspace(t *testing.T) {
	vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers("%"))
	defer func() {
		vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers(""))
	}()

	executor, _, _, _, ctx := createExecutorEnv(t)
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary", Autocommit: true})

	vschemaUpdates := make(chan *vschemapb.SrvVSchema, 2)
	executor.serv.WatchSrvVSchema(ctx, executor.cell, func(vschema *vschemapb.SrvVSchema, err error) bool {
		vschemaUpdates <- vschema
		return true
	})

	vschema := <-vschemaUpdates
	_, ok := vschema.Keyspaces["TestExecutor"].Vindexes["test_vindex"]
	require.Falsef(t, ok, "test_vindex should not exist in original vschema")

	stmt := "alter vschema create vindex TestExecutor.test_vindex using hash"
	_, err := executorExecSession(ctx, executor, session, stmt, nil)
	require.NoError(t, err)

	_, vindex := waitForVindex(t, "TestExecutor", "test_vindex", vschemaUpdates, executor)
	assert.Equal(t, "hash", vindex.Type)
}

func TestExecutorCreateVindexDDL(t *testing.T) {
	vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers("%"))
	defer func() {
		vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers(""))
	}()
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)
	ks := "TestExecutor"

	vschemaUpdates := make(chan *vschemapb.SrvVSchema, 4)
	executor.serv.WatchSrvVSchema(ctx, "aa", func(vschema *vschemapb.SrvVSchema, err error) bool {
		vschemaUpdates <- vschema
		return true
	})

	vschema := <-vschemaUpdates
	_, ok := vschema.Keyspaces[ks].Vindexes["test_vindex"]
	require.Falsef(t, ok, "test_vindex should not exist in original vschema")

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: ks})
	stmt := "alter vschema create vindex test_vindex using hash"
	_, err := executorExecSession(ctx, executor, session, stmt, nil)
	require.NoError(t, err)

	_, vindex := waitForVindex(t, ks, "test_vindex", vschemaUpdates, executor)
	if vindex == nil || vindex.Type != "hash" {
		assert.Fail(t, "updated vschema did not contain test_vindex")
	}

	_, err = executorExecSession(ctx, executor, session, stmt, nil)
	wantErr := "vindex test_vindex already exists in keyspace TestExecutor"
	require.EqualErrorf(t, err, wantErr, "create duplicate vindex: %v, want %s", err, wantErr)
	select {
	case <-vschemaUpdates:
		assert.Fail(t, "vschema should not be updated on error")
	default:
	}

	// Create a new vschema keyspace implicitly by creating a vindex with a different
	// target in the session
	// ksNew := "test_new_keyspace"
	session = econtext.NewSafeSession(&vtgatepb.Session{TargetString: ks})
	stmt = "alter vschema create vindex test_vindex2 using hash"
	_, err = executorExecSession(ctx, executor, session, stmt, nil)
	require.NoError(t, err)

	vschema, vindex = waitForVindex(t, ks, "test_vindex2", vschemaUpdates, executor)
	assert.Equalf(t, "hash", vindex.Type, "vindex type %s not hash", vindex.Type)
	keyspace, ok := vschema.Keyspaces[ks]
	assert.True(t, ok && keyspace.Sharded, "keyspace should have been created with Sharded=true")

	// No queries should have gone to any tablets
	wantCount := []int64{0, 0, 0}
	gotCount := []int64{
		sbc1.ExecCount.Load(),
		sbc2.ExecCount.Load(),
		sbclookup.ExecCount.Load(),
	}
	require.Equal(t, wantCount, gotCount)
}

func TestExecutorAddDropVschemaTableDDL(t *testing.T) {
	vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers("%"))
	defer func() {
		vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers(""))
	}()
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)
	ks := KsTestUnsharded

	vschemaUpdates := make(chan *vschemapb.SrvVSchema, 4)
	executor.serv.WatchSrvVSchema(ctx, "aa", func(vschema *vschemapb.SrvVSchema, err error) bool {
		vschemaUpdates <- vschema
		return true
	})

	vschema := <-vschemaUpdates
	_, ok := vschema.Keyspaces[ks].Tables["test_table"]
	require.Falsef(t, ok, "test_table should not exist in original vschema")

	var vschemaTables []string
	for t := range vschema.Keyspaces[ks].Tables {
		vschemaTables = append(vschemaTables, t)
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: ks})
	stmt := "alter vschema add table test_table"
	_, err := executorExecSession(ctx, executor, session, stmt, nil)
	require.NoError(t, err)
	_ = waitForVschemaTables(t, ks, append([]string{"test_table"}, vschemaTables...), executor)

	stmt = "alter vschema add table test_table2"
	_, err = executorExecSession(ctx, executor, session, stmt, nil)
	require.NoError(t, err)
	_ = waitForVschemaTables(t, ks, append([]string{"test_table", "test_table2"}, vschemaTables...), executor)

	// Should fail adding a table on a sharded keyspace
	session = econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})
	stmt = "alter vschema add table test_table"
	_, err = executorExecSession(ctx, executor, session, stmt, nil)
	require.EqualError(t, err, "add vschema table: unsupported on sharded keyspace TestExecutor")

	// No queries should have gone to any tablets
	wantCount := []int64{0, 0, 0}
	gotCount := []int64{
		sbc1.ExecCount.Load(),
		sbc2.ExecCount.Load(),
		sbclookup.ExecCount.Load(),
	}
	utils.MustMatch(t, wantCount, gotCount, "")
}

func TestExecutorVindexDDLACL(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)

	ks := "TestExecutor"
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: ks})

	ctxRedUser := callerid.NewContext(ctx, &vtrpcpb.CallerID{}, &querypb.VTGateCallerID{Username: "redUser"})
	ctxBlueUser := callerid.NewContext(ctx, &vtrpcpb.CallerID{}, &querypb.VTGateCallerID{Username: "blueUser"})

	// test that by default no users can perform the operation
	stmt := "alter vschema create vindex test_hash using hash"
	_, err := executorExecSession(ctxRedUser, executor, session, stmt, nil)
	require.EqualError(t, err, `User 'redUser' is not authorized to perform vschema operations`)

	_, err = executorExecSession(ctxBlueUser, executor, session, stmt, nil)
	require.EqualError(t, err, `User 'blueUser' is not authorized to perform vschema operations`)

	// test when all users are enabled
	vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers("%"))
	_, err = executorExecSession(ctxRedUser, executor, session, stmt, nil)
	require.NoError(t, err)
	stmt = "alter vschema create vindex test_hash2 using hash"
	_, err = executorExecSession(ctxBlueUser, executor, session, stmt, nil)
	require.NoError(t, err)

	// test when only one user is enabled
	vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers("orangeUser, blueUser, greenUser"))
	_, err = executorExecSession(ctxRedUser, executor, session, stmt, nil)
	require.EqualError(t, err, `User 'redUser' is not authorized to perform vschema operations`)

	stmt = "alter vschema create vindex test_hash3 using hash"
	_, err = executorExecSession(ctxBlueUser, executor, session, stmt, nil)
	require.NoError(t, err)

	// restore the disallowed state
	vschemaacl.AuthorizedDDLUsers.Set(vschemaacl.NewAuthorizedDDLUsers(""))
}

func TestExecutorUnrecognized(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)

	_, err := executorExec(ctx, executor, &vtgatepb.Session{}, "invalid statement", nil)
	require.Error(t, err, "unrecognized statement: invalid statement'")
}

func TestExecutorDeniedErrorNoBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		executor, sbc1, _, _, ctx := createExecutorEnv(t)
		sbc1.EphemeralShardErr = errors.New("enforce denied tables")

		vschemaWaitTimeout = 500 * time.Millisecond

		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
		startExec := time.Now()
		_, err := executorExecSession(ctx, executor, session, "select * from user", nil)
		require.NoError(t, err, "enforce denied tables not buffered")
		endExec := time.Now()
		require.GreaterOrEqual(t, endExec.Sub(startExec).Milliseconds(), int64(500))
	})
}

// TestVTGateExecuteMultiTimeoutUsesParentContextPerStatement verifies that
// each statement in an ExecuteMulti request receives a timeout derived from the
// original request context.
func TestVTGateExecuteMultiTimeoutUsesParentContextPerStatement(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)

	oldTimeout := mysqlQueryTimeout
	mysqlQueryTimeout = 100 * time.Millisecond
	sbc1.ExecDelayResponse = 5 * time.Millisecond
	t.Cleanup(func() {
		mysqlQueryTimeout = oldTimeout
		sbc1.ExecDelayResponse = 0
	})

	session := &vtgatepb.Session{
		Autocommit:   true,
		TargetString: "TestExecutor",
	}
	vtg := newVTGate(executor, nil, nil, nil, nil)

	_, results, err := vtg.ExecuteMulti(ctx, nil, session, "select id from user where id = 1; select id from user where id = 1")

	require.NoError(t, err)
	require.Len(t, results, 2)
	require.EqualValues(t, 2, sbc1.ExecCount.Load())
	require.Zero(t, sbc2.ExecCount.Load())
}

// TestVTGateStreamExecuteMultiTimeoutUsesParentContextPerStatement verifies
// that each statement in a StreamExecuteMulti request receives a timeout
// derived from the original request context.
func TestVTGateStreamExecuteMultiTimeoutUsesParentContextPerStatement(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)

	oldTimeout := mysqlQueryTimeout
	mysqlQueryTimeout = 100 * time.Millisecond
	sbc1.ExecDelayResponse = 5 * time.Millisecond
	t.Cleanup(func() {
		mysqlQueryTimeout = oldTimeout
		sbc1.ExecDelayResponse = 0
	})

	session := &vtgatepb.Session{
		Autocommit:   true,
		TargetString: "TestExecutor",
	}
	vtg := newVTGate(executor, nil, nil, nil, nil)
	var moreFlags []bool

	_, err := vtg.StreamExecuteMulti(ctx, nil, session, "select id from user where id = 1; select id from user where id = 1", func(qr sqltypes.QueryResponse, more bool, firstPacket bool) error {
		if qr.QueryError != nil {
			return qr.QueryError
		}
		if firstPacket {
			moreFlags = append(moreFlags, more)
		}
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, []bool{true, false}, moreFlags)
	require.EqualValues(t, 2, sbc1.ExecCount.Load())
	require.Zero(t, sbc2.ExecCount.Load())
}

// TestVSchemaStats makes sure the building and displaying of the
// VSchemaStats works.
func TestVSchemaStats(t *testing.T) {
	r, _, _, _, _ := createExecutorEnv(t)
	stats := r.VSchemaStats()

	templ := template.New("")
	templ, err := templ.Parse(VSchemaTemplate)
	require.NoError(t, err)
	wr := &bytes.Buffer{}
	if err := templ.Execute(wr, stats); err != nil {
		require.NoError(t, err)
	}
	result := wr.String()
	assert.True(t, strings.Contains(result, "<td>TestXBadSharding</td>") && strings.Contains(result, "<td>TestUnsharded</td>"), "invalid html result: %v", result)
}

var pv = querypb.ExecuteOptions_Gen4

func TestGetPlanUnnormalized(t *testing.T) {
	r, _, _, _, ctx := createExecutorEnv(t)

	emptyvc, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@unknown"}), makeComments(""), nil)
	unshardedvc, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded + "@unknown"}), makeComments(""), nil)

	query1 := "select * from music_user_map where id = 1"
	plan1, logStats := getPlanCached(t, ctx, r, emptyvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
	wantSQL := query1 + " /* comment */"
	assert.Equal(t, wantSQL, logStats.SQL)

	plan2, logStats := getPlanCached(t, ctx, r, emptyvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
	assert.Equal(t, unsafe.Pointer(plan1), unsafe.Pointer(plan2))
	assertCacheContains(t, r, emptyvc, query1)
	assert.Equal(t, wantSQL, logStats.SQL)

	plan3, logStats := getPlanCached(t, ctx, r, unshardedvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
	assert.NotEqual(t, unsafe.Pointer(plan1), unsafe.Pointer(plan3))
	assert.Equal(t, wantSQL, logStats.SQL)

	plan4, logStats := getPlanCached(t, ctx, r, unshardedvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
	assert.Equal(t, unsafe.Pointer(plan3), unsafe.Pointer(plan4))
	assertCacheContains(t, r, emptyvc, query1)
	assertCacheContains(t, r, unshardedvc, query1)
	assert.Equal(t, wantSQL, logStats.SQL)
}

func assertCacheSize(t *testing.T, c *PlanCache, expected int) {
	t.Helper()
	size := c.Len()
	assert.Equalf(t, expected, size, "getPlan() expected cache to have size %d, but got: %d", expected, size)
}

func assertCacheContains(t *testing.T, e *Executor, vc *econtext.VCursorImpl, sql string) *engine.Plan {
	t.Helper()

	var plan *engine.Plan
	if vc == nil {
		e.ForEachPlan(func(p *engine.Plan) bool {
			if p.Original == sql {
				plan = p
			}
			return true
		})
	} else {
		h := buildPlanKey(t.Context(), vc, sql, "")
		plan, _ = e.plans.Get(h.Hash(), e.epoch.Load())
	}
	assert.NotNilf(t, plan, "plan not found for query: %s", sql)
	return plan
}

func getPlanCached(t *testing.T, ctx context.Context, e *Executor, session *econtext.SafeSession, sql string, comments sqlparser.MarginComments, bindVars map[string]*querypb.BindVariable, skipQueryPlanCache bool) (*engine.Plan, *logstats.LogStats) {
	logStats := logstats.NewLogStats(ctx, "Test", "", "", nil, streamlog.NewQueryLogConfigForTest())
	session.GetOrCreateOptions().SkipQueryPlanCache = skipQueryPlanCache

	plan, _, _, err := e.fetchOrCreatePlan(ctx, session, comments.Leading+sql+comments.Trailing, bindVars, e.config.Normalize, false, logStats, true)
	require.NoError(t, err)

	// Wait for cache to settle
	time.Sleep(100 * time.Millisecond)
	return plan, logStats
}

func TestGetPlanCacheUnnormalized(t *testing.T) {
	t.Run("Cache", func(t *testing.T) {
		r, _, _, _, ctx := createExecutorEnv(t)

		emptyvc, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@unknown"}), makeComments(""), nil)
		query1 := "select * from music_user_map where id = 1"

		_, logStats1 := getPlanCached(t, ctx, r, emptyvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, true)
		assertCacheSize(t, r.plans, 0)

		wantSQL := query1 + " /* comment */"
		assert.Equal(t, wantSQL, logStats1.SQL)

		_, logStats2 := getPlanCached(t, ctx, r, emptyvc.SafeSession, query1, makeComments(" /* comment 2 */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 1)

		wantSQL = query1 + " /* comment 2 */"
		assert.Equal(t, wantSQL, logStats2.SQL)
	})

	t.Run("Skip Cache", func(t *testing.T) {
		r, _, _, _, ctx := createExecutorEnv(t)

		unshardedvc, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded + "@unknown"}), makeComments(""), nil)

		// Skip cache using directive
		query1 := "insert /*vt+ SKIP_QUERY_PLAN_CACHE=1 */ into user(id) values (1), (2)"
		getPlanCached(t, ctx, r, unshardedvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 0)

		// it will be cached now.
		query1 = "insert into user(id) values (1), (2)"
		getPlanCached(t, ctx, r, unshardedvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 1)

		// the target string will be resolved and become part of the plan cache key, which adds a new entry
		ksIDVc1, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded + "[deadbeef]"}), makeComments(""), nil)
		getPlanCached(t, ctx, r, ksIDVc1.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 2)

		// the target string will be resolved and become part of the plan cache key, as it's an unsharded ks, it will be the same entry as above
		ksIDVc2, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded + "[beefdead]"}), makeComments(""), nil)
		getPlanCached(t, ctx, r, ksIDVc2.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 2)
	})
}

func TestGetPlanCacheNormalized(t *testing.T) {
	t.Run("Cache", func(t *testing.T) {
		r, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
		emptyvc, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@unknown"}), makeComments(""), nil)

		query1 := "select * from music_user_map where id = 1"
		_, logStats1 := getPlanCached(t, ctx, r, emptyvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, true /* skipQueryPlanCache */)
		assertCacheSize(t, r.plans, 0)
		wantSQL := "select * from music_user_map where id = :id /* INT64 */ /* comment */"
		assert.Equal(t, wantSQL, logStats1.SQL)

		_, logStats2 := getPlanCached(t, ctx, r, emptyvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false /* skipQueryPlanCache */)
		assertCacheSize(t, r.plans, 1)
		assert.Equal(t, wantSQL, logStats2.SQL)
	})

	t.Run("Skip Cache", func(t *testing.T) {
		// Skip cache using directive
		r, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
		unshardedvc, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded + "@unknown"}), makeComments(""), nil)

		query1 := "insert /*vt+ SKIP_QUERY_PLAN_CACHE=1 */ into user(id) values (1), (2)"
		getPlanCached(t, ctx, r, unshardedvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 0)

		query1 = "insert into user(id) values (1), (2)"
		getPlanCached(t, ctx, r, unshardedvc.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 1)

		// the target string will be resolved and become part of the plan cache key, which adds a new entry
		ksIDVc1, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded + "[deadbeef]"}), makeComments(""), nil)
		getPlanCached(t, ctx, r, ksIDVc1.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 2)

		// the target string will be resolved and become part of the plan cache key, as it's an unsharded ks, it will be the same entry as above
		ksIDVc2, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded + "[beefdead]"}), makeComments(""), nil)
		getPlanCached(t, ctx, r, ksIDVc2.SafeSession, query1, makeComments(" /* comment */"), map[string]*querypb.BindVariable{}, false)
		assertCacheSize(t, r.plans, 2)
	})
}

// TestGetPlanCacheSetVarHintOrder checks that a session carrying several variables
// in the SET_VAR hint plans the same query once: the hint is part of the plan cache
// key and of the query sent to the tablet, so it must render the same way on every
// request.
func TestGetPlanCacheSetVarHintOrder(t *testing.T) {
	r, sbc1, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewSafeSession(&vtgatepb.Session{
		TargetString: "@primary",
		SystemVariables: map[string]string{
			"sql_safe_updates":        "1",
			"unique_checks":           "0",
			"sql_mode":                "'ANSI'",
			"max_execution_time":      "100",
			"big_tables":              "1",
			"join_buffer_size":        "262144",
			"sort_buffer_size":        "262144",
			"group_concat_max_len":    "4096",
			"div_precision_increment": "6",
		},
	})

	const query = "select id from `user` where id = 1"
	for i := range 20 {
		_, err := executorExecSession(t.Context(), r, session, query, nil)
		require.NoError(t, err)
		require.Equal(t, 1, r.plans.Len(), "request %d added a plan cache entry", i+1)
		require.Len(t, sbc1.Queries, i+1)
		require.Equal(t, sbc1.Queries[0].Sql, sbc1.Queries[i].Sql, "request %d sent different query text", i+1)
	}
	assert.Equal(t, "select /*+ SET_VAR(big_tables = 1) SET_VAR(div_precision_increment = 6) SET_VAR(group_concat_max_len = 4096) "+
		"SET_VAR(join_buffer_size = 262144) SET_VAR(max_execution_time = 100) SET_VAR(sort_buffer_size = 262144) "+
		"SET_VAR(sql_mode = 'ANSI') SET_VAR(sql_safe_updates = 1) SET_VAR(unique_checks = 0) */ id from `user` where id = :id /* INT64 */",
		sbc1.Queries[0].Sql)
}

func TestGetPlanNormalized(t *testing.T) {
	r, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	emptyvc, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@unknown"}), makeComments(""), nil)
	unshardedvc, _ := r.newVCursor(econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded + "@unknown"}), makeComments(""), nil)

	query1 := "select * from music_user_map where id = 1" // 163 -- 80
	query2 := "select * from music_user_map where id = 2"
	normalized := "select * from music_user_map where id = :id /* INT64 */"

	plan1, logStats1 := getPlanCached(t, ctx, r, emptyvc.SafeSession, query1, makeComments(" /* comment 1 */"), map[string]*querypb.BindVariable{}, false)
	plan2, logStats2 := getPlanCached(t, ctx, r, emptyvc.SafeSession, query1, makeComments(" /* comment 2 */"), map[string]*querypb.BindVariable{}, false)

	assert.Equal(t, plan1, plan2)
	assertCacheContains(t, r, emptyvc, normalized)

	wantSQL := normalized + " /* comment 1 */"
	assert.Equal(t, wantSQL, logStats1.SQL)
	wantSQL = normalized + " /* comment 2 */"
	assert.Equal(t, wantSQL, logStats2.SQL)

	plan3, logStats3 := getPlanCached(t, ctx, r, emptyvc.SafeSession, query2, makeComments(" /* comment 3 */"), map[string]*querypb.BindVariable{}, false)
	assert.Equal(t, plan1, plan3)
	wantSQL = normalized + " /* comment 3 */"
	assert.Equal(t, wantSQL, logStats3.SQL)

	var logStats5 *logstats.LogStats
	plan3, logStats5 = getPlanCached(t, ctx, r, unshardedvc.SafeSession, query1, makeComments(" /* comment 5 */"), map[string]*querypb.BindVariable{}, false)
	assert.Equal(t, plan1, plan3)
	wantSQL = normalized + " /* comment 5 */"
	assert.Equal(t, wantSQL, logStats5.SQL)

	plan4, _ := getPlanCached(t, ctx, r, unshardedvc.SafeSession, query1, makeComments(" /* comment 6 */"), map[string]*querypb.BindVariable{}, false)
	assert.Equal(t, plan1, plan4)
	assertCacheContains(t, r, emptyvc, normalized)
	assertCacheContains(t, r, unshardedvc, normalized)
}

func TestGetPlanPriority(t *testing.T) {
	testCases := []struct {
		name             string
		sql              string
		expectedPriority string
		expectedError    error
	}{
		{name: "Invalid priority", sql: "select /*vt+ PRIORITY=something */ * from music_user_map", expectedPriority: "", expectedError: sqlparser.ErrInvalidPriority},
		{name: "Valid priority", sql: "select /*vt+ PRIORITY=33 */ * from music_user_map", expectedPriority: "33", expectedError: nil},
		{name: "empty priority", sql: "select * from music_user_map", expectedPriority: "", expectedError: nil},
	}

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@unknown", Options: &querypb.ExecuteOptions{}})

	for _, aTestCase := range testCases {
		testCase := aTestCase

		t.Run(testCase.name, func(t *testing.T) {
			r, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

			logStats := logstats.NewLogStats(ctx, "Test", "", "", nil, streamlog.NewQueryLogConfigForTest())

			plan, vcursor, _, err := r.fetchOrCreatePlan(t.Context(), session, testCase.sql, map[string]*querypb.BindVariable{}, r.config.Normalize, false, logStats, true)
			if testCase.expectedError != nil {
				assert.ErrorIs(t, err, testCase.expectedError)
			} else {
				require.NoError(t, err)
				assert.Equal(t, testCase.expectedPriority, plan.QueryHints.Priority)
				assert.Equal(t, testCase.expectedPriority, vcursor.StatementOptions().Priority)
				assert.Empty(t, session.Options.Priority)
			}
		})
	}
}

// TestStatementDirectivesApplyToTheirStatement checks that the execute
// options that a statement's comment directives set apply to that statement
// only, whether VTGate executes it, streams it or takes an advisory lock for
// it: the statements before and after it on the session use the session's own
// options.
func TestStatementDirectivesApplyToTheirStatement(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnv(t)
	sessionOptions := &querypb.ExecuteOptions{
		WorkloadName: "app",
		Priority:     "10",
		Consolidator: querypb.ExecuteOptions_CONSOLIDATOR_DISABLED,
	}
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary", Options: sessionOptions.CloneVT()})

	tests := []struct {
		sql          string
		stream       bool
		workloadName string
		priority     string
		consolidator querypb.ExecuteOptions_Consolidator
	}{{
		sql:          "select id from user where id = 1",
		workloadName: "app",
		priority:     "10",
		consolidator: querypb.ExecuteOptions_CONSOLIDATOR_DISABLED,
	}, {
		sql:          "select /*vt+ WORKLOAD_NAME=report PRIORITY=50 CONSOLIDATOR=enabled */ id from user where id = 1",
		workloadName: "report",
		priority:     "50",
		consolidator: querypb.ExecuteOptions_CONSOLIDATOR_ENABLED,
	}, {
		sql:          "select id from user where id = 1",
		workloadName: "app",
		priority:     "10",
		consolidator: querypb.ExecuteOptions_CONSOLIDATOR_DISABLED,
	}, {
		sql:          "select /*vt+ WORKLOAD_NAME=stream PRIORITY=40 CONSOLIDATOR=enabled */ id from user where id = 1",
		stream:       true,
		workloadName: "stream",
		priority:     "40",
		consolidator: querypb.ExecuteOptions_CONSOLIDATOR_ENABLED,
	}, {
		sql:          "select id from user where id = 1",
		stream:       true,
		workloadName: "app",
		priority:     "10",
		consolidator: querypb.ExecuteOptions_CONSOLIDATOR_DISABLED,
	}, {
		sql:          "select /*vt+ WORKLOAD_NAME=lock PRIORITY=60 */ get_lock('lock name', 10) from dual",
		workloadName: "lock",
		priority:     "60",
		consolidator: querypb.ExecuteOptions_CONSOLIDATOR_DISABLED,
	}, {
		sql:          "select id from user where id = 1",
		workloadName: "app",
		priority:     "10",
		consolidator: querypb.ExecuteOptions_CONSOLIDATOR_DISABLED,
	}}
	for _, tc := range tests {
		sbc1.ClearOptions()
		var err error
		if tc.stream {
			err = executor.StreamExecute(ctx, nil, "TestExecuteStream", session, tc.sql, nil, false, func(*sqltypes.Result) error { return nil })
		} else {
			_, err = executorExecSession(ctx, executor, session, tc.sql, nil)
		}
		require.NoError(t, err)

		options := sbc1.GetOptions()
		require.Len(t, options, 1, tc.sql)
		assert.Equal(t, tc.workloadName, options[0].GetWorkloadName(), tc.sql)
		assert.Equal(t, tc.priority, options[0].GetPriority(), tc.sql)
		assert.Equal(t, tc.consolidator, options[0].GetConsolidator(), tc.sql)
	}
	assert.Truef(t, proto.Equal(sessionOptions, session.Options), "session options changed to %v", session.Options)
}

// TestNestedStatementsKeepStatementOptions checks that the statements that
// VTGate runs on a statement's behalf use the statement's execute options, and
// that they don't change the options of the statement's own queries.
func TestNestedStatementsKeepStatementOptions(t *testing.T) {
	tests := []struct {
		name string
		// inTransaction runs sql in a transaction, where a DML that reaches
		// several shards first takes a savepoint.
		inTransaction bool
		sql           string
		// delayShard1 makes the first shard answer after the statement's
		// timeout, so that VTGate reverts the DML on the other one.
		delayShard1 bool
		// failShard1 makes the DML fail on the first shard, so that VTGate
		// reverts it on the other one on the statement's own context.
		failShard1 bool
		// nested is a query that VTGate runs on the statement's behalf.
		nested string
		// timeouts are the authoritative timeouts of the queries that start
		// with each key.
		timeouts map[string]int64
	}{{
		name:   "lookup vindex insert",
		sql:    "insert /*vt+ WORKLOAD_NAME=load PRIORITY=50 */ into user(id, v, name) values (1, 2, 'myname')",
		nested: "insert into name_user_map",
	}, {
		name:          "savepoint",
		inTransaction: true,
		sql:           "update /*vt+ WORKLOAD_NAME=load PRIORITY=50 */ user set a = 2",
		nested:        "savepoint",
	}, {
		name:          "revert after the statement timed out",
		inTransaction: true,
		sql:           "update /*vt+ WORKLOAD_NAME=load PRIORITY=50 QUERY_TIMEOUT_MS=50 */ user set a = 2",
		delayShard1:   true,
		nested:        "rollback to",
		// The revert doesn't get the timeout that the statement ran out of.
		timeouts: map[string]int64{"update": 50, "rollback to": 0},
	}, {
		name:          "revert after a shard failed",
		inTransaction: true,
		sql:           "update /*vt+ WORKLOAD_NAME=load PRIORITY=50 QUERY_TIMEOUT_MS=10000 */ user set a = 2",
		failShard1:    true,
		nested:        "rollback to",
		// A revert on the statement's own context keeps its timeout, as the
		// savepoint does.
		timeouts: map[string]int64{"update": 10000, "savepoint": 10000, "rollback to": 10000},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
			if tc.inTransaction {
				session = econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary"})
				_, err := executorExecSession(ctx, executor, session, "begin", nil)
				require.NoError(t, err)
			}
			if tc.delayShard1 {
				sbc1.ExecDelayResponse = time.Second
			}
			if tc.failShard1 {
				sbc1.MustFailExecute[sqlparser.StmtUpdate] = 1
			}

			_, err := executorExecSession(ctx, executor, session, tc.sql, nil)
			if tc.delayShard1 || tc.failShard1 {
				require.ErrorContains(t, err, vterrors.RevertedPartialExec)
			} else {
				require.NoError(t, err)
			}

			var queries []string
			for _, sbc := range []*sandboxconn.SandboxConn{sbc1, sbc2, sbclookup} {
				options := sbc.GetOptions()
				require.Len(t, options, len(sbc.GetQueries()))
				for i, q := range sbc.GetQueries() {
					queries = append(queries, q.Sql)
					assert.Equal(t, "load", options[i].GetWorkloadName(), q.Sql)
					assert.Equal(t, "50", options[i].GetPriority(), q.Sql)
					for prefix, timeout := range tc.timeouts {
						if strings.HasPrefix(q.Sql, prefix) {
							assert.Equal(t, timeout, options[i].GetAuthoritativeTimeout(), q.Sql)
						}
					}
				}
			}
			assert.True(t, slices.ContainsFunc(queries, func(q string) bool { return strings.HasPrefix(q, tc.nested) }), "no %q in %v", tc.nested, queries)
		})
	}
}

// TestCachedPlanUsesRequestHints checks that a request that finds its plan in
// the cache uses its own comment directives and SQL, not those of the request
// that built the plan. Requests that share a plan have the same directives
// today, so the test gives the cached plan other ones.
func TestCachedPlanUsesRequestHints(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
	sql := "select /*vt+ WORKLOAD_NAME=report PRIORITY=50 */ id from user where id = 1"

	_, err := executorExecSession(ctx, executor, session, sql, nil)
	require.NoError(t, err)
	var plan *engine.Plan
	require.Eventually(t, func() bool {
		executor.ForEachPlan(func(p *engine.Plan) bool {
			if strings.Contains(p.Original, "WORKLOAD_NAME=report") {
				plan = p
			}
			return true
		})
		return plan != nil
	}, 30*time.Second, 10*time.Millisecond)
	normalized := plan.Original
	plan.QueryHints = sqlparser.QueryHints{Workload: "other", Priority: "99"}
	plan.Original = "select /*vt+ WORKLOAD_NAME=other PRIORITY=99 */ id from `user` where id = :id"

	logChan := executor.queryLogger.Subscribe("Test")
	t.Cleanup(func() { executor.queryLogger.Unsubscribe(logChan) })
	sbc1.ClearOptions()
	_, err = executorExecSession(ctx, executor, session, sql, nil)
	require.NoError(t, err)

	options := sbc1.GetOptions()
	require.Len(t, options, 1)
	assert.Equal(t, "report", options[0].GetWorkloadName())
	assert.Equal(t, "50", options[0].GetPriority())
	logStats := testQueryLog(t, executor, logChan, "TestExecute", "SELECT", normalized, 1)
	assert.True(t, logStats.CachedPlan)
}

// TestPreparedStatementDirectives checks that the comment directives of a
// prepared statement apply to its execution, and that the session doesn't
// keep them. VTGate looks up the plan of a binary protocol prepared statement
// by the statement's text, and plans the prepared text again for each SQL
// EXECUTE.
func TestPreparedStatementDirectives(t *testing.T) {
	t.Run("binary protocol", func(t *testing.T) {
		executor, sbc1, _, _, ctx := createExecutorEnv(t)
		session := &vtgatepb.Session{TargetString: "@primary", Autocommit: true}
		sql := "select /*vt+ WORKLOAD_NAME=report PRIORITY=50 */ id from user where id = :v1"
		bv := map[string]*querypb.BindVariable{"v1": sqltypes.Int64BindVariable(1)}

		_, _, err := executorPrepare(ctx, executor, session, sql)
		require.NoError(t, err)
		options := sbc1.GetOptions()
		require.Len(t, options, 1)
		assert.Equal(t, "report", options[0].GetWorkloadName())
		assert.Equal(t, "50", options[0].GetPriority())
		require.Eventually(t, func() bool {
			cached := false
			executor.ForEachPlan(func(p *engine.Plan) bool {
				cached = cached || strings.Contains(p.Original, "WORKLOAD_NAME=report")
				return true
			})
			return cached
		}, 30*time.Second, 10*time.Millisecond)

		logChan := executor.queryLogger.Subscribe("Test")
		t.Cleanup(func() { executor.queryLogger.Unsubscribe(logChan) })
		sbc1.ClearOptions()
		_, err = executor.Execute(ctx, nil, "TestExecute", econtext.NewSafeSession(session), sql, bv, true)
		require.NoError(t, err)

		options = sbc1.GetOptions()
		require.Len(t, options, 1)
		assert.Equal(t, "report", options[0].GetWorkloadName())
		assert.Equal(t, "50", options[0].GetPriority())
		logStats := testQueryLog(t, executor, logChan, "TestExecute", "SELECT", sql, 1)
		assert.True(t, logStats.CachedPlan)
		assert.Nil(t, session.Options)
	})

	t.Run("SQL PREPARE and EXECUTE", func(t *testing.T) {
		executor, sbc1, _, _, ctx := createExecutorEnv(t)
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
		for _, sql := range []string{
			"prepare s1 from 'select /*vt+ WORKLOAD_NAME=a PRIORITY=10 QUERY_TIMEOUT_MS=1000 */ id from user where id = 1'",
			"prepare s2 from 'select /*vt+ WORKLOAD_NAME=b PRIORITY=20 CONSOLIDATOR=enabled */ id from user where id = 1'",
			"prepare s3 from 'select /*vt+ WORKLOAD_NAME=c */ id from user where id = ?'",
			"set @id = 1",
		} {
			_, err := executorExecSession(ctx, executor, session, sql, nil)
			require.NoError(t, err)
		}

		tests := []struct {
			sql          string
			stream       bool
			workloadName string
			priority     string
			consolidator querypb.ExecuteOptions_Consolidator
			timeout      int64
		}{
			{sql: "execute s1", workloadName: "a", priority: "10", timeout: 1000},
			{sql: "execute s2", workloadName: "b", priority: "20", consolidator: querypb.ExecuteOptions_CONSOLIDATOR_ENABLED},
			{sql: "execute s1", workloadName: "a", priority: "10", timeout: 1000},
			{sql: "execute s3 using @id", workloadName: "c"},
			{sql: "execute s2", stream: true, workloadName: "b", priority: "20", consolidator: querypb.ExecuteOptions_CONSOLIDATOR_ENABLED},
			{sql: "select id from user where id = 1"},
		}
		for _, tc := range tests {
			sbc1.ClearOptions()
			var err error
			if tc.stream {
				err = executor.StreamExecute(ctx, nil, "TestExecuteStream", session, tc.sql, nil, false, func(*sqltypes.Result) error { return nil })
			} else {
				_, err = executorExecSession(ctx, executor, session, tc.sql, nil)
			}
			require.NoError(t, err, tc.sql)

			options := sbc1.GetOptions()
			require.Len(t, options, 1, tc.sql)
			assert.Equal(t, tc.workloadName, options[0].GetWorkloadName(), tc.sql)
			assert.Equal(t, tc.priority, options[0].GetPriority(), tc.sql)
			assert.Equal(t, tc.consolidator, options[0].GetConsolidator(), tc.sql)
			assert.Equal(t, tc.timeout, options[0].GetAuthoritativeTimeout(), tc.sql)
		}
		assert.Nil(t, session.Options)
	})
}

func TestPassthroughDDL(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := &vtgatepb.Session{
		TargetString: "TestExecutor",
	}

	alterDDL := "/* leading */ alter table passthrough_ddl add column col bigint default 123 /* trailing */"
	_, err := executorExec(ctx, executor, session, alterDDL, nil)
	require.NoError(t, err)
	wantQueries := []*querypb.BoundQuery{{
		Sql:           alterDDL,
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	assert.Equalf(t, wantQueries, sbc1.Queries, "sbc1.Queries: %+v, want %+v\n", sbc1.Queries, wantQueries)
	assert.Equalf(t, wantQueries, sbc2.Queries, "sbc2.Queries: %+v, want %+v\n", sbc2.Queries, wantQueries)
	sbc1.Queries = nil
	sbc2.Queries = nil

	// Force the query to go to only one shard. Normalization doesn't make any difference.
	session.TargetString = "TestExecutor/40-60"

	_, err = executorExec(ctx, executor, session, alterDDL, nil)
	require.NoError(t, err)
	require.Nil(t, sbc1.Queries)
	assert.Equalf(t, wantQueries, sbc2.Queries, "sbc2.Queries: %+v, want %+v\n", sbc2.Queries, wantQueries)
	sbc2.Queries = nil

	// Use range query
	session.TargetString = "TestExecutor[-]"

	_, err = executorExec(ctx, executor, session, alterDDL, nil)
	require.NoError(t, err)
	assert.Equalf(t, wantQueries, sbc1.Queries, "sbc2.Queries: %+v, want %+v\n", sbc1.Queries, wantQueries)
	assert.Equalf(t, wantQueries, sbc2.Queries, "sbc2.Queries: %+v, want %+v\n", sbc2.Queries, wantQueries)
	sbc2.Queries = nil
}

func TestShowStatus(t *testing.T) {
	executor, sbc1, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := &vtgatepb.Session{
		TargetString: "TestExecutor",
	}

	// Legacy syntax (SLAVE) is supported
	sql1 := "show slave status"
	_, err := executorExec(ctx, executor, session, sql1, nil)
	require.NoError(t, err)

	wantQueries := []*querypb.BoundQuery{{
		Sql:           sql1,
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	assert.Equal(t, wantQueries, sbc1.Queries)

	// Modern syntax (REPLICA) is supported
	sql2 := "show replica status"
	_, err = executorExec(ctx, executor, session, sql2, nil)
	require.NoError(t, err)

	wantQueries = append(wantQueries, &querypb.BoundQuery{
		Sql:           sql2,
		BindVariables: map[string]*querypb.BindVariable{},
	})
	assert.Equal(t, wantQueries, sbc1.Queries)
}

func TestParseEmptyTargetSingleKeyspace(t *testing.T) {
	r, _, _, _, _ := createExecutorEnv(t)

	altVSchema := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			KsTestUnsharded: r.vschema.Keyspaces[KsTestUnsharded],
		},
	}
	r.vschema = altVSchema

	destKeyspace, destTabletType, _, _, _ := r.ParseDestinationTarget("")
	if destKeyspace != KsTestUnsharded || destTabletType != topodatapb.TabletType_PRIMARY {
		assert.Failf(t,
			"parseDestinationTarget mismatch",
			"parseDestinationTarget(%s): got (%v, %v), want (%v, %v)",
			"@primary",
			destKeyspace,
			destTabletType,
			KsTestUnsharded,
			topodatapb.TabletType_PRIMARY,
		)
	}
}

func TestParseEmptyTargetMultiKeyspace(t *testing.T) {
	r, _, _, _, _ := createExecutorEnv(t)

	altVSchema := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			KsTestUnsharded: r.vschema.Keyspaces[KsTestUnsharded],
			KsTestSharded:   r.vschema.Keyspaces[KsTestSharded],
		},
	}
	r.vschema = altVSchema

	destKeyspace, destTabletType, _, _, _ := r.ParseDestinationTarget("")
	if destKeyspace != "" || destTabletType != topodatapb.TabletType_PRIMARY {
		assert.Failf(t,
			"parseDestinationTarget mismatch",
			"parseDestinationTarget(%s): got (%v, %v), want (%v, %v)",
			"@primary",
			destKeyspace,
			destTabletType,
			"",
			topodatapb.TabletType_PRIMARY,
		)
	}
}

func TestParseTargetSingleKeyspace(t *testing.T) {
	r, _, _, _, _ := createExecutorEnv(t)

	altVSchema := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			KsTestUnsharded: r.vschema.Keyspaces[KsTestUnsharded],
		},
	}
	r.vschema = altVSchema

	destKeyspace, destTabletType, _, _, _ := r.ParseDestinationTarget("@replica")
	if destKeyspace != KsTestUnsharded || destTabletType != topodatapb.TabletType_REPLICA {
		assert.Failf(t,
			"parseDestinationTarget mismatch",
			"parseDestinationTarget(%s): got (%v, %v), want (%v, %v)",
			"@replica",
			destKeyspace,
			destTabletType,
			KsTestUnsharded,
			topodatapb.TabletType_REPLICA,
		)
	}
}

func TestDebugVSchema(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnv(t)

	resp := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/debug/vschema", nil)

	executor.ServeHTTP(resp, req)
	v := make(map[string]any)
	err := json.Unmarshal(resp.Body.Bytes(), &v)
	require.NoErrorf(t, err, "Unmarshal on %s failed: %v", resp.Body.String(), err)
	_, ok := v["routing_rules"]
	assert.True(t, ok, "routing rules missing: %v", resp.Body.String())
	_, ok = v["keyspaces"]
	assert.True(t, ok, "keyspaces missing: %v", resp.Body.String())
}

func TestExecutorMaxPayloadSizeExceeded(t *testing.T) {
	saveMax := maxPayloadSize
	saveWarn := warnPayloadSize
	maxPayloadSize = 10
	warnPayloadSize = 5
	defer func() {
		maxPayloadSize = saveMax
		warnPayloadSize = saveWarn
	}()

	executor, _, _, _, _ := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary"})
	warningCount := warnings.Counts()["WarnPayloadSizeExceeded"]
	testMaxPayloadSizeExceeded := []string{
		"select * from main1",
		"insert into main1(id) values (1), (2)",
		"update main1 set id=1",
		"delete from main1 where id=1",
	}
	for _, query := range testMaxPayloadSizeExceeded {
		_, err := executorExecSession(t.Context(), executor, session, query, nil)
		require.Error(t, err)
		require.EqualError(t, err, "query payload size above threshold")
	}
	assert.Equal(t, warningCount, warnings.Counts()["WarnPayloadSizeExceeded"], "warnings count")

	testMaxPayloadSizeOverride := []string{
		"select /*vt+ IGNORE_MAX_PAYLOAD_SIZE=1 */ * from main1",
		"insert /*vt+ IGNORE_MAX_PAYLOAD_SIZE=1 */ into main1(id) values (1), (2)",
		"update /*vt+ IGNORE_MAX_PAYLOAD_SIZE=1 */ main1 set id=1",
		"delete /*vt+ IGNORE_MAX_PAYLOAD_SIZE=1 */ from main1 where id=1",
	}
	for _, query := range testMaxPayloadSizeOverride {
		_, err := executorExecSession(t.Context(), executor, session, query, nil)
		require.NoError(t, err, "err should be nil")
	}
	assert.Equal(t, warningCount, warnings.Counts()["WarnPayloadSizeExceeded"], "warnings count")

	maxPayloadSize = 1000
	for _, query := range testMaxPayloadSizeExceeded {
		_, err := executorExecSession(t.Context(), executor, session, query, nil)
		require.NoError(t, err, "err should be nil")
	}
	assert.Equal(t, warningCount+4, warnings.Counts()["WarnPayloadSizeExceeded"], "warnings count")
}

func TestOlapSelectDatabase(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := &vtgatepb.Session{Autocommit: true}

	sql := `select database()`
	cbInvoked := false
	cb := func(r *sqltypes.Result) error {
		cbInvoked = true
		return nil
	}
	err := executor.StreamExecute(t.Context(), nil, "TestExecute", econtext.NewSafeSession(session), sql, nil, false, cb)
	require.NoError(t, err)
	assert.True(t, cbInvoked)
}

func TestExecutorClearsWarnings(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{
		Warnings: []*querypb.QueryWarning{{Code: 234, Message: "oh noes"}},
	})
	_, err := executorExecSession(t.Context(), executor, session, "select 42", nil)
	require.NoError(t, err)
	require.Empty(t, session.Warnings)
}

// TestServingKeyspaces tests that the dual queries are routed to the correct keyspaces from the list of serving keyspaces.
func TestServingKeyspaces(t *testing.T) {
	buffer.SetBufferingModeInTestingEnv(true)
	defer func() {
		buffer.SetBufferingModeInTestingEnv(false)
	}()

	executor, sbc1, _, sbclookup, ctx := createExecutorEnv(t)

	gw, ok := executor.resolver.resolver.GetGateway().(*TabletGateway)
	require.True(t, ok)
	hc := gw.hc.(*discovery.FakeHealthCheck)

	// We broadcast twice because we want to ensure the keyspace event watcher has processed all the healthcheck updates
	// from the first broadcast. Since we use a channel for broadcasting, it is blocking and hence the second call ensures
	// all the updates (specifically the last one) has been processed by the keyspace-event-watcher.
	hc.BroadcastAll()
	hc.BroadcastAll()

	sbc1.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("1", "int64"), "1"),
	})
	sbclookup.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("1", "int64"), "1"),
	})

	require.ElementsMatch(t, []string{"TestExecutor", "TestUnsharded"}, gw.GetServingKeyspaces())
	result, err := executorExec(ctx, executor, &vtgatepb.Session{}, "select 1 from dual", nil)
	require.NoError(t, err)
	require.Equal(t, `[[INT64(1)]]`, fmt.Sprintf("%v", result.Rows))

	for _, tablet := range hc.GetAllTablets() {
		if tablet.Keyspace == "TestExecutor" {
			hc.SetServing(tablet, false)
		}
	}
	// Two broadcast calls for the same reason as above.
	hc.BroadcastAll()
	hc.BroadcastAll()

	// Clear plan cache, to force re-planning of the query.
	executor.ClearPlans()
	require.ElementsMatch(t, []string{"TestUnsharded"}, gw.GetServingKeyspaces())
	result, err = executorExec(ctx, executor, &vtgatepb.Session{}, "select 1 from dual", nil)
	require.NoError(t, err)
	require.Equal(t, `[[INT64(1)]]`, fmt.Sprintf("%v", result.Rows))
}

func TestExecutorOther(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	type cnts struct {
		Sbc1Cnt      int64
		Sbc2Cnt      int64
		SbcLookupCnt int64
	}

	tcs := []struct {
		targetStr string

		hasNoKeyspaceErr       bool
		hasDestinationShardErr bool
		wantCnts               cnts
	}{
		{
			targetStr:        "",
			hasNoKeyspaceErr: true,
		},
		{
			targetStr:              "TestExecutor[-]",
			hasDestinationShardErr: true,
		},
		{
			targetStr: KsTestUnsharded,
			wantCnts: cnts{
				Sbc1Cnt:      0,
				Sbc2Cnt:      0,
				SbcLookupCnt: 1,
			},
		},
		{
			targetStr: "TestExecutor",
			wantCnts: cnts{
				Sbc1Cnt:      1,
				Sbc2Cnt:      0,
				SbcLookupCnt: 0,
			},
		},
		{
			targetStr: "TestExecutor/-20",
			wantCnts: cnts{
				Sbc1Cnt:      1,
				Sbc2Cnt:      0,
				SbcLookupCnt: 0,
			},
		},
		{
			targetStr: "TestExecutor[00]",
			wantCnts: cnts{
				Sbc1Cnt:      1,
				Sbc2Cnt:      0,
				SbcLookupCnt: 0,
			},
		},
	}

	stmts := []string{
		"repair table t1",
		"optimize table t1",
		"do 1",
	}

	for _, stmt := range stmts {
		for _, tc := range tcs {
			t.Run(fmt.Sprintf("%s-%s", stmt, tc.targetStr), func(t *testing.T) {
				sbc1.ExecCount.Store(0)
				sbc2.ExecCount.Store(0)
				sbclookup.ExecCount.Store(0)

				_, err := executorExec(ctx, executor, &vtgatepb.Session{TargetString: tc.targetStr}, stmt, nil)
				if tc.hasNoKeyspaceErr {
					require.Error(t, err, econtext.ErrNoKeyspace.Error())
				} else if tc.hasDestinationShardErr {
					require.Errorf(t, err, "ShardDestination can only be a single shard for statement: %s", stmt)
				} else {
					require.NoError(t, err)
				}

				utils.MustMatch(t, tc.wantCnts, cnts{
					Sbc1Cnt:      sbc1.ExecCount.Load(),
					Sbc2Cnt:      sbc2.ExecCount.Load(),
					SbcLookupCnt: sbclookup.ExecCount.Load(),
				})
			})
		}
	}
}

func TestExecutorAnalyze(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, _ := createExecutorEnv(t)

	type cnts struct {
		Sbc1Cnt      int64
		Sbc2Cnt      int64
		SbcLookupCnt int64
	}

	tcs := []struct {
		targetStr string

		wantCnts cnts
	}{{
		targetStr: "TestExecutor[-]",
		wantCnts:  cnts{Sbc1Cnt: 1, Sbc2Cnt: 1},
	}, {
		targetStr: KsTestUnsharded,
		wantCnts:  cnts{SbcLookupCnt: 1},
	}, {
		targetStr: "TestExecutor",
		wantCnts:  cnts{Sbc1Cnt: 1, Sbc2Cnt: 1},
	}, {
		targetStr: "TestExecutor/-20",
		wantCnts:  cnts{Sbc1Cnt: 1},
	}, {
		targetStr: "TestExecutor[00]",
		wantCnts:  cnts{Sbc1Cnt: 1},
	}}

	stmt := "analyze table t1"
	for _, tc := range tcs {
		t.Run(tc.targetStr, func(t *testing.T) {
			sbc1.ExecCount.Store(0)
			sbc2.ExecCount.Store(0)
			sbclookup.ExecCount.Store(0)

			_, err := executorExec(t.Context(), executor, &vtgatepb.Session{TargetString: tc.targetStr}, stmt, nil)
			require.NoError(t, err)

			utils.MustMatch(t, tc.wantCnts, cnts{
				Sbc1Cnt:      sbc1.ExecCount.Load(),
				Sbc2Cnt:      sbc2.ExecCount.Load(),
				SbcLookupCnt: sbclookup.ExecCount.Load(),
			}, "count did not match")
		})
	}
}

func TestExecutorExplainStmt(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

	type cnts struct {
		Sbc1Cnt      int64
		Sbc2Cnt      int64
		SbcLookupCnt int64
	}

	tcs := []struct {
		targetStr string

		wantCnts cnts
	}{
		{
			targetStr: "",
			wantCnts:  cnts{Sbc1Cnt: 1},
		},
		{
			targetStr: "TestExecutor[-]",
			wantCnts:  cnts{Sbc1Cnt: 1, Sbc2Cnt: 1},
		},
		{
			targetStr: KsTestUnsharded,
			wantCnts:  cnts{SbcLookupCnt: 1},
		},
		{
			targetStr: "TestExecutor",
			wantCnts:  cnts{Sbc1Cnt: 1},
		},
		{
			targetStr: "TestExecutor/-20",
			wantCnts:  cnts{Sbc1Cnt: 1},
		},
		{
			targetStr: "TestExecutor[00]",
			wantCnts:  cnts{Sbc1Cnt: 1},
		},
	}

	stmts := []string{
		"describe select * from t1",
		"explain select * from t1",
	}

	for _, stmt := range stmts {
		for _, tc := range tcs {
			t.Run(fmt.Sprintf("%s-%s", stmt, tc.targetStr), func(t *testing.T) {
				sbc1.ExecCount.Store(0)
				sbc2.ExecCount.Store(0)
				sbclookup.ExecCount.Store(0)

				_, err := executorExec(ctx, executor, &vtgatepb.Session{TargetString: tc.targetStr}, stmt, nil)
				require.NoError(t, err)

				utils.MustMatch(t, tc.wantCnts, cnts{
					Sbc1Cnt:      sbc1.ExecCount.Load(),
					Sbc2Cnt:      sbc2.ExecCount.Load(),
					SbcLookupCnt: sbclookup.ExecCount.Load(),
				})
			})
		}
	}
}

func TestExecutorVExplain(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	logChan := executor.queryLogger.Subscribe("Test")
	defer executor.queryLogger.Unsubscribe(logChan)

	bindVars := map[string]*querypb.BindVariable{}
	session := &vtgatepb.Session{
		TargetString: "@primary",
	}
	result, err := executorExec(ctx, executor, session, "vexplain plan select * from user", bindVars)
	require.NoError(t, err)

	require.Equal(t,
		`[[VARCHAR("{\n\t\"OperatorType\": \"Route\",\n\t\"Variant\": \"Scatter\",\n\t\"Keyspace\": {\n\t\t\"Name\": \"TestExecutor\",\n\t\t\"Sharded\": true\n\t},\n\t\"FieldQuery\": \"select * from `+"`user`"+` where 1 != 1\",\n\t\"Query\": \"select * from `+"`user`"+`\"\n}")]]`,
		fmt.Sprintf("%v", result.Rows))

	result, err = executorExec(ctx, executor, session, "vexplain plan select 42", bindVars)
	require.NoError(t, err)
	expected := `[[VARCHAR("{\n\t\"OperatorType\": \"Projection\",\n\t\"Expressions\": [\n\t\t\":vtg1 as :vtg1 /* INT64 */\"\n\t],\n\t\"Inputs\": [\n\t\t{\n\t\t\t\"OperatorType\": \"SingleRow\"\n\t\t}\n\t]\n}")]]`
	require.Equal(t, expected, fmt.Sprintf("%v", result.Rows))
}

func TestExecutorOtherAdmin(t *testing.T) {
	executor, sbc1, sbc2, sbclookup, _ := createExecutorEnv(t)

	type cnts struct {
		Sbc1Cnt      int64
		Sbc2Cnt      int64
		SbcLookupCnt int64
	}

	tcs := []struct {
		targetStr string

		hasNoKeyspaceErr       bool
		hasDestinationShardErr bool
		wantCnts               cnts
	}{
		{
			targetStr:        "",
			hasNoKeyspaceErr: true,
		},
		{
			targetStr:              "TestExecutor[-]",
			hasDestinationShardErr: true,
		},
		{
			targetStr: KsTestUnsharded,
			wantCnts: cnts{
				Sbc1Cnt:      0,
				Sbc2Cnt:      0,
				SbcLookupCnt: 1,
			},
		},
		{
			targetStr: "TestExecutor",
			wantCnts: cnts{
				Sbc1Cnt:      1,
				Sbc2Cnt:      0,
				SbcLookupCnt: 0,
			},
		},
	}

	stmts := []string{
		"repair table t1",
		"optimize table t1",
	}

	for _, stmt := range stmts {
		for _, tc := range tcs {
			sbc1.ExecCount.Store(0)
			sbc2.ExecCount.Store(0)
			sbclookup.ExecCount.Store(0)

			_, err := executorExec(t.Context(), executor, &vtgatepb.Session{TargetString: tc.targetStr}, stmt, nil)
			if tc.hasNoKeyspaceErr {
				require.Error(t, err, econtext.ErrNoKeyspace.Error())
			} else if tc.hasDestinationShardErr {
				require.Errorf(t, err, "ShardDestination can only be a single shard for statement: %s, got: DestinationExactKeyRange(-)", stmt)
			} else {
				require.NoError(t, err)
			}

			diff := cmp.Diff(tc.wantCnts, cnts{
				Sbc1Cnt:      sbc1.ExecCount.Load(),
				Sbc2Cnt:      sbc2.ExecCount.Load(),
				SbcLookupCnt: sbclookup.ExecCount.Load(),
			})
			assert.Emptyf(t, diff, "stmt: %s\ntc: %+v\n-want,+got:\n%s", stmt, tc, diff)
		}
	}
}

// TestExecutorRewritesDoubleSlashComments checks that a statement that vtgate
// forwards as written reaches the tablet with each "//" comment rewritten to
// "#/", so that MySQL skips the text that Vitess skipped.
func TestExecutorRewritesDoubleSlashComments(t *testing.T) {
	executor, _, _, sbclookup, _ := createExecutorEnv(t)

	_, err := executorExec(t.Context(), executor, &vtgatepb.Session{TargetString: KsTestUnsharded}, "repair table t1 //*x*/ , t2\n", nil)
	require.NoError(t, err)
	queries := sbclookup.GetQueries()
	require.Len(t, queries, 1)
	assert.Equal(t, "repair table t1 #/*x*/ , t2", queries[0].Sql)
}

// doubleSlashWarnings returns the warnings in the session that report a
// deprecated // comment.
func doubleSlashWarnings(session *vtgatepb.Session) []*querypb.QueryWarning {
	var found []*querypb.QueryWarning
	for _, w := range session.Warnings {
		if w.Code == uint32(sqlerror.ERWarnDeprecatedSyntax) {
			found = append(found, w)
		}
	}
	return found
}

// TestExecutorCountsDoubleSlashComments checks that each executed statement
// that uses a // comment is counted and warned about once, and that preparing
// a statement is not.
func TestExecutorCountsDoubleSlashComments(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnv(t)
	ctx := t.Context()
	before := warnings.Counts()["DoubleSlashComment"]

	t.Run("execute", func(t *testing.T) {
		session := &vtgatepb.Session{TargetString: KsTestUnsharded}
		_, err := executorExec(ctx, executor, session, "select id from music_user_map where id = 1 // x", nil)
		require.NoError(t, err)
		assert.Equal(t, before+1, warnings.Counts()["DoubleSlashComment"])
		require.Len(t, doubleSlashWarnings(session), 1)
		assert.Equal(t, "'// comment' is deprecated and will be removed in a future release. Please use '-- ', '#' or '/* */' instead", doubleSlashWarnings(session)[0].Message)

		// The next statement clears the warning.
		_, err = executorExec(ctx, executor, session, "select id from music_user_map where id = 1 -- x", nil)
		require.NoError(t, err)
		assert.Equal(t, before+1, warnings.Counts()["DoubleSlashComment"])
		assert.Empty(t, doubleSlashWarnings(session))
	})

	t.Run("show warnings", func(t *testing.T) {
		session := &vtgatepb.Session{TargetString: KsTestUnsharded}
		_, err := executorExec(ctx, executor, session, "select id from music_user_map where id = 1 // x", nil)
		require.NoError(t, err)
		qr, err := executorExec(ctx, executor, session, "show warnings", nil)
		require.NoError(t, err)
		require.Len(t, qr.Rows, 1)
		assert.Contains(t, qr.Rows[0][2].ToString(), "'// comment' is deprecated")

		// A SHOW that has the comment neither counts nor adds a warning.
		session = &vtgatepb.Session{TargetString: KsTestUnsharded}
		before := warnings.Counts()["DoubleSlashComment"]
		_, err = executorExec(ctx, executor, session, "show warnings // x", nil)
		require.NoError(t, err)
		assert.Empty(t, doubleSlashWarnings(session))
		assert.Equal(t, before+1, warnings.Counts()["DoubleSlashComment"])
	})

	t.Run("binary protocol prepare", func(t *testing.T) {
		session := &vtgatepb.Session{TargetString: KsTestUnsharded}
		before := warnings.Counts()["DoubleSlashComment"]
		sql := "select id from music_user_map where id = :v1 // x"
		bv := map[string]*querypb.BindVariable{"v1": sqltypes.Int64BindVariable(1)}

		_, _, err := executorPrepare(ctx, executor, session, sql)
		require.NoError(t, err)
		assert.Equal(t, before, warnings.Counts()["DoubleSlashComment"])
		assert.Empty(t, doubleSlashWarnings(session))

		_, err = executor.Execute(ctx, nil, "TestExecute", econtext.NewSafeSession(session), sql, bv, true)
		require.NoError(t, err)
		assert.Equal(t, before+1, warnings.Counts()["DoubleSlashComment"])
		assert.Len(t, doubleSlashWarnings(session), 1)

		_, err = executor.Execute(ctx, nil, "TestExecute", econtext.NewSafeSession(session), sql, bv, true)
		require.NoError(t, err)
		assert.Equal(t, before+2, warnings.Counts()["DoubleSlashComment"])
	})

	t.Run("SQL prepare", func(t *testing.T) {
		session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded})
		before := warnings.Counts()["DoubleSlashComment"]

		// The session keeps the rewritten text, so PREPARE is where the
		// comment is counted and warned about.
		_, err := executorExecSession(ctx, executor, session, "prepare p from 'select id from music_user_map where id = ? // x'", nil)
		require.NoError(t, err)
		assert.Equal(t, before+1, warnings.Counts()["DoubleSlashComment"])
		assert.Len(t, doubleSlashWarnings(session.Session), 1)

		_, err = executorExecSession(ctx, executor, session, "set @id = 1", nil)
		require.NoError(t, err)
		_, err = executorExecSession(ctx, executor, session, "execute p using @id", nil)
		require.NoError(t, err)
		assert.Equal(t, before+1, warnings.Counts()["DoubleSlashComment"])
		assert.Empty(t, doubleSlashWarnings(session.Session))
	})
}

// TestExecutorCountsDoubleSlashCommentsOnceOnRetry checks that a statement
// that VTGate retries after a denied-tables error is counted once, and that
// the client gets one warning.
func TestExecutorCountsDoubleSlashCommentsOnceOnRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		executor, sbc1, _, _, ctx := createExecutorEnv(t)
		sbc1.EphemeralShardErr = errors.New("enforce denied tables")

		oldTimeout := vschemaWaitTimeout
		vschemaWaitTimeout = 500 * time.Millisecond
		t.Cleanup(func() { vschemaWaitTimeout = oldTimeout })

		before := warnings.Counts()["DoubleSlashComment"]
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
		_, err := executorExecSession(ctx, executor, session, "select * from user // x", nil)
		require.NoError(t, err)
		assert.Equal(t, before+1, warnings.Counts()["DoubleSlashComment"])
		assert.Len(t, doubleSlashWarnings(session.Session), 1)
	})
}

func TestExecutorSavepointInTx(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnv(t)

	logChan := executor.queryLogger.Subscribe("TestExecutorSavepoint")
	defer executor.queryLogger.Unsubscribe(logChan)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: false, TargetString: "@primary"})
	_, err := exec(executor, session, "savepoint a")
	require.NoError(t, err)
	_, err = exec(executor, session, "rollback to a")
	require.NoError(t, err)
	_, err = exec(executor, session, "release savepoint a")
	require.NoError(t, err)
	_, err = exec(executor, session, "select id from user where id = 1")
	require.NoError(t, err)
	_, err = exec(executor, session, "savepoint b")
	require.NoError(t, err)
	_, err = exec(executor, session, "rollback to b")
	require.NoError(t, err)
	_, err = exec(executor, session, "release savepoint b")
	require.NoError(t, err)
	_, err = exec(executor, session, "select id from user where id = 3")
	require.NoError(t, err)
	_, err = exec(executor, session, "rollback")
	require.NoError(t, err)
	sbc1WantQueries := []*querypb.BoundQuery{{
		Sql:           "savepoint a",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "rollback to a",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "release savepoint a",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "select id from `user` where id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "savepoint b",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "rollback to b",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "release savepoint b",
		BindVariables: map[string]*querypb.BindVariable{},
	}}

	sbc2WantQueries := []*querypb.BoundQuery{{
		Sql:           "savepoint a",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "rollback to a",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "release savepoint a",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "savepoint b",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "rollback to b",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "release savepoint b",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql:           "select id from `user` where id = 3",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, sbc1WantQueries, sbc1.Queries, "")
	utils.MustMatch(t, sbc2WantQueries, sbc2.Queries, "")
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT", "savepoint a", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT_ROLLBACK", "rollback to a", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "RELEASE", "release savepoint a", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from `user` where id = 1", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT", "savepoint b", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT_ROLLBACK", "rollback to b", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "RELEASE", "release savepoint b", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from `user` where id = 3", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "ROLLBACK", "rollback", 2)
}

func TestExecutorSavepointInTxWithReservedConn(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnv(t)

	logChan := executor.queryLogger.Subscribe("TestExecutorSavepoint")
	defer executor.queryLogger.Unsubscribe(logChan)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, TargetString: "TestExecutor", EnableSystemSettings: true})
	sbc1.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("orig|new", "varchar|varchar"), "a|"),
	})
	queries := []string{
		"set sql_mode = ''",
		"begin",
		"savepoint a",
		"select id from user where id = 1",
		"savepoint b",
		"release savepoint a",
		"select id from user where id = 3",
		"commit",
	}

	for _, query := range queries {
		_, err := exec(executor, session, query)
		require.NoError(t, err)
	}

	emptyBV := map[string]*querypb.BindVariable{}

	sbc1WantQueries := []*querypb.BoundQuery{
		{Sql: "select @@sql_mode orig, '' new", BindVariables: emptyBV},
		{Sql: "savepoint a", BindVariables: emptyBV},
		{Sql: "select /*+ SET_VAR(sql_mode = ' ') */ id from `user` where id = 1", BindVariables: emptyBV},
		{Sql: "savepoint b", BindVariables: emptyBV},
		{Sql: "release savepoint a", BindVariables: emptyBV},
	}

	sbc2WantQueries := []*querypb.BoundQuery{
		{Sql: "savepoint a", BindVariables: emptyBV},
		{Sql: "savepoint b", BindVariables: emptyBV},
		{Sql: "release savepoint a", BindVariables: emptyBV},
		{Sql: "select /*+ SET_VAR(sql_mode = ' ') */ id from `user` where id = 3", BindVariables: emptyBV},
	}

	utils.MustMatch(t, sbc1WantQueries, sbc1.Queries, "")
	utils.MustMatch(t, sbc2WantQueries, sbc2.Queries, "")
	testQueryLog(t, executor, logChan, "TestExecute", "SET", "set @@sql_mode = ''", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "BEGIN", "begin", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT", "savepoint a", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select /*+ SET_VAR(sql_mode = ' ') */ id from `user` where id = 1", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT", "savepoint b", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "RELEASE", "release savepoint a", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select /*+ SET_VAR(sql_mode = ' ') */ id from `user` where id = 3", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "COMMIT", "commit", 2)
}

// TestExecutorSavepointSendsParsedStatement checks that savepoint statements
// reach the tablets as VTGate parsed them, both when stored and replayed after
// a shard's BEGIN and when sent to an open shard transaction. A comment that
// MySQL lexes differently, such as a versioned comment for a version between
// the parser's and the server's, must not reach MySQL.
//
// The transaction reaches a second shard last, so that shard replays the
// savepoints that VTGate stored both before and after it sent them to the
// first shard.
func TestExecutorSavepointSendsParsedStatement(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: false, TargetString: "@primary"})
	for _, query := range []string{
		"savepoint /*!99999 select 1 */ a",
		"select id from user where id = 1",
		"savepoint /*!99999 select 1 */ b",
		"rollback work to savepoint /*!99999 select 1 */ b",
		"release savepoint /*!99999 select 1 */ a",
		"select id from user where id = 3",
	} {
		_, err := exec(executor, session, query)
		require.NoError(t, err, query)
	}

	assert.Equal(t, []string{
		"savepoint a",
		"select id from `user` where id = 1",
		"savepoint b",
		"rollback to b",
		"release savepoint a",
	}, sbc1.StringQueries())
	assert.Equal(t, []string{
		"savepoint a",
		"savepoint b",
		"rollback to b",
		"release savepoint a",
		"select id from `user` where id = 3",
	}, sbc2.StringQueries())
}

// TestExecutorSavepointKeepsNameBytes checks that VTGate sends savepoint names
// that hold latin1 bytes as the client wrote them, both on an open transaction
// and when it replays a stored savepoint, so that two names stay different.
func TestExecutorSavepointKeepsNameBytes(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: false, TargetString: "@primary"})
	for _, query := range []string{
		"savepoint `a\xe9`",
		"select id from user where id = 1",
		"savepoint `a\xf1`",
		"rollback to `a\xe9`",
		"select id from user where id = 3",
	} {
		_, err := exec(executor, session, query)
		require.NoError(t, err, "%q", query)
	}

	assert.Equal(t, []string{
		"savepoint `a\xe9`",
		"select id from `user` where id = 1",
		"savepoint `a\xf1`",
		"rollback to `a\xe9`",
	}, sbc1.StringQueries())
	assert.Equal(t, []string{
		"savepoint `a\xe9`",
		"savepoint `a\xf1`",
		"rollback to `a\xe9`",
		"select id from `user` where id = 3",
	}, sbc2.StringQueries())
}

func TestExecutorSavepointWithoutTx(t *testing.T) {
	executor, sbc1, sbc2, _, _ := createExecutorEnv(t)

	logChan := executor.queryLogger.Subscribe("TestExecutorSavepoint")
	defer executor.queryLogger.Unsubscribe(logChan)

	session := econtext.NewSafeSession(&vtgatepb.Session{Autocommit: true, TargetString: "@primary", InTransaction: false})
	_, err := exec(executor, session, "savepoint a")
	require.NoError(t, err)
	_, err = exec(executor, session, "rollback to a")
	require.Error(t, err)
	_, err = exec(executor, session, "release savepoint a")
	require.Error(t, err)
	_, err = exec(executor, session, "select id from user where id = 1")
	require.NoError(t, err)
	_, err = exec(executor, session, "savepoint b")
	require.NoError(t, err)
	_, err = exec(executor, session, "rollback to b")
	require.Error(t, err)
	_, err = exec(executor, session, "release savepoint b")
	require.Error(t, err)
	_, err = exec(executor, session, "select id from user where id = 3")
	require.NoError(t, err)
	sbc1WantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from `user` where id = 1",
		BindVariables: map[string]*querypb.BindVariable{},
	}}

	sbc2WantQueries := []*querypb.BoundQuery{{
		Sql:           "select id from `user` where id = 3",
		BindVariables: map[string]*querypb.BindVariable{},
	}}
	utils.MustMatch(t, sbc1WantQueries, sbc1.Queries, "")
	utils.MustMatch(t, sbc2WantQueries, sbc2.Queries, "")
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT", "savepoint a", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT_ROLLBACK", "rollback to a", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "RELEASE", "release savepoint a", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from `user` where id = 1", 1)
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT", "savepoint b", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "SAVEPOINT_ROLLBACK", "rollback to b", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "RELEASE", "release savepoint b", 0)
	testQueryLog(t, executor, logChan, "TestExecute", "SELECT", "select id from `user` where id = 3", 1)
}

func TestExecutorCallProc(t *testing.T) {
	executor, sbc1, sbc2, sbcUnsharded, _ := createExecutorEnv(t)

	type cnts struct {
		Sbc1Cnt      int64
		Sbc2Cnt      int64
		SbcUnsharded int64
	}

	tcs := []struct {
		name, targetStr string

		hasNoKeyspaceErr bool
		unshardedOnlyErr bool
		wantCnts         cnts
	}{{
		name:             "simple call with no keyspace set",
		targetStr:        "",
		hasNoKeyspaceErr: true,
	}, {
		name:      "keyrange targeted keyspace",
		targetStr: "TestExecutor[-]",
		wantCnts: cnts{
			Sbc1Cnt:      1,
			Sbc2Cnt:      1,
			SbcUnsharded: 0,
		},
	}, {
		name:      "unsharded call proc",
		targetStr: KsTestUnsharded,
		wantCnts: cnts{
			Sbc1Cnt:      0,
			Sbc2Cnt:      0,
			SbcUnsharded: 1,
		},
	}, {
		name:             "should fail with sharded call proc",
		targetStr:        "TestExecutor",
		unshardedOnlyErr: true,
	}}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			sbc1.ExecCount.Store(0)
			sbc2.ExecCount.Store(0)
			sbcUnsharded.ExecCount.Store(0)

			_, err := executorExec(t.Context(), executor, &vtgatepb.Session{TargetString: tc.targetStr}, "CALL proc()", nil)
			if tc.hasNoKeyspaceErr {
				require.EqualError(t, err, econtext.ErrNoKeyspace.Error())
			} else if tc.unshardedOnlyErr {
				require.EqualError(t, err, "CALL is not supported for sharded keyspace")
			} else {
				require.NoError(t, err)
			}

			utils.MustMatch(t, tc.wantCnts, cnts{
				Sbc1Cnt:      sbc1.ExecCount.Load(),
				Sbc2Cnt:      sbc2.ExecCount.Load(),
				SbcUnsharded: sbcUnsharded.ExecCount.Load(),
			}, "count did not match")
		})
	}
}

func TestExecutorTempTable(t *testing.T) {
	executor, _, _, sbcUnsharded, ctx := createExecutorEnv(t)

	initialWarningsCount := warnings.Counts()["WarnUnshardedOnly"]
	executor.vConfig.WarnShardedOnly = true
	creatQuery := "create temporary table temp_t(id bigint primary key)"
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded})
	_, err := executorExecSession(ctx, executor, session, creatQuery, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 1, sbcUnsharded.ExecCount.Load())
	assert.NotEmpty(t, session.Warnings)
	assert.Equal(t, initialWarningsCount+1, warnings.Counts()["WarnUnshardedOnly"], "warnings count")

	before := executor.plans.Len()

	_, err = executorExecSession(ctx, executor, session, "select * from temp_t", nil)
	require.NoError(t, err)

	assert.Equal(t, before, executor.plans.Len())
}

func TestExecutorShowVitessMigrations(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)

	showQuery := "show vitess_migrations"
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})
	_, err := executorExecSession(ctx, executor, session, showQuery, nil)
	require.NoError(t, err)
	assert.Contains(t, sbc1.StringQueries(), "show vitess_migrations")
	assert.Contains(t, sbc2.StringQueries(), "show vitess_migrations")
}

func TestExecutorDescHash(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "TestExecutor"})

	_, err := executorExecSession(ctx, executor, session, "desc hash_index", nil)
	require.EqualError(t, err, "VT05004: table 'hash_index' does not exist")

	_, err = executorExecSession(ctx, executor, session, "desc music", nil)
	require.NoError(t, err)
}

func TestExecutorVExplainQueries(t *testing.T) {
	executor, _, _, sbclookup, ctx := createExecutorEnv(t)

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	sbclookup.SetResults([]*sqltypes.Result{
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("name|user_id", "varchar|int64"), "apa|1", "apa|2"),
	})
	qr, err := executorExecSession(ctx, executor, session, "vexplain queries select * from user where name = 'apa'", nil)
	require.NoError(t, err)
	txt := fmt.Sprintf("%v\n", qr.Rows)
	lookupQuery := "select `name`, user_id from name_user_map where `name` in"
	require.Contains(t, txt, lookupQuery)

	// Test the streaming side as well
	var results []sqltypes.Row
	session = econtext.NewAutocommitSession(&vtgatepb.Session{})
	err = executor.StreamExecute(ctx, nil, "TestExecutorVExplainQueries", session, "vexplain queries select * from user where name = 'apa'", nil, false, func(result *sqltypes.Result) error {
		results = append(results, result.Rows...)
		return nil
	})
	require.NoError(t, err)
	txt = fmt.Sprintf("%v\n", results)
	require.Contains(t, txt, lookupQuery)
}

func TestExecutorStartTxnStmt(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)

	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	tcases := []struct {
		beginSQL        string
		expTxAccessMode []querypb.ExecuteOptions_TransactionAccessMode
	}{{
		beginSQL: "begin",
	}, {
		beginSQL: "start transaction",
	}, {
		beginSQL:        "start transaction with consistent snapshot",
		expTxAccessMode: []querypb.ExecuteOptions_TransactionAccessMode{querypb.ExecuteOptions_CONSISTENT_SNAPSHOT},
	}, {
		beginSQL:        "start transaction read only",
		expTxAccessMode: []querypb.ExecuteOptions_TransactionAccessMode{querypb.ExecuteOptions_READ_ONLY},
	}, {
		beginSQL:        "start transaction read write",
		expTxAccessMode: []querypb.ExecuteOptions_TransactionAccessMode{querypb.ExecuteOptions_READ_WRITE},
	}, {
		beginSQL:        "start transaction with consistent snapshot, read only",
		expTxAccessMode: []querypb.ExecuteOptions_TransactionAccessMode{querypb.ExecuteOptions_CONSISTENT_SNAPSHOT, querypb.ExecuteOptions_READ_ONLY},
	}, {
		beginSQL:        "start transaction with consistent snapshot, read write",
		expTxAccessMode: []querypb.ExecuteOptions_TransactionAccessMode{querypb.ExecuteOptions_CONSISTENT_SNAPSHOT, querypb.ExecuteOptions_READ_WRITE},
	}, {
		beginSQL:        "start transaction read only, with consistent snapshot",
		expTxAccessMode: []querypb.ExecuteOptions_TransactionAccessMode{querypb.ExecuteOptions_READ_ONLY, querypb.ExecuteOptions_CONSISTENT_SNAPSHOT},
	}}

	for _, tcase := range tcases {
		t.Run(tcase.beginSQL, func(t *testing.T) {
			_, err := executorExecSession(ctx, executor, session, tcase.beginSQL, nil)
			require.NoError(t, err)

			assert.Equal(t, tcase.expTxAccessMode, session.GetOrCreateOptions().TransactionAccessMode)

			_, err = executorExecSession(ctx, executor, session, "rollback", nil)
			require.NoError(t, err)
		})
	}
}

func TestExecutorPrepareExecute(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())
	session := econtext.NewAutocommitSession(&vtgatepb.Session{})

	t.Run("prepare statement", func(t *testing.T) {
		_, err := executorExecSession(t.Context(), executor, session, "prepare prep_user from 'select * from user where id = ?'", nil)
		require.NoError(t, err)

		prepData := session.PrepareStatement["prep_user"]
		require.NotNil(t, prepData)
		assert.Equal(t, "select * from user where id = ?", prepData.PrepareStatement)
		assert.EqualValues(t, 1, prepData.ParamsCount)
	})

	t.Run("prepare statement using user defined variable", func(t *testing.T) {
		_, err := executorExecSession(t.Context(), executor, session, "set @udv_query = 'select * from user where id in (?,?,?)'", nil)
		require.NoError(t, err)
		_, err = executorExecSession(t.Context(), executor, session, "prepare prep_user2 from @udv_query", nil)
		require.NoError(t, err)

		prepData := session.PrepareStatement["prep_user2"]
		require.NotNil(t, prepData)
		assert.Equal(t, "select * from user where id in (?,?,?)", prepData.PrepareStatement)
		assert.EqualValues(t, 3, prepData.ParamsCount)
	})

	t.Run("syntax error on prepared query", func(t *testing.T) {
		_, err := executorExecSession(t.Context(), executor, session, "prepare prep_user2 from 'select'", nil)
		require.Error(t, err)

		// prepared statement is cleared from the session.
		require.Nil(t, session.PrepareStatement["prep_user2"])
	})

	t.Run("user defined variable does not exists on prepared query", func(t *testing.T) {
		_, err := executorExecSession(t.Context(), executor, session, "prepare prep_user from @foo", nil)
		require.Error(t, err)

		// prepared statement is cleared from the session.
		require.Nil(t, session.PrepareStatement["prep_user"])
	})

	t.Run("empty prepared query", func(t *testing.T) {
		_, err := executorExecSession(t.Context(), executor, session, "prepare prep_user from ''", nil)
		require.Error(t, err)
	})

	t.Run("execute prepared statement", func(t *testing.T) {
		_, err := executorExecSession(t.Context(), executor, session, "prepare prep_exec from 'select * from user where id = ?'", nil)
		require.NoError(t, err)
		_, err = executorExecSession(t.Context(), executor, session, "set @exec_id = 1", nil)
		require.NoError(t, err)
		_, err = executorExecSession(t.Context(), executor, session, "execute prep_exec using @exec_id", nil)
		require.NoError(t, err)
	})

	t.Run("deallocate prepared statement", func(t *testing.T) {
		_, err := executorExecSession(t.Context(), executor, session, "prepare prep_dealloc from 'select 1'", nil)
		require.NoError(t, err)
		require.NotNil(t, session.PrepareStatement["prep_dealloc"])

		_, err = executorExecSession(t.Context(), executor, session, "deallocate prepare prep_dealloc", nil)
		require.NoError(t, err)
		require.Nil(t, session.PrepareStatement["prep_dealloc"])
	})

	t.Run("deallocate unknown prepared statement", func(t *testing.T) {
		_, err := executorExecSession(t.Context(), executor, session, "deallocate prepare prep_unknown", nil)
		require.ErrorContains(t, err, "Unknown prepared statement handler (prep_unknown) given to DEALLOCATE PREPARE")
	})
}

// TestExecutorSettingsInTwoPC tests that settings are supported for multi-shard atomic commit.
func TestExecutorSettingsInTwoPC(t *testing.T) {
	executor, sbc1, sbc2, _, ctx := createExecutorEnv(t)
	tcases := []struct {
		sqls            []string
		testRes         []*sqltypes.Result
		expectedQueries [][]string
	}{
		{
			sqls: []string{
				`set time_zone = "+08:00"`,
				`insert into user_extra(user_id) values (1)`,
				`insert into user_extra(user_id) values (2)`,
				`insert into user_extra(user_id) values (3)`,
			},
			testRes: []*sqltypes.Result{
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("id", "varchar"),
					"+08:00"),
			},
			expectedQueries: [][]string{
				{
					"select '+08:00' from dual where @@time_zone != '+08:00'",
					"set time_zone = '+08:00'",
					"set time_zone = '+08:00'",
					"insert into user_extra(user_id) values (1)",
					"insert into user_extra(user_id) values (2)",
				},
				{
					"set time_zone = '+08:00'",
					"insert into user_extra(user_id) values (3)",
				},
			},
		},
	}

	for _, tcase := range tcases {
		t.Run(fmt.Sprintf("%v", tcase.sqls), func(t *testing.T) {
			sbc1.SetResults(tcase.testRes)
			sbc2.SetResults(tcase.testRes)

			// create a new session
			session := econtext.NewSafeSession(&vtgatepb.Session{
				TargetString:         KsTestSharded,
				TransactionMode:      vtgatepb.TransactionMode_TWOPC,
				EnableSystemSettings: true,
			})

			// start transaction
			_, err := executorExecSession(ctx, executor, session, "begin", nil)
			require.NoError(t, err)

			// execute queries
			for _, sql := range tcase.sqls {
				_, err = executorExecSession(ctx, executor, session, sql, nil)
				require.NoError(t, err)
			}

			// commit 2pc
			_, err = executorExecSession(ctx, executor, session, "commit", nil)
			require.NoError(t, err)

			queriesRecvd, err := sbc1.GetFinalQueries()
			require.NoError(t, err)
			assert.Equal(t, tcase.expectedQueries[0], queriesRecvd)
			queriesRecvd, err = sbc2.GetFinalQueries()
			require.NoError(t, err)
			assert.Equal(t, tcase.expectedQueries[1], queriesRecvd)
		})
	}
}

func TestExecutorTruncateErrors(t *testing.T) {
	executor, _, _, _, ctx := createExecutorEnv(t)

	save := truncateErrorLen
	truncateErrorLen = 32
	defer func() { truncateErrorLen = save }()

	session := econtext.NewSafeSession(&vtgatepb.Session{})
	fn := func(r *sqltypes.Result) error {
		return nil
	}

	_, err := executorExecSession(ctx, executor, session, "invalid statement", nil)
	require.EqualError(t, err, "syntax error at posi [TRUNCATED]")

	err = executor.StreamExecute(ctx, nil, "TestExecute", session, "invalid statement", nil, false, fn)
	require.EqualError(t, err, "syntax error at posi [TRUNCATED]")

	_, _, err = executor.Prepare(t.Context(), "TestExecute", session, "invalid statement")
	assert.EqualError(t, err, "syntax error at posi [TRUNCATED]")
}

func TestPrepareDoesNotStartTransaction(t *testing.T) {
	// MySQL does not start an implicit transaction for COM_STMT_PREPARE, even
	// with autocommit disabled; the transaction starts at first execution.
	executor, _, _, _, ctx := createExecutorEnv(t)

	session := &vtgatepb.Session{TargetString: KsTestUnsharded, Autocommit: false}

	_, _, err := executorPrepare(ctx, executor, session, "select id from main1 where id = ?")
	require.NoError(t, err)
	require.False(t, session.InTransaction)
}

func TestSQLPrepareDoesNotStartTransaction(t *testing.T) {
	// MySQL does not start an implicit transaction for SQL-level PREPARE or
	// DEALLOCATE PREPARE, even with autocommit disabled; the transaction
	// starts when the prepared statement is executed. This must hold for
	// failing statements too: their errors surface during execution, after
	// the point where an implicit transaction would be started.
	executor, _, _, _, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded, Autocommit: false})

	tcases := []struct {
		name    string
		sql     string
		wantErr string
	}{{
		name: "prepare",
		sql:  "prepare prep from 'select id from main1 where id = ?'",
	}, {
		name:    "prepare with undefined user defined variable",
		sql:     "prepare prep_udv from @undefined_stmt_text",
		wantErr: "'undefined_stmt_text' user defined variable does not exists",
	}, {
		name:    "prepare with unplannable text",
		sql:     "prepare prep_bad from 'wrong query syntax'",
		wantErr: "syntax error",
	}, {
		name: "deallocate",
		sql:  "deallocate prepare prep",
	}, {
		name:    "deallocate unknown",
		sql:     "deallocate prepare prep_unknown",
		wantErr: "Unknown prepared statement handler (prep_unknown) given to DEALLOCATE PREPARE",
	}}
	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			_, err := executorExecSession(ctx, executor, session, tcase.sql, nil)
			if tcase.wantErr != "" {
				require.ErrorContains(t, err, tcase.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.False(t, session.InTransaction())
		})
	}
}

func TestPrepareRejectsNonPreparableStatements(t *testing.T) {
	// MySQL rejects preparing statements that manage prepared statements
	// (PREPARE, EXECUTE, DEALLOCATE PREPARE) with ER_UNSUPPORTED_PS.
	// Accepting them would let an EXECUTE re-enter the session's
	// prepared-statement state — for example a statement that deallocates
	// itself while it runs.
	executor, _, _, _, ctx := createExecutorEnv(t)

	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestUnsharded})

	tcases := []struct {
		name string
		sql  string
	}{{
		name: "nested prepare",
		sql:  "prepare prep from 'prepare prep_inner from ''select 1'''",
	}, {
		name: "nested execute",
		sql:  "prepare prep from 'execute prep'",
	}, {
		// ER_UNSUPPORTED_PS takes precedence over the unknown-statement
		// error the nested EXECUTE would fail to plan with, like in MySQL.
		name: "nested execute of an unknown statement",
		sql:  "prepare prep from 'execute prep_unknown'",
	}, {
		name: "nested deallocate",
		sql:  "prepare prep from 'deallocate prepare prep'",
	}, {
		name: "nested drop prepare",
		sql:  "prepare prep from 'drop prepare prep'",
	}}
	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			_, err := executorExecSession(ctx, executor, session, "prepare prep from 'select 1'", nil)
			require.NoError(t, err)

			_, err = executorExecSession(ctx, executor, session, tcase.sql, nil)
			require.ErrorContains(t, err, "This command is not supported in the prepared statement protocol yet")
			// A failed PREPARE deallocates the statement previously
			// registered under the same name.
			require.Nil(t, session.PrepareStatement["prep"])
		})
	}
}

func TestExecuteRejectsStoredNonPreparableStatements(t *testing.T) {
	// The gRPC API lets clients supply the session, including the
	// prepared-statement map, so stored statement text is not guaranteed
	// to have passed PREPARE's checks. Planning an EXECUTE plans its
	// stored text, so text that is itself an EXECUTE would recurse
	// through the planner without bound and crash vtgate with a stack
	// overflow unless it is rejected before planning.
	executor, _, _, _, ctx := createExecutorEnv(t)

	tcases := []struct {
		name   string
		stored map[string]*vtgatepb.PrepareData
	}{{
		name: "self-referential execute",
		stored: map[string]*vtgatepb.PrepareData{
			"prep": {PrepareStatement: "execute prep"},
		},
	}, {
		name: "mutually recursive execute",
		stored: map[string]*vtgatepb.PrepareData{
			"prep":  {PrepareStatement: "execute other"},
			"other": {PrepareStatement: "execute prep"},
		},
	}, {
		name: "stored prepare",
		stored: map[string]*vtgatepb.PrepareData{
			"prep": {PrepareStatement: "prepare prep_nested from 'select 1'"},
		},
	}, {
		name: "stored deallocate",
		stored: map[string]*vtgatepb.PrepareData{
			"prep": {PrepareStatement: "deallocate prepare prep"},
		},
	}}
	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			session := econtext.NewSafeSession(&vtgatepb.Session{
				TargetString:     KsTestUnsharded,
				PrepareStatement: tcase.stored,
			})

			_, err := executorExecSession(ctx, executor, session, "execute prep", nil)
			require.ErrorContains(t, err, "This command is not supported in the prepared statement protocol yet")
		})
	}
}

func TestExecutorFlushStmt(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnv(t)

	tcs := []struct {
		targetStr string
		query     string

		expectedErr string
	}{{
		targetStr: KsTestUnsharded,
		query:     "flush status",
	}, {
		targetStr: KsTestUnsharded,
		query:     "flush tables user",
	}, {
		targetStr:   "TestUnsharded@replica",
		query:       "flush tables user",
		expectedErr: "VT09012: FLUSH statement with REPLICA tablet not allowed",
	}, {
		targetStr:   "TestUnsharded@replica",
		query:       "flush binary logs",
		expectedErr: "VT09012: FLUSH statement with REPLICA tablet not allowed",
	}, {
		targetStr: "TestUnsharded@replica",
		query:     "flush NO_WRITE_TO_BINLOG binary logs",
	}, {
		targetStr: KsTestUnsharded,
		query:     "flush NO_WRITE_TO_BINLOG tables user",
	}, {
		targetStr: "TestUnsharded@replica",
		query:     "flush LOCAL binary logs",
	}, {
		targetStr: KsTestUnsharded,
		query:     "flush LOCAL tables user",
	}, {
		targetStr:   "",
		query:       "flush LOCAL binary logs",
		expectedErr: "VT09005: no database selected", // no database selected error.
	}, {
		targetStr: "",
		query:     "flush LOCAL tables user",
	}}

	for _, tc := range tcs {
		t.Run(tc.query+tc.targetStr, func(t *testing.T) {
			_, err := executorExec(t.Context(), executor, &vtgatepb.Session{TargetString: tc.targetStr}, tc.query, nil)
			if tc.expectedErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.ErrorContains(t, err, tc.expectedErr)
			}
		})
	}
}

// TestExecutorKillStmt tests the kill statements on executor.
func TestExecutorKillStmt(t *testing.T) {
	executor, _, _, _, _ := createExecutorEnv(t)

	tcs := []struct {
		errStr   string
		query    string
		disallow bool

		expectedLog string
	}{{
		query:       "kill 42",
		expectedLog: "kill connection: 42",
	}, {
		query:       "kill query 42",
		expectedLog: "kill query: 42",
	}, {
		query:  "kill 42",
		errStr: "connection does not exists: 42",
	}, {
		query:  "kill query 24",
		errStr: "connection does not exists: 24",
	}, {
		query:    "kill connection 1",
		disallow: true,
		errStr:   "VT07001: kill statement execution not permitted.",
	}, {
		query:    "kill query 1",
		disallow: true,
		errStr:   "VT07001: kill statement execution not permitted.",
	}}

	for _, tc := range tcs {
		allowKillStmt = !tc.disallow
		t.Run("execute:"+tc.query+tc.errStr, func(t *testing.T) {
			mysqlCtx := &fakeMysqlConnection{ErrMsg: tc.errStr}
			_, err := executor.Execute(t.Context(), mysqlCtx, "TestExecutorKillStmt", econtext.NewAutocommitSession(&vtgatepb.Session{}), tc.query, nil, false)
			if tc.errStr != "" {
				require.ErrorContains(t, err, tc.errStr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.expectedLog, mysqlCtx.Log[0])
			}
		})
		t.Run("stream:"+tc.query+tc.errStr, func(t *testing.T) {
			mysqlCtx := &fakeMysqlConnection{ErrMsg: tc.errStr}
			err := executor.StreamExecute(t.Context(), mysqlCtx, "TestExecutorKillStmt", econtext.NewAutocommitSession(&vtgatepb.Session{}), tc.query, nil, false, func(result *sqltypes.Result) error {
				return nil
			})
			if tc.errStr != "" {
				require.ErrorContains(t, err, tc.errStr)
			} else {
				require.NoError(t, err)
				require.Contains(t, mysqlCtx.Log[0], tc.expectedLog)
			}
		})
	}
}

type fakeMysqlConnection struct {
	ErrMsg       string
	Log          []string
	ingressBytes uint64
}

func (f *fakeMysqlConnection) KillQuery(connID uint32) error {
	if f.ErrMsg != "" {
		return errors.New(f.ErrMsg)
	}
	f.Log = append(f.Log, fmt.Sprintf("kill query: %d", connID))
	return nil
}

func (f *fakeMysqlConnection) KillConnection(ctx context.Context, connID uint32) error {
	if f.ErrMsg != "" {
		return errors.New(f.ErrMsg)
	}
	f.Log = append(f.Log, fmt.Sprintf("kill connection: %d", connID))
	return nil
}

func (f *fakeMysqlConnection) SetQueryWasSlow(slow bool) {
	f.Log = append(f.Log, fmt.Sprintf("slow query: %t", slow))
}

func (f *fakeMysqlConnection) IngressBytes() uint64 {
	return f.ingressBytes
}

var _ vtgateservice.MySQLConnection = (*fakeMysqlConnection)(nil)

// TestFinalizeLogStatsAttributesIngressBytes verifies that MySQL connection
// ingress bytes are copied to query log stats.
func TestFinalizeLogStatsAttributesIngressBytes(t *testing.T) {
	e, _, _, _, ctx := createExecutorEnv(t)

	logStats := logstats.NewLogStats(ctx, "Execute", "select 1", "", nil, streamlog.NewQueryLogConfigForTest())
	mysqlCtx := &fakeMysqlConnection{ingressBytes: 4242}

	e.finalizeLogStats(logStats, mysqlCtx)

	assert.Equal(t, uint64(4242), logStats.IngressBytes)
}

// TestFinalizeLogStatsUsesContextIngressBytes verifies that context ingress
// bytes override connection ingress bytes for non-MySQL protocol callers.
func TestFinalizeLogStatsUsesContextIngressBytes(t *testing.T) {
	e, _, _, _, ctx := createExecutorEnv(t)
	ctx = vtgateservice.ContextWithIngressBytes(ctx, 99)

	logStats := logstats.NewLogStats(ctx, "Execute", "select 1", "", nil, streamlog.NewQueryLogConfigForTest())
	mysqlCtx := &fakeMysqlConnection{ingressBytes: 4242}

	e.finalizeLogStats(logStats, mysqlCtx)

	assert.Equal(t, uint64(99), logStats.IngressBytes)
	require.Len(t, mysqlCtx.Log, 1)
	assert.Equal(t, "slow query: false", mysqlCtx.Log[0])
}

// TestQueryIngressBytesForStatementsUsesContext verifies that VTGate splits
// request-level ingress across multi-statement SQL before logging each query.
func TestQueryIngressBytesForStatementsUsesContext(t *testing.T) {
	ctx := vtgateservice.ContextWithIngressBytes(context.Background(), 27)

	ingressBytes := queryIngressBytesForStatements(ctx, nil, []string{"select 1", "select 222222"})

	assert.Equal(t, []uint64{10, 17}, ingressBytes)
}

// TestQueryIngressBytesForStatementsUsesMySQLConnection verifies that
// multi-statement ingress from MySQL connections is split across statements.
func TestQueryIngressBytesForStatementsUsesMySQLConnection(t *testing.T) {
	mysqlCtx := &fakeMysqlConnection{ingressBytes: 27}

	ingressBytes := queryIngressBytesForStatements(context.Background(), mysqlCtx, []string{"select 1", "select 222222"})

	assert.Equal(t, []uint64{10, 17}, ingressBytes)
}

// TestQueryIngressBytesForBatchUsesContext verifies that ExecuteBatch splits
// request-level ingress across queries by SQL and bind-variable size.
func TestQueryIngressBytesForBatchUsesContext(t *testing.T) {
	ctx := vtgateservice.ContextWithIngressBytes(context.Background(), 100)
	sqlList := []string{"select :v", "select :v"}
	bindVariablesList := []map[string]*querypb.BindVariable{
		{"v": sqltypes.StringBindVariable("small")},
		{"v": sqltypes.StringBindVariable("larger bind variable payload")},
	}

	ingressBytes := queryIngressBytesForBatch(ctx, sqlList, bindVariablesList)

	require.Len(t, ingressBytes, 2)
	assert.Equal(t, uint64(100), ingressBytes[0]+ingressBytes[1])
	assert.Greater(t, ingressBytes[1], ingressBytes[0])
}

func exec(executor *Executor, session *econtext.SafeSession, sql string) (*sqltypes.Result, error) {
	return executorExecSession(context.Background(), executor, session, sql, nil)
}

func makeComments(text string) sqlparser.MarginComments {
	return sqlparser.MarginComments{Trailing: text}
}

// TestExecutorShowShards tests the show shards statement on executor.
func TestExecutorShowShards(t *testing.T) {
	localCell := "cell1"
	tests := []struct {
		name           string
		filter         *sqlparser.ShowFilter
		destTabletType topodatapb.TabletType
		srvTopoServer  srvtopo.Server
		want           *sqltypes.Result
		wantErr        string
	}{
		{
			name:           "No keyspaces",
			srvTopoServer:  &fakesrvtopo.FakeSrvTopo{},
			filter:         nil,
			destTabletType: topodatapb.TabletType_PRIMARY,
			want: &sqltypes.Result{
				Fields: buildVarCharFields("Shards"),
				Rows:   nil,
			},
		},
		{
			name: "No filtering",
			srvTopoServer: &fakesrvtopo.FakeSrvTopo{
				SrvKeyspaceNamesOutput: map[string][]string{
					localCell: {"ks1", "ks2"},
				},
				SrvKeyspaceOutput: map[string]map[string]*topodatapb.SrvKeyspace{
					localCell: {
						"ks1": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-80"},
										{Name: "80-"},
									},
								},
							},
						},
						"ks2": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-40"},
										{Name: "40-80"},
										{Name: "80-"},
									},
								},
							},
						},
					},
				},
			},
			filter:         nil,
			destTabletType: topodatapb.TabletType_PRIMARY,
			want: &sqltypes.Result{
				Fields: buildVarCharFields("Shards"),
				Rows: []sqltypes.Row{
					buildVarCharRow("ks1/-80"),
					buildVarCharRow("ks1/80-"),
					buildVarCharRow("ks2/-40"),
					buildVarCharRow("ks2/40-80"),
					buildVarCharRow("ks2/80-"),
				},
			},
		},
		{
			name: "Keyspace filtering",
			srvTopoServer: &fakesrvtopo.FakeSrvTopo{
				SrvKeyspaceNamesOutput: map[string][]string{
					localCell: {"ks1", "ks2"},
				},
				SrvKeyspaceOutput: map[string]map[string]*topodatapb.SrvKeyspace{
					localCell: {
						"ks1": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-80"},
										{Name: "80-"},
									},
								},
							},
						},
						"ks2": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-40"},
										{Name: "40-80"},
										{Name: "80-"},
									},
								},
							},
						},
					},
				},
			},
			filter: &sqlparser.ShowFilter{
				Like: "ks1%",
			},
			destTabletType: topodatapb.TabletType_PRIMARY,
			want: &sqltypes.Result{
				Fields: buildVarCharFields("Shards"),
				Rows: []sqltypes.Row{
					buildVarCharRow("ks1/-80"),
					buildVarCharRow("ks1/80-"),
				},
			},
		},
		{
			name: "Shard filtering",
			srvTopoServer: &fakesrvtopo.FakeSrvTopo{
				SrvKeyspaceNamesOutput: map[string][]string{
					localCell: {"ks1", "ks2"},
				},
				SrvKeyspaceOutput: map[string]map[string]*topodatapb.SrvKeyspace{
					localCell: {
						"ks1": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-80"},
										{Name: "80-"},
									},
								},
							},
						},
						"ks2": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-40"},
										{Name: "40-80"},
										{Name: "80-"},
									},
								},
							},
						},
					},
				},
			},
			filter: &sqlparser.ShowFilter{
				Like: "%80-",
			},
			destTabletType: topodatapb.TabletType_PRIMARY,
			want: &sqltypes.Result{
				Fields: buildVarCharFields("Shards"),
				Rows: []sqltypes.Row{
					buildVarCharRow("ks1/80-"),
					buildVarCharRow("ks2/80-"),
				},
			},
		},
		{
			name: "Keyspace and Shard filtering",
			srvTopoServer: &fakesrvtopo.FakeSrvTopo{
				SrvKeyspaceNamesOutput: map[string][]string{
					localCell: {"ks1", "ks2"},
				},
				SrvKeyspaceOutput: map[string]map[string]*topodatapb.SrvKeyspace{
					localCell: {
						"ks1": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-80"},
										{Name: "80-"},
									},
								},
							},
						},
						"ks2": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-40"},
										{Name: "40-80"},
										{Name: "80-"},
									},
								},
							},
						},
					},
				},
			},
			filter: &sqlparser.ShowFilter{
				Like: "ks1/80-",
			},
			destTabletType: topodatapb.TabletType_PRIMARY,
			want: &sqltypes.Result{
				Fields: buildVarCharFields("Shards"),
				Rows: []sqltypes.Row{
					buildVarCharRow("ks1/80-"),
				},
			},
		},
		{
			name: "No shards because of tablet type",
			srvTopoServer: &fakesrvtopo.FakeSrvTopo{
				SrvKeyspaceNamesOutput: map[string][]string{
					localCell: {"ks1", "ks2"},
				},
				SrvKeyspaceOutput: map[string]map[string]*topodatapb.SrvKeyspace{
					localCell: {
						"ks1": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-80"},
										{Name: "80-"},
									},
								},
							},
						},
						"ks2": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-40"},
										{Name: "40-80"},
										{Name: "80-"},
									},
								},
							},
						},
					},
				},
			},
			filter: &sqlparser.ShowFilter{
				Like: "ks1/80-",
			},
			destTabletType: topodatapb.TabletType_BACKUP,
			want: &sqltypes.Result{
				Fields: buildVarCharFields("Shards"),
			},
		},
		{
			name: "Error getting keyspace names",
			srvTopoServer: &fakesrvtopo.FakeSrvTopo{
				SrvKeyspaceNamesError: map[string]error{
					localCell: errors.New("testing error getting keyspace names"),
				},
			},
			filter:         nil,
			destTabletType: topodatapb.TabletType_PRIMARY,
			wantErr:        "testing error getting keyspace names",
		},
		{
			name: "Error getting keyspace ks1",
			srvTopoServer: &fakesrvtopo.FakeSrvTopo{
				SrvKeyspaceNamesOutput: map[string][]string{
					localCell: {"ks1", "ks2"},
				},
				SrvKeyspaceError: map[string]map[string]error{
					localCell: {
						"ks1": errors.New("testing error getting keyspace ks1"),
					},
				},
				SrvKeyspaceOutput: map[string]map[string]*topodatapb.SrvKeyspace{
					localCell: {
						"ks2": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-40"},
										{Name: "40-80"},
										{Name: "80-"},
									},
								},
							},
						},
					},
				},
			},
			filter:         nil,
			destTabletType: topodatapb.TabletType_PRIMARY,
			wantErr:        "testing error getting keyspace ks1",
		},
		{
			// Test that deleted keyspaces (returning NoNode error) are skipped
			// rather than causing the entire query to fail.
			name: "Deleted keyspace (NoNode) should be skipped",
			srvTopoServer: &fakesrvtopo.FakeSrvTopo{
				SrvKeyspaceNamesOutput: map[string][]string{
					localCell: {"ks1", "ks2"},
				},
				SrvKeyspaceError: map[string]map[string]error{
					localCell: {
						"ks1": topo.NewError(topo.NoNode, "ks1"),
					},
				},
				SrvKeyspaceOutput: map[string]map[string]*topodatapb.SrvKeyspace{
					localCell: {
						"ks2": {
							Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
								{
									ServedType: topodatapb.TabletType_PRIMARY,
									ShardReferences: []*topodatapb.ShardReference{
										{Name: "-40"},
										{Name: "40-80"},
										{Name: "80-"},
									},
								},
							},
						},
					},
				},
			},
			filter:         nil,
			destTabletType: topodatapb.TabletType_PRIMARY,
			want: &sqltypes.Result{
				Fields: buildVarCharFields("Shards"),
				Rows: []sqltypes.Row{
					buildVarCharRow("ks2/-40"),
					buildVarCharRow("ks2/40-80"),
					buildVarCharRow("ks2/80-"),
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			e := &Executor{
				resolver: NewResolver(srvtopo.NewResolver(tt.srvTopoServer, nil, localCell), nil, "", nil),
			}
			got, err := e.ShowShards(ctx, tt.filter, tt.destTabletType)
			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Truef(t, tt.want.Equal(got), "Results got - %v", got)
		})
	}
}

// TestExecutorShowIgnoredWhereClause checks that the ignored where clause of
// SHOW VITESS_SHARDS and SHOW VITESS_TABLETS stays out of the log.
func TestExecutorShowIgnoredWhereClause(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelInfo)
	executor, _, _, _, ctx := createExecutorEnv(t)
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary"})

	for _, tc := range []struct {
		query, msg string
	}{{
		query: "show vitess_shards where keyspace = 'where-sentinel'",
		msg:   "SHOW VITESS_SHARDS where clause. Ignoring this (for now).",
	}, {
		query: "show vitess_tablets where hostname = 'where-sentinel'",
		msg:   "SHOW VITESS_TABLETS where clause. Ignoring this (for now).",
	}} {
		_, err := executorExecSession(ctx, executor, session, tc.query, nil)
		require.NoError(t, err, tc.query)
		record := logs.Record(t, tc.msg)
		assert.Equal(t, "INFO", record["level"])
	}

	assert.NotContains(t, logs.String(), "sentinel")
	assert.NotContains(t, logs.String(), "0x")
}

func TestExecutorShowReplicationStatusNoResult(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelInfo)
	executor, _, replica := createExecutorEnvWithPrimaryReplicaConn(t, t.Context(), 0)
	replica.SetResults([]*sqltypes.Result{nil})
	session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: "@primary"})

	_, err := executorExecSession(t.Context(), executor, session, "show vitess_replication_status", nil)
	require.NoError(t, err)

	// The tablet returned no result and no error, so there's no error to log.
	record := logs.Record(t, "Could not get replication status")
	assert.Equal(t, "WARN", record["level"])
	assert.Equal(t, topoproto.TabletAliasString(replica.Tablet().Alias), record["tablet"])
	assert.NotEmpty(t, record["tablet_host_port"])
	assert.NotContains(t, record, "error")
	assert.NotContains(t, record, "error_code")
	assert.NotContains(t, logs.String(), "<nil>")
}

// assertNothingSent checks that no primary in env received a statement.
func assertNothingSent(t *testing.T, env *settingsEnv) {
	t.Helper()
	for shard, sbc := range env.primaries {
		assert.Empty(t, sent(sbc), shard)
	}
}

const noSuchZoneProbe = "select 'No/Such_Zone' from dual where @@time_zone != 'No/Such_Zone'"

// TestUntargetedSetRejectedValue: an untargeted SET of a
// value MySQL refuses on a connection the session holds fails with MySQL's
// error, stores nothing, and leaves the session working.
func TestUntargetedSetRejectedValue(t *testing.T) {
	t.Run("temporary-table connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		session := reservedSession(KsTestSharded)
		env.exec(t, session, "select 1 from user where id = 1")
		ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
		sent(first)

		first.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
		failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone)
		require.ErrorContains(t, env.execErr(session, "set time_zone = 'No/Such_Zone'"), "Unknown or incorrect time zone")
		assertSent(t, first,
			sentQuery{sql: noSuchZoneProbe, reservedID: ss.ReservedId},
			sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: ss.ReservedId},
		)
		assert.NotContains(t, session.SystemVariables, "time_zone")
		assert.Empty(t, uncertainOf(ss))

		env.exec(t, session, "select 1 from user where id = 1")
		assertSent(t, first, sentQuery{sql: "select 1 from `user` where id = 1", reservedID: ss.ReservedId})
	})
}

// TestUntargetedSetSendsToConnections: an untargeted SET sends the set to
// every shard session, and records each reserved connection as current, so
// the next query sends no set. The lock connection doesn't get the set, and
// catches up before its next lock function.
func TestUntargetedSetSendsToConnections(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	env.exec(t, session, "select get_lock('l', 1) from dual")
	lockID := session.LockSession.ReservedId
	sent(firstSbc)

	firstSbc.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assert.Equal(t, []sentQuery{
		{sql: "select '+01:00' from dual where @@time_zone != '+01:00'", reservedID: first.ReservedId},
		{sql: "set time_zone = '+01:00'", reservedID: first.ReservedId},
	}, sent(firstSbc))
	assertSent(t, otherSbc, sentQuery{sql: "set time_zone = '+01:00'", reservedID: other.ReservedId})
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	for _, ss := range []*vtgatepb.Session_ShardSession{first, other} {
		assert.Equal(t, session.SettingsVersion, ss.SettingsVersion)
	}
	assert.Less(t, session.LockSession.SettingsVersion, session.SettingsVersion)

	env.exec(t, session, bothShards)
	assertSent(t, otherSbc, sentQuery{sql: bothSelect, reservedID: other.ReservedId})
	env.exec(t, session, "select release_lock('l') from dual")
	assert.Equal(t, []sentQuery{
		{sql: bothSelect, reservedID: first.ReservedId},
		{sql: "set time_zone = '+01:00'", reservedID: lockID},
		{sql: "select release_lock('l') from dual", reservedID: lockID},
	}, sent(firstSbc))
}

// TestUntargetedSetSendFails: when MySQL refuses the SET's send on one shard
// and the outcome on another is unknown, the SET fails and stores nothing,
// and each connection that may have applied the value catches up on the
// session's value before its next query.
func TestUntargetedSetSendFails(t *testing.T) {
	for _, tc := range []struct {
		name      string
		otherErr  error
		wantError string
		// otherMarked is whether 40-60 may hold the value
		otherMarked bool
	}{
		{name: "refusal", otherErr: noSuchZone, wantError: "Unknown or incorrect time zone"},
		{name: "deadline", otherErr: deadline(), wantError: "deadline", otherMarked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newSettingsEnv(t)
			session, first, other := twoShardSession(t, env, false)
			firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
			session.SetSystemVariable("time_zone", "'+01:00'")
			env.exec(t, session, bothShards)
			sent(firstSbc)
			sent(otherSbc)

			firstSbc.SetResults([]*sqltypes.Result{evalResult("+02:00")})
			failSQL(otherSbc, "set time_zone = '+02:00'", tc.otherErr)
			require.ErrorContains(t, env.execErr(session, "set time_zone = '+02:00'"), tc.wantError)
			assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
			assert.EqualValues(t, 1, session.SystemVariableVersions["time_zone"])
			// -20 accepted the value. 40-60 is marked unless MySQL refused
			// it there.
			assert.Equal(t, map[string]int64{"time_zone": 0}, uncertainOf(first))
			if tc.otherMarked {
				assert.Equal(t, map[string]int64{"time_zone": 0}, uncertainOf(other))
			} else {
				assert.Empty(t, uncertainOf(other))
			}
			sent(firstSbc)
			sent(otherSbc)

			env.exec(t, session, bothShards)
			assertSent(t, firstSbc,
				sentQuery{sql: "set time_zone = '+01:00'", reservedID: first.ReservedId},
				sentQuery{sql: bothSelect, reservedID: first.ReservedId},
			)
			assert.Empty(t, uncertainOf(first))
		})
	}
}

// TestUntargetedSetSendResetsDeletedName: a failed send of a variable the
// session didn't store leaves none stored, and each marked connection resets
// the variable before its next query.
func TestUntargetedSetSendResetsDeletedName(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	otherSbc := env.primaries["40-60"]
	env.primaries["-20"].SetResults([]*sqltypes.Result{evalResult("+02:00")})
	failSQL(otherSbc, "set time_zone = '+02:00'", deadline())
	failSQL(env.primaries["-20"], "set time_zone = '+02:00'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: '+02:00'"))
	require.Error(t, env.execErr(session, "set time_zone = '+02:00'"))
	require.NotContains(t, session.SystemVariables, "time_zone")
	sent(otherSbc)

	env.exec(t, session, otherShard)
	assertSent(t, otherSbc,
		sentQuery{sql: "set time_zone = default", reservedID: other.ReservedId},
		sentQuery{sql: otherSelect, reservedID: other.ReservedId},
	)
	assert.Empty(t, uncertainOf(other))
}

// TestUntargetedSetSendLostConnection: a connection lost during the SET's
// send is reserved again with the new value in its pre-queries, and the SET
// succeeds.
func TestUntargetedSetSendLostConnection(t *testing.T) {
	env := newSettingsEnv(t)
	session, _, other := twoShardSession(t, env, false)
	oldID := other.ReservedId
	env.primaries["-20"].SetResults([]*sqltypes.Result{evalResult("+01:00")})
	failSQL(env.primaries["40-60"], "set time_zone = '+01:00'", sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection"))
	env.exec(t, session, "set time_zone = '+01:00'")
	ss := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY)
	assert.NotEqual(t, oldID, ss.ReservedId)
	assert.Empty(t, uncertainOf(ss))
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
}

// TestUntargetedSetOnSettingsPoolTransaction: a transaction with no reserved
// connection gets the SET through a call that carries the session's settings
// as pre-queries, with the new value, so the tablet tracks the value it
// applies and resets it when the connection goes back to the pool. A value
// MySQL refuses fails the SET and stores nothing.
func TestUntargetedSetOnSettingsPoolTransaction(t *testing.T) {
	for _, bad := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused=%v", bad), func(t *testing.T) {
			env := newSettingsEnv(t)
			first := env.primaries["-20"]
			first.SettingsPool = true
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
			env.exec(t, session, "begin")
			env.exec(t, session, "select 1 from user where id = 1")
			ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
			require.NotZero(t, ss.TransactionId)
			require.Zero(t, ss.ReservedId)
			sent(first)

			first.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
			if bad {
				failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone)
			}
			err := env.execErr(session, "set time_zone = 'No/Such_Zone'")
			got := sent(first)
			assert.Equal(t, noSuchZoneProbe, got[0].sql)
			// the pre-query carries the new value
			assert.Equal(t, "set time_zone = 'No/Such_Zone'", got[1].sql)
			if bad {
				// the tablet returns the failed pre-query without the set
				require.Len(t, got, 2)
				require.ErrorContains(t, err, "Unknown or incorrect time zone")
				assert.NotContains(t, session.SystemVariables, "time_zone")
				return
			}
			require.Len(t, got, 3)
			assert.Equal(t, "set time_zone = 'No/Such_Zone'", got[2].sql)
			require.NoError(t, err)
			assert.Equal(t, "'No/Such_Zone'", session.SystemVariables["time_zone"])
			assert.Equal(t, []string{"set time_zone = 'No/Such_Zone'"}, session.SetPreQueries())
		})
	}
}

// TestUntargetedSetPartlyRefusedOnSettingsPoolTransaction: when one shard of
// a transaction with no reserved connection accepts the SET and another
// refuses it, the SET fails and the value stays stored, so the shard that
// accepted it matches the session, and the other refuses it again on its
// next query until a corrective SET. A reserved connection that refused it
// is marked, so its next catch-up sends the value again. When every shard
// refuses it, the SET stores nothing.
func TestUntargetedSetPartlyRefusedOnSettingsPoolTransaction(t *testing.T) {
	for _, tc := range []struct {
		name string
		// reserved is the shard whose connection is reserved, if any
		reserved string
		refuser  string
	}{
		{name: "settings pool refuses", refuser: "40-60"},
		{name: "reserved connection refuses", reserved: "-20", refuser: "-20"},
		{name: "reserved connection accepts", reserved: "-20", refuser: "40-60"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newSettingsEnv(t)
			for shard, sbc := range env.primaries {
				sbc.SettingsPool = shard != tc.reserved
			}
			first, refuser := env.primaries["-20"], env.primaries[tc.refuser]
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
			if tc.reserved != "" {
				session.SetReservedConn(true)
			}
			env.exec(t, session, "begin")
			env.exec(t, session, bothShards)
			sent(first)
			sent(env.primaries["40-60"])

			first.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
			failSQL(refuser, "set time_zone = 'No/Such_Zone'", noSuchZone, noSuchZone)
			require.ErrorContains(t, env.execErr(session, "set time_zone = 'No/Such_Zone'"), "Unknown or incorrect time zone")
			assert.Equal(t, "'No/Such_Zone'", session.SystemVariables["time_zone"])
			for _, shard := range []string{"-20", "40-60"} {
				ss := shardSessionFor(t, session, shard, topodatapb.TabletType_PRIMARY)
				if ss.ReservedId != 0 {
					assert.Equal(t, map[string]int64{"time_zone": 0}, uncertainOf(ss), shard)
				}
			}
			sent(first)
			sent(env.primaries["40-60"])

			// The shard that refused the value gets it again with its next
			// query, in the pre-queries or the catch-up, where MySQL refuses
			// it until a corrective SET.
			failSQL(refuser, "set time_zone = 'No/Such_Zone'", noSuchZone)
			require.ErrorContains(t, env.execErr(session, bothShards), "Unknown or incorrect time zone")
			refused := sqls(sent(refuser))
			assert.Contains(t, refused, "set time_zone = 'No/Such_Zone'")
			assert.NotContains(t, refused, bothSelect, "the query doesn't run after the refusal")
		})
	}
	t.Run("every shard refuses", func(t *testing.T) {
		env := newSettingsEnv(t)
		for _, sbc := range env.primaries {
			sbc.SettingsPool = true
		}
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "begin")
		env.exec(t, session, bothShards)
		env.primaries["-20"].SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
		for _, shard := range []string{"-20", "40-60"} {
			failSQL(env.primaries[shard], "set time_zone = 'No/Such_Zone'", noSuchZone, noSuchZone)
		}
		require.ErrorContains(t, env.execErr(session, "set time_zone = 'No/Such_Zone'"), "Unknown or incorrect time zone")
		assert.NotContains(t, session.SystemVariables, "time_zone")
	})
	t.Run("refused in the transaction by a reserved connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		env.primaries["40-60"].SettingsPool = true
		first := env.primaries["-20"]
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		session.SetReservedConn(true)
		env.exec(t, session, "begin")
		env.exec(t, session, bothShards)
		require.Zero(t, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).ReservedId)
		sent(first)
		sent(env.primaries["40-60"])

		first.SetResults([]*sqltypes.Result{intResult("1")})
		failSQL(first, "set explicit_defaults_for_timestamp = 1", notSettableInTx)
		failSQL(env.primaries["40-60"], "set explicit_defaults_for_timestamp = 1", deadline())
		require.Error(t, env.execErr(session, "set explicit_defaults_for_timestamp = 1"))
		assert.Equal(t, "1", session.SystemVariables["explicit_defaults_for_timestamp"])

		// -20 refused the value, and keeps refusing it in the transaction,
		// so its queries fail until the transaction ends.
		failSQL(first, "set explicit_defaults_for_timestamp = 1", notSettableInTx)
		require.ErrorContains(t, env.execErr(session, firstShard), "can't be set within a transaction")
		env.exec(t, session, "rollback")
		sent(first)
		env.exec(t, session, firstShard)
		assert.Contains(t, sqls(sent(first)), "set explicit_defaults_for_timestamp = 1", "the value reaches -20 after the transaction")
	})
}

// TestTargetedSetAfterLostConnection: a targeted SET that loses its reserved
// connection is retried on a new reservation that carries the session's
// settings, and the tablet answers OK for a set with settings without running
// it. So the set runs again before its value is stored, and MySQL's refusal
// fails it, as on main.
func TestTargetedSetAfterLostConnection(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	session := reservedSession(KsTestSharded + ":-20")
	env.exec(t, session, "select 1 from user")
	sent(first)
	first.SettingsPool = true

	first.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
	set := "set time_zone = 'No/Such_Zone'"
	failSQL(first, set, refusal(sqlerror.CRServerLost, "Lost connection to MySQL server during query"), noSuchZone)
	err := env.execErr(session, set)
	require.ErrorContains(t, err, "Unknown or incorrect time zone")
	assert.NotContains(t, session.SystemVariables, "time_zone")
}

// TestTargetedSetAfterTransactionEnds: a transaction's shard session stays in
// a reserved session after the transaction ends, with no connection. A
// targeted SET there runs before its value is stored, so MySQL's refusal fails
// it, as on main.
func TestTargetedSetAfterTransactionEnds(t *testing.T) {
	for _, end := range []string{"commit", "rollback"} {
		t.Run(end, func(t *testing.T) {
			env := newSettingsEnv(t)
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded + ":-20", EnableSystemSettings: true})
			env.exec(t, session, "create temporary table temp (id bigint)")
			other := env.primaries["40-60"]
			other.SettingsPool = true
			for _, query := range []string{"use `" + KsTestSharded + ":40-60`", "begin", "select id from user", end} {
				env.exec(t, session, query)
			}
			require.Len(t, session.ShardSessions, 2, "the ended transaction's shard session stays")

			other.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
			set := "set time_zone = 'No/Such_Zone'"
			failSQL(other, set, noSuchZone)
			require.ErrorContains(t, env.execErr(session, set), "Unknown or incorrect time zone")
			assert.NotContains(t, session.SystemVariables, "time_zone")
		})
	}
}

// TestTargetedSetOnReservedConnection: a targeted SET that runs on a
// reserved connection the session has on the target stores the value, and
// one that ends with no known outcome stores nothing and marks that
// connection, so its next catch-up sends the session's value. A literal SET
// of a stored variable still runs there, so MySQL's refusal fails it. With
// no connection on the target, a literal SET of a stored variable sends
// nothing.
func TestTargetedSetOnReservedConnection(t *testing.T) {
	t.Run("reserved", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		session := reservedSession(KsTestSharded + ":-20")
		env.exec(t, session, "select 1 from user")
		ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
		first.SetResults([]*sqltypes.Result{evalResult("+01:00")})
		env.exec(t, session, "set time_zone = '+01:00'")
		assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
		assert.Equal(t, session.SettingsVersion, ss.SettingsVersion, "the set brought it the value")
		sent(first)

		first.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
		failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone)
		require.ErrorContains(t, env.execErr(session, "set time_zone = 'No/Such_Zone'"), "Unknown or incorrect time zone")
		assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
		assert.Empty(t, uncertainOf(ss))
		sent(first)

		first.SetResults([]*sqltypes.Result{evalResult("+02:00")})
		failSQL(first, "set time_zone = '+02:00'", deadline())
		require.ErrorContains(t, env.execErr(session, "set time_zone = concat('+02', ':00')"), "deadline")
		assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
		assert.Equal(t, map[string]int64{"time_zone": 0}, uncertainOf(ss))
		sent(first)

		env.exec(t, session, "select 1 from user")
		assertSent(t, first,
			sentQuery{sql: "set time_zone = '+01:00'", reservedID: ss.ReservedId},
			sentQuery{sql: "select 1 from `user`", reservedID: ss.ReservedId},
		)
		assert.Empty(t, uncertainOf(ss))
	})
	t.Run("reserved on another target", func(t *testing.T) {
		env := newSettingsEnv(t)
		first, other := env.primaries["-20"], env.primaries["40-60"]
		session := reservedSession(KsTestSharded)
		env.exec(t, session, firstShard)
		first.SetResults([]*sqltypes.Result{evalResult("+01:00")})
		env.exec(t, session, "set time_zone = '+01:00'")
		sent(first)

		env.exec(t, session, "use `"+KsTestSharded+":40-60`")
		// With no connection on 40-60, the set goes with the session's
		// settings, and the tablet takes it on its settings pool. It answers
		// a set there with OK, without running it, so MySQL checks the value
		// only on the next query on 40-60, as on main. That case is left to
		// the change for a session with no reserved connection.
		other.SettingsPool = true
		reserves := other.ReserveCount.Load()
		env.exec(t, session, "set time_zone = 'No/Such_Zone'")
		assert.Equal(t, reserves+1, other.ReserveCount.Load(), "the set reaches the tablet")
		assert.Empty(t, sent(other), "MySQL runs nothing")
		assert.Equal(t, "'No/Such_Zone'", session.SystemVariables["time_zone"])
	})
	t.Run("not reserved", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		first.SettingsPool = true
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded + ":-20", EnableSystemSettings: true})
		session.SetSystemVariable("time_zone", "'+01:00'")
		env.exec(t, session, "set time_zone = '+02:00'")
		assertNothingSent(t, env)
		assert.Equal(t, "'+02:00'", session.SystemVariables["time_zone"])
	})
	// With no connection and no settings, the set reserves a connection and
	// MySQL checks the value, as on main. Stored first, the set would go
	// with the value as a setting, which the tablet answers with OK. The
	// connection stays reserved after the refusal, and the next set runs on
	// it.
	t.Run("not reserved with no settings", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		first.SettingsPool = true
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded + ":-20", EnableSystemSettings: true})
		first.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
		failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone)
		require.ErrorContains(t, env.execErr(session, "set time_zone = 'No/Such_Zone'"), "Unknown or incorrect time zone")
		assert.NotContains(t, session.SystemVariables, "time_zone")
		sent(first)

		first.SetResults([]*sqltypes.Result{evalResult("+01:00")})
		env.exec(t, session, "set time_zone = '+01:00'")
		assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
		ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
		assert.NotZero(t, ss.ReservedId)
		assert.Equal(t, session.SettingsVersion, ss.SettingsVersion, "the set brought it the value")
		assertSent(t, first,
			sentQuery{sql: "select '+01:00' from dual", reservedID: ss.ReservedId},
			sentQuery{sql: "set time_zone = '+01:00'", reservedID: ss.ReservedId},
		)
	})
}

// TestUntargetedSetBeforeTransaction: an untargeted SET in a transaction
// that reserved connections haven't joined yet opens the transaction on them
// first, with the session's settings, so a connection that was behind
// doesn't get the value in its catch-up. MySQL refuses the value in the
// transaction, and the transaction carries on with the session's value.
func TestUntargetedSetBeforeTransaction(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	session := reservedSession(KsTestSharded)
	session.SetSystemVariable("explicit_defaults_for_timestamp", "0")
	env.exec(t, session, bothShards)
	session.SetSystemVariable("default_week_format", "1")
	env.exec(t, session, "begin")
	sent(first)

	for _, sbc := range []*sandboxconn.SandboxConn{first, env.primaries["40-60"]} {
		failSQL(sbc, "set explicit_defaults_for_timestamp = 1", notSettableInTx)
	}
	require.ErrorContains(t, env.execErr(session, "set explicit_defaults_for_timestamp = 1"), "within a transaction")
	assert.Equal(t, []string{"set default_week_format = 1", "select 1 from dual where @@explicit_defaults_for_timestamp != 1", "set explicit_defaults_for_timestamp = 1"}, sqls(sent(first)), "the probe opens the transaction with the session's value")
	assert.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])
	for _, shard := range []string{"-20", "40-60"} {
		ss := shardSessionFor(t, session, shard, topodatapb.TabletType_PRIMARY)
		require.NotZero(t, ss.TransactionId)
		assert.Empty(t, uncertainOf(ss), shard)
	}

	env.exec(t, session, firstShard)
	for _, query := range sqls(sent(first)) {
		assert.NotContains(t, query, "explicit_defaults_for_timestamp", "the connection holds the session's value")
	}
}

// TestUnchangedSetInTransaction: a SET of the value the session already
// holds sends no set, so a connection that hasn't joined the session's
// transaction doesn't join it, and a single-shard transaction carries on. An
// untargeted one runs only the probe, on -20, which holds keyspace ID 0.
func TestUnchangedSetInTransaction(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         vtgatepb.TransactionMode
		target       string
		noConnection bool
	}{
		{name: "untargeted", mode: vtgatepb.TransactionMode_MULTI},
		{name: "untargeted single", mode: vtgatepb.TransactionMode_SINGLE},
		{name: "targeted", mode: vtgatepb.TransactionMode_MULTI, target: KsTestSharded + ":40-60"},
		{name: "targeted single", mode: vtgatepb.TransactionMode_SINGLE, target: KsTestSharded + ":40-60"},
		{name: "targeted with no connection", mode: vtgatepb.TransactionMode_MULTI, target: KsTestSharded + ":40-60", noConnection: true},
		{name: "targeted single with no connection", mode: vtgatepb.TransactionMode_SINGLE, target: KsTestSharded + ":40-60", noConnection: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newSettingsEnv(t)
			first, other := env.primaries["-20"], env.primaries["40-60"]
			session := reservedSession(KsTestSharded)
			session.SetSystemVariable("time_zone", "'+01:00'")
			if tc.noConnection {
				env.exec(t, session, firstShard)
			} else {
				env.exec(t, session, bothShards)
			}
			session.TransactionMode = tc.mode
			env.exec(t, session, "begin")
			env.exec(t, session, firstShard)
			sent(first)
			sent(other)

			session.TargetString = tc.target
			if tc.target == "" {
				// the connection holds the value, so MySQL returns no row
				first.SetResults([]*sqltypes.Result{{}})
			}
			env.exec(t, session, "set time_zone = '+01:00'")
			session.TargetString = KsTestSharded
			if tc.target == "" {
				assert.Equal(t, []string{"select '+01:00' from dual where @@time_zone != '+01:00'"}, sqls(sent(first)), "only the probe")
			} else {
				assert.Empty(t, sqls(sent(first)))
			}
			assert.Empty(t, sqls(sent(other)), "the connection doesn't join the transaction")
			if tc.noConnection {
				for _, ss := range session.ShardSessions {
					assert.NotEqual(t, "40-60", ss.Target.Shard, "the target gets no connection")
				}
			} else {
				assert.Zero(t, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).TransactionId)
			}

			env.exec(t, session, firstShard)
			env.exec(t, session, "commit")
		})
	}
}

// TestUnchangedFlagSetInTransaction: in a transaction, a SET of a list of
// flags that merges to the stored value changes nothing. The probe compares
// it with the connection's whole list and returns the value, so the set goes
// to every reserved connection, and one outside the transaction joins it.
func TestUnchangedFlagSetInTransaction(t *testing.T) {
	env := newSettingsEnv(t)
	first, other := env.primaries["-20"], env.primaries["40-60"]
	session := reservedSession(KsTestSharded)
	session.SetSystemVariable("optimizer_trace", "'enabled=on,one_line=off'")
	env.exec(t, session, bothShards)
	env.exec(t, session, "begin")
	env.exec(t, session, firstShard)
	sent(first)
	sent(other)

	first.SetResults([]*sqltypes.Result{evalResult("one_line=off")})
	env.exec(t, session, "set optimizer_trace = 'one_line=off'")
	assert.Equal(t, []string{
		"select 'one_line=off' from dual where @@optimizer_trace != 'one_line=off'",
		"set optimizer_trace = 'one_line=off'",
	}, sqls(sent(first)))
	assert.Equal(t, []string{"select 1 from dual", "set optimizer_trace = 'one_line=off'"}, sqls(sent(other)))
	assert.NotZero(t, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).TransactionId)
	assert.Equal(t, "'enabled=on,one_line=off'", session.SystemVariables["optimizer_trace"])

	env.exec(t, session, "commit")
}

// TestSetVarInTransaction: in a transaction, a SET of a variable a SET_VAR
// hint carries goes only to the reserved connections already in it. A
// reserved connection outside the transaction catches up before its next
// query instead, so the SET doesn't join it to the transaction, which in
// SINGLE mode would abort it.
func TestSetVarInTransaction(t *testing.T) {
	for _, mode := range []vtgatepb.TransactionMode{vtgatepb.TransactionMode_MULTI, vtgatepb.TransactionMode_SINGLE} {
		t.Run(mode.String(), func(t *testing.T) {
			env := newSettingsEnv(t)
			first, other := env.primaries["-20"], env.primaries["40-60"]
			session := reservedSession(KsTestSharded)
			session.TransactionMode = mode
			session.SetSystemVariable("time_zone", "'+01:00'")
			session.SetSystemVariable("foreign_key_checks", "1")
			env.exec(t, session, bothShards)
			env.exec(t, session, "begin")
			env.exec(t, session, "update user set a = 2 where id = 1")
			sent(first)
			sent(other)

			first.SetResults([]*sqltypes.Result{intResult("0")})
			env.exec(t, session, "set foreign_key_checks = 0")
			assert.Equal(t, []string{"select 0 from dual where @@foreign_key_checks != 0", "set foreign_key_checks = 0"}, sqls(sent(first)))
			assert.Empty(t, sqls(sent(other)), "the connection doesn't join the transaction")
			assert.Zero(t, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).TransactionId)

			env.exec(t, session, "commit")
			env.exec(t, session, otherShard)
			assert.Equal(t, []string{"set foreign_key_checks = 0", "select /*+ SET_VAR(foreign_key_checks=Off) */ 1 from `user` where id = 3"}, sqls(sent(other)))
		})
	}
}

// TestSetVarInSingleTransaction: a SET of a SET_VAR variable writes no data,
// so it counts as a read for a SINGLE transaction. It neither turns a shard
// the transaction only read into a write shard, nor takes the one write shard
// when it joins a connection to check the value.
func TestSetVarInSingleTransaction(t *testing.T) {
	t.Run("a shard the transaction read", func(t *testing.T) {
		env := newSettingsEnv(t)
		first, other := env.primaries["-20"], env.primaries["40-60"]
		session := reservedSession(KsTestSharded)
		session.TransactionMode = vtgatepb.TransactionMode_SINGLE
		session.SetSystemVariable("time_zone", "'+01:00'")
		session.SetSystemVariable("foreign_key_checks", "1")
		env.exec(t, session, bothShards)
		env.exec(t, session, "begin")
		env.exec(t, session, "update user set a = 2 where id = 1")
		env.exec(t, session, otherShard)
		sent(first)
		sent(other)

		first.SetResults([]*sqltypes.Result{intResult("0")})
		env.exec(t, session, "set foreign_key_checks = 0")
		assert.Equal(t, []string{"select 0 from dual where @@foreign_key_checks != 0", "set foreign_key_checks = 0"}, sqls(sent(first)))
		assert.Equal(t, []string{"set foreign_key_checks = 0"}, sqls(sent(other)))
		assert.True(t, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).ReadOnly, "the shard stays a read shard")

		env.exec(t, session, "update user set a = 3 where id = 1")
		env.exec(t, session, "commit")
	})

	t.Run("the connection that checks the value", func(t *testing.T) {
		env := newSettingsEnv(t)
		first, other := env.primaries["-20"], env.primaries["40-60"]
		session := reservedSession(KsTestSharded)
		session.TransactionMode = vtgatepb.TransactionMode_SINGLE
		session.SetSystemVariable("time_zone", "'+01:00'")
		session.SetSystemVariable("foreign_key_checks", "1")
		env.exec(t, session, otherShard)
		env.exec(t, session, firstShard)
		env.exec(t, session, "begin")
		sent(first)
		sent(other)

		first.SetResults([]*sqltypes.Result{intResult("0")})
		env.exec(t, session, "set foreign_key_checks = 0")
		assert.Equal(t, []string{"select 0 from dual where @@foreign_key_checks != 0", "set foreign_key_checks = 0"}, sqls(sent(first)), "the probe joins its connection to the transaction, which checks the value")
		assert.Empty(t, sqls(sent(other)))
		assert.True(t, shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReadOnly, "the check doesn't take the write shard")

		env.exec(t, session, "update user set a = 3 where id = 1")
		env.exec(t, session, "commit")
	})

	// A variable the session doesn't store goes to the probe on the shard of
	// keyspace ID 0, -20 here, which counts as a read too.
	t.Run("the probe before a write on another shard", func(t *testing.T) {
		env := newSettingsEnv(t)
		session := reservedSession(KsTestSharded)
		session.TransactionMode = vtgatepb.TransactionMode_SINGLE
		session.SetSystemVariable("time_zone", "'+01:00'")
		env.exec(t, session, bothShards)
		env.exec(t, session, "begin")

		env.exec(t, session, "set foreign_key_checks = 0")
		env.exec(t, session, "update user set a = 2 where id = 3")
		env.exec(t, session, "commit")
	})

	t.Run("the probe after a write on another shard", func(t *testing.T) {
		env := newSettingsEnv(t)
		session := reservedSession(KsTestSharded)
		session.TransactionMode = vtgatepb.TransactionMode_SINGLE
		session.SetSystemVariable("time_zone", "'+01:00'")
		env.exec(t, session, bothShards)
		env.exec(t, session, "begin")
		env.exec(t, session, "update user set a = 2 where id = 3")

		env.exec(t, session, "set foreign_key_checks = 0")
		env.exec(t, session, "update user set a = 3 where id = 3")
		env.exec(t, session, "commit")
	})
}

// TestSetInSingleTransactionFailsAtProbe: a SET of a variable a SET_VAR hint
// can't carry, in a SINGLE transaction that wrote to another shard, fails at
// the probe as on main. Nothing is sent to the write shard, the session isn't
// reserved, and the next transaction is unaffected.
func TestSetInSingleTransactionFailsAtProbe(t *testing.T) {
	env := newSettingsEnv(t)
	other := env.primaries["40-60"]
	session := econtext.NewAutocommitSession(&vtgatepb.Session{
		TargetString:         KsTestSharded,
		EnableSystemSettings: true,
		TransactionMode:      vtgatepb.TransactionMode_SINGLE,
	})
	env.exec(t, session, "begin")
	env.exec(t, session, "update user set a = 2 where id = 3")
	sent(other)

	err := env.execErr(session, "set time_zone = '+01:00'")
	require.ErrorContains(t, err, "multi-db transaction attempted")
	assert.Empty(t, sqls(sent(other)), "the write shard gets nothing from the set")
	assert.False(t, session.InReservedConn(), "the session isn't reserved")

	env.exec(t, session, "rollback")
	env.exec(t, session, "begin")
	env.exec(t, session, "update user set a = 2 where id = 1")
	env.exec(t, session, "commit")
}

// TestSetVarRefusedInTransaction: in a transaction no reserved connection is
// in yet, a SET of a variable a SET_VAR hint carries joins one reserved
// connection to the transaction to check the value, so a value MySQL refuses
// fails the SET instead of every later query. The other reserved connection
// stays out of the transaction.
func TestSetVarRefusedInTransaction(t *testing.T) {
	for _, mode := range []vtgatepb.TransactionMode{vtgatepb.TransactionMode_MULTI, vtgatepb.TransactionMode_SINGLE} {
		t.Run(mode.String(), func(t *testing.T) {
			env := newSettingsEnv(t)
			first, other := env.primaries["-20"], env.primaries["40-60"]
			session := reservedSession(KsTestSharded)
			session.TransactionMode = mode
			session.SetSystemVariable("time_zone", "'+01:00'")
			session.SetSystemVariable("foreign_key_checks", "1")
			env.exec(t, session, bothShards)
			env.exec(t, session, "begin")
			sent(first)
			sent(other)

			refused := refusal(sqlerror.ERWrongValueForVar, "Variable 'foreign_key_checks' can't be set to the value of 'abc'")
			// MySQL compares 'abc' as 0, so the probe returns it
			first.SetResults([]*sqltypes.Result{evalResult("abc")})
			failSQL(first, "set foreign_key_checks = 'abc'", refused)
			failSQL(other, "set foreign_key_checks = 'abc'", refused)
			require.ErrorContains(t, env.execErr(session, "set foreign_key_checks = 'abc'"), "can't be set to the value")
			checked, untouched := sqls(sent(first)), sqls(sent(other))
			if len(checked) == 0 {
				checked, untouched = untouched, checked
			}
			assert.Equal(t, []string{"select 'abc' from dual where @@foreign_key_checks != 'abc'", "set foreign_key_checks = 'abc'"}, checked, "the probe joins one connection to the transaction, which checks the value")
			assert.Empty(t, untouched, "the other connection doesn't join the transaction")
			assert.Equal(t, "1", session.SystemVariables["foreign_key_checks"])

			env.exec(t, session, firstShard)
			env.exec(t, session, otherShard)
			assert.Equal(t, []string{"select /*+ SET_VAR(foreign_key_checks=On) */ 1 from `user` where id = 1"}, sqls(sent(first)))
			assert.Equal(t, []string{"select /*+ SET_VAR(foreign_key_checks=On) */ 1 from `user` where id = 3"}, sqls(sent(other)))

			env.exec(t, session, "rollback")
			env.exec(t, session, "begin")
			first.SetResults([]*sqltypes.Result{intResult("0")})
			env.exec(t, session, "set foreign_key_checks = 0")
			checked, untouched = sqls(sent(first)), sqls(sent(other))
			if len(checked) == 0 {
				checked, untouched = untouched, checked
			}
			assert.Equal(t, []string{"select 0 from dual where @@foreign_key_checks != 0", "set foreign_key_checks = 0"}, checked)
			assert.Empty(t, untouched, "an accepted value doesn't join the other connection either")
			assert.Equal(t, "0", session.SystemVariables["foreign_key_checks"])
		})
	}
}

// TestTargetedSetInTransaction: a targeted SET in a transaction that hasn't
// reached the target yet evaluates the value on the target first, which
// opens the transaction there with the session's settings, so a value MySQL
// refuses in the transaction doesn't reach it, and the transaction carries
// on after the error. A transaction with no reserved connection can't be
// marked, so a SET with no known outcome there keeps the value.
func TestTargetedSetInTransaction(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reserved bool
	}{
		{name: "settings pool"},
		{name: "reserved connection", reserved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newSettingsEnv(t)
			sbc := env.primaries["40-60"]
			sbc.SettingsPool = !tc.reserved
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded + ":40-60", EnableSystemSettings: true})
			if tc.reserved {
				session.SetReservedConn(true)
				env.exec(t, session, "select 1 from user")
			}
			session.SetSystemVariable("explicit_defaults_for_timestamp", "0")
			env.exec(t, session, "begin")
			sent(sbc)

			sbc.SetResults([]*sqltypes.Result{{}, intResult("1")})
			failSQL(sbc, "set explicit_defaults_for_timestamp = 1", notSettableInTx, notSettableInTx)
			require.ErrorContains(t, env.execErr(session, "set explicit_defaults_for_timestamp = 1"), "within a transaction")
			queries := sqls(sent(sbc))
			require.NotEmpty(t, queries)
			assert.Equal(t, "set explicit_defaults_for_timestamp = 0", queries[0], "the transaction opens with the session's value")
			assert.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])

			env.exec(t, session, "select 1 from user")
			want := []string{"select 1 from `user`"}
			if !tc.reserved {
				want = append([]string{"set explicit_defaults_for_timestamp = 0"}, want...)
			}
			assert.Equal(t, want, sqls(sent(sbc)), "the transaction's connection keeps the session's value")
		})
	}
	t.Run("transaction with no reserved connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		first.SettingsPool = true
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded + ":-20", EnableSystemSettings: true})
		env.exec(t, session, "begin")
		env.exec(t, session, "select 1 from user")
		sent(first)

		first.SetResults([]*sqltypes.Result{evalResult("+01:00")})
		// the pre-queries that reserve the transaction's connection apply it
		failSQL(first, "set time_zone = '+01:00'", nil, deadline())
		require.ErrorContains(t, env.execErr(session, "set time_zone = '+01:00'"), "deadline")
		ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
		require.NotZero(t, ss.TransactionId)
		require.Zero(t, ss.ReservedId)
		assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"], "the transaction may hold it")
	})
	t.Run("corrective set on a target in the transaction", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded + ":-20", EnableSystemSettings: true})
		session.SetReservedConn(true)
		env.exec(t, session, "begin")
		env.exec(t, session, "select 1 from user")
		session.SetSystemVariable("time_zone", "'No/Such_Zone'")
		failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone)
		sent(first)

		// the literal is evaluated in vtgate and stored first, so the
		// target's catch-up sends it and not the refused value
		env.exec(t, session, "set time_zone = '+01:00'")
		assert.Equal(t, []string{"set time_zone = '+01:00'", "set time_zone = '+01:00'"}, sqls(sent(first)))
		assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	})
}

// TestTargetedSetWithOnlyALock: a targeted SET of a stored variable's literal,
// in a session that holds only a lock connection, runs on the target, since
// the lock connection doesn't get the SET and can't check the value.
func TestTargetedSetWithOnlyALock(t *testing.T) {
	env := newSettingsEnv(t)
	other := env.primaries["40-60"]
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
	env.exec(t, session, "select get_lock('l', 1) from dual")
	require.NotNil(t, session.LockSession)
	require.Empty(t, session.ShardSessions)
	session.SetSystemVariable("time_zone", "'+00:00'")
	session.TargetString = KsTestSharded + ":40-60"
	sent(other)

	other.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assert.Contains(t, sqls(sent(other)), "set time_zone = '+01:00'")
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
}

// TestTargetedSetKeyRange: a SET targeted at a key
// range that resolves to several shards is evaluated on the first and runs
// only there. The other shards' connections get the value in their next
// catch-up.
func TestTargetedSetKeyRange(t *testing.T) {
	env := newSettingsEnv(t)
	first, second := env.primaries["-20"], env.primaries["20-40"]
	session := reservedSession(KsTestSharded + "[-40]")
	env.exec(t, session, "select 1 from user")
	firstID := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId
	secondID := shardSessionFor(t, session, "20-40", topodatapb.TabletType_PRIMARY).ReservedId
	sent(first)
	sent(second)

	first.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	assertSent(t, first,
		sentQuery{sql: "select '+01:00' from dual", reservedID: firstID},
		sentQuery{sql: "set time_zone = '+01:00'", reservedID: firstID},
	)
	assertSent(t, second)

	env.exec(t, session, "select 1 from user")
	assert.Equal(t, sentQuery{sql: "set time_zone = '+01:00'", reservedID: secondID}, sent(second)[0])
}

// TestUntargetedSetVarWithoutReservedConnection: a session with no reserved
// connection carries sql_safe_updates in a SET_VAR hint. The probe would run
// without the hint and read the connection's own value, so a SET of a value
// the session stores is decided in vtgate, with no RPC.
func TestUntargetedSetVarWithoutReservedConnection(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
	first.SetResults([]*sqltypes.Result{intResult("1")})
	env.exec(t, session, "set sql_safe_updates = 1")
	require.False(t, session.InReservedConn())
	sent(first)

	env.exec(t, session, "set sql_safe_updates = 0")
	assertNothingSent(t, env)
	assert.Equal(t, "0", session.SystemVariables["sql_safe_updates"])
}

// TestUntargetedSetCorrectsWithoutReservedConnection: a reserved session with
// no connection corrects a value MySQL refuses. The reservation for the
// probe applies the stored value, which MySQL refuses, and so does the one
// for select 1, so the value is decided in vtgate. The next reservation
// applies the correction.
func TestUntargetedSetCorrectsWithoutReservedConnection(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
	first.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
	env.exec(t, session, "set time_zone = 'No/Such_Zone'")
	sent(first)

	failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone, noSuchZone)
	env.exec(t, session, "set time_zone = '+00:00'")
	assertSent(t, first,
		sentQuery{sql: "set time_zone = 'No/Such_Zone'"},
		sentQuery{sql: "set time_zone = 'No/Such_Zone'"},
	)
	assert.Equal(t, "'+00:00'", session.SystemVariables["time_zone"])

	env.exec(t, session, "select 1 from user where id = 1")
	ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
	assertSent(t, first,
		sentQuery{sql: "set time_zone = '+00:00'"},
		sentQuery{sql: "select 1 from `user` where id = 1", reservedID: ss.ReservedId},
	)
}

// TestUntargetedSetOfEqualSpelling: in a transaction, a reserved connection
// holds the session's explicit_defaults_for_timestamp. A SET of another
// spelling of the value goes to the probe, which MySQL answers with no row,
// so nothing else is sent, and the session keeps its value. A set would fail
// with 1766 in the transaction.
func TestUntargetedSetOfEqualSpelling(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	session := reservedSession(KsTestSharded)
	session.SetSystemVariable("explicit_defaults_for_timestamp", "0")
	env.exec(t, session, "begin")
	env.exec(t, session, firstShard)
	ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
	sent(first)

	first.SetResults([]*sqltypes.Result{{}})
	env.exec(t, session, "set explicit_defaults_for_timestamp = 'off'")
	assertSent(t, first, sentQuery{sql: "select 'off' from dual where @@explicit_defaults_for_timestamp != 'off'", reservedID: ss.ReservedId})
	assert.Equal(t, "0", session.SystemVariables["explicit_defaults_for_timestamp"])
	env.exec(t, session, "rollback")
}

// TestUntargetedSetRefusedByProbe: a reserved session with no connection
// runs the probe on the tablet's settings pool. MySQL refuses to compare
// @@time_zone, a utf8mb3 value, with a 4-byte character, and select 1 runs
// with the session's settings, so the SET fails with the probe's error and
// keeps the stored value.
func TestUntargetedSetRefusedByProbe(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	first.SettingsPool = true
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
	first.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	require.True(t, session.InReservedConn())
	sent(first)

	probe := "select '🕐' from dual where @@time_zone != '🕐'"
	failSQL(first, probe, refusal(sqlerror.ERCantAggregate2Collations, "Illegal mix of collations (utf8mb3_general_ci,SYSCONST) and (utf8mb4_0900_ai_ci,COERCIBLE) for operation '<>'"))
	require.ErrorContains(t, env.execErr(session, "set time_zone = '🕐'"), "Illegal mix of collations")
	assertSent(t, first,
		sentQuery{sql: "set time_zone = '+01:00'"},
		sentQuery{sql: probe},
		sentQuery{sql: "set time_zone = '+01:00'"},
		sentQuery{sql: "select 1 from dual"},
	)
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
}

// TestUntargetedSetNullBindKeepsValue: a bind variable that evaluates to NULL
// goes to the probe, which stores nothing for it, so the stored value stays.
func TestUntargetedSetNullBindKeepsValue(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
	first.SetResults([]*sqltypes.Result{evalResult("+01:00")})
	env.exec(t, session, "set time_zone = '+01:00'")
	sent(first)

	// The catch-up's set and the probe each take a result; the probe's has
	// no rows, as MySQL returns for NULL.
	first.SetResults([]*sqltypes.Result{{}, {}})
	_, err := env.executor.Execute(env.ctx, nil, "TestSettingsCatchup", session, "set time_zone = :tz", map[string]*querypb.BindVariable{"tz": sqltypes.NullBindVariable}, false)
	require.NoError(t, err)
	assert.Contains(t, sent(first), sentQuery{sql: "select :tz from dual where @@time_zone != :tz", reservedID: shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId}, "a NULL value goes to the probe")
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
}

// TestUntargetedSetRunsAfterRefusedCatchUp: a connection that was behind
// catches up before the SET's probe and before its set. When MySQL refuses
// another variable, the probe and the set run anyway, as a SET doesn't
// depend on it, and the connection stays behind, so its next catch-up sends
// the refused variable again.
func TestUntargetedSetRunsAfterRefusedCatchUp(t *testing.T) {
	env := newSettingsEnv(t)
	session := reservedSession(KsTestSharded)
	first := env.primaries["-20"]
	env.exec(t, session, firstShard)
	ss := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
	session.SetSystemVariable("default_week_format", "1")
	env.exec(t, session, firstShard)
	// a value stored while no connection checked it leaves -20 behind
	session.SetSystemVariable("time_zone", "'No/Such_Zone'")
	sent(first)

	failSQL(first, "set default_week_format = 2, time_zone = 'No/Such_Zone'", noSuchZone)
	failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone, noSuchZone)
	first.SetResults([]*sqltypes.Result{intResult("2")})
	env.exec(t, session, "set default_week_format = 2")
	assertSent(t, first,
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: ss.ReservedId},
		sentQuery{sql: "select 2 from dual where @@default_week_format != 2", reservedID: ss.ReservedId},
		sentQuery{sql: "set default_week_format = 2, time_zone = 'No/Such_Zone'", reservedID: ss.ReservedId},
		sentQuery{sql: "set default_week_format = 2", reservedID: ss.ReservedId},
		sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: ss.ReservedId},
		sentQuery{sql: "set default_week_format = 2", reservedID: ss.ReservedId},
	)
	assert.Equal(t, "2", session.SystemVariables["default_week_format"])
	assert.Empty(t, uncertainOf(ss))

	failSQL(first, "set default_week_format = 2, time_zone = 'No/Such_Zone'", noSuchZone)
	failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone)
	require.ErrorContains(t, env.execErr(session, firstShard), "Unknown or incorrect time zone", "a query that uses the settings still fails")
	sent(first)

	failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone)
	first.SetResults([]*sqltypes.Result{evalResult("+00:00")})
	env.exec(t, session, "set time_zone = '+00:00'")
	assert.Equal(t, []string{"set time_zone = 'No/Such_Zone'", "select '+00:00' from dual where @@time_zone != '+00:00'", "set time_zone = '+00:00'", "set time_zone = '+00:00'"}, sqls(sent(first)))
	assert.Empty(t, uncertainOf(ss))
	env.exec(t, session, firstShard)
	assert.Len(t, sent(first), 1, "the connection is caught up")
}

// TestUntargetedSetVarSendsToReservedConnections: a SET of a variable a
// SET_VAR hint carries is sent to the reserved connections, so MySQL checks
// it there, and not to a transaction with no
// reserved connection, which isn't reserved for it. A session with none of
// them only stores it, as the hint carries it.
func TestUntargetedSetVarSendsToReservedConnections(t *testing.T) {
	const probe = "select 'bogus=on' from dual where @@optimizer_switch != 'bogus=on'"
	bogus := refusal(sqlerror.ERWrongValueForVar, "Variable 'optimizer_switch' can't be set to the value of 'bogus=on'")

	t.Run("refused by a reserved connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		session, first, other := twoShardSession(t, env, false)
		firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
		sent(firstSbc)

		firstSbc.SetResults([]*sqltypes.Result{evalResult("bogus=on")})
		failSQL(otherSbc, "set optimizer_switch = 'bogus=on'", bogus)
		require.ErrorContains(t, env.execErr(session, "set optimizer_switch = 'bogus=on'"), "can't be set to the value")
		assert.Equal(t, []sentQuery{
			{sql: probe, reservedID: first.ReservedId},
			{sql: "set optimizer_switch = 'bogus=on'", reservedID: first.ReservedId},
		}, sent(firstSbc))
		assertSent(t, otherSbc, sentQuery{sql: "set optimizer_switch = 'bogus=on'", reservedID: other.ReservedId})
		assert.NotContains(t, session.SystemVariables, "optimizer_switch")
		// -20 accepted the value the session doesn't store, and 40-60
		// refused it.
		assert.Equal(t, map[string]int64{"optimizer_switch": 0}, uncertainOf(first))
		assert.Empty(t, uncertainOf(other))
	})
	t.Run("transaction with no reserved connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "begin")
		env.exec(t, session, firstShard)
		require.Zero(t, shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId)
		sent(first)

		first.SetResults([]*sqltypes.Result{evalResult("index_merge=off")})
		env.exec(t, session, "set optimizer_switch = 'index_merge=off'")
		assert.Len(t, sent(first), 1, "only the probe")
		assert.False(t, session.InReservedConn())
		assert.Equal(t, "'index_merge=off'", session.SystemVariables["optimizer_switch"])
		env.exec(t, session, "commit")
	})
}

// TestSetVarFlagsReplaceUncheckedList: in a session that isn't reserved, no
// statement checks a list of flags, which goes only in a SET_VAR hint, and
// MySQL ignores the whole hint when one flag is bad. So a SET replaces the
// stored list, as on main, and a bad flag doesn't outlive the next SET.
func TestSetVarFlagsReplaceUncheckedList(t *testing.T) {
	setTwice := func(t *testing.T, env *settingsEnv, session *econtext.SafeSession) {
		first := env.primaries["-20"]
		for _, value := range []string{"bogus=on", "index_merge=off"} {
			first.SetResults([]*sqltypes.Result{evalResult(value)})
			env.exec(t, session, "set optimizer_switch = '"+value+"'")
		}
		assert.False(t, session.InReservedConn())
		assert.Equal(t, "'index_merge=off'", session.SystemVariables["optimizer_switch"])
		sent(first)
	}
	hint := "select /*+ SET_VAR(optimizer_switch = 'index_merge=off') */ 1 from `user` where id = 1"
	t.Run("no connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		setTwice(t, env, session)
		env.exec(t, session, firstShard)
		assertSent(t, env.primaries["-20"], sentQuery{sql: hint})
	})
	t.Run("transaction with no reserved connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "begin")
		env.exec(t, session, firstShard)
		setTwice(t, env, session)
		env.exec(t, session, firstShard)
		stmts := sqls(sent(env.primaries["-20"]))
		require.Len(t, stmts, 1)
		assert.Equal(t, hint, stmts[0])
		env.exec(t, session, "commit")
	})
	t.Run("only a lock connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "select get_lock('l', 1) from dual")
		lockID := session.LockSession.ReservedId
		setTwice(t, env, session)
		env.exec(t, session, "select release_lock('l') from dual")
		assertSent(t, env.primaries["-20"],
			sentQuery{sql: "set optimizer_switch = 'default,index_merge=off'", reservedID: lockID},
			sentQuery{sql: "select release_lock('l') from dual", reservedID: lockID},
		)
	})
	t.Run("lock function between SETs", func(t *testing.T) {
		// MySQL merges a list into the lock connection's, so the catch-up of
		// a replaced list starts over with the default command
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "select get_lock('l', 1) from dual")
		lockID := session.LockSession.ReservedId
		first.SetResults([]*sqltypes.Result{evalResult("index_merge=off")})
		env.exec(t, session, "set optimizer_switch = 'index_merge=off'")
		env.exec(t, session, "select is_used_lock('l') from dual")
		first.SetResults([]*sqltypes.Result{evalResult("mrr=off")})
		env.exec(t, session, "set optimizer_switch = 'mrr=off'")
		assert.Equal(t, "'mrr=off'", session.SystemVariables["optimizer_switch"])
		sent(first)
		env.exec(t, session, "select release_lock('l') from dual")
		assertSent(t, first,
			sentQuery{sql: "set optimizer_switch = 'default,mrr=off'", reservedID: lockID},
			sentQuery{sql: "select release_lock('l') from dual", reservedID: lockID},
		)
	})
}

// TestLockConnectionCatchesUpAfterSet: an untargeted SET doesn't send to the
// lock connection. The lock connection catches up before its next lock
// function. A value MySQL refuses there doesn't fail the lock function, so
// release_lock() still releases the lock. The connection stays behind, so the
// next lock function tries the catch-up again.
func TestLockConnectionCatchesUpAfterSet(t *testing.T) {
	t.Run("shard sessions", func(t *testing.T) {
		env := newSettingsEnv(t)
		session, _, _ := twoShardSession(t, env, false)
		firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
		session.SetSystemVariable("time_zone", "'+01:00'")
		env.exec(t, session, bothShards)
		env.exec(t, session, "select get_lock('l', 1) from dual")
		lockID := session.LockSession.ReservedId
		sent(firstSbc)

		firstSbc.SetResults([]*sqltypes.Result{evalResult("+02:00")})
		failSQL(otherSbc, "set time_zone = '+02:00'", refusal(sqlerror.ERUnknownTimeZone, "Unknown or incorrect time zone: '+02:00'"))
		require.ErrorContains(t, env.execErr(session, "set time_zone = '+02:00'"), "Unknown or incorrect time zone")
		assert.NotContains(t, sent(firstSbc), sentQuery{sql: "set time_zone = '+02:00'", reservedID: lockID})
		assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
		assert.Empty(t, uncertainOf(session.LockSession))

		// -20 accepted the refused SET's value, so the probe follows its
		// catch-up's set
		firstSbc.SetResults([]*sqltypes.Result{{}, evalResult("+03:00")})
		env.exec(t, session, "set time_zone = '+03:00'")
		assert.NotContains(t, sent(firstSbc), sentQuery{sql: "set time_zone = '+03:00'", reservedID: lockID})
		env.exec(t, session, "select release_lock('l') from dual")
		assertSent(t, firstSbc,
			sentQuery{sql: "set time_zone = '+03:00'", reservedID: lockID},
			sentQuery{sql: "select release_lock('l') from dual", reservedID: lockID},
		)
	})
	t.Run("only a lock connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "select get_lock('l', 1) from dual")
		lockID := session.LockSession.ReservedId
		sent(first)

		first.SetResults([]*sqltypes.Result{evalResult("No/Such_Zone")})
		env.exec(t, session, "set time_zone = 'No/Such_Zone'")
		assertSent(t, first, sentQuery{sql: noSuchZoneProbe})
		assert.Equal(t, "'No/Such_Zone'", session.SystemVariables["time_zone"])

		failSQL(first, "set time_zone = 'No/Such_Zone'", noSuchZone, noSuchZone)
		env.exec(t, session, "select is_used_lock('l') from dual")
		assertSent(t, first,
			sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: lockID},
			sentQuery{sql: "select is_used_lock('l') from dual", reservedID: lockID},
		)
		env.exec(t, session, "select release_lock('l') from dual")
		assertSent(t, first,
			sentQuery{sql: "set time_zone = 'No/Such_Zone'", reservedID: lockID},
			sentQuery{sql: "select release_lock('l') from dual", reservedID: lockID},
		)
	})
	t.Run("settings pool transaction", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "select get_lock('l', 1) from dual")
		lockID := session.LockSession.ReservedId
		first.SettingsPool = true
		env.exec(t, session, "begin")
		env.exec(t, session, "select 1 from user where id = 1")
		require.Zero(t, shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY).ReservedId)
		sent(first)

		// no reserved shard connection checks a value SET_VAR carries
		first.SetResults([]*sqltypes.Result{evalResult("bogus=on")})
		env.exec(t, session, "set optimizer_switch = 'bogus=on'")
		assert.Equal(t, "'bogus=on'", session.SystemVariables["optimizer_switch"])

		bogus := refusal(sqlerror.ERWrongValueForVar, "Variable 'optimizer_switch' can't be set to the value of 'bogus=on'")
		failSQL(first, "set optimizer_switch = 'bogus=on'", bogus, bogus)
		sent(first)
		env.exec(t, session, "select is_used_lock('l') from dual")
		assertSent(t, first,
			sentQuery{sql: "set optimizer_switch = 'bogus=on'", reservedID: lockID},
			sentQuery{sql: "select is_used_lock('l') from dual", reservedID: lockID},
		)
		env.exec(t, session, "select release_lock('l') from dual")
		assertSent(t, first,
			sentQuery{sql: "set optimizer_switch = 'bogus=on'", reservedID: lockID},
			sentQuery{sql: "select release_lock('l') from dual", reservedID: lockID},
		)
	})
}

// TestSetRefusedWithoutPrivilege: MySQL refuses a set of
// min_examined_row_limit with 1227 for a user without the privilege to set
// it. A refusal with any MySQL error applies nothing, so the shard
// connections keep working with no catch-up, and the lock function runs
// after a refused catch-up, so release_lock() releases the lock.
func TestSetRefusedWithoutPrivilege(t *testing.T) {
	denied := refusal(sqlerror.ERSpecifiedAccessDenied, "Access denied; you need (at least one of) the SYSTEM_VARIABLES_ADMIN or SESSION_VARIABLES_ADMIN privilege(s) for this operation")
	t.Run("shard connections", func(t *testing.T) {
		env := newSettingsEnv(t)
		session, first, other := twoShardSession(t, env, false)
		firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]

		firstSbc.SetResults([]*sqltypes.Result{intResult("10")})
		failSQL(firstSbc, "set min_examined_row_limit = 10", denied)
		failSQL(otherSbc, "set min_examined_row_limit = 10", denied)
		require.ErrorContains(t, env.execErr(session, "set min_examined_row_limit = 10"), "Access denied")
		assert.NotContains(t, session.SystemVariables, "min_examined_row_limit")
		sent(firstSbc)
		sent(otherSbc)

		env.exec(t, session, bothShards)
		assertSent(t, firstSbc, sentQuery{sql: bothSelect, reservedID: first.ReservedId})
		assertSent(t, otherSbc, sentQuery{sql: bothSelect, reservedID: other.ReservedId})
	})
	t.Run("only a lock connection", func(t *testing.T) {
		env := newSettingsEnv(t)
		first := env.primaries["-20"]
		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
		env.exec(t, session, "select get_lock('l', 1) from dual")
		lockID := session.LockSession.ReservedId

		first.SetResults([]*sqltypes.Result{intResult("10")})
		env.exec(t, session, "set min_examined_row_limit = 10")
		assert.Equal(t, "10", session.SystemVariables["min_examined_row_limit"])
		sent(first)

		failSQL(first, "set min_examined_row_limit = 10", denied)
		env.exec(t, session, "select release_lock('l') from dual")
		assertSent(t, first,
			sentQuery{sql: "set min_examined_row_limit = 10", reservedID: lockID},
			sentQuery{sql: "select release_lock('l') from dual", reservedID: lockID},
		)
	})
	t.Run("a connection behind", func(t *testing.T) {
		env := newSettingsEnv(t)
		session, first, other := twoShardSession(t, env, false)
		firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
		// as a SET targeted at -20 leaves it
		session.SetSystemVariable("time_zone", "'+01:00'")
		first.SettingsVersion = session.SettingsVersion

		firstSbc.SetResults([]*sqltypes.Result{intResult("10")})
		failSQL(firstSbc, "set min_examined_row_limit = 10", denied)
		failSQL(otherSbc, "set min_examined_row_limit = 10, time_zone = '+01:00'", denied)
		// the catch-up's set and the SET's own, which runs after the refusal
		failSQL(otherSbc, "set min_examined_row_limit = 10", denied, denied)
		require.ErrorContains(t, env.execErr(session, "set min_examined_row_limit = 10"), "Access denied")
		assert.NotContains(t, session.SystemVariables, "min_examined_row_limit")
		assert.Empty(t, uncertainOf(other))
		sent(firstSbc)
		sent(otherSbc)

		env.exec(t, session, bothShards)
		assertSent(t, firstSbc, sentQuery{sql: bothSelect, reservedID: first.ReservedId})
		assertSent(t, otherSbc, sentQuery{sql: bothSelect, reservedID: other.ReservedId})
	})
	// A shard that refused the set isn't marked when another shard may hold
	// the value, so a later query there doesn't reset a value it never took.
	for name, otherErr := range map[string]error{"a deadline on another shard": deadline(), "another shard accepts": nil} {
		t.Run(name, func(t *testing.T) {
			env := newSettingsEnv(t)
			session, first, other := twoShardSession(t, env, false)
			firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]

			firstSbc.SetResults([]*sqltypes.Result{intResult("10")})
			failSQL(firstSbc, "set min_examined_row_limit = 10", denied)
			if otherErr != nil {
				failSQL(otherSbc, "set min_examined_row_limit = 10", otherErr)
			}
			require.ErrorContains(t, env.execErr(session, "set min_examined_row_limit = 10"), "Access denied")
			assert.Empty(t, uncertainOf(first))
			sent(firstSbc)
			sent(otherSbc)

			// MySQL refuses the reset too, so with a mark every query fails
			// there, and a corrective SET sends nothing to clear it.
			failSQL(firstSbc, "set min_examined_row_limit = default", denied, denied)
			firstSbc.SetResults([]*sqltypes.Result{{}})
			env.exec(t, session, "set min_examined_row_limit = 0")
			sent(firstSbc)
			sent(otherSbc)
			if otherErr != nil {
				// MySQL refuses the timed-out shard's reset as it refused the
				// set, whatever the value, so the reset drops its mark.
				failSQL(otherSbc, "set min_examined_row_limit = default", denied, denied)
			}
			for range 2 {
				env.exec(t, session, bothShards)
				assertSent(t, firstSbc, sentQuery{sql: bothSelect, reservedID: first.ReservedId})
				if otherErr != nil {
					assert.Empty(t, uncertainOf(other))
					assert.Contains(t, sqls(sent(otherSbc)), bothSelect)
				} else {
					sent(otherSbc)
				}
			}
		})
	}
	// MySQL refuses the set alone on a shard that was behind, then the rest
	// of its catch-up times out, so the shard's error is the deadline. The
	// set's mark there drops when MySQL refuses the reset too.
	t.Run("a refusal then a deadline on one shard", func(t *testing.T) {
		env := newSettingsEnv(t)
		session, first, other := twoShardSession(t, env, false)
		firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
		// as a SET targeted at -20 leaves it
		session.SetSystemVariable("time_zone", "'+01:00'")
		first.SettingsVersion = session.SettingsVersion

		firstSbc.SetResults([]*sqltypes.Result{intResult("10")})
		failSQL(firstSbc, "set min_examined_row_limit = 10", denied)
		failSQL(otherSbc, "set min_examined_row_limit = 10, time_zone = '+01:00'", denied)
		failSQL(otherSbc, "set min_examined_row_limit = 10", denied)
		failSQL(otherSbc, "set time_zone = '+01:00'", deadline())
		require.Error(t, env.execErr(session, "set min_examined_row_limit = 10"))
		sent(firstSbc)
		sent(otherSbc)

		failSQL(otherSbc, "set min_examined_row_limit = default", denied, denied)
		failSQL(otherSbc, "set min_examined_row_limit = default, time_zone = '+01:00'", denied, denied)
		for range 2 {
			env.exec(t, session, bothShards)
			assertSent(t, firstSbc, sentQuery{sql: bothSelect, reservedID: first.ReservedId})
			assert.NotContains(t, uncertainOf(other), "min_examined_row_limit")
			assert.Contains(t, sqls(sent(otherSbc)), bothSelect)
		}
	})
}

// TestReleaseLockAfterEchoedRefusal: MySQL's refusal of a value quotes it, so
// a value that looks like a lost connection's error number doesn't make the
// lock connection's refused catch-up look like a lost connection, and the
// lock function still runs on the connection that holds the lock.
func TestReleaseLockAfterEchoedRefusal(t *testing.T) {
	env := newSettingsEnv(t)
	first := env.primaries["-20"]
	session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded, EnableSystemSettings: true})
	env.exec(t, session, "select get_lock('l', 1) from dual")
	lockID := session.LockSession.ReservedId
	value := "'(errno 2013) (sqlstate HY000)'"
	first.SetResults([]*sqltypes.Result{evalResult("(errno 2013) (sqlstate HY000)")})
	env.exec(t, session, "set time_zone = "+value)
	sent(first)

	setSQL := "set time_zone = " + value
	failSQL(first, setSQL, vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, "Unknown or incorrect time zone: "+value+" (errno 1298) (sqlstate HY000) (CallerID: user): Sql: \""+setSQL+"\", BindVars: {}"))
	env.exec(t, session, "select release_lock('l') from dual")
	assertSent(t, first,
		sentQuery{sql: setSQL, reservedID: lockID},
		sentQuery{sql: "select release_lock('l') from dual", reservedID: lockID},
	)
}

// TestShardConnectionAfterEchoedRefusal: a shard connection that is behind
// on a value that looks like a lost connection's error number keeps its
// reservation when MySQL refuses the value in its catch-up, so its temporary
// tables survive.
func TestShardConnectionAfterEchoedRefusal(t *testing.T) {
	env := newSettingsEnv(t)
	session, first, other := twoShardSession(t, env, false)
	firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
	value := "'(errno 2013) (sqlstate HY000)'"
	// as a SET targeted at -20 leaves it
	session.SetSystemVariable("time_zone", value)
	first.SettingsVersion = session.SettingsVersion
	otherID := other.ReservedId
	reserves := otherSbc.ReserveCount.Load()

	setSQL := "set time_zone = " + value
	failSQL(otherSbc, setSQL, vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, "Unknown or incorrect time zone: "+value+" (errno 1298) (sqlstate HY000) (CallerID: user): Sql: \""+setSQL+"\", BindVars: {}"))
	require.ErrorContains(t, env.execErr(session, bothShards), "Unknown or incorrect time zone")
	assertSent(t, otherSbc, sentQuery{sql: setSQL, reservedID: otherID})
	assert.Equal(t, otherID, shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY).ReservedId)
	assert.Equal(t, reserves, otherSbc.ReserveCount.Load(), "the connection isn't replaced")
	sent(firstSbc)
}

// TestSetUnknownOnOneShard: during an upgrade, shards can run MySQL versions
// with different variables. MySQL 8.4 has no show_old_temporals, and refuses
// a set of it with 1193 whatever the value, `default` included, so the shard
// that refused it isn't marked, and the queries on both shards keep working.
// A shard that took the value resets it before its next query. A shard that
// timed out on the set and then refuses the reset with 1193 couldn't have
// taken the value either, so its mark drops.
func TestSetUnknownOnOneShard(t *testing.T) {
	unknown := refusal(sqlerror.ERUnknownSystemVariable, "Unknown system variable 'show_old_temporals'")
	for name, otherErr := range map[string]error{"the other shard accepts": nil, "the other shard times out": deadline()} {
		t.Run(name, func(t *testing.T) {
			env := newSettingsEnv(t)
			session, first, other := twoShardSession(t, env, false)
			firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]

			failSQL(firstSbc, "set show_old_temporals = 1", unknown)
			if otherErr != nil {
				failSQL(otherSbc, "set show_old_temporals = 1", otherErr)
				failSQL(otherSbc, "set show_old_temporals = default", unknown, unknown)
			}
			require.ErrorContains(t, env.execErr(session, "set show_old_temporals = 1"), "Unknown system variable")
			assert.Empty(t, uncertainOf(first))
			sent(firstSbc)
			sent(otherSbc)

			for range 2 {
				env.exec(t, session, bothShards)
				assertSent(t, firstSbc, sentQuery{sql: bothSelect, reservedID: first.ReservedId})
				assert.Contains(t, sqls(sent(otherSbc)), bothSelect)
				assert.Empty(t, uncertainOf(other))
			}
		})
	}
}

// TestSavepointSkipsCatchUp: a savepoint statement in a transaction runs on
// each shard's connection without its catch-up, so a shard whose MySQL
// refuses the session's value still runs it, and a ROLLBACK TO SAVEPOINT
// leaves no shard with writes the rollback undid on the others. The catch-up
// comes with the next query.
func TestSavepointSkipsCatchUp(t *testing.T) {
	for _, tc := range []struct{ query, sent string }{
		{"rollback to savepoint sp", "rollback to sp"},
		{"savepoint sp2", "savepoint sp2"},
		{"release savepoint sp", "release savepoint sp"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			env := newSettingsEnv(t)
			firstSbc, otherSbc := env.primaries["-20"], env.primaries["40-60"]
			session := reservedSession(KsTestSharded)
			env.exec(t, session, "begin")
			env.exec(t, session, "savepoint sp")
			env.exec(t, session, bothShards)
			first := shardSessionFor(t, session, "-20", topodatapb.TabletType_PRIMARY)
			other := shardSessionFor(t, session, "40-60", topodatapb.TabletType_PRIMARY)
			require.NotZero(t, other.ReservedId)
			require.NotZero(t, other.TransactionId)
			// as a SET targeted at -20 leaves it
			session.SetSystemVariable("time_zone", "'No/Such_Zone'")
			first.SettingsVersion = session.SettingsVersion
			sent(firstSbc)
			sent(otherSbc)

			failSQL(otherSbc, "set time_zone = 'No/Such_Zone'", noSuchZone)
			env.exec(t, session, tc.query)
			assertSent(t, firstSbc, sentQuery{sql: tc.sent, reservedID: first.ReservedId})
			assertSent(t, otherSbc, sentQuery{sql: tc.sent, reservedID: other.ReservedId})

			require.ErrorContains(t, env.execErr(session, bothShards), "Unknown or incorrect time zone")
			assert.Equal(t, []string{"set time_zone = 'No/Such_Zone'"}, sqls(sent(otherSbc)), "the next query catches up")
		})
	}
}
