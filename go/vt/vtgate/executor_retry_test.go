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

package vtgate

import (
	"cmp"
	"context"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

const (
	multiShardAutocommitUpdate = "update /*vt+ MULTI_SHARD_AUTOCOMMIT=1 */ `user` set a = a + 1"
	multiShardUpdate           = "update `user` set a = a + 1"

	// The shard that rejects the statement, and one of the seven others.
	deniedShard = "-20"
	otherShard  = "40-60"
)

func newDeniedTablesError() error {
	return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "disallowed due to rule: enforce denied tables")
}

// runWithShards calls f with an executor and the connections of the sharded
// test keyspace, by shard. Time is faked, as a retry waits for a new vschema.
func runWithShards(t *testing.T, config ExecutorConfig, f func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn)) {
	synctest.Test(t, func(t *testing.T) {
		oldTimeout := vschemaWaitTimeout
		vschemaWaitTimeout = 500 * time.Millisecond
		t.Cleanup(func() { vschemaWaitTimeout = oldTimeout })

		conns := make(map[string]*sandboxconn.SandboxConn)
		executor, ctx := createExecutorEnvCallback(t, config, func(shard, ks string, _ topodatapb.TabletType, conn *sandboxconn.SandboxConn) {
			if ks == KsTestSharded {
				conns[shard] = conn
			}
		})
		f(t, ctx, executor, conns)
	})
}

// countRuns returns how often a shard got the statement of the test, not
// counting the queries that VTGate adds.
func countRuns(conn *sandboxconn.SandboxConn) int {
	count := 0
	for _, query := range conn.GetQueries() {
		switch verb, _, _ := strings.Cut(query.Sql, " "); verb {
		case "savepoint", "rollback", "explain":
		default:
			count++
		}
	}
	return count
}

// TestDeniedTablesRetry checks that VTGate runs a statement again after a
// denied-tables error only if no shard may have kept its effects.
func TestDeniedTablesRetry(t *testing.T) {
	const ddl = "alter table `user` add column extra int"
	const vexplain = "vexplain all select id from `user`"

	testCases := []struct {
		name    string
		target  string // the sharded keyspace if empty
		prepare string // runs before the statement if set
		sql     string
		denyAll bool
		// otherErr is the error of the shards that don't deny the table.
		otherErr      vtrpcpb.Code
		wantRuns      int
		wantRollbacks int
		wantErrs      []string
	}{{
		name:     "autocommitted on the other shards",
		sql:      multiShardAutocommitUpdate,
		wantRuns: 1,
		wantErrs: []string{vterrors.PartialExecCommitted, "enforce denied tables"},
	}, {
		name:     "autocommit with an unknown outcome on the other shards",
		sql:      multiShardAutocommitUpdate,
		otherErr: vtrpcpb.Code_DEADLINE_EXCEEDED,
		wantRuns: 1,
		wantErrs: []string{"enforce denied tables", "DEADLINE_EXCEEDED"},
	}, {
		// The error code of the denied-tables error is no proof on its own.
		name:     "autocommit with a failed precondition on the other shards",
		sql:      multiShardAutocommitUpdate,
		otherErr: vtrpcpb.Code_FAILED_PRECONDITION,
		wantRuns: 1,
		wantErrs: []string{"enforce denied tables", "FAILED_PRECONDITION"},
	}, {
		// This error makes VTGate roll back, which resets the session's autocommit state.
		name:     "autocommit aborted on the other shards",
		sql:      multiShardAutocommitUpdate,
		otherErr: vtrpcpb.Code_ABORTED,
		wantRuns: 1,
		wantErrs: []string{"enforce denied tables", "ABORTED"},
	}, {
		name:     "autocommit denied by every shard",
		sql:      multiShardAutocommitUpdate,
		denyAll:  true,
		wantRuns: 2,
	}, {
		name:          "rolled back on the other shards",
		sql:           multiShardUpdate,
		wantRuns:      2,
		wantRollbacks: 1,
	}, {
		// VTGate rolls back while it runs the statement, not after it. The other
		// shards fail when the transaction starts, so only the retry counts.
		name:     "transaction aborted on the other shards",
		sql:      multiShardUpdate,
		otherErr: vtrpcpb.Code_ABORTED,
		wantRuns: 1,
	}, {
		name:     "DDL applied on the other shards",
		sql:      ddl,
		wantRuns: 1,
		wantErrs: []string{"enforce denied tables"},
	}, {
		name:     "DDL denied by every shard",
		sql:      ddl,
		denyAll:  true,
		wantRuns: 2,
	}, {
		name:     "read that isn't a SELECT statement",
		sql:      vexplain,
		wantRuns: 2,
	}, {
		name:     "SHOW on every shard",
		target:   KsTestSharded + "[-]",
		sql:      "show tables",
		wantRuns: 2,
	}, {
		name:     "prepared read",
		prepare:  "prepare s1 from 'select id from `user`'",
		sql:      "execute s1",
		wantRuns: 2,
	}, {
		name:     "prepared DML autocommitted on the other shards",
		prepare:  "prepare s1 from '" + multiShardAutocommitUpdate + "'",
		sql:      "execute s1",
		wantRuns: 1,
		wantErrs: []string{vterrors.PartialExecCommitted, "enforce denied tables"},
	}, {
		name:     "prepared DDL applied on the other shards",
		prepare:  "prepare s1 from '" + ddl + "'",
		sql:      "execute s1",
		wantRuns: 1,
		wantErrs: []string{"enforce denied tables"},
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
				session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: cmp.Or(tc.target, KsTestSharded)})
				if tc.prepare != "" {
					_, err := executorExecSession(ctx, executor, session, tc.prepare, nil)
					require.NoError(t, err)
				}

				for shard, conn := range conns {
					conn.ClearQueries()
					switch {
					case shard == deniedShard || tc.denyAll:
						conn.EphemeralShardErr = newDeniedTablesError()
					case tc.otherErr != vtrpcpb.Code_OK:
						conn.MustFailCodes[tc.otherErr] = 1
					}
				}

				_, err := executorExecSession(ctx, executor, session, tc.sql, nil)
				if len(tc.wantErrs) == 0 {
					require.NoError(t, err)
				}
				for _, wantErr := range tc.wantErrs {
					require.ErrorContains(t, err, wantErr)
					assert.NotContains(t, err.Error(), vterrors.PartialLookupExecCommitted)
				}

				assert.Equal(t, tc.wantRuns, countRuns(conns[otherShard]), "runs on the other shard")
				assert.EqualValues(t, tc.wantRollbacks, conns[otherShard].RollbackCount.Load(), "rollbacks on the other shard")
				assert.False(t, session.InTransaction())
			})
		})
	}
}

// TestDeniedTablesRetryQueryText checks that an error that only repeats the text
// of the denied-tables rule, for example because the query has it in a value,
// doesn't count as proof that the shard didn't run the write.
func TestDeniedTablesRetryQueryText(t *testing.T) {
	const (
		oneShard = KsTestSharded + ":" + otherShard
		update   = "update `user` set a = '%s', n = n + 1 where id in (1, 2)"
	)
	testCases := []struct {
		name   string
		target string
		sql    string // with verbs for the text
		code   vtrpcpb.Code
		// errText is the error of the shards, as a tablet writes it, with verbs
		// for the query and the text.
		errText string
		// truncateLen is the length to which the tablet cuts the error, if set.
		truncateLen int
		// denied is whether one shard denies the table.
		denied bool
	}{{
		name:    "lost connection and a denied shard",
		target:  KsTestSharded,
		sql:     "update /*vt+ MULTI_SHARD_AUTOCOMMIT=1 */ `user` set a = '%s'",
		code:    vtrpcpb.Code_CANCELED,
		errText: "EOF (errno 2013) (sqlstate HY000): Sql: %[1]q, BindVars: {}",
		denied:  true,
	}, {
		name:    "lost connection on a single shard",
		target:  oneShard,
		sql:     update,
		code:    vtrpcpb.Code_CANCELED,
		errText: "EOF (errno 2013) (sqlstate HY000): Sql: %[1]q, BindVars: {}",
	}, {
		// Without transactions, as in MyISAM, the rows before the failed one stay
		// changed. This error has the code of the denied-tables error.
		name:    "failure after a part of the rows",
		target:  oneShard,
		sql:     update,
		code:    vtrpcpb.Code_FAILED_PRECONDITION,
		errText: "Out of range value for column 'n' at row 2 (errno 1264) (sqlstate 22003): Sql: %[1]q, BindVars: {}",
	}, {
		// The same error with the text in a column name, cut before the error number.
		name:        "truncated failure after a part of the rows",
		target:      oneShard,
		sql:         "update `user` set `%[1]s` = `%[1]s` + 1 where id in (1, 2)",
		code:        vtrpcpb.Code_FAILED_PRECONDITION,
		errText:     "Out of range value for column '%[2]s' at row 2 (errno 1264) (sqlstate 22003): Sql: %[1]q, BindVars: {}",
		truncateLen: 70,
	}, {
		// An error that isn't from MySQL has no error number.
		name:    "timeout with the text in the caller's name",
		target:  oneShard,
		sql:     update,
		code:    vtrpcpb.Code_DEADLINE_EXCEEDED,
		errText: "context deadline exceeded (CallerID: %[2]s)",
	}, {
		// A procedure can commit a write before it fails.
		name:    "failed procedure",
		target:  oneShard,
		sql:     "call proc('%s')",
		code:    vtrpcpb.Code_FAILED_PRECONDITION,
		errText: "Cannot add or update a child row: a foreign key constraint fails (`d`.`child`, CONSTRAINT `fk` FOREIGN KEY (`x`) REFERENCES `parent` (`id`)) (errno 1452) (sqlstate 23000): Sql: %[1]q, BindVars: {}",
	}}
	for _, tc := range testCases {
		for _, text := range []string{"enforce denied tables", "other text"} {
			t.Run(tc.name+"/"+text, func(t *testing.T) {
				runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
					sql := fmt.Sprintf(tc.sql, text)
					shardErr := vterrors.TruncateError(vterrors.Errorf(tc.code, tc.errText, sql, text), tc.truncateLen)
					for _, conn := range conns {
						conn.EphemeralShardErr = shardErr
					}
					if tc.denied {
						conns[deniedShard].EphemeralShardErr = newDeniedTablesError()
					}

					session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: tc.target})
					_, err := executorExecSession(ctx, executor, session, sql, nil)
					require.ErrorContains(t, err, shardErr.Error())
					assert.Equal(t, 1, countRuns(conns[otherShard]), "runs on the other shard")
				})
			})
		}
	}
}

// TestDeniedTablesRetryStream checks that VTGate runs a streamed statement again
// after a denied-tables error only if the client got no part of the result.
func TestDeniedTablesRetryStream(t *testing.T) {
	testCases := []struct {
		name       string
		sql        string
		target     string
		streamSize int
		// otherErr is the error of the shards that don't deny the table.
		otherErr vtrpcpb.Code
		wantRuns int
		wantRows int
		wantErr  bool
	}{{
		name:       "rows sent",
		sql:        "select id from `user`",
		target:     KsTestSharded,
		streamSize: 1,
		wantRuns:   1,
		wantRows:   7, // one from each shard that didn't fail
		wantErr:    true,
	}, {
		name:       "only column names sent",
		sql:        "select id from `user`",
		target:     KsTestSharded,
		streamSize: 32 * 1024,
		wantRuns:   2,
		wantRows:   8,
	}, {
		// Each shard's result goes to the client before VTGate commits.
		name:       "affected rows sent",
		sql:        multiShardUpdate,
		target:     KsTestSharded + "[-]",
		streamSize: 32 * 1024,
		wantRuns:   1,
		wantErr:    true,
	}, {
		// The rows are still in VTGate, but the procedure may have written.
		name:       "procedure called on the other shards",
		sql:        "call proc()",
		target:     KsTestSharded + "[-]",
		streamSize: 32 * 1024,
		wantRuns:   1,
		wantErr:    true,
	}, {
		name:       "autocommit with an unknown outcome on the other shards",
		sql:        multiShardAutocommitUpdate,
		target:     KsTestSharded + "[-]",
		streamSize: 32 * 1024,
		otherErr:   vtrpcpb.Code_DEADLINE_EXCEEDED,
		wantRuns:   1,
		wantErr:    true,
	}, {
		// The other shards fail when the transaction starts, so only the retry counts.
		name:       "transaction aborted on the other shards",
		sql:        multiShardUpdate,
		target:     KsTestSharded + "[-]",
		streamSize: 32 * 1024,
		otherErr:   vtrpcpb.Code_ABORTED,
		wantRuns:   1,
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := createExecutorConfig()
			config.StreamSize = tc.streamSize
			runWithShards(t, config, func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
				for shard, conn := range conns {
					if shard != deniedShard && tc.otherErr != vtrpcpb.Code_OK {
						conn.MustFailCodes[tc.otherErr] = 1
					}
				}
				conns[deniedShard].EphemeralShardErr = newDeniedTablesError()

				session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: tc.target})
				rows := 0
				err := executor.StreamExecute(ctx, nil, "TestExecuteStream", session, tc.sql, nil, false, func(qr *sqltypes.Result) error {
					rows += len(qr.Rows)
					return nil
				})
				if tc.wantErr {
					require.ErrorContains(t, err, "enforce denied tables")
				} else {
					require.NoError(t, err)
					assert.EqualValues(t, tc.wantRows, session.FoundRows, "FOUND_ROWS()")
				}

				assert.Equal(t, tc.wantRuns, countRuns(conns[otherShard]), "runs on the other shard")
				assert.Equal(t, tc.wantRows, rows, "rows sent to the client")
			})
		})
	}
}

// TestDeniedTablesRetryStreamPrepared checks that a streamed EXECUTE runs again
// if the client got at most the column names, and not once it got rows or OK
// data, which go to the client as they arrive.
func TestDeniedTablesRetryStreamPrepared(t *testing.T) {
	const read = "select id from `user`"
	columnNames := &sqltypes.Result{Fields: sandboxconn.SingleRowResult.Fields}

	for _, tc := range []struct {
		name     string
		sql      string
		results  []*sqltypes.Result // of each shard of the sharded keyspace
		wantRuns int
		wantErr  bool
	}{{
		name:     "only column names sent",
		sql:      read,
		results:  []*sqltypes.Result{columnNames},
		wantRuns: 2,
	}, {
		// The unsharded table has a row. For each shard that has none to join
		// with it, except the first one, the client gets an empty chunk.
		name:     "column names and empty chunks sent",
		sql:      "select m.id from " + KsTestUnsharded + ".main1 m join `user` u on m.a = u.b",
		results:  []*sqltypes.Result{columnNames},
		wantRuns: 2,
	}, {
		name:     "rows sent",
		sql:      read,
		results:  []*sqltypes.Result{sandboxconn.SingleRowResult},
		wantRuns: 1,
		wantErr:  true,
	}, {
		name:     "column names and info sent",
		sql:      read,
		results:  []*sqltypes.Result{columnNames, {Info: "info"}},
		wantRuns: 1,
		wantErr:  true,
	}, {
		name:     "column names and insert id sent",
		sql:      read,
		results:  []*sqltypes.Result{columnNames, {InsertID: 1}},
		wantRuns: 1,
		wantErr:  true,
	}, {
		name:     "column names and session state changes sent",
		sql:      read,
		results:  []*sqltypes.Result{columnNames, {SessionStateChanges: "changes"}},
		wantRuns: 1,
		wantErr:  true,
	}, {
		// Without column names, the client gets an OK packet.
		name:     "empty result sent",
		sql:      read,
		results:  []*sqltypes.Result{{}},
		wantRuns: 1,
		wantErr:  true,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
				session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
				_, err := executorExecSession(ctx, executor, session, "prepare s1 from '"+tc.sql+"'", nil)
				require.NoError(t, err)

				for _, conn := range conns {
					conn.ClearQueries()
					conn.SetResults(tc.results)
				}
				conns[deniedShard].EphemeralShardErr = newDeniedTablesError()

				err = executor.StreamExecute(ctx, nil, "TestExecuteStream", session, "execute s1", nil, false, func(*sqltypes.Result) error { return nil })
				if tc.wantErr {
					require.ErrorContains(t, err, "enforce denied tables")
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, tc.wantRuns, countRuns(conns[otherShard]), "runs on the other shard")
			})
		})
	}
}

// TestDeniedTablesRetryLostTransaction checks that VTGate doesn't run a statement
// again on its own after it rolled back the transaction that the statement was in.
func TestDeniedTablesRetryLostTransaction(t *testing.T) {
	const earlierUpdate = "update `user` set a = 5 where id = 4"

	for _, tc := range []struct {
		name string
		// fail makes a shard fail in a way that rolls back the transaction.
		fail func(conn *sandboxconn.SandboxConn)
	}{{
		name: "aborted by a shard",
		fail: func(conn *sandboxconn.SandboxConn) { conn.MustFailCodes[vtrpcpb.Code_ABORTED] = 1 },
	}, {
		name: "resources exhausted on a shard",
		fail: func(conn *sandboxconn.SandboxConn) { conn.MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 1 },
	}, {
		name: "rollback to the savepoint failed",
		fail: func(conn *sandboxconn.SandboxConn) { conn.MustFailExecute[sqlparser.StmtSRollback] = 1 },
	}} {
		for _, autocommit := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/autocommit=%t", tc.name, autocommit), func(t *testing.T) {
				runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
					session := &vtgatepb.Session{TargetString: KsTestSharded, Autocommit: autocommit}
					// Each statement gets a new SafeSession, as with a real client.
					exec := func(sql string) error {
						_, err := executorExecSession(ctx, executor, econtext.NewSafeSession(session), sql, nil)
						return err
					}
					if autocommit {
						require.NoError(t, exec("begin"))
					}
					require.NoError(t, exec(earlierUpdate))
					require.True(t, session.InTransaction)

					conns[deniedShard].EphemeralShardErr = newDeniedTablesError()
					tc.fail(conns["60-80"])
					require.ErrorContains(t, exec(multiShardUpdate), "enforce denied tables")

					assert.False(t, session.InTransaction)
					assert.Equal(t, 1, countRuns(conns[otherShard]), "runs on the other shard")
					for shard, conn := range conns {
						assert.Zero(t, conn.CommitCount.Load(), "commits on shard %s", shard)
					}
				})
			})
		}
	}

	// The statement itself started the transaction, so nothing else is lost.
	t.Run("first statement of the transaction", func(t *testing.T) {
		runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
			session := econtext.NewSafeSession(&vtgatepb.Session{TargetString: KsTestSharded})
			conns[deniedShard].EphemeralShardErr = newDeniedTablesError()
			conns["60-80"].MustFailCodes[vtrpcpb.Code_ABORTED] = 1
			_, err := executorExecSession(ctx, executor, session, multiShardUpdate, nil)
			require.NoError(t, err)
			assert.Equal(t, 2, countRuns(conns[otherShard]), "runs on the other shard")
			assert.EqualValues(t, 1, conns[otherShard].RollbackCount.Load(), "rollbacks on the other shard")
			assert.True(t, session.InTransaction())
		})
	})

	// A DDL commits the transaction itself, so nothing is lost.
	t.Run("committed by a DDL", func(t *testing.T) {
		runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
			_, err := executorExecSession(ctx, executor, session, "begin", nil)
			require.NoError(t, err)
			for _, conn := range conns {
				conn.EphemeralShardErr = newDeniedTablesError()
			}
			_, err = executorExecSession(ctx, executor, session, "alter table `user` add column extra int", nil)
			require.NoError(t, err)
			assert.Equal(t, 2, countRuns(conns[otherShard]), "runs on the other shard")
		})
	})
}

// ordersLookup is a lookup vindex on a column of the orders table.
type ordersLookup struct {
	column     string
	vindexType string
	// commitParam is the parameter that makes its writes commit on their own.
	// They are a part of the transaction if it is empty.
	commitParam string
	// unowned makes VTGate only read the lookup table on an insert.
	unowned bool
}

// saveOrdersVSchema adds an orders table, sharded by id, with the lookup
// vindexes. The table of a lookup vindex is orders_<column>. An insert without
// ids takes them from a sequence.
func saveOrdersVSchema(t *testing.T, executor *Executor, lookups ...ordersLookup) {
	srvVSchema := executor.vm.GetCurrentSrvVschema().CloneVT()
	ks := srvVSchema.Keyspaces[KsTestSharded]
	orders := &vschemapb.Table{
		ColumnVindexes: []*vschemapb.ColumnVindex{{Column: "id", Name: "hash_index"}},
		AutoIncrement:  &vschemapb.AutoIncrement{Column: "id", Sequence: KsTestUnsharded + ".user_seq"},
	}
	for _, lookup := range lookups {
		table := "orders_" + lookup.column
		params := map[string]string{
			"table": KsTestSharded + "." + table,
			"from":  lookup.column,
			"to":    "keyspace_id",
		}
		if lookup.commitParam != "" {
			params[lookup.commitParam] = "true"
		}
		owner := "orders"
		if lookup.unowned {
			owner = ""
		}
		ks.Vindexes[table+"_idx"] = &vschemapb.Vindex{Type: lookup.vindexType, Owner: owner, Params: params}
		ks.Tables[table] = &vschemapb.Table{ColumnVindexes: []*vschemapb.ColumnVindex{{Column: lookup.column, Name: "hash_index"}}}
		orders.ColumnVindexes = append(orders.ColumnVindexes, &vschemapb.ColumnVindex{Column: lookup.column, Name: table + "_idx"})
	}
	ks.Tables["orders"] = orders
	vschema := vindexes.BuildVSchema(srvVSchema, executor.env.Parser())
	require.NoError(t, vschema.Keyspaces[KsTestSharded].Error)
	executor.SaveVSchema(vschema, NewVSchemaStats(vschema, ""))
}

// TestDeniedTablesRetryLookupWrite checks what VTGate does when some shards
// commit a write to a lookup vindex table and another one denies it: it runs
// only that write again if that is harmless, and otherwise its error doesn't
// claim that the client's own statement may have been committed.
func TestDeniedTablesRetryLookupWrite(t *testing.T) {
	// The row goes to a shard that gets no lookup rows. Those go to
	// deniedShard for a=1 and to otherShard for a=3.
	const rows = " into orders(id, a) values (4, 1), (4, 3)"
	const orderShard = "c0-e0"

	for _, tc := range []struct {
		name           string
		vindexType     string
		insert         string
		wantLookupRuns int
		wantOrderRuns  int
		wantErr        bool
	}{{
		name:           "upsert",
		vindexType:     "lookup",
		insert:         "insert",
		wantLookupRuns: 2,
		wantOrderRuns:  1,
	}, {
		name:           "insert ignore",
		vindexType:     "lookup_unique",
		insert:         "insert ignore",
		wantLookupRuns: 3, // the last one checks which rows the lookup table has
		wantOrderRuns:  1,
	}, {
		name:           "insert",
		vindexType:     "lookup_unique",
		insert:         "insert",
		wantLookupRuns: 1,
		wantErr:        true,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
				saveOrdersVSchema(t, executor, ordersLookup{column: "a", vindexType: tc.vindexType, commitParam: "multi_shard_autocommit"})

				session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
				_, err := executorExecSession(ctx, executor, session, "begin", nil)
				require.NoError(t, err)
				conns[deniedShard].EphemeralShardErr = newDeniedTablesError()

				_, err = executorExecSession(ctx, executor, session, tc.insert+rows, nil)
				if tc.wantErr {
					require.ErrorContains(t, err, "enforce denied tables")
					require.ErrorContains(t, err, vterrors.PartialLookupExecCommitted)
					assert.NotContains(t, err.Error(), vterrors.PartialExecCommitted)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, tc.wantLookupRuns, countRuns(conns[otherShard]), "queries on the lookup table")
				assert.Equal(t, tc.wantOrderRuns, countRuns(conns[orderShard]), "runs of the insert")
				assert.True(t, session.InTransaction())
			})
		})
	}
}

// TestDeniedTablesRetryAfterLookupWrite checks that VTGate doesn't run a whole
// statement again if a shard may have committed lookup vindex rows that the new
// attempt can conflict with, whichever table was denied. Upserted rows can't
// conflict, so they don't prevent another attempt. The error says that lookup
// rows may be committed.
func TestDeniedTablesRetryAfterLookupWrite(t *testing.T) {
	// Each write goes to its own shards: a=1 to deniedShard, a=3 to otherShard,
	// b=5 to secondLookupShard, and the rows to orderShard.
	const insert = "insert into orders(id, a, b) values (4, 1, 5), (4, 3, 5)"
	const secondLookupShard = "60-80"
	const orderShard = "c0-e0"

	for _, tc := range []struct {
		name       string
		vindexType string // of the first lookup vindex, lookup_unique if empty
		// commitParam makes the writes of the first lookup vindex commit on their own.
		commitParam   string
		unowned       bool   // the first lookup vindex, which VTGate then only reads
		sql           string // insert if empty
		deny          string
		wantRuns      int // of the query on the first lookup table
		wantOrderRuns int
		wantErr       bool
	}{{
		name:        "second lookup denied after a multi-shard autocommit",
		commitParam: "multi_shard_autocommit",
		deny:        secondLookupShard,
		wantRuns:    1,
		wantErr:     true,
	}, {
		name:        "second lookup denied after a separate transaction",
		commitParam: "autocommit",
		deny:        secondLookupShard,
		wantRuns:    1,
		wantErr:     true,
	}, {
		name:        "first lookup denied by one shard",
		commitParam: "multi_shard_autocommit",
		deny:        deniedShard,
		wantRuns:    1,
		wantErr:     true,
	}, {
		name:          "second lookup denied and nothing committed",
		deny:          secondLookupShard,
		wantRuns:      2,
		wantOrderRuns: 1,
	}, {
		name:          "second lookup denied after a read of the first",
		commitParam:   "autocommit",
		unowned:       true,
		deny:          secondLookupShard,
		wantRuns:      2,
		wantOrderRuns: 1,
	}, {
		name:          "second lookup denied after a multi-shard autocommit upsert",
		vindexType:    "lookup",
		commitParam:   "multi_shard_autocommit",
		deny:          secondLookupShard,
		wantRuns:      2,
		wantOrderRuns: 1,
	}, {
		name:          "second lookup denied after an upsert in a separate transaction",
		vindexType:    "lookup",
		commitParam:   "autocommit",
		deny:          secondLookupShard,
		wantRuns:      2,
		wantOrderRuns: 1,
	}, {
		name:          "client's own table denied after an upsert",
		vindexType:    "lookup",
		commitParam:   "multi_shard_autocommit",
		deny:          orderShard,
		wantRuns:      2,
		wantOrderRuns: 1, // the shard doesn't record the one that it denies
	}, {
		// On MySQL, the new attempt would fail with a duplicate entry.
		name:        "client's own table denied",
		commitParam: "multi_shard_autocommit",
		deny:        orderShard,
		wantRuns:    1,
		wantErr:     true,
	}, {
		// On MySQL, the new attempt would get another id, which the committed
		// lookup row doesn't match, and add no row without an error. The
		// sequence returns 1 here, which goes to deniedShard.
		name:        "client's own table denied for an insert ignore with a sequence",
		commitParam: "autocommit",
		sql:         "insert ignore into orders(a, b) values (3, 5)",
		deny:        deniedShard,
		wantRuns:    2, // the second one checks which rows the lookup table has
		wantErr:     true,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
				saveOrdersVSchema(t, executor,
					ordersLookup{column: "a", vindexType: cmp.Or(tc.vindexType, "lookup_unique"), commitParam: tc.commitParam, unowned: tc.unowned},
					ordersLookup{column: "b", vindexType: "lookup"})

				// What an earlier statement of the session committed doesn't count.
				session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
				_, err := executorExecSession(ctx, executor, session, multiShardAutocommitUpdate, nil)
				require.NoError(t, err)
				for _, conn := range conns {
					conn.ClearQueries()
				}
				conns[tc.deny].EphemeralShardErr = newDeniedTablesError()

				_, err = executorExecSession(ctx, executor, session, cmp.Or(tc.sql, insert), nil)
				if tc.wantErr {
					require.ErrorContains(t, err, "enforce denied tables")
					assert.Equal(t, 1, strings.Count(err.Error(), vterrors.PartialLookupExecCommitted), "in error: %v", err)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, tc.wantRuns, countRuns(conns[otherShard]), "runs of the first lookup query")
				assert.Equal(t, tc.wantOrderRuns, countRuns(conns[orderShard]), "runs of the insert")
				assert.False(t, session.InTransaction())
			})
		})
	}

	// VTGate runs only the lookup write again, because it ignores the rows that
	// are already there. What the first attempt committed still counts when the
	// last one fails.
	t.Run("repeated lookup write denied by every shard", func(t *testing.T) {
		runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
			lookup := ordersLookup{column: "a", vindexType: "lookup_unique", commitParam: "multi_shard_autocommit"}
			saveOrdersVSchema(t, executor, lookup)

			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
			conns[deniedShard].EphemeralShardErr = newDeniedTablesError()
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, err = executorExecSession(ctx, executor, session, "insert ignore into orders(id, a) values (4, 1), (4, 3)", nil)
			}()

			// otherShard committed its row in the first attempt. Both shards deny
			// the others, which start when a new vschema arrives. The limit is
			// shorter than the time after which they start without one.
			for attempt := range int64(MaxBufferingRetries) {
				if attempt > 0 {
					conns[deniedShard].EphemeralShardErr = newDeniedTablesError()
					conns[otherShard].EphemeralShardErr = newDeniedTablesError()
					time.Sleep(time.Millisecond) // time is faked, and the new vschema must be newer
					saveOrdersVSchema(t, executor, lookup)
				}
				require.Eventually(t, func() bool {
					return conns[deniedShard].ExecCount.Load() == attempt+1 && conns[otherShard].ExecCount.Load() == attempt+1
				}, vschemaWaitTimeout/2, time.Millisecond, "lookup write of attempt %d", attempt+1)
				synctest.Wait()
			}
			<-done

			require.ErrorContains(t, err, "enforce denied tables")
			assert.Equal(t, 1, strings.Count(err.Error(), vterrors.PartialLookupExecCommitted), "in error: %v", err)
			assert.Equal(t, MaxBufferingRetries, countRuns(conns[otherShard]), "runs of the lookup write")
			assert.Zero(t, countRuns(conns[orderShard]), "runs of the insert")
			assert.False(t, session.InTransaction())
		})
	})

	// VTGate inserts the rows of the other shards while it still reads.
	t.Run("source table of a streamed insert denied", func(t *testing.T) {
		runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
			saveOrdersVSchema(t, executor,
				ordersLookup{column: "a", vindexType: "lookup_unique", commitParam: "autocommit"},
				ordersLookup{column: "b", vindexType: "lookup"})

			// The read goes only to deniedShard (id=1) and orderShard (id=4), which
			// has the row to insert.
			const sql = "insert into orders(id, a, b) select id, a, b from `user` where id in (1, 4)"
			fields := sqltypes.MakeTestFields("id|a|b", "int64|int64|int64")
			conns[deniedShard].SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(fields)})
			conns[orderShard].SetResults([]*sqltypes.Result{sqltypes.MakeTestResult(fields, "4|3|5")})
			conns[deniedShard].EphemeralShardErr = newDeniedTablesError()

			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
			err := executor.StreamExecute(ctx, nil, "TestExecuteStream", session, sql, nil, false, func(*sqltypes.Result) error { return nil })
			require.ErrorContains(t, err, "enforce denied tables")
			require.ErrorContains(t, err, vterrors.PartialLookupExecCommitted)
			assert.Equal(t, 1, countRuns(conns[otherShard]), "runs of the first lookup write")
			assert.Zero(t, conns[orderShard].CommitCount.Load(), "commits of the insert")
			assert.False(t, session.InTransaction())
		})
	})
}

// TestDeniedTablesClearsPlans checks that VTGate clears the plan cache when the
// retries didn't help, and not for each statement that it can't run again.
func TestDeniedTablesClearsPlans(t *testing.T) {
	t.Run("not run again", func(t *testing.T) {
		runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
			epoch := executor.epoch.Load()
			conns[deniedShard].EphemeralShardErr = newDeniedTablesError()
			_, err := executorExecSession(ctx, executor, session, multiShardAutocommitUpdate, nil)
			require.ErrorContains(t, err, "enforce denied tables")
			assert.Equal(t, epoch, executor.epoch.Load())
		})
	})

	t.Run("denied again", func(t *testing.T) {
		runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
			epoch := executor.epoch.Load()
			for _, conn := range conns {
				conn.EphemeralShardErr = newDeniedTablesError()
			}
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, err = executorExecSession(ctx, executor, session, multiShardAutocommitUpdate, nil)
			}()

			// Every shard denied the first attempt. One denies the second, which
			// starts when a new vschema arrives.
			synctest.Wait()
			conns[deniedShard].EphemeralShardErr = newDeniedTablesError()
			time.Sleep(time.Millisecond)
			vschema := vindexes.BuildVSchema(executor.vm.GetCurrentSrvVschema(), executor.env.Parser())
			executor.SaveVSchema(vschema, NewVSchemaStats(vschema, ""))
			<-done

			require.ErrorContains(t, err, "enforce denied tables")
			// The new vschema cleared the plans too.
			assert.Equal(t, epoch+2, executor.epoch.Load())
		})
	})
}

// hookedTopoServer runs a hook when VTGate asks for the topo server. A new
// vcursor does that after it got its vschema and before the plan is cached.
type hookedTopoServer struct {
	srvtopo.Server
	hook func()
}

func (s *hookedTopoServer) GetTopoServer() (*topo.Server, error) {
	if hook := s.hook; hook != nil {
		s.hook = nil
		hook()
	}
	return s.Server.GetTopoServer()
}

// TestVSchemaChangeWhilePlanning checks that a plan isn't used again if the
// vschema it was built from was replaced while VTGate planned the statement.
func TestVSchemaChangeWhilePlanning(t *testing.T) {
	testCases := []struct {
		name     string
		sql      string
		bindVars map[string]*querypb.BindVariable
		prepared bool
	}{{
		name: "text",
		sql:  "select id from `user` where id = 1",
	}, {
		name:     "prepared",
		sql:      "select id from `user` where id = :v1",
		bindVars: map[string]*querypb.BindVariable{"v1": sqltypes.Int64BindVariable(1)},
		prepared: true,
	}, {
		name: "prepared with an optimized plan",
		sql:  "select u1.id from `user` u1 join `user` u2 where u1.id = :v1 and u2.id = :v2",
		bindVars: map[string]*querypb.BindVariable{
			"v1": sqltypes.Int64BindVariable(1),
			"v2": sqltypes.Int64BindVariable(1),
		},
		prepared: true,
	}, {
		name: "prepared with only an optimized plan",
		sql:  "select col, trim((select user_name from `user` where id = :v1)) val from `user` where id = :v2 group by col order by val",
		bindVars: map[string]*querypb.BindVariable{
			"v1": sqltypes.Int64BindVariable(1),
			"v2": sqltypes.Int64BindVariable(1),
		},
		prepared: true,
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			executor, sbc1, sbc2, sbclookup, ctx := createExecutorEnv(t)

			// Move the table to the unsharded keyspace.
			srvVSchema := executor.vm.GetCurrentSrvVschema().CloneVT()
			srvVSchema.Keyspaces[KsTestUnsharded].Tables["user"] = &vschemapb.Table{}
			srvVSchema.RoutingRules = &vschemapb.RoutingRules{Rules: []*vschemapb.RoutingRule{{
				FromTable: "user",
				ToTables:  []string{KsTestUnsharded + ".user"},
			}}}
			moved := vindexes.BuildVSchema(srvVSchema, executor.env.Parser())
			server := &hookedTopoServer{Server: executor.serv, hook: func() {
				executor.SaveVSchema(moved, NewVSchemaStats(moved, ""))
			}}
			executor.serv = server

			run := func() {
				session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
				_, err := executor.Execute(ctx, nil, "TestExecute", session, tc.sql, tc.bindVars, tc.prepared)
				require.NoError(t, err)
			}

			run()
			require.Nil(t, server.hook)
			require.Empty(t, sbclookup.GetQueries())
			require.NotEmpty(t, sbc1.GetQueries())
			sbc1.ClearQueries()
			sbc2.ClearQueries()

			run()
			assert.NotEmpty(t, sbclookup.GetQueries())
			assert.Empty(t, sbc1.GetQueries())
			assert.Empty(t, sbc2.GetQueries())
		})
	}
}

// TestPartialAutocommitError checks that the error of a DML that fails on one
// shard, after the others committed it in autocommit mode, doesn't claim that
// it was rolled back.
func TestPartialAutocommitError(t *testing.T) {
	for _, code := range []vtrpcpb.Code{
		vtrpcpb.Code_ALREADY_EXISTS,
		vtrpcpb.Code_ABORTED, // makes VTGate roll back before it builds the error
	} {
		t.Run(code.String(), func(t *testing.T) {
			executor, sbc1, _, _, ctx := createExecutorEnv(t)
			sbc1.MustFailCodes[code] = 1

			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
			_, err := executorExecSession(ctx, executor, session, multiShardAutocommitUpdate, nil)
			require.ErrorContains(t, err, vterrors.PartialExecCommitted)
			assert.NotContains(t, err.Error(), vterrors.TxRollbackOnPartialExec)
			assert.Equal(t, code, vterrors.Code(err))
			assert.False(t, session.InTransaction())
		})
	}

	t.Run("failed on every shard", func(t *testing.T) {
		runWithShards(t, createExecutorConfig(), func(t *testing.T, ctx context.Context, executor *Executor, conns map[string]*sandboxconn.SandboxConn) {
			for _, conn := range conns {
				conn.MustFailCodes[vtrpcpb.Code_ALREADY_EXISTS] = 1
			}
			session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: KsTestSharded})
			_, err := executorExecSession(ctx, executor, session, multiShardAutocommitUpdate, nil)
			require.ErrorContains(t, err, "ALREADY_EXISTS")
			assert.NotContains(t, err.Error(), vterrors.PartialExecCommitted)
		})
	})
}

// TestDeniedTablesRetryError checks that the error of a retry says nothing about
// a rollback or a partial commit when only the first attempt was partial.
func TestDeniedTablesRetryError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		executor, sharded, _, unsharded, ctx := createExecutorEnv(t)
		sharded.EphemeralShardErr = newDeniedTablesError()
		unsharded.MustFailCodes[vtrpcpb.Code_ALREADY_EXISTS] = 1

		// The table moves to the unsharded keyspace while VTGate waits to retry.
		target := []string{KsTestUnsharded + ".user"}
		srvVSchema := executor.vm.GetCurrentSrvVschema().CloneVT()
		srvVSchema.RoutingRules = &vschemapb.RoutingRules{Rules: []*vschemapb.RoutingRule{
			{FromTable: "user", ToTables: target},
			{FromTable: KsTestSharded + ".user", ToTables: target},
		}}
		unshardedKs := srvVSchema.Keyspaces[KsTestUnsharded]
		if unshardedKs.Tables == nil {
			unshardedKs.Tables = make(map[string]*vschemapb.Table)
		}
		unshardedKs.Tables["user"] = &vschemapb.Table{}
		go func() {
			time.Sleep(time.Millisecond)
			vschema := vindexes.BuildVSchema(srvVSchema, executor.env.Parser())
			executor.SaveVSchema(vschema, NewVSchemaStats(vschema, ""))
		}()

		session := econtext.NewAutocommitSession(&vtgatepb.Session{TargetString: "@primary"})
		_, err := executorExecSession(ctx, executor, session, multiShardUpdate, nil)
		require.ErrorContains(t, err, "ALREADY_EXISTS")
		assert.Equal(t, 1, countRuns(unsharded), "runs after the move")
		assert.NotContains(t, err.Error(), vterrors.PartialExecCommitted)
		assert.NotContains(t, err.Error(), vterrors.TxRollbackOnPartialExec)
	})
}
