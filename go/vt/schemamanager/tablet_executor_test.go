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

package schemamanager

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"

	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
)

var testWaitReplicasTimeout = 10 * time.Second

// TestTabletExecutorOpen verifies that Open resolves the primary of every
// shard, serving or not, that Open on an open executor changes nothing, and
// that Close, called twice, lets the executor open another keyspace.
func TestTabletExecutorOpen(t *testing.T) {
	ctx := t.Context()
	executor := newFakeExecutor(t)
	t.Cleanup(executor.ts.Close)
	t.Cleanup(executor.Close)

	nonServing, err := executor.ts.GetShard(ctx, "test_keyspace", "1")
	require.NoError(t, err)
	require.False(t, nonServing.IsPrimaryServing)

	require.NoError(t, executor.Open(ctx, "test_keyspace"))
	require.Len(t, executor.tablets, 3, "include non-serving shards")
	require.NoError(t, executor.Open(ctx, "unsharded_keyspace"))
	assert.Equal(t, "test_keyspace", executor.keyspace)
	assert.Len(t, executor.tablets, 3)

	executor.Close()
	executor.Close()
	require.ErrorContains(t, executor.Validate(ctx, nil), "executor is closed")
	require.NoError(t, executor.Open(ctx, "unsharded_keyspace"))
	assert.Equal(t, "unsharded_keyspace", executor.keyspace)
	assert.Len(t, executor.tablets, 1)
}

// TestTabletExecutorRetryFailedOpen verifies that a failed Open leaves the
// executor closed and that a later Open succeeds.
func TestTabletExecutorRetryFailedOpen(t *testing.T) {
	ctx := t.Context()
	executor := newFakeExecutor(t)
	ts := executor.ts
	t.Cleanup(ts.Close)
	t.Cleanup(executor.Close)

	err := executor.Open(ctx, "missing_keyspace")
	require.ErrorContains(t, err, "unable to get shards for keyspace: missing_keyspace")
	assert.True(t, topo.IsErrType(vterrors.RootCause(err), topo.NoNode))
	require.ErrorContains(t, executor.Validate(ctx, nil), "executor is closed")

	require.NoError(t, ts.CreateKeyspace(ctx, "empty", &topodatapb.Keyspace{}))
	err = executor.Open(ctx, "empty")
	require.ErrorContains(t, err, "does not contain any primary tablets")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	require.ErrorContains(t, executor.Validate(ctx, nil), "executor is closed")

	alias := &topodatapb.TabletAlias{Cell: "test_cell", Uid: 3}
	primary, err := ts.GetTablet(ctx, alias)
	require.NoError(t, err)
	require.NoError(t, ts.DeleteTablet(ctx, alias))
	err = executor.Open(ctx, "test_keyspace")
	require.ErrorContains(t, err, "test_cell-0000000003")
	assert.True(t, topo.IsErrType(vterrors.RootCause(err), topo.NoNode))
	require.ErrorContains(t, executor.Validate(ctx, nil), "executor is closed")
	assert.Equal(t, "executor is closed", executor.Execute(ctx, nil).ExecutorErr)

	require.NoError(t, ts.CreateTablet(ctx, primary.Tablet))
	require.NoError(t, executor.Open(ctx, "test_keyspace"))
	assert.Equal(t, "test_keyspace", executor.keyspace)
	assert.Len(t, executor.tablets, 3)
}

// TestTabletExecutorOpenReadsCellInfoOnce verifies that Open reads the
// CellInfo of the primaries' cell once, however many shards the keyspace
// has.
func TestTabletExecutorOpenReadsCellInfoOnce(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "test_cell")
	t.Cleanup(ts.Close)
	shards := []string{"-40", "40-80", "80-"}
	require.NoError(t, ts.CreateKeyspace(ctx, "ks", &topodatapb.Keyspace{}))
	for i, shard := range shards {
		alias := &topodatapb.TabletAlias{Cell: "test_cell", Uid: uint32(i + 1)}
		require.NoError(t, ts.CreateShard(ctx, "ks", shard))
		require.NoError(t, ts.CreateTablet(ctx, &topodatapb.Tablet{Alias: alias, Keyspace: "ks", Shard: shard}))
		_, err := ts.UpdateShardFields(ctx, "ks", shard, func(si *topo.ShardInfo) error {
			si.PrimaryAlias = alias
			return nil
		})
		require.NoError(t, err)
	}
	executor := NewTabletExecutor(t.Name(), ts, newFakeTabletManagerClient(), logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
	t.Cleanup(executor.Close)

	factory.GetCallStats().ResetAll()
	require.NoError(t, executor.Open(ctx, "ks"))
	assert.EqualValues(t, 1+len(shards), factory.GetCallStats().Counts()["Get"], "one CellInfo read, and one tablet read per shard")
}

func TestTabletExecutorOpenWithEmptyPrimaryAlias(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "test_cell")
	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "test_cell",
			Uid:  1,
		},
		Keyspace: "test_keyspace",
		Shard:    "0",
		Type:     topodatapb.TabletType_REPLICA,
	}
	// This will create the Keyspace, Shard and Tablet record.
	// Since this is a replica tablet, the Shard will have no primary.
	err := ts.InitTablet(ctx, tablet, false /*allowPrimaryOverride*/, true /*createShardAndKeyspace*/, false /*allowUpdate*/)
	require.NoError(t, err)

	executor := NewTabletExecutor("TestTabletExecutorOpenWithEmptyPrimaryAlias", ts, newFakeTabletManagerClient(), logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
	err = executor.Open(ctx, "test_keyspace")
	require.ErrorContains(t, err, "does not have a primary")
	executor.Close()
}

func TestTabletExecutorValidate(t *testing.T) {
	fakeTmc := newFakeTabletManagerClient()

	fakeTmc.AddSchemaDefinition("vt_test_keyspace", &tabletmanagerdatapb.SchemaDefinition{
		DatabaseSchema: "CREATE DATABASE `{{.DatabaseName}}` /*!40100 DEFAULT CHARACTER SET utf8 */",
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:   "test_table",
				Schema: "table schema",
				Type:   tmutils.TableBaseTable,
			},
			{
				Name:     "test_table_03",
				Schema:   "table schema",
				Type:     tmutils.TableBaseTable,
				RowCount: 200000,
			},
			{
				Name:     "test_table_04",
				Schema:   "table schema",
				Type:     tmutils.TableBaseTable,
				RowCount: 3000000,
			},
		},
	})

	executor := NewTabletExecutor("TestTabletExecutorValidate", newFakeTopo(t), fakeTmc, logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
	ctx := t.Context()

	sqls := []string{
		"ALTER TABLE test_table ADD COLUMN new_id bigint(20)",
		"CREATE TABLE test_table_02 (pk int)",
		"ALTER DATABASE db_name DEFAULT CHARACTER SET = utf8mb4",
		"ALTER SCHEMA db_name CHARACTER SET = utf8mb4",
	}

	err := executor.Validate(ctx, sqls)
	require.Error(t, err, "validate should fail because executor is closed")

	executor.Open(ctx, "test_keyspace")
	defer executor.Close()

	// schema changes with DMLs should fail
	err = executor.Validate(ctx, []string{
		"INSERT INTO test_table VALUES(1)",
	})
	require.Error(t, err, "schema changes are for DDLs")

	// validates valid ddls
	err = executor.Validate(ctx, sqls)
	require.NoError(t, err)

	// alter a table with more than 100,000 rows
	err = executor.Validate(ctx, []string{
		"ALTER TABLE test_table_03 ADD COLUMN new_id bigint(20)",
	})
	require.NoError(t, err, "executor.Validate should not fail, even for a table with more than 100,000 rows")

	err = executor.Validate(ctx, []string{
		"TRUNCATE TABLE test_table_04",
	})
	require.NoError(t, err, "executor.Validate should succeed, truncate a table with more than 2,000,000 rows is allowed")

	err = executor.Validate(ctx, []string{
		"DROP TABLE test_table_04",
	})
	require.NoError(t, err, "executor.Validate should succeed, drop a table with more than 2,000,000 rows is allowed")
}

func TestTabletExecutorDML(t *testing.T) {
	fakeTmc := newFakeTabletManagerClient()

	fakeTmc.AddSchemaDefinition("vt_test_keyspace", &tabletmanagerdatapb.SchemaDefinition{
		DatabaseSchema: "CREATE DATABASE `{{.DatabaseName}}` /*!40100 DEFAULT CHARACTER SET utf8 */",
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:   "test_table",
				Schema: "table schema",
				Type:   tmutils.TableBaseTable,
			},
			{
				Name:     "test_table_03",
				Schema:   "table schema",
				Type:     tmutils.TableBaseTable,
				RowCount: 200000,
			},
			{
				Name:     "test_table_04",
				Schema:   "table schema",
				Type:     tmutils.TableBaseTable,
				RowCount: 3000000,
			},
		},
	})

	executor := NewTabletExecutor("TestTabletExecutorDML", newFakeTopo(t), fakeTmc, logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
	ctx := t.Context()

	executor.Open(ctx, "unsharded_keyspace")
	defer executor.Close()

	// schema changes with DMLs should fail
	err := executor.Validate(ctx, []string{
		"INSERT INTO test_table VALUES(1)",
	})
	require.NoError(t, err, "executor.Validate should succeed, for DML to unsharded keyspace")
}

func TestTabletExecutorExecute(t *testing.T) {
	executor := newFakeExecutor(t)
	ctx := t.Context()

	sqls := []string{"DROP TABLE unknown_table"}

	result := executor.Execute(ctx, sqls)
	require.NotEmpty(t, result.ExecutorErr, "execute should fail, call execute.Open first")
}

func TestIsOnlineSchemaDDL(t *testing.T) {
	tt := []struct {
		query       string
		ddlStrategy string
		isOnlineDDL bool
		strategy    schema.DDLStrategy
		options     string
	}{
		{
			query:       "CREATE TABLE t(id int)",
			isOnlineDDL: false,
		},

		{
			query:       "ALTER TABLE t ADD COLUMN i INT",
			ddlStrategy: "online",
			isOnlineDDL: true,
			strategy:    schema.DDLStrategyOnline,
		},
		{
			query:       "ALTER TABLE t ADD COLUMN i INT",
			ddlStrategy: "vitess",
			isOnlineDDL: true,
			strategy:    schema.DDLStrategyVitess,
		},
		{
			query:       "ALTER TABLE t ADD COLUMN i INT",
			ddlStrategy: "",
			isOnlineDDL: false,
		},
		{
			query:       "ALTER TABLE t ADD COLUMN i INT",
			ddlStrategy: "vitess",
			isOnlineDDL: true,
			strategy:    schema.DDLStrategyVitess,
		},
		{
			query:       "ALTER TABLE t ADD COLUMN i INT",
			ddlStrategy: "vitess --declarative",
			isOnlineDDL: true,
			strategy:    schema.DDLStrategyVitess,
			options:     "--declarative",
		},
		{
			query:       "TRUNCATE TABLE t",
			ddlStrategy: "online",
			isOnlineDDL: false,
		},
		{
			query:       "TRUNCATE TABLE t",
			ddlStrategy: "vitess",
			isOnlineDDL: false,
		},
		{
			query:       "RENAME TABLE t to t2",
			ddlStrategy: "vitess",
			isOnlineDDL: false,
		},
	}

	parser := sqlparser.NewTestParser()
	for _, ts := range tt {
		e := &TabletExecutor{}
		err := e.SetDDLStrategy(ts.ddlStrategy)
		require.NoError(t, err)

		stmt, err := parser.Parse(ts.query)
		require.NoError(t, err)

		ddlStmt, ok := stmt.(sqlparser.DDLStatement)
		assert.True(t, ok)

		isOnlineDDL := e.isOnlineSchemaDDL(ddlStmt)
		assert.Equal(t, ts.isOnlineDDL, isOnlineDDL)
		if isOnlineDDL {
			assert.Equal(t, ts.strategy, e.ddlStrategySetting.Strategy)
			assert.Equal(t, ts.options, e.ddlStrategySetting.Options)
		}
	}
}

func TestBatchSQLs(t *testing.T) {
	sqls := []string{
		"create table t1(id int primary key)",
		"create table t2(id int primary key)",
		"create table t3(id int primary key)",
		"create table t4(id int primary key)",
		"create view v as select id from t",
	}
	tcases := []struct {
		batchSize  int
		expectSQLs []string
	}{
		{
			batchSize:  0,
			expectSQLs: sqls,
		},
		{
			batchSize:  1,
			expectSQLs: sqls,
		},
		{
			batchSize: 2,
			expectSQLs: []string{
				"create table t1(id int primary key);create table t2(id int primary key)",
				"create table t3(id int primary key);create table t4(id int primary key)",
				"create view v as select id from t",
			},
		},
		{
			batchSize: 3,
			expectSQLs: []string{
				"create table t1(id int primary key);create table t2(id int primary key);create table t3(id int primary key)",
				"create table t4(id int primary key);create view v as select id from t",
			},
		},
		{
			batchSize: 4,
			expectSQLs: []string{
				"create table t1(id int primary key);create table t2(id int primary key);create table t3(id int primary key);create table t4(id int primary key)",
				"create view v as select id from t",
			},
		},
		{
			batchSize: 5,
			expectSQLs: []string{
				"create table t1(id int primary key);create table t2(id int primary key);create table t3(id int primary key);create table t4(id int primary key);create view v as select id from t",
			},
		},
		{
			batchSize: 6,
			expectSQLs: []string{
				"create table t1(id int primary key);create table t2(id int primary key);create table t3(id int primary key);create table t4(id int primary key);create view v as select id from t",
			},
		},
	}
	for _, tcase := range tcases {
		t.Run(strconv.Itoa(tcase.batchSize), func(t *testing.T) {
			batchedSQLs := batchSQLs(sqls, tcase.batchSize)
			assert.Equal(t, tcase.expectSQLs, batchedSQLs)
		})
	}
}

func TestAllSQLsAreCreateQueries(t *testing.T) {
	tcases := []struct {
		name   string
		sqls   []string
		expect bool
	}{
		{
			name:   "empty",
			expect: true,
		},
		{
			name:   "single, yes",
			sqls:   []string{"create table t1 (id int primary key)"},
			expect: true,
		},
		{
			name:   "single, no",
			sqls:   []string{"alter table t1 force"},
			expect: false,
		},
		{
			name: "multi, no",
			sqls: []string{
				"create table t1 (id int primary key)",
				"alter table t1 force",
			},
			expect: false,
		},
		{
			name: "multi, no",
			sqls: []string{
				"alter table t1 force",
				"create table t1 (id int primary key)",
			},
			expect: false,
		},
		{
			name: "multi, yes",
			sqls: []string{
				"create table t1 (id int primary key)",
				"create table t2 (id int primary key)",
				"create table t3 (id int primary key)",
				"create view v1 as select id from t1",
			},
			expect: true,
		},
	}

	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			result, err := allSQLsAreCreateQueries(tcase.sqls, sqlparser.NewTestParser())
			require.NoError(t, err)
			assert.Equal(t, tcase.expect, result)
		})
	}
}

func TestApplyAllowZeroInDate(t *testing.T) {
	tcases := []struct {
		sql    string
		expect string
	}{
		{
			"create table t1(id int primary key); ",
			"create /*vt+ allowZeroInDate=true */ table t1 (\n\tid int primary key\n)",
		},
		{
			"create table t1(id int primary key)",
			"create /*vt+ allowZeroInDate=true */ table t1 (\n\tid int primary key\n)",
		},
		{
			"create table t1(id int primary key);select 1 from dual",
			"create /*vt+ allowZeroInDate=true */ table t1 (\n\tid int primary key\n);select 1 from dual",
		},
		{
			"create table t1(id int primary key); alter table t2 add column id2 int",
			"create /*vt+ allowZeroInDate=true */ table t1 (\n\tid int primary key\n);alter /*vt+ allowZeroInDate=true */ table t2 add column id2 int",
		},
		{
			"  ; ; ;;; create table t1(id int primary key); ;; alter table t2 add column id2 int ;;",
			"create /*vt+ allowZeroInDate=true */ table t1 (\n\tid int primary key\n);alter /*vt+ allowZeroInDate=true */ table t2 add column id2 int",
		},
	}
	for _, tcase := range tcases {
		t.Run(tcase.sql, func(t *testing.T) {
			result, err := applyAllowZeroInDate(tcase.sql, sqlparser.NewTestParser())
			require.NoError(t, err)
			assert.Equal(t, tcase.expect, result)
		})
	}
}

type capturingMultiFetchClient struct {
	*fakeTabletManagerClient
	mu   sync.Mutex
	reqs []*tabletmanagerdatapb.ExecuteMultiFetchAsDbaRequest
}

func (client *capturingMultiFetchClient) ExecuteMultiFetchAsDba(ctx context.Context, tablet *topodatapb.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteMultiFetchAsDbaRequest) ([]*querypb.QueryResult, error) {
	client.mu.Lock()
	client.reqs = append(client.reqs, req)
	client.mu.Unlock()
	return []*querypb.QueryResult{{RowsAffected: 1}}, nil
}

func (client *capturingMultiFetchClient) requests() []*tabletmanagerdatapb.ExecuteMultiFetchAsDbaRequest {
	client.mu.Lock()
	defer client.mu.Unlock()
	return append([]*tabletmanagerdatapb.ExecuteMultiFetchAsDbaRequest(nil), client.reqs...)
}

// TestTabletExecutorPropagatesSessionVariables verifies direct ApplySchema
// preserves ordered assignments in the tablet RPC.
func TestTabletExecutorPropagatesSessionVariables(t *testing.T) {
	ctx := t.Context()
	client := &capturingMultiFetchClient{fakeTabletManagerClient: newFakeTabletManagerClient()}
	executor := NewTabletExecutor("TestTabletExecutorPropagatesSessionVariables", newFakeTopo(t), client, logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, sqlparser.NewTestParser())
	require.NoError(t, executor.SetDDLStrategy("direct --session-variable innodb_strict_mode=off --session-variable sql_mode=NO_ZERO_DATE"))
	require.NoError(t, executor.Open(ctx, "test_keyspace"))
	defer executor.Close()

	result := executor.Execute(ctx, []string{"create table t (id int primary key)"})
	require.Empty(t, result.ExecutorErr)
	requests := client.requests()
	require.NotEmpty(t, requests)
	for _, request := range requests {
		assert.Equal(t, []*tabletmanagerdatapb.SessionVariable{
			{Name: "innodb_strict_mode", Value: "off"},
			{Name: "sql_mode", Value: "NO_ZERO_DATE"},
		}, request.SessionVariables)
	}
}

type capturingExecuteQueryClient struct {
	*fakeTabletManagerClient
	mu   sync.Mutex
	reqs []*tabletmanagerdatapb.ExecuteQueryRequest
}

func (client *capturingExecuteQueryClient) ExecuteQuery(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ExecuteQueryRequest) (*querypb.QueryResult, error) {
	client.mu.Lock()
	client.reqs = append(client.reqs, req)
	client.mu.Unlock()
	return &querypb.QueryResult{}, nil
}

func (client *capturingExecuteQueryClient) requests() []*tabletmanagerdatapb.ExecuteQueryRequest {
	client.mu.Lock()
	defer client.mu.Unlock()
	return append([]*tabletmanagerdatapb.ExecuteQueryRequest(nil), client.reqs...)
}

func TestTabletExecutorRevertMigration(t *testing.T) {
	const revertSQL = "revert vitess_migration 'bf4598ab_8d55_11eb_815f_f875a4d24e90'"

	tcases := []struct {
		name        string
		setStrategy bool
		ddlStrategy string
		wantOptions string
	}{
		{
			name:        "nil ddl strategy",
			setStrategy: false,
			wantOptions: "",
		},
		{
			name:        "with ddl strategy options",
			setStrategy: true,
			ddlStrategy: "vitess --postpone-completion",
			wantOptions: "--postpone-completion",
		},
	}

	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			parser := sqlparser.NewTestParser()
			ts := newFakeTopo(t)
			t.Cleanup(ts.Close)
			client := &capturingExecuteQueryClient{fakeTabletManagerClient: newFakeTabletManagerClient()}
			executor := NewTabletExecutor("TestTabletExecutorRevertMigration", ts, client, logutil.NewConsoleLogger(), testWaitReplicasTimeout, 0, parser)
			if tc.setStrategy {
				require.NoError(t, executor.SetDDLStrategy(tc.ddlStrategy))
			}
			require.NoError(t, executor.Open(ctx, "test_keyspace"))
			defer executor.Close()

			result := executor.Execute(ctx, []string{revertSQL})
			require.Empty(t, result.ExecutorErr)
			require.Empty(t, result.FailedShards)
			require.Len(t, result.UUIDs, 1)
			assert.True(t, schema.IsOnlineDDLUUID(result.UUIDs[0]))

			requests := client.requests()
			require.Len(t, requests, 3)
			for _, req := range requests {
				stmt, err := parser.Parse(string(req.Query))
				require.NoError(t, err)
				onlineDDL, err := schema.OnlineDDLFromCommentedStatement(stmt)
				require.NoError(t, err)
				assert.Equal(t, schema.DDLStrategyOnline, onlineDDL.Strategy)
				assert.Equal(t, tc.wantOptions, onlineDDL.Options)
				assert.Equal(t, result.UUIDs[0], onlineDDL.UUID)
			}
		})
	}
}
