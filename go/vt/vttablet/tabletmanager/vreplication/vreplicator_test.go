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

package vreplication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode"

	"github.com/buger/jsonparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/schemadiff"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// TestSetStateFailureClassified checks that a failed state save is classified
// by the error that broke it, not by an errno marker in the message it saves,
// such as a DDL statement's comment.
func TestSetStateFailureClassified(t *testing.T) {
	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.ExpectRequestRE("update _vt.vreplication set state='Stopped'", nil, sqlerror.NewSQLError(sqlerror.ERLockWaitTimeout, "HY000", "Lock wait timeout exceeded; try restarting transaction"))
	stats := binlogplayer.NewStats()
	t.Cleanup(stats.Stop)
	vr := &vreplicator{id: 1, dbClient: newVDBClient(dbClient, stats, 0), stats: stats}

	err := vr.setState(binlogdatapb.VReplicationWorkflowState_Stopped, "Stopped at DDL alter table t comment '(errno 1062) (sqlstate 23000)'")
	require.ErrorContains(t, err, "Lock wait timeout")
	assert.False(t, isUnrecoverableError(err))
}

func TestMaxQuerySize(t *testing.T) {
	makeVR := func(dbClient binlogplayer.DBClient, relayLogMaxSize int) *vreplicator {
		stats := binlogplayer.NewStats()
		return &vreplicator{
			dbClient: newVDBClient(dbClient, stats, vttablet.DefaultVReplicationConfig.RelayLogMaxItems),
			stats:    stats,
			workflowConfig: &vttablet.VReplicationConfig{
				RelayLogMaxSize: relayLogMaxSize,
			},
		}
	}

	t.Run("uses session max allowed packet", func(t *testing.T) {
		dbClient := binlogplayer.NewMockDBClient(t)
		dbClient.ExpectRequest(
			SqlMaxAllowedPacket,
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields("max_allowed_packet", "int64"),
				"1024",
			),
			nil,
		)

		vr := makeVR(dbClient, 4096)
		assert.Equal(t, int64(960), vr.maxQuerySize(vr.dbClient))
		assert.Nil(t, vr.dbClient.queries)
	})

	t.Run("falls back to relay log max size", func(t *testing.T) {
		dbClient := binlogplayer.NewMockDBClient(t)
		dbClient.ExpectRequest(SqlMaxAllowedPacket, nil, assert.AnError)

		vr := makeVR(dbClient, 4096)
		assert.Equal(t, int64(4032), vr.maxQuerySize(vr.dbClient))
		assert.Nil(t, vr.dbClient.queries)
	})
}

// fakeFetchSuperQueryMysqld is a minimal MysqlDaemon test double that delegates
// FetchSuperQuery to a callback. Only the methods exercised by tests are valid;
// any other call will panic on the embedded nil interface.
type fakeFetchSuperQueryMysqld struct {
	mysqlctl.MysqlDaemon
	callback func(query string) (*sqltypes.Result, error)
}

func (f *fakeFetchSuperQueryMysqld) FetchSuperQuery(ctx context.Context, query string) (*sqltypes.Result, error) {
	return f.callback(query)
}

func TestFetchInfoSchemaColumnsRetry(t *testing.T) {
	// Speed up retries for the test.
	savedDelay := buildColInfoMapInitialDelay
	buildColInfoMapInitialDelay = time.Millisecond
	t.Cleanup(func() { buildColInfoMapInitialDelay = savedDelay })

	cols := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"character_set_name|collation_name|column_name|data_type|column_type|extra",
			"varchar|varchar|varchar|varchar|varchar|varchar",
		),
		"utf8mb4|utf8mb4_general_ci|id|int|int(11)|",
	)

	t.Run("returns rows once they appear after empty attempts", func(t *testing.T) {
		var calls atomic.Int32
		fmd := &fakeFetchSuperQueryMysqld{
			callback: func(query string) (*sqltypes.Result, error) {
				if calls.Add(1) < 3 {
					return &sqltypes.Result{}, nil
				}
				return cols, nil
			},
		}
		vr := &vreplicator{mysqld: fmd, WorkflowName: "wf1"}
		qr, err := vr.fetchInfoSchemaColumns(t.Context(), "select 1", "t1")
		require.NoError(t, err)
		require.Len(t, qr.Rows, 1)
		require.EqualValues(t, 3, calls.Load())
	})

	t.Run("returns bounded error after max attempts", func(t *testing.T) {
		var calls atomic.Int32
		fmd := &fakeFetchSuperQueryMysqld{
			callback: func(query string) (*sqltypes.Result, error) {
				calls.Add(1)
				return &sqltypes.Result{}, nil
			},
		}
		vr := &vreplicator{mysqld: fmd, WorkflowName: "wf1"}
		_, err := vr.fetchInfoSchemaColumns(t.Context(), "select 1", "missingTable")
		require.ErrorContains(t, err, "missingTable")
		require.ErrorContains(t, err, fmt.Sprintf("%d attempts", buildColInfoMapMaxAttempts))
		require.EqualValues(t, buildColInfoMapMaxAttempts, calls.Load())
	})

	t.Run("query error short-circuits retry", func(t *testing.T) {
		var calls atomic.Int32
		wantErr := errors.New("boom")
		fmd := &fakeFetchSuperQueryMysqld{
			callback: func(query string) (*sqltypes.Result, error) {
				calls.Add(1)
				return nil, wantErr
			},
		}
		vr := &vreplicator{mysqld: fmd, WorkflowName: "wf1"}
		_, err := vr.fetchInfoSchemaColumns(t.Context(), "select 1", "t1")
		require.ErrorIs(t, err, wantErr)
		require.EqualValues(t, 1, calls.Load())
	})
}

func TestRecalculatePKColsInfoByColumnNames(t *testing.T) {
	tt := []struct {
		name             string
		colNames         []string
		colInfos         []*ColumnInfo
		expectPKColInfos []*ColumnInfo
	}{
		{
			name:             "trivial, single column",
			colNames:         []string{"c1"},
			colInfos:         []*ColumnInfo{{Name: "c1", IsPK: true}},
			expectPKColInfos: []*ColumnInfo{{Name: "c1", IsPK: true}},
		},
		{
			name:             "trivial, multiple columns",
			colNames:         []string{"c1"},
			colInfos:         []*ColumnInfo{{Name: "c1", IsPK: true}, {Name: "c2", IsPK: false}, {Name: "c3", IsPK: false}},
			expectPKColInfos: []*ColumnInfo{{Name: "c1", IsPK: true}, {Name: "c2", IsPK: false}, {Name: "c3", IsPK: false}},
		},
		{
			name:             "last column, multiple columns",
			colNames:         []string{"c3"},
			colInfos:         []*ColumnInfo{{Name: "c1", IsPK: false}, {Name: "c2", IsPK: false}, {Name: "c3", IsPK: true}},
			expectPKColInfos: []*ColumnInfo{{Name: "c3", IsPK: true}, {Name: "c1", IsPK: false}, {Name: "c2", IsPK: false}},
		},
		{
			name:             "change of key, single column",
			colNames:         []string{"c2"},
			colInfos:         []*ColumnInfo{{Name: "c1", IsPK: false}, {Name: "c2", IsPK: false}, {Name: "c3", IsPK: true}},
			expectPKColInfos: []*ColumnInfo{{Name: "c2", IsPK: true}, {Name: "c1", IsPK: false}, {Name: "c3", IsPK: false}},
		},
		{
			name:             "change of key, multiple columns",
			colNames:         []string{"c2", "c3"},
			colInfos:         []*ColumnInfo{{Name: "c1", IsPK: false}, {Name: "c2", IsPK: false}, {Name: "c3", IsPK: true}},
			expectPKColInfos: []*ColumnInfo{{Name: "c2", IsPK: true}, {Name: "c3", IsPK: true}, {Name: "c1", IsPK: false}},
		},
	}

	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			pkColInfos := recalculatePKColsInfoByColumnNames(tc.colNames, tc.colInfos)
			assert.Equal(t, tc.expectPKColInfos, pkColInfos)
		})
	}
}

func TestPrimaryKeyEquivalentColumns(t *testing.T) {
	ctx := t.Context()
	tests := []struct {
		name      string
		table     string
		ddl       string
		wantCols  []string
		wantIndex string
		wantErr   bool
	}{
		{
			name:  "WITHPK",
			table: "withpk_t",
			ddl: `CREATE TABLE withpk_t (pkid INT NOT NULL AUTO_INCREMENT, col1 VARCHAR(25),
				PRIMARY KEY (pkid))`,
			wantCols:  []string{"pkid"},
			wantIndex: "PRIMARY",
		},
		{
			name:      "0PKE",
			table:     "zeropke_t",
			ddl:       `CREATE TABLE zeropke_t (id INT NULL, col1 VARCHAR(25), UNIQUE KEY (id))`,
			wantCols:  []string{},
			wantIndex: "",
		},
		{
			name:      "1PKE",
			table:     "onepke_t",
			ddl:       `CREATE TABLE onepke_t (id INT NOT NULL, col1 VARCHAR(25), UNIQUE KEY (id))`,
			wantCols:  []string{"id"},
			wantIndex: "id",
		},
		{
			name:  "3MULTICOL1PKE",
			table: "onemcpke_t",
			ddl: `CREATE TABLE onemcpke_t (col1 VARCHAR(25) NOT NULL, col2 VARCHAR(25) NOT NULL,
					col3 VARCHAR(25) NOT NULL, col4 VARCHAR(25), UNIQUE KEY c4_c2_c1 (col4, col2, col1),
					UNIQUE KEY c1_c2 (col1, col2), UNIQUE KEY c1_c2_c4 (col1, col2, col4),
					KEY nc1_nc2 (col1, col2))`,
			wantCols:  []string{"col1", "col2"},
			wantIndex: "c1_c2",
		},
		{
			name:  "3MULTICOL2PKE",
			table: "twomcpke_t",
			ddl: `CREATE TABLE twomcpke_t (col1 VARCHAR(25) NOT NULL, col2 VARCHAR(25) NOT NULL,
					col3 VARCHAR(25) NOT NULL, col4 VARCHAR(25), UNIQUE KEY (col4), UNIQUE KEY c4_c2_c1 (col4, col2, col1),
					UNIQUE KEY c1_c2_c3 (col1, col2, col3), UNIQUE KEY c1_c2 (col1, col2))`,
			wantCols:  []string{"col1", "col2"},
			wantIndex: "c1_c2",
		},
		{
			name:  "1INTPKE1CHARPKE",
			table: "oneintpke1charpke_t",
			ddl: `CREATE TABLE oneintpke1charpke_t (col1 VARCHAR(25) NOT NULL, col2 VARCHAR(25) NOT NULL,
					col3 VARCHAR(25) NOT NULL, id1 INT NOT NULL, id2 INT NOT NULL, 
					UNIQUE KEY c1_c2 (col1, col2), UNIQUE KEY id1_id2 (id1, id2))`,
			wantCols:  []string{"id1", "id2"},
			wantIndex: "id1_id2",
		},
		{
			name:  "INTINTVSVCHAR",
			table: "twointvsvcharpke_t",
			ddl: `CREATE TABLE twointvsvcharpke_t (col1 VARCHAR(25) NOT NULL, id1 INT NOT NULL, id2 INT NOT NULL, 
					UNIQUE KEY c1 (col1), UNIQUE KEY id1_id2 (id1, id2))`,
			wantCols:  []string{"id1", "id2"},
			wantIndex: "id1_id2",
		},
		{
			name:  "TINYINTVSBIGINT",
			table: "tinyintvsbigint_t",
			ddl: `CREATE TABLE tinyintvsbigint_t (tid1 TINYINT NOT NULL, id1 INT NOT NULL, 
					UNIQUE KEY tid1 (tid1), UNIQUE KEY id1 (id1))`,
			wantCols:  []string{"tid1"},
			wantIndex: "tid1",
		},
		{
			name:  "VCHARINTVSINT2VARCHAR",
			table: "vcharintvsinttwovchar_t",
			ddl: `CREATE TABLE vcharintvsinttwovchar_t (id1 INT NOT NULL, col1 VARCHAR(25) NOT NULL, col2 VARCHAR(25) NOT NULL,
					UNIQUE KEY col1_id1 (col1, id1), UNIQUE KEY id1_col1_col2 (id1, col1, col2))`,
			wantCols:  []string{"col1", "id1"},
			wantIndex: "col1_id1",
		},
		{
			name:  "VCHARVSINT3",
			table: "vcharvsintthree_t",
			ddl: `CREATE TABLE vcharvsintthree_t (id1 INT NOT NULL, id2 INT NOT NULL, id3 INT NOT NULL, col1 VARCHAR(50) NOT NULL,
					UNIQUE KEY col1 (col1), UNIQUE KEY id1_id2_id3 (id1, id2, id3))`,
			wantCols:  []string{"id1", "id2", "id3"},
			wantIndex: "id1_id2_id3",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, env.Mysqld.ExecuteSuperQuery(ctx, tt.ddl))
			// Drop the table, so that tests that copy every source table, such
			// as atomic copies, don't stream it.
			t.Cleanup(func() {
				require.NoError(t, env.Mysqld.ExecuteSuperQuery(ctx, "drop table "+tt.table))
			})
			conn, err := env.Mysqld.GetDbaConnection(ctx)
			require.NoError(t, err, "could not connect to mysqld: %v", err)
			defer conn.Close()
			cols, indexName, err := mysqlctl.GetPrimaryKeyEquivalentColumns(ctx, conn.ExecuteFetch, env.Dbcfgs.DBName, tt.table)
			require.NoError(t, err)
			require.Equalf(t, tt.wantCols, cols, "Mysqld.GetPrimaryKeyEquivalentColumns() columns = %v, want %v", cols, tt.wantCols)
			require.Equalf(t, tt.wantIndex, indexName, "Mysqld.GetPrimaryKeyEquivalentColumns() index = %v, want %v", indexName, tt.wantIndex)
		})
	}
}

// TestDeferSecondaryKeys confirms the behavior of the
// --defer-secondary-keys MoveTables/Migrate, and Reshard
// workflow/command flag.
//  1. We drop the secondary keys
//  2. We store the secondary key definitions for step 3
//  3. We add the secondary keys back after the rows are copied
func TestDeferSecondaryKeys(t *testing.T) {
	ctx := t.Context()
	tablet := addTablet(100)
	defer deleteTablet(tablet)
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "t1",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
	}
	id := int32(1)
	vsclient := newTabletConnector(tablet)
	stats := binlogplayer.NewStats()
	defer stats.Stop()
	dbClient := playerEngine.dbClientFactoryFiltered()
	err := dbClient.Connect()
	require.NoError(t, err)
	defer dbClient.Close()
	dbName := dbClient.DBName()
	// Ensure there's a dummy vreplication workflow record
	_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, options) values (%d, 'test', '', '', 99999, 99999, 0, 0, 'Running', '%s', '{}') on duplicate key update workflow='test', source='', pos='', max_tps=99999, max_replication_lag=99999, time_updated=0, transaction_timestamp=0, state='Running', db_name='%s'",
		id, dbName, dbName), 1)
	require.NoError(t, err)
	defer func() {
		_, err = dbClient.ExecuteFetch(fmt.Sprintf("delete from _vt.vreplication where id = %d", id), 1)
		require.NoError(t, err)
	}()
	vr := newVReplicator(id, bls, vsclient, stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
	getActionsSQLf := "select action from _vt.post_copy_action where table_name='%s'"
	getCurrentDDL := func(tableName string) string {
		req := &tabletmanagerdatapb.GetSchemaRequest{Tables: []string{tableName}}
		sd, err := env.Mysqld.GetSchema(ctx, dbName, req)
		require.NoError(t, err)
		require.Len(t, sd.TableDefinitions, 1)
		return removeVersionDifferences(sd.TableDefinitions[0].Schema)
	}
	_, err = dbClient.ExecuteFetch("use "+dbName, 1)
	require.NoError(t, err)
	diffHints := &schemadiff.DiffHints{
		StrictIndexOrdering: false,
	}

	// saveEarlierAction saves a post copy action for t1 as an earlier attempt
	// of the stream would have, e.g. one that failed before dropping the keys.
	saveEarlierAction := func(task string) error {
		action, err := json.Marshal(PostCopyAction{Type: PostCopyActionSQL, Task: fmt.Sprintf(task, dbName)})
		if err != nil {
			return err
		}
		_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.post_copy_action (vrepl_id, table_name, action) values (%d, 't1', '%s')", id, action), 1)
		return err
	}

	tests := []struct {
		name                  string
		tableName             string
		initialDDL            string
		strippedDDL           string
		intermediateDDL       string
		actionDDL             string
		WorkflowType          int32
		wantStashErr          string
		wantExecErr           string
		expectFinalSchemaDiff bool
		preStashHook          func() error
		postStashHook         func() error
	}{
		{
			name:         "0SK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, primary key (id))",
			strippedDDL:  "create table t1 (id int not null, primary key (id))",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			name:         "1SK:Materialize",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int default null, primary key (id), key c1 (c1))",
			strippedDDL:  "create table t1 (id int not null, c1 int default null, primary key (id), key c1 (c1))",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_Materialize),
			wantStashErr: "deferring secondary key creation is not supported for Materialize workflows",
		},
		{
			name:         "1SK:OnlineDDL",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int default null, primary key (id), key c1 (c1))",
			strippedDDL:  "create table t1 (id int not null, c1 int default null, primary key (id), key c1 (c1))",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_OnlineDDL),
			wantStashErr: "deferring secondary key creation is not supported for OnlineDDL workflows",
		},
		{
			name:         "1SK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int default null, primary key (id), key c1 (c1))",
			strippedDDL:  "create table t1 (id int not null, c1 int default null, primary key (id))",
			actionDDL:    "alter table %s.t1 add key c1 (c1)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_Reshard),
		},
		{
			name:         "2SK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1), key c2 (c2))",
			strippedDDL:  "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id))",
			actionDDL:    "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			name:       "2SK:1FK",
			tableName:  "t1",
			initialDDL: "create table t1 (id int not null, c1 int default null, c2 int default null, t2_id int not null, primary key (id), key c1 (c1), key c2 (c2), foreign key (t2_id) references t2 (id))",
			// Secondary key t2_id is needed to enforce the FK constraint so we do not drop it.
			strippedDDL:  "create table t1 (id int not null, c1 int default null, c2 int default null, t2_id int not null, primary key (id), key t2_id (t2_id), constraint t1_ibfk_1 foreign key (t2_id) references t2 (id))",
			actionDDL:    "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			preStashHook: func() error {
				if _, err := dbClient.ExecuteFetch("drop table if exists t2", 1); err != nil {
					return err
				}
				_, err = dbClient.ExecuteFetch("create table t2 (id int not null, c1 int not null, primary key (id))", 1)
				return err
			},
		},
		{
			name:       "3SK:2FK",
			tableName:  "t1",
			initialDDL: "create table t1 (id int not null, id2 int default null, c1 int default null, c2 int default null, c3 int default null, t2_id int not null, t2_id2 int not null, primary key (id), key c1 (c1), key c2 (c2), foreign key (t2_id) references t2 (id), key c3 (c3), foreign key (t2_id2) references t2 (id2))",
			// Secondary keys t2_id and t2_id2 are needed to enforce the FK constraint so we do not drop them.
			strippedDDL:  "create table t1 (id int not null, id2 int default null, c1 int default null, c2 int default null, c3 int default null, t2_id int not null, t2_id2 int not null, primary key (id), key t2_id (t2_id), key t2_id2 (t2_id2), constraint t1_ibfk_1 foreign key (t2_id) references t2 (id), constraint t1_ibfk_2 foreign key (t2_id2) references t2 (id2))",
			actionDDL:    "alter table %s.t1 add key c1 (c1), add key c2 (c2), add key c3 (c3)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			preStashHook: func() error {
				if _, err := dbClient.ExecuteFetch("drop table if exists t2", 1); err != nil {
					return err
				}
				_, err = dbClient.ExecuteFetch("create table t2 (id int not null, id2 int default null, c1 int not null, primary key (id), key (id2))", 1)
				return err
			},
		},
		{
			name:       "5SK:2FK_multi-column",
			tableName:  "t1",
			initialDDL: "create table t1 (id int not null, id2 int default null, c1 int default null, c2 int default null, c3 int default null, t2_id int not null, t2_id2 int not null, primary key (id), key c1 (c1), key c2 (c2), key t2_cs (c1,c2), key t2_ids (t2_id,t2_id2), foreign key (t2_id,t2_id2) references t2 (id, id2), key c3 (c3), foreign key (c1, c2) references t2 (c1, c2))",
			// Secondary keys t2_ids and t2_cs are needed to enforce the FK constraint so we do not drop them.
			strippedDDL:  "create table t1 (id int not null, id2 int default null, c1 int default null, c2 int default null, c3 int default null, t2_id int not null, t2_id2 int not null, primary key (id), key t2_cs (c1,c2), key t2_ids (t2_id,t2_id2), constraint t1_ibfk_1 foreign key (t2_id, t2_id2) references t2 (id, id2), constraint t1_ibfk_2 foreign key (c1, c2) references t2 (c1, c2))",
			actionDDL:    "alter table %s.t1 add key c1 (c1), add key c2 (c2), add key c3 (c3)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			preStashHook: func() error {
				if _, err := dbClient.ExecuteFetch("drop table if exists t2", 1); err != nil {
					return err
				}
				_, err = dbClient.ExecuteFetch("create table t2 (id int not null, id2 int not null, c1 int not null, c2 int not null, primary key (id,id2), key (c1,c2))", 1)
				return err
			},
		},
		{
			name:         "2tSK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 varchar(10) default null, c2 varchar(10) default null, primary key (id), key c1_c2 (c1,c2), key c2 (c2))",
			strippedDDL:  "create table t1 (id int not null, c1 varchar(10) default null, c2 varchar(10) default null, primary key (id))",
			actionDDL:    "alter table %s.t1 add key c1_c2 (c1, c2), add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			name:         "2FPK2SK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 varchar(10) not null, c2 varchar(10) default null, primary key (id,c1), key c1_c2 (c1,c2), key c2 (c2))",
			strippedDDL:  "create table t1 (id int not null, c1 varchar(10) not null, c2 varchar(10) default null, primary key (id,c1))",
			actionDDL:    "alter table %s.t1 add key c1_c2 (c1, c2), add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			name:         "3FPK1SK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 varchar(10) not null, c2 varchar(10) not null, primary key (id,c1,c2), key c2 (c2))",
			strippedDDL:  "create table t1 (id int not null, c1 varchar(10) not null, c2 varchar(10) not null, primary key (id,c1,c2))",
			actionDDL:    "alter table %s.t1 add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_Reshard),
		},
		{
			name:        "3FPK1SK_ShardMerge",
			tableName:   "t1",
			initialDDL:  "create table t1 (id int not null, c1 varchar(10) not null, c2 varchar(10) not null, primary key (id,c1,c2), key c2 (c2))",
			strippedDDL: "create table t1 (id int not null, c1 varchar(10) not null, c2 varchar(10) not null, primary key (id,c1,c2))",
			actionDDL:   "alter table %s.t1 add key c2 (c2)",
			postStashHook: func() error {
				myid := id + 1000
				// Insert second vreplication record to simulate a second controller/vreplicator
				_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, options) values (%d, 'test', '', '', 99999, 99999, 0, 0, 'Running', '%s', '{}')",
					myid, dbName), 1)
				if err != nil {
					return err
				}
				myvr := newVReplicator(myid, bls, vsclient, stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
				myvr.WorkflowType = int32(binlogdatapb.VReplicationWorkflowType_Reshard)
				// Insert second post copy action record to simulate a shard merge where you
				// have N controllers/replicators running for the same table on the tablet.
				// This forces a second row, which would otherwise not get created because
				// when this is called there's no secondary keys to stash anymore.
				addlAction, err := json.Marshal(PostCopyAction{
					Type: PostCopyActionSQL,
					Task: fmt.Sprintf("alter table %s.t1 add key c2 (c2)", dbName),
				})
				if err != nil {
					return err
				}
				_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.post_copy_action (vrepl_id, table_name, action) values (%d, 't1', '%s')",
					myid, string(addlAction)), 1)
				if err != nil {
					return err
				}
				err = myvr.execPostCopyActions(ctx, ctx, "t1")
				if err != nil {
					return err
				}
				return nil
			},
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_Reshard),
		},
		{
			name:         "0FPK2tSK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 varchar(10) default null, c2 varchar(10) default null, key c1_c2 (c1,c2), key c2 (c2))",
			strippedDDL:  "create table t1 (id int not null, c1 varchar(10) default null, c2 varchar(10) default null)",
			actionDDL:    "alter table %s.t1 add key c1_c2 (c1, c2), add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			// The AUTO_INCREMENT column c1 isn't first in the primary key, so key c1 is the
			// only index that MySQL accepts for it and dropping it fails with ER_WRONG_AUTO_KEY.
			name:         "AutoIncOnlySK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int not null auto_increment, primary key (id, c1), key c1 (c1))",
			strippedDDL:  "create table t1 (id int not null, c1 int not null auto_increment, primary key (id, c1), key c1 (c1))",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_Reshard),
		},
		{
			name:         "AutoInc2SK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int not null auto_increment, c2 int default null, primary key (id, c1), key c2 (c2), key c1 (c1))",
			strippedDDL:  "create table t1 (id int not null, c1 int not null auto_increment, c2 int default null, primary key (id, c1), key c1 (c1))",
			actionDDL:    "alter table %s.t1 add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			// Only one index needs to start with the AUTO_INCREMENT column, so the others are deferred.
			name:         "AutoInc2SKSameFirstColumn",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int not null auto_increment, c2 int default null, primary key (id, c1), key c1_c2 (c1, c2), key c1 (c1))",
			strippedDDL:  "create table t1 (id int not null, c1 int not null auto_increment, c2 int default null, primary key (id, c1), key c1_c2 (c1, c2))",
			actionDDL:    "alter table %s.t1 add key c1 (c1)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			// The primary key starts with the AUTO_INCREMENT column, so every secondary key is deferred.
			name:         "AutoIncPK1SK",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null auto_increment, c1 int default null, primary key (id), key id_c1 (id, c1))",
			strippedDDL:  "create table t1 (id int not null auto_increment, c1 int default null, primary key (id))",
			actionDDL:    "alter table %s.t1 add key id_c1 (id, c1)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_Reshard),
		},
		{
			// An earlier version saved this post copy action and then failed to drop key c1
			// with ER_WRONG_AUTO_KEY. Nothing is deferred now, and the post copy action is
			// deleted, as key c1 is still there.
			name:         "AutoIncOnlySKEarlierAction",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int not null auto_increment, primary key (id, c1), key c1 (c1))",
			strippedDDL:  "create table t1 (id int not null, c1 int not null auto_increment, primary key (id, c1), key c1 (c1))",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_Reshard),
			preStashHook: func() error { return saveEarlierAction("alter table %s.t1 add key c1 (c1)") },
		},
		{
			// As above, with another key that is deferred now.
			name:         "AutoInc2SKEarlierAction",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int not null auto_increment, c2 int default null, primary key (id, c1), key c1 (c1), key c2 (c2))",
			strippedDDL:  "create table t1 (id int not null, c1 int not null auto_increment, c2 int default null, primary key (id, c1), key c1 (c1))",
			actionDDL:    "alter table %s.t1 add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_Reshard),
			preStashHook: func() error { return saveEarlierAction("alter table %s.t1 add key c1 (c1), add key c2 (c2)") },
		},
		{
			// An earlier attempt saved its post copy action but didn't drop key c1.
			name:         "2SKEarlierActionNotDropped",
			tableName:    "t1",
			initialDDL:   "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1), key c2 (c2))",
			strippedDDL:  "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id))",
			actionDDL:    "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType: int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			preStashHook: func() error { return saveEarlierAction("alter table %s.t1 add key c1 (c1)") },
		},
		{
			// An earlier attempt dropped key c2, so it must still be re-added.
			name:                  "1SKEarlierActionDropped",
			tableName:             "t1",
			initialDDL:            "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1))",
			strippedDDL:           "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id))",
			actionDDL:             "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType:          int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			expectFinalSchemaDiff: true,
			preStashHook:          func() error { return saveEarlierAction("alter table %s.t1 add key c2 (c2)") },
		},
		{
			// Fulltext keys aren't deferred, so a retry after the other keys were dropped
			// finds nothing left to do.
			name:          "1SK1FTRetry",
			tableName:     "t1",
			initialDDL:    "create table t1 (id int not null, c1 int default null, txt text, primary key (id), key c1 (c1), fulltext key txt (txt))",
			strippedDDL:   "create table t1 (id int not null, c1 int default null, txt text, primary key (id), fulltext key txt (txt))",
			actionDDL:     "alter table %s.t1 add key c1 (c1)",
			WorkflowType:  int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			postStashHook: func() error { return stashSecondaryKeysAsRetry(ctx, vr, "t1") },
		},
		{
			name:            "2SKRetryNoErr",
			tableName:       "t1",
			initialDDL:      "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1), key c2 (c2))",
			strippedDDL:     "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id))",
			intermediateDDL: "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			actionDDL:       "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType:    int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			name:            "2SKRetryNoErr2",
			tableName:       "t1",
			initialDDL:      "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1), key c2 (c2))",
			strippedDDL:     "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id))",
			intermediateDDL: "alter table %s.t1 add key c2 (c2), add key c1 (c1)",
			actionDDL:       "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType:    int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
		},
		{
			name:                  "SKSuperSetNoErr", // a superset of the original keys is allowed
			tableName:             "t1",
			initialDDL:            "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1), key c2 (c2))",
			strippedDDL:           "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id))",
			intermediateDDL:       "alter table %s.t1 add unique index c1_c2 (c1,c2), add key c2 (c2), add key c1 (c1)",
			actionDDL:             "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType:          int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			expectFinalSchemaDiff: true,
		},
		{
			name:            "2SKRetryErr",
			tableName:       "t1",
			initialDDL:      "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1), key c2 (c2))",
			strippedDDL:     "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id))",
			intermediateDDL: "alter table %s.t1 add key c2 (c2)",
			actionDDL:       "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType:    int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			wantExecErr:     "Duplicate key name 'c2' (errno 1061) (sqlstate 42000)",
		},
		{
			name:            "2SKRetryErr2",
			tableName:       "t1",
			initialDDL:      "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1), key c2 (c2))",
			strippedDDL:     "create table t1 (id int not null, c1 int default null, c2 int default null, primary key (id))",
			intermediateDDL: "alter table %s.t1 add key c1 (c1)",
			actionDDL:       "alter table %s.t1 add key c1 (c1), add key c2 (c2)",
			WorkflowType:    int32(binlogdatapb.VReplicationWorkflowType_MoveTables),
			wantExecErr:     "Duplicate key name 'c1' (errno 1061) (sqlstate 42000)",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			// Deferred secondary indexes are only supported for
			// MoveTables and Reshard workflows.
			vr.WorkflowType = tcase.WorkflowType

			if tcase.preStashHook != nil {
				err = tcase.preStashHook()
				require.NoError(t, err, "error executing pre stash hook: %v", err)
			}

			// Create the table.
			if vr.needFKRestrict() {
				_, err := dbClient.ExecuteFetch("set @@session.restrict_fk_on_non_standard_key=0", 1)
				require.NoError(t, err)
				defer func() {
					_, err = dbClient.ExecuteFetch("set @@session.restrict_fk_on_non_standard_key=1", 1)
					require.NoError(t, err)
				}()
			}
			_, err = dbClient.ExecuteFetch(tcase.initialDDL, 1)
			require.NoError(t, err)
			defer func() {
				_, err = dbClient.ExecuteFetch(fmt.Sprintf("drop table %s.%s", dbName, tcase.tableName), 1)
				require.NoError(t, err)
				_, err = dbClient.ExecuteFetch("delete from _vt.post_copy_action", 1)
				require.NoError(t, err)
			}()

			confirmNoSecondaryKeys := func() {
				// Confirm that the table now has no secondary keys.
				tcase.strippedDDL = removeVersionDifferences(tcase.strippedDDL)
				currentDDL := getCurrentDDL(tcase.tableName)
				require.True(t, strings.EqualFold(stripCruft(tcase.strippedDDL), stripCruft(currentDDL)),
					"Expected: %s\n     Got: %s", forError(tcase.strippedDDL), forError(currentDDL))
			}

			// If the table has any secondary keys, drop them and
			// store an ALTER TABLE statement to re-add them after
			// the table is copied.
			err = stashSecondaryKeysAsRetry(ctx, vr, tcase.tableName)
			if tcase.wantStashErr != "" {
				require.EqualError(t, err, tcase.wantStashErr)
			} else {
				require.NoError(t, err)
			}
			confirmNoSecondaryKeys()

			if tcase.postStashHook != nil {
				err = tcase.postStashHook()
				require.NoError(t, err, "error executing post stash hook: %v", err)

				// We should still NOT have any secondary keys because there's still
				// a running controller/vreplicator in the copy phase.
				confirmNoSecondaryKeys()
			}

			// If we expect post-copy SQL actions, then ensure
			// that the stored DDL matches what we expect.
			if tcase.actionDDL != "" {
				res, err := dbClient.ExecuteFetch(fmt.Sprintf(getActionsSQLf, tcase.tableName), 1)
				require.Len(t, res.Rows, 1)
				require.NoError(t, err)
				val, err := res.Rows[0][0].ToBytes()
				require.NoError(t, err)
				alter, err := jsonparser.GetString(val, "task")
				require.NoError(t, err)
				require.True(t, strings.EqualFold(stripCruft(fmt.Sprintf(tcase.actionDDL, dbName)), stripCruft(alter)),
					"Expected: %s\n     Got: %s", forError(fmt.Sprintf(tcase.actionDDL, dbName)), forError(alter))
			}

			if tcase.intermediateDDL != "" {
				_, err := dbClient.ExecuteFetch(fmt.Sprintf(tcase.intermediateDDL, dbName), 1)
				require.NoError(t, err)
			}

			err = vr.execPostCopyActions(ctx, ctx, tcase.tableName)
			expectedPostCopyActionRecs := 0
			if tcase.wantExecErr != "" {
				require.Contains(t, err.Error(), tcase.wantExecErr)
				expectedPostCopyActionRecs = 1
			} else {
				require.NoError(t, err)
				// Confirm that the final DDL logically matches the initial DDL.
				// We do not require that the index definitions are in the same
				// order in the table schema.
				if !tcase.expectFinalSchemaDiff {
					currentDDL := getCurrentDDL(tcase.tableName)
					sdiff, err := schemadiff.DiffCreateTablesQueries(schemadiff.NewTestEnv(), currentDDL, tcase.initialDDL, diffHints)
					require.NoError(t, err)
					require.Nil(t, sdiff, "Expected no schema difference but got: %s", sdiff.CanonicalStatementString())
				}
			}

			// Confirm that the post copy action record(s) are deleted when there's
			// no exec error or conversely that it still exists when there was
			// one.
			res, err := dbClient.ExecuteFetch(fmt.Sprintf(getActionsSQLf, tcase.tableName), expectedPostCopyActionRecs)
			require.NoError(t, err)
			require.Len(t, res.Rows, expectedPostCopyActionRecs,
				"Expected %d post copy action records, got %d", expectedPostCopyActionRecs, len(res.Rows))
		})
	}
}

// TestDeferrableSecondaryKeys tests which secondary keys can be dropped for
// the copy phase: MySQL needs an index that starts with the AUTO_INCREMENT
// column and with the columns of each foreign key, on either side of it.
func TestDeferrableSecondaryKeys(t *testing.T) {
	tests := []struct {
		name           string
		createTable    string
		referencingFKs [][]string
		want           []string
	}{
		{
			name:        "no requirements",
			createTable: "create table t1 (id int not null, c1 int, c2 int, primary key (id), key c1 (c1), key c2 (c2))",
			want:        []string{"c1", "c2"},
		},
		{
			name:        "fulltext keys aren't deferred",
			createTable: "create table t1 (id int not null, c1 int, txt text, primary key (id), key c1 (c1), fulltext key txt (txt))",
			want:        []string{"c1"},
		},
		{
			name:        "auto_increment column not first in the primary key",
			createTable: "create table t1 (id int not null, c1 int not null auto_increment, c2 int, primary key (id, c1), key c2 (c2), key c1 (c1))",
			want:        []string{"c2"},
		},
		{
			name:        "auto_increment column first in the primary key",
			createTable: "create table t1 (id int not null auto_increment, c1 int, primary key (id), key id_c1 (id, c1))",
			want:        []string{"id_c1"},
		},
		{
			name:        "foreign key served by an index that starts with its columns",
			createTable: "create table t1 (id int not null, a int, b int, primary key (id), key a_b (a, b), key b (b), foreign key (a) references t2 (id))",
			want:        []string{"b"},
		},
		{
			name:        "foreign key served by the primary key",
			createTable: "create table t1 (id int not null, c1 int, primary key (id), key id (id), key c1 (c1), foreign key (id) references t2 (id))",
			want:        []string{"id", "c1"},
		},
		{
			name:        "foreign key columns in another order don't count",
			createTable: "create table t1 (id int not null, a int, b int, primary key (id), key b_a (b, a), key a_b (a, b), foreign key (a, b) references t2 (x, y))",
			want:        []string{"b_a"},
		},
		{
			name:        "column prefix index doesn't count",
			createTable: "create table t1 (id int not null, s varchar(100), primary key (id), key s10 (s(10)), key s (s), foreign key (s) references t2 (s))",
			want:        []string{"s10"},
		},
		{
			name:           "referenced by another table",
			createTable:    "create table t1 (id int not null, c1 int not null, c2 int, primary key (id), unique key c1 (c1), key c2 (c2))",
			referencingFKs: [][]string{{"c1"}},
			want:           []string{"c2"},
		},
		{
			name:           "referenced by another table on the primary key",
			createTable:    "create table t1 (id int not null, c1 int, primary key (id), key c1 (c1))",
			referencingFKs: [][]string{{"id"}},
			want:           []string{"c1"},
		},
		{
			// MySQL 8.4 with restrict_fk_on_non_standard_key only accepts c1 for the foreign key.
			name:           "referenced columns prefer a unique key on exactly them",
			createTable:    "create table t1 (id int not null, c1 int not null, c2 int not null, primary key (id), unique key c1_c2 (c1, c2), unique key c1 (c1))",
			referencingFKs: [][]string{{"c1"}},
			want:           []string{"c1_c2"},
		},
		{
			name:           "referenced columns fall back to an index that starts with them",
			createTable:    "create table t1 (id int not null, c1 int not null, c2 int not null, primary key (id), key c2 (c2), key c1_c2 (c1, c2))",
			referencingFKs: [][]string{{"c1"}},
			want:           []string{"c2"},
		},
		{
			name:           "one index serves several requirements",
			createTable:    "create table t1 (id int not null, a int not null, b int not null, primary key (id), key a (a), unique key a_b (a, b), foreign key (a) references t2 (id))",
			referencingFKs: [][]string{{"a", "b"}},
			want:           []string{"a"},
		},
		{
			name:           "self-referencing foreign key",
			createTable:    "create table t1 (id int not null, code int not null, parent_code int, c1 int, primary key (id), unique key code (code), key parent_code (parent_code), key c1 (c1), foreign key (parent_code) references t1 (code))",
			referencingFKs: [][]string{{"code"}},
			want:           []string{"c1"},
		},
	}
	parser := sqlparser.NewTestParser()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := parser.ParseStrictDDL(tt.createTable)
			require.NoError(t, err)
			createTable, ok := stmt.(*sqlparser.CreateTable)
			require.True(t, ok)
			var got []string
			for _, index := range deferrableSecondaryKeys(createTable.GetTableSpec(), tt.referencingFKs) {
				got = append(got, index.Info.Name.String())
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestStashSecondaryKeysReferencedTable tests that the keys of a table that
// foreign keys reference are deferred, except the ones that the foreign keys
// need, and that they are restored after the copy.
func TestStashSecondaryKeysReferencedTable(t *testing.T) {
	ctx := t.Context()
	tests := []struct {
		name         string
		parent       string
		children     []string
		wantStripped []string
	}{
		{
			name:         "single column",
			parent:       "create table stash_parent (id int not null, c1 int not null, c2 int, primary key (id), unique key c1 (c1), key c2 (c2))",
			children:     []string{"create table stash_child (id int not null, p_c1 int not null, primary key (id), key p_c1 (p_c1), foreign key (p_c1) references stash_parent (c1))"},
			wantStripped: []string{"c1", "PRIMARY"},
		},
		{
			// The foreign key references (y, x), so x_y doesn't serve it.
			name:         "multiple columns in index order",
			parent:       "create table stash_parent (id int not null, x int not null, y int not null, primary key (id), unique key x_y (x, y), unique key y_x (y, x))",
			children:     []string{"create table stash_child (id int not null, p_y int not null, p_x int not null, primary key (id), key p_y_p_x (p_y, p_x), foreign key (p_y, p_x) references stash_parent (y, x))"},
			wantStripped: []string{"PRIMARY", "y_x"},
		},
		{
			name:         "child in another database",
			parent:       "create table stash_parent (id int not null, c1 int not null, c2 int, primary key (id), unique key c1 (c1), key c2 (c2))",
			children:     []string{"create table stash_other.stash_child (id int not null, p_c1 int not null, primary key (id), key p_c1 (p_c1), foreign key (p_c1) references " + vrepldb + ".stash_parent (c1))"},
			wantStripped: []string{"c1", "PRIMARY"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vr, dbClient := newStashTestVReplicator(t)
			_, err := dbClient.ExecuteFetch("create database if not exists stash_other", 1)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := dbClient.ExecuteFetch("drop database if exists stash_other", 1)
				assert.NoError(t, err)
			})
			createStashTestTable(t, dbClient, "stash_parent", tt.parent)
			for _, child := range tt.children {
				_, err := dbClient.ExecuteFetch(child, 1)
				require.NoError(t, err)
			}
			t.Cleanup(func() {
				for _, child := range []string{"stash_child", "stash_other.stash_child"} {
					_, err := dbClient.ExecuteFetch("drop table if exists "+child, 1)
					assert.NoError(t, err)
				}
			})
			wantIndexes := tableIndexNames(t, dbClient, "stash_parent")

			referencingFKs, err := vr.getReferencingForeignKeys(ctx)
			require.NoError(t, err)
			require.NoError(t, vr.stashSecondaryKeys(ctx, "stash_parent", referencingFKs["stash_parent"], nil))
			assert.Equal(t, tt.wantStripped, tableIndexNames(t, dbClient, "stash_parent"))

			require.NoError(t, vr.execPostCopyActions(ctx, ctx, "stash_parent"))
			assert.Equal(t, wantIndexes, tableIndexNames(t, dbClient, "stash_parent"))
		})
	}
}

// newStashTestVReplicator returns a vreplicator for a MoveTables stream and a
// DB client using the test database, for tests that stash secondary keys.
func newStashTestVReplicator(t *testing.T) (*vreplicator, binlogplayer.DBClient) {
	tablet := addTablet(100)
	t.Cleanup(func() { deleteTablet(tablet) })
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{Match: "/.*"}},
		},
	}
	id := int32(1)
	stats := binlogplayer.NewStats()
	t.Cleanup(stats.Stop)
	dbClient := playerEngine.dbClientFactoryFiltered()
	require.NoError(t, dbClient.Connect())
	t.Cleanup(dbClient.Close)
	dbName := dbClient.DBName()
	_, err := dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, options) values (%d, 'test', '', '', 99999, 99999, 0, 0, 'Running', '%s', '{}') on duplicate key update workflow='test', source='', pos='', max_tps=99999, max_replication_lag=99999, time_updated=0, transaction_timestamp=0, state='Running', db_name='%s'",
		id, dbName, dbName), 1)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, query := range []string{
			"delete from _vt.post_copy_action",
			fmt.Sprintf("delete from _vt.vreplication where id = %d", id),
		} {
			_, err := dbClient.ExecuteFetch(query, 1)
			assert.NoError(t, err)
		}
	})
	_, err = dbClient.ExecuteFetch("use "+dbName, 1)
	require.NoError(t, err)
	vr := newVReplicator(id, bls, newTabletConnector(tablet), stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
	vr.WorkflowType = int32(binlogdatapb.VReplicationWorkflowType_MoveTables)
	return vr, dbClient
}

// createStashTestTable creates a table in the test database and drops it when
// the test ends.
func createStashTestTable(t *testing.T, dbClient binlogplayer.DBClient, name, createTable string) {
	t.Cleanup(func() {
		_, err := dbClient.ExecuteFetch("drop table if exists "+name, 1)
		assert.NoError(t, err)
	})
	_, err := dbClient.ExecuteFetch(createTable, 1)
	require.NoError(t, err)
}

// tableIndexNames returns the names of the table's indexes, in order.
func tableIndexNames(t *testing.T, dbClient binlogplayer.DBClient, tableName string) []string {
	res, err := dbClient.ExecuteFetch(fmt.Sprintf("select distinct index_name from information_schema.statistics where table_schema=database() and table_name='%s' order by index_name", tableName), 10)
	require.NoError(t, err)
	var names []string
	for _, row := range res.Rows {
		names = append(names, row[0].ToString())
	}
	return names
}

// TestDeferSecondaryKeysShardMergeEarlierActions tests a shard merge whose two
// streams an earlier version left with the same post copy action, after it
// failed to drop the AUTO_INCREMENT column's only key. One stream then defers
// the other key, the other one has nothing left to defer, and both post copy
// actions must still succeed when the latter finishes copying first.
func TestDeferSecondaryKeysShardMergeEarlierActions(t *testing.T) {
	ctx := t.Context()
	tablet := addTablet(100)
	defer deleteTablet(tablet)
	dbClient := playerEngine.dbClientFactoryFiltered()
	require.NoError(t, dbClient.Connect())
	t.Cleanup(dbClient.Close)
	dbName := dbClient.DBName()
	const tableName = "stash_merge"
	t.Cleanup(func() {
		_, err := dbClient.ExecuteFetch("drop table if exists "+dbName+"."+tableName, 1)
		assert.NoError(t, err)
		_, err = dbClient.ExecuteFetch("delete from _vt.post_copy_action where table_name='"+tableName+"'", 1)
		assert.NoError(t, err)
		_, err = dbClient.ExecuteFetch("delete from _vt.vreplication where id in (1, 2)", 1)
		assert.NoError(t, err)
	})
	_, err := dbClient.ExecuteFetch(fmt.Sprintf("create table %s.%s (id int not null, c1 int not null auto_increment, c2 int default null, primary key (id, c1), key c1 (c1), key c2 (c2))", dbName, tableName), 1)
	require.NoError(t, err)

	earlier, err := json.Marshal(PostCopyAction{
		Type: PostCopyActionSQL,
		Task: fmt.Sprintf("alter table %s.%s add key c1 (c1), add key c2 (c2)", dbName, tableName),
	})
	require.NoError(t, err)
	stats := binlogplayer.NewStats()
	defer stats.Stop()
	newStream := func(id int32) *vreplicator {
		_, err := dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, options) values (%d, 'test', '', '', 99999, 99999, 0, 0, 'Running', '%s', '{}')", id, dbName), 1)
		require.NoError(t, err)
		_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.post_copy_action (vrepl_id, table_name, action) values (%d, '%s', '%s')", id, tableName, earlier), 1)
		require.NoError(t, err)
		bls := &binlogdatapb.BinlogSource{
			Keyspace: env.KeyspaceName,
			Shard:    env.ShardName,
			Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}},
		}
		vr := newVReplicator(id, bls, newTabletConnector(tablet), stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
		vr.WorkflowType = int32(binlogdatapb.VReplicationWorkflowType_Reshard)
		return vr
	}
	first, second := newStream(1), newStream(2)

	// The first stream defers key c2, the second one finds nothing left to defer.
	require.NoError(t, stashSecondaryKeysAsRetry(ctx, first, tableName))
	require.NoError(t, stashSecondaryKeysAsRetry(ctx, second, tableName))

	indexes := func() []string {
		qr, err := dbClient.ExecuteFetch(fmt.Sprintf("select distinct index_name from information_schema.statistics where table_schema='%s' and table_name='%s' order by index_name", dbName, tableName), -1)
		require.NoError(t, err)
		var names []string
		for _, row := range qr.Rows {
			names = append(names, row[0].ToString())
		}
		return names
	}

	// The second stream finishes copying first, and leaves re-adding key c2 to the
	// first one, as their post copy actions are the same.
	require.NoError(t, second.execPostCopyActions(ctx, ctx, tableName))
	assert.Equal(t, []string{"c1", "PRIMARY"}, indexes())
	require.NoError(t, first.execPostCopyActions(ctx, ctx, tableName))
	assert.Equal(t, []string{"c1", "c2", "PRIMARY"}, indexes())
	qr, err := dbClient.ExecuteFetch("select id from _vt.post_copy_action where table_name='"+tableName+"'", -1)
	require.NoError(t, err)
	assert.Empty(t, qr.Rows)
}

// TestMergeEarlierPostCopyAction tests merging the stream's post copy action
// from an earlier attempt into the one that it is about to save.
func TestMergeEarlierPostCopyAction(t *testing.T) {
	ctx := t.Context()
	tablet := addTablet(100)
	defer deleteTablet(tablet)
	dbClient := playerEngine.dbClientFactoryFiltered()
	require.NoError(t, dbClient.Connect())
	t.Cleanup(dbClient.Close)
	dbName := dbClient.DBName()
	const id, tableName = int32(1), "stash_merge_earlier"
	t.Cleanup(func() {
		_, err := dbClient.ExecuteFetch("drop table if exists "+dbName+"."+tableName, 1)
		assert.NoError(t, err)
		_, err = dbClient.ExecuteFetch("delete from _vt.post_copy_action where table_name='"+tableName+"'", 1)
		assert.NoError(t, err)
	})
	// The table has key c1, and key c2 was dropped.
	_, err := dbClient.ExecuteFetch(fmt.Sprintf("create table %s.%s (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1))", dbName, tableName), 1)
	require.NoError(t, err)

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}},
	}
	stats := binlogplayer.NewStats()
	defer stats.Stop()
	vr := newVReplicator(id, bls, newTabletConnector(tablet), stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
	vr.WorkflowType = int32(binlogdatapb.VReplicationWorkflowType_Reshard)
	sqlAction := func(task string) string {
		action, err := json.Marshal(PostCopyAction{Type: PostCopyActionSQL, Task: fmt.Sprintf(task, dbName+"."+tableName)})
		require.NoError(t, err)
		return string(action)
	}

	tests := []struct {
		name string
		// earlier is the post copy action that an earlier attempt saved.
		earlier string
		// reAdd re-adds the keys that the stream is about to drop.
		reAdd    string
		want     string
		wantCode vtrpcpb.Code
	}{
		{
			name:    "earlier key dropped",
			earlier: sqlAction("alter table %s add key c2 (c2)"),
			reAdd:   "alter table %s add key c1 (c1)",
			want:    "alter table %s add key c1 (c1), add key c2 (c2)",
		},
		{
			name:    "earlier key still there",
			earlier: sqlAction("alter table %s add key c1 (c1)"),
			reAdd:   "alter table %s add key c1 (c1)",
			want:    "alter table %s add key c1 (c1)",
		},
		{
			// Another stream of a shard merge dropped key c2 after this stream
			// decided to drop it, so it must be re-added once.
			name:    "key dropped meanwhile",
			earlier: sqlAction("alter table %s add key c2 (c2)"),
			reAdd:   "alter table %s add key c1 (c1), add key c2 (c2)",
			want:    "alter table %s add key c1 (c1), add key c2 (c2)",
		},
		{
			name:     "task not a string",
			earlier:  `{"type": 1, "task": 3}`,
			reAdd:    "alter table %s add key c1 (c1)",
			wantCode: vtrpcpb.Code_FAILED_PRECONDITION,
		},
		{
			name:     "not a SQL action",
			earlier:  fmt.Sprintf(`{"type": %d, "task": "alter table %s.%s add key c2 (c2)"}`, PostCopyActionNone, dbName, tableName),
			reAdd:    "alter table %s add key c1 (c1)",
			wantCode: vtrpcpb.Code_FAILED_PRECONDITION,
		},
		{
			name:     "not an ALTER TABLE",
			earlier:  sqlAction("drop table %s"),
			reAdd:    "alter table %s add key c1 (c1)",
			wantCode: vtrpcpb.Code_FAILED_PRECONDITION,
		},
		{
			name:     "not only adding keys",
			earlier:  sqlAction("alter table %s add key c2 (c2), drop key c1"),
			reAdd:    "alter table %s add key c1 (c1)",
			wantCode: vtrpcpb.Code_FAILED_PRECONDITION,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := vr.vre.env.Parser().ParseStrictDDL(fmt.Sprintf(tt.reAdd, dbName+"."+tableName))
			require.NoError(t, err)
			alterReAdd := stmt.(*sqlparser.AlterTable)

			earlierID, err := vr.mergeEarlierPostCopyAction(ctx, tableName, &savedPostCopyAction{id: 7, action: tt.earlier}, alterReAdd)
			if tt.wantCode != vtrpcpb.Code_OK {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, vterrors.Code(err), err.Error())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, uint64(7), earlierID)
			assert.Equal(t, fmt.Sprintf(tt.want, dbName+"."+tableName), sqlparser.String(alterReAdd))
		})
	}
}

// TestInitTablesForCopySerializable tests that the copy phase defers secondary
// keys when the stream's client uses the SERIALIZABLE isolation level, which
// turns plain reads in a transaction into locking reads.
func TestInitTablesForCopySerializable(t *testing.T) {
	ctx := t.Context()
	tablet := addTablet(100)
	defer deleteTablet(tablet)
	dbClient := playerEngine.dbClientFactoryFiltered()
	require.NoError(t, dbClient.Connect())
	t.Cleanup(dbClient.Close)
	dbName := dbClient.DBName()
	const id, tableName = int32(1), "stash_serializable"
	cleanup := func() {
		for _, query := range []string{
			"drop table if exists " + dbName + "." + tableName,
			fmt.Sprintf("delete from _vt.post_copy_action where vrepl_id = %d", id),
			fmt.Sprintf("delete from _vt.copy_state where vrepl_id = %d", id),
			fmt.Sprintf("delete from _vt.vreplication_log where vrepl_id = %d", id),
		} {
			_, err := dbClient.ExecuteFetch(query, 1)
			assert.NoError(t, err)
		}
	}
	t.Cleanup(func() {
		cleanup()
		_, err := dbClient.ExecuteFetch(fmt.Sprintf("delete from _vt.vreplication where id = %d", id), 1)
		assert.NoError(t, err)
	})
	_, err := dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, workflow_type, defer_secondary_keys, options) values (%d, 'test', '', '', 99999, 99999, 0, 0, 'Init', '%s', %d, 1, '{}')",
		id, dbName, binlogdatapb.VReplicationWorkflowType_Reshard), 1)
	require.NoError(t, err)
	_, err = dbClient.ExecuteFetch("set session transaction isolation level serializable", 1)
	require.NoError(t, err)

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}},
	}
	stats := binlogplayer.NewStats()
	defer stats.Stop()
	vr := newVReplicator(id, bls, newTabletConnector(tablet), stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
	vr.WorkflowType = int32(binlogdatapb.VReplicationWorkflowType_Reshard)

	for name, earlier := range map[string]string{
		"no earlier post copy action": "",
		"earlier post copy action":    "alter table %s add key c1 (c1)",
	} {
		t.Run(name, func(t *testing.T) {
			cleanup()
			_, err := dbClient.ExecuteFetch(fmt.Sprintf("create table %s.%s (id int not null, c1 int default null, c2 int default null, primary key (id), key c1 (c1), key c2 (c2))", dbName, tableName), 1)
			require.NoError(t, err)
			if earlier != "" {
				// An earlier attempt saved its post copy action but didn't drop the key.
				action, err := json.Marshal(PostCopyAction{Type: PostCopyActionSQL, Task: fmt.Sprintf(earlier, dbName+"."+tableName)})
				require.NoError(t, err)
				_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.post_copy_action (vrepl_id, table_name, action) values (%d, '%s', %s)", id, tableName, encodeString(string(action))), 1)
				require.NoError(t, err)
			}
			vr.colInfoMap, err = vr.buildColInfoMap(ctx)
			require.NoError(t, err)

			require.NoError(t, newVCopier(vr).initTablesForCopy(ctx))

			qr, err := dbClient.ExecuteFetch(fmt.Sprintf("select action from _vt.post_copy_action where vrepl_id=%d and table_name='%s'", id, tableName), 1)
			require.NoError(t, err)
			require.Len(t, qr.Rows, 1)
			var action PostCopyAction
			require.NoError(t, json.Unmarshal([]byte(qr.Rows[0][0].ToString()), &action))
			assert.Equal(t, fmt.Sprintf("alter table %s.%s add key c1 (c1), add key c2 (c2)", dbName, tableName), action.Task)
			qr, err = dbClient.ExecuteFetch(fmt.Sprintf("select distinct index_name from information_schema.statistics where table_schema='%s' and table_name='%s'", dbName, tableName), -1)
			require.NoError(t, err)
			require.Len(t, qr.Rows, 1)
			assert.Equal(t, "PRIMARY", qr.Rows[0][0].ToString())
		})
	}
}

// stashSecondaryKeysAsRetry stashes the table's secondary keys like a new
// attempt of the stream's copy phase, which first reads the post copy actions
// that earlier attempts saved.
func stashSecondaryKeysAsRetry(ctx context.Context, vr *vreplicator, tableName string) error {
	earlier, err := vr.getPostCopyActions()
	if err != nil {
		return err
	}
	return vr.stashSecondaryKeys(ctx, tableName, nil, earlier[tableName])
}

// TestCancelledDeferSecondaryKeys tests that the ALTER
// TABLE statement used to re-add secondary keys (when
// the --defer-secondary-keys flag was used), after
// copying all rows, is properly killed when the context
// is cancelled -- e.g. due to the VReplication engine
// closing for a tablet transition during a PRS. It also
// tests that the ANALYZE TABLE run at the end of a copy
// cycle is killed the same way.
type (
	// stalledDbaDaemon simulates a stalled DBA connection setup:
	// GetDbaConnection blocks until the given context is done -- so an
	// unbounded context would block it forever -- and attemptDone is
	// closed when the attempt ends.
	stalledDbaDaemon struct {
		mysqlctl.MysqlDaemon
		attemptDone chan struct{}
	}
)

func (d *stalledDbaDaemon) GetDbaConnection(ctx context.Context) (*dbconnpool.DBConnection, error) {
	defer close(d.attemptDone)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestCancelledDeferSecondaryKeys(t *testing.T) {
	// Skip the test for MariaDB as it does not have
	// performance_schema enabled by default.
	version, err := mysqlctl.GetVersionString()
	require.NoError(t, err)
	flavor, _, err := mysqlctl.ParseVersionString(version)
	require.NoError(t, err)
	if flavor == mysqlctl.FlavorMariaDB {
		t.Skipf("Skipping test as it's not supported with %s", flavor)
	}

	ctx := t.Context()
	tablet := addTablet(100)
	defer deleteTablet(tablet)
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "t1",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
	}
	// The test env uses the same factory for both dba and
	// filtered connections.
	dbconfigs.GlobalDBConfigs.Filtered.User = "vt_dba"
	id := int32(1)
	vsclient := newTabletConnector(tablet)
	stats := binlogplayer.NewStats()
	defer stats.Stop()
	dbaconn := playerEngine.dbClientFactoryDba()
	err = dbaconn.Connect()
	require.NoError(t, err)
	defer dbaconn.Close()
	dbClient := playerEngine.dbClientFactoryFiltered()
	err = dbClient.Connect()
	require.NoError(t, err)
	defer dbClient.Close()
	dbName := dbClient.DBName()
	// Ensure there's a dummy vreplication workflow record
	_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, options) values (%d, 'test', '', '', 99999, 99999, 0, 0, 'Running', '%s', '{}') on duplicate key update workflow='test', source='', pos='', max_tps=99999, max_replication_lag=99999, time_updated=0, transaction_timestamp=0, state='Running', db_name='%s'",
		id, dbName, dbName), 1)
	require.NoError(t, err)
	defer func() {
		_, err = dbClient.ExecuteFetch(fmt.Sprintf("delete from _vt.vreplication where id = %d", id), 1)
		require.NoError(t, err)
	}()
	vr := newVReplicator(id, bls, vsclient, stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
	vr.WorkflowType = int32(binlogdatapb.VReplicationWorkflowType_MoveTables)
	getCurrentDDL := func(tableName string) string {
		req := &tabletmanagerdatapb.GetSchemaRequest{Tables: []string{tableName}}
		sd, err := env.Mysqld.GetSchema(t.Context(), dbName, req)
		require.NoError(t, err)
		require.Len(t, sd.TableDefinitions, 1)
		return removeVersionDifferences(sd.TableDefinitions[0].Schema)
	}
	getActionsSQLf := "select action from _vt.post_copy_action where vrepl_id=%d and table_name='%s'"

	tableName := "t1"
	ddl := fmt.Sprintf("create table %s.t1 (id int not null, c1 int default null, c2 int default null, primary key(id), index c1 (c1), index c2 (c2))", dbName)
	withoutPKs := "create table t1 (id int not null, c1 int default null, c2 int default null, primary key(id))"
	alter := fmt.Sprintf("alter table %s.t1 add key c1 (c1), add key c2 (c2)", dbName)

	testCases := []struct {
		name string
		// setup returns the stopCtx to pass to execPostCopyActions and
		// the function which triggers the interruption of the in-flight
		// post copy action.
		setup func(t *testing.T) (stopCtx context.Context, interrupt func())
		// interruptBeforeStart interrupts before execPostCopyActions is
		// even called rather than while the ALTER is known to be running.
		// The interruption must not be lost when it arrives while no
		// action is executing.
		interruptBeforeStart bool
		// stalledKill simulates a stalled DBA connection setup during
		// the kill attempt. The attempt must fail once its timeout
		// expires -- rather than blocking forever -- after which the
		// in-flight action is simply left to complete.
		stalledKill bool
		// analyze interrupts the ANALYZE TABLE of a table with
		// stats_auto_recalc=0 instead of the post copy actions.
		analyze bool
	}{
		{
			// The stop context is cancelled when the controller is
			// stopped, e.g. when stopping or deleting the workflow.
			name: "workflow stopped",
			setup: func(t *testing.T) (context.Context, func()) {
				stopCtx, stopCancel := context.WithCancel(t.Context())
				t.Cleanup(stopCancel)
				return stopCtx, stopCancel
			},
		},
		{
			// A cancellation that arrives when no action is currently
			// executing must still interrupt the actions promptly. If it
			// were lost, a subsequently started action would block the
			// controller with nothing left to interrupt it.
			name: "workflow stopped before actions started",
			setup: func(t *testing.T) (context.Context, func()) {
				stopCtx, stopCancel := context.WithCancel(t.Context())
				t.Cleanup(stopCancel)
				return stopCtx, stopCancel
			},
			interruptBeforeStart: true,
		},
		{
			// A stalled DBA connection setup must not leave the kill
			// attempt blocked forever.
			name: "workflow stopped with stalled kill connection",
			setup: func(t *testing.T) (context.Context, func()) {
				stopCtx, stopCancel := context.WithCancel(t.Context())
				t.Cleanup(stopCancel)
				return stopCtx, stopCancel
			},
			stalledKill: true,
		},
		{
			// An ANALYZE TABLE waiting for a lock on the table must be
			// interrupted the same way.
			name: "workflow stopped while analyzing",
			setup: func(t *testing.T) (context.Context, func()) {
				stopCtx, stopCancel := context.WithCancel(t.Context())
				t.Cleanup(stopCancel)
				return stopCtx, stopCancel
			},
			analyze: true,
		},
		{
			// The engine's context is cancelled on tablet shutdown or
			// transition. This case must run last as the shared test
			// engine cannot be re-opened within this test.
			name: "engine closed",
			setup: func(t *testing.T) (context.Context, func()) {
				return t.Context(), func() { playerEngine.cancel() }
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.analyze {
				// A table whose statistics are never recalculated
				// automatically, with rows that ANALYZE TABLE would count.
				_, err = dbClient.ExecuteFetch(fmt.Sprintf("create table %s.%s (id int not null, primary key(id)) stats_auto_recalc=0", dbName, tableName), 1)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, err := dbClient.ExecuteFetch(fmt.Sprintf("drop table %s.%s", dbName, tableName), 1)
					require.NoError(t, err)
				})
				_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into %s.%s values (1), (2), (3)", dbName, tableName), 1)
				require.NoError(t, err)

				stopCtx, interrupt := tc.setup(t)
				done := make(chan struct{})
				t.Cleanup(func() {
					// analyzeTableIfStatsAutoRecalcDisabled uses the shared
					// dbClient, so wait for it after the cleanup below has
					// unlocked the table, before the earlier cleanups use the
					// shared dbClient too.
					select {
					case <-done:
					case <-time.After(30 * time.Second):
						t.Error("analyzeTableIfStatsAutoRecalcDisabled did not return, and may still be using the shared dbClient")
					}
				})

				// Lock the table to block the ANALYZE TABLE so that we can
				// be sure that it runs and we can KILL it.
				_, err = dbaconn.ExecuteFetch(fmt.Sprintf("lock table %s.%s write", dbName, tableName), 1)
				require.NoError(t, err)
				t.Cleanup(func() {
					// A no-op if the test already unlocked them.
					_, err := dbaconn.ExecuteFetch("unlock tables", 1)
					require.NoError(t, err)
				})

				// A stop is expected, so it's logged at Info, not as a
				// failure to analyze the table.
				var logMu sync.Mutex
				var infoLogs, warnLogs []string
				oldInfo, oldWarn := log.Info, log.Warn
				log.Info = func(msg string, _ ...slog.Attr) {
					logMu.Lock()
					defer logMu.Unlock()
					infoLogs = append(infoLogs, msg)
				}
				log.Warn = func(msg string, _ ...slog.Attr) {
					logMu.Lock()
					defer logMu.Unlock()
					warnLogs = append(warnLogs, msg)
				}
				t.Cleanup(func() { log.Info, log.Warn = oldInfo, oldWarn })

				var interrupted atomic.Bool
				go func() {
					defer close(done)
					interrupted.Store(vr.analyzeTableIfStatsAutoRecalcDisabled(stopCtx, tableName))
				}()
				query := fmt.Sprintf("select count(*) from performance_schema.events_statements_current where sql_text = 'analyze table `%s`.`%s`'", dbName, tableName)
				waitForQueryResult(t, dbaconn, query, "1")

				// Stop the workflow while the ANALYZE TABLE is blocked: it
				// must be killed rather than left waiting for the lock.
				interrupt()
				require.Eventually(t, func() bool {
					select {
					case <-done:
						return true
					default:
						return false
					}
				}, 30*time.Second, 10*time.Millisecond)

				_, err = dbaconn.ExecuteFetch("unlock tables", 1)
				require.NoError(t, err)
				// It reports that the table still needs analyzing, so that
				// the caller keeps its copy state.
				assert.True(t, interrupted.Load())
				logMu.Lock()
				assert.Contains(t, infoLogs, "The table was not analyzed, as the controller stopped")
				assert.NotContains(t, warnLogs, "Unable to analyze the table")
				logMu.Unlock()

				// The killed ANALYZE TABLE did not update the statistics.
				res, err := dbaconn.ExecuteFetch(fmt.Sprintf("select n_rows from mysql.innodb_table_stats where database_name = '%s' and table_name = '%s'", dbName, tableName), 1)
				require.NoError(t, err)
				require.Len(t, res.Rows, 1)
				assert.Equal(t, "0", res.Rows[0][0].ToString())

				// A copy that can resume keeps the table's copy state, so that
				// the resumed copy analyzes the table. An atomic copy can't
				// resume, so it finishes the table without the ANALYZE TABLE
				// rather than fail the workflow.
				_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.copy_state (vrepl_id, table_name) values (%d, '%s')", id, tableName), 1)
				require.NoError(t, err)
				copyStateRows := func() string {
					res, err := dbaconn.ExecuteFetch(fmt.Sprintf("select count(*) from _vt.copy_state where vrepl_id = %d and table_name = '%s'", id, tableName), 1)
					require.NoError(t, err)
					return res.Rows[0][0].ToString()
				}
				vc := newVCopier(vr)
				var doneLogged int
				logDone := func() { doneLogged++ }
				require.NoError(t, vc.runPostCopyActionsAndDeleteCopyState(t.Context(), stopCtx, tableName, true, logDone))
				assert.Equal(t, "1", copyStateRows())
				assert.Zero(t, doneLogged)
				require.NoError(t, vc.runPostCopyActionsAndDeleteCopyState(t.Context(), stopCtx, tableName, false, logDone))
				assert.Equal(t, "0", copyStateRows())
				assert.Equal(t, 1, doneLogged)
				return
			}

			// Create the table.
			_, err = dbClient.ExecuteFetch(ddl, 1)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := dbClient.ExecuteFetch(fmt.Sprintf("drop table %s.%s", dbName, tableName), 1)
				require.NoError(t, err)
				_, err = dbClient.ExecuteFetch(fmt.Sprintf("delete from _vt.post_copy_action where vrepl_id=%d", id), 1)
				require.NoError(t, err)
			})

			// Setup the ALTER work.
			err = vr.stashSecondaryKeys(ctx, tableName, nil, nil)
			require.NoError(t, err)

			stopCtx, interrupt := tc.setup(t)

			var killAttemptDone chan struct{}
			if tc.stalledKill {
				killAttemptDone = make(chan struct{})
				vr.mysqld = &stalledDbaDaemon{MysqlDaemon: env.Mysqld, attemptDone: killAttemptDone}
				t.Cleanup(func() { vr.mysqld = env.Mysqld })
			}

			done := make(chan struct{})
			errCh := make(chan error, 1)
			t.Cleanup(func() {
				// If the test failed before execPostCopyActions returned,
				// wait for it here -- after the cleanup below has unlocked
				// the tables -- as it uses the shared dbClient connection
				// on its way out and would otherwise corrupt it for the
				// cleanups and test cases that follow.
				select {
				case <-done:
				case <-time.After(30 * time.Second):
				}
			})

			// Lock the table to block execution of the ALTER so
			// that we can be sure that it runs and we can KILL it.
			_, err = dbaconn.ExecuteFetch(fmt.Sprintf("lock table %s.%s write", dbName, tableName), 1)
			require.NoError(t, err)
			t.Cleanup(func() {
				// A no-op if the test already unlocked them.
				_, err := dbaconn.ExecuteFetch("unlock tables", 1)
				require.NoError(t, err)
			})

			if tc.interruptBeforeStart {
				interrupt()
			}

			// The ALTER should block on the table lock.
			go func() {
				defer close(done)
				errCh <- vr.execPostCopyActions(ctx, stopCtx, tableName)
			}()

			if !tc.interruptBeforeStart {
				// Confirm that the expected ALTER query is being attempted.
				query := fmt.Sprintf("select count(*) from performance_schema.events_statements_current where sql_text = '%s'", alter)
				waitForQueryResult(t, dbaconn, query, "1")

				// Interrupt the post copy action while the ALTER is
				// running/blocked.
				interrupt()
			}

			if tc.stalledKill {
				// The kill attempt is bounded, so the stalled connection
				// setup must fail on its own once the attempt's timeout
				// expires.
				require.Eventually(t, func() bool {
					select {
					case <-killAttemptDone:
						return true
					default:
						return false
					}
				}, 30*time.Second, 10*time.Millisecond)
				// The kill failed and there are no retries, so the ALTER
				// remains; unlock the table to let it -- and with it the
				// post copy actions -- complete.
				_, err = dbaconn.ExecuteFetch("unlock tables", 1)
				require.NoError(t, err)
			}

			// Wait for execPostCopyActions to return. Use a generous
			// CI-safe timeout as resource-starved runners can pause
			// things for multiple seconds.
			require.Eventually(t, func() bool {
				select {
				case <-done:
					return true
				default:
					return false
				}
			}, 30*time.Second, 10*time.Millisecond)
			actionErr := <-errCh
			if tc.stalledKill {
				// The actions completed normally after the failed kill.
				require.NoError(t, actionErr)
			} else {
				require.Error(t, actionErr)
				if !tc.interruptBeforeStart {
					assert.True(t, strings.EqualFold(actionErr.Error(), "EOF (errno 2013) (sqlstate HY000) during query: "+alter),
						"unexpected error: %v", actionErr)
				}
			}

			_, err = dbaconn.ExecuteFetch("unlock tables", 1)
			require.NoError(t, err)

			currentDDL := getCurrentDDL(tableName)
			if tc.stalledKill {
				// Confirm that the ALTER to re-add the secondary keys
				// succeeded as it was never killed.
				assert.False(t, strings.EqualFold(stripCruft(withoutPKs), stripCruft(currentDDL)),
					"Expected the secondary keys to have been re-added, got: %s", forError(currentDDL))
			} else {
				// Confirm that the ALTER to re-add the secondary keys
				// did not succeed.
				assert.True(t, strings.EqualFold(stripCruft(withoutPKs), stripCruft(currentDDL)),
					"Expected: %s\n     Got: %s", forError(withoutPKs), forError(currentDDL))
			}

			// Confirm that we successfully attempted to kill it.
			query := "select count(*) from performance_schema.events_statements_history where digest_text = 'KILL ?' and errors = 0"
			res, err := dbaconn.ExecuteFetch(query, 1)
			require.NoError(t, err)
			assert.Len(t, res.Rows, 1)
			// TODO: figure out why the KILL never shows up...
			// require.Equal(t, "1", res.Rows[0][0].ToString())

			res, err = dbClient.ExecuteFetch(fmt.Sprintf(getActionsSQLf, id, tableName), 1)
			require.NoError(t, err)
			if tc.stalledKill {
				// The completed actions deleted their record.
				require.Empty(t, res.Rows)
			} else {
				// Confirm that the post copy action record still exists
				// so it will later be retried.
				require.Len(t, res.Rows, 1)
			}
		})
	}
}

// TestResumingFromPreviousWorkflowKeepingRowsCopied tests that when you
// resume a workflow started by another tablet (eg. a reparent occurred),
// the rows_copied does not reset to zero but continues along from where
// it left off.
func TestResumingFromPreviousWorkflowKeepingRowsCopied(t *testing.T) {
	_, cancel := context.WithCancel(t.Context())
	defer cancel()
	tablet := addTablet(100)
	defer deleteTablet(tablet)
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "t1",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
	}
	// The test env uses the same factory for both dba and
	// filtered connections.
	dbconfigs.GlobalDBConfigs.Filtered.User = "vt_dba"
	id := int32(1)

	vsclient := newTabletConnector(tablet)
	stats := binlogplayer.NewStats()
	defer stats.Stop()

	dbaconn := playerEngine.dbClientFactoryDba()
	err := dbaconn.Connect()
	require.NoError(t, err)
	defer dbaconn.Close()

	dbClient := playerEngine.dbClientFactoryFiltered()
	err = dbClient.Connect()
	require.NoError(t, err)
	defer dbClient.Close()

	dbName := dbClient.DBName()
	rowsCopied := int64(500000)
	// Ensure there's an existing vreplication workflow
	_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, rows_copied, options) values (%d, 'test', '', '', 99999, 99999, 0, 0, 'Running', '%s', %v, '{}') on duplicate key update workflow='test', source='', pos='', max_tps=99999, max_replication_lag=99999, time_updated=0, transaction_timestamp=0, state='Running', db_name='%s', rows_copied=%v",
		id, dbName, rowsCopied, dbName, rowsCopied), 1)
	require.NoError(t, err)
	defer func() {
		_, err = dbClient.ExecuteFetch(fmt.Sprintf("delete from _vt.vreplication where id = %d", id), 1)
		require.NoError(t, err)
	}()
	vr := newVReplicator(id, bls, vsclient, stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
	assert.Equal(t, rowsCopied, vr.stats.CopyRowCount.Get())
}

// stripCruft removes all whitespace unicode chars and backticks.
func stripCruft(in string) string {
	out := strings.Builder{}
	for _, r := range in {
		if unicode.IsSpace(r) || r == '`' {
			continue
		}
		out.WriteRune(r)
	}
	return out.String()
}

// forError returns a string for humans to easily compare in
// in error messages.
func forError(in string) string {
	mid := strings.ToLower(in)
	// condense multiple spaces into one.
	mid = regexp.MustCompile(`\s+`).ReplaceAllString(mid, " ")
	sr := strings.NewReplacer(
		"\t", "",
		"\n", "",
		"\r", "",
		"`", "",
		"( ", "(",
		" )", ")",
	)
	return sr.Replace(mid)
}

// removeVersionDifferences removes portions of a CREATE TABLE statement
// that differ between versions:
//   - 8.0 no longer includes display widths for integer or year types
//   - MySQL and MariaDB versions differ in what table options they display
func removeVersionDifferences(in string) string {
	out := in
	var re *regexp.Regexp
	for _, baseType := range []string{"int", "year"} {
		re = regexp.MustCompile(fmt.Sprintf(`(?i)%s\(([0-9]*)?\)`, baseType))
		out = re.ReplaceAllString(out, baseType)
	}
	re = regexp.MustCompile(`(?i)engine[\s]*=[\s]*innodb.*$`)
	out = re.ReplaceAllString(out, "")
	return out
}

// TestAnalyzeTableIfStatsAutoRecalcDisabled tests which tables are analyzed at
// the end of a copy cycle, and that a table is counted as analyzed only when
// ANALYZE TABLE reports success.
func TestAnalyzeTableIfStatsAutoRecalcDisabled(t *testing.T) {
	// The test env uses the same factory for both dba and filtered
	// connections.
	oldUser := dbconfigs.GlobalDBConfigs.Filtered.User
	dbconfigs.GlobalDBConfigs.Filtered.User = "vt_dba"
	t.Cleanup(func() { dbconfigs.GlobalDBConfigs.Filtered.User = oldUser })
	dbaconn := playerEngine.dbClientFactoryDba()
	require.NoError(t, dbaconn.Connect())
	t.Cleanup(dbaconn.Close)
	dbClient := playerEngine.dbClientFactoryFiltered()
	require.NoError(t, dbClient.Connect())
	t.Cleanup(dbClient.Close)
	dbName := dbClient.DBName()
	stats := binlogplayer.NewStats()
	t.Cleanup(stats.Stop)
	execDba := func(t *testing.T, query string) *sqltypes.Result {
		qr, err := dbaconn.ExecuteFetch(query, 10)
		require.NoError(t, err)
		return qr
	}
	// The new connection reads the workflow's settings.
	id := int32(1)
	execDba(t, fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, options) values (%d, 'test', '', '', 99999, 99999, 0, 0, 'Running', '%s', '{}') on duplicate key update workflow='test', source='', pos='', max_tps=99999, max_replication_lag=99999, time_updated=0, transaction_timestamp=0, state='Running', db_name='%s'",
		id, dbName, dbName))
	t.Cleanup(func() { execDba(t, fmt.Sprintf("delete from _vt.vreplication where id = %d", id)) })
	// An engine of its own, as TestCancelledDeferSecondaryKeys closes the shared
	// one, and a closed engine stops the ANALYZE TABLE before it runs.
	vre := &Engine{
		ctx:                     t.Context(),
		env:                     playerEngine.env,
		dbClientFactoryFiltered: playerEngine.dbClientFactoryFiltered,
		dbClientFactoryDba:      playerEngine.dbClientFactoryDba,
	}
	vr := newVReplicator(id, &binlogdatapb.BinlogSource{}, nil, stats, dbClient, env.Mysqld, vre, vttablet.DefaultVReplicationConfig)
	tableName := "analyze_t1"
	nRows := func(t *testing.T) string {
		qr := execDba(t, fmt.Sprintf("select n_rows from mysql.innodb_table_stats where database_name = '%s' and table_name = '%s'", dbName, tableName))
		require.Len(t, qr.Rows, 1)
		return qr.Rows[0][0].ToString()
	}
	// The helpers take the calling test, so that a failure in a subtest is
	// reported as that subtest's.
	// failureLogs counts the workflow log's entries for a failure to analyze
	// the table.
	failureLogs := func(t *testing.T) string {
		qr := execDba(t, fmt.Sprintf("select count(*) from _vt.vreplication_log where vrepl_id = %d and message like 'Unable to analyze the %s table%%'", id, tableName))
		return qr.Rows[0][0].ToString()
	}

	testCases := []struct {
		name         string
		tableOptions string
		// globalAutoRecalcOff turns innodb_stats_auto_recalc off.
		globalAutoRecalcOff bool
		// globalPersistentOff turns innodb_stats_persistent off.
		globalPersistentOff bool
		// lockStats holds the table's row in mysql.innodb_table_stats past
		// the lock wait timeout, so that ANALYZE TABLE fails.
		lockStats bool
		// lockTable holds a write lock on the table past the metadata lock
		// wait timeout, so that ANALYZE TABLE fails.
		lockTable bool
		// wantAnalyzed is whether the table's statistics are refreshed.
		wantAnalyzed bool
	}{
		{
			name:         "stats_auto_recalc=0",
			tableOptions: "stats_auto_recalc=0",
			wantAnalyzed: true,
		},
		{
			name: "default option",
		},
		{
			name:                "default option with innodb_stats_auto_recalc off",
			globalAutoRecalcOff: true,
			wantAnalyzed:        true,
		},
		{
			name:                "stats_auto_recalc=1 with innodb_stats_auto_recalc off",
			tableOptions:        "stats_auto_recalc=1",
			globalAutoRecalcOff: true,
		},
		{
			// STATS_AUTO_RECALC only applies to InnoDB's persistent
			// statistics.
			name:                "MEMORY table with innodb_stats_auto_recalc off",
			tableOptions:        "engine=memory",
			globalAutoRecalcOff: true,
		},
		{
			name:         "MyISAM table with stats_auto_recalc=0",
			tableOptions: "engine=myisam stats_auto_recalc=0",
		},
		{
			name:         "stats_persistent=0 and stats_auto_recalc=0",
			tableOptions: "stats_persistent=0 stats_auto_recalc=0",
		},
		{
			name:                "stats_auto_recalc=0 with innodb_stats_persistent off",
			tableOptions:        "stats_auto_recalc=0",
			globalPersistentOff: true,
		},
		{
			name:                "stats_persistent=1 and stats_auto_recalc=0 with innodb_stats_persistent off",
			tableOptions:        "stats_persistent=1 stats_auto_recalc=0",
			globalPersistentOff: true,
			wantAnalyzed:        true,
		},
		{
			name:         "table locked past the metadata lock wait timeout",
			tableOptions: "stats_auto_recalc=0",
			lockTable:    true,
		},
		{
			name:         "statistics locked past the lock wait timeout",
			tableOptions: "stats_auto_recalc=0",
			lockStats:    true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.globalAutoRecalcOff {
				execDba(t, "set @@global.innodb_stats_auto_recalc = 0")
				t.Cleanup(func() { execDba(t, "set @@global.innodb_stats_auto_recalc = 1") })
			}
			if tc.globalPersistentOff {
				execDba(t, "set @@global.innodb_stats_persistent = 0")
				t.Cleanup(func() { execDba(t, "set @@global.innodb_stats_persistent = 1") })
			}
			execDba(t, fmt.Sprintf("create table %s.%s (id int not null, primary key(id)) %s", dbName, tableName, tc.tableOptions))
			t.Cleanup(func() { execDba(t, fmt.Sprintf("drop table %s.%s", dbName, tableName)) })
			execDba(t, fmt.Sprintf("insert into %s.%s values (1), (2), (3)", dbName, tableName))
			t.Cleanup(func() { execDba(t, fmt.Sprintf("delete from _vt.vreplication_log where vrepl_id = %d", id)) })

			if tc.lockStats {
				// ANALYZE TABLE's update of the statistics uses the global
				// lock wait timeout, not the session's.
				timeout := execDba(t, "select @@global.innodb_lock_wait_timeout").Rows[0][0].ToString()
				execDba(t, "set @@global.innodb_lock_wait_timeout = 1")
				t.Cleanup(func() { execDba(t, "set @@global.innodb_lock_wait_timeout = "+timeout) })
				execDba(t, "begin")
				execDba(t, fmt.Sprintf("select * from mysql.innodb_table_stats where database_name = '%s' and table_name = '%s' for update", dbName, tableName))
				t.Cleanup(func() { execDba(t, "rollback") })
			}
			if tc.lockTable {
				oldTimeout := analyzeLockWaitTimeout
				analyzeLockWaitTimeout = time.Second
				t.Cleanup(func() { analyzeLockWaitTimeout = oldTimeout })
				execDba(t, fmt.Sprintf("lock tables %s.%s write", dbName, tableName))
				t.Cleanup(func() { execDba(t, "unlock tables") })
			}

			var logMu sync.Mutex
			var infoLogs, warnLogs []string
			oldInfo, oldWarn := log.Info, log.Warn
			log.Info = func(msg string, _ ...slog.Attr) {
				logMu.Lock()
				defer logMu.Unlock()
				infoLogs = append(infoLogs, msg)
			}
			log.Warn = func(msg string, _ ...slog.Attr) {
				logMu.Lock()
				defer logMu.Unlock()
				warnLogs = append(warnLogs, msg)
			}
			t.Cleanup(func() { log.Info, log.Warn = oldInfo, oldWarn })

			// It returns true only when the controller stopped. A stop at the
			// deadline, by killing an ANALYZE TABLE left waiting for a lock,
			// fails the test instead of hanging it.
			stopCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			assert.False(t, vr.analyzeTableIfStatsAutoRecalcDisabled(stopCtx, tableName))
			if tc.lockTable {
				// nRows reads mysql.innodb_table_stats on this connection,
				// which LOCK TABLES doesn't allow until it is unlocked.
				execDba(t, "unlock tables")
			}

			logMu.Lock()
			defer logMu.Unlock()
			if tc.wantAnalyzed {
				assert.Contains(t, infoLogs, "Analyzed the table, as InnoDB does not recalculate its statistics automatically")
				assert.Empty(t, warnLogs)
				assert.Equal(t, "3", nRows(t))
				assert.Equal(t, "0", failureLogs(t))
				return
			}
			assert.NotContains(t, infoLogs, "Analyzed the table, as InnoDB does not recalculate its statistics automatically")
			if !tc.lockStats && !tc.lockTable {
				assert.Empty(t, warnLogs)
				assert.Equal(t, "0", failureLogs(t))
				return
			}
			assert.Contains(t, warnLogs, "Unable to analyze the table")
			// The failure is in the workflow's log too, where Workflow show
			// surfaces it.
			assert.Equal(t, "1", failureLogs(t))
			execDba(t, "rollback")
			assert.Equal(t, "0", nRows(t))
		})
	}
}

// waitForQueryResult polls on the test goroutine rather than with
// require.Eventually, whose condition goroutine outlives a timeout and would
// keep using dbc while the test's cleanups use it too.
func waitForQueryResult(t *testing.T, dbc binlogplayer.DBClient, query, val string) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		res, err := dbc.ExecuteFetch(query, 1)
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		if res.Rows[0][0].ToString() == val {
			return
		}
		require.Truef(t, time.Now().Before(deadline), "query %s did not return expected value of %s", query, val)
		time.Sleep(50 * time.Millisecond)
	}
}

func TestThrottlerAppNames(t *testing.T) {
	ctx := t.Context()

	tablet := addTablet(100)
	defer deleteTablet(tablet)
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "t1",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
	}
	id := int32(1)
	vsclient := newTabletConnector(tablet)
	stats := binlogplayer.NewStats()
	defer stats.Stop()
	dbClient := playerEngine.dbClientFactoryFiltered()
	err := dbClient.Connect()
	require.NoError(t, err)
	defer dbClient.Close()
	dbName := dbClient.DBName()
	// Ensure there's a dummy vreplication workflow record
	_, err = dbClient.ExecuteFetch(fmt.Sprintf("insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, options) values (%d, 'test_workflow', '', '', 99999, 99999, 0, 0, 'Running', '%s', '{}') on duplicate key update workflow='test', source='', pos='', max_tps=99999, max_replication_lag=99999, time_updated=0, transaction_timestamp=0, state='Running', db_name='%s'",
		id, dbName, dbName), 1)
	require.NoError(t, err)
	defer func() {
		_, err = dbClient.ExecuteFetch(fmt.Sprintf("delete from _vt.vreplication where id = %d", id), 1)
		require.NoError(t, err)
	}()
	vr := newVReplicator(id, bls, vsclient, stats, dbClient, env.Mysqld, playerEngine, vttablet.DefaultVReplicationConfig)
	settings, _, err := vr.loadSettings(ctx, newVDBClient(dbClient, stats, vttablet.DefaultVReplicationConfig.RelayLogMaxItems))
	require.NoError(t, err)

	throttlerAppName := vr.throttlerAppName()
	assert.Contains(t, throttlerAppName, "test_workflow")
	assert.Contains(t, throttlerAppName, "vreplication")
	assert.NotContains(t, throttlerAppName, "vcopier")
	assert.NotContains(t, throttlerAppName, "vplayer")

	vp := newVPlayer(vr, settings, nil, replication.Position{}, "")
	assert.Contains(t, vp.throttlerAppName, "test_workflow")
	assert.Contains(t, vp.throttlerAppName, "vreplication")
	assert.Contains(t, vp.throttlerAppName, "vplayer")
	assert.NotContains(t, vp.throttlerAppName, "vcopier")

	vc := newVCopier(vr)
	assert.Contains(t, vc.throttlerAppName, "test_workflow")
	assert.Contains(t, vc.throttlerAppName, "vreplication")
	assert.Contains(t, vc.throttlerAppName, "vcopier")
	assert.NotContains(t, vc.throttlerAppName, "vplayer")
}

// TestStateMetricNotStuckAfterFailedErrorWrite reproduces issue #20012.
//
// setState() advances the in-memory state metric (stats.State) *before* it
// writes state='Error' to _vt.vreplication. When that UPDATE fails — e.g. the
// target MySQL is read-only during a reparent (errno 1290) — setState returns
// an error, so vr.state and the persisted row stay at their prior value
// (Copying) and no vreplication_log row is written, yet the metric has already
// been left reporting "Error". The controller retry loop then resumes the
// stream, but the metric stays stuck on "Error" until the next *successful*
// state change (in production this was ~34h later, on copy completion).
//
// This drives that exact sequence — a failed Error write followed by the
// settings re-read the retry loop performs — and asserts the observable
// invariant: the exported state metric must reflect the persisted state
// (Copying), never a transition the stream never actually committed. It fails
// on main (metric stuck "Error") and passes once the in-memory state is kept
// consistent with the persisted row.
func TestStateMetricNotStuckAfterFailedErrorWrite(t *testing.T) {
	stats := binlogplayer.NewStats()
	defer stats.Stop()
	stats.State.Store(binlogdatapb.VReplicationWorkflowState_Copying.String())

	mockDBClient := binlogplayer.NewMockDBClient(t)
	defer mockDBClient.Close()

	// 1. The Copying stream hits a terminal apply error, so setState(Error)
	//    tries to persist state='Error'. The target is read-only, so the
	//    UPDATE fails exactly as it did in production (errno 1290).
	readOnlyErr := sqlerror.NewSQLError(sqlerror.EROptionPreventsStatement, "HY000",
		"The MySQL server is running with the --read-only option so it cannot execute this statement")
	mockDBClient.ExpectRequestRE("update _vt.vreplication set state='Error'.*where id=1", nil, readOnlyErr)

	// 2. The controller retry loop re-reads settings; the persisted row is
	//    still Copying because the Error write never landed.
	settingsResp := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"pos|stop_pos|max_tps|max_replication_lag|state|workflow_type|workflow|workflow_sub_type|defer_secondary_keys|options",
			"varbinary|varbinary|int64|int64|varbinary|int64|varchar|int64|int64|varchar",
		),
		"MySQL56/1b03758e-0dd0-4d39-b0dc-bb7acede17c1:1-1083||9223372036854775807|9223372036854775807|Copying|1|wf|0|0|{}",
	)
	mockDBClient.ExpectRequest(binlogplayer.TestGetWorkflowQueryId1, settingsResp, nil)
	mockDBClient.ExpectRequest("select count(distinct table_name) from _vt.copy_state where vrepl_id=1",
		sqltypes.MakeTestResult(sqltypes.MakeTestFields("count", "int64"), "0"), nil)

	vr := &vreplicator{
		id:       1,
		stats:    stats,
		dbClient: newVDBClient(mockDBClient, stats, vttablet.DefaultVReplicationConfig.RelayLogMaxItems),
		state:    binlogdatapb.VReplicationWorkflowState_Copying,
	}

	// The Error write fails; the stream never actually left Copying.
	err := vr.setState(binlogdatapb.VReplicationWorkflowState_Error, "terminal error: read-only target")
	require.Error(t, err)
	require.Equal(t, binlogdatapb.VReplicationWorkflowState_Copying, vr.state,
		"vr.state must not advance when the state write fails")

	// The retry loop re-reads the (still Copying) settings.
	settings, _, err := vr.loadSettings(context.Background(), vr.dbClient)
	require.NoError(t, err)
	require.Equal(t, binlogdatapb.VReplicationWorkflowState_Copying, settings.State)

	// Invariant (#20012): the exported metric must reflect the persisted
	// state, not the "Error" transition that was never committed.
	assert.Equal(t, binlogdatapb.VReplicationWorkflowState_Copying.String(), stats.State.Load(),
		"state metric must reflect the persisted state (Copying), not a stuck Error")
}
