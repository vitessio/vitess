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
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/log/logtest"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	"vitess.io/vitess/go/vt/vterrors"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	testSettingsResponse = &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "pos", Type: sqltypes.VarBinary},
			{Name: "stop_pos", Type: sqltypes.VarBinary},
			{Name: "max_tps", Type: sqltypes.Int64},
			{Name: "max_replication_lag", Type: sqltypes.Int64},
			{Name: "state", Type: sqltypes.VarBinary},
			{Name: "workflow_type", Type: sqltypes.Int64},
			{Name: "workflow", Type: sqltypes.VarChar},
			{Name: "workflow_sub_type", Type: sqltypes.Int64},
			{Name: "defer_secondary_keys", Type: sqltypes.Int64},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{
			{
				sqltypes.NewVarBinary("MariaDB/0-1-1083"), // pos
				sqltypes.NULL,                          // stop_pos
				sqltypes.NewInt64(9223372036854775807), // max_tps
				sqltypes.NewInt64(9223372036854775807), // max_replication_lag
				sqltypes.NewVarBinary(binlogdatapb.VReplicationWorkflowState_Running.String()), // state
				sqltypes.NewInt64(1),      // workflow_type
				sqltypes.NewVarChar("wf"), // workflow
				sqltypes.NewInt64(0),      // workflow_sub_type
				sqltypes.NewInt64(0),      // defer_secondary_keys
			},
		},
	}
	testSelectorResponse1      = &sqltypes.Result{Rows: [][]sqltypes.Value{{sqltypes.NewInt64(1)}}}
	testSelectorResponse2      = &sqltypes.Result{Rows: [][]sqltypes.Value{{sqltypes.NewInt64(1)}, {sqltypes.NewInt64(2)}}}
	testDMLResponse            = &sqltypes.Result{RowsAffected: 1}
	testPos                    = "MariaDB/0-1-1083"
	defaultTabletPickerOptions = discovery.TabletPickerOptions{}
)

func setTabletTypesStr(tabletTypesStr string) func() {
	oldTabletTypesStr := vttablet.DefaultVReplicationConfig.TabletTypesStr
	vttablet.DefaultVReplicationConfig.TabletTypesStr = tabletTypesStr
	return func() {
		vttablet.DefaultVReplicationConfig.TabletTypesStr = oldTabletTypesStr
	}
}

func TestControllerKeyRange(t *testing.T) {
	resetBinlogClient()
	wantTablet := addTablet(100)
	defer deleteTablet(wantTablet)
	params := map[string]string{
		"id":      "1",
		"state":   binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":  fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
		"options": "{}",
	}

	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.ExpectRequestRE("update _vt.vreplication set message='Picked source tablet.*", testDMLResponse, nil)
	dbClient.ExpectRequest("update _vt.vreplication set state='Running', message='' where id=1", testDMLResponse, nil)
	dbClient.ExpectRequest(binlogplayer.TestGetWorkflowQueryId1, testSettingsResponse, nil)
	dbClient.ExpectRequest("begin", nil, nil)
	dbClient.ExpectRequest("insert into t values(1)", testDMLResponse, nil)
	dbClient.ExpectRequestRE("update _vt.vreplication set pos='MariaDB/0-1-1235', time_updated=.*", testDMLResponse, nil)
	dbClient.ExpectRequest("commit", nil, nil)

	dbClientFactory := func() binlogplayer.DBClient { return dbClient }
	mysqld := &mysqlctl.FakeMysqlDaemon{}
	mysqld.MysqlPort.Store(3306)
	vre := NewTestEngine(nil, wantTablet.GetAlias().Cell, mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

	defer setTabletTypesStr("replica")()
	ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)
	defer func() {
		dbClient.ExpectRequest("update _vt.vreplication set state='Stopped', message='context canceled' where id=1", testDMLResponse, nil)
		ct.Stop(true)
	}()

	dbClient.Wait()
	expectFBCRequest(t, wantTablet, testPos, nil, &topodatapb.KeyRange{End: []byte{0x80}})
}

func TestControllerTables(t *testing.T) {
	wantTablet := addTablet(100)
	defer deleteTablet(wantTablet)
	resetBinlogClient()

	params := map[string]string{
		"id":      "1",
		"state":   binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":  fmt.Sprintf(`keyspace:"%s" shard:"0" tables:"table1" tables:"/funtables_/" `, env.KeyspaceName),
		"options": "{}",
	}

	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.ExpectRequestRE("update _vt.vreplication set message='Picked source tablet.*", testDMLResponse, nil)
	dbClient.ExpectRequest("update _vt.vreplication set state='Running', message='' where id=1", testDMLResponse, nil)
	dbClient.ExpectRequest(binlogplayer.TestGetWorkflowQueryId1, testSettingsResponse, nil)
	dbClient.ExpectRequest("begin", nil, nil)
	dbClient.ExpectRequest("insert into t values(1)", testDMLResponse, nil)
	dbClient.ExpectRequestRE("update _vt.vreplication set pos='MariaDB/0-1-1235', time_updated=.*", testDMLResponse, nil)
	dbClient.ExpectRequest("commit", nil, nil)

	dbClientFactory := func() binlogplayer.DBClient { return dbClient }
	mysqld := &mysqlctl.FakeMysqlDaemon{
		Schema: &tabletmanagerdatapb.SchemaDefinition{
			DatabaseSchema: "",
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:              "table1",
					Columns:           []string{"id", "msg", "keyspace_id"},
					PrimaryKeyColumns: []string{"id"},
					Type:              tmutils.TableBaseTable,
				},
				{
					Name:              "funtables_one",
					Columns:           []string{"id", "msg", "keyspace_id"},
					PrimaryKeyColumns: []string{"id"},
					Type:              tmutils.TableBaseTable,
				},
				{
					Name:              "excluded_table",
					Columns:           []string{"id", "msg", "keyspace_id"},
					PrimaryKeyColumns: []string{"id"},
					Type:              tmutils.TableBaseTable,
				},
			},
		},
	}
	mysqld.MysqlPort.Store(3306)
	vre := NewTestEngine(nil, wantTablet.GetAlias().Cell, mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)
	defer setTabletTypesStr("replica")()
	ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)
	defer func() {
		dbClient.ExpectRequest("update _vt.vreplication set state='Stopped', message='context canceled' where id=1", testDMLResponse, nil)
		ct.Stop(true)
	}()

	dbClient.Wait()
	expectFBCRequest(t, wantTablet, testPos, []string{"table1", "funtables_one"}, nil)
}

func TestControllerBadID(t *testing.T) {
	params := map[string]string{
		"id":      "bad",
		"options": "{}",
	}
	_, err := newController(t.Context(), params, nil, nil, nil, "", nil, nil, defaultTabletPickerOptions)
	want := `strconv.ParseInt: parsing "bad": invalid syntax`
	require.EqualErrorf(t, err, want, "newController err: %v, want %v", err, want)
}

func TestControllerStopped(t *testing.T) {
	params := map[string]string{
		"id":      "1",
		"state":   binlogdatapb.VReplicationWorkflowState_Stopped.String(),
		"options": "{}",
	}

	ct, err := newController(t.Context(), params, nil, nil, nil, "", nil, nil, defaultTabletPickerOptions)
	require.NoError(t, err)
	defer ct.Stop(true)

	select {
	case <-ct.done:
	default:
		assert.Failf(t, "context not closed", "context should be closed, but is not: %v", ct)
	}
}

func TestControllerOverrides(t *testing.T) {
	resetBinlogClient()
	wantTablet := addTablet(100)
	defer deleteTablet(wantTablet)

	params := map[string]string{
		"id":           "1",
		"state":        binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":       fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
		"cell":         env.Cells[0],
		"tablet_types": "replica",
		"options":      "{}",
	}

	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.ExpectRequestRE("update _vt.vreplication set message='Picked source tablet.*", testDMLResponse, nil)
	dbClient.ExpectRequest("update _vt.vreplication set state='Running', message='' where id=1", testDMLResponse, nil)
	dbClient.ExpectRequest(binlogplayer.TestGetWorkflowQueryId1, testSettingsResponse, nil)
	dbClient.ExpectRequest("begin", nil, nil)
	dbClient.ExpectRequest("insert into t values(1)", testDMLResponse, nil)
	dbClient.ExpectRequestRE("update _vt.vreplication set pos='MariaDB/0-1-1235', time_updated=.*", testDMLResponse, nil)
	dbClient.ExpectRequest("commit", nil, nil)

	dbClientFactory := func() binlogplayer.DBClient { return dbClient }
	mysqld := &mysqlctl.FakeMysqlDaemon{}
	mysqld.MysqlPort.Store(3306)
	vre := NewTestEngine(nil, wantTablet.GetAlias().Cell, mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

	defer setTabletTypesStr("rdonly")()
	ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)
	defer func() {
		dbClient.ExpectRequest("update _vt.vreplication set state='Stopped', message='context canceled' where id=1", testDMLResponse, nil)
		ct.Stop(true)
	}()

	dbClient.Wait()
	expectFBCRequest(t, wantTablet, testPos, nil, &topodatapb.KeyRange{End: []byte{0x80}})
}

func TestControllerCanceledContext(t *testing.T) {
	wantTablet := addTablet(100)
	defer deleteTablet(wantTablet)

	params := map[string]string{
		"id":      "1",
		"state":   binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":  fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
		"options": "{}",
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	vre := NewTestEngine(nil, wantTablet.GetAlias().Cell, nil, nil, nil, "", nil)

	ct, err := newController(ctx, params, nil, nil, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)
	defer ct.Stop(true)

	select {
	case <-ct.done:
	case <-time.After(1 * time.Second):
		assert.Failf(t, "context not closed", "context should be closed, but is not: %v", ct)
	}
}

func TestControllerRetry(t *testing.T) {
	savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay }()
	vttablet.DefaultVReplicationConfig.RetryDelay = 10 * time.Millisecond

	resetBinlogClient()
	defer deleteTablet(addTablet(100))

	params := map[string]string{
		"id":           "1",
		"state":        binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":       fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
		"cell":         env.Cells[0],
		"tablet_types": "replica",
		"options":      "{}",
	}

	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.ExpectRequestRE("update _vt.vreplication set message='Picked source tablet.*", testDMLResponse, nil)
	dbClient.ExpectRequest("update _vt.vreplication set state='Running', message='' where id=1", testDMLResponse, nil)
	dbClient.ExpectRequest(binlogplayer.TestGetWorkflowQueryId1, nil, errors.New("(expected error)"))
	dbClient.ExpectRequest("update _vt.vreplication set state='Error', message='error (expected error) in selecting vreplication settings select pos, stop_pos, max_tps, max_replication_lag, state, workflow_type, workflow, workflow_sub_type, defer_secondary_keys, options from _vt.vreplication where id=1' where id=1", testDMLResponse, nil)
	dbClient.ExpectRequestRE("update _vt.vreplication set message='Picked source tablet.*", testDMLResponse, nil)
	dbClient.ExpectRequest("update _vt.vreplication set state='Running', message='' where id=1", testDMLResponse, nil)
	dbClient.ExpectRequest(binlogplayer.TestGetWorkflowQueryId1, testSettingsResponse, nil)
	dbClient.ExpectRequest("begin", nil, nil)
	dbClient.ExpectRequest("insert into t values(1)", testDMLResponse, nil)
	dbClient.ExpectRequestRE("update _vt.vreplication set pos='MariaDB/0-1-1235', time_updated=.*", testDMLResponse, nil)
	dbClient.ExpectRequest("commit", nil, nil)
	dbClientFactory := func() binlogplayer.DBClient { return dbClient }
	mysqld := &mysqlctl.FakeMysqlDaemon{}
	mysqld.MysqlPort.Store(3306)
	vre := NewTestEngine(nil, env.Cells[0], mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

	defer setTabletTypesStr("rdonly")()
	ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)
	defer ct.Stop(true)

	dbClient.Wait()
}

func TestControllerStopPosition(t *testing.T) {
	resetBinlogClient()
	wantTablet := addTablet(100)
	defer deleteTablet(wantTablet)

	params := map[string]string{
		"id":      "1",
		"state":   binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":  fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
		"options": "{}",
	}

	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.ExpectRequestRE("update _vt.vreplication set message='Picked source tablet.*", testDMLResponse, nil)
	dbClient.ExpectRequest("update _vt.vreplication set state='Running', message='' where id=1", testDMLResponse, nil)
	withStop := &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "pos", Type: sqltypes.VarBinary},
			{Name: "stop_pos", Type: sqltypes.VarBinary},
			{Name: "max_tps", Type: sqltypes.Int64},
			{Name: "max_replication_lag", Type: sqltypes.Int64},
			{Name: "state", Type: sqltypes.VarBinary},
			{Name: "workflow_type", Type: sqltypes.Int64},
			{Name: "workflow", Type: sqltypes.VarChar},
			{Name: "workflow_sub_type", Type: sqltypes.Int64},
			{Name: "defer_secondary_keys", Type: sqltypes.Int64},
		},
		InsertID: 0,
		Rows: [][]sqltypes.Value{
			{
				sqltypes.NewVarBinary("MariaDB/0-1-1083"),                                      // pos
				sqltypes.NewVarBinary("MariaDB/0-1-1235"),                                      // stop_pos
				sqltypes.NewInt64(9223372036854775807),                                         // max_tps
				sqltypes.NewInt64(9223372036854775807),                                         // max_replication_lag
				sqltypes.NewVarBinary(binlogdatapb.VReplicationWorkflowState_Running.String()), // state
				sqltypes.NewInt64(1),                                                           // workflow_type
				sqltypes.NewVarChar("wf"),                                                      // workflow
				sqltypes.NewInt64(1),                                                           // workflow_sub_type
				sqltypes.NewInt64(1),                                                           // defer_secondary_keys
			},
		},
	}
	dbClient.ExpectRequest(binlogplayer.TestGetWorkflowQueryId1, withStop, nil)
	dbClient.ExpectRequest("begin", nil, nil)
	dbClient.ExpectRequest("insert into t values(1)", testDMLResponse, nil)
	dbClient.ExpectRequestRE("update _vt.vreplication set pos='MariaDB/0-1-1235', time_updated=.*", testDMLResponse, nil)
	dbClient.ExpectRequest("commit", nil, nil)
	dbClient.ExpectRequest("update _vt.vreplication set state='Stopped', message='Reached stopping position, done playing logs' where id=1", testDMLResponse, nil)

	dbClientFactory := func() binlogplayer.DBClient { return dbClient }
	mysqld := &mysqlctl.FakeMysqlDaemon{}
	mysqld.MysqlPort.Store(3306)
	vre := NewTestEngine(nil, wantTablet.GetAlias().Cell, mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

	ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)
	defer func() {
		dbClient.ExpectRequest("update _vt.vreplication set state='Stopped', message='context canceled' where id=1", testDMLResponse, nil)
		ct.Stop(true)
	}()

	// Also confirm that replication stopped.
	select {
	case <-ct.done:
	case <-time.After(1 * time.Second):
		assert.Failf(t, "context not closed", "context should be closed, but is not: %v", ct)
	}

	dbClient.Wait()
	expectFBCRequest(t, wantTablet, testPos, nil, &topodatapb.KeyRange{End: []byte{0x80}})
}

// Test how tablet picker errors are handled.
func TestControllerTabletPickerErrors(t *testing.T) {
	type testCase struct {
		name              string
		tabletTypesStr    string
		setupFunc         func()
		expectRetry       bool
		expectedErrSubstr string
	}

	tcases := []testCase{
		{
			name:              "canceled context from picker timeout",
			tabletTypesStr:    "replica",
			setupFunc:         func() { /* don't add any tablets, so tablet picker times out */ },
			expectRetry:       true, // tablet picker errors should always retry
			expectedErrSubstr: "context has expired",
		},
		{
			name:              "failed precondition from invalid tablet type",
			tabletTypesStr:    "invalid_tablet_type",
			setupFunc:         func() { /* tablet type parsing will fail, so no need to register tablets */ },
			expectRetry:       true, // tablet picker errors should always retry
			expectedErrSubstr: "failed to parse list of tablet types",
		},
	}

	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
			defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay }()
			vttablet.DefaultVReplicationConfig.RetryDelay = 10 * time.Millisecond

			savedPickerDelay := discovery.GetTabletPickerRetryDelay()
			defer discovery.SetTabletPickerRetryDelay(savedPickerDelay)
			discovery.SetTabletPickerRetryDelay(10 * time.Millisecond)

			resetBinlogClient()

			if tc.setupFunc != nil {
				tc.setupFunc()
			}

			params := map[string]string{
				"id":           "1",
				"state":        binlogdatapb.VReplicationWorkflowState_Running.String(),
				"source":       fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
				"cell":         env.Cells[0],
				"tablet_types": tc.tabletTypesStr,
				"options":      "{}",
			}

			dbClient := binlogplayer.NewMockDBClient(t)
			dbClient.AddInvariant("update _vt.vreplication set message=", testDMLResponse)
			dbClient.AddInvariant("update _vt.vreplication set state=", testDMLResponse)

			dbClientFactory := func() binlogplayer.DBClient { return dbClient }
			mysqld := &mysqlctl.FakeMysqlDaemon{}
			mysqld.MysqlPort.Store(3306)
			vre := NewTestEngine(nil, env.Cells[0], mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

			// We use blpStats to ensure that we triggered the expected error.
			blpStats := binlogplayer.NewStats()
			defer blpStats.Stop()

			ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], blpStats, vre, defaultTabletPickerOptions)
			require.NoError(t, err)

			select {
			case <-ct.done:
				require.FailNow(t, "Controller stopped unexpectedly, expected it to keep retrying")
			case <-time.After(500 * time.Millisecond):
				ct.Stop(true)

				records := blpStats.History.Records()
				var foundExpectedErr bool
				var lastMsg string
				for _, rec := range records {
					if r, ok := rec.(*binlogplayer.StatsHistoryRecord); ok {
						lastMsg = r.Message
						if strings.Contains(r.Message, tc.expectedErrSubstr) {
							foundExpectedErr = true
							break
						}
					}
				}

				require.True(t, foundExpectedErr, "Expected error containing %q in history, but last message was: %s", tc.expectedErrSubstr, lastMsg)

				require.True(t, tc.expectRetry, "Expected controller to fail immediately, but it kept retrying. Last error: %s", lastMsg)
			}
		})
	}
}

// Test how replication errors are handled.
func TestControllerReplicationErrors(t *testing.T) {
	type testCase struct {
		name         string
		code         vtrpcpb.Code
		msg          string
		shouldRetry  bool
		ignoreTablet bool
	}

	tcases := []testCase{
		{
			name:         "failed precondition",
			code:         vtrpcpb.Code_FAILED_PRECONDITION,
			msg:          "",
			shouldRetry:  true,
			ignoreTablet: false,
		},
		{
			name:         "gtid mismatch",
			code:         vtrpcpb.Code_INVALID_ARGUMENT,
			msg:          vterrors.GTIDSetMismatch + " aa",
			shouldRetry:  true,
			ignoreTablet: true,
		},
		{
			name:         "unavailable",
			code:         vtrpcpb.Code_UNAVAILABLE,
			msg:          "",
			shouldRetry:  true,
			ignoreTablet: false,
		},
		{
			name:         "invalid argument",
			code:         vtrpcpb.Code_INVALID_ARGUMENT,
			msg:          "final error",
			shouldRetry:  true, // Although this is a non-ephemeral error, in vreplication controller we will still retry.
			ignoreTablet: false,
		},
		{
			name:         "query interrupted",
			code:         vtrpcpb.Code_UNKNOWN,
			msg:          "vttablet: rpc error: code = Unknown desc = Query execution was interrupted, maximum statement execution time exceeded (errno 3024) (sqlstate HY000)",
			shouldRetry:  true,
			ignoreTablet: false,
		},
		{
			name:         "binary log purged",
			code:         vtrpcpb.Code_UNKNOWN,
			msg:          "vttablet: rpc error: code = Unknown desc = stream (at source tablet) error @ 013c5ddc-dd89-11ed-b3a1-125a006436b9:1-305627274: Cannot replicate because the source purged required binary logs (errno 1236) (sqlstate HY000)",
			shouldRetry:  true,
			ignoreTablet: true,
		},
		{
			name:         "source purged required gtids",
			code:         vtrpcpb.Code_UNKNOWN,
			msg:          "vttablet: rpc error: code = Unknown desc = Cannot replicate because the source purged required binary logs. Missing transactions are: 013c5ddc-dd89-11ed-b3a1-125a006436b9:305627275-305627280 (errno 1789) (sqlstate HY000)",
			shouldRetry:  true,
			ignoreTablet: true,
		},
		{
			name:         "non-ephemeral sql error",
			code:         vtrpcpb.Code_UNKNOWN,
			msg:          "vttablet: rpc error: code = Unknown desc = Duplicate entry '1' for key 'PRIMARY' (errno 1062) (sqlstate 23000)",
			shouldRetry:  true, // Although this is a non-ephemeral error, in vreplication controller we will still retry.
			ignoreTablet: false,
		},
	}

	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
			defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay }()
			vttablet.DefaultVReplicationConfig.RetryDelay = 10 * time.Millisecond

			resetBinlogClient()

			ctx := t.Context()
			err := env.AddCell(ctx, "cell2")
			require.NoError(t, err)

			err = env.TopoServ.CreateCellsAlias(ctx, "region1", &topodatapb.CellsAlias{
				Cells: []string{"cell1", "cell2"},
			})
			require.NoError(t, err)
			defer env.TopoServ.DeleteCellsAlias(ctx, "region1")

			tablet1 := addTabletWithCell(100, env.Cells[0])
			tablet2 := addTabletWithCell(200, env.Cells[1])
			defer deleteTablet(tablet1)
			defer deleteTablet(tablet2)

			params := map[string]string{
				"id":           "1",
				"state":        binlogdatapb.VReplicationWorkflowState_Running.String(),
				"source":       fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
				"cell":         "",
				"tablet_types": "replica",
				"options":      "{}",
			}

			pickedTablets := []uint32{}
			var mu sync.Mutex

			oldErrors := fakeBinlogClientErrorsByTablet
			defer func() { fakeBinlogClientErrorsByTablet = oldErrors }()
			fakeBinlogClientErrorsByTablet = map[uint32]error{
				100: vterrors.New(tc.code, tc.msg),
			}

			oldCallback := fakeBinlogClientCallback
			defer func() { fakeBinlogClientCallback = oldCallback }()
			fakeBinlogClientCallback = func(tablet *topodatapb.Tablet) {
				mu.Lock()
				defer mu.Unlock()
				pickedTablets = append(pickedTablets, tablet.Alias.Uid)
			}

			dbClient := binlogplayer.NewMockDBClient(t)
			dbClient.AddInvariant("update _vt.vreplication set message=", testDMLResponse)
			dbClient.AddInvariant("update _vt.vreplication set state=", testDMLResponse)
			dbClient.AddInvariant("select pos", testSettingsResponse)
			dbClient.AddInvariant("begin", testDMLResponse)
			dbClient.AddInvariant("insert into t", testDMLResponse)
			dbClient.AddInvariant("update _vt.vreplication set pos=", testDMLResponse)
			dbClient.AddInvariant("commit", testDMLResponse)

			dbClientFactory := func() binlogplayer.DBClient { return dbClient }
			mysqld := &mysqlctl.FakeMysqlDaemon{}
			mysqld.MysqlPort.Store(3306)
			vre := NewTestEngine(nil, env.Cells[0], mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

			defer setTabletTypesStr("replica")()

			ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
			require.NoError(t, err)

			expectedPicks := 2
			if !tc.shouldRetry && !tc.ignoreTablet {
				// For TabletErrorActionFail, we will only pick one tablet and stop.
				expectedPicks = 1
			}
			require.Eventually(t, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(pickedTablets) >= expectedPicks
			}, 30*time.Second, 10*time.Millisecond)

			ct.Stop(true)

			mu.Lock()
			defer mu.Unlock()

			if tc.ignoreTablet {
				require.Equal(t, []uint32{100, 200}, pickedTablets[:2])
			} else if tc.shouldRetry {
				require.Equal(t, []uint32{100, 100}, pickedTablets[:2])
			} else {
				require.Equal(t, []uint32{100}, pickedTablets)
			}
		})
	}
}

// Test what happens when all tablets are added to the ignore list.
func TestControllerIgnoreListExhaustion(t *testing.T) {
	savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay }()
	vttablet.DefaultVReplicationConfig.RetryDelay = 10 * time.Millisecond

	// Reduce tablet picker retry delay to speed up the test.
	oldPickerDelay := discovery.GetTabletPickerRetryDelay()
	defer discovery.SetTabletPickerRetryDelay(oldPickerDelay)
	discovery.SetTabletPickerRetryDelay(10 * time.Millisecond)

	resetBinlogClient()

	ctx := t.Context()
	err := env.AddCell(ctx, "cell2")
	require.NoError(t, err)

	err = env.TopoServ.CreateCellsAlias(ctx, "region1", &topodatapb.CellsAlias{
		Cells: []string{"cell1", "cell2"},
	})
	require.NoError(t, err)
	defer env.TopoServ.DeleteCellsAlias(ctx, "region1")

	tablet1 := addTabletWithCell(100, env.Cells[0])
	tablet2 := addTabletWithCell(200, env.Cells[1])
	defer deleteTablet(tablet1)
	defer deleteTablet(tablet2)

	params := map[string]string{
		"id":           "1",
		"state":        binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":       fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
		"cell":         "",
		"tablet_types": "replica",
		"options":      "{}",
	}

	pickedTablets := []uint32{}
	var mu sync.Mutex

	oldErrorQueues := fakeBinlogClientErrorQueuesByTablet
	defer func() { fakeBinlogClientErrorQueuesByTablet = oldErrorQueues }()
	// Create a queue of errors for each tablet, after the queue is exhausted, the tablet will not return any errors.
	fakeBinlogClientErrorQueuesByTablet = map[uint32][]error{
		100: {vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.GTIDSetMismatch+" tablet 100")},
		200: {vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.GTIDSetMismatch+" tablet 200")},
	}

	oldCallback := fakeBinlogClientCallback
	defer func() { fakeBinlogClientCallback = oldCallback }()
	fakeBinlogClientCallback = func(tablet *topodatapb.Tablet) {
		mu.Lock()
		defer mu.Unlock()
		pickedTablets = append(pickedTablets, tablet.Alias.Uid)
	}

	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.AddInvariant("update _vt.vreplication set message=", testDMLResponse)
	dbClient.AddInvariant("update _vt.vreplication set state=", testDMLResponse)
	dbClient.AddInvariant("select pos", testSettingsResponse)
	dbClient.AddInvariant("begin", testDMLResponse)
	dbClient.AddInvariant("insert into t", testDMLResponse)
	dbClient.AddInvariant("update _vt.vreplication set pos=", testDMLResponse)
	dbClient.AddInvariant("commit", testDMLResponse)

	dbClientFactory := func() binlogplayer.DBClient { return dbClient }
	mysqld := &mysqlctl.FakeMysqlDaemon{}
	mysqld.MysqlPort.Store(3306)
	vre := NewTestEngine(nil, env.Cells[0], mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

	defer setTabletTypesStr("replica")()

	ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)
	defer ct.Stop(true)

	require.Eventuallyf(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		// We expect to attempt each tablet (receive an error for each), and then reset the ignore list
		// so that we can attempt the tablets again. However, if the ignore list is not reset,
		// then this test will timeout because no other tablets will be picked.
		return slices.Equal(pickedTablets, []uint32{100, 200, 100})
	}, 5*time.Second, 10*time.Millisecond, "expected ignore list to be reset and tablet 100 to be picked again (sequence should be [100 200 100...])")
}

// Test that logged messages match the expected format.
func TestControllerErrorLogMessages(t *testing.T) {
	savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay }()
	vttablet.DefaultVReplicationConfig.RetryDelay = 10 * time.Millisecond

	resetBinlogClient()

	ctx := t.Context()
	err := env.AddCell(ctx, "cell2")
	require.NoError(t, err)

	err = env.TopoServ.CreateCellsAlias(ctx, "region1", &topodatapb.CellsAlias{
		Cells: []string{"cell1", "cell2"},
	})
	require.NoError(t, err)
	defer env.TopoServ.DeleteCellsAlias(ctx, "region1")

	tablet1 := addTabletWithCell(100, env.Cells[0])
	tablet2 := addTabletWithCell(200, env.Cells[1])
	defer deleteTablet(tablet1)
	defer deleteTablet(tablet2)

	workflowName := "test_workflow"
	streamID := "1"
	params := map[string]string{
		"id":           streamID,
		"workflow":     workflowName,
		"state":        binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":       fmt.Sprintf(`keyspace:"%s" shard:"0" key_range:{end:"\x80"}`, env.KeyspaceName),
		"cell":         "",
		"tablet_types": "replica",
		"options":      "{}",
	}

	oldErrors := fakeBinlogClientErrorsByTablet
	defer func() { fakeBinlogClientErrorsByTablet = oldErrors }()
	fakeBinlogClientErrorsByTablet = map[uint32]error{
		100: vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.GTIDSetMismatch+" test "+strings.Repeat("x", 1000)),
	}

	logs := logtest.Capture(t, slog.LevelInfo)

	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.AddInvariant("update _vt.vreplication set message=", testDMLResponse)
	dbClient.AddInvariant("update _vt.vreplication set state=", testDMLResponse)
	dbClient.AddInvariant("select pos", testSettingsResponse)
	dbClient.AddInvariant("begin", testDMLResponse)
	dbClient.AddInvariant("insert into t", testDMLResponse)
	dbClient.AddInvariant("update _vt.vreplication set pos=", testDMLResponse)
	dbClient.AddInvariant("commit", testDMLResponse)

	dbClientFactory := func() binlogplayer.DBClient { return dbClient }
	mysqld := &mysqlctl.FakeMysqlDaemon{}
	mysqld.MysqlPort.Store(3306)
	vre := NewTestEngine(nil, env.Cells[0], mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

	defer setTabletTypesStr("replica")()

	ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)

	ignored := logs.Wait(t, "adding tablet to ignore list due to error")
	retried := logs.Wait(t, "error, will retry")
	ct.Stop(true)

	for _, record := range []map[string]any{ignored, retried} {
		assert.Equal(t, workflowName, record["workflow"])
		assert.EqualValues(t, 1, record["stream_id"])
		assert.Contains(t, record["error"], vterrors.GTIDSetMismatch+" test")
	}
	assert.Equal(t, "INFO", ignored["level"])
	assert.Equal(t, "cell1-0000000100", ignored["tablet"])
	assert.Equal(t, "INVALID_ARGUMENT", ignored["error_code"])
	assert.Equal(t, "ERROR", retried["level"])
	assert.EqualValues(t, 10*time.Millisecond, retried["retry_delay"])
	assert.LessOrEqual(t, len(retried["error"].(string)), 950, "the retry error is truncated like the vreplication message")
}

// TestControllerSetStateErrorLogs checks that when the controller can't save a
// terminal error, it logs the save failure and the terminal error as separate
// records, each under error.
func TestControllerSetStateErrorLogs(t *testing.T) {
	savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay }()
	vttablet.DefaultVReplicationConfig.RetryDelay = time.Hour

	defer deleteTablet(addTablet(100))

	const rowValue = "zq7rowvalue"
	params := map[string]string{
		"id":           "1",
		"workflow":     "test_workflow",
		"state":        binlogdatapb.VReplicationWorkflowState_Running.String(),
		"source":       fmt.Sprintf(`keyspace:"%s" shard:"0" filter:{rules:{match:"t1"}}`, env.KeyspaceName),
		"cell":         "",
		"tablet_types": "replica",
		"options":      "{}",
	}

	logs := logtest.Capture(t, slog.LevelInfo)

	dbClient := binlogplayer.NewMockDBClient(t)
	dbClient.AddInvariant("update _vt.vreplication set message=", testDMLResponse)
	dbClient.AddInvariant("update _vt.vreplication set state='Running'", testDMLResponse)
	dbClient.AddInvariant("select pos", testSettingsResponse)
	dbClient.AddInvariant("set @@session.", testDMLResponse)
	dbClient.AddInvariant("set names", testDMLResponse)
	dbClient.AddInvariant("select rows_copied", sqltypes.MakeTestResult(sqltypes.MakeTestFields("rows_copied", "int64"), "0"))
	// An unrecoverable error, like a duplicate key carrying a row value, makes
	// the controller save the error, and saving it fails.
	dbClient.ExpectRequestRE("from _vt.copy_state", nil, sqlerror.NewSQLError(sqlerror.ERDupEntry, sqlerror.SSConstraintViolation, "Duplicate entry '"+rowValue+"' for key 'val'"))
	dbClient.ExpectRequestRE("update _vt.vreplication set state='Error'", nil, errors.New("zq7setstatefailure"))

	dbClientFactory := func() binlogplayer.DBClient { return dbClient }
	mysqld := &mysqlctl.FakeMysqlDaemon{}
	mysqld.MysqlPort.Store(3306)
	vre := NewTestEngine(nil, env.Cells[0], mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

	defer setTabletTypesStr("replica")()

	ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre, defaultTabletPickerOptions)
	require.NoError(t, err)

	setStateRecord := logs.Wait(t, "INTERNAL: unable to setState() in controller")
	errorTextRecord := logs.Wait(t, "INTERNAL: could not set error text")
	ct.Stop(true)

	for _, record := range []map[string]any{setStateRecord, errorTextRecord} {
		assert.Equal(t, "ERROR", record["level"])
		assert.Equal(t, "test_workflow", record["workflow"])
		assert.EqualValues(t, 1, record["stream_id"])
	}
	// Each record carries only its own error.
	assert.Equal(t, []string{"error", "level", "msg", "stream_id", "time", "workflow"}, slices.Sorted(maps.Keys(setStateRecord)))
	assert.Equal(t, []string{"error", "error_code", "level", "msg", "stream_id", "time", "workflow"}, slices.Sorted(maps.Keys(errorTextRecord)))
	assert.Contains(t, setStateRecord["error"], "zq7setstatefailure")
	assert.Contains(t, errorTextRecord["error"], rowValue)
	assert.NotContains(t, errorTextRecord["error"], "zq7setstatefailure")
	assert.Equal(t, "UNKNOWN", errorTextRecord["error_code"])
}

// TestControllerAtomicCopyRestartFailsOnCopyPhaseError checks that an
// --atomic-copy workflow that resumes its copy with tables left to copy fails
// on an error rather than retrying, and that any other workflow in the copy
// phase still retries. A vreplicator that resumes a copy never records the
// Copying state, so only the _vt.copy_state rows show it is in the copy phase.
func TestControllerAtomicCopyRestartFailsOnCopyPhaseError(t *testing.T) {
	savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	t.Cleanup(func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay })
	vttablet.DefaultVReplicationConfig.RetryDelay = time.Hour

	tests := []struct {
		name       string
		subType    binlogdatapb.VReplicationWorkflowSubType
		wantLogMsg string
	}{
		{
			name:       "atomic copy fails",
			subType:    binlogdatapb.VReplicationWorkflowSubType_AtomicCopy,
			wantLogMsg: "going into error state",
		},
		{
			name:       "other copy retries",
			subType:    binlogdatapb.VReplicationWorkflowSubType_None,
			wantLogMsg: "error, will retry",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tablet := addTablet(100)
			t.Cleanup(func() { deleteTablet(tablet) })

			params := map[string]string{
				"id":           "1",
				"workflow":     "test_workflow",
				"state":        binlogdatapb.VReplicationWorkflowState_Copying.String(),
				"source":       fmt.Sprintf(`keyspace:"%s" shard:"0" filter:{rules:{match:"t1"}}`, env.KeyspaceName),
				"cell":         "",
				"tablet_types": "replica",
				"options":      "{}",
			}

			logs := logtest.Capture(t, slog.LevelInfo)

			settings := testSettingsResponse.Copy()
			settings.Rows[0][4] = sqltypes.NewVarBinary(binlogdatapb.VReplicationWorkflowState_Copying.String())
			settings.Rows[0][7] = sqltypes.NewInt64(int64(tc.subType))

			dbClient := binlogplayer.NewMockDBClient(t)
			dbClient.AddInvariant("update _vt.vreplication set message=", testDMLResponse)
			dbClient.AddInvariant("update _vt.vreplication set state='Error'", testDMLResponse)
			dbClient.AddInvariant("_vt.vreplication_log", testDMLResponse)
			dbClient.AddInvariant("select pos", settings)
			dbClient.AddInvariant("set @@session.", testDMLResponse)
			dbClient.AddInvariant("set names", testDMLResponse)
			dbClient.AddInvariant("select rows_copied",
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("rows_copied", "int64"), "0"))
			// A table is left to copy, and the next query fails with an
			// error that is retryable for any workflow but an atomic copy.
			dbClient.AddInvariant("from _vt.copy_state",
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("count", "int64"), "1"))
			dbClient.AddInvariant("select @@foreign_key_checks",
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("@@foreign_key_checks", "int64"), "1"))
			dbClient.ExpectRequestRE("select @@binlog_row_image", nil, errors.New("zq7copyphaseerror"))

			dbClientFactory := func() binlogplayer.DBClient { return dbClient }
			mysqld := &mysqlctl.FakeMysqlDaemon{Schema: &tabletmanagerdatapb.SchemaDefinition{}}
			mysqld.MysqlPort.Store(3306)
			vre := NewTestEngine(nil, env.Cells[0], mysqld, dbClientFactory, dbClientFactory, dbClient.DBName(), nil)

			t.Cleanup(setTabletTypesStr("replica"))

			ct, err := newController(t.Context(), params, dbClientFactory, mysqld, env.TopoServ, env.Cells[0], nil, vre,
				defaultTabletPickerOptions)
			require.NoError(t, err)
			t.Cleanup(func() { ct.Stop(true) })

			record := logs.Wait(t, tc.wantLogMsg)
			assert.Contains(t, record["error"], "zq7copyphaseerror")
			if tc.subType == binlogdatapb.VReplicationWorkflowSubType_AtomicCopy {
				assert.Contains(t, record["error"], UnrecoverableErrorIndicator)
			}
		})
	}
}

// TestControllerParallelApplyConflictFallsBackToSerialApply checks that a
// duplicate-key error from the parallel applier makes the controller retry
// with the serial applier instead of going into the Error state, that the
// same error from the serial applier is still terminal, and that a new
// controller applies in parallel again.
func TestControllerParallelApplyConflictFallsBackToSerialApply(t *testing.T) {
	defer deleteTablet(addTablet(100))
	savedWorkers := vttablet.DefaultVReplicationConfig.ParallelReplicationWorkers
	savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	t.Cleanup(func() {
		vttablet.DefaultVReplicationConfig.ParallelReplicationWorkers = savedWorkers
		vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay
	})
	vttablet.DefaultVReplicationConfig.ParallelReplicationWorkers = 2
	vttablet.DefaultVReplicationConfig.RetryDelay = 10 * time.Millisecond

	execStatements(t, []string{
		"create table parallel_fallback(id int, val int, primary key(id))",
		fmt.Sprintf("create table %s.parallel_fallback(id int, val int, primary key(id))", vrepldb),
		// The stream's insert of the same id fails with a duplicate-key
		// error, whichever applier runs it.
		fmt.Sprintf("insert into %s.parallel_fallback values (1, 100)", vrepldb),
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table parallel_fallback", fmt.Sprintf("drop table %s.parallel_fallback", vrepldb)})
	})
	logs := logtest.Capture(t, slog.LevelInfo)

	cancel, id := startVReplication(t, &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "parallel_fallback"}}},
	}, "")
	defer cancel()
	defer drainDBQueries()
	execStatements(t, []string{"insert into parallel_fallback values (1, 1)"})

	const fallbackMsg = "parallel apply failed with a duplicate-key or foreign key error, retrying with the serial applier"
	fallbacks := func() int64 {
		globalStats.mu.Lock()
		defer globalStats.mu.Unlock()
		return globalStats.controllers[int32(id)].blpStats.ErrorCounts.Counts()["ParallelApplyFallback"]
	}
	stateQuery := fmt.Sprintf("select state, message from _vt.vreplication where id=%d", id)
	waitForTerminalError := func() {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			qr, err := playerEngine.Exec(stateQuery)
			require.NoError(c, err)
			require.Len(c, qr.Rows, 1)
			assert.Equal(c, binlogdatapb.VReplicationWorkflowState_Error.String(), qr.Rows[0][0].ToString())
			assert.Contains(c, qr.Rows[0][1].ToString(), UnrecoverableErrorIndicator)
			assert.Contains(c, qr.Rows[0][1].ToString(), "Duplicate entry")
		}, 30*time.Second, 10*time.Millisecond)
	}

	// The parallel applier's error falls back once. Had the retry run in
	// parallel too, it would have fallen back again rather than end the
	// stream: only the serial applier's error is terminal.
	waitForTerminalError()
	assert.EqualValues(t, 1, fallbacks())
	record := logs.Record(t, fallbackMsg)
	assert.Equal(t, "WARN", record["level"])
	assert.EqualValues(t, id, record["stream_id"])
	assert.Contains(t, record["error"], "Duplicate entry")

	// A new controller applies in parallel again, so it falls back again.
	_, err := playerEngine.Exec(fmt.Sprintf("update _vt.vreplication set state='Running', message='' where id=%d", id))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return fallbacks() == 2 }, 30*time.Second, 10*time.Millisecond)
	waitForTerminalError()
}

// TestTerminalVReplicationError tests the terminal error messages: the
// unrecoverable class keeps the "terminal error:" prefix the Online DDL
// executor's history scan matches; the resumable retries-exhausted class
// starts with its own marker — a resumable condition must not be labeled a
// terminal error — and names the flag bounding the retry window and its
// effective value.
func TestTerminalVReplicationError(t *testing.T) {
	assert.False(t, strings.HasPrefix(RetriesExhaustedIndicator, TerminalErrorIndicator),
		"the resumable marker must not be labeled with the legacy terminal prefix")
	// The unrecoverable class must read as terminal to every version.
	assert.True(t, strings.HasPrefix(UnrecoverableErrorIndicator, TerminalErrorIndicator))

	baseErr := errors.New("connection refused")

	err := terminalVReplicationError(baseErr, true, 15*time.Minute)
	require.ErrorContains(t, err, UnrecoverableErrorIndicator)
	require.ErrorContains(t, err, "connection refused")
	require.True(t, strings.HasPrefix(err.Error(), TerminalErrorIndicator+":"))

	err = terminalVReplicationError(baseErr, false, 15*time.Minute)
	require.ErrorContains(t, err, "--vreplication-max-time-to-retry-on-error (15m0s)")
	require.ErrorContains(t, err, "connection refused")
	require.True(t, strings.HasPrefix(err.Error(), RetriesExhaustedIndicator+":"))
	require.False(t, strings.HasPrefix(err.Error(), TerminalErrorIndicator))
}
