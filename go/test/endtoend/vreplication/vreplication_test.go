/*
Copyright 2020 The Vitess Authors.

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
	"fmt"
	"io"
	"maps"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buger/jsonparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/encoding/protojson"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/throttler"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtadminpb "vitess.io/vitess/go/vt/proto/vtadmin"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	throttlebase "vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
)

var (
	vc                     *VitessCluster
	defaultRdonly          int
	defaultReplicas        int
	defaultSourceKsOpts    = make(map[string]string)
	defaultTargetKsOpts    = make(map[string]string)
	httpClient             = throttlebase.SetupHTTPClient(time.Second)
	sourceThrottlerAppName = throttlerapp.VStreamerName
	targetThrottlerAppName = throttlerapp.VPlayerName
)

const (
	// for some tests we keep an open transaction during a Switch writes and commit it afterwards, to reproduce https://github.com/vitessio/vitess/issues/9400
	// we also then delete the extra row (if) added so that the row counts for the future count comparisons stay the same
	openTxQuery       = "insert into customer(cid, name, typ, sport, meta) values(4, 'openTxQuery',1,'football,baseball','{}');"
	deleteOpenTxQuery = "delete from customer where name = 'openTxQuery'"

	historyLenQuery = "select count as history_len from information_schema.INNODB_METRICS where name = 'trx_rseg_history_len'"

	merchantKeyspace            = "merchant-type"
	maxWait                     = 60 * time.Second
	BypassLagCheck              = true // temporary fix for flakiness seen only in CI when lag check is introduced
	throttlerStatusThrottled    = tabletmanagerdatapb.CheckThrottlerResponseCode_APP_DENIED
	throttlerStatusNotThrottled = tabletmanagerdatapb.CheckThrottlerResponseCode_OK
)

func init() {
	defaultRdonly = 0
	defaultReplicas = 1
}

// TestVReplicationDDLHandling tests the DDL handling in
// VReplication for the values of IGNORE, STOP, and EXEC.
// NOTE: this is a manual test. It is not executed in the
// CI.
func TestVReplicationDDLHandling(t *testing.T) {
	var err error
	workflow := "onddl_test"
	ksWorkflow := fmt.Sprintf("%s.%s", defaultTargetKs, workflow)
	table := "orders"
	newColumn := "ddltest"
	cell := defaultCellName
	shard := "0"
	vc = NewVitessCluster(t, nil)
	defer vc.TearDown()
	defaultCell := vc.Cells[cell]

	_, err = vc.AddKeyspace(t, []*Cell{defaultCell}, defaultSourceKs, shard, initialProductVSchema, initialProductSchema, 0, 0, 100, nil)
	require.NoError(t, err)
	_, err = vc.AddKeyspace(t, []*Cell{defaultCell}, defaultTargetKs, shard, "", "", 0, 0, 200, nil)
	require.NoError(t, err)
	vtgate := defaultCell.Vtgates[0]
	require.NotNil(t, vtgate)

	verifyClusterHealth(t, vc)

	vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
	defer vtgateConn.Close()
	sourceTab = vc.getPrimaryTablet(t, defaultSourceKs, shard)
	targetTab := vc.getPrimaryTablet(t, defaultTargetKs, shard)

	insertInitialData(t)

	_, err = vtgateConn.ExecuteFetch(fmt.Sprintf("use `%s`", defaultSourceKs), 1, false)
	require.NoError(t, err)

	addColDDL := fmt.Sprintf("alter table %s add column %s varchar(64)", table, newColumn)
	dropColDDL := fmt.Sprintf("alter table %s drop column %s", table, newColumn)
	checkColQuerySource := fmt.Sprintf("select count(column_name) from information_schema.columns where table_schema='vt_%s' and table_name='%s' and column_name='%s'",
		defaultSourceKs, table, newColumn)
	checkColQueryTarget := fmt.Sprintf("select count(column_name) from information_schema.columns where table_schema='vt_%s' and table_name='%s' and column_name='%s'",
		defaultTargetKs, table, newColumn)

	// expectedAction is the specific action, e.g. ignore, that should have a count of 1. All other
	// actions should have a count of 0. id is the stream ID to check.
	checkOnDDLStats := func(expectedAction binlogdatapb.OnDDLAction, id int) {
		jsVal, err := getDebugVar(t, targetTab.Port, []string{"VReplicationDDLActions"})
		require.NoError(t, err)
		require.NotEqual(t, "{}", jsVal)
		// The JSON values look like this: {"onddl_test.MoveTables.3.IGNORE": 1}
		for _, action := range binlogdatapb.OnDDLAction_name {
			count := gjson.Get(jsVal, fmt.Sprintf(`%s\.%s\.%d\.%s`, workflow, binlogdatapb.VReplicationWorkflowType_MoveTables.String(), id, action)).Int()
			expectedCount := int64(0)
			if action == expectedAction.String() {
				expectedCount = 1
			}
			require.Equal(t, expectedCount, count, "expected %s stat counter of %d but got %d, full value: %s", action, expectedCount, count, jsVal)
		}
	}

	// Test IGNORE behavior
	moveTablesAction(t, "Create", defaultCellName, workflow, defaultSourceKs, defaultTargetKs, table, "--on-ddl", binlogdatapb.OnDDLAction_IGNORE.String())
	// Wait until we get through the copy phase...
	catchup(t, targetTab, workflow, "MoveTables")
	// Add new col on source
	_, err = vtgateConn.ExecuteFetch(addColDDL, 1, false)
	require.NoError(t, err, "error executing %q: %v", addColDDL, err)
	// Confirm workflow is still running fine
	require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))
	// Confirm new col does not exist on target
	waitForQueryResult(t, vtgateConn, defaultTargetKs, checkColQueryTarget, "[[INT64(0)]]")
	// Confirm new col does exist on source
	waitForQueryResult(t, vtgateConn, defaultSourceKs, checkColQuerySource, "[[INT64(1)]]")
	// Confirm that we updated the stats on the target tablet as expected.
	checkOnDDLStats(binlogdatapb.OnDDLAction_IGNORE, 1)
	// Also test Cancel --keep-routing-rules
	moveTablesAction(t, "Cancel", defaultCellName, workflow, defaultSourceKs, defaultTargetKs, table, "--keep-routing-rules")
	// Confirm that the routing rules were NOT cleared
	rr, err := vc.VtctldClient.ExecuteCommandWithOutput("GetRoutingRules")
	require.NoError(t, err)
	require.NotEmpty(t, gjson.Get(rr, "rules").Array())
	// Manually clear the routing rules
	err = vc.VtctldClient.ExecuteCommand("ApplyRoutingRules", "--rules", "{}")
	require.NoError(t, err)
	// Confirm that the routing rules are gone
	rr, err = vc.VtctldClient.ExecuteCommandWithOutput("GetRoutingRules")
	require.NoError(t, err)
	require.Empty(t, gjson.Get(rr, "rules").Array())
	// Drop the column on source to start fresh again
	_, err = vtgateConn.ExecuteFetch(dropColDDL, 1, false)
	require.NoError(t, err, "error executing %q: %v", dropColDDL, err)

	// Test STOP behavior (new col now exists nowhere)
	moveTablesAction(t, "Create", defaultCellName, workflow, defaultSourceKs, defaultTargetKs, table, "--on-ddl", binlogdatapb.OnDDLAction_STOP.String())
	// Wait until we get through the copy phase...
	catchup(t, targetTab, workflow, "MoveTables")
	// Add new col on the source
	_, err = vtgateConn.ExecuteFetch(addColDDL, 1, false)
	require.NoError(t, err, "error executing %q: %v", addColDDL, err)
	// Confirm that the worfklow stopped because of the DDL
	require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Stopped.String(), "message==Stopped at DDL "+addColDDL))
	// Confirm that the target does not have new col
	waitForQueryResult(t, vtgateConn, defaultTargetKs, checkColQueryTarget, "[[INT64(0)]]")
	// Confirm that we updated the stats on the target tablet as expected.
	checkOnDDLStats(binlogdatapb.OnDDLAction_STOP, 2)
	moveTablesAction(t, "Cancel", defaultCellName, workflow, defaultSourceKs, defaultTargetKs, table)

	// Test EXEC behavior (new col now exists on source)
	moveTablesAction(t, "Create", defaultCellName, workflow, defaultSourceKs, defaultTargetKs, table, "--on-ddl", binlogdatapb.OnDDLAction_EXEC.String())
	// Wait until we get through the copy phase...
	catchup(t, targetTab, workflow, "MoveTables")
	// Confirm target has new col from copy phase
	waitForQueryResult(t, vtgateConn, defaultTargetKs, checkColQueryTarget, "[[INT64(1)]]")
	// Drop col on source
	_, err = vtgateConn.ExecuteFetch(dropColDDL, 1, false)
	require.NoError(t, err, "error executing %q: %v", dropColDDL, err)
	// Confirm workflow is still running fine
	require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))
	// Confirm new col was dropped on target
	waitForQueryResult(t, vtgateConn, defaultTargetKs, checkColQueryTarget, "[[INT64(0)]]")
	// Confirm that we updated the stats on the target tablet as expected.
	checkOnDDLStats(binlogdatapb.OnDDLAction_EXEC, 3)
}

// TestVreplicationCopyThrottling tests the logic that is used
// by vstreamer when starting a copy phase cycle.
// This logic today supports waiting for MySQL replication lag
// and/or InnoDB MVCC history to be below a certain threshold
// before starting the next copy phase. This test focuses on
// the innodb history list length check.
// NOTE: this is a manual test. It is not executed in the CI.
func TestVreplicationCopyThrottling(t *testing.T) {
	workflow := "copy-throttling"
	cell := "zone1"
	table := "customer"
	shard := "0"
	vc = NewVitessCluster(t, nil)
	defer vc.TearDown()
	defaultCell := vc.Cells[cell]
	// To test vstreamer source throttling for the MoveTables operation
	maxSourceTrxHistory := int64(5)
	// The throttle is held engaged by an open transaction that pins the InnoDB
	// history list length above the threshold. That transaction must outlive
	// everything the test waits on afterwards, otherwise the tablet's transaction
	// reaper releases it, the history list drains, and the copy phase proceeds
	// before we observe it throttled. The reaper timeout is therefore set above
	// the sum of the wait budgets that run while the transaction is open
	// (waitForInnoDBHistoryLength + waitForWorkflowState + confirmWorkflowHasCopiedNoData),
	// with headroom for workflow creation and polling overhead on a slow runner.
	sourceTrxTimeout := (defaultTimeout + workflowStateTimeout + defaultTimeout) * 2
	extraVTTabletArgs = []string{
		"--queryserver-config-transaction-timeout=" + sourceTrxTimeout.String(),
		fmt.Sprintf("%s=%d", "--vreplication-copy-phase-max-innodb-history-list-length", maxSourceTrxHistory),
		parallelInsertWorkers,
	}

	_, err := vc.AddKeyspace(t, []*Cell{defaultCell}, defaultSourceKs, shard, initialProductVSchema, initialProductSchema, 0, 0, 100, nil)
	require.NoError(t, err)
	_, err = vc.AddKeyspace(t, []*Cell{defaultCell}, defaultTargetKs, shard, "", "", 0, 0, 200, nil)
	require.NoError(t, err)
	vtgate := defaultCell.Vtgates[0]
	require.NotNil(t, vtgate)

	// Confirm that the initial copy table phase does not proceed until the source tablet(s)
	// have an InnoDB History List length that is less than specified in the tablet's config.
	// We update rows in a table not part of the MoveTables operation so that we're not blocking
	// on the LOCK TABLE call but rather the InnoDB History List length.
	trxConn := generateInnoDBRowHistory(t, defaultSourceKs, maxSourceTrxHistory)
	// History should have been generated on the source primary tablet
	waitForInnoDBHistoryLength(t, vc.getPrimaryTablet(t, defaultSourceKs, shard), maxSourceTrxHistory)
	// We need to force primary tablet types as the history list has been increased on the source primary
	// We use a small timeout and ignore errors as we don't expect the MoveTables to start here
	// because of the InnoDB History List length.
	moveTablesActionWithTabletTypes(t, "Create", defaultCell.Name, workflow, defaultSourceKs, defaultTargetKs, table, "primary", true)
	// Wait for the copy phase to start
	require.NoError(t, waitForWorkflowState(vc, fmt.Sprintf("%s.%s", defaultTargetKs, workflow), binlogdatapb.VReplicationWorkflowState_Copying.String()))
	// The initial copy phase should be blocking on the history list.
	confirmWorkflowHasCopiedNoData(t, defaultTargetKs, workflow)
	releaseInnoDBRowHistory(t, trxConn)
	trxConn.Close()
}

func TestBasicVreplicationWorkflow(t *testing.T) {
	defaultSourceKsOpts["DBTypeVersion"] = "mysql-8.0"
	defaultTargetKsOpts["DBTypeVersion"] = "mysql-8.0"
	testBasicVreplicationWorkflow(t, "noblob")
}

func TestVreplicationCopyParallel(t *testing.T) {
	defaultSourceKsOpts["DBTypeVersion"] = "mysql-5.7"
	defaultTargetKsOpts["DBTypeVersion"] = "mysql-5.7"
	extraVTTabletArgs = []string{
		parallelInsertWorkers,
	}
	testBasicVreplicationWorkflow(t, "")
}

func testBasicVreplicationWorkflow(t *testing.T, binlogRowImage string) {
	testVreplicationWorkflows(t, false, binlogRowImage)
}

// If limited == true, we only run a limited set of workflows.
func testVreplicationWorkflows(t *testing.T, limited bool, binlogRowImage string) {
	var err error
	vc = NewVitessCluster(t, nil)
	defer vc.TearDown()
	// Keep the cluster processes minimal to deal with CI resource constraints
	defaultReplicas = 0
	defaultRdonly = 0
	defer func() { defaultReplicas = 1 }()

	if binlogRowImage != "" {
		// Run the e2e test with binlog_row_image=NOBLOB and
		// binlog_row_value_options=PARTIAL_JSON.
		require.NoError(t, utils.SetBinlogRowImageOptions("noblob", true, vc.ClusterConfig.tmpDir))
		defer utils.SetBinlogRowImageOptions("", false, vc.ClusterConfig.tmpDir)
	}

	defaultCell := vc.Cells[defaultCellName]
	vc.AddKeyspace(t, []*Cell{defaultCell}, defaultSourceKs, "0", initialProductVSchema, initialProductSchema, defaultReplicas, defaultRdonly, 100, defaultSourceKsOpts)

	vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
	defer vtgateConn.Close()
	verifyClusterHealth(t, vc)
	insertInitialData(t)
	materializeRollup(t)

	shardCustomer(t, true, []*Cell{defaultCell}, defaultCellName, false)

	// the Lead and Lead-1 tables tested a specific case with binary sharding keys. Drop it now so that we don't
	// have to update the rest of the tests
	_, err = execVtgateQuery(vtgateConn, defaultTargetKs, "drop table `Lead`,`Lead-1`")
	require.NoError(t, err)
	validateRollupReplicates(t)
	shardOrders(t)
	shardMerchant(t)

	if limited {
		return
	}

	materializeProduct(t)

	materializeMerchantOrders(t)
	materializeSales(t)
	materializeMerchantSales(t)

	reshardMerchant2to3SplitMerge(t)
	reshardMerchant3to1Merge(t)

	insertMoreCustomers(t, 16)
	reshardCustomer2to4Split(t, nil, "")
	confirmAllStreamsRunning(t, vtgateConn, defaultTargetKs+":-40")
	expectNumberOfStreams(t, vtgateConn, "Customer2to4", "sales", defaultSourceKs+":0", 4)
	reshardCustomer3to2SplitMerge(t)
	confirmAllStreamsRunning(t, vtgateConn, defaultTargetKs+":-60")
	expectNumberOfStreams(t, vtgateConn, "Customer3to2", "sales", defaultSourceKs+":0", 3)
	reshardCustomer3to1Merge(t)
	confirmAllStreamsRunning(t, vtgateConn, defaultTargetKs+":0")

	expectNumberOfStreams(t, vtgateConn, "Customer3to1", "sales", defaultSourceKs+":0", 1)

	t.Run("Verify CopyState Is Optimized Afterwards", func(t *testing.T) {
		tabletMap := vc.getVttabletsInKeyspace(t, defaultCell, defaultTargetKs, topodatapb.TabletType_PRIMARY.String())
		require.NotNil(t, tabletMap)
		require.NotEmpty(t, tabletMap)
		for _, tablet := range tabletMap {
			verifyCopyStateIsOptimized(t, tablet)
		}
	})

	t.Run("Test LookupVindex", func(t *testing.T) {
		// LookupVindex does not support noblob images.
		if strings.ToLower(binlogRowImage) == "noblob" {
			return
		}
		_, err = vtgateConn.ExecuteFetch(fmt.Sprintf("use `%s`", defaultTargetKs), 1, false)
		require.NoError(t, err, "error using %s keyspace: %v", defaultTargetKs, err)
		res, err := vtgateConn.ExecuteFetch("select count(*) from customer where name is not null", 1, false)
		require.NoError(t, err, "error getting current row count in customer: %v", err)
		require.Len(t, res.Rows, 1, "expected 1 row in count(*) query, got %d", len(res.Rows))
		rows, _ := res.Rows[0][0].ToInt32()
		// Insert a couple of rows with a NULL name to confirm that they
		// are ignored.
		insert := "insert into customer (cid, name, typ, sport, meta) values (100, NULL, 'soho', 'football','{}'), (101, NULL, 'enterprise','baseball','{}')"
		_, err = vtgateConn.ExecuteFetch(insert, -1, false)
		require.NoError(t, err, "error executing %q: %v", insert, err)

		vindexName := "customer_name_keyspace_id"
		err = vc.VtctldClient.ExecuteCommand("LookupVindex", "--name", vindexName, "--table-keyspace", defaultSourceKs, "create", "--keyspace", defaultTargetKs,
			"--type=consistent_lookup", "--table-owner=customer", "--table-owner-columns=name,cid", "--ignore-nulls", "--tablet-types=PRIMARY")
		require.NoError(t, err, "error executing LookupVindex create: %v", err)
		require.NoError(t, waitForWorkflowState(vc, fmt.Sprintf("%s.%s", defaultSourceKs, vindexName), binlogdatapb.VReplicationWorkflowState_Running.String()))
		waitForRowCount(t, vtgateConn, defaultSourceKs, vindexName, int(rows))
		customerVSchema, err = vc.VtctldClient.ExecuteCommandWithOutput("GetVSchema", defaultTargetKs)
		require.NoError(t, err, "error executing GetVSchema: %v", err)
		vdx := gjson.Get(customerVSchema, "vindexes."+vindexName)
		require.NotNil(t, vdx, "lookup vindex %s not found", vindexName)
		require.Equal(t, "true", vdx.Get("params.write_only").String(), "expected write_only parameter to be true")

		err = vc.VtctldClient.ExecuteCommand("LookupVindex", "--name", vindexName, "--table-keyspace", defaultSourceKs, "externalize", "--keyspace", defaultTargetKs)
		require.NoError(t, err, "error executing LookupVindex externalize: %v", err)
		customerVSchema, err = vc.VtctldClient.ExecuteCommandWithOutput("GetVSchema", defaultTargetKs)
		require.NoError(t, err, "error executing GetVSchema: %v", err)
		vdx = gjson.Get(customerVSchema, "vindexes."+vindexName)
		require.NotNil(t, vdx, "lookup vindex %s not found", vindexName)
		require.NotEqual(t, "true", vdx.Get("params.write_only").String(), "did not expect write_only parameter to be true")

		err = vc.VtctldClient.ExecuteCommand("LookupVindex", "--name", vindexName, "--table-keyspace", defaultSourceKs, "internalize", "--keyspace", defaultTargetKs)
		require.NoError(t, err, "error executing LookupVindex internalize: %v", err)
		customerVSchema, err = vc.VtctldClient.ExecuteCommandWithOutput("GetVSchema", defaultTargetKs)
		require.NoError(t, err, "error executing GetVSchema: %v", err)
		vdx = gjson.Get(customerVSchema, "vindexes."+vindexName)
		require.NotNil(t, vdx, "lookup vindex %s not found", vindexName)
		require.Equal(t, "true", vdx.Get("params.write_only").String(), "expected write_only parameter to be true")
	})
}

func TestV2WorkflowsAcrossDBVersions(t *testing.T) {
	defaultSourceKsOpts["DBTypeVersion"] = "mysql-5.7"
	defaultTargetKsOpts["DBTypeVersion"] = "mysql-8.0"
	testBasicVreplicationWorkflow(t, "")
}

// TestMoveTablesMariaDBToMySQL tests that MoveTables works between a MariaDB source
// and a MySQL target as while MariaDB is not supported in Vitess v14+ we want
// MariaDB users to have a way to migrate into Vitess.
func TestMoveTablesMariaDBToMySQL(t *testing.T) {
	defaultSourceKsOpts["DBTypeVersion"] = "mariadb-10.10"
	defaultTargetKsOpts["DBTypeVersion"] = "mysql-8.0"
	testVreplicationWorkflows(t, true /* only do MoveTables */, "")
}

func TestVStreamFlushBinlog(t *testing.T) {
	defaultCellName := "zone1"
	workflow := "test_vstream_p2c"
	shard := "0"
	vc = NewVitessCluster(t, nil)
	require.NotNil(t, vc)
	defer vc.TearDown()
	defaultCell := vc.Cells[defaultCellName]

	// Keep the cluster processes minimal (no rdonly and no replica tablets)
	// to deal with CI resource constraints.
	// This also makes it easier to confirm the behavior as we know exactly
	// what tablets will be involved.
	_, err := vc.AddKeyspace(t, []*Cell{defaultCell}, defaultSourceKs, shard, initialProductVSchema, initialProductSchema, 0, 0, 100, nil)
	require.NoError(t, err)
	_, err = vc.AddKeyspace(t, []*Cell{defaultCell}, defaultTargetKs, shard, "", "", 0, 0, 200, nil)
	require.NoError(t, err)
	verifyClusterHealth(t, vc)

	sourceTab = vc.getPrimaryTablet(t, defaultSourceKs, shard)

	insertInitialData(t)

	tables := "product,customer,merchant,orders"
	moveTablesAction(t, "Create", defaultCellName, workflow, defaultSourceKs, defaultTargetKs, tables)
	// Wait until we get through the copy phase...
	catchup(t, vc.getPrimaryTablet(t, defaultTargetKs, shard), workflow, "MoveTables")

	// So far, we should not have rotated any binlogs
	flushCount := int64(sourceTab.GetVars()["VStreamerFlushedBinlogs"].(float64))
	require.Equal(t, int64(0), flushCount, "VStreamerFlushedBinlogs should be 0")

	// Generate a lot of binlog event bytes
	targetBinlogSize := vstreamer.GetBinlogRotationThreshold() + 1024
	vtgateConn := vc.GetVTGateConn(t)
	defer vtgateConn.Close()

	queryF := "insert into db_order_test (c_uuid, dbstuff, created_at) values ('%d', '%s', now())"
	for i := 100; i < 10000; i++ {
		randStr, err := randHex(6500)
		require.NoError(t, err)
		res, err := vtgateConn.ExecuteFetch(fmt.Sprintf(queryF, i, randStr), -1, false)
		require.NoError(t, err)
		require.Positive(t, res.RowsAffected)

		if i%100 == 0 {
			res, err := sourceTab.QueryTablet("show binary logs", defaultSourceKs, false)
			require.NoError(t, err)
			require.NotNil(t, res)
			require.NotEmpty(t, res.Rows)
			lastRow := res.Rows[len(res.Rows)-1]
			size, err := lastRow[1].ToInt64()
			require.NoError(t, err)
			if size > targetBinlogSize {
				break
			}
		}
	}

	// Now we should rotate the binary logs ONE time on the source, even
	// though we're opening up multiple result streams (1 per table).
	runVDiffsSideBySide = false
	vdiff(t, defaultTargetKs, workflow, defaultCellName, nil)
	flushCount = int64(sourceTab.GetVars()["VStreamerFlushedBinlogs"].(float64))
	require.Equal(t, int64(1), flushCount, "VStreamerFlushedBinlogs should now be 1")

	// Now if we do another vdiff, we should NOT rotate the binlogs again
	// as we haven't been generating a lot of new binlog events.
	vdiff(t, defaultTargetKs, workflow, defaultCellName, nil)
	flushCount = int64(sourceTab.GetVars()["VStreamerFlushedBinlogs"].(float64))
	require.Equal(t, int64(1), flushCount, "VStreamerFlushedBinlogs should still be 1")
}

// TestMoveTablesIgnoreSourceKeyspace confirms that we are able to
// cancel/delete and complete a MoveTables workflow even if the source
// keyspace is gone.
func TestMoveTablesIgnoreSourceKeyspace(t *testing.T) {
	defaultCellName := "zone1"
	workflow := "mtnosource"
	ksWorkflow := fmt.Sprintf("%s.%s", defaultTargetKs, workflow)
	defaultShard := "0"
	tables := []string{"customer"}
	var defaultCell *Cell
	unshardedVSchema := `
{
  "tables": {
    "customer": {}
  }
}`
	shardedVSchema := `
{
  "sharded": true,
  "vindexes": {
    "xxhash": {
      "type": "xxhash"
    }
  },
  "tables": {
    "customer": {
      "column_vindexes": [
        {
          "column": "cid",
          "name": "xxhash"
        }
      ]
    }
  }
}`

	run := func(t *testing.T, sourceShards, targetShards string, createArgs, completeArgs []string, switchTraffic, requireKeepDataOnSwitchedPartial, keepRoutingRules bool) {
		if requireKeepDataOnSwitchedPartial {
			origExtraVTGateArgs := extraVTGateArgs
			extraVTGateArgs = append(slices.Clone(origExtraVTGateArgs), "--enable-partial-keyspace-migration")
			defer func() {
				extraVTGateArgs = origExtraVTGateArgs
			}()
		}
		vc = NewVitessCluster(t, nil)
		require.NotNil(t, vc)
		defaultCell = vc.Cells[defaultCellName]
		t.Cleanup(vc.TearDown)

		sourceVSchema, targetVSchema := unshardedVSchema, unshardedVSchema
		if len(sourceShards) > 0 {
			sourceVSchema = shardedVSchema
		}
		if len(targetShards) > 0 {
			targetVSchema = shardedVSchema
		}
		targetShardNames := strings.Split(targetShards, ",")

		_, err := vc.AddKeyspace(t, []*Cell{defaultCell}, defaultSourceKs, sourceShards, sourceVSchema, customerTable, 0, 0, 100, nil)
		require.NoError(t, err)
		_, err = vc.AddKeyspace(t, []*Cell{defaultCell}, defaultTargetKs, targetShards, targetVSchema, "", 0, 0, 500, nil)
		require.NoError(t, err)
		verifyClusterHealth(t, vc)

		if len(sourceShards) == 0 {
			insertInitialData(t)
		} else if requireKeepDataOnSwitchedPartial {
			// Seed deterministic customer rows across shards so we can verify
			// post-cancel data and VTGate routing on shard -80.
			vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
			defer vtgateConn.Close()
			for cid := 1; cid <= 10; cid++ {
				_, err := execVtgateQuery(vtgateConn, defaultSourceKs, fmt.Sprintf("insert into customer(cid, name, typ) values(%d, 'cust%d', 'individual')", cid, cid))
				require.NoError(t, err)
			}
		}

		moveTablesAction(t, "Create", defaultCellName, workflow, defaultSourceKs, defaultTargetKs, strings.Join(tables, ","), createArgs...)
		// Wait until we get through the copy phase...
		for _, targetShard := range targetShardNames {
			catchup(t, vc.getPrimaryTablet(t, defaultTargetKs, targetShard), workflow, "MoveTables")
		}

		var switchedRowCID int64
		var switchedRowName string
		if requireKeepDataOnSwitchedPartial {
			targetMinus80Primary := vc.getPrimaryTablet(t, defaultTargetKs, "-80")
			qr, err := targetMinus80Primary.QueryTablet("select cid, name from customer order by cid limit 1", defaultTargetKs, true)
			require.NoError(t, err)
			require.Len(t, qr.Rows, 1)
			switchedRowCID, err = qr.Rows[0][0].ToInt64()
			require.NoError(t, err)
			switchedRowName = qr.Rows[0][1].ToString()
		}

		if switchTraffic {
			switchReads(t, "MoveTables", defaultCellName, ksWorkflow, false)
			switchWrites(t, "MoveTables", ksWorkflow, false)
		}

		if requireKeepDataOnSwitchedPartial {
			// Before deleting the source keyspace, confirm VTGate routes source
			// keyspace queries for shard -80 to the target via ShardRoutingRules.
			targetMinus80Primary := vc.getPrimaryTablet(t, defaultTargetKs, "-80")
			switchedViaSourceName := "predelete_" + switchedRowName
			require.Eventually(t, func() bool {
				srcConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
				defer srcConn.Close()
				_, err := execVtgateQuery(srcConn, defaultSourceKs, fmt.Sprintf("update customer set name = '%s' where cid = %d", switchedViaSourceName, switchedRowCID))
				if err != nil {
					return false
				}
				qr, err := targetMinus80Primary.QueryTablet(fmt.Sprintf("select name from customer where cid = %d", switchedRowCID), defaultTargetKs, true)
				return err == nil && len(qr.Rows) == 1 && qr.Rows[0][0].ToString() == switchedViaSourceName
			}, 30*time.Second, 200*time.Millisecond)
			switchedRowName = switchedViaSourceName

			// While the source keyspace still exists in the topo, cancel without
			// --keep-routing-rules must be refused even when both
			// --ignore-source-keyspace and --keep-data are passed.
			preDeleteCancelArgs := append(slices.Clone(completeArgs), "--ignore-source-keyspace", "--keep-data")
			out, err := vc.VtctldClient.ExecuteCommandWithOutput(preDeleteCancelArgs...)
			require.Error(t, err, out)
			require.Contains(t, out, "already switched write traffic")
			require.Contains(t, out, "--keep-routing-rules")
		}

		var beforeRoutingRules *vschemapb.RoutingRules
		var beforeShardRoutingRules map[string]string
		if keepRoutingRules {
			beforeRoutingRules = getRoutingRules(t)
			out, err := vc.VtctldClient.ExecuteCommandWithOutput("GetShardRoutingRules")
			require.NoError(t, err, out)
			var srr vschemapb.ShardRoutingRules
			require.NoError(t, protojson.Unmarshal([]byte(out), &srr))
			beforeShardRoutingRules = topotools.GetShardRoutingRulesMap(&srr)
		}

		// Decommission the source keyspace.
		require.NotEmpty(t, vc.Cells[defaultCellName].Keyspaces)
		require.NotNil(t, vc.Cells[defaultCellName].Keyspaces[defaultSourceKs])
		err = vc.TearDownKeyspace(vc.Cells[defaultCellName].Keyspaces[defaultSourceKs])
		require.NoError(t, err)
		vc.DeleteKeyspace(t, defaultSourceKs)

		// The command should fail.
		out, err := vc.VtctldClient.ExecuteCommandWithOutput(completeArgs...)
		require.Error(t, err, out)

		// But it should succeed if we ignore the source keyspace (requiring
		// --keep-data too for a switched partial workflow so live target
		// tables are not dropped).
		confirmRoutingRulesExist(t)
		completeArgs = append(completeArgs, "--ignore-source-keyspace")
		if requireKeepDataOnSwitchedPartial {
			out, err = vc.VtctldClient.ExecuteCommandWithOutput(completeArgs...)
			require.Error(t, err, out)
			require.Contains(t, out, "already switched write traffic")
			completeArgs = append(completeArgs, "--keep-data")
		}
		if keepRoutingRules {
			completeArgs = append(completeArgs, "--keep-routing-rules")
		}
		out, err = vc.VtctldClient.ExecuteCommandWithOutput(completeArgs...)
		require.NoError(t, err, out)
		if keepRoutingRules {
			require.Equal(t, beforeRoutingRules.Rules, getRoutingRules(t).Rules)
		} else {
			confirmNoRoutingRules(t)
		}
		for _, table := range tables {
			for _, targetShard := range targetShardNames {
				tksShard := fmt.Sprintf("%s/%s", defaultTargetKs, targetShard)
				validateTableInDenyList(t, vc, tksShard, table, false)
			}
		}
		if requireKeepDataOnSwitchedPartial {
			targetPrimary := vc.getPrimaryTablet(t, defaultTargetKs, "-80")
			found, err := checkIfTableExists(t, vc, targetPrimary.TabletPath, "customer")
			require.NoError(t, err)
			require.True(t, found)
		}

		// Confirm that we cleaned up (or preserved with --keep-routing-rules) the
		// shard routing rules appropriately.
		out, err = vc.VtctldClient.ExecuteCommandWithOutput("GetShardRoutingRules")
		require.NoError(t, err, out)
		var srr vschemapb.ShardRoutingRules
		err = protojson.Unmarshal([]byte(out), &srr)
		require.NoError(t, err)
		srrMap := topotools.GetShardRoutingRulesMap(&srr)
		if keepRoutingRules {
			require.Equal(t, beforeShardRoutingRules, srrMap)
		} else {
			for _, shard := range targetShardNames {
				ksShard := fmt.Sprintf("%s.%s", defaultTargetKs, shard)
				require.NotEqual(t, defaultTargetKs, srrMap[ksShard])
			}
			if requireKeepDataOnSwitchedPartial {
				// Workflow's own stale target-side rule is removed while active
				// forward shard rule source.-80 -> target remains.
				require.Empty(t, srrMap[defaultTargetKs+".-80"])
				require.Equal(t, defaultTargetKs, srrMap[defaultSourceKs+".-80"])
			}
		}

		confirmNoWorkflows(t, defaultTargetKs)

		if requireKeepDataOnSwitchedPartial {
			// After DeleteKeyspace removes defaultSourceKs from topo and
			// WorkflowDelete rebuilds SrvVSchema, queries addressed to
			// defaultSourceKs must fail with unknown database even though
			// source.-80 -> target remains in ShardRoutingRules (because VTGate
			// resolves VSchema/SrvKeyspace before fixupPartiallyMovedShards).
			require.Eventually(t, func() bool {
				srcConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
				defer srcConn.Close()
				_, err := execVtgateQuery(srcConn, defaultSourceKs, fmt.Sprintf("select name from customer where cid = %d", switchedRowCID))
				return err != nil && strings.Contains(err.Error(), fmt.Sprintf("unknown database '%s' in vschema", defaultSourceKs))
			}, 30*time.Second, 200*time.Millisecond)

			if keepRoutingRules {
				// Preserving stale table routing rules (customer -> test-product.customer,
				// test-customer.customer -> test-product.customer) leaves global and
				// target queries pointing at the deleted source keyspace.
				require.Eventually(t, func() bool {
					globalConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
					defer globalConn.Close()
					_, err := execVtgateQuery(globalConn, "", fmt.Sprintf("select name from customer where cid = %d", switchedRowCID))
					return err != nil && strings.Contains(err.Error(), fmt.Sprintf("unknown database '%s' in vschema", defaultSourceKs))
				}, 30*time.Second, 200*time.Millisecond)
			} else {
				// With stale table routing rules removed, unqualified queries
				// route cleanly to the target keyspace, and target-qualified reads
				// and writes continue to work with preserved data.
				require.Eventually(t, func() bool {
					globalConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
					defer globalConn.Close()
					qr, err := execVtgateQuery(globalConn, "", fmt.Sprintf("select name from customer where cid = %d", switchedRowCID))
					return err == nil && len(qr.Rows) == 1 && qr.Rows[0][0].ToString() == switchedRowName
				}, 30*time.Second, 200*time.Millisecond)

				vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
				defer vtgateConn.Close()
				qr, err := execVtgateQuery(vtgateConn, defaultTargetKs, fmt.Sprintf("select name from customer where cid = %d", switchedRowCID))
				require.NoError(t, err)
				require.Len(t, qr.Rows, 1)
				require.Equal(t, switchedRowName, qr.Rows[0][0].ToString())

				_, err = execVtgateQuery(vtgateConn, defaultTargetKs, fmt.Sprintf("update customer set name = 'updated_%s' where cid = %d", switchedRowName, switchedRowCID))
				require.NoError(t, err)
				qr, err = execVtgateQuery(vtgateConn, defaultTargetKs, fmt.Sprintf("select name from customer where cid = %d", switchedRowCID))
				require.NoError(t, err)
				require.Len(t, qr.Rows, 1)
				require.Equal(t, "updated_"+switchedRowName, qr.Rows[0][0].ToString())
			}
		}
	}

	t.Run("Workflow Delete", func(t *testing.T) {
		args := []string{"Workflow", "--keyspace=" + defaultTargetKs, "delete", "--workflow=" + workflow}
		run(t, defaultShard, defaultShard, nil, args, false, false, false)
	})

	t.Run("MoveTables Cancel", func(t *testing.T) {
		args := []string{"MoveTables", "--workflow=" + workflow, "--target-keyspace=" + defaultTargetKs, "cancel"}
		run(t, defaultShard, defaultShard, nil, args, false, false, false)
	})
	t.Run("MoveTables Partial Cancel", func(t *testing.T) {
		createArgs := []string{"--source-shards", "-80"}
		args := []string{"MoveTables", "--workflow=" + workflow, "--target-keyspace=" + defaultTargetKs, "cancel"}
		run(t, "-80,80-", "-80,80-", createArgs, args, true, true, false)
	})
	t.Run("MoveTables Partial Cancel Keep Routing Rules", func(t *testing.T) {
		createArgs := []string{"--source-shards", "-80"}
		args := []string{"MoveTables", "--workflow=" + workflow, "--target-keyspace=" + defaultTargetKs, "cancel"}
		run(t, "-80,80-", "-80,80-", createArgs, args, true, true, true)
	})

	t.Run("MoveTables Complete", func(t *testing.T) {
		args := []string{"MoveTables", "--workflow=" + workflow, "--target-keyspace=" + defaultTargetKs, "complete"}
		run(t, defaultShard, defaultShard, nil, args, true, false, false)
	})
	// You can't complete a partial MoveTables workflow. Well, only the
	// last one which moves the last shard(s). So we don't test it here.
}

func testVStreamCellFlag(t *testing.T) {
	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: defaultSourceKs,
			Shard:    "0",
			Gtid:     "",
		}},
	}
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "product",
			Filter: "select * from product",
		}},
	}
	ctx := t.Context()

	type vstreamTestCase struct {
		cells       string
		expectError bool
	}
	nonExistingCell := "zone7"
	vstreamTestCases := []vstreamTestCase{
		{"zone1,zone2", false},
		{nonExistingCell, true},
		{"", false},
	}

	for _, tc := range vstreamTestCases {
		t.Run("VStreamCellsFlag/"+tc.cells, func(t *testing.T) {
			conn, err := vtgateconn.Dial(ctx, fmt.Sprintf("localhost:%d", vc.ClusterConfig.vtgateGrpcPort))
			require.NoError(t, err)
			defer conn.Close()

			flags := &vtgatepb.VStreamFlags{}
			if tc.cells != "" {
				flags.Cells = tc.cells
				flags.CellPreference = "onlyspecified"
			}

			ctx2, cancel := context.WithTimeout(ctx, 10*time.Second)
			reader, err := conn.VStream(ctx2, topodatapb.TabletType_REPLICA, vgtid, filter, flags)
			require.NoError(t, err)

			rowsReceived := false
			var wg sync.WaitGroup
			wg.Go(func() {
				defer cancel()

				events, err := reader.Recv()
				switch err {
				case nil:
					if len(events) > 0 {
						log.Info(fmt.Sprintf("received %d events", len(events)))
						rowsReceived = true
					}
				case io.EOF:
					log.Info("stream ended without data")
				default:
					log.Info(fmt.Sprintf("%s:: remote error: %v", time.Now(), err))
				}
			})
			if tc.expectError {
				// The stream can never start since the cell has no tablets, so
				// Recv would block until the full context timeout. The failed
				// tablet pick is registered in vtgate's stats and is what we
				// assert on anyway, so wait for it and end the stream early.
				// getDebugVar is not usable here: it requires the var to exist,
				// which it doesn't until the first failed pick is registered.
				require.Eventually(t, func() bool {
					body := getHTTPBody(t, fmt.Sprintf("http://localhost:%d/debug/vars", vc.ClusterConfig.vtgatePort))
					val, _, _, err := jsonparser.Get(body, "TabletPickerNoTabletFoundErrorCount")
					return err == nil && strings.Contains(string(val), nonExistingCell)
				}, 10*time.Second, 100*time.Millisecond)
				cancel()
			}
			wg.Wait()

			if tc.expectError {
				require.False(t, rowsReceived)

				// if no tablet was found the tablet picker adds a key which includes the cell name to the vtgate TabletPickerNoTabletFoundErrorCount stat
				pickerErrorStat, err := getDebugVar(t, vc.ClusterConfig.vtgatePort, []string{"TabletPickerNoTabletFoundErrorCount"})
				require.NoError(t, err)
				require.Contains(t, pickerErrorStat, nonExistingCell)
			} else {
				require.True(t, rowsReceived)
			}
		})
	}
}

// TestCellAliasVreplicationWorkflow tests replication from a cell with an alias to test
// the tablet picker's alias functionality.
// We also reuse the setup of this test to validate that the "vstream * from" vtgate
// query functionality is functional.
func TestCellAliasVreplicationWorkflow(t *testing.T) {
	cells := []string{"zone1", "zone2"}
	resetCompression := mainClusterConfig.enableGTIDCompression()
	defer resetCompression()
	vc = NewVitessCluster(t, &clusterOptions{cells: cells})
	defer vc.TearDown()

	shard := "0"
	table := "product"

	// Run the e2e test with binlog_row_image=NOBLOB and
	// binlog_row_value_options=PARTIAL_JSON.
	require.NoError(t, utils.SetBinlogRowImageOptions("noblob", true, vc.ClusterConfig.tmpDir))
	defer utils.SetBinlogRowImageOptions("", false, vc.ClusterConfig.tmpDir)

	cell1 := vc.Cells["zone1"]
	cell2 := vc.Cells["zone2"]
	vc.AddKeyspace(t, []*Cell{cell1, cell2}, defaultSourceKs, shard, initialProductVSchema, initialProductSchema, defaultReplicas, defaultRdonly, 100, defaultSourceKsOpts)

	// Add cell alias containing only zone2
	result, err := vc.VtctldClient.ExecuteCommandWithOutput("AddCellsAlias", "--cells", "zone2", "alias")
	require.NoError(t, err, "command failed with output: %v", result)

	verifyClusterHealth(t, vc)
	insertInitialData(t)

	vtgate := cell1.Vtgates[0]
	t.Run("VStreamFrom", func(t *testing.T) {
		testVStreamFrom(t, vtgate, table, 2)
	})
	shardCustomer(t, true, []*Cell{cell1, cell2}, "alias", false)
	isTableInDenyList(t, vc, defaultSourceKs+"/0", "customer")
	// we tag along this test so as not to create the overhead of creating another cluster
	testVStreamCellFlag(t)
}

// testVStreamFrom confirms that the "vstream * from" endpoint is serving data
func testVStreamFrom(t *testing.T, vtgate *cluster.VtgateProcess, table string, expectedRowCount int) {
	ctx := t.Context()
	vtParams := mysql.ConnParams{
		Host: "localhost",
		Port: vtgate.MySQLServerPort,
	}
	ch := make(chan bool, 1)
	go func() {
		defer func() { ch <- true }()
		streamConn, err := mysql.Connect(ctx, &vtParams)
		if !assert.NoError(t, err) {
			return
		}
		defer streamConn.Close()
		_, err = streamConn.ExecuteFetch("set workload='olap'", 1000, false)
		if !assert.NoError(t, err) {
			return
		}

		query := "vstream * from " + table
		err = streamConn.ExecuteStreamFetch(query)
		if !assert.NoError(t, err) {
			return
		}

		wantFields := []*querypb.Field{{
			Name: "op",
			Type: sqltypes.VarChar,
		}, {
			Name: "pid",
			Type: sqltypes.Int32,
		}, {
			Name: "description",
			Type: sqltypes.VarBinary,
		}, {
			Name: "date1",
			Type: sqltypes.Datetime,
		}, {
			Name: "date2",
			Type: sqltypes.Datetime,
		}}
		gotFields, err := streamConn.Fields()
		if !assert.NoError(t, err) {
			return
		}
		for i, field := range gotFields {
			gotFields[i] = &querypb.Field{
				Name: field.Name,
				Type: field.Type,
			}
		}
		utils.MustMatch(t, wantFields, gotFields)

		gotRows, err := streamConn.FetchNext(nil)
		if !assert.NoError(t, err) {
			return
		}
		log.Info(fmt.Sprintf("QR1:%v\n", gotRows))

		gotRows, err = streamConn.FetchNext(nil)
		if !assert.NoError(t, err) {
			return
		}
		log.Info(fmt.Sprintf("QR2:%+v\n", gotRows))
	}()

	select {
	case <-ch:
		return
	case <-time.After(5 * time.Second):
		require.Fail(t, "nothing streamed within timeout")
	}
}

// vstreamRow is a row of a "vstream * from <table>" result: the op column and the table's first column.
type vstreamRow struct {
	op, pk string
}

// testVStreamCopyAndBinlog streams `vstream * from <table>` through VTGate from scratch, so the stream starts with a
// copy phase, and requires that it delivers wantCopyRows rows, that is the whole table. It then runs dml and requires
// that the stream delivers wantBinlogRows, in order, each as its op and the value of the table's first column. Each
// read waits up to defaultTimeout, which is how a throttled stream fails this test: a throttled copy phase sends
// neither fields nor rows.
func testVStreamCopyAndBinlog(t *testing.T, vtgate *cluster.VtgateProcess, table string, wantCopyRows int, dml func(), wantBinlogRows []vstreamRow) {
	vtParams := mysql.ConnParams{
		Host: "localhost",
		Port: vtgate.MySQLServerPort,
	}
	streamConn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer streamConn.Close()
	_, err = streamConn.ExecuteFetch("set workload='olap'", 1000, false)
	require.NoError(t, err)

	// The stream's fields and rows arrive only once the source tablet lets the stream through, so a goroutine
	// reads them and the test waits on it with a timeout. On return, done ends a blocked send, closing the
	// connection ends a blocked read, and draining rows waits for the goroutine.
	rows := make(chan vstreamRow)
	readErr := make(chan error, 1)
	done := make(chan struct{})
	defer func() {
		close(done)
		streamConn.Close()
		for range rows {
		}
	}()
	go func() {
		defer close(rows)
		if err := streamConn.ExecuteStreamFetch("vstream * from " + table); err != nil {
			readErr <- err
			return
		}
		if _, err := streamConn.Fields(); err != nil {
			readErr <- err
			return
		}
		for {
			row, err := streamConn.FetchNext(nil)
			if err == nil && len(row) < 2 {
				err = io.EOF
			}
			if err != nil {
				readErr <- err
				return
			}
			select {
			case rows <- vstreamRow{op: row[0].ToString(), pk: row[1].ToString()}:
			case <-done:
				return
			}
		}
	}()
	next := func(what string) vstreamRow {
		select {
		case row, ok := <-rows:
			if !ok {
				require.FailNow(t, fmt.Sprintf("the stream ended while waiting for %s: %v", what, <-readErr))
			}
			return row
		case <-time.After(defaultTimeout):
			require.FailNow(t, fmt.Sprintf("no row within %s while waiting for %s", defaultTimeout, what))
		}
		return vstreamRow{}
	}

	for i := range wantCopyRows {
		row := next(fmt.Sprintf("copy row %d of %d", i+1, wantCopyRows))
		require.Equal(t, "+", row.op, "copy rows are inserts")
	}
	dml()
	for _, want := range wantBinlogRows {
		require.Equal(t, want, next(fmt.Sprintf("binlog row %+v", want)))
	}
}

func shardCustomer(t *testing.T, testReverse bool, cells []*Cell, sourceCellOrAlias string, withOpenTx bool) {
	t.Run("shardCustomer", func(t *testing.T) {
		workflow := "p2c"
		ksWorkflow := fmt.Sprintf("%s.%s", defaultTargetKs, workflow)
		_, err := vc.AddKeyspace(t, cells, defaultTargetKs, "-80,80-", customerVSchema, customerSchema, defaultReplicas, defaultRdonly, 200, defaultTargetKsOpts)
		require.NoError(t, err)
		// Assume we are operating on first cell
		defaultCell := cells[0]
		custKs := vc.Cells[defaultCell.Name].Keyspaces[defaultTargetKs]

		tables := "customer,loadtest,Lead,Lead-1,db_order_test,geom_tbl,json_tbl,blüb_tbl,vdiff_order,reftable"
		moveTablesAction(t, "Create", sourceCellOrAlias, workflow, defaultSourceKs, defaultTargetKs, tables)

		customerTab1 := custKs.Shards["-80"].Tablets["zone1-200"].Vttablet
		customerTab2 := custKs.Shards["80-"].Tablets["zone1-300"].Vttablet
		productTab := vc.Cells[defaultCell.Name].Keyspaces[defaultSourceKs].Shards["0"].Tablets["zone1-100"].Vttablet

		// Wait to finish the copy phase for all tables
		workflowType := "MoveTables"
		catchup(t, customerTab1, workflow, workflowType)
		catchup(t, customerTab2, workflow, workflowType)

		// json_tbl is created with stats_auto_recalc=0 and only a primary key, so
		// InnoDB never recalculates its statistics on its own. The copy analyzes
		// it, so each target shard that copied rows has statistics that count
		// some, instead of the empty ones saved at create time. n_rows is a
		// sampled estimate, so it is not compared with the row count.
		statsQuery := "select n_rows from mysql.innodb_table_stats where database_name = 'vt_" + defaultTargetKs + "' and table_name = 'json_tbl'"
		copiedRows := map[string]int64{}
		for shard, tab := range map[string]*cluster.VttabletProcess{"-80": customerTab1, "80-": customerTab2} {
			qr, err := tab.QueryTablet("select count(*) from json_tbl", defaultTargetKs, true)
			require.NoError(t, err)
			count, err := qr.Rows[0][0].ToInt64()
			require.NoError(t, err)
			copiedRows[shard] = count
			qr, err = tab.QueryTablet(statsQuery, defaultTargetKs, false)
			require.NoError(t, err)
			require.Len(t, qr.Rows, 1)
			nRows, err := qr.Rows[0][0].ToInt64()
			require.NoError(t, err)
			if count > 0 {
				require.Positive(t, nRows, "json_tbl statistics on %s were not updated after the copy", tab.TabletPath)
			}
		}
		require.Positive(t, copiedRows["-80"]+copiedRows["80-"])
		// The ANALYZE TABLE is binlogged, so the targets' replicas, in every cell,
		// get the statistics too.
		for shard, count := range copiedRows {
			if count == 0 {
				continue
			}
			for _, tablet := range custKs.Shards[shard].Tablets {
				if tablet.Vttablet.IsPrimary {
					continue
				}
				require.Eventuallyf(t, func() bool {
					qr, err := tablet.Vttablet.QueryTablet(statsQuery, defaultTargetKs, false)
					if err != nil || len(qr.Rows) != 1 {
						return false
					}
					nRows, err := qr.Rows[0][0].ToInt64()
					return err == nil && nRows > 0
				}, defaultTimeout, defaultTick, "json_tbl statistics on replica %s were not updated after the copy", tablet.Vttablet.TabletPath)
			}
		}

		// The wait in the next code block which checks that customer.dec80 is updated, also confirms that the
		// blob-related dmls we execute here are vreplicated.
		insertIntoBlobTable(t)
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		// Confirm that the 0 scale decimal field, dec80, is replicated correctly
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update customer set dec80 = 0")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update customer set blb = \"new blob data\" where cid=3")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j1 = null, j2 = 'null', j3 = '\"null\"' where id = 5")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "insert into json_tbl(id, j1, j2, j3) values (7, null, 'null', '\"null\"')")
		require.NoError(t, err)
		// Test binlog-row-value-options=PARTIAL_JSON
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j3 = JSON_SET(j3, '$.role', 'manager')")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j3 = JSON_SET(j3, '$.color', 'red')")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j3 = JSON_SET(j3, '$.day', 'wednesday')")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j3 = JSON_INSERT(JSON_REPLACE(j3, '$.day', 'friday'), '$.favorite_color', 'black')")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j3 = JSON_SET(JSON_REMOVE(JSON_REPLACE(j3, '$.day', 'monday'), '$.favorite_color'), '$.hobby', 'skiing') where id = 3")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j3 = JSON_SET(JSON_REMOVE(JSON_REPLACE(j3, '$.day', 'tuesday'), '$.favorite_color'), '$.hobby', 'skiing') where id = 4")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j3 = JSON_SET(JSON_SET(j3, '$.salary', 110), '$.role', 'IC') where id = 4")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set j3 = JSON_SET(j3, '$.misc', '{\"address\":\"1012 S Park St\", \"town\":\"Hastings\", \"state\":\"MI\"}') where id = 1")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "update json_tbl set id=id+1000, j3=JSON_SET(j3, '$.day', 'friday')")
		require.NoError(t, err)
		waitForNoWorkflowLag(t, vc, defaultTargetKs, workflow)
		dec80Replicated := false
		for _, tablet := range []*cluster.VttabletProcess{customerTab1, customerTab2} {
			// Query the tablet's mysqld directly as the targets will have denied table entries.
			dbc, err := tablet.TabletConn(defaultTargetKs, true)
			require.NoError(t, err)
			defer dbc.Close()
			if res := execQuery(t, dbc, "select cid from customer"); len(res.Rows) > 0 {
				waitForQueryResult(t, dbc, tablet.DbName, "select distinct dec80 from customer", `[[DECIMAL(0)]]`)
				dec80Replicated = true
			}
		}
		require.True(t, dec80Replicated)

		// Insert multiple rows in the loadtest table and immediately delete them to confirm that bulk delete
		// works the same way with the vplayer optimization enabled and disabled. Currently this optimization
		// is disabled by default, but enabled in TestCellAliasVreplicationWorkflow.
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "insert into loadtest(id, name) values(10001, 'tempCustomer'), (10002, 'tempCustomer2'), (10003, 'tempCustomer3'), (10004, 'tempCustomer4')")
		require.NoError(t, err)
		_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "delete from loadtest where id > 10000")
		require.NoError(t, err)

		// Confirm that all partial query metrics get updated when we are testing the noblob mode.
		t.Run("validate partial query counts", func(t *testing.T) {
			if !isBinlogRowImageNoBlob(t, productTab) {
				return
			}

			// the two primaries of the new reshard targets
			tablet200 := custKs.Shards["-80"].Tablets["zone1-200"].Vttablet
			tablet300 := custKs.Shards["80-"].Tablets["zone1-300"].Vttablet

			totalInserts, totalUpdates, totalInsertQueries, totalUpdateQueries := 0, 0, 0, 0
			for _, tab := range []*cluster.VttabletProcess{tablet200, tablet300} {
				insertCount, updateCount, insertQueries, updateQueries := getPartialMetrics(t, defaultSourceKs+".0.p2c.MoveTables.1", tab)
				totalInserts += insertCount
				totalUpdates += updateCount
				totalInsertQueries += insertQueries
				totalUpdateQueries += updateQueries
			}
			// Counts are total queries from `blobTableQueries` across shards + customer updates from above.
			require.NotZero(t, totalInserts)
			require.NotZero(t, totalUpdates)
			require.NotZero(t, totalInsertQueries)
			require.NotZero(t, totalUpdateQueries)
		})

		query := "select cid from customer"
		assertQueryExecutesOnTablet(t, vtgateConn, productTab, defaultSourceKs, query, query)
		insertQuery1 := "insert into customer(cid, name) values(1001, 'tempCustomer1')"
		matchInsertQuery1 := "insert into customer(cid, `name`) values (:vtg1 /* INT64 */, :vtg2 /* VARCHAR */)"
		assertQueryExecutesOnTablet(t, vtgateConn, productTab, defaultSourceKs, insertQuery1, matchInsertQuery1)

		// FIXME for some reason, these inserts fails on mac, need to investigate, some
		// vreplication bug because of case insensitiveness of table names on mac?
		if runtime.GOOS == "linux" {
			// Confirm that the backticking of table names in the routing rules works.
			tbls := []string{"Lead", "Lead-1"}
			for _, tbl := range tbls {
				output, err := osExec(t, "mysql", []string{
					"-u", "vtdba", "-P", strconv.Itoa(vc.ClusterConfig.vtgateMySQLPort),
					"--host=127.0.0.1", "--default-character-set=utf8mb4", "-e", fmt.Sprintf("select * from `%s`", tbl),
				})
				if err != nil {
					require.FailNow(t, output)
				}
				_, err = execVtgateQuery(vtgateConn, defaultSourceKs, fmt.Sprintf("update `%s` set name='xyz'", tbl))
				require.NoError(t, err)
			}
		}
		doVDiff(t, ksWorkflow, "")
		cellNames := getCellNames(cells)
		switchReadsDryRun(t, workflowType, cellNames, ksWorkflow, dryRunResultsReadCustomerShard)
		switchReads(t, workflowType, cellNames, ksWorkflow, false)
		assertQueryExecutesOnTablet(t, vtgateConn, productTab, defaultTargetKs, query, query)

		var commit func(t *testing.T)
		if withOpenTx {
			commit, _ = vc.startQuery(t, openTxQuery)
		}
		switchWritesDryRun(t, workflowType, ksWorkflow, dryRunResultsSwitchWritesCustomerShard)
		shardNames := make([]string, 0, len(vc.Cells[defaultCell.Name].Keyspaces[defaultSourceKs].Shards))
		for shardName := range maps.Keys(vc.Cells[defaultCell.Name].Keyspaces[defaultSourceKs].Shards) {
			shardNames = append(shardNames, shardName)
		}
		testSwitchTrafficPermissionChecks(t, workflowType, defaultSourceKs, shardNames, defaultTargetKs, workflow)

		testSwitchWritesErrorHandling(t, []*cluster.VttabletProcess{productTab}, []*cluster.VttabletProcess{customerTab1, customerTab2},
			workflow, workflowType)

		// Now let's confirm that it works as expected with an error.
		switchWrites(t, workflowType, ksWorkflow, false)

		checkThatVDiffFails(t, defaultTargetKs, workflow)

		// The original unsharded customer data included an insert with the
		// vindex column (cid) of 999999, so the backing sequence table should
		// now have a next_id of 1000000 after SwitchTraffic.
		res, err := execVtgateQuery(vtgateConn, defaultSourceKs, "select next_id from customer_seq where id = 0")
		require.NoError(t, err)
		require.Equal(t, "1000000", res.Rows[0][0].ToString())

		if withOpenTx && commit != nil {
			commit(t)
		}

		catchup(t, productTab, workflow, "MoveTables")

		doVDiff(t, defaultSourceKs+".p2c_reverse", "")
		if withOpenTx {
			_, err = execVtgateQuery(vtgateConn, "", deleteOpenTxQuery)
			require.NoError(t, err)
		}

		ksShards := []string{defaultSourceKs + "/0", defaultTargetKs + "/-80", defaultTargetKs + "/80-"}
		printShardPositions(vc, ksShards)
		insertQuery2 := "insert into customer(name, cid) values('tempCustomer2', 100)"
		matchInsertQuery2 := "insert into customer(`name`, cid) values (:vtg1 /* VARCHAR */, :_cid_0)"
		assertQueryDoesNotExecutesOnTablet(t, vtgateConn, productTab, defaultTargetKs, insertQuery2, matchInsertQuery2)

		insertQuery2 = "insert into customer(name, cid) values('tempCustomer3', 101)" // ID 101, hence due to reverse_bits in shard 80-
		assertQueryExecutesOnTablet(t, vtgateConn, customerTab2, defaultTargetKs, insertQuery2, matchInsertQuery2)

		insertQuery2 = "insert into customer(name, cid) values('tempCustomer4', 102)" // ID 102, hence due to reverse_bits in shard -80
		assertQueryExecutesOnTablet(t, vtgateConn, customerTab1, defaultTargetKs, insertQuery2, matchInsertQuery2)

		_, err = execVtgateQuery(vtgateConn, defaultTargetKs, "update customer set meta = convert(x'7b7d' using utf8mb4) where cid = 1")
		require.NoError(t, err)
		if testReverse {
			// Reverse Replicate
			switchReads(t, workflowType, cellNames, ksWorkflow, true)
			printShardPositions(vc, ksShards)

			// ReverseTraffic refuses a stopped reverse workflow, before it
			// stops writes.
			reverseWorkflow := workflow + "_reverse"
			err = vc.VtctldClient.ExecuteCommand("Workflow", "--keyspace", defaultSourceKs, "stop", "--workflow", reverseWorkflow)
			require.NoError(t, err)
			out, err := vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", workflow, "--target-keyspace", defaultTargetKs,
				"ReverseTraffic", "--tablet-types=primary", "--timeout=10s")
			require.Error(t, err)
			require.Contains(t, out, "workflow is stopped")
			err = vc.VtctldClient.ExecuteCommand("Workflow", "--keyspace", defaultSourceKs, "start", "--workflow", reverseWorkflow)
			require.NoError(t, err)
			require.NoError(t, waitForWorkflowState(vc, defaultSourceKs+"."+reverseWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))

			// A ReverseTraffic that fails, here because the reverse workflow
			// cannot catch up, must leave the workflow in place. We lock the
			// customer table on the source primary, which the reverse workflow
			// replicates into, and write a row to the target so that it cannot
			// apply it. The reverse workflow is blocked on the table lock, so we
			// run ReverseTraffic in a goroutine. --timeout only starts in the
			// catch-up wait, after the steps before it, so we keep the table
			// locked until vtctld logs that it is canceling the switch, which it
			// does once that wait has timed out.
			productConn, err := productTab.TabletConn(defaultSourceKs, true)
			require.NoError(t, err)
			defer productConn.Close()
			execQuery(t, productConn, "lock table customer read")
			// Unlock the table only once, and return any error so that we assert on
			// it outside the sync.Once: a failed assertion inside it would exit the
			// goroutine, which sync.Once does not expect.
			var unlockOnce sync.Once
			var unlockErr error
			unlockTable := func() error {
				unlockOnce.Do(func() {
					_, unlockErr = productConn.ExecuteFetch("unlock tables", 1, false)
				})
				return unlockErr
			}
			defer func() {
				assert.NoError(t, unlockTable())
			}()
			_, err = execVtgateQuery(vtgateConn, defaultTargetKs, "insert into customer(cid, name) values(2000, 'reverseCatchupCustomer')")
			require.NoError(t, err)
			vtctldLog, err := os.ReadFile(vc.Vtctld.ErrorLog)
			require.NoError(t, err)
			vtctldLogOffset := len(vtctldLog)
			cancelStarted := fmt.Sprintf("cancelMigration (%s): starting", reverseWorkflow)
			reverseTimeout := 10 * time.Second
			// --timeout bounds each phase of the switch, so we also bound the whole
			// command, which otherwise defaults to an hour.
			reverseActionTimeout := reverseTimeout + defaultTimeout
			reverseCtx, killReverse := context.WithCancel(context.Background())
			reverseDone := make(chan struct{})
			var reverseOut string
			var reverseErr error
			go func() {
				defer close(reverseDone)
				reverseOut, reverseErr = vc.VtctldClient.ExecuteCommandWithOutputContext(reverseCtx, workflowType, "--workflow", workflow,
					"--target-keyspace", defaultTargetKs, "ReverseTraffic", "--tablet-types=primary", "--timeout", reverseTimeout.String(),
					"--action-timeout", reverseActionTimeout.String())
			}()
			// If the test fails before the command exits, kill it and wait for it,
			// before the table is unlocked.
			defer func() {
				killReverse()
				<-reverseDone
			}()
			canceling := false
			waitDeadline := time.After(reverseTimeout + defaultTimeout)
		waitForCancel:
			for {
				select {
				case <-reverseDone:
					break waitForCancel
				case <-waitDeadline:
					break waitForCancel
				case <-time.After(100 * time.Millisecond):
					if vtctldLog, rerr := os.ReadFile(vc.Vtctld.ErrorLog); rerr == nil && len(vtctldLog) > vtctldLogOffset &&
						strings.Contains(string(vtctldLog[vtctldLogOffset:]), cancelStarted) {
						canceling = true
						break waitForCancel
					}
				}
			}
			require.NoError(t, unlockTable())
			// The command exits by its --action-timeout at the latest. If it does not,
			// we kill it and fail.
			select {
			case <-reverseDone:
			case <-time.After(reverseActionTimeout + defaultTimeout):
				killReverse()
				<-reverseDone
				require.FailNow(t, "ReverseTraffic did not finish", "it did not exit within its action timeout of %v and was killed: %s",
					reverseActionTimeout, reverseOut)
			}
			out, err = reverseOut, reverseErr
			require.True(t, canceling, "ReverseTraffic did not cancel the switch after its catch-up wait timed out: %s", out)
			require.Error(t, err)
			require.Contains(t, out, "failed to sync up replication between the source and target")
			out, err = vc.VtctldClient.ExecuteCommandWithOutput("Workflow", "--keyspace", defaultTargetKs, "show", "--workflow", workflow)
			require.NoError(t, err)
			require.False(t, isEmptyWorkflowShowOutput(out), "the failed ReverseTraffic deleted the workflow")
			// The workflow is frozen, as it was before the ReverseTraffic.
			messages := gjson.Get(out, "workflows.0.shard_streams.@values.#.streams.#.message|@flatten").Array()
			require.NotEmpty(t, messages)
			for _, message := range messages {
				require.Equal(t, "FROZEN", message.String())
			}
			// Canceling the switch restarted the reverse workflow.
			require.NoError(t, waitForWorkflowState(vc, defaultSourceKs+"."+reverseWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))
			// Remove the row we wrote, as later checks count the customer rows.
			_, err = execVtgateQuery(vtgateConn, defaultTargetKs, "delete from customer where cid = 2000")
			require.NoError(t, err)

			switchWrites(t, workflowType, ksWorkflow, true)

			output, err := vc.VtctldClient.ExecuteCommandWithOutput("Workflow", "--keyspace", defaultTargetKs, "show", "--workflow", workflow)
			require.NoError(t, err)
			require.Contains(t, output, fmt.Sprintf("'%s.reverse_bits'", defaultTargetKs))
			require.Contains(t, output, fmt.Sprintf("'%s.bmd5'", defaultTargetKs))

			insertQuery1 = "insert into customer(cid, name) values(1002, 'tempCustomer5')"
			assertQueryExecutesOnTablet(t, vtgateConn, productTab, defaultSourceKs, insertQuery1, matchInsertQuery1)
			// both inserts go into 80-, this tests the edge-case where a stream (-80) has no relevant new events after the previous switch
			insertQuery1 = "insert into customer(cid, name) values(1003, 'tempCustomer6')"
			assertQueryDoesNotExecutesOnTablet(t, vtgateConn, customerTab1, defaultTargetKs, insertQuery1, matchInsertQuery1)
			insertQuery1 = "insert into customer(cid, name) values(1004, 'tempCustomer7')"
			assertQueryDoesNotExecutesOnTablet(t, vtgateConn, customerTab2, defaultTargetKs, insertQuery1, matchInsertQuery1)

			waitForNoWorkflowLag(t, vc, defaultTargetKs, workflow)

			// Go forward again
			switchReads(t, workflowType, cellNames, ksWorkflow, false)
			switchWrites(t, workflowType, ksWorkflow, false)

			var exists bool
			exists, err = isTableInDenyList(t, vc, defaultSourceKs+"/0", "customer")
			require.NoError(t, err, "Error getting denylist for customer:0")
			require.True(t, exists)

			moveTablesAction(t, "Complete", cellNames, workflow, defaultSourceKs, defaultTargetKs, tables)

			exists, err = isTableInDenyList(t, vc, defaultSourceKs+"/0", "customer")
			require.NoError(t, err, "Error getting denylist for customer:0")
			require.False(t, exists)

			for shard := range strings.SplitSeq("-80,80-", ",") {
				expectNumberOfStreams(t, vtgateConn, "shardCustomerTargetStreams", "p2c", fmt.Sprintf("%s:%s", defaultTargetKs, shard), 0)
			}

			expectNumberOfStreams(t, vtgateConn, "shardCustomerReverseStreams", "p2c_reverse", defaultSourceKs+":0", 0)

			var found bool
			found, err = checkIfTableExists(t, vc, "zone1-100", "customer")
			require.NoError(t, err, "Customer table not deleted from zone1-100")
			require.False(t, found)

			found, err = checkIfTableExists(t, vc, "zone1-200", "customer")
			require.NoError(t, err, "Customer table not deleted from zone1-200")
			require.True(t, found)

			insertQuery2 = "insert into customer(name, cid) values('tempCustomer8', 103)" // ID 103, hence due to reverse_bits in shard 80-
			assertQueryDoesNotExecutesOnTablet(t, vtgateConn, productTab, defaultTargetKs, insertQuery2, matchInsertQuery2)
			insertQuery2 = "insert into customer(name, cid) values('tempCustomer10', 104)" // ID 105, hence due to reverse_bits in shard -80
			assertQueryExecutesOnTablet(t, vtgateConn, customerTab1, defaultTargetKs, insertQuery2, matchInsertQuery2)
			insertQuery2 = "insert into customer(name, cid) values('tempCustomer9', 105)" // ID 104, hence due to reverse_bits in shard 80-
			assertQueryExecutesOnTablet(t, vtgateConn, customerTab2, defaultTargetKs, insertQuery2, matchInsertQuery2)

			_, err = execVtgateQuery(vtgateConn, defaultTargetKs, "delete from customer where name like 'tempCustomer%'")
			require.NoError(t, err)
			waitForRowCountInTablet(t, customerTab1, defaultTargetKs, "customer", 1)
			waitForRowCountInTablet(t, customerTab2, defaultTargetKs, "customer", 2)
			waitForRowCount(t, vtgateConn, defaultTargetKs, sqlescape.EscapeID(defaultTargetKs)+".customer", 3)

			query = "insert into customer (name, cid) values('george', 5)"
			_, err = execVtgateQuery(vtgateConn, defaultTargetKs, query)
			require.NoError(t, err)
			waitForRowCountInTablet(t, customerTab1, defaultTargetKs, "customer", 1)
			waitForRowCountInTablet(t, customerTab2, defaultTargetKs, "customer", 3)
			waitForRowCount(t, vtgateConn, defaultTargetKs, sqlescape.EscapeID(defaultTargetKs)+".customer", 4)
		}
	})
}

func validateRollupReplicates(t *testing.T) {
	t.Run("validateRollupReplicates", func(t *testing.T) {
		insertMoreProducts(t)
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		waitForRowCount(t, vtgateConn, defaultSourceKs, "rollup", 1)
		waitForQueryResult(t, vtgateConn, defaultSourceKs+":0", "select rollupname, kount from rollup",
			`[[VARCHAR("total") INT32(5)]]`)
	})
}

func reshardCustomer2to4Split(t *testing.T, cells []*Cell, sourceCellOrAlias string) {
	t.Run("reshardCustomer2to4Split", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		counts := map[string]int{"zone1-600": 4, "zone1-700": 5, "zone1-800": 6, "zone1-900": 5}
		reshard(t, defaultTargetKs, "customer", "c2c4", "-80,80-", "-40,40-80,80-c0,c0-",
			600, counts, nil, nil, cells, sourceCellOrAlias, 1)
		waitForRowCount(t, vtgateConn, defaultTargetKs, "customer", 20)
		query := "insert into customer (name) values('yoko')"
		_, err := execVtgateQuery(vtgateConn, defaultTargetKs, query)
		require.NoError(t, err)
		waitForRowCount(t, vtgateConn, defaultTargetKs, "customer", 21)
	})
}

func reshardMerchant2to3SplitMerge(t *testing.T) {
	t.Run("reshardMerchant2to3SplitMerge", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		ksName := merchantKeyspace
		counts := map[string]int{"zone1-1600": 0, "zone1-1700": 2, "zone1-1800": 0}
		reshard(t, ksName, "merchant", "m2m3", "-80,80-", "-40,40-c0,c0-",
			1600, counts, dryRunResultsSwitchReadM2m3, dryRunResultsSwitchWritesM2m3, nil, "", 1)
		waitForRowCount(t, vtgateConn, ksName, "merchant", 2)
		query := "insert into merchant (mname, category) values('amazon', 'electronics')"
		_, err := execVtgateQuery(vtgateConn, ksName, query)
		require.NoError(t, err)
		waitForRowCount(t, vtgateConn, ksName, "merchant", 3)

		var output string

		for shard := range strings.SplitSeq("-80,80-", ",") {
			output, err = vc.VtctldClient.ExecuteCommandWithOutput("GetShard", "merchant:"+shard)
			require.Error(t, err, "GetShard merchant:-80 failed")
			assert.Contains(t, output, "node doesn't exist", "GetShard succeeded for dropped shard merchant:"+shard)
		}

		for shard := range strings.SplitSeq("-40,40-c0,c0-", ",") {
			ksShard := fmt.Sprintf("%s:%s", merchantKeyspace, shard)
			output, err = vc.VtctldClient.ExecuteCommandWithOutput("GetShard", ksShard)
			require.NoErrorf(t, err, "GetShard merchant failed for: %s: %v", shard, err)
			assert.NotContains(t, output, "node doesn't exist", "GetShard failed for valid shard "+ksShard)
			assert.Contains(t, output, "primary_alias", "GetShard failed for valid shard "+ksShard)
		}

		for shard := range strings.SplitSeq("-40,40-c0,c0-", ",") {
			ksShard := fmt.Sprintf("%s:%s", merchantKeyspace, shard)
			expectNumberOfStreams(t, vtgateConn, "reshardMerchant2to3SplitMerge", "m2m3", ksShard, 0)
		}

		var found bool
		found, err = checkIfTableExists(t, vc, "zone1-1600", "customer")
		require.NoError(t, err, "Customer table found incorrectly in zone1-1600")
		require.False(t, found)
		found, err = checkIfTableExists(t, vc, "zone1-1600", "merchant")
		require.NoError(t, err, "Merchant table not found in zone1-1600")
		require.True(t, found)
	})
}

func reshardMerchant3to1Merge(t *testing.T) {
	t.Run("reshardMerchant3to1Merge", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		ksName := merchantKeyspace
		counts := map[string]int{"zone1-2000": 3}
		reshard(t, ksName, "merchant", "m3m1", "-40,40-c0,c0-", "0",
			2000, counts, nil, nil, nil, "", 1)
		waitForRowCount(t, vtgateConn, ksName, "merchant", 3)
		query := "insert into merchant (mname, category) values('flipkart', 'electronics')"
		_, err := execVtgateQuery(vtgateConn, ksName, query)
		require.NoError(t, err)
		waitForRowCount(t, vtgateConn, ksName, "merchant", 4)
	})
}

func reshardCustomer3to2SplitMerge(t *testing.T) { // -40,40-80,80-c0 => merge/split, c0- stays the same  ending up with 3
	t.Run("reshardCustomer3to2SplitMerge", func(t *testing.T) {
		counts := map[string]int{"zone1-1000": 8, "zone1-1100": 8, "zone1-1200": 5}
		reshard(t, defaultTargetKs, "customer", "c4c3", "-40,40-80,80-c0", "-60,60-c0",
			1000, counts, nil, nil, nil, "", 1)
	})
}

func reshardCustomer3to1Merge(t *testing.T) { // to unsharded
	t.Run("reshardCustomer3to1Merge", func(t *testing.T) {
		counts := map[string]int{"zone1-1500": 21}
		reshard(t, defaultTargetKs, "customer", "c3c1", "-60,60-c0,c0-", "0",
			1500, counts, nil, nil, nil, "", 3)
	})
}

// reshardOptions holds optional behavior changes for reshard.
type reshardOptions struct {
	// skipSwitchWritesErrorHandling skips the switch-writes error-handling
	// subtest that reshard normally piggybacks onto workflows over the
	// customer table. The vstream tests use it: the subtest asserts nothing
	// about vstream, costs ~20s plus a known flake surface, and runs
	// unchanged via the vreplication_basic and vreplication_cellalias shards.
	skipSwitchWritesErrorHandling bool
}

func reshard(t *testing.T, ksName string, tableName string, workflow string, sourceShards string, targetShards string,
	tabletIDBase int, counts map[string]int, dryRunResultSwitchReads, dryRunResultSwitchWrites []string, cells []*Cell, sourceCellOrAlias string,
	autoIncrementStep int, opts ...reshardOptions,
) {
	var opt reshardOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	t.Run("reshard", func(t *testing.T) {
		defaultCell := vc.Cells[vc.CellNames[0]]
		if cells == nil {
			cells = []*Cell{defaultCell}
		}
		if sourceCellOrAlias == "" {
			sourceCellOrAlias = defaultCell.Name
		}
		callNames := getCellNames(cells)
		ksWorkflow := ksName + "." + workflow
		keyspace := vc.Cells[defaultCell.Name].Keyspaces[ksName]
		require.NoError(t, vc.AddShards(t, cells, keyspace, targetShards, defaultReplicas, defaultRdonly, tabletIDBase, defaultTargetKsOpts))

		tablets := vc.getVttabletsInKeyspace(t, defaultCell, ksName, "primary")
		var sourceTablets, targetTablets []*cluster.VttabletProcess

		// Test multi-primary setups, like a Galera cluster, which have auto increment steps > 1.
		if autoIncrementStep > 1 {
			for _, tablet := range tablets {
				autoIncrementSetQuery := fmt.Sprintf("set @@session.auto_increment_increment = %d; set @@global.auto_increment_increment = %d",
					autoIncrementStep, autoIncrementStep)
				require.NoError(t, tablet.MultiQueryTabletWithDB(autoIncrementSetQuery, ""))
			}
		}
		reshardAction(t, "Create", workflow, ksName, sourceShards, targetShards, sourceCellOrAlias, "replica,primary")

		targetShards = "," + targetShards + ","
		for _, tab := range tablets {
			if strings.Contains(targetShards, ","+tab.Shard+",") {
				targetTablets = append(targetTablets, tab)
				log.Info(fmt.Sprintf("Waiting for vrepl to catch up on %s since it IS a target shard", tab.Shard))
				catchup(t, tab, workflow, "Reshard")
			} else {
				sourceTablets = append(sourceTablets, tab)
				log.Info(fmt.Sprintf("Not waiting for vrepl to catch up on %s since it is NOT a target shard", tab.Shard))
				continue
			}
		}
		restartWorkflow(t, ksWorkflow)
		doVDiff(t, ksWorkflow, "")
		if dryRunResultSwitchReads != nil {
			reshardAction(t, "SwitchTraffic", workflow, ksName, "", "", callNames, "rdonly,replica", "--dry-run")
		}
		reshardAction(t, "SwitchTraffic", workflow, ksName, "", "", callNames, "rdonly,replica")
		if dryRunResultSwitchWrites != nil {
			reshardAction(t, "SwitchTraffic", workflow, ksName, "", "", callNames, "primary", "--dry-run")
		}
		if tableName == "customer" && !opt.skipSwitchWritesErrorHandling {
			testSwitchWritesErrorHandling(t, sourceTablets, targetTablets, workflow, "reshard")
		}
		// Now let's confirm that it works as expected with an error.
		reshardAction(t, "SwitchTraffic", workflow, ksName, "", "", callNames, "primary")
		reshardAction(t, "Complete", workflow, ksName, "", "", "", "")
		for tabletName, count := range counts {
			if tablets[tabletName] == nil {
				continue
			}
			waitForRowCountInTablet(t, tablets[tabletName], ksName, tableName, int64(count))
		}
	})
}

func shardOrders(t *testing.T) {
	t.Run("shardOrders", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		defaultCell := vc.Cells[vc.CellNames[0]]
		workflow := "o2c"
		cell := defaultCell.Name
		tables := "orders"
		ksWorkflow := fmt.Sprintf("%s.%s", defaultTargetKs, workflow)
		applyVSchema(t, ordersVSchema, defaultTargetKs)
		moveTablesAction(t, "Create", cell, workflow, defaultSourceKs, defaultTargetKs, tables)

		custKs := vc.Cells[defaultCell.Name].Keyspaces[defaultTargetKs]
		customerTab1 := custKs.Shards["-80"].Tablets["zone1-200"].Vttablet
		customerTab2 := custKs.Shards["80-"].Tablets["zone1-300"].Vttablet
		workflowType := "MoveTables"
		catchup(t, customerTab1, workflow, workflowType)
		catchup(t, customerTab2, workflow, workflowType)
		doVDiff(t, ksWorkflow, "")
		switchReads(t, workflowType, strings.Join(vc.CellNames, ","), ksWorkflow, false)
		switchWrites(t, workflowType, ksWorkflow, false)
		moveTablesAction(t, "Complete", cell, workflow, defaultSourceKs, defaultTargetKs, tables)
		waitForRowCountInTablet(t, customerTab1, defaultTargetKs, "orders", 1)
		waitForRowCountInTablet(t, customerTab2, defaultTargetKs, "orders", 2)
		waitForRowCount(t, vtgateConn, defaultTargetKs, "orders", 3)
	})
}

func checkThatVDiffFails(t *testing.T, keyspace, workflow string) {
	t.Run("check that vdiff won't run", func(t2 *testing.T) {
		output, err := vc.VtctldClient.ExecuteCommandWithOutput("VDiff", "--workflow", workflow, "--target-keyspace", keyspace, "create")
		require.Error(t, err)
		require.Contains(t, output, "invalid VDiff run")
	})
}

func shardMerchant(t *testing.T) {
	t.Run("shardMerchant", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		workflow := "p2m"
		defaultCell := vc.Cells[vc.CellNames[0]]
		cell := defaultCell.Name
		targetKs := merchantKeyspace
		tables := "merchant"
		ksWorkflow := fmt.Sprintf("%s.%s", targetKs, workflow)
		_, err := vc.AddKeyspace(t, []*Cell{defaultCell}, merchantKeyspace, "-80,80-", merchantVSchema, "", defaultReplicas, defaultRdonly, 400, defaultTargetKsOpts)
		require.NoError(t, err)
		moveTablesAction(t, "Create", cell, workflow, defaultSourceKs, targetKs, tables)
		merchantKs := vc.Cells[defaultCell.Name].Keyspaces[merchantKeyspace]
		merchantTab1 := merchantKs.Shards["-80"].Tablets["zone1-400"].Vttablet
		merchantTab2 := merchantKs.Shards["80-"].Tablets["zone1-500"].Vttablet
		workflowType := "MoveTables"
		catchup(t, merchantTab1, workflow, workflowType)
		catchup(t, merchantTab2, workflow, workflowType)

		doVDiff(t, fmt.Sprintf("%s.%s", merchantKeyspace, workflow), "")
		switchReads(t, workflowType, strings.Join(vc.CellNames, ","), ksWorkflow, false)
		switchWrites(t, workflowType, ksWorkflow, false)
		printRoutingRules(t, vc, "After merchant movetables")

		// confirm that the backticking of keyspaces in the routing rules works
		output, err := osExec(t, "mysql", []string{
			"-u", "vtdba", "-P", strconv.Itoa(vc.ClusterConfig.vtgateMySQLPort),
			"--host=" + vc.ClusterConfig.hostname, "--default-character-set=utf8mb4", "-e", "select * from merchant",
		})
		if err != nil {
			require.FailNow(t, output)
		}
		moveTablesAction(t, "Complete", cell, workflow, defaultSourceKs, targetKs, tables)

		waitForRowCountInTablet(t, merchantTab1, merchantKeyspace, "merchant", 1)
		waitForRowCountInTablet(t, merchantTab2, merchantKeyspace, "merchant", 1)
		waitForRowCount(t, vtgateConn, merchantKeyspace, "merchant", 2)
	})
}

func materialize(t *testing.T, spec string) {
	t.Run("materialize", func(t *testing.T) {
		// Split out the parameters from the JSON spec for
		// use in the vtctldclient command flags.
		sj := gjson.Parse(spec)
		workflow := sj.Get("workflow").String()
		require.NotEmpty(t, workflow, "workflow not found in spec: %s", spec)
		sourceKeyspace := sj.Get("source_keyspace").String()
		require.NotEmpty(t, sourceKeyspace, "source_keyspace not found in spec: %s", spec)
		targetKeyspace := sj.Get("target_keyspace").String()
		require.NotEmpty(t, targetKeyspace, "target_keyspace not found in spec: %s", spec)
		tableSettings := sj.Get("table_settings").String()
		require.NotEmpty(t, tableSettings, "table_settings not found in spec: %s", spec)
		stopAfterCopy := sj.Get("stop-after-copy").Bool() // Optional
		err := vc.VtctldClient.ExecuteCommand("materialize", "--workflow", workflow, "--target-keyspace", targetKeyspace,
			"create", "--source-keyspace", sourceKeyspace, "--table-settings", tableSettings,
			fmt.Sprintf("--stop-after-copy=%t", stopAfterCopy))
		require.NoError(t, err, "Materialize")
	})
}

func testMaterializeWithNonExistentTable(t *testing.T) {
	t.Run("vtctldclient materialize with nonexistent table", func(t *testing.T) {
		tableSettings := `[{"target_table": "table_that_doesnt_exist", "create_ddl": "create table mat_val_counts (mat_val varbinary(10), cnt int unsigned, primary key (mat_val))", "source_expression": "select val, count(*) as cnt from mat group by val"}]`
		output, err := vc.VtctldClient.ExecuteCommandWithOutput("materialize", "--workflow=tablenogood", "--target-keyspace=source",
			"create", "--source-keyspace=source", "--table-settings", tableSettings)
		require.NoError(t, err, "Materialize create failed, err: %v, output: %s", err, output)
		require.NoError(t, waitForWorkflowState(vc, "source.tablenogood", binlogdatapb.VReplicationWorkflowState_Stopped.String()))
		output, err = vc.VtctldClient.ExecuteCommandWithOutput("materialize", "--workflow=tablenogood", "--target-keyspace=source", "cancel")
		require.NoError(t, err, "Materialize cancel failed, err: %v, output: %s", err, output)
	})
}

func materializeProduct(t *testing.T) {
	t.Run("materializeProduct", func(t *testing.T) {
		// Materializing from defaultSourceKs keyspace to defaultTargetKs keyspace.
		workflow := "cproduct"
		keyspace := defaultTargetKs
		defaultCell := vc.Cells[vc.CellNames[0]]
		applyVSchema(t, materializeProductVSchema, keyspace)
		materialize(t, materializeProductSpec)
		customerTablets := vc.getVttabletsInKeyspace(t, defaultCell, keyspace, "primary")
		for _, tab := range customerTablets {
			catchup(t, tab, workflow, "Materialize")
			waitForRowCountInTablet(t, tab, keyspace, workflow, 5)
		}

		productTablets := vc.getVttabletsInKeyspace(t, defaultCell, defaultSourceKs, "primary")
		t.Run("throttle-app-product", func(t *testing.T) {
			// Now, throttle the source side component (vstreamer), and insert some rows.
			err := throttler.ThrottleKeyspaceApp(vc.VtctldClient, defaultSourceKs, sourceThrottlerAppName)
			require.NoError(t, err)
			for _, tab := range productTablets {
				status, err := throttler.GetThrottlerStatus(vc.VtctldClient, &cluster.Vttablet{Alias: tab.Name})
				require.NoError(t, err)
				assert.Contains(t, status.ThrottledApps, sourceThrottlerAppName.String())
				// Wait for throttling to take effect (caching will expire by this time):
				if !waitForTabletThrottlingStatus(t, tab, sourceThrottlerAppName, throttlerStatusThrottled) {
					t.Logf("Throttler status: %v", status)
				}
			}
			for _, tab := range customerTablets {
				status, err := throttler.GetThrottlerStatus(vc.VtctldClient, &cluster.Vttablet{Alias: tab.Name})
				require.NoError(t, err)
				if !waitForTabletThrottlingStatus(t, tab, targetThrottlerAppName, throttlerStatusNotThrottled) {
					t.Logf("Throttler status: %v", status)
				}
			}
			// Wait for any cached check values to be cleared and the new
			// status value to be in effect everywhere before returning.
			time.Sleep(500 * time.Millisecond)

			insertMoreProductsForSourceThrottler(t)
			// To be fair to the test, we give the target time to apply the new changes. We
			// expect it to NOT get them in the first place, we expect the additional rows
			// to **not appear** in the materialized view.
			for _, tab := range customerTablets {
				waitForRowCountInTablet(t, tab, keyspace, workflow, 5)
				// Confirm that we updated the stats on the target tablets as expected.
				confirmVReplicationThrottling(t, tab, defaultSourceKs, workflow, sourceThrottlerAppName)
			}
		})
		t.Run("exempt-vtgate-vstream", func(t *testing.T) {
			// The source tablet checks a VTGate VStream as vstreamer:vtgate-vstream in the binlog phase and as
			// rowstreamer:vtgate-vstream in the copy phase, so a rule for vtgate-vstream applies to VTGate VStreams
			// only. With vstreamer still throttled from the previous step, also throttle rowstreamer, so that a
			// stream which starts with a copy phase is throttled in both of its phases, then exempt vtgate-vstream:
			// a VTGate VStream started from scratch must copy the whole table and then deliver binlog events, while
			// the Materialize workflow, which checks as vstreamer and rowstreamer, stays throttled.
			// The rules are removed at the end of this step, and by these cleanups if the step fails first:
			// a leftover rowstreamer rule would block the copy phase of every later workflow.
			err := throttler.ThrottleKeyspaceApp(vc.VtctldClient, defaultSourceKs, throttlerapp.RowStreamerName)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, throttler.UnthrottleKeyspaceApp(vc.VtctldClient, defaultSourceKs, throttlerapp.RowStreamerName))
			})
			err = throttler.ExemptKeyspaceApp(vc.VtctldClient, defaultSourceKs, throttlerapp.VTGateVStreamName)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, throttler.UnthrottleKeyspaceApp(vc.VtctldClient, defaultSourceKs, throttlerapp.VTGateVStreamName))
			})
			vtgateVStreamer := throttlerapp.VStreamerName.Concatenate(throttlerapp.VTGateVStreamName)
			vtgateRowStreamer := throttlerapp.RowStreamerName.Concatenate(throttlerapp.VTGateVStreamName)
			for _, tab := range productTablets {
				require.True(t, waitForTabletThrottlingStatus(t, tab, sourceThrottlerAppName, throttlerStatusThrottled))
				require.True(t, waitForTabletThrottlingStatus(t, tab, throttlerapp.RowStreamerName, throttlerStatusThrottled))
				require.True(t, waitForTabletThrottlingStatus(t, tab, vtgateVStreamer, throttlerStatusNotThrottled))
				require.True(t, waitForTabletThrottlingStatus(t, tab, vtgateRowStreamer, throttlerStatusNotThrottled))
			}

			vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
			defer vtgateConn.Close()
			qr, err := execVtgateQuery(vtgateConn, defaultSourceKs, "select count(*) from product")
			require.NoError(t, err)
			productRows, err := qr.Rows[0][0].ToInt64()
			require.NoError(t, err)
			// No other step uses pid 0. The copy phase forwards every event of a table whose copy has started, so
			// the insert and the delete reach the stream whether or not the copy has completed by then, and they
			// cancel out in the materialized table.
			insertThenDelete := func() {
				_, err := execVtgateQuery(vtgateConn, defaultSourceKs, "insert into product(pid, description) values(0, 'vtgate-vstream')")
				require.NoError(t, err)
				_, err = execVtgateQuery(vtgateConn, defaultSourceKs, "delete from product where pid = 0")
				require.NoError(t, err)
			}
			testVStreamCopyAndBinlog(t, defaultCell.Vtgates[0], "product", int(productRows), insertThenDelete,
				[]vstreamRow{{op: "+", pk: "0"}, {op: "-", pk: "0"}})

			// The workflow is still throttled: its vstreamer check is denied on the source tablets, and the rows
			// inserted in the previous step have not been materialized.
			for _, tab := range productTablets {
				require.True(t, waitForTabletThrottlingStatus(t, tab, sourceThrottlerAppName, throttlerStatusThrottled))
			}
			for _, tab := range customerTablets {
				waitForRowCountInTablet(t, tab, keyspace, workflow, 5)
			}

			// Leave only the vstreamer rule, which the next step lifts. The cleanups above repeat these removals,
			// which is harmless; here they come before the checks that the exemption is gone.
			err = throttler.UnthrottleKeyspaceApp(vc.VtctldClient, defaultSourceKs, throttlerapp.RowStreamerName)
			require.NoError(t, err)
			err = throttler.UnthrottleKeyspaceApp(vc.VtctldClient, defaultSourceKs, throttlerapp.VTGateVStreamName)
			require.NoError(t, err)
			for _, tab := range productTablets {
				require.True(t, waitForTabletThrottlingStatus(t, tab, throttlerapp.RowStreamerName, throttlerStatusNotThrottled))
				require.True(t, waitForTabletThrottlingStatus(t, tab, vtgateVStreamer, throttlerStatusThrottled))
			}
		})
		t.Run("unthrottle-app-product", func(t *testing.T) {
			// Unthrottle the vstreamer component, and expect the rows to show up.
			err := throttler.UnthrottleKeyspaceApp(vc.VtctldClient, defaultSourceKs, sourceThrottlerAppName)
			require.NoError(t, err)
			for _, tab := range productTablets {
				// Give time for unthrottling to take effect and for targets to fetch data.
				if !waitForTabletThrottlingStatus(t, tab, sourceThrottlerAppName, throttlerStatusNotThrottled) {
					status, err := throttler.GetThrottlerStatus(vc.VtctldClient, &cluster.Vttablet{Alias: tab.Name})
					require.NoError(t, err)
					assert.NotContains(t, status.ThrottledApps, sourceThrottlerAppName.String())
					t.Logf("Throttler status: %v", status)
				}
			}
			for _, tab := range customerTablets {
				waitForRowCountInTablet(t, tab, keyspace, workflow, 8)
			}
		})

		t.Run("throttle-app-customer", func(t *testing.T) {
			// Now, throttle vreplication on the target side (vplayer), and insert some
			// more rows.
			err := throttler.ThrottleKeyspaceApp(vc.VtctldClient, keyspace, targetThrottlerAppName)
			require.NoError(t, err)
			for _, tab := range customerTablets {
				status, err := throttler.GetThrottlerStatus(vc.VtctldClient, &cluster.Vttablet{Alias: tab.Name})
				require.NoError(t, err)
				assert.Contains(t, status.ThrottledApps, targetThrottlerAppName.String())
				// Wait for throttling to take effect (caching will expire by this time):
				if !waitForTabletThrottlingStatus(t, tab, targetThrottlerAppName, throttlerStatusThrottled) {
					t.Logf("Throttler status: %v", status)
				}
			}
			for _, tab := range productTablets {
				// Give time for unthrottling to take effect and for targets to fetch data.
				status, err := throttler.GetThrottlerStatus(vc.VtctldClient, &cluster.Vttablet{Alias: tab.Name})
				require.NoError(t, err)
				if !waitForTabletThrottlingStatus(t, tab, sourceThrottlerAppName, throttlerStatusNotThrottled) {
					t.Logf("Throttler status: %v", status)
				}
			}
			// Wait for any cached check values to be cleared and the new
			// status value to be in effect everywhere before returning.
			time.Sleep(500 * time.Millisecond)

			insertMoreProductsForTargetThrottler(t)
			// To be fair to the test, we give the target time to apply the new changes.
			// We expect it to NOT get them in the first place, we expect the additional
			// rows to **not appear** in the materialized view.
			for _, tab := range customerTablets {
				waitForRowCountInTablet(t, tab, keyspace, workflow, 8)
				// Confirm that we updated the stats on the target tablets as expected.
				confirmVReplicationThrottling(t, tab, defaultSourceKs, workflow, targetThrottlerAppName)
			}
		})
		t.Run("unthrottle-app-customer", func(t *testing.T) {
			// unthrottle on target tablets, and expect the rows to show up
			err := throttler.UnthrottleKeyspaceApp(vc.VtctldClient, keyspace, targetThrottlerAppName)
			require.NoError(t, err)
			// give time for unthrottling to take effect and for target to fetch data
			for _, tab := range customerTablets {
				if !waitForTabletThrottlingStatus(t, tab, targetThrottlerAppName, throttlerStatusNotThrottled) {
					status, err := throttler.GetThrottlerStatus(vc.VtctldClient, &cluster.Vttablet{Alias: tab.Name})
					require.NoError(t, err)
					assert.NotContains(t, status.ThrottledApps, targetThrottlerAppName.String())
					t.Logf("Throttler status: %v", status)
				}
				waitForRowCountInTablet(t, tab, keyspace, workflow, 11)
			}
		})
	})
}

func materializeRollup(t *testing.T) {
	t.Run("materializeRollup", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		workflow := "rollup"
		applyVSchema(t, materializeSalesVSchema, defaultSourceKs)
		defaultCell := vc.Cells[vc.CellNames[0]]
		productTab := vc.Cells[defaultCell.Name].Keyspaces[defaultSourceKs].Shards["0"].Tablets["zone1-100"].Vttablet
		materialize(t, materializeRollupSpec)
		catchup(t, productTab, workflow, "Materialize")
		waitForRowCount(t, vtgateConn, defaultSourceKs, "rollup", 1)
		waitForQueryResult(t, vtgateConn, defaultSourceKs+":0", "select rollupname, kount from rollup",
			`[[VARCHAR("total") INT32(2)]]`)
	})
}

func materializeSales(t *testing.T) {
	t.Run("materializeSales", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		applyVSchema(t, materializeSalesVSchema, defaultSourceKs)
		materialize(t, materializeSalesSpec)
		defaultCell := vc.Cells[vc.CellNames[0]]
		productTab := vc.Cells[defaultCell.Name].Keyspaces[defaultSourceKs].Shards["0"].Tablets["zone1-100"].Vttablet
		catchup(t, productTab, "sales", "Materialize")
		waitForRowCount(t, vtgateConn, defaultSourceKs, "sales", 2)
		waitForQueryResult(t, vtgateConn, defaultSourceKs+":0", "select kount, amount from sales",
			`[[INT32(1) INT32(10)] [INT32(2) INT32(35)]]`)
	})
}

func materializeMerchantSales(t *testing.T) {
	t.Run("materializeMerchantSales", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		workflow := "msales"
		materialize(t, materializeMerchantSalesSpec)
		defaultCell := vc.Cells[vc.CellNames[0]]
		merchantTablets := vc.getVttabletsInKeyspace(t, defaultCell, merchantKeyspace, "primary")
		for _, tab := range merchantTablets {
			catchup(t, tab, workflow, "Materialize")
		}
		waitForRowCountInTablet(t, merchantTablets["zone1-400"], merchantKeyspace, "msales", 1)
		waitForRowCountInTablet(t, merchantTablets["zone1-500"], merchantKeyspace, "msales", 1)
		waitForRowCount(t, vtgateConn, merchantKeyspace, "msales", 2)
	})
}

func materializeMerchantOrders(t *testing.T) {
	t.Run("materializeMerchantOrders", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		workflow := "morders"
		keyspace := merchantKeyspace
		applyVSchema(t, merchantOrdersVSchema, keyspace)
		materialize(t, materializeMerchantOrdersSpec)
		defaultCell := vc.Cells[vc.CellNames[0]]
		merchantTablets := vc.getVttabletsInKeyspace(t, defaultCell, merchantKeyspace, "primary")
		for _, tab := range merchantTablets {
			catchup(t, tab, workflow, "Materialize")
		}
		waitForRowCountInTablet(t, merchantTablets["zone1-400"], merchantKeyspace, "morders", 2)
		waitForRowCountInTablet(t, merchantTablets["zone1-500"], merchantKeyspace, "morders", 1)
		waitForRowCount(t, vtgateConn, merchantKeyspace, "morders", 3)
	})
}

func checkVtgateHealth(t *testing.T, cell *Cell) {
	for _, vtgate := range cell.Vtgates {
		vtgateHealthURL := strings.ReplaceAll(vtgate.VerifyURL, "vars", "health")
		assert.True(t, checkHealth(t, vtgateHealthURL), "Vtgate not healthy: ", vtgateHealthURL)
	}
}

func checkTabletHealth(t *testing.T, tablet *Tablet) {
	vttabletHealthURL := strings.ReplaceAll(tablet.Vttablet.VerifyURL, "debug/vars", "healthz")
	assert.True(t, checkHealth(t, vttabletHealthURL), "Vttablet not healthy: ", vttabletHealthURL)
}

func iterateTablets(t *testing.T, cluster *VitessCluster, f func(t *testing.T, tablet *Tablet)) {
	for _, cell := range cluster.Cells {
		for _, ks := range cell.Keyspaces {
			for _, shard := range ks.Shards {
				for _, tablet := range shard.Tablets {
					f(t, tablet)
				}
			}
		}
	}
}

func iterateCells(t *testing.T, cluster *VitessCluster, f func(t *testing.T, cell *Cell)) {
	for _, cell := range cluster.Cells {
		f(t, cell)
	}
}

func verifyClusterHealth(t *testing.T, cluster *VitessCluster) {
	iterateCells(t, cluster, checkVtgateHealth)
	iterateTablets(t, cluster, checkTabletHealth)
}

const acceptableLagSeconds = 5

func waitForLowLag(t *testing.T, keyspace, workflow string) {
	if BypassLagCheck {
		return
	}
	var lagSeconds int64
	waitDuration := 500 * time.Millisecond
	duration := maxWait
	for duration > 0 {
		output, err := vc.VtctldClient.ExecuteCommandWithOutput("Workflow", "--keyspace", "show", "--workflow", workflow)
		require.NoError(t, err)
		lagSeconds, err = jsonparser.GetInt([]byte(output), "MaxVReplicationTransactionLag")

		require.NoError(t, err)
		if lagSeconds <= acceptableLagSeconds {
			log.Info(fmt.Sprintf("waitForLowLag acceptable for workflow %s, keyspace %s, current lag is %d", workflow, keyspace, lagSeconds))
			break
		} else {
			log.Info(fmt.Sprintf("waitForLowLag too high for workflow %s, keyspace %s, current lag is %d", workflow, keyspace, lagSeconds))
		}
		time.Sleep(waitDuration)
		duration -= waitDuration
	}

	if duration <= 0 {
		require.Failf(t, "waitForLowLag timed out", "waitForLowLag timed out for workflow %s, keyspace %s, current lag is %d", workflow, keyspace, lagSeconds)
	}
}

func catchup(t *testing.T, vttablet *cluster.VttabletProcess, workflow, info string) {
	vttablet.WaitForVReplicationToCatchup(t, workflow, "vt_"+vttablet.Keyspace, sidecarDBName, maxWait)
}

func moveTablesAction(t *testing.T, action, cell, workflow, sourceKs, targetKs, tables string, extraFlags ...string) {
	var err error
	args := []string{"MoveTables", "--workflow=" + workflow, "--target-keyspace=" + targetKs, action}
	switch strings.ToLower(action) {
	case strings.ToLower(workflowActionCreate):
		extraFlags = append(extraFlags, "--source-keyspace="+sourceKs, "--tables="+tables, "--cells="+cell, "--tablet-types=primary,replica,rdonly")
	case strings.ToLower(workflowActionSwitchTraffic):
		extraFlags = append(extraFlags, "--initialize-target-sequences")
	case strings.ToLower(workflowActionComplete):
		// Confirm that the timeseries stats have been maintained throughout the workflow.
		cells := strings.Split(cell, ",")
		targetTablets := make(map[string]*cluster.VttabletProcess)
		for _, cell := range cells {
			cellTargetTablets := vc.getVttabletsInKeyspace(t, vc.Cells[cell], targetKs, topodatapb.TabletType_PRIMARY.String())
			maps.Copy(targetTablets, cellTargetTablets)
		}
		for _, targetTablet := range targetTablets {
			if targetTablet.ServingStatus != vtadminpb.Tablet_SERVING.String() {
				continue
			}
			lag, err := getDebugVar(t, targetTablet.Port, []string{"VReplicationLag"})
			require.NoError(t, err)
			require.NotEqual(t, "{}", lag)
			qps, err := getDebugVar(t, targetTablet.Port, []string{"VReplicationQPS"})
			require.NoError(t, err)
			require.NotEqual(t, "{}", qps)
		}
	}
	args = append(args, extraFlags...)
	output, err := vc.VtctldClient.ExecuteCommandWithOutput(args...)
	if output != "" {
		fmt.Printf("Output of vtctldclient MoveTables %s for %s workflow:\n++++++\n%s\n--------\n",
			action, workflow, output)
	}
	if err != nil {
		require.Failf(t, "MoveTables command failed", "MoveTables %s command failed with %+v\n", action, err)
	}
}

func moveTablesActionWithTabletTypes(t *testing.T, action, cell, workflow, sourceKs, targetKs, tables string, tabletTypes string, ignoreErrors bool) {
	if err := vc.VtctldClient.ExecuteCommand("MoveTables", "--workflow="+workflow, "--target-keyspace="+targetKs, action,
		"--source-keyspace="+sourceKs, "--tables="+tables, "--cells="+cell, "--tablet-types="+tabletTypes); err != nil {
		require.True(t, ignoreErrors, "MoveTables %s command failed with %+v\n", action, err)
	}
}

// reshardAction is a helper function to run the reshard command and
// action using vtctldclient.
func reshardAction(t *testing.T, action, workflow, keyspaceName, sourceShards, targetShards, cell, tabletTypes string, extraFlags ...string) {
	var err error
	args := []string{"Reshard", "--workflow=" + workflow, "--target-keyspace=" + keyspaceName, action}

	switch strings.ToLower(action) {
	case strings.ToLower(workflowActionCreate):
		if tabletTypes == "" {
			tabletTypes = "replica,rdonly,primary"
		}
		args = append(args, "--source-shards="+sourceShards, "--target-shards="+targetShards)
	}
	if cell != "" {
		args = append(args, "--cells="+cell)
	}
	if tabletTypes != "" {
		args = append(args, "--tablet-types="+tabletTypes)
	}
	args = append(args, extraFlags...)
	output, err := vc.VtctldClient.ExecuteCommandWithOutput(args...)
	if output != "" {
		log.Info(fmt.Sprintf("Output of vtctldclient Reshard %s for %s workflow:\n++++++\n%s\n--------\n", action, workflow, output))
	}
	if err != nil {
		require.Failf(t, "Reshard command failed", "Reshard %s command failed with %+v\nOutput: %s", action, err, output)
	}
}

func applyVSchema(t *testing.T, vschema, keyspace string) {
	err := vc.VtctldClient.ExecuteCommand("ApplyVSchema", "--vschema", vschema, keyspace)
	require.NoError(t, err)
}

func switchReadsDryRun(t *testing.T, workflowType, cells, ksWorkflow string, dryRunResults []string) {
	if workflowType != binlogdatapb.VReplicationWorkflowType_name[int32(binlogdatapb.VReplicationWorkflowType_MoveTables)] &&
		workflowType != binlogdatapb.VReplicationWorkflowType_name[int32(binlogdatapb.VReplicationWorkflowType_Reshard)] {
		require.FailNowf(t, "Invalid workflow type for SwitchTraffic, must be MoveTables or Reshard",
			"workflow type specified: %s", workflowType)
	}
	ensureCanSwitch(t, workflowType, cells, ksWorkflow)
	ks, wf, ok := strings.Cut(ksWorkflow, ".")
	require.True(t, ok)
	output, err := vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", wf, "--target-keyspace", ks, "SwitchTraffic",
		"--cells="+cells, "--tablet-types=rdonly,replica", "--dry-run")
	require.NoError(t, err, "Switching Reads DryRun Error: %s: %s", err, output)
	if dryRunResults != nil {
		validateDryRunResults(t, output, dryRunResults)
	}
}

func ensureCanSwitch(t *testing.T, workflowType, cells, ksWorkflow string) {
	ks, wf, ok := strings.Cut(ksWorkflow, ".")
	require.True(t, ok)
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		_, err := vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", wf, "--target-keyspace", ks, "SwitchTraffic",
			"--cells="+cells, "--dry-run")
		if err == nil {
			return
		}
		select {
		case <-timer.C:
			require.Failf(t, "ensureCanSwitch timeout", "Did not become ready to switch traffic for %s before the timeout of %s", ksWorkflow, defaultTimeout)
		default:
			time.Sleep(defaultTick)
		}
	}
}

func switchReads(t *testing.T, workflowType, cells, ksWorkflow string, reverse bool) {
	if workflowType != binlogdatapb.VReplicationWorkflowType_MoveTables.String() &&
		workflowType != binlogdatapb.VReplicationWorkflowType_Reshard.String() {
		require.FailNowf(t, "Invalid workflow type for SwitchTraffic, must be MoveTables or Reshard",
			"workflow type specified: %s", workflowType)
	}
	var output string
	var err error
	command := "SwitchTraffic"
	if reverse {
		command = "ReverseTraffic"
	}
	ensureCanSwitch(t, workflowType, cells, ksWorkflow)
	ks, wf, ok := strings.Cut(ksWorkflow, ".")
	require.True(t, ok)
	output, err = vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", wf, "--target-keyspace", ks, command,
		"--cells="+cells, "--tablet-types=rdonly")
	require.NoError(t, err, "%s Error: %s: %s", command, err, output)
	output, err = vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", wf, "--target-keyspace", ks, command,
		"--cells="+cells, "--tablet-types=replica")
	require.NoError(t, err, "%s Error: %s: %s", command, err, output)
}

func switchWrites(t *testing.T, workflowType, ksWorkflow string, reverse bool) {
	if workflowType != binlogdatapb.VReplicationWorkflowType_MoveTables.String() &&
		workflowType != binlogdatapb.VReplicationWorkflowType_Reshard.String() {
		require.FailNowf(t, "Invalid workflow type for SwitchTraffic, must be MoveTables or Reshard",
			"workflow type specified: %s", workflowType)
	}
	command := "SwitchTraffic"
	if reverse {
		command = "ReverseTraffic"
	}
	const SwitchWritesTimeout = "91s" // max: 3 tablet picker 30s waits + 1
	ensureCanSwitch(t, workflowType, "", ksWorkflow)
	defaultTargetKs, workflow, found := strings.Cut(ksWorkflow, ".")
	require.True(t, found)
	if workflowType == binlogdatapb.VReplicationWorkflowType_MoveTables.String() {
		moveTablesAction(t, command, defaultCellName, workflow, defaultSourceKs, defaultTargetKs, "", "--timeout="+SwitchWritesTimeout, "--tablet-types=primary")
		return
	}
	output, err := vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--tablet-types=primary", "--workflow", workflow,
		"--target-keyspace", defaultTargetKs, command, "--timeout="+SwitchWritesTimeout, "--initialize-target-sequences")
	if output != "" {
		fmt.Printf("Output of switching writes with vtctldclient for %s:\n++++++\n%s\n--------\n", ksWorkflow, output)
	}
	// printSwitchWritesExtraDebug is useful when debugging failures in Switch writes due to corner cases/races
	_ = printSwitchWritesExtraDebug
	require.NoError(t, err, "Switch writes Error: %s: %s", err, output)
}

func switchWritesDryRun(t *testing.T, workflowType, ksWorkflow string, dryRunResults []string) {
	if workflowType != binlogdatapb.VReplicationWorkflowType_name[int32(binlogdatapb.VReplicationWorkflowType_MoveTables)] &&
		workflowType != binlogdatapb.VReplicationWorkflowType_name[int32(binlogdatapb.VReplicationWorkflowType_Reshard)] {
		require.FailNowf(t, "Invalid workflow type for SwitchTraffic, must be MoveTables or Reshard",
			"workflow type specified: %s", workflowType)
	}
	ks, wf, ok := strings.Cut(ksWorkflow, ".")
	require.True(t, ok)
	output, err := vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", wf, "--target-keyspace", ks,
		"SwitchTraffic", "--tablet-types=primary", "--dry-run")
	require.NoError(t, err, "Switch writes DryRun Error: %s: %s", err, output)
	validateDryRunResults(t, output, dryRunResults)
}

// testSwitchTrafficPermissionsChecks confirms that for the SwitchTraffic command, the
// necessary permissions are checked properly on the source keyspace's primary tablets.
// This ensures that we can create and manage the reverse vreplication workflow.
func testSwitchTrafficPermissionChecks(t *testing.T, workflowType, sourceKeyspace string, sourceShards []string, targetKeyspace, workflow string) {
	applyPrivileges := func(query string) {
		for _, shard := range sourceShards {
			primary := vc.getPrimaryTablet(t, sourceKeyspace, shard)
			log.Info(fmt.Sprintf("Running permission query on %s: %s", primary.Name, query))
			_, err := primary.QueryTablet(query, primary.Keyspace, false)
			require.NoError(t, err)
		}
	}
	runDryRunCmd := func(expectErr bool) {
		_, err := vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", workflow, "--target-keyspace", targetKeyspace,
			"SwitchTraffic", "--tablet-types=primary", "--dry-run")
		require.True(t, ((err != nil) == expectErr), "expected error: %t, got: %v", expectErr, err)
	}

	defer func() {
		// Put the default global privs back in place.
		applyPrivileges("grant select,insert,update,delete on *.* to vt_filtered@localhost")
	}()

	t.Run("test switch traffic permission checks", func(t *testing.T) {
		t.Run("test without global privileges", func(t *testing.T) {
			applyPrivileges("revoke select,insert,update,delete on *.* from vt_filtered@localhost")
			runDryRunCmd(true)
		})

		t.Run("test with db level privileges", func(t *testing.T) {
			applyPrivileges(fmt.Sprintf("grant select,insert,update,delete on %s.* to vt_filtered@localhost",
				sidecarDBIdentifier))
			runDryRunCmd(false)
		})
		t.Run("test without global or db level privileges", func(t *testing.T) {
			applyPrivileges(fmt.Sprintf("revoke select,insert,update,delete on %s.* from vt_filtered@localhost",
				sidecarDBIdentifier))
			runDryRunCmd(true)
		})

		partialSidecarDBName := sidecarDBName[:len(sidecarDBName)-2] + "%"
		partialSidecarDBIdentifier := sqlparser.String(sqlparser.NewIdentifierCS(partialSidecarDBName))
		t.Run("test with db level privileges to partial sidecardb name", func(t *testing.T) {
			applyPrivileges(fmt.Sprintf("grant select,insert,update,delete on %s.* to vt_filtered@localhost",
				partialSidecarDBIdentifier))
			runDryRunCmd(false)
		})
		t.Run("test after revoking partial sidecardb privs", func(t *testing.T) {
			applyPrivileges(fmt.Sprintf("revoke select,insert,update,delete on %s.* from vt_filtered@localhost",
				partialSidecarDBIdentifier))
			runDryRunCmd(true)
		})

		t.Run("test with table level privileges", func(t *testing.T) {
			applyPrivileges(fmt.Sprintf("grant select,insert,update,delete on %s.vreplication to vt_filtered@localhost",
				sidecarDBIdentifier))
			runDryRunCmd(false)
		})

		t.Run("test without global, db, or table level privileges", func(t *testing.T) {
			applyPrivileges(fmt.Sprintf("revoke select,insert,update,delete on %s.vreplication from vt_filtered@localhost",
				sidecarDBIdentifier))
			runDryRunCmd(true)
		})
	})
}

// testSwitchWritesErrorHandling confirms that switching writes works as expected
// in the face of vreplication lag (canSwitch() precheck) and when canceling the
// switch due to replication failing to catch up in time.
// The workflow MUST be migrating the customer table from the source to the
// target keyspace AND the workflow must currently have reads switched but not
// writes.
func testSwitchWritesErrorHandling(t *testing.T, sourceTablets, targetTablets []*cluster.VttabletProcess, workflow, workflowType string) {
	t.Run("validate switch writes error handling", func(t *testing.T) {
		vtgateConn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
		defer vtgateConn.Close()
		require.NotEmpty(t, sourceTablets, "no source tablets provided")
		require.NotEmpty(t, targetTablets, "no target tablets provided")
		sourceKs := sourceTablets[0].Keyspace
		targetKs := targetTablets[0].Keyspace
		ksWorkflow := fmt.Sprintf("%s.%s", targetKs, workflow)
		var err error
		sourceConns := make([]*mysql.Conn, len(sourceTablets))
		for i, tablet := range sourceTablets {
			sourceConns[i], err = tablet.TabletConn(tablet.Keyspace, true)
			require.NoError(t, err)
			defer sourceConns[i].Close()
		}
		targetConns := make([]*mysql.Conn, len(targetTablets))
		for i, tablet := range targetTablets {
			targetConns[i], err = tablet.TabletConn(tablet.Keyspace, true)
			require.NoError(t, err)
			defer targetConns[i].Close()
		}
		startingTestRowID := 10000000
		numTestRows := 100
		addTestRows := func() {
			for i := range numTestRows {
				_, err = execVtgateQuery(vtgateConn, sourceTablets[0].Keyspace, fmt.Sprintf("insert into customer (cid, name) values (%d, 'laggingCustomer')",
					startingTestRowID+i))
				require.NoError(t, err)
			}
		}
		deleteTestRows := func() {
			_, err = execVtgateQuery(vtgateConn, sourceTablets[0].Keyspace, fmt.Sprintf("delete from customer where cid >= %d", startingTestRowID))
			require.NoError(t, err)
		}
		addIndex := func() {
			for _, targetConn := range targetConns {
				execQuery(t, targetConn, "set session sql_mode=''")
				execQuery(t, targetConn, "alter table customer add unique index name_idx (name)")
			}
		}
		dropIndex := func() {
			for _, targetConn := range targetConns {
				execQuery(t, targetConn, "alter table customer drop index name_idx")
			}
		}
		lockTargetTable := func() {
			for _, targetConn := range targetConns {
				execQuery(t, targetConn, "lock table customer read")
			}
		}
		unlockTargetTable := func() {
			for _, targetConn := range targetConns {
				execQuery(t, targetConn, "unlock tables")
			}
		}
		cleanupTestData := func() {
			dropIndex()
			deleteTestRows()
		}
		restartWorkflow := func() {
			err = vc.VtctldClient.ExecuteCommand("workflow", "--keyspace", targetKs, "start", "--workflow", workflow)
			require.NoError(t, err, "failed to start workflow: %v", err)
		}
		waitForTargetToCatchup := func() {
			require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))
			waitForNoWorkflowLag(t, vc, targetKs, workflow)
		}

		// First let's test that the prechecks work as expected. We ALTER
		// the table on the target shards to add a unique index on the name
		// field.
		addIndex()
		// Then we replicate some test rows across the target shards by
		// inserting them in the source keyspace.
		addTestRows()
		// Now the workflow should go into the error state and the lag should
		// start to climb. So we sleep for twice the max lag duration that we
		// will set for the SwitchTraffic call.
		lagDuration := 3 * time.Second
		time.Sleep(lagDuration * 3)
		out, err := vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", workflow, "--target-keyspace", targetKs,
			"SwitchTraffic", "--tablet-types=primary", "--timeout=30s", "--max-replication-lag-allowed", lagDuration.String())
		// It should fail in the canSwitch() precheck.
		require.Error(t, err)
		require.Regexp(t, fmt.Sprintf(".*cannot switch traffic for workflow %s at this time: replication lag [0-9]+s is higher than allowed lag %s.*",
			workflow, lagDuration.String()), out)
		require.NotContains(t, out, "cancel migration failed")
		// Confirm that queries still work fine.
		_, err = execVtgateQuery(vtgateConn, sourceKs, "select * from customer limit 1")
		require.NoError(t, err)
		cleanupTestData()
		// We have to restart the workflow again as the duplicate key error
		// is a permanent/terminal one.
		restartWorkflow()
		waitForTargetToCatchup()

		// Now let's test that the cancel works by setting the command timeout
		// to a fraction (6s) of the default max repl lag duration (30s). First
		// we lock the customer table on the target tablets so that we cannot
		// apply the INSERTs and catch up.
		lockTargetTable()
		addTestRows()
		timeout := lagDuration * 2 // 6s
		// Use the default max-replication-lag-allowed value of 30s.
		// We run the command in a goroutine so that we can unblock things
		// after the timeout is reached -- as the vplayer query is blocking
		// on the table lock in the MySQL layer.
		wg := sync.WaitGroup{}
		wg.Go(func() {
			out, err = vc.VtctldClient.ExecuteCommandWithOutput(workflowType, "--workflow", workflow, "--target-keyspace", targetKs,
				"SwitchTraffic", "--tablet-types=primary", "--timeout", timeout.String())
		})
		time.Sleep(timeout)
		// Now we can unblock things and let it continue.
		unlockTargetTable()
		wg.Wait()
		// It should fail due to the command context timeout and we should
		// successfully cancel.
		require.Error(t, err)
		require.Contains(t, out, "failed to sync up replication between the source and target")
		require.NotContains(t, out, "cancel migration failed")
		// Confirm that queries still work fine.
		_, err = execVtgateQuery(vtgateConn, sourceKs, "select * from customer limit 1")
		require.NoError(t, err)
		deleteTestRows()
		waitForTargetToCatchup()
	})
}

// restartWorkflow confirms that a workflow can be successfully
// stopped and started.
func restartWorkflow(t *testing.T, ksWorkflow string) {
	keyspace, workflow, found := strings.Cut(ksWorkflow, ".")
	require.True(t, found, "unexpected ksWorkflow value: %s", ksWorkflow)
	err := vc.VtctldClient.ExecuteCommand("workflow", "--keyspace", keyspace, "stop", "--workflow", workflow)
	require.NoError(t, err, "failed to stop workflow: %v", err)
	require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Stopped.String()))
	err = vc.VtctldClient.ExecuteCommand("workflow", "--keyspace", keyspace, "start", "--workflow", workflow)
	require.NoError(t, err, "failed to start workflow: %v", err)
	require.NoError(t, waitForWorkflowState(vc, ksWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))
}

func printSwitchWritesExtraDebug(t *testing.T, ksWorkflow, msg string) {
	// Temporary code: print lots of info for debugging occasional flaky failures in customer reshard in CI for multicell test
	debug := true
	if debug {
		log.Info(fmt.Sprintf("------------------- START Extra debug info %s Switch writes %s", msg, ksWorkflow))
		ksShards := []string{defaultSourceKs + "/0", defaultTargetKs + "/-80", defaultTargetKs + "/80-"}
		printShardPositions(vc, ksShards)
		defaultCell := vc.Cells[vc.CellNames[0]]
		custKs := vc.Cells[defaultCell.Name].Keyspaces[defaultTargetKs]
		customerTab1 := custKs.Shards["-80"].Tablets["zone1-200"].Vttablet
		customerTab2 := custKs.Shards["80-"].Tablets["zone1-300"].Vttablet
		productKs := vc.Cells[defaultCell.Name].Keyspaces[defaultSourceKs]
		productTab := productKs.Shards["0"].Tablets["zone1-100"].Vttablet
		tabs := []*cluster.VttabletProcess{productTab, customerTab1, customerTab2}
		queries := []string{
			sqlparser.BuildParsedQuery("select  id, workflow, pos, stop_pos, cell, tablet_types, time_updated, transaction_timestamp, state, message from %s.vreplication", sidecarDBIdentifier).Query,
			sqlparser.BuildParsedQuery("select * from %s.copy_state", sidecarDBIdentifier).Query,
			sqlparser.BuildParsedQuery("select * from %s.resharding_journal", sidecarDBIdentifier).Query,
		}
		for _, tab := range tabs {
			for _, query := range queries {
				qr, err := tab.QueryTablet(query, "", false)
				require.NoError(t, err)
				log.Info(fmt.Sprintf("\nTablet:%s.%s.%s.%d\nQuery: %s\n%+v\n", tab.Cell, tab.Keyspace, tab.Shard, tab.TabletUID, query, qr.Rows))
			}
		}
		log.Info(fmt.Sprintf("------------------- END Extra debug info %s SwitchWrites %s", msg, ksWorkflow))
	}
}

// generateInnoDBRowHistory generates at least maxSourceTrxHistory rollback segment entries.
// This allows us to confirm two behaviors:
//  1. MoveTables blocks on starting its first copy phase until we rollback
//  2. All other workflows continue to work w/o issue with this MVCC history in place (not used yet)
//
// Returns a db connection used for the transaction which you can use for follow-up
// work, such as rolling it back directly or using the releaseInnoDBRowHistory call.
func generateInnoDBRowHistory(t *testing.T, defaultSourceKs string, neededTrxHistory int64) *mysql.Conn {
	dbConn1 := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
	dbConn2 := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
	execQuery(t, dbConn1, fmt.Sprintf("use `%s`", defaultSourceKs))
	execQuery(t, dbConn2, fmt.Sprintf("use `%s`", defaultSourceKs))
	offset := int64(1000)
	limit := int64(neededTrxHistory * 100)
	insertStmt := strings.Builder{}
	for i := offset; i <= offset+limit; i++ {
		if i == offset {
			fmt.Fprintf(&insertStmt, "insert into product (pid, description) values (%d, 'test')", i)
		} else {
			fmt.Fprintf(&insertStmt, ", (%d, 'test')", i)
		}
	}
	execQuery(t, dbConn2, "start transaction")
	execQuery(t, dbConn2, "select count(*) from product")
	execQuery(t, dbConn1, insertStmt.String())
	execQuery(t, dbConn2, "rollback")
	execQuery(t, dbConn2, "start transaction")
	execQuery(t, dbConn2, "select count(*) from product")
	execQuery(t, dbConn1, fmt.Sprintf("delete from product where pid >= %d and pid <= %d", offset, offset+limit))
	return dbConn2
}

// waitForInnoDBRowHistory waits for the history list length to be greater than the
// expected length.
func waitForInnoDBHistoryLength(t *testing.T, tablet *cluster.VttabletProcess, expectedLength int64) {
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	historyLen := int64(0)
	for {
		res, err := tablet.QueryTablet(historyLenQuery, tablet.Keyspace, false)
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Len(t, res.Rows, 1)
		historyLen, err = res.Rows[0][0].ToInt64()
		require.NoError(t, err)
		if historyLen >= expectedLength {
			return
		}
		select {
		case <-timer.C:
			require.FailNowf(t, "Did not reach the minimum expected InnoDB history length of", "%d before the timeout of %s; last seen value: %d", expectedLength, defaultTimeout, historyLen)
		default:
			time.Sleep(defaultTick)
		}
	}
}

func releaseInnoDBRowHistory(t *testing.T, dbConn *mysql.Conn) {
	execQuery(t, dbConn, "rollback")
}

// confirmVReplicationThrottling confirms that the throttling related metrics reflect that
// the workflow is being throttled as expected, via the expected app name, and that this
// is impacting the lag as expected.
// The tablet passed should be a target tablet for the given workflow while the keyspace
// name provided should be the source keyspace as the target tablet stats note the stream's
// source keyspace and shard.
func confirmVReplicationThrottling(t *testing.T, tab *cluster.VttabletProcess, keyspace, workflow string, appname throttlerapp.Name) {
	const (
		sleepTime = 5 * time.Second
		zv        = int64(0)
	)
	time.Sleep(sleepTime) // To be sure that we accrue some lag

	jsVal, err := getDebugVar(t, tab.Port, []string{"VReplicationThrottledCounts"})
	require.NoError(t, err)
	require.NotEqual(t, "{}", jsVal)
	// The JSON value looks like this: {"cproduct.MoveTables.4.tablet.vstreamer": 2, "cproduct.MoveTables.4.tablet.vplayer": 4}
	throttledCount := gjson.Get(jsVal, fmt.Sprintf(`%s\.*\.*\.tablet\.%s`, workflow, appname)).Int()
	require.Greater(t, throttledCount, zv, "JSON value: %s", jsVal)

	val, err := getDebugVar(t, tab.Port, []string{"VReplicationThrottledCountTotal"})
	require.NoError(t, err)
	require.NotEmpty(t, val)
	throttledCountTotal, err := strconv.ParseInt(val, 10, 64)
	require.NoError(t, err)
	require.GreaterOrEqual(t, throttledCountTotal, throttledCount, "Value: %s", val)

	// We do not calculate replication lag for the vcopier as it's not replicating
	// events.
	if appname != throttlerapp.VCopierName {
		jsVal, err = getDebugVar(t, tab.Port, []string{"VReplicationLagSeconds"})
		require.NoError(t, err)
		require.NotEqual(t, "{}", jsVal)
		// The JSON value looks like this: {"product.0.cproduct.MoveTables.4": 6}
		vreplLagSeconds := gjson.Get(jsVal, fmt.Sprintf(`%s\.*\.%s\.*\.*`, keyspace, workflow)).Int()
		require.NoError(t, err)
		// Take off 1 second to deal with timing issues in the test.
		minLagSecs := int64(int64(sleepTime.Seconds()) - 1)
		require.GreaterOrEqual(t, vreplLagSeconds, minLagSecs, "JSON value: %s", jsVal)

		val, err = getDebugVar(t, tab.Port, []string{"VReplicationLagSecondsMax"})
		require.NoError(t, err)
		require.NotEmpty(t, val)
		vreplLagSecondsMax, err := strconv.ParseInt(val, 10, 64)
		require.NoError(t, err)
		require.GreaterOrEqual(t, vreplLagSecondsMax, vreplLagSeconds, "Value: %s", val)
	}
}
