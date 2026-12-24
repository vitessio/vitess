/*
Copyright 2022 The Vitess Authors.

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
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/exp/maps"

	"github.com/buger/jsonparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"vitess.io/vitess/go/json2"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/throttler"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

const (
	defaultTick          = 1 * time.Second
	defaultTimeout       = 60 * time.Second
	workflowStateTimeout = 90 * time.Second
)

func setSidecarDBName(dbName string) {
	sidecarDBName = dbName
	sidecarDBIdentifier = sqlparser.String(sqlparser.NewIdentifierCS(sidecarDBName))
}

func execMultipleQueries(t *testing.T, conn *mysql.Conn, database string, lines string) {
	queries := strings.SplitSeq(lines, "\n")
	for query := range queries {
		if strings.HasPrefix(query, "--") {
			continue
		}
		_, err := execVtgateQuery(conn, database, string(query))
		require.NoError(t, err)
	}
}

func execQueryWithRetry(t *testing.T, conn *mysql.Conn, query string, timeout time.Duration) *sqltypes.Result {
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	ticker := time.NewTicker(defaultTick)
	defer ticker.Stop()

	var qr *sqltypes.Result
	var err error
	for {
		qr, err = conn.ExecuteFetch(query, 1000, false)
		if err == nil {
			return qr
		}
		select {
		case <-ctx.Done():
			require.FailNow(t, fmt.Sprintf("query %q did not succeed before the timeout of %s; last seen result: %v",
				query, timeout, qr))
		case <-ticker.C:
			log.Info(fmt.Sprintf("query %q failed with error %v, retrying in %ds", query, err, defaultTick))
		}
	}
}

func execQuery(t *testing.T, conn *mysql.Conn, query string) *sqltypes.Result {
	qr, err := conn.ExecuteFetch(query, 1000, false)
	if err != nil {
		log.Error(fmt.Sprintf("Error executing query: %s: %v", query, err))
	}
	require.NoError(t, err)
	return qr
}

func getConnectionNoError(t *testing.T, hostname string, port int) *mysql.Conn {
	vtParams := mysql.ConnParams{
		Host:  hostname,
		Port:  port,
		Uname: "vt_dba",
		// Tests use these connections to run batches of statements.
		EnableMultiStatements: true,
	}
	ctx := t.Context()
	conn, err := mysql.Connect(ctx, &vtParams)
	if err != nil {
		return nil
	}
	return conn
}

func getConnection(t *testing.T, hostname string, port int) *mysql.Conn {
	vtParams := mysql.ConnParams{
		Host:             hostname,
		Port:             port,
		Uname:            "vt_dba",
		ConnectTimeoutMs: 1000,
		// Tests use these connections to run batches of statements.
		EnableMultiStatements: true,
	}
	ctx := t.Context()
	conn, err := mysql.Connect(ctx, &vtParams)
	require.NoErrorf(t, err, "error connecting to vtgate on %s:%d", hostname, port)
	return conn
}

func execVtgateQuery(conn *mysql.Conn, database, query string) (*sqltypes.Result, error) {
	if strings.TrimSpace(query) == "" {
		return nil, nil
	}
	if database != "" {
		if _, err := conn.ExecuteFetch("use `"+database+"`;", 1000, false); err != nil {
			return nil, err
		}
	}
	if _, err := conn.ExecuteFetch("begin", 1000, false); err != nil {
		return nil, err
	}
	qr, err := conn.ExecuteFetch(query, 1000, false)
	if err != nil {
		return nil, err
	}
	if _, err := conn.ExecuteFetch("commit", 1000, false); err != nil {
		return nil, err
	}
	return qr, nil
}

func checkHealth(t *testing.T, url string) bool {
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer resp.Body.Close()
	return resp.StatusCode == 200
}

func waitForQueryResult(t *testing.T, conn *mysql.Conn, database string, query string, want string) {
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		qr, err := execVtgateQuery(conn, database, query)
		require.NoError(t, err)
		require.NotNil(t, qr)
		if want == fmt.Sprintf("%v", qr.Rows) {
			return
		}
		select {
		case <-timer.C:
			require.FailNow(t, fmt.Sprintf("query %q on database %q did not return the expected result of %v before the timeout of %s; last seen result: %v",
				query, database, want, defaultTimeout, qr.Rows))
		default:
			time.Sleep(defaultTick)
		}
	}
}

// waitForTabletThrottlingStatus waits for the tablet to return the provided HTTP code for
// the provided app name in its self check.
func waitForTabletThrottlingStatus(t *testing.T, tablet *cluster.VttabletProcess, throttlerApp throttlerapp.Name, wantCode tabletmanagerdatapb.CheckThrottlerResponseCode) bool {
	_, ok := throttler.WaitForCheckThrottlerResult(t, vc.VtctldClient, &cluster.Vttablet{Alias: tablet.Name}, throttlerApp, nil, wantCode, defaultTimeout)
	return ok
}

// waitForNoWorkflowLag waits for the VReplication workflow's MaxVReplicationTransactionLag
// value to be 0.
func waitForNoWorkflowLag(t *testing.T, vc *VitessCluster, keyspace, worfklow string) {
	ksWorkflow := fmt.Sprintf("%s.%s", keyspace, worfklow)
	lag := int64(0)
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		// We don't need log records for this so pass --include-logs=false.
		output, err := vc.VtctldClient.ExecuteCommandWithOutput("workflow", "--keyspace", keyspace, "show", "--workflow", worfklow, "--include-logs=false")
		require.NoError(t, err)
		// Confirm that we got no log records back.
		require.NotEmpty(t, gjson.Get(output, "workflows.0.shard_streams.*.streams.0").String(), "workflow %q had no streams listed in the output: %s", ksWorkflow, output)
		require.Empty(t, gjson.Get(output, "workflows.0.shard_streams.*.streams.0.logs").Array(), "workflow %q returned log records when we expected none", ksWorkflow)
		lag = gjson.Get(output, "workflows.0.max_v_replication_lag").Int()
		if lag == 0 {
			return
		}
		select {
		case <-timer.C:
			require.FailNow(t, fmt.Sprintf("workflow %q did not eliminate VReplication lag before the timeout of %s; last seen MaxVReplicationTransactionLag: %d",
				ksWorkflow, defaultTimeout, lag))
		default:
			time.Sleep(defaultTick)
		}
	}
}

// verifyNoInternalTables can e.g. be used to confirm that no internal tables were
// copied from a source to a target during a MoveTables or Reshard operation.
func verifyNoInternalTables(t *testing.T, conn *mysql.Conn, keyspaceShard string) {
	qr, err := execVtgateQuery(conn, keyspaceShard, "show tables")
	require.NoError(t, err)
	require.NotNil(t, qr)
	require.NotNil(t, qr.Rows)
	for _, row := range qr.Rows {
		tableName := row[0].ToString()
		assert.False(t, schema.IsInternalOperationTableName(tableName), "found internal table %q in shard %q", tableName, keyspaceShard)
	}
}

func waitForRowCount(t *testing.T, conn *mysql.Conn, database string, table string, want int) {
	query := "select count(*) from " + table
	wantRes := fmt.Sprintf("[[INT64(%d)]]", want)
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		qr, err := execVtgateQuery(conn, database, query)
		require.NoError(t, err)
		require.NotNil(t, qr)
		if wantRes == fmt.Sprintf("%v", qr.Rows) {
			return
		}
		select {
		case <-timer.C:
			require.FailNow(t, fmt.Sprintf("table %q did not reach the expected number of rows (%d) before the timeout of %s; last seen result: %v",
				table, want, defaultTimeout, qr.Rows))
		default:
			time.Sleep(defaultTick)
		}
	}
}

func waitForRowCountInTablet(t *testing.T, vttablet *cluster.VttabletProcess, database string, table string, want int64) {
	ctx, cancel := context.WithTimeout(t.Context(), defaultTimeout)
	defer cancel()
	ticker := time.NewTicker(defaultTick)
	defer ticker.Stop()

	query := "select count(*) as c from " + table
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		qr, err := vttablet.QueryTablet(query, database, true)
		require.NoError(t, err)
		require.NotNil(t, qr)
		row := qr.Named().Row()
		require.NotNil(t, row)
		got := row.AsInt64("c", 0)
		require.LessOrEqual(t, got, want)
		if got == want {
			log.Info(fmt.Sprintf("waitForRowCountInTablet: found %d rows in table %s on tablet %s", want, table, vttablet.Name))
			return
		}
		select {
		case <-ctx.Done():
			require.FailNow(
				t, fmt.Sprintf("table %q did not reach the expected number of rows (%d) on tablet %q before the timeout of %s; last seen result: %v",
					table, want, vttablet.Name, defaultTimeout, qr.Rows),
			)
			return
		case <-ticker.C:
		}
	}
}

// waitForSequenceValue queries the provided sequence name in the
// provided database using the provided vtgate connection until
// we get a next value from it. This allows us to move forward
// with queries that rely on the sequence working as expected.
// The read next value is also returned so that the caller can
// use it if they want.
// Note: you specify the number of values that you want to reserve
// and you get back the max value reserved.
func waitForSequenceValue(t *testing.T, conn *mysql.Conn, database, sequence string, numVals int) int64 {
	escapedDB, err := sqlescape.EnsureEscaped(database)
	require.NoError(t, err)
	escapedSeq, err := sqlescape.EnsureEscaped(sequence)
	require.NoError(t, err)
	query := fmt.Sprintf("select next %d values from %s.%s", numVals, escapedDB, escapedSeq)
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		qr, err := conn.ExecuteFetch(query, 1, false)
		if err == nil && qr != nil && len(qr.Rows) == 1 { // We got a value back
			val, err := qr.Rows[0][0].ToInt64()
			require.NoError(t, err, "invalid sequence value: %v", qr.Rows[0][0])
			return val
		}
		select {
		case <-timer.C:
			require.FailNow(t, fmt.Sprintf("sequence %q did not provide a next value before the timeout of %s; last seen result: %+v, error: %v",
				sequence, defaultTimeout, qr, err))
		default:
			time.Sleep(defaultTick)
		}
	}
}

func executeOnTablet(t *testing.T, conn *mysql.Conn, tablet *cluster.VttabletProcess, ksName string, query string, matchQuery string) (int, []byte, int, []byte) {
	queryStatsURL := fmt.Sprintf("http://%s:%d/debug/query_stats", tablet.TabletHostname, tablet.Port)

	count0, body0 := getQueryCount(t, queryStatsURL, matchQuery)

	qr, err := execVtgateQuery(conn, ksName, query)
	require.NoError(t, err)
	require.NotNil(t, qr)

	count1, body1 := getQueryCount(t, queryStatsURL, matchQuery)
	return count0, body0, count1, body1
}

func assertQueryExecutesOnTablet(t *testing.T, conn *mysql.Conn, tablet *cluster.VttabletProcess, ksName string, query string, matchQuery string) {
	t.Helper()
	rr, err := vc.VtctldClient.ExecuteCommandWithOutput("GetRoutingRules")
	require.NoError(t, err)
	count0, body0, count1, body1 := executeOnTablet(t, conn, tablet, ksName, query, matchQuery)
	require.Equalf(t, count0+1, count1, "query %q did not execute on destination %s (%s-%d);\ntried to match %q\nbefore:\n%s\n\nafter:\n%s\n\nrouting rules:\n%s\n\n",
		query, ksName, tablet.Cell, tablet.TabletUID, matchQuery, body0, body1, rr)
}

func assertQueryDoesNotExecutesOnTablet(t *testing.T, conn *mysql.Conn, tablet *cluster.VttabletProcess, ksName string, query string, matchQuery string) {
	t.Helper()
	count0, body0, count1, body1 := executeOnTablet(t, conn, tablet, ksName, query, matchQuery)
	assert.Equalf(t, count0, count1, "query %q executed in target;\ntried to match %q\nbefore:\n%s\n\nafter:\n%s\n\n", query, matchQuery, body0, body1)
}

func waitForWorkflowToBeCreated(t *testing.T, vc *VitessCluster, ksWorkflow string) {
	keyspace, workflow := parseKeyspaceWorkflow(t, ksWorkflow)
	require.NoError(t, waitForCondition("workflow to be created", func() bool {
		output, err := vc.VtctldClient.ExecuteCommandWithOutput("Workflow", "--keyspace", keyspace, "show", "--workflow", workflow, "--compact", "--include-logs=false")
		return err == nil && !isEmptyWorkflowShowOutput(output)
	}, defaultTimeout))
}

// waitForWorkflowState waits for all of the given workflow's
// streams to reach the provided state. You can pass optional
// key value pairs of the form "key==value" to also wait for
// additional stream sub-state such as "message==for vdiff".
// Invalid checks are ignored.
func waitForWorkflowState(vc *VitessCluster, ksWorkflow string, wantState string, fieldEqualityChecks ...string) error {
	keyspace, workflow, ok := strings.Cut(ksWorkflow, ".")
	if !ok {
		return fmt.Errorf("invalid keyspace.workflow value: %s", ksWorkflow)
	}
	done := false
	timer := time.NewTimer(workflowStateTimeout)
	defer timer.Stop()
	log.Info(fmt.Sprintf("Waiting for workflow %q to fully reach %q state", ksWorkflow, wantState))
	for {
		output, err := vc.VtctldClient.ExecuteCommandWithOutput("Workflow", "--keyspace", keyspace, "show", "--workflow", workflow, "--compact", "--include-logs=false")
		if err != nil {
			return fmt.Errorf("failed to get workflow state for %s: %w (output: %s)", ksWorkflow, err, output)
		}
		done = true
		state := ""
		shardStreams := gjson.Get(output, "workflows.0.shard_streams")
		// We need to wait for all streams in all shard streams to have the desired state.
		shardStreams.ForEach(func(shardStreamId, shardStream gjson.Result) bool {
			streams := shardStream.Get("*")
			streams.ForEach(func(streamId, stream gjson.Result) bool {
				info := stream.Map()
				state = info["state"].String()
				if state == wantState {
					for i := range fieldEqualityChecks {
						if kvparts := strings.Split(fieldEqualityChecks[i], "=="); len(kvparts) == 2 {
							key := kvparts[0]
							val := kvparts[1]
							res := info[key].String()
							if !strings.EqualFold(res, val) {
								done = false
							}
						}
					}
					// --compact leaves empty fields out, so a missing position is an empty one: the stream is
					// Running but has not started copying or replicating yet.
					if wantState == binlogdatapb.VReplicationWorkflowState_Running.String() &&
						info["position"].String() == "" {
						done = false
					}
				} else {
					done = false
				}
				return true
			})
			return true
		})
		if done {
			log.Info(fmt.Sprintf("Workflow %q has fully reached the desired state of %q", ksWorkflow, wantState))
			return nil
		}
		select {
		case <-timer.C:
			var extraRequirements string
			if len(fieldEqualityChecks) > 0 {
				extraRequirements = fmt.Sprintf(" with the additional requirements of \"%v\"", fieldEqualityChecks)
			}
			return fmt.Errorf("workflow %q did not fully reach the expected state of %q%s before the timeout of %s; last seen output: %s",
				ksWorkflow, wantState, extraRequirements, workflowStateTimeout, output)
		default:
			time.Sleep(defaultTick)
		}
	}
}

// confirmTablesHaveSecondaryKeys confirms that the tables provided
// as a CSV have secondary keys. This is useful when testing the
// --defer-secondary-keys flag to confirm that the secondary keys
// were re-added by the time the workflow hits the running phase.
// For a Reshard workflow, where no tables are specified, pass
// an empty string for the tables and all tables in the target
// keyspace will be checked. It checks for the expected state until
// the timeout is reached.
func confirmTablesHaveSecondaryKeys(t *testing.T, tablets []*cluster.VttabletProcess, ksName string, tables string) {
	require.NotNil(t, tablets)
	require.NotNil(t, tablets[0])
	var tableArr []string
	if strings.TrimSpace(tables) != "" {
		tableArr = strings.Split(tables, ",")
	}
	if len(tableArr) == 0 { // We don't specify any for Reshard.
		// In this case we check all of them.
		res, err := tablets[0].QueryTablet("show tables", ksName, true)
		require.NoError(t, err)
		require.NotNil(t, res)
		for _, row := range res.Rows {
			tableArr = append(tableArr, row[0].ToString())
		}
	}
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		tablesWithoutSecondaryKeys := make([]string, 0)
		for _, tablet := range tablets {
			// Be sure that the schema is up to date.
			err := vc.VtctldClient.ExecuteCommand("ReloadSchema", topoproto.TabletAliasString(&topodatapb.TabletAlias{
				Cell: tablet.Cell,
				Uid:  uint32(tablet.TabletUID),
			}))
			require.NoError(t, err)
			for _, table := range tableArr {
				if schema.IsInternalOperationTableName(table) {
					continue
				}
				table := strings.TrimSpace(table)
				secondaryKeys := 0
				res, err := tablet.QueryTablet("show create table "+sqlescape.EscapeID(table), ksName, true)
				require.NoError(t, err)
				require.NotNil(t, res)
				row := res.Named().Row()
				tableSchema := row["Create Table"].ToString()
				parsedDDL, err := sqlparser.NewTestParser().ParseStrictDDL(tableSchema)
				require.NoError(t, err)
				createTable, ok := parsedDDL.(*sqlparser.CreateTable)
				require.True(t, ok)
				require.NotNil(t, createTable)
				require.NotNil(t, createTable.GetTableSpec())
				for _, index := range createTable.GetTableSpec().Indexes {
					if index.Info.Type != sqlparser.IndexTypePrimary {
						secondaryKeys++
					}
				}
				if secondaryKeys == 0 {
					tablesWithoutSecondaryKeys = append(tablesWithoutSecondaryKeys, table)
				}
			}
		}
		if len(tablesWithoutSecondaryKeys) == 0 {
			return
		}
		select {
		case <-timer.C:
			failureMessage := "The following table(s) do not have any secondary keys: " + strings.Join(tablesWithoutSecondaryKeys, ", ")
			require.FailNow(t, failureMessage)
		default:
			time.Sleep(defaultTick)
		}
	}
}

func getHTTPBody(t *testing.T, url string) []byte {
	resp, err := http.Get(url)
	require.NoError(t, err)
	require.Equal(t, 200, resp.StatusCode)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return body
}

func getQueryCount(t *testing.T, url string, query string) (int, []byte) {
	body := getHTTPBody(t, url)

	var queryStats []struct {
		Query      string
		QueryCount uint64
	}

	err := json.Unmarshal(body, &queryStats)
	require.NoError(t, err)

	for _, q := range queryStats {
		if strings.Contains(q.Query, query) {
			return int(q.QueryCount), body
		}
	}

	return 0, body
}

func validateDryRunResults(t *testing.T, output string, want []string) {
	t.Helper()
	require.NotEmpty(t, output)
	gotDryRun := strings.Split(output, "\n")
	require.Greater(t, len(gotDryRun), 3)
	var startRow int
	if strings.HasPrefix(gotDryRun[1], "Parameters:") { // vtctldclient
		startRow = 3
	} else if strings.Contains(gotDryRun[0], "deprecated") {
		startRow = 4
	} else {
		startRow = 2
	}
	gotDryRun = gotDryRun[startRow : len(gotDryRun)-1]
	if len(want) != len(gotDryRun) {
		require.Fail(t, "invalid dry run results", "want and got: lengths don't match, \nwant\n%s\n\ngot\n%s", strings.Join(want, "\n"), strings.Join(gotDryRun, "\n"))
	}
	var match, fail bool
	fail = false
	for i, w := range want {
		w = strings.TrimSpace(w)
		g := strings.TrimSpace(gotDryRun[i])
		if len(w) > 0 && w[0] == '/' {
			w = strings.TrimSpace(w[1:])
			result := strings.HasPrefix(g, w)
			match = result
		} else {
			match = g == w
		}
		if !match {
			fail = true
			require.Fail(t, "invalid dry run results", "want %s, got %s\n", w, gotDryRun[i])
		}
	}
	if fail {
		require.Fail(t, "invalid dry run results", "Dry run results don't match, want %s, got %s", want, gotDryRun)
	}
}

func checkIfTableExists(t *testing.T, vc *VitessCluster, tabletAlias string, table string) (bool, error) {
	var output string
	var err error
	found := false

	if output, err = vc.VtctldClient.ExecuteCommandWithOutput("GetSchema", "--tables", table, tabletAlias); err != nil {
		return false, err
	}
	jsonparser.ArrayEach([]byte(output), func(value []byte, dataType jsonparser.ValueType, offset int, err error) {
		t, _ := jsonparser.GetString(value, "name")
		if t == table {
			found = true
		}
	}, "table_definitions")
	return found, nil
}

func validateTableInDenyList(t *testing.T, vc *VitessCluster, ksShard string, table string, mustExist bool) {
	found, err := isTableInDenyList(t, vc, ksShard, table)
	require.NoError(t, err)
	if mustExist {
		require.True(t, found, "Table %s not found in deny list", table)
	} else {
		require.False(t, found, "Table %s found in deny list", table)
	}
}

func isTableInDenyList(t *testing.T, vc *VitessCluster, ksShard string, table string) (bool, error) {
	output, err := vc.VtctldClient.ExecuteCommandWithOutput("GetShard", ksShard)
	require.NoError(t, err, "GetShard error", "%v %v", err, output)
	deniedTable := gjson.Get(output, fmt.Sprintf("shard.tablet_controls.0.denied_tables.#(==\"%s\"", table))
	return deniedTable.Exists(), nil
}

// expectNumberOfStreams waits for the given number of streams to be present and
// by default RUNNING. If you want to wait for different states, then you can
// pass in the state(s) you want to wait for.
func expectNumberOfStreams(t *testing.T, vtgateConn *mysql.Conn, name string, workflow string, database string, want int, states ...string) {
	var query string
	if len(states) == 0 {
		states = append(states, binlogdatapb.VReplicationWorkflowState_Running.String())
	}
	query = sqlparser.BuildParsedQuery("select count(*) from %s.vreplication where workflow='%s' and state in ('%s')",
		sidecarDBIdentifier, workflow, strings.Join(states, "','")).Query
	waitForQueryResult(t, vtgateConn, database, query, fmt.Sprintf(`[[INT64(%d)]]`, want))
}

// confirmAllStreamsRunning confirms that all of the workflow's streams are
// in the running state.
func confirmAllStreamsRunning(t *testing.T, vtgateConn *mysql.Conn, database string) {
	query := sqlparser.BuildParsedQuery("select count(*) from %s.vreplication where state != '%s'",
		sidecarDBIdentifier, binlogdatapb.VReplicationWorkflowState_Running.String()).Query
	waitForQueryResult(t, vtgateConn, database, query, `[[INT64(0)]]`)
}

func printShardPositions(vc *VitessCluster, ksShards []string) {
	for _, ksShard := range ksShards {
		output, err := vc.VtctldClient.ExecuteCommandWithOutput("ShardReplicationPositions", ksShard)
		if err != nil {
			fmt.Printf("Error in ShardReplicationPositions: %v, output %v", err, output)
		} else {
			fmt.Printf("Position of %s: %s", ksShard, output)
		}
	}
}

func printRoutingRules(t *testing.T, vc *VitessCluster, msg string) error {
	var output string
	var err error
	if output, err = vc.VtctldClient.ExecuteCommandWithOutput("GetRoutingRules", "--compact"); err != nil {
		return err
	}
	fmt.Printf("Routing Rules::%s:\n%s\n", msg, output)
	return nil
}

func osExec(t *testing.T, command string, args []string) (string, error) {
	cmd := exec.Command(command, args...)
	output, err := cmd.CombinedOutput()
	return string(output), err
}

func getDebugVar(t *testing.T, port int, varPath []string) (string, error) {
	var val []byte
	var err error
	url := fmt.Sprintf("http://localhost:%d/debug/vars", port)
	log.Info(fmt.Sprintf("url: %s, varPath: %s", url, strings.Join(varPath, ":")))
	body := getHTTPBody(t, url)
	val, _, _, err = jsonparser.Get(body, varPath...)
	require.NoError(t, err)
	return string(val), nil
}

// switchOutlastsBuffering reports whether a switch command took so long that
// its buffering could reach the maximum duration legitimately: a buffering
// ends only at the source primary's next health update after the switch, up
// to one health check interval (5s in these clusters) later.
func switchOutlastsBuffering(switchDuration time.Duration) bool {
	return switchDuration > loadTestBufferingWindowDuration-5*time.Second
}

// switchBufferings counts, per keyspace, the bufferings that reached their
// maximum duration during a MoveTables switch slow enough to let them do so
// legitimately (switchOutlastsBuffering). Counting per switch keeps one slow
// switch from excusing the bufferings of every other switch in the test.
type switchBufferings struct {
	keyspaces []string
	excused   map[string]int
}

func newSwitchBufferings(keyspaces ...string) *switchBufferings {
	return &switchBufferings{keyspaces: keyspaces, excused: make(map[string]int)}
}

// switchAndSettle runs switchTraffic and then settle, which waits for traffic
// to flow again, and waits for every buffering the switch started to end. If
// the switch was slow, it excuses the bufferings of its keyspaces that
// reached their maximum duration meanwhile.
func (b *switchBufferings) switchAndSettle(t *testing.T, switchTraffic, settle func()) {
	t.Helper()
	before := make(map[string]int, len(b.keyspaces))
	for _, keyspace := range b.keyspaces {
		before[keyspace] = bufferStops(t, keyspace)["MaxDurationExceeded"]
	}
	start := time.Now()
	switchTraffic()
	slow := switchOutlastsBuffering(time.Since(start))
	settle()
	// Traffic can flow again while another shard still buffers: each shard
	// reaches its maximum duration on its own timer. Waiting for them all
	// keeps a stop from being counted against the next switch.
	waitForBufferingsToEnd(t, b.keyspaces...)
	if !slow {
		return
	}
	for _, keyspace := range b.keyspaces {
		count := bufferStops(t, keyspace)["MaxDurationExceeded"] - before[keyspace]
		if count > 0 {
			t.Logf("a slow MoveTables switch let %d bufferings of %s reach their maximum duration",
				count, keyspace)
			b.excused[keyspace] += count
		}
	}
}

// assertBufferEndsBeforeMaxDuration asserts that the vtgates buffered the
// keyspace's writes during its MoveTables switches and kept no buffering to
// its maximum duration outside a slow switch, as a denied table no workflow
// owns (#22416) or a shard-by-shard switch read backwards (#22417) did.
func (b *switchBufferings) assertBufferEndsBeforeMaxDuration(t *testing.T, keyspace string) {
	t.Helper()
	stops := bufferStops(t, keyspace)
	assert.Equal(t, b.excused[keyspace], stops["MaxDurationExceeded"],
		"MoveTables buffering of %s ran to its maximum duration outside a slow switch", keyspace)
	assert.Positive(t, stops["NewPrimarySeen"]+stops["MoveTablesSwitchedTraffic"],
		"no buffering of %s's writes ended during its MoveTables switches", keyspace)
}

// waitForBufferingsToEnd waits until no vtgate is buffering any of the
// keyspaces' shards. A vtgate counts a buffering's start and its stop under
// the same lock, and stops it at most once, so equal totals mean none is in
// progress. The stops are read first: both only grow, so equal readings prove
// that no buffering was in progress when the starts were read. It polls on
// the test goroutine, since the reads fail the test.
func waitForBufferingsToEnd(t *testing.T, keyspaces ...string) {
	t.Helper()
	deadline := time.Now().Add(defaultTimeout)
	for {
		buffering := ""
		for _, keyspace := range keyspaces {
			stopped := 0
			for _, count := range bufferStops(t, keyspace) {
				stopped += count
			}
			if bufferStarts(t, keyspace) != stopped {
				buffering = keyspace
				break
			}
		}
		if buffering == "" {
			return
		}
		require.False(t, time.Now().After(deadline),
			"a vtgate was still buffering %s after %s", buffering, defaultTimeout)
		time.Sleep(100 * time.Millisecond)
	}
}

// bufferStarts returns the number of times the vtgates started buffering the
// keyspace's requests, over all its shards.
func bufferStarts(t *testing.T, keyspace string) int {
	t.Helper()
	started := 0
	for _, cell := range vc.Cells {
		for _, vtgate := range cell.Vtgates {
			vars, err := getDebugVar(t, vtgate.Port, []string{"BufferStarts"})
			require.NoError(t, err)
			counts := make(map[string]int)
			require.NoError(t, json.Unmarshal([]byte(vars), &counts))
			for key, count := range counts {
				if strings.HasPrefix(key, keyspace+".") {
					started += count
				}
			}
		}
	}
	return started
}

// bufferStops returns the number of times the vtgates stopped buffering the
// keyspace's requests, by reason, over all its shards.
func bufferStops(t *testing.T, keyspace string) map[string]int {
	t.Helper()
	stops := make(map[string]int)
	for _, cell := range vc.Cells {
		for _, vtgate := range cell.Vtgates {
			vars, err := getDebugVar(t, vtgate.Port, []string{"BufferStops"})
			require.NoError(t, err)
			counts := make(map[string]int)
			require.NoError(t, json.Unmarshal([]byte(vars), &counts))
			for key, count := range counts {
				if !strings.HasPrefix(key, keyspace+".") {
					continue
				}
				stops[key[strings.LastIndex(key, ".")+1:]] += count
			}
		}
	}
	return stops
}

func confirmWorkflowHasCopiedNoData(t *testing.T, defaultTargetKs, workflow string) {
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		output, err := vc.VtctldClient.ExecuteCommandWithOutput("Workflow", "--keyspace", defaultTargetKs, "show", "--workflow", workflow, "--compact", "--include-logs=false")
		require.NoError(t, err, output)
		streams := gjson.Get(output, "workflows.0.shard_streams.*.streams")
		streams.ForEach(func(streamId, stream gjson.Result) bool { // For each stream
			info := stream.Map()
			state := info["state"]
			pos := info["position"]
			// If we've actually copied anything then we'll have a position in the stream
			if (state.Exists() && (state.String() == binlogdatapb.VReplicationWorkflowState_Running.String() || state.String() == binlogdatapb.VReplicationWorkflowState_Copying.String())) &&
				(pos.Exists() && pos.String() != "") {
				require.FailNowf(t, "Unexpected data copied in workflow",
					"The MoveTables workflow %q copied data in less than %s when it should have been waiting. Show output: %s",
					defaultKsWorkflow, defaultTimeout, output)
			}
			return true
		})
		select {
		case <-timer.C:
			return
		default:
			time.Sleep(defaultTick)
		}
	}
}

// getShardRoutingRules returns the shard routing rules stored in the
// topo. It returns the rules sorted by shard,to_keyspace and with all
// newlines and whitespace removed so that we have predictable,
// compact, and easy to compare results for tests.
func getShardRoutingRules(t *testing.T) string {
	output, err := osExec(t, "vtctldclient", []string{"--server", getVtctldGRPCURL(), "GetShardRoutingRules"})
	log.Info(fmt.Sprintf("GetShardRoutingRules err: %+v, output: %+v", err, output))
	require.NoErrorf(t, err, output)
	require.NotNil(t, output)

	// Sort the rules by shard,to_keyspace
	jsonOutput := gjson.Parse(output)
	rules := jsonOutput.Get("rules").Array()
	sort.Slice(rules, func(i, j int) bool {
		shardI := rules[i].Get("shard").String()
		shardJ := rules[j].Get("shard").String()
		if shardI == shardJ {
			return rules[i].Get("to_keyspace").String() < rules[j].Get("to_keyspace").String()
		}
		return shardI < shardJ
	})
	sb := strings.Builder{}
	for i := range rules {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString(rules[i].String())
	}
	output = fmt.Sprintf(`{"rules":[%s]}`, sb.String())

	// Remove newlines and whitespace
	re := regexp.MustCompile(`[\n\s]+`)
	output = re.ReplaceAllString(output, "")
	output = strings.TrimSpace(output)
	return output
}

func verifyCopyStateIsOptimized(t *testing.T, tablet *cluster.VttabletProcess) {
	// Update information_schem with the latest data
	_, err := tablet.QueryTablet(sqlparser.BuildParsedQuery("analyze table %s.copy_state", sidecarDBIdentifier).Query, "", false)
	require.NoError(t, err)

	// Verify that there's no delete marked rows and we reset the auto-inc value.
	// MySQL doesn't always immediately update information_schema so we wait.
	tmr := time.NewTimer(defaultTimeout)
	defer tmr.Stop()
	query := sqlparser.BuildParsedQuery("select data_free, auto_increment from information_schema.tables where table_schema='%s' and table_name='copy_state'", sidecarDBName).Query
	var dataFree, autoIncrement int64
	for {
		res, err := tablet.QueryTablet(query, "", false)
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Len(t, res.Rows, 1)
		dataFree, err = res.Rows[0][0].ToInt64()
		require.NoError(t, err)
		autoIncrement, err = res.Rows[0][1].ToInt64()
		require.NoError(t, err)
		if dataFree == 0 && autoIncrement == 1 {
			return
		}

		select {
		case <-tmr.C:
			require.FailNowf(t, "timed out waiting for copy_state table to be optimized",
				"data_free should be 0 and auto_increment should be 1, last seen values were %d and %d respectively",
				dataFree, autoIncrement)
		default:
			time.Sleep(defaultTick)
		}
	}
}

// randHex can be used to generate random strings of
// hex characters to the given length. This can e.g.
// be used to generate and insert test data.
func randHex(n int) (string, error) {
	bytes := make([]byte, n)
	if _, err := crand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

func getIntVal(t *testing.T, vars map[string]any, key string) int {
	i, ok := vars[key].(float64)
	require.True(t, ok)
	return int(i)
}

func getPartialMetrics(t *testing.T, key string, tab *cluster.VttabletProcess) (int, int, int, int) {
	vars := tab.GetVars()
	insertKey := key + ".insert"
	updateKey := key + ".insert"
	cacheSizes := vars["VReplicationPartialQueryCacheSize"].(map[string]any)
	queryCounts := vars["VReplicationPartialQueryCount"].(map[string]any)
	if cacheSizes[insertKey] == nil || cacheSizes[updateKey] == nil ||
		queryCounts[insertKey] == nil || queryCounts[updateKey] == nil {
		return 0, 0, 0, 0
	}
	inserts := getIntVal(t, cacheSizes, insertKey)
	updates := getIntVal(t, cacheSizes, updateKey)
	insertQueries := getIntVal(t, queryCounts, insertKey)
	updateQueries := getIntVal(t, queryCounts, updateKey)
	return inserts, updates, insertQueries, updateQueries
}

// check that the connection's binlog row image is set to NOBLOB
func isBinlogRowImageNoBlob(t *testing.T, tablet *cluster.VttabletProcess) bool {
	rs, err := tablet.QueryTablet("select @@global.binlog_row_image", "", false)
	require.NoError(t, err)
	require.Len(t, rs.Rows, 1)
	mode := strings.ToLower(rs.Rows[0][0].ToString())
	return mode == "noblob"
}

func getRowCount(t *testing.T, vtgateConn *mysql.Conn, table string) int {
	query := "select count(*) from " + table
	qr := execQuery(t, vtgateConn, query)
	numRows, _ := qr.Rows[0][0].ToInt()
	return numRows
}

const (
	loadTestBufferingWindowDuration = 10 * time.Second
	loadTestAvgWaitBetweenQueries   = 500 * time.Microsecond
	loadTestDefaultConnections      = 100
	// After a traffic switch, this many new successful queries prove that any
	// buffering has drained and traffic is flowing again.
	loadTestPostSwitchQueryCount = 100
)

type loadGenerator struct {
	t                 *testing.T
	vc                *VitessCluster
	ctx               context.Context
	cancel            context.CancelFunc
	connections       int
	wg                sync.WaitGroup
	successfulQueries atomic.Int64

	totalQueries        atomic.Int64
	deniedErrors        atomic.Int64
	ambiguousErrors     atomic.Int64
	reshardedErrors     atomic.Int64
	tableNotFoundErrors atomic.Int64
	otherErrors         atomic.Int64
}

func newLoadGenerator(t *testing.T, vc *VitessCluster) *loadGenerator {
	return &loadGenerator{
		t:           t,
		vc:          vc,
		connections: loadTestDefaultConnections,
	}
}

func (lg *loadGenerator) stop() {
	// Make sure fresh queries succeeded after the last traffic switch before
	// canceling, so the final assertions cover the post-switch period.
	lg.waitForTrafficToResume()
	log.Info("Canceling load")
	lg.cancel()
	// Check the counters only once every worker has returned: a query that
	// was still buffered in vtgate when the load was canceled must be
	// counted before the assertions run.
	lg.wg.Wait()
	t := lg.t
	log.Info(fmt.Sprintf("loadGenerator: totalQueries: %d, successfulQueries: %d, deniedErrors: %d, ambiguousErrors: %d, reshardedErrors: %d, tableNotFoundErrors: %d, otherErrors: %d",
		lg.totalQueries.Load(), lg.successfulQueries.Load(), lg.deniedErrors.Load(), lg.ambiguousErrors.Load(), lg.reshardedErrors.Load(), lg.tableNotFoundErrors.Load(), lg.otherErrors.Load()))
	require.Equal(t, int64(0), lg.deniedErrors.Load())
	require.Equal(t, int64(0), lg.otherErrors.Load())
	require.Equal(t, int64(0), lg.reshardedErrors.Load())
	require.Equal(t, lg.totalQueries.Load(), lg.successfulQueries.Load())
}

// waitForTrafficToResume waits until the load generator executes new
// successful queries, proving that any buffering triggered by a preceding
// traffic switch has drained and traffic is flowing again.
//
// The next switch needs no extra gap. vtgate does not buffer a failover that
// starts within --buffer-min-time-between-failovers (1s in this cluster's
// config, see extraVTGateArgs) of the previous one, but it tracks that per
// shard, and consecutive switches buffer on different shards: the forward
// switch on the source shard, the reverse switch on the target shards. A
// shard's next failover therefore comes a whole switch later.
func (lg *loadGenerator) waitForTrafficToResume() {
	start := lg.successfulQueries.Load()
	require.Eventually(lg.t, func() bool {
		return lg.successfulQueries.Load()-start >= loadTestPostSwitchQueryCount
	}, defaultTimeout, 100*time.Millisecond, "load generator did not run %d successful queries after a traffic switch", loadTestPostSwitchQueryCount)
}

func (lg *loadGenerator) start() {
	t := lg.t
	lg.ctx, lg.cancel = context.WithCancel(context.Background())
	var connectionCount atomic.Int64

	var id atomic.Int64
	log.Info("loadGenerator: starting")
	queryTemplate := "insert into loadtest(id, name) values (%d, 'name-%d')"
	for _, counter := range []*atomic.Int64{
		&lg.successfulQueries, &lg.totalQueries, &lg.deniedErrors,
		&lg.ambiguousErrors, &lg.reshardedErrors, &lg.tableNotFoundErrors, &lg.otherErrors,
	} {
		counter.Store(0)
	}
	lg.wg.Add(1)
	defer lg.wg.Done()
	for {
		select {
		case <-lg.ctx.Done():
			log.Info("loadGenerator: context cancelled")
			return
		default:
			if int(connectionCount.Load()) < lg.connections {
				connectionCount.Add(1)
				lg.wg.Go(func() {
					defer connectionCount.Add(-1)
					conn := vc.GetVTGateConn(t)
					defer conn.Close()
					for {
						select {
						case <-lg.ctx.Done():
							return
						default:
						}
						newID := id.Add(1)
						query := fmt.Sprintf(queryTemplate, newID, newID)
						_, err := conn.ExecuteFetch(query, 1, false)
						lg.totalQueries.Add(1)
						if err != nil {
							sqlErr := err.(*sqlerror.SQLError)
							if strings.Contains(strings.ToLower(err.Error()), "denied tables") {
								if debugMode {
									t.Logf("loadGenerator: denied tables error executing query: %d:%v", sqlErr.Number(), err)
								}
								lg.deniedErrors.Add(1)
							} else if strings.Contains(strings.ToLower(err.Error()), "ambiguous") {
								// This can happen when a second keyspace is setup with the same tables, but
								// there are no routing rules set yet by MoveTables. So we ignore these errors.
								lg.ambiguousErrors.Add(1)
							} else if strings.Contains(strings.ToLower(err.Error()), "current keyspace is being resharded") {
								lg.reshardedErrors.Add(1)
							} else if strings.Contains(strings.ToLower(err.Error()), "not found") {
								lg.tableNotFoundErrors.Add(1)
							} else {
								if debugMode {
									t.Logf("loadGenerator: error executing query: %d:%v", sqlErr.Number(), err)
								}
								lg.otherErrors.Add(1)
							}
						} else {
							lg.successfulQueries.Add(1)
						}
						time.Sleep(time.Duration(int64(float64(loadTestAvgWaitBetweenQueries.Microseconds()) * rand.Float64())))
					}
				})
			}
		}
	}
}

func (lg *loadGenerator) waitForCount(want int64) {
	t := lg.t
	conn := vc.GetVTGateConn(t)
	defer conn.Close()
	timer := time.NewTimer(defaultTimeout)
	defer timer.Stop()
	for {
		qr, err := conn.ExecuteFetch("select count(*) from loadtest", 1, false)
		require.NoError(t, err)
		require.NotNil(t, qr)
		got, _ := qr.Rows[0][0].ToInt64()

		if int64(got) >= want {
			return
		}
		select {
		case <-timer.C:
			require.FailNow(t, fmt.Sprintf("table %q did not reach the expected number of rows (%d) before the timeout of %s; last seen count: %v",
				"loadtest", want, defaultTimeout, got))
		default:
			time.Sleep(defaultTick)
		}
	}
}

// appendToQueryLog is useful when debugging tests.
func appendToQueryLog(msg string) {
	file, err := os.OpenFile(queryLog, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Error(fmt.Sprintf("Error opening query log file: %v", err))
		return
	}
	defer file.Close()
	if _, err := file.WriteString(msg + "\n"); err != nil {
		log.Error(fmt.Sprintf("Error writing to query log file: %v", err))
	}
}

func waitForCondition(name string, condition func() bool, timeout time.Duration) error {
	if condition() {
		return nil
	}

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for {
		select {
		case <-ticker.C:
			if condition() {
				return nil
			}
		case <-ctx.Done():
			return fmt.Errorf("%s: waiting for %s", ctx.Err(), name)
		}
	}
}

func getCellNames(cells []*Cell) string {
	var cellNames []string
	if cells == nil {
		cells = []*Cell{}
		for _, cell := range vc.Cells {
			cells = append(cells, cell)
		}
	}
	for _, cell := range cells {
		cellNames = append(cellNames, cell.Name)
	}
	return strings.Join(cellNames, ",")
}

// VExplainPlan is the struct that represents the json output of a vexplain query.
type VExplainPlan struct {
	OperatorType string
	Variant      string
	Keyspace     VExplainKeyspace
	FieldQuery   string
	Query        string
	Table        string
}

type VExplainKeyspace struct {
	Name    string
	Sharded bool
}

// vexplain runs vexplain on the given query and returns the plan. Useful for validating routing rules.
func vexplain(t *testing.T, database, query string) *VExplainPlan {
	vtgateConn := vc.GetVTGateConn(t)
	defer vtgateConn.Close()

	qr, err := execVtgateQuery(vtgateConn, database, "vexplain "+query)
	require.NoError(t, err)
	require.NotNil(t, qr)
	require.Len(t, qr.Rows, 1)
	json := qr.Rows[0][0].ToString()

	var plan VExplainPlan
	require.NoError(t, json2.Unmarshal([]byte(json), &plan))
	return &plan
}

// confirmKeyspacesRoutedTo confirms that the given keyspaces are routed as expected for the given tablet types, using vexplain.
func confirmKeyspacesRoutedTo(t *testing.T, keyspace string, routedKeyspace, table string, tabletTypes []string) {
	if len(tabletTypes) == 0 {
		tabletTypes = []string{"primary", "replica", "rdonly"}
	}
	for _, tt := range tabletTypes {
		database := fmt.Sprintf("%s@%s", keyspace, tt)
		plan := vexplain(t, database, fmt.Sprintf("select * from %s.%s", keyspace, table))
		require.Equalf(t, routedKeyspace, plan.Keyspace.Name, "for database %s, keyspace %v, tabletType %s", database, keyspace, tt)
	}
}

// confirmNoWorkflows confirms that there are no active workflows in the given keyspace.
func confirmNoWorkflows(t *testing.T, keyspace string) {
	output, err := vc.VtctldClient.ExecuteCommandWithOutput("GetWorkflows", keyspace, "--compact", "--include-logs=false")
	require.NoError(t, err)
	require.True(t, isEmptyWorkflowShowOutput(output))
}

// getVReplicationConfig returns the vreplication config for one random workflow for a given tablet. Currently, this is
// used when there is only one workflow, so we are using this simple method to get the config.
func getVReplicationConfig(t *testing.T, tab *cluster.VttabletProcess) map[string]string {
	configJson, err := getDebugVar(t, tab.Port, []string{"VReplicationConfig"})
	require.NoError(t, err)

	var config map[string]string
	err = json2.Unmarshal([]byte(configJson), &config)
	require.NoError(t, err)
	require.Len(t, config, 1)

	configJson = config[maps.Keys(config)[0]]
	config = nil
	err = json2.Unmarshal([]byte(configJson), &config)
	require.NoError(t, err)

	return config
}

// mapToCSV converts a golang map to a CSV string for use in defining the config overrides in vrep CLI commands.
func mapToCSV(m map[string]string) string {
	csv := ""
	if len(m) == 0 {
		return csv
	}
	var csvSb1062 strings.Builder
	for k, v := range m {
		fmt.Fprintf(&csvSb1062, "%s=%s,", k, v)
	}
	csv += csvSb1062.String()
	if len(csv) == 0 {
		return csv
	}
	return csv[:len(csv)-1]
}

// validateOverrides validates that the given vttablets have the expected config overrides.
func validateOverrides(t *testing.T, tabs map[string]*cluster.VttabletProcess, want map[string]string) {
	for _, tab := range tabs {
		config := getVReplicationConfig(t, tab)
		for k, v := range want {
			require.Equal(t, v, config[k])
		}
	}
}

func parseKeyspaceWorkflow(t *testing.T, ksWorkflow string) (string, string) {
	t.Helper()
	keyspace, workflow, ok := strings.Cut(ksWorkflow, ".")
	require.True(t, ok, "invalid <keyspace>.<workflow> value: %s", ksWorkflow)
	return keyspace, workflow
}

func isEmptyWorkflowShowOutput(output string) bool {
	const (
		emptyJSON                           = `{}`
		emptyNonCompactWorkflowShowResponse = `{
  "workflows": []
}`
	)
	v := strings.TrimSpace(output)
	return v == emptyJSON || v == emptyNonCompactWorkflowShowResponse
}
