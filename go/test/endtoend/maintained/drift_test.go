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

package maintained

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/endtoend/cluster"

	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// refreshInterval is the tablets' --maintained-state-refresh-interval.
const refreshInterval = 10 * time.Second

// driftRow is one line of TestDriftMatrix's summary.
type driftRow struct {
	drift, gtidCheck, checksum string
	detectedIn                 time.Duration
}

// TestDriftMatrix makes the replica's copy of a table differ from the
// primary's in each way that happens in practice, and records whether a
// GTID comparison, as VTOrc runs it, and the checksum each notice it, and
// how soon. Each kind of drift has a table of its own; d_control is never
// changed. The errant transaction comes last: until it is reconciled, no
// table on the replica can be compared.
func TestDriftMatrix(t *testing.T) {
	shard := clusterInstance.Keyspaces[0].Shards[0]
	primary, replica := shard.PrimaryTablet(), shard.Replica()
	require.NotNil(t, primary)
	require.NotNil(t, replica)
	clusterInstance.DisableVTOrcRecoveries(t)
	defer clusterInstance.EnableVTOrcRecoveries(t)

	// exec runs queries on one connection to tablet's mysqld, which works
	// with or without its vttablet, and keeps session variables.
	exec := func(tablet *cluster.Vttablet, queries ...string) {
		t.Helper()
		conn, err := tablet.VttabletProcess.TabletConn(keyspaceName, true)
		require.NoError(t, err)
		defer conn.Close()
		for _, q := range queries {
			_, err := conn.ExecuteFetch(q, 1000, false)
			require.NoError(t, err, q)
		}
	}
	query := func(tablet *cluster.Vttablet, q string) string {
		t.Helper()
		qr, err := tablet.VttabletProcess.QueryTablet(q, keyspaceName, false)
		require.NoError(t, err, q)
		return strings.ReplaceAll(qr.Rows[0][0].ToString(), "\n", "")
	}
	// errantGTIDs is VTOrc's check: once the replica has everything the
	// primary has, the replica's transactions the primary lacks.
	errantGTIDs := func() string {
		t.Helper()
		primaryGTIDs := query(primary, "select @@global.gtid_executed")
		query(replica, fmt.Sprintf("select wait_for_executed_gtid_set('%s', 30)", primaryGTIDs))
		return query(replica, fmt.Sprintf("select gtid_subtract(@@global.gtid_executed, '%s')", primaryGTIDs))
	}
	gtidVerdict := func() string {
		if e := errantGTIDs(); e != "" {
			return "errant GTID " + e
		}
		return "not detected"
	}
	const writable, readOnly = "set global super_read_only = off", "set global super_read_only = on"

	tables := []string{"d_control", "d_skip", "d_nobinlog", "d_seed", "d_errant"}
	for _, tbl := range tables {
		for i := range 10 {
			exec(primary, fmt.Sprintf("insert into %s values (%d, 'v%d')", tbl, i*50, i))
		}
	}
	for _, tbl := range tables {
		waitResult(t, tbl, vtctldatapb.TableChecksumComparison_MATCH)
	}

	var rows []driftRow
	detect := func(table string, want vtctldatapb.TableChecksumComparison_Result, since time.Time) (*vtctldatapb.TableChecksumComparison, time.Duration) {
		t.Helper()
		resp := waitResult(t, table, want)
		return resp.Replicas[0], time.Since(since)
	}
	bucket := func(r *vtctldatapb.TableChecksumComparison) string {
		require.Len(t, r.BucketDiffs, 1)
		return fmt.Sprintf("ids %s-%s", r.BucketDiffs[0].Lo, r.BucketDiffs[0].Hi)
	}

	// 1. A skipped transaction: the replica marks it executed without
	// applying it, as replica_skip_errors or a manual skip does. Its
	// GTIDs then match the primary's.
	exec(replica, "stop replica")
	exec(primary, "update d_skip set v = 'drift' where id = 150")
	skipped := query(primary, fmt.Sprintf("select gtid_subtract(@@global.gtid_executed, '%s')", query(replica, "select @@global.gtid_executed")))
	require.NotEmpty(t, skipped)
	exec(replica, writable, "set gtid_next = '"+skipped+"'", "begin", "commit", "set gtid_next = 'automatic'", readOnly, "start replica")
	start := time.Now()
	gtid := gtidVerdict()
	r, took := detect("d_skip", vtctldatapb.TableChecksumComparison_MISMATCH, start)
	assert.Equal(t, "ids 100-199", bucket(r))
	rows = append(rows, driftRow{"skipped transaction", gtid, "MISMATCH, " + bucket(r), took})

	// 2. A write on the replica with sql_log_bin off. The binlog never
	// shows it, so the stream doesn't either: only the next refresh, which
	// reads the table, finds it.
	exec(replica, writable, "set session sql_log_bin = 0", "update d_nobinlog set v = 'drift' where id = 250", "set session sql_log_bin = 1", readOnly)
	start = time.Now()
	gtid = gtidVerdict()
	// The stream can't see the write, so until a refresh the replica still
	// matches.
	first := "no result"
	if before, _ := compare(t, "d_nobinlog"); len(before.Replicas) == 1 {
		first = before.Replicas[0].Result.String()
	}
	r, took = detect("d_nobinlog", vtctldatapb.TableChecksumComparison_MISMATCH, start)
	assert.Equal(t, "ids 200-299", bucket(r))
	assert.Less(t, took, 3*refreshInterval)
	refreshes, _ := replica.VttabletProcess.GetVars()["MaintainedStateRefreshes"].(map[string]any)
	assert.NotZero(t, refreshes["mismatch"], "the refresh counts what it found")
	rows = append(rows, driftRow{
		"write with sql_log_bin=0", gtid,
		fmt.Sprintf("%s at first, MISMATCH at the next refresh, %s", first, bucket(r)), took,
	})

	// 3. Data that differs when the tablet starts, as after a bad restore:
	// the seed reads the table, so the first compare finds it.
	require.NoError(t, replica.VttabletProcess.TearDown())
	exec(replica, writable, "set session sql_log_bin = 0", "delete from d_seed where id = 350", "set session sql_log_bin = 1", readOnly)
	replica.VttabletProcess.ServingStatus = "SERVING"
	require.NoError(t, replica.VttabletProcess.Setup())
	require.True(t, replica.VttabletProcess.WaitForStatus("SERVING", 60*time.Second))
	start = time.Now()
	gtid = gtidVerdict()
	r, took = detect("d_seed", vtctldatapb.TableChecksumComparison_MISMATCH, start)
	assert.Equal(t, "ids 300-399", bucket(r))
	assert.Equal(t, [2]int64{2, 1}, [2]int64{r.BucketDiffs[0].PrimaryRows, r.BucketDiffs[0].ReplicaRows})
	rows = append(rows, driftRow{"different data at startup (bad restore)", gtid, "MISMATCH from the first compare after serving, " + bucket(r), took})

	// 4. An errant transaction: a write on the replica with the binlog on.
	// The replica is now never at the primary's position, so no table can
	// be compared, d_control included.
	exec(replica, writable, "update d_errant set v = 'drift' where id = 450", readOnly)
	start = time.Now()
	errant := errantGTIDs()
	require.NotEmpty(t, errant)
	require.NotContains(t, errant, ",", "one errant transaction")
	_, took = detect("d_errant", vtctldatapb.TableChecksumComparison_INCOMPARABLE, start)
	detect("d_control", vtctldatapb.TableChecksumComparison_INCOMPARABLE, start)
	rows = append(rows, driftRow{"errant transaction", "errant GTID " + errant, "INCOMPARABLE (every table)", took})

	// Reconciling the GTID sets, as an operator does by running an empty
	// transaction with the errant GTID on the primary, makes the tables
	// comparable again: the checksum then says whether forgiving the
	// transaction hid a difference.
	exec(primary, "set gtid_next = '"+errant+"'", "begin", "commit", "set gtid_next = 'automatic'")
	start = time.Now()
	require.Empty(t, errantGTIDs())
	r, took = detect("d_errant", vtctldatapb.TableChecksumComparison_MISMATCH, start)
	assert.Equal(t, "ids 400-499", bucket(r))
	detect("d_control", vtctldatapb.TableChecksumComparison_MATCH, start)
	rows = append(rows, driftRow{"errant transaction, after reconciling GTIDs", "not detected", "MISMATCH, " + bucket(r) + "; d_control MATCH", took})

	var b strings.Builder
	fmt.Fprintf(&b, "\n| Drift | GTID check (VTOrc) | Checksum | Detected in |\n|---|---|---|---|\n")
	for _, row := range rows {
		fmt.Fprintf(&b, "| %s | %s | %s | %.1fs |\n", row.drift, row.gtidCheck, row.checksum, row.detectedIn.Seconds())
	}
	t.Log(b.String())
}
