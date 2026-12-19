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

// Package maintained tests maintained-state table checksums across a
// shard's primary and replica, through vtctldclient CompareTableChecksums.
package maintained

import (
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	"vitess.io/vitess/go/test/endtoend/cluster"

	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

var (
	clusterInstance *cluster.LocalProcessCluster
	keyspaceName    = "ks"
	cell            = "zone1"
	hostname        = "localhost"
	schemaSQL       = `create table t1 (id bigint primary key, v varchar(32)) engine=InnoDB;
create table t2 (k char(36) primary key, v varchar(32)) engine=InnoDB;
create table d_control (id bigint primary key, v varchar(32)) engine=InnoDB;
create table d_skip (id bigint primary key, v varchar(32)) engine=InnoDB;
create table d_nobinlog (id bigint primary key, v varchar(32)) engine=InnoDB;
create table d_seed (id bigint primary key, v varchar(32)) engine=InnoDB;
create table d_errant (id bigint primary key, v varchar(32)) engine=InnoDB;`
)

func TestMain(m *testing.M) {
	flag.Parse()
	exitCode := func() int {
		clusterInstance = cluster.NewCluster(cell, hostname)
		defer clusterInstance.Teardown()
		if err := clusterInstance.StartTopo(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		clusterInstance.VtTabletExtraArgs = []string{
			"--maintained-state",
			"--maintained-checksum-tables", "t1:100,t2:#16,d_control:100,d_skip:100,d_nobinlog:100,d_seed:100,d_errant:100",
			// drift_test.go relies on a refresh to find a write the binlog
			// doesn't show.
			"--maintained-state-refresh-interval", refreshInterval.String(),
		}
		keyspace := &cluster.Keyspace{Name: keyspaceName, SchemaSQL: schemaSQL}
		if err := clusterInstance.StartUnshardedKeyspace(*keyspace, 1, false, cell); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return m.Run()
	}()
	os.Exit(exitCode)
}

// compare runs vtctldclient CompareTableChecksums. Its error is set when the
// command fails, as it does when a replica mismatches; the response is
// decoded whenever the command printed one.
func compare(t *testing.T, table string) (*vtctldatapb.CompareTableChecksumsResponse, error) {
	t.Helper()
	out, err := clusterInstance.VtctldClientProcess.ExecuteCommandWithOutput("CompareTableChecksums", "--table", table, "--wait-timeout", "5s", keyspaceName+"/0")
	resp := &vtctldatapb.CompareTableChecksumsResponse{}
	if jerr := protojson.Unmarshal([]byte(firstJSON(out)), resp); jerr != nil && err == nil {
		err = fmt.Errorf("decoding %q: %w", out, jerr)
	}
	return resp, err
}

// firstJSON returns the JSON object out starts with, before any error text.
func firstJSON(out string) string {
	depth := 0
	for i, c := range out {
		switch c {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return out[:i+1]
			}
		}
	}
	return out
}

// waitResult runs compare for table until the replica's result is want.
func waitResult(t *testing.T, table string, want vtctldatapb.TableChecksumComparison_Result) *vtctldatapb.CompareTableChecksumsResponse {
	t.Helper()
	var last *vtctldatapb.CompareTableChecksumsResponse
	var lastErr error
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		resp, err := compare(t, table)
		last, lastErr = resp, err
		if len(resp.Replicas) == 1 && resp.Replicas[0].Result != want {
			t.Logf("replica: %v %s", resp.Replicas[0].Result, resp.Replicas[0].Reason)
		}
		if len(resp.Replicas) == 1 && resp.Replicas[0].Result == want {
			return resp
		}
	}
	require.FailNow(t, "timed out", "want %v; last response %v, error %v", want, last, lastErr)
	return nil
}

func TestCompareTableChecksums(t *testing.T) {
	shard := clusterInstance.Keyspaces[0].Shards[0]
	primary, replica := shard.PrimaryTablet(), shard.Replica()
	require.NotNil(t, primary)
	require.NotNil(t, replica)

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
	for i := range 10 {
		exec(primary, fmt.Sprintf("insert into t1 values (%d, 'v%d')", i*50, i))
	}
	for i := range 40 {
		exec(primary, fmt.Sprintf("insert into t2 values (uuid(), 'v%d')", i))
	}

	// The checksums seed, then agree.
	resp := waitResult(t, "t1", vtctldatapb.TableChecksumComparison_MATCH)
	assert.EqualValues(t, 10, resp.Primary.Rows)
	assert.Equal(t, "id", resp.Primary.BucketColumn)
	assert.EqualValues(t, 100, resp.Primary.BucketWidth)
	resp = waitResult(t, "t2", vtctldatapb.TableChecksumComparison_MATCH)
	assert.EqualValues(t, 40, resp.Primary.Rows)
	assert.Equal(t, "hash(k) mod 16", resp.Primary.BucketColumn)

	// Writes keep them in step.
	exec(primary, "update t1 set v = 'u' where id < 200", "delete from t1 where id = 450", "insert into t1 values (1000, 'x')")
	resp = waitResult(t, "t1", vtctldatapb.TableChecksumComparison_MATCH)
	assert.EqualValues(t, 10, resp.Primary.Rows)

	// The replica skips a transaction: its GTIDs match the primary's, but
	// its copy of t1 doesn't.
	clusterInstance.DisableVTOrcRecoveries(t)
	defer clusterInstance.EnableVTOrcRecoveries(t)
	exec(replica, "stop replica")
	exec(primary, "begin", "update t1 set v = 'skipped' where id = 150", "update t2 set v = 'skipped' order by k limit 1", "commit")
	pqr, err := primary.VttabletProcess.QueryTablet("select @@global.gtid_executed", keyspaceName, false)
	require.NoError(t, err)
	primaryGTIDs := pqr.Rows[0][0].ToString()
	rqr, err := replica.VttabletProcess.QueryTablet(fmt.Sprintf("select gtid_subtract('%s', @@global.gtid_executed)", primaryGTIDs), keyspaceName, false)
	require.NoError(t, err)
	skipped := rqr.Rows[0][0].ToString()
	require.NotEmpty(t, skipped)
	exec(replica,
		"set global super_read_only = off",
		"set gtid_next = '"+skipped+"'", "begin", "commit", "set gtid_next = 'automatic'",
		"set global super_read_only = on",
		"start replica")

	// Stopping replication can take the replica out of serving, which
	// reseeds its checksum; it reports ERROR until it serves again.
	resp = waitResult(t, "t1", vtctldatapb.TableChecksumComparison_MISMATCH)
	_, err = compare(t, "t1")
	require.Error(t, err, "vtctldclient must fail on a mismatch")
	r := resp.Replicas[0]
	assert.Equal(t, vtctldatapb.TableChecksumComparison_MISMATCH, r.Result, r.Reason)
	assert.Equal(t, resp.Primary.Position, r.Checksum.Position, "a mismatch is at one position")
	require.Len(t, r.BucketDiffs, 1, "the diff narrows to id 150's bucket")
	d := r.BucketDiffs[0]
	assert.Equal(t, [2]string{"100", "199"}, [2]string{d.Lo, d.Hi})
	assert.Equal(t, [2]int64{2, 2}, [2]int64{d.PrimaryRows, d.ReplicaRows}, "ids 100 and 150")
	assert.NotEqual(t, r.BucketDiffs[0].PrimarySum, r.BucketDiffs[0].ReplicaSum)

	// The same skipped transaction changed one t2 row: its hash bucket, and
	// only that one, differs.
	resp = waitResult(t, "t2", vtctldatapb.TableChecksumComparison_MISMATCH)
	r = resp.Replicas[0]
	require.Len(t, r.BucketDiffs, 1, "the diff narrows to one hash bucket")
	d = r.BucketDiffs[0]
	assert.Equal(t, d.Lo, d.Hi, "a hash bucket is named by its number")
	assert.Equal(t, d.PrimaryRows, d.ReplicaRows)
	assert.NotEqual(t, d.PrimarySum, d.ReplicaSum)
}
