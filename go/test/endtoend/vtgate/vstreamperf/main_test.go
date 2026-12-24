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

// Package vstreamperf measures VTGate VStream throughput for a CDC client
// that opens one VStream per table of an unsharded keyspace, reading from
// the shard's REPLICA tablet. It is a benchmark, run by hand with
// -vstreamperf, and is not part of CI; without the flag its test skips.
//
// It writes a catch-up workload, one transaction per table in turn, then
// runs three kinds of phase, each logged on one line:
//
//   - per-table pass: one VStream per table streams the workload from the
//     position before it. The first of several passes warms caches.
//   - single stream: one VStream for every table streams the same workload.
//   - live tail: one VStream per table from the current position. Once each
//     has read a transaction of its own table, rate × tail-seconds new
//     transactions are written at the rate. Lag is each row's time from its
//     insert on the primary to its delivery, so it includes replication to
//     the replica. Its rows/s and scanned/s show the offered rate; a rate the
//     build can't sustain shows as a drain time after the writes end, and its
//     lag as backlog.
//
// For each phase it reports the time until every stream had every row,
// rows/s, the stream-transactions scanned per second (each per-table stream
// reads every transaction in the binary log), the events the client got,
// and the CPU time of VTGate, the replica's vttablet and mysqld, and this
// client, which also writes the workload, directly to the primary's mysqld.
// Client events are not comparable across -skip-empty settings, which drop
// most of them. Between phases it waits until the replica has no vstream and
// no binary log dump left.
//
// Run it against two builds by putting each build's bin directory first in
// PATH, since the cluster starts vttablet, vtgate and mysqlctl by name:
//
//	PATH=$VTROOT/bin:$PATH VTDATAROOT=/tmp/vp go test ./go/test/endtoend/vtgate/vstreamperf \
//	  -run TestVStreamPerTable -timeout 1h -v -args -vstreamperf -tables=1000 -txns=20000
//
// Add -skip-empty to set VStreamFlags.SkipEmptyTransactions, and
// -vttablet-args=--vstream-shared-binlog-reader to share one binary log
// connection between the replica's vstreams, on builds that have them.
package vstreamperf

import (
	"flag"
	"fmt"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"vitess.io/vitess/go/test/endtoend/cluster"
)

var (
	clusterInstance *cluster.LocalProcessCluster
	keyspaceName    = "perf"
	cell            = "zone1"

	enabled = flag.Bool("vstreamperf", false,
		"run the benchmark, which starts a local cluster")
	tableCount   = flag.Int("tables", 1000, "tables in the keyspace, one VStream each")
	txnCount     = flag.Int("txns", 20000, "transactions in the catch-up workload")
	rowsPerTxn   = flag.Int("rows-per-txn", 1, "rows per transaction, all in one table")
	payloadBytes = flag.Int("payload-bytes", 32, "bytes in each row's payload column")
	writers      = flag.Int("writers", 32, "concurrent connections writing the workload")
	passes       = flag.Int("passes", 2,
		"times to stream the catch-up workload; the first warms caches")
	tailRates = flag.String("tail-rates", "100,500",
		"comma-separated live-tail rates, in transactions per second")
	tailSeconds  = flag.Int("tail-seconds", 20, "seconds of writes in each live tail")
	phaseTimeout = flag.Duration("phase-timeout", 8*time.Minute, "longest a phase may take")
	tabletArgs   = flag.String("vttablet-args", "", "extra vttablet flags, space separated")
	skipEmpty    = flag.Bool("skip-empty", false,
		"set VStreamFlags.SkipEmptyTransactions on every stream")
)

func TestMain(m *testing.M) {
	flag.Parse()
	if !*enabled {
		os.Exit(m.Run())
	}
	// The runs compare builds, and turn the shared reader on with
	// -vttablet-args.
	cluster.VttabletSharedBinlogReader = false
	os.Exit(func() int {
		clusterInstance = cluster.NewCluster(cell, "localhost")
		defer clusterInstance.Teardown()

		// A binary log dump per VStream, the dumps of closed VStreams that
		// MySQL has yet to end, and the workload's connections.
		cnfDir, err := os.MkdirTemp("", "vstreamperf")
		if err != nil {
			fmt.Println(err)
			return 1
		}
		defer os.RemoveAll(cnfDir)
		cnf := path.Join(cnfDir, "extra.cnf")
		maxConnections := fmt.Sprintf("max_connections = %d\n", 2**tableCount+500)
		if err := os.WriteFile(cnf, []byte(maxConnections), 0o644); err != nil {
			fmt.Println(err)
			return 1
		}
		if extra := os.Getenv("EXTRA_MY_CNF"); extra != "" {
			cnf = extra + ":" + cnf
		}
		os.Setenv("EXTRA_MY_CNF", cnf)

		if err := clusterInstance.StartTopo(); err != nil {
			fmt.Println(err)
			return 1
		}
		if *tabletArgs != "" {
			clusterInstance.VtTabletExtraArgs = strings.Fields(*tabletArgs)
		}
		keyspace := &cluster.Keyspace{Name: keyspaceName}
		if err := clusterInstance.StartUnshardedKeyspace(*keyspace, 1, false, cell); err != nil {
			fmt.Println(err)
			return 1
		}
		if err := clusterInstance.StartVtgate(); err != nil {
			fmt.Println(err)
			return 1
		}
		return m.Run()
	}())
}
