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

package vstreamperf

import (
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
)

// markerTable is written between phases, so that MySQL ends the binary log
// dumps of the phase's closed VStreams. No VStream's filter matches it.
const markerTable = "vstreamperf_marker"

// TestVStreamPerTable streams a catch-up workload with one VStream per table,
// then with one VStream for every table, then measures live tails. Each phase
// logs one line of results.
func TestVStreamPerTable(t *testing.T) {
	if !*enabled {
		t.Skip("a benchmark: run with -vstreamperf")
	}
	rates := parseRates(t, *tailRates)
	require.GreaterOrEqual(t, *txnCount, *tableCount, "every table needs a transaction")
	for _, rate := range rates {
		require.GreaterOrEqual(t, rate**tailSeconds, *tableCount, "every table needs a transaction")
	}
	shard := clusterInstance.Keyspaces[0].Shards[0]
	b := &bench{t: t, primary: shard.PrimaryTablet(), replica: shard.Replica()}
	b.createTables()
	vtgateAddr := fmt.Sprintf("%s:%d", clusterInstance.Hostname, clusterInstance.VtgateGrpcPort)
	conn, err := vtgateconn.Dial(t.Context(), vtgateAddr)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	b.conn = conn
	b.procs = processes(t, b.replica)

	startPos := b.gtidExecuted()
	start := time.Now()
	rowsByTable := b.write(*txnCount, 0)
	t.Logf("workload: %d transactions of %d rows in %v", *txnCount, *rowsPerTxn,
		time.Since(start).Round(time.Millisecond))
	b.quiesce()

	for pass := range *passes {
		label := fmt.Sprintf("per-table pass %d", pass+1)
		if pass == 0 && *passes > 1 {
			label += " (warm-up)"
		}
		t.Logf("%s: %s", label, b.catchUp(startPos, rowsByTable, false))
		b.quiesce()
	}
	t.Logf("single stream: %s", b.catchUp(startPos, rowsByTable, true))
	b.quiesce()
	for _, rate := range rates {
		t.Logf("live tail at %d txn/s: %s", rate, b.liveTail(rate))
		b.quiesce()
	}
}

func parseRates(t *testing.T, list string) []int {
	var rates []int
	for field := range strings.SplitSeq(list, ",") {
		rate, err := strconv.Atoi(strings.TrimSpace(field))
		require.NoError(t, err, list)
		require.Positive(t, rate, list)
		rates = append(rates, rate)
	}
	return rates
}

func tableName(i int) string {
	return fmt.Sprintf("t%04d", i)
}

// tableFilter is a CDC client's filter for one table.
func tableFilter(i int) *binlogdatapb.Filter {
	return &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
		Match:  tableName(i),
		Filter: "select * from " + tableName(i),
	}}}
}

// bench holds a run's cluster handles.
type bench struct {
	t                *testing.T
	primary, replica *cluster.Vttablet
	conn             *vtgateconn.VTGateConn
	procs            map[string]int
}

// createTables creates the tables through VTGate.
func (b *bench) createTables() {
	params := clusterInstance.GetVTParams(keyspaceName)
	g, gctx := errgroup.WithContext(b.t.Context())
	g.SetLimit(8)
	ddls := []string{fmt.Sprintf(
		"create table %s (id bigint not null auto_increment, primary key (id))", markerTable)}
	for i := range *tableCount {
		ddls = append(ddls, fmt.Sprintf("create table %s (id bigint not null auto_increment, "+
			"ts bigint not null, payload varbinary(%d), primary key (id))",
			tableName(i), *payloadBytes))
	}
	for _, ddl := range ddls {
		g.Go(func() error {
			c, err := mysql.Connect(gctx, &params)
			if err != nil {
				return err
			}
			defer c.Close()
			_, err = c.ExecuteFetch(ddl, 0, false)
			return err
		})
	}
	require.NoError(b.t, g.Wait())
}

// primaryParams connects to the primary's mysqld directly, so that writes
// cost VTGate nothing.
func (b *bench) primaryParams() mysql.ConnParams {
	return mysql.ConnParams{
		Uname:      "vt_dba",
		DbName:     "vt_" + keyspaceName,
		UnixSocket: path.Join(b.primary.VttabletProcess.Directory, "mysql.sock"),
	}
}

// write writes txns transactions, one table after another, at rate
// transactions per second when rate is positive, else as fast as the writers
// go, and returns the rows written to each table. Each row's ts column holds
// its insert time in Unix nanoseconds.
func (b *bench) write(txns, rate int) []int64 {
	params := b.primaryParams()
	payload := strings.Repeat("x", *payloadBytes)
	var next atomic.Int64
	start := time.Now()
	g, gctx := errgroup.WithContext(b.t.Context())
	for range *writers {
		g.Go(func() error {
			c, err := mysql.Connect(gctx, &params)
			if err != nil {
				return err
			}
			defer c.Close()
			var sql strings.Builder
			for {
				i := int(next.Add(1)) - 1
				if i >= txns {
					return nil
				}
				if rate > 0 {
					due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
					select {
					case <-time.After(time.Until(due)):
					case <-gctx.Done():
						return gctx.Err()
					}
				}
				sql.Reset()
				fmt.Fprintf(&sql, "insert into %s (ts, payload) values ", tableName(i%*tableCount))
				now := strconv.FormatInt(time.Now().UnixNano(), 10)
				for r := range *rowsPerTxn {
					if r > 0 {
						sql.WriteString(", ")
					}
					sql.WriteString("(" + now + ", '" + payload + "')")
				}
				if _, err := c.ExecuteFetch(sql.String(), 0, false); err != nil {
					return err
				}
			}
		})
	}
	require.NoError(b.t, g.Wait())
	rowsByTable := make([]int64, *tableCount)
	for i := range txns {
		rowsByTable[i%*tableCount] += int64(*rowsPerTxn)
	}
	return rowsByTable
}

func (b *bench) gtidExecuted() string {
	qr, err := b.primary.VttabletProcess.QueryTabletWithContext(b.t.Context(),
		"select @@global.gtid_executed", keyspaceName, false)
	require.NoError(b.t, err)
	return "MySQL56/" + strings.ReplaceAll(qr.Rows[0][0].ToString(), "\n", "")
}

// quiesce waits until the replica has no vstream, no binary log dump, and
// every transaction, so that a phase's teardown doesn't land in the next one.
// MySQL ends the dump of a closed connection only when it next sends it an
// event, so it writes marker transactions until the dumps are gone.
func (b *bench) quiesce() {
	ctx := b.t.Context()
	require.Eventually(b.t, func() bool {
		count, ok := b.replica.VttabletProcess.GetVars()["VStreamerCount"].(float64)
		return ok && count == 0
	}, 2*time.Minute, 100*time.Millisecond, "the replica's vstreams did not end")

	params := b.primaryParams()
	c, err := mysql.Connect(ctx, &params)
	require.NoError(b.t, err)
	defer c.Close()
	marker := fmt.Sprintf("insert into %s values ()", markerTable)
	dumps := "select count(*) from information_schema.processlist where command like 'Binlog Dump%'"
	require.Eventually(b.t, func() bool {
		if _, err := c.ExecuteFetch(marker, 0, false); err != nil {
			return false
		}
		qr, err := b.replica.VttabletProcess.QueryTabletWithContext(ctx, dumps,
			keyspaceName, false)
		return err == nil && qr.Rows[0][0].ToString() == "0"
	}, 2*time.Minute, time.Second, "the replica's binary log dumps did not end")

	caughtUp := fmt.Sprintf("select gtid_subset('%s', @@global.gtid_executed)",
		strings.TrimPrefix(b.gtidExecuted(), "MySQL56/"))
	require.Eventually(b.t, func() bool {
		qr, err := b.replica.VttabletProcess.QueryTabletWithContext(ctx, caughtUp,
			keyspaceName, false)
		return err == nil && qr.Rows[0][0].ToString() == "1"
	}, 10*time.Minute, 100*time.Millisecond, "the replica did not catch up")
}

// result is one measured phase.
type result struct {
	streams int
	// txns is the transactions each stream scanned.
	txns         int
	rows, events int64
	// done is when every stream had its last row, from the start of the phase.
	done time.Duration
	// write and drain are, in a live tail, the time spent writing and the time
	// from the last write until every stream had its last row.
	write, drain time.Duration
	cpu          map[string]time.Duration
	lag          []time.Duration
}

func (r result) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "streams=%d rows=%d done=%v rows/s=%.0f scanned/s=%.0f client-events=%d",
		r.streams, r.rows, r.done.Round(time.Millisecond), float64(r.rows)/r.done.Seconds(),
		float64(r.streams*r.txns)/r.done.Seconds(), r.events)
	if r.write > 0 {
		fmt.Fprintf(&b, " write=%v drain=%v",
			r.write.Round(time.Millisecond), r.drain.Round(time.Millisecond))
	}
	for _, name := range slices.Sorted(maps.Keys(r.cpu)) {
		fmt.Fprintf(&b, " cpu-%s=%.1fs", name, r.cpu[name].Seconds())
	}
	if len(r.lag) > 0 {
		lag := slices.Sorted(slices.Values(r.lag))
		pct := func(p float64) time.Duration {
			return lag[int(p*float64(len(lag)-1))].Round(time.Millisecond)
		}
		fmt.Fprintf(&b, " lag-p50=%v lag-p99=%v lag-max=%v", pct(0.5), pct(0.99), pct(1))
	}
	return b.String()
}

// stream is one VStream's progress.
type stream struct {
	filter     *binlogdatapb.Filter
	want       int64
	rows       atomic.Int64
	events     atomic.Int64
	eventsBase int64
	finished   atomic.Int64 // Unix nanoseconds of the last expected row.
	// pos is the position of the last VGTID event.
	pos atomic.Pointer[replication.Position]
	// lag is appended to by the stream's goroutine, and read after it ends.
	lag []time.Duration
}

// catchUp streams the workload from startPos, with one VStream per table, or
// with one VStream for every table when single is set.
func (b *bench) catchUp(startPos string, rowsByTable []int64, single bool) result {
	var streams []*stream
	if single {
		var total int64
		for _, n := range rowsByTable {
			total += n
		}
		filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/^t[0-9]+$"}}}
		streams = []*stream{{filter: filter, want: total}}
	} else {
		for i, n := range rowsByTable {
			streams = append(streams, &stream{filter: tableFilter(i), want: n})
		}
	}
	return b.runStreams(startPos, streams, *txnCount, 0)
}

// liveTail attaches one VStream per table at the current position, then
// writes for tailSeconds at rate, and measures each row's delay from its
// insert to its delivery.
func (b *bench) liveTail(rate int) result {
	txns := rate * *tailSeconds
	streams := make([]*stream, *tableCount)
	for i := range streams {
		// One transaction per table proves that its stream is attached.
		streams[i] = &stream{filter: tableFilter(i), want: int64(*rowsPerTxn)}
	}
	for i := range txns {
		streams[i%*tableCount].want += int64(*rowsPerTxn)
	}
	return b.runStreams(b.gtidExecuted(), streams, txns, rate)
}

// runStreams runs the streams from pos until each has its expected rows.
// With rate set, it first writes one transaction per table and waits for
// every stream to get it, then measures from there while it writes txns
// transactions at rate.
func (b *bench) runStreams(pos string, streams []*stream, txns, rate int) result {
	ctx, cancel := context.WithTimeout(b.t.Context(), *phaseTimeout)
	defer cancel()
	vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{{
		Keyspace: keyspaceName, Shard: "0", Gtid: pos,
	}}}
	flags := &vtgatepb.VStreamFlags{HeartbeatInterval: 1, SkipEmptyTransactions: *skipEmpty}

	var wg sync.WaitGroup
	var doneCount atomic.Int64
	allDone := make(chan struct{})
	errs := make(chan error, len(streams))
	var measuring atomic.Bool
	finished := func() {
		if doneCount.Add(1) == int64(len(streams)) {
			close(allDone)
		}
	}
	cpuBefore := cpuTimes(b.t, b.procs)
	start := time.Now()
	for _, s := range streams {
		wg.Go(func() {
			err := b.receive(ctx, s, vgtid, flags, rate > 0, &measuring, finished)
			if err != nil && ctx.Err() == nil {
				errs <- err
			}
		})
	}
	var attachRows int64
	if rate > 0 {
		b.attach(ctx, errs, streams)
		attachRows = int64(*tableCount * *rowsPerTxn)
		for _, s := range streams {
			s.eventsBase = s.events.Load()
		}
		cpuBefore = cpuTimes(b.t, b.procs)
		start = time.Now()
	}
	measuring.Store(true)
	var write time.Duration
	if rate > 0 {
		b.write(txns, rate)
		write = time.Since(start)
	}
	select {
	case <-allDone:
	case err := <-errs:
		require.NoError(b.t, err)
	case <-ctx.Done():
		require.FailNow(b.t, "the streams did not finish", "after %v", *phaseTimeout)
	}
	cpuAfter := cpuTimes(b.t, b.procs)
	cancel()
	wg.Wait()

	res := result{streams: len(streams), txns: txns, write: write, cpu: map[string]time.Duration{}}
	for name, before := range cpuBefore {
		res.cpu[name] = cpuAfter[name] - before
	}
	for _, s := range streams {
		res.rows += s.rows.Load()
		res.events += s.events.Load() - s.eventsBase
		res.done = max(res.done, time.Unix(0, s.finished.Load()).Sub(start))
		res.lag = append(res.lag, s.lag...)
	}
	res.rows -= attachRows
	if write > 0 {
		res.drain = max(res.done-write, 0)
		require.Len(b.t, res.lag, int(res.rows), "a lag for each row written while measuring")
	}
	return res
}

// attach writes one transaction per table, and waits until every stream has
// its row and has read past the last of those transactions, so that none
// still scans them once the measured writes start.
func (b *bench) attach(ctx context.Context, errs <-chan error, streams []*stream) {
	b.write(*tableCount, 0)
	attached, err := replication.DecodePosition(b.gtidExecuted())
	require.NoError(b.t, err)
	b.waitFor(ctx, errs, func() bool {
		return !slices.ContainsFunc(streams, func(s *stream) bool {
			pos := s.pos.Load()
			return s.rows.Load() < int64(*rowsPerTxn) || pos == nil || !pos.AtLeast(attached)
		})
	})
}

// receive reads one VStream until ctx ends, and calls finished when the
// stream has its expected rows. With live set, it records each row's lag
// while measuring is set.
func (b *bench) receive(ctx context.Context, s *stream, vgtid *binlogdatapb.VGtid,
	flags *vtgatepb.VStreamFlags, live bool, measuring *atomic.Bool, finished func(),
) error {
	reader, err := b.conn.VStream(ctx, topodatapb.TabletType_REPLICA, vgtid, s.filter, flags)
	if err != nil {
		return err
	}
	for {
		events, err := reader.Recv()
		if err != nil {
			return err
		}
		now := time.Now()
		s.events.Add(int64(len(events)))
		for _, ev := range events {
			if live && ev.Type == binlogdatapb.VEventType_VGTID && !measuring.Load() {
				pos, err := replication.DecodePosition(ev.Vgtid.ShardGtids[0].Gtid)
				if err != nil {
					return err
				}
				s.pos.Store(&pos)
			}
			if ev.Type != binlogdatapb.VEventType_ROW {
				continue
			}
			if live && measuring.Load() {
				for _, rc := range ev.RowEvent.RowChanges {
					inserted, err := insertTime(rc.After)
					if err != nil {
						return err
					}
					s.lag = append(s.lag, now.Sub(time.Unix(0, inserted)))
				}
			}
			rows := s.rows.Add(int64(len(ev.RowEvent.RowChanges)))
			if rows >= s.want && s.finished.CompareAndSwap(0, now.UnixNano()) {
				finished()
			}
		}
	}
}

// waitFor waits until condition holds, failing on a stream error or when ctx
// ends.
func (b *bench) waitFor(ctx context.Context, errs <-chan error, condition func() bool) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case err := <-errs:
			require.NoError(b.t, err)
		case <-ctx.Done():
			require.FailNow(b.t, "the streams did not attach", "after %v", *phaseTimeout)
		case <-ticker.C:
		}
	}
}

// insertTime returns a row's ts column. The table's columns are id, ts and
// payload.
func insertTime(row *querypb.Row) (int64, error) {
	if row == nil || len(row.Lengths) < 2 {
		return 0, fmt.Errorf("row without a ts column: %v", row)
	}
	ts := row.Values[row.Lengths[0] : row.Lengths[0]+row.Lengths[1]]
	return strconv.ParseInt(string(ts), 10, 64)
}

// processes returns the pids of the processes whose CPU time a phase reports.
func processes(t *testing.T, replica *cluster.Vttablet) map[string]int {
	pgrep := func(pattern string) int {
		out, err := exec.Command("pgrep", "-f", pattern).Output()
		require.NoError(t, err, pattern)
		pid, err := strconv.Atoi(strings.Fields(string(out))[0])
		require.NoError(t, err)
		return pid
	}
	pidFile := path.Join(replica.VttabletProcess.Directory, "mysql.pid")
	data, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	mysqld, err := strconv.Atoi(strings.TrimSpace(string(data)))
	require.NoError(t, err)
	return map[string]int{
		"vttablet": pgrep("vttablet.*--tablet-path " + replica.Alias + " "),
		"vtgate":   pgrep(fmt.Sprintf("vtgate.*--port %d ", clusterInstance.VtgateProcess.Port)),
		"mysqld":   mysqld,
	}
}

// cpuTimes returns the CPU time of each process, and of this one as client.
func cpuTimes(t *testing.T, procs map[string]int) map[string]time.Duration {
	times := map[string]time.Duration{}
	for name, pid := range procs {
		out, err := exec.Command("ps", "-o", "time=", "-p", strconv.Itoa(pid)).Output()
		require.NoError(t, err, name)
		times[name] = parseCPUTime(t, strings.TrimSpace(string(out)))
	}
	var usage syscall.Rusage
	require.NoError(t, syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	times["client"] = time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
	return times
}

// parseCPUTime parses ps's time column: [[dd-]hh:]mm:ss[.ss].
func parseCPUTime(t *testing.T, s string) time.Duration {
	var d time.Duration
	if days, rest, ok := strings.Cut(s, "-"); ok {
		n, err := strconv.Atoi(days)
		require.NoError(t, err, s)
		d += time.Duration(n) * 24 * time.Hour
		s = rest
	}
	parts := strings.Split(s, ":")
	secs, err := strconv.ParseFloat(parts[len(parts)-1], 64)
	require.NoError(t, err, s)
	d += time.Duration(secs * float64(time.Second))
	unit := time.Minute
	for i := len(parts) - 2; i >= 0; i-- {
		n, err := strconv.Atoi(parts[i])
		require.NoError(t, err, s)
		d += time.Duration(n) * unit
		unit *= 60
	}
	return d
}
