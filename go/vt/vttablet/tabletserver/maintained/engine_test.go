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
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_flag "vitess.io/vitess/go/internal/flag"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer/testenv"
)

var (
	env *testenv.Env
	vse *vstreamer.Engine
)

func TestMain(m *testing.M) {
	_flag.ParseFlagsForTest()
	exitCode := func() int {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var err error
		env, err = testenv.Init(ctx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%v", err)
			return 1
		}
		defer env.Close()
		vse = vstreamer.NewEngine(env.TabletEnv, env.SrvTopo, env.SchemaEngine, nil, env.Cells[0])
		vse.InitDBConfig(env.KeyspaceName, env.ShardName)
		vse.Open()
		defer vse.Close()
		return m.Run()
	}()
	os.Exit(exitCode)
}

func exec(t *testing.T, queries ...string) {
	t.Helper()
	require.NoError(t, env.Mysqld.ExecuteSuperQueryList(context.Background(), queries))
}

func appConnect(ctx context.Context) (*mysql.Conn, error) {
	cp := env.TabletEnv.Config().DB.AppWithDB()
	return cp.Connect(ctx)
}

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.MinRetryDelay = 50 * time.Millisecond
	cfg.MaxRetryDelay = time.Second
	cfg.MaxReseedDelay = time.Second
	return cfg
}

func newTestEngine(t *testing.T, m Maintainer) *Engine {
	t.Helper()
	e, err := NewEngine(testConfig(), vse, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.Register(m)
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	return e
}

func currentPosition(t *testing.T) replication.Position {
	t.Helper()
	conn, err := appConnect(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	pos, err := conn.PrimaryPosition()
	require.NoError(t, err)
	return pos
}

// waitServing waits until key is serving.
func waitServing(t *testing.T, e *Engine, key Key) {
	t.Helper()
	waitFor(t, e, key, func(s Status) bool { return s.State == StateServing.String() })
}

// waitReason waits until key is not serving, for reason.
func waitReason(t *testing.T, e *Engine, key Key, reason Reason) {
	t.Helper()
	waitFor(t, e, key, func(s Status) bool { return s.Reason == reason })
}

// waitCaughtUp waits until key serves at pos or later, riding out any
// invalidation and reseed on the way.
func waitCaughtUp(t *testing.T, e *Engine, key Key, pos replication.Position) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := e.WaitPosition(ctx, key, pos)
		cancel()
		if err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.FailNow(t, "timed out", "instance %s never caught up with %v: %+v", key, pos, e.Status())
}

func waitFor(t *testing.T, e *Engine, key Key, cond func(Status) bool) {
	t.Helper()
	var last Status
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range e.Status() {
			if s.Key == key.String() {
				last = s
				if cond(s) {
					return
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.FailNow(t, "timed out", "instance %s: last status %+v", key, last)
}

// snapshotCount counts table's rows in a fresh consistent snapshot, and
// returns the snapshot's position.
func snapshotCount(t *testing.T, table string) (int64, replication.Position) {
	t.Helper()
	snap, err := vstreamer.StartSnapshot(t.Context(), env.TabletEnv.Config().DB.FilteredWithDB(), vstreamer.SnapshotOptions{Tables: []string{table}})
	require.NoError(t, err)
	defer snap.Close()
	qr, err := snap.Conns[0].ExecuteFetch("select count(*) from "+table, 1, false)
	require.NoError(t, err)
	n, err := qr.Rows[0][0].ToInt64()
	require.NoError(t, err)
	return n, snap.Position
}

// writer inserts and deletes rows of table until stopped.
type writer struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	n      atomic.Int64
}

func startWriters(t *testing.T, table string, workers int) *writer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &writer{cancel: cancel}
	var next atomic.Int64
	next.Store(1_000_000)
	for range workers {
		w.wg.Go(func() {
			conn, err := appConnect(context.Background())
			if err != nil {
				t.Errorf("connect: %v", err)
				return
			}
			defer conn.Close()
			for ctx.Err() == nil {
				id := next.Add(1)
				qs := []string{
					"begin",
					fmt.Sprintf("insert into %s values (%d, 'x')", table, id),
					fmt.Sprintf("insert into %s values (%d, 'y')", table, id+500_000_000),
				}
				if id%3 == 0 {
					qs = append(qs, fmt.Sprintf("delete from %s where id = %d", table, id+500_000_000))
				}
				qs = append(qs, "commit")
				for _, q := range qs {
					if _, err := conn.ExecuteFetch(q, 0, false); err != nil {
						t.Errorf("%s: %v", q, err)
						return
					}
				}
				w.n.Add(1)
				// Keep the table small enough that snapshot counts stay
				// quick, even under the race detector.
				time.Sleep(time.Millisecond)
			}
		})
	}
	return w
}

func (w *writer) stop() {
	w.cancel()
	w.wg.Wait()
}

// gatedStreamer lets a test hold back the events of a stream.
type gatedStreamer struct {
	inner Streamer
	gate  sync.RWMutex
}

func (g *gatedStreamer) StreamInProcess(ctx context.Context, start replication.Position, filter *binlogdatapb.Filter,
	app throttlerapp.Name, send vstreamer.InProcessSendFunc, options *binlogdatapb.VStreamOptions,
) error {
	return g.inner.StreamInProcess(ctx, start, filter, app, func(evs []*binlogdatapb.VEvent, pos vstreamer.GTIDPositions) error {
		g.gate.RLock()
		defer g.gate.RUnlock()
		return send(evs, pos)
	}, options)
}

// TestEngineFollowsWrites is the oracle: under concurrent writes, the value
// maintained from the stream equals a fresh count at the same GTID position.
func TestEngineFollowsWrites(t *testing.T) {
	exec(t, "create table mt1 (id bigint primary key, v varchar(10))",
		"insert into mt1 values (1, 'a'), (2, 'b'), (3, 'c')")
	t.Cleanup(func() { exec(t, "drop table if exists mt1") })

	w := startWriters(t, "mt1", 4)
	defer w.stop()

	gs := &gatedStreamer{inner: vse}
	e, err := NewEngine(testConfig(), gs, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.Register(&rowCountMaintainer{})
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	key := rowCountSpec{table: "mt1"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt1"}))
	waitServing(t, e, key)

	const samples = 20
	exact := 0
	for range samples {
		// Hold the stream back, so the instance is behind the snapshot
		// taken next and the capture lands on the snapshot's position.
		gs.gate.Lock()
		want, pos := snapshotCount(t, "mt1")
		captured := make(chan Capture, 1)
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			c, err := e.CaptureAt(ctx, key, pos)
			assert.NoError(t, err)
			captured <- c
		}()
		time.Sleep(10 * time.Millisecond)
		gs.gate.Unlock()
		c := <-captured
		if c.Position.Equal(pos) {
			exact++
			assert.Equal(t, want, c.Value, "count at %v", pos)
		}
		time.Sleep(10 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, exact, samples/2, "too few captures landed on a snapshot position")
	w.stop()
	assert.Positive(t, w.n.Load())

	// Once writes stop, the value catches up with the table.
	want, pos := snapshotCount(t, "mt1")
	waitCaughtUp(t, e, key, pos)
	c, err := e.CaptureAt(t.Context(), key, pos)
	require.NoError(t, err)
	assert.Equal(t, want, c.Value)
	t.Logf("%d of %d captures were exact; %d writer transactions", exact, samples, w.n.Load())
}

// TestEngineJoinsLiveStream adds a second table while the first is streamed
// under writes. Restarting the stream for the newcomer must not double-apply
// anything to the first.
func TestEngineJoinsLiveStream(t *testing.T) {
	exec(t, "create table mt2a (id bigint primary key, v varchar(10))",
		"create table mt2b (id bigint primary key, v varchar(10))",
		"insert into mt2b values (1, 'a')")
	t.Cleanup(func() { exec(t, "drop table if exists mt2a", "drop table if exists mt2b") })

	wa := startWriters(t, "mt2a", 2)
	defer wa.stop()
	wb := startWriters(t, "mt2b", 2)
	defer wb.stop()

	e := newTestEngine(t, &rowCountMaintainer{})
	ka, kb := rowCountSpec{table: "mt2a"}.Key(), rowCountSpec{table: "mt2b"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt2a"}))
	waitServing(t, e, ka)
	time.Sleep(200 * time.Millisecond)
	require.NoError(t, e.Add(rowCountSpec{table: "mt2b"}))
	waitServing(t, e, kb)
	time.Sleep(200 * time.Millisecond)
	wa.stop()
	wb.stop()
	// The stream restarts from mt2a's position, so mt2a keeps its value
	// rather than being reseeded.
	assert.EqualValues(t, 1, epochOf(e, ka), "the existing instance was reseeded")

	for _, table := range []string{"mt2a", "mt2b"} {
		key := rowCountSpec{table: table}.Key()
		want, pos := snapshotCount(t, table)
		require.NoError(t, e.WaitPosition(t.Context(), key, pos))
		c, err := e.CaptureAt(t.Context(), key, pos)
		require.NoError(t, err)
		assert.Equal(t, want, c.Value, table)
	}
}

func epochOf(e *Engine, key Key) uint64 {
	e.mu.Lock()
	in := e.instances[key]
	e.mu.Unlock()
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.epoch
}

// TestEngineReseedWhileStreaming reseeds one instance while the stream keeps
// running for another, under writes to both. The reseed is slow, so the
// stream moves past the new seed's position before it is installed; the
// stream must go back for it.
func TestEngineReseedWhileStreaming(t *testing.T) {
	exec(t, "create table mt7a (id bigint primary key, v varchar(10))",
		"create table mt7b (id bigint primary key, v varchar(10))")
	t.Cleanup(func() { exec(t, "drop table if exists mt7a", "drop table if exists mt7b") })
	wa := startWriters(t, "mt7a", 2)
	defer wa.stop()
	wb := startWriters(t, "mt7b", 2)
	defer wb.stop()

	var slow atomic.Bool
	m := &rowCountMaintainer{seedHook: func(ctx context.Context, src *SeedSource) error {
		if slow.Load() && src.Table == "mt7b" {
			time.Sleep(300 * time.Millisecond)
		}
		return nil
	}}
	e := newTestEngine(t, m)
	ka, kb := rowCountSpec{table: "mt7a"}.Key(), rowCountSpec{table: "mt7b"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt7a"}))
	require.NoError(t, e.Add(rowCountSpec{table: "mt7b"}))
	waitServing(t, e, ka)
	waitServing(t, e, kb)

	slow.Store(true)
	e.mu.Lock()
	in := e.instances[kb]
	e.mu.Unlock()
	in.invalidate(ReasonDDL)
	waitFor(t, e, kb, func(s Status) bool { return s.State == StateServing.String() })
	require.EqualValues(t, 2, epochOf(e, kb))
	time.Sleep(200 * time.Millisecond)
	wa.stop()
	wb.stop()

	for _, table := range []string{"mt7a", "mt7b"} {
		key := rowCountSpec{table: table}.Key()
		want, pos := snapshotCount(t, table)
		waitCaughtUp(t, e, key, pos)
		c, err := e.CaptureAt(t.Context(), key, pos)
		require.NoError(t, err)
		assert.Equal(t, want, c.Value, table)
	}
}

func TestEngineTruncateAndAlter(t *testing.T) {
	exec(t, "create table mt3 (id bigint primary key, v varchar(10))",
		"insert into mt3 values (1, 'a'), (2, 'b')")
	t.Cleanup(func() { exec(t, "drop table if exists mt3") })

	e := newTestEngine(t, &rowCountMaintainer{})
	key := rowCountSpec{table: "mt3"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt3"}))
	waitServing(t, e, key)

	check := func(want int64) {
		t.Helper()
		pos := currentPosition(t)
		waitCaughtUp(t, e, key, pos)
		c, err := e.CaptureAt(t.Context(), key, pos)
		require.NoError(t, err)
		assert.Equal(t, want, c.Value)
	}
	check(2)
	exec(t, "truncate table mt3", "insert into mt3 values (5, 'e')")
	check(1)
	exec(t, "alter table mt3 add index iv (v)", "insert into mt3 values (6, 'f')")
	check(2)

	// A column change invalidates an all-columns value, but not this one.
	exec(t, "alter table mt3 add column w int", "insert into mt3 values (7, 'g', 1)")
	check(3)

	// A table swapped in by RENAME replaces it: invalidate, then reseed.
	exec(t, "create table mt3_new (id bigint primary key)", "insert into mt3_new values (1), (2), (3), (4)",
		"rename table mt3 to mt3_old, mt3_new to mt3")
	t.Cleanup(func() { exec(t, "drop table if exists mt3_old") })
	check(4)
}

func TestEngineDropTable(t *testing.T) {
	exec(t, "create table mt4 (id bigint primary key)", "insert into mt4 values (1)")
	e := newTestEngine(t, &rowCountMaintainer{})
	key := rowCountSpec{table: "mt4"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt4"}))
	waitServing(t, e, key)
	exec(t, "drop table mt4")
	// The reseed that follows fails, since the table is gone.
	waitReason(t, e, key, ReasonTableMissing)
	_, err := e.AppliedPosition(key)
	require.Error(t, err)
}

// TestEngineRefusesCascadingFK checks that a table whose rows a cascade can
// change is refused at seed time.
func TestEngineRefusesCascadingFK(t *testing.T) {
	exec(t, "create table mt5p (id bigint primary key)",
		"create table mt5c (id bigint primary key, p bigint, foreign key (p) references mt5p (id) on delete cascade)")
	t.Cleanup(func() { exec(t, "drop table if exists mt5c", "drop table if exists mt5p") })

	e := newTestEngine(t, &rowCountMaintainer{})
	key := rowCountSpec{table: "mt5c"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt5c"}))
	waitReason(t, e, key, ReasonUnsupported)
	for _, s := range e.Status() {
		if s.Key == key.String() {
			assert.Contains(t, s.LastErr, "cascading foreign key")
		}
	}

	// The parent has no cascading key of its own.
	pk := rowCountSpec{table: "mt5p"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt5p"}))
	waitServing(t, e, pk)
}

// TestEngineSeedCancel checks that removing an instance whose seed waits for a
// table lock ends the seed promptly, and that Close does too.
func TestEngineSeedCancel(t *testing.T) {
	exec(t, "create table mt6 (id bigint primary key)")
	t.Cleanup(func() { exec(t, "drop table if exists mt6") })

	holder, err := appConnect(t.Context())
	require.NoError(t, err)
	defer holder.Close()
	_, err = holder.ExecuteFetch("lock tables mt6 write", 0, false)
	require.NoError(t, err)
	defer holder.ExecuteFetch("unlock tables", 0, false)

	cfg := testConfig()
	cfg.LockWaitTimeout = 30 * time.Second
	e, err := NewEngine(cfg, vse, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	started := make(chan struct{})
	e.Register(&rowCountMaintainer{})
	e.Open(topodatapb.TabletType_PRIMARY)
	key := rowCountSpec{table: "mt6"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt6"}))
	close(started)
	time.Sleep(300 * time.Millisecond) // the seed is now waiting for the lock

	begin := time.Now()
	done := make(chan struct{})
	go func() { e.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "Close blocked on a seed waiting for a lock")
	}
	assert.Less(t, time.Since(begin), 10*time.Second)
	_, err = e.AppliedPosition(key)
	require.Error(t, err)
}

func TestConfigValidate(t *testing.T) {
	require.NoError(t, DefaultConfig().Validate())
	for _, mutate := range []func(*Config){
		func(c *Config) { c.LockWaitTimeout = 0 },
		func(c *Config) { c.MaxConcurrentSeeds = 0 },
		func(c *Config) { c.MinRetryDelay = 0 },
		func(c *Config) { c.MaxRetryDelay = c.MinRetryDelay / 2 },
		func(c *Config) { c.MaxStreamFailures = 0 },
	} {
		c := DefaultConfig()
		mutate(&c)
		require.Error(t, c.Validate())
	}
}

// TestEngineRowImages writes from sessions whose binlog_row_image leaves
// values out. The stream reports those row changes as partial, and a value
// that reads no columns, such as a row count, stays exact.
func TestEngineRowImages(t *testing.T) {
	for _, image := range []string{"noblob", "minimal"} {
		t.Run(image, func(t *testing.T) {
			table := "mt_image_" + image
			exec(t, fmt.Sprintf("create table %s (id bigint primary key, v varchar(10), b blob)", table),
				fmt.Sprintf("insert into %s values (1, 'a', 'x'), (2, 'b', 'y')", table))
			t.Cleanup(func() { exec(t, "drop table if exists "+table) })

			var partial atomic.Int64
			e := newTestEngine(t, &rowCountMaintainer{rowHook: func(rc *binlogdatapb.RowChange) {
				if Partial(rc) {
					partial.Add(1)
				}
			}})
			key := rowCountSpec{table: table}.Key()
			require.NoError(t, e.Add(rowCountSpec{table: table}))
			waitServing(t, e, key)

			exec(t, "set @@session.binlog_row_image = "+image,
				fmt.Sprintf("insert into %s values (3, 'c', 'z')", table),
				fmt.Sprintf("update %s set v = 'B' where id = 2", table),
				fmt.Sprintf("delete from %s where id = 1", table),
				"set @@session.binlog_row_image = full")

			want, pos := snapshotCount(t, table)
			waitCaughtUp(t, e, key, pos)
			c, err := e.CaptureAt(t.Context(), key, pos)
			require.NoError(t, err)
			assert.Equal(t, want, c.Value)
			assert.EqualValues(t, 2, want)
			// The update and the delete lack values in either image.
			assert.GreaterOrEqual(t, partial.Load(), int64(2))
		})
	}
}

// TestEngineReopenForTabletType reopens the engine for a new tablet type:
// every instance is reseeded, and one whose maintainer doesn't run on the new
// type waits without a value.
func TestEngineReopenForTabletType(t *testing.T) {
	exec(t, "create table mt7 (id bigint primary key)", "insert into mt7 values (1)")
	t.Cleanup(func() { exec(t, "drop table if exists mt7") })

	e, err := NewEngine(testConfig(), vse, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.ExportStats(servenv.NewExporter("MaintainedReopenTest", "Tablet"))
	e.Register(&rowCountMaintainer{})
	key := rowCountSpec{table: "mt7"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt7"}))
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	waitServing(t, e, key)
	require.EqualValues(t, 1, e.stats.seeds.Get())

	// Opening again for the same type changes nothing.
	e.Open(topodatapb.TabletType_PRIMARY)
	waitServing(t, e, key)
	assert.EqualValues(t, 1, e.stats.seeds.Get())

	e.Open(topodatapb.TabletType_REPLICA)
	waitServing(t, e, key)
	assert.EqualValues(t, 2, e.stats.seeds.Get())
	assert.EqualValues(t, 1, e.stats.invalidations.Counts()[string(ReasonClosed)])

	e.Open(topodatapb.TabletType_RDONLY)
	waitReason(t, e, key, ReasonSeeding)
	time.Sleep(100 * time.Millisecond)
	assert.EqualValues(t, 2, e.stats.seeds.Get())
	assert.Equal(t, map[string]int64{StateSeeding.String(): 1}, e.countByState())
}

// TestEngineStats counts seeds, seed failures and invalidations.
func TestEngineStats(t *testing.T) {
	exec(t, "create table mt8 (id bigint primary key)")
	t.Cleanup(func() { exec(t, "drop table if exists mt8") })

	var fail atomic.Bool
	fail.Store(true)
	e, err := NewEngine(testConfig(), vse, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.ExportStats(servenv.NewExporter("MaintainedStatsTest", "Tablet"))
	e.Register(&rowCountMaintainer{seedHook: func(context.Context, *SeedSource) error {
		if fail.Load() {
			return errors.New("seed refused")
		}
		return nil
	}})
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	key := rowCountSpec{table: "mt8"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt8"}))
	waitReason(t, e, key, ReasonSeedFailed)
	assert.Positive(t, e.stats.seedFailures.Get())
	assert.Equal(t, map[string]int64{StateInvalid.String(): 1}, e.countByState())

	fail.Store(false)
	waitServing(t, e, key)
	assert.EqualValues(t, 1, e.stats.seeds.Get())
	assert.Equal(t, map[string]int64{StateServing.String(): 1}, e.countByState())

	e.Remove(key)
	assert.Equal(t, map[string]int64{string(ReasonRemoved): 1}, e.stats.invalidations.Counts())
	assert.Empty(t, e.countByState())
}

// TestEngineEmptyTransaction checks that a transaction that changes no rows,
// as one committed to skip a GTID is, advances the instance's position
// without breaking the stream: MySQL logs it as GTID, BEGIN and COMMIT query
// events, and vstreamer sends no GTID event for it.
func TestEngineEmptyTransaction(t *testing.T) {
	exec(t, "create table met (id bigint primary key)", "insert into met values (1), (2)")
	t.Cleanup(func() { exec(t, "drop table if exists met") })

	e := newTestEngine(t, &rowCountMaintainer{})
	key := rowCountSpec{table: "met"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "met"}))
	waitServing(t, e, key)

	// The next GTID of this server, committed empty.
	conn, err := appConnect(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	qr, err := conn.ExecuteFetch("select @@server_uuid", 1, false)
	require.NoError(t, err)
	sid := qr.Rows[0][0].ToString()
	before := currentPosition(t)
	var last int64
	for part := range strings.SplitSeq(before.GTIDSet.String(), ",") {
		if part = strings.TrimSpace(part); strings.HasPrefix(part, sid+":") {
			n, err := strconv.ParseInt(part[strings.LastIndexAny(part, ":-")+1:], 10, 64)
			require.NoError(t, err)
			last = n
		}
	}
	gtid := fmt.Sprintf("%s:%d", sid, last+1)
	exec(t, "set gtid_next = '"+gtid+"'", "begin", "commit", "set gtid_next = 'automatic'")
	empty := currentPosition(t)
	require.False(t, empty.Equal(before), "the empty transaction wasn't logged")

	// Nothing else is written, so the instance reaches exactly that position
	// only by applying the empty transaction.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, err := e.CaptureAt(ctx, key, empty)
	require.NoError(t, err)
	assert.True(t, c.Position.Equal(empty), "captured at %v, want %v", c.Position, empty)
	assert.EqualValues(t, 2, c.Value)

	// And the stream carries on.
	exec(t, "insert into met values (3)")
	waitCaughtUp(t, e, key, currentPosition(t))
	waitFor(t, e, key, func(s Status) bool { return s.Value == int64(3) })
}
