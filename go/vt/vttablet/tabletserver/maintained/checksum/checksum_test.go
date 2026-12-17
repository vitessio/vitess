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

package checksum

import (
	"context"
	"fmt"
	"math/rand/v2"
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
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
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

// tapStreamer lets a test hold back a stream's events, and counts the row
// changes it passes on.
type tapStreamer struct {
	gate        sync.RWMutex
	rows        atomic.Int64
	partialJSON atomic.Int64
	partial     atomic.Int64
}

func (s *tapStreamer) StreamInProcess(ctx context.Context, start replication.Position, filter *binlogdatapb.Filter,
	app throttlerapp.Name, send vstreamer.InProcessSendFunc, options *binlogdatapb.VStreamOptions,
) error {
	return vse.StreamInProcess(ctx, start, filter, app, func(evs []*binlogdatapb.VEvent, pos vstreamer.GTIDPositions) error {
		s.gate.RLock()
		defer s.gate.RUnlock()
		for _, ev := range evs {
			if ev.Type != binlogdatapb.VEventType_ROW {
				continue
			}
			for _, rc := range ev.RowEvent.RowChanges {
				s.rows.Add(1)
				if maintained.Partial(rc) {
					s.partial.Add(1)
				}
				if rc.JsonPartialValues != nil && !emptyBitmap(rc.JsonPartialValues) {
					s.partialJSON.Add(1)
				}
			}
		}
		return send(evs, pos)
	}, options)
}

func emptyBitmap(b *binlogdatapb.RowChange_Bitmap) bool {
	for _, c := range b.Cols {
		if c != 0 {
			return false
		}
	}
	return true
}

func testConfig() maintained.Config {
	cfg := maintained.DefaultConfig()
	cfg.MinRetryDelay = 50 * time.Millisecond
	cfg.MaxRetryDelay = time.Second
	cfg.MaxReseedDelay = time.Second
	return cfg
}

func newEngine(t *testing.T, m maintained.Maintainer, streamer maintained.Streamer) *maintained.Engine {
	t.Helper()
	e, err := maintained.NewEngine(testConfig(), streamer, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.Register(m)
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	return e
}

func status(e *maintained.Engine, key maintained.Key) (maintained.Status, bool) {
	for _, s := range e.Status() {
		if s.Key == key.String() {
			return s, true
		}
	}
	return maintained.Status{}, false
}

func waitFor(t *testing.T, e *maintained.Engine, key maintained.Key, cond func(maintained.Status) bool) maintained.Status {
	t.Helper()
	var last maintained.Status
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if s, ok := status(e, key); ok {
			last = s
			if cond(s) {
				return s
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.FailNow(t, "timed out", "instance %s: last status %+v", key, last)
	return last
}

func waitServing(t *testing.T, e *maintained.Engine, key maintained.Key) maintained.Status {
	t.Helper()
	return waitFor(t, e, key, func(s maintained.Status) bool { return s.State == maintained.StateServing.String() })
}

// freshSeed seeds a checksum of table from a new consistent snapshot, as the
// engine would, and returns it with the snapshot's position.
func freshSeed(t *testing.T, m *Maintainer, spec Spec) (Snapshot, replication.Position) {
	t.Helper()
	v, pos := freshValue(t, m, spec)
	return v.Snapshot().(Snapshot), pos
}

// freshValue is freshSeed's value itself.
func freshValue(t *testing.T, m *Maintainer, spec Spec) (maintained.Value, replication.Position) {
	t.Helper()
	snap, err := vstreamer.StartSnapshot(t.Context(), env.TabletEnv.Config().DB.FilteredWithDB(), vstreamer.SnapshotOptions{Tables: []string{spec.Table}})
	require.NoError(t, err)
	defer snap.Close()
	for _, q := range rowhash.SessionQueries {
		_, err := snap.Conns[0].ExecuteFetch(q, 0, false)
		require.NoError(t, err)
	}
	v, err := m.Seed(t.Context(), spec, &maintained.SeedSource{Table: spec.Table, Position: snap.Position, Conn: snap.Conns[0]})
	require.NoError(t, err)
	return v, snap.Position
}

// checkOracle compares the checksum maintained from the stream with fresh
// seeds at the same positions, while writes run. It holds the stream back
// while it takes each snapshot, so the capture lands on the snapshot's
// position.
func checkOracle(t *testing.T, e *maintained.Engine, m *Maintainer, ts *tapStreamer, spec Spec, samples int) {
	t.Helper()
	key := spec.Key()
	exact := 0
	for range samples {
		ts.gate.Lock()
		want, pos := freshSeed(t, m, spec)
		captured := make(chan maintained.Capture, 1)
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c, err := e.CaptureAt(ctx, key, pos)
			assert.NoError(t, err)
			captured <- c
		}()
		time.Sleep(10 * time.Millisecond)
		ts.gate.Unlock()
		c := <-captured
		if c.Position.Equal(pos) {
			exact++
			require.Equal(t, want, c.Value, "checksum at %v", pos)
		}
	}
	assert.GreaterOrEqual(t, exact, samples/2, "too few captures landed on a snapshot position")
}

// finalCheck waits for the stream to catch up once writes stop, and compares
// it with a fresh seed.
func finalCheck(t *testing.T, e *maintained.Engine, m *Maintainer, spec Spec) Snapshot {
	t.Helper()
	key := spec.Key()
	want, pos := freshSeed(t, m, spec)
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		c, err := e.CaptureAt(ctx, key, pos)
		cancel()
		if err == nil {
			if c.Position.Equal(pos) {
				require.Equal(t, want, c.Value)
				return want
			}
			// Past pos already: take a newer seed to compare with.
			want, pos = freshSeed(t, m, spec)
		}
		require.True(t, time.Now().Before(deadline), "never caught up: %+v", e.Status())
		time.Sleep(10 * time.Millisecond)
	}
}

// writers runs fn on its own connection, in each of n workers, until stopped.
type writers struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	n      atomic.Int64
}

func startWriters(t *testing.T, n int, sessionQueries []string, fn func(rng *rand.Rand, worker int, conn *mysql.Conn) error) *writers {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &writers{cancel: cancel}
	for worker := range n {
		w.wg.Go(func() {
			cp := env.TabletEnv.Config().DB.AppWithDB()
			conn, err := cp.Connect(context.Background())
			if err != nil {
				t.Errorf("connect: %v", err)
				return
			}
			defer conn.Close()
			for _, q := range sessionQueries {
				if _, err := conn.ExecuteFetch(q, 0, false); err != nil {
					t.Errorf("%s: %v", q, err)
					return
				}
			}
			rng := rand.New(rand.NewPCG(uint64(worker), 42))
			for ctx.Err() == nil {
				if err := fn(rng, worker, conn); err != nil {
					t.Errorf("worker %d: %v", worker, err)
					return
				}
				w.n.Add(1)
				time.Sleep(writerPause)
			}
		})
	}
	t.Cleanup(w.stop)
	return w
}

func (w *writers) stop() {
	w.cancel()
	w.wg.Wait()
}

func execTxn(conn *mysql.Conn, queries ...string) error {
	queries = append(append([]string{"begin"}, queries...), "commit")
	for _, q := range queries {
		if _, err := conn.ExecuteFetch(q, 0, false); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	return nil
}

// TestChecksumMatrix is the type-matrix oracle: under concurrent inserts,
// updates and deletes of every supported type, the checksum maintained from
// the stream equals a fresh seed at the same position.
func TestChecksumMatrix(t *testing.T) {
	defs := []string{"id bigint primary key"}
	for _, c := range rowImageMatrix {
		defs = append(defs, c.name+" "+c.def)
	}
	exec(t, "create table cm ("+strings.Join(defs, ", ")+")")
	t.Cleanup(func() { exec(t, "drop table if exists cm") })

	row := func(rng *rand.Rand, id int) string {
		vals := []string{strconv.Itoa(id)}
		for _, c := range rowImageMatrix {
			if rng.IntN(8) == 0 {
				vals = append(vals, "null")
			} else {
				vals = append(vals, c.values[rng.IntN(len(c.values))])
			}
		}
		return "(" + strings.Join(vals, ", ") + ")"
	}
	seedRng := rand.New(rand.NewPCG(7, 7))
	for id := range 20 {
		exec(t, "insert into cm values "+row(seedRng, id))
	}

	cm := &countingMaintainer{Maintainer: NewMaintainer()}
	m := cm.Maintainer
	ts := &tapStreamer{}
	e := newEngine(t, cm, ts)
	key := Spec{Table: "cm"}.Key()
	require.NoError(t, e.Add(Spec{Table: "cm"}))
	st := waitServing(t, e, key)
	assert.Equal(t, CoverageFull, st.Value.(Snapshot).Coverage)

	// Each worker owns the ids congruent to it, so workers never deadlock.
	const workers = 4
	w := startWriters(t, workers, nil, func(rng *rand.Rand, worker int, conn *mysql.Conn) error {
		id := func() int { return 1000 + rng.IntN(50)*workers + worker }
		c := rowImageMatrix[rng.IntN(len(rowImageMatrix))]
		return execTxn(conn,
			"replace into cm values "+row(rng, id()),
			fmt.Sprintf("update cm set %s = %s where id = %d", c.name, c.values[rng.IntN(len(c.values))], id()),
			fmt.Sprintf("update cm set %s = null where id = %d", c.name, id()),
			fmt.Sprintf("delete from cm where id = %d", id()),
		)
	})
	checkOracle(t, e, m, ts, Spec{Table: "cm"}, 20)
	w.stop()
	assert.Positive(t, w.n.Load())
	final := finalCheck(t, e, m, Spec{Table: "cm"})
	assert.EqualValues(t, 1, cm.seeds.Load(), "the checksum was reseeded")
	t.Logf("%d writer transactions, %d row changes; final %+v", w.n.Load(), ts.rows.Load(), final)
}

// jsonDoc returns a random JSON document whose keys come from a small set,
// so random paths often hit.
func jsonDoc(rng *rand.Rand, depth int) string {
	scalar := func() string {
		switch rng.IntN(7) {
		case 0:
			return strconv.Itoa(rng.IntN(2000) - 1000)
		case 1:
			return strconv.FormatFloat(rng.NormFloat64()*1e3, 'g', -1, 64)
		case 2:
			return `"` + []string{"", "x", "é😀", `q\"t`, "long string value"}[rng.IntN(5)] + `"`
		case 3:
			return []string{"true", "false", "null"}[rng.IntN(3)]
		case 4:
			return "18446744073709551615"
		default:
			return strconv.Itoa(rng.IntN(10))
		}
	}
	if depth == 0 || rng.IntN(3) == 0 {
		return scalar()
	}
	if rng.IntN(2) == 0 {
		n := rng.IntN(4)
		items := make([]string, n)
		for i := range items {
			items[i] = jsonDoc(rng, depth-1)
		}
		return "[" + strings.Join(items, ", ") + "]"
	}
	var members []string
	for _, k := range []string{"a", "b", "c", "arr"} {
		if rng.IntN(3) != 0 {
			v := jsonDoc(rng, depth-1)
			if k == "arr" {
				v = "[" + jsonDoc(rng, 0) + ", " + jsonDoc(rng, depth-1) + "]"
			}
			members = append(members, `"`+k+`": `+v)
		}
	}
	return "{" + strings.Join(members, ", ") + "}"
}

// jsonUpdate returns a random partial update of column j.
func jsonUpdate(rng *rand.Rand) string {
	paths := []string{"$.a", "$.b", "$.c", "$.a.b", "$.b.c", "$.arr[0]", "$.arr[1]", "$.arr[5]", "$.a[0]", "$[0]", "$[1]", "$.c.arr[0]"}
	path := func() string { return "'" + paths[rng.IntN(len(paths))] + "'" }
	val := func() string { return "cast(" + sqltypes.EncodeStringSQL(jsonDoc(rng, 2)) + " as json)" }
	switch rng.IntN(7) {
	case 0:
		return "json_set(j, " + path() + ", " + val() + ")"
	case 1:
		return "json_replace(j, " + path() + ", " + val() + ")"
	case 2:
		return "json_remove(j, " + path() + ")"
	case 3:
		return "json_set(j, " + path() + ", " + val() + ", " + path() + ", " + val() + ")"
	case 4:
		return "json_array_append(j, '$.arr', " + val() + ")"
	case 5:
		return "json_array_insert(j, '$.arr[0]', " + val() + ")"
	default:
		return "json_insert(j, " + path() + ", " + val() + ")"
	}
}

// TestChecksumPartialJSON is the PARTIAL_JSON oracle: fuzzed documents
// updated in place under binlog_row_value_options=PARTIAL_JSON, whose diffs
// the checksum applies in Go.
func TestChecksumPartialJSON(t *testing.T) {
	exec(t, "create table cj (id bigint primary key, j json, k json, v varchar(10))")
	t.Cleanup(func() { exec(t, "drop table if exists cj") })
	seedRng := rand.New(rand.NewPCG(3, 3))
	for id := range 40 {
		exec(t, fmt.Sprintf("insert into cj values (%d, %s, %s, 'x')", id,
			sqltypes.EncodeStringSQL(jsonDoc(seedRng, 3)), sqltypes.EncodeStringSQL(jsonDoc(seedRng, 1))))
	}

	cm := &countingMaintainer{Maintainer: NewMaintainer()}
	m := cm.Maintainer
	ts := &tapStreamer{}
	e := newEngine(t, cm, ts)
	key := Spec{Table: "cj"}.Key()
	require.NoError(t, e.Add(Spec{Table: "cj"}))
	waitServing(t, e, key)

	const workers = 4
	w := startWriters(t, workers, []string{"set @@session.binlog_row_value_options = 'PARTIAL_JSON'"},
		func(rng *rand.Rand, worker int, conn *mysql.Conn) error {
			id := rng.IntN(10)*workers + worker
			qs := []string{fmt.Sprintf("update cj set j = %s where id = %d", jsonUpdate(rng), id)}
			switch rng.IntN(6) {
			case 0:
				qs = append(qs, fmt.Sprintf("update cj set j = %s, k = json_set(k, '$.a', %d), v = 'y' where id = %d", jsonUpdate(rng), rng.IntN(9), id))
			case 1:
				qs = append(qs, fmt.Sprintf("update cj set j = %s where id = %d", sqltypes.EncodeStringSQL(jsonDoc(rng, 3)), id))
			case 2:
				qs = append(qs, fmt.Sprintf("update cj set v = 'z' where id = %d", id))
			}
			return execTxn(conn, qs...)
		})
	checkOracle(t, e, m, ts, Spec{Table: "cj"}, 20)
	w.stop()
	final := finalCheck(t, e, m, Spec{Table: "cj"})
	// A diff that failed to apply would have reseeded.
	assert.EqualValues(t, 1, cm.seeds.Load(), "the checksum was reseeded")
	assert.Positive(t, ts.partialJSON.Load(), "no row change carried a partial JSON value")
	t.Logf("%d writer transactions, %d row changes, %d with partial JSON; final %+v",
		w.n.Load(), ts.rows.Load(), ts.partialJSON.Load(), final)
}

// TestChecksumNoBlob writes from a NOBLOB session to a table with BLOB, TEXT
// and JSON columns. The full checksum can't take those row images, so it is
// reseeded with partial coverage, and then follows them exactly.
func TestChecksumNoBlob(t *testing.T) {
	exec(t, "create table cn (id bigint primary key, v varchar(10), b blob, x text, j json)",
		"insert into cn values (1, 'a', 'b1', 'x1', '{\"a\": 1}'), (2, 'b', 'b2', 'x2', '[1]')")
	t.Cleanup(func() { exec(t, "drop table if exists cn") })

	m := NewMaintainer()
	ts := &tapStreamer{}
	e := newEngine(t, m, ts)
	key := Spec{Table: "cn"}.Key()
	require.NoError(t, e.Add(Spec{Table: "cn"}))
	st := waitServing(t, e, key)
	require.Equal(t, CoverageFull, st.Value.(Snapshot).Coverage)

	noBlob := []string{"set @@session.binlog_row_image = 'noblob'"}
	exec(t, append(noBlob, "update cn set v = 'B' where id = 2", "set @@session.binlog_row_image = 'full'")...)
	st = waitFor(t, e, key, func(s maintained.Status) bool {
		return s.State == maintained.StateServing.String() && s.Value.(Snapshot).Coverage == CoveragePartial
	})
	assert.Equal(t, []string{"b", "x", "j"}, st.Value.(Snapshot).ExcludedColumns)

	const workers = 3
	w := startWriters(t, workers, noBlob, func(rng *rand.Rand, worker int, conn *mysql.Conn) error {
		id := 100 + rng.IntN(20)*workers + worker
		return execTxn(conn,
			fmt.Sprintf("replace into cn values (%d, 'n%d', 'blob', 'text', '{}')", id, rng.IntN(9)),
			fmt.Sprintf("update cn set v = 'u%d' where id = %d", rng.IntN(9), id),
			fmt.Sprintf("update cn set b = 'changed', x = 'changed' where id = %d", id),
			fmt.Sprintf("delete from cn where id = %d", 100+rng.IntN(20)*workers+worker),
		)
	})
	checkOracle(t, e, m, ts, Spec{Table: "cn"}, 10)
	w.stop()
	finalCheck(t, e, m, Spec{Table: "cn"})
	assert.Positive(t, ts.partial.Load())
}

// TestChecksumMinimal writes from a MINIMAL session: the before image holds
// only the key, so the checksum can't take it, and is reseeded.
func TestChecksumMinimal(t *testing.T) {
	exec(t, "create table cmin (id bigint primary key, v varchar(10))", "insert into cmin values (1, 'a'), (2, 'b')")
	t.Cleanup(func() { exec(t, "drop table if exists cmin") })

	m := &countingMaintainer{Maintainer: NewMaintainer()}
	e := newEngine(t, m, vse)
	key := Spec{Table: "cmin"}.Key()
	require.NoError(t, e.Add(Spec{Table: "cmin"}))
	waitServing(t, e, key)
	require.EqualValues(t, 1, m.seeds.Load())

	exec(t, "set @@session.binlog_row_image = 'minimal'", "update cmin set v = 'B' where id = 2", "set @@session.binlog_row_image = 'full'")
	st := waitFor(t, e, key, func(s maintained.Status) bool {
		return m.seeds.Load() >= 2 && s.State == maintained.StateServing.String()
	})
	assert.Equal(t, CoverageFull, st.Value.(Snapshot).Coverage, "MINIMAL must not switch to partial coverage")
	finalCheck(t, e, m.Maintainer, Spec{Table: "cmin"})
}

// TestChecksumMinimalLoop checks that a session that keeps logging MINIMAL
// row images can't keep reseeding the checksum: each quick invalidation
// doubles the wait for the next seed, and once the writes stop, the checksum
// serves again and follows the table exactly.
func TestChecksumMinimalLoop(t *testing.T) {
	exec(t, "create table cml (id bigint primary key, v int)", "insert into cml values (1, 0), (2, 0), (3, 0)")
	t.Cleanup(func() { exec(t, "drop table if exists cml") })

	cfg := testConfig()
	cfg.StableAfter = time.Minute
	cfg.MaxReseedDelay = 400 * time.Millisecond
	m := &countingMaintainer{Maintainer: NewMaintainer()}
	e, err := maintained.NewEngine(cfg, vse, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.Register(m)
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	key := Spec{Table: "cml"}.Key()
	require.NoError(t, e.Add(Spec{Table: "cml"}))
	waitServing(t, e, key)

	w := startWriters(t, 1, []string{"set @@session.binlog_row_image = 'minimal'"}, func(rng *rand.Rand, _ int, conn *mysql.Conn) error {
		_, err := conn.ExecuteFetch(fmt.Sprintf("update cml set v = v + 1 where id = %d", 1+rng.IntN(3)), 0, false)
		return err
	})
	waitFor(t, e, key, func(s maintained.Status) bool { return s.Reason == maintained.ReasonRowImage })
	time.Sleep(3 * time.Second)
	st, _ := status(e, key)
	w.stop()
	seeds := m.seeds.Load()
	t.Logf("%d writes, %d seeds; status %+v", w.n.Load(), seeds, st)
	// The delays run 50ms, 100ms, 200ms, then 400ms: about ten seeds in 3s,
	// where every write would otherwise reseed.
	assert.LessOrEqual(t, seeds, int64(16), "the checksum kept reseeding")
	assert.Greater(t, w.n.Load(), 4*seeds, "too few writes to tell")
	assert.Greater(t, st.QuickInvalidations, 2)

	waitServing(t, e, key)
	finalCheck(t, e, m.Maintainer, Spec{Table: "cml"})
}

// countingMaintainer counts the seeds of a Maintainer.
type countingMaintainer struct {
	*Maintainer
	seeds atomic.Int64
}

func (m *countingMaintainer) Seed(ctx context.Context, spec maintained.Spec, src *maintained.SeedSource) (maintained.Value, error) {
	m.seeds.Add(1)
	return m.Maintainer.Seed(ctx, spec, src)
}

// TestChecksumRefusesGeometry checks that a table with a column the row hash
// can't hash is never served.
func TestChecksumRefusesGeometry(t *testing.T) {
	exec(t, "create table cg (id bigint primary key, g geometry)")
	t.Cleanup(func() { exec(t, "drop table if exists cg") })
	m := NewMaintainer()
	e := newEngine(t, m, vse)
	key := Spec{Table: "cg"}.Key()
	require.NoError(t, e.Add(Spec{Table: "cg"}))
	st := waitFor(t, e, key, func(s maintained.Status) bool { return s.Reason == maintained.ReasonUnsupported })
	assert.Contains(t, st.LastErr, "column g")
}
