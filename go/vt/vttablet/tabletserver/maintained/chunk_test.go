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
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/race"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
)

// scanSumMaintainer seeds keySum values, the sum of the tables' first
// column, through SeedSource.Scan, so it can be seeded in chunks.
type scanSumMaintainer struct{ keySumMaintainer }

func (scanSumMaintainer) Seed(ctx context.Context, _ Spec, src *SeedSource) (Value, error) {
	v := &keySum{}
	err := src.Scan(ctx, []string{"1 * " + firstColumn[src.Table]}, func(row []sqltypes.Value) error {
		n, err := row[0].ToInt64()
		v.sum += n
		return err
	})
	return v, err
}

// firstColumn names each test table's first column.
var firstColumn = map[string]string{"mt20": "id", "mt21": "a", "mt22": "length(k)"}

func newChunkEngine(t *testing.T, name string, streamer Streamer, batch int) *Engine {
	return newChunkEngineBuffer(t, name, streamer, batch, DefaultConfig().SeedChunkBuffer)
}

func newChunkEngineBuffer(t *testing.T, name string, streamer Streamer, batch, buffer int) *Engine {
	return newChunkEngineMode(t, name, streamer, batch, seedMode{buffer: buffer})
}

// seedMode is how a chunked seed's later chunks take their snapshots.
type seedMode struct {
	// buffer is Config.SeedChunkBuffer; zero restarts the stream for
	// every chunk.
	buffer int
	// lock sets Config.LockChunks.
	lock bool
	// widen pauses each lock-free snapshot, so that its window between
	// low and high holds transactions.
	widen bool
	// groupCommit delays each binlog group commit and writes from more
	// connections, so GTIDs stay owned, and commits share groups, while
	// lock-free snapshots are taken.
	groupCommit bool
}

func newChunkEngineMode(t *testing.T, name string, streamer Streamer, batch int, mode seedMode) *Engine {
	t.Helper()
	cfg := testConfig()
	// Each chunk reads one batch.
	cfg.SeedChunkDuration, cfg.SeedBatchRows, cfg.SeedChunkBuffer, cfg.LockChunks = time.Nanosecond, batch, mode.buffer, mode.lock
	return newStatsEngine(t, name, cfg, streamer, scanSumMaintainer{})
}

// snapshotSum sums column over table in a fresh snapshot.
func snapshotSum(t *testing.T, table, column string) (int64, replication.Position) {
	t.Helper()
	snap, err := vstreamer.StartSnapshot(t.Context(), env.TabletEnv.Config().DB.FilteredWithDB(), vstreamer.SnapshotOptions{Tables: []string{table}})
	require.NoError(t, err)
	defer snap.Close()
	qr, err := snap.Conns[0].ExecuteFetch(fmt.Sprintf("select cast(coalesce(sum(%s), 0) as signed) from %s", column, table), 1, false)
	require.NoError(t, err)
	n, err := qr.Rows[0][0].ToInt64()
	require.NoError(t, err)
	return n, snap.Position
}

// checkSum waits until key's value reaches a fresh snapshot of table, and
// compares the two.
func checkSum(t *testing.T, e *Engine, key Key, table, column string) {
	t.Helper()
	want, pos := snapshotSum(t, table, column)
	waitCaughtUp(t, e, key, pos)
	c, err := e.CaptureAt(t.Context(), key, pos)
	require.NoError(t, err)
	if c.Position.Equal(pos) {
		assert.Equal(t, want, c.Value)
		return
	}
	// Past pos already, so nothing is writing: compare with now.
	want, pos = snapshotSum(t, table, column)
	waitCaughtUp(t, e, key, pos)
	c, err = e.CaptureAt(t.Context(), key, pos)
	require.NoError(t, err)
	require.True(t, c.Position.Equal(pos))
	assert.Equal(t, want, c.Value)
}

// TestEngineChunkedSeedUnderWrites: a chunked seed of a table that writers
// change throughout, with inserts, deletes, and updates that move rows
// between chunks, must give the same sum as a snapshot at the same position.
func TestEngineChunkedSeedUnderWrites(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode seedMode
	}{
		// Lock-free snapshots, with windows that hold transactions.
		{"lock-free", seedMode{buffer: DefaultConfig().SeedChunkBuffer, widen: true}},
		{"lock-free-group-commit", seedMode{buffer: DefaultConfig().SeedChunkBuffer, groupCommit: true}},
		{"locked", seedMode{buffer: DefaultConfig().SeedChunkBuffer, lock: true}},
		// Without a buffer, every chunk takes a locked snapshot and
		// restarts the stream.
		{"restarts", seedMode{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec(t, "create table mt20 (id bigint primary key, b varchar(10))", "set cte_max_recursion_depth = 100000",
				"insert into mt20 with recursive s(n) as (select 1 union all select n + 1 from s where n < 20000) select n, 'x' from s")
			t.Cleanup(func() { exec(t, "drop table if exists mt20") })
			batch := 97
			if tc.mode.buffer == 0 {
				// To find a GTID position, MySQL reads the binlog file
				// that holds it from the start: keep restarts quick.
				exec(t, "flush binary logs")
				if race.Enabled {
					batch = 397
				}
			}
			chunkedSeedUnderWrites(t, "mt20", "id", batch, 15000/batch, tc.mode, func(rng *rand.Rand) string {
				id := func() int { return 1 + rng.IntN(25000) }
				switch rng.IntN(4) {
				case 0:
					return fmt.Sprintf("insert ignore into mt20 values (%d, 'i')", id())
				case 1:
					return fmt.Sprintf("delete from mt20 where id = %d", id())
				default:
					// Moves a row, often to another chunk.
					return fmt.Sprintf("update ignore mt20 set id = %d where id = %d", id(), id())
				}
			})
		})
	}
}

// TestEngineChunkedSeedKeyTypes runs the same test with chunk keys of other
// types. Each table's first column, n, is what the test sums; k, the key,
// is a function of n, so writers can insert, delete and move rows by n.
func TestEngineChunkedSeedKeyTypes(t *testing.T) {
	for _, tc := range []struct {
		name, column string
		// key returns the key for n, an SQL expression. Where a
		// collation makes several keys equal, rand() picks one, so the
		// stream sees all of them.
		key func(n string) string
	}{{
		// UUIDs, in either case.
		name:   "uuid_ci",
		column: "varchar(36) collate utf8mb4_0900_ai_ci",
		key: func(n string) string {
			return fmt.Sprintf("if(rand() < 0.5, upper(%[1]s), %[1]s)", "insert(insert(insert(insert(md5("+n+"), 9, 0, '-'), 14, 0, '-'), 19, 0, '-'), 24, 0, '-')")
		},
	}, {
		// PAD SPACE, with trailing spaces and accents that compare equal.
		name:   "general_ci",
		column: "varchar(40) collate utf8mb4_general_ci",
		key: func(n string) string {
			return fmt.Sprintf("concat(if(rand() < 0.5, 'é', 'E'), md5(%[1]s), if(%[1]s %% 3 = 0, '  ', ''))", n)
		},
	}, {
		name:   "char_bin",
		column: "char(36) collate utf8mb4_bin",
		key:    func(n string) string { return fmt.Sprintf("concat(md5(%[1]s), if(%[1]s %% 4 = 0, ' ', ''))", n) },
	}, {
		// Some values end in zero bytes, which the binlog leaves out.
		name:   "binary16",
		column: "binary(16)",
		key: func(n string) string {
			return fmt.Sprintf("if(%[1]s %% 5 = 0, substr(unhex(md5(%[1]s)), 1, 14), unhex(md5(%[1]s)))", n)
		},
	}, {
		name:   "datetime6",
		column: "datetime(6)",
		key: func(n string) string {
			return fmt.Sprintf("timestampadd(microsecond, conv(substr(md5(%s), 1, 10), 16, 10), '2000-01-01')", n)
		},
	}, {
		name:   "decimal",
		column: "decimal(20,4)",
		key:    func(n string) string { return fmt.Sprintf("conv(substr(md5(%s), 1, 12), 16, 10) / 10000 - 1e10", n) },
	}} {
		t.Run(tc.name, func(t *testing.T) {
			table := "mtk_" + tc.name
			firstColumn[table] = "n"
			exec(t, "drop table if exists "+table, "create table "+table+" (n bigint not null, k "+tc.column+", primary key (k))",
				"set cte_max_recursion_depth = 100000",
				"insert ignore into "+table+" with recursive s(n) as (select 1 union all select n + 1 from s where n < 4000) select n, "+tc.key("n")+" from s")
			t.Cleanup(func() { exec(t, "drop table if exists "+table) })
			chunkedSeedUnderWrites(t, table, "n", 53, 2000/53, seedMode{buffer: DefaultConfig().SeedChunkBuffer, widen: true}, func(rng *rand.Rand) string {
				n := func() string { return strconv.Itoa(1 + rng.IntN(5000)) }
				// A key without rand(), so that MySQL can look it up.
				where := func(n string) string { return strings.ReplaceAll(tc.key(n), "rand()", "0") }
				switch rng.IntN(4) {
				case 0:
					m := n()
					return fmt.Sprintf("insert ignore into %s values (%s, %s)", table, m, tc.key(m))
				case 1:
					return fmt.Sprintf("delete from %s where k = %s", table, where(n()))
				default:
					// Moves a row, often to another chunk.
					return fmt.Sprintf("update ignore %s set k = %s where k = %s", table, tc.key(n()), where(n()))
				}
			})
		})
	}
}

// chunkedSeedUnderWrites seeds table in chunks of batch rows while three
// writers run write's statements, and checks the instance's sum of column
// against snapshots, at the snapshots' positions.
func chunkedSeedUnderWrites(t *testing.T, table, column string, batch, minChunks int, mode seedMode, write func(*rand.Rand) string) {
	t.Helper()
	var touched, windows atomic.Int64
	if mode.widen || mode.groupCommit {
		pause := func() {}
		if mode.widen {
			pause = func() { time.Sleep(3 * time.Millisecond) }
		}
		t.Cleanup(SetLockFreeHooksForTesting(pause, func(n, _ int) {
			windows.Add(1)
			touched.Add(int64(n))
		}))
	}
	writers := 3
	if mode.groupCommit {
		writers = 12
		exec(t, "set global binlog_group_commit_sync_delay = 2000")
		t.Cleanup(func() { exec(t, "set global binlog_group_commit_sync_delay = 0") })
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var txns atomic.Int64
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for w := range writers {
			wg.Go(func() {
				conn, err := appConnect(context.Background())
				//nolint:testifylint // require cannot end the test from a goroutine
				if !assert.NoError(t, err) {
					return
				}
				defer conn.Close()
				rng := rand.New(rand.NewPCG(20, uint64(w)))
				for ctx.Err() == nil {
					q := write(rng)
					if _, err := conn.ExecuteFetch(q, 0, false); !assert.NoError(t, err, q) {
						return
					}
					txns.Add(1)
				}
			})
		}
		wg.Wait()
	}()
	stop := func() { cancel(); <-done }
	defer stop()

	gs := &gatedStreamer{inner: vse}
	e := newChunkEngineMode(t, "MaintainedChunkedWritesTest_"+strings.NewReplacer("/", "_", "-", "_").Replace(t.Name()), gs, batch, mode)
	key := rowCountSpec{table: table}.Key()
	before := txns.Load()
	require.NoError(t, e.Add(rowCountSpec{table: table}))
	waitFor(t, e, key, func(s Status) bool { return s.Reason == ReasonCopying && s.CopiedThrough != "" })
	waitServing(t, e, key)
	chunks, during := e.stats.seedChunks.Get(), txns.Load()-before
	restarts := e.stats.chunkRestarts.Get()
	assert.Greater(t, chunks, int64(minChunks))
	lockFree, fallbacks := e.stats.chunkSnapshots.Counts()["lock-free"], e.stats.chunkSnapshots.Counts()["fallback"]
	switch {
	case mode.buffer > 0 && !mode.lock:
		// Every chunk but the first; a fallback is rare, and still exact.
		assert.Greater(t, lockFree, (chunks-1)*9/10, "lock-free chunks")
	default:
		assert.Zero(t, lockFree, "lock-free chunks")
	}
	if mode.widen || mode.groupCommit {
		assert.Positive(t, touched.Load(), "rows the lock-free windows left out")
	}
	switch {
	case mode.buffer > 0:
		assert.Zero(t, restarts, "chunks that restarted the stream")
	default:
		// All but the first.
		assert.Equal(t, chunks-1, restarts)
	}
	assert.Greater(t, during, int64(200), "too few writes during the seed")

	// Under writes: hold the stream back while a snapshot is taken, so the
	// capture lands on the snapshot's position.
	exact := 0
	for range 10 {
		gs.gate.Lock()
		want, pos := snapshotSum(t, table, column)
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
		if c := <-captured; c.Position.Equal(pos) {
			exact++
			assert.Equal(t, want, c.Value, "sum at %v", pos)
		}
	}
	assert.GreaterOrEqual(t, exact, 5)
	stop()
	checkSum(t, e, key, table, column)
	t.Logf("%d chunks, %d restarts, %d lock-free, %d fallbacks, %d rows left out by %d windows; %d writer transactions during the seed, %d in all; %d exact captures",
		chunks, restarts, lockFree, fallbacks, touched.Load(), windows.Load(), during, txns.Load(), exact)
}

// TestEngineChunkedSeedCompositeKey: with a composite key, a chunk must end
// between values of its leading column, also when one value has more rows
// than a batch.
func TestEngineChunkedSeedCompositeKey(t *testing.T) {
	exec(t, "create table mt21 (a int, b int, primary key (a, b))",
		"insert into mt21 with recursive s(n) as (select 0 union all select n + 1 from s where n < 999) select n div 50, n mod 50 from s",
		// One value with far more rows than a batch.
		"insert into mt21 with recursive s(n) as (select 0 union all select n + 1 from s where n < 299) select 7, 100 + n from s")
	t.Cleanup(func() { exec(t, "drop table if exists mt21") })
	e := newChunkEngine(t, "MaintainedChunkedCompositeTest", vse, 30)
	key := rowCountSpec{table: "mt21"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt21"}))
	waitServing(t, e, key)
	assert.Greater(t, e.stats.seedChunks.Get(), int64(10))
	checkSum(t, e, key, "mt21", "a")
	exec(t, "insert into mt21 values (3, 1000)", "delete from mt21 where a = 19 and b < 10")
	checkSum(t, e, key, "mt21", "a")
}

// TestEngineChunkedSeedFallsBack: a table whose key Go can't order as MySQL
// does, here text in latin1, is seeded from one snapshot.
func TestEngineChunkedSeedFallsBack(t *testing.T) {
	exec(t, "create table mt22 (k varchar(10) character set latin1 primary key)", "insert into mt22 values ('a'), ('bb'), ('ccc')")
	t.Cleanup(func() { exec(t, "drop table if exists mt22") })
	e := newChunkEngine(t, "MaintainedChunkedFallbackTest", vse, 2)
	key := rowCountSpec{table: "mt22"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt22"}))
	st := waitServingStatus(t, e, key)
	assert.EqualValues(t, 6, st.Value)
	assert.Zero(t, e.stats.seedChunks.Get())
}

func waitServingStatus(t *testing.T, e *Engine, key Key) Status {
	t.Helper()
	waitServing(t, e, key)
	return statusOf(e, key)
}

func TestConfigValidateChunks(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SeedChunkDuration = -time.Second
	require.ErrorContains(t, cfg.Validate(), "seed chunk duration")
	cfg = DefaultConfig()
	cfg.SeedBatchRows = 1
	require.ErrorContains(t, cfg.Validate(), "seed batch rows")
	cfg.SeedChunkDuration = 0
	assert.NoError(t, cfg.Validate(), "no batches without chunks")
}

// TestEngineLockFreeChunkNoBlob: writers with binlog_row_image NOBLOB log
// before images without a blob column, so a lock-free chunk whose window
// holds one can't know that row's state at low. It takes a locked snapshot
// instead, and the seed is still exact.
func TestEngineLockFreeChunkNoBlob(t *testing.T) {
	rows := 20000
	if race.Enabled {
		// Each fallback waits for the stream, which lags far behind the
		// writers under the race detector.
		rows = 4000
	}
	exec(t, "create table mt24 (id bigint primary key, note blob)", "set cte_max_recursion_depth = 100000",
		fmt.Sprintf("insert into mt24 with recursive s(n) as (select 1 union all select n + 1 from s where n < %d) select n, 'x' from s", rows))
	t.Cleanup(func() { exec(t, "drop table if exists mt24") })
	firstColumn["mt24"] = "id"
	var touched atomic.Int64
	t.Cleanup(SetLockFreeHooksForTesting(func() { time.Sleep(3 * time.Millisecond) }, func(n, _ int) { touched.Add(int64(n)) }))

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for w := range 3 {
		wg.Go(func() {
			conn, err := appConnect(context.Background())
			//nolint:testifylint // require cannot end the test from a goroutine
			if !assert.NoError(t, err) {
				return
			}
			defer conn.Close()
			_, err = conn.ExecuteFetch("set session binlog_row_image = 'NOBLOB'", 0, false)
			//nolint:testifylint // require cannot end the test from a goroutine
			if !assert.NoError(t, err) {
				return
			}
			rng := rand.New(rand.NewPCG(24, uint64(w)))
			for ctx.Err() == nil {
				id := 1 + rng.IntN(rows*5/4)
				var q string
				switch rng.IntN(3) {
				case 0:
					q = fmt.Sprintf("insert ignore into mt24 values (%d, 'i')", id)
				case 1:
					q = fmt.Sprintf("delete from mt24 where id = %d", id)
				default:
					// Its before image lacks note, as a delete's does.
					q = fmt.Sprintf("update mt24 set note = 'u%d' where id = %d", rng.IntN(100), id)
				}
				if _, err := conn.ExecuteFetch(q, 0, false); !assert.NoError(t, err, q) {
					return
				}
			}
		})
	}

	batch := 97
	if race.Enabled {
		batch = 397
	}
	e := newChunkEngineMode(t, "MaintainedLockFreeNoBlobTest", vse, batch, seedMode{buffer: DefaultConfig().SeedChunkBuffer, widen: true})
	key := rowCountSpec{table: "mt24"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt24"}))
	waitServing(t, e, key)
	counts := e.stats.chunkSnapshots.Counts()
	assert.Positive(t, counts["fallback"], "chunks that fell back to a locked snapshot")
	cancel()
	wg.Wait()
	checkSum(t, e, key, "mt24", "id")
	t.Logf("%d chunks: %d lock-free, %d fallbacks; %d rows left out", e.stats.seedChunks.Get(), counts["lock-free"], counts["fallback"], touched.Load())
}
