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
	t.Helper()
	cfg := testConfig()
	// Each chunk reads one batch.
	cfg.SeedChunkDuration, cfg.SeedBatchRows = time.Nanosecond, batch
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

// TestEngineChunkedSeedUnderWrites seeds a table in about 30 chunks while
// writers insert, delete and move rows all over its key range, so row
// changes land in the value, in the newest chunk, across the two, and above
// both. The sum of the keys maintained must equal a fresh one at the same
// position: during the writes and once they stop.
func TestEngineChunkedSeedUnderWrites(t *testing.T) {
	exec(t, "create table mt20 (id bigint primary key, b varchar(10))", "set cte_max_recursion_depth = 100000",
		"insert into mt20 with recursive s(n) as (select 1 union all select n + 1 from s where n < 20000) select n, 'x' from s")
	t.Cleanup(func() { exec(t, "drop table if exists mt20") })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var txns atomic.Int64
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for w := range 3 {
			wg.Go(func() {
				conn, err := appConnect(context.Background())
				//nolint:testifylint // require cannot end the test from a goroutine
				if !assert.NoError(t, err) {
					return
				}
				defer conn.Close()
				rng := rand.New(rand.NewPCG(20, uint64(w)))
				id := func() int { return 1 + rng.IntN(25000) }
				for ctx.Err() == nil {
					var q string
					switch rng.IntN(4) {
					case 0:
						q = fmt.Sprintf("insert ignore into mt20 values (%d, 'i')", id())
					case 1:
						q = fmt.Sprintf("delete from mt20 where id = %d", id())
					default:
						// Moves a row, often to another chunk.
						q = fmt.Sprintf("update ignore mt20 set id = %d where id = %d", id(), id())
					}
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

	// Each chunk restarts the stream, which the race detector slows most.
	batch := 97
	if race.Enabled {
		batch = 397
	}
	gs := &gatedStreamer{inner: vse}
	e := newChunkEngine(t, "MaintainedChunkedWritesTest", gs, batch)
	key := rowCountSpec{table: "mt20"}.Key()
	before := txns.Load()
	require.NoError(t, e.Add(rowCountSpec{table: "mt20"}))
	waitFor(t, e, key, func(s Status) bool { return s.Reason == ReasonCopying && s.CopiedThrough != "" })
	waitServing(t, e, key)
	chunks, during := e.stats.seedChunks.Get(), txns.Load()-before
	assert.Greater(t, chunks, int64(15000/batch))
	assert.Greater(t, during, int64(200), "too few writes during the seed")

	// Under writes: hold the stream back while a snapshot is taken, so the
	// capture lands on the snapshot's position.
	exact := 0
	for range 10 {
		gs.gate.Lock()
		want, pos := snapshotSum(t, "mt20", "id")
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
	checkSum(t, e, key, "mt20", "id")
	t.Logf("%d chunks; %d writer transactions during the seed, %d in all; %d exact captures", chunks, during, txns.Load(), exact)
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

// TestEngineChunkedSeedFallsBack: a table whose key doesn't lead with an
// integer column is seeded from one snapshot.
func TestEngineChunkedSeedFallsBack(t *testing.T) {
	exec(t, "create table mt22 (k varchar(10) primary key)", "insert into mt22 values ('a'), ('bb'), ('ccc')")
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
