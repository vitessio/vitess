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
)

func newRefreshEngine(t *testing.T, name string, interval time.Duration, batch int) *Engine {
	t.Helper()
	cfg := testConfig()
	cfg.RefreshInterval = interval
	if batch > 0 {
		cfg.SeedChunkDuration, cfg.SeedBatchRows = time.Nanosecond, batch
	} else {
		cfg.SeedChunkDuration = 0
	}
	return newStatsEngine(t, name, cfg, vse, scanSumMaintainer{})
}

func refreshes(e *Engine, result string) int64 {
	return e.stats.refreshes.Counts()[result]
}

func waitRefreshes(t *testing.T, e *Engine, key Key, result string, n int64) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for refreshes(e, result) < n {
		if time.Now().After(deadline) {
			require.FailNow(t, "timed out", "%s refreshes: %v; status %+v", result, e.stats.refreshes.Counts(), statusOf(e, key))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRefreshFindsDrift: a write the binlog doesn't show leaves the value
// wrong until a refresh, which replaces it and counts a mismatch. The
// instance serves throughout.
func TestRefreshFindsDrift(t *testing.T) {
	for _, tc := range []struct {
		name  string
		batch int
	}{{"whole", 0}, {"chunked", 7}} {
		t.Run(tc.name, func(t *testing.T) {
			table := "mtr_" + tc.name
			firstColumn[table] = "id"
			exec(t, "create table "+table+" (id bigint primary key)",
				"insert into "+table+" with recursive s(n) as (select 1 union all select n + 1 from s where n < 100) select n from s")
			t.Cleanup(func() { exec(t, "drop table if exists "+table) })
			e := newRefreshEngine(t, "MaintainedRefreshDriftTest_"+tc.name, 0, tc.batch)
			key := rowCountSpec{table: table}.Key()
			require.NoError(t, e.Add(rowCountSpec{table: table}))
			waitServing(t, e, key)
			checkSum(t, e, key, table, "id")

			exec(t, "set sql_log_bin = 0", "insert into "+table+" values (1000)", "set sql_log_bin = 1")
			exec(t, "insert into "+table+" values (2000)")
			want, pos := snapshotSum(t, table, "id")
			waitCaughtUp(t, e, key, pos)
			c, err := e.CaptureAt(t.Context(), key, pos)
			require.NoError(t, err)
			assert.Equal(t, want-1000, c.Value, "the value misses the write the binlog doesn't show")

			require.NoError(t, e.Refresh(key))
			// Serving throughout: a write keeps both instances moving.
			mismatches := refreshes(e, refreshMismatch)
			for refreshes(e, refreshMismatch) == mismatches {
				st := statusOf(e, key)
				require.Equal(t, StateServing.String(), st.State)
				exec(t, "insert ignore into "+table+" values (3000)")
				time.Sleep(10 * time.Millisecond)
			}
			assert.Equal(t, refreshMismatch, statusOf(e, key).LastRefresh)
			checkSum(t, e, key, table, "id")
		})
	}
}

// TestRefreshUnderWrites: refreshes back to back, chunked, under writes that
// move rows across chunks, all match, and leave the value exact.
func TestRefreshUnderWrites(t *testing.T) {
	exec(t, "create table mtrw (id bigint primary key, b varchar(10))", "set cte_max_recursion_depth = 100000",
		"insert into mtrw with recursive s(n) as (select 1 union all select n + 1 from s where n < 3000) select n, 'x' from s")
	t.Cleanup(func() { exec(t, "drop table if exists mtrw") })
	firstColumn["mtrw"] = "id"

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var txns atomic.Int64
	for w := range 2 {
		wg.Go(func() {
			conn, err := appConnect(context.Background())
			//nolint:testifylint // require cannot end the test from a goroutine
			if !assert.NoError(t, err) {
				return
			}
			defer conn.Close()
			rng := rand.New(rand.NewPCG(30, uint64(w)))
			id := func() int { return 1 + rng.IntN(4000) }
			for ctx.Err() == nil {
				var q string
				switch rng.IntN(3) {
				case 0:
					q = fmt.Sprintf("insert ignore into mtrw values (%d, 'i')", id())
				case 1:
					q = fmt.Sprintf("delete from mtrw where id = %d", id())
				default:
					q = fmt.Sprintf("update ignore mtrw set id = %d where id = %d", id(), id())
				}
				if _, err := conn.ExecuteFetch(q, 0, false); !assert.NoError(t, err, q) {
					return
				}
				txns.Add(1)
			}
		})
	}
	stop := func() { cancel(); wg.Wait() }
	defer stop()

	e := newRefreshEngine(t, "MaintainedRefreshWritesTest", time.Nanosecond, 101)
	key := rowCountSpec{table: "mtrw"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mtrw"}))
	waitServing(t, e, key)
	before, mismatched, failed := refreshes(e, refreshMatch), refreshes(e, refreshMismatch), refreshes(e, refreshFailed)
	waitRefreshes(t, e, key, refreshMatch, before+20)
	stop()
	assert.Equal(t, mismatched, refreshes(e, refreshMismatch))
	assert.Equal(t, failed, refreshes(e, refreshFailed))
	checkSum(t, e, key, "mtrw", "id")
	t.Logf("refreshes %v, %d writer transactions", e.stats.refreshes.Counts(), txns.Load())
}
