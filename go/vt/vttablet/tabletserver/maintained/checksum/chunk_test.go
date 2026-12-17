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
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/sqlerror"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer/testenv"
)

// TestChecksumChunkedSeed is the oracle for chunked seeds: a bucketed
// checksum of a table with a composite key, seeded in many chunks while
// writers insert, update, delete and move rows across the key range, equals
// a fresh seed from one snapshot at the same position.
func TestChecksumChunkedSeed(t *testing.T) {
	exec(t, "create table ccs (id bigint, sub int, v varchar(20), primary key (id, sub))",
		"set cte_max_recursion_depth = 100000",
		"insert into ccs with recursive s(n) as (select 0 union all select n + 1 from s where n < 5999) select n div 3 - 500, n mod 3, 'x' from s")
	t.Cleanup(func() { exec(t, "drop table if exists ccs") })
	id := func(rng *rand.Rand) int { return -500 + rng.IntN(2200) }

	w := startWriters(t, 3, nil, func(rng *rand.Rand, _ int, conn *mysql.Conn) error {
		var q string
		switch rng.IntN(4) {
		case 0:
			q = fmt.Sprintf("insert ignore into ccs values (%d, %d, 'i%d')", id(rng), rng.IntN(3), rng.IntN(100))
		case 1:
			q = fmt.Sprintf("update ccs set v = 'u%d' where id between %d and %d", rng.IntN(100), id(rng), id(rng)+5)
		case 2:
			// Moves rows to another bucket and chunk, mostly.
			q = fmt.Sprintf("update ignore ccs set id = %d where id = %d", id(rng), id(rng))
		default:
			q = fmt.Sprintf("delete from ccs where id = %d", id(rng))
		}
		err := execTxn(conn, q)
		if sqlErr, ok := errors.AsType[*sqlerror.SQLError](err); ok && sqlErr.Number() == sqlerror.ERLockDeadlock {
			// The writers' row moves can deadlock each other; MySQL
			// rolled the loser back.
			return nil
		}
		return err
	})

	cfg := testConfig()
	cfg.SeedChunkDuration, cfg.SeedBatchRows = time.Nanosecond, 37
	m := NewMaintainer()
	ts := &tapStreamer{}
	e, err := maintained.NewEngine(cfg, ts, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.Register(m)
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)

	spec := Spec{Table: "ccs", BucketWidth: 64}
	before := w.n.Load()
	require.NoError(t, e.Add(spec))
	waitFor(t, e, spec.Key(), func(s maintained.Status) bool { return s.Reason == maintained.ReasonCopying })
	waitServing(t, e, spec.Key())
	during := w.n.Load() - before
	assert.Greater(t, during, int64(50), "too few writes during the seed")

	checkOracle(t, e, m, ts, spec, 10)
	w.stop()
	final := finalCheck(t, e, m, spec)
	t.Logf("%d writer transactions during the seed; %d rows in %d buckets", during, final.Rows, len(final.Buckets))
}

// TestChecksumChunkedSeedUUIDKey is the same oracle for a table keyed by
// UUID strings in a case-insensitive collation, in either case, so that the
// stream must order text as MySQL does.
func TestChecksumChunkedSeedUUIDKey(t *testing.T) {
	uuid := func(n string) string {
		return fmt.Sprintf("if(rand() < 0.5, upper(%[1]s), %[1]s)", "insert(insert(insert(insert(md5("+n+"), 9, 0, '-'), 14, 0, '-'), 19, 0, '-'), 24, 0, '-')")
	}
	exec(t, "create table ccu (k varchar(36) collate utf8mb4_0900_ai_ci primary key, n int, v varchar(20))",
		"set cte_max_recursion_depth = 100000",
		"insert ignore into ccu with recursive s(n) as (select 1 union all select n + 1 from s where n < 8000) select "+uuid("n")+", n, 'x' from s")
	t.Cleanup(func() { exec(t, "drop table if exists ccu") })
	n := func(rng *rand.Rand) string { return strconv.Itoa(1 + rng.IntN(10000)) }
	// A key without rand(), so that MySQL can look it up.
	where := func(n string) string { return strings.ReplaceAll(uuid(n), "rand()", "0") }

	w := startWriters(t, 3, nil, func(rng *rand.Rand, _ int, conn *mysql.Conn) error {
		var q string
		switch rng.IntN(4) {
		case 0:
			m := n(rng)
			q = fmt.Sprintf("insert ignore into ccu values (%s, %s, 'i%d')", uuid(m), m, rng.IntN(100))
		case 1:
			q = fmt.Sprintf("update ccu set v = 'u%d' where k = %s", rng.IntN(100), where(n(rng)))
		case 2:
			// Moves a row, often to another chunk, and maybe changes its
			// key's case.
			q = fmt.Sprintf("update ignore ccu set k = %s where k = %s", uuid(n(rng)), where(n(rng)))
		default:
			q = "delete from ccu where k = " + where(n(rng))
		}
		err := execTxn(conn, q)
		if sqlErr, ok := errors.AsType[*sqlerror.SQLError](err); ok && sqlErr.Number() == sqlerror.ERLockDeadlock {
			return nil
		}
		return err
	})

	cfg := testConfig()
	cfg.SeedChunkDuration, cfg.SeedBatchRows = time.Nanosecond, 29
	m := NewMaintainer()
	ts := &tapStreamer{}
	e, err := maintained.NewEngine(cfg, ts, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.Register(m)
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)

	// Hash buckets, so that the chunks' buckets merge too.
	spec := Spec{Table: "ccu", HashBuckets: 64}
	before := w.n.Load()
	require.NoError(t, e.Add(spec))
	waitFor(t, e, spec.Key(), func(s maintained.Status) bool { return s.Reason == maintained.ReasonCopying })
	waitServing(t, e, spec.Key())
	during := w.n.Load() - before
	assert.Greater(t, during, int64(50), "too few writes during the seed")

	checkOracle(t, e, m, ts, spec, 10)
	w.stop()
	final := finalCheck(t, e, m, spec)
	t.Logf("%d writer transactions during the seed; %d rows", during, final.Rows)
}

// TestChecksumRefreshFindsDrift: an update the binlog doesn't show leaves
// the checksum, and its bucket, wrong until a refresh replaces it, and the
// refresh reports the mismatch.
func TestChecksumRefreshFindsDrift(t *testing.T) {
	exec(t, "create table ccr (id bigint primary key, v varchar(20))",
		"insert into ccr with recursive s(n) as (select 1 union all select n + 1 from s where n < 500) select n, 'x' from s")
	t.Cleanup(func() { exec(t, "drop table if exists ccr") })
	cfg := testConfig()
	cfg.SeedChunkDuration, cfg.SeedBatchRows = time.Nanosecond, 50
	m := NewMaintainer()
	e, err := maintained.NewEngine(cfg, &tapStreamer{}, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.Register(m)
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)

	spec := Spec{Table: "ccr", BucketWidth: 100}
	require.NoError(t, e.Add(spec))
	waitServing(t, e, spec.Key())
	finalCheck(t, e, m, spec)

	exec(t, "set sql_log_bin = 0", "update ccr set v = 'drift' where id = 250", "set sql_log_bin = 1")
	exec(t, "update ccr set v = 'seen' where id = 10")
	want, pos := freshSeed(t, m, spec)
	c, err := e.CaptureAt(t.Context(), spec.Key(), pos)
	require.NoError(t, err)
	require.True(t, c.Position.Equal(pos))
	got := c.Value.(Snapshot)
	require.NotEqual(t, want.Sum, got.Sum, "the checksum misses the update")
	var differ []string
	for i, b := range want.Buckets {
		if b.Sum != got.Buckets[i].Sum {
			differ = append(differ, b.Lo)
		}
	}
	assert.Equal(t, []string{"200"}, differ, "only the drifted row's bucket differs")

	require.NoError(t, e.Refresh(spec.Key()))
	require.Eventually(t, func() bool {
		for _, s := range e.Status() {
			if s.Key == spec.Key().String() {
				return s.LastRefresh == "mismatch"
			}
		}
		return false
	}, 30*time.Second, 10*time.Millisecond)
	finalCheck(t, e, m, spec)
}
