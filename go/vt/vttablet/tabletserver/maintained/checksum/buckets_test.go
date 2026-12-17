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
	"fmt"
	"math"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
)

func TestBucketerSigned(t *testing.T) {
	cols := []column{{Name: "ID", Type: sqltypes.Int64, pk: true, covered: true}}
	b, err := newBucketer("t", cols, "id", 10)
	require.NoError(t, err)
	for _, tc := range []struct {
		n      int64
		lo, hi string
	}{
		{0, "0", "9"},
		{9, "0", "9"},
		{10, "10", "19"},
		{-1, "-10", "-1"},
		{-10, "-10", "-1"},
		{-11, "-20", "-11"},
		{math.MaxInt64, "9223372036854775800", "9223372036854775807"},
		// The bucket below -9223372036854775800 would start below MinInt64.
		{math.MinInt64, "-9223372036854775808", "-9223372036854775801"},
		{math.MinInt64 + 7, "-9223372036854775808", "-9223372036854775801"},
		{math.MinInt64 + 8, "-9223372036854775800", "-9223372036854775791"},
	} {
		k, err := b.key(sqltypes.NewInt64(tc.n))
		require.NoError(t, err)
		lo, hi := b.bounds(k)
		assert.Equal(t, [2]string{tc.lo, tc.hi}, [2]string{lo, hi}, "%d", tc.n)
	}
	// Keys sort like their ranges.
	var prev uint64
	for i, n := range []int64{math.MinInt64, -11, -1, 0, 10, math.MaxInt64} {
		k, err := b.key(sqltypes.NewInt64(n))
		require.NoError(t, err)
		if i > 0 {
			assert.Greater(t, k, prev, "%d", n)
		}
		prev = k
	}

	// The widest signed width puts each sign in one or two buckets.
	b, err = newBucketer("t", cols, "id", math.MaxInt64)
	require.NoError(t, err)
	k, err := b.key(sqltypes.NewInt64(math.MaxInt64))
	require.NoError(t, err)
	lo, hi := b.bounds(k)
	assert.Equal(t, [2]string{strconv.FormatInt(math.MaxInt64, 10), strconv.FormatInt(math.MaxInt64, 10)}, [2]string{lo, hi})
	k, err = b.key(sqltypes.NewInt64(math.MinInt64))
	require.NoError(t, err)
	lo, hi = b.bounds(k)
	assert.Equal(t, [2]string{strconv.FormatInt(math.MinInt64, 10), strconv.FormatInt(math.MinInt64, 10)}, [2]string{lo, hi})
}

func TestBucketerUnsigned(t *testing.T) {
	cols := []column{{Name: "id", Type: sqltypes.Uint64, pk: true, covered: true}}
	b, err := newBucketer("t", cols, "id", 1000)
	require.NoError(t, err)
	for _, tc := range []struct {
		n      uint64
		lo, hi string
	}{
		{0, "0", "999"},
		{1999, "1000", "1999"},
		{math.MaxUint64, "18446744073709551000", "18446744073709551615"},
	} {
		k, err := b.key(sqltypes.NewUint64(tc.n))
		require.NoError(t, err)
		lo, hi := b.bounds(k)
		assert.Equal(t, [2]string{tc.lo, tc.hi}, [2]string{lo, hi}, "%d", tc.n)
	}
	_, err = newBucketer("t", cols, "id", math.MaxUint64)
	require.NoError(t, err, "an unsigned column takes any width")
}

func TestBucketerRefuses(t *testing.T) {
	cols := []column{
		{Name: "id", Type: sqltypes.Int32, pk: true, covered: true},
		{Name: "s", Type: sqltypes.VarChar, pk: true, covered: true},
	}
	_, err := newBucketer("t", cols, "s", 10)
	require.ErrorContains(t, err, "integer column")
	_, err = newBucketer("t", cols, "nope", 10)
	require.ErrorContains(t, err, "not in the table")
	_, err = newBucketer("t", cols, "id", 0)
	require.ErrorContains(t, err, "zero")
	_, err = newBucketer("t", cols, "id", math.MaxInt64+1)
	require.ErrorContains(t, err, "too wide")

	for _, n := range []uint64{0, 1, MaxBuckets + 1} {
		_, err = newHashBucketer("t", cols, []string{"id"}, n)
		require.ErrorContains(t, err, "hash buckets")
	}
	_, err = newHashBucketer("t", cols, nil, 16)
	require.ErrorContains(t, err, "need a primary key")
	_, err = newHashBucketer("t", cols, []string{"id", "nope"}, 16)
	require.ErrorContains(t, err, "not in the table")
}

// TestHashBucketer: a hash bucket depends on every key column, in key order,
// and is the same for a value as the seed's SELECT and the binlog give it.
func TestHashBucketer(t *testing.T) {
	col := func(c rowhash.Column, pk bool) column {
		return column{Column: c, pk: pk, covered: true}
	}
	cols := []column{
		col(rowhash.Column{Name: "tenant", Type: sqltypes.Int32}, true),
		col(rowhash.Column{Name: "id", Type: sqltypes.VarChar, Collation: collations.CollationUtf8mb4ID}, true),
		col(rowhash.Column{Name: "v", Type: sqltypes.VarChar, Collation: collations.CollationUtf8mb4ID}, false),
	}
	b, err := newHashBucketer("t", cols, []string{"tenant", "id"}, 64)
	require.NoError(t, err)
	assert.Equal(t, "hash(tenant, id) mod 64", b.name)
	key := func(row ...sqltypes.Value) uint64 {
		k, err := b.keyOf(func(i int) (sqltypes.Value, bool) { return row[i], true })
		require.NoError(t, err)
		require.Less(t, k, uint64(64))
		return k
	}
	// One tenant's rows spread over the buckets, as integer ranges of a
	// leading tenant column can't.
	counts := make(map[uint64]int)
	for i := range 6400 {
		counts[key(sqltypes.NewInt32(7), sqltypes.NewVarChar(strconv.Itoa(i)), sqltypes.NewVarChar("x"))]++
	}
	assert.Len(t, counts, 64)
	for k, c := range counts {
		assert.Less(t, c, 200, "bucket %d", k)
	}
	// Only the key columns count.
	a := key(sqltypes.NewInt32(7), sqltypes.NewVarChar("abc"), sqltypes.NewVarChar("x"))
	assert.Equal(t, a, key(sqltypes.NewInt32(7), sqltypes.NewVarChar("abc"), sqltypes.NewVarChar("y")))
	// A row image lacking a key column has no bucket.
	_, err = b.keyOf(func(i int) (sqltypes.Value, bool) { return sqltypes.NewInt32(1), i != 1 })
	require.ErrorIs(t, err, errLacksBucketColumn)
	bounds, _ := b.bounds(17)
	assert.Equal(t, "17", bounds)
}

// TestChecksumBuckets is the oracle for bucketed checksums: under concurrent
// inserts, updates (some moving rows between buckets) and deletes, every
// bucket maintained from the stream equals a fresh seed's at the same
// position.
func TestChecksumBuckets(t *testing.T) {
	for _, tc := range []struct {
		name, def string
		lo, n     int
	}{
		// A composite key, led by a signed column with negative values.
		{"cbs", "id bigint, sub int, v varchar(20), primary key (id, sub)", -200, 400},
		{"cbu", "id bigint unsigned, sub int, v varchar(20), primary key (id, sub)", 0, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec(t, "create table "+tc.name+" ("+tc.def+")")
			t.Cleanup(func() { exec(t, "drop table if exists "+tc.name) })
			id := func(rng *rand.Rand) int { return tc.lo + rng.IntN(tc.n) }
			seedRng := rand.New(rand.NewPCG(3, 3))
			for range 100 {
				exec(t, fmt.Sprintf("insert ignore into %s values (%d, %d, 'x')", tc.name, id(seedRng), seedRng.IntN(3)))
			}

			spec := Spec{Table: tc.name, BucketWidth: 16}
			m := NewMaintainer()
			ts := &tapStreamer{}
			e := newEngine(t, m, ts)
			require.NoError(t, e.Add(spec))
			st := waitServing(t, e, spec.Key())
			snap := st.Value.(Snapshot)
			assert.Equal(t, "id", snap.BucketColumn)
			assert.Greater(t, len(snap.Buckets), 10)

			w := startWriters(t, 3, nil, func(rng *rand.Rand, _ int, conn *mysql.Conn) error {
				var q string
				switch rng.IntN(4) {
				case 0:
					q = fmt.Sprintf("insert ignore into %s values (%d, %d, 'i%d')", tc.name, id(rng), rng.IntN(3), rng.IntN(100))
				case 1:
					q = fmt.Sprintf("update %s set v = 'u%d' where id between %d and %d", tc.name, rng.IntN(100), id(rng), id(rng)+5)
				case 2:
					// Moves rows to another bucket, mostly.
					q = fmt.Sprintf("update ignore %s set id = %d where id = %d", tc.name, id(rng), id(rng))
				default:
					q = fmt.Sprintf("delete from %s where id = %d", tc.name, id(rng))
				}
				return execTxn(conn, q)
			})
			checkOracle(t, e, m, ts, spec, 10)
			w.stop()
			final := finalCheck(t, e, m, spec)
			var rows int64
			for _, b := range final.Buckets {
				rows += b.Rows
			}
			assert.Equal(t, final.Rows, rows, "the buckets' rows add up to the table's")
			t.Logf("%d writer transactions; %d rows in %d buckets", w.n.Load(), final.Rows, len(final.Buckets))
		})
	}
}

// TestChecksumBucketRefusals checks that a table that can't be bucketed as
// asked is never served.
func TestChecksumBucketRefusals(t *testing.T) {
	exec(t, "create table cbr_s (k varchar(10) primary key)", "create table cbr_n (id int primary key)",
		"create table cbr_k (id int)")
	t.Cleanup(func() {
		exec(t, "drop table if exists cbr_s", "drop table if exists cbr_n", "drop table if exists cbr_k")
	})
	vals := make([]string, 0, MaxBuckets+1)
	for i := range MaxBuckets + 1 {
		vals = append(vals, fmt.Sprintf("(%d)", 10*i))
	}
	exec(t, "insert into cbr_n values "+strings.Join(vals, ", "))

	m := NewMaintainer()
	e := newEngine(t, m, vse)
	for _, tc := range []struct {
		spec Spec
		err  string
	}{
		{Spec{Table: "cbr_s", BucketWidth: 10}, "integer column"},
		{Spec{Table: "cbr_n", BucketWidth: 10}, "more than 4096 buckets"},
		{Spec{Table: "cbr_k", BucketWidth: 10}, "need a primary key"},
		{Spec{Table: "cbr_k", HashBuckets: 16}, "need a primary key"},
		{Spec{Table: "cbr_s", BucketWidth: 10, HashBuckets: 16}, "both a bucket width and hash buckets"},
	} {
		// Retrying can't help until the table or the flag changes.
		require.NoError(t, e.Add(tc.spec))
		st := waitFor(t, e, tc.spec.Key(), func(s maintained.Status) bool { return s.Reason == maintained.ReasonUnsupported })
		assert.Contains(t, st.LastErr, tc.err)
		e.Remove(tc.spec.Key())
	}
}

// TestChecksumHashBuckets is the oracle for hash buckets: under concurrent
// inserts, updates, key changes and deletes, every bucket maintained from the
// stream equals a fresh seed's at the same position, for keys of several
// types. Then a change the binlog doesn't show differs in one bucket only.
func TestChecksumHashBuckets(t *testing.T) {
	for _, tc := range []struct {
		name, def string
		// key returns a key's values for n, as SQL.
		key func(n int) string
	}{
		// UUIDs, in a case-insensitive collation, changing case.
		{"chu", "k varchar(36) collate utf8mb4_0900_ai_ci, v varchar(20), primary key (k)", func(n int) string {
			return fmt.Sprintf("if(%d %% 2, upper(uuid_from(%d)), uuid_from(%d))", n, n, n)
		}},
		// A composite key led by a low-cardinality tenant.
		{"cht", "tenant int, id bigint, v varchar(20), primary key (tenant, id)", func(n int) string {
			return fmt.Sprintf("%d, %d", n%3, n)
		}},
		{"chb", "k binary(16), v varchar(20), primary key (k)", func(n int) string {
			return fmt.Sprintf("unhex(md5(%d))", n)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec(t, "create table "+tc.name+" ("+tc.def+")")
			t.Cleanup(func() { exec(t, "drop table if exists "+tc.name) })
			where := func(n int) string {
				if tc.name == "cht" {
					return fmt.Sprintf("tenant = %d and id = %d", n%3, n)
				}
				return "k = " + strings.ReplaceAll(tc.key(n), "upper(", "(")
			}
			uuidFrom := func(q string) string {
				return regexpUUIDFrom.ReplaceAllString(q, "insert(insert(insert(insert(md5($1), 9, 0, '-'), 14, 0, '-'), 19, 0, '-'), 24, 0, '-')")
			}
			for i := range 300 {
				exec(t, uuidFrom(fmt.Sprintf("insert ignore into %s values (%s, 'x')", tc.name, tc.key(i))))
			}

			spec := Spec{Table: tc.name, HashBuckets: 32}
			m := NewMaintainer()
			ts := &tapStreamer{}
			e := newEngine(t, m, ts)
			require.NoError(t, e.Add(spec))
			snap := waitServing(t, e, spec.Key()).Value.(Snapshot)
			assert.Equal(t, uint64(32), snap.HashBuckets)
			assert.Contains(t, snap.BucketColumn, "mod 32")
			assert.Len(t, snap.Buckets, 32, "300 rows fill 32 buckets")

			w := startWriters(t, 3, nil, func(rng *rand.Rand, _ int, conn *mysql.Conn) error {
				n := rng.IntN(400)
				var q string
				switch rng.IntN(4) {
				case 0:
					q = fmt.Sprintf("insert ignore into %s values (%s, 'i%d')", tc.name, tc.key(n), rng.IntN(100))
				case 1:
					q = fmt.Sprintf("update %s set v = 'u%d' where %s", tc.name, rng.IntN(100), where(n))
				case 2:
					// A key change moves the row to another bucket, mostly.
					if tc.name == "cht" {
						q = fmt.Sprintf("update ignore %s set id = %d where %s", tc.name, 1000+rng.IntN(400), where(n))
					} else {
						q = fmt.Sprintf("update ignore %s set k = %s where %s", tc.name, tc.key(rng.IntN(400)), where(n))
					}
				default:
					q = fmt.Sprintf("delete from %s where %s", tc.name, where(n))
				}
				return execTxn(conn, uuidFrom(q))
			})
			checkOracle(t, e, m, ts, spec, 10)
			w.stop()
			final := finalCheck(t, e, m, spec)
			var rows int64
			for _, b := range final.Buckets {
				rows += b.Rows
			}
			assert.Equal(t, final.Rows, rows, "the buckets' rows add up to the table's")

			// A change the binlog doesn't show differs in its row's bucket
			// only.
			exec(t, "set sql_log_bin = 0", fmt.Sprintf("update %s set v = 'drift' order by v limit 1", tc.name), "set sql_log_bin = 1")
			exec(t, fmt.Sprintf("insert ignore into %s values (%s, 'after')", tc.name, uuidFrom(tc.key(9999))))
			want, pos := freshSeed(t, m, spec)
			c, err := e.CaptureAt(t.Context(), spec.Key(), pos)
			require.NoError(t, err)
			require.True(t, c.Position.Equal(pos))
			got := c.Value.(Snapshot)
			var differ int
			for i, b := range want.Buckets {
				if b.Sum != got.Buckets[i].Sum {
					differ++
				}
			}
			assert.Equal(t, 1, differ, "one bucket differs")
			t.Logf("%d writer transactions; %d rows in %d buckets", w.n.Load(), final.Rows, len(final.Buckets))
		})
	}
}

var regexpUUIDFrom = regexp.MustCompile(`uuid_from\(([^)]*)\)`)
