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
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/sqltypes"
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
	} {
		// Retrying can't help until the table or the flag changes.
		require.NoError(t, e.Add(tc.spec))
		st := waitFor(t, e, tc.spec.Key(), func(s maintained.Status) bool { return s.Reason == maintained.ReasonUnsupported })
		assert.Contains(t, st.LastErr, tc.err)
	}
}
