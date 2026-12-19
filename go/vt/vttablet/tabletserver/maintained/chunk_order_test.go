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
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/sqltypes"
)

// orderTexts are text values chosen to find differences between Go's
// collations and MySQL's: case, accents, expansions and contractions, pad
// spaces, control characters, and characters outside the BMP.
var orderTexts = []string{
	"", " ", "  ", "a", "A", "a ", "a  ", " a", "a\t", "a\n", "a\x00", "\x00",
	"ab", "aB", "Ab", "AB", "abc", "abd", "ab ", "b", "B", "z", "Z", "0", "9", "10", "_", "-", "~", "!",
	"á", "Á", "à", "ä", "Ä", "â", "å", "Å", "Å", "æ", "Æ", "ae", "AE",
	"ß", "ss", "SS", "ẞ", "ﬃ", "ffi", "ǅ", "Ǆ", "dž", "i", "I", "ı", "İ",
	"ö", "oe", "ø", "œ", "ñ", "n", "ç", "c", "ch", "ł", "l",
	"α", "Α", "ω", "я", "Я", "ж", "日本", "日", "本", "한", "ㄱ",
	"😀", "😁", "😀a", "a😀", "𝔸", "́", "é", "é",
}

// orderUUIDs adds UUIDs in both cases, some sharing long prefixes.
func orderUUIDs(rng *rand.Rand) []string {
	var out []string
	for range 12 {
		u := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint64()&0xffffffffffff)
		out = append(out, u, strings.ToUpper(u), u[:35]+"0", u[:35]+"f", u[:35]+"F")
	}
	return out
}

func quoted(vals []string) []string {
	out := make([]string, len(vals))
	for i, v := range vals {
		out[i] = sqltypes.EncodeStringSQL(v)
	}
	return out
}

// TestChunkKeyOrder checks that Go orders the values of every column type
// and collation a chunk key may have exactly as MySQL's ORDER BY does,
// equal values included.
func TestChunkKeyOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 7))
	texts := append(append([]string(nil), orderTexts...), orderUUIDs(rng)...)
	var blobs []string
	for _, b := range []string{"", "00", "0000", "01", "0100", "010000", "ff", "ffff", "fe", "7f", "80", "41", "61", "4100", "6100"} {
		blobs = append(blobs, "x'"+b+"'")
	}
	for range 20 {
		b := make([]byte, 16)
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
		if rng.IntN(3) == 0 {
			b[15], b[14] = 0, 0
		}
		blobs = append(blobs, fmt.Sprintf("x'%x'", b))
	}
	ints := []string{
		"0", "1", "-1", "2", "-2", "127", "-128", "255", "32767", "-32768", "2147483647", "-2147483648",
		"9223372036854775807", "-9223372036854775808", "1000", "999", "10", "9",
	}
	uints := []string{"0", "1", "2", "9", "10", "255", "256", "4294967295", "9223372036854775807", "9223372036854775808", "18446744073709551615"}

	cases := []struct {
		column string
		values []string
	}{
		{"tinyint", ints},
		{"int", ints},
		{"bigint", ints},
		{"bigint unsigned", uints},
		{"decimal(30,6)", []string{"0", "-0.000001", "0.000001", "1", "1.0", "1.5", "1.499999", "-1.5", "10", "9.999999", "123456789012345678901234.5", "-123456789012345678901234.5", "100", "99.99"}},
		{"date", []string{"'1000-01-01'", "'1970-01-01'", "'1999-12-31'", "'2000-01-01'", "'2000-02-29'", "'2024-12-31'", "'9999-12-31'", "'2000-01-02'"}},
		{"datetime(6)", []string{"'1000-01-01 00:00:00'", "'2000-01-01 00:00:00'", "'2000-01-01 00:00:00.000001'", "'2000-01-01 00:00:00.5'", "'2000-01-01 00:00:01'", "'1999-12-31 23:59:59.999999'", "'9999-12-31 23:59:59.999999'", "'2000-01-01 12:00:00'"}},
		{"datetime", []string{"'2000-01-01 00:00:00'", "'2000-01-01 00:00:01'", "'1999-12-31 23:59:59'", "'2024-06-01 10:00:00'"}},
		{"time(3)", []string{"'00:00:00'", "'-00:00:01'", "'-838:59:59'", "'838:59:59'", "'01:00:00'", "'00:59:59.999'", "'-01:00:00.5'", "'100:00:00'", "'99:59:59'", "'00:00:00.001'"}},
		{"varbinary(20)", blobs},
		{"binary(16)", blobs},
	}
	for _, coll := range []string{
		"utf8mb4_0900_ai_ci", "utf8mb4_0900_as_ci", "utf8mb4_0900_as_cs", "utf8mb4_0900_bin",
		"utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_unicode_520_ci", "utf8mb4_bin",
		"utf8mb4_de_pb_0900_ai_ci", "utf8mb4_sv_0900_ai_ci", "utf8mb4_es_trad_0900_ai_ci", "utf8mb4_ja_0900_as_cs",
		"utf8mb3_general_ci", "utf8mb3_bin", "utf8mb3_unicode_ci", "ascii_general_ci", "ascii_bin",
	} {
		charset, _, _ := strings.Cut(coll, "_")
		cases = append(cases,
			struct {
				column string
				values []string
			}{fmt.Sprintf("varchar(64) character set %s collate %s", charset, coll), quoted(texts)},
			struct {
				column string
				values []string
			}{fmt.Sprintf("char(40) character set %s collate %s", charset, coll), quoted(texts)})
	}

	ctx := context.Background()
	conn, err := appConnect(ctx)
	require.NoError(t, err)
	defer conn.Close()
	t.Cleanup(func() { exec(t, "drop table if exists mtord") })
	for _, tc := range cases {
		t.Run(tc.column, func(t *testing.T) {
			exec(t, "drop table if exists mtord", "create table mtord (id int auto_increment primary key, c "+tc.column+")")
			inserted := 0
			for _, v := range tc.values {
				// Values the column can't hold, such as non-ASCII text in
				// an ASCII column, are left out.
				if _, err := conn.ExecuteFetch("insert into mtord (c) values ("+v+")", 0, false); err == nil {
					inserted++
				}
			}
			require.Greater(t, inserted, len(tc.values)/3)
			key, ok, err := keyForColumn(conn, collations.MySQL8(), "mtord", "c")
			require.NoError(t, err)
			require.True(t, ok, "the column can be a chunk key")

			qr, err := conn.ExecuteFetch("select c, dense_rank() over (order by c) from mtord", 10000, false)
			require.NoError(t, err)
			type ranked struct {
				k    keyVal
				rank int64
			}
			rows := make([]ranked, len(qr.Rows))
			for i, r := range qr.Rows {
				k, err := key.parse(r[0])
				require.NoError(t, err)
				rank, err := r[1].ToInt64()
				require.NoError(t, err)
				rows[i] = ranked{k, rank}
			}
			bad := 0
			for _, a := range rows {
				for _, b := range rows {
					got, err := key.compare(a.k, b.k)
					require.NoError(t, err)
					if want := cmp.Compare(a.rank, b.rank); sign(got) != want {
						bad++
						if bad <= 5 {
							t.Errorf("Go compares %s with %s as %d; MySQL as %d", key.format(a.k), key.format(b.k), sign(got), want)
						}
					}
				}
			}
			assert.Zero(t, bad, "pairs ordered differently, of %d", len(rows)*len(rows))
		})
	}
}

func sign(n int) int { return cmp.Compare(n, 0) }

// TestChunkKeyRefused checks the column types that can't be chunk keys.
func TestChunkKeyRefused(t *testing.T) {
	ctx := context.Background()
	conn, err := appConnect(ctx)
	require.NoError(t, err)
	defer conn.Close()
	t.Cleanup(func() { exec(t, "drop table if exists mtref") })
	for _, column := range []string{
		"timestamp", "float", "double", "enum('b','a')", "set('a','b')", "bit(8)", "year",
		"varchar(10) character set latin1", "varchar(10) character set utf16", "text", "blob", "json",
	} {
		exec(t, "drop table if exists mtref", "create table mtref (id int primary key, c "+column+")")
		_, ok, err := keyForColumn(conn, collations.MySQL8(), "mtref", "c")
		require.NoError(t, err)
		assert.False(t, ok, column)
	}
}

// TestChunkOrderCheck: a seed whose chunk key Go orders other than MySQL
// does stops, and the instance is seeded from one snapshot instead.
func TestChunkOrderCheck(t *testing.T) {
	exec(t, "create table mtdis (n int not null, k varchar(10) collate utf8mb4_0900_as_cs primary key)",
		"insert into mtdis values (1, 'a'), (2, 'A'), (3, 'b'), (4, 'B'), (5, 'c'), (6, 'C'), (7, 'd'), (8, 'D')")
	t.Cleanup(func() { exec(t, "drop table if exists mtdis") })
	firstColumn["mtdis"] = "n"
	// Order the keys case-insensitively, which MySQL doesn't.
	chunkKeyTestHook = func(k *chunkKey) {
		k.coll = collations.MySQL8().LookupByName("utf8mb4_0900_ai_ci")
		k.text = colldata.Lookup(k.coll)
	}
	t.Cleanup(func() { chunkKeyTestHook = nil })

	e := newChunkEngine(t, "MaintainedChunkOrderTest", vse, 3)
	key := rowCountSpec{table: "mtdis"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mtdis"}))
	st := waitServingStatus(t, e, key)
	assert.EqualValues(t, 36, st.Value)
	assert.EqualValues(t, 1, e.stats.seedFailures.Get())
	e.mu.Lock()
	in := e.instances[key]
	e.mu.Unlock()
	in.mu.Lock()
	defer in.mu.Unlock()
	assert.True(t, in.wholeSeeds)
}

// TestChunkScanReadsBack checks the order check on the rows a batch re-reads
// for a key that isn't unique: Go must find them equal, and all of them.
func TestChunkScanReadsBack(t *testing.T) {
	exec(t, "create table mtrb (k varchar(10) collate utf8mb4_0900_as_cs, j int, primary key (k, j))",
		"insert into mtrb values ('a', 1), ('a', 2), ('A', 1), ('A', 2), ('b', 1)")
	t.Cleanup(func() { exec(t, "drop table if exists mtrb") })
	ctx := context.Background()
	conn, err := appConnect(ctx)
	require.NoError(t, err)
	defer conn.Close()
	k, ok, err := planChunkKey(conn, collations.MySQL8(), "mtrb")
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, k.unique)

	scan := func(k chunkKey) error {
		c := &chunkScan{key: k, batch: 3, deadline: time.Now().Add(time.Minute)}
		return c.scan(ctx, conn, "mtrb", []string{"j"}, func([]sqltypes.Value) error { return nil })
	}
	require.NoError(t, scan(k))
	// Go takes 'a' and 'A' as equal: the batch ends inside their rows,
	// and MySQL's k = 'A' doesn't return the 'a' rows.
	k.coll = collations.MySQL8().LookupByName("utf8mb4_0900_ai_ci")
	k.text = colldata.Lookup(k.coll)
	var disorder *chunkOrderError
	require.ErrorAs(t, scan(k), &disorder)
}

// TestKeyCursor checks the scan's cursor over a unique key: it accepts keys
// in increasing order from lo, compares integers as numbers, other keys with
// the key's collation, and reports a key that isn't above the one before.
func TestKeyCursor(t *testing.T) {
	disorder := func(a, b keyVal) error { return fmt.Errorf("disorder %s %s", a.v.ToString(), b.v.ToString()) }
	text := chunkKey{name: "c", env: collations.MySQL8(), coll: collations.CollationUtf8mb4ID, text: colldata.Lookup(collations.CollationUtf8mb4ID), unique: true}
	at := func(k keyVal) *keyVal { return &k }
	cases := []struct {
		name string
		key  chunkKey
		lo   *keyVal
		keys []sqltypes.Value
		want string
	}{
		{name: "ints", key: intChunkKey(), keys: []sqltypes.Value{sqltypes.NewInt64(-5), sqltypes.NewInt64(9), sqltypes.NewInt64(10), sqltypes.NewInt64(100)}},
		{name: "ints after lo", key: intChunkKey(), lo: at(intKey(9)), keys: []sqltypes.Value{sqltypes.NewInt64(10), sqltypes.NewInt64(11)}},
		{name: "int at lo", key: intChunkKey(), lo: at(intKey(9)), keys: []sqltypes.Value{sqltypes.NewInt64(9)}, want: "disorder 9 9"},
		{name: "ints down", key: intChunkKey(), keys: []sqltypes.Value{sqltypes.NewInt64(10), sqltypes.NewInt64(9)}, want: "disorder 10 9"},
		{name: "unsigned", key: intChunkKey(), keys: []sqltypes.Value{sqltypes.NewUint64(9), sqltypes.NewUint64(1 << 63), sqltypes.NewUint64(1<<64 - 1)}},
		{name: "unsigned down", key: intChunkKey(), keys: []sqltypes.Value{sqltypes.NewUint64(1 << 63), sqltypes.NewUint64(9)}, want: "disorder 9223372036854775808 9"},
		{name: "text", key: text, keys: []sqltypes.Value{sqltypes.NewVarChar("a"), sqltypes.NewVarChar("B"), sqltypes.NewVarChar("c")}},
		{name: "text equal", key: text, keys: []sqltypes.Value{sqltypes.NewVarChar("a"), sqltypes.NewVarChar("A")}, want: "disorder a A"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cur := &keyCursor{k: tc.key, disorder: disorder}
			cur.reset(tc.lo)
			var err error
			for _, k := range tc.keys {
				// The scan reuses a row's buffer: the cursor mustn't keep it.
				buf := []byte(k.ToString())
				if err = cur.next(sqltypes.MakeTrusted(k.Type(), buf)); err != nil {
					break
				}
				clear(buf)
			}
			if tc.want != "" {
				require.EqualError(t, err, tc.want)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.keys[len(tc.keys)-1].ToString(), cur.key().v.ToString())
		})
	}
}
