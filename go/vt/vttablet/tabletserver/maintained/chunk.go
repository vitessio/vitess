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
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"vitess.io/vitess/go/hack"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/mysql/fastparse"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

// A chunked seed reads its table in chunks of the leading primary key
// column's values, each from its own consistent snapshot, which it holds for
// at most Config.SeedChunkDuration. A snapshot holds back InnoDB purge until
// it ends, so on a large table a seed from one snapshot would hold purge for
// as long as the whole scan takes.
//
// The first chunk is installed as the instance's value, covering the rows
// whose key is at most the last key it read. The shared stream keeps that
// value current from the chunk's position, and ignores row changes above it.
// Each later chunk covers the next range of keys, from its own snapshot's
// position, and the stream keeps it current too: the stream restarts from
// the lesser of the two positions, and each applies only the transactions it
// lacks. Once both reach the same position, the chunk is merged into the
// value, which needs a value that adds over rows (ChunkMaintainer). The last
// chunk covers every key above the value's; once it is merged, the instance
// serves.

// chunkKey is the column a chunked seed splits its table by: the leading
// column of the table's primary key. Go must order the column's values
// exactly as MySQL does, to tell which part a row change belongs to, so only
// the types and collations whose order Vitess implements are allowed
// (keyForColumn). Each batch a seed reads checks that order against MySQL's
// on the table's own keys (chunkOrderError).
type chunkKey struct {
	name string
	env  *collations.Environment
	// coll is the column's collation, for a text column, or binary.
	coll collations.ID
	// text is the collation of a text column, which compares its values.
	text colldata.Collation
	// padSpace is set for a text column whose collation compares values as
	// if the shorter were padded with spaces (PAD SPACE), as every collation
	// before MySQL 8's UCA 9.0 ones does.
	padSpace bool
	// trimSpace is set for CHAR columns: MySQL removes their trailing
	// spaces when it reads them, so both a scan and the binlog compare
	// without them.
	trimSpace bool
	// unique is set when the column is the whole primary key, so that no
	// two rows share a value.
	unique bool
}

// keyVal is a value of a chunkKey column, which it owns.
type keyVal struct {
	v sqltypes.Value
}

func (k chunkKey) parse(v sqltypes.Value) (keyVal, error) {
	if v.IsNull() {
		return keyVal{}, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "the chunk key %s is NULL", k.name)
	}
	raw := v.Raw()
	if k.trimSpace {
		raw = bytes.TrimRight(raw, " ")
	}
	return keyVal{v: sqltypes.MakeTrusted(v.Type(), bytes.Clone(raw))}, nil
}

func (k chunkKey) compare(a, b keyVal) (int, error) {
	if k.text == nil {
		return evalengine.NullsafeCompare(a.v, b.v, k.env, k.coll, nil)
	}
	x, y := a.v.Raw(), b.v.Raw()
	order := k.text.Collate(x, y, false)
	if !k.padSpace || order == 0 {
		return order, nil
	}
	// PAD SPACE compares as if the shorter value were extended with spaces,
	// which matters only where one value's weights start with the other's.
	// Otherwise the first weight that differs decides, as without padding.
	if k.text.Collate(x, y, true) != 0 && k.text.Collate(y, x, true) != 0 {
		return order, nil
	}
	// Compare the weight strings with the shorter extended by the weight of
	// a space, as MySQL's sort does (PadToMax). Padding the bytes with
	// spaces instead goes wrong for characters with no weight, such as NUL,
	// and for multi-byte ones.
	n := max(len(k.text.WeightString(nil, x, 0)), len(k.text.WeightString(nil, y, 0)))
	wx := k.text.WeightString(make([]byte, 0, n), x, colldata.PadToMax)
	wy := k.text.WeightString(make([]byte, 0, n), y, colldata.PadToMax)
	return bytes.Compare(wx, wy), nil
}

// format returns v as an SQL literal. In a comparison with the column, the
// column's collation applies.
func (k chunkKey) format(v keyVal) string {
	var b strings.Builder
	v.v.EncodeSQLStringBuilder(&b)
	return b.String()
}

func (k chunkKey) ident() string {
	return sqlparser.String(sqlparser.NewIdentifierCI(k.name))
}

// chunkOrderError reports that Go ordered two of the table's keys other than
// MySQL did. The seed stops, and the instance's next seeds read the table
// from one snapshot.
type chunkOrderError struct {
	table, column string
	a, b          string
}

func (e *chunkOrderError) Error() string {
	return fmt.Sprintf("table %s can't be seeded in chunks: MySQL and Vitess order the values %s and %s of %s differently", e.table, e.a, e.b, e.column)
}

// chunkCharsets are the character sets a text chunk key may have: those
// whose values a scan, on a utf8mb4 connection, reads with the bytes the
// binlog has.
var chunkCharsets = map[string]bool{"utf8mb4": true, "utf8mb3": true, "utf8": true, "ascii": true}

// planChunkKey returns the column to split table by, or false if the table
// can't be seeded in chunks: it has no primary key, or keyForColumn refuses
// the key's leading column.
func planChunkKey(conn *mysql.Conn, env *collations.Environment, table string) (chunkKey, bool, error) {
	qr, err := conn.ExecuteFetch("select column_name from information_schema.statistics where table_schema = database() and table_name = "+
		sqltypes.EncodeStringSQL(table)+" and index_name = 'PRIMARY' order by seq_in_index", 64, false)
	if err != nil {
		return chunkKey{}, false, err
	}
	if len(qr.Rows) == 0 {
		return chunkKey{}, false, nil
	}
	k, ok, err := keyForColumn(conn, env, table, qr.Rows[0][0].ToString())
	k.unique = len(qr.Rows) == 1
	if chunkKeyTestHook != nil && ok {
		chunkKeyTestHook(&k)
	}
	return k, ok, err
}

// chunkKeyTestHook, if set, changes the chunk keys planChunkKey returns.
var chunkKeyTestHook func(*chunkKey)

// keyForColumn returns a chunkKey for a column of table, or false if Go
// can't order its values as MySQL does. Allowed are integer, DECIMAL, DATE,
// DATETIME and TIME columns, BINARY and VARBINARY, and CHAR and VARCHAR in a
// UTF-8 or ASCII character set with a collation Vitess implements. Not
// allowed are TIMESTAMP, whose text depends on the session's time zone,
// floating point, ENUM and SET, which sort by their definition, and BIT and
// YEAR.
func keyForColumn(conn *mysql.Conn, env *collations.Environment, table, column string) (chunkKey, bool, error) {
	qr, err := conn.ExecuteFetch("select data_type, character_set_name, collation_name from information_schema.columns where table_schema = database() and table_name = "+
		sqltypes.EncodeStringSQL(table)+" and column_name = "+sqltypes.EncodeStringSQL(column), 1, false)
	if err != nil {
		return chunkKey{}, false, err
	}
	if len(qr.Rows) != 1 {
		return chunkKey{}, false, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "column %s.%s not found", table, column)
	}
	k := chunkKey{name: column, env: env, coll: collations.CollationBinaryID}
	switch dataType := strings.ToLower(qr.Rows[0][0].ToString()); dataType {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "date", "datetime", "time", "binary", "varbinary":
	case "char", "varchar":
		charset, collation := qr.Rows[0][1].ToString(), qr.Rows[0][2].ToString()
		k.coll = env.LookupByName(collation)
		if !chunkCharsets[charset] || k.coll == collations.Unknown {
			return chunkKey{}, false, nil
		}
		if k.text = colldata.Lookup(k.coll); k.text == nil {
			return chunkKey{}, false, nil
		}
		pr, err := conn.ExecuteFetch("select pad_attribute from information_schema.collations where collation_name = "+sqltypes.EncodeStringSQL(collation), 1, false)
		if err != nil || len(pr.Rows) != 1 {
			// Such as on a MySQL without the column.
			return chunkKey{}, false, nil
		}
		k.padSpace = strings.EqualFold(pr.Rows[0][0].ToString(), "PAD SPACE")
		k.trimSpace = dataType == "char"
	default:
		return chunkKey{}, false, nil
	}
	return k, true, nil
}

// chunkScan reads one chunk of a chunked seed: the rows whose key is above
// after (every row if after is nil), in key order, in queries of batch rows,
// until deadline. It always ends between two key values.
type chunkScan struct {
	// gen is the chunked seed's generation, once its first chunk is
	// installed.
	gen   uint64
	key   chunkKey
	after *keyVal
	batch int
	// deadline is when the chunk stops reading.
	deadline time.Time
	// pk is the primary key's columns, if the chunks after the first can
	// take lock-free snapshots (see lockfree.go).
	pk []string
	// skip, for a chunk from a lock-free snapshot, reports whether the scan
	// leaves a row out, given its primary key's values; base are the states
	// of those rows at the chunk's position.
	skip func(pk []sqltypes.Value) (bool, error)
	base []*binlogdatapb.RowChange

	// Set by scan.
	// through is the last key the chunk read; it is valid if any row was
	// read. done is set when the chunk read to the end of the table.
	through    keyVal
	hasThrough bool
	done       bool
}

// scan is SeedSource.Scan for the chunk.
//
// It checks that Go orders the keys it reads as MySQL returned them: each
// above the one before, or equal to it where the key isn't unique, and the
// rows that Go takes to share the batch's last key are all among those
// MySQL finds equal to it. It returns a chunkOrderError if not.
func (c *chunkScan) scan(ctx context.Context, conn *mysql.Conn, table string, exprs []string, fn func([]sqltypes.Value) error) error {
	n := len(exprs)
	// The scan reads the chunk key, and the primary key for skip, from the
	// columns that exprs already select where it can, and selects the others
	// after them: each column a row carries costs MySQL and the scan time.
	cols := slices.Clone(exprs)
	column := func(name string) int {
		ident := sqlparser.String(sqlparser.NewIdentifierCI(name))
		if i := slices.Index(cols, ident); i >= 0 {
			return i
		}
		cols = append(cols, ident)
		return len(cols) - 1
	}
	keyAt := column(c.key.name)
	var pkAt []int
	if c.skip != nil {
		for _, name := range c.pk {
			pkAt = append(pkAt, column(name))
		}
	}
	sel := "select " + strings.Join(cols, ", ") + " from " + sqlparser.String(sqlparser.NewIdentifierCS(table))
	// keep reports whether the scan passes a row on: a lock-free chunk
	// leaves out the rows its window touched.
	pk := make([]sqltypes.Value, len(pkAt))
	keep := func(row []sqltypes.Value) (bool, error) {
		if c.skip == nil {
			return true, nil
		}
		for i, at := range pkAt {
			pk[i] = row[at]
		}
		skipped, err := c.skip(pk)
		return !skipped, err
	}
	lo := c.after
	disorder := func(a, b keyVal) error {
		return &chunkOrderError{table: table, column: c.key.name, a: c.key.format(a), b: c.key.format(b)}
	}
	cur := &keyCursor{k: c.key, disorder: disorder}
	for {
		where := ""
		if lo != nil {
			where = " where " + c.key.ident() + " > " + c.key.format(*lo)
		}
		q := sel + where + " order by " + c.key.ident() + " limit " + strconv.Itoa(c.batch)
		// held is the rows read of the batch's last key value so far. Where
		// the key isn't unique, a batch can end inside that value's rows,
		// so they are passed on only once a later key shows they are
		// complete, or the batch reached the table's end.
		var held [][]sqltypes.Value
		prev, hasPrev := keyVal{}, lo != nil
		if hasPrev {
			prev = *lo
		}
		got := 0
		flush := func() error {
			for _, r := range held {
				if err := fn(r); err != nil {
					return err
				}
			}
			held = held[:0]
			return nil
		}
		if c.key.unique {
			cur.reset(lo)
		}
		err := scanQuery(ctx, conn, q, func(row []sqltypes.Value) error {
			got++
			if c.key.unique {
				// A unique key's rows pass on as they come.
				if err := cur.next(row[keyAt]); err != nil {
					return err
				}
				if ok, err := keep(row); !ok || err != nil {
					return err
				}
				return fn(row[:n])
			}
			k, err := c.key.parse(row[keyAt])
			if err != nil {
				return err
			}
			order := 1
			if hasPrev {
				if order, err = c.key.compare(k, prev); err != nil {
					return err
				}
				if order < 0 || (order == 0 && (c.key.unique || got == 1)) {
					return disorder(prev, k)
				}
			}
			prev, hasPrev = k, true
			if order != 0 {
				if err := flush(); err != nil {
					return err
				}
			}
			if ok, err := keep(row); !ok || err != nil {
				return err
			}
			held = append(held, cloneRow(row[:n]))
			return nil
		})
		if err != nil {
			return err
		}
		if c.key.unique && got > 0 {
			prev = cur.key()
		}
		if got < c.batch {
			// The end of the table.
			if err := flush(); err != nil {
				return err
			}
			if got > 0 {
				c.through, c.hasThrough = prev, true
			}
			c.done = true
			return nil
		}
		if !c.key.unique {
			// Read the last key value's rows whole.
			want, reread := len(held), 0
			held = held[:0]
			err := scanQuery(ctx, conn, sel+" where "+c.key.ident()+" = "+c.key.format(prev), func(row []sqltypes.Value) error {
				k, err := c.key.parse(row[keyAt])
				if err != nil {
					return err
				}
				if order, err := c.key.compare(k, prev); err != nil || order != 0 {
					if err == nil {
						err = disorder(prev, k)
					}
					return err
				}
				if ok, err := keep(row); !ok || err != nil {
					return err
				}
				reread++
				return fn(row[:n])
			})
			if err != nil {
				return err
			}
			if reread < want {
				// MySQL holds some of the rows Go found equal to be
				// different.
				return disorder(prev, prev)
			}
		}
		c.through, c.hasThrough = prev, true
		last := prev
		lo = &last
		if !time.Now().Before(c.deadline) {
			return nil
		}
	}
}

// keyCursor follows a unique chunk key through a scan's rows, and checks
// that each is above the one before, without allocating per row: it copies
// the last key's bytes into a buffer it reuses, and compares integers as
// numbers. A scan reads every row of a table, so this matters.
type keyCursor struct {
	k        chunkKey
	disorder func(a, b keyVal) error
	has      bool
	typ      querypb.Type
	last     []byte
	// i or u is the last key's value, for an integer key.
	i int64
	u uint64
}

// reset starts the cursor after lo, or at the table's start if lo is nil.
func (cur *keyCursor) reset(lo *keyVal) {
	cur.has = lo != nil
	if !cur.has {
		return
	}
	cur.typ = lo.v.Type()
	cur.last = append(cur.last[:0], lo.v.Raw()...)
	cur.i, cur.u = 0, 0
	if sqltypes.IsSigned(cur.typ) {
		cur.i, _ = fastparse.ParseInt64(hack.String(cur.last), 10)
	} else if sqltypes.IsUnsigned(cur.typ) {
		cur.u, _ = fastparse.ParseUint64(hack.String(cur.last), 10)
	}
}

// next moves the cursor to v, the next row's key.
func (cur *keyCursor) next(v sqltypes.Value) error {
	if v.IsNull() {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "the chunk key %s is NULL", cur.k.name)
	}
	raw, t := v.Raw(), v.Type()
	if cur.k.trimSpace {
		raw = bytes.TrimRight(raw, " ")
	}
	order := 1
	var i int64
	var u uint64
	var err error
	switch {
	case sqltypes.IsSigned(t):
		if i, err = fastparse.ParseInt64(hack.String(raw), 10); err != nil {
			return err
		}
		if cur.has && t == cur.typ {
			order = cmp.Compare(i, cur.i)
		}
	case sqltypes.IsUnsigned(t):
		if u, err = fastparse.ParseUint64(hack.String(raw), 10); err != nil {
			return err
		}
		if cur.has && t == cur.typ {
			order = cmp.Compare(u, cur.u)
		}
	}
	if cur.has && (t != cur.typ || !sqltypes.IsIntegral(t)) {
		if order, err = cur.k.compare(keyVal{v: sqltypes.MakeTrusted(t, raw)}, keyVal{v: sqltypes.MakeTrusted(cur.typ, cur.last)}); err != nil {
			return err
		}
	}
	if cur.has && order <= 0 {
		return cur.disorder(cur.key(), keyVal{v: sqltypes.MakeTrusted(t, bytes.Clone(raw))})
	}
	cur.has, cur.typ, cur.i, cur.u = true, t, i, u
	cur.last = append(cur.last[:0], raw...)
	return nil
}

// key returns a copy of the cursor's key.
func (cur *keyCursor) key() keyVal {
	return keyVal{v: sqltypes.MakeTrusted(cur.typ, bytes.Clone(cur.last))}
}

func cloneRow(row []sqltypes.Value) []sqltypes.Value {
	out := make([]sqltypes.Value, len(row))
	for i, v := range row {
		out[i] = sqltypes.MakeTrusted(v.Type(), append([]byte(nil), v.Raw()...))
	}
	return out
}

// scanQuery streams query's rows on conn to fn. fn must not keep a row.
func scanQuery(ctx context.Context, conn *mysql.Conn, query string, fn func([]sqltypes.Value) error) error {
	if err := conn.ExecuteStreamFetch(query); err != nil {
		return err
	}
	defer conn.CloseResult()
	var row []sqltypes.Value
	for n := 1; ; n++ {
		var err error
		row, err = conn.FetchNext(row[:0])
		if err != nil {
			return err
		}
		if row == nil {
			return nil
		}
		if err := fn(row); err != nil {
			return err
		}
		if n%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
	}
}
