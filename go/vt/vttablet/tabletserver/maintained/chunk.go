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
	"strconv"
	"strings"
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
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
// column of the table's primary key, an integer column.
type chunkKey struct {
	name     string
	unsigned bool
	// unique is set when the column is the whole primary key, so that no
	// two rows share a value.
	unique bool
}

// keyVal is a value of a chunkKey column.
type keyVal struct {
	s int64
	u uint64
}

func (k chunkKey) parse(v sqltypes.Value) (keyVal, error) {
	if k.unsigned {
		u, err := v.ToUint64()
		return keyVal{u: u}, err
	}
	s, err := v.ToInt64()
	return keyVal{s: s}, err
}

func (k chunkKey) compare(a, b keyVal) int {
	if k.unsigned {
		return cmp.Compare(a.u, b.u)
	}
	return cmp.Compare(a.s, b.s)
}

func (k chunkKey) format(v keyVal) string {
	if k.unsigned {
		return strconv.FormatUint(v.u, 10)
	}
	return strconv.FormatInt(v.s, 10)
}

func (k chunkKey) ident() string {
	return sqlparser.String(sqlparser.NewIdentifierCI(k.name))
}

// planChunkKey returns the column to split table by, or false if the table
// can't be seeded in chunks: it has no primary key, or the key's leading
// column isn't an integer column. Go must order the column's values exactly
// as MySQL does, to tell which chunk a row change belongs to; for integers
// it does.
func planChunkKey(conn *mysql.Conn, table string) (chunkKey, bool, error) {
	qr, err := conn.ExecuteFetch("select column_name from information_schema.statistics where table_schema = database() and table_name = "+
		sqltypes.EncodeStringSQL(table)+" and index_name = 'PRIMARY' order by seq_in_index", 64, false)
	if err != nil {
		return chunkKey{}, false, err
	}
	if len(qr.Rows) == 0 {
		return chunkKey{}, false, nil
	}
	k := chunkKey{name: qr.Rows[0][0].ToString(), unique: len(qr.Rows) == 1}
	fr, err := conn.ExecuteFetch("select "+k.ident()+" from "+sqlparser.String(sqlparser.NewIdentifierCS(table))+" where 1 != 1", 0, true)
	if err != nil {
		return chunkKey{}, false, err
	}
	typ := fr.Fields[0].Type
	switch {
	case sqltypes.IsSigned(typ):
	case sqltypes.IsUnsigned(typ):
		k.unsigned = true
	default:
		return chunkKey{}, false, nil
	}
	return k, true, nil
}

// chunkScan reads one chunk of a chunked seed: the rows whose key is above
// after (every row if after is nil), in key order, in queries of batch rows,
// until deadline. It always ends between two key values.
type chunkScan struct {
	key   chunkKey
	after *keyVal
	batch int
	// deadline is when the chunk stops reading.
	deadline time.Time

	// Set by scan.
	// through is the last key the chunk read; it is valid if any row was
	// read. done is set when the chunk read to the end of the table.
	through    keyVal
	hasThrough bool
	done       bool
}

// scan is SeedSource.Scan for the chunk.
func (c *chunkScan) scan(ctx context.Context, conn *mysql.Conn, table string, exprs []string, fn func([]sqltypes.Value) error) error {
	n := len(exprs)
	sel := "select " + strings.Join(exprs, ", ") + ", " + c.key.ident() + " from " + sqlparser.String(sqlparser.NewIdentifierCS(table))
	lo := c.after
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
		var heldKey keyVal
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
		err := scanQuery(ctx, conn, q, func(row []sqltypes.Value) error {
			got++
			k, err := c.key.parse(row[n])
			if err != nil {
				return err
			}
			if c.key.unique {
				heldKey = k
				return fn(row[:n])
			}
			if len(held) > 0 && c.key.compare(k, heldKey) != 0 {
				if err := flush(); err != nil {
					return err
				}
			}
			held = append(held, cloneRow(row[:n]))
			heldKey = k
			return nil
		})
		if err != nil {
			return err
		}
		if got < c.batch {
			// The end of the table.
			if err := flush(); err != nil {
				return err
			}
			if got > 0 {
				c.through, c.hasThrough = heldKey, true
			}
			c.done = true
			return nil
		}
		if !c.key.unique {
			// Read the last key value's rows whole.
			held = held[:0]
			err := scanQuery(ctx, conn, sel+" where "+c.key.ident()+" = "+c.key.format(heldKey), func(row []sqltypes.Value) error {
				return fn(row[:n])
			})
			if err != nil {
				return err
			}
		}
		c.through, c.hasThrough = heldKey, true
		last := heldKey
		lo = &last
		if !time.Now().Before(c.deadline) {
			return nil
		}
	}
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
