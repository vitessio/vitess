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

package vstreamer

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

// matrixColumn is one column of the row-image type matrix, with the literal
// values inserted into it.
type matrixColumn struct {
	name   string
	def    string
	values []string
}

// rowImageMatrix lists the column types whose values must read identically, or
// canonicalize identically, from a snapshot SELECT and from a binlog row image.
var rowImageMatrix = []matrixColumn{
	{"c_tinyint", "tinyint", []string{"-128", "0", "127"}},
	{"c_utinyint", "tinyint unsigned", []string{"0", "255", "7"}},
	{"c_smallint", "smallint", []string{"-32768", "0", "32767"}},
	{"c_mediumint", "mediumint", []string{"-8388608", "1", "8388607"}},
	{"c_int", "int", []string{"-2147483648", "0", "2147483647"}},
	{"c_uint", "int unsigned", []string{"0", "4294967295", "1"}},
	{"c_bigint", "bigint", []string{"-9223372036854775808", "0", "9223372036854775807"}},
	{"c_ubigint", "bigint unsigned", []string{"0", "18446744073709551615", "1"}},
	{"c_float", "float", []string{"1.5", "-0.1", "3.4028234e38"}},
	{"c_double", "double", []string{"1.5", "-0.1", "1e-300"}},
	{"c_decimal", "decimal(10,3)", []string{"1.5", "-0.001", "1234567.000"}},
	{"c_decimal0", "decimal(20,0)", []string{"0", "-99999999999999999999", "42"}},
	{"c_bit", "bit(10)", []string{"b'0'", "b'1111111111'", "b'101'"}},
	{"c_year", "year", []string{"1901", "2155", "2026"}},
	{"c_date", "date", []string{"'1000-01-01'", "'9999-12-31'", "'2026-12-10'"}},
	{"c_time", "time", []string{"'-838:59:59'", "'838:59:59'", "'00:00:00'"}},
	{"c_time3", "time(3)", []string{"'12:34:56.789'", "'-00:00:00.001'", "'00:00:00.000'"}},
	{"c_datetime", "datetime", []string{"'1000-01-01 00:00:00'", "'9999-12-31 23:59:59'", "'2026-12-10 12:00:00'"}},
	{"c_datetime6", "datetime(6)", []string{"'2026-12-10 12:00:00.000001'", "'2026-12-10 12:00:00.500000'", "'2026-12-10 12:00:00'"}},
	{"c_timestamp", "timestamp null", []string{"'2000-01-01 00:00:00'", "'2037-06-01 03:14:07'", "'2026-12-10 12:00:00'"}},
	{"c_timestamp2", "timestamp(2) null", []string{"'2026-12-10 12:00:00.12'", "'2026-12-10 12:00:00.5'", "'2026-12-10 12:00:00'"}},
	{"c_char", "char(5)", []string{"'a'", "'a  '", "''"}},
	{"c_char_l1", "char(5) character set latin1", []string{"'é'", "'a '", "'abcde'"}},
	{"c_varchar", "varchar(20)", []string{"'a'", "'a  '", "'Ünïcödé 😀'"}},
	{"c_varchar_l1", "varchar(20) character set latin1", []string{"'é'", "'a '", "'abc'"}},
	{"c_varchar_bin", "varchar(20) collate utf8mb4_bin", []string{"'A'", "'a '", "''"}},
	{"c_binary", "binary(4)", []string{"x'01'", "x'01000000'", "x'00000000'"}},
	{"c_varbinary", "varbinary(10)", []string{"x'00'", "x'0100'", "''"}},
	{"c_text", "text", []string{"'t'", "'t  '", "''"}},
	{"c_blob", "blob", []string{"x'00ff'", "''", "x'61'"}},
	{"c_enum", "enum('x','y','z ')", []string{"'x'", "'z'", "'y'"}},
	{"c_set", "set('a','b','c')", []string{"'a,c'", "''", "'b'"}},
	{"c_json", "json", []string{`'{"b": 1, "a": [1.5, "x", null, true]}'`, `'1.0'`, `'"s"'`}},
	{"c_float2", "float", []string{"0.1", "1e-45", "-0.0"}},
	{"c_float3", "float", []string{"16777217", "123456.789", "1.17549435e-38"}},
	{"c_double2", "double", []string{"0.1+0.2", "1.7976931348623157e308", "5e-324"}},
	{"c_double3", "double", []string{"-0.0", "123456789012345678", "2.5e-10"}},
	{"c_json_num", "json", []string{`'[0.1, 1e300, -0.0, 18446744073709551615, -9223372036854775808, 3.0]'`, `'{"k": 12345678901234567890}'`, `'1e-7'`}},
	{"c_json_str", "json", []string{`'"\\u00e9\\n\\t\\"q\\" 😀 </"'`, `'{"z": 1, "a": 2, "m": {"y": [], "b": {}}}'`, `'{"": null, "a b": false}'`}},
	{"c_json_opq", "json", []string{"json_array(cast('2026-12-10' as date), cast('12:34:56.5' as time(1)), cast('2026-12-10 01:02:03.25' as datetime(2)))", "json_object('d', cast(1.50 as decimal(5,2)), 'u', cast(7 as unsigned))", "json_array(x'00ff', cast(2.5 as float))"}},
}

// TestRowImageMatrix reads the same rows from a snapshot SELECT and from binlog
// row images, and checks that every value, every row and the table sum hash
// alike in both modes of the canonical row hash. It is the type-matrix oracle
// for any state that is seeded by a SELECT and then kept up from the binlog.
//
// Without normalization the two sides differ only for FLOAT and DOUBLE: the
// row image prints "1.5E+00" where the SELECT prints "1.5", and a FLOAT's SELECT
// text has too few digits to recover the stored value ("3.40282e38" for
// 3.4028235E+38).
func TestRowImageMatrix(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	var defs []string
	defs = append(defs, "id int primary key")
	for _, c := range rowImageMatrix {
		defs = append(defs, fmt.Sprintf("%s %s", c.name, c.def))
	}
	execStatements(t, []string{"create table rim(" + strings.Join(defs, ", ") + ")"})
	t.Cleanup(func() { execStatements(t, []string{"drop table rim"}) })
	engine.se.Reload(context.Background())

	start, err := replication.DecodePosition(primaryPosition(t))
	require.NoError(t, err)

	nrows := len(rowImageMatrix[0].values)
	var inserts []string
	for r := range nrows {
		vals := []string{strconv.Itoa(r + 1)}
		for _, c := range rowImageMatrix {
			vals = append(vals, c.values[r])
		}
		inserts = append(inserts, "insert into rim values ("+strings.Join(vals, ", ")+")")
	}
	// A fourth row of NULLs.
	nulls := []string{strconv.Itoa(nrows + 1)}
	for range rowImageMatrix {
		nulls = append(nulls, "null")
	}
	inserts = append(inserts, "insert into rim values ("+strings.Join(nulls, ", ")+")")
	execStatements(t, inserts)

	// Binlog side.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var streamFields []*querypb.Field
	streamRows := map[string][]sqltypes.Value{}
	errCh := make(chan error, 1)
	go func() {
		filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "rim", Filter: "select * from rim"}}}
		errCh <- engine.StreamInProcess(ctx, start, filter, throttlerapp.VStreamerName,
			func(evs []*binlogdatapb.VEvent, _ GTIDPositions) error {
				for _, ev := range evs {
					switch ev.Type {
					case binlogdatapb.VEventType_FIELD:
						streamFields = ev.FieldEvent.Fields
					case binlogdatapb.VEventType_ROW:
						for _, rc := range ev.RowEvent.RowChanges {
							row := sqltypes.MakeRowTrusted(streamFields, rc.After)
							streamRows[row[0].ToString()] = row
						}
					}
				}
				if len(streamRows) == nrows+1 {
					cancel()
				}
				return nil
			}, nil)
	}()
	<-ctx.Done()
	<-errCh
	require.Len(t, streamRows, nrows+1, "missing streamed rows")

	// Snapshot side, read the way the row hash requires.
	cols := rowhash.ColumnsFromFields(streamFields)
	exact, err := rowhash.New(cols, rowhash.ModeExact)
	require.NoError(t, err)
	snap, err := StartSnapshot(t.Context(), env.TabletEnv.Config().DB.AppWithDB(), SnapshotOptions{Tables: []string{"rim"}})
	require.NoError(t, err)
	defer snap.Close()
	for _, q := range rowhash.SessionQueries {
		_, err = snap.Conns[0].ExecuteFetch(q, 0, false)
		require.NoError(t, err)
	}
	qr, err := snap.Conns[0].ExecuteFetch("select "+strings.Join(exact.SelectExprs(), ", ")+" from rim order by id", 100, false)
	require.NoError(t, err)
	require.Len(t, qr.Rows, nrows+1)

	for _, mode := range []rowhash.Mode{rowhash.ModeExact, rowhash.ModeCollated} {
		t.Run(mode.String(), func(t *testing.T) {
			// Column by column first, so that a failure names the type.
			for i, col := range cols {
				h, err := rowhash.New([]rowhash.Column{col}, mode)
				require.NoError(t, err)
				for _, srow := range qr.Rows {
					id := srow[0].ToString()
					brow := streamRows[id]
					hs, err := h.Hash(srow[i : i+1])
					require.NoError(t, err, "select %s row %s", col.Name, id)
					hb, err := h.Hash(brow[i : i+1])
					require.NoError(t, err, "row image %s row %s", col.Name, id)
					assert.Equalf(t, hs, hb, "%s (%v) row %s: select %q, row image %q",
						col.Name, col.Type, id, srow[i].Raw(), brow[i].Raw())
				}
			}
			// Then whole rows, and the table sum.
			h, err := rowhash.New(cols, mode)
			require.NoError(t, err)
			var sumSelect, sumStream rowhash.Sum
			for _, srow := range qr.Rows {
				hs, err := h.Hash(srow)
				require.NoError(t, err)
				hb, err := h.Hash(streamRows[srow[0].ToString()])
				require.NoError(t, err)
				assert.Equal(t, hs, hb, "row %s", srow[0].ToString())
				sumSelect = sumSelect.Add(hs)
				sumStream = sumStream.Add(hb)
			}
			assert.Equal(t, sumSelect, sumStream)
		})
	}
}
