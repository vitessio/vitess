/*
Copyright 2023 The Vitess Authors.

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

package evalengine_test

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/olekukonko/tablewriter"
	"github.com/olekukonko/tablewriter/tw"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/evalengine/testcases"
)

func makeFields(values []sqltypes.Value) (fields []*querypb.Field) {
	for i, v := range values {
		field := &querypb.Field{
			Name: fmt.Sprintf("column%d", i),
			Type: v.Type(),
		}
		if sqltypes.IsText(field.Type) {
			field.Charset = uint32(collations.CollationUtf8mb4ID)
		} else {
			field.Charset = uint32(collations.CollationBinaryID)
		}
		fields = append(fields, field)
	}
	return
}

type Tracker struct {
	buf              strings.Builder
	tbl              *tablewriter.Table
	supported, total int
}

func NewTracker() *Tracker {
	track := &Tracker{}
	track.tbl = tablewriter.NewTable(
		&track.buf,
		tablewriter.WithAlignment(tw.Alignment{
			tw.AlignLeft,
			tw.AlignRight,
			tw.AlignRight,
			tw.AlignRight,
		}),
		tablewriter.WithFooterAlignmentConfig(tw.CellAlignment{
			Global: tw.AlignRight,
		}),
		tablewriter.WithRendition(tw.Rendition{
			Borders: tw.BorderNone,
		}),
	)
	return track
}

func (s *Tracker) Add(name string, supported, total int) {
	s.tbl.Append([]string{
		name,
		strconv.Itoa(supported),
		strconv.Itoa(total),
		fmt.Sprintf("%.02f%%", 100*float64(supported)/float64(total)),
	})
	s.supported += supported
	s.total += total
}

func (s *Tracker) String() string {
	s.tbl.Footer(
		"",
		strconv.Itoa(s.supported),
		strconv.Itoa(s.total),
		fmt.Sprintf("%.02f%%", 100*float64(s.supported)/float64(s.total)),
	)
	_ = s.tbl.Render() // Ignore render error as this is output formatting
	return s.buf.String()
}

func TestOneCase(t *testing.T) {
	query := ``
	if query == "" {
		t.Skip("no query to test")
	}
	venv := vtenv.NewTestEnv()
	env := evalengine.EmptyExpressionEnv(venv)
	testCompilerCase(t, query, venv, nil, env)
}

func TestCompilerReference(t *testing.T) {
	// This test runs a lot of queries and compares the results of the evalengine in eval mode to the results of the compiler.
	now := time.Now()
	evalengine.SystemTime = func() time.Time { return now }
	defer func() { evalengine.SystemTime = time.Now }()

	track := NewTracker()
	venv := vtenv.NewTestEnv()
	for _, tc := range testcases.Cases {
		t.Run(tc.Name(), func(t *testing.T) {
			var supported, total int
			env := evalengine.EmptyExpressionEnv(venv)

			tc.Run(func(query string, row []sqltypes.Value, _ bool) {
				env.Row = evalRow(t, venv, row)
				total++
				testCompilerCase(t, query, venv, tc.Schema, env)
				if !t.Failed() {
					supported++
				}
			})

			track.Add(tc.Name(), supported, total)
		})
	}

	t.Logf("\n%s", track.String())
}

// evalRow builds the row values a case writes as SQL expressions with the
// evalengine, where the integration test has MySQL build them.
func evalRow(t *testing.T, venv *vtenv.Environment, row []sqltypes.Value) []sqltypes.Value {
	out := make([]sqltypes.Value, len(row))
	for i, v := range row {
		if v.Type() != sqltypes.Expression {
			out[i] = v
			continue
		}
		stmt, err := venv.Parser().ParseExpr(v.RawStr())
		require.NoError(t, err)
		expr, err := evalengine.Translate(stmt, &evalengine.Config{Collation: collations.CollationUtf8mb4ID, Environment: venv})
		require.NoError(t, err)
		res, err := evalengine.EmptyExpressionEnv(venv).Evaluate(expr)
		require.NoError(t, err)
		out[i] = res.Value(collations.CollationUtf8mb4ID)
	}
	return out
}

func testCompilerCase(t *testing.T, query string, venv *vtenv.Environment, schema []*querypb.Field, env *evalengine.ExpressionEnv) {
	stmt, err := venv.Parser().ParseExpr(query)
	if err != nil {
		// no need to test un-parseable queries
		return
	}

	fields := evalengine.FieldResolver(schema)
	cfg := &evalengine.Config{
		ResolveColumn:     fields.Column,
		ResolveType:       fields.Type,
		Collation:         collations.CollationUtf8mb4ID,
		Environment:       venv,
		NoConstantFolding: true,
	}

	converted, err := evalengine.Translate(stmt, cfg)
	if err != nil {
		return
	}

	var expected evalengine.EvalResult
	var evalErr error
	assert.NotPanics(t, func() {
		expected, evalErr = env.EvaluateAST(converted)
	})
	var res evalengine.EvalResult
	var vmErr error
	assert.NotPanics(t, func() {
		res, vmErr = env.Evaluate(converted)
	})
	switch {
	case vmErr == nil && evalErr == nil:
		eval := expected.String()
		comp := res.String()
		assert.Equalf(t, eval, comp, "bad evaluation from compiler:\nSQL:  %s\nEval: %s\nComp: %s", query, eval, comp)
		assert.Equalf(t, expected.Collation(), res.Collation(), "bad collation from compiler:\nSQL:  %s\nEval: %s\nComp: %s", query, colldata.Lookup(expected.Collation()).Name(), colldata.Lookup(res.Collation()).Name())
	case vmErr == nil:
		assert.Failf(t, "failed evaluation from evalengine", "failed evaluation from evalengine:\nSQL:  %s\nError: %s", query, evalErr)
	case evalErr == nil:
		assert.Failf(t, "failed evaluation from compiler", "failed evaluation from compiler:\nSQL:  %s\nError: %s", query, vmErr)
	case evalErr.Error() != vmErr.Error():
		assert.Failf(t, "error mismatch", "error mismatch:\nSQL:  %s\nError eval: %s\nError comp: %s", query, evalErr, vmErr)
	}
}

func TestCompilerSingle(t *testing.T) {
	testCases := []struct {
		expression string
		values     []sqltypes.Value
		result     string
		collation  collations.ID
		typeWanted evalengine.Type
	}{
		{
			expression: "1 + column0",
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     "INT64(2)",
		},
		{
			// A NULL string operand must collapse both LOCATE operands before outer
			// expressions consume the result.
			expression: "null <=> locate('foo', column0)",
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     "INT64(1)",
		},
		{
			// A leftover operand would make IFNULL overflow the VM stack.
			expression: "ifnull(locate('foo', column0), 7)",
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     "INT64(7)",
		},
		{
			// A NULL position must collapse all three LOCATE operands.
			expression: "ifnull(locate('foo', 'foobar', column0), 7)",
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     "INT64(7)",
		},
		{
			// A NULL length must collapse all three SUBSTRING operands.
			expression: "null <=> substring('abc', 1, column0)",
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     "INT64(1)",
		},
		{
			expression: "ifnull(substring('abc', 1, column0), 'x')",
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     `VARCHAR("x")`,
		},
		{
			expression: "1 + column0",
			values:     []sqltypes.Value{sqltypes.NewFloat64(1)},
			result:     "FLOAT64(2)",
		},
		{
			expression: "1.0e0 - column0",
			values:     []sqltypes.Value{sqltypes.NewFloat64(1)},
			result:     "FLOAT64(0)",
		},
		{
			expression: "128 - column0",
			values:     []sqltypes.Value{sqltypes.NewFloat64(1)},
			result:     "FLOAT64(127)",
		},
		{
			expression: "(128 - column0) * 3",
			values:     []sqltypes.Value{sqltypes.NewFloat64(1)},
			result:     "FLOAT64(381)",
		},
		{
			expression: "ROUND(column0)",
			values:     []sqltypes.Value{sqltypes.NewFloat64(2.5)},
			result:     "FLOAT64(2)",
		},
		{
			expression: "ROUND(column0)",
			values:     []sqltypes.Value{sqltypes.NewFloat64(3.5)},
			result:     "FLOAT64(4)",
		},
		{
			expression: "ROUND(column0)",
			values:     []sqltypes.Value{sqltypes.NewFloat64(-2.5)},
			result:     "FLOAT64(-2)",
		},
		{
			expression: "ROUND(column0, 2)",
			values:     []sqltypes.Value{sqltypes.NewFloat64(0.125)},
			result:     "FLOAT64(0.12)",
		},
		{
			expression: "ROUND(column0, -1)",
			values:     []sqltypes.Value{sqltypes.NewFloat64(25)},
			result:     "FLOAT64(20)",
		},
		{
			expression: "ROUND(2.5)",
			result:     "DECIMAL(3)",
		},
		{
			expression: "ROUND(-2.5)",
			result:     "DECIMAL(-3)",
		},
		{
			expression: "ROUND(column0)",
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte("12.5"))},
			result:     "FLOAT64(12)",
			typeWanted: evalengine.NewTypeEx(sqltypes.Float64, collations.CollationBinaryID, true, 0, 0, nil),
		},
		{
			// The double does not keep the precision of the TIME.
			expression: "ROUND(TIME'10:11:12.5')",
			result:     "FLOAT64(101112)",
			typeWanted: evalengine.NewTypeEx(sqltypes.Float64, collations.CollationBinaryID, false, 0, 0, nil),
		},
		{
			expression: "ROUND(TIME'10:11:12.5', 1)",
			result:     "FLOAT64(101112.5)",
			typeWanted: evalengine.NewTypeEx(sqltypes.Float64, collations.CollationBinaryID, false, 0, 0, nil),
		},
		{
			expression: "TRUNCATE(TIME'10:11:12.5', 1)",
			result:     "FLOAT64(101112.5)",
			typeWanted: evalengine.NewTypeEx(sqltypes.Float64, collations.CollationBinaryID, false, 0, 0, nil),
		},
		{
			// Only the second argument can be NULL.
			expression: "TRUNCATE(1, column0)",
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     "NULL",
			typeWanted: evalengine.NewTypeEx(sqltypes.Int64, collations.CollationBinaryID, true, 0, 0, nil),
		},
		{
			expression: "CRC32(column0)",
			values:     []sqltypes.Value{sqltypes.NewVarChar("a")},
			result:     "UINT64(3904355907)",
			typeWanted: evalengine.NewTypeEx(sqltypes.Uint64, collations.CollationBinaryID, true, 0, 0, nil),
		},
		{
			expression: "UPPER(column0)",
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `VARCHAR("1")`,
			typeWanted: evalengine.NewTypeEx(sqltypes.VarChar, collations.CollationUtf8mb4ID, true, 0, 0, nil),
		},
		{
			expression: "LOWER(column0)",
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`["A"]`))},
			result:     `VARCHAR("[\"a\"]")`,
			collation:  collations.CollationUtf8mb4BinID,
			typeWanted: evalengine.NewTypeEx(sqltypes.VarChar, collations.CollationUtf8mb4BinID, true, 0, 0, nil),
		},
		{
			expression: "LOWER(UPPER(column0))",
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`["a"]`))},
			result:     `VARCHAR("[\"a\"]")`,
			collation:  collations.CollationUtf8mb4BinID,
		},
		{
			expression: "LOWER(column0 COLLATE utf8mb4_bin)",
			values:     []sqltypes.Value{sqltypes.NewVarChar("ABC")},
			result:     `VARCHAR("abc")`,
			collation:  collations.CollationUtf8mb4BinID,
		},
		{
			expression: "UPPER(column0)",
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`["ÿⱥ𐐨"]`)),
			},
			result:    `VARCHAR("[\"Ÿⱥ𐐨\"]")`,
			collation: collations.CollationUtf8mb4BinID,
		},
		{
			// KELVIN SIGN lowers to k, but capital ẞ and DESERET 𐐀 keep their case.
			expression: "LOWER(column0)",
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte("[\"Ÿ\u212aẞ\U00010400\"]")),
			},
			result:    `VARCHAR("[\"ÿkẞ𐐀\"]")`,
			collation: collations.CollationUtf8mb4BinID,
		},
		{
			expression: "1.0e0 < column0",
			values:     []sqltypes.Value{sqltypes.NewFloat64(2)},
			result:     "INT64(1)",
		},
		{
			expression: "1.0e0 < column0",
			values:     []sqltypes.Value{sqltypes.NewFloat64(-1)},
			result:     "INT64(0)",
		},
		{
			expression: `'foo' = 'FOO' collate utf8mb4_0900_as_cs`,
			result:     "INT64(0)",
		},
		{
			expression: `'foo' < 'bar'`,
			result:     "INT64(0)",
		},
		{
			expression: `case when false then 0 else 18446744073709551615 end`,
			result:     `DECIMAL(18446744073709551615)`,
		},
		{
			expression: `case when true then _binary "foobar" else 'foo' collate utf8mb4_0900_as_cs end`,
			result:     `VARCHAR("foobar")`,
		},
		{
			expression: `- 18446744073709551615`,
			result:     `DECIMAL(-18446744073709551615)`,
		},
		{
			expression: `CAST(CAST(true AS JSON) AS BINARY)`,
			result:     `BLOB("true")`,
		},
		{
			expression: `JSON_ARRAY(true, 1.0)`,
			result:     `JSON("[true, 1.0]")`,
		},
		{
			expression: `cast(true as json) + 0`,
			result:     `FLOAT64(1)`,
		},
		{
			expression: `CAST(CAST(0 AS JSON) AS CHAR(16))`,
			result:     `VARCHAR("0")`,
		},
		{
			expression: `1 OR cast('invalid' as json)`,
			result:     `INT64(1)`,
		},
		{
			expression: `NULL AND 1`,
			result:     `NULL`,
		},
		{
			expression: `CONV(-1.5e0, 1.5e0, 1.5e0)`,
			result:     `VARCHAR("1111111111111111111111111111111111111111111111111111111111111111")`,
		},
		{
			expression: `CONV(9223372036854775810.4, 13, 7)`,
			result:     `VARCHAR("45012021522523134134601")`,
		},
		{
			expression: `CONV(-9223372036854775809, 13e0, 13e0)`,
			result:     `VARCHAR("0")`,
		},
		{
			expression: `0 + time '10:04:58'`,
			result:     `INT64(100458)`,
		},
		{
			expression: `0 + time '101:34:58'`,
			result:     `INT64(1013458)`,
		},
		{
			expression: `time '10:04:58' < '101:34:58'`,
			result:     `INT64(1)`,
		},
		{
			expression: `1.7 / 173458`,
			result:     `DECIMAL(0.00001)`,
		},
		{
			expression: `cast(time '5 12:34:58' as json)`,
			result:     `JSON("\"04:34:58.000000\"")`,
		},
		{
			expression: `CAST(20000229235959.999950 AS DATETIME(4))`,
			result:     `DATETIME("2000-03-01 00:00:00.0000")`,
		},
		{
			expression: `CAST(1.5678 AS TIME(2))`,
			result:     `TIME("00:00:01.57")`,
		},
		{
			expression: `CAST(235959.995 AS TIME(2))`,
			result:     `TIME("24:00:00.00")`,
		},
		{
			expression: `CAST(-235959.995 AS TIME(2))`,
			result:     `TIME("-24:00:00.00")`,
		},
		{
			expression: `WEEK('2000-01-02', 6)`,
			result:     `INT64(1)`,
		},
		{
			expression: `WEEK(date '2000-01-01', 4)`,
			result:     `INT64(0)`,
		},
		{
			// This is the day of DST change in Europe/Amsterdam when
			// the year started on a Wednesday. Regression test for
			// using 24 hour time diffing instead of days.
			expression: `WEEK(date '2014-10-26', 6)`,
			result:     `INT64(44)`,
		},
		{
			expression: `MAKEDATE(cast('invalid' as json), NULL)`,
			result:     `NULL`,
		},
		{
			expression: `MAKETIME(NULL, '', cast('invalid' as json))`,
			result:     `NULL`,
		},
		{
			expression: `1 = ' 1 '`,
			result:     `INT64(1)`,
		},
		{
			expression: `CAST(' 0 ' AS TIME)`,
			result:     `TIME("00:00:00")`,
		},
		{
			expression: `CAST('0' AS TIME)`,
			result:     `TIME("00:00:00")`,
		},
		{
			expression: `timestamp '2000-01-01 10:34:58.978654' DIV '\t1 foo\t'`,
			result:     `INT64(20000101103458)`,
		},
		{
			expression: `UNHEX('f')`,
			result:     `VARBINARY("\x0f")`,
		},
		{
			// MySQL reads this text to the double 1.0, which is no hex string.
			expression: `UNHEX(CAST('0.9999999999999999' AS JSON))`,
			result:     `NULL`,
		},
		{
			// JSON strings compare by their bytes, where a newline sorts below a
			// space; the escaped text would put its backslash above the space.
			expression: `CAST('"\\n"' AS JSON) < CAST('" "' AS JSON)`,
			result:     `INT64(1)`,
		},
		{
			expression: `CAST('"a\\"b"' AS JSON) < CAST('"a#b"' AS JSON)`,
			result:     `INT64(1)`,
		},
		{
			// No padding: a trailing space makes a different string.
			expression: `CAST('"a"' AS JSON) = CAST('"a "' AS JSON)`,
			result:     `INT64(0)`,
		},
		{
			expression: `STRCMP(1234, '12_4')`,
			result:     `INT64(-1)`,
		},
		{
			expression: `INTERVAL(0, 0, 0, 0)`,
			result:     `INT64(3)`,
		},
		{
			expression: `INTERVAL(0, 0, 1, 0)`,
			result:     `INT64(1)`,
		},
		{
			expression: `INTERVAL(0, 1, 0, 0)`,
			result:     `INT64(0)`,
		},
		{
			expression: `INTERVAL(0, -1, 0, 0)`,
			result:     `INT64(3)`,
		},
		{
			expression: `INTERVAL(0, 1, 1, 1)`,
			result:     `INT64(0)`,
		},
		{
			expression: `INTERVAL(0, -1, -1, -1)`,
			result:     `INT64(3)`,
		},
		{
			expression: `INTERVAL(0, 0, 0, 1)`,
			result:     `INT64(2)`,
		},
		{
			expression: `INTERVAL(0, 0, 0, -1)`,
			result:     `INT64(3)`,
		},
		{
			expression: `INTERVAL(0, NULL, 0, 0)`,
			result:     `INT64(3)`,
		},
		{
			expression: `INTERVAL(NULL, 0, 0, 0)`,
			result:     `INT64(-1)`,
		},
		{
			expression: `INTERVAL(0, 0, 0, NULL)`,
			result:     `INT64(3)`,
		},
		{
			expression: `INTERVAL(0, 0, 0, NULL, 1, 1)`,
			result:     `INT64(3)`,
		},
		{
			expression: `INTERVAL(0, 0, 2, NULL, 1, 1)`,
			result:     `INT64(1)`,
		},
		{
			expression: `INTERVAL(0, 2, -1, NULL, -1, 1)`,
			result:     `INT64(0)`,
		},
		{
			expression: `INTERVAL(0, 2, NULL, NULL, -1, 1)`,
			result:     `INT64(0)`,
		},
		{
			expression: `INTERVAL(0, NULL, NULL, NULL, -1, 1)`,
			result:     `INT64(4)`,
		},
		{
			expression: `INTERVAL(0, 0, 0, -1, NULL, 1)`,
			result:     `INT64(4)`,
		},
		{
			expression: `INTERVAL(0, 0, 0, -1, NULL, NULL, 1)`,
			result:     `INT64(5)`,
		},
		{
			expression: `REGEXP_REPLACE(1234, 12, 6, 1)`,
			result:     `TEXT("634")`,
		},
		{
			expression: `_latin1 0xFF`,
			result:     `VARCHAR("ÿ")`,
		},
		{
			expression: `TRIM(_latin1 0xA078A0 FROM _utf8mb4 0xC2A078C2A0)`,
			result:     `VARCHAR("")`,
		},
		{
			expression: `CONCAT_WS("😊😂🤢", date '2000-01-01', _latin1 0xFF)`,
			result:     `VARCHAR("2000-01-01😊😂🤢ÿ")`,
		},
		{
			expression: `concat('test', _latin1 0xff)`,
			result:     `VARCHAR("testÿ")`,
		},
		{
			expression: `WEIGHT_STRING('foobar' as char(3))`,
			result:     `VARBINARY("\x1c\xe5\x1d\xdd\x1d\xdd")`,
		},
		{
			expression: `CAST(time '5 10:34:58' AS DATETIME)`,
			result:     `DATETIME("2023-10-29 10:34:58")`,
		},
		{
			expression: `CAST(time '130:34:58' AS DATETIME)`,
			result:     `DATETIME("2023-10-29 10:34:58")`,
		},
		{
			expression: `UNIX_TIMESTAMP(time '5 10:34:58')`,
			result:     `INT64(1698572098)`,
		},
		{
			expression: `CONV(-1, -1.5e0, 3.141592653589793)`,
			result:     `VARCHAR("11112220022122120101211020120210210211220")`,
		},
		{
			expression: `column0 between 10 and 20`,
			values:     []sqltypes.Value{sqltypes.NewInt16(15)},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 between 10 and 20`,
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     `NULL`,
		},
		{
			expression: `1 + 0b1001`,
			result:     `INT64(10)`,
		},
		{
			expression: `1 + 0x6`,
			result:     `UINT64(7)`,
		},
		{
			expression: `0 DIV 0b1001`,
			result:     `INT64(0)`,
		},
		{
			expression: `0 & 0b1001`,
			result:     `UINT64(0)`,
		},
		{
			expression: `CAST(0b1001 AS DECIMAL)`,
			result:     `DECIMAL(9)`,
		},
		{
			expression: `-0b1001`,
			result:     `FLOAT64(-9)`,
		},
		{
			expression: `'2020-01-01' + interval month(date_sub(FROM_UNIXTIME(1234), interval 1 month))-1 month`,
			result:     `CHAR("2020-12-01")`,
		},
		{
			expression: `case column0 when 1 then column1 else column2 end`,
			values:     []sqltypes.Value{sqltypes.NewInt64(42), sqltypes.NewVarChar("sole"), sqltypes.NewInt64(0)},
			result:     `VARCHAR("0")`,
			collation:  collations.CollationUtf8mb4ID,
		},
		{
			expression: `UNIX_TIMESTAMP(0.0) + 1`,
			result:     `DECIMAL(1.0)`,
		},
		{
			expression: `UNIX_TIMESTAMP(0.000) + 1`,
			result:     `DECIMAL(1.000)`,
		},
		{
			expression: `UNIX_TIMESTAMP(-1.5) + 1`,
			result:     `DECIMAL(1.0)`,
		},
		{
			expression: `UNIX_TIMESTAMP(-1.500) + 1`,
			result:     `DECIMAL(1.000)`,
		},
		{
			expression: `UNIX_TIMESTAMP(0x0) + 1`,
			result:     `INT64(1)`,
		},
		{
			expression: `UNIX_TIMESTAMP(timestamp '2000-01-01 10:34:58.123456') + 1`,
			result:     `DECIMAL(946719299.123456)`,
		},
		{
			expression: `UNIX_TIMESTAMP('200001011034581111111') + 1`,
			result:     `INT64(946719299)`,
		},
		{
			expression: `CONV(-0x1, 13e0, 13e0)`,
			result:     `VARCHAR("219505A9511A867B72")`,
		},
		{
			expression: `UNIX_TIMESTAMP('20000101103458.111111') + 1`,
			result:     `DECIMAL(946719299.111111)`,
		},
		{
			expression: `cast(null * 1 as CHAR)`,
			result:     `NULL`,
		},
		{
			expression: `cast(null + 1 as CHAR)`,
			result:     `NULL`,
		},
		{
			expression: `cast(null - 1 as CHAR)`,
			result:     `NULL`,
		},
		{
			expression: `cast(null / 1 as CHAR)`,
			result:     `NULL`,
		},
		{
			expression: `cast(null % 1 as CHAR)`,
			result:     `NULL`,
		},
		{
			expression: `1 AND NULL * 1`,
			result:     `NULL`,
		},
		{
			expression: `case 0 when NULL then 1 else 0 end`,
			result:     `INT64(0)`,
		},
		{
			expression: `case when null is null then 23 else null end`,
			result:     `INT64(23)`,
		},
		{
			expression: `CAST(0 AS DATE)`,
			result:     `NULL`,
		},
		{
			expression: `DAYOFMONTH(0)`,
			result:     `INT64(0)`,
		},
		{
			expression: `week('2023-12-31', 4)`,
			result:     `INT64(53)`,
		},
		{
			expression: `week('2023-12-31', 2)`,
			result:     `INT64(53)`,
		},
		{
			expression: `week('2024-12-31', 1)`,
			result:     `INT64(53)`,
		},
		{
			expression: `week('2024-12-31', 5)`,
			result:     `INT64(53)`,
		},
		{
			expression: `FROM_UNIXTIME(time '10:04:58.5')`,
			result:     `DATETIME("1970-01-02 04:54:18.5")`,
		},
		{
			expression: `0 = time '10:04:58.1'`,
			result:     `INT64(0)`,
		},
		{
			expression: `CAST(time '32:34:58.5' AS TIME)`,
			result:     `TIME("32:34:59")`,
		},
		{
			expression: `now(6) + interval 1 day`,
			result:     `DATETIME("2023-10-25 12:00:00.123456")`,
		},
		{
			expression: `now() + interval 654321 microsecond`,
			result:     `DATETIME("2023-10-24 12:00:00.654321")`,
		},
		{
			expression: `time('1111:66:56')`,
			result:     `NULL`,
		},
		{
			expression: `locate('Å', 'a')`,
			result:     `INT64(1)`,
		},
		{
			expression: `locate('a', 'Å')`,
			result:     `INT64(1)`,
		},
		{
			expression: `locate("", "😊😂🤢", 3)`,
			result:     `INT64(3)`,
		},
		{
			expression: `REPLACE('www.mysql.com', '', 'Ww')`,
			result:     `VARCHAR("www.mysql.com")`,
		},
		{
			expression: `1 * unix_timestamp(utc_timestamp(1))`,
			result:     `DECIMAL(1698134400.1)`,
		},
		{
			expression: `1 * unix_timestamp(CONVERT_TZ(20040101120000.10e0,'+00:00','+10:00'))`,
			result:     `DECIMAL(1072990800.101563)`,
		},
		{
			expression: `1 * unix_timestamp(CONVERT_TZ(20040101120000.10,'+00:00','+10:00'))`,
			result:     `DECIMAL(1072990800.10)`,
		},
		{
			expression: `1 * unix_timestamp(CONVERT_TZ(timestamp'2004-01-01 12:00:00.10','+00:00','+10:00'))`,
			result:     `DECIMAL(1072990800.10)`,
		},
		{
			expression: `1 * unix_timestamp(CONVERT_TZ('2004-01-01 12:00:00.10','+00:00','+10:00'))`,
			result:     `DECIMAL(1072990800.10)`,
		},
		{
			expression: `1 * unix_timestamp('2004-01-01 12:00:00.10')`,
			result:     `DECIMAL(1072954800.10)`,
		},
		{
			expression: `1 * unix_timestamp(from_unixtime(1447430881.123))`,
			result:     `DECIMAL(1447430881.123)`,
		},
		{
			expression: `1 * unix_timestamp(from_unixtime('1447430881.123'))`,
			result:     `DECIMAL(1447430881.123000)`,
		},
		{
			expression: `1 * unix_timestamp(from_unixtime(time '31:34:58'))`,
			result:     `INT64(313458)`,
		},
		{
			expression: `1 * unix_timestamp(from_unixtime(time '31:34:58.123'))`,
			result:     `DECIMAL(313458.123)`,
		},
		{
			expression: `1 * unix_timestamp(time('1.0000'))`,
			result:     `DECIMAL(1698098401.0000)`,
		},
		{
			expression: `(case
               when 'PROMOTION' like 'PROMO%'
                   then 0.01
               else 0
    end) * 0.01`,
			result:     `DECIMAL(0.0001)`,
			typeWanted: evalengine.NewTypeEx(sqltypes.Decimal, collations.CollationBinaryID, false, 4, 4, nil),
		},
		{
			expression: `case when true then 0.02 else 1.000 end`,
			result:     `DECIMAL(0.02)`,
		},
		{
			expression: `case
				when false
				then timestamp'2023-10-24 12:00:00.123456'
				else timestamp'2023-10-24 12:00:00'
			end`,
			result:     `DATETIME("2023-10-24 12:00:00.000000")`,
			typeWanted: evalengine.NewTypeEx(sqltypes.Datetime, collations.CollationBinaryID, false, 6, 0, nil),
		},
		{
			expression: `convert(0xFF using utf16)`,
			result:     `VARCHAR("ÿ")`,
		},
		{
			expression: `_utf16 0xFF`,
			result:     `VARCHAR("ÿ")`,
		},
		{
			expression: `convert(0xFF using utf32)`,
			result:     `NULL`,
		},
		{
			expression: `cast(_utf32 0xFF as binary)`,
			result:     `VARBINARY("\x00\x00\x00\xff")`,
		},
		{
			expression: `cast(_utf32 0x00FF as binary)`,
			result:     `VARBINARY("\x00\x00\x00\xff")`,
		},
		{
			expression: `cast(_utf32 0x0000FF as binary)`,
			result:     `VARBINARY("\x00\x00\x00\xff")`,
		},
		{
			expression: `DATE_FORMAT(timestamp '2024-12-30 10:34:58', "%u")`,
			result:     `VARCHAR("53")`,
		},
		{
			expression: `WEEK(timestamp '2024-12-30 10:34:58', 0)`,
			result:     `INT64(52)`,
		},
		{
			expression: `WEEK(timestamp '2024-12-30 10:34:58', 1)`,
			result:     `INT64(53)`,
		},
		{
			expression: `WEEK(timestamp '2024-01-01 10:34:58', 0)`,
			result:     `INT64(0)`,
		},
		{
			expression: `WEEK(timestamp '2024-01-01 10:34:58', 1)`,
			result:     `INT64(1)`,
		},
		{
			expression: `column0 + 1`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("foo"))},
			// Returns 0, as unknown enums evaluate here to -1. We have this test to
			// exercise the path to push enums onto the stack.
			result: `FLOAT64(0)`,
		},
		{
			expression: `column0 + 1`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Set, []byte("foo"))},
			// Returns 1, as unknown sets evaluate here to 0. We have this test to
			// exercise the path to push sets onto the stack.
			result: `FLOAT64(1)`,
		},
		{
			expression: `GREATEST(NULL, '2023-10-24')`,
			result:     `NULL`,
		},
		{
			expression: `GREATEST(NULL, 1)`,
			result:     `NULL`,
		},
		{
			expression: `GREATEST(NULL, 1.0)`,
			result:     `NULL`,
		},
		{
			expression: `GREATEST(NULL, 1.0e0)`,
			result:     `NULL`,
		},
		{
			expression: `GREATEST(column0, 1.0e0)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("foo"))},
			// Enum and set are treated as strings in this case.
			result: `VARCHAR("foo")`,
		},
		{
			expression: `GREATEST(JSON_OBJECT(), JSON_ARRAY())`,
			result:     `VARCHAR("{}")`,
		},
		{
			// TRIM with a remstr removes every repeated occurrence, not only one.
			expression: `TRIM(BOTH 'x' FROM 'xxxbarxxx')`,
			result:     `VARCHAR("bar")`,
		},
		{
			expression: `TRIM('x' FROM 'xxxbarxxx')`,
			result:     `VARCHAR("bar")`,
		},
		{
			expression: `TRIM(LEADING 'ab' FROM 'ababcab')`,
			result:     `VARCHAR("cab")`,
		},
		{
			expression: `TRIM(TRAILING '0' FROM '1.500')`,
			result:     `VARCHAR("1.5")`,
		},
	}

	tz, _ := time.LoadLocation("Europe/Madrid")
	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			fields := evalengine.FieldResolver(makeFields(tc.values))
			cfg := &evalengine.Config{
				ResolveColumn:     fields.Column,
				ResolveType:       fields.Type,
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			}

			converted, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, tz))
			env.SetTime(time.Date(2023, 10, 24, 12, 0, 0, 123456000, tz))
			env.Row = tc.values

			expected, err := env.EvaluateAST(converted)
			require.NoError(t, err)
			require.Equalf(t, tc.result, expected.String(), "bad evaluation from eval engine: got %s, want %s", expected.String(), tc.result)
			if tc.collation != collations.Unknown {
				require.Equalf(t, tc.collation, expected.Collation(), "bad collation evaluation from eval engine: got %d, want %d", expected.Collation(), tc.collation)
			}

			if tc.typeWanted.Type() != sqltypes.Unknown {
				typ, err := env.TypeOf(converted)
				require.NoError(t, err)
				require.True(t, tc.typeWanted.Equal(&typ))
			}

			// re-run the same evaluation multiple times to ensure results are always consistent
			for i := range 8 {
				res, err := env.Evaluate(converted)
				require.NoError(t, err)

				assert.Equalf(t, tc.result, res.String(), "bad evaluation from compiler: got %s, want %s (iteration %d)", res, tc.result, i)
				if tc.collation != collations.Unknown {
					require.Equalf(t, tc.collation, res.Collation(), "bad collation evaluation from compiler: got %d, want %d", res.Collation(), tc.collation)
				}
			}
		})
	}
}

func TestBindVarLiteral(t *testing.T) {
	testCases := []struct {
		expression string
		bindType   func(expr sqlparser.Expr)
		bindVar    *querypb.BindVariable
		result     string
	}{
		{
			expression: `_latin1 :vtg1 /* HEXNUM */`,
			bindType: func(expr sqlparser.Expr) {
				expr.(*sqlparser.IntroducerExpr).Expr.(*sqlparser.Argument).Type = sqltypes.HexNum
			},
			bindVar: sqltypes.HexNumBindVariable([]byte("0xFF")),
			result:  `VARCHAR("ÿ")`,
		},
		{
			expression: `cast(:vtg1 /* HEXVAL */ as char character set latin1)`,
			bindType: func(expr sqlparser.Expr) {
				expr.(*sqlparser.CastExpr).Expr.(*sqlparser.Argument).Type = sqltypes.HexVal
			},
			bindVar: sqltypes.HexValBindVariable([]byte("x'FF'")),
			result:  `VARCHAR("ÿ")`,
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			tc.bindType(expr)

			fields := evalengine.FieldResolver(makeFields(nil))
			cfg := &evalengine.Config{
				ResolveColumn:     fields.Column,
				ResolveType:       fields.Type,
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			}

			converted, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)

			result := `VARCHAR("ÿ")`

			env := evalengine.EmptyExpressionEnv(venv)
			env.BindVars = map[string]*querypb.BindVariable{
				"vtg1": tc.bindVar,
			}

			expected, err := env.EvaluateAST(converted)
			require.NoError(t, err)
			require.Equalf(t, result, expected.String(), "bad evaluation from eval engine: got %s, want %s", expected.String(), result)

			// re-run the same evaluation multiple times to ensure results are always consistent
			for i := range 8 {
				res, err := env.EvaluateVM(converted.(*evalengine.CompiledExpr))
				require.NoError(t, err)
				assert.Equalf(t, result, res.String(), "bad evaluation from compiler: got %s, want %s (iteration %d)", res, result, i)
			}
		})
	}
}

// TestBindVarLiteralMalformed pins that a malformed hex bind variable evaluated
// by the engine — which decodes the payload itself, with no SQL encoder
// involved — returns an error and never panics, in both the AST evaluator and
// the compiled VM. ValidateBindVariables rejects such payloads at the vtgate
// boundary; this closes the sink regardless of how it is reached.
func TestBindVarLiteralMalformed(t *testing.T) {
	testCases := []struct {
		name       string
		expression string
		bindType   func(expr sqlparser.Expr)
		bindVar    *querypb.BindVariable
	}{
		{
			name:       "hexnum without prefix",
			expression: `_latin1 :vtg1 /* HEXNUM */`,
			bindType: func(expr sqlparser.Expr) {
				expr.(*sqlparser.IntroducerExpr).Expr.(*sqlparser.Argument).Type = sqltypes.HexNum
			},
			bindVar: sqltypes.HexNumBindVariable([]byte("1+1")),
		},
		{
			name:       "hexnum too short",
			expression: `_latin1 :vtg1 /* HEXNUM */`,
			bindType: func(expr sqlparser.Expr) {
				expr.(*sqlparser.IntroducerExpr).Expr.(*sqlparser.Argument).Type = sqltypes.HexNum
			},
			bindVar: sqltypes.HexNumBindVariable([]byte("0")),
		},
		{
			name:       "hexval too short",
			expression: `cast(:vtg1 /* HEXVAL */ as char character set latin1)`,
			bindType: func(expr sqlparser.Expr) {
				expr.(*sqlparser.CastExpr).Expr.(*sqlparser.Argument).Type = sqltypes.HexVal
			},
			bindVar: sqltypes.HexValBindVariable([]byte("x")),
		},
		{
			name:       "hexval without quotes",
			expression: `cast(:vtg1 /* HEXVAL */ as char character set latin1)`,
			bindType: func(expr sqlparser.Expr) {
				expr.(*sqlparser.CastExpr).Expr.(*sqlparser.Argument).Type = sqltypes.HexVal
			},
			bindVar: sqltypes.HexValBindVariable([]byte("1+1")),
		},
		{
			name:       "bitnum without prefix",
			expression: `_latin1 :vtg1 /* BITNUM */`,
			bindType: func(expr sqlparser.Expr) {
				expr.(*sqlparser.IntroducerExpr).Expr.(*sqlparser.Argument).Type = sqltypes.BitNum
			},
			bindVar: sqltypes.BitNumBindVariable([]byte("1+1")),
		},
		{
			name:       "bitnum too short",
			expression: `_latin1 :vtg1 /* BITNUM */`,
			bindType: func(expr sqlparser.Expr) {
				expr.(*sqlparser.IntroducerExpr).Expr.(*sqlparser.Argument).Type = sqltypes.BitNum
			},
			bindVar: sqltypes.BitNumBindVariable([]byte("0")),
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			tc.bindType(expr)

			fields := evalengine.FieldResolver(makeFields(nil))
			cfg := &evalengine.Config{
				ResolveColumn:     fields.Column,
				ResolveType:       fields.Type,
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			}
			converted, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)

			env := evalengine.EmptyExpressionEnv(venv)
			env.BindVars = map[string]*querypb.BindVariable{"vtg1": tc.bindVar}

			require.NotPanics(t, func() {
				_, err := env.EvaluateAST(converted)
				assert.ErrorContains(t, err, "malformed")
			})
			require.NotPanics(t, func() {
				_, err := env.EvaluateVM(converted.(*evalengine.CompiledExpr))
				assert.ErrorContains(t, err, "malformed")
			})
		})
	}
}

type testVcursor struct {
	lastInsertID *uint64
	env          *vtenv.Environment
}

func (t *testVcursor) TimeZone() *time.Location {
	return time.UTC
}

func (t *testVcursor) GetKeyspace() string {
	return "apa"
}

func (t *testVcursor) SQLMode() string {
	return "oltp"
}

func (t *testVcursor) Environment() *vtenv.Environment {
	return t.env
}

func (t *testVcursor) SetLastInsertID(id uint64) {
	t.lastInsertID = &id
}

var _ evalengine.VCursor = (*testVcursor)(nil)

func TestLastInsertID(t *testing.T) {
	testCases := []struct {
		expression string
		result     uint64
		missing    bool
	}{
		{
			expression: `last_insert_id(1)`,
			result:     1,
		}, {
			expression: `12`,
			missing:    true,
		}, {
			expression: `last_insert_id(666)`,
			result:     666,
		}, {
			expression: `last_insert_id(null)`,
			result:     0,
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			cfg := &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				NoConstantFolding: true,
				NoCompilation:     false,
				Environment:       venv,
			}
			t.Run("eval", func(t *testing.T) {
				cfg.NoCompilation = true
				runTest(t, expr, cfg, tc)
			})
			t.Run("compiled", func(t *testing.T) {
				cfg.NoCompilation = false
				runTest(t, expr, cfg, tc)
			})
		})
	}
}

func runTest(t *testing.T, expr sqlparser.Expr, cfg *evalengine.Config, tc struct {
	expression string
	result     uint64
	missing    bool
},
) {
	converted, err := evalengine.Translate(expr, cfg)
	require.NoError(t, err)

	vc := &testVcursor{env: vtenv.NewTestEnv()}
	env := evalengine.NewExpressionEnv(context.Background(), nil, vc)

	_, err = env.Evaluate(converted)
	require.NoError(t, err)
	if tc.missing {
		require.Nil(t, vc.lastInsertID)
	} else {
		require.NotNil(t, vc.lastInsertID)
		require.Equal(t, tc.result, *vc.lastInsertID)
	}
}

func TestCompilerNonConstant(t *testing.T) {
	testCases := []struct {
		expression string
	}{
		{
			expression: "RANDOM_BYTES(4)",
		},
		{
			expression: "UUID()",
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			cfg := &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			}

			converted, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)

			env := evalengine.EmptyExpressionEnv(venv)
			var prev string
			for range 1000 {
				expected, err := env.EvaluateAST(converted)
				require.NoError(t, err)
				require.NotEqualf(t, prev, expected.String(), "constant evaluation from eval engine: got %s multiple times", expected.String())
				prev = expected.String()
			}

			// re-run the same evaluation multiple times to ensure results are always consistent
			for range 1000 {
				res, err := env.EvaluateVM(converted.(*evalengine.CompiledExpr))
				require.NoError(t, err)
				require.NotEqualf(t, prev, res.String(), "constant evaluation from eval engine: got %s multiple times", res.String())
				prev = res.String()
			}
		})
	}
}

// TestCompiledJSONInList checks that a compiled IN over a list of JSON literals
// agrees with the interpreter. The compiled form builds a static hash table and
// treats a hash hit as equality without comparing the candidate, so documents
// that share a shape but not a value must not collide.
func TestCompiledJSONInList(t *testing.T) {
	testCases := []struct {
		expression string
		value      string
		result     string
	}{
		{`column0 IN (JSON_ARRAY(2))`, `[1]`, `INT64(0)`},
		{`column0 IN (JSON_ARRAY(1))`, `[1]`, `INT64(1)`},
		{`column0 IN (JSON_ARRAY(1, 2))`, `[2, 1]`, `INT64(0)`},
		{`column0 IN (JSON_OBJECT('b', 2))`, `{"a": 1}`, `INT64(0)`},
		{`column0 IN (JSON_OBJECT('a', 1))`, `{"a": 1}`, `INT64(1)`},
		{`column0 IN (JSON_OBJECT('a', JSON_ARRAY(1)))`, `{"a": [2]}`, `INT64(0)`},
		{`column0 NOT IN (JSON_ARRAY(2))`, `[1]`, `INT64(1)`},
		{`column0 NOT IN (JSON_ARRAY(1))`, `[1]`, `INT64(0)`},
		{`column0 IN (CAST(2 AS JSON))`, `1`, `INT64(0)`},
		{`column0 IN (CAST(1.0 AS JSON))`, `1`, `INT64(1)`},
		// A column or bind document reads correctly rounded; the same text in JSON reads MySQL's way.
		{`column0 IN (JSON_ARRAY(92851060.59457423e0))`, `[92851060.59457423]`, `INT64(1)`},
		{`column0 IN (CAST('[92851060.59457423]' AS JSON))`, `[92851060.59457423]`, `INT64(0)`},
		{`column0 IN (JSON_ARRAY(1, JSON_OBJECT('b', 92851060.59457423e0)))`, `[1, {"b": 92851060.59457423}]`, `INT64(1)`},
		{`column0 IN (CAST('[1, {"b": 92851060.59457423}]' AS JSON))`, `[1, {"b": 92851060.59457423}]`, `INT64(0)`},
		{`:j IN (JSON_ARRAY(92851060.59457423e0))`, `[92851060.59457423]`, `INT64(1)`},
		{`:j IN (CAST('[92851060.59457423]' AS JSON))`, `[92851060.59457423]`, `INT64(0)`},
		// A printed number with digits no double holds is a decimal, and matches by those digits.
		{`column0 IN (JSON_ARRAY(9007199254740993))`, `[9007199254740993.0]`, `INT64(1)`},
		{`column0 IN (JSON_ARRAY(CAST(9007199254740993 AS DECIMAL(17,1))))`, `[9007199254740993.0]`, `INT64(1)`},
		{`column0 IN (JSON_ARRAY(9007199254740992))`, `[9007199254740993.0]`, `INT64(0)`},
		{`column0 IN (CAST('[9007199254740993.0]' AS JSON))`, `[9007199254740993.0]`, `INT64(0)`},
		{`column0 IN (JSON_ARRAY(9007199254740992e0))`, `[9007199254740992.0]`, `INT64(1)`},
		{`:j IN (JSON_ARRAY(9007199254740993))`, `[9007199254740993.0]`, `INT64(1)`},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression+" / "+tc.value, func(t *testing.T) {
			values := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(tc.value))}

			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			fields := evalengine.FieldResolver(makeFields(values))
			cfg := &evalengine.Config{
				ResolveColumn: fields.Column,
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
			}

			translated, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)

			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{"j": sqltypes.ValueBindVariable(sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(tc.value)))}, evalengine.NewEmptyVCursor(venv, nil))
			env.Row = values
			env.Fields = makeFields(values)

			interpreted, err := env.EvaluateAST(untyped)
			require.NoError(t, err)
			require.Equal(t, tc.result, interpreted.String())

			compiled, err := untyped.Compile(env)
			require.NoError(t, err)

			res, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.result, res.String())
		})
	}
}

// TestCompileFoldedJSONLiteralConcurrency compiles distinct type
// specialisations of one translated expression concurrently while the
// interpreter evaluates it concurrently too. Both read the same folded JSON
// literal, whose nested strings and numbers are settled lazily on first
// access; under -race this pins that the literal was settled at fold time and
// is only read afterwards.
func TestCompileFoldedJSONLiteralConcurrency(t *testing.T) {
	venv := vtenv.NewTestEnv()
	row := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`["a", "b", {"k": "c"}, 1, 2.5]`))}
	fields := makeFields(row)
	resolver := evalengine.FieldResolver(fields)

	// One bind type per goroutine, so every goroutine compiles its own
	// specialisation and every specialisation hashes the shared literal.
	binds := []*querypb.BindVariable{
		sqltypes.StringBindVariable("x"),
		sqltypes.Int64BindVariable(1),
		sqltypes.Uint64BindVariable(1),
		sqltypes.Float64BindVariable(2.5),
		sqltypes.DecimalBindVariable("2.5"),
		sqltypes.BytesBindVariable([]byte("y")),
		sqltypes.ValueBindVariable(sqltypes.NewDate("2020-01-01")),
		sqltypes.ValueBindVariable(sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))),
	}

	// A fresh translation each round keeps the literal unsettled on the
	// unfixed code even when few goroutines run truly in parallel.
	for range 10 {
		expr, err := venv.Parser().ParseExpr(`column0 IN (CAST('["\\u0061", "\\u0062", {"k": "\\u0063"}, 1, 2.5]' AS JSON), CAST('["\\u0064"]' AS JSON)) OR :w IS NULL`)
		require.NoError(t, err)
		translated, err := evalengine.Translate(expr, &evalengine.Config{
			ResolveColumn: resolver.Column,
			ResolveType: func(sqlparser.Expr) (evalengine.Type, bool) {
				return evalengine.NewType(sqltypes.TypeJSON, collations.CollationBinaryID), true
			},
			Collation:   collations.CollationUtf8mb4ID,
			Environment: venv,
		})
		require.NoError(t, err)
		untyped, ok := translated.(*evalengine.UntypedExpr)
		require.True(t, ok)

		compiled := make([]string, len(binds))
		compileErrs := make([]error, len(binds))
		interpreted := make([]string, len(binds))
		interpretErrs := make([]error, len(binds))
		var wg sync.WaitGroup
		for i, bv := range binds {
			wg.Go(func() {
				env := evalengine.NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{"w": bv}, evalengine.NewEmptyVCursor(venv, nil))
				env.Row = row
				env.Fields = fields
				program, err := untyped.Compile(env)
				if err != nil {
					compileErrs[i] = err
					return
				}
				res, err := env.EvaluateVM(program)
				if err != nil {
					compileErrs[i] = err
					return
				}
				compiled[i] = res.String()
			})
			wg.Go(func() {
				env := evalengine.NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{"w": bv}, evalengine.NewEmptyVCursor(venv, nil))
				env.Row = row
				env.Fields = fields
				res, err := env.EvaluateAST(untyped)
				if err != nil {
					interpretErrs[i] = err
					return
				}
				interpreted[i] = res.String()
			})
		}
		wg.Wait()

		for i := range binds {
			require.NoErrorf(t, compileErrs[i], "compiled, bind %d", i)
			assert.Equalf(t, "INT64(1)", compiled[i], "compiled, bind %d", i)
			require.NoErrorf(t, interpretErrs[i], "interpreted, bind %d", i)
			assert.Equalf(t, "INT64(1)", interpreted[i], "interpreted, bind %d", i)
		}
	}
}

// TestJSONDoubleConversion pins the doubles the SQL-to-JSON conversion has to
// treat specially, in the interpreter and the compiled program alike: NaN and
// the infinities have no JSON representation and are rejected, and a double
// printed in exponent form still reads back as the value it holds. Constant
// folding is off except where the static IN table is the point, so the
// compiled path runs the conversion and the comparison itself.
func TestJSONDoubleConversion(t *testing.T) {
	testCases := []struct {
		expression string
		bind       float64
		fold       bool
		result     string
		err        string
	}{
		{expression: `CAST(:v AS JSON)`, bind: math.NaN(), err: "DOUBLE value is out of range"},
		{expression: `CAST(:v AS JSON)`, bind: math.Inf(1), err: "DOUBLE value is out of range"},
		{expression: `CAST(:v AS JSON)`, bind: math.Inf(-1), err: "DOUBLE value is out of range"},
		{expression: `JSON_ARRAY(:v)`, bind: math.NaN(), err: "DOUBLE value is out of range"},
		{expression: `CAST(:v AS JSON) = CAST(0 AS JSON)`, bind: math.NaN(), err: "DOUBLE value is out of range"},
		{expression: `:v = CAST(0 AS JSON)`, bind: math.NaN(), err: "DOUBLE value is out of range"},
		{expression: `CAST(:v AS JSON)`, bind: 1e20, result: `JSON("1e20")`},
		{expression: `CAST(:v AS JSON) = CAST(:v AS JSON)`, bind: 1e20, result: `INT64(1)`},
		{expression: `CAST(:v AS JSON) = CAST(100000000000000000000 AS JSON)`, bind: 1e20, result: `INT64(1)`},
		{expression: `CAST(:v AS JSON) IN (CAST(100000000000000000000 AS JSON))`, bind: 1e20, fold: true, result: `INT64(1)`},
		{expression: `CAST(:v AS JSON) = CAST(:v AS JSON)`, bind: 1e-20, result: `INT64(1)`},
		{expression: `CAST(:v AS JSON) = CAST(0 AS JSON)`, bind: math.Copysign(0, -1), result: `INT64(1)`},
	}

	check := func(t *testing.T, want, wantErr string, res evalengine.EvalResult, err error) {
		t.Helper()
		if wantErr != "" {
			require.ErrorContains(t, err, wantErr)
			return
		}
		require.NoError(t, err)
		require.Equal(t, want, res.String())
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(fmt.Sprintf("%s / %v", tc.expression, tc.bind), func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: !tc.fold,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{"v": sqltypes.Float64BindVariable(tc.bind)}, evalengine.NewEmptyVCursor(venv, nil))

			interpreted, err := env.EvaluateAST(untyped)
			check(t, tc.result, tc.err, interpreted, err)

			program, err := untyped.Compile(env)
			require.NoError(t, err)
			evaluated, err := env.EvaluateVM(program)
			check(t, tc.result, tc.err, evaluated, err)
		})
	}
}

// TestJSONColumnDoubles checks that a double reaches the same value through a
// JSON column as MySQL holds for it. MySQL prints a stored double in a form
// that a correctly rounded read turns back into that double, while its own
// parser, reading the same spelling out of a string, lands on another one.
func TestJSONColumnDoubles(t *testing.T) {
	testCases := []struct {
		expression string
		result     string
	}{
		{`JSON_EXTRACT(column0, '$[0]') = 92851060.59457423e0`, `INT64(1)`},
		{`column0 = JSON_ARRAY(92851060.59457423e0)`, `INT64(1)`},
		{`column0 = CAST('[92851060.59457423]' AS JSON)`, `INT64(0)`},
		{`JSON_EXTRACT('[92851060.59457423]', '$[0]') = JSON_EXTRACT(column0, '$[0]')`, `INT64(0)`},
	}

	venv := vtenv.NewTestEnv()
	values := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[92851060.59457423]`))}
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			fields := evalengine.FieldResolver(makeFields(values))
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn:     fields.Column,
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.EmptyExpressionEnv(venv)
			env.Row = values
			env.Fields = makeFields(values)

			interpreted, err := env.EvaluateAST(untyped)
			require.NoError(t, err)
			assert.Equal(t, tc.result, interpreted.String())

			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			res, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			assert.Equal(t, tc.result, res.String())
		})
	}
}

// TestJSONColumnDecimals checks that a decimal reaches vtgate through a JSON
// column with the digits MySQL holds for it. MySQL prints a stored decimal
// digit for digit, in a form it never prints a double in, and compares it
// exactly: 9007199254740993.0 equals the integer 9007199254740993 and the
// decimal literal, and neither the double 9007199254740992 nor the JSON text
// [9007199254740993.0], which MySQL reads as that double.
func TestJSONColumnDecimals(t *testing.T) {
	testCases := []struct {
		column     string
		expression string
		result     string
	}{
		{`[9007199254740993.0]`, `column0 = JSON_ARRAY(9007199254740993)`, `INT64(1)`},
		{`[9007199254740993.0]`, `column0 = JSON_ARRAY(CAST(9007199254740993 AS DECIMAL(17,1)))`, `INT64(1)`},
		{`[9007199254740993.0]`, `column0 = JSON_ARRAY(9007199254740992)`, `INT64(0)`},
		{`[9007199254740993.0]`, `column0 = JSON_ARRAY(9007199254740992e0)`, `INT64(0)`},
		{`[9007199254740993.0]`, `column0 = CAST('[9007199254740993.0]' AS JSON)`, `INT64(0)`},
		{`[9007199254740993.0]`, `CAST(column0 AS CHAR)`, `TEXT("[9007199254740993.0]")`},
		{`[9007199254740993.0]`, `CAST(JSON_EXTRACT(column0, '$[0]') AS SIGNED)`, `INT64(9007199254740993)`},
		{`[9007199254740993.0]`, `CAST(JSON_EXTRACT(column0, '$[0]') AS DECIMAL(30,5))`, `DECIMAL(9007199254740993.00000)`},
		{`[9007199254740992.0]`, `column0 = JSON_ARRAY(9007199254740992)`, `INT64(1)`},
		{`[9007199254740992.0]`, `column0 = JSON_ARRAY(9007199254740992e0)`, `INT64(1)`},
		{`[9007199254740992.0]`, `column0 = CAST('[9007199254740993.0]' AS JSON)`, `INT64(1)`},
		{`[12345678901234567.89]`, `column0 = JSON_ARRAY(CAST(12345678901234567.89 AS DECIMAL(20,2)))`, `INT64(1)`},
		{`[12345678901234567.89]`, `column0 = JSON_ARRAY(12345678901234568)`, `INT64(0)`},
		{`[1.500]`, `column0 = JSON_ARRAY(1.5)`, `INT64(1)`},
		{`[1.500]`, `CAST(column0 AS CHAR)`, `TEXT("[1.500]")`},
		{`[99999999999999999999]`, `column0 = JSON_ARRAY(CAST(99999999999999999999 AS DECIMAL(20,0)))`, `INT64(1)`},
		{`[99999999999999999999]`, `column0 = JSON_ARRAY(1e20)`, `INT64(0)`},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.column+" "+tc.expression, func(t *testing.T) {
			values := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(tc.column))}

			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			fields := evalengine.FieldResolver(makeFields(values))
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn:     fields.Column,
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.EmptyExpressionEnv(venv)
			env.Row = values
			env.Fields = makeFields(values)

			interpreted, err := env.EvaluateAST(untyped)
			require.NoError(t, err)
			assert.Equal(t, tc.result, interpreted.String())

			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			res, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			assert.Equal(t, tc.result, res.String())
		})
	}
}

// TestCompilerShortCircuit checks that CASE, IF, IFNULL and COALESCE fail
// only on an error from a WHEN, branch or argument that MySQL evaluates, in
// both the interpreter and the compiled program, with and without constant
// folding, while the result type still comes from every branch.
func TestCompilerShortCircuit(t *testing.T) {
	const overflow = "BIGINT value is out of range in '(9223372036854775807 + 1)'"
	testCases := []struct {
		expression string
		result     string
		err        string
	}{
		{expression: "IF(:v = 1, 0, 9223372036854775807 + :v)", result: "INT64(0)"},
		{expression: "IF(:v = 0, 0, 9223372036854775807 + :v)", err: overflow},
		{expression: "CASE WHEN :v = 1 THEN 'a' ELSE 9223372036854775807 + :v END", result: `VARCHAR("a")`},
		{expression: "CASE WHEN :v = 0 THEN 1 WHEN :v = 1 THEN 2 WHEN 9223372036854775807 + :v THEN 3 END", result: "INT64(2)"},
		{expression: "CASE WHEN :v = 0 THEN 1 END", result: "NULL"},
		// a CASE without ELSE is nullable, so arithmetic on it checks for NULL
		{expression: "CASE WHEN :v = 0 THEN 1 END + 1", result: "NULL"},
		{expression: "CASE :v WHEN 0 THEN 1 END + 1", result: "NULL"},
		{expression: "CASE WHEN :v = 1 THEN 1 ELSE 1.5e0 END", result: "FLOAT64(1)"},
		{expression: "IFNULL(:v, 9223372036854775807 + :v)", result: "INT64(1)"},
		{expression: "COALESCE(:v, 9223372036854775807 + :v)", result: "INT64(1)"},
		{expression: "COALESCE(NULL, :v, 9223372036854775807 + :v)", result: "INT64(1)"},
		{expression: "COALESCE(NULL, 9223372036854775807 + :v, :v)", err: overflow},
		{expression: "NULLIF(:v, 9223372036854775807 + :v)", err: overflow},
		// constant branches are folded only if they evaluate, and typed by value
		{expression: "CASE WHEN :v = 1 THEN 0 ELSE 9223372036854775807 + 1 END", result: "INT64(0)"},
		{expression: "CASE WHEN :v = 0 THEN 0 ELSE 9223372036854775807 + 1 END", err: overflow},
		{expression: "CASE WHEN :v = 1 THEN 0 ELSE -9223372036854775809 END", result: "DECIMAL(0)"},
		{expression: "COALESCE(:v, 9223372036854775807 + 1)", result: "INT64(1)"},
		// a constant child that fails to fold is kept, not replaced with nil
		{expression: "IF(:v = 1, 0, :v + (9223372036854775807 + 1))", result: "INT64(0)"},
		// COALESCE returns the chosen argument as it is, as on main
		{expression: "COALESCE(:v, 18446744073709551615 + :v) + 1", result: "INT64(2)"},
		// constant arguments are typed by their value
		{expression: "COALESCE(NULL, -9223372036854775809, :v)", result: "DECIMAL(-9223372036854775809)"},
		{expression: "COALESCE(:v, -9223372036854775809)", result: "INT64(1)"},
		// and by the evaluated value when it is wider than the static type
		{expression: "COALESCE(NULL, -(:v - 9223372036854775807 - 2))", result: "DECIMAL(9223372036854775808)"},
		// a branch that is not taken but would fall back to the interpreter
		// (-:u is a DECIMAL, not the BIGINT it is compiled as) does so here
		// too, as the program on main, which evaluates every branch, does
		{expression: "CASE WHEN :v = 1 THEN 0 ELSE -:u END", result: "DECIMAL(0)"},
		{expression: "CONCAT(COALESCE(:d, -:u), '')", result: `VARCHAR("2026-01-01 12:00:00")`},
		{expression: "COALESCE(:v, -:u)", result: "INT64(1)"},
		// an error in an argument or branch that MySQL does not evaluate,
		// followed by one that panics on main's compiled path, or by a
		// COALESCE value of another kind
		{expression: "COALESCE(:v, 9223372036854775807 + :v, -COALESCE(:v, 1e0) + (-:v))", result: "INT64(1)"},
		{expression: "COALESCE(:v, COALESCE(1.5, 9223372036854775807 + :v)) + 1", result: "INT64(2)"},
		{expression: "CASE WHEN :v = 0 THEN -:u ELSE COALESCE(:v, 1.5) + 1 END", result: "DECIMAL(2)"},
		// a branch that fails without being chosen still counts for the type,
		// as it does when it does not fail
		{expression: "IF(1 = 1, 10, CONCAT('a', 9223372036854775807 + 1)) < '9'", result: "INT64(1)"},
		{expression: "IF(1 = 1, 10, CONCAT('a', 5 + 1)) < '9'", result: "INT64(1)"},
		{expression: "IF(:v = 1, 10, CONCAT('a', 9223372036854775807 + :v)) < '9'", result: "INT64(1)"},
		{expression: "CASE WHEN :v = 0 THEN CONCAT('a', 9223372036854775807 + :v) ELSE 10 END < '9'", result: "INT64(1)"},
		{expression: "IF(:v = 1, 1, (9223372036854775807 + :v) + 0.5)", result: "DECIMAL(1)"},
		// an error in a chosen THEN fails the expression, also when it is folded
		{expression: "IF(1 = 1, 9223372036854775807 + 1, 0)", err: overflow},
		{expression: "IF(:v = 1, 9223372036854775807 + 1, 0)", err: overflow},
		// a WHEN or THEN that fails to fold is kept
		{expression: "IF(:v = 0, 9223372036854775807 + 1, 0)", result: "INT64(0)"},
		{expression: "CASE WHEN :v = 1 THEN 2 WHEN 9223372036854775807 + 1 THEN 3 END", result: "INT64(2)"},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		for _, folding := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/folding=%v", tc.expression, folding), func(t *testing.T) {
				expr, err := venv.Parser().ParseExpr(tc.expression)
				require.NoError(t, err)

				cfg := &evalengine.Config{
					Collation:         collations.CollationUtf8mb4ID,
					Environment:       venv,
					NoConstantFolding: !folding,
				}
				translated, err := evalengine.Translate(expr, cfg)
				if tc.err != "" && err != nil {
					// a constant expression fails when it is folded
					require.True(t, folding)
					require.EqualError(t, err, tc.err)
					return
				}
				require.NoError(t, err)

				bvars := map[string]*querypb.BindVariable{
					"v": sqltypes.Int64BindVariable(1),
					"u": sqltypes.Uint64BindVariable(9223372036854775809),
					"d": {Type: sqltypes.Datetime, Value: []byte("2026-01-01 12:00:00")},
				}
				env := evalengine.NewExpressionEnv(t.Context(), bvars, evalengine.NewEmptyVCursor(venv, nil))

				check := func(want string, res evalengine.EvalResult, err error) {
					if tc.err != "" {
						require.EqualError(t, err, tc.err)
						return
					}
					require.NoError(t, err)
					assert.Equal(t, want, res.String())
				}

				res, err := env.EvaluateAST(translated)
				check(tc.result, res, err)

				// a constant expression is a literal when it is folded, and
				// compiled by Translate when it is not
				if untyped, ok := translated.(*evalengine.UntypedExpr); ok {
					translated, err = untyped.Compile(env)
					require.NoError(t, err)
				}
				res, err = env.Evaluate(translated)
				check(tc.result, res, err)
			})
		}
	}
}

// insertIDCursor records the last insert ID that an expression sets.
type insertIDCursor struct {
	evalengine.VCursor
	id  uint64
	set int
}

func (c *insertIDCursor) SetLastInsertID(id uint64) {
	c.id = id
	c.set++
}

// TestCaseBranchSideEffects checks that the compiled CASE and COALESCE
// evaluate every WHEN, branch and argument once, as on main.
func TestCaseBranchSideEffects(t *testing.T) {
	venv := vtenv.NewTestEnv()
	cases := []struct {
		expr string
		want string
		// the insert ID after the expression, and how many times it was set
		id  uint64
		set int
	}{
		{"CASE WHEN -LAST_INSERT_ID(1) THEN LAST_INSERT_ID(2) ELSE 3 END", "DECIMAL(2)", 2, 2},
		{"IF(:v = 1, 0, -LAST_INSERT_ID(5))", "INT64(0)", 5, 1},
		{"COALESCE(:v, -LAST_INSERT_ID(5))", "INT64(1)", 5, 1},
	}
	// a failing branch after LAST_INSERT_ID(x) fails the expression as on
	// main, instead of evaluating it again in the interpreter, which would set
	// the insert ID a second time
	failing := []struct {
		expr string
		id   uint64
		set  int
	}{
		{"IF(:v = 1, LAST_INSERT_ID(:v + 6), 9223372036854775807 + :v)", 7, 1},
		{"COALESCE(LAST_INSERT_ID(7), 9223372036854775807 + :v)", 7, 1},
	}
	for _, tc := range failing {
		t.Run(tc.expr, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expr)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)

			vc := &insertIDCursor{VCursor: evalengine.NewEmptyVCursor(venv, nil)}
			bv := map[string]*querypb.BindVariable{"v": sqltypes.Int64BindVariable(1)}
			env := evalengine.NewExpressionEnv(t.Context(), bv, vc)
			compiled, ok := translated.(*evalengine.CompiledExpr)
			if !ok {
				compiled, err = translated.(*evalengine.UntypedExpr).Compile(env)
				require.NoError(t, err)
			}
			_, err = env.EvaluateVM(compiled)
			require.ErrorContains(t, err, "BIGINT value is out of range")
			assert.Equal(t, tc.id, vc.id, "insert ID")
			assert.Equal(t, tc.set, vc.set, "times set")
		})
	}
	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expr)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)

			vc := &insertIDCursor{VCursor: evalengine.NewEmptyVCursor(venv, nil)}
			bv := map[string]*querypb.BindVariable{"v": sqltypes.Int64BindVariable(1)}
			env := evalengine.NewExpressionEnv(t.Context(), bv, vc)
			compiled, ok := translated.(*evalengine.CompiledExpr)
			if !ok {
				compiled, err = translated.(*evalengine.UntypedExpr).Compile(env)
				require.NoError(t, err)
			}
			res, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			assert.Equal(t, tc.want, res.String())
			assert.Equal(t, tc.id, vc.id, "insert ID")
			assert.Equal(t, tc.set, vc.set, "times set")
		})
	}
}

// TestCaseFallbackAfterInsertID checks that a LAST_INSERT_ID(x) in one
// expression does not stop the next one, evaluated with the same
// ExpressionEnv, from falling back to the interpreter.
func TestCaseFallbackAfterInsertID(t *testing.T) {
	venv := vtenv.NewTestEnv()
	vc := &insertIDCursor{VCursor: evalengine.NewEmptyVCursor(venv, nil)}
	bv := map[string]*querypb.BindVariable{"v": sqltypes.Int64BindVariable(1)}
	env := evalengine.NewExpressionEnv(t.Context(), bv, vc)

	for _, tc := range []struct{ expr, want string }{
		{"LAST_INSERT_ID(:v + 4)", "UINT64(5)"},
		{"IF(:v = 1, 0, 9223372036854775807 + :v)", "INT64(0)"},
	} {
		expr, err := venv.Parser().ParseExpr(tc.expr)
		require.NoError(t, err)
		translated, err := evalengine.Translate(expr, &evalengine.Config{
			Collation:         collations.CollationUtf8mb4ID,
			Environment:       venv,
			NoConstantFolding: true,
		})
		require.NoError(t, err)
		compiled, err := translated.(*evalengine.UntypedExpr).Compile(env)
		require.NoError(t, err)
		res, err := env.EvaluateVM(compiled)
		require.NoError(t, err)
		assert.Equal(t, tc.want, res.String())
	}
	assert.Equal(t, uint64(5), vc.id)
	assert.Equal(t, 1, vc.set)
}

// TestCaseNestedCompile checks that a deep nest of CASE and COALESCE
// compiles in linear time and evaluates.
func TestCaseNestedCompile(t *testing.T) {
	venv := vtenv.NewTestEnv()
	sql := "-:v"
	for range 30 {
		sql = fmt.Sprintf("CASE WHEN :v = 1 THEN COALESCE(%s, -:v) ELSE -:v END", sql)
	}
	expr, err := venv.Parser().ParseExpr(sql)
	require.NoError(t, err)
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		Collation:         collations.CollationUtf8mb4ID,
		Environment:       venv,
		NoConstantFolding: true,
	})
	require.NoError(t, err)

	bv := map[string]*querypb.BindVariable{"v": sqltypes.Int64BindVariable(1)}
	env := evalengine.NewExpressionEnv(t.Context(), bv, evalengine.NewEmptyVCursor(venv, nil))
	start := time.Now()
	compiled, err := translated.(*evalengine.UntypedExpr).Compile(env)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second, "compile time")
	res, err := env.EvaluateVM(compiled)
	require.NoError(t, err)
	assert.Equal(t, "INT64(-1)", res.String())
}

// TestCaseVectorUnderTemporal checks that a compiled CASE whose type is
// temporal, because the type does not count a VECTOR branch, returns a chosen
// VECTOR as it is, as the interpreter does.
func TestCaseVectorUnderTemporal(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{
		{Name: "c0", Type: sqltypes.Int64, Charset: collations.CollationBinaryID},
		{Name: "dt", Type: sqltypes.Datetime, ColumnLength: 19, Charset: collations.CollationBinaryID},
		{Name: "vec", Type: sqltypes.Vector, ColumnLength: 4, Charset: collations.CollationBinaryID},
	}
	row := []sqltypes.Value{
		sqltypes.NewInt64(0),
		sqltypes.MakeTrusted(sqltypes.Datetime, []byte("2026-12-31 23:59:59")),
		sqltypes.MakeTrusted(sqltypes.Vector, []byte{0x00, 0x00, 0x80, 0x3f}),
	}
	for _, sql := range []string{"CASE WHEN c0 THEN dt ELSE vec END", "IF(c0, dt, vec)"} {
		t.Run(sql, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(sql)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
				ResolveColumn: evalengine.FieldResolver(fields).Column,
			})
			require.NoError(t, err)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
			env.Row = row
			env.Fields = fields
			const want = `VECTOR("\x00\x00\x80?")`

			res, err := env.EvaluateAST(translated)
			require.NoError(t, err)
			assert.Equal(t, want, res.String(), "interpreter")

			compiled, err := translated.(*evalengine.UntypedExpr).Compile(env)
			require.NoError(t, err)
			res, err = env.EvaluateVM(compiled)
			require.NoError(t, err)
			assert.Equal(t, want, res.String(), "vm")
		})
	}
}

// TestCaseCoalesceConcurrent evaluates one compiled COALESCE from many
// goroutines, as VTGate does with a cached plan: the compiled CASE and
// COALESCE do not change the shared expression (run with -race).
func TestCaseCoalesceConcurrent(t *testing.T) {
	venv := vtenv.NewTestEnv()
	for _, sql := range []string{
		"COALESCE(:v, LEAST(:d, 1.5))",
		"COALESCE(:v, 9223372036854775807 + :v, LEAST(:d, 1.5))",
		"IF(:v = 1, LEAST(:d, 1.5), 9223372036854775807 + :v)",
	} {
		t.Run(sql, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(sql)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)
			bv := map[string]*querypb.BindVariable{
				"v": sqltypes.Int64BindVariable(1),
				"d": sqltypes.DecimalBindVariable("2.25"),
			}
			env := evalengine.NewExpressionEnv(t.Context(), bv, evalengine.NewEmptyVCursor(venv, nil))
			compiled, err := translated.(*evalengine.UntypedExpr).Compile(env)
			require.NoError(t, err)

			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					env := evalengine.NewExpressionEnv(context.Background(), bv, evalengine.NewEmptyVCursor(venv, nil))
					for range 200 {
						_, err := env.Evaluate(compiled)
						assert.NoError(t, err)
					}
				})
			}
			wg.Wait()
		})
	}
}

// TestCaseNullColumnBranch checks a CASE whose chosen branch is an untyped
// column compiled from a NULL value in the row, without fields: the column is
// typed NULL but not flagged nullable, and the CASE returns NULL.
func TestCaseNullColumnBranch(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{{Name: "x", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID}}
	row := []sqltypes.Value{sqltypes.NULL}

	for _, sql := range []string{"-(IF(x IS NULL, x, 1))", "UPPER(CASE WHEN x IS NULL THEN x ELSE 'a' END)"} {
		t.Run(sql, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(sql)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
				ResolveColumn:     evalengine.FieldResolver(fields).Column,
			})
			require.NoError(t, err)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
			env.Row = row

			res, err := env.EvaluateAST(translated)
			require.NoError(t, err)
			assert.Equal(t, "NULL", res.String(), "interpreter")

			compiled, err := translated.(*evalengine.UntypedExpr).Compile(env)
			require.NoError(t, err)
			res, err = env.EvaluateVM(compiled)
			require.NoError(t, err)
			assert.Equal(t, "NULL", res.String(), "vm")
		})
	}
}

// TestCaseTemporalColumnPrecision checks that an untyped temporal column in a
// CASE keeps its fractional seconds: the precision of the column is its
// Decimals, not its ColumnLength.
func TestCaseTemporalColumnPrecision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{{Name: "col", Type: sqltypes.Datetime, ColumnLength: 26, Decimals: 6, Charset: collations.CollationBinaryID}}
	row := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Datetime, []byte("2026-01-01 12:00:00.123456"))}

	for _, folding := range []bool{false, true} {
		t.Run(fmt.Sprintf("folding=%v", folding), func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr("CASE WHEN 1 THEN col ELSE NULL END")
			require.NoError(t, err)

			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: !folding,
				ResolveColumn:     evalengine.FieldResolver(fields).Column,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
			env.Row = row
			env.Fields = fields

			const want = `DATETIME("2026-01-01 12:00:00.123456")`
			res, err := env.EvaluateAST(untyped)
			require.NoError(t, err)
			assert.Equal(t, want, res.String())

			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			res, err = env.EvaluateVM(compiled)
			require.NoError(t, err)
			assert.Equal(t, want, res.String())
		})
	}
}

// TestCaseCoalesceResultType checks that CASE and COALESCE keep what the
// static type of the expression cannot describe: the precision of a temporal
// bind variable, a value whose type has no collation, and a JSON column.
func TestCaseCoalesceResultType(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{{Name: "j", Type: sqltypes.TypeJSON, ColumnLength: 4, Charset: collations.CollationBinaryID}}
	row := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`))}
	bv := map[string]*querypb.BindVariable{"dt": {Type: sqltypes.Datetime, Value: []byte("2026-01-01 12:00:00.123456")}}

	cases := []struct {
		expr string
		want string
	}{
		{"CASE WHEN 1 THEN SEC_TO_TIME(1) END", `TIME("00:00:01")`},
		{"COALESCE(SEC_TO_TIME(1), NULL)", `TIME("00:00:01")`},
		{"COALESCE(:dt, NULL)", `DATETIME("2026-01-01 12:00:00.123456")`},
		{"COALESCE(j, NULL)", `JSON("{\"a\": 1}")`},
		{"CASE WHEN 1 THEN j ELSE NULL END", `JSON("{\"a\": 1}")`},
	}
	for _, tc := range cases {
		for _, folding := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/folding=%v", tc.expr, folding), func(t *testing.T) {
				expr, err := venv.Parser().ParseExpr(tc.expr)
				require.NoError(t, err)

				translated, err := evalengine.Translate(expr, &evalengine.Config{
					Collation:         collations.CollationUtf8mb4ID,
					Environment:       venv,
					NoConstantFolding: !folding,
					ResolveColumn:     evalengine.FieldResolver(fields).Column,
				})
				require.NoError(t, err)

				env := evalengine.NewExpressionEnv(t.Context(), bv, evalengine.NewEmptyVCursor(venv, nil))
				env.Row = row
				env.Fields = fields

				res, err := env.Evaluate(translated)
				require.NoError(t, err)
				assert.Equal(t, tc.want, res.String())

				untyped, ok := translated.(*evalengine.UntypedExpr)
				if !ok {
					return
				}
				compiled, err := untyped.Compile(env)
				require.NoError(t, err)
				res, err = env.EvaluateVM(compiled)
				require.NoError(t, err)
				assert.Equal(t, tc.want, res.String())
			})
		}
	}
}

// TestCaseCoalesceChosenValue checks that the compiled CASE and COALESCE
// return the chosen value as main and MySQL do when coercing it to the type of
// the whole expression: no failing conversion to BLOB, TEXT or VECTOR, text
// converted to the result's character set, and no fractional seconds lost. It
// runs with only env.Row set and with env.Fields, as VTGate uses both.
func TestCaseCoalesceChosenValue(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{
		{Name: "j", Type: sqltypes.TypeJSON, Charset: collations.CollationBinaryID},
		{Name: "vec", Type: sqltypes.Vector, ColumnLength: 4, Charset: collations.CollationBinaryID},
		{Name: "l1", Type: sqltypes.VarChar, ColumnLength: 10, Charset: collations.CollationLatin1Swedish},
		{Name: "u8", Type: sqltypes.VarChar, ColumnLength: 40, Charset: collations.CollationUtf8mb4ID},
		{Name: "vci", Type: sqltypes.VarChar, ColumnLength: 40, Charset: collations.CollationUtf8mb4ID},
		{Name: "vc", Type: sqltypes.VarChar, ColumnLength: 40, Charset: collations.CollationUtf8mb4ID},
		{Name: "ts", Type: sqltypes.Timestamp, ColumnLength: 26, Decimals: 6, Charset: collations.CollationBinaryID},
		{Name: "d", Type: sqltypes.Decimal, ColumnLength: 22, Decimals: 5, Charset: collations.CollationBinaryID},
		{Name: "c", Type: sqltypes.Int64, ColumnLength: 20, Charset: collations.CollationBinaryID},
		{Name: "dt", Type: sqltypes.Datetime, ColumnLength: 19, Charset: collations.CollationBinaryID},
	}
	row := []sqltypes.Value{
		sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`)),
		sqltypes.MakeTrusted(sqltypes.Vector, []byte{0x00, 0x00, 0x80, 0x3f}),
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte{0xe9}),
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte("x")),
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte("A")),
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte("b")),
		sqltypes.MakeTrusted(sqltypes.Timestamp, []byte("2026-12-31 23:59:59.999999")),
		sqltypes.MakeTrusted(sqltypes.Decimal, []byte("3.14159")),
		sqltypes.NewInt64(1),
		sqltypes.MakeTrusted(sqltypes.Datetime, []byte("2026-12-31 23:59:59")),
	}
	// columns typed at translation, as the planner types them
	types := map[string]evalengine.Type{
		"l1":  evalengine.NewType(sqltypes.VarChar, collations.CollationLatin1Swedish),
		"u8":  evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID),
		"vci": evalengine.NewType(sqltypes.VarChar, collations.ID(255)),
		"ts":  evalengine.NewTypeEx(sqltypes.Timestamp, collations.CollationBinaryID, true, 6, 0, nil),
	}
	const frac = `DATETIME("2026-12-31 23:59:59.999999")`
	const fracTS = `TIMESTAMP("2026-12-31 23:59:59.999999")`
	const unixtime = `DATETIME("1970-01-01 00:00:03.14159")`

	cases := []struct {
		expr  string
		typed []string
		want  string
		// vm is the VM's result if it differs from want: a typed TIMESTAMP
		// column is a TIMESTAMP in the VM and a DATETIME in the interpreter
		vm string
		// the VM panics in JSON_UNQUOTE on a NULL JSON_EXTRACT of an
		// untyped column with only env.Row set, as on main
		noRowVM bool
	}{
		{expr: "COALESCE(j->>'$.missing', 'x')", want: `VARCHAR("x")`, noRowVM: true},
		{expr: "COALESCE(vec, NULL)", want: `VECTOR("\x00\x00\x80?")`},
		{expr: "COALESCE(l1, u8)", typed: []string{"l1", "u8"}, want: `VARCHAR("é")`},
		{expr: "COALESCE(vci, vc) = 'a'", typed: []string{"vci"}, want: "INT64(1)"},
		{expr: "COALESCE(vci, vc) = 'a'", want: "INT64(1)"},
		{expr: "COALESCE(vci, vc)", want: `VARCHAR("A")`},
		{expr: "COALESCE(ts, NULL)", typed: []string{"ts"}, want: frac, vm: fracTS},
		{expr: "IFNULL(ts, NULL)", typed: []string{"ts"}, want: frac, vm: fracTS},
		{expr: "COALESCE(FROM_UNIXTIME(d), NULL)", want: unixtime},
		// a field's ColumnLength is not a fractional second precision
		{expr: "COALESCE(dt, NULL)", want: `DATETIME("2026-12-31 23:59:59")`},
		// arithmetic reads the precision from the size of the result
		{expr: "COALESCE(dt, NULL) + 0", want: "INT64(20261231235959)"},
	}
	for _, tc := range cases {
		for _, withFields := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/typed=%v/fields=%v", tc.expr, tc.typed, withFields), func(t *testing.T) {
				expr, err := venv.Parser().ParseExpr(tc.expr)
				require.NoError(t, err)

				translated, err := evalengine.Translate(expr, &evalengine.Config{
					Collation:         collations.CollationUtf8mb4ID,
					Environment:       venv,
					NoConstantFolding: true,
					ResolveColumn:     evalengine.FieldResolver(fields).Column,
					ResolveType: func(e sqlparser.Expr) (evalengine.Type, bool) {
						col, ok := e.(*sqlparser.ColName)
						if !ok || !slices.Contains(tc.typed, col.CompliantName()) {
							return evalengine.Type{}, false
						}
						return types[col.CompliantName()], true
					},
				})
				require.NoError(t, err)

				bv := map[string]*querypb.BindVariable{"ts": {Type: sqltypes.Timestamp, Value: []byte("2026-12-31 23:59:59.999999")}}
				env := evalengine.NewExpressionEnv(t.Context(), bv, evalengine.NewEmptyVCursor(venv, time.UTC))
				env.Row = row
				if withFields {
					env.Fields = fields
				}

				res, err := env.EvaluateAST(translated)
				require.NoError(t, err, "interpreter")
				assert.Equal(t, tc.want, res.String(), "interpreter")

				compiled, ok := translated.(*evalengine.CompiledExpr)
				if !ok {
					compiled, err = translated.(*evalengine.UntypedExpr).Compile(env)
					require.NoError(t, err)
				}
				if tc.noRowVM && !withFields {
					return
				}
				want := tc.want
				if tc.vm != "" {
					want = tc.vm
				}
				res, err = env.EvaluateVM(compiled)
				require.NoError(t, err, "vm")
				assert.Equal(t, want, res.String(), "vm")
			})
		}
	}
}

// TestCaseUncompiled checks a CASE that the compiler cannot compile (a
// JSON_CONTAINS_PATH with a bind variable path), which is always interpreted:
// it returns the chosen branch, and an error in a branch that is not chosen
// does not fail it.
func TestCaseUncompiled(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{{Name: "j", Type: sqltypes.TypeJSON, Charset: collations.CollationBinaryID}}
	row := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`))}
	bv := map[string]*querypb.BindVariable{
		"v": sqltypes.Int64BindVariable(1),
		"o": sqltypes.StringBindVariable("one"),
		"p": sqltypes.StringBindVariable("$.a"),
	}

	cases := []struct {
		expr string
		want string
	}{
		{"IF(:v = 1, JSON_CONTAINS_PATH(j, :o, :p), 0)", "INT64(1)"},
		// the ELSE is evaluated, but MySQL never reaches it, so its overflow
		// is not returned
		{"IF(:v = 1, 0, JSON_CONTAINS_PATH(j, :o, :p) + 9223372036854775807)", "INT64(0)"},
	}
	for _, tc := range cases {
		for _, withFields := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fields=%v", tc.expr, withFields), func(t *testing.T) {
				expr, err := venv.Parser().ParseExpr(tc.expr)
				require.NoError(t, err)
				translated, err := evalengine.Translate(expr, &evalengine.Config{
					Collation:     collations.CollationUtf8mb4ID,
					Environment:   venv,
					ResolveColumn: evalengine.FieldResolver(fields).Column,
				})
				require.NoError(t, err)

				env := evalengine.NewExpressionEnv(t.Context(), bv, evalengine.NewEmptyVCursor(venv, nil))
				env.Row = row
				if withFields {
					env.Fields = fields
				}

				_, err = translated.(*evalengine.UntypedExpr).Compile(env)
				require.Error(t, err, "the expression must not compile")

				res, err := env.Evaluate(translated)
				require.NoError(t, err)
				assert.Equal(t, tc.want, res.String())
			})
		}
	}
}

// TestFromUnixtimeDecimalPrecision checks that FROM_UNIXTIME of a DECIMAL
// column typed from its field has the column's scale as its precision, not
// its total number of digits.
func TestFromUnixtimeDecimalPrecision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{{Name: "d", Type: sqltypes.Decimal, ColumnLength: 22, Decimals: 5, Charset: collations.CollationBinaryID}}

	expr, err := venv.Parser().ParseExpr("FROM_UNIXTIME(d)")
	require.NoError(t, err)
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
		ResolveColumn: evalengine.FieldResolver(fields).Column,
	})
	require.NoError(t, err)

	env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
	env.Row = []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Decimal, []byte("3.14159"))}
	env.Fields = fields
	compiled, err := translated.(*evalengine.UntypedExpr).Compile(env)
	require.NoError(t, err)
	typ, err := env.TypeOf(compiled)
	require.NoError(t, err)
	assert.Equal(t, sqltypes.Datetime, typ.Type())
	assert.EqualValues(t, 5, typ.Size())
}

// typedColumns translates expr with every column typed, as the planner does,
// and returns the row to evaluate it on: c0 = 0 and n is NULL.
func typedColumns(t *testing.T, expr string) (evalengine.Expr, []sqltypes.Value, error) {
	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{
		{Name: "c0", Type: sqltypes.Int64, Charset: collations.CollationBinaryID},
		{Name: "n", Type: sqltypes.Int64, Charset: collations.CollationBinaryID},
		{Name: "vc", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID},
		{Name: "l1", Type: sqltypes.VarChar, Charset: collations.CollationLatin1Swedish},
		{Name: "gbk", Type: sqltypes.VarChar, Charset: 28}, // gbk_chinese_ci
		{Name: "bin", Type: sqltypes.VarBinary, Charset: collations.CollationBinaryID},
		{Name: "vec", Type: sqltypes.Vector, Charset: collations.CollationBinaryID},
		{Name: "dt", Type: sqltypes.Datetime, Charset: collations.CollationBinaryID},
	}
	row := []sqltypes.Value{
		sqltypes.NewInt64(0),
		sqltypes.NULL,
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte("abc")),
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte{0xe9}),
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte("x")),
		sqltypes.MakeTrusted(sqltypes.VarBinary, []byte("x")),
		sqltypes.MakeTrusted(sqltypes.Vector, []byte{0x00, 0x00, 0x80, 0x3f}),
		sqltypes.MakeTrusted(sqltypes.Datetime, []byte("2026-12-31 23:59:59")),
	}
	parsed, err := venv.Parser().ParseExpr(expr)
	require.NoError(t, err)
	resolver := evalengine.FieldResolver(fields)
	translated, err := evalengine.Translate(parsed, &evalengine.Config{
		Collation:         collations.CollationUtf8mb4ID,
		Environment:       venv,
		NoConstantFolding: true,
		ResolveColumn:     resolver.Column,
		ResolveType:       resolver.Type,
	})
	return translated, row, err
}

// A CASE or COALESCE that cannot be compiled fails translation, also below an
// operator or function that compiles it as an argument.
func TestCaseCoalesceCompileError(t *testing.T) {
	for _, expr := range []string{
		"NOT CASE WHEN c0 THEN vc COLLATE utf8mb4_bin ELSE l1 COLLATE latin1_bin END",
		"NOT COALESCE(vc COLLATE utf8mb4_bin, l1 COLLATE latin1_bin)",
		"COALESCE(vc COLLATE utf8mb4_bin, l1 COLLATE latin1_bin) IN ('abc')",
		"NOT COALESCE(n, gbk)",
		"ELT(COALESCE(vc COLLATE utf8mb4_bin, l1 COLLATE latin1_bin), 'a')",
	} {
		t.Run(expr, func(t *testing.T) {
			_, _, err := typedColumns(t, expr)
			assert.Error(t, err)
		})
	}
}

// The VM returns a VECTOR and a bit literal as they are, like the interpreter.
func TestCaseCoalesceKeepsValue(t *testing.T) {
	const vec = `VECTOR("\x00\x00\x80?")`
	for expr, want := range map[string]string{
		"COALESCE(n, vec)":                            vec,
		"COALESCE(vec, n)":                            vec,
		"COALESCE(vec, dt)":                           vec,
		"CONCAT(COALESCE(vec, dt), '')":               `VARCHAR("\x00\x00\x80?")`,
		"(CASE WHEN c0 THEN dt ELSE vec END) IS NULL": "INT64(0)",
		"IF(c0, 'abc', b'1') + 0":                     "FLOAT64(1)",
		"(CASE WHEN c0 THEN vc ELSE b'1' END) + 0":    "FLOAT64(1)",
		"CASE WHEN c0 THEN bin ELSE b'1' END = 1":     "INT64(1)",
	} {
		t.Run(expr, func(t *testing.T) {
			translated, row, err := typedColumns(t, expr)
			require.NoError(t, err)
			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(vtenv.NewTestEnv(), time.UTC))
			env.Row = row
			compiled, ok := translated.(*evalengine.CompiledExpr)
			require.True(t, ok, "not compiled")
			res, err := env.EvaluateVM(compiled)
			require.NoError(t, err, "vm")
			assert.Equal(t, want, res.String(), "vm")
		})
	}
}
