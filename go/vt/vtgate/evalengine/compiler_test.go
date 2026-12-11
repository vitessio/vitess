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

// TestCompiledDecimalMetadata checks that ABS and COALESCE preserve decimal
// precision and scale, including when TIME uses the scale as a fractional precision.
func TestCompiledDecimalMetadata(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{{
		Name:         "d",
		Type:         sqltypes.Decimal,
		Charset:      uint32(collations.CollationBinaryID),
		ColumnLength: 10,
		Decimals:     2,
	}}
	cfg := &evalengine.Config{
		ResolveColumn: fields.Column,
		ResolveType: func(expr sqlparser.Expr) (evalengine.Type, bool) {
			return evalengine.NewTypeFromField(fields[0]), true
		},
		Collation:   collations.CollationUtf8mb4ID,
		Environment: venv,
	}
	for _, query := range []string{"abs(d)", "coalesce(d, d)"} {
		t.Run(query, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(query)
			require.NoError(t, err)
			converted, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)
			require.IsType(t, &evalengine.CompiledExpr{}, converted)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.Local))
			typ, err := env.TypeOf(converted)
			require.NoError(t, err)
			require.Equal(t, sqltypes.Decimal, typ.Type())
			require.EqualValues(t, 10, typ.Size())
			require.EqualValues(t, 2, typ.Scale())
		})
	}
	for _, query := range []string{
		"case when 1 then time(d) else time'00:00:00' end",
		"case when 1 then time(abs(d)) else time'00:00:00' end",
		"case when 1 then time(coalesce(d, d)) else time'00:00:00' end",
	} {
		t.Run(query, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(query)
			require.NoError(t, err)
			converted, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)
			require.IsType(t, &evalengine.CompiledExpr{}, converted)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.Local))
			env.Row = []sqltypes.Value{sqltypes.NewDecimal("12.55")}
			interpreted, err := env.EvaluateAST(converted)
			require.NoError(t, err)
			compiled, err := env.Evaluate(converted)
			require.NoError(t, err)
			require.Equal(t, `TIME("00:00:12.55")`, interpreted.String())
			require.Equal(t, `TIME("00:00:12.55")`, compiled.String())
		})
	}
}

// TestCompiledCoalesceDecimalScale checks that TIME sees the aggregated scale
// even when COALESCE selects a decimal with no fractional digits.
func TestCompiledCoalesceDecimalScale(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "d0", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 10},
		{Name: "d2", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 10, Decimals: 2},
	}
	expr, err := venv.Parser().ParseExpr("time(coalesce(d0, d2)) + 0")
	require.NoError(t, err)
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		ResolveColumn: fields.Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	})
	require.NoError(t, err)
	untyped, ok := translated.(*evalengine.UntypedExpr)
	require.True(t, ok)

	env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
	env.Fields = fields
	env.Row = []sqltypes.Value{sqltypes.NewDecimal("12"), sqltypes.NewDecimal("12.34")}
	compiled, err := untyped.Compile(env)
	require.NoError(t, err)
	result, err := env.EvaluateVM(compiled)
	require.NoError(t, err)
	assert.Equal(t, "DECIMAL(12.00)", result.String())
}

// TestCompiledTimeUsesRuntimeDecimalScale checks that TIME preserves the
// fraction when a decimal expression reports less scale than its runtime value.
func TestCompiledTimeUsesRuntimeDecimalScale(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "d", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 12, Decimals: 2},
	}
	expr, err := venv.Parser().ParseExpr("time(mod(d, 100))")
	require.NoError(t, err)
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		ResolveColumn: fields.Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	})
	require.NoError(t, err)
	untyped, ok := translated.(*evalengine.UntypedExpr)
	require.True(t, ok)

	env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
	env.Fields = fields
	env.Row = []sqltypes.Value{sqltypes.NewDecimal("12.55")}
	interpreted, err := env.EvaluateAST(untyped)
	require.NoError(t, err)
	require.Equal(t, `TIME("00:00:12.55")`, interpreted.String())

	compiled, err := untyped.Compile(env)
	require.NoError(t, err)
	result, err := env.EvaluateVM(compiled)
	require.NoError(t, err)
	require.Equal(t, interpreted.String(), result.String())
}

// TestCompiledCoalesceDecimalDivision checks that COALESCE widens the result
// scale without changing the selected value's exponent for division.
func TestCompiledCoalesceDecimalDivision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "d0", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 11},
		{Name: "d6", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 12, Decimals: 6},
		{Name: "i", Type: sqltypes.Int64, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20},
	}
	for _, query := range []string{"coalesce(d0, d6) / 7", "coalesce(i, d6) / 7"} {
		t.Run(query, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn: fields.Column,
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
			env.Fields = fields
			env.Row = []sqltypes.Value{sqltypes.NewDecimal("1"), sqltypes.NewDecimal("0.123456"), sqltypes.NewInt64(1)}
			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			result, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, "DECIMAL(0.1428571420)", result.String())
		})
	}
}

// TestCompiledTimeCapsModPrecision checks that TIME rounds a MOD result
// with more than six fractional digits to microsecond precision.
func TestCompiledTimeCapsModPrecision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "d", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20, Decimals: 10},
	}
	expr, err := venv.Parser().ParseExpr("time(mod(d, 100))")
	require.NoError(t, err)
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		ResolveColumn: fields.Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	})
	require.NoError(t, err)
	untyped, ok := translated.(*evalengine.UntypedExpr)
	require.True(t, ok)

	env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
	env.Fields = fields
	env.Row = []sqltypes.Value{sqltypes.NewDecimal("12.1234559000")}
	interpreted, err := env.EvaluateAST(untyped)
	require.NoError(t, err)
	require.Equal(t, `TIME("00:00:12.123456")`, interpreted.String())

	compiled, err := untyped.Compile(env)
	require.NoError(t, err)
	typ, err := env.TypeOf(compiled)
	require.NoError(t, err)
	require.Equal(t, sqltypes.Time, typ.Type())
	require.EqualValues(t, 6, typ.Size())
	result, err := env.EvaluateVM(compiled)
	require.NoError(t, err)
	require.Equal(t, interpreted.String(), result.String())
}

// TestCompiledTemporalDecimalScale checks the value and metadata of temporal
// functions on DECIMAL inputs, both directly and inside CASE.
func TestCompiledTemporalDecimalScale(t *testing.T) {
	venv := vtenv.NewTestEnv()
	for _, tc := range []struct {
		query, value, want string
		width, scale       uint32
		typ                sqltypes.Type
		precision          int32
	}{
		{"time(d)", "10.1234559000", `TIME("00:00:10.123456")`, 32, 10, sqltypes.Time, 6},
		{"unix_timestamp(d)", "1.1234559000", "DECIMAL(0.000000)", 32, 10, sqltypes.Decimal, 6},
		{"unix_timestamp(d) + 1", "0", "INT64(1)", 11, 0, sqltypes.Int64, 0},
		{"unix_timestamp(d) + 1", "1", "INT64(1)", 11, 0, sqltypes.Int64, 0},
		{"case when 1 then time(coalesce(d, i)) end", "10.1234559000", `TIME("00:00:10.123456")`, 32, 10, sqltypes.Time, 6},
		{"case when 1 then from_unixtime(abs(d)) end", "1", `DATETIME("1970-01-01 00:00:01")`, 11, 0, sqltypes.Datetime, 0},
		{"case when 1 then from_unixtime(abs(d)) end", "1.25", `DATETIME("1970-01-01 00:00:01.25")`, 12, 2, sqltypes.Datetime, 2},
		{"case when 1 then from_unixtime(abs(d)) end", "1.1234559000", `DATETIME("1970-01-01 00:00:01.123456")`, 32, 10, sqltypes.Datetime, 6},
		{"case when 1 then unix_timestamp(coalesce(d, d)) end", "20200102030405", "INT64(1577934245)", 15, 0, sqltypes.Int64, 0},
		{"case when 1 then unix_timestamp(coalesce(d, d)) end", "20200102030405.25", "DECIMAL(1577934245.25)", 18, 2, sqltypes.Decimal, 2},
		{"case when 1 then unix_timestamp(coalesce(d, d)) end", "20200102030405.1234559000", "DECIMAL(1577934245.123456)", 32, 10, sqltypes.Decimal, 6},
	} {
		t.Run(tc.query+"/"+tc.value, func(t *testing.T) {
			fields := evalengine.FieldResolver{
				{Name: "d", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: tc.width, Decimals: tc.scale},
				{Name: "i", Type: sqltypes.Int64, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20},
			}
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn: fields.Column,
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
			env.Fields = fields
			env.Row = []sqltypes.Value{sqltypes.NewDecimal(tc.value), sqltypes.NewInt64(0)}
			interpreted, err := env.EvaluateAST(untyped)
			require.NoError(t, err)
			require.Equal(t, tc.want, interpreted.String())

			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			result, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.String())

			typ, err := env.TypeOf(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.typ, typ.Type())
			if tc.typ == sqltypes.Time || tc.typ == sqltypes.Datetime {
				require.Equal(t, tc.precision, typ.Size())
			} else {
				require.Equal(t, tc.precision, typ.Scale())
			}
		})
	}
}

// TestCompiledUnixTimestampDeclaredScale checks that compiled UNIX_TIMESTAMP
// results preserve the expression's declared scale when runtime values have less precision.
func TestCompiledUnixTimestampDeclaredScale(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "i", Type: sqltypes.Int64, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20},
		{Name: "d0", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 21},
		{Name: "d6", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 23, Decimals: 6},
	}
	for _, tc := range []struct {
		arg, d0, d6, want, wantPlusOne string
	}{
		{"if(i, d0, d6)", "0", "20200102030405.123456", "0.000000", "1.000000"},
		{"case when i then d0 else d6 end", "0", "20200102030405.123456", "0.000000", "1.000000"},
		{"if(i, d0, d6)", "20200102030405", "20200102030405.123456", "1577934245.000000", "1577934246.000000"},
		{"if(i, d0, d6)", "19691231235959", "20200102030405.123456", "0.000000", "1.000000"},
	} {
		t.Run(tc.arg+"/"+tc.d0+"/"+tc.d6, func(t *testing.T) {
			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
			env.Fields = fields
			env.Row = []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewDecimal(tc.d0), sqltypes.NewDecimal(tc.d6)}
			query := "unix_timestamp(" + tc.arg + ")"
			for _, check := range []struct{ query, want string }{
				{query, tc.want},
				{query + " + 1", tc.wantPlusOne},
			} {
				t.Run(check.query, func(t *testing.T) {
					expr, err := venv.Parser().ParseExpr(check.query)
					require.NoError(t, err)
					translated, err := evalengine.Translate(expr, &evalengine.Config{
						ResolveColumn: fields.Column,
						Collation:     collations.CollationUtf8mb4ID,
						Environment:   venv,
					})
					require.NoError(t, err)
					untyped, ok := translated.(*evalengine.UntypedExpr)
					require.True(t, ok)
					compiled, err := untyped.Compile(env)
					require.NoError(t, err)
					typ, err := env.TypeOf(compiled)
					require.NoError(t, err)
					require.Equal(t, sqltypes.Decimal, typ.Type())
					require.EqualValues(t, 6, typ.Scale())
					result, err := env.EvaluateVM(compiled)
					require.NoError(t, err)
					require.Equal(t, "DECIMAL("+check.want+")", result.String())
				})
			}
		})
	}
}

// TestCompiledUnixTimestampVindexKey explicitly compiles an untyped routing
// expression, since ordinary evaluation of an UntypedExpr uses the interpreter.
func TestCompiledUnixTimestampVindexKey(t *testing.T) {
	venv := vtenv.NewTestEnv()
	for _, tc := range []struct{ query, want string }{
		{"unix_timestamp(:v)", "INT64(1577934245)"},
		// A parent VM instruction still needs the declared decimal type.
		{"unix_timestamp(:v) + 1", "DECIMAL(1577934246.000000)"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			env := evalengine.NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{
				"v": sqltypes.StringBindVariable("2020-01-02 03:04:05"),
			}, evalengine.NewEmptyVCursor(venv, time.UTC))
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
				ForVindex:   true,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)
			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			result, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			assert.Equal(t, tc.want, result.String())
		})
	}
}

// TestCompiledUnixTimestampStringBindVariableScale keeps runtime string
// arguments at MySQL's prepared-parameter scale, distinct from normalized
// string literals whose precision is known at translation time.
func TestCompiledUnixTimestampStringBindVariableScale(t *testing.T) {
	venv := vtenv.NewTestEnv()
	env := evalengine.NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{
		"v": sqltypes.StringBindVariable("2020-01-02 03:04:05"),
	}, evalengine.NewEmptyVCursor(venv, time.UTC))

	expr, err := venv.Parser().ParseExpr("unix_timestamp(:v)")
	require.NoError(t, err)

	translated, err := evalengine.Translate(expr, &evalengine.Config{
		Collation:   collations.CollationUtf8mb4ID,
		Environment: venv,
	})
	require.NoError(t, err)

	untyped, ok := translated.(*evalengine.UntypedExpr)
	require.True(t, ok)

	compiled, err := untyped.Compile(env)
	require.NoError(t, err)

	typ, err := env.TypeOf(compiled)
	require.NoError(t, err)
	require.Equal(t, sqltypes.Decimal, typ.Type())
	require.EqualValues(t, 6, typ.Scale())

	// The compiled expression retains scale 6 for an untyped bind variable,
	// while the interpreter infers precision from the current runtime value.
	result, err := env.EvaluateVM(compiled)
	require.NoError(t, err)
	require.Equal(t, "DECIMAL(1577934245.000000)", result.String())

	interpreted, err := env.EvaluateAST(untyped)
	require.NoError(t, err)
	assert.Equal(t, "INT64(1577934245)", interpreted.String(), "interpreter infers scale from runtime value")
}

// TestCompiledUntypedBindVariablePrecision checks that untyped bind variables
// infer the scale or fractional precision of their value in both evaluators
func TestCompiledUntypedBindVariablePrecision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	const overscale = "0.12345678901234567890123456789091"
	for _, tc := range []struct {
		query string
		bv    *querypb.BindVariable
		want  string
	}{
		{"round(:v, 1)", sqltypes.DecimalBindVariable("12.55"), "DECIMAL(12.6)"},
		{"truncate(:v, 1)", sqltypes.DecimalBindVariable("12.55"), "DECIMAL(12.5)"},
		{"round(:v, 1)", sqltypes.DecimalBindVariable("0.05"), "DECIMAL(0.1)"},
		{"truncate(:v, 40)", sqltypes.DecimalBindVariable(overscale), "DECIMAL(0.123456789012345678901234567890)"},
		{"coalesce(:v, 0.1)", sqltypes.DecimalBindVariable(overscale), "DECIMAL(0.123456789012345678901234567891)"},
		{"round(:v, 1)", sqltypes.DecimalBindVariable("0.0499999999999999999999999999999"), "DECIMAL(0.0)"},
		{"unix_timestamp(:v)", sqltypes.ValueBindVariable(sqltypes.MakeTrusted(sqltypes.Datetime, []byte("2020-01-02 03:04:05.123"))), "DECIMAL(1577934245.123)"},
		{"date_add(:v, interval 1 second) + 0", sqltypes.ValueBindVariable(sqltypes.MakeTrusted(sqltypes.Time, []byte("10:11:12.123"))), "DECIMAL(101113.123)"},
	} {
		t.Run(tc.query+"/"+string(tc.bv.Value), func(t *testing.T) {
			env := evalengine.NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{"v": tc.bv}, evalengine.NewEmptyVCursor(venv, time.UTC))
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)
			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			vm, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			ast, err := env.EvaluateAST(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.want, vm.String())
			require.Equal(t, tc.want, ast.String())
		})
	}
}

// TestCompiledUntypedDecimalBindVariableCache checks that the inferred scale,
// capped at 30, distinguishes compiled variants while decimal width does not.
func TestCompiledUntypedDecimalBindVariableCache(t *testing.T) {
	venv := vtenv.NewTestEnv()
	expr, err := venv.Parser().ParseExpr("round(:v, 40)")
	require.NoError(t, err)
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		Collation:   collations.CollationUtf8mb4ID,
		Environment: venv,
	})
	require.NoError(t, err)
	untyped, ok := translated.(*evalengine.UntypedExpr)
	require.True(t, ok)
	bindVars := map[string]*querypb.BindVariable{}
	env := evalengine.NewExpressionEnv(t.Context(), bindVars, evalengine.NewEmptyVCursor(venv, time.UTC))
	variants := map[int32]*evalengine.CompiledExpr{}
	const scale30 = "0.123456789012345678901234567890"
	for _, tc := range []struct {
		value sqltypes.DecimalString
		scale int32
		want  string
	}{
		{"9.5", 1, "9.5"},
		{"99.5", 1, "99.5"},
		{"12", 0, "12"},
		{"999.5", 1, "999.5"},
		{"0.12345678901234567890123456789", 29, "0.12345678901234567890123456789"},
		{scale30, 30, scale30},
		{scale30 + "9", 30, "0.123456789012345678901234567891"},
		{"-0.99999999999999999999999999999950000000000000000000", 30, "-1.000000000000000000000000000000"},
	} {
		t.Run(string(tc.value), func(t *testing.T) {
			bindVars["v"] = sqltypes.DecimalBindVariable(tc.value)
			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			if previous, ok := variants[tc.scale]; ok {
				assert.Same(t, previous, compiled, "values with scale %d should reuse the compiled variant", tc.scale)
			} else {
				for scale, previous := range variants {
					assert.NotSame(t, previous, compiled, "scales %d and %d need different variants", scale, tc.scale)
				}
				variants[tc.scale] = compiled
			}
			typ, err := env.TypeOf(compiled)
			require.NoError(t, err)
			assert.Equal(t, tc.scale, typ.Scale())
			vm, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			ast, err := env.EvaluateAST(untyped)
			require.NoError(t, err)
			want := "DECIMAL(" + tc.want + ")"
			assert.Equal(t, want, vm.String(), "VM")
			assert.Equal(t, want, ast.String(), "interpreter")
		})
	}
}

// TestCompiledTypedBindVariablePrecision checks that the size and scale
// declared by a normalized literal Argument reach the compiled expression.
func TestCompiledTypedBindVariablePrecision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	for _, tc := range []struct {
		query string
		arg   *sqlparser.Argument
		bv    *querypb.BindVariable
		want  string
	}{
		{"round(:v, 1)", &sqlparser.Argument{Name: "v", Type: sqltypes.Decimal, Size: 4, Scale: 2}, sqltypes.DecimalBindVariable("12.55"), "DECIMAL(12.6)"},
		{"unix_timestamp(:v)", &sqlparser.Argument{Name: "v", Type: sqltypes.VarChar, Size: 19}, sqltypes.StringBindVariable("2020-01-02 03:04:05"), "INT64(1577934245)"},
		{"unix_timestamp(:v)", &sqlparser.Argument{Name: "v", Type: sqltypes.VarChar, Size: 23, Scale: 3}, sqltypes.StringBindVariable("2020-01-02 03:04:05.123"), "DECIMAL(1577934245.123)"},
		// Even when parsing returns no datetime, the normalized literal's scale
		// determines the result type in both the compiled and interpreted paths.
		{"unix_timestamp(:v)", &sqlparser.Argument{Name: "v", Type: sqltypes.VarChar, Size: 19}, sqltypes.StringBindVariable("0000-00-00 00:00:00"), "INT64(0)"},
		{"unix_timestamp(:v)", &sqlparser.Argument{Name: "v", Type: sqltypes.VarChar, Size: 23, Scale: 3}, sqltypes.StringBindVariable("0000-00-00 00:00:00.123"), "DECIMAL(0.000)"},
	} {
		t.Run(tc.query+"/"+string(tc.bv.Value), func(t *testing.T) {
			env := evalengine.NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{"v": tc.bv}, evalengine.NewEmptyVCursor(venv, time.UTC))
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)
			expr = sqlparser.CopyOnRewrite(expr, nil, func(cursor *sqlparser.CopyOnWriteCursor) {
				if arg, ok := cursor.Node().(*sqlparser.Argument); ok && arg.Name == tc.arg.Name {
					cursor.Replace(tc.arg)
				}
			}, nil).(sqlparser.Expr)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			if ok {
				compiled, err := untyped.Compile(env)
				require.NoError(t, err)
				result, err := env.EvaluateVM(compiled)
				require.NoError(t, err)
				assert.Equal(t, tc.want, result.String(), "VM")
				interpreted, err := env.EvaluateAST(untyped)
				require.NoError(t, err)
				assert.Equal(t, tc.want, interpreted.String(), "interpreter")
				return
			}
			typed := translated
			result, err := env.Evaluate(typed)
			require.NoError(t, err)
			assert.Equal(t, tc.want, result.String(), "VM")
			interpreted, err := env.EvaluateAST(typed)
			require.NoError(t, err)
			assert.Equal(t, tc.want, interpreted.String(), "interpreter")
		})
	}
}

// TestConstantNegativeRoundingDigits checks that constant folding of
// ROUND/TRUNCATE with a negative literal digits argument yields scale 0.
func TestConstantNegativeRoundingDigits(t *testing.T) {
	venv := vtenv.NewTestEnv()
	for _, tc := range []struct{ query, want string }{
		{"round(12.55, -1)", "DECIMAL(10)"},
		{"truncate(12.55, -1)", "DECIMAL(10)"},
		{"round(12.55, -2)", "DECIMAL(0)"},
		{"truncate(12.55, -2)", "DECIMAL(0)"},
		{"round(4.4, -1)", "DECIMAL(0)"},
		{"round(-12.55, -2)", "DECIMAL(0)"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			require.NoError(t, err)
			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
			result, err := env.Evaluate(translated)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.String())
			typ, err := env.TypeOf(translated)
			require.NoError(t, err)
			require.EqualValues(t, 0, typ.Scale())
		})
	}
}

// TestCompiledPrecisionProducers checks that consumers retain the precision
// declared by their numeric and temporal arguments.
func TestCompiledPrecisionProducers(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "d2", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 14, Decimals: 2},
		{Name: "dm", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 22, Decimals: 2},
		{Name: "d6", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 23, Decimals: 6},
		{Name: "dt0", Type: sqltypes.Datetime, Charset: uint32(collations.CollationBinaryID), ColumnLength: 19},
		{Name: "dt3", Type: sqltypes.Datetime, Charset: uint32(collations.CollationBinaryID), ColumnLength: 23, Decimals: 3},
		{Name: "digits", Type: sqltypes.Int64, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20},
		{Name: "d10", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20, Decimals: 10},
		{Name: "dts10", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 22, Decimals: 10},
		{Name: "uts10", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 22, Decimals: 10},
		{Name: "dt_text", Type: sqltypes.VarChar, Charset: uint32(collations.CollationUtf8mb4ID), ColumnLength: 26},
		{Name: "t3", Type: sqltypes.Time, Charset: uint32(collations.CollationBinaryID), ColumnLength: 14, Decimals: 3},
		{Name: "i", Type: sqltypes.Int64, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20},
	}
	cfg := &evalengine.Config{
		ResolveColumn: fields.Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	}

	for _, tc := range []struct {
		query, want string
		typ         sqltypes.Type
		prec        int32
	}{
		{"unix_timestamp(mod(dm, 100000000000000))", "DECIMAL(1577934245.25)", sqltypes.Decimal, 2},
		{"coalesce(mod(dm, 100000000000000), 0)", "DECIMAL(20200102030405.25)", sqltypes.Decimal, 2},
		{"coalesce(mod(dm, 100000000000000.000), 0)", "DECIMAL(20200102030405.250)", sqltypes.Decimal, 3},
		{"unix_timestamp(sec_to_time(d2))", "DECIMAL(1577923212.55)", sqltypes.Decimal, 2},
		{"time(coalesce(sec_to_time(d2), dt0))", `TIME("00:00:12.55")`, sqltypes.Time, 2},
		{"unix_timestamp(maketime(1, 2, d2))", "DECIMAL(1577926932.55)", sqltypes.Decimal, 2},
		{"time(coalesce(maketime(1, 2, d2), dt0))", `TIME("01:02:12.55")`, sqltypes.Time, 2},
		{"maketime(1, 2, d10)", `TIME("01:02:12.123456")`, sqltypes.Time, 6},
		{"sec_to_time(d10)", `TIME("00:00:12.123456")`, sqltypes.Time, 6},
		{"unix_timestamp(sec_to_time(d10))", "DECIMAL(1577923212.123456)", sqltypes.Decimal, 6},
		{"unix_timestamp(date_add(dt0, interval d2 second))", "DECIMAL(1577934257.55)", sqltypes.Decimal, 2},
		{"unix_timestamp(date_add(dt0, interval d10 second))", "DECIMAL(1577934257.123455)", sqltypes.Decimal, 6},
		{"unix_timestamp(date_add(dt0, interval (d10 - 12.12) second))", "DECIMAL(1577934245.003455)", sqltypes.Decimal, 6},
		{"unix_timestamp(date_sub(dt0, interval (-d10) second))", "DECIMAL(1577934257.123455)", sqltypes.Decimal, 6},
		{"coalesce(date_add(dt0, interval d2 second), dt0)", `DATETIME("2020-01-02 03:04:17.55")`, sqltypes.Datetime, 2},
		{"unix_timestamp(date_sub(dt0, interval d2 second))", "DECIMAL(1577934232.45)", sqltypes.Decimal, 2},
		{"coalesce(date_sub(dt0, interval d2 second), dt0)", `DATETIME("2020-01-02 03:03:52.45")`, sqltypes.Datetime, 2},
		{"unix_timestamp(date_add(dt3, interval 1 day))", "DECIMAL(1578020645.123)", sqltypes.Decimal, 3},
		{"unix_timestamp(date_add(dt3, interval 1 microsecond))", "DECIMAL(1577934245.123001)", sqltypes.Decimal, 6},
		{"date_add(t3, interval 1 second)", `TIME("10:11:13.123")`, sqltypes.Time, 3},
		{"date_add(t3, interval 1 minute)", `TIME("10:12:12.123")`, sqltypes.Time, 3},
		{"date_add(t3, interval i second)", `TIME("10:11:24.123")`, sqltypes.Time, 3},
		{"date_add(t3, interval 1 second) + 0", `DECIMAL(101113.123)`, sqltypes.Decimal, 3},
		{"date_sub(t3, interval 1 second) + 0", `DECIMAL(101111.123)`, sqltypes.Decimal, 3},
		{"date_add(t3, interval 1 microsecond)", `TIME("10:11:12.123001")`, sqltypes.Time, 6},
		{"date_add(t3, interval '1 02:03:04' day_second)", `DATETIME("2020-01-03 12:14:16.123")`, sqltypes.Datetime, 3},
		{"unix_timestamp(convert_tz(dt3, '+00:00', '+00:00'))", "DECIMAL(1577934245.123)", sqltypes.Decimal, 3},
		{"coalesce(convert_tz(dt3, '+00:00', '+00:00'), dt0)", `DATETIME("2020-01-02 03:04:05.123")`, sqltypes.Datetime, 3},
		{"unix_timestamp(convert_tz(dts10, '+00:00', '+00:00'))", "DECIMAL(1577934245.123457)", sqltypes.Decimal, 6},
		{"unix_timestamp(convert_tz(dt_text, '+00:00', '+00:00'))", "DECIMAL(1577934245.123000)", sqltypes.Decimal, 6},
		{"from_unixtime(uts10)", `DATETIME("2020-01-02 03:04:05.123456")`, sqltypes.Datetime, 6},
		{"unix_timestamp(round(d6)) + 1", "INT64(1577934246)", sqltypes.Int64, 0},
		{"round(d6)", "DECIMAL(20200102030405)", sqltypes.Decimal, 0},
		{"coalesce(round(d6), 0)", "DECIMAL(20200102030405)", sqltypes.Decimal, 0},
		{"round(d6, 2)", "DECIMAL(20200102030405.12)", sqltypes.Decimal, 2},
		{"unix_timestamp(round(d6, 2))", "DECIMAL(1577934245.12)", sqltypes.Decimal, 2},
		{"round(d6, digits)", "DECIMAL(20200102030405.120000)", sqltypes.Decimal, 6},
		{"round(d6, 18446744073709551615)", "DECIMAL(20200102030405.123456)", sqltypes.Decimal, 6},
		{"unix_timestamp(round(d6, digits))", "DECIMAL(1577934245.120000)", sqltypes.Decimal, 6},
		{"truncate(d6, 0)", "DECIMAL(20200102030405)", sqltypes.Decimal, 0},
		{"truncate(d6, 2)", "DECIMAL(20200102030405.12)", sqltypes.Decimal, 2},
		{"truncate(d6, digits)", "DECIMAL(20200102030405.120000)", sqltypes.Decimal, 6},
		{"unix_timestamp(truncate(d6, digits))", "DECIMAL(1577934245.120000)", sqltypes.Decimal, 6},
		{"coalesce(truncate(d6, -1), 0)", "DECIMAL(20200102030400)", sqltypes.Decimal, 0},
		{"unix_timestamp(truncate(d6, 0)) + 1", "INT64(1577934246)", sqltypes.Int64, 0},
		{"coalesce(truncate(d6, 0), 0)", "DECIMAL(20200102030405)", sqltypes.Decimal, 0},
		{"unix_timestamp(truncate(d6, 2))", "DECIMAL(1577934245.12)", sqltypes.Decimal, 2},
	} {
		t.Run(tc.query, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)

			translated, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)

			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
			env.SetTime(time.Date(2020, time.January, 2, 0, 0, 0, 0, time.UTC))
			env.Fields = fields
			env.Row = []sqltypes.Value{
				sqltypes.NewDecimal("12.55"),
				sqltypes.NewDecimal("20200102030405.25"),
				sqltypes.NewDecimal("20200102030405.123456"),
				sqltypes.NewDatetime("2020-01-02 03:04:05"),
				sqltypes.NewDatetime("2020-01-02 03:04:05.123"),
				sqltypes.NewInt64(2),
				sqltypes.NewDecimal("12.1234559000"),
				sqltypes.NewDecimal("20200102030405.1234567890"),
				sqltypes.NewDecimal("1577934245.1234559000"),
				sqltypes.NewVarChar("2020-01-02 03:04:05.123"),
				sqltypes.NewTime("10:11:12.123"),
				sqltypes.NewInt64(12),
			}

			compiled, err := untyped.Compile(env)
			require.NoError(t, err)

			typ, err := env.TypeOf(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.typ, typ.Type())

			if sqltypes.IsDateOrTime(tc.typ) {
				require.Equal(t, tc.prec, typ.Size())
			} else {
				require.Equal(t, tc.prec, typ.Scale())
			}

			switch tc.query {
			case "round(d6)":
				require.EqualValues(t, 17, typ.Size())
			case "round(d6, 2)":
				require.EqualValues(t, 20, typ.Size())
			case "round(d6, digits)", "round(d6, 18446744073709551615)":
				require.EqualValues(t, 23, typ.Size())
			case "truncate(d6, 0)":
				require.EqualValues(t, 16, typ.Size())
			case "truncate(d6, 2)":
				require.EqualValues(t, 19, typ.Size())
			}

			result, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.String())
		})
	}
}

func TestConstantDecimalRoundingZeroScale(t *testing.T) {
	venv := vtenv.NewTestEnv()
	env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
	for _, query := range []string{"round(0.004, 2)", "truncate(0.009, 2)"} {
		t.Run(query, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			require.NoError(t, err)
			typ, err := env.TypeOf(translated)
			require.NoError(t, err)
			assert.Equal(t, sqltypes.Decimal, typ.Type())
			assert.EqualValues(t, 2, typ.Scale(), "the folded literal must retain its scale")
			result, err := env.Evaluate(translated)
			require.NoError(t, err)
			assert.Equal(t, "DECIMAL(0.00)", result.String())
		})
	}
}

// TestCompiledDecimalRoundingPreservesResultScale checks both evaluators retain
// the declared result scale for dynamic digits and zero-valued results.
func TestCompiledDecimalRoundingPreservesResultScale(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "d", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 23, Decimals: 6},
		{Name: "digits", Type: sqltypes.Int64, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20},
	}
	cfg := &evalengine.Config{
		ResolveColumn: fields.Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	}

	for _, tc := range []struct {
		query, value, want string
		digits             int64
		scale              int32
	}{
		{"round(d, digits)", "12.123456", "DECIMAL(12.120000)", 2, 6},
		{"truncate(d, digits)", "12.123456", "DECIMAL(12.120000)", 2, 6},
		{"round(d, digits)", "12.123456", "DECIMAL(12.000000)", 0, 6},
		{"truncate(d, digits)", "12.123456", "DECIMAL(12.000000)", 0, 6},
		{"round(d, digits)", "0.000000", "DECIMAL(0.000000)", 2, 6},
		{"truncate(d, digits)", "0.000000", "DECIMAL(0.000000)", 2, 6},
		{"round(d, -2)", "12.123456", "DECIMAL(0)", -2, 0},
		{"truncate(d, -2)", "-12.123456", "DECIMAL(0)", -2, 0},
		{"round(d, digits)", "12.123456", "DECIMAL(0.000000)", -3, 6},
		{"truncate(d, digits)", "-12.123456", "DECIMAL(0.000000)", -3, 6},
		{"round(d, 2)", "0.000000", "DECIMAL(0.00)", 2, 2},
		{"truncate(d, 2)", "0.000000", "DECIMAL(0.00)", 2, 2},
		{"round(d)", "0.000000", "DECIMAL(0)", 2, 0},
	} {
		t.Run(tc.query+"/"+tc.value+"/"+tc.want, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
			env.Fields = fields
			env.Row = []sqltypes.Value{sqltypes.NewDecimal(tc.value), sqltypes.NewInt64(tc.digits)}

			interpreted, err := env.EvaluateAST(untyped)
			require.NoError(t, err)
			require.Equal(t, tc.want, interpreted.String())

			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			typ, err := env.TypeOf(compiled)
			require.NoError(t, err)
			require.Equal(t, sqltypes.Decimal, typ.Type())
			require.Equal(t, tc.scale, typ.Scale())

			result, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.String())
		})
	}
}

// TestCompiledTemporalFunctionFieldPrecision checks that temporal display
// width is not used as fractional precision by date and time functions.
func TestCompiledTemporalFunctionFieldPrecision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	for _, tc := range []struct {
		query string
		value sqltypes.Value
		width uint32
		prec  uint32
		typ   sqltypes.Type
		want  string
	}{
		{"unix_timestamp(d)", sqltypes.NewDatetime("2020-01-02 03:04:05.123456"), 26, 6, sqltypes.Decimal, "DECIMAL(1577934245.123456)"},
		{"unix_timestamp(d) + 1", sqltypes.NewTimestamp("2020-01-02 03:04:05.123"), 23, 3, sqltypes.Decimal, "DECIMAL(1577934246.123)"},
		{"unix_timestamp(d) + 1", sqltypes.NewDatetime("2020-01-02 03:04:05"), 19, 0, sqltypes.Int64, "INT64(1577934246)"},
		{"unix_timestamp(d)", sqltypes.NewTime("03:04:05.12"), 13, 2, sqltypes.Decimal, "DECIMAL(1577934245.12)"},
		{"time(d)", sqltypes.NewDatetime("2020-01-02 03:04:05.123"), 23, 3, sqltypes.Time, `TIME("03:04:05.123")`},
		{"time(d)", sqltypes.NewDate("2020-01-02"), 10, 0, sqltypes.Time, `TIME("00:00:00")`},
		{"from_unixtime(d)", sqltypes.NewTime("00:00:01.25"), 13, 2, sqltypes.Datetime, `DATETIME("1970-01-01 00:00:01.25")`},
	} {
		t.Run(tc.query+"/"+tc.value.String(), func(t *testing.T) {
			fields := evalengine.FieldResolver{{
				Name:         "d",
				Type:         tc.value.Type(),
				Charset:      uint32(collations.CollationBinaryID),
				ColumnLength: tc.width, Decimals: tc.prec,
			}}
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn: fields.Column,
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
			env.SetTime(time.Date(2020, time.January, 2, 0, 0, 0, 0, time.UTC))
			env.Fields = fields
			env.Row = []sqltypes.Value{tc.value}
			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			typ, err := env.TypeOf(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.typ, typ.Type())
			if tc.typ == sqltypes.Time || tc.typ == sqltypes.Datetime {
				require.EqualValues(t, tc.prec, typ.Size())
			} else {
				require.EqualValues(t, tc.prec, typ.Scale())
			}
			result, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.String())

			env.Row[0] = sqltypes.NULL
			result, err = env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.True(t, result.Value(collations.CollationBinaryID).IsNull())
		})
	}
}

// TestCompiledCoalesceIntegerToDecimal checks that a selected integer is
// converted to the aggregated decimal scale.
func TestCompiledCoalesceIntegerToDecimal(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "i", Type: sqltypes.Int64, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20},
		{Name: "u", Type: sqltypes.Uint64, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20},
		{Name: "d2", Type: sqltypes.Decimal, Charset: uint32(collations.CollationBinaryID), ColumnLength: 20, Decimals: 2},
	}
	for _, query := range []string{
		"coalesce(i, d2)",
		"time(coalesce(i, d2)) + 0",
		"coalesce(u, d2)",
		"time(coalesce(u, d2)) + 0",
	} {
		t.Run(query, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(query)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn: fields.Column,
				Collation:     collations.CollationBinaryID,
				Environment:   venv,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
			env.Fields = fields
			env.Row = []sqltypes.Value{
				sqltypes.NewInt64(7),
				sqltypes.NewUint64(7),
				sqltypes.NewDecimal("7.00"),
			}
			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			result, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, "DECIMAL(7.00)", result.String())
		})
	}
}

// TestCompiledCoalesceDatetimePrecision checks that COALESCE preserves fractional
// precision across temporal arguments with different types or precisions.
func TestCompiledCoalesceDatetimePrecision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{
		{Name: "dt3", Type: sqltypes.Datetime, Charset: uint32(collations.CollationBinaryID)},
		{Name: "dt6", Type: sqltypes.Datetime, Charset: uint32(collations.CollationBinaryID)},
		{Name: "dt0", Type: sqltypes.Datetime, Charset: uint32(collations.CollationBinaryID)},
		{Name: "ts6", Type: sqltypes.Timestamp, Charset: uint32(collations.CollationBinaryID)},
		{Name: "t3", Type: sqltypes.Time, Charset: uint32(collations.CollationBinaryID)},
		{Name: "t6", Type: sqltypes.Time, Charset: uint32(collations.CollationBinaryID)},
	}
	cfg := &evalengine.Config{
		ResolveColumn: fields.Column,
		ResolveType: func(expr sqlparser.Expr) (evalengine.Type, bool) {
			col, ok := expr.(*sqlparser.ColName)
			if !ok {
				return evalengine.Type{}, false
			}
			switch col.Name.String() {
			case "dt3":
				return evalengine.NewTypeEx(sqltypes.Datetime, collations.CollationBinaryID, true, 3, 0, nil), true
			case "dt6":
				return evalengine.NewTypeEx(sqltypes.Datetime, collations.CollationBinaryID, true, 6, 0, nil), true
			case "dt0":
				return evalengine.NewTypeEx(sqltypes.Datetime, collations.CollationBinaryID, true, 0, 0, nil), true
			case "ts6":
				return evalengine.NewTypeEx(sqltypes.Timestamp, collations.CollationBinaryID, true, 6, 0, nil), true
			case "t3":
				return evalengine.NewTypeEx(sqltypes.Time, collations.CollationBinaryID, true, 3, 0, nil), true
			case "t6":
				return evalengine.NewTypeEx(sqltypes.Time, collations.CollationBinaryID, true, 6, 0, nil), true
			}
			return evalengine.Type{}, false
		},
		Collation:   collations.CollationUtf8mb4ID,
		Environment: venv,
	}
	for _, tc := range []struct {
		query        string
		want         string
		compiledOnly bool
	}{
		{query: "coalesce(dt3, dt6) = 20200102030405", want: "INT64(0)"},
		// The interpreter keeps the first argument's precision (.123)
		{query: "case when 1 then coalesce(dt3, dt6) end", want: `DATETIME("2020-01-02 03:04:05.123000")`, compiledOnly: true},
		{query: "coalesce(null, dt3, dt6)", want: `DATETIME("2020-01-02 03:04:05.123000")`, compiledOnly: true},
		{query: "least(coalesce(dt3, dt6), dt6)", want: `DATETIME("2020-01-02 03:04:05.123000")`},
		{query: "coalesce(dt0, ts6) + 0", want: `DECIMAL(20200102030405.000000)`, compiledOnly: true},
		{query: "least(coalesce(dt3, ts6), dt6)", want: `DATETIME("2020-01-02 03:04:05.123000")`},
		{query: "coalesce(ts6, dt0)", want: `DATETIME("2020-01-02 03:04:05.123456")`, compiledOnly: true},
		{query: "coalesce(t3, t6)", want: `TIME("10:11:12.123000")`, compiledOnly: true},
		{query: "time(coalesce(t3, dt6))", want: `TIME("10:11:12.123000")`, compiledOnly: true},
		{query: "time(coalesce(time(t6), dt0))", want: `TIME("10:11:12.123456")`, compiledOnly: true},
		{query: "coalesce(least(ts6, ts6), dt0)", want: `DATETIME("2020-01-02 03:04:05.123456")`, compiledOnly: true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.query)
			require.NoError(t, err)
			converted, err := evalengine.Translate(expr, cfg)
			require.NoError(t, err)
			require.IsType(t, &evalengine.CompiledExpr{}, converted)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.Local))
			env.Row = []sqltypes.Value{
				sqltypes.NewDatetime("2020-01-02 03:04:05.123"),
				sqltypes.NewDatetime("2020-01-02 03:04:05.123456"),
				sqltypes.NewDatetime("2020-01-02 03:04:05"),
				sqltypes.MakeTrusted(sqltypes.Timestamp, []byte("2020-01-02 03:04:05.123456")),
				sqltypes.NewTime("10:11:12.123"),
				sqltypes.NewTime("10:11:12.123456"),
			}
			compiled, err := env.Evaluate(converted)
			require.NoError(t, err)
			require.Equal(t, tc.want, compiled.String())

			if !tc.compiledOnly {
				interpreted, err := env.EvaluateAST(converted)
				require.NoError(t, err)
				require.Equal(t, tc.want, interpreted.String())
			}
		})
	}
}

// TestCompiledCoalesceFieldPrecision checks that COALESCE takes fractional
// precision from field Decimals, not display width and caps it at six.
func TestCompiledCoalesceFieldPrecision(t *testing.T) {
	venv := vtenv.NewTestEnv()
	for _, tc := range []struct {
		name     string
		width    uint32
		decimals uint32
		want     string
	}{
		{name: "DATETIME(3)", width: 23, decimals: 3, want: `DATETIME("2020-01-02 03:04:05.123")`},
		{name: "DATETIME(6)", width: 26, decimals: 6, want: `DATETIME("2020-01-02 03:04:05.123000")`},
		{name: "out-of-range decimals", width: 29, decimals: 9, want: `DATETIME("2020-01-02 03:04:05.123000")`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := evalengine.FieldResolver{{
				Name:         "dt",
				Type:         sqltypes.Datetime,
				Charset:      uint32(collations.CollationBinaryID),
				ColumnLength: tc.width,
				Decimals:     tc.decimals,
			}}
			expr, err := venv.Parser().ParseExpr("coalesce(dt, dt)")
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn: fields.Column,
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
			env.Fields = fields
			env.Row = []sqltypes.Value{sqltypes.NewDatetime("2020-01-02 03:04:05.123")}
			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			result, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.String())
		})
	}
}

// TestCompiledCoalesceDateNumericConversion checks that DATE display width is
// not treated as temporal precision when converting a compiled COALESCE result.
func TestCompiledCoalesceDateNumericConversion(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver{{
		Name:         "d",
		Type:         sqltypes.Date,
		Charset:      uint32(collations.CollationBinaryID),
		ColumnLength: 10,
	}}
	expr, err := venv.Parser().ParseExpr("coalesce(d, d) + 0")
	require.NoError(t, err)
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		ResolveColumn: fields.Column,
		Collation:     collations.CollationBinaryID,
		Environment:   venv,
	})
	require.NoError(t, err)
	untyped, ok := translated.(*evalengine.UntypedExpr)
	require.True(t, ok)

	env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, nil))
	env.Fields = fields
	env.Row = []sqltypes.Value{sqltypes.NewDate("2020-01-02")}
	compiled, err := untyped.Compile(env)
	require.NoError(t, err)
	result, err := env.EvaluateVM(compiled)
	require.NoError(t, err)
	assert.Equal(t, "INT64(20200102)", result.String())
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
