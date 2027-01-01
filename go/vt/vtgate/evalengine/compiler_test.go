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
	"vitess.io/vitess/go/mysql/sqlerror"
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
			// A NULL pattern must collapse both LIKE operands.
			expression: "ifnull('foo' like column0, 7)",
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     "INT64(7)",
		},
		{
			// A NULL list element makes IN nullable, so the addition must not
			// read its result as an integer.
			expression: "(1 IN (2, column0)) + 1",
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     "NULL",
		},
		{
			// A path that matches nothing makes JSON_EXTRACT NULL, which
			// decides an IN that compares 0 and '0' as JSON values.
			expression: `(0 IN ('0', JSON_EXTRACT('[1]', '$[1]'))) + 1`,
			result:     "NULL",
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
			expression: `json_extract(column0, '$.a') AND 1`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{}`))},
			result:     `NULL`,
		},
		{
			expression: `1 AND json_extract(column0, '$.a')`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{}`))},
			result:     `NULL`,
		},
		{
			expression: `json_extract(column0, '$.a') OR 0`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{}`))},
			result:     `NULL`,
		},
		{
			expression: `0 OR json_extract(column0, '$.a')`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{}`))},
			result:     `NULL`,
		},
		{
			expression: `json_extract(column0, '$.a') XOR 1`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{}`))},
			result:     `NULL`,
		},
		{
			expression: `1 XOR json_extract(column0, '$.a')`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{}`))},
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
			// REGEXP_INSTR returns a position, not a boolean.
			expression: `CAST('true' AS JSON) = REGEXP_INSTR('a', 'a', column0)`,
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `INT64(0)`,
		},
		{
			// A NULL position makes REGEXP_INSTR nullable.
			expression: `REGEXP_INSTR('a', 'a', column0) + 1`,
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     `NULL`,
		},
		{
			// So does a NULL occurrence.
			expression: `REGEXP_INSTR('a', 'a', 1, column0) + 1`,
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     `NULL`,
		},
		{
			// And a NULL return option.
			expression: `REGEXP_INSTR('a', 'a', 1, 1, column0) + 1`,
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     `NULL`,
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
			// The VM changes its left operand in place, so the result of a
			// BETWEEN is its own integer, never one shared with other
			// evaluations.
			expression: `(column0 between 10 and 20) + 1`,
			values:     []sqltypes.Value{sqltypes.NewInt16(15)},
			result:     `INT64(2)`,
		},
		{
			// A JSON comparison takes it for the number that arithmetic left.
			expression: `(cast('1' as json), 1) = ((column0 between 10 and 20) + 0, 1)`,
			values:     []sqltypes.Value{sqltypes.NewInt16(15)},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 between 'a' and 'z' collate utf8mb4_bin`,
			values:     []sqltypes.Value{sqltypes.NewVarChar("A")},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 not between 'a' and 'z' collate utf8mb4_bin`,
			values:     []sqltypes.Value{sqltypes.NewVarChar("A")},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 between 10 and 20`,
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     `NULL`,
		},
		{
			// The VM changes its left operand in place, so the result of an
			// IN that is not a table lookup cannot be a value shared with
			// other evaluations.
			expression: `(column0 in (1, column0)) + 1`,
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `INT64(2)`,
		},
		{
			expression: `((column0 not in (1, column0)) or column0) + (column0 not in (1, column0))`,
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `INT64(1)`,
		},
		{
			// A JSON comparison still takes that result for a boolean, until
			// arithmetic makes another number of it.
			expression: `cast('true' as json) in ((column0 in (1, column0)), 5)`,
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `INT64(1)`,
		},
		{
			expression: `cast('2' as json) in ((column0 in (1, column0)) + 1, 5)`,
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `INT64(1)`,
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
		{
			// The list of the IN leaves values on the VM stack above the arguments of INTERVAL.
			expression: `INTERVAL(1 IN (1, column0), 1)`,
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `INT64(1)`,
		},
		{
			// The leftover values are rows here, which INTERVAL cannot compare.
			expression: `CASE WHEN (column0, 1) IN ((5, 5), (6, 6), (7, 7), (8, 8), (9, 9)) THEN 0 ELSE INTERVAL(column0, 1) END`,
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `INT64(1)`,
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

// TestJSONComparisonDomains checks that IN, BETWEEN and simple CASE match
// MySQL's comparison-domain coercion when a JSON value participates: IN
// compares every pair as JSON, while BETWEEN and simple CASE never use the
// JSON comparator. Non-JSON and NULL rows pin existing behavior.
func TestJSONComparisonDomains(t *testing.T) {
	testCases := []struct {
		expression string
		values     []sqltypes.Value
		result     string
	}{
		// IN/NOT IN with a JSON value in the comparison domain.
		{expression: `'[]' IN (JSON_ARRAY(), 0)`, result: `INT64(0)`},
		{expression: `0 IN (JSON_ARRAY(), '0')`, result: `INT64(0)`},
		{expression: `1 IN (JSON_ARRAY(), '1')`, result: `INT64(0)`},
		{expression: `'[]' NOT IN (JSON_ARRAY(), 0)`, result: `INT64(1)`},
		{expression: `JSON_ARRAY(1) IN ('[1]')`, result: `INT64(0)`},
		{expression: `0 IN (JSON_EXTRACT('[1]', '$'), '0')`, result: `INT64(0)`},
		{expression: `0 NOT IN (JSON_ARRAY(), '0')`, result: `INT64(1)`},
		{expression: `1 NOT IN (JSON_ARRAY(), '1')`, result: `INT64(1)`},
		{expression: `'[]' IN (JSON_ARRAY(), '0')`, result: `INT64(0)`},

		// ENUM and SET values convert to JSON string scalars of their
		// textual value when a JSON value participates in the IN domain.
		{
			expression: `column0 IN ('foo', JSON_ARRAY())`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte(`foo`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 IN (JSON_ARRAY(), 'foo')`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte(`foo`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 NOT IN ('foo', JSON_ARRAY())`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte(`foo`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 NOT IN (JSON_ARRAY(), 'foo')`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte(`foo`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 IN ('foo', JSON_ARRAY())`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Set, []byte(`foo`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 IN (JSON_ARRAY(), 'foo')`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Set, []byte(`foo`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 NOT IN ('foo', JSON_ARRAY())`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Set, []byte(`foo`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 NOT IN (JSON_ARRAY(), 'foo')`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Set, []byte(`foo`))},
			result:     `INT64(0)`,
		},
		{
			// A YEAR value converts to a JSON number.
			expression: `YEAR(column0) IN (JSON_ARRAY(), 2020)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},

		// BETWEEN/NOT BETWEEN with a JSON value in the comparison domain,
		// compared as DOUBLE when a non-textual operand participates.
		{expression: `'[]' BETWEEN JSON_ARRAY() AND 0`, result: `INT64(1)`},
		{expression: `0 BETWEEN JSON_ARRAY() AND '0'`, result: `INT64(1)`},
		{expression: `1 BETWEEN JSON_ARRAY() AND '1'`, result: `INT64(1)`},
		{expression: `JSON_ARRAY() BETWEEN 0 AND '[]'`, result: `INT64(1)`},
		{expression: `0 BETWEEN 0 AND JSON_ARRAY()`, result: `INT64(1)`},
		{expression: `'[]' NOT BETWEEN JSON_ARRAY() AND 0`, result: `INT64(0)`},
		{expression: `1 NOT BETWEEN JSON_ARRAY() AND '1'`, result: `INT64(0)`},
		{expression: `1 BETWEEN CAST('"1"' AS JSON) AND 2`, result: `INT64(1)`},

		// BETWEEN/NOT BETWEEN with only JSON and textual operands, compared
		// as strings on the serialized text forms.
		{expression: `JSON_ARRAY() BETWEEN CAST('0' AS JSON) AND JSON_OBJECT()`, result: `INT64(1)`},
		{expression: `JSON_OBJECT() BETWEEN JSON_ARRAY() AND JSON_OBJECT()`, result: `INT64(1)`},
		{expression: `CAST(2 AS JSON) BETWEEN CAST(10 AS JSON) AND CAST(3 AS JSON)`, result: `INT64(1)`},
		{expression: `'[]' BETWEEN JSON_ARRAY() AND '0'`, result: `INT64(0)`},
		{expression: `JSON_ARRAY() BETWEEN NULL AND CAST(0 AS JSON)`, result: `INT64(0)`},

		// BETWEEN with identical constant bounds is an equality, compared as
		// JSON; NOT BETWEEN and non-constant bounds are not rewritten.
		{expression: `JSON_ARRAY() BETWEEN '[]' AND '[]'`, result: `INT64(0)`},
		{expression: `JSON_ARRAY() NOT BETWEEN '[]' AND '[]'`, result: `INT64(0)`},
		{expression: `1 NOT BETWEEN 1 AND 1`, result: `INT64(0)`},
		{expression: `NULL BETWEEN 1 AND 1`, result: `NULL`},
		{expression: `'[]' BETWEEN JSON_ARRAY() AND JSON_ARRAY()`, result: `INT64(0)`},
		{expression: `CAST('"abc"' AS JSON) BETWEEN 'abc' AND 'abc'`, result: `INT64(1)`},
		{expression: `CAST('"1"' AS JSON) BETWEEN 1 AND 1`, result: `INT64(0)`},
		{expression: `JSON_ARRAY() BETWEEN CONCAT('[', ']') AND CONCAT('[', ']')`, result: `INT64(0)`},
		{expression: `JSON_ARRAY() BETWEEN CONCAT('[', ']') AND '[]'`, result: `INT64(1)`},
		{expression: `CAST(NOW() AS JSON) BETWEEN NOW() AND NOW()`, result: `INT64(0)`},
		// Two literals are the same constant when their kind and value
		// agree, however each is written.
		{expression: `JSON_ARRAY() BETWEEN '[]' AND _utf8mb4'[]'`, result: `INT64(0)`},
		{expression: `CAST('"1"' AS JSON) BETWEEN 1 AND 01`, result: `INT64(0)`},
		{expression: `NULL BETWEEN 1 AND 01`, result: `NULL`},
		{expression: `CAST('"1"' AS JSON) BETWEEN 1.0 AND 1.00`, result: `INT64(0)`},
		{expression: `CAST('"1"' AS JSON) BETWEEN 1 AND 1.0`, result: `INT64(1)`},
		{expression: `JSON_ARRAY() BETWEEN '[]' AND 0x5B5D`, result: `INT64(1)`},
		{
			expression: `column0 BETWEEN column1 AND column1`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
				sqltypes.NewVarChar(`[]`),
			},
			result: `INT64(1)`,
		},

		// BETWEEN/NOT BETWEEN with a JSON operand and a statically selected
		// temporal domain: a DATE/DATETIME/TIMESTAMP participant compares the
		// whole domain as DATETIME; a TIME column selects the TIME domain,
		// but a CAST(... AS TIME) expression does not.
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND '2021-01-01'`, result: `INT64(1)`},
		{expression: `CAST('2020-01-01' AS DATE) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATETIME) BETWEEN JSON_ARRAY() AND '2021-01-01'`, result: `INT64(1)`},
		{expression: `CAST('2020-01-01' AS DATETIME) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`, result: `INT64(0)`},
		{expression: `'2020-01-01' BETWEEN JSON_ARRAY() AND CAST('2021-01-01' AS DATE)`, result: `INT64(1)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN NULL AND JSON_ARRAY()`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND NULL`, result: `NULL`},
		{expression: `CAST('12:00:00' AS TIME) BETWEEN JSON_ARRAY() AND '13:00:00'`, result: `INT64(0)`},
		{expression: `CAST('12:00:00' AS TIME) NOT BETWEEN JSON_ARRAY() AND '13:00:00'`, result: `INT64(1)`},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Datetime, []byte(`2020-01-01 12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Timestamp, []byte(`2020-01-01 12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '13:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 NOT BETWEEN JSON_ARRAY() AND '13:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},

		// Composite operands whose static result type resolves to DATE select
		// the DATETIME domain like the column itself would.
		{
			expression: `COALESCE(column0, column0) BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `COALESCE(column0, column0) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `IFNULL(column0, column0) BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `IFNULL(column0, column0) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `IF(1, column0, column0) BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `IF(1, column0, column0) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `CASE WHEN 1 THEN column0 ELSE column0 END BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `CASE WHEN 1 THEN column0 ELSE column0 END NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `GREATEST(column0, column0) BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `GREATEST(column0, column0) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `DATE_ADD(column0, INTERVAL 0 DAY) BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `DATE_ADD(column0, INTERVAL 0 DAY) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},

		// Constant composite operands resolve their static type the same way.
		// 8.0.x constant-folds them before selecting the domain while 8.4.x
		// does not; we match 8.4.x.
		{expression: `COALESCE(CAST('2020-01-01' AS DATE), NULL) BETWEEN JSON_ARRAY() AND '2021-01-01'`, result: `INT64(1)`},
		{expression: `COALESCE(CAST('2020-01-01' AS DATE), NULL) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`, result: `INT64(0)`},
		{expression: `GREATEST(CAST('2020-01-01' AS DATE), CAST('2020-06-01' AS DATE)) BETWEEN JSON_ARRAY() AND '2021-01-01'`, result: `INT64(1)`},

		// A TIME-typed composite does not select the TIME domain: COALESCE
		// over a TIME column falls back to the string domain.
		{
			expression: `COALESCE(column0, column0) BETWEEN JSON_ARRAY() AND '13:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `COALESCE(column0, column0) NOT BETWEEN JSON_ARRAY() AND '13:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},

		// A numeric operand wins over the DATE/DATETIME/TIMESTAMP candidates
		// unless the left operand is a bare temporal column: the whole
		// predicate compares as DOUBLE.
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND 99999999`, result: `INT64(1)`},
		{expression: `CAST('2020-01-01' AS DATE) NOT BETWEEN JSON_ARRAY() AND 99999999`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN 0 AND CAST('"2021-06-06"' AS JSON)`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN CAST(NULL AS SIGNED) AND CAST('"2021-06-06"' AS JSON)`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN 0.5 AND CAST('"2021-06-06"' AS JSON)`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN 0e0 AND CAST('"2021-06-06"' AS JSON)`, result: `INT64(0)`},
		{expression: `1 BETWEEN CAST('"2"' AS JSON) AND 5`, result: `INT64(0)`},
		{expression: `0 BETWEEN CAST('true' AS JSON) AND 5`, result: `INT64(0)`},
		{expression: `2020 BETWEEN CAST(CAST('2020-01-01' AS DATE) AS JSON) AND 99999999`, result: `INT64(1)`},

		// In the DATETIME domain a JSON operand converts from its serialized
		// text, quotes included: JSON numbers parse, JSON strings and even
		// JSON date scalars fail to the zero date.
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND CAST('20210101' AS JSON)`, result: `INT64(1)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN CAST('20200606' AS JSON) AND '2021-01-01'`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND CAST(CAST('2021-01-01' AS DATE) AS JSON)`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND CAST('"2021-06-06"' AS JSON)`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN NULL AND CAST('"2021-06-06"' AS JSON)`, result: `INT64(0)`},

		// A declared JSON type participates in domain selection even when
		// the value is SQL NULL; an untyped NULL stays neutral.
		{expression: `0 IN (CAST(NULL AS JSON), '0')`, result: `NULL`},
		{expression: `'a' BETWEEN CAST(NULL AS JSON) AND 'A'`, result: `INT64(0)`},
		{expression: `'a' BETWEEN NULL AND 'A'`, result: `NULL`},
		{expression: `'a' BETWEEN CAST(NULL AS CHAR) AND 'A'`, result: `NULL`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN CAST(NULL AS JSON) AND '2021-01-01'`, result: `NULL`},
		{expression: `CAST('2020-01-01' AS DATE) BETWEEN CAST(NULL AS JSON) AND 0`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) IN (CAST(NULL AS JSON), '2020-01-01')`, result: `NULL`},
		{
			expression: `column0 IN (CAST(NULL AS JSON), '0')`,
			values:     []sqltypes.Value{sqltypes.NewInt64(0)},
			result:     `NULL`,
		},

		// The IN domain compares every pair with genuine JSON semantics:
		// strings compare binary and never equal numbers or temporal
		// scalars, and DATE does not equal DATETIME for the same instant.
		{expression: `0 IN (JSON_ARRAY(), '0.0')`, result: `INT64(0)`},
		{expression: `'2020-1-1' IN (CAST('"2020-1-1"' AS JSON))`, result: `INT64(1)`},
		{expression: `'B' IN (JSON_ARRAY(), 'b')`, result: `INT64(0)`},
		{expression: `CAST('2020-01-01' AS DATE) IN (JSON_ARRAY(), CAST('2020-01-01' AS DATETIME))`, result: `INT64(0)`},
		{
			// A boolean operand is a JSON boolean, not the integer the VM
			// holds for it.
			expression: `(column0 = 1) IN (CAST('true' AS JSON), 5)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`))},
			result:     `INT64(1)`,
		},
		{
			// A boolean operand that is NULL stays NULL.
			expression: `(column0 = 1) IN (JSON_ARRAY(), 5)`,
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     `NULL`,
		},

		// Row-valued IN keeps per-column comparisons: JSON inside a row does
		// not pull the other columns into the JSON domain.
		{expression: `(JSON_ARRAY(), 0) IN ((JSON_ARRAY(), '0'))`, result: `INT64(1)`},

		// A bare TIME column on the left resolves the comparison per bound
		// pair when a constant bound activates the conversion; otherwise the
		// whole predicate compares as strings.
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND 99999999`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN column1 AND '13:00:00'`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
			},
			result: `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN '11:00:00' AND column1`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
			},
			result: `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN column1 AND '99999999'`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
			},
			result: `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN column1 AND 130000`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
			},
			result: `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND 'zz'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '25:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '839:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '2021-01-01 13:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND 0.5`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND column1`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)),
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`13:00:00`)),
			},
			result: `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN column1 AND column2`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`13:00:00`)),
			},
			result: `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND CAST('130000' AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND CAST('"13:00:00"' AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND CAST(CAST('13:00:00' AS TIME) AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND CAST(CAST('2021-01-01 13:00:00' AS DATETIME) AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			// A typed-NULL JSON constant does not activate the per-pair
			// paths: the predicate stays on the whole-string fallback.
			expression: `column0 BETWEEN CAST(NULL AS JSON) AND 'zz'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `NULL`,
		},
		{
			expression: `column0 BETWEEN 'zz' AND CAST(NULL AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN CAST(NULL AS JSON) AND '13:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `NULL`,
		},
		{
			expression: `column0 BETWEEN CAST(NULL AS JSON) AND 99999999`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `NULL`,
		},

		// A TIME column in a bound position, or wrapped in an expression,
		// gets no TIME treatment: the domain stays string.
		{
			expression: `JSON_ARRAY() BETWEEN column0 AND 'zz'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `'12:00:00' BETWEEN column0 AND JSON_ARRAY()`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `'12:00:00' BETWEEN JSON_ARRAY() AND column0`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `CAST(column0 AS TIME) BETWEEN JSON_ARRAY() AND '13:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},

		// A bare DATE-family column on the left with a numeric operand also
		// resolves per bound pair, and only there a JSON string scalar
		// unquotes and converts while a JSON number is rejected.
		{
			expression: `column0 BETWEEN 20200101 AND CAST('"2021-06-06"' AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN CAST('"2020-01-01"' AS JSON) AND 0`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN 0 AND CAST('20210606' AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN 0 AND CAST(CAST('2021-06-06' AS DATE) AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN 0 AND CAST('"zz"' AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND column1`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)),
				sqltypes.MakeTrusted(sqltypes.Int64, []byte(`0`)),
			},
			result: `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN column1 AND '2021-01-01'`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
			},
			result: `INT64(1)`,
		},
		{
			expression: `20200601 BETWEEN column0 AND CAST('"2021-06-06"' AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(0)`,
		},

		// The string and DOUBLE fallbacks still apply when no operand is
		// date-carrying.
		{expression: `'2020-01-01' BETWEEN JSON_ARRAY() AND '2021-01-01'`, result: `INT64(0)`},
		{expression: `1.5 BETWEEN JSON_ARRAY() AND '2'`, result: `INT64(1)`},

		// A JSON temporal scalar is not a number: it compares as zero in the
		// DOUBLE domain.
		{expression: `2019 BETWEEN CAST(CAST('2020-01-01' AS DATE) AS JSON) AND 99999999`, result: `INT64(1)`},
		{expression: `CAST(CAST('12:00:00' AS TIME) AS JSON) BETWEEN 11 AND 13`, result: `INT64(0)`},
		{expression: `0 BETWEEN CAST(CAST('2020-01-01 10:00:00' AS DATETIME) AS JSON) AND 1`, result: `INT64(1)`},

		// JSON-free temporal BETWEEN is unchanged.
		{expression: `CAST('2020-01-01' AS DATE) NOT BETWEEN '2019-01-01' AND '2021-01-01'`, result: `INT64(0)`},

		// Simple CASE with a JSON value in a (base, WHEN) pair.
		{expression: `case JSON_ARRAY() when '[]' then 1 else 0 end`, result: `INT64(1)`},
		{expression: `case 0 when JSON_ARRAY() then 1 when '0' then 2 else 3 end`, result: `INT64(1)`},
		{expression: `case '[]' when JSON_ARRAY() then 1 when 0 then 2 else 3 end`, result: `INT64(1)`},
		{expression: `case JSON_ARRAY() when 0 then 1 when '[]' then 2 else 3 end`, result: `INT64(1)`},
		{expression: `case when JSON_ARRAY() = '[]' then 1 else 0 end`, result: `INT64(0)`},
		{expression: `case JSON_OBJECT() when JSON_ARRAY() then 1 else 0 end`, result: `INT64(0)`},
		{expression: `case CAST(1 AS JSON) when CAST('1.0' AS JSON) then 1 else 0 end`, result: `INT64(0)`},
		{expression: `case '[1]' when 3 then 1 when JSON_ARRAY(2) then 2 else 0 end`, result: `INT64(0)`},
		{expression: `case CAST('"a"' AS JSON) when 'a' then 1 else 0 end`, result: `INT64(0)`},
		{expression: `case CAST('"é"' AS JSON) when _latin1 X'22E922' then 1 else 0 end`, result: `INT64(1)`},
		{expression: `case CAST('"A"' AS JSON) when '"a"' COLLATE utf8mb4_general_ci then 1 else 0 end`, result: `INT64(1)`},
		{expression: `case '"a"' COLLATE utf8mb4_general_ci when CAST('"A"' AS JSON) then 1 else 0 end`, result: `INT64(1)`},

		// The base selects the comparison: a JSON base compares as a string
		// with a temporal WHEN, and a temporal base reads the JSON text as a
		// value of its own type.
		{expression: `case CAST('20200101' AS JSON) when CAST('2020-01-01' AS DATE) then 1 else 0 end`, result: `INT64(0)`},
		{expression: `case CAST('100000' AS JSON) when CAST('10:00:00' AS TIME) then 1 else 0 end`, result: `INT64(0)`},
		{expression: `case CAST('2020-01-01' AS DATE) when CAST('"20200101"' AS JSON) then 1 else 0 end`, result: `INT64(0)`},
		{expression: `case CAST('2020-01-01 00:00:00' AS DATETIME) when CAST('20200101' AS JSON) then 1 else 0 end`, result: `INT64(1)`},
		{expression: `case CAST('10:00:00' AS TIME) when CAST('100000' AS JSON) then 1 else 0 end`, result: `INT64(1)`},
		{expression: `case CAST('00:00:00' AS TIME) when CAST(CAST('00:00:00' AS TIME) AS JSON) then 1 else 0 end`, result: `INT64(0)`},

		// A binary string wins over the JSON text: its bytes compare and are
		// not converted.
		{
			expression: `case JSON_ARRAY() when column0 then 1 else 0 end`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, []byte{0xff})},
			result:     `INT64(0)`,
		},
		{
			expression: `case column0 when JSON_ARRAY() then 1 else 0 end`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, []byte{0xff})},
			result:     `INT64(0)`,
		},

		// The WHEN operands behind a JSON one are still compared: a
		// DATE_ADD that is NULL, and a date against an ENUM or SET base.
		{
			expression: `case JSON_ARRAY() when DATE_ADD('2020-01-01', INTERVAL NULLIF(column0, 1) DAY) then 1 else 0 end`,
			values:     []sqltypes.Value{sqltypes.NewInt64(1)},
			result:     `INT64(0)`,
		},
		{
			expression: `case column0 when column1 then 1 when column2 then 2 else 3 end`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Enum, []byte(`a`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
				sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)),
			},
			result: `INT64(3)`,
		},
		{
			expression: `case column0 when column1 then 1 when column2 then 2 else 3 end`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Set, []byte(`2020-01-01`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
				sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)),
			},
			result: `INT64(2)`,
		},

		// JSON-free domains are unchanged.
		{expression: `0 IN ('0', 2)`, result: `INT64(1)`},
		{expression: `2 NOT BETWEEN 5 AND 20`, result: `INT64(1)`},
		{expression: `'b' BETWEEN 'a' AND 'c'`, result: `INT64(1)`},

		{
			// A nested IN that an earlier probe typed still takes its slot
			// on the stack of the probes around it.
			expression: `(((column0 IN (1, 2)) + (column0 IN (3, 4))) IN (1, 2)) IN (0, 1)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`))},
			result:     `INT64(1)`,
		},

		// NULL semantics are unchanged, with or without JSON in the domain.
		{expression: `NULL IN (JSON_ARRAY(), 1)`, result: `NULL`},
		{expression: `1 IN (NULL, JSON_ARRAY())`, result: `NULL`},
		{expression: `0 IN (NULL, '0')`, result: `INT64(1)`},
		{expression: `1 BETWEEN NULL AND 2`, result: `NULL`},
		{expression: `1 BETWEEN 2 AND NULL`, result: `INT64(0)`},
		{expression: `1 NOT BETWEEN 2 AND NULL`, result: `INT64(1)`},
		{expression: `1 BETWEEN NULL AND 0`, result: `INT64(0)`},
		{expression: `NULL BETWEEN 2 AND (18446744073709551615 + 1)`, result: `NULL`},
		{expression: `(NULL BETWEEN 0 AND 2) + 1`, result: `NULL`},
		{expression: `(1 BETWEEN NULL AND 2) + 1`, result: `NULL`},
		{expression: `(1 BETWEEN 0 AND NULL) + 1`, result: `NULL`},
		{expression: `0 BETWEEN NULL AND JSON_ARRAY()`, result: `NULL`},
		{expression: `_latin1 X'E9' BETWEEN CAST(NULL AS JSON) AND 'é'`, result: `NULL`},
		{
			expression: `JSON_ARRAY() BETWEEN ('a' LIKE column0) AND 'z'`,
			values:     []sqltypes.Value{sqltypes.NULL},
			result:     `NULL`,
		},
		{
			expression: `column0 BETWEEN CAST(NULL AS JSON) AND 'A'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`a`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN 'a' AND CAST(NULL AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`A`))},
			result:     `INT64(0)`,
		},

		// A column takes part with its declared type.
		{
			expression: `0 IN (column0, '0')`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))},
			result:     `INT64(0)`,
		},
		{
			expression: `0 BETWEEN column0 AND '0'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))},
			result:     `INT64(1)`,
		},
		{
			expression: `case column0 when '[]' then 1 else 0 end`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))},
			result:     `INT64(1)`,
		},
		// A TIMESTAMP reads the JSON value as a DATETIME does.
		{
			expression: `case column0 when CAST('20200101' AS JSON) then 1 else 0 end`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Timestamp, []byte(`2020-01-01 00:00:00`))},
			result:     `INT64(1)`,
		},
		// A COALESCE that declares a string can return a JSON value, which the
		// number that another one returns compares with as text.
		{
			expression: `case COALESCE(column2, column1) when COALESCE(column0, column1) then 1 else 0 end`,
			values:     []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.NewVarChar("0"), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))},
			result:     `INT64(0)`,
		},
		// The text of a JSON value has no escape that MySQL does not print.
		{
			expression: `case CAST(column0 AS JSON) when JSON_ARRAY('a') then 1 else 0 end`,
			values:     []sqltypes.Value{sqltypes.NewVarChar(`["\u0061"]`)},
			result:     `INT64(1)`,
		},
		{
			expression: `case '["a"]' when CAST(column0 AS JSON) then 1 else 0 end`,
			values:     []sqltypes.Value{sqltypes.NewVarChar(`["\u0061"]`)},
			result:     `INT64(1)`,
		},

		// MySQL's IN type scan stops after the first element that is not
		// constant for one execution, the stopper included: a JSON element
		// behind it never selects JSON comparison, while a constant element
		// never stops the scan.
		{
			expression: `'12:00:00' IN (column0, JSON_ARRAY())`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `'12:00:00' IN (column0, JSON_ARRAY(), column0)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `'12:00:00' IN (JSON_ARRAY(), column0)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `0 IN (column0, '0', JSON_ARRAY())`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`))},
			result:     `INT64(1)`,
		},
		{
			// The JSON element behind the stopper compares as the WHEN
			// operand of a simple CASE.
			expression: `1 IN (column0, column1)`,
			values:     []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`))},
			result:     `INT64(1)`,
		},
		{
			expression: `0 IN (column0, COALESCE(column1, 'x'))`,
			values:     []sqltypes.Value{sqltypes.NewInt64(5), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`))},
			result:     `INT64(1)`,
		},
		{expression: `'12:00:00' IN (CAST('12:00:00' AS TIME), JSON_ARRAY())`, result: `INT64(0)`},

		// A temporal column with a nonconstant JSON bound and a numeric
		// participant compares numerically; a JSON constant keeps the
		// field-store conversion.
		{
			expression: `column0 BETWEEN column1 AND 99999999`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`99999999`)),
			},
			result: `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN column1 AND 99999999`,
			values: []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)),
				sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
			},
			result: `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN CAST('99999999' AS JSON) AND 99999999`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))},
			result:     `INT64(1)`,
		},
		{
			// A constant JSON DATETIME bound of a DATE column converts natively.
			expression: `column0 BETWEEN 0 AND CAST(CAST('2021-06-06 10:00:00' AS DATETIME) AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2021-01-01`))},
			result:     `INT64(1)`,
		},
		{
			// A TIME column keeps its per-pair plan next to a numeric bound.
			expression: `column0 BETWEEN CAST('"13:00:00"' AS JSON) AND 140000`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN 'zz' AND CAST('"13:00:00"' AS JSON)`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			// Only a constant that converts to TIME compares as TIME.
			expression: `column0 BETWEEN JSON_ARRAY() AND 20210101110000`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND 1e10`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND 10000000000.5`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
		{
			// A datetime literal converts with a space separator only.
			expression: `column0 BETWEEN JSON_ARRAY() AND '2021-01-01T13:00:00'`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(0)`,
		},
		{
			// The maximum unsigned integer is not TIME-convertible: it must
			// not wrap into a negative TIME through int64 narrowing.
			expression: `column0 BETWEEN JSON_ARRAY() AND 18446744073709551615`,
			values:     []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))},
			result:     `INT64(1)`,
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			fields := evalengine.FieldResolver(makeFields(tc.values))
			for _, folding := range []bool{false, true} {
				cfg := &evalengine.Config{
					ResolveColumn:     fields.Column,
					ResolveType:       fields.Type,
					Collation:         collations.CollationUtf8mb4ID,
					Environment:       venv,
					NoConstantFolding: !folding,
				}

				converted, err := evalengine.Translate(expr, cfg)
				require.NoError(t, err)

				env := evalengine.EmptyExpressionEnv(venv)
				env.Row = tc.values

				expected, err := env.EvaluateAST(converted)
				require.NoError(t, err)
				require.Equalf(t, tc.result, expected.String(), "bad evaluation from eval engine (folding=%t)", folding)

				res, err := env.Evaluate(converted)
				require.NoError(t, err)
				assert.Equalf(t, tc.result, res.String(), "bad evaluation from compiler (folding=%t)", folding)
			}
		})
	}
}

// TestJSONComparisonUnsupportedCollation checks that a string in a collation
// that Vitess does not support fails its conversion to JSON with an error.
func TestJSONComparisonUnsupportedCollation(t *testing.T) {
	venv := vtenv.NewTestEnv()
	// 249 is gb18030_bin.
	fields := evalengine.FieldResolver{{Name: "column0", Type: sqltypes.VarChar, Charset: 249}}
	env := evalengine.EmptyExpressionEnv(venv)
	env.Row = []sqltypes.Value{sqltypes.NewVarChar("1")}

	for _, expression := range []string{`column0 IN (1, JSON_ARRAY())`, `1 IN (JSON_ARRAY(), column0)`} {
		expr, err := venv.Parser().ParseExpr(expression)
		require.NoError(t, err)

		converted, err := evalengine.Translate(expr, &evalengine.Config{
			ResolveColumn: fields.Column,
			ResolveType:   fields.Type,
			Collation:     collations.CollationUtf8mb4ID,
			Environment:   venv,
		})
		require.NoError(t, err)

		const expected = "cannot convert string to JSON, collation is unknown or unsupported (collation ID: 249)"
		_, err = env.EvaluateAST(converted)
		require.EqualError(t, err, expected, expression)
		_, err = env.Evaluate(converted)
		require.EqualError(t, err, expected, expression)
	}

	// A composite over a column whose field holds such a collation, or none,
	// still declares its class, whatever the type of the column: a binary
	// string for a CASE with a binary branch.
	for _, tc := range []struct {
		typ        sqltypes.Type
		charset    uint32
		expression string
		result     string
	}{
		{sqltypes.VarChar, 0, `COALESCE(1, column0) IN ('1', CAST('"1"' AS JSON))`, `INT64(1)`},
		{sqltypes.VarChar, 249, `COALESCE(CONCAT(column0), 1) IN (1, JSON_ARRAY())`, `INT64(0)`},
		{sqltypes.Enum, 0, `COALESCE(1, column0) IN ('1', CAST('"1"' AS JSON))`, `INT64(1)`},
		{sqltypes.VarBinary, 0, `IF(column0 IS NULL, column0, 1) IN ('1', CAST('"1"' AS JSON))`, `INT64(0)`},
	} {
		expr, err := venv.Parser().ParseExpr(tc.expression)
		require.NoError(t, err)

		env.Fields = []*querypb.Field{{Name: "column0", Type: tc.typ, Charset: tc.charset}}
		converted, err := evalengine.Translate(expr, &evalengine.Config{
			ResolveColumn: evalengine.FieldResolver(env.Fields).Column,
			Collation:     collations.CollationUtf8mb4ID,
			Environment:   venv,
		})
		require.NoError(t, err)

		res, err := env.EvaluateAST(converted)
		require.NoError(t, err)
		require.Equal(t, tc.result, res.String())
	}

	// Nor does the translation fail that asks a function over the typed
	// column for its class.
	probed, err := venv.Parser().ParseExpr(`case CONCAT(column0) when COALESCE(:v, 1) then 1 else 0 end`)
	require.NoError(t, err)
	_, err = evalengine.Translate(probed, &evalengine.Config{
		ResolveColumn: fields.Column,
		ResolveType:   fields.Type,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	})
	require.NoError(t, err)
}

// TestJSONComparisonDomainsUntypedOperands checks that operand types
// resolved only at evaluation time — from result fields or bind variable
// values — select the same comparison domain as statically typed
// translation, on both the AST and compiled paths.
func TestJSONComparisonDomainsUntypedOperands(t *testing.T) {
	type step struct {
		row    []sqltypes.Value
		binds  map[string]*querypb.BindVariable
		result string
	}
	bind := func(tt sqltypes.Type, v string) map[string]*querypb.BindVariable {
		return map[string]*querypb.BindVariable{
			"v": sqltypes.ValueBindVariable(sqltypes.MakeTrusted(tt, []byte(v))),
		}
	}
	field := func(name string, tt sqltypes.Type) *querypb.Field {
		charset := uint32(collations.CollationBinaryID)
		if sqltypes.IsText(tt) {
			charset = uint32(collations.CollationUtf8mb4ID)
		}
		return &querypb.Field{Name: name, Type: tt, Charset: charset}
	}

	testCases := []struct {
		expression string
		fields     []*querypb.Field
		steps      []step
		// compileErr asserts that explicit compilation fails while AST
		// evaluation still resolves the declared comparison plan.
		compileErr string
	}{
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			fields:     []*querypb.Field{field("column0", sqltypes.Date)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			fields:     []*querypb.Field{field("column0", sqltypes.Datetime)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Datetime, []byte(`2020-01-01 12:00:00`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `:v BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			steps: []step{
				{binds: bind(sqltypes.Timestamp, `2020-01-01 12:00:00`), result: `INT64(1)`},
			},
		},
		{
			// One translated expression, re-evaluated with changing bind
			// types: each evaluation selects its own domain, and the third
			// one reuses the DATE specialization of the first.
			expression: `:v BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			steps: []step{
				{binds: bind(sqltypes.Date, `2020-01-01`), result: `INT64(1)`},
				{binds: bind(sqltypes.VarChar, `2020-01-01`), result: `INT64(0)`},
				{binds: bind(sqltypes.Date, `2020-01-01`), result: `INT64(1)`},
			},
		},
		{
			// A TIME bind is not a column: no TIME treatment, string domain.
			expression: `:v BETWEEN JSON_ARRAY() AND '13:00:00'`,
			steps: []step{
				{binds: bind(sqltypes.Time, `12:00:00`), result: `INT64(0)`},
			},
		},
		{
			// Normalization binds identical literal bounds to one variable:
			// the equal-bound rewrite still applies.
			expression: `JSON_ARRAY() BETWEEN :v AND :v`,
			steps: []step{
				{binds: bind(sqltypes.VarChar, `[]`), result: `INT64(0)`},
			},
		},
		{
			// Normalization binds equal literals that are written
			// differently, or too long to deduplicate, to two variables:
			// they are the same constant only in the executions where their
			// kind and value agree.
			expression: `CAST('"1"' AS JSON) BETWEEN :v AND :w`,
			steps: []step{
				{binds: map[string]*querypb.BindVariable{"v": sqltypes.Int64BindVariable(1), "w": sqltypes.Int64BindVariable(1)}, result: `INT64(0)`},
				{binds: map[string]*querypb.BindVariable{"v": sqltypes.Int64BindVariable(1), "w": sqltypes.DecimalBindVariable("1.0")}, result: `INT64(1)`},
				{binds: map[string]*querypb.BindVariable{"v": sqltypes.Int64BindVariable(1), "w": sqltypes.Int64BindVariable(2)}, result: `INT64(1)`},
			},
		},
		{
			// Identical bounds over a bind variable are still constant.
			expression: `JSON_ARRAY() BETWEEN CONCAT(:v, ']') AND CONCAT(:v, ']')`,
			steps: []step{
				{binds: bind(sqltypes.VarChar, `[`), result: `INT64(0)`},
			},
		},
		{
			// Normalization keeps the introducer of a literal: the bind
			// variable is as coercible as the literal was.
			expression: `JSON_ARRAY() BETWEEN 'a' AND _latin1 :v`,
			steps: []step{
				{binds: bind(sqltypes.VarChar, `z`), result: `INT64(0)`},
			},
		},
		{
			expression: `'a' BETWEEN _latin1 :v AND 'z' COLLATE utf8mb4_bin`,
			steps: []step{
				{binds: bind(sqltypes.VarChar, `A`), result: `INT64(1)`},
			},
		},
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND '13:00:00'`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `'12:00:00' BETWEEN JSON_ARRAY() AND column0`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `JSON_ARRAY() BETWEEN column0 AND 'zz'`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, result: `INT64(1)`},
			},
		},
		{
			// The declared DATE type of an all-NULL column still selects the
			// DATETIME domain.
			expression: `JSON_ARRAY() BETWEEN column0 AND '2021-01-01'`,
			fields:     []*querypb.Field{field("column0", sqltypes.Date)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `NULL`},
			},
		},
		{
			// The declared JSON type of an all-NULL column still forces the
			// binary string collation; a VARCHAR column keeps the default
			// case-insensitive comparison.
			expression: `'a' BETWEEN column0 AND 'A'`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `INT64(0)`},
			},
		},
		{
			expression: `'a' BETWEEN column0 AND 'A'`,
			fields:     []*querypb.Field{field("column0", sqltypes.VarChar)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `NULL`},
			},
		},
		{
			expression: `0 IN (column0, '0')`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.NULL}, result: `NULL`},
			},
		},
		{
			expression: `0 IN (column0, '0')`,
			fields:     []*querypb.Field{field("column0", sqltypes.VarChar)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`0`))}, result: `INT64(1)`},
			},
		},
		{
			// An operand that is not JSON does not end the search for one
			// that is.
			expression: `column0 IN ('0', column1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(0)`},
			},
		},
		{
			// Nor does a bind variable that is NULL.
			expression: `column0 IN (:v, '0', column1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, binds: bind(sqltypes.Null, ``), result: `NULL`},
			},
		},
		{
			// The first column ends the search: a JSON element behind it compares
			// as the WHEN operand of a simple CASE.
			expression: `1 IN (column0, column1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`))}, result: `INT64(1)`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `'1' IN (column0, column1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `CEIL(column0 = 1) IN (column0, column1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(2), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`false`))}, result: `INT64(1)`},
			},
		},
		{
			// The left operand is the base: its declared string, or its DATE,
			// decides the comparison.
			expression: `COALESCE(column0, column1) IN (column2, column3)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Decimal), field("column1", sqltypes.VarChar), field("column2", sqltypes.Int64), field("column3", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewDecimal("1.0"), sqltypes.NULL, sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `column0 IN (column1, column2)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Date), field("column1", sqltypes.Int64), field("column2", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)), sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`20200101`))}, result: `INT64(1)`},
			},
		},
		{
			// The number of a COALESCE is that of its text there, also when it
			// declares a string and nothing ended the search.
			expression: `0 IN (column0, COALESCE(column1, column2))`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON), field("column2", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(5), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NULL}, result: `INT64(1)`},
			},
		},
		{
			expression: `0 IN (COALESCE(column0, column1), 5)`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.VarChar)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NULL}, result: `INT64(1)`},
			},
		},
		{
			// An IN that compares as JSON takes the JSON value of a COALESCE.
			expression: `FALSE IN (column0, COALESCE(column1, column2))`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.TypeJSON), field("column2", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`false`)), sqltypes.NULL}, result: `INT64(1)`},
			},
		},
		{
			// A JSON left operand typed only by its field still makes a
			// boolean element a JSON boolean.
			expression: `column0 IN ((column1 = 1), 5)`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NewInt64(1)}, result: `INT64(1)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.NewInt64(1)}, result: `INT64(0)`},
			},
		},
		{
			// A JSON element typed only by its field does the same for the
			// boolean operands in front of it.
			expression: `(column1 = 1) IN (column0, 5)`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NewInt64(1)}, result: `INT64(1)`},
			},
		},
		{
			// And for a boolean element behind another element.
			expression: `column0 IN (5, (column1 = 1))`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NewInt64(1)}, result: `INT64(1)`},
			},
		},
		{
			// A LIKE with a NULL pattern leaves one value on the stack.
			expression: `(column0 = 1) IN (column1, column2 LIKE column3)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.TypeJSON),
				field("column2", sqltypes.VarChar),
				field("column3", sqltypes.VarChar),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`)), sqltypes.NewVarChar(`abc`), sqltypes.NULL}, result: `NULL`},
			},
		},
		{
			// Every predicate is a boolean, whatever it is made of.
			expression: `(column0 IN (column1 BETWEEN 1 AND 2, 5)) AND (column0 IN (column1 IN (1, 2), 5)) AND (column0 IN (column1 IS NOT NULL, 5)) AND (column0 IN (column2 LIKE '1%', 5)) AND (column0 IN (column1 AND 1, 5)) AND (column0 IN (NOT (column1 - 1), 5)) AND (column0 IN (IS_IPV4(column2), 5)) AND (column0 IN (JSON_CONTAINS_PATH(column0, 'one', '$'), 5)) AND (column0 IN ('1' REGEXP column1, 5)) AND (column3 IN (IS_IPV6(column2), 5)) AND (column3 IN (IS_IPV4_COMPAT(INET6_ATON(column2)), 5)) AND (column3 IN (IS_IPV4_MAPPED(INET6_ATON(column2)), 5)) AND (column3 IN (IS_UUID(column2), 5))`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.Int64),
				field("column2", sqltypes.VarChar),
				field("column3", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`1.2.3.4`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`false`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `1 IN (TRUE, :v)`,
			steps: []step{
				{binds: bind(sqltypes.TypeJSON, `[]`), result: `INT64(0)`},
			},
		},
		{
			// Any other integer is a signed number.
			expression: `column0 IN (column1, 5)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(-1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`-1`))}, result: `INT64(1)`},
			},
		},
		{
			// A function that returns one of its arguments returns a number,
			// also when that argument is a boolean.
			expression: `COALESCE(column0 = 1, FALSE) IN (column1, 1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `IF(column0, TRUE, FALSE) IN (column1, 1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `LEAST(column0 = 1, FALSE) IN (column1, 0)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `NULLIF(FALSE, 5) IN (column0, 7)`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`false`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `ABS(column0 = 1) IN (column1, 1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `CEIL(column0 = 1) IN (column1, 1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `FLOOR(column0 = 1) IN (column1, 1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `CAST(column0 = 1 AS SIGNED) IN (column1, 1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// The boolean of an IN that is not a table lookup is no exception.
			expression: `CEIL(column0 IN (column2, 5)) IN (column1, 1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON), field("column2", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), sqltypes.NewInt64(1)}, result: `INT64(1)`},
			},
		},
		{
			// Nor does a function make a JSON boolean of its boolean argument
			// when its result is converted to JSON.
			expression: `case CAST(CAST(column0 = 1 AS SIGNED) AS JSON) when 'true' then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1)}, result: `INT64(0)`},
			},
		},
		{
			expression: `case column0 when column1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Enum), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `case JSON_ARRAY(HOUR(column0 = 1)) when '[false]' then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1)}, result: `INT64(0)`},
			},
		},
		{
			expression: `JSON_ARRAY(COALESCE(column0 = 1, 5), LEAST(column0 = 1, TRUE), ABS(column0 = 1), CEIL(column0 = 1), FLOOR(column0 = 1))`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1)}, result: `JSON("[1, 1, 1, 1, 1]")`},
			},
		},
		{
			// A left operand that cannot convert to JSON does not fail a
			// list that holds no value.
			expression: `column0 IN (column1, NULL)`,
			fields:     []*querypb.Field{field("column0", sqltypes.VarChar), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte{0xe9}), sqltypes.NULL}, result: `NULL`},
			},
		},
		{
			// The DATE-column field path applies with a late-resolved JSON
			// column whose value is SQL NULL.
			expression: `column0 BETWEEN column1 AND 99999999`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Date),
				field("column1", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)), sqltypes.NULL}, result: `NULL`},
			},
		},
		{
			// A left operand that the VM cannot emit fails the compilation
			// with its own error.
			expression: `JSON_CONTAINS_PATH(column0, column1, '$') IN (1, 2)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.VarChar),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`one`))}, result: `INT64(1)`},
			},
			compileErr: `unsupported compilation for IR 'JSON_CONTAINS_PATH`,
		},
		{
			// A function that declares no collation in a program that runs
			// still gives a COALESCE its type.
			expression: `COALESCE(column0, LAST_DAY(column1)) IN (column2, '1')`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.Date),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-15`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
			compileErr: `unsupported TypeCollationID`,
		},
		{
			expression: `COALESCE(column0, FROM_DAYS(column0)) IN (column1, '1')`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
			compileErr: `unsupported TypeCollationID`,
		},
		{
			expression: `COALESCE(column0, SEC_TO_TIME(column0)) IN (column1, '1')`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
			compileErr: `unsupported TypeCollationID`,
		},
		{
			expression: `COALESCE(column0, PERIOD_ADD(column0, 1), 'x') IN (column1, '1')`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
			compileErr: `unsupported TypeCollationID`,
		},
		{
			expression: `COALESCE(column0, PERIOD_DIFF(column0, column0), 'x') IN (column1, '1')`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
			compileErr: `unsupported TypeCollationID`,
		},
		{
			// NOT and ELT hand on the error of an operand that has no type
			// yet when the translation asks for theirs.
			expression: `((NOT column0) = 1) IN (1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0)}, result: `INT64(1)`},
			},
		},
		{
			expression: `(ELT(column0, 'x', 'y') = 'x') IN (1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1)}, result: `INT64(1)`},
			},
		},

		// A composite operand contributes its declared result type, not the
		// selected child's runtime representation, including when the value
		// is SQL NULL.
		{
			expression: `0 IN (COALESCE(column0, NULL), '0')`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `NULL`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `'a' BETWEEN COALESCE(column0, NULL) AND 'A'`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `INT64(0)`},
			},
		},
		{
			expression: `JSON_ARRAY() BETWEEN COALESCE(column0, NULL) AND '2021-01-01'`,
			fields:     []*querypb.Field{field("column0", sqltypes.Date)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `NULL`},
			},
		},
		{
			// COALESCE over DATE and VARCHAR declares a string result: the
			// selected DATE child must not switch the domain.
			expression: `COALESCE(column0, column1) BETWEEN JSON_ARRAY() AND '2021-01-01'`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Date),
				field("column1", sqltypes.VarChar),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)), sqltypes.NULL}, result: `INT64(0)`},
			},
		},
		{
			// COALESCE over JSON and VARCHAR declares a non-JSON result: the
			// selected JSON child must not re-enable JSON comparison.
			expression: `0 IN (COALESCE(column0, column1), '0')`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.VarChar),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)), sqltypes.NULL}, result: `INT64(1)`},
			},
		},
		{
			// The selected JSON child of that COALESCE compares as its text.
			expression: `COALESCE(column0, column1) BETWEEN 'a' AND 'b'`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.VarChar),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"a"`)), sqltypes.NULL}, result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.NULL, sqltypes.NewVarChar("a")}, result: `INT64(1)`},
			},
		},
		{
			// The composite's declared type resolves even though this
			// dynamic JSON_CONTAINS_PATH shape stays VM-unsupported.
			expression: `0 IN (COALESCE(column0, JSON_CONTAINS_PATH(column0, column1, '$')), '0')`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.VarChar),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`one`))}, result: `INT64(1)`},
			},
			compileErr: `unsupported compilation for IR 'JSON_CONTAINS_PATH`,
		},
		{
			// So does the shape with a path that is not constant.
			expression: `0 IN (COALESCE(column0, JSON_CONTAINS_PATH(column0, 'one', column1)), '0')`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.VarChar),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`$[0]`))}, result: `INT64(1)`},
			},
			compileErr: `unsupported compilation for IR 'JSON_CONTAINS_PATH`,
		},
		{
			// A JSON_KEYS with such a path declares JSON, which makes a
			// string of the number beside it.
			expression: `IF(column0, 1, JSON_KEYS(column1, column2)) IN ('1', column1)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.TypeJSON),
				field("column2", sqltypes.VarChar),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`$`))}, result: `INT64(1)`},
			},
			compileErr: `Invalid JSON path expression`,
		},
		{
			expression: `COALESCE(JSON_KEYS(column0), column1) IN ('a', 1)`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.VarChar)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`)), sqltypes.NewVarChar("x")}, result: `INT64(0)`},
			},
		},
		{
			// Normalization moves a character set introducer onto a bind
			// variable, which makes its collation explicit: next to a JSON
			// value it still does not decide the comparison.
			expression: `case column0 when _latin1 :v then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"a"`))}, binds: bind(sqltypes.VarChar, `"a"`), result: `INT64(1)`},
			},
		},
		{
			// A NULL composite declares the type of its bind variable: each
			// evaluation resolves the domain from its own types, and the
			// third one reuses the VARCHAR resolution of the first.
			expression: `'0' IN (IF(column0, :v, NULL), 0)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0)}, binds: bind(sqltypes.VarChar, `x`), result: `INT64(1)`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0)}, binds: bind(sqltypes.TypeJSON, `"x"`), result: `NULL`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0)}, binds: bind(sqltypes.VarChar, `x`), result: `INT64(1)`},
			},
		},
		{
			expression: `'B' BETWEEN IF(column0, :v, NULL) AND 'a'`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0)}, binds: bind(sqltypes.VarChar, `x`), result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0)}, binds: bind(sqltypes.TypeJSON, `"x"`), result: `NULL`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0)}, binds: bind(sqltypes.VarChar, `x`), result: `INT64(0)`},
			},
		},
		{
			// A composite that the compiler cannot type keeps the class of
			// its value.
			expression: `0 IN (GREATEST(column0, column0), '0')`,
			fields:     []*querypb.Field{field("column0", sqltypes.Vector)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `INT64(1)`},
			},
			compileErr: `unsupported argument of VECTOR type for GREATEST/LEAST`,
		},
		{
			expression: `0 BETWEEN GREATEST(column0, column0) AND '0'`,
			fields:     []*querypb.Field{field("column0", sqltypes.Vector)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `NULL`},
			},
			compileErr: `unsupported argument of VECTOR type for GREATEST/LEAST`,
		},
		{
			// So does one that holds a JSON value.
			expression: `0 IN (COALESCE(column0, GREATEST(column1, column1)), '0')`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.Vector),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)), sqltypes.NULL}, result: `INT64(0)`},
			},
			compileErr: `unsupported argument of VECTOR type for GREATEST/LEAST`,
		},
		{
			// The argument that a composite returns compares as the string
			// that the composite declares.
			expression: `COALESCE(column0, column1) IN ('1', column2)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarChar),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
				{row: []sqltypes.Value{sqltypes.NULL, sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `NULL`},
			},
		},
		{
			expression: `IF(column0, column0, column1) IN ('1', column2)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarChar),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `COALESCE(column0, column1) NOT IN ('1', column2)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarChar),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(0)`},
			},
		},
		{
			// Also as an element behind the type scan.
			expression: `'1' IN (column2, COALESCE(column0, column1))`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarChar),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// A JSON value compares as its text, which has no escape that
			// MySQL does not print.
			expression: `COALESCE(column0, CAST(column1 AS JSON)) IN ('"a"', column2)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarChar),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL, sqltypes.NewVarChar(`"\u0061"`), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// A DATE compares as the DATETIME that the composite declares.
			expression: `COALESCE(column0, column1) IN (column2, column3)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Date),
				field("column1", sqltypes.Datetime),
				field("column2", sqltypes.TypeJSON),
				field("column3", sqltypes.Datetime),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), sqltypes.MakeTrusted(sqltypes.Datetime, []byte(`2020-01-01 00:00:00`))}, result: `INT64(1)`},
			},
		},
		{
			// A TIME does so on the current date, with its fraction.
			expression: `COALESCE(column0, column1) IN (column2, CAST(column0 AS DATETIME(6)))`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Time),
				field("column1", sqltypes.Datetime),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`11:12:13.25`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// A DATE that declares one stays one.
			expression: `COALESCE(column0, column1) IN (column2, column0)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Date),
				field("column1", sqltypes.Date),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// A COALESCE with a binary argument still declares a character
			// string, unless it declares a BLOB.
			expression: `COALESCE(column0, column1) IN ('1', column2)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// A binary string stays one.
			expression: `COALESCE(column0, column1) IN (column2, column0)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.VarBinary),
				field("column1", sqltypes.Int64),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, []byte(`1`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// A CASE with a binary branch declares a binary string, which is
			// no JSON string.
			expression: `IFNULL(column0, column1) IN (column2, 5)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `IF(column0, column0, column1) IN (column2, 5)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(0)`},
			},
		},
		{
			// A character string or a number made of it is no binary string.
			expression: `IF(column0 IS NOT NULL, CAST(IFNULL(column0, column1) AS CHAR), '') IN (column2, 5)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.VarBinary),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, []byte(`x`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"x"`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `IFNULL(MONTH(IFNULL(column0, column1)), '') IN (column2, 5)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.VarBinary),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, []byte(`2020-01-02`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(1)`},
			},
		},
		{
			// A binary string beside the text of a JSON value stays binary.
			expression: `IF(column0, IFNULL(JSON_UNQUOTE(column1), column2), 5) IN (column1, 5)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.TypeJSON),
				field("column2", sqltypes.VarBinary),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"x"`)), sqltypes.MakeTrusted(sqltypes.VarBinary, []byte(`y`))}, result: `INT64(0)`},
			},
		},
		{
			// Also as an element.
			expression: `column2 IN (IFNULL(column0, column1), 5)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(0)`},
			},
		},
		{
			// So does a CASE around it, from either branch.
			expression: `IF(column0, IFNULL(column0, column1), column0) IN (column2, 5)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `IFNULL(IFNULL(column0, column1), column0) IN (column2, 5)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(0)`},
			},
		},
		{
			// A hex literal beside a string does not.
			expression: `IF(column0, x'31', column1) IN ('1', column2)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarChar),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// A COALESCE that declares a BLOB and a cast to BINARY are binary
			// strings too.
			expression: `COALESCE(JSON_UNQUOTE(column0), column2) IN ('1', column1)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.TypeJSON),
				field("column2", sqltypes.VarBinary),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), sqltypes.NULL}, result: `INT64(0)`},
			},
		},
		{
			expression: `CAST(JSON_UNQUOTE(column0) AS BINARY) IN ('1', column1)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(0)`},
			},
		},
		{
			// The string that a function makes of a JSON value is text,
			// whatever type the function gives it.
			expression: `IFNULL(JSON_UNQUOTE(column0), 'x') IN ('1', column1)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `COALESCE(JSON_UNQUOTE(column0), 'x') IN ('1', column1)`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `'1' IN (column1, CONCAT(JSON_UNQUOTE(column0), ''))`,
			fields: []*querypb.Field{
				field("column0", sqltypes.TypeJSON),
				field("column1", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			// A composite operand of a simple CASE compares as what it
			// declares too: COALESCE over BIGINT and JSON declares a string
			// and returns the number.
			expression: `case COALESCE(column0, column1) when column2 then 1 else 0 end`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.TypeJSON),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `case IFNULL(column0, column1) when column2 then 1 else 0 end`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Int64),
				field("column1", sqltypes.VarBinary),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, result: `INT64(0)`},
			},
		},
		{
			// Each evaluation resolves the class from its own types: the
			// number is a string next to a VARCHAR and a number next to a
			// BIGINT, which compares as DOUBLE with the JSON value.
			expression: `case COALESCE(column0, :v) when column1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, binds: bind(sqltypes.VarChar, `x`), result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, binds: bind(sqltypes.Int64, `5`), result: `INT64(1)`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, binds: bind(sqltypes.VarChar, `x`), result: `INT64(0)`},
			},
		},
		{
			expression: `case column1 when COALESCE(column0, :v) then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, binds: bind(sqltypes.VarChar, `x`), result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, binds: bind(sqltypes.Int64, `5`), result: `INT64(1)`},
				{row: []sqltypes.Value{sqltypes.NewInt64(0), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, binds: bind(sqltypes.VarChar, `x`), result: `INT64(0)`},
			},
		},
		{
			// MySQL takes the number of a COALESCE or an IFNULL from its string, so
			// the JSON value of one compares with a number as its text.
			expression: `case COALESCE(column0, column1) when 1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NULL}, result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`)), sqltypes.NULL}, result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.NULL}, result: `INT64(1)`},
			},
		},
		{
			expression: `case 1 when COALESCE(column0, column1) then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NULL}, result: `INT64(0)`},
			},
		},
		{
			expression: `case IFNULL(column0, column1) when 1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NULL}, result: `INT64(0)`},
			},
		},
		{
			// Against a string that text compares as that of any JSON value.
			expression: `case COALESCE(column0, column1) when '"ABC"' then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`)), sqltypes.NULL}, result: `INT64(0)`},
			},
		},
		{
			// An IF or a CASE hands on what its branch returns: the text of a
			// COALESCE, the value of a column.
			expression: `case IF(column2, COALESCE(column0, column1), column0) when 1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.TypeJSON), field("column2", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NULL, sqltypes.NewInt64(1)}, result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NULL, sqltypes.NewInt64(0)}, result: `INT64(1)`},
			},
		},
		{
			// A NULLIF does too, and compares the value itself with its second
			// argument.
			expression: `case NULLIF(IF(1, COALESCE(column0, column1), NULL), 2) when 1 then 1 when 2 then 2 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`)), sqltypes.NULL}, result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`2`)), sqltypes.NULL}, result: `INT64(0)`},
			},
		},
		{
			// COALESCE over TIME and DATE declares a DATETIME and returns
			// the TIME, which compares as a DATETIME with a JSON value.
			expression: `case COALESCE(column0, column1) when column2 then 1 else 0 end`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Time),
				field("column1", sqltypes.Date),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`10:00:00`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`100000`))}, result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`00:00:00`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`20200101`))}, result: `INT64(1)`},
			},
		},
		{
			// The fields of a result can declare a type that a row does not
			// hold, as they do while the shards of a keyspace change a
			// column: such a value compares as its own type.
			expression: `case COALESCE(column0, column0) when column1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Date), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`2020-01-01`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"2020-01-01"`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `case COALESCE(column0, column0) when column1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`10:00:00`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`110000`))}, result: `INT64(0)`},
			},
		},
		{
			// A composite that the compiler cannot type compares in the
			// class of its value.
			expression: `case COALESCE(column0, GREATEST(column1, column1)) when column2 then 1 else 0 end`,
			fields: []*querypb.Field{
				field("column0", sqltypes.VarChar),
				field("column1", sqltypes.Vector),
				field("column2", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`abc`)), sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, result: `INT64(0)`},
			},
			compileErr: `unsupported argument of VECTOR type for GREATEST/LEAST`,
		},
		{
			// A nested comparison declares an integer.
			expression: `case column0 in (1) when column1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `case (column0 in (1)) = (column0 in (2)) when column1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"abc"`))}, result: `INT64(1)`},
			},
		},
		{
			// A pair without a JSON value keeps the comparison of its types.
			expression: `case column0 + 0 when column1 then 1 else 0 end`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64), field("column1", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NewInt64(9007199254740993), sqltypes.NewInt64(9007199254740992)}, result: `INT64(0)`},
			},
		},

		// MySQL's IN type scan stops after the first element that is not
		// constant for one execution: a JSON element behind the stopper
		// never selects JSON comparison.
		{
			expression: `'12:00:00' IN (column0, JSON_ARRAY())`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `'12:00:00' IN (JSON_ARRAY(), column0)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, result: `INT64(0)`},
			},
		},
		{
			// The stopper's own declared type still joins the scan: the
			// left string converts to DATE for the first comparison.
			expression: `'2020-1-1' IN (column0, JSON_ARRAY())`,
			fields:     []*querypb.Field{field("column0", sqltypes.Date)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `'2020-01-01' IN (JSON_ARRAY(), column0)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Date)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `0 IN (column0, '0', JSON_ARRAY())`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `0 NOT IN (column0, '0', JSON_ARRAY())`,
			fields:     []*querypb.Field{field("column0", sqltypes.Int64)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`))}, result: `INT64(0)`},
			},
		},
		{
			// A bind parameter is constant for one execution: the scan
			// continues past it and reaches the JSON element.
			expression: `0 IN (:v, '0', JSON_ARRAY())`,
			steps: []step{
				{binds: bind(sqltypes.Int64, `1`), result: `INT64(0)`},
			},
		},

		// A temporal column with a row-dependent JSON bound and a numeric
		// participant compares numerically: the field-store and TIME
		// conversions apply only to bounds that are constant for one
		// execution, never to column bounds.
		{
			expression: `column0 BETWEEN column1 AND 99999999`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Date),
				field("column1", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`99999999`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `column0 BETWEEN column1 AND column2`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Date),
				field("column1", sqltypes.TypeJSON),
				field("column2", sqltypes.Int64),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`99999999`)), sqltypes.MakeTrusted(sqltypes.Int64, []byte(`99999999`))}, result: `INT64(0)`},
			},
		},
		{
			expression: `column0 BETWEEN column1 AND 99999999`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Time),
				field("column1", sqltypes.TypeJSON),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))}, result: `INT64(1)`},
			},
		},
		{
			expression: `column0 BETWEEN column1 AND column2`,
			fields: []*querypb.Field{
				field("column0", sqltypes.Time),
				field("column1", sqltypes.TypeJSON),
				field("column2", sqltypes.Int64),
			},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), sqltypes.MakeTrusted(sqltypes.Int64, []byte(`99999999`))}, result: `INT64(1)`},
			},
		},
		{
			// The maximum unsigned integer is not TIME-convertible: it must
			// not wrap into a negative TIME through int64 narrowing.
			expression: `column0 BETWEEN JSON_ARRAY() AND 18446744073709551615`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, result: `INT64(1)`},
			},
		},

		// An execution-constant bound of a TIME column resolves its TIME
		// convertibility from the per-execution value, like the literal it
		// was normalized from. The compiled plan resolves at runtime: the
		// three steps below share one VARCHAR specialization across a
		// convertible and an unconvertible value.
		{
			expression: `column0 BETWEEN JSON_ARRAY() AND :v`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.VarChar, `13:00:00`), result: `INT64(1)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.VarChar, `zz`), result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.VarChar, `13:00:00`), result: `INT64(1)`},
			},
		},
		{
			expression: `column0 NOT BETWEEN JSON_ARRAY() AND :v`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.VarChar, `13:00:00`), result: `INT64(0)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.VarChar, `zz`), result: `INT64(1)`},
			},
		},
		{
			// Arithmetic on the result must not reach later evaluations.
			expression: `(column0 BETWEEN JSON_ARRAY() AND :v) + 1`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.VarChar, `13:00:00`), result: `INT64(2)`},
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.VarChar, `13:00:00`), result: `INT64(2)`},
			},
		},
		{
			// A bind bound in the lower position alone also resolves the
			// plan per execution.
			expression: `column0 BETWEEN :v AND CAST('"14:00:00"' AS JSON)`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.VarChar, `13:00:00`), result: `INT64(0)`},
			},
		},
		{
			// A NULL bind bound keeps the NULL comparison result.
			expression: `column0 BETWEEN JSON_ARRAY() AND :v`,
			fields:     []*querypb.Field{field("column0", sqltypes.Time)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`))}, binds: bind(sqltypes.Null, ``), result: `NULL`},
			},
		},
		{
			// A JSON-typed execution-constant bound of a DATE column selects
			// the field-store conversion; normalization never produces a
			// JSON-typed bind, so only an explicit client bind reaches this
			// shape.
			expression: `column0 BETWEEN :v AND 99999999`,
			fields:     []*querypb.Field{field("column0", sqltypes.Date)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-07-01`))}, binds: bind(sqltypes.TypeJSON, `"2020-12-01"`), result: `INT64(0)`},
			},
		},

		// The reached comparison derives the composite's declared JSON
		// type — which is what makes the left side false rather than NULL —
		// while AND keeps the missing bind short-circuited and unresolved.
		{
			expression: `('a' BETWEEN COALESCE(column0, NULL) AND 'A') AND :unused`,
			fields:     []*querypb.Field{field("column0", sqltypes.TypeJSON)},
			steps: []step{
				{row: []sqltypes.Value{sqltypes.NULL}, result: `INT64(0)`},
			},
			compileErr: `query arguments missing for unused`,
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			for _, folding := range []bool{false, true} {
				cfg := &evalengine.Config{
					ResolveColumn:     evalengine.FieldResolver(tc.fields).Column,
					Collation:         collations.CollationUtf8mb4ID,
					Environment:       venv,
					NoConstantFolding: !folding,
				}
				translated, err := evalengine.Translate(expr, cfg)
				require.NoError(t, err)
				untyped, ok := translated.(*evalengine.UntypedExpr)
				require.True(t, ok, "expected an untyped translation")

				env := evalengine.EmptyExpressionEnv(venv)
				env.Fields = tc.fields
				for i, s := range tc.steps {
					env.Row = s.row
					env.BindVars = s.binds

					ast, err := env.EvaluateAST(untyped)
					require.NoError(t, err)
					assert.Equalf(t, s.result, ast.String(), "bad evaluation from eval engine (step %d, folding=%t)", i, folding)

					compiled, err := untyped.Compile(env)
					if tc.compileErr != "" {
						require.ErrorContains(t, err, tc.compileErr)
						continue
					}
					require.NoError(t, err)
					vm, err := env.EvaluateVM(compiled)
					require.NoError(t, err)
					assert.Equalf(t, s.result, vm.String(), "bad evaluation from compiler (step %d, folding=%t)", i, folding)
				}
			}
		})
	}
}

// TestComparisonDomainResolutionAllocations pins the evaluation cost of an IN
// or BETWEEN whose comparison domain resolves during evaluation: without a
// JSON operand, resolving it allocates nothing, even on a row in which a
// composite operand is NULL.
func TestComparisonDomainResolutionAllocations(t *testing.T) {
	testCases := []string{
		`column0 IN (1, 2, 3)`,
		`column0 IN (IF(column1, 1, NULL), 2, 3)`,
		`column0 BETWEEN IF(column1, 1, NULL) AND 3`,
	}

	venv := vtenv.NewTestEnv()
	row := []sqltypes.Value{sqltypes.NewInt64(666), sqltypes.NewInt64(0)}
	fields := evalengine.FieldResolver(makeFields(row))
	for _, expression := range testCases {
		t.Run(expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(expression)
			require.NoError(t, err)

			allocations := func(resolveType evalengine.TypeResolver) float64 {
				translated, err := evalengine.Translate(expr, &evalengine.Config{
					ResolveColumn: fields.Column,
					ResolveType:   resolveType,
					Collation:     collations.CollationUtf8mb4ID,
					Environment:   venv,
				})
				require.NoError(t, err)

				env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
				env.Row = row
				return testing.AllocsPerRun(100, func() {
					_, err := env.EvaluateAST(translated)
					require.NoError(t, err)
				})
			}

			// With typed columns the domain is resolved at translation.
			assert.Equal(t, allocations(fields.Type), allocations(nil))
		})
	}
}

// TestSimpleCaseBitColumn checks that a BIT column, which only the interpreter
// supports, compares with a JSON value as the number that it holds.
func TestSimpleCaseBitColumn(t *testing.T) {
	venv := vtenv.NewTestEnv()
	expr, err := venv.Parser().ParseExpr(`case column0 when column1 then 1 else 0 end`)
	require.NoError(t, err)

	row := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Bit, []byte("\xff\xff\xff\xff\xff\xff\xff\xff")), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`18446744073709551615`))}
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		ResolveColumn: evalengine.FieldResolver(makeFields(row)).Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	})
	require.NoError(t, err)

	env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
	env.Row = row
	res, err := env.EvaluateAST(translated)
	require.NoError(t, err)
	assert.Equal(t, `INT64(1)`, res.String())
}

// TestSimpleCaseDocumentAllocations pins the evaluation cost of a simple CASE
// that compares the JSON document of a COALESCE with a number: the document
// is not serialized, whatever its size.
func TestSimpleCaseDocumentAllocations(t *testing.T) {
	venv := vtenv.NewTestEnv()
	expr, err := venv.Parser().ParseExpr(`case COALESCE(column0, column1) when 1 then 1 else 0 end`)
	require.NoError(t, err)

	allocations := func(document string) float64 {
		row := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(document)), sqltypes.NULL}
		fields := evalengine.FieldResolver(makeFields(row))
		translated, err := evalengine.Translate(expr, &evalengine.Config{
			ResolveColumn: fields.Column,
			ResolveType:   fields.Type,
			Collation:     collations.CollationUtf8mb4ID,
			Environment:   venv,
		})
		require.NoError(t, err)

		env := evalengine.NewExpressionEnv(t.Context(), nil, evalengine.NewEmptyVCursor(venv, time.UTC))
		env.Row = row
		return testing.AllocsPerRun(100, func() {
			_, err := env.Evaluate(translated)
			require.NoError(t, err)
		})
	}

	assert.Equal(t, allocations(`["x"]`), allocations(`["`+strings.Repeat("x", 4096)+`"]`))
}

// TestComparisonDomainResolutionWithoutVCursor checks that an IN with a NULL
// composite operand still evaluates in a zero-value environment, which has
// nothing to derive the operand's declared type from.
func TestComparisonDomainResolutionWithoutVCursor(t *testing.T) {
	venv := vtenv.NewTestEnv()
	expr, err := venv.Parser().ParseExpr(`column0 IN (IF(column1, 1, NULL), 2, 3)`)
	require.NoError(t, err)

	row := []sqltypes.Value{sqltypes.NewInt64(666), sqltypes.NewInt64(0)}
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		ResolveColumn: evalengine.FieldResolver(makeFields(row)).Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	})
	require.NoError(t, err)

	var env evalengine.ExpressionEnv
	env.Row = row
	res, err := env.EvaluateAST(translated)
	require.NoError(t, err)
	assert.True(t, res.Value(collations.CollationUtf8mb4ID).IsNull())
}

// TestJSONComparisonDomainsConcurrency evaluates one translated comparison
// from many goroutines with alternating bind types: the JSON-typed bind
// selects the binary JSON/string domain, the VARCHAR bind the default
// case-insensitive one. With -race, this catches comparison plans or type
// specializations shared across evaluations.
func TestJSONComparisonDomainsConcurrency(t *testing.T) {
	venv := vtenv.NewTestEnv()
	expr, err := venv.Parser().ParseExpr(`'a' BETWEEN COALESCE(:w, NULL) AND 'z'`)
	require.NoError(t, err)
	translated, err := evalengine.Translate(expr, &evalengine.Config{
		Collation:   collations.CollationUtf8mb4ID,
		Environment: venv,
	})
	require.NoError(t, err)

	const goroutines, evaluations = 8, 50
	errs := make([]error, goroutines)
	observed := make([][]string, goroutines)

	var wg sync.WaitGroup
	for i := range goroutines {
		jsonBind := i%2 == 0
		observed[i] = make([]string, evaluations)
		wg.Go(func() {
			bindVar := sqltypes.ValueBindVariable(sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`B`)))
			if jsonBind {
				bindVar = sqltypes.ValueBindVariable(sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"B"`)))
			}
			env := evalengine.EmptyExpressionEnv(venv)
			env.BindVars = map[string]*querypb.BindVariable{"w": bindVar}
			for n := range evaluations {
				res, err := env.Evaluate(translated)
				if err != nil {
					errs[i] = err
					return
				}
				observed[i][n] = res.String()
			}
		})
	}
	wg.Wait()

	for i := range goroutines {
		require.NoErrorf(t, errs[i], "goroutine %d", i)
		result := `INT64(0)`
		if i%2 == 0 {
			result = `INT64(1)`
		}
		for _, got := range observed[i] {
			assert.Equal(t, result, got)
		}
	}
}

// TestJSONComparisonDomainsTupleBind checks that one translated tuple bind,
// re-executed with changing element declarations, selects the comparison
// domain from the expanded list's declared element types on every execution.
func TestJSONComparisonDomainsTupleBind(t *testing.T) {
	tupleBind := func(vals ...sqltypes.Value) map[string]*querypb.BindVariable {
		bv := &querypb.BindVariable{Type: querypb.Type_TUPLE}
		for _, v := range vals {
			bv.Values = append(bv.Values, sqltypes.ValueToProto(v))
		}
		return map[string]*querypb.BindVariable{"vals": bv}
	}

	type step struct {
		binds  map[string]*querypb.BindVariable
		result string
	}
	testCases := []struct {
		expression string
		steps      []step
	}{
		{
			expression: `0 IN ::vals`,
			steps: []step{
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`0`))), result: `INT64(1)`},
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`0`))), result: `INT64(0)`},
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`0`))), result: `INT64(1)`},
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`x`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`0`))), result: `INT64(1)`},
			},
		},
		{
			// A boolean left operand is a JSON boolean to a list that
			// declares a JSON element, and an integer to any other list.
			expression: `TRUE IN ::vals`,
			steps: []step{
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`x`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`true`))), result: `INT64(1)`},
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`x`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`))), result: `INT64(0)`},
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.Int64, []byte(`0`))), result: `INT64(1)`},
			},
		},
		{
			expression: `FALSE IN ::vals`,
			steps: []step{
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`x`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`false`))), result: `INT64(1)`},
			},
		},
		{
			// A left operand that declares a string is one to a list that
			// declares a JSON element.
			expression: `COALESCE(IF(NOW(), 1, 0), 'x') IN ::vals`,
			steps: []step{
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`1`))), result: `INT64(1)`},
			},
		},
		{
			// It declares no JSON where it returns a JSON argument.
			expression: `COALESCE(IF(NOW(), CAST('1' AS JSON), NULL), 0) IN ::vals`,
			steps: []step{
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.Int64, []byte(`1`)), sqltypes.MakeTrusted(sqltypes.Int64, []byte(`2`))), result: `INT64(1)`},
			},
		},
		{
			// A NULL element decides a list that declares a JSON element
			// and matches nothing, so the addition must not read the result
			// as an integer.
			expression: `(0 IN ::vals) + 1`,
			steps: []step{
				{binds: tupleBind(sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`0`)), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)), sqltypes.NULL), result: `NULL`},
			},
		},
		{
			// Neither is a NULL left operand a boolean to convert, nor a
			// NULL element a JSON one.
			expression: `(0 IN ::vals) IN ::vals`,
			steps: []step{
				{binds: tupleBind(sqltypes.NULL, sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))), result: `NULL`},
			},
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			require.NoError(t, err)

			env := evalengine.EmptyExpressionEnv(venv)
			for i, s := range tc.steps {
				env.BindVars = s.binds

				ast, err := env.EvaluateAST(translated)
				require.NoError(t, err)
				assert.Equalf(t, s.result, ast.String(), "bad evaluation from eval engine (step %d)", i)

				res, err := env.Evaluate(translated)
				require.NoError(t, err)
				assert.Equalf(t, s.result, res.String(), "bad evaluation from compiler (step %d)", i)
			}
		})
	}
}

// TestBetweenEnumSetMembers checks that BETWEEN without a JSON operand
// compares ENUM and SET columns with known members as strings, like MySQL,
// unless a numeric operand makes it compare them by ordinal or bitmask.
func TestBetweenEnumSetMembers(t *testing.T) {
	testCases := []struct {
		expression string
		typ        sqltypes.Type
		result     string
	}{
		{expression: `column0 BETWEEN column1 AND column2`, typ: sqltypes.Enum, result: `INT64(0)`},
		{expression: `column0 NOT BETWEEN column1 AND column2`, typ: sqltypes.Enum, result: `INT64(1)`},
		{expression: `column0 BETWEEN column1 AND 'b'`, typ: sqltypes.Enum, result: `INT64(0)`},
		{expression: `column0 BETWEEN column1 AND 3`, typ: sqltypes.Enum, result: `INT64(1)`},
		{expression: `column0 BETWEEN column1 AND column2`, typ: sqltypes.Set, result: `INT64(0)`},
		{expression: `column0 NOT BETWEEN column1 AND column2`, typ: sqltypes.Set, result: `INT64(1)`},
		{expression: `column0 BETWEEN column1 AND 'b'`, typ: sqltypes.Set, result: `INT64(0)`},
		{expression: `column0 BETWEEN column1 AND 3`, typ: sqltypes.Set, result: `INT64(1)`},
	}

	venv := vtenv.NewTestEnv()
	members := evalengine.EnumSetValues{`'z'`, `'a'`, `'b'`}
	for _, tc := range testCases {
		t.Run(fmt.Sprintf("%s/%s", tc.typ, tc.expression), func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			values := []sqltypes.Value{
				sqltypes.MakeTrusted(tc.typ, []byte(`a`)),
				sqltypes.MakeTrusted(tc.typ, []byte(`z`)),
				sqltypes.MakeTrusted(tc.typ, []byte(`b`)),
			}
			fields := evalengine.FieldResolver(makeFields(values))
			translated, err := evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn: fields.Column,
				ResolveType: func(expr sqlparser.Expr) (evalengine.Type, bool) {
					typ, ok := fields.Type(expr)
					if !ok {
						return typ, false
					}
					return evalengine.NewTypeEx(typ.Type(), typ.Collation(), true, 0, 0, &members), true
				},
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)

			env := evalengine.EmptyExpressionEnv(venv)
			env.Row = values

			expected, err := env.EvaluateAST(translated)
			require.NoError(t, err)
			assert.Equalf(t, tc.result, expected.String(), "bad evaluation from eval engine")

			res, err := env.Evaluate(translated)
			require.NoError(t, err)
			assert.Equalf(t, tc.result, res.String(), "bad evaluation from compiler")
		})
	}
}

// TestBetweenIllegalCollationMix checks that a string BETWEEN aggregates one
// comparison collation across all three operands, like MySQL, so an illegal
// mix fails at translation whatever the row holds.
func TestBetweenIllegalCollationMix(t *testing.T) {
	expressions := []string{
		`column0 COLLATE utf8mb4_bin BETWEEN 'b' AND 'a' COLLATE utf8mb4_general_ci`,
		`column0 COLLATE utf8mb4_bin NOT BETWEEN 'b' AND 'a' COLLATE utf8mb4_general_ci`,
		`column0 BETWEEN 'a' COLLATE utf8mb4_bin AND 'z' COLLATE utf8mb4_general_ci`,
	}

	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver(makeFields([]sqltypes.Value{sqltypes.NewVarChar("a")}))
	for _, expression := range expressions {
		t.Run(expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(expression)
			require.NoError(t, err)

			_, err = evalengine.Translate(expr, &evalengine.Config{
				ResolveColumn: fields.Column,
				ResolveType:   fields.Type,
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
			})
			require.ErrorContains(t, err, "Illegal mix of collations")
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

// TestInvalidIntroducedLiteral checks that a hex or bit literal whose bytes are
// not well-formed in the character set of its introducer fails with MySQL's
// ER_INVALID_CHARACTER_STRING, both when the literal is folded during
// translation and when it arrives as a bind variable and is evaluated by the
// interpreter and by the compiler.
func TestInvalidIntroducedLiteral(t *testing.T) {
	testCases := []struct {
		expression string
		err        string
	}{
		{
			expression: `CAST(_utf16 X'D800' AS DECIMAL(20,6))`,
			err:        "Invalid utf16 character string: 'D800'",
		},
		{
			expression: `CAST(_utf8mb4 X'C2' AS DECIMAL(20,6))`,
			err:        "Invalid utf8mb4 character string: 'C2'",
		},
		{
			// The error shows at most three bytes.
			expression: `CAST(_utf32 X'00110000' AS DECIMAL(20,6))`,
			err:        "Invalid utf32 character string: '001100'",
		},
		{
			expression: `CONVERT(_utf16 X'D800' USING latin1)`,
			err:        "Invalid utf16 character string: 'D800'",
		},
		{
			// The error starts at the first character that is not well-formed.
			expression: `_utf8mb4 X'41424344454647C2'`,
			err:        "Invalid utf8mb4 character string: 'C2'",
		},
		{
			expression: `_utf8mb4 0xC2`,
			err:        "Invalid utf8mb4 character string: 'C2'",
		},
		{
			expression: `_utf8mb4 b'11000010'`,
			err:        "Invalid utf8mb4 character string: 'C2'",
		},
		{
			expression: `_utf8mb3 X'F09F9880'`,
			err:        "Invalid utf8mb3 character string: 'F09F98'",
		},
		{
			expression: `_sjis X'81'`,
			err:        "Invalid sjis character string: '81'",
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			_, err = evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			requireInvalidCharacterString(t, err, tc.err)
		})
	}

	bindVarCases := []struct {
		expression string
		bindVar    *querypb.BindVariable
		err        string
	}{
		{
			expression: `_utf16 :vtg1`,
			bindVar:    sqltypes.HexValBindVariable([]byte("X'D800'")),
			err:        "Invalid utf16 character string: 'D800'",
		},
		{
			expression: `_utf8mb4 :vtg1`,
			bindVar:    sqltypes.HexNumBindVariable([]byte("0xC2")),
			err:        "Invalid utf8mb4 character string: 'C2'",
		},
	}

	for _, tc := range bindVarCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			expr.(*sqlparser.IntroducerExpr).Expr.(*sqlparser.Argument).Type = tc.bindVar.Type

			converted, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			require.NoError(t, err)

			env := evalengine.EmptyExpressionEnv(venv)
			env.BindVars = map[string]*querypb.BindVariable{"vtg1": tc.bindVar}

			_, err = env.EvaluateAST(converted)
			requireInvalidCharacterString(t, err, tc.err)

			_, err = env.EvaluateVM(converted.(*evalengine.CompiledExpr))
			requireInvalidCharacterString(t, err, tc.err)
		})
	}
}

// TestValidIntroducedLiteral checks literals that MySQL accepts, although a
// decoder could reject their bytes.
func TestValidIntroducedLiteral(t *testing.T) {
	testCases := []struct {
		expression string
		result     string
	}{
		{
			// MySQL does not check the bytes of a quoted string.
			expression: `HEX(_utf32 'abcd')`,
			result:     `VARCHAR("61626364")`,
		},
		{
			// MySQL accepts a lone surrogate in ucs2.
			expression: `HEX(_ucs2 X'D800')`,
			result:     `VARCHAR("D800")`,
		},
		{
			// MySQL accepts every byte in a single-byte character set.
			expression: `HEX(_ascii X'80')`,
			result:     `VARCHAR("80")`,
		},
		{
			// MySQL checks only the byte ranges in sjis, so an unmapped
			// double-byte character is accepted.
			expression: `HEX(_sjis X'8540')`,
			result:     `VARCHAR("8540")`,
		},
		{
			// MySQL checks only the byte ranges in ujis, so an unmapped
			// double-byte character is accepted.
			expression: `HEX(_ujis X'A9A1')`,
			result:     `VARCHAR("A9A1")`,
		},
		{
			// MySQL checks only the byte ranges in gb2312, so an unmapped
			// double-byte character is accepted.
			expression: `HEX(_gb2312 X'AAA1')`,
			result:     `VARCHAR("AAA1")`,
		},
		{
			// MySQL accepts a string that ends in the middle of a character in
			// eucjpms.
			expression: `HEX(_eucjpms X'8E')`,
			result:     `VARCHAR("8E")`,
		},
		{
			// The literal is padded to a whole character first.
			expression: `HEX(_utf16 X'D8')`,
			result:     `VARCHAR("00D8")`,
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			converted, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)

			env := evalengine.EmptyExpressionEnv(venv)
			res, err := env.EvaluateAST(converted)
			require.NoError(t, err)
			assert.Equal(t, tc.result, res.String())

			res, err = env.EvaluateVM(converted.(*evalengine.CompiledExpr))
			require.NoError(t, err)
			assert.Equal(t, tc.result, res.String())
		})
	}
}

// TestIntroducedLiteralByteRanges pins the byte ranges that introducer.go
// ports from MySQL for the multi-byte East Asian character sets. Each range is
// checked on both sides of its edges, so a range that is widened or narrowed by
// one byte fails this test without a MySQL server.
func TestIntroducedLiteralByteRanges(t *testing.T) {
	testCases := []struct {
		charset string
		hex     string
		valid   bool
	}{
		// sjis and cp932: a single byte is [00-7F] or [A1-DF]; a double-byte
		// character is [81-9F E0-FC][40-7E 80-FC].
		{"sjis", "7F", true},
		{"sjis", "80", false},
		{"sjis", "A0", false},
		{"sjis", "A1", true},
		{"sjis", "DF", true},
		{"sjis", "E0", false},
		{"sjis", "8040", false},
		{"sjis", "8140", true},
		{"sjis", "9F40", true},
		{"sjis", "A040", false},
		{"sjis", "E040", true},
		{"sjis", "FC40", true},
		{"sjis", "FD40", false},
		{"sjis", "813F", false},
		{"sjis", "817E", true},
		{"sjis", "817F", false},
		{"sjis", "8180", true},
		{"sjis", "81FC", true},
		{"sjis", "81FD", false},
		{"cp932", "80", false},
		{"cp932", "8140", true},
		{"cp932", "817F", false},
		{"cp932", "FCFC", true},

		// euckr: a single byte is [00-7F]; a double-byte character is
		// [81-FE][41-5A 61-7A 81-FE].
		{"euckr", "7F", true},
		{"euckr", "80", false},
		{"euckr", "8041", false},
		{"euckr", "8141", true},
		{"euckr", "FE41", true},
		{"euckr", "FF41", false},
		{"euckr", "8140", false},
		{"euckr", "815A", true},
		{"euckr", "815B", false},
		{"euckr", "8160", false},
		{"euckr", "8161", true},
		{"euckr", "817A", true},
		{"euckr", "817B", false},
		{"euckr", "8180", false},
		{"euckr", "8181", true},
		{"euckr", "81FE", true},
		{"euckr", "81FF", false},

		// gb2312: a single byte is [00-7F]; a double-byte character is
		// [A1-F7][A1-FE].
		{"gb2312", "7F", true},
		{"gb2312", "80", false},
		{"gb2312", "A0A1", false},
		{"gb2312", "A1A1", true},
		{"gb2312", "F7A1", true},
		{"gb2312", "F8A1", false},
		{"gb2312", "A1A0", false},
		{"gb2312", "A1FE", true},
		{"gb2312", "A1FF", false},
		{"gb2312", "AAA1", true},

		// ujis and eucjpms: a single byte is [00-7F]; a multi-byte character
		// is [8E][A0-DF], [8F][A1-FE][A1-FE] or [A1-FE][A1-FE].
		{"ujis", "7F", true},
		{"ujis", "80", false},
		{"ujis", "8D", false},
		{"ujis", "8E9F", false},
		{"ujis", "8EA0", true},
		{"ujis", "8EDF", true},
		{"ujis", "8EE0", false},
		{"ujis", "8FA0A1", false},
		{"ujis", "8FA1A0", false},
		{"ujis", "8FA1A1", true},
		{"ujis", "8FFEFE", true},
		{"ujis", "8FA1FF", false},
		{"ujis", "A0A1", false},
		{"ujis", "A1A0", false},
		{"ujis", "A1A1", true},
		{"ujis", "A9A1", true},
		{"ujis", "FEFE", true},
		{"ujis", "A1FF", false},
		{"eucjpms", "8EE0", false},
		{"eucjpms", "8FA1A0", false},
		{"eucjpms", "A1A1", true},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		expression := fmt.Sprintf("HEX(_%s X'%s')", tc.charset, tc.hex)
		t.Run(expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(expression)
			require.NoError(t, err)

			converted, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			if !tc.valid {
				requireInvalidCharacterString(t, err, fmt.Sprintf("Invalid %s character string: '%s'", tc.charset, tc.hex))
				return
			}
			require.NoError(t, err)

			env := evalengine.EmptyExpressionEnv(venv)
			res, err := env.Evaluate(converted)
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprintf("VARCHAR(%q)", tc.hex), res.String())
		})
	}
}

func requireInvalidCharacterString(t *testing.T, err error, message string) {
	t.Helper()
	require.EqualError(t, err, message)
	var sqlErr *sqlerror.SQLError
	require.ErrorAs(t, sqlerror.NewSQLErrorFromError(err), &sqlErr)
	assert.Equal(t, sqlerror.ERInvalidCharacterString, sqlErr.Number())
	assert.Equal(t, sqlerror.SSUnknownSQLState, sqlErr.SQLState())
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

// TestCompilerArenaBoolean checks that the boolean a compiled IN leaves in
// the arena does not make a boolean of the integer that takes its place in
// the next evaluation.
func TestCompilerArenaBoolean(t *testing.T) {
	values := []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`))}

	venv := vtenv.NewTestEnv()
	fields := evalengine.FieldResolver(makeFields(values))
	cfg := &evalengine.Config{
		ResolveColumn: fields.Column,
		ResolveType:   fields.Type,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	}

	env := evalengine.EmptyExpressionEnv(venv)
	env.Row = values

	for _, tc := range []struct {
		expression string
		result     string
	}{
		{`column0 in (1, column0)`, `INT64(1)`},
		{`(column1, column1, column1, column1) = (column0, column0, column0, column0)`, `INT64(1)`},
	} {
		expr, err := venv.Parser().ParseExpr(tc.expression)
		require.NoError(t, err)

		converted, err := evalengine.Translate(expr, cfg)
		require.NoError(t, err)

		res, err := env.Evaluate(converted)
		require.NoError(t, err)
		require.Equal(t, tc.result, res.String())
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

// TestCompiledRegexpMatchTypeDoesNotCarryOver checks that the match type of
// one evaluation of a compiled regexp with a non-constant pattern does not
// leak into the next evaluation of the same program.
func TestCompiledRegexpMatchTypeDoesNotCarryOver(t *testing.T) {
	venv := vtenv.NewTestEnv()
	for _, q := range []string{
		`REGEXP_LIKE(:s, :p, :m)`,
		`REGEXP_INSTR(:s, :p, 1, 1, 0, :m)`,
		`REGEXP_SUBSTR(:s, :p, 1, 1, :m)`,
		`REGEXP_REPLACE(:s, :p, 'x', 1, 0, :m)`,
	} {
		t.Run(q, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(q)
			require.NoError(t, err)
			translated, err := evalengine.Translate(expr, &evalengine.Config{Collation: collations.CollationUtf8mb4ID, Environment: venv, NoConstantFolding: true})
			require.NoError(t, err)
			untyped := translated.(*evalengine.UntypedExpr)
			bv := func(m string) map[string]*querypb.BindVariable {
				return map[string]*querypb.BindVariable{"s": sqltypes.StringBindVariable("ABC"), "p": sqltypes.StringBindVariable("abc"), "m": sqltypes.StringBindVariable(m)}
			}
			env1 := evalengine.NewExpressionEnv(t.Context(), bv("c"), evalengine.NewEmptyVCursor(venv, nil))
			program, err := untyped.Compile(env1)
			require.NoError(t, err)
			_, err = env1.EvaluateVM(program)
			require.NoError(t, err)

			env2 := evalengine.NewExpressionEnv(t.Context(), bv(""), evalengine.NewEmptyVCursor(venv, nil))
			want, err := env2.EvaluateAST(untyped)
			require.NoError(t, err)
			got, err := env2.EvaluateVM(program)
			require.NoError(t, err)
			require.Equal(t, want.String(), got.String(), "compiled program reused after m='c'")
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
		{expression: `CASE :v WHEN CAST(0 AS JSON) THEN 1 ELSE 0 END`, bind: math.Inf(1), err: "DOUBLE value is out of range"},
		{expression: `CASE CAST(0 AS JSON) WHEN :v THEN 1 ELSE 0 END`, bind: math.NaN(), err: "DOUBLE value is out of range"},
		{expression: `CASE COALESCE(:v, 'a') WHEN JSON_ARRAY() THEN 1 ELSE 0 END`, bind: math.Inf(1), err: "DOUBLE value is out of range"},
		{expression: `CASE CAST(0 AS JSON) WHEN COALESCE(CAST(NULL AS CHAR), :v) THEN 1 ELSE 0 END`, bind: math.NaN(), err: "DOUBLE value is out of range"},
		{expression: `COALESCE(CAST(NULL AS CHAR), :v) IN (CAST(0 AS JSON), 1)`, bind: math.Inf(1), err: "DOUBLE value is out of range"},
		{expression: `CASE COALESCE(CAST(:v AS JSON), 1) WHEN 1 THEN 1 ELSE 0 END`, bind: math.NaN(), err: "DOUBLE value is out of range"},
		{expression: `CASE CAST('"inf"' AS JSON) WHEN :v THEN 1 ELSE 0 END`, bind: 1, result: `INT64(0)`},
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
