/*
Copyright 2020 The Vitess Authors.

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

package engine

import (
	"fmt"
	"testing"

	"vitess.io/vitess/go/vt/vtgate/evalengine"

	"vitess.io/vitess/go/mysql/collations"

	"vitess.io/vitess/go/test/utils"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
)

func TestDistinct(t *testing.T) {
	type testCase struct {
		testName       string
		inputs         *sqltypes.Result
		collations     []collations.ID
		expectedResult *sqltypes.Result
		expectedError  string
	}

	testCases := []*testCase{{
		testName:       "empty",
		inputs:         r("id1|col11|col12", "int64|varbinary|varbinary"),
		expectedResult: r("id1|col11|col12", "int64|varbinary|varbinary"),
	}, {
		testName:       "int64 numbers",
		inputs:         r("myid", "int64", "0", "1", "1", "null", "null"),
		expectedResult: r("myid", "int64", "0", "1", "null"),
	}, {
		testName:       "int64 numbers, two columns",
		inputs:         r("a|b", "int64|int64", "0|0", "1|1", "1|1", "null|null", "null|null", "1|2"),
		expectedResult: r("a|b", "int64|int64", "0|0", "1|1", "null|null", "1|2"),
	}, {
		testName:       "int64 numbers, two columns",
		inputs:         r("a|b", "int64|int64", "3|3", "3|3", "3|4", "5|1", "5|1"),
		expectedResult: r("a|b", "int64|int64", "3|3", "3|4", "5|1"),
	}, {
		testName:       "float64 columns designed to produce the same hashcode but not be equal",
		inputs:         r("a|b", "float64|float64", "0.1|0.2", "0.1|0.3", "0.1|0.4", "0.1|0.5"),
		expectedResult: r("a|b", "float64|float64", "0.1|0.2", "0.1|0.3", "0.1|0.4", "0.1|0.5"),
	}, {
		testName:      "varchar columns without collations",
		inputs:        r("myid", "varchar", "monkey", "horse"),
		expectedError: "text type with an unknown/unsupported collation cannot be hashed",
	}, {
		testName:       "varchar columns with collations",
		collations:     []collations.ID{collations.CollationUtf8mb4ID},
		inputs:         r("myid", "varchar", "monkey", "horse", "Horse", "Monkey", "horses", "MONKEY"),
		expectedResult: r("myid", "varchar", "monkey", "horse", "horses"),
	}, {
		testName:       "mixed columns",
		collations:     []collations.ID{collations.CollationUtf8mb4ID, collations.Unknown},
		inputs:         r("myid|id", "varchar|int64", "monkey|1", "horse|1", "Horse|1", "Monkey|1", "horses|1", "MONKEY|2"),
		expectedResult: r("myid|id", "varchar|int64", "monkey|1", "horse|1", "horses|1", "MONKEY|2"),
	}, {
		testName:       "json arrays and objects that share a shape but not a value",
		collations:     []collations.ID{collations.CollationBinaryID},
		inputs:         r("myid", "json", `[1]`, `[2]`, `[1]`, `{"a":1}`, `{"b":2}`, `{"a":1}`, `[1,2]`),
		expectedResult: r("myid", "json", `[1]`, `[2]`, `{"a":1}`, `{"b":2}`, `[1,2]`),
	}}

	for _, tc := range testCases {
		var checkCols []CheckCol
		if len(tc.inputs.Rows) > 0 {
			for i := range tc.inputs.Rows[0] {
				collID := collations.Unknown
				if tc.collations != nil {
					collID = tc.collations[i]
				}
				if sqltypes.IsNumber(tc.inputs.Fields[i].Type) {
					collID = collations.CollationBinaryID
				}
				checkCols = append(checkCols, CheckCol{
					Col:          i,
					Type:         evalengine.NewTypeEx(tc.inputs.Fields[i].Type, collID, false, 0, 0, nil),
					CollationEnv: collations.MySQL8(),
				})
			}
		}
		t.Run(tc.testName+"-Execute", func(t *testing.T) {
			distinct := &Distinct{
				Source:    &fakePrimitive{results: []*sqltypes.Result{tc.inputs}},
				CheckCols: checkCols,
			}

			qr, err := distinct.TryExecute(t.Context(), &noopVCursor{}, nil, true)
			if tc.expectedError == "" {
				require.NoError(t, err)
				got := fmt.Sprintf("%v", qr.Rows)
				expected := fmt.Sprintf("%v", tc.expectedResult.Rows)
				utils.MustMatch(t, expected, got, "result not what correct")
			} else {
				require.EqualError(t, err, tc.expectedError)
			}
		})
		t.Run(tc.testName+"-StreamExecute", func(t *testing.T) {
			distinct := &Distinct{
				Source:    &fakePrimitive{results: []*sqltypes.Result{tc.inputs}},
				CheckCols: checkCols,
			}

			result, err := wrapStreamExecute(distinct, &noopVCursor{}, nil, true)

			if tc.expectedError == "" {
				require.NoError(t, err)
				got := fmt.Sprintf("%v", result.Rows)
				expected := fmt.Sprintf("%v", tc.expectedResult.Rows)
				utils.MustMatch(t, expected, got, "result not what correct")
			} else {
				require.EqualError(t, err, tc.expectedError)
			}
		})
	}
}

func TestDistinctStreamAsync(t *testing.T) {
	distinct := &Distinct{
		Source: &fakePrimitive{
			results: sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("myid|id|num|name", "varchar|int64|int64|varchar"),
				"a|1|1|a",
				"a|1|1|a",
				"a|1|1|a",
				"a|1|1|a",
				"---",
				"c|1|1|a",
				"a|1|1|a",
				"z|1|1|a",
				"a|1|1|t",
				"a|1|1|a",
				"a|1|1|a",
				"a|1|1|a",
				"---",
				"c|1|1|a",
				"a|1|1|a",
				"---",
				"c|1|1|a",
				"a|1|1|a",
				"a|1|1|a",
				"c|1|1|a",
				"a|1|1|a",
				"a|1|1|a",
				"---",
				"c|1|1|a",
				"a|1|1|a",
			),
			async: true,
		},
		CheckCols: []CheckCol{
			{Col: 0, Type: evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID)},
			{Col: 1, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)},
			{Col: 2, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)},
			{Col: 3, Type: evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID)},
		},
	}

	qr := &sqltypes.Result{}
	err := distinct.TryStreamExecute(t.Context(), &noopVCursor{}, nil, true, func(result *sqltypes.Result) error {
		qr.Rows = append(qr.Rows, result.Rows...)
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, sqltypes.RowsEqualsStr(`
[[VARCHAR("c") INT64(1) INT64(1) VARCHAR("a")] 
[VARCHAR("a") INT64(1) INT64(1) VARCHAR("a")] 
[VARCHAR("z") INT64(1) INT64(1) VARCHAR("a")] 
[VARCHAR("a") INT64(1) INT64(1) VARCHAR("t")]]`, qr.Rows))
}

func TestWeightStringFallBack(t *testing.T) {
	offsetOne := 1
	checkCols := []CheckCol{{
		Col:   0,
		WsCol: &offsetOne,
		Type:  evalengine.NewUnknownType(),
	}}
	input := r("myid|weightstring(myid)",
		"varchar|varbinary",
		"monkey|monkey",
		"horse|horse",
		"Horse|horse")

	distinct := &Distinct{
		Source:    &fakePrimitive{results: []*sqltypes.Result{input}},
		CheckCols: checkCols,
		Truncate:  1,
	}

	qr, err := distinct.TryExecute(t.Context(), &noopVCursor{}, nil, true)
	require.NoError(t, err)

	got := fmt.Sprintf("%v", qr.Rows)
	expected := fmt.Sprintf("%v", r("myid", "varchar", "monkey", "horse").Rows)
	utils.MustMatch(t, expected, got)

	// the primitive must not change just because one run needed weight strings
	utils.MustMatch(t, []CheckCol{{
		Col:   0,
		WsCol: &offsetOne,
		Type:  evalengine.NewUnknownType(),
	}}, distinct.CheckCols, "checkCols should not be updated")
}

func TestDistinctUnknownType(t *testing.T) {
	// as floats the three numbers are the same, as integers the last one is the first
	input := &sqltypes.Result{
		Fields: sqltypes.MakeTestFields("myid", "int64"),
		Rows: []sqltypes.Row{
			{sqltypes.NULL},
			{sqltypes.NewInt64(9007199254740992)},
			{sqltypes.NewInt64(9007199254740993)},
			{sqltypes.NewFloat64(9007199254740992)},
		},
	}

	distinct := &Distinct{
		Source:    &fakePrimitive{results: []*sqltypes.Result{input}},
		CheckCols: []CheckCol{{Col: 0, Type: evalengine.NewUnknownType()}},
	}

	qr, err := distinct.TryExecute(t.Context(), &noopVCursor{}, nil, true)
	require.NoError(t, err)

	got := fmt.Sprintf("%v", qr.Rows)
	expected := fmt.Sprintf("%v", r("myid", "int64", "null", "9007199254740992", "9007199254740993").Rows)
	utils.MustMatch(t, expected, got)
}

func TestDistinctUnknownTypeOfMixedValues(t *testing.T) {
	offsetOne := 1
	text := func(s string) sqltypes.Value { return sqltypes.NewVarChar(s) }
	weight := func(s string) sqltypes.Value { return sqltypes.NewVarBinary(s) }

	tests := []struct {
		name     string
		rows     []sqltypes.Row
		expected []sqltypes.Row
	}{{
		name:     "an integer followed by a decimal",
		rows:     []sqltypes.Row{{sqltypes.NewInt64(1)}, {sqltypes.NewDecimal("1.4")}, {sqltypes.NewDecimal("1.0")}},
		expected: []sqltypes.Row{{sqltypes.NewInt64(1)}, {sqltypes.NewDecimal("1.4")}},
	}, {
		name:     "an integer followed by a float",
		rows:     []sqltypes.Row{{sqltypes.NewInt64(1)}, {sqltypes.NewFloat64(1.5)}, {sqltypes.NewFloat64(1)}},
		expected: []sqltypes.Row{{sqltypes.NewInt64(1)}, {sqltypes.NewFloat64(1.5)}},
	}, {
		name:     "a date followed by a datetime",
		rows:     []sqltypes.Row{{sqltypes.NewDate("2024-01-02")}, {sqltypes.NewDatetime("2024-01-02 03:04:05")}, {sqltypes.NewDatetime("2024-01-02 00:00:00")}},
		expected: []sqltypes.Row{{sqltypes.NewDate("2024-01-02")}, {sqltypes.NewDatetime("2024-01-02 03:04:05")}},
	}, {
		name:     "a bit",
		rows:     []sqltypes.Row{{sqltypes.MakeTrusted(sqltypes.Bit, []byte{1})}, {sqltypes.MakeTrusted(sqltypes.Bit, []byte{0})}, {sqltypes.MakeTrusted(sqltypes.Bit, []byte{1})}},
		expected: []sqltypes.Row{{sqltypes.MakeTrusted(sqltypes.Bit, []byte{1})}, {sqltypes.MakeTrusted(sqltypes.Bit, []byte{0})}},
	}, {
		name:     "a geometry",
		rows:     []sqltypes.Row{{sqltypes.MakeTrusted(sqltypes.Geometry, []byte{1})}, {sqltypes.MakeTrusted(sqltypes.Geometry, []byte{2})}, {sqltypes.MakeTrusted(sqltypes.Geometry, []byte{1})}},
		expected: []sqltypes.Row{{sqltypes.MakeTrusted(sqltypes.Geometry, []byte{1})}, {sqltypes.MakeTrusted(sqltypes.Geometry, []byte{2})}},
	}, {
		name:     "a vector",
		rows:     []sqltypes.Row{{sqltypes.MakeTrusted(sqltypes.Vector, []byte{1, 2, 3, 4})}, {sqltypes.MakeTrusted(sqltypes.Vector, []byte{1, 2, 3, 5})}, {sqltypes.MakeTrusted(sqltypes.Vector, []byte{1, 2, 3, 4})}},
		expected: []sqltypes.Row{{sqltypes.MakeTrusted(sqltypes.Vector, []byte{1, 2, 3, 4})}, {sqltypes.MakeTrusted(sqltypes.Vector, []byte{1, 2, 3, 5})}},
	}, {
		name:     "decimals that a UNION made text of, without a weight string",
		rows:     []sqltypes.Row{{text("1.4"), sqltypes.NULL}, {text("2.0"), sqltypes.NULL}, {text("a"), weight("\x00A")}, {text("1.4"), weight("\x001\x00.\x004")}, {text("A"), weight("\x00A")}},
		expected: []sqltypes.Row{{text("1.4")}, {text("2.0")}, {text("a")}},
	}, {
		name:     "dates and times that a UNION made text of, with the weight string of the date or time",
		rows:     []sqltypes.Row{{text("2024-01-02"), weight("\x99\xb2\x44\x00\x00\x00\x00\x00")}, {text("2024-01-02"), weight("2024-01-02")}, {text("2024-01-02 03:04:05"), weight("\x99\xb2\x44\x31\x05\x00\x00\x00")}, {text("2024-01-02 03:04:05"), weight("2024-01-02 03:04:05")}, {text("01:02:03"), weight("\x80\x00\x00\x10\x83\x00\x00\x00")}, {text("01:02:03"), weight("01:02:03")}},
		expected: []sqltypes.Row{{text("2024-01-02")}, {text("2024-01-02 03:04:05")}, {text("01:02:03")}},
	}, {
		name:     "a number and a text whose weight string has the bytes of the number",
		rows:     []sqltypes.Row{{text("11"), weight("\x001\x001")}, {text("ㄱ"), weight("11")}, {text("11"), weight("\x001\x001")}},
		expected: []sqltypes.Row{{text("11")}, {text("ㄱ")}},
	}, {
		name:     "text that starts as a number",
		rows:     []sqltypes.Row{{text("1a"), weight("1A")}, {text("1A"), weight("1A")}},
		expected: []sqltypes.Row{{text("1a")}},
	}, {
		name:     "JSON that a UNION made text of, without a weight string",
		rows:     []sqltypes.Row{{text(`{"a": 1}`), sqltypes.NULL}, {text(`{"a": 2}`), sqltypes.NULL}, {text(`{"a": 1}`), sqltypes.NULL}},
		expected: []sqltypes.Row{{text(`{"a": 1}`)}, {text(`{"a": 2}`)}},
	}, {
		name:     "integers that a UNION made text of, with the weight string of the integer",
		rows:     []sqltypes.Row{{text("1"), weight("\x80\x00\x00\x00\x00\x00\x00\x01")}, {text("-5"), weight("\x7f\xff\xff\xff\xff\xff\xff\xfb")}, {text("1"), weight("1")}, {text("01"), weight("01")}},
		expected: []sqltypes.Row{{text("1")}, {text("-5")}, {text("01")}},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkCol := CheckCol{Col: 0, Type: evalengine.NewUnknownType()}
			if len(tt.rows[0]) == 2 {
				checkCol.WsCol = &offsetOne
			}
			distinct := &Distinct{
				Source:    &fakePrimitive{results: []*sqltypes.Result{{Rows: tt.rows}}},
				CheckCols: []CheckCol{checkCol},
				Truncate:  1,
			}

			qr, err := distinct.TryExecute(t.Context(), &noopVCursor{}, nil, false)
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("%v", tt.expected), fmt.Sprintf("%v", qr.Rows))
		})
	}
}
