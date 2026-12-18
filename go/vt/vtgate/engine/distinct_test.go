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

	"vitess.io/vitess/go/vt/sqlparser"
	. "vitess.io/vitess/go/vt/vtgate/engine/opcode"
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
		Type:  evalengine.NewType(sqltypes.VarBinary, collations.CollationBinaryID),
	}}
	input := r("myid|weightstring(myid)",
		"varchar|varbinary",
		"monkey|monkey",
		"horse|horse",
		"horse|horse")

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
		Type:  evalengine.NewType(sqltypes.VarBinary, collations.CollationBinaryID),
	}}, distinct.CheckCols, "checkCols should not be updated")
}

// TestDistinctOnlyFallsBackOnUnsupportedCollation checks that a hash error that the weight
// string can't explain is returned, instead of switching columns to the weight string midway.
func TestDistinctOnlyFallsBackOnUnsupportedCollation(t *testing.T) {
	input := r("n|ws", "varchar|varbinary", "1|1", "1.5|1.5")

	distinct := &Distinct{
		Source:    &fakePrimitive{results: []*sqltypes.Result{input}},
		CheckCols: []CheckCol{{Col: 0, WsCol: new(1), Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)}},
		Truncate:  1,
	}

	_, err := distinct.TryExecute(t.Context(), &noopVCursor{}, nil, true)
	require.ErrorIs(t, err, evalengine.ErrHashCoercionIsNotExact)
}

// TestDistinctUnknownType checks that the values of a column that vtgate can't type are each compared
// by what they are: numbers as numbers, also next to text, and text by its weight string, or by its
// bytes if that is NULL, as it is in MySQL for a DECIMAL that a UNION with text returns as text.
func TestDistinctUnknownType(t *testing.T) {
	str := func(value, ws string) sqltypes.Row {
		return sqltypes.Row{sqltypes.NewVarChar(value), sqltypes.NewVarBinary(ws)}
	}
	num := func(value int64, ws string) sqltypes.Row {
		return sqltypes.Row{sqltypes.NewInt64(value), sqltypes.NewVarBinary(ws)}
	}
	null := func(value string) sqltypes.Row {
		return sqltypes.Row{sqltypes.NewVarChar(value), sqltypes.NULL}
	}
	distinct := &Distinct{
		Source: &fakePrimitive{results: []*sqltypes.Result{{Rows: []sqltypes.Row{
			num(5, "W5"), str("abc", "WABC"), num(5, "W5"), str("ABC", "WABC"), str("xyz", "WXYZ"),
			null("4.50"), null("5.50"), null("4.50"),
		}}}},
		CheckCols: []CheckCol{{Col: 0, WsCol: new(1), Type: evalengine.NewUnknownType()}},
		Truncate:  1,
	}

	qr, err := distinct.TryExecute(t.Context(), &noopVCursor{}, nil, false)
	require.NoError(t, err)
	require.Equal(t, []string{"5", "abc", "xyz", "4.50", "5.50"}, rowStrings(qr.Rows))
}

// TestDistinctOverAggregate checks that DISTINCT doesn't compare an aggregate that vtgate computes by
// the weight string next to it, which is the one of the group's first row and not of the result.
func TestDistinctOverAggregate(t *testing.T) {
	run := func(t *testing.T, aggregates []*AggregateParams, input *sqltypes.Result) []string {
		var checkCols []CheckCol
		for i, aggr := range aggregates {
			aggr.WCol = 3
			checkCols = append(checkCols, CheckCol{Col: i, WsCol: new(3), Type: evalengine.NewUnknownType()})
		}
		distinct := &Distinct{
			Source: &OrderedAggregate{
				Aggregates:  aggregates,
				GroupByKeys: []*GroupByParams{{KeyCol: 2, WeightStringCol: -1}},
				Input:       &fakePrimitive{results: []*sqltypes.Result{input}},
			},
			CheckCols: checkCols,
			Truncate:  len(checkCols),
		}
		res, err := distinct.TryExecute(t.Context(), &noopVCursor{}, nil, true)
		require.NoError(t, err)
		return rowStrings(res.Rows)
	}

	// a date is compared by its value, and the others by their bytes
	for typ, values := range map[string][2]string{
		"date":      {"2023-01-01", "2024-01-01"},
		"varbinary": {"a", "b"},
		"enum":      {"a", "b"},
	} {
		t.Run("min and max "+typ, func(t *testing.T) {
			low, high := values[0], values[1]
			row := func(value, grp string) string {
				return value + "|" + value + "|" + grp + "|W" + value
			}
			got := run(t,
				[]*AggregateParams{
					NewAggregateParam(AggregateMin, 0, nil, "", collations.MySQL8()),
					NewAggregateParam(AggregateMax, 1, nil, "", collations.MySQL8()),
				},
				// each group differs from the one before in the MAX or the MIN only, with the same first row
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("v|v2|grp|ws", typ+"|"+typ+"|int64|varbinary"),
					row(low, "1"), row(low, "2"), row(high, "2"), row(high, "3"), row(high, "4"), row(low, "4")))
			require.Equal(t, []string{low + "|" + low, low + "|" + high, high + "|" + high}, got)
		})
	}

	t.Run("group_concat", func(t *testing.T) {
		groupConcat := NewAggregateParam(AggregateGroupConcat, 0, nil, "", collations.MySQL8())
		groupConcat.Func = &sqlparser.GroupConcatExpr{Separator: ","}
		got := run(t,
			[]*AggregateParams{groupConcat},
			sqltypes.MakeTestResult(sqltypes.MakeTestFields("v|v2|grp|ws", "text|text|int64|varbinary"),
				"a||1|Wa", "b||1|Wb", "a||2|Wa", "a||3|Wa", "b||3|Wb"))
		require.Equal(t, []string{"a,b", "a"}, got)
	})
}
