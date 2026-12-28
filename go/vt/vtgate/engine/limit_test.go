/*
Copyright 2019 The Vitess Authors.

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
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"vitess.io/vitess/go/mysql/collations"

	"vitess.io/vitess/go/vt/vtgate/evalengine"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

func TestLimitExecute(t *testing.T) {
	bindVars := make(map[string]*querypb.BindVariable)
	fields := sqltypes.MakeTestFields(
		"col1|col2",
		"int64|varchar",
	)
	inputResult := sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
	)
	fp := &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l := &Limit{
		Count: evalengine.NewLiteralInt(2),
		Input: fp,
	}

	// Test with limit smaller than input.
	result, err := l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	wantResult := sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
	)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n%v, want\n%v", result, wantResult)

	// Test with limit equal to input.
	wantResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
	)
	inputResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
	)
	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}
	l = &Limit{
		Count: evalengine.NewLiteralInt(3),
		Input: fp,
	}

	result, err = l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(inputResult), "l.Execute:\n%v, want\n%v", result, wantResult)

	// Test with limit higher than input.
	inputResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
	)
	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}
	l = &Limit{
		Count: evalengine.NewLiteralInt(4),
		Input: fp,
	}

	result, err = l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n%v, want\n%v", result, wantResult)

	// Test with bind vars.
	wantResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
	)
	inputResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
	)
	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}
	l = &Limit{
		Count: evalengine.NewBindVar("l", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
		Input: fp,
	}

	result, err = l.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{"l": sqltypes.Int64BindVariable(2)}, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n%v, want\n%v", result, wantResult)
}

func TestLimitOffsetExecute(t *testing.T) {
	bindVars := make(map[string]*querypb.BindVariable)
	fields := sqltypes.MakeTestFields(
		"col1|col2",
		"int64|varchar",
	)
	inputResult := sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
		"c|4",
		"c|5",
		"c|6",
	)
	fp := &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l := &Limit{
		Count:  evalengine.NewLiteralInt(2),
		Offset: evalengine.NewLiteralInt(0),
		Input:  fp,
	}

	// Test with offset 0
	result, err := l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	wantResult := sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
	)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n%v, want\n%v", result, wantResult)

	// Test with offset set

	inputResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
		"c|4",
		"c|5",
		"c|6",
	)
	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l = &Limit{
		Count:  evalengine.NewLiteralInt(2),
		Offset: evalengine.NewLiteralInt(1),
		Input:  fp,
	}
	wantResult = sqltypes.MakeTestResult(
		fields,
		"b|2",
		"c|3",
	)
	result, err = l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n got %v, want\n%v", result, wantResult)

	// Works on boundary condition (elements == limit + offset)
	inputResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
		"c|4",
		"c|5",
		"c|6",
	)
	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l = &Limit{
		Count:  evalengine.NewLiteralInt(2),
		Offset: evalengine.NewLiteralInt(4),
		Input:  fp,
	}
	wantResult = sqltypes.MakeTestResult(
		fields,
		"c|5",
		"c|6",
	)
	result, err = l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n got %v, want\n%v", result, wantResult)

	inputResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
		"c|4",
		"c|5",
		"c|6",
	)
	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l = &Limit{
		Count:  evalengine.NewLiteralInt(4),
		Offset: evalengine.NewLiteralInt(2),
		Input:  fp,
	}
	wantResult = sqltypes.MakeTestResult(
		fields,
		"c|3",
		"c|4",
		"c|5",
		"c|6",
	)
	result, err = l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n got %v, want\n%v", result, wantResult)

	// test when limit is beyond the number of available elements
	inputResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
		"c|4",
		"c|5",
		"c|6",
	)
	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l = &Limit{
		Count:  evalengine.NewLiteralInt(2),
		Offset: evalengine.NewLiteralInt(5),
		Input:  fp,
	}
	wantResult = sqltypes.MakeTestResult(
		fields,
		"c|6",
	)
	result, err = l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n got %v, want\n%v", result, wantResult)

	// Works when offset is beyond the response
	inputResult = sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
		"c|4",
		"c|5",
		"c|6",
	)
	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l = &Limit{
		Count:  evalengine.NewLiteralInt(2),
		Offset: evalengine.NewLiteralInt(7),
		Input:  fp,
	}
	wantResult = sqltypes.MakeTestResult(
		fields,
	)
	result, err = l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n got %v, want\n%v", result, wantResult)

	// works with bindvars
	inputResult = sqltypes.MakeTestResult(
		fields,
		"x|1",
		"z|2",
	)
	wantResult = sqltypes.MakeTestResult(
		fields,
		"z|2",
	)

	fp = &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l = &Limit{
		Count:  evalengine.NewBindVar("l", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
		Offset: evalengine.NewBindVar("o", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
		Input:  fp,
	}
	result, err = l.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{"l": sqltypes.Int64BindVariable(1), "o": sqltypes.Int64BindVariable(1)}, false)
	require.NoError(t, err)
	assert.Truef(t, result.Equal(wantResult), "l.Execute:\n got %v, want\n%v", result, wantResult)
}

// TestLimitOffsetUpperLimitOverflow checks that count + offset does not wrap
// around when the sum exceeds the unsigned 64-bit range. Values in that range
// are passed to the input unchanged.
func TestLimitOffsetUpperLimitOverflow(t *testing.T) {
	fields := sqltypes.MakeTestFields(
		"col1|col2",
		"int64|varchar",
	)

	tests := []struct {
		name   string
		count  evalengine.Expr
		offset evalengine.Expr
		input  []string
		want   []string
		upper  string
	}{{
		name:   "offset beyond empty input",
		count:  evalengine.NewLiteralInt(1),
		offset: evalengine.NewLiteralInt(math.MaxInt64),
		upper:  "9223372036854775808",
	}, {
		name:   "count beyond input",
		upper:  "9223372036854775808",
		count:  evalengine.NewLiteralInt(math.MaxInt64),
		offset: evalengine.NewLiteralInt(1),
		input:  []string{"a|1", "b|2", "c|3"},
		want:   []string{"b|2", "c|3"},
	}, {
		name:   "unsigned count above MaxInt64",
		upper:  "18446744073709551615",
		count:  evalengine.NewLiteralUint(math.MaxUint64),
		offset: evalengine.NewLiteralInt(1),
		input:  []string{"a|1", "b|2", "c|3"},
		want:   []string{"b|2", "c|3"},
	}, {
		name:   "unsigned offset above MaxInt64",
		upper:  "18446744073709551615",
		count:  evalengine.NewLiteralInt(1),
		offset: evalengine.NewLiteralUint(math.MaxUint64),
		input:  []string{"a|1", "b|2", "c|3"},
	}, {
		name:  "unsigned count without offset",
		count: evalengine.NewLiteralUint(math.MaxUint64),
		input: []string{"a|1", "b|2", "c|3"},
		want:  []string{"a|1", "b|2", "c|3"},
		upper: "18446744073709551615",
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wantLog := `__upper_limit: type:UINT64 value:"` + tt.upper + `" false`
			wantResult := sqltypes.MakeTestResult(fields, tt.want...)
			l := &Limit{
				Count:  tt.count,
				Offset: tt.offset,
			}

			fp := &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, tt.input...)}}
			l.Input = fp
			var result *sqltypes.Result
			var err error
			require.NotPanics(t, func() {
				result, err = l.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false)
			})
			require.NoError(t, err)
			fp.ExpectLog(t, []string{"Execute " + wantLog})
			assert.Truef(t, result.Equal(wantResult), "l.Execute:\n got %v, want\n%v", result, wantResult)

			fp = &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, tt.input...)}}
			l.Input = fp
			var rows [][]sqltypes.Value
			err = l.TryStreamExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false, func(qr *sqltypes.Result) error {
				rows = append(rows, qr.Rows...)
				return nil
			})
			require.NoError(t, err)
			fp.ExpectLog(t, []string{"StreamExecute " + wantLog})
			assert.Equal(t, wantResult.Rows, rows, "l.StreamExecute rows")
		})
	}
}

// TestLimitExecuteDoesNotMutateBindVars checks that Limit.TryExecute copies the
// caller's bindVars map before setting __upper_limit, matching TryStreamExecute.
func TestLimitExecuteDoesNotMutateBindVars(t *testing.T) {
	fields := sqltypes.MakeTestFields("col1", "int64")
	fp := &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, "1", "2")}}
	l := &Limit{
		Count: evalengine.NewLiteralInt(1),
		Input: fp,
	}

	callerBindVars := map[string]*querypb.BindVariable{
		UpperLimitStr: sqltypes.Uint64BindVariable(100),
	}
	res, err := l.TryExecute(t.Context(), &noopVCursor{}, callerBindVars, false)
	require.NoError(t, err)
	assert.Len(t, res.Rows, 1)
	assert.Equal(t, sqltypes.Uint64BindVariable(100), callerBindVars[UpperLimitStr])
	fp.ExpectLog(t, []string{`Execute __upper_limit: type:UINT64 value:"1" false`})
}

func TestLimitStreamExecute(t *testing.T) {
	fields := sqltypes.MakeTestFields(
		"col1|col2",
		"int64|varchar",
	)
	inputResult := sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
	)

	tests := []struct {
		name                 string
		countExpr            evalengine.Expr
		bindVars             map[string]*querypb.BindVariable
		want                 []*sqltypes.Result
		RequireCompleteInput bool
	}{{
		name:      "limit smaller than input (literal)",
		countExpr: evalengine.NewLiteralInt(2),
		want: sqltypes.MakeTestStreamingResults(
			fields,
			"a|1",
			"b|2",
		),
	}, {
		name:                 "limit smaller than input (literal) - require complete input",
		countExpr:            evalengine.NewLiteralInt(2),
		RequireCompleteInput: true,
		want: sqltypes.MakeTestStreamingResults(
			fields,
			"a|1",
			"b|2",
			"---", // this extra result is required by RequireCompleteInput
		),
	}, {
		name:      "limit smaller than input (bind var)",
		countExpr: evalengine.NewBindVar("l", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
		bindVars:  map[string]*querypb.BindVariable{"l": sqltypes.Int64BindVariable(2)},
		want: sqltypes.MakeTestStreamingResults(
			fields,
			"a|1",
			"b|2",
		),
	}, {
		name:      "limit equal to input",
		countExpr: evalengine.NewLiteralInt(3),
		want: sqltypes.MakeTestStreamingResults(
			fields,
			"a|1",
			"b|2",
			"---",
			"c|3",
		),
	}, {
		name:      "limit higher than input",
		countExpr: evalengine.NewLiteralInt(4),
		// same as limit=3
		want: sqltypes.MakeTestStreamingResults(
			fields,
			"a|1",
			"b|2",
			"---",
			"c|3",
		),
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fp := &fakePrimitive{
				results: []*sqltypes.Result{inputResult},
			}

			l := &Limit{
				Count:                tt.countExpr,
				RequireCompleteInput: tt.RequireCompleteInput,
				Input:                fp,
			}

			var results []*sqltypes.Result
			err := l.TryStreamExecute(t.Context(), &noopVCursor{}, tt.bindVars, true, func(qr *sqltypes.Result) error {
				results = append(results, qr)
				return nil
			})
			require.NoError(t, err)
			require.Len(t, results, len(tt.want))
			for i, result := range results {
				assert.Truef(t, result.Equal(tt.want[i]), "l.StreamExecute:\n%s, want\n%s", sqltypes.PrintResults(results), sqltypes.PrintResults(tt.want))
			}
		})
	}
}

func TestLimitStreamExecuteAsync(t *testing.T) {
	bindVars := make(map[string]*querypb.BindVariable)
	fields := sqltypes.MakeTestFields(
		"col1|col2",
		"int64|varchar",
	)
	inputResults := sqltypes.MakeTestStreamingResults(
		fields,
		"a|1",
		"b|2",
		"d|3",
		"e|4",
		"a|1",
		"b|2",
		"d|3",
		"e|4",
		"---",
		"c|7",
		"x|8",
		"y|9",
		"c|7",
		"x|8",
		"y|9",
		"c|7",
		"x|8",
		"y|9",
		"---",
		"l|4",
		"m|5",
		"n|6",
		"l|4",
		"m|5",
		"n|6",
		"l|4",
		"m|5",
		"n|6",
	)
	fp := &fakePrimitive{
		results: inputResults,
		async:   true,
	}

	const maxCount = 26
	for i := 0; i <= maxCount*20; i++ {
		expRows := i
		l := &Limit{
			Count: evalengine.NewLiteralInt(int64(expRows)),
			Input: fp,
		}
		// Test with limit smaller than input.
		results := &sqltypes.Result{}

		err := l.TryStreamExecute(t.Context(), &noopVCursor{}, bindVars, true, func(qr *sqltypes.Result) error {
			if qr != nil {
				results.Rows = append(results.Rows, qr.Rows...)
			}
			return nil
		})
		require.NoError(t, err)
		if expRows > maxCount {
			expRows = maxCount
		}
		require.Len(t, results.Rows, expRows)
	}
}

func TestOffsetStreamExecute(t *testing.T) {
	bindVars := make(map[string]*querypb.BindVariable)
	fields := sqltypes.MakeTestFields(
		"col1|col2",
		"int64|varchar",
	)
	inputResult := sqltypes.MakeTestResult(
		fields,
		"a|1",
		"b|2",
		"c|3",
		"d|4",
		"e|5",
		"f|6",
	)
	fp := &fakePrimitive{
		results: []*sqltypes.Result{inputResult},
	}

	l := &Limit{
		Offset: evalengine.NewLiteralInt(2),
		Count:  evalengine.NewLiteralInt(3),
		Input:  fp,
	}

	var results []*sqltypes.Result
	err := l.TryStreamExecute(t.Context(), &noopVCursor{}, bindVars, true, func(qr *sqltypes.Result) error {
		results = append(results, qr)
		return nil
	})
	require.NoError(t, err)
	wantResults := sqltypes.MakeTestStreamingResults(
		fields,
		"c|3",
		"d|4",
		"---",
		"e|5",
	)
	require.Len(t, results, len(wantResults))
	for i, result := range results {
		assert.Truef(t, result.Equal(wantResults[i]), "l.StreamExecute:\n%s, want\n%s", sqltypes.PrintResults(results), sqltypes.PrintResults(wantResults))
	}
}

func TestLimitGetFields(t *testing.T) {
	result := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"col1|col2",
			"int64|varchar",
		),
	)
	fp := &fakePrimitive{results: []*sqltypes.Result{result}}

	l := &Limit{Input: fp}

	got, err := l.GetFields(t.Context(), nil, nil)
	require.NoError(t, err)
	assert.Truef(t, got.Equal(result), "l.GetFields:\n%v, want\n%v", got, result)
}

func TestLimitInputFail(t *testing.T) {
	bindVars := make(map[string]*querypb.BindVariable)
	fp := &fakePrimitive{sendErr: errors.New("input fail")}

	l := &Limit{Count: evalengine.NewLiteralInt(1), Input: fp}

	_, err := l.TryExecute(t.Context(), &noopVCursor{}, bindVars, false)
	require.EqualError(t, err, "input fail", "l.Execute()")

	fp.rewind()
	err = l.TryStreamExecute(t.Context(), &noopVCursor{}, bindVars, false, func(_ *sqltypes.Result) error { return nil })
	require.EqualError(t, err, "input fail", "l.StreamExecute()")

	fp.rewind()
	_, err = l.GetFields(t.Context(), nil, nil)
	assert.EqualError(t, err, "input fail", "l.GetFields()")
}

func TestLimitInvalidCount(t *testing.T) {
	l := &Limit{
		Count: evalengine.NewBindVar("l", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
	}
	_, _, err := l.getCountAndOffset(t.Context(), &noopVCursor{}, nil)
	require.EqualError(t, err, "query arguments missing for l")

	l.Count = evalengine.NewLiteralFloat(1.2)
	_, _, err = l.getCountAndOffset(t.Context(), &noopVCursor{}, nil)
	require.EqualError(t, err, "Cannot convert value to desired type")

	l.Count = evalengine.NewLiteralUint(18446744073709551615)
	count, offset, err := l.getCountAndOffset(t.Context(), &noopVCursor{}, nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(math.MaxUint64), count)
	assert.Zero(t, offset)

	l.Count = evalengine.NewLiteralInt(-1)
	_, _, err = l.getCountAndOffset(t.Context(), &noopVCursor{}, nil)
	require.EqualError(t, err, "requested limit is out of range: -1")

	// When going through the API, it should return the same error.
	_, err = l.TryExecute(t.Context(), &noopVCursor{}, nil, false)
	require.EqualError(t, err, "requested limit is out of range: -1")

	err = l.TryStreamExecute(t.Context(), &noopVCursor{}, nil, false, func(_ *sqltypes.Result) error { return nil })
	assert.EqualError(t, err, "requested limit is out of range: -1")
}
