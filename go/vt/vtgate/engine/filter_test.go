/*
Copyright 2022 The Vitess Authors.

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

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

func TestFilterPass(t *testing.T) {
	collationEnv := collations.MySQL8()
	utf8mb4Bin := collationEnv.LookupByName("utf8mb4_bin")
	predicate := &sqlparser.ComparisonExpr{
		Operator: sqlparser.GreaterThanOp,
		Left:     sqlparser.NewColName("left"),
		Right:    sqlparser.NewColName("right"),
	}

	tcases := []struct {
		name   string
		res    *sqltypes.Result
		expRes string
	}{{
		name:   "int32",
		res:    sqltypes.MakeTestResult(sqltypes.MakeTestFields("left|right", "int32|int32"), "0|1", "1|0", "2|3"),
		expRes: `[[INT32(1) INT32(0)]]`,
	}, {
		name:   "uint16",
		res:    sqltypes.MakeTestResult(sqltypes.MakeTestFields("left|right", "uint16|uint16"), "0|1", "1|0", "2|3"),
		expRes: `[[UINT16(1) UINT16(0)]]`,
	}, {
		name:   "uint64_int64",
		res:    sqltypes.MakeTestResult(sqltypes.MakeTestFields("left|right", "uint64|int64"), "0|1", "1|0", "2|3"),
		expRes: `[[UINT64(1) INT64(0)]]`,
	}, {
		name:   "int32_uint32",
		res:    sqltypes.MakeTestResult(sqltypes.MakeTestFields("left|right", "int32|uint32"), "0|1", "1|0", "2|3"),
		expRes: `[[INT32(1) UINT32(0)]]`,
	}, {
		name:   "uint16_int8",
		res:    sqltypes.MakeTestResult(sqltypes.MakeTestFields("left|right", "uint16|int8"), "0|1", "1|0", "2|3"),
		expRes: `[[UINT16(1) INT8(0)]]`,
	}, {
		name:   "uint64_int32",
		res:    sqltypes.MakeTestResult(sqltypes.MakeTestFields("left|right", "uint64|int32"), "0|1", "1|0", "2|3"),
		expRes: `[[UINT64(1) INT32(0)]]`,
	}}
	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			pred, err := evalengine.Translate(predicate, &evalengine.Config{
				Collation:     utf8mb4Bin,
				ResolveColumn: evalengine.FieldResolver(tc.res.Fields).Column,
				Environment:   vtenv.NewTestEnv(),
			})
			require.NoError(t, err)

			filter := &Filter{
				Predicate: pred,
				Input:     &fakePrimitive{results: []*sqltypes.Result{tc.res}},
			}
			qr, err := filter.TryExecute(t.Context(), &noopVCursor{}, nil, false)
			require.NoError(t, err)
			require.Equal(t, tc.expRes, fmt.Sprintf("%v", qr.Rows))
		})
	}
}

func TestFilterStreaming(t *testing.T) {
	collationEnv := collations.MySQL8()
	utf8mb4Bin := collationEnv.LookupByName("utf8mb4_bin")
	predicate := &sqlparser.ComparisonExpr{
		Operator: sqlparser.GreaterThanOp,
		Left:     sqlparser.NewColName("left"),
		Right:    sqlparser.NewColName("right"),
	}

	tcases := []struct {
		name   string
		res    []*sqltypes.Result
		expRes string
	}{{
		name:   "int32",
		res:    sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("left|right", "int32|int32"), "0|1", "---", "1|0", "2|3"),
		expRes: `[[INT32(1) INT32(0)]]`,
	}, {
		name:   "uint16",
		res:    sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("left|right", "uint16|uint16"), "0|1", "1|0", "---", "2|3"),
		expRes: `[[UINT16(1) UINT16(0)]]`,
	}, {
		name:   "uint64_int64",
		res:    sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("left|right", "uint64|int64"), "0|1", "---", "1|0", "2|3"),
		expRes: `[[UINT64(1) INT64(0)]]`,
	}, {
		name:   "int32_uint32",
		res:    sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("left|right", "int32|uint32"), "0|1", "---", "1|0", "---", "2|3"),
		expRes: `[[INT32(1) UINT32(0)]]`,
	}, {
		name:   "uint16_int8",
		res:    sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("left|right", "uint16|int8"), "0|1", "1|0", "2|3", "---"),
		expRes: `[[UINT16(1) INT8(0)]]`,
	}, {
		name:   "uint64_int32",
		res:    sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("left|right", "uint64|int32"), "0|1", "1|0", "2|3", "---", "0|1", "1|3", "5|3"),
		expRes: `[[UINT64(1) INT32(0)] [UINT64(5) INT32(3)]]`,
	}, {
		name:   "null_predicate",
		res:    sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("left|right", "int32|int32"), "null|0", "---", "1|0"),
		expRes: `[[INT32(1) INT32(0)]]`,
	}}
	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			pred, err := evalengine.Translate(predicate, &evalengine.Config{
				Collation:     utf8mb4Bin,
				ResolveColumn: evalengine.FieldResolver(tc.res[0].Fields).Column,
				Environment:   vtenv.NewTestEnv(),
			})
			require.NoError(t, err)

			filter := &Filter{
				Predicate: pred,
				Input:     &fakePrimitive{results: tc.res, async: true},
			}
			qr := &sqltypes.Result{}
			err = filter.TryStreamExecute(t.Context(), &noopVCursor{}, nil, false, func(result *sqltypes.Result) error {
				qr.Rows = append(qr.Rows, result.Rows...)
				return nil
			})
			require.NoError(t, err)
			require.NoError(t, sqltypes.RowsEqualsStr(tc.expRes, qr.Rows))
		})
	}
}

func TestFilterFieldTypes(t *testing.T) {
	// The predicate is not typed at plan time and a NULL carries no type of
	// its own: only the input's fields declare j as JSON, which makes MySQL
	// compare 0 and '0' as JSON values.
	collationEnv := collations.MySQL8()
	utf8mb4Bin := collationEnv.LookupByName("utf8mb4_bin")
	fields := sqltypes.MakeTestFields("id|j", "int64|json")
	predicate, err := sqlparser.NewTestParser().ParseExpr(`0 in (j, '0')`)
	require.NoError(t, err)
	pred, err := evalengine.Translate(predicate, &evalengine.Config{
		Collation:     utf8mb4Bin,
		ResolveColumn: evalengine.FieldResolver(fields).Column,
		Environment:   vtenv.NewTestEnv(),
	})
	require.NoError(t, err)
	expRes := `[[INT64(2) JSON("0")]]`

	t.Run("execute", func(t *testing.T) {
		filter := &Filter{
			Predicate: pred,
			Input:     &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, "1|null", "2|0", `3|"0"`)}},
		}
		qr, err := filter.TryExecute(t.Context(), &noopVCursor{}, nil, false)
		require.NoError(t, err)
		require.Equal(t, expRes, fmt.Sprintf("%v", qr.Rows))
	})

	t.Run("stream", func(t *testing.T) {
		// Only the first chunk carries the fields.
		filter := &Filter{
			Predicate: pred,
			Input: &fakePrimitive{
				results:             sqltypes.MakeTestStreamingResults(fields, "2|0", `3|"0"`, "---", "1|null"),
				allResultsInOneCall: true,
			},
		}
		qr := &sqltypes.Result{}
		err := filter.TryStreamExecute(t.Context(), &noopVCursor{}, nil, true, func(result *sqltypes.Result) error {
			qr.Rows = append(qr.Rows, result.Rows...)
			return nil
		})
		require.NoError(t, err)
		require.NoError(t, sqltypes.RowsEqualsStr(expRes, qr.Rows))
	})

	t.Run("join", func(t *testing.T) {
		// A join returns its fields only when it is asked for them.
		left := &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("a", "int64"), "1")}}
		right := &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, "1|null", "2|0", `3|"0"`)}}
		filter := &Filter{
			Predicate: pred,
			Input:     &Join{Opcode: InnerJoin, Left: left, Right: right, Cols: []int{1, 2}},
		}
		qr, err := filter.TryExecute(t.Context(), &noopVCursor{}, nil, false)
		require.NoError(t, err)
		require.Equal(t, expRes, fmt.Sprintf("%v", qr.Rows))

		left.rewind()
		right.rewind()
		qr, err = wrapStreamExecute(filter, &noopVCursor{}, nil, false)
		require.NoError(t, err)
		require.Equal(t, expRes, fmt.Sprintf("%v", qr.Rows))
	})
}
