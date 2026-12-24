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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

func TestMultiply(t *testing.T) {
	expr := &sqlparser.BinaryExpr{
		Operator: sqlparser.MultOp,
		Left:     &sqlparser.Offset{V: 0},
		Right:    &sqlparser.Offset{V: 1},
	}
	evalExpr, err := evalengine.Translate(expr, &evalengine.Config{
		Environment: vtenv.NewTestEnv(),
		Collation:   collations.MySQL8().DefaultConnectionCharset(),
	})
	require.NoError(t, err)
	fp := &fakePrimitive{
		results: []*sqltypes.Result{sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("a|b", "uint64|uint64"),
			"3|2",
			"1|0",
			"1|2",
		)},
	}
	proj := &Projection{
		Cols:       []string{"apa"},
		Exprs:      []evalengine.Expr{evalExpr},
		Input:      fp,
		noTxNeeded: noTxNeeded{},
	}
	qr, err := proj.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	assert.Equal(t, "[[UINT64(6)] [UINT64(0)] [UINT64(2)]]", fmt.Sprintf("%v", qr.Rows))

	fp = &fakePrimitive{
		results: []*sqltypes.Result{sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("a|b", "uint64|uint64"),
			"3|2",
			"1|0",
			"1|2",
		)},
	}
	proj.Input = fp
	qr, err = wrapStreamExecute(proj, &noopVCursor{}, nil, true)
	require.NoError(t, err)
	assert.Equal(t, "[[UINT64(6)] [UINT64(0)] [UINT64(2)]]", fmt.Sprintf("%v", qr.Rows))
}

func TestProjectionFieldTypes(t *testing.T) {
	// The expression is not typed at plan time and a NULL carries no type of
	// its own: only the input's fields declare j as JSON, which makes MySQL
	// compare 0 and '0' as JSON values, however the plan is executed.
	fields := sqltypes.MakeTestFields("j", "json")
	expr, err := sqlparser.NewTestParser().ParseExpr(`0 in (j, '0')`)
	require.NoError(t, err)
	evalExpr, err := evalengine.Translate(expr, &evalengine.Config{
		Environment:   vtenv.NewTestEnv(),
		Collation:     collations.MySQL8().DefaultConnectionCharset(),
		ResolveColumn: evalengine.FieldResolver(fields).Column,
	})
	require.NoError(t, err)
	fp := &fakePrimitive{
		results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, "null", "0", `"0"`)},
	}
	proj := &Projection{
		Cols:       []string{"apa"},
		Exprs:      []evalengine.Expr{evalExpr},
		Input:      fp,
		noTxNeeded: noTxNeeded{},
	}
	qr, err := proj.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	assert.Equal(t, "[[NULL] [INT64(1)] [INT64(0)]]", fmt.Sprintf("%v", qr.Rows))

	fp.rewind()
	qr, err = wrapStreamExecute(proj, &noopVCursor{}, nil, true)
	require.NoError(t, err)
	assert.Equal(t, "[[NULL] [INT64(1)] [INT64(0)]]", fmt.Sprintf("%v", qr.Rows))

	// A route streams its fields whether or not they were asked for, as on
	// the right side of a join after its first row.
	fp.rewind()
	fp.async = true
	qr, err = wrapStreamExecute(proj, &noopVCursor{}, nil, false)
	require.NoError(t, err)
	assert.Equal(t, "[[NULL] [INT64(1)] [INT64(0)]]", fmt.Sprintf("%v", qr.Rows))

	// A join returns its fields only when it is asked for them, which an
	// INSERT ... SELECT or the right side of another join does not do.
	left := &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("id", "int64"), "1")}}
	fp.async = false
	proj.Input = &Join{Opcode: InnerJoin, Left: left, Right: fp, Cols: []int{1}}
	fp.rewind()
	qr, err = proj.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	assert.Equal(t, "[[NULL] [INT64(1)] [INT64(0)]]", fmt.Sprintf("%v", qr.Rows))

	left.rewind()
	fp.rewind()
	qr, err = wrapStreamExecute(proj, &noopVCursor{}, nil, false)
	require.NoError(t, err)
	assert.Equal(t, "[[NULL] [INT64(1)] [INT64(0)]]", fmt.Sprintf("%v", qr.Rows))

	// A projection that was not asked for fields returns none: those that it
	// asked for itself are its input's. The join has one column and the
	// projection two, which the Distinct above it truncates to.
	distinct := &Distinct{
		Source: &Projection{Cols: []string{"apa", "bepa"}, Exprs: []evalengine.Expr{evalExpr, evalExpr}, Input: proj.Input},
		CheckCols: []CheckCol{
			{Col: 0, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID), CollationEnv: collations.MySQL8()},
			{Col: 1, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID), CollationEnv: collations.MySQL8()},
		},
		Truncate: 2,
	}
	left.rewind()
	fp.rewind()
	qr, err = distinct.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	assert.Equal(t, "[[NULL NULL] [INT64(1) INT64(1)] [INT64(0) INT64(0)]]", fmt.Sprintf("%v", qr.Rows))

	left.rewind()
	fp.rewind()
	qr, err = wrapStreamExecute(distinct, &noopVCursor{}, nil, false)
	require.NoError(t, err)
	assert.Equal(t, "[[NULL NULL] [INT64(1) INT64(1)] [INT64(0) INT64(0)]]", fmt.Sprintf("%v", qr.Rows))

	// A hash join over that projection builds its fields only when it is
	// asked for them, as a join does.
	right := &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("id", "int64"), "1")}}
	hashJoin := &HashJoin{
		Opcode:         InnerJoin,
		Left:           distinct.Source,
		Right:          right,
		Cols:           []int{-1, -2, 1},
		ComparisonType: sqltypes.Int64,
		Collation:      collations.CollationBinaryID,
		CollationEnv:   collations.MySQL8(),
	}
	left.rewind()
	fp.rewind()
	qr, err = hashJoin.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	assert.Equal(t, "[[INT64(1) INT64(1) INT64(1)]]", fmt.Sprintf("%v", qr.Rows))

	// An expression that reads no declared type asks its input for no
	// fields, although it is not typed at plan time either.
	expr, err = sqlparser.NewTestParser().ParseExpr(`j is null`)
	require.NoError(t, err)
	evalExpr, err = evalengine.Translate(expr, &evalengine.Config{
		Environment:   vtenv.NewTestEnv(),
		Collation:     collations.MySQL8().DefaultConnectionCharset(),
		ResolveColumn: evalengine.FieldResolver(fields).Column,
	})
	require.NoError(t, err)
	require.IsType(t, &evalengine.UntypedExpr{}, evalExpr)
	proj.Exprs = []evalengine.Expr{evalExpr}
	proj.Input = fp
	fp.rewind()
	_, err = proj.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	fp.ExpectLog(t, []string{"Execute  false"})
}

func TestProjectionStreaming(t *testing.T) {
	expr := &sqlparser.BinaryExpr{
		Operator: sqlparser.MultOp,
		Left:     &sqlparser.Offset{V: 0},
		Right:    &sqlparser.Offset{V: 1},
	}
	evalExpr, err := evalengine.Translate(expr, &evalengine.Config{
		Environment: vtenv.NewTestEnv(),
		Collation:   collations.MySQL8().DefaultConnectionCharset(),
	})
	require.NoError(t, err)
	fp := &fakePrimitive{
		results: sqltypes.MakeTestStreamingResults(
			sqltypes.MakeTestFields("a|b", "uint64|uint64"),
			"3|2",
			"1|0",
			"6|2",
			"---",
			"3|2",
			"---",
			"1|0",
			"---",
			"1|2",
			"4|2",
			"---",
			"5|5",
			"4|10",
		),
		async: true,
	}
	proj := &Projection{
		Cols:  []string{"apa"},
		Exprs: []evalengine.Expr{evalExpr},
		Input: fp,
	}

	qr := &sqltypes.Result{}
	err = proj.TryStreamExecute(t.Context(), &noopVCursor{}, nil, true, func(result *sqltypes.Result) error {
		qr.Rows = append(qr.Rows, result.Rows...)
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, sqltypes.RowsEqualsStr(`[[UINT64(25)] [UINT64(40)] [UINT64(6)] [UINT64(2)] [UINT64(8)] [UINT64(0)] [UINT64(6)] [UINT64(0)] [UINT64(12)]]`,
		qr.Rows))
}

func TestEmptyInput(t *testing.T) {
	expr := &sqlparser.BinaryExpr{
		Operator: sqlparser.MultOp,
		Left:     &sqlparser.Offset{V: 0},
		Right:    &sqlparser.Offset{V: 1},
	}
	evalExpr, err := evalengine.Translate(expr, &evalengine.Config{
		Environment: vtenv.NewTestEnv(),
		Collation:   collations.MySQL8().DefaultConnectionCharset(),
	})
	require.NoError(t, err)
	fp := &fakePrimitive{
		results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("a|b", "uint64|uint64"))},
	}
	proj := &Projection{
		Cols:       []string{"count(*)"},
		Exprs:      []evalengine.Expr{evalExpr},
		Input:      fp,
		noTxNeeded: noTxNeeded{},
	}
	qr, err := proj.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	assert.Equal(t, "[]", fmt.Sprintf("%v", qr.Rows))

	// fp = &fakePrimitive{
	//	results: []*sqltypes.Result{sqltypes.MakeTestResult(
	//		sqltypes.MakeTestFields("a|b", "uint64|uint64"),
	//		"3|2",
	//		"1|0",
	//		"1|2",
	//	)},
	// }
	// proj.Input = fp
	// qr, err = wrapStreamExecute(proj, newNoopVCursor(t.Context()), nil, true)
	// require.NoError(t, err)
	// assert.Equal(t, "[[UINT64(6)] [UINT64(0)] [UINT64(2)]]", fmt.Sprintf("%v", qr.Rows))
}

func TestHexAndBinaryArgument(t *testing.T) {
	hexExpr, err := evalengine.Translate(sqlparser.NewArgument("vtg1"), &evalengine.Config{
		Environment: vtenv.NewTestEnv(),
		Collation:   collations.MySQL8().DefaultConnectionCharset(),
	})
	require.NoError(t, err)
	proj := &Projection{
		Cols:       []string{"hex"},
		Exprs:      []evalengine.Expr{hexExpr},
		Input:      &SingleRow{},
		noTxNeeded: noTxNeeded{},
	}
	qr, err := proj.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{
		"vtg1": sqltypes.HexNumBindVariable([]byte("0x9")),
	}, false)
	require.NoError(t, err)
	assert.Equal(t, `[[VARBINARY("\t")]]`, fmt.Sprintf("%v", qr.Rows))
}

func TestFields(t *testing.T) {
	testCases := []struct {
		name      string
		bindVar   *querypb.BindVariable
		typ       querypb.Type
		collation collations.ID
	}{
		{
			name:      `integer`,
			bindVar:   sqltypes.Int64BindVariable(10),
			typ:       querypb.Type_INT64,
			collation: collations.CollationBinaryID,
		},
		{
			name:      `string`,
			bindVar:   sqltypes.StringBindVariable("test"),
			typ:       querypb.Type_VARCHAR,
			collation: collations.MySQL8().DefaultConnectionCharset(),
		},
		{
			name:      `binary`,
			bindVar:   sqltypes.BytesBindVariable([]byte("test")),
			typ:       querypb.Type_VARBINARY,
			collation: collations.CollationBinaryID,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			bindExpr, err := evalengine.Translate(sqlparser.NewArgument("vtg1"), &evalengine.Config{
				Environment: vtenv.NewTestEnv(),
				Collation:   collations.MySQL8().DefaultConnectionCharset(),
			})
			require.NoError(t, err)
			proj := &Projection{
				Cols:       []string{"col"},
				Exprs:      []evalengine.Expr{bindExpr},
				Input:      &SingleRow{},
				noTxNeeded: noTxNeeded{},
			}
			qr, err := proj.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{
				"vtg1": testCase.bindVar,
			}, true)
			require.NoError(t, err)
			assert.Equal(t, testCase.typ, qr.Fields[0].Type)
			assert.Equal(t, testCase.collation, collations.ID(qr.Fields[0].Charset))
		})
	}
}

func TestFieldConversion(t *testing.T) {
	testCases := []struct {
		name      string
		expr      string
		typ       querypb.Type
		collation collations.ID
	}{
		{
			name:      `convert different charset`,
			expr:      `_latin1 0xFF`,
			typ:       sqltypes.VarChar,
			collation: collations.MySQL8().DefaultConnectionCharset(),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			arg, err := sqlparser.NewTestParser().ParseExpr(testCase.expr)
			require.NoError(t, err)
			bindExpr, err := evalengine.Translate(arg, &evalengine.Config{
				Environment: vtenv.NewTestEnv(),
				Collation:   collations.MySQL8().DefaultConnectionCharset(),
			})
			require.NoError(t, err)
			proj := &Projection{
				Cols:       []string{"col"},
				Exprs:      []evalengine.Expr{bindExpr},
				Input:      &SingleRow{},
				noTxNeeded: noTxNeeded{},
			}
			qr, err := proj.TryExecute(t.Context(), &noopVCursor{}, nil, true)
			require.NoError(t, err)
			assert.Equal(t, testCase.typ, qr.Fields[0].Type)
			assert.Equal(t, testCase.collation, collations.ID(qr.Fields[0].Charset))
		})
	}
}
