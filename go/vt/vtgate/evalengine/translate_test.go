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

package evalengine

import (
	"slices"
	"sync"
	"testing"
	"time"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/json"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	querypb "vitess.io/vitess/go/vt/proto/query"
)

/*
These tests should in theory live in the sqltypes package but they live here so we can
exercise both expression conversion and evaluation in the same test file
*/

func TestTranslateSimplification(t *testing.T) {
	type ast struct {
		literal, err string
	}
	ok := func(in string) ast {
		return ast{literal: in}
	}
	err := func(in string) ast {
		return ast{err: in}
	}

	testCases := []struct {
		expression string
		converted  ast
		simplified ast
	}{
		{"42", ok("42"), ok("42")},
		{"1 + (1 + 1) * 8", ok("1 + (1 + 1) * 8"), ok("17")},
		{"1.0e0 + (1 + 1) * 8.0e0", ok("1 + (1 + 1) * 8"), ok("17")},
		{"'pokemon' LIKE 'poke%'", ok("'pokemon' like 'poke%'"), ok("1")},
		{
			"'foo' COLLATE utf8mb4_general_ci IN ('bar' COLLATE latin1_swedish_ci, 'baz')",
			ok(`'foo' COLLATE utf8mb4_general_ci in ('bar' COLLATE latin1_swedish_ci, 'baz')`),
			err("COLLATION 'latin1_swedish_ci' is not valid for CHARACTER SET 'utf8mb4'"),
		},
		{
			`"pokemon" in ("bulbasaur", "venusaur", "charizard")`,
			ok(`'pokemon' in ('bulbasaur', 'venusaur', 'charizard')`),
			ok("0"),
		},
		{
			`"pokemon" in ("bulbasaur", "venusaur", "pokemon")`,
			ok(`'pokemon' in ('bulbasaur', 'venusaur', 'pokemon')`),
			ok("1"),
		},
		{
			`"pokemon" in ("bulbasaur", "venusaur", "pokemon", NULL)`,
			ok(`'pokemon' in ('bulbasaur', 'venusaur', 'pokemon', null)`),
			ok(`1`),
		},
		{
			`"pokemon" in ("bulbasaur", "venusaur", NULL)`,
			ok(`'pokemon' in ('bulbasaur', 'venusaur', null)`),
			ok(`null`),
		},
		{"0 + NULL", ok("0 + null"), ok("null")},
		{"1.00000 + 2.000", ok("1.00000 + 2.000"), ok("3.00000")},
		{"1 + 0.05", ok("1 + 0.05"), ok("1.05")},
		{"1 + 0.05e0", ok("1 + 0.05"), ok("1.05")},
		{"1 / 1", ok("1 / 1"), ok("1.0000")},
		{"(14620 / 9432456) / (24250 / 9432456)", ok("14620 / 9432456 / (24250 / 9432456)"), ok("0.60288653")},
		{"COALESCE(NULL, 2, NULL, 4)", ok("coalesce(null, 2, null, 4)"), ok("2")},
		{"coalesce(NULL, 2, NULL, 4)", ok("coalesce(null, 2, null, 4)"), ok("2")},
		{"coalesce(NULL, NULL)", ok("coalesce(null, null)"), ok("null")},
		{"coalesce(NULL)", ok("coalesce(null)"), ok("null")},
		{"case coalesce(null, 2) when 2 then 1 end", ok(`case when coalesce(null, 2) = 2 then 1`), ok(`1`)},
		{"lower(json_array('A'))", ok("lower(JSON_ARRAY('A'))"), ok(`'["a"]'`)},
		{"upper(json_array(null))", ok("upper(JSON_ARRAY(null))"), ok(`'[NULL]'`)},
		{"upper(json_array(true)) < '[true]'", ok("upper(JSON_ARRAY(1)) < '[true]'"), ok("1")},
		{"weight_string('foobar')", ok(`weight_string('foobar')`), ok("_binary'\x1c\xe5\x1d\xdd\x1d\xdd\x1c`\x1cG\x1e3'")},
		{"weight_string('foobar' as char(12))", ok(`weight_string('foobar' as char(12))`), ok("_binary'\x1c\xe5\x1d\xdd\x1d\xdd\x1c`\x1cG\x1e3'")},
		{"case when 1 = 1 then 2 else 3 end", ok("case when 1 = 1 then 2 else 3"), ok("2")},
		{"case when null then 2 when 12 = 4 then 'ohnoes' else 42 end", ok(`case when null then 2 when 12 = 4 then 'ohnoes' else 42`), ok(`'42'`)},
		{"convert('a', char(2) character set utf8mb4)", ok(`convert('a', CHAR(2) character set utf8mb4_0900_ai_ci)`), ok(`'a'`)},
		{"convert('a', char(2) character set latin1 binary)", ok(`convert('a', CHAR(2) character set latin1_bin)`), ok(`'a'`)},
		{"cast('a' as char(2) character set utf8mb4)", ok(`convert('a', CHAR(2) character set utf8mb4_0900_ai_ci)`), ok(`'a'`)},
		{"cast('a' as char(2) character set latin1 binary)", ok(`convert('a', CHAR(2) character set latin1_bin)`), ok(`'a'`)},
		{"date'2022-10-03'", ok(`'2022-10-03'`), ok(`'2022-10-03'`)},
		{"time'12:34:45'", ok(`'12:34:45'`), ok(`'12:34:45'`)},
		{"timestamp'2022-10-03 12:34:45'", ok(`'2022-10-03 12:34:45'`), ok(`'2022-10-03 12:34:45'`)},
		{"date'2022'", err(`Incorrect DATE value: '2022'`), err(`Incorrect DATE value: '2022'`)},
		{"time'2022-10-03'", err(`Incorrect TIME value: '2022-10-03'`), err(`Incorrect TIME value: '2022-10-03'`)},
		{"timestamp'2022-10-03'", err(`Incorrect DATETIME value: '2022-10-03'`), err(`Incorrect DATETIME value: '2022-10-03'`)},
		{"ifnull(12, 23)", ok(`case when 12 is null then 23 else 12`), ok(`12`)},
		{"ifnull(null, 23)", ok(`case when null is null then 23 else null`), ok(`23`)},
		{"nullif(1, 1)", ok(`case when 1 = 1 then null else 1`), ok(`null`)},
		{"nullif(1, 2)", ok(`case when 1 = 2 then null else 1`), ok(`1`)},
		{"12 between 5 and 20", ok("12 between 5 and 20"), ok(`1`)},
		{"12 not between 5 and 20", ok("12 not between 5 and 20"), ok(`0`)},
		{"2 not between 5 and 20", ok("2 not between 5 and 20"), ok(`1`)},
		{"json->\"$.c\"", ok("JSON_EXTRACT(`json`, '$.c')"), ok("JSON_EXTRACT(`json`, '$.c')")},
		{"json->>\"$.c\"", ok("JSON_UNQUOTE(JSON_EXTRACT(`json`, '$.c'))"), ok("JSON_UNQUOTE(JSON_EXTRACT(`json`, '$.c'))")},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			stmt, err := venv.Parser().Parse("select " + tc.expression)
			require.NoError(t, err)

			fields := FieldResolver([]*querypb.Field{
				{Name: "json", Type: sqltypes.TypeJSON, Charset: collations.CollationUtf8mb4ID},
			})

			cfg := &Config{
				ResolveColumn:     fields.Column,
				Collation:         venv.CollationEnv().DefaultConnectionCharset(),
				Environment:       venv,
				NoConstantFolding: true,
				NoCompilation:     true,
			}

			astExpr := stmt.(*sqlparser.Select).SelectExprs.Exprs[0].(*sqlparser.AliasedExpr).Expr
			converted, err := Translate(astExpr, cfg)
			if err != nil {
				if tc.converted.err == "" {
					require.NoError(t, err)
				}
				require.ErrorContainsf(t, err, tc.converted.err, "wrong Convert error (simplify=false): %q (expected %q)", err, tc.converted.err)
				return
			}
			assert.Equal(t, tc.converted.literal, sqlparser.String(converted))

			cfg.NoConstantFolding = false
			simplified, err := Translate(astExpr, cfg)
			if err != nil {
				if tc.simplified.err == "" {
					require.NoError(t, err)
				}
				require.ErrorContainsf(t, err, tc.simplified.err, "wrong Convert error (simplify=true): %q (expected %q)", err, tc.simplified.err)
				return
			}
			assert.Equal(t, tc.simplified.literal, sqlparser.String(simplified))
		})
	}
}

// TestTranslateFoldedJSONLiterals tests that JSON values produced by constant
// folding compile, evaluate and format as CAST('<json>' AS JSON) literals; a
// bare string literal would compare as a JSON string scalar, not a document.
func TestTranslateFoldedJSONLiterals(t *testing.T) {
	testCases := []struct {
		expression string
		simplified string
		row        sqltypes.Value
		result     sqltypes.Value
	}{{
		expression: `j = json_array(1)`,
		simplified: `j = cast('[1]' as json)`,
		row:        sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)),
		result:     sqltypes.NewInt64(1),
	}, {
		expression: `coalesce(j, json_array(1, 2))`,
		simplified: `coalesce(j, cast('[1, 2]' as json))`,
		row:        sqltypes.NULL,
		result:     sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1, 2]`)),
	}, {
		expression: `coalesce(j, json_object('a', 1))`,
		simplified: `coalesce(j, cast('{"a": 1}' as json))`,
		row:        sqltypes.NULL,
		result:     sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`)),
	}, {
		expression: `coalesce(j, cast('"foo"' as json))`,
		simplified: `coalesce(j, cast('"foo"' as json))`,
		row:        sqltypes.NULL,
		result:     sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"foo"`)),
	}, {
		// wide decimals must keep their exact serialization and not
		// round-trip through float64
		expression: `coalesce(j, json_array(123456789012.12345678))`,
		simplified: `coalesce(j, cast('[123456789012.12345678]' as json))`,
		row:        sqltypes.NULL,
		result:     sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[123456789012.12345678]`)),
	}, {
		// a JSON null literal is a JSON value, not a SQL NULL
		expression: `coalesce(j, cast('null' as json))`,
		simplified: `coalesce(j, cast('null' as json))`,
		row:        sqltypes.NULL,
		result:     sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`null`)),
	}}

	venv := vtenv.NewTestEnv()
	fields := FieldResolver([]*querypb.Field{
		{Name: "j", Type: sqltypes.TypeJSON, Charset: collations.CollationUtf8mb4ID},
	})

	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			astExpr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			translated, err := Translate(astExpr, &Config{
				ResolveColumn: fields.Column,
				ResolveType:   fields.Type,
				Collation:     venv.CollationEnv().DefaultConnectionCharset(),
				Environment:   venv,
			})
			require.NoError(t, err)
			assert.Equal(t, tc.simplified, sqlparser.String(translated))

			env := NewExpressionEnv(t.Context(), nil, NewEmptyVCursor(venv, time.Local))
			env.Row = []sqltypes.Value{tc.row}

			compiled, err := env.Evaluate(translated)
			require.NoError(t, err)
			assert.Equal(t, tc.result, compiled.Value(collations.MySQL8().DefaultConnectionCharset()))

			interpreted, err := env.EvaluateAST(translated)
			require.NoError(t, err)
			assert.Equal(t, tc.result, interpreted.Value(collations.MySQL8().DefaultConnectionCharset()))
		})
	}
}

// TestTranslateFoldedJSONLiteralOwnership tests that evaluating a translated
// expression never mutates a folded JSON literal: JSON_REMOVE updates its
// input in place, and translated expressions are reused across evaluations.
func TestTranslateFoldedJSONLiteralOwnership(t *testing.T) {
	testCases := []struct {
		expression string
		paths      []string
		results    []string
	}{{
		expression: `json_remove(json_array(1, 2, 3), :p)`,
		paths:      []string{`$[0]`, `$[1]`, `$[2]`},
		results:    []string{`[2, 3]`, `[1, 3]`, `[1, 2]`},
	}, {
		expression: `json_remove(json_array(json_array(1, 2, 3)), :p)`,
		paths:      []string{`$[0][0]`, `$[0][1]`, `$[0][2]`},
		results:    []string{`[[2, 3]]`, `[[1, 3]]`, `[[1, 2]]`},
	}, {
		expression: `json_remove(json_object('a', json_array(1, 2, 3)), :p)`,
		paths:      []string{`$.a[0]`, `$.a[1]`, `$.a[2]`},
		results:    []string{`{"a": [2, 3]}`, `{"a": [1, 3]}`, `{"a": [1, 2]}`},
	}}

	venv := vtenv.NewTestEnv()
	coll := collations.MySQL8().DefaultConnectionCharset()

	translate := func(t *testing.T, expression string) *UntypedExpr {
		astExpr, err := venv.Parser().ParseExpr(expression)
		require.NoError(t, err)
		translated, err := Translate(astExpr, &Config{
			Collation:   coll,
			Environment: venv,
		})
		require.NoError(t, err)
		untyped, ok := translated.(*UntypedExpr)
		require.True(t, ok, "expected *UntypedExpr, got %T", translated)
		return untyped
	}
	newEnv := func(path string) *ExpressionEnv {
		env := EmptyExpressionEnv(venv)
		env.BindVars = map[string]*querypb.BindVariable{
			"p": sqltypes.StringBindVariable(path),
		}
		return env
	}

	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			t.Run("interpreted", func(t *testing.T) {
				translated := translate(t, tc.expression)
				for i, path := range tc.paths {
					env := newEnv(path)
					res, err := env.EvaluateAST(translated)
					require.NoError(t, err)
					assert.Equal(t, tc.results[i], res.Value(coll).ToString())
				}
			})
			t.Run("compiled", func(t *testing.T) {
				translated := translate(t, tc.expression)
				for i, path := range tc.paths {
					env := newEnv(path)
					compiled, err := translated.Compile(env)
					require.NoError(t, err)
					res, err := env.Evaluate(compiled)
					require.NoError(t, err)
					assert.Equal(t, tc.results[i], res.Value(coll).ToString())
				}
			})
		})
	}
}

// TestTranslateFoldedJSONLiteralConcurrency evaluates one translated expression
// holding a folded JSON literal from several goroutines, so that under -race it
// catches an evaluation mutating the shared document instead of its own clone.
func TestTranslateFoldedJSONLiteralConcurrency(t *testing.T) {
	venv := vtenv.NewTestEnv()
	coll := collations.MySQL8().DefaultConnectionCharset()

	astExpr, err := venv.Parser().ParseExpr(`json_remove(cast('[1, 2, 3]' as json), :p)`)
	require.NoError(t, err)
	translated, err := Translate(astExpr, &Config{
		Collation:   coll,
		Environment: venv,
	})
	require.NoError(t, err)
	untyped, ok := translated.(*UntypedExpr)
	require.True(t, ok, "expected *UntypedExpr, got %T", translated)

	paths := []string{`$[0]`, `$[1]`, `$[2]`}
	results := []string{`[2, 3]`, `[1, 3]`, `[1, 2]`}

	const goroutines, evaluations = 8, 100
	errs := make([]error, goroutines)
	observed := make([][]string, goroutines)

	var wg sync.WaitGroup
	for g := range goroutines {
		observed[g] = make([]string, evaluations)
		wg.Go(func() {
			for i := range evaluations {
				n := (g + i) % len(paths)

				env := EmptyExpressionEnv(venv)
				env.BindVars = map[string]*querypb.BindVariable{
					"p": sqltypes.StringBindVariable(paths[n]),
				}

				var res EvalResult
				var err error
				if g%2 == 0 {
					res, err = env.EvaluateAST(untyped)
				} else {
					var compiled *CompiledExpr
					compiled, err = untyped.Compile(env)
					if err == nil {
						res, err = env.Evaluate(compiled)
					}
				}
				if err != nil {
					errs[g] = err
					return
				}
				observed[g][i] = res.Value(coll).ToString()
			}
		})
	}
	wg.Wait()

	for g := range goroutines {
		require.NoErrorf(t, errs[g], "goroutine %d", g)
		for i, got := range observed[g] {
			assert.Equal(t, results[(g+i)%len(paths)], got)
		}
	}
}

func TestEvaluate(t *testing.T) {
	type testCase struct {
		expression string
		expected   sqltypes.Value
	}

	True := sqltypes.NewInt64(1)
	False := sqltypes.NewInt64(0)
	tests := []testCase{{
		expression: "42",
		expected:   sqltypes.NewInt64(42),
	}, {
		expression: "42.42e0",
		expected:   sqltypes.NewFloat64(42.42),
	}, {
		expression: "40+2",
		expected:   sqltypes.NewInt64(42),
	}, {
		expression: "40-2",
		expected:   sqltypes.NewInt64(38),
	}, {
		expression: "40*2",
		expected:   sqltypes.NewInt64(80),
	}, {
		expression: "40/2",
		expected:   sqltypes.NewDecimal("20.0000"),
	}, {
		expression: ":exp",
		expected:   sqltypes.NewInt64(66),
	}, {
		expression: ":int32_bind_variable",
		expected:   sqltypes.NewInt64(20),
	}, {
		expression: ":uint32_bind_variable",
		expected:   sqltypes.NewUint64(21),
	}, {
		expression: ":uint64_bind_variable",
		expected:   sqltypes.NewUint64(22),
	}, {
		expression: ":string_bind_variable",
		expected:   sqltypes.NewVarChar("bar"),
	}, {
		expression: ":float_bind_variable",
		expected:   sqltypes.NewFloat64(2.2),
	}, {
		expression: "42 in (41, 42)",
		expected:   True,
	}, {
		expression: "42 in (41, 43)",
		expected:   False,
	}, {
		expression: "42 in (null, 41, 43)",
		expected:   NULL,
	}, {
		expression: "(1,2) in ((1,2), (2,3))",
		expected:   True,
	}, {
		expression: "(1,2) = (1,2)",
		expected:   True,
	}, {
		expression: "1 = 'sad'",
		expected:   False,
	}, {
		expression: "(1,2) = (1,3)",
		expected:   False,
	}, {
		expression: "(1,2) = (1,null)",
		expected:   NULL,
	}, {
		expression: "(1,2) in ((4,2), (2,3))",
		expected:   False,
	}, {
		expression: "(1,2) in ((1,null), (2,3))",
		expected:   NULL,
	}, {
		expression: "1 IN ::tuple_bind_variable",
		expected:   True,
	}, {
		expression: "3 IN ::tuple_bind_variable",
		expected:   True,
	}, {
		expression: "4 IN ::tuple_bind_variable",
		expected:   False,
	}, {
		expression: "(1,(1,2,3),(1,(1,2),4),2) = (1,(1,2,3),(1,(1,2),4),2)",
		expected:   True,
	}, {
		expression: "(1,(1,2,3),(1,(1,NULL),4),2) = (1,(1,2,3),(1,(1,2),4),2)",
		expected:   NULL,
	}, {
		expression: "null is null",
		expected:   True,
	}, {
		expression: "true is null",
		expected:   False,
	}, {
		expression: "42 is null",
		expected:   False,
	}, {
		expression: "null is not null",
		expected:   False,
	}, {
		expression: "42 is not null",
		expected:   True,
	}, {
		expression: "true is not null",
		expected:   True,
	}, {
		expression: "null is true",
		expected:   False,
	}, {
		expression: "42 is true",
		expected:   True,
	}, {
		expression: "true is true",
		expected:   True,
	}, {
		expression: "null is false",
		expected:   False,
	}, {
		expression: "42 is false",
		expected:   False,
	}, {
		expression: "false is false",
		expected:   True,
	}, {
		expression: "null is not true",
		expected:   True,
	}, {
		expression: "42 is not true",
		expected:   False,
	}, {
		expression: "true is not true",
		expected:   False,
	}, {
		expression: "null is not false",
		expected:   True,
	}, {
		expression: "42 is not false",
		expected:   True,
	}, {
		expression: "false is not false",
		expected:   False,
	}}

	venv := vtenv.NewTestEnv()
	for _, test := range tests {
		t.Run(test.expression, func(t *testing.T) {
			// Given
			stmt, err := sqlparser.NewTestParser().Parse("select " + test.expression)
			require.NoError(t, err)
			astExpr := stmt.(*sqlparser.Select).SelectExprs.Exprs[0].(*sqlparser.AliasedExpr).Expr
			sqltypesExpr, err := Translate(astExpr, &Config{
				Collation:   venv.CollationEnv().DefaultConnectionCharset(),
				Environment: venv,
			})
			require.NoError(t, err)
			require.NotNil(t, sqltypesExpr)
			env := NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{
				"exp":                  sqltypes.Int64BindVariable(66),
				"string_bind_variable": sqltypes.StringBindVariable("bar"),
				"int32_bind_variable":  sqltypes.Int32BindVariable(20),
				"uint32_bind_variable": sqltypes.Uint32BindVariable(21),
				"uint64_bind_variable": sqltypes.Uint64BindVariable(22),
				"float_bind_variable":  sqltypes.Float64BindVariable(2.2),
				"tuple_bind_variable": {
					Type: sqltypes.Tuple,
					Values: []*querypb.Value{
						{Type: sqltypes.Int64, Value: []byte("1")},
						{Type: sqltypes.Int64, Value: []byte("2")},
						{Type: sqltypes.Int64, Value: []byte("3")},
					},
				},
			}, NewEmptyVCursor(venv, time.Local))

			// When
			r, err := env.Evaluate(sqltypesExpr)

			// Then
			require.NoError(t, err)
			assert.Equal(t, test.expected, r.Value(collations.MySQL8().DefaultConnectionCharset()), "expected %s", test.expected.String())
		})
	}
}

func TestEvaluateTuple(t *testing.T) {
	type testCase struct {
		expression string
		expected   []sqltypes.Value
	}

	tests := []testCase{{
		expression: "(1,2,4)",
		expected:   []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2), sqltypes.NewInt64(4)},
	}, {
		expression: "(1,'2',4)",
		expected:   []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewVarChar("2"), sqltypes.NewInt64(4)},
	}, {
		expression: "(1,'2',4.0)",
		expected:   []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewVarChar("2"), sqltypes.NewDecimal("4.0")},
	}}

	venv := vtenv.NewTestEnv()
	for _, test := range tests {
		t.Run(test.expression, func(t *testing.T) {
			// Given
			stmt, err := sqlparser.NewTestParser().Parse("select " + test.expression)
			require.NoError(t, err)
			astExpr := stmt.(*sqlparser.Select).SelectExprs.Exprs[0].(*sqlparser.AliasedExpr).Expr
			sqltypesExpr, err := Translate(astExpr, &Config{
				Collation:   venv.CollationEnv().DefaultConnectionCharset(),
				Environment: venv,
			})
			require.NoError(t, err)
			require.NotNil(t, sqltypesExpr)

			// When
			r, err := EmptyExpressionEnv(venv).Evaluate(sqltypesExpr)

			// Then
			require.NoError(t, err)
			require.NotNil(t, r)
			gotValues := r.TupleValues()
			assert.Equal(t, test.expected, gotValues, "expected: %s, got: %s", test.expected, gotValues)
		})
	}
}

// TestTranslationFailures tests that translation fails for functions that we don't support evaluation for.
func TestTranslationFailures(t *testing.T) {
	testcases := []struct {
		expression  string
		expectedErr string
	}{
		{
			expression:  "cast('3.4' as FLOAT)",
			expectedErr: "Unsupported type conversion: FLOAT",
		}, {
			expression:  "cast('3.4' as FLOAT(3))",
			expectedErr: "Unsupported type conversion: FLOAT(3)",
		}, {
			expression:  "((1, 1) BETWEEN (1, NULL) AND (2, 2)) + 1",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "(1, 2) BETWEEN (1, 2) AND (1, 2)",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "(1, 2) BETWEEN 1 AND 2",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "1 BETWEEN (1, 2) AND 2",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "1 BETWEEN 0 AND (1, 2)",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "CASE JSON_ARRAY() WHEN (TRUE, FALSE) THEN TRUE END",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "CASE (1, 2) WHEN (1, 2) THEN TRUE END",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "CASE COALESCE((1, 2), 1) WHEN 1 THEN TRUE END",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "CASE WHEN (1, 2) THEN TRUE END",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "CASE WHEN (1, 2) = (1, 2, 3) THEN TRUE END",
			expectedErr: "Operand should contain 2 column(s)",
		}, {
			expression:  "CASE WHEN TRUE THEN (1, 2) END",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "CASE WHEN TRUE THEN 1 ELSE (1, 2) END",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "'a' COLLATE utf8mb4_bin BETWEEN 'b' AND 'a' COLLATE utf8mb4_general_ci",
			expectedErr: "Illegal mix of collations (utf8mb4_bin,EXPLICIT) and (utf8mb4_general_ci,EXPLICIT)",
		}, {
			expression:  "0 IN (0 BETWEEN ((1, 2, 3) = (1, 2)) AND 2)",
			expectedErr: "Operand should contain 3 column(s)",
		}, {
			expression:  "0 IN (JSON_EXTRACT('{}', (1, 2, 3) = (1, 2)))",
			expectedErr: "Operand should contain 3 column(s)",
		}, {
			expression:  "FALSE IN (REGEXP_LIKE(NULL, SPACE(TRUE), (TRUE, FALSE)))",
			expectedErr: "Operand should contain 1 column(s)",
		}, {
			expression:  "0 IN ('1', JSON_VALID('1'))",
			expectedErr: "expr cannot be translated, not supported: json_valid('1')",
		},
	}

	venv := vtenv.NewTestEnv()
	for _, testcase := range testcases {
		t.Run(testcase.expression, func(t *testing.T) {
			// Given
			stmt, err := sqlparser.NewTestParser().Parse("select " + testcase.expression)
			require.NoError(t, err)
			astExpr := stmt.(*sqlparser.Select).SelectExprs.Exprs[0].(*sqlparser.AliasedExpr).Expr
			_, err = Translate(astExpr, &Config{
				Collation:   venv.CollationEnv().DefaultConnectionCharset(),
				Environment: venv,
			})
			require.EqualError(t, err, testcase.expectedErr)
		})
	}
}

func TestCardinalityWithBindVariables(t *testing.T) {
	testcases := []struct {
		expr string
		err  string
	}{
		{expr: `:foo + 1`},
		{expr: `1 IN ::bar`},
		{expr: `:foo IN ::bar`},
		{expr: `:foo IN _binary ::bar`, err: "syntax error"},
		{expr: `::foo + 1`, err: "syntax error"},
		{expr: `::foo = 1`, err: "syntax error"},
		{expr: `::foo = ::bar`, err: "syntax error"},
		{expr: `::foo = :bar`, err: "syntax error"},
		{expr: `:foo = :bar`},
		{expr: `:foo IN :bar`, err: "syntax error"},
		{expr: `:foo IN ::bar`},
		{expr: `(1, 2) IN ::bar`, err: "Operand should contain 1 column"},
		{expr: `1 IN ::bar`},
	}

	venv := vtenv.NewTestEnv()
	for _, testcase := range testcases {
		t.Run(testcase.expr, func(t *testing.T) {
			err := func() error {
				stmt, err := sqlparser.NewTestParser().Parse("select " + testcase.expr)
				if err != nil {
					return err
				}

				astExpr := stmt.(*sqlparser.Select).SelectExprs.Exprs[0].(*sqlparser.AliasedExpr).Expr
				_, err = Translate(astExpr, &Config{
					Collation:     venv.CollationEnv().DefaultConnectionCharset(),
					Environment:   venv,
					NoCompilation: true,
				})
				return err
			}()

			if testcase.err == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, testcase.err)
			}
		})
	}
}

func TestBindVarType(t *testing.T) {
	lhs := sqlparser.NewTypedArgument("lhs", sqltypes.Int32)
	rhs := sqlparser.NewTypedArgument("rhs", sqltypes.Int64)
	venv := vtenv.NewTestEnv()
	cmp := &sqlparser.ComparisonExpr{
		Operator: sqlparser.EqualOp,
		Left:     lhs,
		Right:    rhs,
	}
	_, err := Translate(cmp, &Config{
		Collation:   venv.CollationEnv().DefaultConnectionCharset(),
		Environment: venv,
	})
	require.NoError(t, err)
}

// TestInExprJSONScanPrefix pins the translation-time IN type-scan prefix:
// MySQL inspects RHS elements in order and stops after the first one that is
// not constant for one execution, the stopper included. Bind parameters and
// statement-stable functions continue the scan; columns and volatile
// functions stop it, alone or inside another expression.
func TestInExprJSONScanPrefix(t *testing.T) {
	testCases := []struct {
		expression string
		prefix     int
		domain     inJSONDomain
	}{
		{`0 IN (1, '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (:v, '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (:v + 1, '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (NOW(), '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (CURDATE(), '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (USER(), '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (DATABASE(), '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (1 IN (1), '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (CASE WHEN TRUE THEN 1 ELSE 2 END, '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (CASE WHEN TRUE THEN 1 END, '0', JSON_ARRAY())`, 3, inJSONYes},
		{`0 IN (column0, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (column0 + 1, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (1 + column0, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (-column0, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (ABS(column0), '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (CASE WHEN column0 THEN 1 ELSE 2 END, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (CASE WHEN TRUE THEN column0 ELSE 1 END, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (CASE WHEN TRUE THEN 1 ELSE column0 END, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (column0 IN (1), '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (column0 BETWEEN 1 AND 2, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (1 BETWEEN column0 AND 2, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (1 BETWEEN 0 AND column0, '0', JSON_ARRAY())`, 1, inJSONUnknown},
		{`0 IN (column0, JSON_ARRAY(), column0)`, 1, inJSONUnknown},
		{`0 IN (SYSDATE(), '0', JSON_ARRAY())`, 1, inJSONNo},
		{`0 IN (UUID(), '0', JSON_ARRAY())`, 1, inJSONNo},
		{`0 IN (RANDOM_BYTES(8), '0', JSON_ARRAY())`, 1, inJSONNo},
		{`0 IN ('0', 1)`, 2, inJSONNo},
		{`JSON_ARRAY() IN (column0, '0')`, 1, inJSONYes},
	}

	venv := vtenv.NewTestEnv()
	fields := []*querypb.Field{{Name: "column0", Type: sqltypes.Int64, ColumnType: "BIGINT"}}
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			translated, err := Translate(expr, &Config{
				ResolveColumn:     FieldResolver(fields).Column,
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
				NoCompilation:     true,
			})
			require.NoError(t, err)

			in, ok := translated.(*UntypedExpr).ir.(*InExpr)
			require.True(t, ok, "expected an InExpr translation")
			assert.Equal(t, tc.prefix, in.JSONScanRHS, "wrong type-scan prefix")
			assert.Equal(t, tc.domain, in.PrefixJSON, "wrong declared-JSON tri-state")
		})
	}
}

// TestInExprJSONScanPrefixOffsets pins the type-scan prefix over planner
// offsets: an aggregation pushes the constants of the expression it projects
// into its input, and an offset reading such a constant continues the scan as
// the constant itself does.
func TestInExprJSONScanPrefixOffsets(t *testing.T) {
	testCases := []struct {
		expression string
		prefix     int
	}{
		{`0 IN ('0', JSON_ARRAY(), column0)`, 3},
		{`0 IN (:v, JSON_ARRAY(), column0)`, 3},
		{`0 IN (CONCAT('a', 'b') IN ('ab', JSON_ARRAY()), JSON_ARRAY(), column0)`, 3},
		{`0 IN (column0, '0', JSON_ARRAY())`, 1},
		{`0 IN (UUID(), '0', JSON_ARRAY())`, 1},
		{`0 IN (COUNT(*), '0', JSON_ARRAY())`, 1},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			cmp := expr.(*sqlparser.ComparisonExpr)
			cmp.Left = sqlparser.NewOffset(0, cmp.Left)
			tuple := cmp.Right.(sqlparser.ValTuple)
			for idx, el := range tuple {
				tuple[idx] = sqlparser.NewOffset(idx+1, el)
			}

			translated, err := Translate(expr, &Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
				NoCompilation:     true,
			})
			require.NoError(t, err)

			in, ok := translated.(*UntypedExpr).ir.(*InExpr)
			require.True(t, ok, "expected an InExpr translation")
			assert.Equal(t, tc.prefix, in.JSONScanRHS, "wrong type-scan prefix")
		})
	}
}

// TestBooleanOffsets checks that a planner offset over a constant is a
// boolean where the constant is one, whatever is computed from it: the input
// returns a boolean as an integer.
func TestBooleanOffsets(t *testing.T) {
	testCases := []struct {
		constant string
		column   int64
		result   string
	}{
		{`TRUE`, 1, `INT64(1)`},
		{`(:v IN (:w, 3))`, 0, `INT64(2)`},
		{`YEAR(NOW())`, 1, `INT64(0)`},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.constant, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(`case JSON_ARRAY(` + tc.constant + ` + column0, ` + tc.constant + `) when '[2, true]' then 1 when '[1, false]' then 2 else 0 end`)
			require.NoError(t, err)
			params := expr.(*sqlparser.CaseExpr).Expr.(*sqlparser.JSONArrayExpr).Params
			sum := params[0].(*sqlparser.BinaryExpr)
			sum.Left = sqlparser.NewOffset(1, sum.Left)
			params[1] = sqlparser.NewOffset(1, params[1])

			fields := FieldResolver([]*querypb.Field{{Name: "column0", Type: sqltypes.Int64}})
			translated, err := Translate(expr, &Config{
				ResolveColumn: fields.Column,
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
			})
			require.NoError(t, err)

			env := EmptyExpressionEnv(venv)
			env.BindVars = map[string]*querypb.BindVariable{"v": sqltypes.Int64BindVariable(1), "w": sqltypes.Int64BindVariable(2)}
			env.Row = []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(tc.column)}
			res, err := env.EvaluateAST(translated)
			require.NoError(t, err)
			assert.Equal(t, tc.result, res.String())

			compiled, err := translated.(*UntypedExpr).Compile(env)
			require.NoError(t, err)
			res, err = env.Evaluate(compiled)
			require.NoError(t, err)
			assert.Equal(t, tc.result, res.String())
		})
	}
}

// TestUntypedExprReadsFields pins which expressions read the declared type of
// a column during evaluation: an IN over a written list and a BETWEEN, for an
// operand whose value does not carry its type, a list element or a bound that
// is NULL or a composite, and a simple CASE, for a composite operand that can
// meet a JSON value.
func TestUntypedExprReadsFields(t *testing.T) {
	testCases := []struct {
		expression string
		reads      bool
	}{
		{`0 IN (column0, '0')`, true},
		{`0 NOT IN (column0, '0')`, true},
		{`column0 + 1 IN (1, 2)`, true},
		{`:v IN (:w, column0 + 1)`, true},
		{`column0 + 1`, false},
		{`column0 IN (1, 2)`, false},
		{`column0 IN (:v, :w)`, false},
		{`column0 IN (:v + 1, 2)`, false},
		{`:v + 1 IN (UUID(), column0)`, false},
		{`(:v, 1) IN ((column0, 1), (2, 3))`, false},
		{`column0 + 1 IN ::vals`, false},
		{`:v IN (:w, 1)`, false},
		{`:v IN (1, typed0)`, false},
		{`COALESCE(column0, :v) IN (JSON_ARRAY(), 1)`, true},
		{`column0 + 1 IN (JSON_ARRAY(), 1)`, false},
		{`1 IN (typed0, COALESCE(column0, 2))`, false},
		{`0 BETWEEN column0 AND 2`, true},
		{`column0 + 1 BETWEEN 1 AND 2`, true},
		{`column0 BETWEEN 1 AND 2`, false},
		{`:v BETWEEN :w AND 2`, false},
		{`CASE column0 + 1 WHEN column0 THEN 1 END`, true},
		{`CASE :v WHEN column0 + 1 THEN 1 END`, true},
		{`CASE JSON_ARRAY() WHEN column0 + 1 THEN 1 END`, true},
		{`CASE column0 + 1 WHEN 1 THEN 1 END`, false},
		{`CASE typed0 WHEN column0 + 1 THEN 1 END`, false},
		{`CASE SUBSTRING(LAST_DAY(typed0), 1) WHEN column0 + 1 THEN 1 END`, false},
		{`CASE :v + 1 WHEN column0 THEN 1 END`, false},
		{`CASE column0 WHEN :v + 1 THEN 1 END`, false},
		{`CASE column0 WHEN :v THEN 1 END`, false},
	}

	venv := vtenv.NewTestEnv()
	// Only typed0 has its type at plan time.
	fields := []*querypb.Field{
		{Name: "column0", Type: sqltypes.Int64, ColumnType: "BIGINT"},
		{Name: "typed0", Type: sqltypes.Int64, ColumnType: "BIGINT"},
	}
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)

			translated, err := Translate(expr, &Config{
				ResolveColumn: FieldResolver(fields).Column,
				ResolveType:   FieldResolver(fields[1:]).Type,
				Collation:     collations.CollationUtf8mb4ID,
				Environment:   venv,
			})
			require.NoError(t, err)

			untyped, ok := translated.(*UntypedExpr)
			require.True(t, ok, "expected an untyped translation")
			assert.Equal(t, tc.reads, untyped.ReadsFields())
		})
	}
}

// TestBetweenEqualBoundsOffsets pins the equal-bound rule over planner
// offsets: an aggregation pushes the constants of the expression it projects
// into its input, and bounds read back through offsets are the same constant
// exactly when the pushed constants are.
func TestBetweenEqualBoundsOffsets(t *testing.T) {
	jsonArray := sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`))
	text := sqltypes.NewVarChar(`[]`)

	testCases := []struct {
		expression string
		row        []sqltypes.Value
		result     string
	}{
		{`column0 BETWEEN '[]' AND '[]'`, []sqltypes.Value{jsonArray, text, text}, `INT64(0)`},
		{`column0 BETWEEN '[]' AND _utf8mb4'[]'`, []sqltypes.Value{jsonArray, text, text}, `INT64(0)`},
		{`column0 BETWEEN :v AND :v`, []sqltypes.Value{jsonArray, text, text}, `INT64(0)`},
		{`column0 BETWEEN :v AND :w`, []sqltypes.Value{jsonArray, text, text}, `INT64(0)`},
		{`column0 BETWEEN CONCAT('[', ']') AND CONCAT('[', ']')`, []sqltypes.Value{jsonArray, text, text}, `INT64(0)`},
		{`column0 BETWEEN '[]' AND CONCAT('[', ']')`, []sqltypes.Value{jsonArray, text, text}, `INT64(1)`},
		{`column0 BETWEEN column1 AND column1`, []sqltypes.Value{jsonArray, text, text}, `INT64(1)`},
		{
			`column0 BETWEEN 1 AND 1.0`,
			[]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`"1"`)), sqltypes.NewInt64(1), sqltypes.NewDecimal(`1.0`)},
			`INT64(1)`,
		},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			between := expr.(*sqlparser.BetweenExpr)
			between.Left = sqlparser.NewOffset(0, between.Left)
			between.From = sqlparser.NewOffset(1, between.From)
			between.To = sqlparser.NewOffset(2, between.To)

			translated, err := Translate(expr, &Config{
				Collation:   collations.CollationUtf8mb4ID,
				Environment: venv,
			})
			require.NoError(t, err)

			env := EmptyExpressionEnv(venv)
			env.Row = tc.row
			res, err := env.Evaluate(translated)
			require.NoError(t, err)
			assert.Equal(t, tc.result, res.String())
		})
	}
}

// TestBetweenExprFormatRoundTrip checks that formatting a translated BETWEEN
// preserves the parentheses of equal- and lower-precedence operands: the
// formatted SQL must reparse to the same value.
func TestBetweenExprFormatRoundTrip(t *testing.T) {
	testCases := []struct {
		expression string
		formatted  string
		result     string
	}{
		{`(0 AND 1) BETWEEN 0 AND 1`, `(0 and 1) between 0 and 1`, `INT64(1)`},
		{`(5 BETWEEN 0 AND 10) BETWEEN 0 AND 1`, `(5 between 0 and 10) between 0 and 1`, `INT64(1)`},
		{`(1 BETWEEN 0 AND 2) = 1`, `(1 between 0 and 2) = 1`, `INT64(1)`},
		{`1 BETWEEN (0 BETWEEN 0 AND 1) AND 2`, `1 between (0 between 0 and 1) and 2`, `INT64(1)`},
		{`5 NOT BETWEEN (0 BETWEEN 0 AND 1) AND 2`, `5 not between (0 between 0 and 1) and 2`, `INT64(1)`},
	}

	venv := vtenv.NewTestEnv()
	cfg := &Config{
		Collation:         collations.CollationUtf8mb4ID,
		Environment:       venv,
		NoConstantFolding: true,
		NoCompilation:     true,
	}
	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			translated, err := Translate(expr, cfg)
			require.NoError(t, err)

			buf := sqlparser.NewTrackedBuffer(nil)
			translated.(*UntypedExpr).ir.format(buf)
			require.Equal(t, tc.formatted, buf.String())

			env := EmptyExpressionEnv(venv)
			res, err := env.Evaluate(translated)
			require.NoError(t, err)
			require.Equal(t, tc.result, res.String())

			reparsed, err := venv.Parser().ParseExpr(buf.String())
			require.NoError(t, err)
			retranslated, err := Translate(reparsed, cfg)
			require.NoError(t, err)
			res, err = env.Evaluate(retranslated)
			require.NoError(t, err)
			assert.Equal(t, tc.result, res.String())
		})
	}
}

// countingOperand is an operand that counts how often translation visits,
// compiles, simplifies and evaluates it.
type countingOperand struct {
	CallExpr
	isConstant                                       bool
	visits, compiles, simplifies, evals, constChecks int
}

func (c *countingOperand) callable() []IR {
	c.visits++
	return nil
}

func (c *countingOperand) compile(comp *compiler) (ctype, error) {
	c.compiles++
	comp.asm.adjustStack(1)
	return ctype{Type: sqltypes.Int64, Col: collationNumeric}, nil
}

func (c *countingOperand) constant() bool {
	return c.isConstant
}

func (c *countingOperand) eval(*ExpressionEnv) (eval, error) {
	c.evals++
	return newEvalInt64(1), nil
}

func (c *countingOperand) constForExecution() bool {
	c.constChecks++
	return true
}

func (c *countingOperand) simplify(*ExpressionEnv) error {
	c.simplifies++
	return nil
}

// TestNestedComparisonTranslation pins the translation cost of nested BETWEEN,
// IN and simple CASE: resolving the comparison classes and the type scan of
// every level must not compile, validate, simplify, evaluate or walk the
// innermost operand once per level.
func TestNestedComparisonTranslation(t *testing.T) {
	lit := func(i int64) IR { return NewLiteralInt(i) }

	testCases := []struct {
		name string
		// constant makes the innermost operand a constant, which a BETWEEN
		// evaluates when it resolves the plan of a program that runs.
		constant bool
		nest     func(ast *astCompiler, inner IR) (IR, error)
	}{
		{"BETWEEN left operand", true, func(ast *astCompiler, inner IR) (IR, error) {
			return ast.newBetweenExpr(inner, lit(0), lit(3), false), nil
		}},
		{"BETWEEN lower bound", true, func(ast *astCompiler, inner IR) (IR, error) {
			return ast.newBetweenExpr(lit(1), inner, lit(3), false), nil
		}},
		{"BETWEEN upper bound", true, func(ast *astCompiler, inner IR) (IR, error) {
			return ast.newBetweenExpr(lit(1), lit(0), inner, false), nil
		}},
		{"IN left operand", false, func(ast *astCompiler, inner IR) (IR, error) {
			return ast.translateComparisonExpr2(sqlparser.InOp, inner, TupleExpr{lit(0), lit(1)})
		}},
		{"IN list element", false, func(ast *astCompiler, inner IR) (IR, error) {
			return ast.translateComparisonExpr2(sqlparser.InOp, lit(1), TupleExpr{inner, lit(2)})
		}},
		{"simple CASE WHEN operand", false, func(ast *astCompiler, inner IR) (IR, error) {
			when := ast.translateCaseComparison(&nullOperand{}, inner, compareCaseEQ{}, nil, nil)
			return &CaseExpr{cases: []WhenThen{{when: when, then: lit(1)}}, Else: lit(0)}, nil
		}},
		{"BETWEEN lower bound inside IN list element", true, func(ast *astCompiler, inner IR) (IR, error) {
			return ast.translateComparisonExpr2(sqlparser.InOp, lit(1), TupleExpr{ast.newBetweenExpr(lit(1), inner, lit(3), false), lit(2)})
		}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			venv := vtenv.NewTestEnv()
			count := func(depth int) *countingOperand {
				ast := astCompiler{cfg: &Config{
					Collation:   collations.CollationUtf8mb4ID,
					Environment: venv,
				}}
				operand := &countingOperand{isConstant: tc.constant}
				var expr IR = operand
				for range depth {
					var err error
					expr, err = tc.nest(&ast, expr)
					require.NoError(t, err)
				}
				require.NoError(t, ast.cardExpr(expr))
				_, err := simplifyExpr(EmptyExpressionEnv(venv), expr)
				require.NoError(t, err)
				return operand
			}

			shallow, deep := count(2), count(16)
			assert.Equal(t, shallow.visits, deep.visits, "cardinality checks of the innermost operand")
			assert.Equal(t, shallow.compiles, deep.compiles, "compiles of the innermost operand")
			assert.Equal(t, shallow.simplifies, deep.simplifies, "simplifications of the innermost operand")
			assert.Equal(t, shallow.evals, deep.evals, "evaluations of the innermost operand")
			assert.Equal(t, shallow.constChecks, deep.constChecks, "constForExecution checks of the innermost operand")
		})
	}
}

// nullOperand is a composite operand that evaluates to NULL.
type nullOperand struct {
	CallExpr
}

func (*nullOperand) eval(*ExpressionEnv) (eval, error) {
	return nil, nil
}

func (*nullOperand) compile(comp *compiler) (ctype, error) {
	comp.asm.adjustStack(1)
	return ctype{Type: sqltypes.Int64, Col: collationNumeric}, nil
}

// countingLeaf is a late-typed leaf that counts how often its type resolves.
type countingLeaf struct {
	Column
	typeofs int
}

func (c *countingLeaf) typeof(*ExpressionEnv) (ctype, error) {
	c.typeofs++
	return ctype{Type: sqltypes.Int64, Col: collationNumeric}, nil
}

// TestWideComparisonEvaluation pins the evaluation cost of a wide IN:
// resolving the declared classes of its NULL elements must not resolve the
// type of a late-typed leaf once per element, nor must comparing as JSON
// convert the left operand once per element.
func TestWideComparisonEvaluation(t *testing.T) {
	venv := vtenv.NewTestEnv()
	count := func(width int) int {
		leaf := &countingLeaf{}
		tuple := make(TupleExpr, width)
		late := make([]int, width)
		for idx := range tuple {
			tuple[idx] = &nullOperand{}
			late[idx] = idx + 1
		}
		in := &InExpr{
			Left:         NewLiteralInt(0),
			Right:        tuple,
			PrefixJSON:   inJSONUnknown,
			JSONScanRHS:  width,
			JSONScanLate: late,
			declared:     &declaredClasses{leaves: []typedIR{leaf}},
		}
		res, err := in.eval(EmptyExpressionEnv(venv))
		require.NoError(t, err)
		require.Nil(t, res)
		return leaf.typeofs
	}

	assert.Equal(t, count(2), count(16), "type resolutions of a late-typed leaf")

	allocations := func(width int) float64 {
		left := newEvalText([]byte("a"), collationJSON)
		tuple := &evalTuple{t: slices.Repeat([]eval{json.ValueTrue}, width)}
		return testing.AllocsPerRun(10, func() {
			in, err := new(InExpr).compareList(venv.CollationEnv(), &declaredLookup{}, left, tuple, inJSONYes)
			require.NoError(t, err)
			require.Equal(t, boolFalse, in)
		})
	}

	assert.Equal(t, allocations(2), allocations(16), "conversions of the left operand to JSON")

	// The compiled program reads the classes that the compiler resolved.
	fields := FieldResolver([]*querypb.Field{
		{Name: "j", Type: sqltypes.TypeJSON, Charset: collations.CollationBinaryID},
		{Name: "i", Type: sqltypes.Int64, Charset: collations.CollationBinaryID},
	})
	for _, expression := range []string{"coalesce(i, j) in (j, '1')", "coalesce(i, j) not in (j, '1')"} {
		parsed, err := venv.Parser().ParseExpr(expression)
		require.NoError(t, err)
		compiled, err := Translate(parsed, &Config{
			ResolveColumn: fields.Column,
			ResolveType:   fields.Type,
			Collation:     collations.CollationUtf8mb4ID,
			Environment:   venv,
		})
		require.NoError(t, err)
		env := NewExpressionEnv(t.Context(), nil, NewEmptyVCursor(venv, time.UTC))
		env.Row = []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.NULL}
		_, err = env.Evaluate(compiled)
		require.NoError(t, err)
		assert.Nil(t, compiled.IR().(*InExpr).declared.sets.Load(), expression)
	}
}

// TestTupleBindDeclaredClass pins the evaluation cost of an IN over a tuple
// bind: without a JSON value, it resolves no declared class for its left
// operand.
func TestTupleBindDeclaredClass(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := FieldResolver([]*querypb.Field{{Name: "i", Type: sqltypes.Int64}})
	parsed, err := venv.Parser().ParseExpr("coalesce(i, i) in ::vals")
	require.NoError(t, err)
	translated, err := Translate(parsed, &Config{
		ResolveColumn: fields.Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	})
	require.NoError(t, err)

	vals := &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{sqltypes.ValueToProto(sqltypes.NewInt64(1))}}
	env := NewExpressionEnv(t.Context(), map[string]*querypb.BindVariable{"vals": vals}, NewEmptyVCursor(venv, time.UTC))
	env.Row = []sqltypes.Value{sqltypes.NewInt64(1)}
	res, err := env.EvaluateAST(translated)
	require.NoError(t, err)
	require.Equal(t, `INT64(1)`, res.String())
	assert.Nil(t, translated.(*UntypedExpr).IR().(*InExpr).declared.sets.Load())
}

// TestNestedComparisonEvaluation pins the evaluation cost of nested BETWEEN,
// IN and simple CASE: resolving the declared classes of every level must not
// compile the innermost operand once per level.
func TestNestedComparisonEvaluation(t *testing.T) {
	lit := func(i int64) IR { return NewLiteralInt(i) }
	jsonLit := &Literal{inner: json.NewNumber("1", json.NumberTypeSigned)}

	testCases := []struct {
		name string
		nest func(inner IR) IR
	}{
		{"BETWEEN lower bound", func(inner IR) IR {
			return &BetweenExpr{Left: jsonLit, From: inner, To: lit(5), declared: &declaredClasses{}}
		}},
		{"IN list element", func(inner IR) IR {
			return &InExpr{
				Left:         lit(1),
				Right:        TupleExpr{inner, &nullOperand{}},
				PrefixJSON:   inJSONUnknown,
				JSONScanRHS:  2,
				JSONScanLate: []int{1, 2},
				declared:     &declaredClasses{},
			}
		}},
		{"simple CASE WHEN operand", func(inner IR) IR {
			when := &ComparisonExpr{Left: jsonLit, Right: inner, Op: compareCaseEQ{declaredWhen: &declaredClasses{}}}
			return &CaseExpr{cases: []WhenThen{{when: when, then: lit(1)}}, Else: lit(0)}
		}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			venv := vtenv.NewTestEnv()
			count := func(depth int) int {
				operand := &countingOperand{}
				var expr IR = operand
				for range depth {
					expr = tc.nest(expr)
				}
				res, err := expr.eval(EmptyExpressionEnv(venv))
				require.NoError(t, err)
				require.NotNil(t, res)
				return operand.compiles
			}

			assert.Equal(t, count(2), count(16), "compiles of the innermost operand")
		})
	}
}

// TestSimpleCaseBaseClasses pins the memory of a wide simple CASE: its WHENs
// share the declared classes of its base.
func TestSimpleCaseBaseClasses(t *testing.T) {
	venv := vtenv.NewTestEnv()
	fields := FieldResolver([]*querypb.Field{
		{Name: "j", Type: sqltypes.TypeJSON, Charset: collations.CollationBinaryID},
		{Name: "i", Type: sqltypes.Int64, Charset: collations.CollationBinaryID},
	})
	parsed, err := venv.Parser().ParseExpr("case coalesce(i, j) when coalesce(j, i) then 2 when j then 1 else 0 end")
	require.NoError(t, err)

	ast := astCompiler{cfg: &Config{
		ResolveColumn: fields.Column,
		Collation:     collations.CollationUtf8mb4ID,
		Environment:   venv,
	}}
	expr, err := ast.translateExpr(parsed)
	require.NoError(t, err)

	whens := expr.(*CaseExpr).cases
	first, second := whens[0].when.(cmpOperands), whens[1].when.(cmpOperands)
	require.NotNil(t, first.declaredClasses(0))
	assert.Same(t, first.declaredClasses(0), second.declaredClasses(0))
	assert.Len(t, first.declaredClasses(1).leaves, 2)
	assert.Nil(t, second.declaredClasses(1))

	// The cache of the base holds no class of a WHEN.
	env := NewExpressionEnv(t.Context(), nil, NewEmptyVCursor(venv, time.UTC))
	env.Fields = []*querypb.Field{{Type: sqltypes.TypeJSON}, {Type: sqltypes.Int64}}
	env.Row = []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`1`)), sqltypes.NULL}
	_, err = expr.eval(env)
	require.NoError(t, err)
	sets := first.declaredClasses(0).sets.Load()
	require.NotNil(t, sets)
	assert.Equal(t, []cmpClass{classString, classUnknown}, (*sets)[0].classes)
}

// TestNestedComparisonLeaves pins the leaves that evaluation resolves for
// every row: a comparison must not hold those under the comparisons nested
// in its operands.
func TestNestedComparisonLeaves(t *testing.T) {
	testCases := []struct {
		name string
		nest func(inner string) string
	}{
		{"BETWEEN left operand", func(inner string) string {
			return "(" + inner + ") between coalesce(j, i) and 5"
		}},
		{"BETWEEN lower bound", func(inner string) string {
			return "coalesce(j, i) between (" + inner + ") and 5"
		}},
		{"IN left operand", func(inner string) string {
			return "(" + inner + ") in (coalesce(j, i), 1)"
		}},
		{"IN list element", func(inner string) string {
			return "coalesce(j, i) in ((" + inner + "), 1)"
		}},
		{"simple CASE base operand", func(inner string) string {
			return "case " + inner + " when coalesce(j, i) then j else i end"
		}},
		{"simple CASE WHEN operand", func(inner string) string {
			return "case coalesce(j, i) when " + inner + " then j else i end"
		}},
	}

	venv := vtenv.NewTestEnv()
	fields := FieldResolver([]*querypb.Field{
		{Name: "j", Type: sqltypes.TypeJSON, Charset: collations.CollationBinaryID},
		{Name: "i", Type: sqltypes.Int64, Charset: collations.CollationBinaryID},
	})

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			count := func(depth int) int {
				expression := "i"
				for range depth {
					expression = tc.nest(expression)
				}
				parsed, err := venv.Parser().ParseExpr(expression)
				require.NoError(t, err)

				ast := astCompiler{cfg: &Config{
					ResolveColumn: fields.Column,
					Collation:     collations.CollationUtf8mb4ID,
					Environment:   venv,
				}}
				expr, err := ast.translateExpr(parsed)
				require.NoError(t, err)

				if simple, ok := expr.(*CaseExpr); ok {
					expr = simple.cases[0].when
				}
				ops := expr.(cmpOperands)
				leaves := 0
				for k := range ops.cmpOperandCount() {
					if declared := ops.declaredClasses(k); declared != nil {
						leaves += len(declared.leaves)
					}
				}
				return leaves
			}

			assert.Equal(t, count(2), count(16), "leaves of the outermost comparison")
		})
	}
}
