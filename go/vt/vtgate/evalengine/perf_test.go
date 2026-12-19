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

package evalengine_test

import (
	"testing"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

func BenchmarkCompilerExpressions(b *testing.B) {
	testCases := []struct {
		name       string
		expression string
		values     []sqltypes.Value
	}{
		{"complex_arith", "((23 + column0) * 4.0e0) = ((column1 / 3.33e0) * 100)", []sqltypes.Value{sqltypes.NewInt64(666), sqltypes.NewUint64(420)}},
		{"comparison_i64", "column0 = 12", []sqltypes.Value{sqltypes.NewInt64(666)}},
		{"comparison_u64", "column0 = 12", []sqltypes.Value{sqltypes.NewUint64(666)}},
		{"comparison_dec", "column0 = 12", []sqltypes.Value{sqltypes.NewDecimal("420")}},
		{"comparison_f", "column0 = 12", []sqltypes.Value{sqltypes.NewFloat64(420.0)}},
		{"json_literal_small", "column0 = cast('[1, 2, 3]' as json)", []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`))}},
		{"case_neg_branch", "CASE WHEN column0 THEN column0 ELSE -column0 END", []sqltypes.Value{sqltypes.NewInt64(1)}},
		{"case_three_neg_branches", "CASE WHEN column0 = 1 THEN column0 WHEN column0 = 2 THEN -column0 WHEN column0 = 3 THEN -column0 ELSE -column0 END", []sqltypes.Value{sqltypes.NewInt64(1)}},
		{"coalesce_neg_arg", "COALESCE(column0, -column0)", []sqltypes.Value{sqltypes.NewInt64(1)}},
		{"json_literal_nested", `column0 = cast('{"a": [1, 2, {"b": ["x", 4.5, true]}], "c": "foo bar baz", "d": {"e": [6, 7, 8, 9]}}' as json)`, []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`{"a": 1}`))}},
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		expr, err := venv.Parser().ParseExpr(tc.expression)
		if err != nil {
			b.Fatal(err)
		}

		fields := evalengine.FieldResolver(makeFields(tc.values))
		cfg := &evalengine.Config{
			ResolveColumn: fields.Column,
			ResolveType:   fields.Type,
			Collation:     collations.CollationUtf8mb4ID,
			Environment:   venv,
		}

		translated, err := evalengine.Translate(expr, cfg)
		if err != nil {
			b.Fatal(err)
		}

		b.Run(tc.name+"/eval=ast", func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()

			var env evalengine.ExpressionEnv
			env.Row = tc.values
			for n := 0; n < b.N; n++ {
				_, _ = env.EvaluateAST(translated)
			}
		})

		b.Run(tc.name+"/eval=vm", func(b *testing.B) {
			compiled := translated.(*evalengine.CompiledExpr)

			b.ResetTimer()
			b.ReportAllocs()

			var env evalengine.ExpressionEnv
			env.Row = tc.values
			for n := 0; n < b.N; n++ {
				_, _ = env.EvaluateVM(compiled)
			}
		})
	}
}
