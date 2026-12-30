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

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

// TestRegexpNullArgumentWithBadPattern checks that MySQL checks the arguments
// of a regexp function before it looks for NULL: the return option of
// REGEXP_INSTR first, then the match type and then the pattern, so a bad one is
// an error even when another argument, or the pattern, is NULL. A NULL match
// type is still NULL, and so is a NULL pattern with a valid match type. The
// expected results come from MySQL 8.4.
func TestRegexpNullArgumentWithBadPattern(t *testing.T) {
	// MySQL 8.4 fails with ER_REGEXP_MISSING_CLOSE_BRACKET (3696),
	// ER_REGEXP_ILLEGAL_ARGUMENT (3685), for a bad match type with
	// ER_WRONG_ARGUMENTS (1210), and for a pattern or a replacement that
	// overflows with ER_DATA_OUT_OF_RANGE (1690).
	const (
		errBracket = vterrors.RegexpMissingCloseBracket
		errIllegal = vterrors.RegexpIllegalArgument
		errWrong   = vterrors.WrongArguments
		errRange   = vterrors.DataOutOfRange
	)
	null := sqltypes.NullBindVariable
	notJSON := sqltypes.StringBindVariable("not json")
	testCases := []struct {
		expr   string
		s, p   *querypb.BindVariable
		r      *querypb.BindVariable
		result string
		err    vterrors.State
		msg    string
		vmOnly bool
	}{
		{expr: `:s REGEXP :p`, s: null, p: sqltypes.StringBindVariable("["), err: errBracket},
		{expr: `:s NOT REGEXP :p`, s: null, p: sqltypes.StringBindVariable("["), err: errBracket},
		{expr: `:s REGEXP :p`, s: null, p: sqltypes.StringBindVariable(""), err: errIllegal},
		{expr: `:s REGEXP '['`, s: null, err: errBracket},
		{expr: `REGEXP_LIKE(:s, :p, 'i')`, s: null, p: sqltypes.StringBindVariable("["), err: errBracket},
		{expr: `REGEXP_INSTR(:s, :p)`, s: null, p: sqltypes.StringBindVariable("["), err: errBracket},
		{expr: `REGEXP_INSTR('dog', '[', :s)`, s: null, err: errBracket},
		{expr: `REGEXP_INSTR('dog', '[', 1, :s)`, s: null, err: errBracket},
		{expr: `REGEXP_INSTR('dog', '[', 1, 1, :s)`, s: null, err: errBracket},
		{expr: `REGEXP_SUBSTR(:s, '[', 1, 1, 'i')`, s: null, err: errBracket},
		{expr: `REGEXP_SUBSTR('dog cat dog', '[', :s, 1, 'i')`, s: null, err: errBracket},
		{expr: `REGEXP_SUBSTR('dog cat dog', '[', 1, :s, 'i')`, s: null, err: errBracket},
		{expr: `REGEXP_REPLACE(:s, '[', 'bar', 1, 1, 'i')`, s: null, err: errBracket},
		{expr: `REGEXP_REPLACE('dog cat dog', '[', :s, 1, 1, 'i')`, s: null, err: errBracket},
		{expr: `REGEXP_REPLACE('dog cat dog', '[', 'bar', :s, 1, 'i')`, s: null, err: errBracket},
		{expr: `REGEXP_REPLACE('dog cat dog', '[', 'bar', 1, :s, 'i')`, s: null, err: errBracket},
		{expr: `REGEXP_REPLACE(:s, :p, 'bar')`, s: null, p: sqltypes.StringBindVariable("["), err: errBracket},

		// A bad match type is reported before the NULL result, and before a
		// bad pattern.
		{expr: `REGEXP_LIKE(:s, 'a', 'x')`, s: null, err: errWrong},
		{expr: `REGEXP_INSTR(:s, 'a', 1, 1, 1, 'x')`, s: null, err: errWrong},
		{expr: `REGEXP_INSTR(:s, '[', 1, 1, 1, 'x')`, s: null, err: errWrong},
		{expr: `REGEXP_SUBSTR(:s, 'a', 1, 1, 'x')`, s: null, err: errWrong},
		{expr: `REGEXP_REPLACE(:s, 'DOG', 'bar', 1, 1, 0)`, s: null, err: errWrong},

		// A bad match type is reported for a NULL pattern too.
		{expr: `REGEXP_LIKE(:s, :p, 'x')`, s: sqltypes.StringBindVariable("a"), p: null, err: errWrong},
		{expr: `REGEXP_LIKE(:s, :p, 'x')`, s: null, p: null, err: errWrong},
		{expr: `REGEXP_LIKE('a', :p, :r)`, s: null, p: null, r: sqltypes.StringBindVariable("x"), err: errWrong},
		{expr: `REGEXP_INSTR('a', :p, 1, 1, 0, 'x')`, s: null, p: null, err: errWrong},
		{expr: `REGEXP_SUBSTR('a', :p, 1, 1, 'x')`, s: null, p: null, err: errWrong},
		{expr: `REGEXP_REPLACE('a', :p, 'b', 1, 0, 'x')`, s: null, p: null, err: errWrong},
		{expr: `REGEXP_LIKE('a', :p, 'x')`, s: null, p: sqltypes.StringBindVariable("["), err: errWrong},

		// The return option of REGEXP_INSTR is checked before everything else:
		// a NULL argument, the match type, the pattern, the position and an
		// empty subject.
		{expr: `REGEXP_INSTR(:s, 'a', 1, 1, 5)`, s: null, err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR('a', :p, 1, 1, 5)`, s: null, p: null, err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR('a', 'a', 1, :s, 5)`, s: null, err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR(:s, 'a', 1, 1, :r)`, s: null, r: sqltypes.Int64BindVariable(5), err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR('a', 'a', 1, 1, :r, NULL)`, s: null, r: sqltypes.Int64BindVariable(5), err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR('a', 'a', 1, 1, :r, :s)`, s: null, r: sqltypes.Int64BindVariable(5), err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR(:s, '[', 1, 1, 5, 'i')`, s: null, err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR('a', :p, 1, 1, 5)`, s: null, p: sqltypes.StringBindVariable("["), err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR('a', '[', 1, 1, :r)`, s: null, r: sqltypes.Int64BindVariable(5), err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR(:s, 'a', 1, 1, :r, 'x')`, s: sqltypes.StringBindVariable("a"), r: sqltypes.Int64BindVariable(5), err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR(:s, 'a', 1, 1, 5, 'x')`, s: null, err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR(:s, 'a', 0, 1, :r)`, s: sqltypes.StringBindVariable("abc"), r: sqltypes.Int64BindVariable(5), err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR(:s, 'a', 1, 1, :r)`, s: sqltypes.StringBindVariable(""), r: sqltypes.Int64BindVariable(5), err: errWrong, msg: "return_option"},
		{expr: `REGEXP_INSTR('a', '[', 1, 1, :r)`, s: null, r: null, err: errBracket},
		{expr: `REGEXP_INSTR(:s, 'a', 1, 1, :r, 'i')`, s: sqltypes.StringBindVariable("a"), r: sqltypes.Int64BindVariable(1), result: `INT64(2)`},

		// They are checked too when the position is just past the end of the
		// subject.
		{expr: `REGEXP_SUBSTR(:s, 'b', 1, 1, 'x')`, s: sqltypes.StringBindVariable(""), err: errWrong},
		{expr: `REGEXP_SUBSTR(:s, 'b', 4, 1, 'x')`, s: sqltypes.StringBindVariable("abc"), err: errWrong},
		{expr: `REGEXP_SUBSTR(:s, :p, 1, 1, 'i')`, s: sqltypes.StringBindVariable(""), p: sqltypes.StringBindVariable("["), err: errBracket},
		{expr: `REGEXP_SUBSTR(:s, :p, 1, 1, 'i')`, s: sqltypes.StringBindVariable(""), p: sqltypes.StringBindVariable("b"), result: `NULL`},
		{expr: `REGEXP_REPLACE(:s, 'b', 'X', 1, 1, 'x')`, s: sqltypes.StringBindVariable(""), err: errWrong},
		{expr: `REGEXP_REPLACE(:s, 'b', 'X', 4, 1, 'x')`, s: sqltypes.StringBindVariable("abc"), err: errWrong},
		{expr: `REGEXP_REPLACE(:s, :p, 'X', 1)`, s: sqltypes.StringBindVariable(""), p: sqltypes.StringBindVariable("["), err: errBracket},
		{expr: `REGEXP_REPLACE(:s, :p, 'X', 4)`, s: sqltypes.StringBindVariable("abc"), p: sqltypes.StringBindVariable("b"), result: `TEXT("abc")`},

		{expr: `REGEXP_SUBSTR(:s, 'b', 4)`, s: sqltypes.StringBindVariable("abc"), result: `NULL`},

		// REGEXP_SUBSTR finds an empty match in an empty subject, but
		// REGEXP_REPLACE does not change an empty subject.
		{expr: `REGEXP_SUBSTR(:s, '$')`, s: sqltypes.StringBindVariable(""), result: `VARCHAR("")`},
		{expr: `REGEXP_SUBSTR(:s, :p)`, s: sqltypes.StringBindVariable(""), p: sqltypes.StringBindVariable("$"), result: `VARCHAR("")`},
		{expr: `REGEXP_REPLACE(:s, '$', 'X')`, s: sqltypes.StringBindVariable(""), result: `TEXT("")`},
		{expr: `REGEXP_REPLACE(:s, :p, 'X')`, s: sqltypes.StringBindVariable(""), p: sqltypes.StringBindVariable("$"), result: `TEXT("")`},
		{expr: `REGEXP_REPLACE(:s, :p, 'X', 1)`, s: sqltypes.StringBindVariable(""), p: sqltypes.StringBindVariable("$"), result: `TEXT("")`},
		{expr: `REGEXP_REPLACE(:s, '$', 'X', 1, 1)`, s: sqltypes.StringBindVariable(""), result: `TEXT("")`},

		// These patterns do not match at the end of a subject that is not empty.
		// The interpreter matches only the text after the position, so it still
		// finds an empty match there.
		{expr: `REGEXP_SUBSTR(:s, '^', 4)`, s: sqltypes.StringBindVariable("abc"), result: `NULL`, vmOnly: true},
		{expr: `REGEXP_REPLACE(:s, '^', 'X', 4)`, s: sqltypes.StringBindVariable("abc"), result: `TEXT("abc")`, vmOnly: true},
		{expr: `REGEXP_SUBSTR(:s, '\\B', 4)`, s: sqltypes.StringBindVariable("abc"), result: `NULL`, vmOnly: true},
		{expr: `REGEXP_REPLACE(:s, '\\B', 'X', 4)`, s: sqltypes.StringBindVariable("abc"), result: `TEXT("abc")`, vmOnly: true},
		{expr: `REGEXP_SUBSTR(:s, '\\G', 4)`, s: sqltypes.StringBindVariable("abc"), result: `NULL`, vmOnly: true},
		{expr: `REGEXP_REPLACE(:s, '\\G', 'X', 4)`, s: sqltypes.StringBindVariable("abc"), result: `TEXT("abc")`, vmOnly: true},
		{expr: `REGEXP_SUBSTR(:s, '^$', 4)`, s: sqltypes.StringBindVariable("abc"), result: `NULL`, vmOnly: true},
		{expr: `REGEXP_REPLACE(:s, '^$', 'X', 4)`, s: sqltypes.StringBindVariable("abc"), result: `TEXT("abc")`, vmOnly: true},
		{expr: `REGEXP_SUBSTR(:s, :p, 4)`, s: sqltypes.StringBindVariable("abc"), p: sqltypes.StringBindVariable("^"), result: `NULL`, vmOnly: true},
		{expr: `REGEXP_REPLACE(:s, :p, 'X', 4)`, s: sqltypes.StringBindVariable("abc"), p: sqltypes.StringBindVariable("^"), result: `TEXT("abc")`, vmOnly: true},
		{expr: `REGEXP_SUBSTR(:s, :p, 4)`, s: sqltypes.StringBindVariable("abc"), p: sqltypes.StringBindVariable("\\B"), result: `NULL`, vmOnly: true},
		{expr: `REGEXP_REPLACE(:s, :p, 'X', 4)`, s: sqltypes.StringBindVariable("abc"), p: sqltypes.StringBindVariable("\\B"), result: `TEXT("abc")`, vmOnly: true},

		// A pattern that compiles, or a NULL pattern or match type, gives NULL.
		{expr: `:s REGEXP :p`, s: null, p: sqltypes.StringBindVariable("a"), result: `NULL`},
		{expr: `:s REGEXP 'a'`, s: null, result: `NULL`},
		{expr: `:s REGEXP :p`, s: sqltypes.StringBindVariable("a"), p: null, result: `NULL`},
		{expr: `:s REGEXP :p`, s: null, p: null, result: `NULL`},
		{expr: `:s NOT REGEXP :p`, s: null, p: null, result: `NULL`},
		{expr: `REGEXP_LIKE(:s, :p)`, s: null, p: null, result: `NULL`},
		{expr: `REGEXP_LIKE(:s, :p, 'i')`, s: null, p: null, result: `NULL`},
		{expr: `REGEXP_LIKE(:s, :p, :r)`, s: null, p: null, r: sqltypes.StringBindVariable("i"), result: `NULL`},
		{expr: `REGEXP_LIKE('a', :p, 'i')`, s: null, p: null, result: `NULL`},
		{expr: `REGEXP_INSTR('a', :p, 1, 1, 1, :s)`, s: null, p: sqltypes.StringBindVariable("["), result: `NULL`},
		{expr: `REGEXP_INSTR(:s, :p, NULL)`, s: null, p: null, result: `NULL`},
		{expr: `REGEXP_INSTR(:s, :p, :r)`, s: null, p: null, r: null, result: `NULL`},
		{expr: `REGEXP_SUBSTR(:s, :p, 1, NULL, 'i')`, s: null, p: null, result: `NULL`},
		{expr: `REGEXP_REPLACE(:s, :p, 'x')`, s: null, p: null, result: `NULL`},
		{expr: `REGEXP_REPLACE(:s, :p, :r)`, s: null, p: null, r: null, result: `NULL`},
		{expr: `REGEXP_REPLACE(:s, :p, :r, 1, 1, 'i')`, s: null, p: null, r: null, result: `NULL`},
		{expr: `REGEXP_LIKE(:s, '[', NULL)`, s: null, result: `NULL`},
		{expr: `REGEXP_INSTR('dog', 'o', :s)`, s: null, result: `NULL`},
		{expr: `REGEXP_SUBSTR('dog cat dog', 'dog', 1, :s)`, s: null, result: `NULL`},
		{expr: `REGEXP_REPLACE(:s, 'DOG', 'bar', 1, 1, 'i')`, s: null, result: `NULL`},
		{expr: `REGEXP_REPLACE('dog cat dog', :p, 'bar', 1, :s)`, s: null, p: sqltypes.StringBindVariable("dog"), result: `NULL`},
		{expr: `REGEXP_REPLACE('dog cat dog', 'dog', 'bar', :s)`, s: null, result: `NULL`},

		// MySQL evaluates the match type before the pattern and the replacement,
		// so a NULL match type gives NULL when evaluating them fails.
		{expr: `REGEXP_LIKE(:s, CAST(:p AS JSON), NULL)`, s: null, p: notJSON, result: `NULL`},
		{expr: `REGEXP_LIKE(:s, CAST(:p AS JSON), :s)`, s: null, p: notJSON, result: `NULL`},
		{expr: `REGEXP_LIKE('a', CAST(:p AS JSON), :s)`, s: null, p: notJSON, result: `NULL`},
		{expr: `REGEXP_INSTR(:s, CAST(:p AS JSON), 1, 1, 0, :s)`, s: null, p: notJSON, result: `NULL`},
		{expr: `REGEXP_SUBSTR(:s, CAST(:p AS JSON), 1, 1, :s)`, s: null, p: notJSON, result: `NULL`},
		{expr: `REGEXP_REPLACE(:s, CAST(:p AS JSON), 'x', 1, 1, :s)`, s: null, p: notJSON, result: `NULL`},
		{expr: `REGEXP_REPLACE(:s, 'a', CAST(:p AS JSON), 1, 1, :s)`, s: null, p: notJSON, result: `NULL`},
		{expr: `REGEXP_LIKE(:s, :p + 9223372036854775807)`, s: null, p: sqltypes.Int64BindVariable(1), err: errRange},
		{expr: `REGEXP_LIKE(:s, :p + 9223372036854775807, 'i')`, s: null, p: sqltypes.Int64BindVariable(1), err: errRange},
		{expr: `REGEXP_INSTR(:s, :p + 9223372036854775807, 1, 1, 0, 'i')`, s: null, p: sqltypes.Int64BindVariable(1), err: errRange},
		{expr: `REGEXP_SUBSTR(:s, :p + 9223372036854775807, 1, 1, 'i')`, s: null, p: sqltypes.Int64BindVariable(1), err: errRange},
		{expr: `REGEXP_REPLACE(:s, :p + 9223372036854775807, 'x', 1, 1, 'i')`, s: null, p: sqltypes.Int64BindVariable(1), err: errRange},
		{expr: `REGEXP_REPLACE(:s, 'a', :p + 9223372036854775807, 1, 1, 'i')`, s: null, p: sqltypes.Int64BindVariable(1), err: errRange},
		{expr: `REGEXP_INSTR(:s, CAST(:p AS JSON), 1, 1, 5, :s)`, s: null, p: notJSON, err: errWrong, msg: "return_option"},

		// Without a NULL argument the results do not change.
		{expr: `:s REGEXP :p`, s: sqltypes.StringBindVariable("abc"), p: sqltypes.StringBindVariable("b"), result: `INT64(1)`},
		{expr: `REGEXP_INSTR('dog', 'o', :s)`, s: sqltypes.Int64BindVariable(1), result: `INT64(2)`},
		{expr: `REGEXP_SUBSTR('dog cat dog', 'dog', 1, :s)`, s: sqltypes.Int64BindVariable(2), result: `VARCHAR("dog")`},
		{expr: `REGEXP_REPLACE(:s, 'DOG', 'bar', 1, 1, 'i')`, s: sqltypes.StringBindVariable("dog cat dog"), result: `TEXT("bar cat dog")`},
	}

	check := func(t *testing.T, want string, wantErr vterrors.State, wantMsg string, res evalengine.EvalResult, err error) {
		t.Helper()
		if wantErr != vterrors.Undefined {
			require.Error(t, err)
			require.Equal(t, wantErr, vterrors.ErrState(err), err.Error())
			require.ErrorContains(t, err, wantMsg)
			return
		}
		require.NoError(t, err)
		require.Equal(t, want, res.String())
	}

	venv := vtenv.NewTestEnv()
	for _, tc := range testCases {
		t.Run(tc.expr, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expr)
			require.NoError(t, err)

			translated, err := evalengine.Translate(expr, &evalengine.Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)
			untyped, ok := translated.(*evalengine.UntypedExpr)
			require.True(t, ok)

			bv := map[string]*querypb.BindVariable{"s": tc.s}
			if tc.p != nil {
				bv["p"] = tc.p
			}
			if tc.r != nil {
				bv["r"] = tc.r
			}
			env := evalengine.NewExpressionEnv(t.Context(), bv, evalengine.NewEmptyVCursor(venv, nil))

			if !tc.vmOnly {
				interpreted, err := env.EvaluateAST(untyped)
				check(t, tc.result, tc.err, tc.msg, interpreted, err)
			}

			program, err := untyped.Compile(env)
			require.NoError(t, err)
			evaluated, err := env.EvaluateVM(program)
			check(t, tc.result, tc.err, tc.msg, evaluated, err)
		})
	}
}
