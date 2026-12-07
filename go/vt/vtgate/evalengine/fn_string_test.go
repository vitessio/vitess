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

package evalengine

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
)

// TestPadPreservesRow tests that LPAD and RPAD leave the input row untouched.
// The values of a row share one buffer, so every value but the last is followed
// in memory by the next one: padding that grew its operand in place would write
// over the column that comes after it.
func TestPadPreservesRow(t *testing.T) {
	venv := vtenv.NewTestEnv()
	coll := collations.MySQL8().DefaultConnectionCharset()
	fields := []*querypb.Field{
		{Name: "l", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID},
		{Name: "r", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID},
	}
	resolver := FieldResolver(fields)

	testCases := []struct {
		expression string
		result     string
	}{
		{expression: `rpad(l, 4, 'x')`, result: "ABxx"},
		{expression: `rpad(l, 5, 'xy')`, result: "ABxyx"},
		{expression: `lpad(l, 4, 'x')`, result: "xxAB"},
		{expression: `lpad(l, 5, 'xy')`, result: "xyxAB"},
	}

	for _, tc := range testCases {
		t.Run(tc.expression, func(t *testing.T) {
			astExpr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			translated, err := Translate(astExpr, &Config{
				ResolveColumn: resolver.Column,
				ResolveType:   resolver.Type,
				Collation:     coll,
				Environment:   venv,
			})
			require.NoError(t, err)

			// A row as it arrives from a shard: one buffer holding every value,
			// so "AB" is backed by spare capacity that runs into "CD".
			newEnv := func() *ExpressionEnv {
				env := NewExpressionEnv(t.Context(), nil, NewEmptyVCursor(venv, time.Local))
				env.Row = sqltypes.MakeRowTrusted(fields, &querypb.Row{
					Lengths: []int64{2, 2},
					Values:  []byte("ABCD"),
				})
				return env
			}

			t.Run("compiled", func(t *testing.T) {
				env := newEnv()
				require.IsType(t, &CompiledExpr{}, translated)

				res, err := env.Evaluate(translated)
				require.NoError(t, err)

				require.Equal(t, tc.result, res.Value(coll).ToString())
				require.Equal(t, "AB", env.Row[0].ToString())
				require.Equal(t, "CD", env.Row[1].ToString())
			})

			t.Run("interpreted", func(t *testing.T) {
				env := newEnv()

				res, err := env.EvaluateAST(translated)
				require.NoError(t, err)

				require.Equal(t, tc.result, res.Value(coll).ToString())
				require.Equal(t, "AB", env.Row[0].ToString())
				require.Equal(t, "CD", env.Row[1].ToString())
			})
		})
	}
}

func TestReverseAndOrdOnMalformedInput(t *testing.T) {
	collation := collations.TypedCollation{
		Collation: collations.MySQL8().LookupByName("utf16_general_ci"),
	}
	input := newEvalText([]byte{0xD8, 0x00, 0x00, 0x31}, collation)

	require.Equal(t, []byte{0x00, 0x31, 0xD8, 0x00}, reverse(input))
	require.Equal(t, int64(0xD800), charOrd(input.bytes, collation.Collation))
}

// TestChangeCaseNumericRepertoire checks that the text LOWER and UPPER make out
// of a number or a date keeps the ASCII repertoire, as it does in MySQL, in
// both the interpreter and the compiler. A Unicode repertoire makes a merge with
// text in another character set fail where it did not before.
func TestChangeCaseNumericRepertoire(t *testing.T) {
	venv := vtenv.NewTestEnv()

	for _, expression := range []string{`LOWER(1)`, `UPPER(1e20)`, `LOWER(DATE '2020-01-02')`} {
		t.Run(expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(expression)
			require.NoError(t, err)
			converted, err := Translate(expr, &Config{
				Collation:         collations.ID(8), // latin1_swedish_ci
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)

			env := EmptyExpressionEnv(venv)
			want := collations.TypedCollation{
				Collation:    8,
				Coercibility: collations.CoerceCoercible,
				Repertoire:   collations.RepertoireASCII,
			}

			ast, err := env.EvaluateAST(converted)
			require.NoError(t, err)
			require.Equal(t, want, ast.v.(*evalBytes).col, "bad collation from eval engine")

			vm, err := env.EvaluateVM(converted.(*CompiledExpr))
			require.NoError(t, err)
			require.Equal(t, want, vm.v.(*evalBytes).col, "bad collation from compiler")
		})
	}
}

// TestChangeCaseEnumSetCollation checks that LOWER and UPPER change the case of
// an ENUM or SET label in the character set of its column, not in the
// connection character set, and keep the collation of the column on the result,
// in both the interpreter and the compiler, for a column the planner has a type
// for and for one it has none for. A collation of utf8mb4 or utf8mb3 without a
// case mapping of its own changes the case as MySQL does, instead of failing.
func TestChangeCaseEnumSetCollation(t *testing.T) {
	venv := vtenv.NewTestEnv()

	for _, tc := range []struct {
		name       string
		typ        sqltypes.Type
		collation  collations.ID
		expression string
		in, out    string
		// err is the error of both paths, when the case cannot be changed
		err string
	}{
		// 0xC9 is E acute and 0xE9 is e acute in latin1, and neither is valid utf8mb4.
		{"enum lower", sqltypes.Enum, 8, `LOWER(column0)`, "\xC9A", "\xE9a", ""},
		{"enum upper", sqltypes.Enum, 8, `UPPER(column0)`, "\xE9a", "\xC9A", ""},
		{"set lower", sqltypes.Set, 8, `LOWER(column0)`, "\xC9A,B", "\xE9a,b", ""},
		{"set upper", sqltypes.Set, 8, `UPPER(column0)`, "\xE9a,b", "\xC9A,B", ""},
		// utf8mb4_general_ci and utf8mb3_general_ci have no case mapping of their own
		{"set upper utf8mb4_general_ci", sqltypes.Set, 45, `UPPER(column0)`, "ab,c", "AB,C", ""},
		{"enum lower utf8mb3_general_ci", sqltypes.Enum, 33, `LOWER(column0)`, "AB", "ab", ""},
		// the mapping is MySQL's unicase table, not Go's: U+0180 has no upper case in it
		{"enum upper utf8mb4_general_ci non-ASCII", sqltypes.Enum, 45, `UPPER(column0)`, "ƀé", "ƀÉ", ""},
		{"set lower utf8mb3_general_ci non-ASCII", sqltypes.Set, 33, `LOWER(column0)`, "É,ƀ", "é,ƀ", ""},
		// MySQL has case mappings of its own for these collations, which the unicase
		// table is not: there is none to use here, as for a VARCHAR
		{"enum upper utf8mb4_unicode_520_ci", sqltypes.Enum, 246, `UPPER(column0)`, "ƀ", "", "not implemented"},
		{"enum lower utf8mb4_turkish_ci", sqltypes.Enum, 233, `LOWER(column0)`, "I", "", "not implemented"},
		{"set upper utf8mb3_unicode_520_ci", sqltypes.Set, 214, `UPPER(column0)`, "ƀ,ⱥ", "", "not implemented"},
		{"set lower utf8mb3_turkish_ci", sqltypes.Set, 201, `LOWER(column0)`, "I,i", "", "not implemented"},
		// big5_chinese_ci is a known collation that Vitess does not support
		{"enum upper unsupported collation", sqltypes.Enum, 1, `UPPER(column0)`, "a", "", "not implemented"},
		{"set lower unsupported collation", sqltypes.Set, 1, `LOWER(column0)`, "A", "", "not implemented"},
		// the _bin collations of the other Unicode character sets have no mapping
		{"enum upper utf16_bin", sqltypes.Enum, 55, `UPPER(column0)`, "\x00a", "", "not implemented"},
		{"set lower utf32_bin", sqltypes.Set, 61, `LOWER(column0)`, "\x00\x00\x00A", "", "not implemented"},
		{"enum upper utf8mb3_bin", sqltypes.Enum, 83, `UPPER(column0)`, "ab", "AB", ""},
		{"enum upper utf8mb4_bin", sqltypes.Enum, 46, `UPPER(column0)`, "ab", "AB", ""},
		// the table is for UTF-8 text, not for the UTF-16 bytes of these labels
		{"enum upper utf16_general_ci", sqltypes.Enum, 54, `UPPER(column0)`, "\x00a", "", "not implemented"},
		{"set lower utf16_general_ci", sqltypes.Set, 54, `LOWER(column0)`, "\x00A", "", "not implemented"},
	} {
		for _, typed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/typed=%v", tc.name, typed), func(t *testing.T) {
				fields := FieldResolver{{Name: "column0", Type: tc.typ, Charset: uint32(tc.collation)}}
				expr, err := venv.Parser().ParseExpr(tc.expression)
				require.NoError(t, err)
				cfg := &Config{
					ResolveColumn:     fields.Column,
					Collation:         collations.CollationUtf8mb4ID,
					Environment:       venv,
					NoConstantFolding: true,
				}
				if typed {
					cfg.ResolveType = fields.Type
				}
				converted, err := Translate(expr, cfg)
				require.NoError(t, err)

				env := EmptyExpressionEnv(venv)
				env.Fields = fields
				env.Row = []sqltypes.Value{sqltypes.MakeTrusted(tc.typ, []byte(tc.in))}
				want := collations.TypedCollation{
					Collation:    tc.collation,
					Coercibility: collations.CoerceCoercible,
					Repertoire:   collations.RepertoireUnicode,
				}

				ast, err := env.EvaluateAST(converted)
				if tc.err != "" {
					require.ErrorContains(t, err, tc.err, "bad error from eval engine")
				} else {
					require.NoError(t, err)
					require.Equal(t, tc.out, string(ast.v.(*evalBytes).bytes), "bad value from eval engine")
					require.Equal(t, want, ast.v.(*evalBytes).col, "bad collation from eval engine")
				}

				// An expression that could not be typed ahead of time is compiled
				// with the types of the row.
				if untyped, ok := converted.(*UntypedExpr); ok {
					converted, err = untyped.Compile(env)
					require.NoError(t, err)
				}
				require.IsType(t, &CompiledExpr{}, converted)
				vm, err := env.EvaluateVM(converted.(*CompiledExpr))
				if tc.err != "" {
					require.ErrorContains(t, err, tc.err, "bad error from compiler")
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.out, string(vm.v.(*evalBytes).bytes), "bad value from compiler")
				require.Equal(t, want, vm.v.(*evalBytes).col, "bad collation from compiler")
			})
		}
	}
}

// TestChangeCaseCastHexLiteral checks that LOWER and UPPER of a hex or bit
// literal that was cast to another type follow the conversion of that type: the
// cast keeps the literal flag of its argument, which only holds for a binary
// value. It checks the type of the result, the one the compiler computes and the
// one of the value, as well as its bytes.
func TestChangeCaseCastHexLiteral(t *testing.T) {
	venv := vtenv.NewTestEnv()

	for _, tc := range []struct {
		expression string
		typ        sqltypes.Type
		want       string
	}{
		{`LOWER(CAST(0x31 AS SIGNED))`, sqltypes.VarChar, "49"},
		{`UPPER(CAST(0x31 AS UNSIGNED))`, sqltypes.VarChar, "49"},
		{`LOWER(CAST(0x41 AS CHAR))`, sqltypes.VarChar, "a"},
		{`UPPER(CAST(0x61 AS CHAR))`, sqltypes.VarChar, "A"},
		{`LOWER(CAST(b'1000001' AS SIGNED))`, sqltypes.VarChar, "65"},
		{`LOWER(0x41)`, sqltypes.VarBinary, "A"},
	} {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			cfg := &Config{
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			}
			compiled, err := Translate(expr, cfg)
			require.NoError(t, err)
			cfg.NoCompilation = true
			interpreted, err := Translate(expr, cfg)
			require.NoError(t, err)

			env := EmptyExpressionEnv(venv)
			ast, err := env.EvaluateAST(interpreted)
			require.NoError(t, err)
			vm, err := env.Evaluate(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(ast.v.ToRawBytes()), "bad value from eval engine")
			require.Equal(t, tc.want, string(vm.v.ToRawBytes()), "bad value from compiler")

			// the type of the value
			require.Equal(t, tc.typ, ast.v.(*evalBytes).SQLType(), "bad type from eval engine")
			require.Equal(t, tc.typ, vm.v.(*evalBytes).SQLType(), "bad type from compiler")

			// and the static type the compiler computes for the expression
			static, err := env.TypeOf(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.typ, static.Type(), "bad static type from compiler")
		})
	}
}

// TestChangeCaseEnumSetPlannerType checks that LOWER and UPPER change the case of
// an ENUM or SET column typed the way the planner types it: with the binary
// collation, because the schema does not give a collation for these types, and
// with no fields in the environment, as Filter evaluates it. The labels reach
// VTGate in the connection character set, so they are text in the connection
// collation, as before the columns had a collation.
func TestChangeCaseEnumSetPlannerType(t *testing.T) {
	venv := vtenv.NewTestEnv()

	for _, tc := range []struct {
		name       string
		typ        sqltypes.Type
		collation  collations.ID
		expression string
		in, out    string
	}{
		{"enum lower", sqltypes.Enum, collations.CollationBinaryID, `LOWER(column0)`, "ACTIVE", "active"},
		{"enum compare", sqltypes.Enum, collations.CollationBinaryID, `LOWER(column0) = 'active'`, "ACTIVE", "INT64(1)"},
		{"set upper", sqltypes.Set, collations.CollationBinaryID, `UPPER(column0)`, "a,b", "A,B"},
		{"enum lower unknown collation", sqltypes.Enum, collations.Unknown, `LOWER(column0)`, "ACTIVE", "active"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			typ := NewTypeEx(tc.typ, tc.collation, false, 0, 0, nil)
			cfg := &Config{
				ResolveColumn:     func(*sqlparser.ColName) (int, error) { return 0, nil },
				ResolveType:       func(sqlparser.Expr) (Type, bool) { return typ, true },
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			}
			compiled, err := Translate(expr, cfg)
			require.NoError(t, err)
			cfg.NoCompilation = true
			interpreted, err := Translate(expr, cfg)
			require.NoError(t, err)

			env := EmptyExpressionEnv(venv)
			env.Row = []sqltypes.Value{sqltypes.MakeTrusted(tc.typ, []byte(tc.in))}

			for name, run := range map[string]func() (EvalResult, error){
				"eval engine": func() (EvalResult, error) { return env.EvaluateAST(interpreted) },
				"compiler":    func() (EvalResult, error) { return env.Evaluate(compiled) },
			} {
				res, err := run()
				require.NoError(t, err, name)
				if tc.out == "INT64(1)" {
					require.Equal(t, tc.out, res.String(), name)
					continue
				}
				b := res.v.(*evalBytes)
				require.Equal(t, tc.out, string(b.bytes), name)
				require.Equal(t, sqltypes.VarChar, b.SQLType(), name)
				require.Equal(t, collations.ID(collations.CollationUtf8mb4ID), b.col.Collation, name)
			}
		})
	}
}

// TestChangeCaseBytesUnicodeBin checks that the case mapping of the _bin Unicode
// collations is only for the UTF-8 ones, as the values of the others reach VTGate
// converted to utf8mb4.
func TestChangeCaseBytesUnicodeBin(t *testing.T) {
	for _, tc := range []struct {
		name string
		ok   bool
	}{
		{"utf8mb4_bin", true},
		{"utf8mb3_bin", true},
		{"utf16_bin", false},
		{"utf16le_bin", false},
		{"utf32_bin", false},
		{"ucs2_bin", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := collations.MySQL8().LookupByName(tc.name)
			require.NotEqual(t, collations.Unknown, id)
			for _, upcase := range []bool{false, true} {
				_, err := changeCaseBytes(id, []byte("Ab"), upcase, false)
				if tc.ok {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "not implemented")
				}
			}
		})
	}
}

// TestChangeCaseWrappedEnumSet checks that LOWER and UPPER over an expression that
// wraps a planner-typed ENUM or SET column, or a text column in the binary
// collation, give the same value, type and static type in the interpreter and in
// the compiler. The planner types an ENUM or SET column in the connection collation,
// as the labels reach VTGate in the connection character set, so the labels change
// case as text in both. A text column in the binary collation stays binary.
// IF, IFNULL, CASE and GREATEST are not here: the interpreter aggregates the ENUM
// value of their arguments in the binary collation, which a value does not tell
// from the collation of its column, so they differ from the compiler in the value
// of the expression itself, with or without LOWER.
func TestChangeCaseWrappedEnumSet(t *testing.T) {
	venv := vtenv.NewTestEnv()

	enum := NewTypeEx(sqltypes.Enum, collations.CollationUtf8mb4ID, true, 0, 0, nil)
	set := NewTypeEx(sqltypes.Set, collations.CollationUtf8mb4ID, true, 0, 0, nil)
	text := NewTypeEx(sqltypes.VarChar, collations.CollationBinaryID, true, 0, 0, nil)
	enumCI := NewTypeEx(sqltypes.Enum, collations.CollationUtf8mb4ID, true, 0, 0, nil)
	enumBin := NewTypeEx(sqltypes.Enum, collations.CollationUtf8mb4BinID, true, 0, 0, nil)
	// the schema gives every column a non-nil Values
	noValues := EnumSetValues(nil)
	binaryValues := NewTypeEx(sqltypes.VarBinary, collations.CollationBinaryID, true, 0, 0, &noValues)
	enumLatin1 := NewTypeEx(sqltypes.Enum, collations.ID(8), true, 0, 0, nil)
	enumUtf8mb4Bin := NewTypeEx(sqltypes.Enum, collations.CollationUtf8mb4BinID, true, 0, 0, nil)

	for _, tc := range []struct {
		expression string
		// the types and values of column0 and column1
		types  [2]Type
		values [2]sqltypes.Value
		// collation is the connection collation
		collation collations.ID
		// result is the result, as the string of the value, and typ is its type
		result string
		typ    sqltypes.Type
		// err is the error of both paths, when there is one
		err string
	}{
		{`LOWER(COALESCE(column0, column0))`, [2]Type{enum, enum}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("ACTIVE"))}, 255, `VARCHAR("active")`, sqltypes.VarChar, ""},
		{`UPPER(COALESCE(column0, column0))`, [2]Type{set, set}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Set, []byte("a,b"))}, 255, `VARCHAR("A,B")`, sqltypes.VarChar, ""},
		{`LOWER(COALESCE(column0, column0))`, [2]Type{enumLatin1, enumLatin1}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("ACTIVE"))}, 255, `VARCHAR("active")`, sqltypes.VarChar, ""},
		{`UPPER(COALESCE(column0, column0))`, [2]Type{enumUtf8mb4Bin, enumUtf8mb4Bin}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("ƀ"))}, 255, `VARCHAR("ƀ")`, sqltypes.VarChar, ""},
		{`BIT_COUNT(LOWER(COALESCE(column0, column0)))`, [2]Type{enumUtf8mb4Bin, enumUtf8mb4Bin}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("A"))}, 255, `INT64(0)`, sqltypes.Int64, ""},
		// the result is text, so the bit functions convert it to a number
		{`BIT_COUNT(LOWER(COALESCE(column0, column0)))`, [2]Type{enum, enum}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("A"))}, 255, `INT64(0)`, sqltypes.Int64, ""},
		// a text column in the binary collation stays binary and unchanged
		{`LOWER(column0)`, [2]Type{text, text}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte("Ab"))}, 255, `VARBINARY("Ab")`, sqltypes.VarBinary, ""},
		{`LOWER(COALESCE(column0, column0))`, [2]Type{text, text}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte("Ab"))}, 255, `VARBINARY("Ab")`, sqltypes.VarBinary, ""},
		{`UPPER(CONCAT(column0, column0))`, [2]Type{text, text}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte("Ab"))}, 255, `VARBINARY("AbAb")`, sqltypes.VarBinary, ""},
		// a binary column keeps its value, whatever Values the schema gives its type
		{`LOWER(column0)`, [2]Type{binaryValues, binaryValues}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, []byte("Ab"))}, 255, `VARBINARY("Ab")`, sqltypes.VarBinary, ""},
		{`UPPER(column0)`, [2]Type{binaryValues, binaryValues}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, []byte("Ab"))}, 255, `VARBINARY("Ab")`, sqltypes.VarBinary, ""},
		{`LOWER(column0) = 'ab'`, [2]Type{binaryValues, binaryValues}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, []byte("Ab"))}, 255, `INT64(0)`, sqltypes.Int64, ""},
		{`UPPER(COALESCE(column0, column1))`, [2]Type{enumCI, enumBin}, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("ab"))}, 255, `VARCHAR("AB")`, sqltypes.VarChar, ""},
		// a text value next to the ENUM is text in the connection collation
		{`LOWER(COALESCE(column0, 'X'))`, [2]Type{enum, enum}, [2]sqltypes.Value{sqltypes.NULL}, 255, `VARCHAR("x")`, sqltypes.VarChar, ""},
		// and fails as any text does when that collation has no case mapping, in both paths
		{`LOWER(COALESCE(column0, 'X'))`, [2]Type{enum, enum}, [2]sqltypes.Value{sqltypes.NULL}, 45, "", sqltypes.VarChar, "not implemented"},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.expression, tc.collation), func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			cfg := &Config{
				ResolveColumn: func(col *sqlparser.ColName) (int, error) {
					if col.Name.String() == "column1" {
						return 1, nil
					}
					return 0, nil
				},
				ResolveType: func(expr sqlparser.Expr) (Type, bool) {
					if col, ok := expr.(*sqlparser.ColName); ok && col.Name.String() == "column1" {
						return tc.types[1], true
					}
					return tc.types[0], true
				},
				Collation:         tc.collation,
				Environment:       venv,
				NoConstantFolding: true,
			}
			compiled, err := Translate(expr, cfg)
			require.NoError(t, err)
			cfg.NoCompilation = true
			interpreted, err := Translate(expr, cfg)
			require.NoError(t, err)

			env := EmptyExpressionEnv(venv)
			env.Row = tc.values[:]

			ast, astErr := env.EvaluateAST(interpreted)
			vm, vmErr := env.Evaluate(compiled)
			if tc.err != "" {
				require.ErrorContains(t, astErr, tc.err, "bad error from eval engine")
				require.ErrorContains(t, vmErr, tc.err, "bad error from compiler")
				return
			}
			require.NoError(t, astErr)
			require.NoError(t, vmErr)
			require.Equal(t, tc.result, ast.String(), "bad value from eval engine")
			require.Equal(t, tc.result, vm.String(), "bad value from compiler")

			// the static type of the compiler is the type of the value
			if tc.typ != sqltypes.Null {
				static, err := env.TypeOf(compiled)
				require.NoError(t, err)
				require.Equal(t, tc.typ, static.Type(), "bad static type from compiler")
			}
		})
	}
}

// TestCoalesceEnumCollation checks that COALESCE over ENUM columns keeps the collation
// that it aggregates, as MySQL does: utf8mb4_bin for a mix of utf8mb4_0900_ai_ci and
// utf8mb4_bin, in either order, whatever LOWER and UPPER do with the labels. The
// interpreter has no static types and is not compared.
func TestCoalesceEnumCollation(t *testing.T) {
	venv := vtenv.NewTestEnv()
	enumCI := NewTypeEx(sqltypes.Enum, collations.CollationUtf8mb4ID, true, 0, 0, nil)
	enumBin := NewTypeEx(sqltypes.Enum, collations.CollationUtf8mb4BinID, true, 0, 0, nil)

	for _, tc := range []struct {
		expression string
		values     [2]sqltypes.Value
	}{
		{`COALESCE(column0, column1) = 'A'`, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("a")), sqltypes.NULL}},
		{`COALESCE(column1, column0) = 'A'`, [2]sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Enum, []byte("a")), sqltypes.NULL}},
	} {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			compiled, err := Translate(expr, &Config{
				ResolveColumn: func(col *sqlparser.ColName) (int, error) {
					if col.Name.String() == "column1" {
						return 1, nil
					}
					return 0, nil
				},
				ResolveType: func(expr sqlparser.Expr) (Type, bool) {
					if col, ok := expr.(*sqlparser.ColName); ok && col.Name.String() == "column1" {
						return enumBin, true
					}
					return enumCI, true
				},
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)
			env := EmptyExpressionEnv(venv)
			env.Row = tc.values[:]
			vm, err := env.Evaluate(compiled)
			require.NoError(t, err)
			require.Equal(t, "INT64(0)", vm.String())
		})
	}
}

// TestChangeCaseWrappedEnumSetUntyped checks that LOWER and UPPER over an expression
// that wraps an ENUM or SET column the planner has no type for give the same value in
// the interpreter and in the compiled expression. The field of the row gives the
// collation of the labels, the connection character set, as VTGate gets them from MySQL.
func TestChangeCaseWrappedEnumSetUntyped(t *testing.T) {
	venv := vtenv.NewTestEnv()

	for _, tc := range []struct {
		expression string
		typ        sqltypes.Type
		collation  collations.ID
		in         string
		want       string
	}{
		{`LOWER(COALESCE(column0, column0))`, sqltypes.Enum, collations.CollationUtf8mb4ID, "ACTIVE", `VARCHAR("active")`},
		{`UPPER(COALESCE(column0, column0))`, sqltypes.Enum, collations.CollationUtf8mb4ID, "Active", `VARCHAR("ACTIVE")`},
		{`UPPER(COALESCE(column0, column0))`, sqltypes.Set, collations.CollationUtf8mb4ID, "a,b", `VARCHAR("A,B")`},
		{`LOWER(COALESCE(column0, column0)) = 'active'`, sqltypes.Enum, collations.CollationUtf8mb4ID, "ACTIVE", `INT64(1)`},
		{`UPPER(COALESCE(column0, column0)) = 'ACTIVE'`, sqltypes.Enum, collations.CollationUtf8mb4ID, "Active", `INT64(1)`},
		{`LOWER(COALESCE(column0, column0)) LIKE 'act%'`, sqltypes.Enum, collations.CollationUtf8mb4ID, "ACTIVE", `INT64(1)`},
		{`UPPER(COALESCE(column0, column0))`, sqltypes.Enum, collations.CollationUtf8mb4BinID, "ƀ", `VARCHAR("ƀ")`},
	} {
		t.Run(tc.expression, func(t *testing.T) {
			fields := FieldResolver{{Name: "column0", Type: tc.typ, Charset: uint32(tc.collation)}}
			expr, err := venv.Parser().ParseExpr(tc.expression)
			require.NoError(t, err)
			converted, err := Translate(expr, &Config{
				ResolveColumn:     fields.Column,
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			})
			require.NoError(t, err)
			untyped, ok := converted.(*UntypedExpr)
			require.True(t, ok, "the column must have no type")

			env := EmptyExpressionEnv(venv)
			env.Fields = fields
			env.Row = []sqltypes.Value{sqltypes.MakeTrusted(tc.typ, []byte(tc.in))}

			ast, err := env.EvaluateAST(untyped)
			require.NoError(t, err)
			require.Equal(t, tc.want, ast.String(), "bad value from eval engine")

			compiled, err := untyped.Compile(env)
			require.NoError(t, err)
			vm, err := env.EvaluateVM(compiled)
			require.NoError(t, err)
			require.Equal(t, tc.want, vm.String(), "bad value from compiler")
		})
	}
}

// TestChangeCaseConvertUsingBinary checks that LOWER and UPPER keep a binary
// string that CONVERT ... USING binary returns binary and unchanged, in both
// paths: the compiler types it as text in the binary collation, as it does an
// expression that returns an ENUM or SET value, which only that one is not.
func TestChangeCaseConvertUsingBinary(t *testing.T) {
	venv := vtenv.NewTestEnv()

	for _, expression := range []string{
		`LOWER(CONVERT(column0 USING binary))`,
		`UPPER(CONVERT(column0 USING binary))`,
	} {
		t.Run(expression, func(t *testing.T) {
			expr, err := venv.Parser().ParseExpr(expression)
			require.NoError(t, err)
			typ := NewTypeEx(sqltypes.VarChar, collations.CollationUtf8mb4ID, false, 0, 0, nil)
			cfg := &Config{
				ResolveColumn:     func(*sqlparser.ColName) (int, error) { return 0, nil },
				ResolveType:       func(sqlparser.Expr) (Type, bool) { return typ, true },
				Collation:         collations.CollationUtf8mb4ID,
				Environment:       venv,
				NoConstantFolding: true,
			}
			compiled, err := Translate(expr, cfg)
			require.NoError(t, err)
			cfg.NoCompilation = true
			interpreted, err := Translate(expr, cfg)
			require.NoError(t, err)

			env := EmptyExpressionEnv(venv)
			env.Row = []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarChar, []byte("Ab"))}

			ast, err := env.EvaluateAST(interpreted)
			require.NoError(t, err)
			vm, err := env.Evaluate(compiled)
			require.NoError(t, err)
			require.Equal(t, "Ab", string(ast.v.ToRawBytes()), "bad value from eval engine")
			require.Equal(t, "Ab", string(vm.v.ToRawBytes()), "bad value from compiler")
			require.Equal(t, sqltypes.VarBinary, ast.v.(*evalBytes).SQLType(), "bad type from eval engine")
			require.Equal(t, sqltypes.VarBinary, vm.v.(*evalBytes).SQLType(), "bad type from compiler")
		})
	}
}
