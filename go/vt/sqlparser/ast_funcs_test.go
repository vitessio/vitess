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

package sqlparser

import (
	"bufio"
	"fmt"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

func TestAddQueryHint(t *testing.T) {
	tcs := []struct {
		comments  Comments
		queryHint string
		expected  Comments
		err       string
	}{
		{
			comments:  Comments{},
			queryHint: "",
			expected:  nil,
		},
		{
			comments:  Comments{},
			queryHint: "SET_VAR(aa)",
			expected:  Comments{"/*+ SET_VAR(aa) */"},
		},
		{
			comments:  Comments{"/* toto */"},
			queryHint: "SET_VAR(aa)",
			expected:  Comments{"/*+ SET_VAR(aa) */", "/* toto */"},
		},
		{
			comments:  Comments{"/* toto */", "/*+ SET_VAR(bb) */"},
			queryHint: "SET_VAR(aa)",
			expected:  Comments{"/*+ SET_VAR(bb) SET_VAR(aa) */", "/* toto */"},
		},
		{
			comments:  Comments{"/* toto */", "/*+ SET_VAR(bb) "},
			queryHint: "SET_VAR(aa)",
			err:       "Query hint comment is malformed",
		},
		{
			// MySQL honors only the first optimizer hint comment and reads any later
			// one as an ordinary comment, so the hint joins the first and the later
			// one is kept as it is.
			comments:  Comments{"/* toto */", "/*+ SET_VAR(bb) */", "/*+ SET_VAR(cc) */"},
			queryHint: "SET_VAR(aa)",
			expected:  Comments{"/*+ SET_VAR(bb) SET_VAR(aa) */", "/* toto */", "/*+ SET_VAR(cc) */"},
		},
		{
			comments:  Comments{"/*+ MAX_EXECUTION_TIME(100) */", "/*+ NO_BKA(t) */"},
			queryHint: "SET_VAR(aa)",
			expected:  Comments{"/*+ MAX_EXECUTION_TIME(100) SET_VAR(aa) */", "/*+ NO_BKA(t) */"},
		},
		{
			// the hint in a later comment is not honored, so it still joins the first
			comments:  Comments{"/*+ SET_VAR(bb) */", "/*+ SET_VAR(aa) */"},
			queryHint: "SET_VAR(aa)",
			expected:  Comments{"/*+ SET_VAR(bb) SET_VAR(aa) */", "/*+ SET_VAR(aa) */"},
		},
		{
			// a later hint comment is kept as it is, so it is not checked for its end
			comments:  Comments{"/*+ SET_VAR(bb) */", "/*+ SET_VAR(cc) "},
			queryHint: "SET_VAR(aa)",
			expected:  Comments{"/*+ SET_VAR(bb) SET_VAR(aa) */", "/*+ SET_VAR(cc) "},
		},
		{
			comments:  Comments{"/*+ SET_VAR(bb) ", "/*+ SET_VAR(cc) */"},
			queryHint: "SET_VAR(aa)",
			err:       "Query hint comment is malformed",
		},
		{
			comments:  Comments{"/*+ SET_VAR(bb) */"},
			queryHint: "SET_VAR(bb)",
			expected:  Comments{"/*+ SET_VAR(bb) */"},
		},
	}

	for i, tc := range tcs {
		comments := tc.comments.Parsed()
		t.Run(fmt.Sprintf("%d %s", i, String(comments)), func(t *testing.T) {
			got, err := comments.AddQueryHint(tc.queryHint)
			if tc.err != "" {
				require.EqualError(t, err, tc.err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.expected, got)
			}
		})
	}
}

func TestSQLTypeToQueryType(t *testing.T) {
	tcs := []struct {
		input    string
		unsigned bool
		output   querypb.Type
	}{
		{
			input:    "tinyint",
			unsigned: true,
			output:   sqltypes.Uint8,
		},
		{
			input:    "tinyint",
			unsigned: false,
			output:   sqltypes.Int8,
		},
		{
			input:  "double",
			output: sqltypes.Float64,
		},
		{
			input:  "float8",
			output: sqltypes.Float64,
		},
		{
			input:  "float",
			output: sqltypes.Float32,
		},
		{
			input:  "float4",
			output: sqltypes.Float32,
		},
		{
			input:  "decimal",
			output: sqltypes.Decimal,
		},
		{
			// SERIAL is an alias for BIGINT UNSIGNED NOT NULL AUTO_INCREMENT UNIQUE
			input:  "serial",
			output: sqltypes.Uint64,
		},
	}

	for _, tc := range tcs {
		name := tc.input
		if tc.unsigned {
			name += " unsigned"
		}
		t.Run(name, func(t *testing.T) {
			got := SQLTypeToQueryType(tc.input, tc.unsigned)
			require.Equal(t, tc.output, got)
		})
	}
}

// TestColumns_Indexes verifies the functionality of Indexes method on Columns.
func TestColumns_Indexes(t *testing.T) {
	tests := []struct {
		name          string
		cols          Columns
		subSetCols    Columns
		indexesWanted []int
	}{
		{
			name:       "Not a subset",
			cols:       MakeColumns("col1", "col2", "col3"),
			subSetCols: MakeColumns("col2", "col4"),
		}, {
			name:          "Subset with 1 value",
			cols:          MakeColumns("col1", "col2", "col3"),
			subSetCols:    MakeColumns("col2"),
			indexesWanted: []int{1},
		}, {
			name:          "Subset with multiple values",
			cols:          MakeColumns("col1", "col2", "col3", "col4", "col5"),
			subSetCols:    MakeColumns("col3", "col5", "col1"),
			indexesWanted: []int{2, 4, 0},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isSubset, indexes := tt.cols.Indexes(tt.subSetCols)
			if tt.indexesWanted == nil {
				require.False(t, isSubset)
				require.Nil(t, indexes)
				return
			}
			require.True(t, isSubset)
			require.Equal(t, tt.indexesWanted, indexes)
		})
	}
}

// TestExtractTables verifies the functionality of extracting all the tables from the SQLNode.
func TestExtractTables(t *testing.T) {
	a, b, c := NewTableName("a"), NewTableName("b"), NewTableName("c")
	tcases := []struct {
		sql      string
		expected []TableName
	}{{
		sql:      "select 1 from a",
		expected: []TableName{a},
	}, {
		sql:      "select 1 from a, b",
		expected: []TableName{a, b},
	}, {
		sql:      "select 1 from a join b on a.id = b.id",
		expected: []TableName{a, b},
	}, {
		sql:      "select 1 from a join b on a.id = b.id join c on b.id = c.id",
		expected: []TableName{a, b, c},
	}, {
		sql:      "select 1 from a join (select id from b) as c on a.id = c.id",
		expected: []TableName{a, b},
	}, {
		sql:      "(select 1 from a) union (select 1 from b)",
		expected: []TableName{a, b},
	}, {
		sql:      "select 1 from a where exists (select 1 from (select id from c) b where a.id = b.id)",
		expected: []TableName{a, c},
	}, {
		sql:      "select 1 from k.a join k.b on a.id = b.id",
		expected: []TableName{NewTableNameWithQualifier("a", "k"), NewTableNameWithQualifier("b", "k")},
	}, {
		sql:      "select 1 from k.a join l.a on k.a.id = l.a.id",
		expected: []TableName{NewTableNameWithQualifier("a", "k"), NewTableNameWithQualifier("a", "l")},
	}, {
		sql:      "select 1 from a join (select id from a) as c on a.id = c.id",
		expected: []TableName{a},
	}, {
		// Names the formatter quotes come back unquoted.
		sql:      "select 1 from a join `order` join `$x` join `cube`",
		expected: []TableName{a, NewTableName("order"), NewTableName("$x"), NewTableName("cube")},
	}, {
		// A table named "k.a" is not table a of database k.
		sql:      "select 1 from `k.a` join `k`.`a` join k.a",
		expected: []TableName{NewTableName("k.a"), NewTableNameWithQualifier("a", "k")},
	}}
	parser := NewTestParser()
	for _, tcase := range tcases {
		t.Run(tcase.sql, func(t *testing.T) {
			stmt, err := parser.Parse(tcase.sql)
			require.NoError(t, err)
			tables := ExtractAllTables(stmt)
			require.Equal(t, tcase.expected, tables)
		})
	}
}

// TestRemoveKeyspace tests the RemoveKeyspaceIgnoreSysSchema function.
// It removes all the keyspace except system schema.
func TestRemoveKeyspaceIgnoreSysSchema(t *testing.T) {
	stmt, err := NewTestParser().Parse("select 1 from uks.unsharded join information_schema.tables")
	require.NoError(t, err)
	RemoveKeyspaceIgnoreSysSchema(stmt)

	require.Equal(t, "select 1 from unsharded join information_schema.`tables`", String(stmt))
}

// TestRemoveSpecificKeyspace tests the RemoveSpecificKeyspace function.
// It removes the specific keyspace from the database qualifier.
func TestRemoveSpecificKeyspace(t *testing.T) {
	stmt, err := NewTestParser().Parse("select 1 from uks.unsharded")
	require.NoError(t, err)

	// does not match
	RemoveSpecificKeyspace(stmt, "ks2")
	require.Equal(t, "select 1 from uks.unsharded", String(stmt))

	// match
	RemoveSpecificKeyspace(stmt, "uks")
	require.Equal(t, "select 1 from unsharded", String(stmt))
}

// TestAddKeyspace tests the AddKeyspace function which adds the keyspace to the non-qualified table.
func TestKeyspaceToNonQualifiedTable(t *testing.T) {
	stmt, err := NewTestParser().Parse("select col, col + (select 1 from t4) from ks.t join t2 join (select 1 from t3) as x where t.id = t2.id and x.id = t.id")
	require.NoError(t, err)

	// add keyspace to non qualified table
	AddKeyspace(stmt, "ks2")
	require.Equal(t, "select col, col + (select 1 from ks2.t4) from ks.t join ks2.t2 join (select 1 from ks2.t3) as x where t.id = t2.id and x.id = t.id", String(stmt))
}

func TestAliasedExprColumnName(t *testing.T) {
	parser, err := New(Options{})
	require.NoError(t, err)

	tests := []struct {
		query    string
		expected string
	}{
		// Function with preserved case
		{"SELECT CoUnT(*) FROM t", "CoUnT(*)"},
		// Internal whitespace preserved verbatim
		{"SELECT COUNT(   * ) FROM t", "COUNT(   * )"},
		// Simple integer literal
		{"SELECT 1 FROM t", "1"},
		// String literal returns unquoted value
		{"SELECT 'foo' FROM t", "foo"},
		// String expression preserves quotes
		{"SELECT 'foo' + 'bar' FROM t", "'foo' + 'bar'"},
		// Simple column name
		{"SELECT a FROM t", "a"},
		// Qualified column name returns just column
		{"SELECT t.a FROM t", "a"},
		// Function call preserved
		{"SELECT UPPER(name) FROM t", "UPPER(name)"},
		// Explicit alias wins
		{"SELECT 1 AS one FROM t", "one"},
		// Binary expression
		{"SELECT a + b FROM t", "a + b"},
		// Extra internal whitespace preserved
		{"SELECT  a   +   b  FROM t", "a   +   b"},
		// Nested function calls
		{"SELECT CONCAT(UPPER(a), LOWER(b)) FROM t", "CONCAT(UPPER(a), LOWER(b))"},
		// Extra spaces in function args
		{"SELECT CONCAT(  a  ,  b  ) FROM t", "CONCAT(  a  ,  b  )"},
		// Subquery with backtick-quoted alias containing whitespace
		{"SELECT (SELECT 'asdf' as `   foo   ` FROM dual) FROM dual", "(SELECT 'asdf' as `   foo   ` FROM dual)"},
		// Unary minus
		{"SELECT -a FROM t", "-a"},
		// NOT expression
		{"SELECT NOT a FROM t", "NOT a"},
		// IS NULL
		{"SELECT a IS NULL FROM t", "a IS NULL"},
		// BETWEEN
		{"SELECT a BETWEEN 1 AND 10 FROM t", "a BETWEEN 1 AND 10"},
		// CASE expression
		{"SELECT CASE a WHEN 1 THEN 'one' ELSE 'other' END FROM t", "CASE a WHEN 1 THEN 'one' ELSE 'other' END"},
		// Parenthesized column — ColName takes priority
		{"SELECT (a) FROM t", "a"},
		// Double-parenthesized expression
		{"SELECT ((a + b)) FROM t", "((a + b))"},
		// IN expression
		{"SELECT a IN (1, 2, 3) FROM t", "a IN (1, 2, 3)"},
		// EXISTS
		{"SELECT EXISTS (SELECT 1) FROM t", "EXISTS (SELECT 1)"},
		// CAST
		{"SELECT CAST(a AS CHAR) FROM t", "CAST(a AS CHAR)"},
		// Tab-separated tokens preserved verbatim
		{"SELECT a\t+\tb FROM t", "a\t+\tb"},
		// Newline in expression preserved verbatim
		{"SELECT a +\n  b FROM t", "a +\n  b"},
		// Tabs around expression are trimmed by lexer
		{"SELECT\t\t1\t\tFROM t", "1"},
		// String literal with internal whitespace — unquoted
		{"SELECT 'hello  world' FROM t", "hello  world"},
		// Double-quoted string literal with internal whitespace — unquoted
		{`SELECT "hello  world" FROM t`, "hello  world"},
		// MEMBER OF expression
		{"SELECT 1 MEMBER OF('[1,2,3]') FROM t", "1 MEMBER OF('[1,2,3]')"},
		// Decimal literal
		{"SELECT 3.14 FROM t", "3.14"},
		// Float literal
		{"SELECT 1.5e2 FROM t", "1.5e2"},
		// Hex number literal
		{"SELECT 0x1A FROM t", "0x1A"},
		// Hex string literal — case preserved
		{"SELECT X'1A' FROM t", "X'1A'"},
		{"SELECT x'1A' FROM t", "x'1A'"},
		// Bit literals — notation and case preserved
		{"SELECT 0b1010 FROM t", "0b1010"},
		{"SELECT b'1010' FROM t", "b'1010'"},
		{"SELECT B'1010' FROM t", "B'1010'"},
		// Date literal — keyword case and spacing preserved
		{"SELECT DATE '2022-08-06' FROM t", "DATE '2022-08-06'"},
		{"SELECT date '2022-08-06' FROM t", "date '2022-08-06'"},
		// Time literal
		{"SELECT TIME '12:00:00' FROM t", "TIME '12:00:00'"},
		// Timestamp literal
		{"SELECT TIMESTAMP '2022-08-06 12:00:00' FROM t", "TIMESTAMP '2022-08-06 12:00:00'"},
		// Boolean literals — case preserved
		{"SELECT TRUE FROM t", "TRUE"},
		{"SELECT true FROM t", "true"},
		{"SELECT FALSE FROM t", "FALSE"},
		// NULL literal
		{"SELECT NULL FROM t", "NULL"},
		// Introducer with string literal — MySQL strips the introducer
		{"SELECT _utf8 'hello' FROM t", "hello"},
		{"SELECT _binary 'hello' FROM t", "hello"},
		// Introducer with non-string literal — preserves full expression
		{"SELECT _latin1 x'48' FROM t", "_latin1 x'48'"},
		{"SELECT _utf8 0x48656C6C6F FROM t", "_utf8 0x48656C6C6F"},
		// Negative number literal
		{"SELECT -1 FROM t", "-1"},
		// Trailing comment should not be included in implicit alias
		{"SELECT COUNT(*) /* a comment */ FROM t", "COUNT(*)"},
		{"SELECT a + b /* trailing */ FROM t", "a + b"},
		// Comments inside expressions are preserved (matches MySQL)
		{"SELECT a + /* middle */ b FROM t", "a + /* middle */ b"},
		{"SELECT COUNT(/* inner */ *) FROM t", "COUNT(/* inner */ *)"},
		// Versioned comments — alias is the inner expression, not the comment wrapper
		{"SELECT /*!80102 UPPER(a) */ FROM t", "UPPER(a)"},
		{"SELECT /*! LOWER(a) */ FROM t", "LOWER(a)"},
		{"SELECT /*!80102 1 + 1 */ FROM t", "1 + 1"},
	}

	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			stmt, err := parser.Parse(tt.query)
			require.NoError(t, err)

			sel, ok := stmt.(*Select)
			require.True(t, ok)
			require.NotEmpty(t, sel.SelectExprs.Exprs)

			ae, ok := sel.SelectExprs.Exprs[0].(*AliasedExpr)
			require.True(t, ok)

			assert.Equal(t, tt.expected, ae.ColumnName())
		})
	}
}

// TestVersionedCommentParsing tests MySQL versioned comment handling.
// All expectations validated against MySQL 8.4.
func TestVersionedCommentParsing(t *testing.T) {
	parser, err := New(Options{MySQLServerVersion: "8.1.20"})
	require.NoError(t, err)

	tests := []struct {
		name     string
		query    string
		expected string // expected formatted output after parse
		isError  bool
		errMsg   string // if isError, the expected error message
	}{
		{
			name:     "expanded (version matches)",
			query:    "SELECT /*!80100 JSON_VALUE(col, '$.x') AS jval, */ id FROM t",
			expected: "select json_value(col, '$.x') as jval, id from t",
		},
		{
			name:     "discarded (version too new)",
			query:    "SELECT /*!90000 UPPER('hidden'), */ 42",
			expected: "select 42 from dual",
		},
		{
			name:     "no version number (always expanded)",
			query:    "SELECT /*! 1 + 1 */ FROM dual",
			expected: "select 1 + 1 from dual",
		},
		{
			name:     "nested regular comment inside version comment",
			query:    "SELECT /*!80100 1 /* a comment */ + 2 */",
			expected: "select 1 + 2 from dual",
		},
		{
			name:     "nested version comment inside version comment treated as regular comment",
			query:    "SELECT /*!80100 1 /*!99999 noise */ + 2 */",
			expected: "select 1 + 2 from dual",
		},
		{
			name:     "comment inside a nested version comment that does not apply",
			query:    "SELECT /*!80100 1 /*!99999 /* inner */ + 9 */ + 2 */",
			expected: "select 1 + 2 from dual",
		},
		{
			name:     "statement after a comment inside a nested version comment",
			query:    "/*!50000 /*!99999 /**/ # */ select 1 /*!99999 /*\n*/ savepoint a # */ */",
			expected: "select 1 from dual",
		},
		{
			name:    "nested version comment closed only by its inner comment",
			query:   "SELECT /*!80100 1 /*!99999 /* inner */ */",
			isError: true,
			errMsg:  "syntax error at position 42",
		},
		{
			name:    "nested version comment that applies inside version comment",
			query:   "SELECT /*!80100 1 /*!50000 + 2 */ + 3 */",
			isError: true,
			errMsg:  "syntax error at position 34 near '/*!50000 + 2 */'",
		},
		{
			// The parser's own version applies, like MySQL's >= comparison.
			name:    "nested version comment at exactly the parser's version",
			query:   "SELECT /*!80100 1 /*!80120 + 2 */ + 3 */",
			isError: true,
			errMsg:  "syntax error at position 34 near '/*!80120 + 2 */'",
		},
		{
			// Fewer than five digits are no version, so the comment applies.
			name:    "nested version comment with a four-digit number",
			query:   "SELECT /*!80100 1 /*!9999 + 2 */ + 3 */",
			isError: true,
			errMsg:  "syntax error at position 33 near '/*!9999 + 2 */'",
		},
		{
			name:    "nested version comment without a version inside version comment",
			query:   "SELECT /*!80100 1 /*! + 2 */ + 3 */",
			isError: true,
			errMsg:  "syntax error at position 29 near '/*! + 2 */'",
		},
		{
			name:     "MariaDB executable comment",
			query:    "SELECT /*M! (select 1 from t), */ 2",
			expected: "select 2 from dual",
		},
		{
			// After the first keyword, where the parser keeps comments.
			name:     "MariaDB executable comment with a version",
			query:    "SELECT /*M!100000 (select 1 from t), */ 2",
			expected: "select 2 from dual",
		},
		{
			// MySQL ends the comment at its first */, without nesting.
			name:     "MariaDB executable comment with a comment start in it",
			query:    "SELECT 1 /*M! /* */, 2",
			expected: "select 1, 2 from dual",
		},
		{
			name:     "MariaDB executable comment with a quote in it",
			query:    "SELECT 1 /*M! ' */, 2",
			expected: "select 1, 2 from dual",
		},
		{
			name:    "unclosed MariaDB executable comment",
			query:   "SELECT 1 /*M! + 2",
			isError: true,
			errMsg:  "syntax error at position 18 near '/*M! + 2'",
		},
		{
			name:     "MariaDB executable comment inside version comment",
			query:    "SELECT /*!80100 1 /*M! + 2 */ */",
			expected: "select 1 from dual",
		},
		{
			name:     "MariaDB executable comment inside version comment that does not apply",
			query:    "SELECT 1 /*!99999 /*M! + 2 */ */",
			expected: "select 1 from dual",
		},
		{
			name:     "MariaDB executable comment marker in a string",
			query:    "SELECT '/*M! x */'",
			expected: "select '/*M! x */' from dual",
		},
		{
			name:     "plain comment starting with M",
			query:    "SELECT /*M x */ 1",
			expected: "select /*M x */ 1 from dual",
		},
		{
			name:    "unclosed version comment",
			query:   "SELECT /*!80100 1 + 2",
			isError: true,
			errMsg:  "syntax error at position 22",
		},
		{
			name:     "version number without whitespace after digits",
			query:    "SELECT 1 + /*!801002*/",
			expected: "select 1 + 2 from dual",
		},
		{
			name:     "empty version comment",
			query:    "SELECT 1 /*!80100 */",
			expected: "select 1 from dual",
		},
		{
			name:     "fewer than 5 version digits are treated as content",
			query:    "SELECT /*!8010*/ FROM dual",
			expected: "select 8010 from dual",
		},
		{
			name:     "non-digits after /*! are treated as content",
			query:    "SELECT /*! 1 + 2*/ FROM dual",
			expected: "select 1 + 2 from dual",
		},
		{
			name:     "no space before closing */",
			query:    "SELECT /*!80100 42*/ FROM dual",
			expected: "select 42 from dual",
		},
		{
			name:     "nested comment inside skipped version comment",
			query:    "SELECT /*!90000 1 /* nested */ + 2 */ 42",
			expected: "select 42 from dual",
		},
		{
			name:     "nested version comment inside skipped version comment",
			query:    "SELECT /*!90000 1 /*!99999 nested */ + 2 */ 42",
			expected: "select 42 from dual",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := parser.Parse(tt.query)
			if tt.isError {
				require.Error(t, err, "expected parse error for: %s", tt.query)
				if tt.errMsg != "" {
					require.EqualError(t, err, tt.errMsg)
				}
				return
			}
			require.NoError(t, err, "unexpected error for: %s", tt.query)
			assert.Equal(t, tt.expected, String(stmt))
		})
	}
}

// TestSavepointAndFlushKeepNameBytes checks that savepoint names and FLUSH
// TABLES names keep bytes that aren't valid UTF-8, which a client that uses a
// character set such as latin1 sends. Two names that differ only in such bytes
// must stay different, or ROLLBACK TO goes back to the wrong savepoint.
func TestSavepointAndFlushKeepNameBytes(t *testing.T) {
	parser := NewTestParser()
	for _, name := range []string{"`a\xe9`", "`a\xf1`", "`\xb0\xa1`", "`$\xe9`", "`\xe9``\xf1`", "`aé`"} {
		for _, query := range []string{
			"savepoint " + name,
			"rollback to " + name,
			"release savepoint " + name,
			"flush tables " + name + ", " + name + "." + name,
		} {
			stmt, err := parser.Parse(query)
			require.NoError(t, err, "%q", query)
			assert.Equal(t, query, String(stmt))
			buf := NewTrackedBuffer(nil)
			stmt.Format(buf)
			assert.Equal(t, query, buf.String())
		}
	}
}

// TestSavepointAndFlushQuoteMySQLReservedNames checks that savepoint names and
// FLUSH TABLES names keep their backticks when MySQL needs them: every word
// that MySQL reserves, and every name that starts with '$'. Vitess sends these
// statements to MySQL as it formats them.
func TestSavepointAndFlushQuoteMySQLReservedNames(t *testing.T) {
	file, err := os.Open(path.Join("testdata", "mysql_keywords.txt"))
	require.NoError(t, err)
	t.Cleanup(func() { file.Close() })

	var quoted []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		word, reserved, ok := strings.Cut(scanner.Text(), "\t")
		if ok && reserved == "1" {
			quoted = append(quoted, word, strings.ToLower(word))
		}
	}
	require.NoError(t, scanner.Err())
	quoted = append(quoted, "$", "$$", "$a$", "$a$b", "$a")

	check := func(want string, node SQLNode) {
		t.Helper()
		assert.Equal(t, want, String(node))
		buf := NewTrackedBuffer(nil)
		node.Format(buf)
		assert.Equal(t, want, buf.String())
	}
	for _, name := range quoted {
		q := "`" + name + "`"
		check("savepoint "+q, &Savepoint{Name: NewIdentifierCI(name)})
		check("rollback to "+q, &SRollback{Name: NewIdentifierCI(name)})
		check("release savepoint "+q, &Release{Name: NewIdentifierCI(name)})
		check("flush tables "+q+", "+q+"."+q, &Flush{TableNames: TableNames{
			NewTableName(name),
			NewTableNameWithQualifier(name, name),
		}})
	}
	for _, name := range []string{"a$", "a$b", "_$"} {
		check("savepoint "+name, &Savepoint{Name: NewIdentifierCI(name)})
		check("flush tables "+name, &Flush{TableNames: TableNames{NewTableName(name)}})
	}
}

// TestVariableNames checks the name and the scope of a variable. The quotes around a name
// are not part of it, and the backticks inside them are.
func TestVariableNames(t *testing.T) {
	testcases := []struct {
		sql   string
		name  string
		scope Scope
	}{
		{"select @a from t", "a", VariableScope},
		{"select @`a` from t", "a", VariableScope},
		{"select @```` from t", "`", VariableScope},
		{"select @`````` from t", "``", VariableScope},
		{"select @```a``` from t", "`a`", VariableScope},
		{"select 1 into @```a``` from t", "`a`", VariableScope},
		{"set @```` = 1", "`", VariableScope},

		{"set ```` = 1", "`", NoScope},
		{"set ```a``` = 1", "`a`", NoScope},
		{"set session ```` = 1", "`", SessionScope},

		{"select @@a from t", "a", SessionScope},
		{"select @@```` from t", "`", SessionScope},
		{"select @@```a``` from t", "`a`", SessionScope},
		{"select @@a.b from t", "a.b", SessionScope},
		{"select @@`global.a` from t", "global.a", SessionScope},
		{"select @@transaction_isolation from t", "transaction_isolation", NextTxScope},

		{"select @@session.a from t", "a", SessionScope},
		{"select @@LOCAL.`a` from t", "a", SessionScope},
		{"select @@session.transaction_isolation from t", "transaction_isolation", SessionScope},
		{"select @@global.a from t", "a", GlobalScope},
		{"select @@Global.`a b` from t", "a b", GlobalScope},
		{"select @@global.`a``b` from t", "a`b", GlobalScope},
		{"select @@global.```a``` from t", "`a`", GlobalScope},
		{"set @@global.```` = 1", "`", GlobalScope},
		{"set @@vitess_metadata.`a` = 1", "a", VitessMetadataScope},
	}
	parser := NewTestParser()
	for _, tc := range testcases {
		t.Run(tc.sql, func(t *testing.T) {
			find := func(sql string) (vars []*Variable) {
				stmt, err := parser.Parse(sql)
				require.NoError(t, err)
				_ = Walk(func(node SQLNode) (bool, error) {
					if v, ok := node.(*Variable); ok {
						vars = append(vars, v)
					}
					return true, nil
				}, stmt)
				return vars
			}
			vars := find(tc.sql)
			require.Len(t, vars, 1)
			require.Equal(t, tc.name, vars[0].Name.String())
			require.Equal(t, tc.scope, vars[0].Scope)

			if tc.scope == NoScope || tc.scope == VitessMetadataScope {
				// The printed variable does not show these scopes.
				return
			}
			again := find("select " + String(vars[0]) + " from t")
			require.Len(t, again, 1)
			require.Equal(t, vars[0], again[0], "the printed variable is another variable: %s", String(vars[0]))
		})
	}
}

// TestSelectIntoLocalVariableName checks that SELECT ... INTO keeps the name of a local
// variable of a stored procedure.
func TestSelectIntoLocalVariableName(t *testing.T) {
	sql := "create procedure p () begin select 1 from t into ```a```; end;"
	stmt, err := NewTestParser().Parse(sql)
	require.NoError(t, err)
	require.Contains(t, String(stmt), "into ```a```")
}

func TestUserDefinedVariableBindName(t *testing.T) {
	seen := map[string]string{}
	for _, name := range []string{"a", "_", "`", "a_b", "a b", "a.b", "a`b", "1a", "_a", "café", "caf_", "caf__", "\U00010061", "qudv61", "$"} {
		bindName := UserDefinedVariableBindName(name)
		require.NotContains(t, seen, bindName, "%q and %q share a bind variable", name, seen[bindName])
		seen[bindName] = name

		stmt, err := NewTestParser().Parse("select :" + bindName + " from t")
		require.NoError(t, err)
		require.Equal(t, "select :"+bindName+" from t", String(stmt))
	}
}
