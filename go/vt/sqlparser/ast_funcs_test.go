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
			comments:  Comments{"/* toto */", "/*+ SET_VAR(bb) */", "/*+ SET_VAR(cc) */"},
			queryHint: "SET_VAR(aa)",
			err:       "Must have only one query hint",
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
			require.EqualValues(t, tt.indexesWanted, indexes)
		})
	}
}

// TestExtractTables verifies the functionality of extracting all the tables from the SQLNode.
func TestExtractTables(t *testing.T) {
	tcases := []struct {
		sql      string
		expected []string
	}{{
		sql:      "select 1 from a",
		expected: []string{"a"},
	}, {
		sql:      "select 1 from a, b",
		expected: []string{"a", "b"},
	}, {
		sql:      "select 1 from a join b on a.id = b.id",
		expected: []string{"a", "b"},
	}, {
		sql:      "select 1 from a join b on a.id = b.id join c on b.id = c.id",
		expected: []string{"a", "b", "c"},
	}, {
		sql:      "select 1 from a join (select id from b) as c on a.id = c.id",
		expected: []string{"a", "b"},
	}, {
		sql:      "(select 1 from a) union (select 1 from b)",
		expected: []string{"a", "b"},
	}, {
		sql:      "select 1 from a where exists (select 1 from (select id from c) b where a.id = b.id)",
		expected: []string{"a", "c"},
	}, {
		sql:      "select 1 from k.a join k.b on a.id = b.id",
		expected: []string{"k.a", "k.b"},
	}, {
		sql:      "select 1 from k.a join l.a on k.a.id = l.a.id",
		expected: []string{"k.a", "l.a"},
	}, {
		sql:      "select 1 from a join (select id from a) as c on a.id = c.id",
		expected: []string{"a"},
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
					assert.EqualError(t, err, tt.errMsg)
				}
				return
			}
			require.NoError(t, err, "unexpected error for: %s", tt.query)
			assert.Equal(t, tt.expected, String(stmt))
		})
	}
}

// TestFormatIDQuotesMySQLReservedWords checks that every word MySQL reserves,
// and every name that starts with '$', is quoted when Vitess formats it as an
// identifier, since MySQL rejects or warns about them unquoted.
func TestFormatIDQuotesMySQLReservedWords(t *testing.T) {
	file, err := os.Open(path.Join("testdata", "mysql_keywords.txt"))
	require.NoError(t, err)
	t.Cleanup(func() { file.Close() })

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		word, reserved, ok := strings.Cut(scanner.Text(), "\t")
		// dual stays unquoted, so that "from dual" keeps meaning the dummy table.
		if !ok || reserved != "1" || strings.EqualFold(word, "dual") {
			continue
		}
		for _, name := range []string{word, strings.ToLower(word)} {
			assert.Equal(t, "savepoint `"+name+"`", String(&Savepoint{Name: NewIdentifierCI(name)}))
		}
	}
	require.NoError(t, scanner.Err())

	for _, name := range []string{"$", "$$", "$a$", "$a$b", "$a"} {
		assert.Equal(t, "savepoint `"+name+"`", String(&Savepoint{Name: NewIdentifierCI(name)}))
	}
	for _, name := range []string{"a$", "a$b", "_$"} {
		assert.Equal(t, "savepoint "+name, String(&Savepoint{Name: NewIdentifierCI(name)}))
	}
}

// TestSavepointAndFlushQuoteDual checks that a savepoint name or an unqualified
// FLUSH TABLES name dual is quoted, since there it never means the dummy table
// and MySQL rejects it unquoted, while FROM dual stays unquoted.
func TestSavepointAndFlushQuoteDual(t *testing.T) {
	parser := NewTestParser()
	for _, tc := range []struct {
		input, output string
	}{
		{"savepoint `dual`", "savepoint `dual`"},
		{"rollback to `DUAL`", "rollback to `DUAL`"},
		{"release savepoint `dual`", "release savepoint `dual`"},
		{"flush tables `dual`, t, `cube`, db.dual", "flush tables `dual`, t, `cube`, db.dual"},
		{"savepoint s", "savepoint s"},
		{"select 1 from dual", "select 1 from dual"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			stmt, err := parser.Parse(tc.input)
			require.NoError(t, err)
			assert.Equal(t, tc.output, String(stmt))

			buf := NewTrackedBuffer(nil)
			stmt.Format(buf)
			assert.Equal(t, tc.output, buf.String())
		})
	}
}
