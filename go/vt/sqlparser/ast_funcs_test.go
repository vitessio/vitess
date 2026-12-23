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
	"fmt"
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
