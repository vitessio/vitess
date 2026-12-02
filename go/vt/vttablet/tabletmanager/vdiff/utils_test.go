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

package vdiff

import (
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/sqlparser"
)

// TestBuildAnalyzeTableQuery guards against a table name changing the statement
// that --update-table-stats runs. MySQL allows a back quote in a table name, so
// the name must not be able to end its own quoting and name other tables or add
// histogram clauses. The database name is escaped the same way.
func TestBuildAnalyzeTableQuery(t *testing.T) {
	parser := sqlparser.NewTestParser()

	testcases := []struct {
		dbName    string
		tableName string
		want      string
	}{
		{
			dbName:    "vttest",
			tableName: "t1",
			want:      "analyze table `vttest`.`t1`",
		},
		{
			dbName:    "vttest",
			tableName: "t`, `mysql`.`user",
			want:      "analyze table `vttest`.`t``, ``mysql``.``user`",
		},
		{
			dbName:    "vttest",
			tableName: "t` update histogram on `c",
			want:      "analyze table `vttest`.`t`` update histogram on ``c`",
		},
		{
			dbName:    "vt`db",
			tableName: "t1",
			want:      "analyze table `vt``db`.`t1`",
		},
	}
	for _, tc := range testcases {
		t.Run(tc.dbName+"."+tc.tableName, func(t *testing.T) {
			query := buildAnalyzeTableQuery(tc.dbName, tc.tableName)
			require.Equal(t, tc.want, query)

			stmt, err := parser.Parse(query)
			require.NoError(t, err)
			analyze, ok := stmt.(*sqlparser.Analyze)
			require.Truef(t, ok, "got %T", stmt)
			require.Equal(t, tc.dbName, analyze.Table.Qualifier.String())
			require.Equal(t, tc.tableName, analyze.Table.Name.String())
		})
	}
}
