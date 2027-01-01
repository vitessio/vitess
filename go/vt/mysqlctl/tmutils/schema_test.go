/*
Copyright 2019 The Vitess Authors.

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

package tmutils

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/schemadiff"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
)

var basicTable1 = &tabletmanagerdatapb.TableDefinition{
	Name:   "table1",
	Schema: "table schema 1",
	Type:   TableBaseTable,
}

var basicTable2 = &tabletmanagerdatapb.TableDefinition{
	Name:   "table2",
	Schema: "table schema 2",
	Type:   TableBaseTable,
}

var table3 = &tabletmanagerdatapb.TableDefinition{
	Name: "table2",
	Schema: "CREATE TABLE `table3` (\n" +
		"id bigint not null,\n" +
		") Engine=InnoDB",
	Type: TableBaseTable,
}

var view1 = &tabletmanagerdatapb.TableDefinition{
	Name:   "view1",
	Schema: "view schema 1",
	Type:   TableView,
}

var view2 = &tabletmanagerdatapb.TableDefinition{
	Name:   "view2",
	Schema: "view schema 2",
	Type:   TableView,
}

func TestToSQLStrings(t *testing.T) {
	testcases := []struct {
		input *tabletmanagerdatapb.SchemaDefinition
		want  []string
	}{
		{
			// basic SchemaDefinition with create db statement, basic table and basic view
			input: &tabletmanagerdatapb.SchemaDefinition{
				DatabaseSchema: "CREATE DATABASE {{.DatabaseName}}",
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					view1,
				},
			},
			want: []string{"CREATE DATABASE `{{.DatabaseName}}`", basicTable1.Schema, view1.Schema},
		},
		{
			// SchemaDefinition doesn't need any tables or views
			input: &tabletmanagerdatapb.SchemaDefinition{
				DatabaseSchema: "CREATE DATABASE {{.DatabaseName}}",
			},
			want: []string{"CREATE DATABASE `{{.DatabaseName}}`"},
		},
		{
			// and can even have an empty DatabaseSchema
			input: &tabletmanagerdatapb.SchemaDefinition{},
			want:  []string{""},
		},
		{
			// with tables but no views
			input: &tabletmanagerdatapb.SchemaDefinition{
				DatabaseSchema: "CREATE DATABASE {{.DatabaseName}}",
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
			want: []string{"CREATE DATABASE `{{.DatabaseName}}`", basicTable1.Schema, basicTable2.Schema},
		},
		{
			// multiple tables and views should be ordered with all tables before views
			input: &tabletmanagerdatapb.SchemaDefinition{
				DatabaseSchema: "CREATE DATABASE {{.DatabaseName}}",
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					view1,
					view2,
					basicTable1,
					basicTable2,
				},
			},
			want: []string{
				"CREATE DATABASE `{{.DatabaseName}}`",
				basicTable1.Schema, basicTable2.Schema,
				view1.Schema, view2.Schema,
			},
		},
		{
			// valid table schema gets correctly rewritten to include DatabaseName
			input: &tabletmanagerdatapb.SchemaDefinition{
				DatabaseSchema: "CREATE DATABASE {{.DatabaseName}}",
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					table3,
				},
			},
			want: []string{
				"CREATE DATABASE `{{.DatabaseName}}`",
				basicTable1.Schema,
				"CREATE TABLE `{{.DatabaseName}}`.`table3` (\n" +
					"id bigint not null,\n" +
					") Engine=InnoDB",
			},
		},
	}

	for _, tc := range testcases {
		got := SchemaDefinitionToSQLStrings(tc.input)
		assert.Equal(t, tc.want, got)
	}
}

func testDiff(t *testing.T, left, right *tabletmanagerdatapb.SchemaDefinition, leftName, rightName string, expected []string) {
	t.Helper()

	actual := DiffSchemaToArray(leftName, left, rightName, right)

	equal := false
	if len(actual) == len(expected) {
		equal = true
		for i, val := range actual {
			if val != expected[i] {
				equal = false
				break
			}
		}
	}
	assert.Truef(t, equal, "expected: %v, actual: %v", expected, actual)
}

func TestSchemaDiff(t *testing.T) {
	sd1 := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:   "table1",
				Schema: "schema1",
				Type:   TableBaseTable,
			},
			{
				Name:   "table2",
				Schema: "schema2",
				Type:   TableBaseTable,
			},
		},
	}

	sd2 := &tabletmanagerdatapb.SchemaDefinition{TableDefinitions: make([]*tabletmanagerdatapb.TableDefinition, 0, 2)}

	sd3 := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:   "table2",
				Schema: "schema2",
				Type:   TableBaseTable,
			},
		},
	}

	sd4 := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:   "table2",
				Schema: "table2",
				Type:   TableView,
			},
		},
	}

	sd5 := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:   "table2",
				Schema: "table2",
				Type:   TableBaseTable,
			},
		},
	}

	testDiff(t, sd1, sd1, "sd1", "sd2", []string{})

	testDiff(t, sd2, sd2, "sd2", "sd2", []string{})

	// two schemas are considered the same if both nil
	testDiff(t, nil, nil, "sd1", "sd2", nil)

	testDiff(t, sd1, nil, "sd1", "sd2", []string{
		fmt.Sprintf("schemas are different:\nsd1: %v, sd2: <nil>", sd1),
	})

	testDiff(t, sd1, sd3, "sd1", "sd3", []string{
		"sd1 has an extra table named table1",
	})

	testDiff(t, sd3, sd1, "sd3", "sd1", []string{
		"sd1 has an extra table named table1",
	})

	testDiff(t, sd2, sd4, "sd2", "sd4", []string{
		"sd4 has an extra view named table2",
	})

	testDiff(t, sd4, sd2, "sd4", "sd2", []string{
		"sd4 has an extra view named table2",
	})

	testDiff(t, sd4, sd5, "sd4", "sd5", []string{
		"schemas differ on table type for table table2:\nsd4: VIEW\n differs from:\nsd5: BASE TABLE",
	})

	sd1.DatabaseSchema = "CREATE DATABASE {{.DatabaseName}}"
	sd2.DatabaseSchema = "DONT CREATE DATABASE {{.DatabaseName}}"
	testDiff(t, sd1, sd2, "sd1", "sd2", []string{"schemas are different:\nsd1: CREATE DATABASE {{.DatabaseName}}\n differs from:\nsd2: DONT CREATE DATABASE {{.DatabaseName}}", "sd1 has an extra table named table1", "sd1 has an extra table named table2"})
	sd2.DatabaseSchema = "CREATE DATABASE {{.DatabaseName}}"
	testDiff(t, sd2, sd1, "sd2", "sd1", []string{"sd1 has an extra table named table1", "sd1 has an extra table named table2"})

	sd2.TableDefinitions = append(sd2.TableDefinitions, &tabletmanagerdatapb.TableDefinition{Name: "table1", Schema: "schema1", Type: TableBaseTable})
	testDiff(t, sd1, sd2, "sd1", "sd2", []string{"sd1 has an extra table named table2"})

	sd2.TableDefinitions = append(sd2.TableDefinitions, &tabletmanagerdatapb.TableDefinition{Name: "table2", Schema: "schema3", Type: TableBaseTable})
	testDiff(t, sd1, sd2, "sd1", "sd2", []string{"schemas differ on table table2:\nsd1: schema2\n differs from:\nsd2: schema3"})
}

func TestSchemaDiffWithEnvironment(t *testing.T) {
	tests := []struct {
		name        string
		leftSchema  string
		rightSchema string
		leftType    string
		rightType   string
		wantDiff    bool
	}{
		{
			name: "semantically equivalent tables",
			leftSchema: "CREATE TABLE `t` (\n" +
				"  `id` varchar(10) COLLATE utf8mb4_general_ci NOT NULL,\n" +
				"  `note` varchar(20) COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
			rightSchema: "CREATE TABLE `t` (\n" +
				"  `id` varchar(10) COLLATE utf8mb4_general_ci NOT NULL,\n" +
				"  `note` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
			leftType:  TableBaseTable,
			rightType: TableBaseTable,
			wantDiff:  false,
		},
		{
			name: "directional tablespace difference",
			leftSchema: "CREATE TABLE `t` (\n" +
				"  `id` bigint NOT NULL\n" +
				") ENGINE=InnoDB TABLESPACE `ts`",
			rightSchema: "CREATE TABLE `t` (\n" +
				"  `id` bigint NOT NULL\n" +
				") ENGINE=InnoDB",
			leftType:  TableBaseTable,
			rightType: TableBaseTable,
			wantDiff:  true,
		},
		{
			name: "real column difference",
			leftSchema: "CREATE TABLE `t` (\n" +
				"  `id` bigint NOT NULL\n" +
				") ENGINE=InnoDB",
			rightSchema: "CREATE TABLE `t` (\n" +
				"  `id` varchar(10) NOT NULL\n" +
				") ENGINE=InnoDB",
			leftType:  TableBaseTable,
			rightType: TableBaseTable,
			wantDiff:  true,
		},
		{
			name:        "unparseable definitions use textual fallback",
			leftSchema:  "CREATE TABLE `t` (`id` bigint",
			rightSchema: "CREATE TABLE `t` (`id` varchar(10)",
			leftType:    TableBaseTable,
			rightType:   TableBaseTable,
			wantDiff:    true,
		},
		{
			name:        "views use textual comparison",
			leftSchema:  "CREATE VIEW `t` AS SELECT 1 AS `id`",
			rightSchema: "CREATE VIEW `t` AS SELECT 2 AS `id`",
			leftType:    TableView,
			rightType:   TableView,
			wantDiff:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			left := &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
					Name:   "t",
					Schema: tt.leftSchema,
					Type:   tt.leftType,
				}},
			}
			right := &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
					Name:   "t",
					Schema: tt.rightSchema,
					Type:   tt.rightType,
				}},
			}

			actual := DiffSchemaToArrayWithEnvironment(
				schemadiff.NewTestEnv(),
				"source",
				left,
				"destination",
				right,
			)

			if tt.wantDiff {
				require.Len(t, actual, 1)
				require.Contains(t, actual[0], "schemas differ on table t")
			} else {
				require.Empty(t, actual)
			}
		})
	}
}

func TestTableFilter(t *testing.T) {
	includedTable := "t1"
	includedTable2 := "t2"
	excludedTable := "e1"
	view := "v1"

	includedTableRE := "/t.*/"
	excludedTableRE := "/e.*/"

	tcs := []struct {
		desc          string
		tables        []string
		excludeTables []string
		includeViews  bool

		tableName string
		tableType string

		hasErr   bool
		included bool
	}{
		{
			desc:         "everything allowed includes table",
			includeViews: true,

			tableName: includedTable,
			tableType: TableBaseTable,

			included: true,
		},
		{
			desc:         "everything allowed includes view",
			includeViews: true,

			tableName: view,
			tableType: TableView,

			included: true,
		},
		{
			desc:         "table list includes matching 1st table",
			tables:       []string{includedTable, includedTable2},
			includeViews: true,

			tableName: includedTable,
			tableType: TableBaseTable,

			included: true,
		},
		{
			desc:         "table list includes matching 2nd table",
			tables:       []string{includedTable, includedTable2},
			includeViews: true,

			tableName: includedTable2,
			tableType: TableBaseTable,

			included: true,
		},
		{
			desc:         "table list excludes non-matching table",
			tables:       []string{includedTable, includedTable2},
			includeViews: true,

			tableName: excludedTable,
			tableType: TableBaseTable,

			included: false,
		},
		{
			desc:         "table list include view includes matching view",
			tables:       []string{view},
			includeViews: true,

			tableName: view,
			tableType: TableView,

			included: true,
		},
		{
			desc:         "table list exclude view excludes matching view",
			tables:       []string{view},
			includeViews: false,

			tableName: view,
			tableType: TableView,

			included: false,
		},
		{
			desc:         "table regexp list includes matching table",
			tables:       []string{includedTableRE},
			includeViews: false,

			tableName: includedTable,
			tableType: TableBaseTable,

			included: true,
		},
		{
			desc:          "exclude table list excludes matching table",
			excludeTables: []string{excludedTable},

			tableName: excludedTable,
			tableType: TableBaseTable,

			included: false,
		},
		{
			desc:          "exclude table list includes non-matching table",
			excludeTables: []string{excludedTable},

			tableName: includedTable,
			tableType: TableBaseTable,

			included: true,
		},
		{
			desc:          "exclude table list includes non-matching view",
			excludeTables: []string{excludedTable},
			includeViews:  true,

			tableName: view,
			tableType: TableView,

			included: true,
		},
		{
			desc:          "exclude table list excludes matching view",
			excludeTables: []string{excludedTable},
			includeViews:  true,

			tableName: excludedTable,
			tableType: TableView,

			included: false,
		},
		{
			desc:          "exclude table list excludes matching view",
			excludeTables: []string{excludedTable},
			includeViews:  true,

			tableName: excludedTable,
			tableType: TableView,

			included: false,
		},
		{
			desc:          "exclude table regexp list excludes matching table",
			excludeTables: []string{excludedTableRE},
			includeViews:  false,

			tableName: excludedTable,
			tableType: TableBaseTable,

			included: false,
		},
		{
			desc:          "table list with excludes includes matching table",
			tables:        []string{includedTable},
			excludeTables: []string{excludedTable},

			tableName: includedTable,
			tableType: TableBaseTable,

			included: true,
		},
		{
			desc:          "table list with excludes excludes matching excluded table",
			tables:        []string{includedTable},
			excludeTables: []string{excludedTable},

			tableName: excludedTable,
			tableType: TableBaseTable,

			included: false,
		},
		{
			desc:          "exclude table list does not list table",
			excludeTables: []string{"nomatch1", "nomatch2", "/nomatch3/", "/nomatch4/", "/nomatch5/"},
			includeViews:  true,

			tableName: excludedTable,
			tableType: TableBaseTable,

			included: true,
		},
		{
			desc:          "exclude table list with re match",
			excludeTables: []string{"nomatch1", "nomatch2", "/nomatch3/", "/" + excludedTable + "/", "/nomatch5/"},
			includeViews:  true,

			tableName: excludedTable,
			tableType: TableBaseTable,

			included: false,
		},
		{
			desc:   "bad table regexp",
			tables: []string{"/*/"},

			hasErr: true,
		},
		{
			desc:          "bad exclude table regexp",
			excludeTables: []string{"/*/"},

			hasErr: true,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.desc, func(t *testing.T) {
			f, err := NewTableFilter(tc.tables, tc.excludeTables, tc.includeViews)
			if tc.hasErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)

			assert.Equal(t, len(tc.tables), len(f.tableNames)+len(f.tableREs))
			assert.Equal(t, len(tc.excludeTables), len(f.excludeTableNames)+len(f.excludeTableREs))
			included := f.Includes(tc.tableName, tc.tableType)
			assert.Equalf(t, tc.included, included, "filter: %v", f)
		})
	}
}

func TestFilterTables(t *testing.T) {
	testcases := []struct {
		desc          string
		input         *tabletmanagerdatapb.SchemaDefinition
		tables        []string
		excludeTables []string
		includeViews  bool
		want          *tabletmanagerdatapb.SchemaDefinition
		wantError     error
	}{
		{
			desc: "filter based on tables (whitelist)",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
			tables: []string{basicTable1.Name},
			want: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
				},
			},
		},
		{
			desc: "filter based on excludeTables (denylist)",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
			excludeTables: []string{basicTable1.Name},
			want: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable2,
				},
			},
		},
		{
			desc: "excludeTables may filter out a whitelisted item from tables",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
			tables:        []string{basicTable1.Name, basicTable2.Name},
			excludeTables: []string{basicTable1.Name},
			want: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable2,
				},
			},
		},
		{
			desc: "exclude views",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
					view1,
				},
			},
			includeViews: false,
			want: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
		},
		{
			desc: "invalid regex for tables returns an error",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
				},
			},
			tables:    []string{"/(/"},
			wantError: errors.New("cannot compile regexp ( for table: error parsing regexp: missing closing ): `(`"),
		},
		{
			desc: "invalid regex for excludeTables returns an error",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
				},
			},
			excludeTables: []string{"/(/"},
			wantError:     errors.New("cannot compile regexp ( for excludeTable: error parsing regexp: missing closing ): `(`"),
		},
		{
			desc: "table substring doesn't match without regexp (include)",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
			tables: []string{basicTable1.Name[1:]},
			want: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{},
			},
		},
		{
			desc: "table substring matches with regexp (include)",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
			tables: []string{"/" + basicTable1.Name[1:] + "/"},
			want: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
				},
			},
		},
		{
			desc: "table substring doesn't match without regexp (exclude)",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
			excludeTables: []string{basicTable1.Name[1:]},
			want: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
		},
		{
			desc: "table substring matches with regexp (exclude)",
			input: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable1,
					basicTable2,
				},
			},
			excludeTables: []string{"/" + basicTable1.Name[1:] + "/"},
			want: &tabletmanagerdatapb.SchemaDefinition{
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					basicTable2,
				},
			},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.desc, func(t *testing.T) {
			got, err := FilterTables(tc.input, tc.tables, tc.excludeTables, tc.includeViews)
			if tc.wantError != nil {
				require.Error(t, err)
				require.Equal(t, tc.wantError, err)
			} else {
				require.NoError(t, err)
				assert.Truef(t, proto.Equal(tc.want, got), "wanted: %v, got: %v", tc.want, got)
			}
		})
	}
}

func TestFillDatabaseNamePlaceholder(t *testing.T) {
	parser := sqlparser.NewTestParser()
	// Text such as this can be put in the copied schema by anyone who can run
	// DDL, e.g. in a table or column comment, a column name or a default value.
	// It must be copied literally and never be evaluated.
	tableSQL := "CREATE TABLE `{{.DatabaseName}}`.`t1` (\n" +
		"  `{{.}}` int DEFAULT NULL COMMENT '{{printf \"%c\" 39}}',\n" +
		"  `c2` varchar(10) DEFAULT '{{',\n" +
		"  `c3` varchar(10) DEFAULT '}}{{ end }}',\n" +
		"  PRIMARY KEY (`{{.}}`)\n" +
		") ENGINE=InnoDB COMMENT='{{printf \"%c\" 39}}; SELECT 1; -- '"
	testCases := []struct {
		name    string
		sql     string
		dbName  string
		want    string
		wantErr string
	}{
		{
			name:   "create database",
			sql:    "CREATE DATABASE IF NOT EXISTS `{{.DatabaseName}}` /*!40100 DEFAULT CHARACTER SET utf8mb4 */",
			dbName: "vt_ks",
			want:   "CREATE DATABASE IF NOT EXISTS `vt_ks` /*!40100 DEFAULT CHARACTER SET utf8mb4 */",
		},
		{
			name:   "template syntax in table definition is copied literally",
			sql:    tableSQL,
			dbName: "vt_ks",
			want:   strings.Replace(tableSQL, "{{.DatabaseName}}", "vt_ks", 1),
		},
		{
			name:   "view",
			sql:    "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW {{.DatabaseName}}.`v1` AS select '{{x' AS `a` from {{.DatabaseName}}.`t1`",
			dbName: "vt_ks",
			want:   "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW vt_ks.`v1` AS select '{{x' AS `a` from vt_ks.`t1`",
		},
		{
			name:   "trailing semicolon",
			sql:    "CREATE TABLE `{{.DatabaseName}}`.`t1` (id int);",
			dbName: "vt_ks",
			want:   "CREATE TABLE `vt_ks`.`t1` (id int);",
		},
		{
			name:   "multiple statements are rejected",
			sql:    "CREATE TABLE `{{.DatabaseName}}`.`t1` (id int) COMMENT=''; SELECT 1; -- '",
			dbName: "vt_ks",
			wantErr: "the definition copied from the source must be a single statement" +
				" but splits into 2 once the database name \"vt_ks\" is filled in;" +
				" tables on the destination are not the cause," +
				" check the source's definition and the destination's database name: ",
		},
		{
			// A view's placeholder is not quoted, so the database name, which
			// --init-db-name-override sets without validation, can split a
			// statement that is a single one before it is filled in. The check
			// must run on the filled statement, which is what is applied.
			name: "database name that splits the filled statement is rejected",
			sql: "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER" +
				" VIEW {{.DatabaseName}}.`v1`" +
				" AS select {{.DatabaseName}}.`t1`.`id` AS `id` from {{.DatabaseName}}.`t1`",
			dbName:  "vt_ks;x",
			wantErr: "splits into 4 once the database name \"vt_ks;x\" is filled in",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := FillDatabaseNamePlaceholder(parser, tc.sql, tc.dbName)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				// The source's definition or the destination's database
				// name must change before a retry can succeed.
				assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
