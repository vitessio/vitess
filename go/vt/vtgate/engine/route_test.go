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

package engine

import (
	"errors"
	"fmt"
	"strconv"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

var defaultSelectResult = sqltypes.MakeTestResult(
	sqltypes.MakeTestFields(
		"id",
		"int64",
	),
	"1",
)

func TestSelectUnsharded(t *testing.T) {
	sel := NewRoute(
		Unsharded,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)

	vc := &loggingVCursor{
		shards:  []string{"0"},
		results: []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
		`ExecuteMultiShard ks.0: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
		`StreamExecuteMulti dummy_select ks.0: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestInformationSchemaWithTableAndSchemaWithRoutedTables(t *testing.T) {
	stringListToExprList := func(in []string) []evalengine.Expr {
		var schema []evalengine.Expr
		for _, s := range in {
			schema = append(schema, evalengine.NewLiteralString([]byte(s), collations.SystemCollation))
		}
		return schema
	}

	type testCase struct {
		tableSchema []string
		tableName   map[string]evalengine.Expr
		testName    string
		expectedLog []string
		routed      bool
	}
	tests := []testCase{{
		testName:    "both schema and table predicates - routed table",
		tableSchema: []string{"schema"},
		tableName:   map[string]evalengine.Expr{"table_name": evalengine.NewLiteralString([]byte("table"), collations.SystemCollation)},
		routed:      true,
		expectedLog: []string{
			"FindTable(`schema`.`table`)",
			"ResolveDestinations routedKeyspace [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard routedKeyspace.1: dummy_select {__replacevtschemaname: %v table_name: %v} false false", sqltypes.Int64BindVariable(1), &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("routedTable")}),
		},
	}, {
		testName:    "both schema and table predicates - not routed",
		tableSchema: []string{"schema"},
		tableName:   map[string]evalengine.Expr{"table_name": evalengine.NewLiteralString([]byte("table"), collations.SystemCollation)},
		routed:      false,
		expectedLog: []string{
			"FindTable(`schema`.`table`)",
			"ResolveDestinations schema [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard schema.1: dummy_select {__replacevtschemaname: %v table_name: %v} false false", sqltypes.Int64BindVariable(1), &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("table")}),
		},
	}, {
		testName:    "multiple schema and table predicates",
		tableSchema: []string{"schema", "schema", "schema"},
		tableName:   map[string]evalengine.Expr{"t1": evalengine.NewLiteralString([]byte("table"), collations.SystemCollation), "t2": evalengine.NewLiteralString([]byte("table"), collations.SystemCollation), "t3": evalengine.NewLiteralString([]byte("table"), collations.SystemCollation)},
		routed:      false,
		expectedLog: []string{
			"FindTable(`schema`.`table`)",
			"FindTable(`schema`.`table`)",
			"FindTable(`schema`.`table`)",
			"ResolveDestinations schema [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard schema.1: dummy_select {__replacevtschemaname: %v t1: %v t2: %v t3: %v} false false", sqltypes.Int64BindVariable(1), &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("table")}, &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("table")}, &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("table")}),
		},
	}, {
		testName:  "table name predicate - routed table",
		tableName: map[string]evalengine.Expr{"table_name": evalengine.NewLiteralString([]byte("tableName"), collations.SystemCollation)},
		routed:    true,
		expectedLog: []string{
			"FindTable(tableName)",
			"ResolveDestinations routedKeyspace [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard routedKeyspace.1: dummy_select {__vtschemaname: type:VARCHAR table_name: %v} false false", &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("routedTable")}),
		},
	}, {
		testName:  "table name predicate - not routed",
		tableName: map[string]evalengine.Expr{"table_name": evalengine.NewLiteralString([]byte("tableName"), collations.SystemCollation)},
		routed:    false,
		expectedLog: []string{
			"FindTable(tableName)",
			"ResolveDestinations ks [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard ks.1: dummy_select {__vtschemaname: type:VARCHAR table_name: %v} false false", &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("tableName")}),
		},
	}, {
		testName:    "schema predicate",
		tableSchema: []string{"myKeyspace"},
		expectedLog: []string{
			"ResolveDestinations myKeyspace [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard myKeyspace.1: dummy_select {__replacevtschemaname: %v} false false", sqltypes.Int64BindVariable(1)),
		},
	}, {
		testName:    "multiple schema predicates",
		tableSchema: []string{"myKeyspace", "myKeyspace", "myKeyspace", "myKeyspace"},
		expectedLog: []string{
			"ResolveDestinations myKeyspace [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard myKeyspace.1: dummy_select {__replacevtschemaname: %v} false false", sqltypes.Int64BindVariable(1)),
		},
	}, {
		testName: "no predicates",
		expectedLog: []string{
			"ResolveDestinations ks [] Destinations:DestinationAnyShard()",
			"ExecuteMultiShard ks.1: dummy_select {} false false",
		},
	}}
	for _, tc := range tests {
		t.Run(tc.testName, func(t *testing.T) {
			sel := &Route{
				RoutingParameters: &RoutingParameters{
					Opcode: DBA,
					Keyspace: &vindexes.Keyspace{
						Name:    "ks",
						Sharded: false,
					},
					SysTableTableSchema: stringListToExprList(tc.tableSchema),
					SysTableTableName:   tc.tableName,
				},
				Query:      "dummy_select",
				FieldQuery: "dummy_select_field",
			}
			vc := &loggingVCursor{
				shards:  []string{"1"},
				results: []*sqltypes.Result{defaultSelectResult},
			}
			if tc.routed {
				vc.tableRoutes = tableRoutes{
					tbl: &vindexes.BaseTable{
						Name:     sqlparser.NewIdentifierCS("routedTable"),
						Keyspace: &vindexes.Keyspace{Name: "routedKeyspace"},
					},
				}
			}
			_, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
			require.NoError(t, err)
			vc.ExpectLog(t, tc.expectedLog)
		})
	}
}

func TestSystemTableSchemaLists(t *testing.T) {
	tuple := func(name string) evalengine.Expr {
		return evalengine.NewBindVarTuple(name, collations.SystemCollation.Collation)
	}
	literal := func(v string) evalengine.Expr {
		return evalengine.NewLiteralString([]byte(v), collations.SystemCollation)
	}
	replace := sqltypes.Int64BindVariable(1)
	tests := []struct {
		name        string
		schemas     []evalengine.Expr
		bindVars    map[string]*querypb.BindVariable
		expectedLog []string
		wantErr     string
	}{{
		name:    "single value routes like equality",
		schemas: []evalengine.Expr{tuple("schemas")},
		bindVars: map[string]*querypb.BindVariable{
			"schemas": sqltypes.TestBindVariable([]any{"myKeyspace"}),
		},
		expectedLog: []string{
			"ResolveDestinations myKeyspace [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard myKeyspace.1: dummy_select {__replacevtschemaname: %v schemas: %v} false false",
				replace, sqltypes.TestBindVariable([]any{"myKeyspace"})),
		},
	}, {
		name:    "duplicate values route like equality",
		schemas: []evalengine.Expr{tuple("schemas")},
		bindVars: map[string]*querypb.BindVariable{
			"schemas": sqltypes.TestBindVariable([]any{"myKeyspace", "myKeyspace"}),
		},
		expectedLog: []string{
			"ResolveDestinations myKeyspace [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard myKeyspace.1: dummy_select {__replacevtschemaname: %v schemas: %v} false false",
				replace, sqltypes.TestBindVariable([]any{"myKeyspace", "myKeyspace"})),
		},
	}, {
		name:    "NULL elements are ignored",
		schemas: []evalengine.Expr{tuple("schemas")},
		bindVars: map[string]*querypb.BindVariable{
			"schemas": sqltypes.TestBindVariable([]any{"myKeyspace", nil}),
		},
		expectedLog: []string{
			"ResolveDestinations myKeyspace [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard myKeyspace.1: dummy_select {__replacevtschemaname: %v schemas: %v} false false",
				replace, sqltypes.TestBindVariable([]any{"myKeyspace", nil})),
		},
	}, {
		name:    "all NULL matches nothing",
		schemas: []evalengine.Expr{tuple("schemas")},
		bindVars: map[string]*querypb.BindVariable{
			"schemas": sqltypes.TestBindVariable([]any{nil, nil}),
		},
		expectedLog: []string{
			"ResolveDestinations ks [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard ks.1: dummy_select {__vtschemaname: type:VARCHAR schemas: %v} false false",
				sqltypes.TestBindVariable([]any{nil, nil})),
		},
	}, {
		name:    "distinct values error",
		schemas: []evalengine.Expr{tuple("schemas")},
		bindVars: map[string]*querypb.BindVariable{
			"schemas": sqltypes.TestBindVariable([]any{"ks1", "ks2"}),
		},
		wantErr: "VT12001",
	}, {
		// predicates may be on different schema columns (KEY_COLUMN_USAGE has three)
		name:    "multi-name list errors even when another predicate names one of them",
		schemas: []evalengine.Expr{literal("myKeyspace"), tuple("schemas")},
		bindVars: map[string]*querypb.BindVariable{
			"schemas": sqltypes.TestBindVariable([]any{"myKeyspace", "other"}),
		},
		wantErr: "VT12001",
	}, {
		name:    "list naming no schema makes the query match nothing despite a scalar",
		schemas: []evalengine.Expr{literal("myKeyspace"), tuple("schemas")},
		bindVars: map[string]*querypb.BindVariable{
			"schemas": sqltypes.TestBindVariable([]any{nil}),
		},
		expectedLog: []string{
			"ResolveDestinations ks [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard ks.1: dummy_select {__vtschemaname: type:VARCHAR schemas: %v} false false",
				sqltypes.TestBindVariable([]any{nil})),
		},
	}, {
		name:    "scalar and list naming different schemas error",
		schemas: []evalengine.Expr{literal("myKeyspace"), tuple("schemas")},
		bindVars: map[string]*querypb.BindVariable{
			"schemas": sqltypes.TestBindVariable([]any{"ks1"}),
		},
		wantErr: "specifying two different database in the query is not supported",
	}, {
		name:    "lists agreeing after duplicates and NULLs route",
		schemas: []evalengine.Expr{tuple("s1"), tuple("s2")},
		bindVars: map[string]*querypb.BindVariable{
			"s1": sqltypes.TestBindVariable([]any{"myKeyspace", nil}),
			"s2": sqltypes.TestBindVariable([]any{"myKeyspace", "myKeyspace"}),
		},
		expectedLog: []string{
			"ResolveDestinations myKeyspace [] Destinations:DestinationAnyShard()",
			fmt.Sprintf("ExecuteMultiShard myKeyspace.1: dummy_select {__replacevtschemaname: %v s1: %v s2: %v} false false",
				replace, sqltypes.TestBindVariable([]any{"myKeyspace", nil}), sqltypes.TestBindVariable([]any{"myKeyspace", "myKeyspace"})),
		},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sel := &Route{
				RoutingParameters: &RoutingParameters{
					Opcode: DBA,
					Keyspace: &vindexes.Keyspace{
						Name:    "ks",
						Sharded: false,
					},
					SysTableTableSchema: tc.schemas,
				},
				Query:      "dummy_select",
				FieldQuery: "dummy_select_field",
			}
			vc := &loggingVCursor{
				shards:  []string{"1"},
				results: []*sqltypes.Result{defaultSelectResult},
			}
			_, err := sel.TryExecute(t.Context(), vc, tc.bindVars, false)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Equal(t, vtrpcpb.Code_UNIMPLEMENTED, vterrors.Code(err))
				return
			}
			require.NoError(t, err)
			vc.ExpectLog(t, tc.expectedLog)
		})
	}
}

// TestSystemTableRoutedTableRewritesEveryTableName pins that every routed
// table-name predicate is rewritten to its physical name, not just the first.
func TestSystemTableRoutedTableRewritesEveryTableName(t *testing.T) {
	sel := &Route{
		RoutingParameters: &RoutingParameters{
			Opcode:              DBA,
			Keyspace:            &vindexes.Keyspace{Name: "ks"},
			SysTableTableSchema: []evalengine.Expr{evalengine.NewLiteralString([]byte("schema"), collations.SystemCollation)},
			SysTableTableName: map[string]evalengine.Expr{
				"t1": evalengine.NewLiteralString([]byte("a"), collations.SystemCollation),
				"t2": evalengine.NewLiteralString([]byte("b"), collations.SystemCollation),
			},
		},
		Query:      "dummy_select",
		FieldQuery: "dummy_select_field",
	}
	vc := &loggingVCursor{
		shards:  []string{"1"},
		results: []*sqltypes.Result{defaultSelectResult},
		tableRoutes: tableRoutes{
			tbl: &vindexes.BaseTable{
				Name:     sqlparser.NewIdentifierCS("routedTable"),
				Keyspace: &vindexes.Keyspace{Name: "routedKeyspace"},
			},
		},
	}
	bindVars := map[string]*querypb.BindVariable{}

	_, err := sel.TryExecute(t.Context(), vc, bindVars, false)
	require.NoError(t, err)
	want := sqltypes.StringBindVariable("routedTable")
	assert.True(t, proto.Equal(want, bindVars["t1"]), "t1 = %v", bindVars["t1"])
	assert.True(t, proto.Equal(want, bindVars["t2"]), "t2 = %v", bindVars["t2"])
	assert.Contains(t, vc.log, "ResolveDestinations routedKeyspace [] Destinations:DestinationAnyShard()")
}

// sysTableNameInRoute builds a DBA route for `table_name IN ::tables`, keyed by
// the dedicated ::vttables while the expression reads the client's ::tables.
func sysTableNameInRoute() *Route {
	return &Route{
		RoutingParameters: &RoutingParameters{
			Opcode: DBA,
			Keyspace: &vindexes.Keyspace{
				Name:    "ks",
				Sharded: false,
			},
			SysTableTableName: map[string]evalengine.Expr{
				"vttables": evalengine.NewBindVarTuple("tables", collations.SystemCollation.Collation),
			},
		},
		Query:      "dummy_select",
		FieldQuery: "dummy_select_field",
	}
}

func TestSystemTableTableNameInSingleValueRoutedRewrite(t *testing.T) {
	sel := sysTableNameInRoute()
	vc := &loggingVCursor{
		shards:  []string{"1"},
		results: []*sqltypes.Result{defaultSelectResult},
		tableRoutes: tableRoutes{
			tbl: &vindexes.BaseTable{
				Name:     sqlparser.NewIdentifierCS("routedTable"),
				Keyspace: &vindexes.Keyspace{Name: "routedKeyspace"},
			},
		},
	}
	original := sqltypes.TestBindVariable([]any{"tableName"})
	bindVars := map[string]*querypb.BindVariable{
		"tables": original,
	}

	_, err := sel.TryExecute(t.Context(), vc, bindVars, false)
	require.NoError(t, err)
	require.NotNil(t, bindVars["vttables"])
	assert.Equal(t, querypb.Type_TUPLE, bindVars["vttables"].Type,
		"the rewritten query says `in ::vttables`, so the dedicated bind variable must be a tuple")
	assert.True(t, proto.Equal(original, bindVars["tables"]),
		"the client's list bind variable may be shared with other predicates and must never be rewritten")
	vc.ExpectLog(t, []string{
		"FindTable(tableName)",
		"ResolveDestinations routedKeyspace [] Destinations:DestinationAnyShard()",
		fmt.Sprintf("ExecuteMultiShard routedKeyspace.1: dummy_select {__vtschemaname: type:VARCHAR tables: %v vttables: %v} false false", original, sqltypes.TestBindVariable([]any{"routedTable"})),
	})
}

func TestSystemTableTableNameInMultiValueStaysUnrouted(t *testing.T) {
	sel := sysTableNameInRoute()
	vc := &loggingVCursor{
		shards:  []string{"1"},
		results: []*sqltypes.Result{defaultSelectResult},
	}
	original := sqltypes.TestBindVariable([]any{"t1", "t2"})
	bindVars := map[string]*querypb.BindVariable{
		"tables": original,
	}

	_, err := sel.TryExecute(t.Context(), vc, bindVars, false)
	require.NoError(t, err)
	assert.True(t, proto.Equal(original, bindVars["tables"]),
		"a multi-element table-name list must keep its original bind variable untouched")
	require.NotNil(t, bindVars["vttables"],
		"the rewritten query references the dedicated variable, so it must be populated even when the list contributes nothing to routing")
	assert.Equal(t, original.Values, bindVars["vttables"].Values,
		"a multi-element list is copied into the dedicated variable unchanged")
	vc.ExpectLog(t, []string{
		"ResolveDestinations ks [] Destinations:DestinationAnyShard()",
		fmt.Sprintf("ExecuteMultiShard ks.1: dummy_select {__vtschemaname: type:VARCHAR tables: %v vttables: %v} false false", original, bindVars["vttables"]),
	})
}

func TestSelectScatter(t *testing.T) {
	sel := NewRoute(
		Scatter,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)

	vc := &loggingVCursor{
		shards:  []string{"-20", "20-"},
		results: []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
		`ExecuteMultiShard ks.-20: dummy_select {} ks.20-: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
		`StreamExecuteMulti dummy_select ks.-20: {} ks.20-: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectEqualUnique(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("hash", "", nil)
	sel := NewRoute(
		EqualUnique,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)

	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralInt(1),
	}
	vc := &loggingVCursor{
		shards:  []string{"-20", "20-"},
		results: []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyspaceID(166b40b44aba4bd6)`, sqltypes.Int64BindVariable(1)),
		`ExecuteMultiShard ks.-20: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyspaceID(166b40b44aba4bd6)`, sqltypes.Int64BindVariable(1)),
		`StreamExecuteMulti dummy_select ks.-20: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectNone(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("hash", "", nil)
	sel := NewRoute(
		None,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)
	sel.Values = nil

	vc := &loggingVCursor{
		shards:  []string{"-20", "20-"},
		results: []*sqltypes.Result{},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.Empty(t, vc.log)
	expectResult(t, result, &sqltypes.Result{})

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	require.Empty(t, vc.log)
	require.Nil(t, result)

	vc.Rewind()

	// test with special no-routes handling
	sel.NoRoutesSpecialHandling = true
	result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShard ks.-20: dummy_select {} false false`,
	})
	expectResult(t, result, &sqltypes.Result{})

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`StreamExecuteMulti dummy_select ks.-20: {} `,
	})
	expectResult(t, result, &sqltypes.Result{})
}

func TestSelectEqualUniqueScatter(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("lookup_unique", "", map[string]string{
		"table":      "lkp",
		"from":       "from",
		"to":         "toc",
		"write_only": "true",
	})
	sel := NewRoute(
		EqualUnique,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)
	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralInt(1),
	}
	vc := &loggingVCursor{
		shards:       []string{"-20", "20-"},
		shardForKsid: []string{"-20", "20-"},
		results:      []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyRange(-)`, sqltypes.Int64BindVariable(1)),
		`ExecuteMultiShard ks.-20: dummy_select {} ks.20-: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyRange(-)`, sqltypes.Int64BindVariable(1)),
		`StreamExecuteMulti dummy_select ks.-20: {} ks.20-: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectEqual(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("lookup", "", map[string]string{
		"table": "lkp",
		"from":  "from",
		"to":    "toc",
	})
	sel := NewRoute(
		Equal,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)
	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralInt(1),
	}
	vc := &loggingVCursor{
		shards: []string{"-20", "20-"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"fromc|toc",
					"int64|varbinary",
				),
				"1|\x00",
				"1|\x80",
			),
			defaultSelectResult,
		},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyspaceIDs(00,80)`, sqltypes.Int64BindVariable(1)),
		`ExecuteMultiShard ks.-20: dummy_select {} ks.20-: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyspaceIDs(00,80)`, sqltypes.Int64BindVariable(1)),
		`StreamExecuteMulti dummy_select ks.-20: {} ks.20-: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectEqualNoRoute(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("lookup_unique", "", map[string]string{
		"table": "lkp",
		"from":  "from",
		"to":    "toc",
	})
	sel := NewRoute(
		Equal,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)
	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralInt(1),
	}

	vc := &loggingVCursor{shards: []string{"-20", "20-"}}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationNone()`, sqltypes.Int64BindVariable(1)),
	})
	expectResult(t, result, &sqltypes.Result{})

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationNone()`, sqltypes.Int64BindVariable(1)),
	})
	require.Nil(t, result)

	// test with special no-routes handling
	sel.NoRoutesSpecialHandling = true
	vc.Rewind()

	result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationNone()`, sqltypes.Int64BindVariable(1)),
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShard ks.-20: dummy_select {} false false`,
	})
	expectResult(t, result, &sqltypes.Result{})

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationNone()`, sqltypes.Int64BindVariable(1)),
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`StreamExecuteMulti dummy_select ks.-20: {} `,
	})
	expectResult(t, result, &sqltypes.Result{})
}

func TestINUnique(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("hash", "", nil)
	sel := NewRoute(
		IN,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)
	sel.Values = []evalengine.Expr{
		evalengine.TupleExpr{
			evalengine.NewLiteralInt(1),
			evalengine.NewLiteralInt(2),
			evalengine.NewLiteralInt(4),
		},
	}
	vc := &loggingVCursor{
		shards:       []string{"-20", "20-"},
		shardForKsid: []string{"-20", "-20", "20-"},
		results:      []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v %v %v] Destinations:DestinationKeyspaceID(166b40b44aba4bd6),DestinationKeyspaceID(06e7ea22ce92708f),DestinationKeyspaceID(d2fd8867d50d2dfe)`, sqltypes.Int64BindVariable(1), sqltypes.Int64BindVariable(2), sqltypes.Int64BindVariable(4)),
		`ExecuteMultiShard ` +
			fmt.Sprintf(`ks.-20: dummy_select {__vals: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("2")}}}) +
			fmt.Sprintf(`ks.20-: dummy_select {__vals: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("4")}}}) +
			`false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v %v %v] Destinations:DestinationKeyspaceID(166b40b44aba4bd6),DestinationKeyspaceID(06e7ea22ce92708f),DestinationKeyspaceID(d2fd8867d50d2dfe)`, sqltypes.Int64BindVariable(1), sqltypes.Int64BindVariable(2), sqltypes.Int64BindVariable(4)),
		fmt.Sprintf(`StreamExecuteMulti dummy_select ks.-20: {__vals: %v} ks.20-: {__vals: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("2")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("4")}}}),
	})
	expectResult(t, result, defaultSelectResult)
}

func TestINNonUnique(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("lookup", "", map[string]string{
		"table": "lkp",
		"from":  "from",
		"to":    "toc",
	})
	sel := NewRoute(
		IN,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)
	sel.Values = []evalengine.Expr{
		evalengine.TupleExpr{
			evalengine.NewLiteralInt(1),
			evalengine.NewLiteralInt(2),
			evalengine.NewLiteralInt(4),
		},
	}

	fields := sqltypes.MakeTestFields(
		"fromc|toc",
		"int64|varbinary",
	)
	vc := &loggingVCursor{
		shards: []string{"-20", "20-"},
		results: []*sqltypes.Result{
			// 1 will be sent to both shards.
			// 2 will go to -20.
			// 4 will go to 20-.
			sqltypes.MakeTestResult(
				fields,
				"1|\x00",
				"1|\x80",
				"2|\x00",
				"4|\x80",
			),
			defaultSelectResult,
		},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("2")}, {Type: sqltypes.Int64, Value: []byte("4")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v %v %v] Destinations:DestinationKeyspaceIDs(00,80),DestinationKeyspaceIDs(00),DestinationKeyspaceIDs(80)`, sqltypes.Int64BindVariable(1), sqltypes.Int64BindVariable(2), sqltypes.Int64BindVariable(4)),
		`ExecuteMultiShard ` +
			fmt.Sprintf(`ks.-20: dummy_select {__vals: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("2")}}}) +
			fmt.Sprintf(`ks.20-: dummy_select {__vals: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("4")}}}) +
			`false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("2")}, {Type: sqltypes.Int64, Value: []byte("4")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v %v %v] Destinations:DestinationKeyspaceIDs(00,80),DestinationKeyspaceIDs(00),DestinationKeyspaceIDs(80)`, sqltypes.Int64BindVariable(1), sqltypes.Int64BindVariable(2), sqltypes.Int64BindVariable(4)),
		fmt.Sprintf(`StreamExecuteMulti dummy_select ks.-20: {__vals: %v} ks.20-: {__vals: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("2")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("4")}}}),
	})
	expectResult(t, result, defaultSelectResult)
}

func TestMultiEqual(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("hash", "", nil)
	sel := NewRoute(
		MultiEqual,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)
	sel.Values = []evalengine.Expr{
		evalengine.TupleExpr{
			evalengine.NewLiteralInt(1),
			evalengine.NewLiteralInt(2),
			evalengine.NewLiteralInt(4),
		},
	}

	vc := &loggingVCursor{
		shards:       []string{"-20", "20-"},
		shardForKsid: []string{"-20", "-20", "20-"},
		results:      []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v %v %v] Destinations:DestinationKeyspaceID(166b40b44aba4bd6),DestinationKeyspaceID(06e7ea22ce92708f),DestinationKeyspaceID(d2fd8867d50d2dfe)`, sqltypes.Int64BindVariable(1), sqltypes.Int64BindVariable(2), sqltypes.Int64BindVariable(4)),
		`ExecuteMultiShard ks.-20: dummy_select {} ks.20-: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v %v %v] Destinations:DestinationKeyspaceID(166b40b44aba4bd6),DestinationKeyspaceID(06e7ea22ce92708f),DestinationKeyspaceID(d2fd8867d50d2dfe)`, sqltypes.Int64BindVariable(1), sqltypes.Int64BindVariable(2), sqltypes.Int64BindVariable(4)),
		`StreamExecuteMulti dummy_select ks.-20: {} ks.20-: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectLike(t *testing.T) {
	subshard, _ := vindexes.CreateVindex("cfc", "cfc", map[string]string{"hash": "md5", "offsets": "[1,2]"})
	vindex := subshard.(*vindexes.CFC).PrefixVindex()
	vc := &loggingVCursor{
		// we have shards '-0c80', '0c80-0d', '0d-40', '40-80', '80-'
		shards:  []string{"\x0c\x80", "\x0d", "\x40", "\x80"},
		results: []*sqltypes.Result{defaultSelectResult},
	}

	sel := NewRoute(
		Equal,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)

	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralString([]byte("a%"), collations.SystemCollation),
	}
	// md5("a") = 0cc175b9c0f1b6a831c399e269772661
	// keyspace id prefix for "a" is 0x0c
	vc.shardForKsid = []string{"-0c80", "0c80-0d"}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	// range 0c-0d hits 2 shards ks.-0c80 ks.0c80-0d;
	// note that 0c-0d should not hit ks.0d-40
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyRange(0c-0d)`, &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("a%")}),
		`ExecuteMultiShard ks.-0c80: dummy_select {} ks.0c80-0d: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()

	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyRange(0c-0d)`, &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("a%")}),
		`StreamExecuteMulti dummy_select ks.-0c80: {} ks.0c80-0d: {} `,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()

	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralString([]byte("ab%"), collations.SystemCollation),
	}
	// md5("b") = 92eb5ffee6ae2fec3ad71c777531578f
	// keyspace id prefix for "ab" is 0x0c92
	// adding one byte to the prefix just hit one shard
	vc.shardForKsid = []string{"0c80-0d"}
	result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyRange(0c92-0c93)`, &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("ab%")}),
		`ExecuteMultiShard ks.0c80-0d: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()

	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	vc.ExpectLog(t, []string{
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationKeyRange(0c92-0c93)`, &querypb.BindVariable{Type: querypb.Type_VARCHAR, Value: []byte("ab%")}),
		`StreamExecuteMulti dummy_select ks.0c80-0d: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectNext(t *testing.T) {
	sel := NewRoute(
		Next,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)

	vc := &loggingVCursor{
		shards:  []string{"-"},
		results: []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
		`ExecuteMultiShard ks.-: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, _ = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
		`StreamExecuteMulti dummy_select ks.-: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectDBA(t *testing.T) {
	sel := NewRoute(
		DBA,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)

	vc := &loggingVCursor{
		shards:  []string{"-20", "20-"},
		results: []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShard ks.-20: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, _ = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`StreamExecuteMulti dummy_select ks.-20: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectReference(t *testing.T) {
	sel := NewRoute(
		Reference,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)

	vc := &loggingVCursor{
		shards:  []string{"-20", "20-"},
		results: []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShard ks.-20: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, _ = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`StreamExecuteMulti dummy_select ks.-20: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestRouteGetFields(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("lookup_unique", "", map[string]string{
		"table": "lkp",
		"from":  "from",
		"to":    "toc",
	})
	sel := NewRoute(
		Equal,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex.(vindexes.SingleColumn)
	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralInt(1),
	}

	vc := &loggingVCursor{shards: []string{"-20", "20-"}}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationNone()`, sqltypes.Int64BindVariable(1)),
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShard ks.-20: dummy_select_field {} false false`,
	})
	expectResult(t, result, &sqltypes.Result{})

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationNone()`, sqltypes.Int64BindVariable(1)),
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShard ks.-20: dummy_select_field {} false false`,
	})
	expectResult(t, result, &sqltypes.Result{})
	vc.Rewind()

	// test with special no-routes handling
	sel.NoRoutesSpecialHandling = true
	result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationNone()`, sqltypes.Int64BindVariable(1)),
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShard ks.-20: dummy_select {} false false`,
	})
	expectResult(t, result, &sqltypes.Result{})

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		fmt.Sprintf(`Execute select from, toc from lkp where from in ::from from: %v false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}),
		fmt.Sprintf(`ResolveDestinations ks [%v] Destinations:DestinationNone()`, sqltypes.Int64BindVariable(1)),
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`StreamExecuteMulti dummy_select ks.-20: {} `,
	})
	expectResult(t, result, &sqltypes.Result{})
}

func TestRouteSort(t *testing.T) {
	sel := NewRoute(
		Scatter,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.OrderBy = []evalengine.OrderByParams{{
		Col:             0,
		WeightStringCol: -1,
	}}
	vc := &loggingVCursor{
		shards: []string{"-20", "20-"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"id",
					"int64",
				),
				"1",
				"1",
				"3",
				"2",
			), sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"id",
					"int64",
				),
			),
		},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantResult := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"id",
			"int64",
		),
		"1",
		"1",
		"2",
		"3",
	)
	expectResult(t, result, wantResult)

	sel.OrderBy[0].Desc = true
	vc.Rewind()
	result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantResult = sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"id",
			"int64",
		),
		"3",
		"2",
		"1",
		"1",
	)
	expectResult(t, result, wantResult)

	vc = &loggingVCursor{
		shards: []string{"-20", "20-"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"id",
					"varchar",
				),
				"1",
				"2",
				"3",
			),
		},
	}
	_, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.EqualError(t, err, `cannot compare strings, collation is unknown or unsupported (collation ID: 0)`)
}

func TestRouteSortWeightStrings(t *testing.T) {
	sel := NewRoute(
		Scatter,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.OrderBy = []evalengine.OrderByParams{{
		Col:             1,
		WeightStringCol: 0,
	}}

	vc := &loggingVCursor{
		shards: []string{"-20", "20-"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"weightString|normal",
					"varbinary|varchar",
				),
				"v|x",
				"g|d",
				"a|a",
				"c|t",
				"f|p",
			),
		},
	}

	var result *sqltypes.Result
	var wantResult *sqltypes.Result
	var err error
	t.Run("Sort using Weight Strings", func(t *testing.T) {
		result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.NoError(t, err)
		wantResult = sqltypes.MakeTestResult(
			sqltypes.MakeTestFields(
				"weightString|normal",
				"varbinary|varchar",
			),
			"a|a",
			"c|t",
			"f|p",
			"g|d",
			"v|x",
		)
		expectResult(t, result, wantResult)
	})

	t.Run("Descending ordering using weighted strings", func(t *testing.T) {
		sel.OrderBy[0].Desc = true
		vc.Rewind()
		result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.NoError(t, err)
		wantResult = sqltypes.MakeTestResult(
			sqltypes.MakeTestFields(
				"weightString|normal",
				"varbinary|varchar",
			),
			"v|x",
			"g|d",
			"f|p",
			"c|t",
			"a|a",
		)
		expectResult(t, result, wantResult)
	})

	t.Run("Error when no weight string set", func(t *testing.T) {
		sel.OrderBy = []evalengine.OrderByParams{{
			Col:             1,
			WeightStringCol: -1,
		}}

		vc = &loggingVCursor{
			shards: []string{"-20", "20-"},
			results: []*sqltypes.Result{
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields(
						"weightString|normal",
						"varbinary|varchar",
					),
					"v|x",
					"g|d",
					"a|a",
					"c|t",
					"f|p",
				),
			},
		}
		_, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.EqualError(t, err, `cannot compare strings, collation is unknown or unsupported (collation ID: 0)`)
	})
}

func TestRouteSortCollation(t *testing.T) {
	sel := NewRoute(
		Scatter,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)

	collationID, _ := collations.MySQL8().LookupID("utf8mb4_hu_0900_ai_ci")

	sel.OrderBy = []evalengine.OrderByParams{{
		Col:  0,
		Type: evalengine.NewType(sqltypes.VarChar, collationID),
	}}

	vc := &loggingVCursor{
		shards: []string{"-20", "20-"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"normal",
					"varchar",
				),
				"c",
				"d",
				"cs",
				"cs",
				"c",
			),
		},
	}

	var result *sqltypes.Result
	var wantResult *sqltypes.Result
	var err error
	t.Run("Sort using Collation", func(t *testing.T) {
		result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.NoError(t, err)
		wantResult = sqltypes.MakeTestResult(
			sqltypes.MakeTestFields(
				"normal",
				"varchar",
			),
			"c",
			"c",
			"cs",
			"cs",
			"d",
		)
		expectResult(t, result, wantResult)
	})

	t.Run("Descending ordering using Collation", func(t *testing.T) {
		sel.OrderBy[0].Desc = true
		vc.Rewind()
		result, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.NoError(t, err)
		wantResult = sqltypes.MakeTestResult(
			sqltypes.MakeTestFields(
				"normal",
				"varchar",
			),
			"d",
			"cs",
			"cs",
			"c",
			"c",
		)
		expectResult(t, result, wantResult)
	})

	t.Run("Error when Unknown Collation", func(t *testing.T) {
		sel.OrderBy = []evalengine.OrderByParams{{
			Col: 0,
		}}

		vc := &loggingVCursor{
			shards: []string{"-20", "20-"},
			results: []*sqltypes.Result{
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields(
						"normal",
						"varchar",
					),
					"c",
					"d",
					"cs",
					"cs",
					"c",
				),
			},
		}
		_, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.EqualError(t, err, "cannot compare strings, collation is unknown or unsupported (collation ID: 0)")
	})

	t.Run("Error when Unsupported Collation", func(t *testing.T) {
		sel.OrderBy = []evalengine.OrderByParams{{
			Col:  0,
			Type: evalengine.NewType(sqltypes.Unknown, 1111),
		}}

		vc := &loggingVCursor{
			shards: []string{"-20", "20-"},
			results: []*sqltypes.Result{
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields(
						"normal",
						"varchar",
					),
					"c",
					"d",
					"cs",
					"cs",
					"c",
				),
			},
		}
		_, err = sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.EqualError(t, err, "cannot compare strings, collation is unknown or unsupported (collation ID: 1111)")
	})
}

func TestRouteSortTruncate(t *testing.T) {
	sel := NewRoute(
		Scatter,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.OrderBy = []evalengine.OrderByParams{{
		Col: 0,
	}}
	sel.TruncateColumnCount = 1

	vc := &loggingVCursor{
		shards: []string{"-20", "20-"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"id|col",
					"int64|int64",
				),
				"1|1",
				"1|1",
				"3|1",
				"2|1",
			),
		},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantResult := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"id",
			"int64",
		),
		"1",
		"1",
		"2",
		"3",
	)
	expectResult(t, result, wantResult)
}

func TestRouteSortWithSingleShard(t *testing.T) {
	sel := NewRoute(
		Unsharded,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.OrderBy = []evalengine.OrderByParams{{
		Col: 0,
	}}

	result := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"id|col",
			"int64|int64",
		),
		"1|1",
		"1|1",
		"3|1",
		"2|1",
	)
	vc := &loggingVCursor{
		shards: []string{"0"},
		results: []*sqltypes.Result{
			result,
		},
	}
	res, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	wantResult := result
	// we need the results to be unsorted here.
	// Even though the route has an ORDER BY clause, it should not be sorted because there is only one shard,
	// and we expect the incoming results to be sorted.
	expectResult(t, res, wantResult)
}

func TestRouteStreamSortWithSingleShard(t *testing.T) {
	sel := NewRoute(
		Unsharded,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.OrderBy = []evalengine.OrderByParams{{
		Col: 0,
	}}

	created := false
	oldCreate := createMergeSort
	createMergeSort = func(
		prims []StreamExecutor,
		orderBy evalengine.Comparison,
		scatterErrorsAsWarnings bool,
		fetchLastInsertID bool,
	) *MergeSort {
		created = true
		return oldCreate(prims, orderBy, scatterErrorsAsWarnings, fetchLastInsertID)
	}
	defer func() {
		// restore the original function so we don't mess up other tests
		createMergeSort = oldCreate
	}()

	result := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"id|col",
			"int64|int64",
		),
		"1|1",
		"1|1",
		"3|1",
		"2|1",
	)
	vc := &loggingVCursor{
		shards: []string{"0"},
		results: []*sqltypes.Result{
			result,
		},
	}
	_, err := wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	require.False(t, created, "MergeSort should not be created when there is only one shard")
}

func TestRouteStreamTruncate(t *testing.T) {
	sel := NewRoute(
		Unsharded,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.TruncateColumnCount = 1

	vc := &loggingVCursor{
		shards: []string{"0"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"id|col",
					"int64|int64",
				),
				"1|1",
				"2|1",
			),
		},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
		`ExecuteMultiShard ks.0: dummy_select {} false false`,
	})
	wantResult := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"id",
			"int64",
		),
		"1",
		"2",
	)
	expectResult(t, result, wantResult)
}

func TestRouteStreamSortTruncate(t *testing.T) {
	sel := NewRoute(
		Unsharded,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.OrderBy = []evalengine.OrderByParams{{
		Col: 0,
	}}
	sel.TruncateColumnCount = 1

	vc := &loggingVCursor{
		shards: []string{"0"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"id|col",
					"int64|int64",
				),
				"1|1",
				"2|1",
			),
		},
	}
	result, err := wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
		`StreamExecuteMulti dummy_select ks.0: {} `,
	})

	// We're not really testing sort functionality here because that part is tested
	// in merge_sort_test. We're only testing that truncation happens even if sort
	// is enabled, which is a different code path from unsorted truncate.
	wantResult := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"id",
			"int64",
		),
		"1",
		"2",
	)
	expectResult(t, result, wantResult)
}

func TestParamsFail(t *testing.T) {
	sel := NewRoute(
		Unsharded,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: false,
		},
		"dummy_select",
		"dummy_select_field",
	)

	vc := &loggingVCursor{shardErr: errors.New("shard error")}
	_, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.EqualError(t, err, `shard error`)

	vc.Rewind()
	_, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.EqualError(t, err, `shard error`)
}

func TestExecFail(t *testing.T) {
	t.Run("unsharded", func(t *testing.T) {
		// Unsharded error
		sel := NewRoute(
			Unsharded,
			&vindexes.Keyspace{
				Name:    "ks",
				Sharded: false,
			},
			"dummy_select",
			"dummy_select_field",
		)

		vc := &loggingVCursor{shards: []string{"0"}, resultErr: vterrors.NewErrorf(vtrpcpb.Code_CANCELED, vterrors.QueryInterrupted, "query timeout")}
		_, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.EqualError(t, err, `query timeout`)
		assert.Empty(t, vc.warnings)

		vc.Rewind()
		_, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
		require.EqualError(t, err, `query timeout`)
	})

	t.Run("normal route with no scatter errors as warnings", func(t *testing.T) {
		// Scatter fails if one of N fails without ScatterErrorsAsWarnings
		sel := NewRoute(
			Scatter,
			&vindexes.Keyspace{
				Name:    "ks",
				Sharded: true,
			},
			"dummy_select",
			"dummy_select_field",
		)

		vc := &loggingVCursor{
			shards:  []string{"-20", "20-"},
			results: []*sqltypes.Result{defaultSelectResult},
			multiShardErrs: []error{
				errors.New("result error -20"),
			},
		}
		_, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.EqualError(t, err, `result error -20`)
		vc.ExpectWarnings(t, nil)
		vc.ExpectLog(t, []string{
			`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
			`ExecuteMultiShard ks.-20: dummy_select {} ks.20-: dummy_select {} false false`,
		})
	})

	t.Run("ScatterErrorsAsWarnings", func(t *testing.T) {
		// Scatter succeeds if one of N fails with ScatterErrorsAsWarnings
		sel := NewRoute(
			Scatter,
			&vindexes.Keyspace{
				Name:    "ks",
				Sharded: true,
			},
			"dummy_select",
			"dummy_select_field",
		)
		sel.ScatterErrorsAsWarnings = true

		vc := &loggingVCursor{
			shards:  []string{"-20", "20-"},
			results: []*sqltypes.Result{defaultSelectResult},
			multiShardErrs: []error{
				errors.New("result error -20"),
				nil,
			},
		}
		result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
		require.NoError(t, err, "unexpected ScatterErrorsAsWarnings error %v", err)
		vc.ExpectLog(t, []string{
			`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
			`ExecuteMultiShard ks.-20: dummy_select {} ks.20-: dummy_select {} false false`,
		})
		expectResult(t, result, defaultSelectResult)

		vc.Rewind()
		vc.resultErr = sqlerror.NewSQLError(sqlerror.ERQueryInterrupted, "", "query timeout -20")
		// test when there is order by column
		sel.OrderBy = []evalengine.OrderByParams{{
			WeightStringCol: -1,
			Col:             0,
		}}
		_, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
		require.NoError(t, err, "unexpected ScatterErrorsAsWarnings error %v", err)
		vc.ExpectWarnings(t, []*querypb.QueryWarning{{Code: uint32(sqlerror.ERQueryInterrupted), Message: "query timeout -20 (errno 1317) (sqlstate HY000)"}})
	})
}

func TestSelectEqualUniqueMultiColumnVindex(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("region_experimental", "", map[string]string{"region_bytes": "1"})
	sel := NewRoute(
		EqualUnique,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralInt(1),
		evalengine.NewLiteralInt(2),
	}

	vc := &loggingVCursor{
		shards:  []string{"-20", "20-"},
		results: []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(1) INT64(2)]] Destinations:DestinationKeyspaceID(0106e7ea22ce92708f)`,
		`ExecuteMultiShard ks.-20: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(1) INT64(2)]] Destinations:DestinationKeyspaceID(0106e7ea22ce92708f)`,
		`StreamExecuteMulti dummy_select ks.-20: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestSelectEqualMultiColumnVindex(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("region_experimental", "", map[string]string{"region_bytes": "1"})
	vc := &loggingVCursor{
		shards:       []string{"-20", "20-"},
		shardForKsid: []string{"-20", "20-"},
		results:      []*sqltypes.Result{defaultSelectResult},
	}
	sel := NewRoute(
		Equal,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{evalengine.NewLiteralInt(32)}

	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(32)]] Destinations:DestinationKeyRange(20-21)`,
		`ExecuteMultiShard ks.-20: dummy_select {} ks.20-: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(32)]] Destinations:DestinationKeyRange(20-21)`,
		`StreamExecuteMulti dummy_select ks.-20: {} ks.20-: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

func TestINMultiColumnVindex(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("region_experimental", "", map[string]string{"region_bytes": "1"})
	sel := NewRoute(
		IN,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{
		evalengine.NewTupleExpr(
			evalengine.NewLiteralInt(1),
			evalengine.NewLiteralInt(2),
		),
		evalengine.NewTupleExpr(
			evalengine.NewLiteralInt(3),
			evalengine.NewLiteralInt(4),
		),
	}

	vc := &loggingVCursor{
		shards:       []string{"-20", "20-"},
		shardForKsid: []string{"-20", "20-", "20-", "20-"},
		results:      []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(1) INT64(3)] [INT64(1) INT64(4)] [INT64(2) INT64(3)] [INT64(2) INT64(4)]] Destinations:DestinationKeyspaceID(014eb190c9a2fa169c),DestinationKeyspaceID(01d2fd8867d50d2dfe),DestinationKeyspaceID(024eb190c9a2fa169c),DestinationKeyspaceID(02d2fd8867d50d2dfe)`,
		fmt.Sprintf(`ExecuteMultiShard ks.-20: dummy_select {__vals0: %v __vals1: %v} ks.20-: dummy_select {__vals0: %v __vals1: %v} false false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("3")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("2")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("4")}, {Type: sqltypes.Int64, Value: []byte("3")}}}),
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(1) INT64(3)] [INT64(1) INT64(4)] [INT64(2) INT64(3)] [INT64(2) INT64(4)]] Destinations:DestinationKeyspaceID(014eb190c9a2fa169c),DestinationKeyspaceID(01d2fd8867d50d2dfe),DestinationKeyspaceID(024eb190c9a2fa169c),DestinationKeyspaceID(02d2fd8867d50d2dfe)`,
		fmt.Sprintf(`StreamExecuteMulti dummy_select ks.-20: {__vals0: %v __vals1: %v} ks.20-: {__vals0: %v __vals1: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("3")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("1")}, {Type: sqltypes.Int64, Value: []byte("2")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("4")}, {Type: sqltypes.Int64, Value: []byte("3")}}}),
	})
	expectResult(t, result, defaultSelectResult)
}

func TestINMixedMultiColumnComparision(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("region_experimental", "", map[string]string{"region_bytes": "1"})
	sel := NewRoute(
		IN,
		&vindexes.Keyspace{
			Name:    "ks",
			Sharded: true,
		},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{
		evalengine.NewLiteralInt(1),
		evalengine.NewTupleExpr(
			evalengine.NewLiteralInt(3),
			evalengine.NewLiteralInt(4),
		),
	}

	vc := &loggingVCursor{
		shards:       []string{"-20", "20-"},
		shardForKsid: []string{"-20", "20-"},
		results:      []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(1) INT64(3)] [INT64(1) INT64(4)]] Destinations:DestinationKeyspaceID(014eb190c9a2fa169c),DestinationKeyspaceID(01d2fd8867d50d2dfe)`,
		fmt.Sprintf(`ExecuteMultiShard ks.-20: dummy_select {__vals1: %v} ks.20-: dummy_select {__vals1: %v} false false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("3")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("4")}}}),
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(1) INT64(3)] [INT64(1) INT64(4)]] Destinations:DestinationKeyspaceID(014eb190c9a2fa169c),DestinationKeyspaceID(01d2fd8867d50d2dfe)`,
		fmt.Sprintf(`StreamExecuteMulti dummy_select ks.-20: {__vals1: %v} ks.20-: {__vals1: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("3")}}}, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: sqltypes.Int64, Value: []byte("4")}}}),
	})
	expectResult(t, result, defaultSelectResult)
}

func TestMultiEqualMultiCol(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("region_experimental", "", map[string]string{"region_bytes": "1"})
	sel := NewRoute(
		MultiEqual,
		&vindexes.Keyspace{Name: "ks", Sharded: true},
		"dummy_select",
		"dummy_select_field",
	)
	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{
		evalengine.NewTupleExpr(
			evalengine.NewLiteralInt(1),
			evalengine.NewLiteralInt(3),
		),
		evalengine.NewTupleExpr(
			evalengine.NewLiteralInt(2),
			evalengine.NewLiteralInt(4),
		),
	}

	vc := &loggingVCursor{
		shards:       []string{"-20", "20-40", "40-"},
		shardForKsid: []string{"-20", "40-"},
		results:      []*sqltypes.Result{defaultSelectResult},
	}
	result, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(1) INT64(2)] [INT64(3) INT64(4)]] Destinations:DestinationKeyspaceID(0106e7ea22ce92708f),DestinationKeyspaceID(03d2fd8867d50d2dfe)`,
		`ExecuteMultiShard ks.-20: dummy_select {} ks.40-: dummy_select {} false false`,
	})
	expectResult(t, result, defaultSelectResult)

	vc.Rewind()
	result, err = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol ks [[INT64(1) INT64(2)] [INT64(3) INT64(4)]] Destinations:DestinationKeyspaceID(0106e7ea22ce92708f),DestinationKeyspaceID(03d2fd8867d50d2dfe)`,
		`StreamExecuteMulti dummy_select ks.-20: {} ks.40-: {} `,
	})
	expectResult(t, result, defaultSelectResult)
}

// TestMultiEqualMultiColTupleArgs checks that a MultiEqual route on a multi-column vindex with
// tuple arguments sends each shard only the tuples that map to it, built from the bind
// variables as the client sent them.
func TestMultiEqualMultiColTupleArgs(t *testing.T) {
	vindex, err := vindexes.CreateVindex("region_experimental", "", map[string]string{"region_bytes": "1"})
	require.NoError(t, err)
	sel := NewRoute(
		MultiEqual,
		&vindexes.Keyspace{Name: "ks", Sharded: true},
		"select 1 from t where (a, b, c) in ::__vals",
		"dummy_select_field",
	)
	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{
		evalengine.NewTupleExpr(
			evalengine.NewBindVar("a1", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
			evalengine.NewBindVar("a2", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
			evalengine.NewBindVar("a3", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
		),
		evalengine.NewTupleExpr(
			evalengine.NewBindVar("b1", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
			evalengine.NewBindVar("b2", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
			evalengine.NewBindVar("b3", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
		),
	}
	sel.TupleArgs = [][]string{{"a1", "b1", "c1"}, {"a2", "b2", "c2"}, {"a3", "b3", "c3"}}
	bindVars := map[string]*querypb.BindVariable{
		"a1": sqltypes.Int64BindVariable(1),
		"b1": sqltypes.Int64BindVariable(2),
		"c1": {Type: querypb.Type_HEXVAL, Value: []byte("x'1F'")},
		"a2": sqltypes.Int64BindVariable(3),
		"b2": sqltypes.Int64BindVariable(4),
		"c2": sqltypes.StringBindVariable("x"),
		"a3": sqltypes.Int64BindVariable(5),
		"b3": sqltypes.Int64BindVariable(6),
		"c3": sqltypes.NullBindVariable,
	}

	tuple := func(vals ...sqltypes.Value) *querypb.Value {
		return sqltypes.TupleToProto(vals)
	}
	tuple1 := tuple(sqltypes.NewInt64(1), sqltypes.NewInt64(2), sqltypes.MakeTrusted(sqltypes.HexVal, []byte("x'1F'")))
	tuple2 := tuple(sqltypes.NewInt64(3), sqltypes.NewInt64(4), sqltypes.NewVarChar("x"))
	tuple3 := tuple(sqltypes.NewInt64(5), sqltypes.NewInt64(6), sqltypes.NULL)

	vc := &loggingVCursor{
		shards:       []string{"-20", "20-40", "40-"},
		shardForKsid: []string{"-20", "40-", "-20"},
	}
	rss, shardBindVars, err := sel.findRoute(t.Context(), vc, bindVars)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [` + tuple1.String() + ` ` + tuple2.String() + ` ` + tuple3.String() + `] Destinations:DestinationKeyspaceID(0106e7ea22ce92708f),DestinationKeyspaceID(03d2fd8867d50d2dfe),DestinationKeyspaceID(05f098480ac4c4be71)`,
	})
	require.Len(t, rss, 2)
	require.Len(t, shardBindVars, 2)
	assert.Equal(t, "-20", rss[0].Target.Shard)
	assert.Equal(t, "40-", rss[1].Target.Shard)
	assert.Equal(t, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{tuple1, tuple3}}, shardBindVars[0][ListVarName])
	assert.Equal(t, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{tuple2}}, shardBindVars[1][ListVarName])
	for _, bvs := range shardBindVars {
		// the client's bind variables are still sent
		assert.Len(t, bvs, len(bindVars)+1)
	}

	t.Run("missing bind variable", func(t *testing.T) {
		delete(bindVars, "c2")
		_, _, err := sel.findRoute(t.Context(), &loggingVCursor{shards: []string{"-20", "20-"}}, bindVars)
		require.ErrorContains(t, err, "query arguments missing for c2")
		require.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
	})
}

// TestMultiEqualMultiColTupleArgsUnmapped checks that a tuple that the vindex maps to no shard
// still goes to every shard that the route targets. MySQL can find it equal to rows there: the
// hash vindex can't map 252.0, but MySQL compares it equal to 252.
func TestMultiEqualMultiColTupleArgsUnmapped(t *testing.T) {
	vindex, err := vindexes.CreateVindex("multicol", "", map[string]string{
		"column_count":  "2",
		"column_vindex": "hash,binary",
	})
	require.NoError(t, err)
	sel := NewRoute(
		MultiEqual,
		&vindexes.Keyspace{Name: "ks", Sharded: true},
		"select 1 from t where (a, b) in ::__vals",
		"dummy_select_field",
	)
	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{
		evalengine.NewTupleExpr(
			evalengine.NewBindVar("a1", evalengine.NewType(sqltypes.Decimal, collations.CollationBinaryID)),
			evalengine.NewBindVar("a2", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
			evalengine.NewBindVar("a3", evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)),
		),
		evalengine.NewTupleExpr(
			evalengine.NewBindVar("b1", evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID)),
			evalengine.NewBindVar("b2", evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID)),
			evalengine.NewBindVar("b3", evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID)),
		),
	}
	sel.TupleArgs = [][]string{{"a1", "b1"}, {"a2", "b2"}, {"a3", "b3"}}
	bindVars := map[string]*querypb.BindVariable{
		"a1": sqltypes.DecimalBindVariable("252.0"),
		"b1": sqltypes.StringBindVariable("x"),
		"a2": sqltypes.Int64BindVariable(252),
		"b2": sqltypes.StringBindVariable("y"),
		"a3": sqltypes.Int64BindVariable(606),
		"b3": sqltypes.StringBindVariable("z"),
	}
	unmapped := sqltypes.TupleToProto([]sqltypes.Value{sqltypes.NewDecimal("252.0"), sqltypes.NewVarChar("x")})
	tuple2 := sqltypes.TupleToProto([]sqltypes.Value{sqltypes.NewInt64(252), sqltypes.NewVarChar("y")})
	tuple3 := sqltypes.TupleToProto([]sqltypes.Value{sqltypes.NewInt64(606), sqltypes.NewVarChar("z")})

	vc := &loggingVCursor{
		shards:       []string{"-20", "20-"},
		shardForKsid: []string{"-20", "20-"},
	}
	rss, shardBindVars, err := sel.findRoute(t.Context(), vc, bindVars)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [` + unmapped.String() + ` ` + tuple2.String() + ` ` + tuple3.String() + `] Destinations:DestinationNone(),DestinationKeyspaceID(1fdeae3279),DestinationKeyspaceID(207485967a)`,
	})
	require.Len(t, rss, 2)
	assert.True(t, proto.Equal(&querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{tuple2, unmapped}}, shardBindVars[0][ListVarName]), "-20 gets %v", shardBindVars[0][ListVarName])
	assert.True(t, proto.Equal(&querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{tuple3, unmapped}}, shardBindVars[1][ListVarName]), "20- gets %v", shardBindVars[1][ListVarName])
}

// TestMultiEqualMultiColMismatchedValues checks that MultiEqual on a multi-column vindex
// returns an error when the values of the columns are not lists of the same length. Without
// the check, a scalar on the first column or a longer list on a later column panics, and a
// scalar on a later column is silently dropped from the vindex keys.
func TestMultiEqualMultiColMismatchedValues(t *testing.T) {
	vindex, err := vindexes.CreateVindex("region_experimental", "", map[string]string{"region_bytes": "1"})
	require.NoError(t, err)
	tuple := evalengine.NewTupleExpr(evalengine.NewLiteralInt(1), evalengine.NewLiteralInt(3))
	tcases := []struct {
		name   string
		values []evalengine.Expr
	}{{
		name:   "scalar first",
		values: []evalengine.Expr{evalengine.NewLiteralInt(2), tuple},
	}, {
		name:   "scalar last",
		values: []evalengine.Expr{tuple, evalengine.NewLiteralInt(2)},
	}, {
		name: "longer list last",
		values: []evalengine.Expr{tuple, evalengine.NewTupleExpr(
			evalengine.NewLiteralInt(2),
			evalengine.NewLiteralInt(4),
			evalengine.NewLiteralInt(6),
		)},
	}}
	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			sel := NewRoute(
				MultiEqual,
				&vindexes.Keyspace{Name: "ks", Sharded: true},
				"dummy_select",
				"dummy_select_field",
			)
			sel.Vindex = vindex
			sel.Values = tcase.values

			vc := &loggingVCursor{shards: []string{"-20", "20-"}}
			_, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
			require.ErrorContains(t, err, "VT13001")
			require.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))
		})
	}
}

func TestBuildRowColValues(t *testing.T) {
	out := buildRowColValues([][]sqltypes.Value{
		{sqltypes.NewInt64(1), sqltypes.NewInt64(10)},
		{sqltypes.NewInt64(2), sqltypes.NewInt64(20)},
	}, []sqltypes.Value{
		sqltypes.NewInt64(3),
		sqltypes.NewInt64(4),
	})

	require.Len(t, out, 4)
	require.Equal(t, "[INT64(1) INT64(10) INT64(3)]", fmt.Sprintf("%s", out[0]))
	require.Equal(t, "[INT64(1) INT64(10) INT64(4)]", fmt.Sprintf("%s", out[1]))
	require.Equal(t, "[INT64(2) INT64(20) INT64(3)]", fmt.Sprintf("%s", out[2]))
	require.Equal(t, "[INT64(2) INT64(20) INT64(4)]", fmt.Sprintf("%s", out[3]))
}

func TestBuildMultiColumnVindexValues(t *testing.T) {
	testcases := []struct {
		input  [][][]sqltypes.Value
		output [][][]*querypb.Value
	}{
		{
			input: [][][]sqltypes.Value{
				{
					{sqltypes.NewInt64(1), sqltypes.NewInt64(10)},
					{sqltypes.NewInt64(2), sqltypes.NewInt64(20)},
				}, {
					{sqltypes.NewInt64(10), sqltypes.NewInt64(10)},
					{sqltypes.NewInt64(20), sqltypes.NewInt64(20)},
				},
			},
			output: [][][]*querypb.Value{
				{
					{sqltypes.ValueToProto(sqltypes.NewInt64(1)), sqltypes.ValueToProto(sqltypes.NewInt64(2))},
					{sqltypes.ValueToProto(sqltypes.NewInt64(10)), sqltypes.ValueToProto(sqltypes.NewInt64(20))},
				}, {
					{sqltypes.ValueToProto(sqltypes.NewInt64(10)), sqltypes.ValueToProto(sqltypes.NewInt64(20))},
					{sqltypes.ValueToProto(sqltypes.NewInt64(10)), sqltypes.ValueToProto(sqltypes.NewInt64(20))},
				},
			},
		}, {
			input: [][][]sqltypes.Value{
				{
					{sqltypes.NewInt64(10), sqltypes.NewInt64(10), sqltypes.NewInt64(1)},
					{sqltypes.NewInt64(20), sqltypes.NewInt64(20), sqltypes.NewInt64(1)},
				},
			},
			output: [][][]*querypb.Value{
				{
					{sqltypes.ValueToProto(sqltypes.NewInt64(10)), sqltypes.ValueToProto(sqltypes.NewInt64(20))},
					{sqltypes.ValueToProto(sqltypes.NewInt64(10)), sqltypes.ValueToProto(sqltypes.NewInt64(20))},
					{sqltypes.ValueToProto(sqltypes.NewInt64(1))},
				},
			},
		},
	}

	for idx, testcase := range testcases {
		t.Run(strconv.Itoa(idx), func(t *testing.T) {
			out := buildMultiColumnVindexValues(testcase.input)
			require.Equal(t, testcase.output, out)
		})
	}
}

// TestSelectTupleMultiCol tests route execution having bind variable with multi column tuple.
func TestSelectTupleMultiCol(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("multicol", "", map[string]string{
		"column_count":  "2",
		"column_vindex": "hash,binary",
	})

	sel := NewRoute(
		MultiEqual,
		&vindexes.Keyspace{Name: "user", Sharded: true},
		"select 1 from multicol_tbl where (colb, colx, cola) in ::vals",
		"select 1 from multicol_tbl where 1 != 1",
	)
	sel.Vindex = vindex
	sel.Values = []evalengine.Expr{
		&evalengine.TupleBindVariable{Key: "vals", Index: 0},
		&evalengine.TupleBindVariable{Key: "vals", Index: 1},
	}

	v1 := sqltypes.TestTuple(sqltypes.NewInt64(1), sqltypes.NewVarChar("a"))
	v2 := sqltypes.TestTuple(sqltypes.NewInt64(4), sqltypes.NewVarChar("b"))
	tupleBV := &querypb.BindVariable{
		Type:   querypb.Type_TUPLE,
		Values: append([]*querypb.Value{sqltypes.ValueToProto(v1)}, sqltypes.ValueToProto(v2)),
	}
	vc := &loggingVCursor{
		shards: []string{"-20", "20-"},
	}
	_, err := sel.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{"vals": tupleBV}, false)
	require.NoError(t, err)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol user [[INT64(1) VARCHAR("a")] [INT64(4) VARCHAR("b")]] Destinations:DestinationKeyspaceID(166b40b461),DestinationKeyspaceID(d2fd886762)`,
		fmt.Sprintf(`ExecuteMultiShard user.-20: select 1 from multicol_tbl where (colb, colx, cola) in ::vals {vals: %v} false false`, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: querypb.Type_TUPLE, Value: []byte("\x89\x02\x011\x950\x01a")}, {Type: querypb.Type_TUPLE, Value: []byte("\x89\x02\x014\x950\x01b")}}}),
	})

	vc.Rewind()
	_, _ = wrapStreamExecute(sel, vc, map[string]*querypb.BindVariable{"vals": tupleBV}, false)
	vc.ExpectLog(t, []string{
		`ResolveDestinationsMultiCol user [[INT64(1) VARCHAR("a")] [INT64(4) VARCHAR("b")]] Destinations:DestinationKeyspaceID(166b40b461),DestinationKeyspaceID(d2fd886762)`,
		fmt.Sprintf(`StreamExecuteMulti select 1 from multicol_tbl where (colb, colx, cola) in ::vals user.-20: {vals: %v} `, &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: []*querypb.Value{{Type: querypb.Type_TUPLE, Value: []byte("\x89\x02\x011\x950\x01a")}, {Type: querypb.Type_TUPLE, Value: []byte("\x89\x02\x014\x950\x01b")}}}),
	})
}
