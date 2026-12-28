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

package engine

import (
	"fmt"
	"log/slog"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

// TestVExplainMySQLNoRoutesSpecialHandling verifies that when a Route resolves to
// no shard but is marked for no-routes special handling (e.g. an aggregate SELECT
// whose predicate maps to no shard), MYSQLPLAN mirrors normal execution by falling
// back to an arbitrary shard, so EXPLAIN output is still produced for that Route.
func TestVExplainMySQLNoRoutesSpecialHandling(t *testing.T) {
	vindex, _ := vindexes.CreateVindex("hash", "", nil)
	route := NewRoute(
		None,
		&vindexes.Keyspace{Name: "ks", Sharded: true},
		"dummy_select",
		"dummy_select_field",
	)
	route.Vindex = vindex.(vindexes.SingleColumn)
	route.Values = nil
	route.NoRoutesSpecialHandling = true

	vexplain := &VExplain{Input: route, Type: sqlparser.MySQLVExplainType}

	vc := &loggingVCursor{
		shards:  []string{"-20", "20-"},
		results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`)},
	}

	result, err := vexplain.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	// The no-route path must fall back to an arbitrary shard and EXPLAIN against it.
	vc.ExpectLog(t, []string{
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShardPerShard explain format = json dummy_select  ks -20`,
	})

	// The Route node must carry the per-shard EXPLAIN output, keyed by the
	// fallback shard.
	require.Len(t, result.Rows, 1)
	require.Contains(t, result.Rows[0][0].ToString(), "mysql_explain_json_by_shard")
	require.Contains(t, result.Rows[0][0].ToString(), `"-20"`)
	require.Contains(t, result.Rows[0][0].ToString(), `"plan": "x"`)
}

// TestVExplainMySQLPushedDownLimit verifies that when a pushed-down scatter limit
// rewrites its child Route's query to use :__upper_limit, MYSQLPLAN computes that
// bind variable before running EXPLAIN, mirroring Limit.TryExecute - otherwise the
// EXPLAIN would be sent with :__upper_limit unbound.
func TestVExplainMySQLPushedDownLimit(t *testing.T) {
	for _, tc := range []struct {
		name          string
		count, offset uint64
		upper         string
	}{
		{name: "in range", count: 5, offset: 10, upper: "15"},
		{name: "overflow", count: 1, offset: math.MaxUint64, upper: "18446744073709551615"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route := NewRoute(
				Scatter,
				&vindexes.Keyspace{Name: "ks", Sharded: true},
				"dummy_select limit :__upper_limit",
				"dummy_select_field",
			)
			limit := &Limit{
				Count:  evalengine.NewLiteralUint(tc.count),
				Offset: evalengine.NewLiteralUint(tc.offset),
				Input:  route,
			}

			vexplain := &VExplain{Input: limit, Type: sqlparser.MySQLVExplainType}

			vc := &loggingVCursor{
				shards: []string{"-20", "20-"},
				results: []*sqltypes.Result{
					sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`),
					sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`),
				},
			}

			_, err := vexplain.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
			require.NoError(t, err)

			// EXPLAIN must be sent to every shard with :__upper_limit bound to count+offset.
			// The per-shard EXPLAINs run concurrently, so their log lines may arrive in
			// either order; assert membership rather than a fixed order.
			vc.ExpectLogUnordered(t, []string{
				`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
				fmt.Sprintf(`ExecuteMultiShardPerShard explain format = json dummy_select limit :__upper_limit __upper_limit: type:UINT64 value:"%s" ks -20`, tc.upper),
				fmt.Sprintf(`ExecuteMultiShardPerShard explain format = json dummy_select limit :__upper_limit __upper_limit: type:UINT64 value:"%s" ks 20-`, tc.upper),
			})
		})
	}

	for _, tc := range []struct {
		name                    string
		outerCount, outerOffset uint64
		innerCount, innerOffset uint64
		upper                   string
	}{
		{name: "stacked limits", outerCount: 10, outerOffset: 30, innerCount: 20000, innerOffset: 0, upper: "40"},
		{name: "stacked combined zero", outerCount: 5, outerOffset: 10, innerCount: 8, innerOffset: 2, upper: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route := NewRoute(
				Scatter,
				&vindexes.Keyspace{Name: "ks", Sharded: true},
				"dummy_select limit :__upper_limit",
				"dummy_select_field",
			)
			inner := &Limit{
				Count:  evalengine.NewLiteralUint(tc.innerCount),
				Offset: evalengine.NewLiteralUint(tc.innerOffset),
				Input:  route,
			}
			outer := &Limit{
				Count:  evalengine.NewLiteralUint(tc.outerCount),
				Offset: evalengine.NewLiteralUint(tc.outerOffset),
				Input:  inner,
			}

			vexplain := &VExplain{Input: outer, Type: sqlparser.MySQLVExplainType}
			vc := &loggingVCursor{
				shards: []string{"-20", "20-"},
				results: []*sqltypes.Result{
					sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`),
					sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`),
				},
			}

			_, err := vexplain.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
			require.NoError(t, err)

			vc.ExpectLogUnordered(t, []string{
				`ResolveDestinations ks [] Destinations:DestinationAllShards()`,
				fmt.Sprintf(`ExecuteMultiShardPerShard explain format = json dummy_select limit :__upper_limit __upper_limit: type:UINT64 value:"%s" ks -20`, tc.upper),
				fmt.Sprintf(`ExecuteMultiShardPerShard explain format = json dummy_select limit :__upper_limit __upper_limit: type:UINT64 value:"%s" ks 20-`, tc.upper),
			})
		})
	}
}

// TestVExplainMySQLPerInputBindVars verifies that sibling inputs of a container
// (here two DBA/information_schema Routes under a Concatenate) each EXPLAIN with
// their own bind vars. findRoute mutates the bind-var map in place (an
// information_schema route writes the resolved table name under a fixed bv key),
// and the collected task keeps that map pointer, so sharing one map across
// siblings would let the second Route overwrite the first task's binding before
// the EXPLAINs run.
func TestVExplainMySQLPerInputBindVars(t *testing.T) {
	newDBARoute := func(query, tableBv, tableName string) *Route {
		return &Route{
			RoutingParameters: &RoutingParameters{
				Opcode:            DBA,
				Keyspace:          &vindexes.Keyspace{Name: "ks", Sharded: false},
				SysTableTableName: map[string]evalengine.Expr{tableBv: evalengine.NewLiteralString([]byte(tableName), collations.SystemCollation)},
			},
			Query:      query,
			FieldQuery: query + "_field",
		}
	}

	routeA := newDBARoute("select_a", "table_name", "tblA")
	routeB := newDBARoute("select_b", "table_name", "tblB")
	concatenate := NewConcatenate([]Primitive{routeA, routeB}, nil)

	vexplain := &VExplain{Input: concatenate, Type: sqlparser.MySQLVExplainType}

	vc := &loggingVCursor{
		shards: []string{"1"},
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`),
			sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`),
		},
	}

	_, err := vexplain.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	// Each Route must EXPLAIN with its own table_name binding: select_a with tblA
	// and select_b with tblB. If the siblings shared one bind-var map, both
	// EXPLAINs would carry tblB (the last findRoute to mutate the shared map).
	// The per-shard EXPLAINs run concurrently, so assert membership, not order.
	vc.ExpectLogUnordered(t, []string{
		`FindTable(tblA)`,
		`FindTable(tblB)`,
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ResolveDestinations ks [] Destinations:DestinationAnyShard()`,
		`ExecuteMultiShardPerShard explain format = json select_a __vtschemaname: type:VARCHAR table_name: type:VARCHAR value:"tblA" ks 1`,
		`ExecuteMultiShardPerShard explain format = json select_b __vtschemaname: type:VARCHAR table_name: type:VARCHAR value:"tblB" ks 1`,
	})
}

// TestVExplainMySQLReservedConn verifies that MYSQLPLAN fails closed when the
// session holds a reserved connection (e.g. one that created a temporary table):
// each EXPLAIN would run on a separate standalone connection that cannot see the
// session's temporary tables, so we reject rather than report a misleading plan.
func TestVExplainMySQLReservedConn(t *testing.T) {
	route := NewRoute(
		Scatter,
		&vindexes.Keyspace{Name: "ks", Sharded: true},
		"dummy_select",
		"dummy_select_field",
	)

	vexplain := &VExplain{Input: route, Type: sqlparser.MySQLVExplainType}

	vc := &loggingVCursor{
		shards:         []string{"-20", "20-"},
		inReservedConn: true,
		results:        []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`)},
	}

	_, err := vexplain.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.ErrorContains(t, err, "VEXPLAIN MYSQLPLAN is not supported in a session that holds a reserved connection")
	// It must fail before touching any shard: no destinations resolved, no EXPLAIN sent.
	vc.ExpectLog(t, nil)
}

// TestVExplainMySQLEmptyResultWarns verifies that when a shard's EXPLAIN returns an
// empty result (no rows), that shard is omitted from the output map but a warning is
// both logged (for the operator) and recorded on the session (surfaced to the client
// via SHOW WARNINGS) rather than dropping it silently. Here two shards are targeted
// but only one EXPLAIN result is provided, so the second shard yields an empty result.
func TestVExplainMySQLEmptyResultWarns(t *testing.T) {
	var (
		mu       sync.Mutex
		warnings []string
	)
	origWarn := log.Warn
	log.Warn = func(msg string, attrs ...slog.Attr) {
		mu.Lock()
		defer mu.Unlock()
		warnings = append(warnings, msg)
	}
	t.Cleanup(func() { log.Warn = origWarn })

	route := NewRoute(
		Scatter,
		&vindexes.Keyspace{Name: "ks", Sharded: true},
		"dummy_select",
		"dummy_select_field",
	)

	vexplain := &VExplain{Input: route, Type: sqlparser.MySQLVExplainType}

	// Two shards, but only one EXPLAIN result: the second shard's result is empty.
	vc := &loggingVCursor{
		shards:  []string{"-20", "20-"},
		results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("json", "varchar"), `{"plan":"x"}`)},
	}

	result, err := vexplain.TryExecute(t.Context(), vc, map[string]*querypb.BindVariable{}, false)
	require.NoError(t, err)

	// The shard with output is present; the empty shard is omitted but warned about.
	out := result.Rows[0][0].ToString()
	require.Contains(t, out, `"-20"`)
	require.NotContains(t, out, `"20-"`)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, warnings, 1)
	assert.Contains(t, warnings[0], "empty EXPLAIN result")

	// The client must also be able to discover the omitted shard via SHOW WARNINGS,
	// so a warning naming the empty shard is recorded on the session.
	require.Len(t, vc.warnings, 1)
	assert.Contains(t, vc.warnings[0].Message, "empty EXPLAIN result")
	assert.Contains(t, vc.warnings[0].Message, "20-")
}
