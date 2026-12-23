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
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

type changingINVCursor struct {
	*loggingVCursor
	evaluations  int
	routedValues []*querypb.Value
}

// DATABASE() provides a deterministic changing expression for the regression;
// the production symptom also occurs with genuinely nondeterministic UUID().
func (vc *changingINVCursor) GetKeyspace() string {
	vc.evaluations++
	return fmt.Sprintf("evaluation-%d", vc.evaluations)
}

func (vc *changingINVCursor) ResolveDestinations(ctx context.Context, keyspace string, ids []*querypb.Value, destinations []key.ShardDestination) ([]*srvtopo.ResolvedShard, [][]*querypb.Value, error) {
	if len(ids) > 0 {
		vc.routedValues = ids
	}
	return vc.loggingVCursor.ResolveDestinations(ctx, keyspace, ids, destinations)
}

// A lookup-miss fallback must use the tuple checked by the lookup, rather than
// evaluating a changing expression again. Reusing the Route must not reuse a
// previous execution's tuple or modify the caller's bind variables.
func TestINLookupMissReusesEvaluatedTuple(t *testing.T) {
	for _, expression := range []string{"database()", "uuid()"} {
		for _, mode := range []string{"buffered", "streaming", "explain"} {
			t.Run(expression+"/"+mode, func(t *testing.T) {
				vc := &changingINVCursor{loggingVCursor: &loggingVCursor{shards: []string{"-20", "20-"}}}
				ast, err := sqlparser.NewTestParser().ParseExpr("(" + expression + ", 'a')")
				require.NoError(t, err)
				expr, err := evalengine.Translate(ast, &evalengine.Config{
					Environment: vc.Environment(), Collation: vc.ConnCollation(), NoConstantFolding: true,
				})
				require.NoError(t, err)
				vindex, err := vindexes.CreateVindex("lookup_unicodeloosemd5_hash_unique", "", map[string]string{
					"table": "lkp", "from": "from", "to": "toc",
				})
				require.NoError(t, err)
				route := NewRoute(IN, &vindexes.Keyspace{Name: "ks", Sharded: true},
					"select id from ref union all select id from user where lookup_non_planable in ::__vals", "")
				route.Vindex = vindex
				route.Values = []evalengine.Expr{expr}
				route.NoRoutesSpecialHandling = true
				var sent map[string]*querypb.BindVariable
				vc.onExecuteMultiShardFn = func(_ context.Context, _ Primitive, _ []*srvtopo.ResolvedShard, queries []*querypb.BoundQuery, _, _ bool) {
					require.Len(t, queries, 1)
					sent = queries[0].BindVariables
				}
				vc.onStreamExecuteMultiFn = func(_ context.Context, _ Primitive, _ string, _ []*srvtopo.ResolvedShard, vars []map[string]*querypb.BindVariable, _, _ bool, _ func(*sqltypes.Result) error) {
					require.Len(t, vars, 1)
					sent = vars[0]
				}
				bindVars := map[string]*querypb.BindVariable{"kept": sqltypes.Int64BindVariable(7)}
				for execution := range 2 {
					sent = nil
					switch mode {
					case "streaming":
						err = route.TryStreamExecute(t.Context(), vc, bindVars, false, func(*sqltypes.Result) error { return nil })
					case "explain":
						var tasks []mysqlExplainTask
						err = (&VExplain{}).collectMySQLExplainTasks(t.Context(), vc, route, bindVars, &tasks)
						require.Len(t, tasks, 1)
						require.Len(t, tasks[0].queries, 1)
						sent = tasks[0].queries[0].BindVariables
					default:
						_, err = route.TryExecute(t.Context(), vc, bindVars, false)
					}
					require.NoError(t, err)
					require.Len(t, vc.routedValues, 2)
					require.Contains(t, sent, ListVarName)
					want := &querypb.BindVariable{Type: querypb.Type_TUPLE, Values: vc.routedValues}
					assert.True(t, proto.Equal(want, sent[ListVarName]), "fallback tuple differs from the values checked by the lookup")
					if expression == "database()" {
						assert.Equal(t, execution+1, vc.evaluations, "evaluate the tuple once per execution")
					}
					require.Len(t, bindVars, 1)
					assert.True(t, proto.Equal(sqltypes.Int64BindVariable(7), bindVars["kept"]))
				}
			})
		}
	}
}

// Ordinary IN misses must not execute a query on an arbitrary shard. Cover both
// routing helpers so enabling fallback unconditionally cannot change this.
func TestINNoRouteWithoutFallback(t *testing.T) {
	for _, multiColumn := range []bool{false, true} {
		for _, mode := range []string{"buffered", "streaming", "explain"} {
			t.Run(fmt.Sprintf("multi-column=%t/%s", multiColumn, mode), func(t *testing.T) {
				var (
					vindex vindexes.Vindex
					err    error
				)
				if multiColumn {
					vindex, err = vindexes.CreateVindex("multicol", "", map[string]string{"column_count": "2", "column_vindex": "hash,hash"})
				} else {
					vindex, err = vindexes.CreateVindex("hash", "", nil)
				}
				require.NoError(t, err)
				route := NewRoute(IN, &vindexes.Keyspace{Name: "ks", Sharded: true}, "dummy_select", "")
				route.Vindex = vindex
				route.Values = []evalengine.Expr{evalengine.TupleExpr{
					evalengine.NewLiteralString([]byte("abc"), collations.SystemCollation),
					evalengine.NewLiteralString([]byte("def"), collations.SystemCollation),
				}}
				if multiColumn {
					route.Values = append(route.Values, evalengine.TupleExpr{evalengine.NewLiteralInt(1), evalengine.NewLiteralInt(2)})
				}
				vc := &loggingVCursor{shards: []string{"-20", "20-"}}
				executions := 0
				vc.onExecuteMultiShardFn = func(_ context.Context, _ Primitive, _ []*srvtopo.ResolvedShard, _ []*querypb.BoundQuery, _, _ bool) {
					executions++
				}
				vc.onStreamExecuteMultiFn = func(_ context.Context, _ Primitive, _ string, _ []*srvtopo.ResolvedShard, _ []map[string]*querypb.BindVariable, _, _ bool, _ func(*sqltypes.Result) error) {
					executions++
				}
				switch mode {
				case "streaming":
					callbacks := 0
					err = route.TryStreamExecute(t.Context(), vc, nil, false, func(*sqltypes.Result) error {
						callbacks++
						return nil
					})
					assert.Zero(t, callbacks, "an unmarked miss must not stream a result")
				case "explain":
					var tasks []mysqlExplainTask
					err = (&VExplain{}).collectMySQLExplainTasks(t.Context(), vc, route, nil, &tasks)
					assert.Empty(t, tasks, "an unmarked miss must not produce a shard query")
				default:
					var result *sqltypes.Result
					result, err = route.TryExecute(t.Context(), vc, nil, false)
					assert.Equal(t, &sqltypes.Result{}, result)
				}
				require.NoError(t, err)
				assert.Zero(t, executions, "an unmarked miss must not execute on a shard")
			})
		}
	}
}
