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

package operators

import (
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

func TestReferenceLeftJoinDestination(t *testing.T) {
	params := map[string]string{"table": "lkp", "from": "from_id", "to": "ksid", "write_only": "true"}
	backfill, err := vindexes.CreateVindex("lookup_unique", "write_only_lookup", params)
	require.NoError(t, err)
	for _, tc := range []struct {
		name     string
		opcode   engine.Opcode
		vindex   vindexes.Vindex
		expected bool
	}{
		{"hash", engine.EqualUnique, &vindexes.Hash{}, true},
		{"unique lookup", engine.EqualUnique, &vindexes.LookupUnique{}, false},
		{"backfilling lookup", engine.EqualUnique, backfill, false},
		{"unknown destination behavior", engine.EqualUnique, nil, false},
		{"scatter", engine.Scatter, &vindexes.Hash{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route := &ShardedRouting{RouteOpCode: tc.opcode, Selected: &VindexOption{FoundVindex: tc.vindex}}
			require.Equal(t, tc.expected, canRouteReferenceLeftJoin(route))
		})
	}
}

func TestReferenceJoinReplayPreservesFallback(t *testing.T) {
	ctx := &plancontext.PlanningContext{SemTable: &semantics.SemTable{}, Statement: &sqlparser.Select{}}
	ks := &vindexes.Keyspace{Name: "test", Sharded: true}
	lhs := &Route{unaryOperator: newUnaryOp(&Table{}), Routing: &AnyShardRouting{keyspace: ks}}
	rhsRouting := &ShardedRouting{keyspace: ks, RouteOpCode: engine.EqualUnique, Selected: &VindexOption{
		FoundVindex: &vindexes.Hash{}, Values: []evalengine.Expr{evalengine.NewLiteralInt(5)}, ValueExprs: []sqlparser.Expr{sqlparser.NewIntLiteral("5")},
	}}
	rhs := &Route{unaryOperator: newUnaryOp(&Table{}), Routing: rhsRouting}
	pred := &sqlparser.ComparisonExpr{Operator: sqlparser.EqualOp, Left: sqlparser.NewIntLiteral("1"), Right: sqlparser.NewIntLiteral("1")}
	aj := NewApplyJoin(ctx, lhs, rhs, pred, sqlparser.LeftJoinType, false)
	// Point selection deliberately has no replayable predicate. Replay makes the
	// tentative route scatter, so it must be declined without mutating the RHS.
	op, res := tryMergeApplyJoin(aj, ctx)
	t.Run("guard declines a scatter replay", func(t *testing.T) {
		require.Same(t, aj, op)
		require.Same(t, NoRewrite, res)
	})
	t.Run("input route remains point-routed", func(t *testing.T) {
		require.Equal(t, engine.EqualUnique, rhsRouting.RouteOpCode)
		require.NotNil(t, rhsRouting.Selected)
	})
}
func TestReferenceAlternatePreservesMergedInputs(t *testing.T) {
	ctx := &plancontext.PlanningContext{SemTable: &semantics.SemTable{}}
	ksA := &vindexes.Keyspace{Name: "a", Sharded: true}
	ksB := &vindexes.Keyspace{Name: "b", Sharded: true}
	makeTable := func() *Table {
		return &Table{QTable: &QueryTable{Alias: &sqlparser.AliasedTableExpr{Expr: sqlparser.NewTableName("ref")}, Table: sqlparser.NewTableName("ref")}}
	}
	alternateMember := &Route{unaryOperator: newUnaryOp(makeTable()), Routing: &AnyShardRouting{keyspace: ksB}}
	originalMember := &Route{unaryOperator: newUnaryOp(makeTable()), Routing: &AnyShardRouting{keyspace: ksA}}
	alternate := &Route{unaryOperator: newUnaryOp(makeTable()), Routing: &AnyShardRouting{keyspace: ksB}, MergedWith: []*Route{alternateMember}}
	lhs := &Route{unaryOperator: newUnaryOp(makeTable()), Routing: &AnyShardRouting{keyspace: ksA, Alternates: map[*vindexes.Keyspace]*Route{ksB: alternate}}, MergedWith: []*Route{originalMember}}
	rhs := &Route{unaryOperator: newUnaryOp(makeTable()), Routing: &AnyShardRouting{keyspace: ksB}}
	op, handled := referenceLeftJoinInput(ctx, lhs, rhs, sqlparser.LeftJoinType)
	require.True(t, handled)
	r := op.(*Route)
	require.Equal(t, ksB, r.Routing.Keyspace())
	require.Equal(t, []*Route{alternateMember}, r.MergedWith)
	require.NotSame(t, &alternate.MergedWith[0], &r.MergedWith[0])
}

func TestEmptyNullableJoinPreservesRouteConditions(t *testing.T) {
	ctx := &plancontext.PlanningContext{SemTable: &semantics.SemTable{}}
	ks := &vindexes.Keyspace{Name: "test", Sharded: true}
	guards := []engine.Condition{{A: "a", B: "b"}}
	lhs := &Route{unaryOperator: newUnaryOp(&Table{}), Routing: &ShardedRouting{keyspace: ks, RouteOpCode: engine.EqualUnique}, Conditions: guards}
	rhs := &Route{unaryOperator: newUnaryOp(&Table{}), Routing: &NoneRouting{keyspace: ks}}
	merged := newJoinMerge(nil, sqlparser.LeftJoinType).mergeJoinInputs(ctx, lhs, rhs)
	require.NotNil(t, merged)
	require.Equal(t, guards, merged.Conditions)
}

func TestReferenceFallbackStatementSafety(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  bool
	}{
		{"select id from t", true},
		{"select id from t for update", false},
		{"select id from t for update nowait", false},
		{"select id from t for update skip locked", false},
		{"select id from t for share", false},
		{"select id from t for share nowait", false},
		{"select id from t for share skip locked", false},
		{"select id from t lock in share mode", false},
		{"select d.id from (select id from t for update) d", false},
		{"select id from t union all (select id from t for share)", false},
		{"with d as (select id from t for update) select id from d", false},
		{"select get_lock('example', 0) from t", false},
		{"select last_insert_id(7) from t", false},
		{"select last_insert_id() from t", true},
		{"select @lock_state := 1 from t", false},
		{"select id into @saved_id from t", false},
		{"select next 1 values from t", false},
		{"insert into t select id from t", false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt, err := sqlparser.NewTestParser().Parse(tc.query)
			require.NoError(t, err)
			require.Equal(t, tc.want, canFallbackRead(stmt))
		})
	}
}
