/*
Copyright 2023 The Vitess Authors.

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
	"vitess.io/vitess/go/vt/vtgate/semantics"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

func TestReferenceJoinDestinationRejectsUnprovenLiteral(t *testing.T) {
	var id semantics.TableSet
	for _, tc := range []struct {
		name, selectSQL string
		vindex          vindexes.Vindex
		opcode          engine.Opcode
		value           evalengine.Expr
		expected        bool
	}{
		{"direct one", "select id from test limit 1", &vindexes.Hash{}, engine.EqualUnique, evalengine.NewLiteralInt(1), true},
		{"no limit", "select id from test", &vindexes.Hash{}, engine.EqualUnique, evalengine.NewLiteralInt(1), false},
		{"nested limit", "select id from (select id from test limit 1) n", &vindexes.Hash{}, engine.EqualUnique, evalengine.NewLiteralInt(1), false},
		{"offset", "select id from test limit 1 offset 1", &vindexes.Hash{}, engine.EqualUnique, evalengine.NewLiteralInt(1), false},
		{"unknown evaluation", "select id from test limit 1", &vindexes.Hash{}, engine.EqualUnique, nil, false},
		{"different evaluation", "select id from test limit 1", &vindexes.Hash{}, engine.EqualUnique, evalengine.NewLiteralInt(2), false},
		{"lookup", "select id from test limit 1", &vindexes.LookupUnique{}, engine.EqualUnique, evalengine.NewLiteralInt(1), false},
		{"replayed scatter", "select id from test limit 1", &vindexes.Hash{}, engine.Scatter, evalengine.NewLiteralInt(1), false},
		{"replayed empty", "select id from test limit 1", &vindexes.Hash{}, engine.None, evalengine.NewLiteralInt(1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query, err := sqlparser.NewTestParser().Parse(tc.selectSQL)
			require.NoError(t, err)
			horizon := &Horizon{Query: query.(sqlparser.TableStatement), TableId: &id}
			lhsMerger := newJoinMerge([]sqlparser.Expr{&sqlparser.ComparisonExpr{Operator: sqlparser.LessThanOp}}, sqlparser.LeftJoinType)
			lhsMerger.derivedRHSHasLimitOne = derivedRouteUsesLimitOne(&Route{unaryOperator: newUnaryOp(horizon)})
			route := &ShardedRouting{RouteOpCode: tc.opcode, Selected: &VindexOption{
				Values:      []evalengine.Expr{tc.value},
				ValueExprs:  []sqlparser.Expr{sqlparser.NewIntLiteral("1")},
				FoundVindex: tc.vindex,
			}}
			require.Equal(t, tc.expected, lhsMerger.guaranteesReferenceJoinDestination(route))
		})
	}
}
