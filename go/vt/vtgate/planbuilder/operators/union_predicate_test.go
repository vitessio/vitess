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
	"vitess.io/vitess/go/vt/vtgate/planbuilder/operators/predicates"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
)

func TestUnionPredicatePerSourceNestedWrapperIsolation(t *testing.T) {
	parser := sqlparser.NewTestParser()
	stmt1, err := parser.Parse("select a as p from t1")
	require.NoError(t, err)
	stmt2, err := parser.Parse("select b as p from t2")
	require.NoError(t, err)

	u := &Union{
		Sources: []Operator{
			&Horizon{Query: stmt1.(*sqlparser.Select)},
			&Horizon{Query: stmt2.(*sqlparser.Select)},
		},
	}

	tracker := predicates.NewTracker()
	ctx := &plancontext.PlanningContext{PredTracker: tracker}

	base := sqlparser.NewComparisonExpr(
		sqlparser.EqualOp,
		sqlparser.NewColName("p"),
		sqlparser.NewArgument("w_t"),
		nil,
	)
	inner := tracker.NewJoinPredicate(base)
	outer := tracker.NewJoinPredicate(inner)

	got := u.predicatePerSource(ctx, outer, map[string]int{"p": 0})
	require.Len(t, got, 2)

	jp0, ok := got[0].(*predicates.JoinPredicate)
	require.True(t, ok, "expected *predicates.JoinPredicate for branch 0, got %T", got[0])
	jp1, ok := got[1].(*predicates.JoinPredicate)
	require.True(t, ok, "expected *predicates.JoinPredicate for branch 1, got %T", got[1])

	require.NotEqual(t, inner.ID, jp0.ID)
	require.NotEqual(t, outer.ID, jp0.ID)
	require.NotEqual(t, inner.ID, jp1.ID)
	require.NotEqual(t, outer.ID, jp1.ID)
	require.NotEqual(t, jp0.ID, jp1.ID)

	require.Equal(t, "a = :w_t", sqlparser.String(jp0.Current()))
	require.Equal(t, "b = :w_t", sqlparser.String(jp1.Current()))

	// Ensure original tracker entries were not mutated in place across branches.
	origInner, err := tracker.Get(inner.ID)
	require.NoError(t, err)
	require.Equal(t, "p = :w_t", sqlparser.String(origInner))

	origOuter, err := tracker.Get(outer.ID)
	require.NoError(t, err)
	require.Same(t, inner, origOuter)
}
