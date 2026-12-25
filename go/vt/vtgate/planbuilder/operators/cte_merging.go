/*
Copyright 2024 The Vitess Authors.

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
	"slices"

	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/operators/predicates"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
)

func tryMergeRecurse(ctx *plancontext.PlanningContext, in *RecurseCTE) (Operator, *ApplyResult) {
	op := tryMergeCTE(ctx, in.Seed(), in.Term(), in)
	if op == nil {
		return in, NoRewrite
	}

	return op, Rewrote("Merged CTE")
}

func tryMergeCTE(ctx *plancontext.PlanningContext, seed, term Operator, in *RecurseCTE) *Route {
	seedRoute, termRoute, routingA, routingB, a, b, sameKeyspace := prepareInputRoutes(ctx, seed, term)
	if seedRoute == nil || routedByRecursion(routingB, in) || pushedIntoDerivedTable(ctx, in) {
		return nil
	}

	switch {
	case a == dual:
		return mergeCTE(ctx, seedRoute, termRoute, routingB, in, nil)
	case b == dual:
		return mergeCTE(ctx, seedRoute, termRoute, routingA, in, nil)
	case !sameKeyspace:
		return nil
	case a == anyShard:
		return mergeCTE(ctx, seedRoute, termRoute, routingB, in, nil)
	case b == anyShard:
		return mergeCTE(ctx, seedRoute, termRoute, routingA, in, nil)
	case a == sharded && b == sharded:
		return tryMergeCTESharded(ctx, seedRoute, termRoute, in)
	default:
		return nil
	}
}

// routedByRecursion returns whether r takes a routing value from the rows of the CTE, which only a RecurseCTE passes on
func routedByRecursion(r Routing, in *RecurseCTE) bool {
	tr, isSharded := r.(*ShardedRouting)
	if !isSharded {
		return false
	}
	found := false
	for _, expr := range tr.VindexExpressions() {
		_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
			arg, isArg := node.(*sqlparser.Argument)
			found = found || isArg && slices.ContainsFunc(in.Predicates, func(pred *plancontext.RecurseExpression) bool {
				return slices.ContainsFunc(pred.LeftExprs, func(bve plancontext.BindVarExpr) bool { return bve.Name == arg.Name })
			})
			return !found, nil
		}, expr)
	}
	return found
}

// pushedIntoDerivedTable returns whether a predicate on the CTE was pushed into a derived table of the term,
// where a merged route cannot write it: the columns it was written with are out of scope there
func pushedIntoDerivedTable(ctx *plancontext.PlanningContext, in *RecurseCTE) bool {
	return slices.ContainsFunc(in.Predicates, func(pred *plancontext.RecurseExpression) bool {
		jp, isJP := pred.RightExpr.(*predicates.JoinPredicate)
		if !isJP || nothingNeedsFetching(ctx, jp.Current()) || ctx.ContainsAggr(jp.Current()) {
			return false
		}
		// inside a derived table the predicate reads what the derived table reads, and no longer the derived table
		return !ctx.SemTable.DirectDeps(jp.Current()).IsOverlapping(ctx.SemTable.DirectDeps(pred.Original))
	})
}

func tryMergeCTESharded(ctx *plancontext.PlanningContext, seed, term *Route, in *RecurseCTE) *Route {
	tblA := seed.Routing.(*ShardedRouting)
	tblB := term.Routing.(*ShardedRouting)
	switch tblA.RouteOpCode {
	case engine.EqualUnique:
		// If the two routes fully match, they can be merged together.
		if tblB.RouteOpCode == engine.EqualUnique {
			aVdx := tblA.SelectedVindex()
			bVdx := tblB.SelectedVindex()
			aExpr := tblA.VindexExpressions()
			bExpr := tblB.VindexExpressions()
			if aVdx == bVdx {
				equal, conditions := gen4ValuesEqual(ctx, aExpr, bExpr)
				if equal {
					return mergeCTE(ctx, seed, term, tblA, in, conditions)
				}
			}
		}
	}

	return nil
}

func mergeCTE(ctx *plancontext.PlanningContext, seed, term *Route, r Routing, in *RecurseCTE, conditions []engine.Condition) *Route {
	in.Def.Merged = true
	hz := in.Horizon
	hz.Source = term.Source
	newTerm, _ := expandHorizon(ctx, hz)
	for _, predicate := range in.Predicates {
		if predicate.JoinPredicateID != nil {
			ctx.PredTracker.Set(*predicate.JoinPredicateID, predicate.Original)
		}
	}

	cte := &RecurseCTE{
		binaryOperator: newBinaryOp(seed.Source, newTerm),
		Predicates:     in.Predicates,
		Def:            in.Def,
		LeftID:         in.LeftID,
		OuterID:        in.OuterID,
		Distinct:       in.Distinct,
	}
	return &Route{
		Routing:       r,
		unaryOperator: newUnaryOp(cte),
		MergedWith:    append([]*Route{term}, seed.MergedWith...),
		Conditions:    conditions,
	}
}
