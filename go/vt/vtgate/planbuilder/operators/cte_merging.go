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
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtgate/engine"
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
	if seedRoute == nil {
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
	if routingUsesRecursiveVars(r, in) {
		return nil
	}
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
		MergedWith:    []*Route{term},
		Conditions:    conditions,
	}
}

// routingUsesRecursiveVars reports whether r references any bind variable populated by RecurseCTE.
// Merging the seed and term into a single Route removes the RecurseCTE execution boundary that binds
// those arguments at runtime, so such routes must stay unmerged.
func routingUsesRecursiveVars(r Routing, in *RecurseCTE) bool {
	if len(in.Predicates) == 0 {
		return false
	}
	recVars := make(map[string]struct{})
	for _, pred := range in.Predicates {
		for _, lv := range pred.LeftExprs {
			recVars[lv.Name] = struct{}{}
		}
	}
	if len(recVars) == 0 {
		return false
	}

	hasRecVar := func(expr sqlparser.Expr) bool {
		if expr == nil {
			return false
		}
		found := false
		_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
			if arg, ok := node.(*sqlparser.Argument); ok {
				if _, isRec := recVars[arg.Name]; isRec {
					found = true
					return false, nil
				}
			}
			return true, nil
		}, expr)
		return found
	}

	switch r := r.(type) {
	case *ShardedRouting:
		for _, expr := range r.VindexExpressions() {
			if hasRecVar(expr) {
				return true
			}
		}
	case *InfoSchemaRouting:
		for _, expr := range r.SysTableTableSchema {
			if hasRecVar(expr) {
				return true
			}
		}
		for _, expr := range r.SysTableTableName {
			if hasRecVar(expr) {
				return true
			}
		}
	}
	return false
}
