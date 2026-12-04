/*
Copyright 2022 The Vitess Authors.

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
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
)

type JoinOp interface {
	Operator
	GetLHS() Operator
	GetRHS() Operator
	SetLHS(Operator)
	SetRHS(Operator)
	MakeInner()
	IsInner() bool
	AddJoinPredicate(ctx *plancontext.PlanningContext, expr sqlparser.Expr, pushDown bool)
}

func IsOuter(outer JoinOp) bool {
	return !outer.IsInner()
}

func AddPredicate(
	ctx *plancontext.PlanningContext,
	join JoinOp,
	expr sqlparser.Expr,
	joinPredicates bool,
	newFilter func(Operator, sqlparser.Expr) Operator,
) Operator {
	deps := ctx.SemTable.DirectDeps(expr)
	switch {
	case deps.IsSolvedBy(TableID(join.GetLHS())):
		// predicates can always safely be pushed down to the lhs if that is all they depend on
		lhs := join.GetLHS().AddPredicate(ctx, expr)
		join.SetLHS(lhs)
		return join
	case deps.IsSolvedBy(TableID(join.GetRHS())):
		// if we are dealing with an outer join, always start by checking if this predicate can turn
		// the join into an inner join
		if !joinPredicates && IsOuter(join) && canConvertToInner(ctx, expr, TableID(join.GetRHS())) {
			join.MakeInner()
		}

		if !joinPredicates && IsOuter(join) {
			// if we still are dealing with an outer join
			// we need to filter after the join has been evaluated
			return newFilter(join, expr)
		}

		// For inner joins, we can just push the filtering on the RHS
		rhs := join.GetRHS().AddPredicate(ctx, expr)
		join.SetRHS(rhs)
		return join

	case deps.IsSolvedBy(TableID(join)):
		// if we are dealing with an outer join, always start by checking if this predicate can turn
		// the join into an inner join
		if !joinPredicates && IsOuter(join) && canConvertToInner(ctx, expr, TableID(join.GetRHS())) {
			join.MakeInner()
		}

		if !joinPredicates && IsOuter(join) {
			// if we still are dealing with an outer join
			// we need to filter after the join has been evaluated
			return newFilter(join, expr)
		}

		join.AddJoinPredicate(ctx, expr, true)

		return join
	}
	panic(vterrors.VT13001("pushed wrong predicate to the join: " + sqlparser.String(expr)))
}

// we are looking for predicates like `tbl.col = <>` or `<> = tbl.col`,
// where tbl is on the rhs of the left outer join
// When a predicate uses information from an outer table, we can convert from an outer join to an inner join
// if the predicate is "null-intolerant".
//
// Null-intolerant in this context means that the predicate will not be true if the table columns are null.
//
// Since an outer join is an inner join with the addition of all the rows from the left-hand side that
// matched no rows on the right-hand, if we are later going to remove all the rows where the right-hand
// side did not match, we might as well turn the join into an inner join.
//
// This is based on the paper "Canonical Abstraction for Outerjoin Optimization" by J Rao et al.
func canConvertToInner(ctx *plancontext.PlanningContext, expr sqlparser.Expr, rhs semantics.TableSet) bool {
	isColNameFromRHS := func(e sqlparser.Expr) bool {
		return sqlparser.IsColName(e) && ctx.SemTable.RecursiveDeps(e).IsSolvedBy(rhs)
	}
	switch expr := expr.(type) {
	case *sqlparser.ComparisonExpr:
		if expr.Operator == sqlparser.NullSafeEqualOp || expr.Modifier == sqlparser.All {
			// NULL <=> NULL is true, and so is a comparison with ALL over no rows
			return false
		}
		if _, isSubq := expr.Right.(*sqlparser.Subquery); isSubq && expr.Operator == sqlparser.NotInOp {
			// NULL NOT IN (subquery) is true when the subquery returns no rows
			return false
		}

		// A row compared with = (or a row on the left of IN) is NULL or false if one of its
		// columns is NULL. Any other row comparison, or a list on the right of IN, can still
		// be true then, unless all of its columns are NULL.
		anyLeft := expr.Operator == sqlparser.EqualOp || expr.Operator == sqlparser.InOp
		anyRight := expr.Operator == sqlparser.EqualOp
		return isColNameFromRHS(expr.Left) || isColNameFromRHS(expr.Right) ||
			isRowFromRHS(expr.Left, anyLeft, isColNameFromRHS) || isRowFromRHS(expr.Right, anyRight, isColNameFromRHS)

	case *sqlparser.IsExpr:
		if expr.Right != sqlparser.IsNotNullOp {
			return false
		}

		return isColNameFromRHS(expr.Left)

	case *sqlparser.ExistsExpr:
		// EXISTS is false when the WHERE clause of the subquery is never true for the
		// NULL-extended rows, unless it aggregates without GROUP BY and so always returns a row
		sel, ok := expr.Subquery.Select.(*sqlparser.Select)
		if !ok || sel.Where == nil || isScalarAggregation(sel) {
			return false
		}
		return slices.ContainsFunc(sqlparser.SplitAndExpression(nil, sel.Where.Expr), func(pred sqlparser.Expr) bool {
			return canConvertToInner(ctx, pred, rhs)
		})
	default:
		return false
	}
}

// isRowFromRHS returns true if the expression is a row with one column from the RHS (oneIsEnough)
// or with only columns from the RHS (!oneIsEnough).
func isRowFromRHS(expr sqlparser.Expr, oneIsEnough bool, isColNameFromRHS func(sqlparser.Expr) bool) bool {
	row, ok := expr.(sqlparser.ValTuple)
	if !ok || len(row) == 0 {
		return false
	}
	if oneIsEnough {
		return slices.ContainsFunc(row, isColNameFromRHS)
	}
	return !slices.ContainsFunc(row, func(e sqlparser.Expr) bool { return !isColNameFromRHS(e) })
}

// convertOuterJoinsToInner turns the outer joins under op into inner joins when the given
// WHERE predicate can't be true for the NULL-extended rows of their inner side. It is used
// for predicates with subqueries, which are not pushed down through AddPredicate.
func convertOuterJoinsToInner(ctx *plancontext.PlanningContext, op Operator, expr sqlparser.Expr) {
	if filter, ok := op.(*Filter); ok {
		// an earlier WHERE predicate can sit on top of the join; this one applies to the
		// joined rows all the same
		convertOuterJoinsToInner(ctx, filter.Source, expr)
		return
	}
	join, ok := op.(*Join)
	if !ok {
		return
	}
	if IsOuter(join) && canConvertToInner(ctx, expr, TableID(join.RHS)) {
		join.MakeInner()
	}
	convertOuterJoinsToInner(ctx, join.LHS, expr)
	if join.IsInner() {
		convertOuterJoinsToInner(ctx, join.RHS, expr)
	}
}
