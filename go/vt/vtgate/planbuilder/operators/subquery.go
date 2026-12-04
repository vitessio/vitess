/*
Copyright 2021 The Vitess Authors.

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
	"fmt"
	"maps"
	"slices"

	"vitess.io/vitess/go/slice"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine/opcode"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
)

// SubQuery represents a subquery used for filtering rows in an
// outer query through a join.
type SubQuery struct {
	// Fields filled in at the time of construction:
	Outer             Operator             // Outer query operator.
	Subquery          Operator             // Subquery operator.
	FilterType        opcode.PulloutOpcode // Type of subquery filter.
	Original          sqlparser.Expr       // This is the expression we should use if we can merge the inner to the outer
	originalSubquery  *sqlparser.Subquery  // Subquery representation, e.g., (SELECT foo from user LIMIT 1).
	Predicates        []sqlparser.Expr     // Predicates joining outer and inner queries. Empty for uncorrelated subqueries.
	OuterPredicate    sqlparser.Expr       // This is the predicate that is using the subquery expression. It will not be empty for projections
	ArgName           string               // This is the name of the ColName or Argument used to replace the subquery
	TopLevel          bool                 // will be false if the subquery is deeply nested
	JoinColumns       []applyJoinColumn    // Broken up join predicates.
	SubqueryValueName string               // Value name returned by the subquery (uncorrelated queries).
	HasValuesName     string               // Argument name passed to the subquery (uncorrelated queries).

	// Fields related to correlated subqueries:
	Vars    map[string]int // Arguments copied from outer to inner, set during offset planning.
	outerID semantics.TableSet
	// correlated stores whether this subquery is correlated or not.
	// We use this information to fail the planning if we are unable to merge the subquery with a route.
	correlated bool

	// IsArgument is set to true if the subquery puts the
	IsArgument bool
}

func (sq *SubQuery) planOffsets(ctx *plancontext.PlanningContext) Operator {
	sq.Vars = make(map[string]int)
	columns, err := sq.GetJoinColumns(ctx, sq.Outer)
	if err != nil {
		panic(err)
	}
	for _, jc := range columns {
		for _, lhsExpr := range jc.LHSExprs {
			offset := sq.Outer.AddColumn(ctx, true, false, aeWrap(lhsExpr.Expr))
			sq.Vars[lhsExpr.Name] = offset
		}
	}
	return nil
}

func (sq *SubQuery) OuterExpressionsNeeded(ctx *plancontext.PlanningContext, outer Operator) (result []*sqlparser.ColName) {
	joinColumns, err := sq.GetJoinColumns(ctx, outer)
	if err != nil {
		return nil
	}
	for _, jc := range joinColumns {
		for _, lhsExpr := range jc.LHSExprs {
			col, ok := lhsExpr.Expr.(*sqlparser.ColName)
			if !ok {
				panic(vterrors.VT13001("joins can only compare columns: %s", sqlparser.String(lhsExpr.Expr)))
			}
			result = append(result, col)
		}
	}
	return result
}

func (sq *SubQuery) GetJoinColumns(ctx *plancontext.PlanningContext, outer Operator) ([]applyJoinColumn, error) {
	if outer == nil {
		return nil, vterrors.VT13001("outer operator cannot be nil")
	}
	outerID := TableID(outer)
	if sq.JoinColumns != nil {
		if sq.outerID == outerID {
			return sq.JoinColumns, nil
		}
	}
	sq.outerID = outerID
	mapper := func(in sqlparser.Expr) (applyJoinColumn, error) {
		return breakExpressionInLHSandRHS(ctx, in, outerID), nil
	}
	joinPredicates, err := slice.MapWithError(sq.Predicates, mapper)
	if err != nil {
		return nil, err
	}
	sq.JoinColumns = joinPredicates
	return sq.JoinColumns, nil
}

// Clone implements the Operator interface
func (sq *SubQuery) Clone(inputs []Operator) Operator {
	klone := *sq
	switch len(inputs) {
	case 1:
		klone.Subquery = inputs[0]
	case 2:
		klone.Outer = inputs[0]
		klone.Subquery = inputs[1]
	default:
		panic("wrong number of inputs")
	}
	klone.JoinColumns = slices.Clone(sq.JoinColumns)
	klone.Vars = maps.Clone(sq.Vars)
	klone.Predicates = slices.Clone(sq.Predicates)
	return &klone
}

func (sq *SubQuery) GetOrdering(ctx *plancontext.PlanningContext) []OrderBy {
	return sq.Outer.GetOrdering(ctx)
}

// Inputs implements the Operator interface
func (sq *SubQuery) Inputs() []Operator {
	if sq.Outer == nil {
		return []Operator{sq.Subquery}
	}

	return []Operator{sq.Outer, sq.Subquery}
}

// SetInputs implements the Operator interface
func (sq *SubQuery) SetInputs(inputs []Operator) {
	switch len(inputs) {
	case 1:
		sq.Subquery = inputs[0]
	case 2:
		sq.Outer = inputs[0]
		sq.Subquery = inputs[1]
	default:
		panic("wrong number of inputs")
	}
}

func (sq *SubQuery) ShortDescription() string {
	var typ string
	if sq.IsArgument {
		typ = "ARGUMENT"
	} else {
		typ = "FILTER"
	}
	var pred string

	if len(sq.Predicates) > 0 || sq.OuterPredicate != nil {
		preds := append(sq.Predicates, sq.OuterPredicate)
		pred = " MERGE ON " + sqlparser.String(sqlparser.AndExpressions(preds...))
	}
	return fmt.Sprintf(":%s %s %v%s", sq.ArgName, typ, sq.FilterType.String(), pred)
}

func (sq *SubQuery) AddPredicate(ctx *plancontext.PlanningContext, expr sqlparser.Expr) Operator {
	sq.Outer = sq.Outer.AddPredicate(ctx, expr)
	return sq
}

func (sq *SubQuery) AddColumn(ctx *plancontext.PlanningContext, reuseExisting bool, addToGroupBy bool, ae *sqlparser.AliasedExpr) int {
	ae = sqlparser.Clone(ae)
	// we need to rewrite the column name to an argument if it's the same as the subquery column name
	ae.Expr = rewriteColNameToArgument(ctx, ae.Expr, []*SubQuery{sq}, sq)
	return sq.Outer.AddColumn(ctx, reuseExisting, addToGroupBy, ae)
}

func (sq *SubQuery) AddWSColumn(ctx *plancontext.PlanningContext, offset int, underRoute bool) int {
	return sq.Outer.AddWSColumn(ctx, offset, underRoute)
}

func (sq *SubQuery) FindCol(ctx *plancontext.PlanningContext, expr sqlparser.Expr, underRoute bool) int {
	return sq.Outer.FindCol(ctx, expr, underRoute)
}

func (sq *SubQuery) GetColumns(ctx *plancontext.PlanningContext) []*sqlparser.AliasedExpr {
	return sq.Outer.GetColumns(ctx)
}

func (sq *SubQuery) GetSelectExprs(ctx *plancontext.PlanningContext) []sqlparser.SelectExpr {
	return sq.Outer.GetSelectExprs(ctx)
}

// GetMergePredicates returns the predicates that we can use to try to merge this subquery with the outer query.
func (sq *SubQuery) GetMergePredicates() []sqlparser.Expr {
	if sq.OuterPredicate != nil {
		return append(sq.Predicates, sq.OuterPredicate)
	}
	return sq.Predicates
}

// canRouteOnInnerPredicates returns true if the predicates of the subquery may be used to
// route the query it is merged into. That is only safe when the subquery is a whole predicate
// of the outer query that can't be true for an outer row unless the subquery returns a row
// for it: IN, EXISTS, or a comparison with the value of the subquery, which is NULL when it
// returns no rows. NOT IN, NOT EXISTS, a NULL-safe comparison, a comparison with ALL, and a
// subquery used as a value (in the select list, for instance) can be true when the subquery
// returns no rows.
func (sq *SubQuery) canRouteOnInnerPredicates() bool {
	if !sq.TopLevel || sq.IsArgument {
		return false
	}
	switch sq.FilterType {
	case opcode.PulloutIn, opcode.PulloutExists:
	case opcode.PulloutValue:
		cmp, ok := sq.Original.(*sqlparser.ComparisonExpr)
		if !ok || cmp.Operator == sqlparser.NullSafeEqualOp || cmp.Modifier == sqlparser.All {
			return false
		}
	default:
		return false
	}
	sel, ok := sq.originalSubquery.Select.(*sqlparser.Select)
	if !ok {
		// a UNION can return rows from any of its sides
		return false
	}
	if !isScalarAggregation(sel) {
		return true
	}
	// An aggregation without GROUP BY returns a row even when no row matches the predicates.
	// That row still can't match an outer row if one of its values is NULL then.
	if sq.FilterType == opcode.PulloutExists {
		return false
	}
	columns := sel.GetColumns()
	if cmp, ok := sq.Original.(*sqlparser.ComparisonExpr); ok && sq.FilterType == opcode.PulloutValue && cmp.Operator != sqlparser.EqualOp {
		// A row comparison other than = can be true when only some of its values are NULL:
		// (a, b) <> (0, NULL) is true when a <> 0. So all values must be NULL.
		return !slices.ContainsFunc(columns, func(expr sqlparser.SelectExpr) bool {
			return !isNullOnNoRowsAggregation(expr)
		})
	}
	return slices.ContainsFunc(columns, isNullOnNoRowsAggregation)
}

// isNullOnNoRowsAggregation returns true if the select expression is an aggregation that is
// NULL when it aggregates no rows.
func isNullOnNoRowsAggregation(expr sqlparser.SelectExpr) bool {
	ae, ok := expr.(*sqlparser.AliasedExpr)
	if !ok {
		return false
	}
	switch ae.Expr.(type) {
	case *sqlparser.Max, *sqlparser.Min, *sqlparser.Sum, *sqlparser.Avg, *sqlparser.GroupConcatExpr, *sqlparser.AnyValue,
		*sqlparser.Std, *sqlparser.StdDev, *sqlparser.StdPop, *sqlparser.StdSamp,
		*sqlparser.Variance, *sqlparser.VarPop, *sqlparser.VarSamp:
		return true
	}
	return false
}

// isScalarAggregation returns true if the SELECT aggregates without a GROUP BY, so it
// returns exactly one row.
func isScalarAggregation(sel *sqlparser.Select) bool {
	if sel.GroupBy != nil && len(sel.GroupBy.Exprs) > 0 {
		return false
	}
	return sqlparser.ContainsAggregation(sel.SelectExprs) ||
		sqlparser.ContainsAggregation(sel.Having) ||
		sqlparser.ContainsAggregation(sel.OrderBy)
}

func (sq *SubQuery) settle(ctx *plancontext.PlanningContext, outer Operator) Operator {
	// We can allow uncorrelated queries even when subquery isn't the top level construct,
	// like if its underneath an Aggregator, because they will be pulled out and run separately.
	if !sq.TopLevel && sq.correlated {
		panic(subqueryNotAtTopErr)
	}
	if sq.correlated && sq.FilterType != opcode.PulloutExists {
		panic(correlatedSubqueryErr)
	}
	if sq.IsArgument {
		if len(sq.GetMergePredicates()) > 0 {
			// this means that we have a correlated subquery on our hands
			panic(correlatedSubqueryErr)
		}
		sq.SubqueryValueName = sq.ArgName
		return outer
	}
	return sq.settleFilter(ctx, outer)
}

var (
	correlatedSubqueryErr = vterrors.VT12001("correlated subquery is only supported for EXISTS")
	subqueryNotAtTopErr   = vterrors.VT12001("unmergable subquery can not be inside complex expression")

	rowSubqueryAmongOthersErr = vterrors.VT12001("row comparison with an unmergable subquery in a predicate with other subqueries")
)

func (sq *SubQuery) addLimit() {
	// for a correlated subquery, we can add a limit 1 to the subquery
	sq.Subquery = newLimit(sq.Subquery, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("1")}, true)
}

func (sq *SubQuery) settleFilter(ctx *plancontext.PlanningContext, outer Operator) Operator {
	if len(sq.Predicates) > 0 {
		if sq.FilterType != opcode.PulloutExists {
			panic(correlatedSubqueryErr)
		}
		sq.addLimit()
		return outer
	}
	// Every subquery in the predicate is replaced with this subquery's argument below, which is only right when it
	// is the only one (#21638). Refuse a row comparison in such a predicate, instead of comparing a row with the
	// result of another subquery.
	if hasRowSubqueryAmongOthers(sq.Original) {
		panic(rowSubqueryAmongOthersErr)
	}

	hasValuesArg := func() string {
		s := ctx.ReservedVars.ReserveVariable(string(sqlparser.HasValueSubQueryBaseName))
		sq.HasValuesName = s
		return s
	}
	post := func(cursor *sqlparser.CopyOnWriteCursor) {
		node := cursor.Node()
		// For IN and NOT IN type filters, we have to add a Expression that checks if we got any rows back or not
		// for correctness. That expression should be ANDed with the expression that has the IN/NOT IN comparison.
		if compExpr, isCompExpr := node.(*sqlparser.ComparisonExpr); sq.FilterType.NeedsListArg() && isCompExpr {
			if listArg, isListArg := compExpr.Right.(sqlparser.ListArg); isListArg && listArg.String() == sq.ArgName {
				if sq.FilterType == opcode.PulloutIn {
					cursor.Replace(sqlparser.AndExpressions(sqlparser.NewArgument(hasValuesArg()), compExpr))
				} else {
					cursor.Replace(&sqlparser.OrExpr{
						Left:  sqlparser.NewNotExpr(sqlparser.NewArgument(hasValuesArg())),
						Right: compExpr,
					})
				}
			}
		}
		if _, ok := node.(*sqlparser.Subquery); !ok {
			return
		}

		var arg sqlparser.Expr
		switch {
		case sq.FilterType.NeedsListArg():
			arg = sqlparser.NewListArg(sq.ArgName)
		case sq.FilterType == opcode.PulloutValue && sq.RowColumns() > 1:
			arg = sq.rowArguments(ctx)
		default:
			arg = sqlparser.NewArgument(sq.ArgName)
		}
		cursor.Replace(arg)
	}
	rhsPred := sqlparser.CopyOnRewrite(sq.Original, dontEnterSubqueries, post, ctx.SemTable.CopySemanticInfo).(sqlparser.Expr)

	var predicates []sqlparser.Expr
	switch sq.FilterType {
	case opcode.PulloutExists:
		sq.addLimit()
		predicates = append(predicates, sqlparser.NewArgument(hasValuesArg()))
	case opcode.PulloutNotExists:
		sq.addLimit()
		sq.FilterType = opcode.PulloutExists // it's the same pullout as EXISTS, just with a NOT in front of the predicate
		predicates = append(predicates, sqlparser.NewNotExpr(sqlparser.NewArgument(hasValuesArg())))
	case opcode.PulloutIn:
		// Because we replace the comparison expression with an AND expression, it might be the top level construct there.
		// In this case, it is better to send the two sides of the AND expression separately in the predicates because it can
		// lead to better routing. This however might not always be true for example we can have the rhsPred to be something like
		// `user.id = 2 OR (:__sq_has_values AND user.id IN ::sql1)`
		if andExpr, isAndExpr := rhsPred.(*sqlparser.AndExpr); isAndExpr {
			predicates = append(predicates, andExpr.Left, andExpr.Right)
		} else {
			predicates = append(predicates, rhsPred)
		}
		sq.SubqueryValueName = sq.ArgName
	case opcode.PulloutNotIn:
		predicates = append(predicates, rhsPred)
		sq.SubqueryValueName = sq.ArgName
	case opcode.PulloutValue:
		predicates = append(predicates, rhsPred)
		sq.SubqueryValueName = sq.ArgName
	}
	return newFilter(outer, predicates...)
}

// RowColumns returns how many columns each row of the subquery has. It returns 1 when that is not known, which
// is the case for a subquery selecting `*`.
func (sq *SubQuery) RowColumns() int {
	return subqueryRowColumns(sq.originalSubquery)
}

func subqueryRowColumns(subq *sqlparser.Subquery) int {
	columns := subq.Select.GetColumns()
	for _, column := range columns {
		if _, isStar := column.(*sqlparser.StarExpr); isStar {
			return 1
		}
	}
	return max(len(columns), 1)
}

// hasRowSubqueryAmongOthers reports whether expr contains more than one subquery, not counting those nested in
// another, and one of them, other than an EXISTS, returns rows of more than one column.
func hasRowSubqueryAmongOthers(expr sqlparser.Expr) bool {
	count, hasRow := 0, false
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		switch node := node.(type) {
		case *sqlparser.ExistsExpr:
			count++
			return false, nil
		case *sqlparser.Subquery:
			count++
			hasRow = hasRow || subqueryRowColumns(node) > 1
			return false, nil
		}
		return true, nil
	}, expr)
	return count > 1 && hasRow
}

// rowArguments returns the row of arguments that stands in for a value subquery whose row has more than one
// column, as in `(a, b) < (select x, y ...)`. A single argument can't hold a row, so each column gets its own.
// The arguments are reserved the first time they're needed, and reused after that. They are left untyped: the
// select expressions of a UNION's first arm don't give the types of the row it returns.
func (sq *SubQuery) rowArguments(ctx *plancontext.PlanningContext) sqlparser.ValTuple {
	names, ok := ctx.RowSubqueryArgs[sq.ArgName]
	if !ok {
		names = make([]string, sq.RowColumns())
		for i := range names {
			names[i] = ctx.ReservedVars.ReserveVariable(fmt.Sprintf("%s_%d", sq.ArgName, i))
		}
		ctx.RowSubqueryArgs[sq.ArgName] = names
	}

	row := make(sqlparser.ValTuple, len(names))
	for i, name := range names {
		row[i] = sqlparser.NewArgument(name)
	}
	return row
}

func dontEnterSubqueries(node, _ sqlparser.SQLNode) bool {
	if _, ok := node.(*sqlparser.Subquery); ok {
		return false
	}
	return true
}

func (sq *SubQuery) isMerged(ctx *plancontext.PlanningContext) bool {
	_, ok := ctx.MergedSubqueries[sq.ArgName]
	return ok
}

// mapExpr rewrites all expressions according to the provided function
func (sq *SubQuery) mapExpr(f func(expr sqlparser.Expr) sqlparser.Expr) {
	sq.Predicates = slice.Map(sq.Predicates, f)
	sq.Original = f(sq.Original)
	sq.originalSubquery = f(sq.originalSubquery).(*sqlparser.Subquery)
}
