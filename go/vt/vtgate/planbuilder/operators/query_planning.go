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
	"fmt"
	"io"
	"math"
	"strconv"

	"vitess.io/vitess/go/slice"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/operators/predicates"

	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
)

func planQuery(ctx *plancontext.PlanningContext, root Operator) Operator {
	var selExpr []sqlparser.SelectExpr
	if horizon, isHorizon := root.(*Horizon); isHorizon {
		sel := getFirstSelect(horizon.Query)
		selExpr = sqlparser.Clone(sel.SelectExprs).Exprs
	}

	output := runPhases(ctx, root)
	output = planOffsets(ctx, output)

	if DebugOperatorTree {
		fmt.Println("After offset planning:")
		fmt.Println(ToTree(output))
	}

	output = compact(ctx, output)

	return addTruncationOrProjectionToReturnOutput(ctx, selExpr, output)
}

// runPhases is the process of figuring out how to perform the operations in the Horizon
// If we can push it under a route - done.
// If we can't, we will instead expand the Horizon into
// smaller operators and try to push these down as far as possible
func runPhases(ctx *plancontext.PlanningContext, root Operator) Operator {
	op := root

	// Run phases on both source and target operator of mirror operators, and
	// update the mirror inputs with the results.
	if pbm, ok := root.(*PercentBasedMirror); ok {
		// Create mirror context before running phases on source operator,
		// otherwise we'll end up initializing mirror context with final
		// phase of source context.
		mirrorCtx := ctx.UseMirror()
		pbm.SetInputs([]Operator{
			runPhases(ctx, pbm.Operator()),
			runPhases(mirrorCtx, pbm.Target()),
		})
		return pbm
	}

	p := phaser{}
	for phase := p.next(ctx); phase != DONE; phase = p.next(ctx) {
		ctx.CurrentPhase = int(phase)
		if DebugOperatorTree {
			fmt.Printf("PHASE: %s\n", phase.String())
		}

		op = phase.act(ctx, op)
		op = runRewriters(ctx, op)
	}

	return addGroupByOnRHSOfJoin(op)
}

func runRewriters(ctx *plancontext.PlanningContext, root Operator) Operator {
	visitor := func(in Operator, _ semantics.TableSet, isRoot bool) (Operator, *ApplyResult) {
		switch in := in.(type) {
		case *Horizon:
			return pushOrExpandHorizon(ctx, in)
		case *ApplyJoin:
			return tryMergeApplyJoin(in, ctx)
		case *Join:
			return optimizeJoin(ctx, in)
		case *Projection:
			return tryPushProjection(ctx, in)
		case *Limit:
			return tryPushLimit(ctx, in)
		case *Ordering:
			return tryPushOrdering(ctx, in)
		case *Aggregator:
			return tryPushAggregator(ctx, in)
		case *Filter:
			return tryPushFilter(ctx, in)
		case *Distinct:
			return tryPushDistinct(in)
		case *Union:
			return tryPushUnion(ctx, in)
		case *SubQueryContainer:
			return pushOrMergeSubQueryContainer(ctx, in)
		case *QueryGraph:
			return optimizeQueryGraph(ctx, in)
		case *LockAndComment:
			return pushLockAndComment(in)
		case *Delete:
			return tryPushDelete(in)
		case *Update:
			return tryPushUpdate(in)
		case *RecurseCTE:
			return tryMergeRecurse(ctx, in)
		default:
			return in, NoRewrite
		}
	}

	return FixedPointBottomUp(root, TableID, visitor, stopAtRoute)
}

func tryMergeApplyJoin(in *ApplyJoin, ctx *plancontext.PlanningContext) (_ Operator, res *ApplyResult) {
	preds := slice.Map(in.JoinPredicates.columns, func(col applyJoinColumn) sqlparser.Expr {
		return col.Original
	})

	jm := newJoinMerge(preds, in.JoinType)
	r := jm.mergeJoinInputs(ctx, in.LHS, in.RHS)
	if r == nil {
		// Specific failure reason already logged by mergeJoinInputs
		return in, NoRewrite
	}
	aj, ok := r.Source.(*ApplyJoin)
	if !ok {
		panic(vterrors.VT13001("expected apply join"))
	}

	// Copy the join predicates from the original ApplyJoin to the new one.
	aj.JoinPredicates = in.JoinPredicates

	//  - Rewrite join predicates already pushed down &&
	//  - Save original join predicates if we have to bail out of the rewrite
	original := map[predicates.ID]sqlparser.Expr{}
	for _, col := range aj.JoinPredicates.columns {
		if col.JoinPredicateID != nil {
			// if we have pushed down a join predicate, we need to restore it to its original shape, without the argument from the LHS
			id := *col.JoinPredicateID
			oldExpr, err := ctx.PredTracker.Get(id)
			if err != nil {
				panic(err)
			}
			original[id] = oldExpr
			ctx.PredTracker.Set(id, col.Original)
		}
	}

	// Defer restoration of original predicates if no successful rewrite happens.
	defer func() {
		if res == NoRewrite {
			for id, expr := range original {
				ctx.PredTracker.Set(id, expr)
			}
		}
	}()

	// After merging joins, routing logic may have changed. Re-evaluate routing decisions.
	// Example scenario:
	// Before merge: routing based on predicates like ':lhs_col = rhs.col'.
	// After merge: predicate rewritten to 'lhs.col = rhs.col', making this predicate invalid for routing.
	r.Routing = r.Routing.resetRoutingLogic(ctx)

	// Verify if the LHS is a Route operator, which is required for this rewrite.
	rb, ok := in.LHS.(*Route)
	success := "pushed ApplyJoin under Route"
	if !ok {
		// Unexpected scenario: LHS is not a Route; abort rewrite.
		debugNoRewrite("apply join merge blocked: LHS is not a Route")
		return in, NoRewrite
	}

	// Special case: If LHS is a DualRouting AND the join isn't INNER or targeting a single shard,
	// we cannot safely perform this rewrite.
	if _, isDual := rb.Routing.(*DualRouting); isDual &&
		(!jm.joinType.IsInner() && !r.Routing.OpCode().IsSingleShard()) {
		// to check the resulting opcode, we've used the original predicates.
		// Since we are not using them, we need to restore the argument versions of the predicates
		debugNoRewrite("apply join merge blocked: dual routing with non-inner join and multi-shard target")
		return in, NoRewrite
	}

	return r, Rewrote(success)
}

func tryPushDelete(in *Delete) (Operator, *ApplyResult) {
	if src, ok := in.Source.(*Route); ok {
		return pushDMLUnderRoute(in, src, "pushed delete under route")
	}
	debugNoRewrite("delete push blocked: source is not a Route")
	return in, NoRewrite
}

func tryPushUpdate(in *Update) (Operator, *ApplyResult) {
	if src, ok := in.Source.(*Route); ok {
		return pushDMLUnderRoute(in, src, "pushed update under route")
	}
	debugNoRewrite("update push blocked: source is not a Route")
	return in, NoRewrite
}

func pushDMLUnderRoute(in Operator, src *Route, msg string) (Operator, *ApplyResult) {
	switch r := src.Routing.(type) {
	case *SequenceRouting:
		// Sequences are just unsharded routes
		src.Routing = &AnyShardRouting{
			keyspace: r.keyspace,
		}
	case *AnyShardRouting:
		// References would have an unsharded source
		// Alternates are not required.
		r.Alternates = nil
	}
	return Swap(in, src, msg)
}

func pushLockAndComment(l *LockAndComment) (Operator, *ApplyResult) {
	switch src := l.Source.(type) {
	case *Horizon, *QueryGraph:
		// we want to wait until the horizons have been pushed under a route or expanded
		// that way we know that we've replaced the QueryGraphs with Routes
		return l, NoRewrite
	case *Route:
		src.Comments = l.Comments
		src.Lock = l.Lock.GetHighestOrderLock(src.Lock)
		return src, Rewrote("put lock and comment into route")
	case *SubQueryContainer:
		src.Outer = newLockAndComment(src.Outer, l.Comments, l.Lock)
		for _, sq := range src.Inner {
			sq.Subquery = newLockAndComment(sq.Subquery, l.Comments, l.Lock)
		}
		return src, Rewrote("push lock and comment into subquery container")
	default:
		inputs := src.Inputs()
		for i, op := range inputs {
			inputs[i] = newLockAndComment(op, l.Comments, l.Lock)
		}
		src.SetInputs(inputs)
		return src, Rewrote("pushed down lock and comments")
	}
}

func pushOrExpandHorizon(ctx *plancontext.PlanningContext, in *Horizon) (Operator, *ApplyResult) {
	if in.IsDerived() {
		newOp, result := pushDerived(ctx, in)
		if result != NoRewrite {
			return newOp, result
		}
	}

	if !reachedPhase(ctx, initialPlanning) {
		debugNoRewrite("horizon push blocked: not reached initialPlanning phase")
		return in, NoRewrite
	}

	if ctx.SemTable.QuerySignature.SubQueries {
		return expandHorizon(ctx, in)
	}

	rb, isRoute := in.src().(*Route)
	if isRoute && rb.IsSingleShard() {
		return Swap(in, rb, "push horizon into route")
	}

	sel, isSel := in.selectStatement().(*sqlparser.Select)

	qp := in.getQP(ctx)

	needsOrdering := len(qp.OrderExprs) > 0
	hasHaving := isSel && sel.Having != nil

	canPush := isRoute &&
		!hasHaving &&
		!needsOrdering &&
		!qp.NeedsAggregation() &&
		!qp.HasWindow &&
		!isDistinctAST(in.selectStatement()) &&
		in.selectStatement().GetLimit() == nil

	if canPush {
		return Swap(in, rb, "push horizon into route")
	}

	// Debug why we can't push the horizon
	if !isRoute {
		debugNoRewrite("horizon push blocked: source is not a Route")
	} else if hasHaving {
		debugNoRewrite("horizon push blocked: query has HAVING clause")
	} else if needsOrdering {
		debugNoRewrite("horizon push blocked: query has ORDER BY")
	} else if qp.NeedsAggregation() {
		debugNoRewrite("horizon push blocked: query needs aggregation")
	} else if qp.HasWindow {
		debugNoRewrite("horizon push blocked: query has window functions")
	} else if isDistinctAST(in.selectStatement()) {
		debugNoRewrite("horizon push blocked: query has DISTINCT")
	} else if in.selectStatement().GetLimit() != nil {
		debugNoRewrite("horizon push blocked: query has LIMIT")
	}

	return expandHorizon(ctx, in)
}

func tryPushLimit(ctx *plancontext.PlanningContext, in *Limit) (Operator, *ApplyResult) {
	switch src := in.Source.(type) {
	case *Route:
		return tryPushingDownLimitInRoute(ctx, in, src)
	case *Aggregator:
		debugNoRewrite("limit push blocked: cannot push limit under aggregator")
		return in, NoRewrite
	case *ApplyJoin:
		if in.Pushed {
			// This is the Top limit, and it's already pushed down
			debugNoRewrite("limit push blocked: limit already pushed down")
			return in, NoRewrite
		}
		side := "RHS"
		src.RHS = createPushedLimit(src.RHS, in)
		if IsOuter(src) {
			// for outer joins, we are guaranteed that all rows from the LHS will be returned,
			// so we can push down the LIMIT to the LHS
			src.LHS = createPushedLimit(src.LHS, in)
			side = "RHS and LHS"
		}

		if in.Top {
			in.Pushed = true
			return in, Rewrote(fmt.Sprintf("add limit to %s of apply join", side))
		}

		return src, Rewrote(fmt.Sprintf("push limit to %s of apply join", side))
	case *Limit:
		if merged, ok := mergeRowcounts(in.Top, in.AST, src.AST); ok {
			if !in.Top && src.Top && merged.Offset == nil && isLiteralOne(merged.Rowcount) && hasArgumentLimit(src.Source) {
				debugNoRewrite("limit push blocked: cannot promote pushed limit 1 above argument limit")
				return setUpperLimit(in)
			}
			in.AST = merged
			in.Top = in.Top || src.Top
			in.Source = src.Source
			return in, Rewrote("merged two limits")
		}
		debugNoRewrite("limit push blocked: cannot merge limits")
	}
	return setUpperLimit(in)
}

// mergeRowcounts combines an outer LIMIT over an inner LIMIT. It preserves
// top-level canonical LIMIT 1 (without an outer offset) over an argument row
// count (for normalized EXISTS), and merges two valid uint64 integer literal
// limits regardless of Top: without an outer offset (or with literal offset 0)
// it keeps the smaller existing literal node and any inner offset; with a
// positive literal outer offset (and any present inner offset also a valid
// uint64 literal) it sets rowcount to min(outerCount, innerCount-min(innerCount,
// outerOffset)) and offset to the saturating sum of both offsets.
func mergeRowcounts(top bool, outer, inner *sqlparser.Limit) (*sqlparser.Limit, bool) {
	if top && outer.Offset == nil && isLiteralOne(outer.Rowcount) && isArgument(inner.Rowcount) {
		return &sqlparser.Limit{
			Offset:   inner.Offset,
			Rowcount: outer.Rowcount,
		}, true
	}
	outerCount, ok1 := limitLiteral(outer.Rowcount)
	innerCount, ok2 := limitLiteral(inner.Rowcount)
	if !ok1 || !ok2 {
		return nil, false
	}
	if outer.Offset == nil {
		rowcount := inner.Rowcount
		if outerCount < innerCount {
			rowcount = outer.Rowcount
		}
		return &sqlparser.Limit{
			Offset:   inner.Offset,
			Rowcount: rowcount,
		}, true
	}
	outerOffset, ok := limitLiteral(outer.Offset)
	if !ok {
		return nil, false
	}
	if outerOffset == 0 {
		rowcount := inner.Rowcount
		if outerCount < innerCount {
			rowcount = outer.Rowcount
		}
		offset := inner.Offset
		if offset == nil {
			offset = outer.Offset
		}
		return &sqlparser.Limit{
			Offset:   offset,
			Rowcount: rowcount,
		}, true
	}
	offset := outer.Offset
	if inner.Offset != nil {
		innerOffset, ok := limitLiteral(inner.Offset)
		if !ok {
			return nil, false
		}
		offset = saturatingAddLiteral(outerOffset, innerOffset)
	}
	count := min(outerCount, innerCount-min(innerCount, outerOffset))
	return &sqlparser.Limit{
		Offset:   offset,
		Rowcount: sqlparser.NewIntLiteral(strconv.FormatUint(count, 10)),
	}, true
}

func isLiteralOne(expr sqlparser.Expr) bool {
	lit, ok := expr.(*sqlparser.Literal)
	return ok && lit.Type == sqlparser.IntVal && lit.Val == "1"
}

func isArgument(expr sqlparser.Expr) bool {
	_, ok := expr.(*sqlparser.Argument)
	return ok
}

// hasArgumentLimit reports whether an operator chain under a Limit contains an
// inner Limit with a bind-variable row count that could be dropped if a non-top
// pushed literal "1" were promoted to Top.
func hasArgumentLimit(op Operator) bool {
	for op != nil {
		switch cur := op.(type) {
		case *Limit:
			if isArgument(cur.AST.Rowcount) {
				return true
			}
			op = cur.Source
		case *Route:
			return false
		default:
			inputs := op.Inputs()
			if len(inputs) != 1 {
				return false
			}
			op = inputs[0]
		}
	}
	return false
}

func createPushedLimit(src Operator, orig *Limit) Operator {
	pushedLimit := sqlparser.Clone(orig.AST)
	if pushedLimit.Offset != nil {
		// VTGate applies the offset. Only push the number of rows it needs.
		if upper, ok := literalUpperLimit(pushedLimit.Rowcount, pushedLimit.Offset); ok {
			pushedLimit.Rowcount = upper
		} else {
			pushedLimit.Rowcount = sqlparser.NewArgument(engine.UpperLimitStr)
		}
		pushedLimit.Offset = nil
	}
	return newLimit(src, pushedLimit, false)
}

// literalUpperLimit mirrors the Limit primitive: a zero count needs no rows,
// otherwise the upper limit is the saturating sum of count and offset.
func literalUpperLimit(rowcount, offset sqlparser.Expr) (sqlparser.Expr, bool) {
	count, ok := limitLiteral(rowcount)
	if !ok {
		return nil, false
	}
	off, ok := limitLiteral(offset)
	if !ok {
		return nil, false
	}
	if count == 0 {
		return sqlparser.NewIntLiteral("0"), true
	}
	return saturatingAddLiteral(count, off), true
}

func saturatingAddLiteral(a, b uint64) *sqlparser.Literal {
	if a > math.MaxUint64-b {
		return sqlparser.NewIntLiteral(strconv.FormatUint(math.MaxUint64, 10))
	}
	return sqlparser.NewIntLiteral(strconv.FormatUint(a+b, 10))
}

// limitLiteral returns the value of a non-negative integer literal used as a LIMIT
// row count or offset. MySQL accepts values up to 18446744073709551615.
func limitLiteral(expr sqlparser.Expr) (uint64, bool) {
	lit, ok := expr.(*sqlparser.Literal)
	if !ok || lit.Type != sqlparser.IntVal {
		return 0, false
	}
	val, err := strconv.ParseUint(lit.Val, 10, 64)
	if err != nil {
		return 0, false
	}
	return val, true
}

func tryPushingDownLimitInRoute(ctx *plancontext.PlanningContext, in *Limit, src *Route) (Operator, *ApplyResult) {
	if src.IsSingleShardOrByDestination() {
		return Swap(in, src, "push limit under route")
	}

	if sqlparser.IsDMLStatement(ctx.Statement) {
		return setUpperLimit(in)
	}

	// this limit has already been pushed down, nothing to do here
	if in.Pushed {
		debugNoRewrite("limit push blocked: limit already pushed down in route")
		return in, NoRewrite
	}

	// when pushing a LIMIT into a Route that is not single sharded,
	// we leave a LIMIT on top of the Route, and push a LIMIT under the Route
	// This way we can still limit the number of rows that are returned
	// from the Route and that way minimize unneeded processing
	src.Source = createPushedLimit(src.Source, in)
	in.Pushed = true

	return in, Rewrote("pushed limit under route")
}

func setUpperLimit(in *Limit) (Operator, *ApplyResult) {
	if in.Pushed {
		debugNoRewrite("limit push blocked: upper limit already set")
		return in, NoRewrite
	}
	in.Pushed = true
	visitor := func(op Operator, _ semantics.TableSet, _ bool) (Operator, *ApplyResult) {
		return op, NoRewrite
	}

	orderToPush := findOrderingInSourceChain(in.Source)

	var result *ApplyResult
	shouldVisit := func(op Operator) VisitRule {
		switch op := op.(type) {
		case *Join, *ApplyJoin, *SubQueryContainer, *SubQuery:
			// we can't push limits down on either side
			return SkipChildren
		case *Aggregator:
			if len(op.Grouping) > 0 {
				// we can't push limits down if we have a group by
				return SkipChildren
			}
		case *Route:
			ast := &sqlparser.Limit{Rowcount: sqlparser.NewArgument(engine.UpperLimitStr)}
			src := op.Source
			if len(orderToPush) > 0 {
				src = newOrdering(src, orderToPush)
			}
			op.Source = newLimit(src, ast, false)
			result = result.Merge(Rewrote("push upper limit under route"))
			return SkipChildren
		}
		return VisitChildren
	}

	TopDown(in.Source, TableID, visitor, shouldVisit)

	return in, result
}

// findOrderingInSourceChain walks down unary operators for an Ordering above a
// Window, so it can be pushed into the route with the limit. Window queries need
// this because DISTINCT stays (not converted to GROUP BY), leaving Ordering unpushed.
// Resolved upfront to avoid leaking across branches during the TopDown walk.
func findOrderingInSourceChain(op Operator) []OrderBy {
	var order []OrderBy
	for {
		switch src := op.(type) {
		case *Ordering:
			// Clone the slice to avoid aliasing with src.Order, which may be rewritten later.
			order = append([]OrderBy(nil), src.Order...)
		case *Window:
			return order
		case *Route:
			return nil
		}
		inputs := op.Inputs()
		if len(inputs) != 1 {
			return nil
		}
		op = inputs[0]
	}
}

func tryPushOrdering(ctx *plancontext.PlanningContext, in *Ordering) (Operator, *ApplyResult) {
	switch src := in.Source.(type) {
	case *Route:
		return Swap(in, src, "push ordering under route")
	case *Filter:
		return Swap(in, src, "push ordering under filter")
	case *ApplyJoin:
		if canPushLeft(ctx, src, in.Order) {
			return pushOrderLeftOfJoin(src, in)
		}
		debugNoRewrite("ordering push blocked: cannot push ordering to left side of apply join")
	case *Ordering:
		// we'll just remove the order underneath. The top order replaces whatever was incoming
		in.Source = src.Source
		return in, Rewrote("remove double ordering")
	case *Projection:
		return pushOrderingUnderProjection(ctx, in, src)
	case *Aggregator:
		if !src.QP.AlignGroupByAndOrderBy(ctx) && !overlaps(ctx, in.Order, src.Grouping) {
			debugNoRewrite("ordering push blocked: GROUP BY and ORDER BY cannot be aligned and don't overlap")
			return in, NoRewrite
		}

		return pushOrderingUnderAggr(ctx, in, src)
	case *SubQueryContainer:
		return pushOrderingToOuterOfSubqueryContainer(ctx, in, src)
	}
	debugNoRewrite("ordering push blocked: unsupported source operator type %T", in.Source)
	return in, NoRewrite
}

func pushOrderingToOuterOfSubqueryContainer(ctx *plancontext.PlanningContext, in *Ordering, subq *SubQueryContainer) (Operator, *ApplyResult) {
	outerTableID := TableID(subq.Outer)
	for _, order := range in.Order {
		deps := ctx.SemTable.RecursiveDeps(order.Inner.Expr)
		if !deps.IsSolvedBy(outerTableID) {
			debugNoRewrite("ordering push blocked: order expression depends on inner query tables")
			return in, NoRewrite
		}
	}
	subq.Outer, in.Source = in, subq.Outer
	return subq, Rewrote("push ordering into outer side of subquery")
}

func pushOrderingUnderProjection(ctx *plancontext.PlanningContext, in *Ordering, proj *Projection) (Operator, *ApplyResult) {
	// we can move ordering under a projection if it's not introducing a column we're sorting by
	for _, by := range in.Order {
		if !mustFetchFromInput(ctx, by.SimplifiedExpr) {
			debugNoRewrite("ordering push blocked: order expression introduces new column")
			return in, NoRewrite
		}
	}
	ap, ok := proj.Columns.(AliasedProjections)
	if !ok {
		debugNoRewrite("ordering push blocked: projection columns not aliased")
		return in, NoRewrite
	}
	for _, projExpr := range ap {
		if projExpr.Info != nil {
			debugNoRewrite("ordering push blocked: projection has expression with metadata")
			return in, NoRewrite
		}
	}
	return Swap(in, proj, "push ordering under projection")
}

func pushOrderLeftOfJoin(src *ApplyJoin, in *Ordering) (Operator, *ApplyResult) {
	// ApplyJoin is stable in regard to the columns coming from the LHS,
	// so if all the ordering columns come from the LHS, we can push down the Ordering there
	src.LHS, in.Source = in, src.LHS
	return src, Rewrote("push down ordering on the LHS of a join")
}

func overlaps(ctx *plancontext.PlanningContext, order []OrderBy, grouping []GroupBy) bool {
ordering:
	for _, orderBy := range order {
		for _, groupBy := range grouping {
			if ctx.SemTable.EqualsExprWithDeps(orderBy.SimplifiedExpr, groupBy.Inner) {
				continue ordering
			}
		}
		return false
	}

	return true
}

// pushOrderingUnderAggr pushes the ORDER BY clause under the aggregation if possible,
// to optimize the query plan by aligning the GROUP BY and ORDER BY clauses and
// potentially removing redundant ORDER BY clauses.
func pushOrderingUnderAggr(ctx *plancontext.PlanningContext, order *Ordering, aggregator *Aggregator) (Operator, *ApplyResult) {
	// Avoid pushing down too early to allow for aggregation pushdown to MySQL
	if !reachedPhase(ctx, delegateAggregation) {
		return order, NoRewrite
	}

	// Rewrite ORDER BY if Aggregator is a derived table
	if aggregator.isDerived() {
		for idx, orderExpr := range order.Order {
			ti, err := ctx.SemTable.TableInfoFor(aggregator.DT.TableID)
			if err != nil {
				panic(err)
			}
			// Rewrite expressions in ORDER BY to match derived table columns
			newOrderExpr := orderExpr.Map(func(expr sqlparser.Expr) sqlparser.Expr {
				return semantics.RewriteDerivedTableExpression(expr, ti)
			})
			order.Order[idx] = newOrderExpr
		}
	}

	// Align GROUP BY with ORDER BY by reordering GROUP BY columns to match ORDER BY
	var newGrouping []GroupBy
	used := make([]bool, len(aggregator.Grouping))
	for _, orderExpr := range order.Order {
		for grpIdx, by := range aggregator.Grouping {
			if !used[grpIdx] && ctx.SemTable.EqualsExprWithDeps(by.Inner, orderExpr.SimplifiedExpr) {
				newGrouping = append(newGrouping, by)
				used[grpIdx] = true
			}
		}
	}

	// Add any missing GROUP BY columns to ORDER BY
	if len(newGrouping) != len(aggregator.Grouping) {
		for i, added := range used {
			if !added {
				groupBy := aggregator.Grouping[i]
				newGrouping = append(newGrouping, groupBy)
				order.Order = append(order.Order, groupBy.AsOrderBy())
			}
		}
	}

	aggregator.Grouping = newGrouping
	aggrSource, isOrdering := aggregator.Source.(*Ordering)
	if isOrdering {
		// Optimize query plan by removing redundant ORDER BY
		// From:   Ordering(1)      To: Aggregation
		//               |                 |
		//         Aggregation          Ordering(1)
		//               |                 |
		//         Ordering(2)          <Inputs>
		//               |
		//           <Inputs>
		order.Source = aggrSource.Source
		aggrSource.Source = nil
		aggregator.Source = order
		return aggregator, Rewrote("push ordering under aggregation, removing extra ordering")
	}
	return Swap(order, aggregator, "push ordering under aggregation")
}

func canPushLeft(ctx *plancontext.PlanningContext, aj *ApplyJoin, order []OrderBy) bool {
	lhs := TableID(aj.LHS)
	for _, order := range order {
		deps := ctx.SemTable.RecursiveDeps(order.Inner.Expr)
		if !deps.IsSolvedBy(lhs) {
			return false
		}
	}
	return true
}

func isOuterTable(op Operator, ts semantics.TableSet) bool {
	aj, ok := op.(*ApplyJoin)
	if ok && !aj.IsInner() && TableID(aj.RHS).IsOverlapping(ts) {
		return true
	}

	for _, op := range op.Inputs() {
		if isOuterTable(op, ts) {
			return true
		}
	}

	return false
}

func tryPushFilter(ctx *plancontext.PlanningContext, in *Filter) (Operator, *ApplyResult) {
	switch src := in.Source.(type) {
	case *Projection:
		return pushFilterUnderProjection(ctx, in, src)
	case *Route:
		for _, pred := range in.Predicates {
			deps := ctx.SemTable.RecursiveDeps(pred)
			if !isOuterTable(src, deps) {
				// we can only update based on predicates on inner tables
				src.Routing = src.Routing.updateRoutingLogic(ctx, pred)
			}
		}
		return Swap(in, src, "push filter into Route")
	case *SubQuery:
		outerTableID := TableID(src.Outer)
		for _, pred := range in.Predicates {
			deps := ctx.SemTable.RecursiveDeps(pred)
			if !deps.IsSolvedBy(outerTableID) {
				debugNoRewrite("filter push blocked: predicate depends on inner subquery tables")
				return in, NoRewrite
			}
		}
		src.Outer, in.Source = in, src.Outer
		return src, Rewrote("push filter to outer query in subquery container")
	case *Filter:
		if len(in.Predicates) == 0 {
			return in.Source, Rewrote("filter with no predicates removed")
		}

		other, isFilter := in.Source.(*Filter)
		if !isFilter {
			debugNoRewrite("filter push blocked: source is not a filter for merging")
			return in, NoRewrite
		}
		in.Source = other.Source
		in.Predicates = append(in.Predicates, other.Predicates...)
		return in, Rewrote("two filters merged into one")
	}

	debugNoRewrite("filter push blocked: unsupported source operator type %T", in.Source)
	return in, NoRewrite
}

func pushFilterUnderProjection(ctx *plancontext.PlanningContext, filter *Filter, projection *Projection) (Operator, *ApplyResult) {
	for _, p := range filter.Predicates {
		cantPush := false
		_ = sqlparser.Walk(func(node sqlparser.SQLNode) (kontinue bool, err error) {
			if !mustFetchFromInput(ctx, node) {
				return true, nil
			}

			if projection.needsEvaluation(ctx, node.(sqlparser.Expr)) {
				cantPush = true
				return false, io.EOF
			}

			return true, nil
		}, p)

		if cantPush {
			debugNoRewrite("filter push blocked: predicate needs evaluation in projection")
			return filter, NoRewrite
		}
	}
	return Swap(filter, projection, "push filter under projection")
}

func tryPushDistinct(in *Distinct) (Operator, *ApplyResult) {
	if in.Required && in.PushedPerformance {
		debugNoRewrite("distinct push blocked: distinct is required and performance optimization already applied")
		return in, NoRewrite
	}
	switch src := in.Source.(type) {
	case *Route:
		if isDistinct(src.Source) && src.IsSingleShard() {
			return src, Rewrote("distinct not needed")
		}
		if src.IsSingleShard() || !in.Required {
			return Swap(in, src, "push distinct under route")
		}

		if isDistinct(src.Source) {
			debugNoRewrite("distinct push blocked: source already has distinct")
			return in, NoRewrite
		}

		src.Source = newDistinct(src.Source, nil, false)
		in.PushedPerformance = true

		return in, Rewrote("added distinct under route - kept original")
	case *Distinct:
		src.Required = false
		src.PushedPerformance = false
		return src, Rewrote("remove double distinct")
	case *Union:
		for i := range src.Sources {
			src.Sources[i] = newDistinct(src.Sources[i], nil, false)
		}
		in.PushedPerformance = true

		return in, Rewrote("push down distinct under union")
	case JoinOp:
		src.SetLHS(newDistinct(src.GetLHS(), nil, false))
		src.SetRHS(newDistinct(src.GetRHS(), nil, false))
		in.PushedPerformance = true

		if in.Required {
			return in, Rewrote("push distinct under join - kept original")
		}

		return in.Source, Rewrote("push distinct under join")
	case *Ordering:
		in.Source = src.Source
		return in, Rewrote("remove ordering under distinct")
	case *Window:
		if isDistinct(src.Source) {
			debugNoRewrite("distinct push blocked: window source already has distinct")
			return in, NoRewrite
		}
		src.Source = newDistinct(src.Source, nil, false)
		if in.Required {
			in.PushedPerformance = true
			return in, Rewrote("push distinct under window - kept original")
		}
		return src, Rewrote("push distinct under window")
	}

	debugNoRewrite("distinct push blocked: unsupported source operator type %T", in.Source)
	return in, NoRewrite
}

func isDistinct(op Operator) bool {
	switch op := op.(type) {
	case *Distinct:
		return true
	case *Union:
		return op.distinct
	case *Horizon:
		return isDistinctAST(op.Query)
	case *Limit:
		return isDistinct(op.Source)
	default:
		return false
	}
}

func isDistinctAST(s sqlparser.Statement) bool {
	if d, ok := s.(sqlparser.Distinctable); ok {
		return d.IsDistinct()
	}
	return false
}

func tryPushUnion(ctx *plancontext.PlanningContext, op *Union) (Operator, *ApplyResult) {
	if res := compactUnion(op); res != NoRewrite {
		return op, res
	}

	var sources []Operator
	var selects [][]sqlparser.SelectExpr

	if op.distinct {
		sources, selects = mergeUnionInputInAnyOrder(ctx, op)
	} else {
		sources, selects = mergeUnionInputsInOrder(ctx, op)
	}

	if len(sources) == 1 {
		result := sources[0].(*Route)
		if result.IsSingleShard() || !op.distinct {
			return result, Rewrote("push union under route")
		}

		return newDistinct(result, nil, true), Rewrote("push union under route")
	}

	if len(sources) == len(op.Sources) {
		debugNoRewrite("union push blocked: no sources could be merged")
		return op, NoRewrite
	}
	return newUnion(sources, selects, op.unionColumns, op.distinct), Rewrote("merge union inputs")
}

// addTruncationOrProjectionToReturnOutput uses the original Horizon to make sure that the output columns line up with what the user asked for
func addTruncationOrProjectionToReturnOutput(ctx *plancontext.PlanningContext, selExprs []sqlparser.SelectExpr, output Operator) Operator {
	if len(selExprs) == 0 {
		return output
	}

	cols := output.GetSelectExprs(ctx)
	sizeCorrect := len(selExprs) == len(cols) || tryTruncateColumnsAt(output, len(selExprs))
	if sizeCorrect && colNamesAlign(selExprs, cols) {
		return output
	}

	return createSimpleProjection(ctx, selExprs, output)
}

func colNamesAlign(expected, actual []sqlparser.SelectExpr) bool {
	if len(expected) > len(actual) {
		// if we expect more columns than we have, we can't align
		return false
	}

	for i, seE := range expected {
		switch se := seE.(type) {
		case *sqlparser.AliasedExpr:
			if !areColumnNamesAligned(se, actual[i]) {
				return false
			}
		case *sqlparser.StarExpr:
			actualStar, isStar := actual[i].(*sqlparser.StarExpr)
			if !isStar {
				panic(vterrors.VT13001(fmt.Sprintf("star expression is expected here, found: %T", actual[i])))
			}
			if !sqlparser.Equals.RefOfStarExpr(se, actualStar) {
				return false
			}
		}
	}
	return true
}

func areColumnNamesAligned(expectation *sqlparser.AliasedExpr, actual sqlparser.SelectExpr) bool {
	_, isCol := expectation.Expr.(*sqlparser.ColName)
	if expectation.As.IsEmpty() && !isCol {
		// is the user didn't specify a name, we don't care
		return true
	}
	actualAE, isAe := actual.(*sqlparser.AliasedExpr)
	if !isAe {
		panic(vterrors.VT13001("used star expression when user did not"))
	}
	return expectation.ColumnName() == actualAE.ColumnName()
}

func stopAtRoute(operator Operator) VisitRule {
	_, isRoute := operator.(*Route)
	return VisitRule(!isRoute)
}

func aeWrap(e sqlparser.Expr) *sqlparser.AliasedExpr {
	return &sqlparser.AliasedExpr{Expr: e}
}
