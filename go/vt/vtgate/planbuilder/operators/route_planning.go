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
	"bytes"
	"fmt"
	"io"
	"slices"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

type (
	tableSetPair struct {
		left, right semantics.TableSet
	}

	opCacheMap map[tableSetPair]Operator
)

func pushDerived(ctx *plancontext.PlanningContext, op *Horizon) (Operator, *ApplyResult) {
	innerRoute, ok := op.Source.(*Route)
	if !ok {
		return op, NoRewrite
	}

	if !innerRoute.Routing.OpCode().IsSingleShard() && !op.IsMergeable(ctx) {
		// no need to check anything if we are sure that we will only hit a single shard
		return op, NoRewrite
	}

	return Swap(op, op.Source, "push derived under route")
}

func optimizeJoin(ctx *plancontext.PlanningContext, op *Join) (Operator, *ApplyResult) {
	if newOp := op.tryCompact(ctx); newOp != nil {
		return newOp, Rewrote("merged query graphs")
	}
	return mergeOrJoin(ctx, op.LHS, op.RHS, sqlparser.SplitAndExpression(nil, op.Predicate), op.JoinType)
}

func optimizeQueryGraph(ctx *plancontext.PlanningContext, op *QueryGraph) (result Operator, changed *ApplyResult) {
	switch ctx.PlannerVersion {
	case querypb.ExecuteOptions_Gen4Left2Right:
		result = leftToRightSolve(ctx, op)
	default:
		result = greedySolve(ctx, op)
	}

	unresolved := op.UnsolvedPredicates(ctx.SemTable)
	if len(unresolved) > 0 {
		// if we have any predicates that none of the joins or tables took care of,
		// we add a single filter on top, so we don't lose it. This is used for sub-query planning
		result = newFilter(result, ctx.SemTable.AndExpressions(unresolved...))
	}

	changed = Rewrote("solved query graph")
	return
}

func buildVindexTableForDML(
	ctx *plancontext.PlanningContext,
	tableInfo semantics.TableInfo,
	table *QueryTable,
	ins *sqlparser.Insert,
	dmlType string,
) (*vindexes.BaseTable, Routing) {
	vindexTable := tableInfo.GetVindexTable()
	if tableInfo.GetVindexTable().Type == vindexes.TypeReference && vindexTable.Source != nil {
		sourceTable, _, _, _, _, err := ctx.VSchema.FindTableOrVindex(vindexTable.Source.TableName)
		if err != nil {
			panic(err)
		}
		vindexTable = sourceTable
		refTbl := sqlparser.NewAliasedTableExpr(vindexTable.GetTableName(), "")
		ins.Table.Expr = refTbl.Expr
		// We don't need to process the alias because you cannot define aliases for inserts.
	}

	if !vindexTable.Keyspace.Sharded {
		return vindexTable, &AnyShardRouting{keyspace: vindexTable.Keyspace}
	}

	tblName, ok := table.Alias.Expr.(sqlparser.TableName)
	if !ok {
		panic(vterrors.VT12001("multi shard UPDATE with LIMIT"))
	}

	_, _, _, typ, dest, err := ctx.VSchema.FindTableOrVindex(tblName)
	if err != nil {
		panic(err)
	}
	if dest == nil {
		routing := &ShardedRouting{
			keyspace:    vindexTable.Keyspace,
			RouteOpCode: engine.Scatter,
		}
		return vindexTable, routing
	}

	if typ != topodatapb.TabletType_PRIMARY {
		panic(vterrors.VT09002(dmlType))
	}

	// we are dealing with an explicitly targeted DML
	routing := &TargetedRouting{
		keyspace:          vindexTable.Keyspace,
		TargetDestination: dest,
	}
	return vindexTable, routing
}

/*
		The greedy planner will plan a query by finding first finding the best route plan for every table.
	    Then, iteratively, it finds the cheapest join that can be produced between the remaining plans,
		and removes the two inputs to this cheapest plan and instead adds the join.
		As an optimization, it first only considers joining tables that have predicates defined between them
*/
func greedySolve(ctx *plancontext.PlanningContext, qg *QueryGraph) Operator {
	routeOps := seedOperatorList(ctx, qg)
	planCache := opCacheMap{}

	return mergeRoutes(ctx, qg, routeOps, planCache, false)
}

func leftToRightSolve(ctx *plancontext.PlanningContext, qg *QueryGraph) Operator {
	plans := seedOperatorList(ctx, qg)

	var acc Operator
	for _, plan := range plans {
		if acc == nil {
			acc = plan
			continue
		}
		joinPredicates := qg.GetPredicates(TableID(acc), TableID(plan))
		acc, _ = mergeOrJoin(ctx, acc, plan, joinPredicates, sqlparser.NormalJoinType)
	}

	return acc
}

// seedOperatorList returns a route for each table in the qg
func seedOperatorList(ctx *plancontext.PlanningContext, qg *QueryGraph) []Operator {
	plans := make([]Operator, len(qg.Tables))

	// we start by seeding the table with the single routes
	for i, table := range qg.Tables {
		plan := createRoute(ctx, table)
		if qg.NoDeps != nil {
			plan = plan.AddPredicate(ctx, qg.NoDeps)
		}
		plans[i] = plan
	}
	return plans
}

func createInfSchemaRoute(ctx *plancontext.PlanningContext, table *QueryTable) Operator {
	ks, err := ctx.VSchema.AnyKeyspace()
	if err != nil {
		panic(err)
	}
	var src Operator = &Table{
		QTable: table,
		VTable: &vindexes.BaseTable{
			Name:     table.Table.Name,
			Keyspace: ks,
		},
	}
	var routing Routing = &InfoSchemaRouting{}
	for _, pred := range table.Predicates {
		routing = UpdateRoutingLogic(ctx, pred, routing)
	}
	return &Route{
		unaryOperator: newUnaryOp(src),
		Routing:       routing,
	}
}

func mergeRoutes(ctx *plancontext.PlanningContext, qg *QueryGraph, physicalOps []Operator, planCache opCacheMap, crossJoinsOK bool) Operator {
	if len(physicalOps) == 0 {
		return nil
	}
	for len(physicalOps) > 1 {
		bestTree, lIdx, rIdx := findBestJoin(ctx, qg, physicalOps, planCache, crossJoinsOK)
		// if we found a plan, we'll replace the two plans that were joined with the join plan created
		if bestTree != nil {
			// we remove one plan, and replace the other
			if rIdx > lIdx {
				physicalOps = removeAt(physicalOps, rIdx)
				physicalOps = removeAt(physicalOps, lIdx)
			} else {
				physicalOps = removeAt(physicalOps, lIdx)
				physicalOps = removeAt(physicalOps, rIdx)
			}
			physicalOps = append(physicalOps, bestTree)
		} else {
			if crossJoinsOK {
				panic(vterrors.VT13001("should not happen: we should be able to merge cross joins"))
			}
			// we will only fail to find a join plan when there are only cross joins left
			// when that happens, we switch over to allow cross joins as well.
			// this way we prioritize joining physicalOps with predicates first
			crossJoinsOK = true
		}
	}
	return physicalOps[0]
}

func removeAt(plans []Operator, idx int) []Operator {
	return append(plans[:idx], plans[idx+1:]...)
}

func findBestJoin(
	ctx *plancontext.PlanningContext,
	qg *QueryGraph,
	plans []Operator,
	planCache opCacheMap,
	crossJoinsOK bool,
) (bestPlan Operator, lIdx int, rIdx int) {
	for i, lhs := range plans {
		for j, rhs := range plans {
			if i == j {
				continue
			}
			joinPredicates := qg.GetPredicates(TableID(lhs), TableID(rhs))
			if len(joinPredicates) == 0 && !crossJoinsOK {
				// if there are no predicates joining the two tables,
				// creating a join between them would produce a
				// cartesian product, which is almost always a bad idea
				continue
			}
			plan := getJoinFor(ctx, planCache, lhs, rhs, joinPredicates)
			if _, ok := plan.(*Route); ok {
				// we were able to merge the two inputs - we're done for now
				return plan, i, j
			}
			if bestPlan == nil || CostOf(plan) < CostOf(bestPlan) {
				bestPlan = plan
				// remember which plans we based on, so we can remove them later
				lIdx = i
				rIdx = j
			}
		}
	}
	return bestPlan, lIdx, rIdx
}

func getJoinFor(ctx *plancontext.PlanningContext, cm opCacheMap, lhs, rhs Operator, joinPredicates []sqlparser.Expr) Operator {
	solves := tableSetPair{left: TableID(lhs), right: TableID(rhs)}
	cachedPlan := cm[solves]
	if cachedPlan != nil {
		return cachedPlan
	}

	join, _ := mergeOrJoin(ctx, lhs, rhs, joinPredicates, sqlparser.NormalJoinType)
	cm[solves] = join
	return join
}

// requiresSwitchingSides will return true if any of the operators with the root from the given operator tree
// is of the type that should not be on the RHS of a join
func requiresSwitchingSides(ctx *plancontext.PlanningContext, op Operator) (required bool) {
	_ = Visit(op, func(current Operator) error {
		horizon, isHorizon := current.(*Horizon)

		if isHorizon && !horizon.IsMergeable(ctx) {
			required = true
			return io.EOF
		}

		return nil
	})
	return
}

func mergeOrJoin(ctx *plancontext.PlanningContext, lhs, rhs Operator, joinPredicates []sqlparser.Expr, joinType sqlparser.JoinType) (Operator, *ApplyResult) {
	jm := newJoinMerge(joinPredicates, joinType)
	newPlan := jm.mergeJoinInputs(ctx, lhs, rhs)
	if newPlan != nil {
		return newPlan, Rewrote("merge routes into single operator")
	}

	// A failed merge does not itself select a reference alternate. Before
	// granting a keyspace exception for this read, use the real local copy.
	if localLHS, handled := referenceLeftJoinInput(ctx, lhs, rhs, joinType); handled {
		lhs = localLHS
	} else {
		checkCrossKeyspaceOp(ctx, lhs, rhs, "JOIN")
	}

	if len(joinPredicates) > 0 && requiresSwitchingSides(ctx, rhs) {
		if !joinType.IsCommutative() || requiresSwitchingSides(ctx, lhs) {
			// we can't switch sides, so let's see if we can use a HashJoin to solve it
			join := NewHashJoin(lhs, rhs, !joinType.IsInner())
			for _, pred := range joinPredicates {
				join.AddJoinPredicate(ctx, pred, true)
			}
			ctx.SemTable.QuerySignature.HashJoin = true
			return join, Rewrote("use a hash join because we have LIMIT on the LHS")
		}

		join := NewApplyJoin(ctx, Clone(rhs), Clone(lhs), nil, joinType, false)
		for _, pred := range joinPredicates {
			join.AddJoinPredicate(ctx, pred, true)
		}
		return join, Rewrote("logical join to applyJoin, switching side because LIMIT")
	}

	join := NewApplyJoin(ctx, Clone(lhs), Clone(rhs), nil, joinType, false)
	for _, pred := range joinPredicates {
		join.AddJoinPredicate(ctx, pred, true)
	}

	return join, Rewrote("logical join to applyJoin ")
}

// referenceLeftJoinInput chooses a complete local copy when a left join
// stays at VTGate. Alternates that represent only a pre-merge input must have
// been dropped by the merge that changed that input.
func referenceLeftJoinInput(ctx *plancontext.PlanningContext, lhs, rhs Operator, joinType sqlparser.JoinType) (Operator, bool) {
	l, lok := lhs.(*Route)
	r, rok := rhs.(*Route)
	if !lok || !rok || joinType != sqlparser.LeftJoinType ||
		isJoinDMLTarget(ctx, l) || isJoinDMLTarget(ctx, r) {
		return lhs, false
	}
	routing, ok := l.Routing.(*AnyShardRouting)
	if !ok || (routing.OpCode() != engine.Reference && len(routing.Alternates) == 0) {
		return lhs, false
	}
	left, right := crossKeyspaceAccountable(l), crossKeyspaceAccountable(r)
	if left == nil || right == nil || left == right {
		return lhs, false
	}
	if alternate := routing.AlternateInKeyspace(right); alternate != nil &&
		crossKeyspaceAccountable(alternate) == right && sameReferenceInput(l, alternate) {
		replacement := *l
		replacement.Source = Clone(alternate.Source)
		replacement.Routing = alternate.Routing.Clone()
		replacement.MergedWith = slices.Clone(alternate.MergedWith)
		return &replacement, true
	}
	// Check actual keyspaces; an alternate that won't be used is not a reason
	// to bypass the configured cross-keyspace read restriction.
	enforceCrossKeyspacePair(ctx, left, right, "JOIN")
	return lhs, true
}

// sameReferenceInput verifies that an alternate covers the whole route,
// not a reference input from before an operator was attached to it.
func sameReferenceInput(original, alternate *Route) bool {
	return len(original.Conditions) == 0 && len(alternate.Conditions) == 0 &&
		TableID(original) == TableID(alternate) &&
		sameReferenceSource(original.Source, alternate.Source)
}

// sameReferenceSource only accepts tables and structurally identical joins
// of such tables. Derived tables, filters, grouping and limits are not
// represented by the bare alternates and remain ineligible.
func sameReferenceSource(original, alternate Operator) bool {
	switch a := original.(type) {
	case *Table:
		b, ok := alternate.(*Table)
		return ok && sameReferenceTable(a, b)
	case *ApplyJoin:
		b, ok := alternate.(*ApplyJoin)
		if !ok || a.JoinType != b.JoinType || a.JoinPredicates == nil || b.JoinPredicates == nil ||
			a.JoinColumns == nil || b.JoinColumns == nil ||
			len(a.JoinColumns.columns)+len(b.JoinColumns.columns)+len(a.ExtraLHSVars)+len(b.ExtraLHSVars) != 0 ||
			len(a.Columns)+len(b.Columns)+len(a.Vars)+len(b.Vars) != 0 {
			return false
		}
		return slices.EqualFunc(a.JoinPredicates.columns, b.JoinPredicates.columns, func(x, y applyJoinColumn) bool {
			return x.JoinPredicateID == nil && y.JoinPredicateID == nil && sqlparser.Equals.Expr(x.Original, y.Original)
		}) && sameReferenceSource(a.LHS, b.LHS) && sameReferenceSource(a.RHS, b.RHS)
	default:
		return false
	}
}

func sameReferenceTable(a, b *Table) bool {
	if a.QTable == nil || b.QTable == nil || a.QTable.Alias == nil || b.QTable.Alias == nil ||
		a.QTable.IsInfSchema != b.QTable.IsInfSchema ||
		a.QTable.ID != b.QTable.ID ||
		!sqlparser.Equals.SliceOfExpr(a.QTable.Predicates, b.QTable.Predicates) ||
		!sqlparser.Equals.SliceOfRefOfColName(a.Columns, b.Columns) {
		return false
	}
	name := func(q *QueryTable) string {
		if !q.Alias.As.IsEmpty() {
			return q.Alias.As.String()
		}
		return q.Table.Name.String()
	}
	if name(a.QTable) != name(b.QTable) {
		return false
	}
	// A physical table name may differ. Compare all other AST metadata.
	n := sqlparser.CloneRefOfAliasedTableExpr(a.QTable.Alias)
	n.Expr, n.As = b.QTable.Alias.Expr, b.QTable.Alias.As
	return sqlparser.Equals.RefOfAliasedTableExpr(n, b.QTable.Alias)
}

// checkCrossKeyspaceOp checks if the given operators would create a cross-keyspace operation
// and if cross-keyspace joins are denied for any involved keyspace. Fast path for direct
// Route/Route comparisons (no allocations unless an inferred none routing
// needs its real tables checked), falls back to collecting all keyspaces from
// both operator trees to handle composite operators spanning multiple keyspaces.
//
// Panics via checkCrossKeyspacePair if the operation is denied — this follows the
// planner convention of using panics for control flow on planning errors.
func checkCrossKeyspaceOp(ctx *plancontext.PlanningContext, lhs, rhs Operator, opType string) {
	// Fast path: both sides are direct *Route — two type assertions + pointer comparison, no allocations.
	if lRoute, ok := lhs.(*Route); ok {
		if rRoute, ok := rhs.(*Route); ok {
			lhsKs := crossKeyspaceAccountable(lRoute)
			rhsKs := crossKeyspaceAccountable(rRoute)
			if lhsKs == nil || rhsKs == nil || lhsKs == rhsKs {
				return
			}
			checkCrossKeyspacePair(ctx, lhs, rhs, lhsKs, rhsKs, opType)
			return
		}
	}

	lhsKeyspaces := operatorKeyspaces(lhs)
	rhsKeyspaces := operatorKeyspaces(rhs)
	if len(lhsKeyspaces) == 0 || len(rhsKeyspaces) == 0 {
		return
	}

	checked := make(map[[2]string]struct{})
	for _, lhsKs := range lhsKeyspaces {
		for _, rhsKs := range rhsKeyspaces {
			if lhsKs == rhsKs {
				continue
			}
			pair := [2]string{lhsKs.Name, rhsKs.Name}
			if _, ok := checked[pair]; ok {
				continue
			}
			checked[pair] = struct{}{}
			checkCrossKeyspacePair(ctx, lhs, rhs, lhsKs, rhsKs, opType)
		}
	}
}

// checkCrossKeyspacePair checks a single cross-keyspace pair and panics if denied,
// unless an alternate route or the ALLOW_CROSS_KEYSPACE_READS directive allows it.
func checkCrossKeyspacePair(ctx *plancontext.PlanningContext, lhs, rhs Operator, lhsKs, rhsKs *vindexes.Keyspace, opType string) {
	if hasAlternateInKeyspace(ctx, lhs, rhsKs) || hasAlternateInKeyspace(ctx, rhs, lhsKs) {
		return
	}

	enforceCrossKeyspacePair(ctx, lhsKs, rhsKs, opType)
}

func enforceCrossKeyspacePair(ctx *plancontext.PlanningContext, lhsKs, rhsKs *vindexes.Keyspace, opType string) {
	if sqlparser.AllowCrossKeyspaceReadsDirective(ctx.Statement) {
		return
	}

	for _, ks := range []*vindexes.Keyspace{lhsKs, rhsKs} {
		allowed, err := ctx.VSchema.AllowCrossKeyspaceReads(ks.Name)
		if err != nil {
			panic(err)
		}
		if !allowed {
			panic(vterrors.VT12001(
				fmt.Sprintf("cross-keyspace %s between keyspaces %q and %q (use /*vt+ ALLOW_CROSS_KEYSPACE_READS */ to override)", opType, lhsKs.Name, rhsKs.Name),
			))
		}
	}
}

// hasAlternateInKeyspace checks if op is a direct *Route whose tables also live
// in the given keyspace: through an AnyShardRouting alternate, or — for a route
// degraded to NoneRouting, where the alternates were discarded — by checking
// every real table's reference-copy placements in the vschema. Only checks
// direct routes because mergeJoinInputs (via operatorsToRoutes) only uses
// alternates for direct *Route operators — wrapped routes won't be merged.
func hasAlternateInKeyspace(ctx *plancontext.PlanningContext, op Operator, ks *vindexes.Keyspace) bool {
	route, ok := op.(*Route)
	if !ok {
		return false
	}
	if !ctx.SemTable.DMLTargets.IsEmpty() && TableID(route).IsOverlapping(ctx.SemTable.DMLTargets) {
		return false
	}
	switch routing := route.Routing.(type) {
	case *AnyShardRouting:
		return routing.AlternateInKeyspace(ks) != nil
	case *NoneRouting:
		return allRealTablesHaveCopyIn(ctx, route.Source, ks)
	}
	return false
}

// allRealTablesHaveCopyIn reports whether the operator tree has at least one
// real table and every one of them also lives in ks: as the table's own
// keyspace, through a reference copy recorded in ReferencedBy, or as the
// source of a reference table. This only makes a cross-keyspace exemption
// safe; it does not make the query text runnable in ks, since physical table
// names can differ between keyspaces.
func allRealTablesHaveCopyIn(ctx *plancontext.PlanningContext, op Operator, ks *vindexes.Keyspace) bool {
	if op == nil {
		return false
	}
	found := false
	covered := true
	_ = Visit(op, func(this Operator) error {
		tbl, isTable := this.(*Table)
		if !isTable || tbl.VTable == nil {
			return nil
		}
		if tbl.QTable != nil && tbl.QTable.IsInfSchema {
			// information_schema is present on every shard
			return nil
		}
		found = true
		if tableHasCopyIn(ctx, tbl.VTable, ks) {
			return nil
		}
		covered = false
		return io.EOF
	})
	return found && covered
}

func tableHasCopyIn(ctx *plancontext.PlanningContext, vt *vindexes.BaseTable, ks *vindexes.Keyspace) bool {
	if vt.Keyspace == ks {
		return true
	}
	if _, referenced := vt.ReferencedBy[ks.Name]; referenced {
		return true
	}
	if vt.Source == nil {
		return false
	}
	if qualifier := vt.Source.Qualifier.String(); qualifier != "" {
		return qualifier == ks.Name
	}
	// an unqualified source declaration resolves through the vschema
	src, _, _, _, _, err := ctx.VSchema.FindTableOrVindex(vt.Source.TableName)
	return err == nil && src != nil && src.Keyspace == ks
}

// crossKeyspaceAccountable returns the keyspace the route genuinely reads
// from. A none routing with an inferred keyspace (information_schema, dual)
// reads from no keyspace — unless a merge absorbed real tables under it, in
// which case the placeholder keyspace is where those tables live.
func crossKeyspaceAccountable(route *Route) *vindexes.Keyspace {
	nr, ok := route.Routing.(*NoneRouting)
	if !ok || !nr.inferredKeyspace {
		return route.Routing.Keyspace()
	}
	if len(realTableKeyspaces(route.Source)) == 0 {
		return nil
	}
	return nr.keyspace
}

// operatorKeyspaces collects all unique keyspaces from an operator tree by recursively
// walking routes and their inputs. Returns nil for nil operators or those with no keyspaces.
// Uses slice-based dedup with pointer equality (Vitess shares keyspace objects by pointer within
// a planning context) instead of a map since the number of distinct keyspaces is very small.
func operatorKeyspaces(op Operator) []*vindexes.Keyspace {
	var result []*vindexes.Keyspace
	collectOperatorKeyspaces(op, &result)
	return result
}

func collectOperatorKeyspaces(op Operator, result *[]*vindexes.Keyspace) {
	if op == nil {
		return
	}
	if route, ok := op.(*Route); ok {
		addOperatorKeyspace(result, crossKeyspaceAccountable(route))
		return
	}
	for _, input := range op.Inputs() {
		collectOperatorKeyspaces(input, result)
	}
}

func addOperatorKeyspace(result *[]*vindexes.Keyspace, ks *vindexes.Keyspace) {
	if ks == nil {
		return
	}
	if slices.Contains(*result, ks) {
		return
	}
	*result = append(*result, ks)
}

// realTableKeyspaces collects the distinct keyspaces of the real tables under
// op. Virtual tables (dual, recursive CTE references) have no vschema table
// behind them, and information_schema tables only get a synthetic VTable in an
// arbitrary keyspace (createInfSchemaRoute), so neither contributes anything.
// Unlike operatorKeyspaces, this reflects where the referenced tables actually
// live rather than where a routing points.
func realTableKeyspaces(op Operator) []*vindexes.Keyspace {
	if op == nil {
		return nil
	}
	var result []*vindexes.Keyspace
	_ = Visit(op, func(this Operator) error {
		tbl, ok := this.(*Table)
		if !ok || tbl.VTable == nil {
			return nil
		}
		if tbl.QTable != nil && tbl.QTable.IsInfSchema {
			return nil
		}
		addOperatorKeyspace(&result, tbl.VTable.Keyspace)
		return nil
	})
	return result
}

// hasInfoSchemaTables reports whether any table under op reads from
// information_schema.
func hasInfoSchemaTables(op Operator) bool {
	var found bool
	_ = Visit(op, func(this Operator) error {
		if tbl, ok := this.(*Table); ok && tbl.QTable != nil && tbl.QTable.IsInfSchema {
			found = true
			return io.EOF
		}
		return nil
	})
	return found
}

func operatorsToRoutes(a, b Operator) (*Route, *Route) {
	aRoute, ok := a.(*Route)
	if !ok || aRoute.PreserveReferenceRows {
		return nil, nil
	}
	bRoute, ok := b.(*Route)
	// The fallback is only valid for the original merged query.
	// A further merge could narrow it or require rows from other shards.
	if !ok || bRoute.PreserveReferenceRows {
		return nil, nil
	}
	return aRoute, bRoute
}

func canMergeOnFilter(ctx *plancontext.PlanningContext, a, b *Route, predicate sqlparser.Expr) bool {
	comparison, ok := predicate.(*sqlparser.ComparisonExpr)
	if !ok {
		return false
	}
	if comparison.Operator != sqlparser.EqualOp {
		return false
	}
	left := getColName(comparison.Left)
	right := getColName(comparison.Right)

	lVindex := findColumnVindex(ctx, a, left)
	if lVindex == nil {
		left, right = right, left
		lVindex = findColumnVindex(ctx, a, left)
	}
	if lVindex == nil || !lVindex.IsUnique() {
		return false
	}
	rVindex := findColumnVindex(ctx, b, right)
	if rVindex == nil {
		return false
	}
	return rVindex == lVindex
}

func findColumnVindex(ctx *plancontext.PlanningContext, a Operator, exp sqlparser.Expr) vindexes.SingleColumn {
	_, isCol := exp.(*sqlparser.ColName)
	if !isCol {
		return nil
	}

	exp = unwrapDerivedTables(ctx, exp)
	if exp == nil {
		return nil
	}

	var singCol vindexes.SingleColumn

	// for each equality expression that exp has with other column name, we check if it
	// can be solved by any table in our routeTree. If an equality expression can be solved,
	// we check if the equality expression and our table share the same vindex, if they do:
	// the method will return the associated vindexes.SingleColumn.
	_ = ctx.SemTable.ForeachExprEquality(exp, func(expr sqlparser.Expr) error {
		col, isCol := expr.(*sqlparser.ColName)
		if !isCol {
			return nil
		}
		deps := ctx.SemTable.RecursiveDeps(expr)
		_ = Visit(a, func(rel Operator) error {
			to, isTableOp := rel.(tableIDIntroducer)
			if !isTableOp {
				return nil
			}
			id := to.introducesTableID()
			if deps.IsSolvedBy(id) {
				tableInfo, err := ctx.SemTable.TableInfoFor(id)
				if err != nil {
					// an error here is OK, we just can't ask this operator about its column vindexes
					return nil
				}
				vtable := tableInfo.GetVindexTable()
				if vtable != nil {
					for _, vindex := range vtable.ColumnVindexes {
						sC, isSingle := vindex.Vindex.(vindexes.SingleColumn)
						if isSingle && vindex.Columns[0].Equal(col.Name) {
							singCol = sC
							return io.EOF
						}
					}
				}
			}
			return nil
		})
		if singCol != nil {
			return io.EOF
		}
		return nil
	})

	return singCol
}

// unwrapDerivedTables we want to find the bottom layer of derived tables
func unwrapDerivedTables(ctx *plancontext.PlanningContext, exp sqlparser.Expr) sqlparser.Expr {
	for {
		// if we are dealing with derived tables in derived tables
		tbl, err := ctx.SemTable.TableInfoForExpr(exp)
		if err != nil {
			return nil
		}
		_, ok := tbl.(*semantics.DerivedTable)
		if !ok {
			break
		}

		exp = semantics.RewriteDerivedTableExpression(exp, tbl)
		if col := getColName(exp); col != nil {
			exp = col
		} else {
			return nil
		}
	}
	return exp
}

func getColName(exp sqlparser.Expr) *sqlparser.ColName {
	switch exp := exp.(type) {
	case *sqlparser.ColName:
		return exp
	case *sqlparser.Max, *sqlparser.Min:
		aggr := exp.(sqlparser.AggrFunc).GetArg()
		return getColName(aggr)
	}
	// for any other expression than a column, or the extremum of a column, we return nil
	return nil
}

func canMergeOnFilters(ctx *plancontext.PlanningContext, a, b *Route, joinPredicates []sqlparser.Expr) bool {
	for _, predicate := range joinPredicates {
		for _, expr := range sqlparser.SplitAndExpression(nil, predicate) {
			if canMergeOnFilter(ctx, a, b, expr) {
				return true
			}
		}
	}
	return false
}

func gen4ValuesEqual(ctx *plancontext.PlanningContext, a, b []sqlparser.Expr) (bool, []engine.Condition) {
	if len(a) != len(b) {
		return false, nil
	}

	// TODO: check SemTable's columnEqualities for better plan
	var conditions []engine.Condition
	for i, aExpr := range a {
		bExpr := b[i]
		equal, c := gen4ValEqual(ctx, aExpr, bExpr)
		if !equal {
			return false, nil
		}
		if c != nil {
			conditions = append(conditions, c...)
		}
	}
	return true, conditions
}

func gen4ValEqual(ctx *plancontext.PlanningContext, a, b sqlparser.Expr) (bool, []engine.Condition) {
	switch a := a.(type) {
	case sqlparser.ValTuple:
		if b, ok := b.(sqlparser.ValTuple); ok {
			return gen4ValuesEqual(ctx, a, b)
		}

		return false, nil

	case sqlparser.ListArg:
		if b, ok := b.(sqlparser.ListArg); ok {
			return a == b, nil
		}

	case *sqlparser.ColName:
		if b, ok := b.(*sqlparser.ColName); ok {
			if !a.Name.Equal(b.Name) {
				return false, nil
			}

			return ctx.SemTable.DirectDeps(a) == ctx.SemTable.DirectDeps(b), nil
		}
	case *sqlparser.Argument:
		b, ok := b.(*sqlparser.Argument)
		if !ok {
			return false, nil
		}
		if a.Name == b.Name {
			return true, nil
		}

		bindVars := ctx.VSchema.GetBindVars()
		if bindVars == nil {
			return false, nil
		}

		aVal, ok := bindVars[a.Name]
		if !ok {
			return false, nil
		}
		bVal, ok := bindVars[b.Name]
		if !ok {
			return false, nil
		}

		return aVal.Type == bVal.Type && bytes.Equal(aVal.Value, bVal.Value),
			[]engine.Condition{{A: a.Name, B: b.Name}}

	case *sqlparser.Literal:
		b, ok := b.(*sqlparser.Literal)
		if !ok {
			return false, nil
		}
		switch a.Type {
		case sqlparser.StrVal:
			switch b.Type {
			case sqlparser.StrVal:
				return a.Val == b.Val, nil
			case sqlparser.HexVal:
				return hexEqual(b, a), nil
			}
		case sqlparser.HexVal:
			return hexEqual(a, b), nil
		case sqlparser.IntVal:
			if b.Type == sqlparser.IntVal {
				return a.Val == b.Val, nil
			}
		}
	}
	return false, nil
}

func hexEqual(a, b *sqlparser.Literal) bool {
	v, err := a.HexDecode()
	if err != nil {
		return false
	}
	switch b.Type {
	case sqlparser.StrVal:
		return bytes.Equal(v, b.Bytes())
	case sqlparser.HexVal:
		v2, err := b.HexDecode()
		if err != nil {
			return false
		}
		return bytes.Equal(v, v2)
	}
	return false
}
