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

package planbuilder

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"vitess.io/vitess/go/slice"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/sysvars"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/engine/opcode"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/operators"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

func transformToPrimitive(ctx *plancontext.PlanningContext, op operators.Operator) (engine.Primitive, error) {
	prim, err := recursiveTransform(ctx, op)
	if err != nil {
		return nil, err
	}
	if len(ctx.Conditions) > 0 {
		prim = &engine.PlanSwitcher{
			Conditions: ctx.Conditions,
			Optimized:  prim,
		}
	}
	return prim, nil
}

func recursiveTransform(ctx *plancontext.PlanningContext, op operators.Operator) (engine.Primitive, error) {
	switch op := op.(type) {
	case *operators.Route:
		return transformRoutePlan(ctx, op)
	case *operators.ApplyJoin:
		return transformApplyJoinPlan(ctx, op)
	case *operators.Union:
		return transformUnionPlan(ctx, op)
	case *operators.Vindex:
		return transformVindexPlan(ctx, op)
	case *operators.SubQuery:
		return transformSubQuery(ctx, op)
	case *operators.Filter:
		return transformFilter(ctx, op)
	case *operators.Horizon:
		panic("should have been solved in the operator")
	case *operators.Projection:
		return transformProjection(ctx, op)
	case *operators.Limit:
		return transformLimit(ctx, op)
	case *operators.Ordering:
		return transformOrdering(ctx, op)
	case *operators.Aggregator:
		return transformAggregator(ctx, op)
	case *operators.Distinct:
		return transformDistinct(ctx, op)
	case *operators.FkCascade:
		return transformFkCascade(ctx, op)
	case *operators.FkVerify:
		return transformFkVerify(ctx, op)
	case *operators.InsertSelection:
		return transformInsertionSelection(ctx, op)
	case *operators.Upsert:
		return transformUpsert(ctx, op)
	case *operators.HashJoin:
		return transformHashJoin(ctx, op)
	case *operators.Sequential:
		return transformSequential(ctx, op)
	case *operators.DMLWithInput:
		return transformDMLWithInput(ctx, op)
	case *operators.RecurseCTE:
		return transformRecurseCTE(ctx, op)
	case *operators.Window:
		return transformWindow(ctx, op)
	case *operators.PercentBasedMirror:
		return transformPercentBasedMirror(ctx, op)
	}

	return nil, vterrors.VT13001(fmt.Sprintf("unknown type encountered: %T (transformToPrimitive)", op))
}

func transformPercentBasedMirror(ctx *plancontext.PlanningContext, op *operators.PercentBasedMirror) (engine.Primitive, error) {
	primitive, err := transformToPrimitive(ctx, op.Operator())
	if err != nil {
		return nil, err
	}

	target, err := transformToPrimitive(ctx.UseMirror(), op.Target())
	// Mirroring is best-effort. If we encounter an error while building the
	// mirror target primitive, proceed without mirroring.
	if err != nil {
		return primitive, nil
	}

	return engine.NewPercentBasedMirror(op.Percent, primitive, target), nil
}

func transformDMLWithInput(ctx *plancontext.PlanningContext, op *operators.DMLWithInput) (engine.Primitive, error) {
	input, err := transformToPrimitive(ctx, op.Source)
	if err != nil {
		return nil, err
	}

	var dmls []engine.Primitive
	for _, dml := range op.DML {
		del, err := transformToPrimitive(ctx, dml)
		if err != nil {
			return nil, err
		}
		dmls = append(dmls, del)
	}

	return &engine.DMLWithInput{
		DMLs:       dmls,
		Input:      input,
		OutputCols: op.Offsets,
		BVList:     op.BvList,
	}, nil
}

func transformUpsert(ctx *plancontext.PlanningContext, op *operators.Upsert) (engine.Primitive, error) {
	upsert := &engine.Upsert{}
	for _, source := range op.Sources {
		iLp, uLp, err := transformOneUpsert(ctx, source)
		if err != nil {
			return nil, err
		}
		upsert.AddUpsert(iLp, uLp)
	}
	return upsert, nil
}

func transformOneUpsert(ctx *plancontext.PlanningContext, source operators.UpsertSource) (iLp, uLp engine.Primitive, err error) {
	iLp, err = transformToPrimitive(ctx, source.Insert)
	if err != nil {
		return
	}
	ins, ok := iLp.(*engine.Insert)
	if ok {
		ins.PreventAutoCommit = true
	}
	uLp, err = transformToPrimitive(ctx, source.Update)
	return
}

func transformSequential(ctx *plancontext.PlanningContext, op *operators.Sequential) (engine.Primitive, error) {
	var prims []engine.Primitive
	for _, source := range op.Sources {
		prim, err := transformToPrimitive(ctx, source)
		if err != nil {
			return nil, err
		}
		ins, ok := prim.(*engine.Insert)
		if ok {
			ins.PreventAutoCommit = true
		}

		prims = append(prims, prim)
	}

	return engine.NewSequential(prims), nil
}

func transformInsertionSelection(ctx *plancontext.PlanningContext, op *operators.InsertSelection) (engine.Primitive, error) {
	rb, isRoute := op.Insert().(*operators.Route)
	if !isRoute {
		return nil, vterrors.VT13001(fmt.Sprintf("Incorrect type encountered: %T (transformInsertionSelection)", op.Insert))
	}

	stmt, dmlOp, err := operators.ToSQL(ctx, rb.Source)
	if err != nil {
		return nil, err
	}

	if stmtWithComments, ok := stmt.(sqlparser.Commented); ok && rb.Comments != nil {
		stmtWithComments.SetComments(rb.Comments.GetComments())
	}

	ins := dmlOp.(*operators.Insert)
	eins := &engine.InsertSelect{
		Keyspace:          rb.Routing.Keyspace(),
		TableName:         ins.VTable.Name.String(),
		Ignore:            ins.Ignore,
		ForceNonStreaming: op.ForceNonStreaming,
		Generate:          autoIncGenerate(ins.AutoIncrement),
		ColVindexes:       ins.ColVindexes,
		FetchLastInsertID: ctx.SemTable.ShouldFetchLastInsertID(),
		VindexValueOffset: ins.VindexValueOffset,
	}

	eins.Prefix, _, eins.Suffix = generateInsertShardedQuery(ins.AST)

	selectionPlan, err := transformToPrimitive(ctx, op.Select())
	if err != nil {
		return nil, err
	}

	eins.Input = selectionPlan
	return eins, nil
}

// transformFkCascade transforms a FkCascade operator into an engine primitive
func transformFkCascade(ctx *plancontext.PlanningContext, fkc *operators.FkCascade) (engine.Primitive, error) {
	// We convert the parent operator to a primitive
	parentLP, err := transformToPrimitive(ctx, fkc.Parent)
	if err != nil {
		return nil, nil
	}

	// Once we have the parent primitive, we can create the selection primitive and the primitives for the children operators.
	// For all of these, we don't need the semTable anymore. We set it to nil, to avoid using an incorrect one.
	ctx.SemTable = nil
	selLP, err := transformToPrimitive(ctx, fkc.Selection)
	if err != nil {
		return nil, err
	}

	// Go over the children and convert them to Primitives too.
	var children []*engine.FkChild
	for _, child := range fkc.Children {
		childLP, err := transformToPrimitive(ctx, child.Op)
		if err != nil {
			return nil, err
		}

		childEngine := childLP
		children = append(children, &engine.FkChild{
			BVName:         child.BVName,
			Cols:           child.Cols,
			NonLiteralInfo: child.NonLiteralInfo,
			Exec:           childEngine,
		})
	}

	return &engine.FkCascade{
		Selection: selLP,
		Children:  children,
		Parent:    parentLP,
	}, nil
}

func transformSubQuery(ctx *plancontext.PlanningContext, op *operators.SubQuery) (engine.Primitive, error) {
	outer, err := transformToPrimitive(ctx, op.Outer)
	if err != nil {
		return nil, err
	}

	inner, err := transformToPrimitive(ctx, op.Subquery)
	if err != nil {
		return nil, err
	}

	cols, err := op.GetJoinColumns(ctx, op.Outer)
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		// no correlation, so uncorrelated it is
		sq := &engine.UncorrelatedSubquery{
			Opcode:         op.FilterType,
			SubqueryResult: op.SubqueryValueName,
			HasValues:      op.HasValuesName,
			Subquery:       inner,
			Outer:          outer,
		}
		if rowColumns := op.RowColumns(); rowColumns > 1 {
			switch op.FilterType {
			case opcode.PulloutValue:
				sq.RowResults = ctx.RowSubqueryArgs[op.ArgName]
			case opcode.PulloutIn, opcode.PulloutNotIn:
				// Only a comparison guarded by HasValues is safe to bind as a list of rows: without the guard, an
				// empty result would be compared with the placeholder row. In select expressions and UPDATE ... SET
				// there is no guard, so leave those as they were, which MySQL rejects for a row.
				if op.HasValuesName != "" {
					sq.RowColumns = rowColumns
				}
			}
		}
		return sq, nil
	}

	return &engine.SemiJoin{
		Left:  outer,
		Right: inner,
		Vars:  op.Vars,
	}, nil
}

// transformFkVerify transforms a FkVerify operator into a engine primitive
func transformFkVerify(ctx *plancontext.PlanningContext, fkv *operators.FkVerify) (engine.Primitive, error) {
	inputLP, err := transformToPrimitive(ctx, fkv.Input)
	if err != nil {
		return nil, err
	}

	// Once we have the input primitive, we can create the primitives for the verification operators.
	// For all of these, we don't need the semTable anymore. We set it to nil, to avoid using an incorrect one.
	ctx.SemTable = nil

	// Go over the children and convert them to Primitives too.
	var verify []*engine.Verify
	for _, v := range fkv.Verify {
		lp, err := transformToPrimitive(ctx, v.Op)
		if err != nil {
			return nil, err
		}
		verify = append(verify, &engine.Verify{
			Exec: lp,
			Typ:  v.Typ,
		})
	}

	return &engine.FkVerify{
		Verify: verify,
		Exec:   inputLP,
	}, nil
}

func transformAggregator(ctx *plancontext.PlanningContext, op *operators.Aggregator) (engine.Primitive, error) {
	if op.WithRollup {
		return nil, vterrors.VT12001("GROUP BY WITH ROLLUP not supported for sharded queries")
	}
	src, err := transformToPrimitive(ctx, op.Source)
	if err != nil {
		return nil, err
	}

	var aggregates []*engine.AggregateParams
	var groupByKeys []*engine.GroupByParams

	for _, aggr := range op.Aggregations {
		switch aggr.OpCode {
		case opcode.AggregateUnassigned:
			return nil, vterrors.VT12001(fmt.Sprintf("in scatter query: aggregation function '%s'", sqlparser.String(aggr.Original)))
		case opcode.AggregateUDF:
			message := fmt.Sprintf("Aggregate UDF '%s' must be pushed down to MySQL", sqlparser.String(aggr.Original.Expr))
			return nil, vterrors.VT12001(message)
		case opcode.AggregateConstant:
			// For AnyValue aggregations (literals, parameters), translate to evalengine
			// This allows evaluation even when no input rows are present (empty result sets)
			cfg := &evalengine.Config{
				Collation:     ctx.VSchema.ConnCollation(),
				Environment:   ctx.VSchema.Environment(),
				ResolveColumn: func(name *sqlparser.ColName) (int, error) { return aggr.ColOffset, nil },
			}
			expr, err := evalengine.Translate(aggr.Original.Expr, cfg)
			if err != nil {
				return nil, err
			}
			aggregates = append(aggregates, engine.NewAggregateParam(aggr.OpCode, aggr.ColOffset, expr, aggr.Alias, ctx.VSchema.Environment().CollationEnv()))
			continue
		}

		aggrParam := engine.NewAggregateParam(aggr.OpCode, aggr.ColOffset, nil, aggr.Alias, ctx.VSchema.Environment().CollationEnv())
		aggrParam.Func = aggr.Func
		if gcFunc, isGc := aggrParam.Func.(*sqlparser.GroupConcatExpr); isGc && gcFunc.Separator == "" {
			gcFunc.Separator = sqlparser.GroupConcatDefaultSeparator
		}
		aggrParam.Original = aggr.Original
		aggrParam.OrigOpcode = aggr.OriginalOpCode
		aggrParam.WCol = aggr.WSOffset
		aggrParam.Type = aggr.GetTypeCollation(ctx)
		aggregates = append(aggregates, aggrParam)
	}

	for _, groupBy := range op.Grouping {
		typ, _ := ctx.TypeForExpr(groupBy.Inner)
		groupByKeys = append(groupByKeys, &engine.GroupByParams{
			KeyCol:          groupBy.ColOffset,
			WeightStringCol: groupBy.WSOffset,
			Expr:            groupBy.Inner,
			Type:            typ,
			CollationEnv:    ctx.VSchema.Environment().CollationEnv(),
		})
	}

	if len(groupByKeys) == 0 {
		return &engine.ScalarAggregate{
			Aggregates:          aggregates,
			TruncateColumnCount: op.ResultColumns,
			Input:               src,
		}, nil
	}

	return &engine.OrderedAggregate{
		Aggregates:          aggregates,
		GroupByKeys:         groupByKeys,
		TruncateColumnCount: op.ResultColumns,
		Input:               src,
	}, nil
}

func transformDistinct(ctx *plancontext.PlanningContext, op *operators.Distinct) (engine.Primitive, error) {
	src, err := transformToPrimitive(ctx, op.Source)
	if err != nil {
		return nil, err
	}

	return &engine.Distinct{
		Source:    src,
		CheckCols: op.Columns,
		Truncate:  op.ResultColumns,
	}, nil
}

func transformOrdering(ctx *plancontext.PlanningContext, op *operators.Ordering) (engine.Primitive, error) {
	plan, err := transformToPrimitive(ctx, op.Source)
	if err != nil {
		return nil, err
	}

	return createMemorySort(ctx, plan, op)
}

func createMemorySort(ctx *plancontext.PlanningContext, src engine.Primitive, ordering *operators.Ordering) (engine.Primitive, error) {
	prim := &engine.MemorySort{
		Input:               src,
		TruncateColumnCount: ordering.ResultColumns,
	}

	for idx, order := range ordering.Order {
		typ, _ := ctx.TypeForExpr(order.SimplifiedExpr)
		prim.OrderBy = append(prim.OrderBy, evalengine.OrderByParams{
			Col:             ordering.Offset[idx],
			WeightStringCol: ordering.WOffset[idx],
			Desc:            order.Inner.Direction == sqlparser.DescOrder,
			Type:            typ,
			CollationEnv:    ctx.VSchema.Environment().CollationEnv(),
		})
	}

	return prim, nil
}

func transformProjection(ctx *plancontext.PlanningContext, op *operators.Projection) (engine.Primitive, error) {
	src, err := transformToPrimitive(ctx, op.Source)
	if err != nil {
		return nil, err
	}

	if cols, colNames := op.AllOffsets(); cols != nil {
		// if all this op is doing is passing through columns from the input, we
		// can use the faster SimpleProjection
		if len(op.Source.GetColumns(ctx)) == len(cols) && offsetInInputOrder(cols) {
			cols = nil
		}
		return newSimpleProjection(cols, colNames, src), nil
	}

	ap, err := op.GetAliasedProjections()
	if err != nil {
		return nil, err
	}

	var evalengineExprs []evalengine.Expr
	var columnNames []string
	for _, pe := range ap {
		ee, err := getEvalEngineExpr(ctx, pe)
		if err != nil {
			return nil, err
		}
		evalengineExprs = append(evalengineExprs, ee)
		columnNames = append(columnNames, pe.Original.ColumnName())
	}

	return &engine.Projection{
		Input: src,
		Cols:  columnNames,
		Exprs: evalengineExprs,
	}, nil
}

// offsetInInputOrder returns true if the columns are in the same order as the input
func offsetInInputOrder(cols []int) bool {
	for i, c := range cols {
		if c != i {
			return false
		}
	}
	return true
}

func getEvalEngineExpr(ctx *plancontext.PlanningContext, pe *operators.ProjExpr) (evalengine.Expr, error) {
	switch e := pe.Info.(type) {
	case *operators.EvalEngine:
		return e.EExpr, nil
	case operators.Offset:
		typ, _ := ctx.TypeForExpr(pe.EvalExpr)
		return evalengine.NewColumn(int(e), typ, pe.EvalExpr), nil
	default:
		return nil, vterrors.VT13001("project not planned for: %s", pe.String())
	}
}

// newSimpleProjection creates a simple projections
func newSimpleProjection(cols []int, colNames []string, src engine.Primitive) engine.Primitive {
	return &engine.SimpleProjection{
		Input:    src,
		Cols:     cols,
		ColNames: colNames,
	}
}

func transformFilter(ctx *plancontext.PlanningContext, op *operators.Filter) (engine.Primitive, error) {
	src, err := transformToPrimitive(ctx, op.Source)
	if err != nil {
		return nil, err
	}

	predicate := op.PredicateWithOffsets
	if predicate == nil {
		panic("this should have already been done")
	}

	return &engine.Filter{
		Input:        src,
		Predicate:    predicate,
		ASTPredicate: ctx.SemTable.AndExpressions(op.Predicates...),
		Truncate:     op.ResultColumns,
	}, nil
}

func transformApplyJoinPlan(ctx *plancontext.PlanningContext, n *operators.ApplyJoin) (engine.Primitive, error) {
	lhs, err := transformToPrimitive(ctx, n.LHS)
	if err != nil {
		return nil, err
	}
	rhs, err := transformToPrimitive(ctx, n.RHS)
	if err != nil {
		return nil, err
	}
	opCode := engine.InnerJoin
	if !n.JoinType.IsInner() {
		opCode = engine.LeftJoin
	}

	return &engine.Join{
		Opcode: opCode,
		Left:   lhs,
		Right:  rhs,
		Cols:   n.Columns,
		Vars:   n.Vars,
	}, nil
}

func routeToEngineRoute(ctx *plancontext.PlanningContext, op *operators.Route, hints *queryHints) (*engine.Route, error) {
	rp := newRoutingParams(ctx, op.Routing.OpCode())
	op.Routing.UpdateRoutingParams(ctx, rp)

	e := &engine.Route{
		RoutingParameters:   rp,
		TruncateColumnCount: op.ResultColumns,
		FetchLastInsertID:   ctx.SemTable.ShouldFetchLastInsertID(),
	}
	if hints != nil {
		e.ScatterErrorsAsWarnings = hints.scatterErrorsAsWarnings
		e.QueryTimeout = hints.queryTimeout
	}
	return e, nil
}

func newRoutingParams(ctx *plancontext.PlanningContext, opCode engine.Opcode) *engine.RoutingParameters {
	ks, _ := ctx.VSchema.SelectedKeyspace()
	if ks == nil {
		// if we don't have a selected keyspace, any keyspace will do
		// this is used by operators that do not set the keyspace
		ks, _ = ctx.VSchema.AnyKeyspace()
	}
	return &engine.RoutingParameters{
		Opcode:   opCode,
		Keyspace: ks,
	}
}

type queryHints struct {
	scatterErrorsAsWarnings,
	multiShardAutocommit bool
	queryTimeout int
}

func getHints(cmt *sqlparser.ParsedComments) *queryHints {
	if cmt == nil {
		return nil
	}
	directives := cmt.Directives()
	scatterAsWarns := directives.IsSet(sqlparser.DirectiveScatterErrorsAsWarnings)
	timeout := queryTimeout(directives)
	multiShardAutoCommit := directives.IsSet(sqlparser.DirectiveMultiShardAutocommit)
	return &queryHints{
		scatterErrorsAsWarnings: scatterAsWarns,
		multiShardAutocommit:    multiShardAutoCommit,
		queryTimeout:            timeout,
	}
}

func transformRoutePlan(ctx *plancontext.PlanningContext, op *operators.Route) (engine.Primitive, error) {
	ctx.CollectConditions(op.Conditions)

	stmt, dmlOp, err := operators.ToSQL(ctx, op.Source)
	if err != nil {
		return nil, err
	}

	if stmtWithComments, ok := stmt.(sqlparser.Commented); ok && op.Comments != nil {
		comments := op.Comments.GetComments()
		stmtWithComments.SetComments(comments)
	}

	hints := getHints(op.Comments)
	switch stmt := stmt.(type) {
	case sqlparser.SelectStatement:
		if op.Lock != sqlparser.NoLock {
			stmt.SetLock(op.Lock)
		}
		return buildRoutePrimitive(ctx, op, stmt, hints)
	case *sqlparser.Update:
		return buildUpdatePrimitive(ctx, op, dmlOp, stmt, hints)
	case *sqlparser.Delete:
		return buildDeletePrimitive(ctx, op, dmlOp, stmt, hints)
	case *sqlparser.Insert:
		return buildInsertPrimitive(ctx, op, dmlOp, stmt, hints)
	default:
		return nil, vterrors.VT13001(fmt.Sprintf("dont know how to %T", stmt))
	}
}

func buildRoutePrimitive(ctx *plancontext.PlanningContext, op *operators.Route, stmt sqlparser.SelectStatement, hints *queryHints) (engine.Primitive, error) {
	_ = updateSelectedVindexPredicate(op.Routing)

	eroute, err := routeToEngineRoute(ctx, op, hints)
	if err != nil {
		return nil, err
	}

	for _, order := range op.Ordering {
		typ, _ := ctx.TypeForExpr(order.AST)
		eroute.OrderBy = append(eroute.OrderBy, evalengine.OrderByParams{
			Col:             order.Offset,
			WeightStringCol: order.WOffset,
			Desc:            order.Direction == sqlparser.DescOrder,
			Type:            typ,
			CollationEnv:    ctx.VSchema.Environment().CollationEnv(),
		})
	}

	prepareTheAST(stmt)

	res, err := WireupRoute(ctx, eroute, stmt)
	if err != nil {
		return nil, err
	}

	return res, nil
}

func buildInsertPrimitive(
	ctx *plancontext.PlanningContext,
	rb *operators.Route,
	op operators.Operator,
	stmt *sqlparser.Insert,
	hints *queryHints,
) (engine.Primitive, error) {
	ins := op.(*operators.Insert)

	ic := engine.InsertCommon{
		Opcode:            mapToInsertOpCode(rb.Routing.OpCode()),
		Keyspace:          rb.Routing.Keyspace(),
		TableName:         ins.VTable.Name.String(),
		Ignore:            ins.Ignore,
		Generate:          autoIncGenerate(ins.AutoIncrement),
		ColVindexes:       ins.ColVindexes,
		FetchLastInsertID: ctx.SemTable.ShouldFetchLastInsertID(),
	}
	if hints != nil {
		ic.MultiShardAutocommit = hints.multiShardAutocommit
		ic.QueryTimeout = hints.queryTimeout
	}

	eins := &engine.Insert{
		InsertCommon: ic,
		VindexValues: ins.VindexValues,
	}

	// we would need to generate the query on the fly. The only exception here is
	// when unsharded query with autoincrement for that there is no input operator.
	if eins.Opcode != engine.InsertUnsharded {
		eins.Prefix, eins.Mid, eins.Suffix = generateInsertShardedQuery(ins.AST)
		if ins.AST.RowAlias != nil {
			eins.Alias = sqlparser.String(ins.AST.RowAlias)
		}
	}

	eins.Query = generateQuery(stmt)
	return eins, nil
}

func mapToInsertOpCode(code engine.Opcode) engine.InsertOpcode {
	if code == engine.Unsharded {
		return engine.InsertUnsharded
	}
	return engine.InsertSharded
}

func autoIncGenerate(gen *operators.Generate) *engine.Generate {
	if gen == nil {
		return nil
	}
	selNext := &sqlparser.Select{
		From: []sqlparser.TableExpr{&sqlparser.AliasedTableExpr{Expr: gen.TableName}},
	}
	selNext.AddSelectExpr(&sqlparser.Nextval{Expr: &sqlparser.Argument{Name: "n", Type: sqltypes.Int64}})
	return &engine.Generate{
		Keyspace: gen.Keyspace,
		Query:    sqlparser.String(selNext),
		Values:   gen.Values,
		Offset:   gen.Offset,
	}
}

func generateInsertShardedQuery(ins *sqlparser.Insert) (prefix string, mids sqlparser.Values, suffix sqlparser.OnDup) {
	mids, isValues := ins.Rows.(sqlparser.Values)
	prefixFormat := "insert %v%sinto %v%v "
	if isValues {
		// the mid values are filled differently
		// with select uses sqlparser.String for sqlparser.Values
		// with rows uses string.
		prefixFormat += "values "
	}
	prefixBuf := sqlparser.NewTrackedBuffer(dmlFormatter)
	prefixBuf.Myprintf(prefixFormat,
		ins.Comments, ins.Ignore.ToString(),
		ins.Table, ins.Columns, ins.RowAlias)
	prefix = prefixBuf.String()

	suffix = sqlparser.CopyOnRewrite(ins.OnDup, nil, func(cursor *sqlparser.CopyOnWriteCursor) {
		if tblName, ok := cursor.Node().(sqlparser.TableName); ok {
			if tblName.Qualifier != sqlparser.NewIdentifierCS("") {
				cursor.Replace(sqlparser.NewTableName(tblName.Name.String()))
			}
		}
	}, nil).(sqlparser.OnDup)
	return
}

// dmlFormatter strips out keyspace name from dmls.
func dmlFormatter(buf *sqlparser.TrackedBuffer, node sqlparser.SQLNode) {
	switch node := node.(type) {
	case sqlparser.TableName:
		node.Name.Format(buf)
		return
	}
	node.Format(buf)
}

func buildUpdatePrimitive(
	ctx *plancontext.PlanningContext,
	rb *operators.Route,
	dmlOp operators.Operator,
	stmt *sqlparser.Update,
	hints *queryHints,
) (engine.Primitive, error) {
	upd := dmlOp.(*operators.Update)
	if err := checkReferenceWrite(rb, upd.Target.VTable); err != nil {
		return nil, err
	}
	var vindexes []*vindexes.ColumnVindex
	vQuery := ""
	if rb.Routing.OpCode() == engine.None {
		// reset as no modification will happen for an impossible query.
		upd.ChangedVindexValues = nil
	}
	if len(upd.ChangedVindexValues) > 0 {
		upd.OwnedVindexQuery.From = stmt.GetFrom()
		upd.OwnedVindexQuery.Where = stmt.Where
		vQuery = sqlparser.String(upd.OwnedVindexQuery)
		vindexes = upd.Target.VTable.ColumnVindexes
		if upd.OwnedVindexQuery.Limit != nil && len(upd.OwnedVindexQuery.OrderBy) == 0 {
			return nil, vterrors.VT12001("Vindex update should have ORDER BY clause when using LIMIT")
		}
	}
	if upd.VerifyAll {
		stmt.SetComments(stmt.GetParsedComments().SetMySQLSetVarValue(sysvars.ForeignKeyChecks, "OFF"))
	}
	_ = updateSelectedVindexPredicate(rb.Routing)
	edml := createDMLPrimitive(ctx, rb, hints, upd.Target.VTable, generateQuery(stmt), vindexes, vQuery)

	return &engine.Update{
		DML:                 edml,
		ChangedVindexValues: upd.ChangedVindexValues,
	}, nil
}

func buildDeletePrimitive(ctx *plancontext.PlanningContext, rb *operators.Route, dmlOp operators.Operator, stmt *sqlparser.Delete, hints *queryHints) (engine.Primitive, error) {
	del := dmlOp.(*operators.Delete)
	if err := checkReferenceWrite(rb, del.Target.VTable); err != nil {
		return nil, err
	}

	var vindexes []*vindexes.ColumnVindex
	vQuery := ""
	if del.OwnedVindexQuery != nil {
		del.OwnedVindexQuery.From = stmt.GetFrom()
		del.OwnedVindexQuery.Where = stmt.Where
		vQuery = sqlparser.String(del.OwnedVindexQuery)
		vindexes = del.Target.VTable.Owned
	}
	_ = updateSelectedVindexPredicate(rb.Routing)
	edml := createDMLPrimitive(ctx, rb, hints, del.Target.VTable, generateQuery(stmt), vindexes, vQuery)

	return &engine.Delete{DML: edml}, nil
}

// checkReferenceWrite rejects a reference table written through a sharded route, where each
// shard would pick the rows of its own copy. A table with a source is written as that source,
// so a route in any other keyspace writes a copy of it.
func checkReferenceWrite(rb *operators.Route, vTbl *vindexes.BaseTable) error {
	if _, sharded := rb.Routing.(*operators.ShardedRouting); !sharded {
		return nil
	}
	if vTbl.Type == vindexes.TypeReference || vTbl.Keyspace.Name != rb.Routing.Keyspace().Name {
		return vterrors.VT12001("DML on reference table through a sharded route")
	}
	return nil
}

func createDMLPrimitive(ctx *plancontext.PlanningContext, rb *operators.Route, hints *queryHints, vTbl *vindexes.BaseTable, query string, colVindexes []*vindexes.ColumnVindex, vindexQuery string) *engine.DML {
	rp := newRoutingParams(ctx, rb.Routing.OpCode())
	rb.Routing.UpdateRoutingParams(ctx, rp)
	edml := &engine.DML{
		Query:             query,
		TableNames:        []string{vTbl.Name.String()},
		Vindexes:          colVindexes,
		OwnedVindexQuery:  vindexQuery,
		RoutingParameters: rp,
		FetchLastInsertID: ctx.SemTable.ShouldFetchLastInsertID(),
	}

	if rb.Routing.OpCode() == engine.None {
		// reset as no modification will happen for an impossible query.
		edml.OwnedVindexQuery = ""
		edml.Vindex = nil
		edml.Values = nil
	} else if rb.Routing.OpCode() != engine.Unsharded && vindexQuery != "" {
		primary := vTbl.ColumnVindexes[0]
		edml.KsidVindex = primary.Vindex
		edml.KsidLength = len(primary.Columns)
	}

	if hints != nil {
		edml.MultiShardAutocommit = hints.multiShardAutocommit
		edml.QueryTimeout = hints.queryTimeout
	}
	return edml
}

func updateSelectedVindexPredicate(routing operators.Routing) sqlparser.Expr {
	tr, ok := routing.(*operators.ShardedRouting)
	if !ok || tr.Selected == nil {
		return nil
	}

	_, isMultiColumn := tr.Selected.FoundVindex.(vindexes.MultiColumn)
	for idx, expr := range tr.Selected.Predicates {
		cmp, ok := expr.(*sqlparser.ComparisonExpr)
		if !ok || cmp.Operator != sqlparser.InOp {
			continue
		}
		_, ok = cmp.Left.(*sqlparser.ColName)
		if !ok {
			continue
		}
		if sqlparser.Equals.Expr(cmp.Right, sqlparser.ListArg(engine.DmlVals)) {
			continue
		}
		var argName string
		if isMultiColumn {
			argName = engine.ListVarName + strconv.Itoa(idx)
		} else {
			argName = engine.ListVarName
		}

		cmp.Right = sqlparser.ListArg(argName)
	}
	return nil
}

func getAllTableNames(op *operators.Route) ([]string, error) {
	tableNameMap := map[string]any{}
	err := operators.Visit(op, func(op operators.Operator) error {
		tbl, isTbl := op.(*operators.Table)
		var name string
		if isTbl {
			if tbl.QTable.IsInfSchema {
				name = sqlparser.String(tbl.QTable.Table)
			} else {
				name = sqlparser.String(tbl.QTable.Table.Name)
			}
			tableNameMap[name] = nil
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var tableNames []string
	for name := range tableNameMap {
		tableNames = append(tableNames, name)
	}
	sort.Strings(tableNames)
	return tableNames, nil
}

// errUnresolvedStar stops hasUnresolvedStar's walk as soon as it finds a `*`
// that the planner could not expand.
var errUnresolvedStar = errors.New("unresolved star")

// hasUnresolvedStar reports whether any union input still selects with a `*`
// that the planner could not expand. Without schema tracking there is no
// authoritative column list to expand it against, so such an arm cannot report
// the width the trim needs. A merged route keeps one Horizon per SELECT under
// its Union, so visiting the whole operator tree reaches the `*` in a later
// SELECT even when the route's first Horizon only exposes the first one's
// columns.
func hasUnresolvedStar(sources []operators.Operator) bool {
	for _, src := range sources {
		err := operators.Visit(src, func(op operators.Operator) error {
			switch op := op.(type) {
			case *operators.Horizon:
				for _, sel := range sqlparser.GetAllSelects(op.Query) {
					selectStmt, ok := sel.(*sqlparser.Select)
					if !ok {
						continue
					}
					for _, se := range selectStmt.SelectExprs.Exprs {
						if _, ok := se.(*sqlparser.StarExpr); ok {
							return errUnresolvedStar
						}
					}
				}
			case *operators.Projection:
				// Defensive: an unresolved star is normally caught on the
				// Horizon above the projection, but StarProjections cannot
				// report a width either.
				if _, ok := op.Columns.(operators.StarProjections); ok {
					return errUnresolvedStar
				}
			}
			return nil
		})
		if errors.Is(err, errUnresolvedStar) {
			return true
		}
	}
	return false
}

func transformUnionPlan(ctx *plancontext.PlanningContext, op *operators.Union) (engine.Primitive, error) {
	// All inputs of a Concatenate must return the same number of columns. Inputs can
	// legitimately be wider than the union's own columns: a distinct arm carries the
	// weight_string columns its dedup needs, and a recursive CTE arm keeps the columns
	// the recursion joins on. Instead of padding the narrower arms, we trim the wider
	// ones: any arm that is wider than the trim width is wrapped in a SimpleProjection
	// that keeps only the first N columns.
	//
	// Every column that operators above the union reference is added through
	// Union.AddColumn or Union.AddWSColumn, which add it to all sources at the same
	// offset, so those columns always sit below Union.VisibleColumnCount(). The columns
	// above that count are only used inside their own arm, by its Distinct or
	// RecurseCTE, and the trim sits above them. This ordering also means we never call
	// AddColumn on a source here, after offset planning has already happened. That is
	// important, because AddColumn does not reliably grow GetColumns by one for all arm
	// shapes once offsets have been planned - a Route over a projection reuses existing
	// constants, an ApplyJoin only appends to its join columns, and a RecurseCTE panics
	// if the seed lacks the column - so a loop padding the narrower arms here would
	// never terminate.
	//
	// The trim width is the union's own visible width, not just the narrowest arm:
	// every arm can be wider than the select list when each carries internal columns
	// (the distinct arm's weight_string, the ordered/limited arm's sort columns). If we
	// only trimmed to the narrowest arm, those extra columns would stay addressable.
	// Union.GetColumns pads the union's own columns with constant columns up to the
	// widest arm, and a projection above the union can resolve a select expression to
	// one of those padding columns. With the trim to the visible width, that projection
	// reads past the end of the trimmed rows; SimpleProjection detects the out-of-range
	// column and the query fails cleanly with 1222 at execution time instead of
	// silently returning wrong data or panicking.
	//
	// An input that still selects with an unresolved `*` cannot report its own width:
	// without schema tracking there is no authoritative column list to expand the star
	// against, and Projection.GetColumns panics for StarProjections. Leave such unions
	// untrimmed, as they were before the trim existed, and let each route resolve its
	// own output columns.
	//
	// Only trim when every arm is at least as wide as the union's visible width. An
	// aggregation arm can be narrower: when the sort asks for a weight_string that the
	// Aggregator already produces, the arm keeps returning only its aggregate columns
	// while the union's visible width still counts the sort column. Trimming then drops
	// a column the union promises, so leave the union untrimmed and let execution report
	// 1222 as it did before the trim.
	trimCols := -1
	if !hasUnresolvedStar(op.Sources) {
		minCols := -1
		for _, src := range op.Sources {
			if cols := len(src.GetColumns(ctx)); minCols == -1 || cols < minCols {
				minCols = cols
			}
		}
		if visible := op.VisibleColumnCount(); visible <= minCols {
			trimCols = visible
		}
	}

	sources, err := slice.MapWithError(op.Sources, func(src operators.Operator) (engine.Primitive, error) {
		primitive, err := transformToPrimitive(ctx, src)
		if err != nil {
			return nil, err
		}
		if trimCols >= 0 && len(src.GetColumns(ctx)) > trimCols {
			// This arm is wider than the union's own output. The extra columns are only
			// used inside the arm, below the trim, so we can simply drop them here.
			cols := make([]int, trimCols)
			colNames := make([]string, trimCols)
			for i := range cols {
				cols[i] = i
			}
			primitive = newSimpleProjection(cols, colNames, primitive)
		}
		return primitive, nil
	})
	if err != nil {
		return nil, err
	}

	if len(sources) == 1 {
		return sources[0], nil
	}

	return engine.NewConcatenate(sources, nil), nil
}

func transformLimit(ctx *plancontext.PlanningContext, op *operators.Limit) (engine.Primitive, error) {
	input, err := transformToPrimitive(ctx, op.Source)
	if err != nil {
		return nil, err
	}

	return createLimit(ctx, input, op.AST)
}

func createLimit(ctx *plancontext.PlanningContext, input engine.Primitive, limit *sqlparser.Limit) (engine.Primitive, error) {
	cfg := &evalengine.Config{
		Collation:   ctx.VSchema.ConnCollation(),
		Environment: ctx.VSchema.Environment(),
	}
	count, err := evalengine.Translate(limit.Rowcount, cfg)
	if err != nil {
		return nil, vterrors.Wrap(err, "unexpected expression in LIMIT")
	}
	var offset evalengine.Expr
	if limit.Offset != nil {
		offset, err = evalengine.Translate(limit.Offset, cfg)
		if err != nil {
			return nil, vterrors.Wrap(err, "unexpected expression in OFFSET")
		}
	}

	return &engine.Limit{
		Count:                count,
		Offset:               offset,
		RequireCompleteInput: ctx.SemTable.ShouldFetchLastInsertID(),
		Input:                input,
	}, nil
}

func transformHashJoin(ctx *plancontext.PlanningContext, op *operators.HashJoin) (engine.Primitive, error) {
	lhs, err := transformToPrimitive(ctx, op.LHS)
	if err != nil {
		return nil, err
	}
	rhs, err := transformToPrimitive(ctx, op.RHS)
	if err != nil {
		return nil, err
	}

	if len(op.LHSKeys) != 1 {
		return nil, vterrors.VT12001("hash joins must have exactly one join predicate")
	}

	joinOp := engine.InnerJoin
	if op.LeftJoin {
		joinOp = engine.LeftJoin
	}

	var missingTypes []string

	ltyp, found := ctx.TypeForExpr(op.JoinComparisons[0].LHS)
	if !found {
		missingTypes = append(missingTypes, sqlparser.String(op.JoinComparisons[0].LHS))
	}
	rtyp, found := ctx.TypeForExpr(op.JoinComparisons[0].RHS)
	if !found {
		missingTypes = append(missingTypes, sqlparser.String(op.JoinComparisons[0].RHS))
	}

	if len(missingTypes) > 0 {
		return nil, vterrors.VT12001(
			fmt.Sprintf("missing type information for [%s]", strings.Join(missingTypes, ", ")))
	}

	comparisonType, err := evalengine.CoerceTypes(ltyp, rtyp, ctx.VSchema.Environment().CollationEnv())
	if err != nil {
		return nil, err
	}

	return &engine.HashJoin{
		Left:           lhs,
		Right:          rhs,
		Opcode:         joinOp,
		Cols:           op.ColumnOffsets,
		LHSKey:         op.LHSKeys[0],
		RHSKey:         op.RHSKeys[0],
		ASTPred:        op.JoinPredicate(),
		Collation:      comparisonType.Collation(),
		ComparisonType: comparisonType.Type(),
		CollationEnv:   ctx.VSchema.Environment().CollationEnv(),
		Values:         comparisonType.Values(),
	}, nil
}

func transformVindexPlan(ctx *plancontext.PlanningContext, op *operators.Vindex) (engine.Primitive, error) {
	single, ok := op.Vindex.(vindexes.SingleColumn)
	if !ok {
		return nil, vterrors.VT12001("multi-column vindexes not supported")
	}

	expr, err := evalengine.Translate(op.Value, &evalengine.Config{
		Collation:   ctx.SemTable.Collation,
		ResolveType: ctx.TypeForExpr,
		Environment: ctx.VSchema.Environment(),
	})
	if err != nil {
		return nil, err
	}
	prim := &engine.VindexFunc{
		Opcode: op.OpCode,
		Vindex: single,
		Value:  expr,
	}

	for _, col := range op.Columns {
		err := SupplyProjection(prim, &sqlparser.AliasedExpr{
			Expr: col,
			As:   sqlparser.IdentifierCI{},
		}, false)
		if err != nil {
			return nil, err
		}
	}
	return prim, nil
}

func transformRecurseCTE(ctx *plancontext.PlanningContext, op *operators.RecurseCTE) (engine.Primitive, error) {
	seed, err := transformToPrimitive(ctx, op.Seed())
	if err != nil {
		return nil, err
	}
	term, err := transformToPrimitive(ctx, op.Term())
	if err != nil {
		return nil, err
	}
	return &engine.RecurseCTE{
		Seed: seed,
		Term: term,
		Vars: op.Vars,
	}, nil
}

func generateQuery(statement sqlparser.Statement) string {
	buf := sqlparser.NewTrackedBuffer(dmlFormatter)
	statement.Format(buf)
	return buf.String()
}
