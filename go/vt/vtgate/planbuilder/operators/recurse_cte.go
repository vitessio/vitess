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
	"fmt"
	"maps"
	"slices"
	"strings"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/slice"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/operators/predicates"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
)

// RecurseCTE is used to represent a recursive CTE
type RecurseCTE struct {
	binaryOperator

	// Def is the CTE definition according to the semantics
	Def *semantics.CTE

	// Expressions are the predicates that are needed on the recurse side of the CTE
	Predicates  []*plancontext.RecurseExpression
	Projections []*plancontext.RecurseExpression

	// Vars is the map of variables that are sent between the two parts of the recursive CTE
	// It's filled in at offset planning time
	Vars map[string]int

	// MyTableID is the id of the CTE
	MyTableInfo *semantics.CTETable

	// Horizon is stored here until we either expand it or push it under a route
	Horizon *Horizon

	// The LeftID is the id of the left side of the CTE
	LeftID,

	// The OuterID is the id for this use of the CTE
	OuterID semantics.TableSet

	// Distinct is used to determine if the result set should be distinct
	Distinct bool

	// CheckCols are the columns that the rows of a Distinct CTE are compared by
	// It's filled in at offset planning time
	CheckCols []engine.CheckCol

	// CarriedCols are the columns of a Distinct CTE that its term only copies from a column of the
	// same kind of the CTE, with the offset of the column that each one copies
	// It's filled in at offset planning time
	CarriedCols map[int]int
}

var _ Operator = (*RecurseCTE)(nil)

func newRecurse(
	def *semantics.CTE,
	seed, term Operator,
	predicates []*plancontext.RecurseExpression,
	horizon *Horizon,
	leftID, outerID semantics.TableSet,
	distinct bool,
) *RecurseCTE {
	return &RecurseCTE{
		binaryOperator: newBinaryOp(seed, term),
		Def:            def,
		Predicates:     predicates,
		Horizon:        horizon,
		LeftID:         leftID,
		OuterID:        outerID,
		Distinct:       distinct,
	}
}

func (r *RecurseCTE) Clone(inputs []Operator) Operator {
	klone := *r
	klone.LHS = inputs[0]
	klone.RHS = inputs[1]
	klone.Vars = maps.Clone(r.Vars)
	klone.Predicates = slices.Clone(r.Predicates)
	klone.Projections = slices.Clone(r.Projections)
	return &klone
}

func (r *RecurseCTE) AddPredicate(_ *plancontext.PlanningContext, e sqlparser.Expr) Operator {
	return newFilter(r, e)
}

func (r *RecurseCTE) AddColumn(ctx *plancontext.PlanningContext, _, _ bool, expr *sqlparser.AliasedExpr) int {
	offset := r.offsetFor(ctx, expr.Expr)
	if offset == -1 {
		panic(vterrors.VT12001("cross-shard recursive CTE with an expression that has to be a column of the CTE, as in ORDER BY, GROUP BY or an aggregate, and that not every part of the CTE selects"))
	}
	return offset
}

func (r *RecurseCTE) makeSureWeHaveTableInfo(ctx *plancontext.PlanningContext) {
	if r.MyTableInfo == nil {
		for _, table := range ctx.SemTable.Tables {
			cte, ok := table.(*semantics.CTETable)
			if !ok {
				continue
			}
			if cte.CTE == r.Def {
				r.MyTableInfo = cte
				break
			}
		}
		if r.MyTableInfo == nil {
			panic(vterrors.VT13001("CTE not found"))
		}
	}
}

func (r *RecurseCTE) AddWSColumn(ctx *plancontext.PlanningContext, offset int, underRoute bool) int {
	// a part returns one weight string for all the columns that it fills with the same expression
	if common := r.commonOffset(ctx, func(columns []sqlparser.SelectExpr) sqlparser.Expr {
		return columns[offset].(*sqlparser.AliasedExpr).Expr
	}); common != -1 {
		offset = common
	}
	seed := r.Seed().AddWSColumn(ctx, offset, underRoute)
	term := r.Term().AddWSColumn(ctx, offset, underRoute)
	if seed != term {
		panic(vterrors.VT12001("cross-shard recursive CTE whose parts return the weight string of a column at different positions"))
	}
	return seed
}

func (r *RecurseCTE) FindCol(ctx *plancontext.PlanningContext, expr sqlparser.Expr, underRoute bool) int {
	if !underRoute {
		return r.offsetFor(ctx, expr)
	}
	// a merged CTE keeps the lookup in its seed
	r.makeSureWeHaveTableInfo(ctx)
	expr = semantics.RewriteDerivedTableExpression(expr, r.MyTableInfo)
	return r.Seed().FindCol(ctx, expr, underRoute)
}

func (r *RecurseCTE) offsetFor(ctx *plancontext.PlanningContext, expr sqlparser.Expr) int {
	if col, ok := expr.(*sqlparser.ColName); ok {
		return r.columnOffset(col.Name)
	}
	return r.commonOffset(ctx, func(columns []sqlparser.SelectExpr) sqlparser.Expr {
		return r.inlineColumns(expr, columns)
	})
}

// commonOffset returns the first column that holds the wanted expression, written the same way, in
// every SELECT of the CTE, or -1. A column that only some of them fill with it holds other values.
func (r *RecurseCTE) commonOffset(ctx *plancontext.PlanningContext, wanted func(columns []sqlparser.SelectExpr) sqlparser.Expr) int {
	selects := sqlparser.GetAllSelects(r.Def.Query)
	for _, sel := range selects {
		if slices.ContainsFunc(sel.GetColumns(), func(column sqlparser.SelectExpr) bool {
			_, isStar := column.(*sqlparser.StarExpr)
			return isStar
		}) {
			// the columns after a star have no known position
			return -1
		}
	}
	wants := slice.Map(selects, func(sel sqlparser.TableStatement) sqlparser.Expr {
		return wanted(sel.GetColumns())
	})
outer:
	for offset := range r.Def.Query.GetColumnCount() {
		for i, sel := range selects {
			columns := sel.GetColumns()
			// a seed that is a UNION adds the weight strings it needs to its own SELECTs
			if offset >= len(columns) || !ctx.SemTable.EqualsExprWithDeps(columns[offset].(*sqlparser.AliasedExpr).Expr, wants[i]) {
				continue outer
			}
		}
		return offset
	}
	return -1
}

func (r *RecurseCTE) columnOffset(name sqlparser.IdentifierCI) int {
	if len(r.Def.Columns) > 0 {
		return slices.IndexFunc(r.Def.Columns, name.Equal)
	}
	return slices.IndexFunc(r.Def.Query.GetColumns(), func(column sqlparser.SelectExpr) bool {
		ae, ok := column.(*sqlparser.AliasedExpr)
		return ok && name.EqualString(ae.ColumnName())
	})
}

func (r *RecurseCTE) inlineColumns(expr sqlparser.Expr, columns []sqlparser.SelectExpr) sqlparser.Expr {
	return sqlparser.CopyOnRewrite(expr, func(node, _ sqlparser.SQLNode) bool {
		// a join predicate would be rewritten in place
		_, isJoinPredicate := node.(*predicates.JoinPredicate)
		return !isJoinPredicate
	}, func(cursor *sqlparser.CopyOnWriteCursor) {
		col, ok := cursor.Node().(*sqlparser.ColName)
		if !ok {
			return
		}
		if offset := r.columnOffset(col.Name); offset != -1 {
			if ae, ok := columns[offset].(*sqlparser.AliasedExpr); ok {
				cursor.Replace(ae.Expr)
			}
		}
	}, nil).(sqlparser.Expr)
}

func (r *RecurseCTE) GetColumns(ctx *plancontext.PlanningContext) []*sqlparser.AliasedExpr {
	return r.Seed().GetColumns(ctx)
}

func (r *RecurseCTE) GetSelectExprs(ctx *plancontext.PlanningContext) []sqlparser.SelectExpr {
	return r.Seed().GetSelectExprs(ctx)
}

func (r *RecurseCTE) ShortDescription() string {
	distinct := ""
	if r.Distinct {
		distinct = "distinct "
	}
	if len(r.Vars) > 0 {
		return fmt.Sprintf("%s%v", distinct, r.Vars)
	}
	expressions := slice.Map(r.expressions(), func(expr *plancontext.RecurseExpression) string {
		return sqlparser.String(expr.Original)
	})
	return fmt.Sprintf("%s%v %v", distinct, r.Def.Name, strings.Join(expressions, ", "))
}

func (r *RecurseCTE) GetOrdering(*plancontext.PlanningContext) []OrderBy {
	// RecurseCTE is a special case. It never guarantees any ordering.
	return nil
}

func (r *RecurseCTE) expressions() []*plancontext.RecurseExpression {
	return append(r.Predicates, r.Projections...)
}

func (r *RecurseCTE) planOffsets(ctx *plancontext.PlanningContext) Operator {
	r.Vars = make(map[string]int)
	// fails if a SELECT of the seed has a star that could not be expanded
	r.Seed().GetColumns(ctx)
	for _, expr := range r.expressions() {
		for _, lhsExpr := range expr.LeftExprs {
			_, found := r.Vars[lhsExpr.Name]
			if found {
				continue
			}

			offset := r.columnOffset(lhsExpr.Expr.Name)
			if offset == -1 {
				panic(vterrors.VT13001("couldn't find column"))
			}
			r.Vars[lhsExpr.Name] = offset
		}
	}
	if r.Distinct {
		r.CheckCols = r.checkCols(ctx)
		r.CarriedCols = make(map[int]int)
		for offset, expr := range r.Projections {
			if _, isCol := expr.Original.(*sqlparser.ColName); !isCol || len(expr.LeftExprs) != 1 {
				continue
			}
			from := r.Vars[expr.LeftExprs[0].Name]
			if engine.RecurseCTEKind(r.CheckCols[from].Type.Type()) == engine.RecurseCTEKind(r.CheckCols[offset].Type.Type()) {
				r.CarriedCols[offset] = from
			}
		}
	}
	return r
}

// checkCols returns the columns of the CTE with the types of its seed, which are the types that
// MySQL gives them. The engine compares the rows as they are, without storing their values as
// these types first, so the CTE is refused unless every type allows that.
func (r *RecurseCTE) checkCols(ctx *plancontext.PlanningContext) []engine.CheckCol {
	union := r.Def.Query.(*sqlparser.Union)
	if union.Limit != nil {
		// The LIMIT is not planned. A CTE that loses it can recurse until it is aborted, but would
		// end, with too many rows, once duplicates are dropped.
		panic(vterrors.VT12001("cross-shard recursive CTE with UNION DISTINCT and a LIMIT on the UNION"))
	}
	seed, isSelect := union.Left.(*sqlparser.Select)
	if !isSelect {
		panic(vterrors.VT12001("cross-shard recursive CTE with UNION DISTINCT and more than one non-recursive SELECT"))
	}
	if term, isSelect := union.Right.(*sqlparser.Select); isSelect && term.Where != nil && ctx.SemTable.DirectDeps(term.Where.Expr).IsOverlapping(r.LeftID) {
		// Only the predicates of a JOIN ... ON are bound to the rows of the CTE. A term that loses
		// the others recurses until it is aborted, but would end, with the wrong rows, once duplicates are dropped.
		panic(vterrors.VT12001("cross-shard recursive CTE with UNION DISTINCT and a WHERE clause that uses the CTE"))
	}
	if r.dropsPredicate(r.Term()) {
		// The query that is sent leaves the CTE out, and the join with it.
		panic(vterrors.VT12001("cross-shard recursive CTE with UNION DISTINCT and an outer join on the CTE"))
	}

	collationEnv := ctx.VSchema.Environment().CollationEnv()
	columns := seed.GetColumns()
	cols := make([]engine.CheckCol, 0, len(columns))
	for offset, column := range columns {
		var typ evalengine.Type
		ae, isAliased := column.(*sqlparser.AliasedExpr)
		if isAliased {
			typ, _ = ctx.TypeForExpr(ae.Expr)
		}
		var unsupported string
		switch {
		case typ.Type() == sqltypes.Unknown:
			unsupported = "a column of unknown type"
		case engine.RecurseCTEKind(typ.Type()) == sqltypes.Unknown:
			unsupported = "a column of type " + typ.Type().String()
		case sqltypes.IsText(typ.Type()):
			typ, unsupported = textCheckType(ctx, ae.Expr, typ)
		}
		if unsupported != "" {
			panic(vterrors.VT12001(fmt.Sprintf("cross-shard recursive CTE with UNION DISTINCT on %s: %s", unsupported, sqlparser.String(column))))
		}
		cols = append(cols, engine.CheckCol{Col: offset, Type: typ, CollationEnv: collationEnv})
	}
	return cols
}

// dropsPredicate returns whether op has a join with the CTE itself that still holds a predicate, as
// an outer join does: the predicates of an inner one are bound to the CTE and pushed to the other side.
func (r *RecurseCTE) dropsPredicate(op Operator) bool {
	join, isJoin := op.(*ApplyJoin)
	if isJoin && len(join.JoinPredicates.columns) > 0 && (TableID(join.LHS) == r.LeftID || TableID(join.RHS) == r.LeftID) {
		return true
	}
	return slices.ContainsFunc(op.Inputs(), r.dropsPredicate)
}

// textCheckType returns the type that the text of a seed column is compared by, or why it cannot be compared.
func textCheckType(ctx *plancontext.PlanningContext, expr sqlparser.Expr, typ evalengine.Type) (evalengine.Type, string) {
	// The collation of any other expression is not reliable: one that mixes a column
	// with a literal, an aggregate and a window function are typed with the wrong one.
	_, isCol := expr.(*sqlparser.ColName)
	table, err := ctx.SemTable.TableInfoForExpr(expr)
	if !isCol || err != nil || table.GetVindexTable() == nil {
		return typ, "a text column that is not a column of a table"
	}

	// Text arrives in the character set of the connection, which a collation of another one misreads.
	collationEnv := ctx.VSchema.Environment().CollationEnv()
	collation := colldata.Lookup(typ.Collation())
	if collation == nil || collation.Charset().Name() != colldata.Lookup(collationEnv.DefaultConnectionCharset()).Charset().Name() {
		return typ, "a text column that is not in the character set of the connection"
	}
	if collation.IsBinary() {
		// MySQL returns it as a binary string
		return evalengine.NewType(sqltypes.VarBinary, collations.CollationBinaryID), ""
	}
	return typ, ""
}

func (r *RecurseCTE) introducesTableID() semantics.TableSet {
	return r.OuterID
}

func (r *RecurseCTE) Seed() Operator {
	return r.LHS
}

func (r *RecurseCTE) Term() Operator {
	return r.RHS
}
