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

	"vitess.io/vitess/go/slice"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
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

	// CheckCols and TermCheckCols are the columns used to deduplicate the seed and the term rows
	CheckCols     []engine.CheckCol
	TermCheckCols []engine.CheckCol

	// Truncate is the number of columns without the weight strings added for Distinct
	Truncate int

	// TermFromCTE has the columns that the term only passes on from the previous row
	TermFromCTE []int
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
	klone.CheckCols = slices.Clone(r.CheckCols)
	klone.TermCheckCols = slices.Clone(r.TermCheckCols)
	klone.TermFromCTE = slices.Clone(r.TermFromCTE)
	return &klone
}

func (r *RecurseCTE) AddPredicate(_ *plancontext.PlanningContext, e sqlparser.Expr) Operator {
	return newFilter(r, e)
}

func (r *RecurseCTE) AddColumn(ctx *plancontext.PlanningContext, _, _ bool, expr *sqlparser.AliasedExpr) int {
	offset := r.FindCol(ctx, expr.Expr, false)
	if offset == -1 && len(r.Def.Columns) == 0 {
		// GROUP BY id + 1 can only read a seed column that selects id + 1, as it always has without a
		// column list, although the term can return something else there
		r.makeSureWeHaveTableInfo(ctx)
		offset = r.Seed().FindCol(ctx, semantics.RewriteDerivedTableExpression(expr.Expr, r.MyTableInfo), false)
	}
	if offset == -1 {
		panic(vterrors.VT12001("expression over recursive CTE columns: " + sqlparser.String(expr.Expr)))
	}
	return offset
}

// columnOffset returns the offset of the CTE column with this name, as renamed by a column list
func (r *RecurseCTE) columnOffset(ctx *plancontext.PlanningContext, name sqlparser.IdentifierCI) int {
	for offset, column := range r.Seed().GetColumns(ctx) {
		columnName := column.ColumnName()
		if offset < len(r.Def.Columns) {
			columnName = r.Def.Columns[offset].String()
		}
		if name.EqualString(columnName) {
			return offset
		}
	}
	return -1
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
	seed := r.Seed().AddWSColumn(ctx, offset, underRoute)
	term := r.Term().AddWSColumn(ctx, offset, underRoute)
	if seed != term {
		panic(vterrors.VT13001("CTE columns don't match"))
	}
	return seed
}

// FindCol finds a CTE column by its name. Two columns can have the same expression in the seed, and
// the term can return something else there, so other expressions are evaluated above the CTE.
func (r *RecurseCTE) FindCol(ctx *plancontext.PlanningContext, expr sqlparser.Expr, _ bool) int {
	if col, ok := expr.(*sqlparser.ColName); ok {
		return r.columnOffset(ctx, col.Name)
	}
	return -1
}

func (r *RecurseCTE) GetColumns(ctx *plancontext.PlanningContext) []*sqlparser.AliasedExpr {
	return r.Seed().GetColumns(ctx)
}

func (r *RecurseCTE) GetSelectExprs(ctx *plancontext.PlanningContext) []sqlparser.SelectExpr {
	exprs := r.Seed().GetSelectExprs(ctx)
	if r.Truncate > 0 {
		return exprs[:r.Truncate]
	}
	return exprs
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
	columns := r.Seed().GetColumns(ctx)
	for _, expr := range r.expressions() {
	outer:
		for _, lhsExpr := range expr.LeftExprs {
			_, found := r.Vars[lhsExpr.Name]
			if found {
				continue
			}

			if offset := r.columnOffset(ctx, lhsExpr.Expr.Name); offset != -1 {
				r.Vars[lhsExpr.Name] = offset
				continue outer
			}

			panic(vterrors.VT13001("couldn't find column"))
		}
	}

	if r.Distinct {
		r.planCheckCols(ctx, columns)
	}
	return r
}

// planCheckCols plans the columns that a UNION DISTINCT CTE deduplicates on, as Distinct does
func (r *RecurseCTE) planCheckCols(ctx *plancontext.PlanningContext, columns []*sqlparser.AliasedExpr) {
	if r.Truncate > 0 {
		// INSERT ... SELECT plans the offsets twice, so leave out the weight strings added the first time
		columns = columns[:r.Truncate]
	}
	r.CheckCols, r.TermCheckCols, r.TermFromCTE = nil, nil, nil
	collationEnv := ctx.VSchema.Environment().CollationEnv()
	termColumns := r.Term().GetColumns(ctx)
	r.makeSureWeHaveTableInfo(ctx)
	cteColumns := min(r.MyTableInfo.Query.GetColumnCount(), len(columns))
	for idx, col := range columns[:cteColumns] {
		typ := checkColType(ctx, col.Expr)
		var seedWs, termWs *int
		if typ.Type() == sqltypes.Null {
			// the seed leaves the column NULL, but the term can return any value there
			typ, seedWs = evalengine.NewUnknownType(), new(idx)
		} else {
			seedWs = checkColWS(ctx, r.Seed(), idx, col.Expr, typ)
		}
		if seedWs != nil {
			// the seed can have columns that the term doesn't, as for a HAVING
			r.Truncate = min(len(columns), len(termColumns))
			// The term's weight string can be in another collation and drop rows, so unless it's known to
			// match, compare the bytes, which can only keep a row too many.
			termWs = new(idx)
			switch {
			case *seedWs == idx:
			case r.passesOn(ctx, termColumns[idx].Expr, idx):
				// the previous row's weight string is copied over the term's
				termWs = new(r.Term().AddWSColumn(ctx, idx, false))
				r.TermFromCTE = append(r.TermFromCTE, idx)
			case sameTableColumn(ctx, col.Expr, termColumns[idx].Expr):
				termWs = new(r.Term().AddWSColumn(ctx, idx, false))
			}
		}
		r.CheckCols = append(r.CheckCols, engine.CheckCol{Col: idx, WsCol: seedWs, Type: typ, CollationEnv: collationEnv})
		r.TermCheckCols = append(r.TermCheckCols, engine.CheckCol{Col: idx, WsCol: termWs, Type: typ, CollationEnv: collationEnv})
	}
}

// sameTableColumn reports whether both expressions read the same column of the same table.
func sameTableColumn(ctx *plancontext.PlanningContext, a, b sqlparser.Expr) bool {
	colA, okA := a.(*sqlparser.ColName)
	colB, okB := b.(*sqlparser.ColName)
	if !okA || !okB || !colA.Name.Equal(colB.Name) {
		return false
	}
	tableA, errA := ctx.SemTable.TableInfoForExpr(colA)
	tableB, errB := ctx.SemTable.TableInfoForExpr(colB)
	if errA != nil || errB != nil {
		return false
	}
	vtable := tableA.GetVindexTable()
	return vtable != nil && vtable == tableB.GetVindexTable()
}

// passesOn reports whether the term's expression only passes on this column of the previous row.
func (r *RecurseCTE) passesOn(ctx *plancontext.PlanningContext, expr sqlparser.Expr, col int) bool {
	for _, recurseExpr := range r.expressions() {
		for _, lhsExpr := range recurseExpr.LeftExprs {
			if ctx.SemTable.EqualsExprWithDeps(expr, lhsExpr.Expr) {
				return r.Vars[lhsExpr.Name] == col
			}
		}
	}
	return false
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
