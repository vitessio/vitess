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

package engine

import (
	"context"
	"slices"
	"sync"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

// RecurseCTE is used to represent recursive CTEs
// Seed is used to represent the non-recursive part that initializes the result set.
// It's result are then used to start the recursion on the Term side
// The values being sent to the Term side are stored in the Vars map -
// the key is the bindvar name and the value is the index of the column in the recursive result
type RecurseCTE struct {
	Seed, Term Primitive

	Vars map[string]int

	// CheckCols is set for UNION DISTINCT, to discard rows already produced. It has the CTE's columns
	// in order. TermCheckCols is the same for the term, whose weight strings can be at other offsets.
	CheckCols     []CheckCol
	TermCheckCols []CheckCol

	// Truncate drops the weight strings that were only needed for the deduplication.
	Truncate int

	// TermFromCTE has the columns that the term only passes on from the previous row. Each of them
	// has a weight string on both sides.
	TermFromCTE []int
}

var _ Primitive = (*RecurseCTE)(nil)

// maxRecurseDepth caps the number of recursion iterations before we abort.
// TODO: This should be controlled with the cte_max_recursion_depth system variable.
const maxRecurseDepth = 1000

func (r *RecurseCTE) TryExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool) (*sqltypes.Result, error) {
	res, err := vcursor.ExecutePrimitive(ctx, r.Seed, bindVars, wantfields)
	if err != nil {
		return nil, err
	}

	seed, term := r.newProbeTables(vcursor)
	res.Rows, err = seed.filter(res.Rows)
	if err != nil {
		return nil, err
	}

	// recurseRows contains the rows used in the next recursion
	recurseRows := res.Rows
	joinVars := make(map[string]*querypb.BindVariable)
	loops := 0
	parentCols := r.CheckCols
	for len(recurseRows) > 0 {
		// copy over the results from the previous recursion
		theseRows := recurseRows
		recurseRows = nil
		for _, row := range theseRows {
			for k, col := range r.Vars {
				joinVars[k] = sqltypes.ValueBindVariable(row[col])
			}
			// check if the context is done - we might be in a long running recursion
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			loops++
			if loops > maxRecurseDepth {
				return nil, vterrors.VT09030("")
			}
			rresult, err := vcursor.ExecutePrimitive(ctx, r.Term, combineVars(bindVars, joinVars), false)
			if err != nil {
				return nil, err
			}
			r.copyFromParent(rresult.Rows, row, parentCols)
			if err := r.store(rresult.Rows); err != nil {
				return nil, err
			}
			newRows, err := term.filter(rresult.Rows)
			if err != nil {
				return nil, err
			}
			recurseRows = append(recurseRows, newRows...)
			res.Rows = append(res.Rows, newRows...)
		}
		parentCols = r.TermCheckCols
	}
	return r.truncate(res), nil
}

func (r *RecurseCTE) TryStreamExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool, callback func(*sqltypes.Result) error) error {
	if vcursor.Session().InTransaction() {
		res, err := r.TryExecute(ctx, vcursor, bindVars, wantfields)
		if err != nil {
			return err
		}
		return callback(res)
	}

	// A scatter source delivers its result chunks concurrently, one goroutine
	// per shard, so both the shared frontier and the downstream callback must be
	// serialized.
	var mu sync.Mutex
	var recurseRows []sqltypes.Row
	seed, term := r.newProbeTables(vcursor)
	// emit returns the rows not seen before, and keeps them for the next level. The caller holds mu.
	emit := func(pt *probeTable, result *sqltypes.Result) error {
		if pt != nil {
			rows, err := pt.filter(result.Rows)
			if err != nil {
				return err
			}
			result = &sqltypes.Result{Fields: result.Fields, Rows: rows}
		}
		recurseRows = append(recurseRows, result.Rows...)
		return callback(r.truncate(result))
	}

	// Stream the seed, emitting its rows and collecting them to drive the first
	// recursion level.
	err := vcursor.StreamExecutePrimitive(ctx, r.Seed, bindVars, wantfields, func(result *sqltypes.Result) error {
		mu.Lock()
		defer mu.Unlock()
		return emit(seed, result)
	})
	if err != nil {
		return err
	}

	// Expand each recursion level iteratively, mirroring the buffered path. Only
	// one Term stream is active at a time: recursing inside the Term callback
	// would nest a live stream per level and exhaust the connection pool.
	joinVars := make(map[string]*querypb.BindVariable)
	loops := 0
	parentCols := r.CheckCols
	for len(recurseRows) > 0 {
		// copy over the results from the previous recursion
		theseRows := recurseRows
		recurseRows = nil
		for _, row := range theseRows {
			for k, col := range r.Vars {
				joinVars[k] = sqltypes.ValueBindVariable(row[col])
			}
			// check if the context is done - we might be in a long running recursion
			if err := ctx.Err(); err != nil {
				return err
			}
			loops++
			if loops > maxRecurseDepth {
				return vterrors.VT09030("")
			}
			err := vcursor.StreamExecutePrimitive(ctx, r.Term, combineVars(bindVars, joinVars), false, func(result *sqltypes.Result) error {
				mu.Lock()
				defer mu.Unlock()
				r.copyFromParent(result.Rows, row, parentCols)
				if err := r.store(result.Rows); err != nil {
					return err
				}
				return emit(term, result)
			})
			if err != nil {
				return err
			}
		}
		parentCols = r.TermCheckCols
	}
	return nil
}

// newProbeTables returns the tables for the seed and the term, which share the rows seen. Both are
// nil for UNION ALL.
func (r *RecurseCTE) newProbeTables(vcursor VCursor) (seed, term *probeTable) {
	if len(r.CheckCols) == 0 {
		return nil, nil
	}
	collationEnv := vcursor.Environment().CollationEnv()
	seed = newProbeTable(r.CheckCols, collationEnv)
	term = newProbeTable(r.TermCheckCols, collationEnv)
	term.seenRows = seed.seenRows

	// A term column compared by its bytes never matches a seed row compared by its weight string,
	// so the seed's rows are also recorded by their bytes there, to catch a term row repeating one.
	asTerm := slices.Clone(r.CheckCols)
	byBytes := false
	for i, checkCol := range r.TermCheckCols {
		if checkCol.WsCol != nil && *checkCol.WsCol == checkCol.Col {
			asTerm[i] = checkCol
			byBytes = true
		}
	}
	if byBytes {
		seed.recordAs = newProbeTable(asTerm, collationEnv)
		seed.recordAs.seenRows = seed.seenRows
	}
	return seed, term
}

// copyFromParent takes the columns that the term only passes on, and their weight strings, from the
// parent row. MySQL returns a DATE or an ENUM in a bind variable as text, and its weight string in the
// connection's collation instead of the column's.
func (r *RecurseCTE) copyFromParent(rows []sqltypes.Row, parent sqltypes.Row, parentCols []CheckCol) {
	for _, col := range r.TermFromCTE {
		termWs, parentWs := *r.TermCheckCols[col].WsCol, *parentCols[col].WsCol
		for _, row := range rows {
			row[col], row[termWs] = parent[col], parent[parentWs]
		}
	}
}

// store converts the term's values under an integer column as MySQL stores them, so 1.5 becomes 2. An
// integer is kept as it is, also out of the column's range, and a DECIMAL column's scale isn't applied.
func (r *RecurseCTE) store(rows []sqltypes.Row) error {
	for _, checkCol := range r.TermCheckCols {
		// sqltypes.Unknown has all the flag bits set, so it also looks integral
		typ := checkCol.Type.Type()
		if typ == sqltypes.Unknown || !sqltypes.IsIntegral(typ) {
			continue
		}
		for _, row := range rows {
			if v := row[checkCol.Col]; !v.IsNull() && !v.IsIntegral() {
				stored, err := evalengine.CastToIntegral(v, typ)
				if err != nil {
					return err
				}
				row[checkCol.Col] = stored
			}
		}
	}
	return nil
}

// truncate drops the columns that were only needed for the deduplication
func (r *RecurseCTE) truncate(res *sqltypes.Result) *sqltypes.Result {
	if r.Truncate == 0 {
		return res
	}
	return res.Truncate(r.Truncate)
}

func (r *RecurseCTE) GetFields(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable) (*sqltypes.Result, error) {
	res, err := r.Seed.GetFields(ctx, vcursor, bindVars)
	if err != nil {
		return nil, err
	}
	return r.truncate(res), nil
}

func (r *RecurseCTE) NeedsTransaction() bool {
	return r.Seed.NeedsTransaction() || r.Term.NeedsTransaction()
}

func (r *RecurseCTE) Inputs() ([]Primitive, []map[string]any) {
	return []Primitive{r.Seed, r.Term}, nil
}

func (r *RecurseCTE) description() PrimitiveDescription {
	other := map[string]any{
		"JoinVars": orderedStringIntMap(r.Vars),
	}
	if len(r.CheckCols) > 0 {
		other["Collations"] = checkColStrings(r.CheckCols)
	}
	if len(r.TermCheckCols) > 0 {
		other["TermCollations"] = checkColStrings(r.TermCheckCols)
	}
	if r.Truncate > 0 {
		other["ResultColumns"] = r.Truncate
	}
	if len(r.TermFromCTE) > 0 {
		other["TermFromCTE"] = r.TermFromCTE
	}

	return PrimitiveDescription{
		OperatorType: "RecurseCTE",
		Other:        other,
		Inputs:       nil,
	}
}
