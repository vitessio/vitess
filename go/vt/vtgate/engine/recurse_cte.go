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
	"fmt"
	"maps"
	"slices"
	"sync"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vterrors"
)

// RecurseCTE is used to represent recursive CTEs
// Seed is used to represent the non-recursive part that initializes the result set.
// It's result are then used to start the recursion on the Term side
// The values being sent to the Term side are stored in the Vars map -
// the key is the bindvar name and the value is the index of the column in the recursive result
// CheckCols are the columns of a UNION DISTINCT - a row is then only returned, and recursed on, the first time it is seen
// CarriedCols are the columns that the Term of a UNION DISTINCT only copies from the row it recurses on -
// the key is the index of the column and the value is the index of the one it copies
type RecurseCTE struct {
	Seed, Term Primitive

	Vars map[string]int

	CheckCols   []CheckCol
	CarriedCols map[int]int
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
	seen := r.newSeenRows(vcursor)
	res, err = r.dropSeenRows(seen, nil, res)
	if err != nil {
		return nil, err
	}

	// recurseRows contains the rows used in the next recursion
	recurseRows := res.Rows
	joinVars := make(map[string]*querypb.BindVariable)
	loops := 0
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
			rresult, err = r.dropSeenRows(seen, row, rresult)
			if err != nil {
				return nil, err
			}
			recurseRows = append(recurseRows, rresult.Rows...)
			res.Rows = append(res.Rows, rresult.Rows...)
		}
	}
	return res, nil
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
	seen := r.newSeenRows(vcursor)

	// Stream the seed, emitting its rows and collecting them to drive the first
	// recursion level.
	var recurseRows []sqltypes.Row
	err := vcursor.StreamExecutePrimitive(ctx, r.Seed, bindVars, wantfields, func(result *sqltypes.Result) error {
		mu.Lock()
		defer mu.Unlock()
		result, err := r.dropSeenRows(seen, nil, result)
		if err != nil {
			return err
		}
		recurseRows = append(recurseRows, result.Rows...)
		return callback(result)
	})
	if err != nil {
		return err
	}

	// Expand each recursion level iteratively, mirroring the buffered path. Only
	// one Term stream is active at a time: recursing inside the Term callback
	// would nest a live stream per level and exhaust the connection pool.
	joinVars := make(map[string]*querypb.BindVariable)
	loops := 0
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
				result, err := r.dropSeenRows(seen, row, result)
				if err != nil {
					return err
				}
				recurseRows = append(recurseRows, result.Rows...)
				return callback(result)
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// newSeenRows returns the table of the rows returned so far, or nil if duplicates are kept.
func (r *RecurseCTE) newSeenRows(vcursor VCursor) *probeTable {
	if len(r.CheckCols) == 0 {
		return nil
	}
	return newProbeTable(r.CheckCols, vcursor.Environment().CollationEnv())
}

// dropSeenRows returns result without the rows that are in seen, and adds the others to it.
// from is the row that the Term recursed on, or nil for the rows of the Seed.
func (r *RecurseCTE) dropSeenRows(seen *probeTable, from sqltypes.Row, result *sqltypes.Result) (*sqltypes.Result, error) {
	if seen == nil {
		return result, nil
	}
	unseen := result.Metadata()
	for _, row := range result.Rows {
		if from != nil && len(r.CarriedCols) > 0 {
			// MySQL returns a bind variable with the type of its literal
			row = slices.Clone(row)
			for col, fromCol := range r.CarriedCols {
				row[col] = from[fromCol]
			}
		}
		for _, checkCol := range r.CheckCols {
			// MySQL stores a value as the type of its column before comparing it. The row here keeps
			// the value as it is, so it has to be one that compares the same way without that.
			if value := row[checkCol.Col]; !value.IsNull() && RecurseCTEKind(value.Type()) != RecurseCTEKind(checkCol.Type.Type()) {
				return nil, vterrors.VT12001(fmt.Sprintf("cross-shard recursive CTE with UNION DISTINCT and a value of type %v in column %d of type %v", value.Type(), checkCol.Col+1, checkCol.Type.Type()))
			}
		}
		row, err := seen.exists(row)
		if err != nil {
			return nil, err
		}
		if row != nil {
			unseen.Rows = append(unseen.Rows, row)
		}
	}
	return unseen, nil
}

// RecurseCTEKind returns the type that stands for t and the other types whose values are
// compared with those of t as they arrive. It is Unknown for a type that the rows of a UNION
// DISTINCT recursive CTE cannot be compared by.
func RecurseCTEKind(t sqltypes.Type) sqltypes.Type {
	switch t {
	case sqltypes.Int8, sqltypes.Int16, sqltypes.Int24, sqltypes.Int32, sqltypes.Int64,
		sqltypes.Uint8, sqltypes.Uint16, sqltypes.Uint24, sqltypes.Uint32, sqltypes.Uint64, sqltypes.Year:
		return sqltypes.Int64
	case sqltypes.Char, sqltypes.VarChar, sqltypes.Text:
		return sqltypes.VarChar
	case sqltypes.Binary, sqltypes.VarBinary, sqltypes.Blob:
		return sqltypes.VarBinary
	case sqltypes.Datetime, sqltypes.Timestamp:
		return sqltypes.Datetime
	case sqltypes.Float64, sqltypes.Decimal, sqltypes.Date, sqltypes.Time:
		// not Float32: MySQL sends it with six digits, so two values can arrive as one
		return t
	}
	return sqltypes.Unknown
}

func (r *RecurseCTE) GetFields(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable) (*sqltypes.Result, error) {
	return r.Seed.GetFields(ctx, vcursor, bindVars)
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
		colls := make([]string, 0, len(r.CheckCols))
		for _, checkCol := range r.CheckCols {
			colls = append(colls, checkCol.String())
		}
		other["Collations"] = colls
	}
	if len(r.CarriedCols) > 0 {
		other["CarriedColumns"] = maps.Clone(r.CarriedCols)
	}

	return PrimitiveDescription{
		OperatorType: "RecurseCTE",
		Other:        other,
		Inputs:       nil,
	}
}
