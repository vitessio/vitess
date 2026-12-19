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
	"sync"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/charset"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/mysql/sqlerror"
	mysqlsqlmode "vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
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

	// Distinct retains the term-execution cap until VTGate recursion deduplicates rows.
	Distinct bool

	// ScaleWorkLimitBySeed applies only to replicated seeds newly split out of
	// a route. Existing VTGate recursion retains its 1000-term work bound.
	ScaleWorkLimitBySeed bool
}

var _ Primitive = (*RecurseCTE)(nil)

// maxRecurseDepth caps expansion levels for UNION ALL. UNION DISTINCT retains
// the existing term-execution cap until recursive results are deduplicated.
// TODO: This should be controlled with the cte_max_recursion_depth system variable.
const maxRecurseDepth = 1000

func (r *RecurseCTE) TryExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool) (*sqltypes.Result, error) {
	// Seed fields define the recursive CTE's output types, even when the outer
	// caller does not request field metadata.
	res, err := vcursor.ExecutePrimitive(ctx, r.Seed, bindVars, true)
	if err != nil {
		return nil, err
	}

	if vcursor.ExceedsMaxMemoryRows(len(res.Rows)) {
		return nil, vterrors.NewErrorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.NetPacketTooLarge, "in-memory row count exceeded allowed limit of %d", vcursor.MaxMemoryRows())
	}

	// recurseRows contains the rows used in the next recursion
	recurseRows := res.Rows
	joinVars := make(map[string]*querypb.BindVariable)
	iterations := 0
	termExecutions := 0
	termLimit := r.termExecutionLimit(len(recurseRows))
	for len(recurseRows) > 0 {
		if !r.Distinct {
			iterations++
			if iterations > maxRecurseDepth {
				return nil, vterrors.VT09030("")
			}
		}
		// copy over the results from the previous recursion
		theseRows := recurseRows
		recurseRows = nil
		for _, row := range theseRows {
			if r.Distinct {
				iterations++
				if iterations > maxRecurseDepth {
					return nil, vterrors.VT09030("")
				}
			}
			for k, col := range r.Vars {
				joinVars[k] = sqltypes.ValueBindVariable(row[col])
			}
			// check if the context is done - we might be in a long running recursion
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			termExecutions++
			if termExecutions > termLimit {
				return nil, vterrors.VT09030("")
			}
			rresult, err := vcursor.ExecutePrimitive(ctx, r.Term, combineVars(bindVars, joinVars), false)
			if err != nil {
				return nil, err
			}
			if err := r.coerceRows(vcursor, res.Fields, rresult.Rows); err != nil {
				return nil, err
			}
			if vcursor.ExceedsMaxMemoryRows(len(res.Rows) + len(rresult.Rows)) {
				return nil, vterrors.NewErrorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.NetPacketTooLarge, "in-memory row count exceeded allowed limit of %d", vcursor.MaxMemoryRows())
			}
			recurseRows = append(recurseRows, rresult.Rows...)
			res.Rows = append(res.Rows, rresult.Rows...)
		}
	}
	if !wantfields {
		res.Fields = nil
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

	// Keep the seed/next frontier and the current level within one row budget.
	// Latch callback errors so concurrent scatter chunks cannot resume delivery.
	var recurseRows []sqltypes.Row
	var currentLevelRows int
	var callbackErr error
	var memoryErr error
	var coerceErr error
	var seedFields []*querypb.Field
	inSeed := true
	collect := func(result *sqltypes.Result) error {
		mu.Lock()
		defer mu.Unlock()
		if err := ctx.Err(); err != nil {
			callbackErr = err
			return err
		}
		if memoryErr != nil {
			// Drain the active seed/term stream after a local buffer failure.
			// Returning the error here makes ScatterConn roll back earlier
			// writes in the same transaction.
			return nil
		}
		if coerceErr != nil {
			return nil
		}
		if callbackErr != nil {
			return callbackErr
		}
		if inSeed && result.Fields != nil {
			seedFields = result.Fields
		}
		if !inSeed {
			if err := r.coerceRows(vcursor, seedFields, result.Rows); err != nil {
				coerceErr = err
				return nil
			}
		}
		if vcursor.ExceedsMaxMemoryRows(currentLevelRows + len(recurseRows) + len(result.Rows)) {
			memoryErr = vterrors.NewErrorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.NetPacketTooLarge, "in-memory row count exceeded allowed limit of %d", vcursor.MaxMemoryRows())
			return nil
		}
		recurseRows = append(recurseRows, result.Rows...)
		out := result
		if !wantfields && result.Fields != nil {
			if len(result.Rows) == 0 {
				return nil
			}
			out = &sqltypes.Result{Rows: result.Rows, RowsAffected: result.RowsAffected, InsertID: result.InsertID}
		}
		callbackErr = callback(out)
		return callbackErr
	}
	err := vcursor.StreamExecutePrimitive(ctx, r.Seed, bindVars, true, collect)
	inSeed = false
	mu.Lock()
	deferredErr := memoryErr
	deferredCoerceErr := coerceErr
	mu.Unlock()
	if deferredErr != nil {
		return deferredErr
	}
	if deferredCoerceErr != nil {
		return deferredCoerceErr
	}
	if callbackErr != nil {
		return callbackErr
	}
	if err != nil {
		mu.Lock()
		defer mu.Unlock()
		if callbackErr != nil {
			return callbackErr
		}
		return err
	}
	if callbackErr != nil {
		return callbackErr
	}

	// Expand each recursion level iteratively, mirroring the buffered path. Only
	// one Term stream is active at a time: recursing inside the Term callback
	// would nest a live stream per level and exhaust the connection pool.
	joinVars := make(map[string]*querypb.BindVariable)
	iterations := 0
	// Releasing completed levels must not reset the cumulative Term budget.
	termExecutions := 0
	termLimit := r.termExecutionLimit(len(recurseRows))
	for len(recurseRows) > 0 {
		if !r.Distinct {
			iterations++
			if iterations > maxRecurseDepth {
				return vterrors.VT09030("")
			}
		}
		// copy over the results from the previous recursion
		theseRows := recurseRows
		recurseRows = nil
		currentLevelRows = len(theseRows)
		for _, row := range theseRows {
			if r.Distinct {
				iterations++
				if iterations > maxRecurseDepth {
					return vterrors.VT09030("")
				}
			}
			for k, col := range r.Vars {
				joinVars[k] = sqltypes.ValueBindVariable(row[col])
			}
			// check if the context is done - we might be in a long running recursion
			if err := ctx.Err(); err != nil {
				return err
			}
			termExecutions++
			if termExecutions > termLimit {
				return vterrors.VT09030("")
			}
			err := vcursor.StreamExecutePrimitive(ctx, r.Term, combineVars(bindVars, joinVars), false, collect)
			mu.Lock()
			deferredErr := memoryErr
			deferredCoerceErr := coerceErr
			mu.Unlock()
			if deferredErr != nil {
				return deferredErr
			}
			if deferredCoerceErr != nil {
				return deferredCoerceErr
			}
			if err != nil {
				mu.Lock()
				defer mu.Unlock()
				if callbackErr != nil {
					return callbackErr
				}
				return err
			}
		}
	}
	return nil
}

func (r *RecurseCTE) coerceRows(vcursor VCursor, fields []*querypb.Field, rows []sqltypes.Row) error {
	if len(fields) == 0 && len(rows) > 0 {
		return errWrongNumberOfColumnsInSelect
	}
	parsedSQLMode, _ := mysqlsqlmode.Parse(vcursor.SQLMode())
	strict := parsedSQLMode.Expand()&(mysqlsqlmode.StrictTransTables|mysqlsqlmode.StrictAllTables) != 0
	mode := evalengine.ParseSQLMode(vcursor.SQLMode())
	for _, row := range rows {
		if len(row) != len(fields) {
			return errWrongNumberOfColumnsInSelect
		}
		for i, value := range row {
			field := fields[i]
			coerced, err := evalengine.CoerceTo(value, evalengine.NewTypeFromField(field), mode)
			if err != nil {
				return err
			}
			coerced, err = coerceRecurseCTEWidth(vcursor, field, coerced, strict)
			if err != nil {
				return err
			}
			row[i] = coerced
		}
	}
	return nil
}

func coerceRecurseCTEWidth(vcursor VCursor, field *querypb.Field, value sqltypes.Value, strict bool) (sqltypes.Value, error) {
	if value.IsNull() || field.ColumnLength == 0 || !sqltypes.IsTextOrBinary(field.Type) {
		return value, nil
	}
	maxLength := int(field.ColumnLength)
	if sqltypes.IsText(field.Type) {
		if collation := colldata.Lookup(collations.ID(field.Charset)); collation != nil {
			maxWidth := collation.Charset().MaxWidth()
			if maxWidth > 1 {
				maxLength /= maxWidth
			}
		}
	}
	raw := value.Raw()
	length := len(raw)
	if sqltypes.IsText(field.Type) {
		if collation := colldata.Lookup(collations.ID(field.Charset)); collation != nil {
			length = charset.Length(collation.Charset(), raw)
		}
	}
	if length <= maxLength {
		return value, nil
	}
	if strict {
		return sqltypes.Value{}, sqlerror.NewSQLErrorf(sqlerror.ERDataTooLong, sqlerror.SSDataTooLong, "Data too long for column '%s' at row 1", field.Name)
	}
	if sqltypes.IsText(field.Type) {
		if collation := colldata.Lookup(collations.ID(field.Charset)); collation != nil {
			raw = charset.Slice(collation.Charset(), raw, 0, maxLength)
		} else {
			raw = raw[:maxLength]
		}
	} else {
		raw = raw[:maxLength]
	}
	vcursor.Session().RecordWarning(&querypb.QueryWarning{
		Code:    uint32(sqlerror.ERWarnDataTruncated),
		Message: "Data truncated for column '" + field.Name + "' at row 1",
	})
	return sqltypes.MakeTrusted(field.Type, raw), nil
}

// Keep work independent of memory policy and its per-query override. A newly
// split replicated seed gets the same work allowance per seed row, while the
// depth guard still caps expansion at 1000 levels.
func (r *RecurseCTE) termExecutionLimit(seedRows int) int {
	if r.ScaleWorkLimitBySeed && !r.Distinct {
		return maxRecurseDepth * max(1, seedRows)
	}
	return maxRecurseDepth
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
		"JoinVars":             orderedStringIntMap(r.Vars),
		"Distinct":             r.Distinct,
		"ScaleWorkLimitBySeed": r.ScaleWorkLimitBySeed,
	}

	return PrimitiveDescription{
		OperatorType: "RecurseCTE",
		Other:        other,
		Inputs:       nil,
	}
}
