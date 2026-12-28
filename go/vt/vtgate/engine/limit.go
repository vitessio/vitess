/*
Copyright 2019 The Vitess Authors.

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
	"io"
	"math"
	"strconv"
	"sync"

	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtgate/evalengine"

	"vitess.io/vitess/go/sqltypes"

	querypb "vitess.io/vitess/go/vt/proto/query"
)

var _ Primitive = (*Limit)(nil)

// Limit performs the LIMIT operation, restricting the number of rows returned.
type Limit struct {
	// Count specifies the maximum number of rows to return.
	Count evalengine.Expr

	// Offset specifies the number of rows to skip before returning results.
	Offset evalengine.Expr

	// RequireCompleteInput determines if all input rows must be fully retrieved.
	// - If true, all Result structs are passed through, and the total rows are limited.
	// - If false, Limit returns io.EOF once the limit is reached in streaming mode,
	//   signaling the tablet to stop sending data.
	RequireCompleteInput bool

	// Input provides the input rows.
	Input Primitive
}

var UpperLimitStr = "__upper_limit"

// TryExecute satisfies the Primitive interface.
func (l *Limit) TryExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool) (*sqltypes.Result, error) {
	input, count, offset, upper, bindVars, _, err := l.resolve(ctx, vcursor, bindVars)
	if err != nil {
		return nil, err
	}

	result, err := vcursor.ExecutePrimitive(ctx, input, bindVars, wantfields)
	if err != nil {
		return nil, err
	}

	if count == 0 {
		result.Rows = nil
		return result, nil
	}

	// There are more rows in the response than limit + offset
	if upper <= uint64(len(result.Rows)) {
		result.Rows = result.Rows[int(offset):int(upper)]
		return result, nil
	}
	// Remove extra rows from response
	if offset <= uint64(len(result.Rows)) {
		result.Rows = result.Rows[int(offset):]
		return result, nil
	}
	// offset is beyond the result set
	result.Rows = nil
	return result, nil
}

// TryStreamExecute satisfies the Primitive interface.
func (l *Limit) TryStreamExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool, callback func(*sqltypes.Result) error) error {
	input, count, offset, _, bindVars, requireCompleteInput, err := l.resolve(ctx, vcursor, bindVars)
	if err != nil {
		return err
	}
	mustRetrieveAll := requireCompleteInput || vcursor.Session().InTransaction()

	var mu sync.Mutex
	err = vcursor.StreamExecutePrimitive(ctx, input, bindVars, wantfields, func(qr *sqltypes.Result) error {
		mu.Lock()
		defer mu.Unlock()

		// Handle count == 0 before offset so a zero limit returns no rows without
		// slicing or scanning past an offset.
		if count == 0 {
			// If count is zero, we've fetched everything we need.
			if !wantfields && !mustRetrieveAll {
				return io.EOF
			}
			if len(qr.Fields) > 0 {
				wantfields = false
			}

			// If we require the complete input, or we are in a transaction, we cannot return io.EOF early.
			// Instead, we return empty results as needed until input ends.
			qr.Rows = nil
			return callback(qr)
		}

		inputSize := uint64(len(qr.Rows))
		// If we still need to skip `offset` rows before returning any to the client:
		if offset > 0 {
			if inputSize <= offset {
				// not enough to return anything yet, but we still want to pass on metadata such as last_insert_id
				offset -= inputSize
				if !wantfields && !mustRetrieveAll {
					return nil
				}
				if len(qr.Fields) > 0 {
					wantfields = false
				}
				qr.Rows = nil
				return callback(qr)
			}
			// Skip `offset` rows from this batch and reset offset to 0.
			qr.Rows = qr.Rows[int(offset):]
			offset = 0
		}

		if len(qr.Fields) > 0 {
			wantfields = false
		}

		// reduce count till 0.
		resultSize := uint64(len(qr.Rows))
		if count > resultSize {
			count -= resultSize
			return callback(qr)
		}

		qr.Rows = qr.Rows[:int(count)]
		count = 0
		if err := callback(qr); err != nil {
			return err
		}

		// If we required complete input or are in a transaction, we must not exit early.
		// We'll return empty batches until the input is done.
		if mustRetrieveAll {
			return nil
		}

		return io.EOF
	})

	if err == io.EOF {
		return nil
	}
	if err != nil {
		return err
	}
	return nil
}

// GetFields implements the Primitive interface.
func (l *Limit) GetFields(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable) (*sqltypes.Result, error) {
	return l.Input.GetFields(ctx, vcursor, bindVars)
}

// Inputs returns the input to limit
func (l *Limit) Inputs() ([]Primitive, []map[string]any) {
	return []Primitive{l.Input}, nil
}

// NeedsTransaction implements the Primitive interface.
func (l *Limit) NeedsTransaction() bool {
	return l.Input.NeedsTransaction()
}

func (l *Limit) getCountAndOffset(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable) (count uint64, offset uint64, err error) {
	env := evalengine.NewExpressionEnv(ctx, bindVars, vcursor)
	count, err = getIntFrom(env, vcursor, l.Count)
	if err != nil {
		return
	}
	offset, err = getIntFrom(env, vcursor, l.Offset)
	if err != nil {
		return
	}
	return
}

// resolve folds stacked *Limit primitives starting at l into one effective
// input, count, offset, upper limit, copied bindVars (with __upper_limit set),
// and RequireCompleteInput flag.
func (l *Limit) resolve(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable) (
	input Primitive,
	count uint64,
	offset uint64,
	upper uint64,
	bv map[string]*querypb.BindVariable,
	requireCompleteInput bool,
	err error,
) {
	count, offset, err = l.getCountAndOffset(ctx, vcursor, bindVars)
	if err != nil {
		return nil, 0, 0, 0, nil, false, err
	}
	bv = copyBindVars(bindVars)
	input = l.Input
	requireCompleteInput = l.RequireCompleteInput
	for {
		upper = upperLimit(count, offset)
		bv[UpperLimitStr] = sqltypes.Uint64BindVariable(upper)
		inner, ok := input.(*Limit)
		if !ok {
			return input, count, offset, upper, bv, requireCompleteInput, nil
		}
		innerCount, innerOffset, err := inner.getCountAndOffset(ctx, vcursor, bv)
		if err != nil {
			return nil, 0, 0, 0, nil, false, err
		}
		count = min(count, innerCount-min(innerCount, offset))
		offset = saturatingAdd(offset, innerOffset)
		requireCompleteInput = requireCompleteInput || inner.RequireCompleteInput
		input = inner.Input
	}
}

func saturatingAdd(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// upperLimit returns the number of rows the input has to return so that the
// offset can be applied in memory: 0 when count is 0, otherwise count + offset
// saturated at math.MaxUint64.
func upperLimit(count, offset uint64) uint64 {
	if count == 0 {
		return 0
	}
	return saturatingAdd(count, offset)
}

func getIntFrom(env *evalengine.ExpressionEnv, vcursor VCursor, expr evalengine.Expr) (uint64, error) {
	if expr == nil {
		return 0, nil
	}
	evalResult, err := env.Evaluate(expr)
	if err != nil {
		return 0, err
	}
	value := evalResult.Value(vcursor.ConnCollation())
	if value.IsNull() {
		return 0, nil
	}

	if !value.IsIntegral() {
		return 0, sqltypes.ErrIncompatibleTypeCast
	}

	return limitValue(value)
}

// limitValue converts an integral LIMIT or OFFSET value to a uint64, matching
// MySQL's range of 0 through 18446744073709551615.
func limitValue(value sqltypes.Value) (uint64, error) {
	count, err := strconv.ParseUint(value.RawStr(), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("requested limit is out of range: %v", value.RawStr())
	}
	return count, nil
}

func (l *Limit) description() PrimitiveDescription {
	other := map[string]any{}

	if l.Count != nil {
		other["Count"] = sqlparser.String(l.Count)
	}
	if l.Offset != nil {
		other["Offset"] = sqlparser.String(l.Offset)
	}
	if l.RequireCompleteInput {
		other["RequireCompleteInput"] = true
	}

	return PrimitiveDescription{
		OperatorType: "Limit",
		Other:        other,
	}
}
