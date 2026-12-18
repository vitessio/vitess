/*
Copyright 2020 The Vitess Authors.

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
	"strconv"
	"sync"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vthash"
)

// Distinct Primitive is used to uniqueify results
var _ Primitive = (*Distinct)(nil)

type (
	// Distinct Primitive is used to uniqueify results
	Distinct struct {
		Source    Primitive
		CheckCols []CheckCol
		Truncate  int
	}
	CheckCol struct {
		Col          int
		WsCol        *int
		Type         evalengine.Type
		CollationEnv *collations.Environment
	}
	probeTable struct {
		seenRows     map[vthash.Hash]struct{}
		checkCols    []CheckCol
		sqlmode      evalengine.SQLMode
		collationEnv *collations.Environment
		recordAs     *probeTable
	}
)

func (pt *probeTable) exists(inputRow sqltypes.Row) (sqltypes.Row, error) {
	code, err := pt.hashCodeForRow(inputRow)
	if err != nil {
		return nil, err
	}

	if _, found := pt.seenRows[code]; found {
		return nil, nil
	}

	pt.seenRows[code] = struct{}{}
	return inputRow, nil
}

// filter returns the rows not seen before. A nil probeTable keeps every row.
func (pt *probeTable) filter(rows []sqltypes.Row) ([]sqltypes.Row, error) {
	if pt == nil {
		return rows, nil
	}
	out := make([]sqltypes.Row, 0, len(rows))
	for _, row := range rows {
		newRow, err := pt.exists(row)
		if err != nil {
			return nil, err
		}
		if newRow != nil {
			out = append(out, newRow)
		}
	}
	if _, err := pt.recordAs.filter(out); err != nil {
		return nil, err
	}
	return out, nil
}

func (pt *probeTable) hashCodeForRow(inputRow sqltypes.Row) (vthash.Hash, error) {
	hasher := vthash.New()
	for i, checkCol := range pt.checkCols {
		if i >= len(inputRow) {
			return vthash.Hash{}, vterrors.VT13001("index out of range in row when creating the DISTINCT hash code")
		}
		value := inputRow[checkCol.Col]
		byBytes := checkCol.WsCol != nil && *checkCol.WsCol == checkCol.Col
		if byBytes && sqltypes.IsDateOrTime(value.Type()) {
			// a recursive CTE's term returns the previous row's date as text, which has the same bytes
			evalengine.HashRawBytes128(&hasher, value)
			continue
		}
		err := evalengine.DistinctHashcode128(&hasher, value, checkCol.Type.Collation(), checkCol.Type.Type(), pt.sqlmode, checkCol.Type.Values())
		if err == nil {
			continue
		}
		if err != evalengine.UnsupportedCollationHashError || checkCol.WsCol == nil {
			return vthash.Hash{}, err
		}
		// a value that needs a collation is compared by its weight string
		ws := inputRow[*checkCol.WsCol]
		if byBytes || (ws.IsNull() && !value.IsNull()) {
			// no weight string, or a NULL one as for DECIMAL and FLOAT, so compare the bytes
			evalengine.HashRawBytes128(&hasher, value)
			continue
		}
		if err := evalengine.NullsafeHashcode128(&hasher, ws, collations.CollationBinaryID, sqltypes.VarBinary, pt.sqlmode, nil); err != nil {
			return vthash.Hash{}, err
		}
	}
	return hasher.Sum128(), nil
}

func newProbeTable(checkCols []CheckCol, collationEnv *collations.Environment) *probeTable {
	return &probeTable{
		seenRows:     make(map[vthash.Hash]struct{}),
		checkCols:    checkCols,
		collationEnv: collationEnv,
	}
}

// TryExecute implements the Primitive interface
func (d *Distinct) TryExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool) (*sqltypes.Result, error) {
	input, err := vcursor.ExecutePrimitive(ctx, d.Source, bindVars, wantfields)
	if err != nil {
		return nil, err
	}

	result := &sqltypes.Result{
		Fields:   input.Fields,
		InsertID: input.InsertID,
	}

	pt := newProbeTable(d.CheckCols, vcursor.Environment().CollationEnv())

	for _, row := range input.Rows {
		appendRow, err := pt.exists(row)
		if err != nil {
			return nil, err
		}
		if appendRow != nil {
			result.Rows = append(result.Rows, appendRow)
		}
	}
	if d.Truncate > 0 {
		return result.Truncate(d.Truncate), nil
	}
	return result, err
}

// TryStreamExecute implements the Primitive interface
func (d *Distinct) TryStreamExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool, callback func(*sqltypes.Result) error) error {
	var mu sync.Mutex

	pt := newProbeTable(d.CheckCols, vcursor.Environment().CollationEnv())
	err := vcursor.StreamExecutePrimitive(ctx, d.Source, bindVars, wantfields, func(input *sqltypes.Result) error {
		result := &sqltypes.Result{
			Fields:   input.Fields,
			InsertID: input.InsertID,
		}
		mu.Lock()
		defer mu.Unlock()
		for _, row := range input.Rows {
			appendRow, err := pt.exists(row)
			if err != nil {
				return err
			}
			if appendRow != nil {
				result.Rows = append(result.Rows, appendRow)
			}
		}
		return callback(result.Truncate(len(d.CheckCols)))
	})

	return err
}

// GetFields implements the Primitive interface
func (d *Distinct) GetFields(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable) (*sqltypes.Result, error) {
	return d.Source.GetFields(ctx, vcursor, bindVars)
}

// NeedsTransaction implements the Primitive interface
func (d *Distinct) NeedsTransaction() bool {
	return d.Source.NeedsTransaction()
}

// Inputs implements the Primitive interface
func (d *Distinct) Inputs() ([]Primitive, []map[string]any) {
	return []Primitive{d.Source}, nil
}

func (d *Distinct) description() PrimitiveDescription {
	other := map[string]any{}

	if len(d.CheckCols) > 0 {
		other["Collations"] = checkColStrings(d.CheckCols)
	}

	if d.Truncate > 0 {
		other["ResultColumns"] = d.Truncate
	}
	return PrimitiveDescription{
		Other:        other,
		OperatorType: "Distinct",
	}
}

func checkColStrings(checkCols []CheckCol) []string {
	colls := make([]string, 0, len(checkCols))
	for _, checkCol := range checkCols {
		colls = append(colls, checkCol.String())
	}
	return colls
}

func (cc CheckCol) String() string {
	var collation string
	if cc.Type.Valid() && sqltypes.IsText(cc.Type.Type()) && cc.Type.Collation() != collations.Unknown {
		collation = ": " + cc.CollationEnv.LookupName(cc.Type.Collation())
	}

	var column string
	if cc.WsCol == nil {
		column = strconv.Itoa(cc.Col)
	} else {
		column = fmt.Sprintf("(%d:%d)", cc.Col, *cc.WsCol)
	}
	return column + collation
}
