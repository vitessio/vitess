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

func (pt *probeTable) hashCodeForRow(inputRow sqltypes.Row) (vthash.Hash, error) {
	hasher := vthash.New()
	for i, checkCol := range pt.checkCols {
		if i >= len(inputRow) {
			return vthash.Hash{}, vterrors.VT13001("index out of range in row when creating the DISTINCT hash code")
		}
		col := inputRow[checkCol.Col]
		if checkCol.Type.Type() == sqltypes.Unknown && !col.IsNull() {
			// the unknown type would be hashed as a float, so the column takes a type from its first value
			checkCol.Type = evalengine.NewType(distinctType(col.Type()), checkCol.Type.Collation())
			pt.checkCols[i] = checkCol
		}
		err := evalengine.NullsafeHashcode128(&hasher, col, checkCol.Type.Collation(), checkCol.Type.Type(), pt.sqlmode, checkCol.Type.Values())
		if err == evalengine.UnsupportedCollationHashError && checkCol.WsCol != nil {
			// a number or a date that a UNION made text of has no weight string, or not that of its text
			if ws := inputRow[*checkCol.WsCol]; !ws.IsNull() && !comparesAsWritten(col) {
				// a weight string can have the bytes of another text, that of U+3131 is 11 in utf8mb4_general_ci
				hasher.Write8(1)
				col = ws
			}
			err = evalengine.NullsafeHashcode128(&hasher, col, collations.CollationBinaryID, sqltypes.VarBinary, pt.sqlmode, nil)
		}
		if err != nil {
			return vthash.Hash{}, err
		}
	}
	return hasher.Sum128(), nil
}

// distinctType returns the type to hash a column of unknown type by when its first value is of type typ.
// It is wide enough for the later values, a join can return an integer in one row and a decimal in the next.
func distinctType(typ sqltypes.Type) sqltypes.Type {
	switch {
	case sqltypes.IsIntegral(typ):
		return sqltypes.Decimal
	case typ == sqltypes.Date:
		return sqltypes.Datetime
	case typ == sqltypes.Bit, typ == sqltypes.Geometry, typ == sqltypes.Vector:
		return sqltypes.VarBinary
	}
	return typ
}

// comparesAsWritten returns whether v is written as MySQL writes a decimal, a date or a time. No collation holds
// two different texts of these characters equal, unless they differ by trailing spaces, so it can be compared with
// the text that a UNION made of such a value.
func comparesAsWritten(v sqltypes.Value) bool {
	for _, c := range v.Raw() {
		if (c < '0' || c > '9') && c != '-' && c != '.' && c != ':' && c != ' ' {
			return false
		}
	}
	return true
}

func newProbeTable(checkCols []CheckCol, collationEnv *collations.Environment) *probeTable {
	cols := make([]CheckCol, len(checkCols))
	copy(cols, checkCols)
	return &probeTable{
		seenRows:     make(map[vthash.Hash]struct{}),
		checkCols:    cols,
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
		colls := make([]string, 0, len(d.CheckCols))
		for _, checkCol := range d.CheckCols {
			colls = append(colls, checkCol.String())
		}
		other["Collations"] = colls
	}

	if d.Truncate > 0 {
		other["ResultColumns"] = d.Truncate
	}
	return PrimitiveDescription{
		Other:        other,
		OperatorType: "Distinct",
	}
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
