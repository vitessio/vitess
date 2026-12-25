/*
Copyright 2023 The Vitess Authors.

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

package evalengine

import (
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
)

type (
	Column struct {
		Offset    int
		Type      sqltypes.Type
		Size      int32
		Scale     int32
		Collation collations.TypedCollation
		Original  sqlparser.Expr
		Nullable  bool
		pushed    bool           // For a pushed constant
		boolean   bool           // For a pushed boolean, which the column holds as an integer
		Values    *EnumSetValues // For ENUM and SET types

		// dynamicTypeOffset is set when the type of this column cannot be calculated
		// at translation time. Since expressions with dynamic types cannot be compiled ahead of time,
		// compilation will be delayed until the expression is first executed with the bind variables
		// sent by the user. See: UntypedExpr
		dynamicTypeOffset int
	}
)

var (
	_ IR   = (*Column)(nil)
	_ Expr = (*Column)(nil)
)

func (c *Column) IR() IR {
	return c
}

func (c *Column) IsExpr() {}

// eval implements the expression interface
func (c *Column) eval(env *ExpressionEnv) (eval, error) {
	e, err := valueToEval(env.Row[c.Offset], c.Collation, c.Values)
	if c.boolean {
		if i, ok := e.(*evalInt64); ok {
			return newEvalBool(i.i != 0), nil
		}
	}
	return e, err
}

func (c *Column) typeof(env *ExpressionEnv) (ctype, error) {
	if c.typed() {
		var nullable typeFlag
		if c.Nullable {
			nullable = flagNullable
		}
		return ctype{Type: c.Type, Size: c.Size, Scale: c.Scale, Flag: nullable, Col: c.Collation, Values: c.Values}, nil
	}
	if c.Offset < len(env.Fields) {
		field := env.Fields[c.Offset]

		var f typeFlag
		if field.Flags&uint32(querypb.MySqlFlag_NOT_NULL_FLAG) == 0 {
			f = flagNullable
		}

		return ctype{
			Type:  field.Type,
			Col:   typedCoercionCollation(field.Type, collations.ID(field.Charset)),
			Flag:  f,
			Size:  int32(field.ColumnLength),
			Scale: int32(field.Decimals),
		}, nil
	}
	if c.Offset < len(env.Row) {
		value := env.Row[c.Offset]
		return ctype{Type: value.Type(), Flag: 0, Col: c.Collation, Values: c.Values}, nil
	}
	return ctype{}, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "no column at offset %d", c.Offset)
}

func (column *Column) compile(c *compiler) (ctype, error) {
	var typ ctype

	if column.typed() {
		typ.Type = column.Type
		typ.Col = column.Collation
		if column.Nullable {
			typ.Flag = flagNullable
		}
		typ.Size = column.Size
		typ.Scale = column.Scale
		typ.Values = column.Values
	} else if c.dynamicTypes != nil {
		typ = c.dynamicTypes[column.dynamicTypeOffset]
	} else if c.typeEnv != nil {
		t, err := column.typeof(c.typeEnv)
		if err != nil {
			return ctype{}, err
		}
		typ = t
	} else if c.probe != nil {
		return ctype{}, errProbeUntyped
	} else {
		return ctype{}, c.unsupported(column)
	}

	if (c.typeEnv != nil || c.probe != nil) && colldata.Lookup(typ.Col.Collation) == nil {
		// Only the class is wanted, which no character set decides.
		typ.Col.Collation = collations.CollationForType(typ.Type, c.collation)
	}
	if typ.Col.Collation != collations.CollationBinaryID {
		typ.Col.Repertoire = collations.RepertoireUnicode
	}

	switch tt := typ.Type; {
	case sqltypes.IsSigned(tt):
		c.asm.PushColumn_i(column.Offset)
		typ.Type = sqltypes.Int64
	case sqltypes.IsUnsigned(tt):
		c.asm.PushColumn_u(column.Offset)
		typ.Type = sqltypes.Uint64
	case sqltypes.IsFloat(tt):
		c.asm.PushColumn_f(column.Offset)
		typ.Type = sqltypes.Float64
	case sqltypes.IsDecimal(tt):
		c.asm.PushColumn_d(column.Offset)
	case tt == sqltypes.Enum:
		c.asm.PushColumn_enum(column.Offset, column.Values)
	case tt == sqltypes.Set:
		c.asm.PushColumn_set(column.Offset, column.Values)
	case sqltypes.IsText(tt):
		switch tt {
		case sqltypes.HexNum:
			c.asm.PushColumn_hexnum(column.Offset)
			typ.Type = sqltypes.VarBinary
		case sqltypes.HexVal:
			c.asm.PushColumn_hexval(column.Offset)
			typ.Type = sqltypes.VarBinary
		default:
			c.asm.PushColumn_text(column.Offset, typ.Col)
			typ.Type = sqltypes.VarChar
		}
	case sqltypes.IsBinary(tt):
		c.asm.PushColumn_bin(column.Offset)
		typ.Type = sqltypes.VarBinary
	case sqltypes.IsNull(tt):
		c.asm.PushNull()
	case tt == sqltypes.TypeJSON:
		c.asm.PushColumn_json(column.Offset)
	case tt == sqltypes.Datetime:
		c.asm.PushColumn_datetime(column.Offset)
	case tt == sqltypes.Timestamp:
		c.asm.PushColumn_timestamp(column.Offset)
	case tt == sqltypes.Date:
		c.asm.PushColumn_date(column.Offset)
	case tt == sqltypes.Time:
		c.asm.PushColumn_time(column.Offset)
	case tt == sqltypes.Vector:
		c.asm.PushColumn_vector(column.Offset)
	default:
		return ctype{}, vterrors.Errorf(vtrpc.Code_UNIMPLEMENTED, "Type is not supported: %s", tt)
	}

	return typ, nil
}

func (column *Column) typed() bool {
	return column.Type >= 0
}
