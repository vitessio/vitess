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
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
)

type (
	TupleExpr []IR
)

var (
	_ IR   = TupleExpr(nil)
	_ Expr = TupleExpr(nil)
)

func (tuple TupleExpr) IR() IR {
	return tuple
}

func (tuple TupleExpr) eval(env *ExpressionEnv) (eval, error) {
	tup := make([]eval, 0, len(tuple))
	for _, expr := range tuple {
		e, err := expr.eval(env)
		if err != nil {
			return nil, err
		}
		tup = append(tup, e)
	}
	return &evalTuple{t: tup}, nil
}

func (tuple TupleExpr) compile(c *compiler) (ctype, error) {
	for _, arg := range tuple {
		t, err := arg.compile(c)
		if err != nil {
			return ctype{}, err
		}
		c.markBoolean(arg, t)
	}
	c.asm.PackTuple(len(tuple))
	return ctype{Type: sqltypes.Tuple, Col: collationBinary}, nil
}

func (tuple TupleExpr) IsExpr() {}

func (tuple TupleExpr) Format(buf *sqlparser.TrackedBuffer) {
	tuple.format(buf)
}

func (tuple TupleExpr) FormatFast(buf *sqlparser.TrackedBuffer) {
	tuple.format(buf)
}

func (tuple TupleExpr) typeof(*ExpressionEnv) (ctype, error) {
	return ctype{Type: sqltypes.Tuple, Col: collationBinary}, nil
}

// markBoolean records on the integer at the top of the stack whether it is a
// boolean, for a comparison that only learns the types of its operands when
// it runs. Arithmetic writes its result over its left operand, so the value
// itself cannot tell.
func (c *compiler) markBoolean(expr IR, t ctype) {
	if t.Type == sqltypes.Int64 {
		_, cast := expr.(*ConvertExpr)
		c.asm.SetBoolean(1, t.Flag&flagIsBoolean != 0 && !cast)
	}
}
