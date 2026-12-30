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
	"bytes"
	"strings"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/charset"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

type EvalResult struct {
	v            eval
	collationEnv *collations.Environment
}

// Value allows for retrieval of the value we expose for public consumption.
// It will be converted to the passed in collation which is the connection
// collation and what the client expects the result to be in.
func (er EvalResult) Value(id collations.ID) sqltypes.Value {
	str, ok := er.v.(*evalBytes)
	if !ok || str.isBinary() || str.col.Collation == collations.Unknown || str.col.Collation == id {
		return resultToSQLValue(er.v)
	}

	lookup := colldata.Lookup(id)
	var err error
	var dst []byte
	if lookup != nil {
		dst, err = charset.Convert(nil, lookup.Charset(), str.bytes, colldata.Lookup(str.col.Collation).Charset())
	}
	if lookup == nil || err != nil {
		// If we can't convert, we just return what we have, but it's going
		// to be invalidly encoded. Should normally never happen as only utf8mb4
		// is really supported for the connection character set anyway and all
		// other charsets can be converted to utf8mb4.
		return sqltypes.MakeTrusted(str.SQLType(), str.bytes)
	}
	return sqltypes.MakeTrusted(str.SQLType(), dst)
}

func (er EvalResult) Collation() collations.ID {
	return evalCollation(er.v).Collation
}

func (er EvalResult) String() string {
	return er.Value(er.collationEnv.DefaultConnectionCharset()).String()
}

// TupleValues allows for retrieval of the value we expose for public consumption
func (er EvalResult) TupleValues() []sqltypes.Value {
	// TODO: Make this collation-aware
	switch v := er.v.(type) {
	case *evalTuple:
		result := make([]sqltypes.Value, 0, len(v.t))
		for _, val := range v.t {
			result = append(result, resultToSQLValue(val))
		}
		return result
	default:
		return nil
	}
}

// resultToSQLValue is evalToSQLValue, except that a bare bit literal or BITNUM
// bind variable keeps the bytes it had before parseBitNum kept MySQL's leading
// zero bytes: these results become vindex values, inserted values and IN
// lists, so changing them would move rows to other shards.
func resultToSQLValue(e eval) sqltypes.Value {
	if b, ok := e.(*evalBytes); ok && b.isBitLiteral() {
		return sqltypes.MakeTrusted(b.SQLType(), bytes.TrimLeft(b.bytes, "\x00"))
	}
	return evalToSQLValue(e)
}

func (er EvalResult) MustBoolean() bool {
	b, err := er.ToBooleanStrict()
	if err != nil {
		panic(err)
	}
	return b
}

func (er EvalResult) ToBoolean() bool {
	return evalIsTruthy(er.v) == boolTrue
}

// ToBooleanStrict is used when the casting to a boolean has to be minimally forgiving,
// such as when assigning to a system variable that is expected to be a boolean
func (er EvalResult) ToBooleanStrict() (bool, error) {
	switch v := er.v.(type) {
	case *evalInt64:
		switch v.i {
		case 0:
			return false, nil
		case 1:
			return true, nil
		default:
			return false, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "%d is not a boolean", v.i)
		}
	case *evalUint64:
		switch v.u {
		case 0:
			return false, nil
		case 1:
			return true, nil
		default:
			return false, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "%d is not a boolean", v.u)
		}
	case *evalBytes:
		switch strings.ToLower(v.string()) {
		case "on":
			return true, nil
		case "off":
			return false, nil
		default:
			return false, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "'%s' is not a boolean", v.string())
		}
	}
	return false, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "'%s' is not a boolean", er.v.ToRawBytes())
}
