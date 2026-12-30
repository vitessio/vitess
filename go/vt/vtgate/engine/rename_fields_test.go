/*
Copyright 2026 The Vitess Authors.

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
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
)

func TestRenameFieldsOfOneColumnReadTwice(t *testing.T) {
	newPrimitive := func() *RenameFields {
		return &RenameFields{
			Cols:    []string{"p", "q"},
			Indices: []int{0, 1},
			Input: &SimpleProjection{
				Cols:     []int{1, 1},
				ColNames: []string{"", ""},
				Input: &fakePrimitive{results: []*sqltypes.Result{
					sqltypes.MakeTestResult(sqltypes.MakeTestFields("r|n", "int64|int64"), "1|2"),
				}},
			},
		}
	}
	want := sqltypes.MakeTestResult(sqltypes.MakeTestFields("p|q", "int64|int64"), "2|2")

	qr, err := newPrimitive().TryExecute(t.Context(), &noopVCursor{}, nil, true)
	require.NoError(t, err)
	expectResult(t, qr, want)

	qr, err = wrapStreamExecute(newPrimitive(), &noopVCursor{}, nil, true)
	require.NoError(t, err)
	expectResult(t, qr, want)

	qr, err = newPrimitive().GetFields(t.Context(), &noopVCursor{}, nil)
	require.NoError(t, err)
	expectResult(t, qr, &sqltypes.Result{Fields: want.Fields})
}

func TestRenameFieldsKeepsTheFieldsOfItsInput(t *testing.T) {
	vindexFunc := &VindexFunc{Fields: sqltypes.MakeTestFields("id|keyspace_id", "varbinary|varbinary")}
	rename := &RenameFields{
		Cols:    []string{"p", "q"},
		Indices: []int{0, 1},
		Input:   vindexFunc,
	}

	qr, err := rename.GetFields(t.Context(), &noopVCursor{}, nil)
	require.NoError(t, err)
	expectResult(t, qr, &sqltypes.Result{Fields: sqltypes.MakeTestFields("p|q", "varbinary|varbinary")})
	expectResult(t, &sqltypes.Result{Fields: vindexFunc.Fields}, &sqltypes.Result{Fields: sqltypes.MakeTestFields("id|keyspace_id", "varbinary|varbinary")})
}
