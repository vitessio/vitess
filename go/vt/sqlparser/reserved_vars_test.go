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

package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	querypb "vitess.io/vitess/go/vt/proto/query"
)

// TestNormalizeColumnWithInternalBindName checks that a literal does not share a
// bind variable with a value that VTGate sets itself, when the column that the
// literal is compared with has the name of that bind variable.
func TestNormalizeColumnWithInternalBindName(t *testing.T) {
	tests := []struct {
		in, out, literal string
	}{{
		in:      "select id from t where __vtudva = 5 and id = @a",
		out:     "select id from t where __vtudva = :___vtudva /* INT64 */ and id = :__vtudva",
		literal: "___vtudva",
	}, {
		in:      "select id from t where id = @a and __vtudva = 5",
		out:     "select id from t where id = :__vtudva and __vtudva = :___vtudva /* INT64 */",
		literal: "___vtudva",
	}, {
		in:      "select id from __vtudv where __vtudv.a = 5 and id = @_a",
		out:     "select id from __vtudv where __vtudv.a = :___vtudv_a /* INT64 */ and id = :__vtudv_a",
		literal: "___vtudv_a",
	}, {
		in:      "select id from t where __vtfrows = 5 and id = found_rows()",
		out:     "select id from t where __vtfrows = :___vtfrows /* INT64 */ and id = :__vtfrows",
		literal: "___vtfrows",
	}, {
		in:      "select id from t where __lastInsertId = 5 and id = last_insert_id()",
		out:     "select id from t where __lastInsertId = :___lastInsertId /* INT64 */ and id = :__lastInsertId",
		literal: "___lastInsertId",
	}, {
		in:      "select id from t where __vtautocommit = 5 and id = @@autocommit",
		out:     "select id from t where __vtautocommit = :___vtautocommit /* INT64 */ and id = :__vtautocommit",
		literal: "___vtautocommit",
	}, {
		in:      "select id from t where __upper_limit = 5",
		out:     "select id from t where __upper_limit = :___upper_limit /* INT64 */",
		literal: "___upper_limit",
	}, {
		in:      "select id from t where __vals = 5",
		out:     "select id from t where __vals = :___vals /* INT64 */",
		literal: "___vals",
	}, {
		in:      "select id from t where __vals1 = 5",
		out:     "select id from t where __vals1 = :___vals1 /* INT64 */",
		literal: "___vals1",
	}, {
		in:      "select id from t where __seq0 = 5",
		out:     "select id from t where __seq0 = :___seq0 /* INT64 */",
		literal: "___seq0",
	}, {
		in:      "select id from t where dml_vals = 5",
		out:     "select id from t where dml_vals = :_dml_vals /* INT64 */",
		literal: "_dml_vals",
	}, {
		// Only the names that VTGate uses change.
		in:      "select id from t where __values = 5",
		out:     "select id from t where __values = :__values /* INT64 */",
		literal: "__values",
	}}
	parser := NewTestParser()
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			stmt, known, err := parser.Parse2(tc.in)
			require.NoError(t, err)
			bindVars := map[string]*querypb.BindVariable{}
			out, err := Normalize(stmt, NewReservedVars("vtg", known), bindVars, true, "ks", 0, "", map[string]string{}, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, tc.out, String(out.AST))
			require.Contains(t, bindVars, tc.literal)
			assert.Equal(t, "5", string(bindVars[tc.literal].Value))
		})
	}
}
