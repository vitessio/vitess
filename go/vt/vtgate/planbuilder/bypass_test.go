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

package planbuilder

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/sqlparser"
)

// TestLockFunctionsOnly: a SELECT of lock functions only from dual is one
// whatever its LIMIT, which the normalizer turns into a bind variable. A
// SELECT from a table is not.
func TestLockFunctionsOnly(t *testing.T) {
	for sql, want := range map[string]bool{
		"select release_lock('a')":                           true,
		"select release_lock('a') as r, release_all_locks()": true,
		"select release_lock('a') from dual limit :v":        true,
		"select release_lock('a') limit 0":                   true,
		"select release_lock('a') from t":                    false,
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := sqlparser.NewTestParser().Parse(sql)
			require.NoError(t, err)
			assert.Equal(t, want, lockFunctionsOnly(stmt))
		})
	}
}
