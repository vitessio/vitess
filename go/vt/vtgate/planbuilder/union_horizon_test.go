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

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/vschemawrapper"
	"vitess.io/vitess/go/vt/vtenv"
)

// TestUnionDistinctNestedHorizonRepro is the planner failure in
// vitessio/vitess#22552. Adjacent UNION DISTINCT arms for the same shard
// merge first, and a later arm for that shard then sits behind another
// shard. The merged arm is a Horizon over a nested UNION, and pushing a
// weight-string column into it used to raise VT13001.
func TestUnionDistinctNestedHorizonRepro(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", false)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	arm := func(id, name string) string {
		return "(select name, id from user where id = " + id + " and name = '" + name + "' order by col limit 11)"
	}

	t.Run("shard order 1,1,2,1", func(t *testing.T) {
		query := arm("1", "a") + " union " + arm("1", "b") + " union " + arm("2", "b") + " union " + arm("1", "c")
		_, err = TestBuilder(query, vw, "user")
		require.NoError(t, err)
	})

	t.Run("shard order 1,2,1,1 still plans", func(t *testing.T) {
		query := arm("1", "a") + " union " + arm("2", "b") + " union " + arm("1", "b") + " union " + arm("1", "c")
		_, err = TestBuilder(query, vw, "user")
		require.NoError(t, err)
	})

	t.Run("union all still plans", func(t *testing.T) {
		query := arm("1", "a") + " union all " + arm("1", "b") + " union all " + arm("2", "b") + " union all " + arm("1", "c")
		_, err = TestBuilder(query, vw, "user")
		require.NoError(t, err)
	})
}
