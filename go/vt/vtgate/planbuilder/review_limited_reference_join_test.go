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
	"vitess.io/vitess/go/vt/vtgate/engine"
)

func TestReferenceLeftJoinCompositeAlternate(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vschema.Keyspaces["main"].PreventCrossKeyspaceReads = true
	vschema.Keyspaces["user"].PreventCrossKeyspaceReads = true
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	t.Run("complete alternative uses local reference inputs", func(t *testing.T) {
		const query = "select a.id, b.id, u.id from (main.source_of_ref a join main.source_of_ref b on a.id=b.id) left join user.user u on a.id=u.col"
		plan, err := TestBuilder(query, vw, "user")
		require.NoError(t, err)
		join, ok := plan.Instructions.(*engine.Join)
		require.True(t, ok, "got %T", plan.Instructions)
		left, ok := join.Left.(*engine.Route)
		require.True(t, ok, "got %T", join.Left)
		require.Equal(t, "user", left.Keyspace.Name)
		require.Equal(t, engine.Reference, left.Opcode)
		require.Contains(t, left.Query, "ref_with_source as a")
		require.Contains(t, left.Query, "ref_with_source as b")
		require.Contains(t, left.Query, "a.id = b.id")
	})

	for _, tt := range []struct{ name, rhs, on string }{
		{"scatter destination", "user.user", "a.id = u.col"},
		{"pinned destination", "(select id, col from user.user where id = 5)", "a.id = u.col"},
		{"pinned destination with two predicates", "(select id, col from user.user where id = 5)", "a.id = u.col and a.id = u.id"},
	} {
		t.Run("stale alternative cannot replace limited source: "+tt.name, func(t *testing.T) {
			query := "select a.id, u.id from (select id from main.source_of_ref order by id limit 1) a left join " + tt.rhs + " u on " + tt.on
			_, err := TestBuilder(query, vw, "user")
			require.ErrorContains(t, err, "cross-keyspace")
		})
	}
}
