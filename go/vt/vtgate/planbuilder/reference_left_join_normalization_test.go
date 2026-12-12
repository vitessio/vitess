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
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
)

// The JSON golden harness leaves literal parameterization off. Exercise the
// normalizer as VTGate uses it before building these queries.
func TestReferenceLeftJoinWithNormalization(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	for _, tc := range []struct{ name, query string }{
		{"window function", "select r.id, row_number() over (order by r.id) from ref r left join (select id, col from user where id = 5) u on u.col = r.col and u.id = r.id"},
		{"non-equality and LIMIT", "select r.id, u.id from ref r left join (select id from user where id = 5 limit 2) u on r.id < u.id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, known, err := vw.Environment().Parser().Parse2(tc.query)
			require.NoError(t, err)
			reserved := sqlparser.NewReservedVars("vtg", known)
			bindVars := map[string]*querypb.BindVariable{}
			normalized, err := sqlparser.Normalize(stmt, reserved, bindVars, true, "user", sqlparser.SQLSelectLimitUnset, "", nil, vw.GetForeignKeyChecksState(), vw)
			require.NoError(t, err)
			require.NotEmpty(t, bindVars)
			plan, err := BuildFromStmt(t.Context(), tc.query, normalized.AST, reserved, vw, normalized.BindVarNeeds, staticConfig{})
			require.NoError(t, err)
			route, ok := plan.Instructions.(*engine.Route)
			require.True(t, ok, "got %T", plan.Instructions)
			require.Equal(t, engine.EqualUnique, route.Opcode)
			require.True(t, route.NoRoutesSpecialHandling)
			require.Contains(t, route.NoRouteQuery, " on false")
			require.NotContains(t, route.Query, " on false")
		})
	}
}

func TestReferenceLeftJoinNoRouteSQL(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)
	t.Run("false ON replaces the whole disjunction and retains caller filter", func(t *testing.T) {
		const input = "select r.id, u.id from ref r left join (select id, col from user where id = :id limit 2) u on r.col = u.col or r.id = u.id where u.id is null"
		plan, err := TestBuilder(input, vw, "user")
		require.NoError(t, err)
		route, ok := plan.Instructions.(*engine.Route)
		require.True(t, ok, "got %T", plan.Instructions)
		require.Equal(t, "select r.id, u.id from ref as r left join (select id, col from `user` where id = :id limit 2) as u on r.col = u.col or r.id = u.id where u.id is null", route.Query)
		require.Equal(t, "select r.id, u.id from ref as r left join (select id, col from `user` where id = :id limit 2) as u on false where u.id is null", route.NoRouteQuery)
	})
	t.Run("scalar aggregate remains independently routed", func(t *testing.T) {
		const input = "select r.id, d.c from ref r left join (select count(*) as c from user where id = :id) d on r.id = d.c"
		plan, err := TestBuilder(input, vw, "user")
		require.NoError(t, err)
		join, ok := plan.Instructions.(*engine.HashJoin)
		require.True(t, ok, "got %T", plan.Instructions)
		route, ok := join.Right.(*engine.Route)
		require.True(t, ok, "got %T", join.Right)
		require.Equal(t, engine.EqualUnique, route.Opcode)
		require.False(t, route.NoRoutesSpecialHandling)
		require.Empty(t, route.NoRouteQuery)
	})
}

func TestReferenceLeftJoinLockDoesNotFallback(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)
	const join = "select r.id, u.id from ref r left join (select id from user where id = :id) u on r.id = u.id"
	check := func(t *testing.T, plan *engine.Plan) {
		t.Helper()
		var visit func(engine.Primitive)
		visit = func(p engine.Primitive) {
			if route, ok := p.(*engine.Route); ok {
				require.Empty(t, route.NoRouteQuery)
			}
			inputs, _ := p.Inputs()
			for _, input := range inputs {
				visit(input)
			}
		}
		visit(plan.Instructions)
	}
	for _, mode := range []string{"for update", "for update nowait", "for update skip locked", "for share", "for share nowait", "for share skip locked", "lock in share mode"} {
		t.Run(mode, func(t *testing.T) {
			plan, err := TestBuilder(join+" "+mode, vw, "user")
			require.NoError(t, err)
			require.IsType(t, &engine.Join{}, plan.Instructions)
			check(t, plan)
		})
	}
	t.Run("nested", func(t *testing.T) {
		query := "select r.id, u.id from ref r left join (select id from user where id = :id for update) u on r.id = u.id"
		plan, err := TestBuilder(query, vw, "user")
		require.NoError(t, err)
		check(t, plan)
	})
	t.Run("sibling UNION arm", func(t *testing.T) {
		plan, err := TestBuilder(join+" union all (select id, id from user for share)", vw, "user")
		require.NoError(t, err)
		check(t, plan)
	})
}
