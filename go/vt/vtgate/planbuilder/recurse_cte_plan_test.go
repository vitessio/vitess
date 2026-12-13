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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/vschemawrapper"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

func TestIssueRecursiveTermJoinedToUnmergedUnion(t *testing.T) {
	vschema := vindexes.BuildVSchema(&vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"main": {},
		},
	}, sqlparser.NewTestParser())
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	tests := []struct {
		name              string
		query             string
		expectedDualQuery string
	}{
		{
			name:              "cte on left of inner join",
			query:             "with recursive w as (select 'a' as t union all select e.t from w join (select table_name as p, table_name as t from information_schema.tables union all select table_schema, table_name from information_schema.tables) e on e.p = w.t) select t from w",
			expectedDualQuery: "select 1 from dual",
		},
		{
			name:              "cte on right of inner join",
			query:             "with recursive w as (select 'a' as t union all select e.t from (select table_name as p, table_name as t from information_schema.tables union all select table_schema, table_name from information_schema.tables) e join w on e.p = w.t) select t from w",
			expectedDualQuery: "select 1 from dual",
		},
		{
			name:              "cte on left of left join",
			query:             "with recursive w as (select 'a' as t union all select e.t from w left join (select table_name as p, table_name as t from information_schema.tables union all select table_schema, table_name from information_schema.tables) e on e.p = w.t) select t from w",
			expectedDualQuery: "select 1 from dual",
		},
		{
			name:              "projecting recursive cte column across join",
			query:             "with recursive w as (select 'a' as t union all select w.t from w join (select table_name as p, table_name as t from information_schema.tables union all select table_schema, table_name from information_schema.tables) e on e.p = w.t) select t from w",
			expectedDualQuery: "select :w_t as t from dual",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, "")
			require.NoError(t, err)
			require.NotNil(t, plan)

			rcte, ok := plan.Instructions.(*engine.RecurseCTE)
			require.True(t, ok, "expected *engine.RecurseCTE, got %T", plan.Instructions)
			require.Equal(t, map[string]int{"w_t": 0}, rcte.Vars)

			var routeQueries []string
			var collect func(node engine.Primitive)
			collect = func(node engine.Primitive) {
				switch n := node.(type) {
				case *engine.Route:
					routeQueries = append(routeQueries, n.Query)
					require.NotContains(t, n.Query, "w.t")
					require.NotContains(t, n.FieldQuery, "w.t")
				case *engine.Join:
					require.Empty(t, n.Vars)
				}
				inputs, _ := node.Inputs()
				for _, in := range inputs {
					collect(in)
				}
			}
			collect(rcte.Term)
			require.Contains(t, routeQueries, tc.expectedDualQuery)
			require.Contains(t, routeQueries, "select `table_name` as p, `table_name` as t from information_schema.`tables` where `table_name` = :w_t")
			require.Contains(t, routeQueries, "select table_schema, `table_name` from information_schema.`tables` where table_schema = :w_t")
		})
	}
}

func TestRecursiveCTELeftJoinMergedSingleTablet(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	tests := []struct {
		name         string
		query        string
		expectedJoin string
	}{
		{
			name:         "cte on left of left join merges with UNION DISTINCT",
			query:        "WITH RECURSIVE w AS (SELECT 1 AS id UNION SELECT e.id FROM w LEFT JOIN unsharded e ON e.id = w.id) SELECT * FROM w",
			expectedJoin: "left join unsharded as e on e.id = w.id",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, "")
			require.NoError(t, err)
			require.NotNil(t, plan)

			route, ok := plan.Instructions.(*engine.Route)
			require.True(t, ok, "expected single-tablet merged *engine.Route, got %T", plan.Instructions)
			require.Equal(t, engine.Unsharded, route.Opcode)
			require.Contains(t, route.Query, tc.expectedJoin)
			require.NotContains(t, route.Query, "JP(")
		})
	}
}

func TestRecursiveCTELeftJoinUnmerged(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	tests := []struct {
		name              string
		query             string
		expectedTermQuery string
		expectedOpcode    engine.Opcode
	}{
		{
			name:              "unmerged cte on left of left join preserves ON predicate and null extension",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.id = w.id) SELECT * FROM w",
			expectedTermQuery: "select e.id from (select 1 from dual) as _vt_cte left join `user` as e on e.id = :w_id",
			expectedOpcode:    engine.EqualUnique,
		},
		{
			// The route that keeps the placeholder later merges with the subquery
			// route of NOT EXISTS, which rebuilds the Route: the placeholder is
			// still in the SQL, so the special handling must survive that merge.
			name:              "term route merged with a NOT EXISTS subquery keeps the placeholder",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT w.id+1 FROM w LEFT JOIN music e ON e.id = w.id WHERE NOT EXISTS (SELECT 1 FROM music m2 WHERE m2.id = e.id)) SELECT * FROM w",
			expectedTermQuery: "select :w_id + 1 as `w.id+1` from (select 1 from dual) as _vt_cte left join music as e on e.id = :w_id where not exists (select 1 from music as m2 where m2.id = e.id)",
			expectedOpcode:    engine.ByDestination,
		},
		{
			// The term's left join merges first, then the result merges again with
			// the user_extra join; the placeholder reaches the final SQL either way.
			name:              "term route merged again with another join keeps the placeholder",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.id = w.id JOIN user_extra ue ON ue.user_id = e.id) SELECT * FROM w",
			expectedTermQuery: "select e.id from (select 1 from dual) as _vt_cte left join `user` as e on e.id = :w_id, user_extra as ue where ue.user_id = e.id",
			expectedOpcode:    engine.EqualUnique,
		},
		{
			name:              "composite inner join then left join unwraps ON predicates",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM w JOIN user u ON u.id = w.id LEFT JOIN user e ON e.id = u.id AND e.id = w.id) SELECT * FROM w",
			expectedTermQuery: "select e.id from `user` as u left join `user` as e on e.id = u.id and e.id = :w_id where u.id = :w_id",
			expectedOpcode:    engine.EqualUnique,
		},
		{
			// The placeholder sits on the right side of the inner join inside the
			// recursive term. The outer join is built first and lost its flag while
			// the statement propagated through an additional join; without the
			// propagation through buildApplyJoin this route's flag would be false.
			name:              "placeholder on the right side of an inner join keeps its flag",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM user_extra ue JOIN (w LEFT JOIN user e ON e.id = w.id) ON ue.user_id = e.id) SELECT * FROM w",
			expectedTermQuery: "select e.id from user_extra as ue, (select 1 from dual) as _vt_cte left join `user` as e on e.id = :w_id where ue.user_id = e.id",
			expectedOpcode:    engine.EqualUnique,
		},
		{
			name:              "synthetic dual alias avoids user alias collision",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT _vt_cte.id FROM w LEFT JOIN user AS _vt_cte ON _vt_cte.id = w.id) SELECT * FROM w",
			expectedTermQuery: "select _vt_cte.id from (select 1 from dual) as _vt_cte_1 left join `user` as _vt_cte on _vt_cte.id = :w_id",
			expectedOpcode:    engine.EqualUnique,
		},
		{
			name:              "filter on unmerged cte keeps dual placeholder and predicate",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.id = w.id WHERE :keep = 1) SELECT * FROM w",
			expectedTermQuery: "select e.id from (select 1 from dual) as _vt_cte left join `user` as e on e.id = :w_id where :keep = 1",
			expectedOpcode:    engine.EqualUnique,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, "")
			require.NoError(t, err)
			require.NotNil(t, plan)

			rcte, ok := plan.Instructions.(*engine.RecurseCTE)
			require.True(t, ok, "expected *engine.RecurseCTE, got %T", plan.Instructions)
			require.Equal(t, map[string]int{"w_id": 0}, rcte.Vars)

			var routes []*engine.Route
			var walk func(engine.Primitive)
			walk = func(node engine.Primitive) {
				if rt, ok := node.(*engine.Route); ok {
					routes = append(routes, rt)
				}
				inputs, _ := node.Inputs()
				for _, in := range inputs {
					walk(in)
				}
			}
			walk(rcte.Term)
			require.NotEmpty(t, routes)

			var termRoute *engine.Route
			for _, rt := range routes {
				if rt.Query == tc.expectedTermQuery {
					termRoute = rt
				}
				// The flag is derived from the built SQL, so it is true exactly for
				// the routes whose statement carries an omitted outer-join side.
				require.Equal(t,
					strings.Contains(rt.Query, "(select 1 from dual)"),
					rt.NoRoutesSpecialHandling,
					"route with no placeholder: %q", rt.Query)
				require.NotContains(t, rt.Query, "JP(")
				require.NotContains(t, rt.FieldQuery, "JP(")
			}
			require.NotNil(t, termRoute, "expected a route with query %q, got %d routes", tc.expectedTermQuery, len(routes))
			require.Equal(t, tc.expectedOpcode, termRoute.Opcode)
		})
	}
}

func TestRecursiveCTELeftHashJoin(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	query := "WITH RECURSIVE w AS (SELECT 'a' AS t UNION ALL SELECT e.col FROM w LEFT JOIN (SELECT col FROM user_extra LIMIT 10) e ON w.t = e.col) SELECT * FROM w"
	plan, err := TestBuilder(query, vw, "")
	require.NoError(t, err)
	require.NotNil(t, plan)

	rcte, ok := plan.Instructions.(*engine.RecurseCTE)
	require.True(t, ok, "expected *engine.RecurseCTE, got %T", plan.Instructions)
	require.Equal(t, map[string]int{"w_t": 0}, rcte.Vars)

	var foundHashJoin *engine.HashJoin
	var walk func(engine.Primitive)
	walk = func(node engine.Primitive) {
		switch n := node.(type) {
		case *engine.HashJoin:
			foundHashJoin = n
		case *engine.Route:
			require.NotContains(t, n.Query, "JP(")
			require.NotContains(t, n.FieldQuery, "JP(")
		}
		inputs, _ := node.Inputs()
		for _, in := range inputs {
			walk(in)
		}
	}
	walk(rcte.Term)
	require.NotNil(t, foundHashJoin)
	require.Equal(t, engine.LeftJoin, foundHashJoin.Opcode)
}

func TestRecursiveCTELeftJoinWherePredicateRewritten(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	tests := []struct {
		name               string
		query              string
		expectedWhereMatch string
	}{
		{
			name:               "dual seed with scatter left join rewrites WHERE on recursive column",
			query:              "WITH RECURSIVE w AS (SELECT 1 AS id UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.col = w.id WHERE w.id < 100) SELECT * FROM w",
			expectedWhereMatch: "from dual where :w_id < 100",
		},
		{
			name:               "dual seed with vindex left join stays unmerged and rewrites WHERE",
			query:              "WITH RECURSIVE w AS (SELECT 1 AS id UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.id = w.id WHERE w.id < 100) SELECT * FROM w",
			expectedWhereMatch: "where :w_id < 100",
		},
		{
			name:               "dual seed with vindex left join rewrites IS NOT NULL WHERE predicate",
			query:              "WITH RECURSIVE w AS (SELECT 4 AS id UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.id = w.id WHERE w.id IS NOT NULL) SELECT * FROM w",
			expectedWhereMatch: "where :w_id is not null",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, "")
			require.NoError(t, err)
			require.NotNil(t, plan)

			rcte, ok := plan.Instructions.(*engine.RecurseCTE)
			require.True(t, ok, "expected *engine.RecurseCTE, got %T", plan.Instructions)
			require.Equal(t, map[string]int{"w_id": 0}, rcte.Vars)

			var queries []string
			var walk func(engine.Primitive)
			walk = func(node engine.Primitive) {
				if rt, ok := node.(*engine.Route); ok {
					queries = append(queries, rt.Query)
					require.Equal(t,
						strings.Contains(rt.Query, "(select 1 from dual)"),
						rt.NoRoutesSpecialHandling,
						"unexpected NoRoutesSpecialHandling on %q", rt.Query)
					require.NotContains(t, rt.Query, "w.id")
					require.NotContains(t, rt.FieldQuery, "w.id")
					require.NotContains(t, rt.Query, "JP(")
					require.NotContains(t, rt.FieldQuery, "JP(")
				}
				inputs, _ := node.Inputs()
				for _, in := range inputs {
					walk(in)
				}
			}
			walk(rcte.Term)
			require.Condition(t, func() bool {
				for _, q := range queries {
					if strings.Contains(q, tc.expectedWhereMatch) {
						return true
					}
				}
				return false
			}, "expected a route containing %q, got %v", tc.expectedWhereMatch, queries)
		})
	}
}
