/*
Copyright 2019 The Vitess Authors.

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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/nsf/jsondiff"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/test/vschemawrapper"
	"vitess.io/vitess/go/vt/key"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sidecardb"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/operators"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

var expectedDir = "testdata/expected"

func getTestExpectationDir() string {
	return filepath.Clean(expectedDir)
}

type planTestSuite struct {
	suite.Suite
	outputDir string
}

func (s *planTestSuite) SetupSuite() {
	dir := getTestExpectationDir()
	err := os.RemoveAll(dir)
	s.Require().NoError(err)
	err = os.Mkdir(dir, 0o755)
	s.Require().NoError(err)
	s.outputDir = dir
}

func TestPlanTestSuite(t *testing.T) {
	suite.Run(t, new(planTestSuite))
}

// Merged reference and dual UNION inputs must survive a lookup miss, including
// when subsequent UNION, subquery, join, or recursive CTE merges rebuild the route.
func TestReferenceUnionByDestinationHandlesLookupMiss(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	for _, tc := range []struct {
		name                string
		query               string
		wantSpecialHandling bool
	}{
		{"reference-first", "select id from ref union all select id from music where id = 1", true},
		{"reference-last", "select id from music where id = 1 union all select id from ref", true},
		// A reference table reached through a copy in another keyspace must keep its rows on lookup miss.
		{"reference-through-copy", "select id from main.source_of_ref union all select id from music where id = 1", true},
		{"join", "select d.id from (select id from ref union all select id from music where id = 1) as d cross join ref r", true},
		// A join must also retain a replicated UNION input from its right side.
		{"join-right", "select d.id from ref r cross join (select id from ref union all select id from music where id = 1) as d", true},
		{"lookup-only", "select id from music where id = 1", false},
		{"lookup-only-union", "select id from music where id = 1 union all select id from music where id = 1", false},
		{"non-planable-equal", "select user_id from ref union all select user_id from user_metadata where non_planable = 'foo'", true},
		{"non-planable-in", "select user_id from ref union all select user_id from user_metadata where non_planable in ('foo', 'bar')", true},
		{"non-planable-only", "select user_id from user_metadata where non_planable = 'foo'", false},
		// Dual inputs must be recognized even without a reference table.
		{"dual", "select 1 from dual union all select id from music where id = 1", true},
		// A later sharded/sharded merge must retain the earlier reference input.
		{"sharded-merge", "select id from ref union all select id from music where id = 1 union all select id from music where id = 1", true},
		// Independent sharded lookup arms stay separate but must not lose the reference arm.
		{"reference-multiple-sharded-lookups", "select id from ref union all select id from music where id = 1 union all select music_id from music_extra where music_id = 1", true},
		// Compatible lookup routes must keep the reference fallback through a join merge.
		{"lookup-join-preserves-reference-fallback", "select d.id from (select id from ref union all select id from music where id = 1) d left join (select id from music where id = 1) m on d.id = m.id", true},
		// Merging an empty arm must not erase an earlier reference input.
		{"none-merge", "select id from ref union all select id from music where id = 1 union all select id from music where 1 = 0", true},
		{"none-other-sharded-table", "select id from ref union all select id from music where id = 1 union all select id from user where 1 = 0", true},
		// Positive membership filters empty their sharded arm on a lookup miss, so preserve the reference arm.
		{"positive-in-outer-subquery", "select id from ref union all select u.id from user u where u.id in (select user_id from music where id = 1)", true},
		{"positive-exists-outer-subquery", "select id from ref union all select u.id from user u where exists (select 1 from music where id = 1 and user_id = u.id)", true},
		{"aggregate-exists-outer-subquery", "select id from ref union all select u.id from user u where exists (select count(*) from music m where m.id = 1 and m.user_id = u.id having count(*) = 0)", true},
		{"nested-positive-in-after-not-in", "select id from ref union all select u.id from user u where u.id in (select e.id from user e where e.id not in (select m.id from user m where m.lookup_unique = 'missing'))", false},
		{"not-exists-outer-subquery", "select id from ref union all select u.id from user u where not exists (select 1 from music where id = 1 and user_id = u.id)", false},
		{"not-in-then-reference-exists", "select id from ref union all select u.id from user u where u.id not in (select user_id from music where id = 1) and exists (select 1 from ref)", false},
		{"non-top-level-exists-followed-by-safe-in", "select id from ref union all select u.id from user u where (u.id = 5 or exists (select 1 from ref)) and u.id in (select user_id from music where id = 1)", true},
		// Subquery merging must retain fallback handling from the nested UNION.
		{"subquery", "select id from ref where id in (select id from (select id from ref union all select id from music where id = 1) x)", true},
		{"subquery-reference-union-to-lookup", "select id from ref where id in (select id from ref union all select id from ref where id in (select id from music where id = 1))", true},
		// A lookup miss must not make a sharded outer user route execute on one arbitrary shard.
		{"sharded-outer-subquery-union", "select u.id from user u where u.id in (select user_id from music where id = 1 union all select id from ref)", false},
		{"sharded-user-union-not-in", "select id from ref union all select u.id from user u where u.id not in (select user_id from music where id = 1)", false},
		{"sharded-alias-not-in-lookup", "select id from ref union all select m.id from music m where m.user_id not in (select n.user_id from music n where n.id = 1)", false},
		// An EXISTS inside OR takes the non-top-level subquery merge branch.
		{"non-top-level-subquery", "select d.id from (select id from ref union all select id from music where id = 1) d where d.id = 5 or exists (select 1 from ref)", true},
		// A merged recursive CTE must retain its reference UNION seed's fallback.
		{"recursive-cte", "with recursive c as (select id from (select id from ref union all select id from music where id = 1) d union all select id + 1 from c where id < 3) select id from c", true},
		// A recursive CTE's own reference seed must mark the merged lookup route.
		{"recursive-cte-reference-seed", "with recursive c as (select id from ref union all select m.id from music m, c where m.id = 1 and m.user_id = c.id) select id from c", true},
		// A top-level subquery merge must inherit the marker from its outer route.
		{"top-level-subquery-outer", "select d.id from (select id from ref union all select id from music where id = 1) d where d.id in (select id from ref)", true},
		// A later merge can make the route empty. Do not execute the remaining
		// predicates on an arbitrary shard using an inherited UNION marker.
		{"none-does-not-fallback", "select d.id from (select id from ref union all select id from music where id = 1) d left join (select id from music where 1 != 1) e on d.id = e.id where not exists (select 1 from music m2 where m2.id = 1)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, vw.CurrentDb())
			require.NoError(t, err)
			if tc.name == "not-exists-outer-subquery" || tc.name == "not-in-then-reference-exists" || tc.name == "aggregate-exists-outer-subquery" || tc.name == "sharded-outer-subquery-union" {
				routes := collectEngineRoutes(plan.Instructions)
				require.Len(t, routes, 1, "expected the route to merge, got %T", plan.Instructions)
				assert.False(t, routes[0].NoRoutesSpecialHandling, "lookup-miss fallback must stay disabled on the merged lookup route")
				return
			}
			if tc.name == "nested-positive-in-after-not-in" {
				routes := collectEngineRoutes(plan.Instructions)
				require.NotEmpty(t, routes)
				for _, route := range routes {
					assert.False(t, route.NoRoutesSpecialHandling, "nested NOT IN suppression must not be cleared by the outer IN")
				}
				return
			}
			routes := collectEngineRoutes(plan.Instructions)
			require.NotEmpty(t, routes, "expected at least one route for query %q, got %T", tc.query, plan.Instructions)
			var wantSpecialHandling bool
			for _, route := range routes {
				wantSpecialHandling = wantSpecialHandling || route.NoRoutesSpecialHandling
			}
			assert.Equal(t, tc.wantSpecialHandling, wantSpecialHandling, tc.query)
			switch tc.name {
			case "non-planable-in":
				assert.Contains(t, routes, func() *engine.Route {
					for _, route := range routes {
						if route.Opcode == engine.IN {
							return route
						}
					}
					return nil
				}(), "the regression must exercise IN fallback bindings")
			case "none-does-not-fallback":
				assert.Contains(t, routes, func() *engine.Route {
					for _, route := range routes {
						if route.Opcode == engine.None {
							return route
						}
					}
					return nil
				}())
			}
		})
	}
}

// TestCorrelatedSubqueryUnionPlans verifies the correlated UNION predicate forms in the review remain plannable.
func TestCorrelatedSubqueryUnionPlans(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	queries := []struct {
		name  string
		query string
	}{
		{"in", "select id from user u where u.col in (select e.col from user_extra e where e.user_id = u.id union all select m.col from music m where m.user_id = u.id union all select 7 from dual)"},
		{"not-in", "select id from user u where u.col not in (select e.col from user_extra e where e.user_id = u.id union all select m.col from music m where m.user_id = u.id union all select 7 from dual)"},
		{"exists", "select id from user u where exists (select e.col from user_extra e where e.user_id = u.id union all select m.col from music m where m.user_id = u.id union all select 7 from dual)"},
		{"not-exists", "select id from user u where not exists (select e.col from user_extra e where e.user_id = u.id union all select m.col from music m where m.user_id = u.id union all select 7 from dual)"},
		{"scalar-equality", "select id from user u where u.col = (select e.col from user_extra e where e.user_id = u.id union all select m.col from music m where m.user_id = u.id union all select 7 from dual)"},
		{"select-list", "select (select e.col from user_extra e where e.user_id = u.id union all select m.col from music m where m.user_id = u.id union all select 7 from dual) from user u"},
		{"delete-exists", "delete from user u where exists (select e.col from user_extra e where e.user_id = u.id union all select m.col from music m where m.user_id = u.id union all select 7 from dual)"},
		{"update-exists", "update user u set name = 'x' where exists (select e.col from user_extra e where e.user_id = u.id union all select m.col from music m where m.user_id = u.id union all select 7 from dual)"},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, vw.CurrentDb())
			require.NoError(t, err)
			if tc.name == "delete-exists" {
				require.IsType(t, &engine.Delete{}, plan.Instructions)
				return
			}
			if tc.name == "update-exists" {
				require.IsType(t, &engine.Update{}, plan.Instructions)
				return
			}
			require.IsType(t, &engine.Route{}, plan.Instructions, "the correlated UNION should remain one route, got %T", plan.Instructions)
			routes := collectEngineRoutes(plan.Instructions)
			require.Len(t, routes, 1)
			for _, route := range routes {
				assert.False(t, route.NoRoutesSpecialHandling, "correlated outer route must not use arbitrary-shard lookup-miss fallback")
			}
		})
	}
}

// TestInformationSchemaUnionStillUsesOneRoute protects the existing dual and information_schema UNION merge.
func TestInformationSchemaUnionStillUsesOneRoute(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	plan, err := TestBuilder("select 1 from dual union all select table_name from information_schema.tables", vw, vw.CurrentDb())
	require.NoError(t, err)
	require.Len(t, collectEngineRoutes(plan.Instructions), 1, "the UNION should preserve the existing merged route")
}

func TestDifferentSubqueryAndOuterLookupsMerge(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	query := "select u.id from user u where u.name = 'a' and u.id in (select user_id from music where id = 1 union all select id from ref)"
	plan, err := TestBuilder(query, vw, vw.CurrentDb())
	require.NoError(t, err)
	routes := collectEngineRoutes(plan.Instructions)
	require.Len(t, routes, 1, "expected the outer and subquery lookups to merge, got %T", plan.Instructions)
	assert.False(t, routes[0].NoRoutesSpecialHandling, "the merged lookup route must not use lookup-miss fallback")
}

func TestNegativeSubqueryUnionPlansMatchScatter(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	queries := []struct {
		name  string
		query string
	}{
		{"not-in", "select id from user where id not in (select user_id from music where id = 1) union all select id from user"},
		{"not-exists", "select id from user where not exists (select 1 from music where id = 1 and user_id = user.id) union all select id from user"},
		{"union", "select id from user where id not in (select user_id from music where id = 1) union select id from user"},
		{"insert-select", "insert into unsharded(id) select id from user where id not in (select user_id from music where id = 1) union all select id from user"},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, vw.CurrentDb())
			require.NoError(t, err)
			routes := collectEngineRoutes(plan.Instructions)
			require.Len(t, routes, 1, "expected one merged route, got %T", plan.Instructions)
			assert.Equal(t, engine.Scatter, routes[0].Opcode, "the merged route must be Scatter")
			assert.False(t, routes[0].NoRoutesSpecialHandling, "a merged negative subquery must not enable lookup-miss fallback")
		})
	}
}

// TestReviewQueriesKeepTheirMainPlanShape protects queries that were rejected
// or split by the lookup-miss merge refusals.
func TestReviewQueriesKeepTheirMainPlanShape(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	queries := []struct {
		name         string
		query        string
		wantDML      engine.Primitive
		wantDMLRoute engine.Opcode
		wantRouteCnt int
	}{
		{
			name:         "correlated-aggregate-in",
			query:        "select u.id from user u where u.id in (select max(m.user_id) from music m where m.user_id = u.id and m.id = 1)",
			wantRouteCnt: 1,
		},
		{
			name:         "update-correlated-aggregate-in",
			query:        "update user set col = 1 where id in (select max(m.user_id) from music m where m.user_id = user.id and m.id = 1)",
			wantDML:      &engine.Update{},
			wantDMLRoute: engine.EqualUnique,
		},
		{
			name:         "correlated-in-with-reference-union",
			query:        "select u.id from user u where u.col in (select m.col from music m where m.user_id = u.id and m.col in (select id from ref union all select 2 from dual))",
			wantRouteCnt: 1,
		},
		{
			name:         "delete-correlated-exists-with-reference-union",
			query:        "delete from user where exists (select 1 from music m where m.user_id = user.id and m.col in (select id from ref union all select 2 from dual))",
			wantDML:      &engine.Delete{},
			wantDMLRoute: engine.Scatter,
		},
		{
			name:         "delete-correlated-exists-with-suppressed-union-arm",
			query:        "delete from user where exists (select 1 from music m where m.user_id = user.id and m.user_id not in (select user_id from music where id = 1) union all select 7 from dual)",
			wantDML:      &engine.Delete{},
			wantDMLRoute: engine.EqualUnique,
		},
		{
			name:         "uncorrelated-reference-union-single-route",
			query:        "select id from user where id = 5 and col in (select 1 union select 2)",
			wantRouteCnt: 1,
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, vw.CurrentDb())
			require.NoError(t, err)
			if tc.wantDML != nil {
				require.IsType(t, tc.wantDML, plan.Instructions)
				switch dml := plan.Instructions.(type) {
				case *engine.Delete:
					assert.Equal(t, tc.wantDMLRoute, dml.Opcode)
				case *engine.Update:
					assert.Equal(t, tc.wantDMLRoute, dml.Opcode)
				}
				return
			}
			routes := collectEngineRoutes(plan.Instructions)
			require.Len(t, routes, tc.wantRouteCnt)
		})
	}
}

func TestGroupedAggregateCorrelatedInCanMerge(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	query := "select u.id from user u where u.id in (select m.user_id from music m where m.user_id = u.id and m.id = 1 group by m.user_id having count(*) > 0)"
	_, err = TestBuilder(query, vw, vw.CurrentDb())
	require.NoError(t, err)
}

// TestUnionMergePlanCompatibility keeps the reviewed UNION DISTINCT plans plannable without weight-string errors or panics.
func TestUnionMergePlanCompatibility(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	queries := []struct {
		name  string
		query string
	}{
		{
			name:  "union-distinct-order-by",
			query: "select id from user union select id from ref union select col from user order by id",
		},
		{
			name:  "insert-select-union-distinct",
			query: "insert into unsharded(id) select id from ref union select id from user where id = 1 union select col from user",
		},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, vw.CurrentDb())
			require.NoError(t, err)
			if tc.name == "insert-select-union-distinct" {
				require.IsType(t, &engine.InsertSelect{}, plan.Instructions)
			}
		})
	}
}

func collectEngineRoutes(primitive engine.Primitive) []*engine.Route {
	switch instructions := primitive.(type) {
	case *engine.Route:
		return []*engine.Route{instructions}
	case *engine.VindexLookup:
		return collectEngineRoutes(instructions.SendTo)
	case *engine.InsertSelect:
		return collectEngineRoutes(instructions.Input)
	case *engine.Distinct:
		return collectEngineRoutes(instructions.Source)
	case *engine.Join:
		return append(collectEngineRoutes(instructions.Left), collectEngineRoutes(instructions.Right)...)
	case *engine.Concatenate:
		var routes []*engine.Route
		for _, source := range instructions.Sources {
			routes = append(routes, collectEngineRoutes(source)...)
		}
		return routes
	default:
		return nil
	}
}

func TestLookupMissLeftJoinKeepsSeparateRoutes(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)

	query := "select d.id from (select id from ref union all select id from music where id = 1) d left join (select u.id from user u where u.id not in (select user_id from music where id = 1)) e on d.id = e.id"
	plan, err := TestBuilder(query, vw, vw.CurrentDb())
	require.NoError(t, err)
	require.IsType(t, &engine.Join{}, plan.Instructions)
	assert.Len(t, collectEngineRoutes(plan.Instructions), 2, "left join inputs must retain separate routes")
}

func (s *planTestSuite) TestPlan() {
	defer utils.EnsureNoLeaks(s.T())

	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.addPKs(vschema, "user", []string{"user", "music"})
	s.addPKsProvided(vschema, "user", []string{"user_extra"}, []string{"id", "user_id"})
	s.addPKsProvided(vschema, "ordering", []string{"order"}, []string{"oid", "region_id"})
	s.addPKsProvided(vschema, "ordering", []string{"order_event"}, []string{"oid", "ename"})
	s.addPKsProvided(vschema, "main", []string{"source_of_ref"}, []string{"id"})

	// You will notice that some tests expect user.Id instead of user.id.
	// This is because we now pre-create vindex columns in the symbol
	// table, which come from vschema. In the test vschema,
	// the column is named as Id. This is to make sure that
	// column names are case-preserved, but treated as
	// case-insensitive even if they come from the vschema.
	s.testFile("aggr_cases.json", vw, false)
	s.testFile("dml_cases.json", vw, false)
	s.testFile("from_cases.json", vw, false)
	s.testFile("filter_cases.json", vw, false)
	s.testFile("postprocess_cases.json", vw, false)
	s.testFile("select_cases.json", vw, false)
	s.testFile("window_function_cases.json", vw, false)
	s.testFile("symtab_cases.json", vw, false)
	s.testFile("unsupported_cases.json", vw, false)
	s.testFile("unknown_schema_cases.json", vw, false)
	s.testFile("vindex_func_cases.json", vw, false)
	s.testFile("wireup_cases.json", vw, false)
	s.testFile("memory_sort_cases.json", vw, false)
	s.testFile("use_cases.json", vw, false)
	s.testFile("set_cases.json", vw, false)
	s.testFile("union_cases.json", vw, false)
	s.testFile("large_union_cases.json", vw, false)
	s.testFile("transaction_cases.json", vw, false)
	s.testFile("lock_cases.json", vw, false)
	s.testFile("large_cases.json", vw, false)
	s.testFile("ddl_cases_no_default_keyspace.json", vw, false)
	s.testFile("flush_cases_no_default_keyspace.json", vw, false)
	s.testFile("show_cases_no_default_keyspace.json", vw, false)
	s.testFile("stream_cases.json", vw, false)
	s.testFile("info_schema80_cases.json", vw, false)
	s.testFile("reference_cases.json", vw, false)
	s.testFile("vexplain_cases.json", vw, false)
	s.testFile("misc_cases.json", vw, false)
	s.testFile("cte_cases.json", vw, false)
}

// TestForeignKeyPlanning tests the planning of foreign keys in a managed mode by Vitess.
func (s *planTestSuite) TestForeignKeyPlanning() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.setFks(vschema)
	s.testFile("foreignkey_cases.json", vw, false)
}

// TestForeignKeyChecksOn tests the planning when the session variable for foreign_key_checks is set to ON.
func (s *planTestSuite) TestForeignKeyChecksOn() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	fkChecksState := true
	vw.ForeignKeyChecksState = &fkChecksState

	s.setFks(vschema)
	s.testFile("foreignkey_checks_on_cases.json", vw, false)
}

// TestForeignKeyChecksOff tests the planning when the session variable for foreign_key_checks is set to OFF.
func (s *planTestSuite) TestForeignKeyChecksOff() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	fkChecksState := false
	vw.ForeignKeyChecksState = &fkChecksState

	s.setFks(vschema)
	s.testFile("foreignkey_checks_off_cases.json", vw, false)
}

func (s *planTestSuite) setFks(vschema *vindexes.VSchema) {
	if vschema.Keyspaces["sharded_fk_allow"] != nil {
		// FK from multicol_tbl2 referencing multicol_tbl1 that is shard scoped.
		_ = vschema.AddForeignKey("sharded_fk_allow", "multicol_tbl2", createFkDefinition([]string{"colb", "cola", "x", "colc", "y"}, "multicol_tbl1", []string{"colb", "cola", "y", "colc", "x"}, sqlparser.Cascade, sqlparser.Cascade))

		// FK from tbl2 referencing tbl1 that is shard scoped.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl2", createFkDefinition([]string{"col2"}, "tbl1", []string{"col1"}, sqlparser.Restrict, sqlparser.Restrict))
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl2", createFkDefinition([]string{"col2", "col"}, "tbl1", []string{"col1", "col"}, sqlparser.Restrict, sqlparser.Restrict))
		// FK from tbl3 referencing tbl1 that is not shard scoped.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl3", createFkDefinition([]string{"coly"}, "tbl1", []string{"t1col1"}, sqlparser.DefaultAction, sqlparser.DefaultAction))
		// FK from tbl10 referencing tbl2 that is shard scoped.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl10", createFkDefinition([]string{"sk", "col"}, "tbl2", []string{"col2", "col"}, sqlparser.Restrict, sqlparser.Restrict))
		// FK from tbl10 referencing tbl3 that is not shard scoped.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl10", createFkDefinition([]string{"col"}, "tbl3", []string{"col"}, sqlparser.Restrict, sqlparser.Restrict))

		// FK from tbl4 referencing tbl5 that is shard scoped.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl4", createFkDefinition([]string{"col4"}, "tbl5", []string{"col5"}, sqlparser.SetNull, sqlparser.Cascade))
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl4", createFkDefinition([]string{"t4col4"}, "tbl5", []string{"t5col5"}, sqlparser.SetNull, sqlparser.Cascade))

		// FK from tbl5 referencing tbl8 that is shard scoped of SET-NULL types.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl5", createFkDefinition([]string{"col5"}, "tbl8", []string{"col8"}, sqlparser.SetNull, sqlparser.SetNull))

		// FK from tbl4 referencing tbl9 that is not shard scoped of SET-NULL types.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl4", createFkDefinition([]string{"col_ref"}, "tbl9", []string{"col9"}, sqlparser.SetNull, sqlparser.SetNull))

		// FK from tbl6 referencing tbl7 that is shard scoped.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl6", createFkDefinition([]string{"col6"}, "tbl7", []string{"col7"}, sqlparser.NoAction, sqlparser.NoAction))
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl6", createFkDefinition([]string{"t6col6"}, "tbl7", []string{"t7col7"}, sqlparser.NoAction, sqlparser.NoAction))
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl6", createFkDefinition([]string{"t6col62"}, "tbl7", []string{"t7col72"}, sqlparser.NoAction, sqlparser.NoAction))

		// FK from tblrefDef referencing tbl20 that is shard scoped of SET-Default types.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tblrefDef", createFkDefinition([]string{"ref"}, "tbl20", []string{"col2"}, sqlparser.SetDefault, sqlparser.SetDefault))

		// FK from tbl_auth referencing tbl20 that is shard scoped of CASCADE types.
		_ = vschema.AddForeignKey("sharded_fk_allow", "tbl_auth", createFkDefinition([]string{"id"}, "tbl20", []string{"col2"}, sqlparser.Cascade, sqlparser.Cascade))
		s.addPKs(vschema, "sharded_fk_allow", []string{
			"tbl1", "tbl2", "tbl3", "tbl4", "tbl5", "tbl6", "tbl7", "tbl9", "tbl10",
			"multicol_tbl1", "multicol_tbl2", "tbl_auth", "tblrefDef", "tbl20",
		})
	}
	if vschema.Keyspaces["unsharded_fk_allow"] != nil {
		// u_tbl2(col2)  				-> u_tbl1(col1)  				Cascade.
		// u_tbl4(col41) 				-> u_tbl1(col14) 				Restrict.
		// u_tbl9(col9)  				-> u_tbl1(col1)  				Cascade Null.
		// u_tbl3(col2)  				-> u_tbl2(col2)  				Cascade Null.
		// u_tbl4(col4)  				-> u_tbl3(col3)  				Restrict.
		// u_tbl6(col6)  				-> u_tbl5(col5)  				Restrict.
		// u_tbl8(col8)  				-> u_tbl9(col9)  				Null Null.
		// u_tbl8(col8)  				-> u_tbl6(col6)  				Cascade Null.
		// u_tbl4(col4)  				-> u_tbl7(col7)  				Cascade Cascade.
		// u_tbl9(col9)  				-> u_tbl4(col4)  				Restrict Restrict.
		// u_tbl12(parent_id) 			-> u_tbl12(id)  				Restrict Restrict.
		// u_multicol_tbl2(cola, colb)  -> u_multicol_tbl1(cola, colb)  Null Null.
		// u_multicol_tbl3(cola, colb)  -> u_multicol_tbl2(cola, colb)  Cascade Cascade.

		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl2", createFkDefinition([]string{"col2"}, "u_tbl1", []string{"col1"}, sqlparser.Cascade, sqlparser.Cascade))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl9", createFkDefinition([]string{"col9"}, "u_tbl1", []string{"col1"}, sqlparser.SetNull, sqlparser.NoAction))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl4", createFkDefinition([]string{"col41"}, "u_tbl1", []string{"col14"}, sqlparser.NoAction, sqlparser.NoAction))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl3", createFkDefinition([]string{"col3"}, "u_tbl2", []string{"col2"}, sqlparser.SetNull, sqlparser.SetNull))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl4", createFkDefinition([]string{"col4"}, "u_tbl3", []string{"col3"}, sqlparser.Restrict, sqlparser.Restrict))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl6", createFkDefinition([]string{"col6"}, "u_tbl5", []string{"col5"}, sqlparser.DefaultAction, sqlparser.DefaultAction))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl8", createFkDefinition([]string{"col8"}, "u_tbl9", []string{"col9"}, sqlparser.SetNull, sqlparser.SetNull))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl8", createFkDefinition([]string{"col8"}, "u_tbl6", []string{"col6"}, sqlparser.Cascade, sqlparser.Cascade))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl4", createFkDefinition([]string{"col4"}, "u_tbl7", []string{"col7"}, sqlparser.Cascade, sqlparser.Cascade))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl9", createFkDefinition([]string{"col9"}, "u_tbl4", []string{"col4"}, sqlparser.Restrict, sqlparser.Restrict))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl11", createFkDefinition([]string{"col"}, "u_tbl10", []string{"col"}, sqlparser.Cascade, sqlparser.Cascade))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl", createFkDefinition([]string{"col"}, "sharded_fk_allow.s_tbl", []string{"col"}, sqlparser.Restrict, sqlparser.Restrict))

		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_multicol_tbl2", createFkDefinition([]string{"cola", "colb"}, "u_multicol_tbl1", []string{"cola", "colb"}, sqlparser.SetNull, sqlparser.SetNull))
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_multicol_tbl3", createFkDefinition([]string{"cola", "colb"}, "u_multicol_tbl2", []string{"cola", "colb"}, sqlparser.Cascade, sqlparser.Cascade))

		_ = vschema.AddUniqueKey("unsharded_fk_allow", "u_tbl9", []sqlparser.Expr{sqlparser.NewColName("col9")})
		_ = vschema.AddUniqueKey("unsharded_fk_allow", "u_tbl9", []sqlparser.Expr{&sqlparser.BinaryExpr{Operator: sqlparser.MultOp, Left: sqlparser.NewColName("col9"), Right: sqlparser.NewColName("foo")}})
		_ = vschema.AddUniqueKey("unsharded_fk_allow", "u_tbl9", []sqlparser.Expr{sqlparser.NewColName("col9"), sqlparser.NewColName("foo")})
		_ = vschema.AddUniqueKey("unsharded_fk_allow", "u_tbl9", []sqlparser.Expr{sqlparser.NewColName("foo"), sqlparser.NewColName("bar")})
		_ = vschema.AddUniqueKey("unsharded_fk_allow", "u_tbl9", []sqlparser.Expr{sqlparser.NewColName("bar"), sqlparser.NewColName("col9")})
		_ = vschema.AddUniqueKey("unsharded_fk_allow", "u_tbl8", []sqlparser.Expr{sqlparser.NewColName("col8")})

		// FK from u_tbl12 that is self-referential.
		_ = vschema.AddForeignKey("unsharded_fk_allow", "u_tbl12", createFkDefinition([]string{"parent_id"}, "u_tbl12", []string{"id"}, sqlparser.Restrict, sqlparser.Restrict))

		s.addPKs(vschema, "unsharded_fk_allow", []string{
			"u_tbl1", "u_tbl2", "u_tbl3", "u_tbl4", "u_tbl5", "u_tbl6", "u_tbl7", "u_tbl8", "u_tbl9", "u_tbl10", "u_tbl11", "u_tbl12",
			"u_multicol_tbl1", "u_multicol_tbl2", "u_multicol_tbl3",
		})
	}
}

func (s *planTestSuite) addPKs(vschema *vindexes.VSchema, ks string, tbls []string) {
	for _, tbl := range tbls {
		s.Require().NoError(vschema.AddPrimaryKey(ks, tbl, []string{"id"}))
	}
}

func (s *planTestSuite) addPKsProvided(vschema *vindexes.VSchema, ks string, tbls []string, pks []string) {
	for _, tbl := range tbls {
		s.Require().NoError(vschema.AddPrimaryKey(ks, tbl, pks))
	}
}

func (s *planTestSuite) TestSystemTables57() {
	// first we move everything to use 5.7 logic
	env, err := vtenv.New(vtenv.Options{
		MySQLServerVersion: "5.7.9",
	})
	s.Require().NoError(err)
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("info_schema57_cases.json", vw, false)
}

func (s *planTestSuite) TestSysVarSetDisabled() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.SysVarEnabled = false

	s.testFile("set_sysvar_disabled_cases.json", vw, false)
}

func (s *planTestSuite) TestViews() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.EnableViews = true

	s.testFile("view_cases.json", vw, false)

	// Verify buildDropView returns the expected destinations
	stmtShard, err := sqlparser.NewTestParser().Parse("drop view `user:-80`.a")
	s.Require().NoError(err)
	destShard, _, err := buildDropView(vw, stmtShard.(sqlparser.DDLStatement))
	s.Require().NoError(err)
	s.Require().Equal(key.DestinationShard("-80"), destShard)

	stmtKR, err := sqlparser.NewTestParser().Parse("drop view `user[-80]`.a")
	s.Require().NoError(err)
	destKR, _, err := buildDropView(vw, stmtKR.(sqlparser.DDLStatement))
	s.Require().NoError(err)
	s.Require().Equal("DestinationExactKeyRange(-80)", destKR.String())

	stmtKSID, err := sqlparser.NewTestParser().Parse("drop view `user[80]`.a")
	s.Require().NoError(err)
	destKSID, _, err := buildDropView(vw, stmtKSID.(sqlparser.DDLStatement))
	s.Require().NoError(err)
	s.Require().Equal(key.DestinationKeyspaceID([]byte{0x80}), destKSID)

	stmtAll, err := sqlparser.NewTestParser().Parse("drop view main.a")
	s.Require().NoError(err)
	destAll, _, err := buildDropView(vw, stmtAll.(sqlparser.DDLStatement))
	s.Require().NoError(err)
	s.Require().Equal(key.DestinationAllShards{}, destAll)
}

func (s *planTestSuite) TestOne() {
	reset := operators.EnableDebugPrinting()
	defer reset()

	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.setFks(vschema)
	s.addPKs(vschema, "user", []string{"user", "music"})
	s.addPKs(vschema, "main", []string{"unsharded"})
	s.addPKsProvided(vschema, "user", []string{"user_extra"}, []string{"id", "user_id"})
	s.addPKsProvided(vschema, "ordering", []string{"order"}, []string{"oid", "region_id"})
	s.addPKsProvided(vschema, "ordering", []string{"order_event"}, []string{"oid", "ename"})
	s.addPKsProvided(vschema, "main", []string{"source_of_ref"}, []string{"id"})

	s.testFile("onecase.json", vw, false)
}

func (s *planTestSuite) TestOneTPCC() {
	reset := operators.EnableDebugPrinting()
	defer reset()

	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/tpcc_schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("onecase.json", vw, false)
}

func (s *planTestSuite) TestOneWithMainAsDefault() {
	reset := operators.EnableDebugPrinting()
	defer reset()

	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.Vcursor.SetTarget("main")
	vw.Keyspace = &vindexes.Keyspace{Name: "main"}

	s.testFile("onecase.json", vw, false)
}

func (s *planTestSuite) TestOneWithSecondUserAsDefault() {
	reset := operators.EnableDebugPrinting()
	defer reset()

	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.Vcursor.SetTarget("second_user")
	vw.Keyspace = &vindexes.Keyspace{
		Name:    "second_user",
		Sharded: true,
	}

	s.testFile("onecase.json", vw, false)
}

func (s *planTestSuite) TestOneWithUserAsDefault() {
	reset := operators.EnableDebugPrinting()
	defer reset()

	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.Vcursor.SetTarget("user")
	vw.Keyspace = &vindexes.Keyspace{
		Name:    "user",
		Sharded: true,
	}

	s.testFile("onecase.json", vw, false)
}

func (s *planTestSuite) TestOneWithTPCHVSchema() {
	reset := operators.EnableDebugPrinting()
	defer reset()

	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/tpch_schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("onecase.json", vw, false)
}

func (s *planTestSuite) TestOneWith57Version() {
	reset := operators.EnableDebugPrinting()
	defer reset()
	// first we move everything to use 5.7 logic
	env, err := vtenv.New(vtenv.Options{
		MySQLServerVersion: "5.7.9",
	})
	s.Require().NoError(err)
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("onecase.json", vw, false)
}

func (s *planTestSuite) TestRubyOnRailsQueries() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/rails_schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("rails_cases.json", vw, false)
}

func (s *planTestSuite) TestOLTP() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/oltp_schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("oltp_cases.json", vw, false)
}

func (s *planTestSuite) TestTPCC() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/tpcc_schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("tpcc_cases.json", vw, false)
}

func (s *planTestSuite) TestTPCH() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/tpch_schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("tpch_cases.json", vw, false)
}

func BenchmarkOLTP(b *testing.B) {
	benchmarkWorkload(b, "oltp")
}

func BenchmarkTPCC(b *testing.B) {
	benchmarkWorkload(b, "tpcc")
}

func BenchmarkTPCH(b *testing.B) {
	benchmarkWorkload(b, "tpch")
}

func benchmarkWorkload(b *testing.B, name string) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(b, "vschemas/"+name+"_schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(b, err)

	testCases := readJSONTests(name + "_cases.json")
	b.ResetTimer()
	benchmarkPlanner(b, Gen4, testCases, vw)
}

func (s *planTestSuite) TestBypassPlanningShardTargetFromFile() {
	vschema := &vschemawrapper.VSchemaWrapper{
		V: loadSchema(s.T(), "vschemas/schema.json", true),
		Keyspace: &vindexes.Keyspace{
			Name:    "main",
			Sharded: false,
		},
		TabletType_: topodatapb.TabletType_PRIMARY,
		Dest:        key.DestinationShard("-80"),
		Env:         vtenv.NewTestEnv(),
	}

	s.testFile("bypass_shard_cases.json", vschema, false)
}

func (s *planTestSuite) TestBypassPlanningKeyrangeTargetFromFile() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	keyRange, _ := key.ParseShardingSpec("-")
	vw.Dest = key.DestinationExactKeyRange{KeyRange: keyRange[0]}

	vw.Vcursor.SetTarget("main")
	vw.Keyspace = &vindexes.Keyspace{Name: "main"}

	s.testFile("bypass_keyrange_cases.json", vw, false)
}

func (s *planTestSuite) TestWithDefaultKeyspaceFromFile() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// We are testing this separately so we can set a default keyspace
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.Vcursor.SetTarget("main")
	vw.Keyspace = &vindexes.Keyspace{Name: "main"}

	ts := memorytopo.NewServer(ctx, "cell1")
	ts.CreateKeyspace(ctx, "main", &topodatapb.Keyspace{})
	ts.CreateKeyspace(ctx, "user", &topodatapb.Keyspace{})
	// Create a cache to use for lookups of the sidecar database identifier
	// in use by each keyspace.
	_, created := sidecardb.NewIdentifierCache(func(ctx context.Context, keyspace string) (string, error) {
		ki, err := ts.GetKeyspace(ctx, keyspace)
		if err != nil {
			return "", err
		}
		return ki.SidecarDbName, nil
	})
	s.Require().True(created)

	s.testFile("alterVschema_cases.json", vw, false)
	s.testFile("ddl_cases.json", vw, false)
	s.testFile("migration_cases.json", vw, false)
	s.testFile("flush_cases.json", vw, false)
	s.testFile("show_cases.json", vw, false)
	s.testFile("call_cases.json", vw, false)
}

func (s *planTestSuite) TestSingleUnshardedKeyspace() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/unsharded_schema.json", false)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("unsharded_cases.json", vw, false)
}

func (s *planTestSuite) TestWithDefaultKeyspaceFromFileSharded() {
	// We are testing this separately so we can set a default keyspace
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.Vcursor.SetTarget("second_user")
	vw.Keyspace = &vindexes.Keyspace{
		Name:    "second_user",
		Sharded: true,
	}

	s.testFile("select_cases_with_default.json", vw, false)
}

func (s *planTestSuite) TestWithUserDefaultKeyspaceFromFileSharded() {
	// We are testing this separately so we can set a default keyspace
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.Vcursor.SetTarget("user")
	vw.Keyspace = &vindexes.Keyspace{
		Name:    "user",
		Sharded: true,
	}

	s.testFile("select_cases_with_user_as_default.json", vw, false)
	s.testFile("dml_cases_with_user_as_default.json", vw, false)
}

func (s *planTestSuite) TestWithSystemSchemaAsDefaultKeyspace() {
	// We are testing this separately so we can set a default keyspace
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	vw.Keyspace = &vindexes.Keyspace{Name: "information_schema"}

	s.testFile("sysschema_default.json", vw, false)
}

func (s *planTestSuite) TestOtherPlanningFromFile() {
	// We are testing this separately so we can set a default keyspace
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("other_read_cases.json", vw, false)

	vw.Vcursor.SetTarget("main")
	vw.Keyspace = &vindexes.Keyspace{Name: "main"}
	s.testFile("other_admin_cases.json", vw, false)
}

func (s *planTestSuite) TestMirrorPlanning() {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/mirror_schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("mirror_cases.json", vw, false)
}

func (s *planTestSuite) TestOneMirror() {
	reset := operators.EnableDebugPrinting()
	defer reset()

	env := vtenv.NewTestEnv()
	vschema := loadSchema(s.T(), "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	s.Require().NoError(err)

	s.testFile("onecase.json", vw, false)
}

func loadSchema(t testing.TB, filename string, setCollation bool) *vindexes.VSchema {
	formal, err := vindexes.LoadFormal(locateFile(filename))
	require.NoError(t, err)
	vschema := vindexes.BuildVSchema(formal, sqlparser.NewTestParser())
	require.NoError(t, err)
	for _, ks := range vschema.Keyspaces {
		require.NoError(t, ks.Error)

		// adding view in user keyspace
		if ks.Keyspace.Name == "user" {
			err = vschema.AddView(ks.Keyspace.Name, "user_details_view", "select user.id, user_extra.col from user join user_extra on user.id = user_extra.user_id", sqlparser.NewTestParser())
			require.NoError(t, err)
			err = vschema.AddUDF(ks.Keyspace.Name, "udf_aggr")
			require.NoError(t, err)
		}

		// setting a default value to all the text columns in the tables of this keyspace
		// so that we can "simulate" a real case scenario where the vschema is aware of
		// columns' collations.
		if setCollation {
			for _, table := range ks.Tables {
				for i, col := range table.Columns {
					if sqltypes.IsText(col.Type) && col.CollationName == "" {
						table.Columns[i].CollationName = "latin1_swedish_ci"
					}
				}
			}
		}
	}
	return vschema
}

// createFkDefinition is a helper function to create a Foreign key definition struct from the columns used in it provided as list of strings.
func createFkDefinition(childCols []string, parentTableName string, parentCols []string, onUpdate, onDelete sqlparser.ReferenceAction) *sqlparser.ForeignKeyDefinition {
	pKs, pTbl, _ := sqlparser.NewTestParser().ParseTable(parentTableName)
	return &sqlparser.ForeignKeyDefinition{
		Source: sqlparser.MakeColumns(childCols...),
		ReferenceDefinition: &sqlparser.ReferenceDefinition{
			ReferencedTable:   sqlparser.NewTableNameWithQualifier(pTbl, pKs),
			ReferencedColumns: sqlparser.MakeColumns(parentCols...),
			OnUpdate:          onUpdate,
			OnDelete:          onDelete,
		},
	}
}

func (s *planTestSuite) testFile(filename string, vschema *vschemawrapper.VSchemaWrapper, render bool) {
	opts := jsondiff.DefaultConsoleOptions()

	s.Run(filename, func() {
		t := s.T()
		failed := false
		var expected []PlanTest
		for _, tcase := range readJSONTests(filename) {
			testName := tcase.Comment
			if testName == "" {
				testName = tcase.Query
			}
			if tcase.Query == "" {
				continue
			}
			current := PlanTest{
				Comment: tcase.Comment,
				Query:   tcase.Query,
				SkipE2E: tcase.SkipE2E,
			}
			vschema.Version = Gen4
			out := getPlanOutput(tcase, vschema, render)

			// our expectation for the planner on the query is one of three
			// - produces same plan as expected
			// - produces a different plan than expected
			// - fails to produce a plan
			t.Run(testName, func(t *testing.T) {
				defer func() {
					if t.Failed() {
						failed = true
					}
				}()
				compare, s := jsondiff.Compare(tcase.Plan, []byte(out), &opts)
				if compare != jsondiff.FullMatch {
					message := fmt.Sprintf("%s\nDiff:\n%s\n[%s] \n[%s]", filename, s, tcase.Plan, out)
					if tcase.Skip {
						t.Skip(message)
					} else {
						assert.Fail(t, message)
					}
				} else if tcase.Skip {
					assert.Failf(t, "skipped query is correct", "query is correct even though it is skipped:\n %s", tcase.Query)
				}
				current.Plan = []byte(out)
			})
			expected = append(expected, current)
		}
		if s.outputDir != "" && failed {
			name := strings.TrimSuffix(filename, filepath.Ext(filename))
			name = filepath.Join(s.outputDir, name+".json")
			file, err := os.Create(name)
			require.NoError(t, err)
			enc := json.NewEncoder(file)
			enc.SetEscapeHTML(false)
			enc.SetIndent("", "  ")
			err = enc.Encode(expected)
			if err != nil {
				require.NoError(t, err)
			}
		}
	})
}

func readJSONTests(filename string) []PlanTest {
	var output []PlanTest
	file, err := os.Open(locateFile(filename))
	if err != nil {
		panic(err)
	}
	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	err = dec.Decode(&output)
	if err != nil {
		panic(err)
	}
	return output
}

func getPlanOutput(tcase PlanTest, vschema *vschemawrapper.VSchemaWrapper, render bool) (out string) {
	defer func() {
		if r := recover(); r != nil {
			out = fmt.Sprintf("panicked: %v\n%s", r, string(debug.Stack()))
		}
	}()
	plan, err := TestBuilder(tcase.Query, vschema, vschema.CurrentDb())
	if render && plan != nil {
		viz, err := engine.GraphViz(plan.Instructions)
		if err == nil {
			_ = viz.Render()
		}
	}
	return getPlanOrErrorOutput(err, plan)
}

func getPlanOrErrorOutput(err error, plan *engine.Plan) string {
	if err != nil {
		return "\"" + err.Error() + "\""
	}
	b := new(bytes.Buffer)
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	err = enc.Encode(plan)
	if err != nil {
		panic(err)
	}
	return b.String()
}

func locateFile(name string) string {
	return "testdata/" + name
}

var benchMarkFiles = []string{"from_cases.json", "filter_cases.json", "large_cases.json", "aggr_cases.json", "select_cases.json", "union_cases.json"}

func BenchmarkPlanner(b *testing.B) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(b, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(b, err)

	for _, filename := range benchMarkFiles {
		testCases := readJSONTests(filename)
		b.Run(filename+"-gen4", func(b *testing.B) {
			benchmarkPlanner(b, Gen4, testCases, vw)
		})
	}
}

func BenchmarkSemAnalysis(b *testing.B) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(b, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(b, err)

	for b.Loop() {
		for _, filename := range benchMarkFiles {
			for _, tc := range readJSONTests(filename) {
				exerciseAnalyzer(tc.Query, vw.CurrentDb(), vw)
			}
		}
	}
}

func exerciseAnalyzer(query, database string, s semantics.SchemaInformation) {
	defer func() {
		// if analysis panics, let's just continue. this is just a benchmark
		recover()
	}()

	ast, err := sqlparser.NewTestParser().Parse(query)
	if err != nil {
		return
	}
	sel, ok := ast.(sqlparser.SelectStatement)
	if !ok {
		return
	}

	_, _ = semantics.Analyze(sel, database, s)
}

func BenchmarkSelectVsDML(b *testing.B) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(b, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(b, err)

	dmlCases := readJSONTests("dml_cases.json")
	selectCases := readJSONTests("select_cases.json")

	rand.Shuffle(len(dmlCases), func(i, j int) {
		dmlCases[i], dmlCases[j] = dmlCases[j], dmlCases[i]
	})

	rand.Shuffle(len(selectCases), func(i, j int) {
		selectCases[i], selectCases[j] = selectCases[j], selectCases[i]
	})

	b.Run("DML (random sample, N=32)", func(b *testing.B) {
		benchmarkPlanner(b, Gen4, dmlCases[:32], vw)
	})

	b.Run("Select (random sample, N=32)", func(b *testing.B) {
		benchmarkPlanner(b, Gen4, selectCases[:32], vw)
	})
}

func BenchmarkBaselineVsMirrored(b *testing.B) {
	env := vtenv.NewTestEnv()
	baseline := loadSchema(b, "vschemas/mirror_schema.json", true)
	baseline.MirrorRules = map[string]*vindexes.MirrorRule{}
	bvw, err := vschemawrapper.NewVschemaWrapper(env, baseline, TestBuilder)
	require.NoError(b, err)

	mirroredSchema := loadSchema(b, "vschemas/mirror_schema.json", true)
	mvw, err := vschemawrapper.NewVschemaWrapper(env, mirroredSchema, TestBuilder)
	require.NoError(b, err)

	cases := readJSONTests("mirror_cases.json")

	b.Run("Baseline", func(b *testing.B) {
		benchmarkPlanner(b, Gen4, cases, bvw)
	})

	b.Run("Mirrored", func(b *testing.B) {
		benchmarkPlanner(b, Gen4, cases, mvw)
	})
}

func benchmarkPlanner(b *testing.B, version plancontext.PlannerVersion, testCases []PlanTest, vschema *vschemawrapper.VSchemaWrapper) {
	b.ReportAllocs()
	for n := 0; n < b.N; n++ {
		for _, tcase := range testCases {
			if len(tcase.Plan) > 0 {
				vschema.Version = version
				_, _ = TestBuilder(tcase.Query, vschema, vschema.CurrentDb())
			}
		}
	}
}
