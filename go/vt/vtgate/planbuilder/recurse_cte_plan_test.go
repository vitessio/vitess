package planbuilder

import (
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
		{
			name:         "cte on right of left join merges with UNION DISTINCT",
			query:        "WITH RECURSIVE w AS (SELECT 1 AS id UNION SELECT e.id FROM unsharded e LEFT JOIN w ON e.id = w.id) SELECT * FROM w",
			expectedJoin: "left join w on e.id = w.id",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := TestBuilder(tc.query, vw, "")
			require.NoError(t, err)
			require.NotNil(t, plan)

			route, ok := plan.Instructions.(*engine.Route)
			require.True(t, ok, "expected single-tablet merged *engine.Route, got %T", plan.Instructions)
			require.Equal(t, engine.Unsharded, route.RoutingParameters.Opcode)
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
		name                     string
		query                    string
		expectedTermQuery        string
		expectedOpcode           engine.Opcode
		expectedNoRoutesHandling bool
	}{
		{
			name:              "unmerged cte on left of left join preserves ON predicate and null extension",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.id = w.id) SELECT * FROM w",
			expectedTermQuery: "select e.id from (select 1 from dual) as _vt_cte left join `user` as e on e.id = :w_id",
			expectedOpcode:    engine.EqualUnique,
			// A NULL :w_id resolves to no destination; the preserved dual row
			// must still be produced by running the query on an arbitrary shard.
			expectedNoRoutesHandling: true,
		},
		{
			name:              "unmerged cte on right of left join preserves ON predicate and join",
			query:             "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM user e LEFT JOIN w ON e.id = w.id) SELECT * FROM w",
			expectedTermQuery: "select e.id from `user` as e left join (select 1 from dual) as _vt_cte on e.id = :w_id",
			expectedOpcode:    engine.Scatter,
			// The preserved side is the real table; no destination means no rows.
			expectedNoRoutesHandling: false,
		},
		{
			name:                     "composite inner join then left join unwraps ON predicates",
			query:                    "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM w JOIN user u ON u.id = w.id LEFT JOIN user e ON e.id = u.id AND e.id = w.id) SELECT * FROM w",
			expectedTermQuery:        "select e.id from `user` as u left join `user` as e on e.id = u.id and e.id = :w_id where u.id = :w_id",
			expectedOpcode:           engine.EqualUnique,
			expectedNoRoutesHandling: false,
		},
		{
			name:                     "synthetic dual alias avoids user alias collision",
			query:                    "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT _vt_cte.id FROM w LEFT JOIN user AS _vt_cte ON _vt_cte.id = w.id) SELECT * FROM w",
			expectedTermQuery:        "select _vt_cte.id from (select 1 from dual) as _vt_cte_1 left join `user` as _vt_cte on _vt_cte.id = :w_id",
			expectedOpcode:           engine.EqualUnique,
			expectedNoRoutesHandling: true,
		},
		{
			name:                     "filter on unmerged cte keeps dual placeholder and predicate",
			query:                    "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.id = w.id WHERE :keep = 1) SELECT * FROM w",
			expectedTermQuery:        "select e.id from (select 1 from dual) as _vt_cte left join `user` as e on e.id = :w_id where :keep = 1",
			expectedOpcode:           engine.EqualUnique,
			expectedNoRoutesHandling: true,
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
			require.Len(t, routes, 1)
			require.Equal(t, tc.expectedOpcode, routes[0].RoutingParameters.Opcode)
			require.Equal(t, tc.expectedTermQuery, routes[0].Query)
			require.Equal(t, tc.expectedNoRoutesHandling, routes[0].NoRoutesSpecialHandling)
			require.NotContains(t, routes[0].Query, "JP(")
			require.NotContains(t, routes[0].FieldQuery, "JP(")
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
