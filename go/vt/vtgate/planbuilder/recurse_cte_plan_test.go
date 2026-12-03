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

func TestRecursiveCTELeftJoinUnmerged(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	tests := []struct {
		name               string
		query              string
		expectedRightQuery string
		expectedOpcode     engine.Opcode
	}{
		{
			name:               "unmerged cte on left of left join preserves ON predicate and join",
			query:              "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM w LEFT JOIN user e ON e.id = w.id) SELECT * FROM w",
			expectedRightQuery: "select e.id from `user` as e where e.id = :w_id",
			expectedOpcode:     engine.EqualUnique,
		},
		{
			name:               "unmerged cte on right of left join preserves ON predicate and join",
			query:              "WITH RECURSIVE w AS (SELECT id FROM user UNION ALL SELECT e.id FROM user e LEFT JOIN w ON e.id = w.id) SELECT * FROM w",
			expectedRightQuery: "select 1 from dual where :e_id = :w_id",
			expectedOpcode:     engine.Reference,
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

			var foundJoin *engine.Join
			var walk func(engine.Primitive)
			walk = func(node engine.Primitive) {
				if jn, ok := node.(*engine.Join); ok && foundJoin == nil {
					foundJoin = jn
				}
				inputs, _ := node.Inputs()
				for _, in := range inputs {
					walk(in)
				}
			}
			walk(rcte.Term)
			require.NotNil(t, foundJoin, "expected LEFT JOIN to stay outside Route as *engine.Join")
			require.Equal(t, engine.LeftJoin, foundJoin.Opcode)

			rhsRoute, ok := foundJoin.Right.(*engine.Route)
			require.True(t, ok, "expected *engine.Route on RHS of Join, got %T", foundJoin.Right)
			require.Equal(t, tc.expectedRightQuery, rhsRoute.Query)
			if tc.expectedOpcode != 0 {
				require.Equal(t, tc.expectedOpcode, rhsRoute.RoutingParameters.Opcode)
			}
		})
	}
}
