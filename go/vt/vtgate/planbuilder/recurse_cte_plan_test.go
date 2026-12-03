package planbuilder

import (
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/vschemawrapper"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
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

	queries := []string{
		"with recursive w as (select 'a' as t union all select e.t from w join (select table_name as p, table_name as t from information_schema.tables union all select table_name, table_name from information_schema.tables) e on e.p = w.t) select t from w",
		"with recursive w as (select 'a' as t union all select e.t from (select table_name as p, table_name as t from information_schema.tables union all select table_name, table_name from information_schema.tables) e join w on e.p = w.t) select t from w",
		"with recursive w as (select 'a' as t union all select e.t from w left join (select table_name as p, table_name as t from information_schema.tables union all select table_name, table_name from information_schema.tables) e on e.p = w.t) select t from w",
		"with recursive w as (select 'a' as t union all select w.t from w join (select table_name as p, table_name as t from information_schema.tables union all select table_name, table_name from information_schema.tables) e on e.p = w.t) select t from w",
	}

	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			plan, err := TestBuilder(query, vw, "")
			require.NoError(t, err)
			require.NotNil(t, plan)
			t.Logf("plan instructions=%T", plan.Instructions)
		})
	}
}
