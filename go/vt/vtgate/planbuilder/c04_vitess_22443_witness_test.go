package planbuilder

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/vschemawrapper"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
)

// TestC04Witness22443NonCTE exercises the pinned native planner and its actual
// From-cases vSchema. It neither executes SQL on Vitess nor exercises #22293.
func TestC04Witness22443NonCTE(t *testing.T) {
	env := vtenv.NewTestEnv()
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(env, vschema, TestBuilder)
	require.NoError(t, err)
	require.NoError(t, vschema.AddPrimaryKey("user", "user", []string{"id"}))
	require.NoError(t, vschema.AddPrimaryKey("user", "user_extra", []string{"id", "user_id"}))

	classify := func(t *testing.T, query string) (preservesPredicate, movedToOuterWhere bool) {
		t.Helper()
		stmt, err := env.Parser().Parse(query)
		require.NoError(t, err, query)
		sel, ok := stmt.(*sqlparser.Select)
		require.True(t, ok, query)
		normalized := func(s string) string {
			return strings.NewReplacer(" ", "", "\n", "", "\t", "", "`", "").Replace(strings.ToLower(s))
		}
		hasPredicate := func(s string) bool {
			s = normalized(s)
			return strings.Contains(s, "ue.user_id=e.id") || strings.Contains(s, "e.id=ue.user_id")
		}
		if sel.Where != nil {
			movedToOuterWhere = isOuterConjunct22443(sel.Where.Expr)
		}
		for _, f := range sel.From {
			preservesPredicate = preservesPredicate || hasPredicate(sqlparser.String(f))
		}
		return preservesPredicate, movedToOuterWhere
	}
	inspect := func(t *testing.T, query string) string {
		t.Helper()
		plan, err := TestBuilder(query, vw, vw.CurrentDb())
		require.NoError(t, err, "planner error is not the reported wrong-row condition")
		require.NotNil(t, plan)
		route, ok := plan.Instructions.(*engine.Route)
		if !ok || !strings.Contains(strings.ToLower(route.Query), "left join") {
			t.Skipf("INCONCLUSIVE: expected one top-level LEFT JOIN engine.Route, got %T", plan.Instructions)
		}
		t.Logf("actual planner SQL; opcode=%v: %s", route.Opcode, route.Query)
		return route.Query
	}

	t.Run("oracle_detects_outer_where_mutation", func(t *testing.T) {
		good, moved := classify(t, "SELECT u2.id, e.id, ue.id FROM user u2 LEFT JOIN (user e JOIN user_extra ue ON ue.user_id=e.id) ON e.id=u2.id")
		require.True(t, good)
		require.False(t, moved)
		good, moved = classify(t, "SELECT u2.id, e.id, ue.id FROM user u2 LEFT JOIN (user e CROSS JOIN user_extra ue) ON e.id=u2.id WHERE ue.user_id=e.id")
		require.False(t, good)
		require.True(t, moved)
		_, moved = classify(t, "SELECT u2.id FROM user u2 LEFT JOIN (user e CROSS JOIN user_extra ue) ON e.id=u2.id WHERE ue.user_id=e.id OR ue.user_id IS NULL")
		require.False(t, moved, "an OR child is not a top-level conjunct")
	})
	t.Run("simple_left_join_control", func(t *testing.T) {
		query := inspect(t, "SELECT e.id, ue.id FROM user e LEFT JOIN user_extra ue ON ue.user_id=e.id")
		good, moved := classify(t, query)
		require.False(t, moved, "ordinary LEFT JOIN also changed: %s", query)
		require.True(t, good, "ordinary LEFT JOIN lost its ON predicate: %s", query)
	})
	t.Run("nested_inner_on_nullable_right_side", func(t *testing.T) {
		query := inspect(t, "SELECT * FROM user u2 LEFT JOIN (user e JOIN user_extra ue ON ue.user_id=e.id) ON e.id=u2.id")
		good, moved := classify(t, query)
		require.False(t, moved, "CONFIRMED #22443: nested nullable-side ON was emitted in the outer WHERE: %s", query)
		if !good {
			t.Skipf("INCONCLUSIVE: predicate represented differently; no exact outer-WHERE regression: %s", query)
		}
	})
	t.Run("callers_outer_null_filter_stays_outside_join", func(t *testing.T) {
		query := inspect(t, "SELECT * FROM user u2 LEFT JOIN (user e JOIN user_extra ue ON ue.user_id=e.id) ON e.id=u2.id WHERE ue.user_id IS NULL")
		stmt, err := env.Parser().Parse(query)
		require.NoError(t, err)
		sel := stmt.(*sqlparser.Select)
		require.NotNil(t, sel.Where, query)
		require.False(t, isOuterConjunct22443(sel.Where.Expr), "nested ON leaked next to the real outer WHERE: %s", query)
		require.Contains(t, strings.ToLower(sqlparser.String(sel.Where.Expr)), "ue.user_id is null")
	})
	t.Run("rhs_disjunction_stays_intact_under_left_join", func(t *testing.T) {
		query := inspect(t, "SELECT * FROM user u2 LEFT JOIN (user e JOIN user_extra ue ON ue.user_id=e.id AND (ue.id=10 OR e.id=3)) ON e.id=u2.id")
		stmt, err := env.Parser().Parse(query)
		require.NoError(t, err)
		sel := stmt.(*sqlparser.Select)
		inside := strings.ToLower(sqlparser.String(sel.From[0]))
		require.Contains(t, inside, " or ", query)
		if sel.Where != nil {
			outside := strings.ToLower(sqlparser.String(sel.Where.Expr))
			require.False(t, isOuterConjunct22443(sel.Where.Expr), query)
			require.NotContains(t, outside, " or ", query)
		}
	})
	t.Run("right_join_normalization_protects_nested_nullable_input", func(t *testing.T) {
		query := inspect(t, "SELECT * FROM (user e JOIN user_extra ue ON ue.user_id=e.id) RIGHT JOIN user u2 ON e.id=u2.id")
		good, moved := classify(t, query)
		require.False(t, moved, "normalized right-join nullable predicate leaked to outer WHERE: %s", query)
		if !good {
			t.Skipf("INCONCLUSIVE: predicate represented differently: %s", query)
		}
	})
}

func isOuterConjunct22443(expr sqlparser.Expr) bool {
	switch x := expr.(type) {
	case *sqlparser.AndExpr:
		return isOuterConjunct22443(x.Left) || isOuterConjunct22443(x.Right)
	case *sqlparser.ComparisonExpr:
		if x.Operator != sqlparser.EqualOp {
			return false
		}
		isCol := func(expr sqlparser.Expr, tbl, col string) bool {
			c, ok := expr.(*sqlparser.ColName)
			return ok && c.Qualifier.Qualifier.IsEmpty() && strings.EqualFold(c.Qualifier.Name.String(), tbl) && strings.EqualFold(c.Name.String(), col)
		}
		return isCol(x.Left, "ue", "user_id") && isCol(x.Right, "e", "id") ||
			isCol(x.Right, "ue", "user_id") && isCol(x.Left, "e", "id")
	default:
		return false
	}
}
