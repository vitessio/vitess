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
	"fmt"
	"slices"
	"strconv"
	"strings"

	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/tableacl"
)

// How table names that refer to CTEs are handled
//
// A table name in a statement may refer to a common table expression (CTE)
// instead of a table. A CTE needs no permission of its own, but the tables
// its definition reads do.
//
// MySQL works out which tables a CTE's definition reads each time the CTE
// is used, not once where it is written, and it does so with the WITH
// clauses visible where the CTE is used. The same definition can therefore
// read different tables depending on where it is used:
//
//	WITH c AS (SELECT a FROM t)
//	SELECT a FROM (WITH t AS (SELECT 5 a) SELECT a FROM c) d
//
// c is used inside the derived table, where t is the inner CTE, so this
// statement reads no table at all.
//
// The walk does the same. When it meets a name that refers to a CTE, it
// walks the CTE's definition right there, with the WITH clauses visible
// there (resolveCTE). A CTE that is never used is never walked, just as
// MySQL never reads it. While it walks a definition, the definition's own
// WITH clause shows only the CTEs written before it, plus the CTE itself if
// the clause is RECURSIVE (definitionFrame). As a result, a CTE whose
// definition is being walked further up is hidden, and its name refers to
// an outer CTE of the same name or to the table.
//
// Since every use walks a definition again, CTEs that use other CTEs
// several times can ask for a lot of walking. Four things bound it:
//
//   - A definition walked again with the same CTEs visible finds the same
//     tables, so it is walked only once (permissionBuilder.resolved).
//   - Each query block is searched for its tables and nested queries only
//     once (permissionBuilder.outlines). Walking a definition again costs
//     nothing for the expressions in it, however large they are.
//   - The walk does at most maxCTEResolutionWork work on the CTEs of a
//     statement. The first walk of each definition is free: it skips the
//     definitions of the WITH clauses nested in it, which are walked where
//     they are used, so all first walks together visit each part of the
//     statement at most once, as the walk of a statement without CTEs does.
//   - Definitions are walked inside one another at most maxCTENesting deep.
//
// A statement that goes past either limit gets tablesUndetermined.

type (
	// Permission associates the required access permission
	// for each table.
	Permission struct {
		TableName string
		Role      tableacl.Role
	}

	// permissionBuilder collects the permissions of one statement.
	permissionBuilder struct {
		permissions []Permission
		// undetermined is set when permissions may not name every table
		// the statement uses (see BuildPermissions).
		undetermined bool

		// remaining is how much more work the walk may do on CTEs (see
		// maxCTEResolutionWork). exhausted is set when it runs out, or when
		// definitions nest deeper than maxCTENesting, and the walk stops
		// walking definitions from then on.
		remaining int
		exhausted bool
		// resolved holds every definition walked so far, with the CTEs that
		// were visible while it was walked.
		resolved map[cteResolution]struct{}
		// walked holds every CTE whose definition was walked at least once,
		// with any CTEs visible. Only the walks after the first are charged
		// what they visit.
		walked map[*sqlparser.CommonTableExpr]struct{}
		// withIDs numbers the WITH clauses, for the keys of resolved.
		withIDs map[*sqlparser.With]int
		// names indexes the CTEs of large WITH clauses by name (see
		// indexCTE).
		names map[*sqlparser.With]map[string]int
		// outlines holds the outline of every query block walked as part of
		// a definition, as it may be walked again.
		outlines map[sqlparser.SQLNode]*outline
		// seen holds every permission collected so far, from the moment
		// the first definition is walked. Inside a definition, a permission
		// already collected is not added again, so a CTE used many times
		// adds its tables once. Outside definitions, every permission is
		// added. resolves counts the definitions being walked right now.
		seen     map[Permission]struct{}
		resolves int
	}

	// cteFrame is a WITH clause visible at the current point of the walk.
	// visible is how many of its CTEs, counted from the first, a name can
	// refer to: all of them, except while the definition of one of them is
	// walked. self is set while the definition of a CTE of a RECURSIVE
	// clause is walked; that CTE is the last one visible.
	cteFrame struct {
		with    *sqlparser.With
		visible int
		self    bool
	}

	// cteEnv is what the walk knows at one point of a statement: the WITH
	// clauses visible there, outermost first. The zero value sees no CTE.
	cteEnv struct {
		frames []cteFrame
		// charged is set while a definition is walked again: what that walk
		// visits is charged to the work limit.
		charged bool
	}

	// outline is all the walk needs to know about a query block: the tables
	// named in its FROM, if it is a SELECT, and the queries nested directly
	// in it, in the order they are written. For a UNION it covers only the
	// UNION's own ORDER BY, LIMIT and INTO, not its arms.
	outline struct {
		tables  []sqlparser.TableName
		queries []sqlparser.SQLNode
	}

	// cteResolution is a key of permissionBuilder.resolved: a CTE, and the
	// CTEs visible while its definition is walked, encoded by scopeKey.
	cteResolution struct {
		cte   *sqlparser.CommonTableExpr
		scope string
	}
)

// BuildPermissions returns the permissions a statement needs on the tables it
// uses, and whether that list may be incomplete: the parser couldn't tell
// which tables part of the statement uses, or the statement's CTEs need more
// walking than maxCTEResolutionWork and maxCTENesting allow. Under strict
// table ACL, the executor denies such a statement.
func BuildPermissions(stmt sqlparser.Statement) ([]Permission, bool) {
	b := &permissionBuilder{remaining: maxCTEResolutionWork}
	b.statement(stmt)
	return b.permissions, b.undetermined
}

// statement adds the permissions stmt needs.
func (b *permissionBuilder) statement(stmt sqlparser.Statement) {
	// All Statement types myst be covered here.
	switch node := stmt.(type) {
	case *sqlparser.Select:
		if _, ok := node.GetColumns()[0].(*sqlparser.Nextval); ok {
			// A NEXT VALUE plan allocates from the sequence named in FROM,
			// which the planner resolves against the real schema; any WITH
			// clause or subquery is never executed. Require WRITER on the
			// sequence itself, ignoring CTE names that may shadow it.
			b.tableExprs(node.From, tableacl.WRITER, cteEnv{})
			break
		}
		b.subquery(node, cteEnv{})
	case *sqlparser.Union:
		b.subquery(node, cteEnv{})
	case *sqlparser.Insert:
		b.tableExprs([]sqlparser.TableExpr{node.Table}, tableacl.WRITER, cteEnv{})
		b.subquery(node, cteEnv{})
	case *sqlparser.Update:
		// A CTE joined into the statement is a read source, never a write
		// target, so the statement's own CTE names carry no WRITER permission.
		b.tableExprs(node.TableExprs, tableacl.WRITER, cteEnv{}.with(node.With))
		b.subquery(node, cteEnv{})
	case *sqlparser.Delete:
		b.tableExprs(node.TableExprs, tableacl.WRITER, cteEnv{}.with(node.With))
		b.subquery(node, cteEnv{})
	case sqlparser.DDLStatement:
		for _, t := range node.AffectedTables() {
			b.tableName(t, tableacl.ADMIN, cteEnv{})
		}
		// CREATE TABLE ... AS SELECT copies the selected rows when it runs, so
		// the source tables are read. A CREATE TABLE the parser could only partially parse
		// keeps just the prefix it understood and is forwarded to MySQL as the
		// client's raw text, so its body is opaque, and some opaque bodies
		// copy rows (`(select ...)`, `AS TABLE t`, an EXCEPT source the parser
		// truncated). Its table set is therefore undetermined and the executor
		// fails closed on it under strict table ACL; a valid statement in
		// syntax the grammar lacks is denied along with them.
		switch ddl := node.(type) {
		case *sqlparser.CreateTable:
			switch {
			case !ddl.IsFullyParsed():
				b.undetermined = true
			case ddl.Select != nil:
				b.subquery(ddl.Select, cteEnv{})
			}
			if ddl.TableSpec != nil {
				b.tableOptions(ddl.TableSpec.Options)
			}
			// CREATE TABLE ... LIKE copies a MERGE source's UNION list, so it
			// binds the new table to the same tables. That list isn't in the
			// statement, so the source itself requires READER and WRITER,
			// through which a caller can already read and write those tables.
			if ddl.OptLike != nil {
				source := ddl.OptLike.LikeTable
				b.tableName(source, tableacl.READER, cteEnv{})
				b.tableName(source, tableacl.WRITER, cteEnv{})
			}
		case *sqlparser.AlterTable:
			// A partially parsed ALTER TABLE is forwarded to MySQL as the
			// client's raw text, so the planner can't see what its unparsed
			// tail names; its table set is undetermined.
			if !ddl.IsFullyParsed() {
				b.undetermined = true
			}
			for _, opt := range ddl.AlterOptions {
				if opts, ok := opt.(sqlparser.TableOptions); ok {
					b.tableOptions(opts)
				}
			}
			// EXCHANGE PARTITION swaps the rows of the named table with
			// those of a partition of the altered table, so the caller can
			// then read and write each table's rows under the other's name.
			// ADMIN on the altered table is already required above.
			if spec := ddl.PartitionSpec; spec != nil && spec.Action == sqlparser.ExchangeAction {
				named := spec.TableName
				b.tableName(named, tableacl.ADMIN, cteEnv{})
				for _, t := range []sqlparser.TableName{named, ddl.Table} {
					b.tableName(t, tableacl.READER, cteEnv{})
					b.tableName(t, tableacl.WRITER, cteEnv{})
				}
			}
		case *sqlparser.CreateView:
			// A view reads nothing when it is defined, but it reads its
			// source tables as the tablet's MySQL user every time it is
			// queried, and the ACL then sees only the view's name. So the
			// source is checked here, as MySQL requires SELECT on it to
			// define the view.
			b.subquery(ddl.Select, cteEnv{})
		case *sqlparser.AlterView:
			b.subquery(ddl.Select, cteEnv{})
		}
	case
		*sqlparser.AlterMigration,
		*sqlparser.RevertMigration,
		*sqlparser.ShowMigrationLogs,
		*sqlparser.ShowThrottledApps,
		*sqlparser.ShowThrottlerStatus:
		b.permissions = []Permission{} // TODO(shlomi) what are the correct permissions here? Table is unknown
	case *sqlparser.Flush:
		for _, t := range node.TableNames {
			b.tableName(t, tableacl.ADMIN, cteEnv{})
		}
	case *sqlparser.Analyze:
		b.tableName(node.Table, tableacl.WRITER, cteEnv{})
	case *sqlparser.OtherAdmin, *sqlparser.CallProc, *sqlparser.Load:
		// The parser discards the tables these statements touch: DO's
		// expressions and the tables REPAIR and OPTIMIZE name (OtherAdmin), a
		// procedure body (CALL), and LOAD DATA's target table (a write, with
		// vt_app holding the FILE privilege by default). No permission can be
		// derived, so the statement is flagged and the executor denies it
		// under strict table ACL rather than skip the check. A new statement
		// type the parser leaves opaque belongs here, not in the arm below.
		// This flags whole statements only. A stored function is invoked
		// inside an expression rather than CALLed, so `select f()` is checked
		// on the tables it names and what f's body touches is not.
		b.undetermined = true
	case *sqlparser.ValuesStatement:
		// Reachable through EXPLAIN ANALYZE; it reads only through the
		// subqueries in its rows.
		b.subquery(node, cteEnv{})
	case *sqlparser.ExplainStmt:
		// An EXPLAIN carries the permissions of the statement it explains,
		// whatever its format, as MySQL requires the explained statement's
		// privileges. EXPLAIN ANALYZE executes the statement. A plain EXPLAIN
		// or DESCRIBE reads too: MySQL reads const tables and evaluates
		// uncorrelated subqueries while it optimizes, and the plan shows the
		// outcome ("Impossible WHERE"), which answers a yes/no question about
		// the data.
		b.statement(node.Statement)
	case *sqlparser.Show:
		// A SHOW forwards its WHERE clause to MySQL, which evaluates any
		// subquery in it, so those reads are checked. The SHOW's own subject
		// stays unchecked.
		b.subquery(node, cteEnv{})
	case *sqlparser.Set:
		// A SET forwards its expressions to MySQL, which evaluates any
		// subquery in them, so those reads are checked.
		b.subquery(node, cteEnv{})
	case *sqlparser.Begin, *sqlparser.Commit, *sqlparser.Rollback,
		*sqlparser.Savepoint, *sqlparser.Release, *sqlparser.SRollback, *sqlparser.ExplainTab,
		*sqlparser.UnlockTables:
		// no op
	default:
		panic(fmt.Errorf("BUG: unexpected statement type: %T", node))
	}
}

// tableOptions requires READER and WRITER on every table a table option
// names. The MERGE engine's UNION=(...) option binds the table to the named
// tables, and every later read or write of the MERGE table is applied to
// them by MySQL, while the ACL sees only the MERGE table's name.
//
// It also marks the statement undetermined if the options set a CONNECTION
// string, which binds the table to one the ACL can't check by name. A
// FEDERATED table sends every read and write to the table that string names,
// which can be on this same server, and the string can also name a server
// or another host. The string is flagged whatever engine the statement
// names, if any, as MySQL resolves engine names loosely and can substitute
// the session default for an unknown one. ENGINE=FEDERATED alone binds
// nothing: MySQL needs the string to create a FEDERATED table, from the
// statement or from a LIKE source (checked on its own), and refuses to
// ALTER a table into one.
func (b *permissionBuilder) tableOptions(opts sqlparser.TableOptions) {
	for _, opt := range opts {
		if strings.EqualFold(opt.Name, "connection") {
			b.undetermined = true
		}
		for _, t := range opt.Tables {
			b.tableName(t, tableacl.READER, cteEnv{})
			b.tableName(t, tableacl.WRITER, cteEnv{})
		}
	}
}

// maxCTEResolutionWork is the most work the walk does on the CTEs of one
// statement. Each use of a CTE costs the number of WITH clauses visible
// there. Walking its definition again costs that number for each table name
// and each WITH clause in it, and 1 for each query block. Ordinary statements
// stay far below the limit; it bounds statements whose CTEs are used very many
// times in different places or very deeply nested.
const maxCTEResolutionWork = 1 << 20

// maxCTENesting is how deep the walk goes from one CTE's definition into the
// next. MySQL refuses a statement whose queries nest more than 63 deep (error
// 1473), and counts a CTE's definition as nested in the query that uses it,
// so no statement MySQL runs gets here.
const maxCTENesting = 64

// with returns env with w added as the innermost WITH clause, all its CTEs
// visible. If w is nil, it returns env unchanged.
func (env cteEnv) with(w *sqlparser.With) cteEnv {
	if w != nil {
		env.frames = append(slices.Clip(env.frames), cteFrame{with: w, visible: len(w.CTEs)})
	}
	return env
}

// subquery walks node and adds READER on every table it reads. env holds the
// WITH clauses visible from enclosing query blocks.
//
// A query block's WITH clause is visible everywhere in the block, so derived
// tables and subqueries anywhere in it can use its CTEs. The definitions in a
// WITH clause are not walked here, but where each CTE is used (see tableName).
func (b *permissionBuilder) subquery(node sqlparser.SQLNode, env cteEnv) {
	switch node := node.(type) {
	case *sqlparser.Select:
		b.queryBlock(node, b.with(env, node.With))
	case *sqlparser.Update:
		b.queryBlock(node, b.with(env, node.With))
	case *sqlparser.Delete:
		b.queryBlock(node, b.with(env, node.With))
	case *sqlparser.ValuesStatement:
		b.queryBlock(node, b.with(env, node.With))
	case *sqlparser.Union:
		b.union(node, env)
	case *sqlparser.Insert:
		b.insert(node, env)
	default:
		// Not a query itself, such as the expressions of a SET.
		for _, query := range nestedQueries(nil, node) {
			b.subquery(query, env)
		}
	}
}

// queryBlock adds READER on the tables in node's FROM, if it is a SELECT, and
// walks the queries nested in it. env includes node's own WITH clause. For a
// UNION, it walks only the UNION's own ORDER BY, LIMIT and INTO.
func (b *permissionBuilder) queryBlock(node sqlparser.SQLNode, env cteEnv) {
	o := b.outline(node)
	// Looking up a table name searches every visible WITH clause.
	if env.charged && !b.spend(1+len(o.tables)*len(env.frames)) {
		return
	}
	for _, table := range o.tables {
		b.tableName(table, tableacl.READER, env)
	}
	for _, query := range o.queries {
		b.subquery(query, env)
	}
}

// with returns env with w added as the innermost WITH clause (see
// cteEnv.with), and charges for it while a definition is walked again.
func (b *permissionBuilder) with(env cteEnv, w *sqlparser.With) cteEnv {
	if w != nil && env.charged {
		b.spend(len(env.frames))
	}
	return env.with(w)
}

// outline returns the outline of a query block.
func (b *permissionBuilder) outline(node sqlparser.SQLNode) *outline {
	if o, ok := b.outlines[node]; ok {
		return o
	}
	o := &outline{}
	switch node := node.(type) {
	case *sqlparser.Select:
		o.tables = tableNames(nil, node.From)
		o.queries = nestedQueries(nil, node)
	case *sqlparser.Union:
		o.queries = nestedQueries(o.queries, node.OrderBy)
		o.queries = nestedQueries(o.queries, node.Limit)
		o.queries = nestedQueries(o.queries, node.Into)
	default:
		o.queries = nestedQueries(nil, node)
	}
	if b.resolves > 0 {
		if b.outlines == nil {
			b.outlines = make(map[sqlparser.SQLNode]*outline)
		}
		b.outlines[node] = o
	}
	return o
}

// nestedQueries appends the queries nested directly in node to queries. It
// enters neither those queries nor node's WITH clause.
func nestedQueries(queries []sqlparser.SQLNode, node sqlparser.SQLNode) []sqlparser.SQLNode {
	root := true
	_ = sqlparser.Walk(func(n sqlparser.SQLNode) (bool, error) {
		if root {
			root = false
			return true, nil
		}
		switch n.(type) {
		case *sqlparser.With:
			return false, nil
		case *sqlparser.Select, *sqlparser.Union, *sqlparser.ValuesStatement,
			*sqlparser.Insert, *sqlparser.Update, *sqlparser.Delete:
			queries = append(queries, n)
			return false, nil
		}
		return true, nil
	}, node)
	return queries
}

// definitionFrame returns frame as it looks while the definition of its i-th
// CTE is walked: only the CTEs before the i-th are visible, plus the i-th
// itself if the clause is RECURSIVE. In WITH a AS (...), b AS (...),
// c AS (...), b's definition can use a, but neither b nor c.
func definitionFrame(frame cteFrame, i int) cteFrame {
	frame.visible = i
	frame.self = frame.with.Recursive
	if frame.self {
		frame.visible = i + 1
	}
	return frame
}

// union walks a union the way MySQL resolves CTE names in it, which the
// generated walker cannot express, and returns the scope in effect after its
// last arm:
//
//   - The arms see the enclosing scopes and the union's leading CTEs, until
//     the first parenthesized arm that declares a WITH of its own. From that
//     arm onward the WITH's names replace the leading CTEs, for the later
//     arms and for the union's own ORDER BY, LIMIT and INTO; a later arm
//     with its own WITH replaces them again.
//   - A nested union without a WITH is transparent: its arms continue the
//     chain, and its own ORDER BY, LIMIT and INTO see what its last arm saw.
//   - A parenthesized nested union with a WITH is one arm, and leaves behind
//     whatever its own chain ended with.
//
// Observed on MySQL 8.0, 8.4 and 9.
func (b *permissionBuilder) union(union *sqlparser.Union, outer cteEnv) cteEnv {
	scope := b.unionArms(union, outer, b.with(outer, union.With))
	b.queryBlock(union, scope)
	return scope
}

// unionArms walks the arms of a union chain left to right, starting from
// scope, and returns the scope in effect after the last arm.
func (b *permissionBuilder) unionArms(union *sqlparser.Union, outer, scope cteEnv) cteEnv {
	for _, arm := range []sqlparser.TableStatement{union.Left, union.Right} {
		switch arm := arm.(type) {
		case *sqlparser.Union:
			if arm.With == nil {
				scope = b.unionArms(arm, outer, scope)
				b.queryBlock(arm, scope)
				continue
			}
			scope = b.union(arm, outer)
		default:
			// A SELECT or VALUES arm.
			if arm.GetWith() == nil {
				b.subquery(arm, scope)
				continue
			}
			// The arm resolves its own WITH itself.
			b.subquery(arm, outer)
			scope = b.with(outer, arm.GetWith())
		}
	}
	return scope
}

// insert walks an INSERT's rows, then its ON DUPLICATE KEY UPDATE clause with
// the scope the rows' last arm saw: a SELECT's own WITH, or what a union
// chain ended with.
func (b *permissionBuilder) insert(ins *sqlparser.Insert, outer cteEnv) {
	scope := outer
	switch rows := ins.Rows.(type) {
	case *sqlparser.Union:
		scope = b.union(rows, outer)
	case sqlparser.TableStatement:
		// A SELECT or VALUES statement.
		b.subquery(rows, outer)
		scope = outer.with(rows.GetWith())
	default:
		b.subquery(rows, outer)
	}
	b.subquery(ins.OnDup, scope)
}

func (b *permissionBuilder) tableExprs(nodes []sqlparser.TableExpr, role tableacl.Role, env cteEnv) {
	for _, table := range tableNames(nil, nodes) {
		b.tableName(table, role, env)
	}
}

// tableNames appends the tables named in exprs to names. It skips derived
// tables: they are queries nested in the block (see nestedQueries).
func tableNames(names []sqlparser.TableName, exprs []sqlparser.TableExpr) []sqlparser.TableName {
	for _, expr := range exprs {
		names = appendTableNames(names, expr)
	}
	return names
}

func appendTableNames(names []sqlparser.TableName, expr sqlparser.TableExpr) []sqlparser.TableName {
	switch expr := expr.(type) {
	case *sqlparser.AliasedTableExpr:
		if name, ok := expr.Expr.(sqlparser.TableName); ok {
			names = append(names, name)
		}
	case *sqlparser.ParenTableExpr:
		names = tableNames(names, expr.Exprs)
	case *sqlparser.JoinTableExpr:
		names = appendTableNames(names, expr.LeftExpr)
		names = appendTableNames(names, expr.RightExpr)
	}
	return names
}

// tableName adds role on the table node names. If the name refers to a CTE
// visible in env, there is no table to check; the CTE's definition is walked
// instead, with the CTEs visible here, to find the tables it reads (see
// resolveCTE).
func (b *permissionBuilder) tableName(node sqlparser.TableName, role tableacl.Role, env cteEnv) {
	tableName := node.Name.String()
	// A qualified name is never a CTE.
	if node.Qualifier.IsEmpty() {
		if f, i, ok := b.lookupCTE(env, tableName); ok {
			b.resolveCTE(env, f, i)
			return
		}
	}
	perm := Permission{TableName: tableName, Role: role}
	if b.seen != nil {
		if b.resolves > 0 {
			// Inside a definition, add each permission only once.
			if _, ok := b.seen[perm]; ok {
				return
			}
		}
		b.seen[perm] = struct{}{}
	}
	b.permissions = append(b.permissions, perm)
}

// resolveCTE walks the definition of the CTE at index i of env.frames[f],
// used at the point env describes, and adds the tables it reads. It skips
// the walk if the definition was already walked with the same CTEs visible,
// and gives up, setting exhausted, if the work would go past
// maxCTEResolutionWork (see there for what is charged) or the definition is
// nested deeper than maxCTENesting.
func (b *permissionBuilder) resolveCTE(env cteEnv, f, i int) {
	frame := env.frames[f]
	if frame.self && i == frame.visible-1 {
		// A RECURSIVE CTE that uses itself reads its own rows, no table.
		return
	}
	if b.resolves >= maxCTENesting {
		b.exhaust()
		return
	}
	// Building the key and copying env.frames both take time and memory in
	// proportion to the number of WITH clauses visible, so that number is
	// charged.
	if !b.spend(len(env.frames)) {
		return
	}
	cte := frame.with.CTEs[i]
	narrowed := definitionFrame(frame, i)
	key := cteResolution{cte: cte, scope: b.scopeKey(env.frames, f, narrowed)}
	if _, ok := b.resolved[key]; ok {
		return
	}
	_, walked := b.walked[cte]
	if b.resolved == nil {
		b.resolved = make(map[cteResolution]struct{})
		b.walked = make(map[*sqlparser.CommonTableExpr]struct{})
	}
	b.resolved[key] = struct{}{}
	b.walked[cte] = struct{}{}
	if b.seen == nil {
		// From here on seen holds every permission collected, starting
		// with the ones already in permissions.
		b.seen = make(map[Permission]struct{}, len(b.permissions))
		for _, perm := range b.permissions {
			b.seen[perm] = struct{}{}
		}
	}
	scope := cteEnv{frames: slices.Clone(env.frames), charged: walked}
	scope.frames[f] = narrowed
	b.resolves++
	b.subquery(cte.Subquery, scope)
	b.resolves--
}

// spend takes cost from the work left, and reports whether it was left. If
// not, it sets exhausted, and every later call fails too.
func (b *permissionBuilder) spend(cost int) bool {
	if b.exhausted || cost > b.remaining {
		b.exhaust()
		return false
	}
	b.remaining -= cost
	return true
}

// exhaust stops the walk from walking any more definitions, and marks the
// statement undetermined.
func (b *permissionBuilder) exhaust() {
	b.exhausted = true
	b.undetermined = true
}

// scopeKey encodes the CTEs visible while a definition is walked as a
// string: frames, with frames[f] replaced by narrowed.
func (b *permissionBuilder) scopeKey(frames []cteFrame, f int, narrowed cteFrame) string {
	if b.withIDs == nil {
		b.withIDs = make(map[*sqlparser.With]int)
	}
	id := func(with *sqlparser.With) int {
		n, ok := b.withIDs[with]
		if !ok {
			n = len(b.withIDs)
			b.withIDs[with] = n
		}
		return n
	}
	key := make([]byte, 0, 12*len(frames))
	for j, frame := range frames {
		if j == f {
			frame = narrowed
		}
		key = append(key, ';')
		key = strconv.AppendInt(key, int64(id(frame.with)), 10)
		key = append(key, ',')
		key = strconv.AppendInt(key, int64(frame.visible), 10)
		if frame.self {
			key = append(key, '*')
		}
	}
	return string(key)
}

// lookupCTE finds the visible CTE called name, searching the innermost WITH
// clause first. It returns the index of the clause in env.frames and of the
// CTE in that clause.
func (b *permissionBuilder) lookupCTE(env cteEnv, name string) (frame, index int, ok bool) {
	for f, fr := range slices.Backward(env.frames) {
		if i, ok := b.indexCTE(fr.with, name); ok && i < fr.visible {
			return f, i, true
		}
	}
	return 0, 0, false
}

// indexCTE returns the index of the CTE called name in with. It searches a
// small WITH clause directly, and builds a map of the names in a large one, so
// that a statement with many CTEs and many table names doesn't compare every
// name with every other.
func (b *permissionBuilder) indexCTE(with *sqlparser.With, name string) (int, bool) {
	if len(with.CTEs) <= 16 {
		for i, cte := range with.CTEs {
			if cte.ID.String() == name {
				return i, true
			}
		}
		return 0, false
	}
	names, ok := b.names[with]
	if !ok {
		names = make(map[string]int, len(with.CTEs))
		for i, cte := range with.CTEs {
			// MySQL rejects a WITH clause that uses a name twice; keep the
			// first, as the search above does.
			if _, ok := names[cte.ID.String()]; !ok {
				names[cte.ID.String()] = i
			}
		}
		if b.names == nil {
			b.names = make(map[*sqlparser.With]map[string]int)
		}
		b.names[with] = names
	}
	i, ok := names[name]
	return i, ok
}
