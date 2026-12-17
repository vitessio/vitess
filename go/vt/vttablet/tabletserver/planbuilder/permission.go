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
// several times can ask for a lot of walking. Two things bound it:
//
//   - A definition walked again with the same CTEs visible finds the same
//     tables, so it is walked only once (permissionBuilder.resolved).
//   - The walk does at most maxCTEResolutionWork work on the CTEs of a
//     statement. A statement that needs more gets tablesUndetermined. The
//     first walk of each definition is free: it skips the definitions of
//     the WITH clauses nested in it, which are walked where they are used,
//     so all first walks together visit each part of the statement at most
//     once, as the walk of a statement without CTEs does. A statement that
//     uses each CTE once is therefore never stopped by the limit for its
//     size.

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
		// maxCTEResolutionWork). exhausted is set when it runs out, and the
		// walk stops walking definitions from then on.
		remaining int
		exhausted bool
		// resolved holds every definition walked so far, with the CTEs that
		// were visible while it was walked.
		resolved map[cteResolution]struct{}
		// walked holds every CTE whose definition was walked at least once,
		// with any CTEs visible. Only the walks after the first are charged
		// the definition's nodes.
		walked map[*sqlparser.CommonTableExpr]struct{}
		// withIDs numbers the WITH clauses, for the keys of resolved.
		withIDs map[*sqlparser.With]int
		// sizes caches the number of nodes of each definition.
		sizes map[*sqlparser.CommonTableExpr]int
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
		// recursive is set while the definition of a RECURSIVE CTE is
		// walked. selfUses is set while the FROM of one of its recursive
		// SELECTs is walked, and counts the uses of the CTE there.
		recursive *recursiveDefinition
		selfUses  *int
	}

	// recursiveDefinition is the definition of a RECURSIVE CTE being
	// walked: frame is the index of its WITH clause in cteEnv.frames, and
	// selects the SELECTs of its UNION. MySQL lets the CTE use itself only
	// once in the FROM of each of these, and rejects the statement if it
	// uses itself anywhere else: in a subquery, in a derived table, through
	// another CTE, or in a definition without a UNION. The walk doesn't work
	// out what such a statement would read, and marks it undetermined.
	recursiveDefinition struct {
		frame   int
		selects []*sqlparser.Select
	}

	// cteResolution is a key of permissionBuilder.resolved: a CTE, and the
	// CTEs visible while its definition is walked, encoded by scopeKey.
	cteResolution struct {
		cte   *sqlparser.CommonTableExpr
		scope string
	}
)

// BuildPermissions returns the permissions a statement needs on the tables it
// uses, and whether that list may be incomplete: the
// parser couldn't tell which tables part of the statement uses, or the
// statement's CTEs need more walking than maxCTEResolutionWork allows, or a
// RECURSIVE CTE uses itself where MySQL rejects it. Under strict table ACL,
// the executor denies such a statement.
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
		b.tableExpr(node.Table, tableacl.WRITER, cteEnv{})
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
// there, and walking its definition costs that number again, plus the
// definition's nodes if it was walked before. Ordinary statements stay far
// below it; it bounds statements whose CTEs are used very many times in
// different places or very deeply nested.
const maxCTEResolutionWork = 1 << 18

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
// A query block's WITH clause becomes visible when the walk enters the block
// and stops being visible when it leaves, so derived tables and subqueries
// anywhere in the block can use its CTEs. The definitions in a WITH clause
// are not walked here, but where each CTE is used (see tableName).
func (b *permissionBuilder) subquery(node sqlparser.SQLNode, env cteEnv) {
	push := func(with *sqlparser.With) {
		env = env.with(with)
	}
	pop := func(with *sqlparser.With) {
		if with != nil && len(env.frames) > 0 && env.frames[len(env.frames)-1].with == with {
			env.frames = env.frames[:len(env.frames)-1]
		}
	}
	sqlparser.Rewrite(node, func(cursor *sqlparser.Cursor) bool {
		switch node := cursor.Node().(type) {
		case *sqlparser.Select:
			push(node.With)
			from := env
			from.selfUses = nil
			if env.recursive != nil && slices.Contains(env.recursive.selects, node) {
				from.selfUses = new(int)
			}
			b.tableExprs(node.From, tableacl.READER, from)
		case *sqlparser.Delete:
			push(node.With)
		case *sqlparser.Update:
			push(node.With)
		case *sqlparser.Union:
			b.union(node, env)
			return false
		case *sqlparser.Insert:
			b.insert(node, env)
			return false
		case *sqlparser.ValuesStatement:
			push(node.With)
		case *sqlparser.With:
			// Each definition is walked where its CTE is used.
			return false
		}
		return true
	}, func(cursor *sqlparser.Cursor) bool {
		switch node := cursor.Node().(type) {
		case *sqlparser.Select:
			pop(node.With)
		case *sqlparser.Delete:
			pop(node.With)
		case *sqlparser.Update:
			pop(node.With)
		case *sqlparser.ValuesStatement:
			pop(node.With)
		}
		return true
	})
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
	scope := b.unionArms(union, outer, outer.with(union.With))
	b.unionTrailing(union, scope)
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
				b.unionTrailing(arm, scope)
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
			scope = outer.with(arm.GetWith())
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

// unionTrailing walks a union's ORDER BY, LIMIT and INTO.
func (b *permissionBuilder) unionTrailing(union *sqlparser.Union, scope cteEnv) {
	b.subquery(union.OrderBy, scope)
	if union.Limit != nil {
		b.subquery(union.Limit, scope)
	}
	if union.Into != nil {
		b.subquery(union.Into, scope)
	}
}

func (b *permissionBuilder) tableExprs(nodes []sqlparser.TableExpr, role tableacl.Role, env cteEnv) {
	for _, node := range nodes {
		b.tableExpr(node, role, env)
	}
}

func (b *permissionBuilder) tableExpr(node sqlparser.TableExpr, role tableacl.Role, env cteEnv) {
	switch node := node.(type) {
	case *sqlparser.AliasedTableExpr:
		// An AliasedTableExpr can also be a derived table, but we should skip them here
		// because the subquery walker will catch them and extract
		// the corresponding table names.
		if tblName, ok := node.Expr.(sqlparser.TableName); ok {
			b.tableName(tblName, role, env)
		}
	case *sqlparser.ParenTableExpr:
		b.tableExprs(node.Exprs, role, env)
	case *sqlparser.JoinTableExpr:
		b.tableExpr(node.LeftExpr, role, env)
		b.tableExpr(node.RightExpr, role, env)
	}
}

// tableName adds role on the table node names. If the name refers to a CTE
// visible in env, there is no table to check; the CTE's definition is walked
// instead, with the CTEs visible here, to find the tables it reads (see
// resolveCTE).
func (b *permissionBuilder) tableName(node sqlparser.TableName, role tableacl.Role, env cteEnv) {
	tableName := node.Name.String()
	// A qualified name is never a CTE.
	if node.Qualifier.IsEmpty() {
		if f, i, ok := lookupCTE(env, tableName); ok {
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
// maxCTEResolutionWork (see there for what is charged).
func (b *permissionBuilder) resolveCTE(env cteEnv, f, i int) {
	frame := env.frames[f]
	if frame.self && i == frame.visible-1 {
		// A RECURSIVE CTE that uses itself reads its own rows, no table,
		// where MySQL allows it to.
		if env.recursive != nil && env.recursive.frame == f && env.selfUses != nil && *env.selfUses == 0 {
			*env.selfUses = 1
		} else {
			b.undetermined = true
		}
		return
	}
	// Building the key and copying env.frames both take time and memory in
	// proportion to the number of WITH clauses visible, so they are charged
	// along with the definition's nodes.
	if !b.spend(len(env.frames)) {
		return
	}
	cte := frame.with.CTEs[i]
	narrowed := definitionFrame(frame, i)
	key := cteResolution{cte: cte, scope: b.scopeKey(env.frames, f, narrowed)}
	if _, ok := b.resolved[key]; ok {
		return
	}
	cost := len(env.frames)
	if _, ok := b.walked[cte]; ok {
		cost += b.size(cte)
	}
	if !b.spend(cost) {
		return
	}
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
	scope := cteEnv{frames: slices.Clone(env.frames)}
	scope.frames[f] = narrowed
	if frame.with.Recursive {
		scope.recursive = &recursiveDefinition{frame: f, selects: unionSelects(cte.Subquery, nil)}
	}
	b.resolves++
	b.subquery(cte.Subquery, scope)
	b.resolves--
}

// unionSelects appends the SELECTs of a UNION to selects. A statement that
// is not a UNION has none.
func unionSelects(stmt sqlparser.TableStatement, selects []*sqlparser.Select) []*sqlparser.Select {
	union, ok := stmt.(*sqlparser.Union)
	if !ok {
		return selects
	}
	for _, arm := range []sqlparser.TableStatement{union.Left, union.Right} {
		switch arm := arm.(type) {
		case *sqlparser.Union:
			selects = unionSelects(arm, selects)
		case *sqlparser.Select:
			selects = append(selects, arm)
		}
	}
	return selects
}

// spend takes cost from the work left, and reports whether it was left. If
// not, it sets exhausted, which marks the statement undetermined, and every
// later call fails too.
func (b *permissionBuilder) spend(cost int) bool {
	if b.exhausted || cost > b.remaining {
		b.exhausted = true
		b.undetermined = true
		return false
	}
	b.remaining -= cost
	return true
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

// size returns the number of nodes of cte's definition that a walk of it
// visits: the cost of walking it again. Like the walk, it skips the
// definitions of nested WITH clauses.
func (b *permissionBuilder) size(cte *sqlparser.CommonTableExpr) int {
	if n, ok := b.sizes[cte]; ok {
		return n
	}
	n := 0
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		if _, ok := node.(*sqlparser.With); ok {
			return false, nil
		}
		n++
		return true, nil
	}, cte.Subquery)
	if b.sizes == nil {
		b.sizes = make(map[*sqlparser.CommonTableExpr]int)
	}
	b.sizes[cte] = n
	return n
}

// lookupCTE finds the visible CTE called name, searching the innermost WITH
// clause first. It returns the index of the clause in env.frames and of the
// CTE in that clause.
func lookupCTE(env cteEnv, name string) (frame, index int, ok bool) {
	for f, fr := range slices.Backward(env.frames) {
		for i, cte := range fr.with.CTEs[:fr.visible] {
			if cte.ID.String() == name {
				return f, i, true
			}
		}
	}
	return 0, 0, false
}
