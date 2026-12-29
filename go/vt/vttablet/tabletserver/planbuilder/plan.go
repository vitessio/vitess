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
	"encoding/json"
	"strings"

	"vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/sysvars"
	"vitess.io/vitess/go/vt/tableacl"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/schema"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	execLimit = &sqlparser.Limit{Rowcount: sqlparser.NewArgument("#maxLimit")}

	// PassthroughDMLs will return plans that pass-through the DMLs without changing them.
	PassthroughDMLs = false
)

// _______________________________________________

// PlanType indicates a query plan type.
type PlanType int

// The following are PlanType values.
const (
	PlanSelect PlanType = iota
	PlanNextval
	PlanSelectImpossible
	PlanSelectLockFunc
	PlanInsert
	PlanInsertMessage
	PlanUpdate
	PlanUpdateLimit
	PlanDelete
	PlanDeleteLimit
	PlanDDL
	PlanSet
	// PlanOtherRead is for statements like show, etc.
	PlanOtherRead
	// PlanOtherAdmin is for statements like repair, lock table, etc.
	PlanOtherAdmin
	PlanSelectNoLimit
	// PlanMessageStream is for "stream" statements.
	PlanMessageStream
	PlanSavepoint
	PlanRelease
	PlanSRollback
	PlanShow
	// PlanLoad is for Load data statements
	PlanLoad
	// PlanFlush is for FLUSH statements
	PlanFlush
	PlanUnlockTables
	PlanCallProc
	PlanAlterMigration
	PlanRevertMigration
	PlanShowMigrations
	PlanShowMigrationLogs
	PlanShowThrottledApps
	PlanShowThrottlerStatus
	// PlanSelectStream is deprecated and never produced by the planner. It
	// survives only as a plan name in query rules: a rule using it matches
	// the statement shapes that streamed reads carried before v25 (see
	// LegacyStreamRulePlan), and only on the streaming path. To be removed
	// in v26.
	PlanSelectStream
	NumPlans
)

// Must exactly match order of plan constants.
var planName = []string{
	"Select",
	"Nextval",
	"SelectImpossible",
	"SelectLockFunc",
	"Insert",
	"InsertMessage",
	"Update",
	"UpdateLimit",
	"Delete",
	"DeleteLimit",
	"DDL",
	"Set",
	"OtherRead",
	"OtherAdmin",
	"SelectNoLimit",
	"MessageStream",
	"Savepoint",
	"Release",
	"RollbackSavepoint",
	"Show",
	"Load",
	"Flush",
	"UnlockTables",
	"CallProcedure",
	"AlterMigration",
	"RevertMigration",
	"ShowMigrations",
	"ShowMigrationLogs",
	"ShowThrottledApps",
	"ShowThrottlerStatus",
	"SelectStream",
}

func (pt PlanType) String() string {
	if pt < 0 || pt >= NumPlans {
		return ""
	}
	return planName[pt]
}

// PlanByName find a PlanType by its string name.
func PlanByName(s string) (pt PlanType, ok bool) {
	for i, v := range planName {
		if v == s {
			return PlanType(i), true
		}
	}
	return NumPlans, false
}

// PlanByNameIC finds a plan type by its string name without case sensitivity
func PlanByNameIC(s string) (pt PlanType, ok bool) {
	for i, v := range planName {
		if strings.EqualFold(v, s) {
			return PlanType(i), true
		}
	}
	return NumPlans, false
}

// LegacyStreamRulePlan returns the plan type the pre-v25 streaming planner
// assigned to this statement, for backward-compatible query-rule matching on
// the streaming path. Every SELECT (including lock-function, impossible-WHERE,
// and next-value selects), UNION, EXPLAIN, and SHOW was PlanSelectStream;
// ANALYZE was PlanOtherRead and plans as PlanSelect today. Statements the
// pre-v25 streaming planner rejected have no legacy plan. To be removed in
// v26 along with PlanSelectStream.
func LegacyStreamRulePlan(statement sqlparser.Statement) (pt PlanType, ok bool) {
	switch statement.(type) {
	case *sqlparser.Select, *sqlparser.Union, sqlparser.Explain, *sqlparser.Show:
		return PlanSelectStream, true
	case *sqlparser.Analyze:
		return PlanOtherRead, true
	}
	return NumPlans, false
}

// MarshalJSON returns a json string for PlanType.
func (pt PlanType) MarshalJSON() ([]byte, error) {
	return json.Marshal(pt.String())
}

// _______________________________________________

// Plan contains the parameters for executing a request.
type Plan struct {
	PlanID PlanType
	// When the query indicates a single table
	Table *schema.Table
	// This indicates all the tables that are accessed in the query.
	AllTables []*schema.Table

	// Permissions stores the permissions for the tables accessed in the query.
	Permissions []Permission
	// TablesUndetermined is set for a statement whose tables the parser
	// discards or leaves opaque (DO, CALL, REPAIR, OPTIMIZE, LOAD DATA, a
	// partially parsed CREATE TABLE, ALTER TABLE or CREATE INDEX, and a
	// CREATE or ALTER TABLE that sets a CONNECTION string):
	// Permissions does not cover everything the statement touches, whether
	// it is empty or names the tables the parser did keep. Under strict
	// table ACL the executor denies such a statement rather than skip the
	// check. The query engine also sets it for a statement that calls a
	// stored function, which only MySQL can tell.
	TablesUndetermined bool
	// StoredFunction is the name of a stored function that the statement
	// calls, for the denial or the dry run's log to name. It is empty when there is none, when
	// BuildPermissions flags the statement already, or when neither strict
	// table ACL nor its dry run is on.
	StoredFunction string

	// FullQuery will be set for all plans.
	FullQuery *sqlparser.ParsedQuery

	// NextCount stores the count for "select next".
	NextCount evalengine.Expr

	// WhereClause is set for DMLs. It is used by the hot row protection
	// to serialize e.g. UPDATEs going to the same row.
	WhereClause *sqlparser.ParsedQuery

	// FullStmt can be used when the query does not operate on tables
	FullStmt sqlparser.Statement

	// NeedsReservedConn indicates at a reserved connection is needed to execute this plan
	NeedsReservedConn bool

	// KillsConnOnTimeout forces a query timeout to kill the stateful
	// connection instead of keeping it, overriding the plan type's normal
	// keep-on-timeout safety. Set for DML containing a mutating lock
	// function: the statement's row changes roll back atomically under KILL
	// QUERY, but the lock grant or release does not, and can race the kill —
	// leaving lock state the session never recorded. SELECT carries the same
	// fact as the SelectLockFunc plan type instead.
	KillsConnOnTimeout bool

	// VerifySQLMode is set on a PlanSet that assigns sql_mode a value that could not be
	// judged at plan time (a non-constant expression): the executor must read back the
	// applied value and validate it with sqlmode.Validate. Such a plan has sql_mode as
	// its only assignment (see validateSetStatementSQLMode).
	VerifySQLMode bool

	// stmtType is a sqlparser.StatementType; see StatementType. It is unexported so that
	// /debug/query_plans doesn't show it, and a uint8 so that it fits in the padding after
	// the bools above and doesn't grow every cached plan.
	stmtType uint8
}

// StatementType returns the statement type derived from the parsed AST. Unlike a textual
// scan (sqlparser.Preview), it classifies CTE queries (WITH ... SELECT/DML) by their real
// plan type. It reports REPLACE separately from INSERT.
func (plan *Plan) StatementType() sqlparser.StatementType {
	return sqlparser.StatementType(plan.stmtType)
}

// TableName returns the table name for the plan.
func (plan *Plan) TableName() sqlparser.IdentifierCS {
	var tableName sqlparser.IdentifierCS
	if plan.Table != nil {
		tableName = plan.Table.Name
	}
	return tableName
}

// TableNames returns the table names for all tables in the plan.
func (plan *Plan) TableNames() (names []string) {
	if len(plan.AllTables) == 0 {
		tableName := plan.TableName()
		return []string{tableName.String()}
	}
	for _, table := range plan.AllTables {
		names = append(names, table.Name.String())
	}
	return names
}

// Build builds a plan based on the schema.
// It calls BuildStreaming for the base plan, then applies Build-specific
// overrides: safety LIMITs for SELECT and UNION.
func Build(env *vtenv.Environment, statement sqlparser.Statement, tables map[string]*schema.Table, dbName string, noRowsLimit bool) (plan *Plan, err error) {
	plan, err = BuildStreaming(env, statement, tables, dbName)
	if err != nil {
		return nil, err
	}

	// Apply Build-specific overrides: result-size LIMITs for SELECT and UNION.
	switch stmt := statement.(type) {
	case *sqlparser.Select:
		switch plan.PlanID {
		case PlanSelect:
			if noRowsLimit {
				plan.PlanID = PlanSelectNoLimit
			} else {
				plan.FullQuery = GenerateLimitQuery(stmt)
			}
		case PlanSelectImpossible, PlanSelectLockFunc:
			if !noRowsLimit {
				plan.FullQuery = GenerateLimitQuery(stmt)
			}
		}
	case *sqlparser.Union:
		if !noRowsLimit {
			plan.FullQuery = GenerateLimitQuery(stmt)
		}
	}
	return plan, nil
}

// BuildStreaming builds a streaming plan based on the schema.
// It shares analysis logic with Build but does not add result-size LIMITs for
// SELECT/UNION. The write-safety LIMIT for UPDATE/DELETE is applied here, since
// it bounds transaction size regardless of streaming.
func BuildStreaming(env *vtenv.Environment, statement sqlparser.Statement, tables map[string]*schema.Table, dbName string) (*Plan, error) {
	var plan *Plan
	var err error

	switch stmt := statement.(type) {
	case *sqlparser.Select:
		plan, err = analyzeSelect(env, stmt, tables)
	case *sqlparser.Union:
		plan = analyzeUnion(stmt)
	case *sqlparser.Show:
		plan, err = analyzeShow(stmt, dbName)
	case *sqlparser.CallProc:
		plan = &Plan{PlanID: PlanCallProc, FullQuery: GenerateFullQuery(stmt)}
	case *sqlparser.Analyze, sqlparser.Explain:
		// Analyze and Explain are treated as read-only queries.
		// We send down a string, and get a table result back.
		plan = &Plan{PlanID: PlanSelect, FullQuery: GenerateFullQuery(stmt)}
	case *sqlparser.Insert:
		plan, err = analyzeInsert(stmt, tables)
	case *sqlparser.Update:
		plan, err = analyzeUpdate(stmt, tables)
	case *sqlparser.Delete:
		plan, err = analyzeDelete(stmt, tables)
	case *sqlparser.Set:
		plan, err = analyzeSet(stmt)
	case sqlparser.DDLStatement:
		plan, err = analyzeDDL(stmt)
	case *sqlparser.AlterMigration:
		plan = &Plan{PlanID: PlanAlterMigration, FullStmt: stmt}
	case *sqlparser.RevertMigration:
		plan = &Plan{PlanID: PlanRevertMigration, FullStmt: stmt}
	case *sqlparser.ShowMigrationLogs:
		plan = &Plan{PlanID: PlanShowMigrationLogs, FullStmt: stmt}
	case *sqlparser.ShowThrottledApps:
		plan = &Plan{PlanID: PlanShowThrottledApps, FullStmt: stmt}
	case *sqlparser.ShowThrottlerStatus:
		plan = &Plan{PlanID: PlanShowThrottlerStatus, FullStmt: stmt}
	case *sqlparser.OtherAdmin:
		plan = &Plan{PlanID: PlanOtherAdmin}
	case *sqlparser.Savepoint:
		plan = &Plan{PlanID: PlanSavepoint, FullStmt: stmt}
	case *sqlparser.Release:
		plan = &Plan{PlanID: PlanRelease, FullStmt: stmt}
	case *sqlparser.SRollback:
		plan = &Plan{PlanID: PlanSRollback, FullStmt: stmt}
	case *sqlparser.Load:
		plan = &Plan{PlanID: PlanLoad}
	case *sqlparser.Flush:
		plan, err = analyzeFlush(stmt, tables)
	case *sqlparser.UnlockTables:
		plan = &Plan{PlanID: PlanUnlockTables}
	default:
		return nil, vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, "invalid SQL")
	}
	if err != nil {
		return nil, err
	}
	plan.stmtType = uint8(sqlparser.ASTToStatementType(statement))
	// A lock function reached through DML mutates or acquires connection-
	// scoped lock state exactly as it does in a SELECT predicate; the plan
	// type stays DML (dispatch is unchanged) but the timeout and reservation
	// consequences carry over. See lockFuncs.
	switch statement.(type) {
	case *sqlparser.Insert, *sqlparser.Update, *sqlparser.Delete:
		mutating, acquiring := lockFuncs(statement)
		plan.KillsConnOnTimeout = mutating
		if acquiring {
			plan.NeedsReservedConn = true
		}
	}
	plan.AllTables = lookupAllTables(statement, tables)
	plan.Permissions, plan.TablesUndetermined = BuildPermissions(statement)
	return plan, nil
}

// BuildMessageStreaming builds a plan for message streaming.
func BuildMessageStreaming(name string, tables map[string]*schema.Table) (*Plan, error) {
	plan := &Plan{
		PlanID: PlanMessageStream,
		Table:  tables[name],
	}
	if plan.Table == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "table %s not found in schema", name)
	}
	if plan.Table.Type != schema.Message {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "'%s' is not a message table", name)
	}
	plan.Permissions = []Permission{{
		TableName: plan.Table.Name.String(),
		Role:      tableacl.WRITER,
	}}
	return plan, nil
}

// lockFuncs reports whether the statement contains a mutating lock function
// — get_lock, release_lock, release_all_locks — anywhere in it (select list,
// predicates, subqueries, DML expressions: a get_lock in a WHERE clause
// acquires the lock just the same), and whether one of them acquires a lock.
// A mutating lock function means a query timeout on a reserved connection
// must kill the connection rather than keep it: the kill can race the
// server-side grant or release, leaving lock state vtgate never recorded on
// a connection it goes on reusing. SELECT encodes that as the SelectLockFunc
// plan type; DML keeps its plan type and carries the KillsConnOnTimeout
// flag. Only acquisition requires a reserved connection — a lock is scoped
// to one MySQL connection, so acquiring it on a pooled connection is
// meaningless. The release functions stay allowed without one: vtgate sends
// them as plain executes when the session holds no locks, and a pooled
// connection can hold no user-level lock, so MySQL correctly answers NULL
// (no such lock) or 0 (held by another connection). The pure reads
// (is_free_lock, is_used_lock) stay ordinary wherever they appear.
func lockFuncs(stmt sqlparser.Statement) (mutating, acquiring bool) {
	_ = sqlparser.Walk(func(in sqlparser.SQLNode) (bool, error) {
		lFunc, isLFunc := in.(*sqlparser.LockingFunc)
		if !isLFunc {
			return true, nil
		}
		switch lFunc.Type {
		case sqlparser.GetLock:
			mutating = true
			acquiring = true
			return false, nil
		case sqlparser.ReleaseLock, sqlparser.ReleaseAllLocks:
			mutating = true
		}
		return true, nil
	}, stmt)
	return mutating, acquiring
}

// BuildSettingQuery builds a query for system settings. When rejectSubqueries
// is set, a setting with a subquery is refused, see rejectSettingSubqueries.
func BuildSettingQuery(settings []string, parser *sqlparser.Parser, rejectSubqueries bool) (query string, resetQuery string, err error) {
	if len(settings) == 0 {
		return "", "", vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG]: plan called for empty system settings")
	}
	var setExprs sqlparser.SetExprs
	var resetSetExprs sqlparser.SetExprs
	defaultValue := &sqlparser.Default{}
	for i, setting := range settings {
		stmt, err := parser.Parse(setting)
		if err != nil {
			// Parser errors can include the token near the failure, so do not wrap them.
			return "", "", vterrors.NewErrorf(vterrors.Code(err), vterrors.ErrState(err), "[BUG]: failed to parse system setting at position %d", i+1)
		}
		set, ok := stmt.(*sqlparser.Set)
		if !ok {
			return "", "", vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG]: invalid set statement at position %d", i+1)
		}
		// settings are applied with no verification and no table ACL check, so a
		// subquery is refused where the ACL is enforced, and sql_mode values must
		// be constants that can be judged here
		if rejectSubqueries {
			if err := rejectSettingSubqueries(set); err != nil {
				return "", "", err
			}
		}
		if err := validateConstantSetExprsSQLMode(set.Exprs); err != nil {
			return "", "", err
		}
		if err := rejectSettingCharsetExprs(set.Exprs); err != nil {
			return "", "", err
		}
		setExprs = append(setExprs, set.Exprs...)
		for _, sExpr := range set.Exprs {
			sysVar := sExpr.Var
			if sysVar.Scope != sqlparser.SessionScope && sysVar.Scope != sqlparser.NoScope {
				return "", "", vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG]: session scope expected, got: %s", sysVar.Scope.ToString())
			}
			resetExpr := sqlparser.Expr(defaultValue)
			switch sysVar.Name.Lowered() {
			case sysvars.ForeignKeyChecks, sysvars.UniqueChecks:
				// MySQL Bug#121262: `SET SESSION foreign_key_checks = DEFAULT` (and
				// unique_checks) sets the session value to the opposite of the global
				// value, so `default` would hand the next caller a connection with the
				// checks off. Restore the global value explicitly, which is what DEFAULT
				// means for a session variable.
				resetExpr = &sqlparser.Variable{Scope: sqlparser.GlobalScope, Name: sysVar.Name}
			case sysvars.SQLMode.Name:
				// `default` would re-inherit the server's global sql_mode including its
				// lexer modes, undoing the neutralization every Vitess-created
				// connection starts with (see sqlmode.NeutralizeSessionQuery); restore
				// the neutralized global instead
				resetExpr, err = parser.ParseExpr(sqlmode.NeutralizedGlobalExpr)
				if err != nil {
					return "", "", vterrors.Wrapf(err, "[BUG]: failed to parse the sql_mode reset expression")
				}
			}
			resetSetExprs = append(resetSetExprs, &sqlparser.SetExpr{Var: sysVar, Expr: resetExpr})
		}
	}
	return sqlparser.String(&sqlparser.Set{Exprs: setExprs}), sqlparser.String(&sqlparser.Set{Exprs: resetSetExprs}), nil
}
