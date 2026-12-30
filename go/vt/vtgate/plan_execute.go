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

package vtgate

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/logstats"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vtgate/vtgateservice"
)

type (
	planExec func(ctx context.Context, plan *engine.Plan, vc *econtext.VCursorImpl, bindVars map[string]*querypb.BindVariable, startTime time.Time) error
	txResult func(sqlparser.StatementType, *sqltypes.Result) error
)

var vschemaWaitTimeout = 30 * time.Second

func waitForNewerVSchema(ctx context.Context, e *Executor, lastVSchemaCreated time.Time, timeout time.Duration) bool {
	pollingInterval := 10 * time.Millisecond
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	ticker := time.NewTicker(pollingInterval)
	defer ticker.Stop()
	defer cancel()
	for {
		select {
		case <-waitCtx.Done():
			return false
		case <-ticker.C:
			if e.VSchema() != nil && e.VSchema().GetCreated().After(lastVSchemaCreated) {
				return true
			}
		}
	}
}

const MaxBufferingRetries = 3

func (e *Executor) newExecute(
	ctx context.Context,
	mysqlCtx vtgateservice.MySQLConnection,
	safeSession *econtext.SafeSession,
	sql string,
	bindVars map[string]*querypb.BindVariable,
	prepared bool,
	logStats *logstats.LogStats,
	execPlan planExec, // used when there is a plan to execute
	recResult txResult, // used when it's something simple like begin/commit/rollback/savepoint
) (err error) {
	if bindVars == nil {
		bindVars = make(map[string]*querypb.BindVariable)
	}

	var (
		vs                 = e.VSchema()
		lastVSchemaCreated = vs.GetCreated()
		result             *sqltypes.Result
		plan               *engine.Plan
		vcursor            *econtext.VCursorImpl
		stmt               sqlparser.Statement
		cancel             context.CancelFunc
	)

	// The options of the statement that this one runs on behalf of, if any.
	// Each attempt sets its own options on top of them, rather than taking
	// those of the previous attempt from ctx.
	parentOptions, _ := econtext.StatementOptionsFromContext(ctx)

	for try := range MaxBufferingRetries {
		// Read this first, as the attempt can start, commit or roll back a transaction.
		wasInTx := safeSession.InTransaction()

		if try > 0 && !vs.GetCreated().After(lastVSchemaCreated) { // We need to wait for a vschema update
			// Without a wait we fail non-deterministically since the previous vschema will not have
			// the updated routing rules.
			// We retry MaxBufferingRetries-1 (2) times before giving up. How long we wait before each retry
			// -- IF we don't see a newer vschema come in -- affects how long we retry in total and how quickly
			// we retry the query and (should) succeed when the traffic switch fails or we otherwise hit the
			// max buffer failover time without resolving the keyspace event and marking it as consistent.
			// This calculation attemps to ensure that we retry at a sensible interval and number of times
			// based on the buffering configuration. This way we should be able to perform the max retries
			// within the given window of time for most queries and we should not end up waiting too long
			// after the traffic switch fails or the buffer window has ended, retrying old queries.
			timeout := vschemaWaitTimeout
			if e.resolver.scatterConn.gateway.buffer != nil && e.resolver.scatterConn.gateway.buffer.GetConfig() != nil {
				timeout = e.resolver.scatterConn.gateway.buffer.GetConfig().MaxFailoverDuration / (MaxBufferingRetries - 1)
			}
			if waitForNewerVSchema(ctx, e, lastVSchemaCreated, timeout) {
				vs = e.VSchema()
				lastVSchemaCreated = vs.GetCreated()
			}
		}

		// Enable parameterization if normalization is enabled and the query is not prepared statement.
		parameterize := e.config.Normalize && !prepared

		// Create a plan for the query.
		// If we are retrying, it is likely that the routing rules have changed and hence we need to
		// replan the query since the target keyspace of the resolved shards may have changed as a
		// result of MoveTables SwitchTraffic which does a RebuildSrvVSchema which in turn causes
		// the vtgate to clear the cached plans when processing the new serving vschema.
		// When buffering ends, many queries might be getting planned at the same time and we then
		// take full advatange of the cached plan.
		plan, vcursor, stmt, err = e.fetchOrCreatePlan(econtext.WithStatementOptions(ctx, parentOptions), safeSession, sql, bindVars, parameterize, prepared, logStats, true)
		execStart := e.logPlanningFinished(logStats, plan)

		if err != nil {
			safeSession.ClearWarnings()
			return err
		}

		// The statement's calls to vttablet, and the statements that VTGate
		// runs on its behalf, use the statement's execute options.
		ctx = econtext.WithStatementOptions(ctx, vcursor.StatementOptions())

		// Start an implicit transaction if necessary. This is done after plan
		// creation so we can check whether the plan actually accesses real table
		// data, matching MySQL's behavior where only data-accessing statements
		// start implicit transactions when autocommit=0.
		if err = e.startTxIfNecessary(ctx, plan, stmt, safeSession); err != nil {
			return err
		}

		if plan.QueryType != sqlparser.StmtShow {
			safeSession.ClearWarnings()
		}

		// Add any warnings that the planner wants to add.
		for _, warning := range plan.Warnings {
			safeSession.RecordWarning(warning)
		}
		// Planning set the flag. This runs for every attempt, as each one
		// clears the warnings above.
		if logStats.DoubleSlashComment && plan.QueryType != sqlparser.StmtShow {
			safeSession.RecordWarning(doubleSlashCommentWarning())
		}

		// set the overall query timeout if it is not already set
		ctx, cancel = vcursor.GetContextWithTimeOut(ctx)
		defer cancel()

		// If we have previously issued a VT15001 error, we block any new queries on this session until we receive a ROLLBACK or "show warnings".
		if shouldBlockQueries(plan, safeSession) {
			return vterrors.VT09032()
		}

		result, err = e.handleTransactions(ctx, mysqlCtx, safeSession, plan, logStats, vcursor, stmt)
		if err != nil {
			return err
		}
		if result != nil {
			return recResult(plan.QueryType, result)
		}

		// Prepare for execution.
		err = e.addNeededBindVars(vcursor, plan.BindVarNeeds, bindVars, safeSession)
		if err != nil {
			logStats.Error = err
			return err
		}

		// Set the session variable to indicate if the query is a read query or not.
		safeSession.SetExecReadQuery(plan.QueryType.IsReadStatement())

		// Execute the plan.
		if plan.Instructions.NeedsTransaction() {
			err = e.insideTransaction(ctx, safeSession, logStats,
				func() error {
					return execPlan(ctx, plan, vcursor, bindVars, execStart)
				})
		} else {
			err = execPlan(ctx, plan, vcursor, bindVars, execStart)
		}

		if err == nil || safeSession.InTransaction() {
			return err
		}

		// Retry if needed.
		if econtext.IsDeniedTablesError(err) {
			if !canRunAgain(ctx, plan, vcursor, wasInTx) {
				// The client must know about the lookup rows before it retries. The
				// error of a lookup write that was itself partial says it already.
				if vcursor.MayHavePartialLookupWrites() && !strings.Contains(err.Error(), vterrors.PartialLookupExecCommitted) {
					return vterrors.Wrap(err, vterrors.PartialLookupExecCommitted)
				}
				return err
			}
			log.Debug("Retry: will retry query due to error",
				slog.Int("attempt", try),
				slog.String("query", sql),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()))
			if try == 0 { // We are going to retry at least once
				defer func() {
					// Prevent any plan cache pollution from queries planned against the wrong keyspace during a MoveTables
					// traffic switching operation.
					if err != nil { // The error we're checking here is the return value from the newExecute function
						if econtext.IsDeniedTablesError(err) {
							// The executor's VSchemaManager clears the plan cache when it receives a new vschema via its
							// SrvVSchema watcher (it calls executor.SaveVSchema() in its watch's subscriber callback). This
							// happens concurrently with the KeyspaceEventWatcher also receiving the new vschema in its
							// SrvVSchema watcher and in its subscriber callback processing it (which includes getting info
							// on all shards from the topo), and eventually determining that the keyspace is consistent and
							// ending the buffering window. So there's race with query retries such that a query could be
							// planned against the wrong side just as the keyspace event is getting resolved and the buffers
							// drained. Then that bad plan is the cached plan for the query until you do another
							// topo.RebuildSrvVSchema/vtctldclient RebuildVSchemaGraph which then causes the VSchemaManager
							// to clear the plan cache. It's essentially a race between the two SrvVSchema watchers and the
							// work they do when a new one is received. If we DID a retry AND the last time we retried
							// still encountered the error, we know that the plan used was 1) not valid/correct and going to
							// the wrong side of the traffic switch as it failed with the denied tables error and 2) it will
							// remain the plan in the cache if we do not clear the plans after it was added to to the cache.
							// So here we clear the plan cache in order to prevent this scenario where the bad plan is
							// cached indefinitely and re-used after the buffering window ends and the keyspace event is
							// resolved.
							e.ClearPlans()
						}
					}
				}()
			}
			safeSession.ResetSavepointState()
			continue
		}

		return err
	}
	return vterrors.New(vtrpcpb.Code_INTERNAL, fmt.Sprintf("query %s failed after retries: %v ", sql, err))
}

// canRunAgain returns true if a statement that some shard rejected can safely
// run again on all shards: no shard may have kept its effects, unless repeating
// them is harmless, and no part of its result went to the client. The column
// names don't count as a part of the result, because each shard sends them
// anyway, and neither do empty chunks after them. wasInTx is whether the
// session was in a transaction before the statement.
func canRunAgain(ctx context.Context, plan *engine.Plan, vcursor *econtext.VCursorImpl, wasInTx bool) bool {
	if vcursor.ResultSent() {
		return false
	}
	if write, _ := vindexes.LookupWriteFromContext(ctx); vcursor.MayHaveAutocommitted() && !write.Repeatable {
		return false
	}
	if vcursor.MayHavePartialLookupWrites() {
		// Another attempt can conflict with the lookup rows that are already
		// committed, whichever table was denied. With the same values, an INSERT
		// fails with a duplicate entry. With others, such as new sequence values,
		// an INSERT IGNORE adds no row and still succeeds.
		return false
	}
	if wasInTx && !vcursor.CommittedTx() {
		// The session's transaction was rolled back, and its earlier statements
		// with it. The client must know that, and this statement must not be
		// committed without them.
		return false
	}
	queryType := plan.QueryType
	if execStmt, ok := plan.Instructions.(*engine.ExecStmt); ok {
		queryType = execStmt.InputType
	}
	switch queryType {
	case sqlparser.StmtSelect, sqlparser.StmtShow, sqlparser.StmtExplain:
		return true
	default:
		// Statements such as DDLs take effect on each shard without a transaction.
		return !vcursor.MayHaveRunOutsideTx()
	}
}

// handleTransactions deals with transactional queries: begin, commit, rollback and savepoint management
func (e *Executor) handleTransactions(
	ctx context.Context,
	mysqlCtx vtgateservice.MySQLConnection,
	safeSession *econtext.SafeSession,
	plan *engine.Plan,
	logStats *logstats.LogStats,
	vcursor *econtext.VCursorImpl,
	stmt sqlparser.Statement,
) (*sqltypes.Result, error) {
	// We need to explicitly handle errors, and begin/commit/rollback, since these control transactions. Everything else
	// will fall through and be handled through planning
	switch plan.QueryType {
	case sqlparser.StmtBegin:
		qr, err := e.handleBegin(ctx, vcursor, safeSession, logStats, stmt)
		return qr, err
	case sqlparser.StmtCommit:
		qr, err := e.handleCommit(ctx, vcursor, safeSession, logStats)
		return qr, err
	case sqlparser.StmtRollback:
		qr, err := e.handleRollback(ctx, vcursor, safeSession, logStats)
		return qr, err
	case sqlparser.StmtSavepoint:
		qr, err := e.handleSavepoint(ctx, vcursor, safeSession, stmt, plan.QueryType.String(), logStats, func() (*sqltypes.Result, error) {
			// Safely to ignore as there is no transaction.
			return &sqltypes.Result{}, nil
		}, vcursor.IgnoreMaxMemoryRows())
		return qr, err
	case sqlparser.StmtSRollback:
		qr, err := e.handleSavepoint(ctx, vcursor, safeSession, stmt, plan.QueryType.String(), logStats, func() (*sqltypes.Result, error) {
			// Error as there is no transaction, so there is no savepoint that exists.
			return nil, vterrors.NewErrorf(vtrpcpb.Code_NOT_FOUND, vterrors.SPDoesNotExist, "SAVEPOINT does not exist: %s", plan.Original)
		}, vcursor.IgnoreMaxMemoryRows())
		return qr, err
	case sqlparser.StmtRelease:
		qr, err := e.handleSavepoint(ctx, vcursor, safeSession, stmt, plan.QueryType.String(), logStats, func() (*sqltypes.Result, error) {
			// Error as there is no transaction, so there is no savepoint that exists.
			return nil, vterrors.NewErrorf(vtrpcpb.Code_NOT_FOUND, vterrors.SPDoesNotExist, "SAVEPOINT does not exist: %s", plan.Original)
		}, vcursor.IgnoreMaxMemoryRows())
		return qr, err
	case sqlparser.StmtKill:
		return e.handleKill(ctx, mysqlCtx, vcursor, stmt, logStats)
	}
	return nil, nil
}

func (e *Executor) startTxIfNecessary(ctx context.Context, plan *engine.Plan, stmt sqlparser.Statement, safeSession *econtext.SafeSession) error {
	if !safeSession.Autocommit && !safeSession.InTransaction() && planStartsImplicitTx(plan, stmt) {
		if err := e.txConn.Begin(ctx, safeSession, nil); err != nil {
			return err
		}
	}
	return nil
}

// planStartsImplicitTx returns true if the given plan should start an implicit
// transaction when autocommit is disabled. This matches MySQL's behavior where
// only statements that access real table data start implicit transactions.
//
// The default is to start a transaction (matching the previous behavior),
// and we opt out for specific statement types we've verified against MySQL
// that don't start implicit transactions.
func planStartsImplicitTx(plan *engine.Plan, stmt sqlparser.Statement) bool {
	switch plan.QueryType {
	case sqlparser.StmtSelect:
		// Only start an implicit tx if the plan accesses real tables, not just dual.
		return slices.ContainsFunc(plan.TablesUsed, func(table string) bool {
			return !strings.HasSuffix(table, ".dual")
		})
	case sqlparser.StmtSet, sqlparser.StmtUse:
		return false
	case sqlparser.StmtShow:
		return showStartsImplicitTx(stmt)
	case sqlparser.StmtBegin, sqlparser.StmtCommit, sqlparser.StmtRollback, sqlparser.StmtSRollback, sqlparser.StmtRelease:
		// Transaction control statements are handled by handleTransactions and should not
		// trigger an implicit transaction start.
		return false
	case sqlparser.StmtPrepare, sqlparser.StmtDeallocate:
		// PREPARE only plans the statement text and DEALLOCATE PREPARE only
		// removes session state; neither accesses table data. MySQL starts
		// the transaction when the prepared statement is executed.
		return false
	default:
		return true
	}
}

// showStartsImplicitTx returns true for SHOW commands that start implicit
// transactions in MySQL when autocommit=0. Verified experimentally against
// MySQL 8.0. Commands that only read server state (variables, status,
// warnings, engines, plugins, privileges) do not start transactions.
//
// The default is true (start a transaction) for safety — we only return
// false for commands we've explicitly verified against MySQL.
func showStartsImplicitTx(stmt sqlparser.Statement) bool {
	show, ok := stmt.(*sqlparser.Show)
	if !ok {
		return true
	}
	switch internal := show.Internal.(type) {
	case *sqlparser.ShowCreate:
		// SHOW CREATE TABLE/DATABASE/etc. do not start implicit transactions in MySQL.
		return false
	case *sqlparser.ShowEngine, *sqlparser.ShowGrants, *sqlparser.ShowProfile, *sqlparser.ShowCreateUser,
		*sqlparser.ShowBinlogEvents, *sqlparser.ShowBinaryLogs,
		*sqlparser.ShowReplicationStatus, *sqlparser.ShowReplicationSourceStatus, *sqlparser.ShowReplicas:
		// Server-state commands that don't start implicit transactions in MySQL.
		return false
	case *sqlparser.ShowBasic:
		// Some SHOW commands do not start implicit transactions in MySQL, but we need to look at the command to determine which ones.
		switch internal.Command {
		case sqlparser.VariableSession, sqlparser.VariableGlobal,
			sqlparser.StatusSession, sqlparser.StatusGlobal,
			sqlparser.Warnings, sqlparser.Engines, sqlparser.Plugins, sqlparser.Privilege,
			sqlparser.OpenTable, sqlparser.Errors, sqlparser.Events, sqlparser.ProcessList,
			sqlparser.Profiles, sqlparser.FunctionC, sqlparser.ProcedureC,
			// Vitess-specific SHOW commands are handled internally by vtgate and don't access InnoDB data.
			sqlparser.GtidExecGlobal, sqlparser.VGtidExecGlobal,
			sqlparser.VitessMigrations, sqlparser.VitessReplicationStatus,
			sqlparser.VitessShards, sqlparser.VitessTablets, sqlparser.VitessTarget, sqlparser.VitessVariables,
			sqlparser.VschemaTables, sqlparser.VschemaKeyspaces, sqlparser.VschemaVindexes, sqlparser.Keyspace:
			return false
		default:
			return true
		}
	default:
		return true
	}
}

func (e *Executor) insideTransaction(ctx context.Context, safeSession *econtext.SafeSession, logStats *logstats.LogStats, execPlan func() error) error {
	mustCommit := false
	if safeSession.Autocommit && !safeSession.InTransaction() {
		mustCommit = true
		if err := e.txConn.Begin(ctx, safeSession, nil); err != nil {
			return err
		}
		// The defer acts as a failsafe. If commit was successful,
		// the rollback will be a no-op.
		defer e.txConn.Rollback(ctx, safeSession) //nolint:errcheck
	}

	// The SetAutocommitable flag should be same as mustCommit.
	// If we started a transaction because of autocommit, then mustCommit
	// will be true, which means that we can autocommit. If we were already
	// in a transaction, it means that the app started it, or we are being
	// called recursively. If so, we cannot autocommit because whatever we
	// do is likely not final.
	// The control flow is such that autocommitable can only be turned on
	// at the beginning, but never after.
	safeSession.SetAutocommittable(mustCommit)

	// If we want to instantly commit the query, then there is no need to add savepoints.
	// Any partial failure of the query will be taken care by rollback.
	safeSession.SetSavepointState(!mustCommit)

	// Execute!
	err := execPlan()
	if err != nil {
		return err
	}

	if mustCommit {
		commitStart := time.Now()
		safeSession.SetMayHaveCommitted()
		if err := e.txConn.Commit(ctx, safeSession); err != nil {
			return err
		}
		logStats.CommitTime = time.Since(commitStart)
	}
	return nil
}

func (e *Executor) executePlan(
	ctx context.Context,
	safeSession *econtext.SafeSession,
	plan *engine.Plan,
	vcursor *econtext.VCursorImpl,
	bindVars map[string]*querypb.BindVariable,
	logStats *logstats.LogStats,
	execStart time.Time,
) (*sqltypes.Result, error) {
	// 4: Execute!
	qr, err := vcursor.ExecutePrimitive(ctx, plan.Instructions, bindVars, true)

	// 5: Log and add statistics
	e.setLogStats(logStats, plan, vcursor, execStart, err, qr)

	// Check if there was partial DML execution. If so, rollback the effect of the partially executed query.
	if err != nil {
		return nil, e.rollbackExecIfNeeded(ctx, safeSession, vcursor, bindVars, logStats, err)
	}
	return qr, nil
}

// rollbackExecIfNeeded rollbacks the partial execution if earlier it was detected that it needs partial query execution to be rolled back.
func (e *Executor) rollbackExecIfNeeded(ctx context.Context, safeSession *econtext.SafeSession, vcursor *econtext.VCursorImpl, bindVars map[string]*querypb.BindVariable, logStats *logstats.LogStats, err error) error {
	if vcursor.MayHaveAutocommitted() && safeSession.IsRollbackSet() {
		// Each shard ran the DML in autocommit mode, so there is nothing to roll back.
		if _, isLookupWrite := vindexes.LookupWriteFromContext(ctx); isLookupWrite {
			return vterrors.Wrap(err, vterrors.PartialLookupExecCommitted)
		}
		return vterrors.Wrap(err, vterrors.PartialExecCommitted)
	}
	if !safeSession.InTransaction() {
		return err
	}
	if e.rollbackOnFatalTxError(ctx, safeSession, err) {
		return err
	}

	if safeSession.IsRollbackSet() {
		rErr := e.rollbackPartialExec(ctx, safeSession, bindVars, logStats)
		return vterrors.Wrap(err, rErr.Error())
	}
	return err
}

func (e *Executor) rollbackOnFatalTxError(ctx context.Context, safeSession *econtext.SafeSession, err error) bool {
	if !vterrors.IsError(err, vterrors.VT15001(0).ID) {
		return false
	}
	// we already know one or more shards are going to fail rolling back, the error can be discarded
	_ = e.txConn.Rollback(ctx, safeSession)
	safeSession.SetErrorUntilRollback(true)
	return true
}

// rollbackPartialExec rollbacks to the savepoint or rollbacks transaction based on the value set on SafeSession.rollbackOnPartialExec.
// Once, it is used the variable is reset.
// If it fails to rollback to the previous savepoint then, the transaction is forced to be rolled back.
func (e *Executor) rollbackPartialExec(ctx context.Context, safeSession *econtext.SafeSession, bindVars map[string]*querypb.BindVariable, logStats *logstats.LogStats) error {
	var err error
	var errMsg strings.Builder

	// If the context got cancelled we still have to revert the partial DML execution.
	// We cannot use the parent context here anymore. The revert then keeps the
	// statement's options but not its timeout, which may be what ran out. A
	// revert on the parent context keeps them all, timeout included, as the
	// other statements that VTGate runs on the statement's behalf do.
	if ctx.Err() != nil {
		errMsg.WriteString("context canceled: ")
		revertCtx := context.Background()
		if opts, ok := econtext.StatementOptionsFromContext(ctx); ok {
			revertCtx = econtext.WithStatementOptions(revertCtx, opts.WithoutTimeout())
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(revertCtx, 1*time.Second)
		defer cancel()
	}

	// needs to rollback only once.
	rQuery := safeSession.GetRollbackOnPartialExec()
	if rQuery != econtext.TxRollback {
		safeSession.SavepointRollback()
		_, _, err = e.execute(ctx, nil, safeSession, rQuery, bindVars, false, logStats)
		// If no error, the revert is successful with the savepoint. Notify the reason as error to the client.
		if err == nil {
			errMsg.WriteString(vterrors.RevertedPartialExec)
			return vterrors.New(vtrpcpb.Code_ABORTED, errMsg.String())
		}
		// not able to rollback changes of the failed query, so have to abort the complete transaction.
	}

	// abort the transaction.
	_ = e.txConn.Rollback(ctx, safeSession)

	errMsg.WriteString(vterrors.TxRollbackOnPartialExec)
	if err != nil {
		return vterrors.Wrap(err, errMsg.String())
	}
	return vterrors.New(vtrpcpb.Code_ABORTED, errMsg.String())
}

func (e *Executor) setLogStats(logStats *logstats.LogStats, plan *engine.Plan, vcursor *econtext.VCursorImpl, execStart time.Time, err error, qr *sqltypes.Result) {
	logStats.StmtType = plan.QueryType.String()
	logStats.PlanType = plan.Type.String()
	logStats.ActiveKeyspace = vcursor.GetKeyspace()
	logStats.TabletType = vcursor.TabletType().String()
	errCount := e.logExecutionEnd(logStats, execStart, plan, vcursor, err, qr)
	plan.AddStats(1, time.Since(logStats.StartTime), logStats.ShardQueries, logStats.RowsAffected, logStats.RowsReturned, errCount)
}

func (e *Executor) logExecutionEnd(logStats *logstats.LogStats, execStart time.Time, plan *engine.Plan, vcursor *econtext.VCursorImpl, err error, qr *sqltypes.Result) uint64 {
	logStats.ExecuteTime = time.Since(execStart)

	var errCount uint64
	if err != nil {
		logStats.Error = err
		errCount = 1
	} else {
		logStats.RowsAffected = qr.RowsAffected
		logStats.RowsReturned = uint64(len(qr.Rows))
		// log the tables and routing indexes used in the plan for successful query execution.
		logStats.TablesUsed = plan.TablesUsed
		executedRoot := vcursor.ExecutedPrimitive()
		if executedRoot == nil {
			executedRoot = plan.Instructions
		}
		logStats.RoutingIndexesUsed = engine.GetRoutingIndexes(executedRoot)
	}

	e.updateQueryStats(plan.QueryType.String(), plan.Type.String(), vcursor.TabletType().String(), int64(logStats.ShardQueries), logStats.TablesUsed)

	return errCount
}

func (e *Executor) logPlanningFinished(logStats *logstats.LogStats, plan *engine.Plan) time.Time {
	execStart := time.Now()
	if plan != nil {
		logStats.StmtType = plan.QueryType.String()
		logStats.PlanType = plan.Type.String()
	}
	logStats.PlanTime = execStart.Sub(logStats.StartTime)
	return execStart
}

func shouldBlockQueries(plan *engine.Plan, safeSession *econtext.SafeSession) bool {
	block := safeSession.IsErrorUntilRollback()
	if plan.QueryType != sqlparser.StmtRollback && block {
		return true
	}
	if block {
		safeSession.SetErrorUntilRollback(false)
	}
	return false
}
