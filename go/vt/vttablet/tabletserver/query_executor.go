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

package tabletserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/pools/smartconnpool"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/trace"
	"vitess.io/vitess/go/vt/callerid"
	"vitess.io/vitess/go/vt/callinfo"
	"vitess.io/vitess/go/vt/log"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/tableacl"
	"vitess.io/vitess/go/vt/tableacl/acl"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/connpool"
	p "vitess.io/vitess/go/vt/vttablet/tabletserver/planbuilder"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/rules"
	eschema "vitess.io/vitess/go/vt/vttablet/tabletserver/schema"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tx"
)

// QueryExecutor is used for executing a query request.
type QueryExecutor struct {
	query          string
	marginComments sqlparser.MarginComments
	bindVars       map[string]*querypb.BindVariable
	connID         int64
	options        *querypb.ExecuteOptions
	plan           *TabletPlan
	ctx            context.Context
	logStats       *tabletenv.LogStats
	tsv            *TabletServer
	// targetTabletType stores the target tablet type that we got as part of the request.
	// We have the tablet server object too, which stores the current tablet type, but this is different.
	// The target type we requested might be different from tsv's tablet type, if we had a change to the tablet type recently.
	targetTabletType topodatapb.TabletType
	setting          *smartconnpool.Setting
}

const (
	streamRowsSize    = 256
	resetLastIDQuery  = "select last_insert_id(18446744073709547416)"
	resetLastIDValue  = 18446744073709547416
	userLabelDisabled = "UserLabelDisabled"
)

var (
	streamResultPool = sync.Pool{New: func() any {
		return &sqltypes.Result{
			Rows: make([][]sqltypes.Value, 0, streamRowsSize),
		}
	}}
	sequenceFields = []*querypb.Field{
		{
			Name: "nextval",
			Type: sqltypes.Int64,
		},
	}
	errTxThrottled = vterrors.Errorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, "Transaction throttled")
)

func returnStreamResult(result *sqltypes.Result) error {
	// only return large results slices to the pool
	if cap(result.Rows) >= streamRowsSize {
		rows := result.Rows[:0]
		*result = sqltypes.Result{}
		result.Rows = rows
		streamResultPool.Put(result)
	}
	return nil
}

func allocStreamResult() *sqltypes.Result {
	return streamResultPool.Get().(*sqltypes.Result)
}

func (qre *QueryExecutor) shouldConsolidate() bool {
	co := qre.options.GetConsolidator()
	switch co {
	case querypb.ExecuteOptions_CONSOLIDATOR_DISABLED:
		return false
	case querypb.ExecuteOptions_CONSOLIDATOR_ENABLED:
		return true
	case querypb.ExecuteOptions_CONSOLIDATOR_ENABLED_REPLICAS:
		return qre.targetTabletType != topodatapb.TabletType_PRIMARY
	default:
		cm := qre.tsv.qe.consolidatorMode.Load().(string)
		return cm == tabletenv.Enable || (cm == tabletenv.NotOnPrimary && qre.targetTabletType != topodatapb.TabletType_PRIMARY)
	}
}

// Execute performs a non-streaming query execution.
func (qre *QueryExecutor) Execute() (reply *sqltypes.Result, err error) {
	planName := qre.plan.PlanID.String()
	qre.logStats.PlanType = planName
	defer func(start time.Time) {
		duration := time.Since(start)
		qre.tsv.stats.QueryTimings.Add(planName, duration)
		qre.tsv.stats.QueryTimingsByTabletType.Add(qre.targetTabletType.String(), duration)
		qre.recordUserQuery("Execute", int64(duration))

		mysqlTime := qre.logStats.MysqlResponseTime
		tableName := qre.plan.TableName().String()
		if tableName == "" {
			tableName = "Join"
		}

		var errCode string
		vtErrorCode := vterrors.Code(err)
		errCode = vtErrorCode.String()

		if reply == nil {
			qre.tsv.qe.AddStats(qre.plan, tableName, qre.options.GetWorkloadName(), qre.targetTabletType, 1, duration, mysqlTime, 0, 0, 1, errCode)
			qre.plan.AddStats(1, duration, mysqlTime, 0, 0, 1)
			return
		}

		qre.tsv.qe.AddStats(qre.plan, tableName, qre.options.GetWorkloadName(), qre.targetTabletType, 1, duration, mysqlTime, int64(reply.RowsAffected), int64(len(reply.Rows)), 0, errCode)
		qre.plan.AddStats(1, duration, mysqlTime, reply.RowsAffected, uint64(len(reply.Rows)), 0)
		qre.logStats.RowsAffected = int(reply.RowsAffected)
		qre.logStats.Rows = reply.Rows
		qre.tsv.Stats().ResultHistogram.Add(int64(len(reply.Rows)))
	}(time.Now())

	if err = qre.checkPermissions(); err != nil {
		return nil, err
	}

	if reqThrottledErr := qre.tsv.queryThrottler.Throttle(qre.ctx, qre.targetTabletType, qre.plan.FullQuery, qre.connID, qre.options); reqThrottledErr != nil {
		return nil, reqThrottledErr
	}

	if qre.plan.PlanID == p.PlanNextval {
		return qre.execNextval()
	}

	if qre.connID != 0 {
		var conn *StatefulConnection
		// Need upfront connection for DMLs and transactions
		conn, err = qre.tsv.te.txPool.GetAndLock(qre.connID, "for query")
		if err != nil {
			return nil, err
		}
		defer conn.Unlock()
		if qre.setting != nil {
			applied, err := conn.ApplySetting(qre.ctx, qre.setting)
			if err != nil {
				return nil, vterrors.Wrap(err, "failed to execute system setting on the connection")
			}
			// If we have applied the settings on the connection, then we should record the query detail.
			// This is required for redoing the transaction in case of a failure.
			if applied {
				conn.TxProperties().RecordQueryDetail(qre.setting.ApplyQuery(), nil)
			}
		}
		return qre.txConnExec(conn)
	}

	switch qre.plan.PlanID {
	case p.PlanSelect, p.PlanSelectImpossible, p.PlanShow:
		maxrows := qre.getSelectLimit()
		qre.bindVars["#maxLimit"] = sqltypes.Int64BindVariable(maxrows + 1)
		if qre.bindVars[sqltypes.BvReplaceSchemaName] != nil {
			qre.bindVars[sqltypes.BvSchemaName] = sqltypes.StringBindVariable(qre.tsv.config.DB.DBName)
		}
		qr, err := qre.execSelect()
		if err != nil {
			return nil, err
		}
		if err := qre.verifyRowCount(int64(len(qr.Rows)), maxrows); err != nil {
			return nil, err
		}
		return qr, nil
	case p.PlanOtherRead, p.PlanOtherAdmin, p.PlanFlush:
		sql, err := qre.statementSQL()
		if err != nil {
			return nil, err
		}
		return qre.execOther(sql)
	case p.PlanSavepoint, p.PlanRelease, p.PlanSRollback:
		return qre.execOther(qre.savepointQuery())
	case p.PlanInsert, p.PlanUpdate, p.PlanDelete, p.PlanInsertMessage, p.PlanLoad:
		return qre.execAutocommit(qre.txConnExec)
	case p.PlanDDL:
		return qre.execDDL(nil)
	case p.PlanUpdateLimit, p.PlanDeleteLimit:
		return qre.execAsTransaction(qre.txConnExec)
	case p.PlanCallProc:
		return qre.execCallProc()
	case p.PlanAlterMigration:
		return qre.execAlterMigration()
	case p.PlanRevertMigration:
		return qre.execRevertMigration()
	case p.PlanShowMigrations:
		return qre.execShowMigrations(nil)
	case p.PlanShowMigrationLogs:
		return qre.execShowMigrationLogs()
	case p.PlanShowThrottledApps:
		return qre.execShowThrottledApps()
	case p.PlanShowThrottlerStatus:
		return qre.execShowThrottlerStatus()
	case p.PlanUnlockTables:
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "unlock tables should be executed with an existing connection")
	case p.PlanSet:
		if qre.setting == nil {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "[BUG] %s not allowed without setting connection", qre.query)
		}
		// The execution is not required as this setting will be applied when any other query type is executed.
		return &sqltypes.Result{}, nil
	}
	return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] %s unexpected plan type", qre.plan.PlanID.String())
}

func (qre *QueryExecutor) execAutocommit(f func(conn *StatefulConnection) (*sqltypes.Result, error)) (reply *sqltypes.Result, err error) {
	if qre.options == nil {
		qre.options = &querypb.ExecuteOptions{}
	} else {
		qre.options = qre.options.CloneVT()
	}
	qre.options.TransactionIsolation = querypb.ExecuteOptions_AUTOCOMMIT

	if qre.tsv.txThrottler.Throttle(qre.tsv.getPriorityFromOptions(qre.options), qre.options.GetWorkloadName()) {
		return nil, errTxThrottled
	}

	conn, _, _, err := qre.tsv.te.txPool.Begin(qre.ctx, qre.options, false, 0, qre.setting)
	if err != nil {
		return nil, err
	}
	defer qre.tsv.te.txPool.RollbackAndRelease(qre.ctx, conn)

	return f(conn)
}

func (qre *QueryExecutor) execAsTransaction(f func(conn *StatefulConnection) (*sqltypes.Result, error)) (*sqltypes.Result, error) {
	if qre.tsv.txThrottler.Throttle(qre.tsv.getPriorityFromOptions(qre.options), qre.options.GetWorkloadName()) {
		return nil, errTxThrottled
	}
	conn, beginSQL, _, err := qre.tsv.te.txPool.Begin(qre.ctx, qre.options, false, 0, qre.setting)
	if err != nil {
		return nil, err
	}
	defer qre.tsv.te.txPool.RollbackAndRelease(qre.ctx, conn)
	qre.logStats.AddRewrittenSQL(beginSQL, time.Now())

	result, err := f(conn)
	if err != nil {
		// dbConn is nil, it means the transaction was aborted.
		// If so, we should not relog the rollback.
		// TODO(sougou): these txPool functions should take the logstats
		// and log any statements they issue. This needs to be done as
		// a separate refactor because it impacts lot of code.
		if conn.IsInTransaction() {
			defer qre.logStats.AddRewrittenSQL("rollback", time.Now())
		}
		return nil, err
	}

	defer qre.logStats.AddRewrittenSQL("commit", time.Now())
	if _, err := qre.tsv.te.txPool.Commit(qre.ctx, conn); err != nil {
		return nil, err
	}
	return result, nil
}

func (qre *QueryExecutor) txConnExec(conn *StatefulConnection) (*sqltypes.Result, error) {
	switch qre.plan.PlanID {
	case p.PlanInsert, p.PlanUpdate, p.PlanDelete:
		return qre.txFetch(conn, true)
	case p.PlanSet:
		return qre.execSet(conn)
	case p.PlanInsertMessage:
		qre.bindVars["#time_now"] = sqltypes.Int64BindVariable(time.Now().UnixNano())
		return qre.txFetch(conn, true)
	case p.PlanUpdateLimit, p.PlanDeleteLimit:
		return qre.execDMLLimit(conn)
	case p.PlanOtherRead, p.PlanOtherAdmin, p.PlanFlush, p.PlanUnlockTables:
		sql, err := qre.statementSQL()
		if err != nil {
			return nil, err
		}
		return qre.execStatefulConn(conn, sql, true)
	case p.PlanSavepoint:
		return qre.execSavepointQuery(conn, qre.savepointQuery(), qre.plan.FullStmt)
	case p.PlanSRollback:
		return qre.execRollbackToSavepoint(conn, qre.savepointQuery(), qre.plan.FullStmt)
	case p.PlanRelease:
		return qre.execTxQuery(conn, qre.savepointQuery(), false)
	case p.PlanSelectNoLimit:
		if qre.bindVars[sqltypes.BvReplaceSchemaName] != nil {
			qre.bindVars[sqltypes.BvSchemaName] = sqltypes.StringBindVariable(qre.tsv.config.DB.DBName)
		}
		return qre.txFetch(conn, false)
	case p.PlanSelect, p.PlanSelectImpossible, p.PlanShow, p.PlanSelectLockFunc:
		maxrows := qre.getSelectLimit()
		qre.bindVars["#maxLimit"] = sqltypes.Int64BindVariable(maxrows + 1)
		if qre.bindVars[sqltypes.BvReplaceSchemaName] != nil {
			qre.bindVars[sqltypes.BvSchemaName] = sqltypes.StringBindVariable(qre.tsv.config.DB.DBName)
		}
		qr, err := qre.txFetch(conn, false)
		if err != nil {
			return nil, err
		}
		if err := qre.verifyRowCount(int64(len(qr.Rows)), maxrows); err != nil {
			return nil, err
		}
		return qr, nil
	case p.PlanDDL:
		return qre.execDDL(conn)
	case p.PlanLoad:
		return qre.execLoad(conn)
	case p.PlanCallProc:
		return qre.execProc(conn)
	case p.PlanShowMigrations:
		return qre.execShowMigrations(conn)
	}
	return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] %s unexpected plan type", qre.plan.PlanID.String())
}

// Stream performs a streaming query execution.
func (qre *QueryExecutor) Stream(callback StreamCallback) error {
	qre.logStats.PlanType = qre.plan.PlanID.String()

	defer func(start time.Time) {
		qre.tsv.stats.QueryTimings.Record(qre.plan.PlanID.String(), start)
		qre.tsv.stats.QueryTimingsByTabletType.Record(qre.targetTabletType.String(), start)
		qre.recordUserQuery("Stream", int64(time.Since(start)))
	}(time.Now())

	if err := qre.checkPermissions(); err != nil {
		return err
	}

	if reqThrottledErr := qre.tsv.queryThrottler.Throttle(qre.ctx, qre.targetTabletType, qre.plan.FullQuery, qre.connID, qre.options); reqThrottledErr != nil {
		return reqThrottledErr
	}

	switch qre.plan.PlanID {
	case p.PlanSelectStream:
		if qre.bindVars[sqltypes.BvReplaceSchemaName] != nil {
			qre.bindVars[sqltypes.BvSchemaName] = sqltypes.StringBindVariable(qre.tsv.config.DB.DBName)
		}
	}

	sql, sqlWithoutComments, err := qre.generateFinalSQL(qre.plan.FullQuery, qre.bindVars)
	if err != nil {
		return err
	}

	var replaceKeyspace string
	if sqltypes.IncludeFieldsOrDefault(qre.options) == querypb.ExecuteOptions_ALL && qre.tsv.sm.target.Keyspace != qre.tsv.config.DB.DBName {
		replaceKeyspace = qre.tsv.sm.target.Keyspace
	}

	if consolidator := qre.tsv.qe.streamConsolidator; consolidator != nil {
		if qre.connID == 0 && qre.plan.PlanID == p.PlanSelectStream && qre.shouldConsolidate() {
			return consolidator.Consolidate(qre.tsv.stats.WaitTimings, qre.logStats, sqlWithoutComments, callback,
				func(callback StreamCallback) error {
					dbConn, err := qre.getStreamConn()
					if err != nil {
						return err
					}
					defer dbConn.Recycle()
					return qre.execStreamSQL(dbConn, qre.connID != 0, sql, func(result *sqltypes.Result) error {
						// this stream result is potentially used by more than one client, so
						// the consolidator will return it to the pool once it knows it's no longer
						// being shared

						if replaceKeyspace != "" {
							result.ReplaceKeyspace(qre.tsv.config.DB.DBName, replaceKeyspace)
						}
						return callback(result)
					})
				})
		}
	}

	streamCallback := func(result *sqltypes.Result) error {
		// this stream result is only used by the calling client, so it can be
		// returned to the pool once the callback has fully returned
		defer returnStreamResult(result)

		if replaceKeyspace != "" {
			result.ReplaceKeyspace(qre.tsv.config.DB.DBName, replaceKeyspace)
		}
		return callback(result)
	}

	// If we have a transaction id, stream on the txPool connection; otherwise
	// stream on a stream pool connection. Each branch holds the concrete
	// connection it must clean up. For a stored procedure call on the
	// transaction connection, a mid-stream error closes that connection — it may
	// have left trailing resultsets or the final OK packet unread, or already be
	// killed, and the client is gone, so we close rather than attempt a
	// drain-and-recover — while a clean stream runs the post-stream safety
	// checks. A stored procedure call always costs the connection it ran on,
	// whatever the outcome: a pooled one right away (see execCallProc), a
	// transaction's one when the transaction releases it (see execProc).
	if qre.connID != 0 {
		txConn, err := qre.tsv.te.txPool.GetAndLock(qre.connID, "for streaming query")
		if err != nil {
			return err
		}
		defer txConn.Unlock()
		if qre.setting != nil {
			if _, err := txConn.ApplySetting(qre.ctx, qre.setting); err != nil {
				return vterrors.Wrap(err, "failed to execute system setting on the connection")
			}
		}

		conn := txConn.UnderlyingDBConn()
		if qre.plan.PlanID == p.PlanCallProc {
			// see execProc: the procedure body may leave session state behind
			txConn.MarkSessionDiverged()
		}
		err = qre.execStreamSQL(conn, true, sql, streamCallback)
		if qre.plan.PlanID == p.PlanCallProc {
			if err != nil {
				txConn.Close()
				return err
			}
			trailing, multipleResultsets, err := qre.streamedCallProcTrailingStatus(conn.Conn)
			if err != nil {
				txConn.Close()
				return err
			}
			// The procedure must not change the transaction state.
			changedTx := txConn.IsInTransaction() != trailing.IsInTransaction()
			if changedTx {
				txConn.Close()
			}
			if multipleResultsets {
				return vterrors.New(vtrpcpb.Code_UNIMPLEMENTED, "Multi-Resultset not supported in stored procedure")
			}
			if changedTx {
				return vterrors.New(vtrpcpb.Code_CANCELED, "Transaction state change inside the stored procedure is not allowed")
			}
			return nil
		}
		return err
	}

	dbConn, err := qre.getStreamConn()
	if err != nil {
		return err
	}
	defer dbConn.Recycle()

	if qre.plan.PlanID == p.PlanCallProc {
		// The connection is never reused after a CALL (see execCallProc),
		// whatever the outcome: a transaction the procedure leaked dies with it
		// (the CALL still reports it, as the client's procedure is at fault),
		// and a mid-stream error may have left it with unread packets. Deferred
		// before the stream runs so a callback panic cannot recycle it dirty.
		defer qre.discardPooledConnAfterCall(dbConn)
	}
	err = qre.execStreamSQL(dbConn, false, sql, streamCallback)
	if qre.plan.PlanID == p.PlanCallProc {
		if err != nil {
			return err
		}
		trailing, multipleResultsets, err := qre.streamedCallProcTrailingStatus(dbConn.Conn)
		if err != nil {
			return err
		}
		if multipleResultsets {
			return vterrors.New(vtrpcpb.Code_UNIMPLEMENTED, "Multi-Resultset not supported in stored procedure")
		}
		if trailing.IsInTransaction() {
			return vterrors.New(vtrpcpb.Code_CANCELED, "Transaction not concluded inside the stored procedure, leaking transaction from stored procedure is not allowed")
		}
		return nil
	}
	return err
}

// MessageStream streams messages from a message table.
func (qre *QueryExecutor) MessageStream(callback StreamCallback) error {
	qre.logStats.OriginalSQL = qre.query
	qre.logStats.PlanType = qre.plan.PlanID.String()

	defer func(start time.Time) {
		qre.tsv.stats.QueryTimings.Record(qre.plan.PlanID.String(), start)
		qre.tsv.stats.QueryTimingsByTabletType.Record(qre.targetTabletType.String(), start)
		qre.recordUserQuery("MessageStream", int64(time.Since(start)))
	}(time.Now())

	if err := qre.checkPermissions(); err != nil {
		return err
	}

	done, err := qre.tsv.messager.Subscribe(qre.ctx, qre.plan.TableName().String(), func(r *sqltypes.Result) error {
		select {
		case <-qre.ctx.Done():
			return io.EOF
		default:
		}
		return callback(r)
	})
	if err != nil {
		return err
	}
	<-done
	return nil
}

// checkPermissions returns an error if the query does not pass all checks
// (denied query, table ACL).
func (qre *QueryExecutor) checkPermissions() error {
	// Skip permissions check if the context is local.
	if tabletenv.IsLocalContext(qre.ctx) {
		return nil
	}

	// Check if the query relates to a table that is in the denylist.
	remoteAddr := ""
	username := ""
	ci, ok := callinfo.FromContext(qre.ctx)
	if ok {
		remoteAddr = ci.RemoteAddr()
		username = ci.Username()
	}

	action, ruleCancelCtx, timeout, desc := qre.plan.Rules.GetAction(remoteAddr, username, qre.bindVars, qre.marginComments)

	bufferingTimeoutCtx, cancel := context.WithTimeout(qre.ctx, timeout) // aborts buffering at given timeout
	defer cancel()

	switch action {
	case rules.QRFail:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "disallowed due to rule: %s", desc)
	case rules.QRFailRetry:
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "disallowed due to rule: %s", desc)
	case rules.QRBuffer:
		if ruleCancelCtx != nil {
			// We buffer up to some timeout. The timeout is determined by ctx.Done().
			// If we're not at timeout yet, we fail the query
			select {
			case <-ruleCancelCtx.Done():
				// good! We have buffered the query, and buffering is completed
			case <-bufferingTimeoutCtx.Done():
				// Sorry, timeout while waiting for buffering to complete
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "buffer timeout after %v in rule: %s", timeout, desc)
			}
		}
	default:
		// no rules against this query. Good to proceed
	}
	// Skip ACL check for queries that read only the dummy dual table. A query
	// against dual can still read other tables through a subquery, such as
	// `select (select v from t) from dual`, and those are checked below, where
	// checkAccess still exempts dual itself.
	if qre.plan.TableName().String() == "dual" && readsOnlyDual(qre.plan.Permissions) {
		return nil
	}

	// Skip the ACL check if the connecting user is an exempted superuser.
	if qre.tsv.qe.exemptACL != nil && qre.tsv.qe.exemptACL.IsMember(&querypb.VTGateCallerID{Username: username}) {
		qre.tsv.qe.tableaclExemptCount.Add(1)
		return nil
	}

	callerID := callerid.ImmediateCallerIDFromContext(qre.ctx)
	if callerID == nil {
		if qre.tsv.qe.strictTableACL {
			return vterrors.Errorf(vtrpcpb.Code_UNAUTHENTICATED, "missing caller id")
		}
		return nil
	}

	// Skip the ACL check if the caller id is an exempted superuser.
	if qre.tsv.qe.exemptACL != nil && qre.tsv.qe.exemptACL.IsMember(callerID) {
		qre.tsv.qe.tableaclExemptCount.Add(1)
		return nil
	}

	for i, auth := range qre.plan.Authorized {
		if err := qre.checkAccess(auth, qre.plan.Permissions[i].TableName, callerID); err != nil {
			return err
		}
	}

	// Fail closed for a statement whose table set the planner could not
	// determine (DO, CALL, REPAIR, OPTIMIZE, LOAD DATA, a partially parsed
	// CREATE TABLE, ALTER TABLE or CREATE INDEX, and a CREATE or ALTER TABLE
	// that sets a CONNECTION string). Some or all of it is opaque to the
	// planner, and it can still read or modify tables the permissions
	// above do not name, so the per-table loop alone would let any
	// authenticated caller run it under strict table ACL. It runs after the
	// loop so that a caller is denied on a table the planner did derive by
	// name, and a dry run records it. The planner flags such statements in
	// the one switch that must account for every statement type
	// (BuildPermissions), so this needs no list of its own. Two kinds of
	// caller can still run them: one in the exempt ACL applied above, and
	// one holding every role in a table group that covers every table ("%"),
	// except for CALL and LOAD DATA, which stay exempt-only (see
	// checkUndeterminedTableAccess).
	if qre.plan.TablesUndetermined {
		return qre.checkUndeterminedTableAccess(callerID)
	}

	return nil
}

// readsOnlyDual reports whether every table a query reads is the dummy dual
// table.
func readsOnlyDual(permissions []p.Permission) bool {
	for _, permission := range permissions {
		if permission.TableName != "dual" {
			return false
		}
	}
	return true
}

func (qre *QueryExecutor) checkAccess(authorized *tableacl.ACLResult, tableName string, callerID *querypb.VTGateCallerID) error {
	var aclState acl.ACLState
	defer func() {
		statsKey := qre.generateACLStatsKey(tableName, authorized, callerID)
		qre.recordACLStats(statsKey, aclState)
	}()
	if !authorized.IsMember(callerID) {
		// Skip ACL check for queries against the dummy dual table. This comes
		// before the dry run, which reports what strict table ACL would deny,
		// and strict table ACL always allows dual.
		if tableName == "dual" {
			return nil
		}

		if qre.tsv.qe.enableTableACLDryRun {
			aclState = acl.ACLPseudoDenied
			return nil
		}

		if qre.tsv.qe.strictTableACL {
			aclState = acl.ACLDenied
			errStr := fmt.Sprintf("%s command denied to user '%s'%s for table '%s' (ACL check error)", qre.plan.PlanID.String(), callerID.Username, aclGroupsSuffix(callerID), tableName)
			qre.tsv.qe.accessCheckerLogger.Infof("%s", errStr)
			return vterrors.Errorf(vtrpcpb.Code_PERMISSION_DENIED, "%s", errStr)
		}
		return nil
	}
	aclState = acl.ACLAllow
	return nil
}

// checkUndeterminedTableAccess enforces table ACL for a statement whose table
// set could not be determined at planning time (see checkPermissions). It
// mirrors checkAccess's dry-run and stats handling. The tables the planner did
// derive have already been checked, and the caller has already been shown to
// be non-exempt. The ones it could not derive are covered only by a table
// group that covers every table ("%"), and then only for a caller who holds
// every role in it, since the statement may read, write or alter any of them;
// the roles are granted separately, so being an ADMIN alone does not let a
// caller read. CALL and LOAD DATA are not covered even then, as they can act
// beyond any table (see TabletPlan.buildAuthorized). Any other caller is
// denied under strict table ACL.
func (qre *QueryExecutor) checkUndeterminedTableAccess(callerID *querypb.VTGateCallerID) error {
	authorized := qre.plan.AuthorizedUndetermined
	var aclState acl.ACLState
	defer func() {
		// There is no table to name; label the denial so operators can tell
		// it apart from a per-table one in the TableACL* counters. The label
		// carries hyphens so that no unquoted table name can share the series.
		// Its table group stays empty, as it shipped, so that an alert on the
		// series still matches when a group covers every table.
		statsKey := qre.generateACLStatsKey("undetermined-table-set", &tableacl.ACLResult{}, callerID)
		qre.recordACLStats(statsKey, aclState)
	}()

	if authorized.IsMember(callerID) {
		aclState = acl.ACLAllow
		return nil
	}
	if qre.tsv.qe.enableTableACLDryRun {
		aclState = acl.ACLPseudoDenied
		return nil
	}
	if !qre.tsv.qe.strictTableACL {
		return nil
	}
	aclState = acl.ACLDenied
	errStr := fmt.Sprintf("%s command denied to user '%s'%s for a table set that cannot be determined (ACL check error)", qre.plan.PlanID.String(), callerID.Username, aclGroupsSuffix(callerID))
	qre.tsv.qe.accessCheckerLogger.Infof("%s", errStr)
	return vterrors.Errorf(vtrpcpb.Code_PERMISSION_DENIED, "%s", errStr)
}

// aclGroupsSuffix renders the caller's groups for an ACL denial message, so
// operators who manage the ACL by group can see which ones the caller carried.
func aclGroupsSuffix(callerID *querypb.VTGateCallerID) string {
	if len(callerID.Groups) == 0 {
		return ""
	}
	return fmt.Sprintf(", in groups [%s],", strings.Join(callerID.Groups, ", "))
}

func (qre *QueryExecutor) generateACLStatsKey(tableName string, authorized *tableacl.ACLResult, callerID *querypb.VTGateCallerID) []string {
	if qre.tsv.Config().SkipUserMetrics {
		return []string{tableName, authorized.GroupName, qre.plan.PlanID.String(), userLabelDisabled}
	}
	return []string{tableName, authorized.GroupName, qre.plan.PlanID.String(), callerID.Username}
}

func (qre *QueryExecutor) recordACLStats(key []string, aclState acl.ACLState) {
	switch aclState {
	case acl.ACLAllow:
		qre.tsv.Stats().TableaclAllowed.Add(key, 1)
	case acl.ACLDenied:
		qre.tsv.Stats().TableaclDenied.Add(key, 1)
	case acl.ACLPseudoDenied:
		qre.tsv.Stats().TableaclPseudoDenied.Add(key, 1)
	case acl.ACLUnknown:
		// nothing to record here.
	}
}

func (qre *QueryExecutor) execDDL(conn *StatefulConnection) (result *sqltypes.Result, err error) {
	// Let's see if this is a normal DDL statement or an Online DDL statement.
	// An Online DDL statement is identified by /*vt+ .. */ comment with expected directives, like uuid etc.
	if onlineDDL, err := schema.OnlineDDLFromCommentedStatement(qre.plan.FullStmt); err == nil {
		// Parsing is successful.
		if !onlineDDL.Strategy.IsDirect() {
			// This is an online DDL.
			return qre.tsv.onlineDDLExecutor.SubmitMigration(qre.ctx, qre.plan.FullStmt)
		}
	}

	if conn == nil {
		conn, err = qre.tsv.te.txPool.createConn(qre.ctx, qre.options, qre.setting)
		if err != nil {
			return nil, err
		}
		defer conn.Release(tx.ConnRelease)
	}

	// A DDL statement should commit the current transaction in the VTGate.
	// The change was made in PR: https://github.com/vitessio/vitess/pull/14110 in v18.
	// DDL statement received by vttablet will be outside of a transaction.
	if conn.txProps != nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "DDL statement executed inside a transaction")
	}

	isTemporaryTable := false
	if ddlStmt, ok := qre.plan.FullStmt.(sqlparser.DDLStatement); ok {
		isTemporaryTable = ddlStmt.IsTemporary()
	}
	// A fully parsed DDL statement is sent as generated from the AST, a
	// partially parsed one as the client wrote it.
	sql, err := qre.statementSQL()
	if err != nil {
		return nil, err
	}
	if !isTemporaryTable {
		// Temporary tables are limited to the session creating them. There is no need to Reload()
		// the table because other connections will not be able to see the table anyway.
		defer func() {
			// Call se.Reload() with includeStats=false as obtaining table
			// size stats involves joining `information_schema.tables`,
			// which can be very costly on systems with a large number of
			// tables.
			//
			// Instead of synchronously recalculating table size stats
			// after every DDL, let them be outdated until the periodic
			// schema reload fixes it.
			if err := qre.tsv.se.ReloadAtEx(qre.ctx, replication.Position{}, false); err != nil {
				log.Error(fmt.Sprintf("failed to reload schema %v", err))
			}
		}()
	}
	return qre.execStatefulConn(conn, sql, true)
}

func (qre *QueryExecutor) execLoad(conn *StatefulConnection) (*sqltypes.Result, error) {
	sql, err := qre.statementSQL()
	if err != nil {
		return nil, err
	}
	result, err := qre.execStatefulConn(conn, sql, true)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (qre *QueryExecutor) execNextval() (*sqltypes.Result, error) {
	env := evalengine.NewExpressionEnv(qre.ctx, qre.bindVars, evalengine.NewEmptyVCursor(qre.tsv.Environment(), time.Local))
	result, err := env.Evaluate(qre.plan.NextCount)
	if err != nil {
		return nil, err
	}
	tableName := qre.plan.TableName()
	v := result.Value(qre.tsv.env.CollationEnv().DefaultConnectionCharset())
	inc, err := v.ToInt64()
	if err != nil || inc < 1 {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid increment for sequence %s: %s", tableName, v.String())
	}

	t := qre.plan.Table
	t.SequenceInfo.Lock()
	defer t.SequenceInfo.Unlock()
	if t.SequenceInfo.NextVal == 0 || t.SequenceInfo.NextVal+inc > t.SequenceInfo.LastVal {
		// Stage the new cache range and write it to SequenceInfo after the COMMIT succeeds.
		// A failed COMMIT can leave the old next_id in the sequence table.
		nextVal, lastVal := t.SequenceInfo.NextVal, t.SequenceInfo.LastVal
		_, err := qre.execAsTransaction(func(conn *StatefulConnection) (*sqltypes.Result, error) {
			query := fmt.Sprintf("select next_id, cache from %s where id = 0 for update", sqlparser.String(tableName))
			qr, err := qre.execStatefulConn(conn, query, false)
			if err != nil {
				return nil, err
			}
			if len(qr.Rows) != 1 {
				return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unexpected rows from reading sequence %s (possible mis-route): %d", tableName, len(qr.Rows))
			}
			nextID, err := qr.Rows[0][0].ToCastInt64()
			if err != nil {
				return nil, vterrors.Wrapf(err, "error loading sequence %s", tableName)
			}
			// Start the staged range at next_id when next_id differs from the cached last value.
			// The two differ when the cache is empty, when a write outside this cache changed next_id,
			// or when an earlier refill's COMMIT applied but returned an error.
			if lastVal != nextID {
				if nextID < lastVal {
					log.Warn(fmt.Sprintf("Sequence next ID value %v is below the currently cached max %v, updating it to max", nextID, lastVal))
					nextID = lastVal
				}
				nextVal = nextID
			}
			cache, err := qr.Rows[0][1].ToCastInt64()
			if err != nil {
				return nil, vterrors.Wrapf(err, "error loading sequence %s", tableName)
			}
			if cache < 1 {
				return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid cache value for sequence %s: %d", tableName, cache)
			}
			newLast := nextID + cache
			for newLast < nextVal+inc {
				newLast += cache
			}
			query = fmt.Sprintf("update %s set next_id = %d where id = 0", sqlparser.String(tableName), newLast)
			_, err = qre.execStatefulConn(conn, query, false)
			if err != nil {
				return nil, err
			}
			lastVal = newLast
			return nil, nil
		})
		if err != nil {
			return nil, err
		}

		t.SequenceInfo.NextVal = nextVal
		t.SequenceInfo.LastVal = lastVal
	}
	ret := t.SequenceInfo.NextVal
	t.SequenceInfo.NextVal += inc
	return &sqltypes.Result{
		Fields: sequenceFields,
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(ret),
		}},
	}, nil
}

// execSelect sends a query to mysql only if another identical query is not running. Otherwise, it waits and
// reuses the result. If the plan is missing field info, it sends the query to mysql requesting full info.
func (qre *QueryExecutor) execSelect() (*sqltypes.Result, error) {
	sql, sqlWithoutComments, err := qre.generateFinalSQL(qre.plan.FullQuery, qre.bindVars)
	if err != nil {
		return nil, err
	}
	// Check tablet type.
	if qre.shouldConsolidate() {
		q, original := qre.tsv.qe.consolidator.Create(sqlWithoutComments)
		waiterCapExceeded := false
		if original {
			defer q.Broadcast()
			conn, err := qre.getConn()

			if err != nil {
				q.SetErr(err)
			} else {
				defer conn.Recycle()
				res, err := qre.execDBConn(conn.Conn, sql, true)
				q.SetResult(res)
				q.SetErr(err)
			}
		} else {
			waiterCap := qre.tsv.config.ConsolidatorQueryWaiterCap
			if waiterCap == 0 || *q.AddWaiterCounter(0) <= waiterCap {
				qre.logStats.QuerySources |= tabletenv.QuerySourceConsolidator
				startTime := time.Now()
				q.Wait()
				qre.tsv.stats.WaitTimings.Record("Consolidations", startTime)
			} else {
				// Waiter cap exceeded, fall back to independent query execution
				waiterCapExceeded = true
			}
			q.AddWaiterCounter(-1)
		}

		// Return consolidation results unless waiter cap was exceeded
		if !waiterCapExceeded {
			if q.Err() != nil {
				return nil, q.Err()
			}
			return q.Result(), nil
		}
		// If waiter cap exceeded, fall through to independent execution
	}
	conn, err := qre.getConn()
	if err != nil {
		return nil, err
	}
	defer conn.Recycle()
	res, err := qre.execDBConn(conn.Conn, sql, true)
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (qre *QueryExecutor) execDMLLimit(conn *StatefulConnection) (*sqltypes.Result, error) {
	maxrows := qre.tsv.qe.maxResultSize.Load()
	qre.bindVars["#maxLimit"] = sqltypes.Int64BindVariable(maxrows + 1)
	result, err := qre.txFetch(conn, true)
	if err != nil {
		return nil, err
	}
	if err := qre.verifyRowCount(int64(result.RowsAffected), maxrows); err != nil {
		defer qre.logStats.AddRewrittenSQL("rollback", time.Now())
		_ = qre.tsv.te.txPool.Rollback(qre.ctx, conn)
		return nil, err
	}
	return result, nil
}

func (qre *QueryExecutor) verifyRowCount(count, maxrows int64) error {
	if count > maxrows {
		callerID := callerid.ImmediateCallerIDFromContext(qre.ctx)
		return vterrors.Errorf(vtrpcpb.Code_ABORTED, "caller id: %s: row count exceeded %d", callerID.Username, maxrows)
	}
	warnThreshold := qre.tsv.qe.warnResultSize.Load()
	if warnThreshold > 0 && count > warnThreshold {
		callerID := callerid.ImmediateCallerIDFromContext(qre.ctx)
		qre.tsv.Stats().Warnings.Add("ResultsExceeded", 1)
		log.Warn(fmt.Sprintf("caller id: %s row count %v exceeds warning threshold %v: %q", callerID.Username, count, warnThreshold, queryAsString(qre.plan.FullQuery.Query, qre.bindVars, qre.tsv.Config().SanitizeLogMessages, true, qre.tsv.env.Parser())))
	}
	return nil
}

func (qre *QueryExecutor) execOther(sql string) (*sqltypes.Result, error) {
	conn, err := qre.getConn()
	if err != nil {
		return nil, err
	}
	defer conn.Recycle()
	return qre.execDBConn(conn.Conn, sql, true)
}

// statementSQL returns the SQL to send to MySQL for a plan that runs as a
// single statement: the SQL generated from the plan's FullQuery, or, for a
// plan without one, the client's text. See clientText.
func (qre *QueryExecutor) statementSQL() (string, error) {
	if qre.plan.FullQuery != nil {
		sql, _, err := qre.generateFinalSQL(qre.plan.FullQuery, qre.bindVars)
		return sql, err
	}
	return qre.clientText()
}

// clientText returns the client's statement text, for a plan that VTTablet
// forwards to MySQL as written because it has no SQL generated from the
// parsed statement. See checkForwardedText.
func (qre *QueryExecutor) clientText() (string, error) {
	if err := checkForwardedText(qre.query); err != nil {
		return "", err
	}
	return qre.query, nil
}

// checkForwardedText refuses statement text that VTTablet would forward to
// MySQL as written if it contains a MySQL versioned comment. VTTablet
// plans the statement it parsed, and the parser expands or skips a
// versioned comment by --mysql-server-version, which need not be the
// server's version. A versioned comment that only one of them expands
// makes MySQL run a statement other than the one VTTablet planned. The
// check looks at the raw text rather than at tokens, so it does not depend
// on Vitess and MySQL lexing the rest of the text alike. It also refuses
// MariaDB's executable comment, /*M!...*/, which Vitess does not run but
// MariaDB does.
//
// The check also matches these markers inside a quoted string or identifier,
// where MySQL does not read them as a comment. That fails closed: the client
// can remove or expand the comment.
func checkForwardedText(sql string) error {
	if strings.Contains(sql, "/*!") || strings.Contains(sql, "/*M!") {
		return vterrors.NewErrorf(vtrpcpb.Code_UNIMPLEMENTED, vterrors.NotSupportedYet, "versioned comments are not supported in a statement that is sent to MySQL as written")
	}
	return nil
}

// savepointQuery returns the SQL for a SAVEPOINT, ROLLBACK TO or RELEASE
// SAVEPOINT plan, formatted from the parsed statement, so that MySQL runs
// only the statement that Vitess parsed, even where it lexes a comment in
// the client's text differently, for example a versioned comment for a
// version between the parser's and the server's.
func (qre *QueryExecutor) savepointQuery() string {
	return sqlparser.String(qre.plan.FullStmt)
}

func (qre *QueryExecutor) getConn() (*connpool.PooledConn, error) {
	span, ctx := trace.NewSpan(qre.ctx, "QueryExecutor.getConn")
	defer span.Finish()

	defer func(start time.Time) {
		qre.logStats.WaitingForConnection += time.Since(start)
	}(time.Now())
	return qre.tsv.qe.conns.Get(ctx, qre.setting)
}

func (qre *QueryExecutor) getStreamConn() (*connpool.PooledConn, error) {
	span, ctx := trace.NewSpan(qre.ctx, "QueryExecutor.getStreamConn")
	defer span.Finish()

	defer func(start time.Time) {
		qre.logStats.WaitingForConnection += time.Since(start)
	}(time.Now())
	return qre.tsv.qe.streamConns.Get(ctx, qre.setting)
}

// execSet executes a SET statement on a dedicated transaction or reserved connection.
// When the statement assigns sql_mode a value that could not be judged at plan time (a
// non-constant expression), the applied value is read back and validated, so that such an
// expression cannot put the connection into a mode the Vitess parser cannot honor (see
// sqlmode.Validate). On violation the previous sql_mode is restored, so the assignment is
// not applied, as it would not be in MySQL; only if the restore itself fails is the
// connection closed rather than left running under an unsupported mode.
func (qre *QueryExecutor) execSet(conn *StatefulConnection) (*sqltypes.Result, error) {
	if !qre.plan.VerifySQLMode {
		return qre.txFetch(conn, false)
	}
	prev, err := qre.readSQLMode(conn)
	if err != nil {
		return nil, err
	}
	result, err := qre.txFetch(conn, false)
	if err != nil {
		return nil, err
	}
	applied, err := qre.readSQLMode(conn)
	if err != nil {
		// The statement has already run, and without the read-back there is no telling
		// what sql_mode the connection is in now — undo the statement rather than
		// returning the connection in an unverified state.
		qre.undoSQLModeSet(conn, prev, err)
		return nil, err
	}
	vErr := func() error { _, err := sqlmode.Validate(applied); return err }()
	if vErr == nil {
		return result, nil
	}
	// This also fails an applied value that does not decode as MySQL 8.x modes at all:
	// a constant with an unknown mode name is rejected at plan time, and an expression
	// producing one must not fare better just because it cannot be judged.
	qre.undoSQLModeSet(conn, prev, vErr)
	return nil, vErr
}

// undoSQLModeSet restores the previous sql_mode after a failed SET, leaving the
// connection as MySQL leaves it after a SET that fails validation: the assignment is not
// applied, while any side effects of evaluating the assigned expression stand. sql_mode is
// the statement's only assignment (see planbuilder.Plan.VerifySQLMode), so restoring it
// undoes everything the statement applied. The connection is closed when the restore
// itself fails, rather than being left running under an unsupported mode.
func (qre *QueryExecutor) undoSQLModeSet(conn *StatefulConnection, prev sqltypes.Value, cause error) {
	restore := "set sql_mode = " + sqltypes.EncodeStringSQL(prev.ToString())
	if _, err := qre.execStatefulConn(conn, restore, false); err != nil {
		log.Warn("closing connection: a failed SET could not be undone by restoring the previous sql_mode",
			slog.Any("cause", cause), slog.Any("restoreError", err), slog.Int64("connID", conn.ID()))
		conn.Close()
	}
}

// readSQLMode reads the connection's current @@sql_mode.
func (qre *QueryExecutor) readSQLMode(conn *StatefulConnection) (sqltypes.Value, error) {
	qr, err := qre.execStatefulConn(conn, "select @@sql_mode", false)
	if err != nil {
		return sqltypes.Value{}, err
	}
	if len(qr.Rows) != 1 || len(qr.Rows[0]) != 1 {
		return sqltypes.Value{}, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected result reading @@sql_mode: %v", qr.Rows)
	}
	return qr.Rows[0][0], nil
}

// txFetch fetches from a TxConnection.
func (qre *QueryExecutor) txFetch(conn *StatefulConnection, record bool) (*sqltypes.Result, error) {
	sql, _, err := qre.generateFinalSQL(qre.plan.FullQuery, qre.bindVars)
	if err != nil {
		return nil, err
	}
	return qre.execTxQuery(conn, sql, record)
}

// execTxQuery executes the query provided and record in Tx Property if record is true.
func (qre *QueryExecutor) execTxQuery(conn *StatefulConnection, sql string, record bool) (*sqltypes.Result, error) {
	qr, err := qre.execStatefulConn(conn, sql, true)
	if err != nil {
		return nil, err
	}
	// Only record successful queries.
	if record {
		conn.TxProperties().RecordQueryDetail(sql, qre.plan.TableNames())
	}
	return qr, nil
}

// execTxQuery executes the query provided and record in Tx Property if record is true.
func (qre *QueryExecutor) execSavepointQuery(conn *StatefulConnection, sql string, ast sqlparser.Statement) (*sqltypes.Result, error) {
	qr, err := qre.execStatefulConn(conn, sql, true)
	if err != nil {
		return nil, err
	}

	// Only record successful queries.
	sp, ok := ast.(*sqlparser.Savepoint)
	if !ok {
		return nil, vterrors.VT13001("expected to get a savepoint statement")
	}
	conn.TxProperties().RecordSavePointDetail(sp.Name.String())

	return qr, nil
}

// execTxQuery executes the query provided and record in Tx Property if record is true.
func (qre *QueryExecutor) execRollbackToSavepoint(conn *StatefulConnection, sql string, ast sqlparser.Statement) (*sqltypes.Result, error) {
	qr, err := qre.execStatefulConn(conn, sql, true)
	if err != nil {
		return nil, err
	}

	// Only record successful queries.
	sp, ok := ast.(*sqlparser.SRollback)
	if !ok {
		return nil, vterrors.VT13001("expected to get a rollback statement")
	}

	_ = conn.TxProperties().RollbackToSavepoint(sp.Name.String())
	return qr, nil
}

// escapeAnnotationPrincipal returns the caller principal in a form that can be
// embedded in the annotation comment that prefixes queries sent to MySQL. The
// principal can be chosen by the client, and "*/" is the only sequence that
// ends the comment, so it is escaped as "*\/", which MySQL reads as ordinary
// comment text.
func escapeAnnotationPrincipal(principal string) string {
	return strings.ReplaceAll(principal, "*/", `*\/`)
}

func (qre *QueryExecutor) generateFinalSQL(parsedQuery *sqlparser.ParsedQuery, bindVars map[string]*querypb.BindVariable) (string, string, error) {
	query, err := parsedQuery.GenerateQuery(bindVars, nil)
	if err != nil {
		return "", "", vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "%s", err)
	}
	if qre.tsv.config.AnnotateQueries {
		username := callerid.GetPrincipal(callerid.EffectiveCallerIDFromContext(qre.ctx))
		if username == "" {
			username = callerid.GetUsername(callerid.ImmediateCallerIDFromContext(qre.ctx))
		}
		username = escapeAnnotationPrincipal(username)
		var buf strings.Builder
		tabletTypeStr := qre.tsv.sm.target.TabletType.String()
		buf.Grow(8 + len(username) + len(tabletTypeStr))
		buf.WriteString("/* ")
		buf.WriteString(username)
		buf.WriteString("@")
		buf.WriteString(tabletTypeStr)
		buf.WriteString(" */ ")
		buf.WriteString(qre.marginComments.Leading)
		qre.marginComments.Leading = buf.String()
	}

	if qre.marginComments.Leading == "" && qre.marginComments.Trailing == "" {
		return query, query, nil
	}

	var buf strings.Builder
	buf.Grow(len(qre.marginComments.Leading) + len(query) + len(qre.marginComments.Trailing))
	buf.WriteString(qre.marginComments.Leading)
	buf.WriteString(query)
	buf.WriteString(qre.marginComments.Trailing)
	return buf.String(), query, nil
}

func rewriteOUTParamError(err error) error {
	sqlErr, ok := err.(*sqlerror.SQLError)
	if !ok {
		return err
	}
	if sqlErr.Num == sqlerror.ErSPNotVarArg {
		return vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "OUT and INOUT parameters are not supported")
	}
	return err
}

func (qre *QueryExecutor) execCallProc() (*sqltypes.Result, error) {
	conn, err := qre.getConn()
	if err != nil {
		return nil, err
	}
	defer conn.Recycle()
	sql, _, err := qre.generateFinalSQL(qre.plan.FullQuery, qre.bindVars)
	if err != nil {
		// Nothing reached MySQL, so the connection's session is untouched.
		return nil, err
	}
	// A procedure body can leave session state behind (SET SESSION, a temporary
	// table) that the tablet's statement classification cannot see, and a pooled
	// connection is shared with every later borrower: the connection is closed
	// rather than returned to the pool, whatever the CALL's outcome. Closing is
	// the one cleanup that restores every piece of a fresh connection's state —
	// COM_RESET_CONNECTION restores globals, losing the negotiated charset and
	// anything init_connect applied. The recycle that follows then opens the
	// replacement synchronously, before this returns: the CALL request pays for
	// the connect and session setup, and it runs on the pool's lifetime context
	// rather than this request's, so a cancelled or timed-out CALL still waits
	// for it and only --db-connect-timeout-ms bounds the wait.
	defer qre.discardPooledConnAfterCall(conn)

	qr, err := qre.execDBConn(conn.Conn, sql, true)
	if errors.Is(err, mysql.ErrExecuteFetchMultipleResults) {
		return nil, vterrors.New(vtrpcpb.Code_UNIMPLEMENTED, "Multi-Resultset not supported in stored procedure")
	}
	if err != nil {
		return nil, rewriteOUTParamError(err)
	}
	if !qr.IsMoreResultsExists() {
		if qr.IsInTransaction() {
			return nil, vterrors.New(vtrpcpb.Code_CANCELED, "Transaction not concluded inside the stored procedure, leaking transaction from stored procedure is not allowed")
		}
		return qr, nil
	}
	err = qre.drainResultSetOnConn(conn.Conn)
	if err != nil {
		return nil, err
	}
	return nil, vterrors.New(vtrpcpb.Code_UNIMPLEMENTED, "Multi-Resultset not supported in stored procedure")
}

// discardPooledConnAfterCall closes a pooled connection a CALL ran on (see
// execCallProc) so it is not reused; Discard counts the loss on the pool that
// owns the connection, and on no pool for the appdebug user's standalone one.
// A timed-out CALL is discarded like any other: KILL QUERY leaves the
// connection open, and this policy is what then closes it. Skipped only for a
// connection something else already closed — a kill that had to escalate to
// the connection, or a reconnect that already failed — since that loss is not
// this policy's to report. A connection the server dropped mid-query comes
// back with the client-side flag still clear, and is discarded here like any
// other.
func (qre *QueryExecutor) discardPooledConnAfterCall(conn *connpool.PooledConn) {
	if conn.Conn.IsClosed() {
		return
	}
	conn.Discard()
}

func (qre *QueryExecutor) execProc(conn *StatefulConnection) (*sqltypes.Result, error) {
	beforeInTx := conn.IsInTransaction()
	sql, _, err := qre.generateFinalSQL(qre.plan.FullQuery, qre.bindVars)
	if err != nil {
		return nil, err
	}
	// A procedure body can leave session state behind that the statement's plan
	// cannot see (a SET SESSION, SET NAMES, a temporary table), whatever the
	// CALL's outcome. A pooled connection is discarded after a CALL for that
	// reason (see execCallProc); a transaction's connection is discarded when the
	// transaction releases it, rather than recycled for the next one.
	conn.MarkSessionDiverged()
	qr, err := qre.execStatefulConn(conn, sql, true)
	if err != nil {
		return nil, rewriteOUTParamError(err)
	}
	if !qr.IsMoreResultsExists() {
		afterInTx := qr.IsInTransaction()
		if beforeInTx != afterInTx {
			conn.Close()
			return nil, vterrors.New(vtrpcpb.Code_CANCELED, "Transaction state change inside the stored procedure is not allowed")
		}
		return qr, nil
	}
	err = qre.drainResultSetOnConn(conn.UnderlyingDBConn().Conn)
	if err != nil {
		return nil, err
	}
	return nil, vterrors.New(vtrpcpb.Code_UNIMPLEMENTED, "Multi-Resultset not supported in stored procedure")
}

// streamedCallProcTrailingStatus reads what follows a streamed stored procedure
// call's first resultset to determine the connection's final state. It returns
// the trailing status — whose flags describe the post-call transaction state —
// and whether the call produced more than one resultset (already drained). A
// stored procedure call is always followed by a trailing status packet, so a
// streamed resultset's EOF always reports more results; reading one more result
// tells a single-resultset call (only the trailing packet remains) from a
// multi-resultset one.
func (qre *QueryExecutor) streamedCallProcTrailingStatus(conn *connpool.Conn) (trailing *sqltypes.Result, multipleResultsets bool, err error) {
	if okResult := conn.StreamOKResult(); okResult != nil {
		// No resultset was streamed, so the OK packet's status flags are all there
		// is to inspect.
		return &sqltypes.Result{StatusFlags: okResult.StatusFlags}, false, nil
	}

	trailing, err = conn.FetchNext(qre.ctx, mysql.FETCH_NO_ROWS, false)
	if err != nil {
		return nil, false, err
	}
	if !trailing.IsMoreResultsExists() {
		// Only the trailing status packet followed the single resultset.
		return trailing, false, nil
	}

	// More than one resultset: drain the rest without buffering so the final
	// status reflects the connection state and the connection stays clean.
	trailing, err = qre.drainStreamedResultSets(conn)
	if err != nil {
		return nil, true, err
	}
	return trailing, true, nil
}

// drainStreamedResultSets discards any remaining resultsets on a streaming
// connection without buffering their rows and returns the final result, whose
// status flags describe the connection state after the stored procedure.
func (qre *QueryExecutor) drainStreamedResultSets(conn *connpool.Conn) (*sqltypes.Result, error) {
	for {
		qr, err := conn.FetchNext(qre.ctx, mysql.FETCH_NO_ROWS, false)
		if err != nil {
			return nil, err
		}
		if !qr.IsMoreResultsExists() {
			return qr, nil
		}
	}
}

func (qre *QueryExecutor) execAlterMigration() (*sqltypes.Result, error) {
	alterMigration, ok := qre.plan.FullStmt.(*sqlparser.AlterMigration)
	if !ok {
		return nil, vterrors.New(vtrpcpb.Code_INTERNAL, "Expecting ALTER VITESS_MIGRATION plan")
	}

	switch alterMigration.Type {
	case sqlparser.RetryMigrationType:
		return qre.tsv.onlineDDLExecutor.RetryMigration(qre.ctx, alterMigration.UUID)
	case sqlparser.CleanupMigrationType:
		return qre.tsv.onlineDDLExecutor.CleanupMigration(qre.ctx, alterMigration.UUID)
	case sqlparser.CleanupAllMigrationType:
		return qre.tsv.onlineDDLExecutor.CleanupAllMigrations(qre.ctx)
	case sqlparser.LaunchMigrationType:
		return qre.tsv.onlineDDLExecutor.LaunchMigration(qre.ctx, alterMigration.UUID, alterMigration.Shards)
	case sqlparser.LaunchAllMigrationType:
		return qre.tsv.onlineDDLExecutor.LaunchMigrations(qre.ctx)
	case sqlparser.CompleteMigrationType:
		return qre.tsv.onlineDDLExecutor.CompleteMigration(qre.ctx, alterMigration.UUID, alterMigration.Shards)
	case sqlparser.CompleteAllMigrationType:
		return qre.tsv.onlineDDLExecutor.CompletePendingMigrations(qre.ctx)
	case sqlparser.PostponeCompleteMigrationType:
		return qre.tsv.onlineDDLExecutor.PostponeCompleteMigration(qre.ctx, alterMigration.UUID)
	case sqlparser.PostponeCompleteAllMigrationType:
		return qre.tsv.onlineDDLExecutor.PostponeCompletePendingMigrations(qre.ctx)
	case sqlparser.CancelMigrationType:
		return qre.tsv.onlineDDLExecutor.CancelMigration(qre.ctx, alterMigration.UUID, "CANCEL issued by user", true)
	case sqlparser.CancelAllMigrationType:
		return qre.tsv.onlineDDLExecutor.CancelPendingMigrations(qre.ctx, "CANCEL ALL issued by user", true)
	case sqlparser.ThrottleMigrationType:
		return qre.tsv.onlineDDLExecutor.ThrottleMigration(qre.ctx, alterMigration.UUID, alterMigration.Expire, alterMigration.Ratio)
	case sqlparser.ThrottleAllMigrationType:
		return qre.tsv.onlineDDLExecutor.ThrottleAllMigrations(qre.ctx, alterMigration.Expire, alterMigration.Ratio)
	case sqlparser.UnthrottleMigrationType:
		return qre.tsv.onlineDDLExecutor.UnthrottleMigration(qre.ctx, alterMigration.UUID)
	case sqlparser.UnthrottleAllMigrationType:
		return qre.tsv.onlineDDLExecutor.UnthrottleAllMigrations(qre.ctx)
	case sqlparser.ForceCutOverMigrationType:
		return qre.tsv.onlineDDLExecutor.ForceCutOverMigration(qre.ctx, alterMigration.UUID)
	case sqlparser.ForceCutOverAllMigrationType:
		return qre.tsv.onlineDDLExecutor.ForceCutOverPendingMigrations(qre.ctx)
	case sqlparser.SetCutOverThresholdMigrationType:
		return qre.tsv.onlineDDLExecutor.SetMigrationCutOverThreshold(qre.ctx, alterMigration.UUID, alterMigration.Threshold)
	}
	return nil, vterrors.New(vtrpcpb.Code_UNIMPLEMENTED, "ALTER VITESS_MIGRATION not implemented")
}

func (qre *QueryExecutor) execRevertMigration() (*sqltypes.Result, error) {
	if _, ok := qre.plan.FullStmt.(*sqlparser.RevertMigration); !ok {
		return nil, vterrors.New(vtrpcpb.Code_INTERNAL, "Expecting REVERT VITESS_MIGRATION plan")
	}
	return qre.tsv.onlineDDLExecutor.SubmitMigration(qre.ctx, qre.plan.FullStmt)
}

func (qre *QueryExecutor) execShowMigrations(conn *StatefulConnection) (*sqltypes.Result, error) {
	if showStmt, ok := qre.plan.FullStmt.(*sqlparser.Show); ok {
		return qre.tsv.onlineDDLExecutor.ShowMigrations(qre.ctx, showStmt)
	}
	return nil, vterrors.New(vtrpcpb.Code_INTERNAL, "Expecting SHOW VITESS_MIGRATIONS plan")
}

func (qre *QueryExecutor) execShowMigrationLogs() (*sqltypes.Result, error) {
	if showMigrationLogsStmt, ok := qre.plan.FullStmt.(*sqlparser.ShowMigrationLogs); ok {
		return qre.tsv.onlineDDLExecutor.ShowMigrationLogs(qre.ctx, showMigrationLogsStmt)
	}
	return nil, vterrors.New(vtrpcpb.Code_INTERNAL, "Expecting SHOW VITESS_MIGRATION plan")
}

func (qre *QueryExecutor) execShowThrottledApps() (*sqltypes.Result, error) {
	if err := qre.tsv.lagThrottler.CheckIsOpen(); err != nil {
		return nil, err
	}
	if _, ok := qre.plan.FullStmt.(*sqlparser.ShowThrottledApps); !ok {
		return nil, vterrors.New(vtrpcpb.Code_INTERNAL, "Expecting SHOW VITESS_THROTTLED_APPS plan")
	}
	result := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name: "app",
				Type: sqltypes.VarChar,
			},
			{
				Name: "expire_at",
				Type: sqltypes.Timestamp,
			},
			{
				Name: "ratio",
				Type: sqltypes.Decimal,
			},
		},
		Rows: [][]sqltypes.Value{},
	}
	for _, t := range qre.tsv.lagThrottler.ThrottledApps() {
		result.Rows = append(result.Rows,
			[]sqltypes.Value{
				sqltypes.NewVarChar(t.AppName),
				sqltypes.NewTimestamp(t.ExpireAt.Format(sqltypes.TimestampFormat)),
				sqltypes.NewDecimal(fmt.Sprintf("%v", t.Ratio)),
			})
	}
	return result, nil
}

func (qre *QueryExecutor) execShowThrottlerStatus() (*sqltypes.Result, error) {
	if _, ok := qre.plan.FullStmt.(*sqlparser.ShowThrottlerStatus); !ok {
		return nil, vterrors.New(vtrpcpb.Code_INTERNAL, "Expecting SHOW VITESS_THROTTLER STATUS plan")
	}
	var enabled int32
	if qre.tsv.lagThrottler.IsEnabled() {
		enabled = 1
	}
	result := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name: "shard",
				Type: sqltypes.VarChar,
			},
			{
				Name: "enabled",
				Type: sqltypes.Int32,
			},
			{
				Name: "threshold",
				Type: sqltypes.Float64,
			},
			{
				Name: "query",
				Type: sqltypes.VarChar,
			},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.NewVarChar(qre.tsv.sm.target.Shard),
				sqltypes.NewInt32(enabled),
				sqltypes.NewFloat64(qre.tsv.ThrottleMetricThreshold()),
				sqltypes.NewVarChar(qre.tsv.lagThrottler.GetMetricsQuery()),
			},
		},
	}
	return result, nil
}

func (qre *QueryExecutor) drainResultSetOnConn(conn *connpool.Conn) error {
	more := true
	for more {
		qr, err := conn.FetchNext(qre.ctx, int(qre.getSelectLimit()), true)
		if err != nil {
			return err
		}
		more = qr.IsMoreResultsExists()
	}
	return nil
}

func (qre *QueryExecutor) getSelectLimit() int64 {
	return qre.tsv.qe.maxResultSize.Load()
}

func (qre *QueryExecutor) execDBConn(conn *connpool.Conn, sql string, wantfields bool) (*sqltypes.Result, error) {
	span, ctx := trace.NewSpan(qre.ctx, "QueryExecutor.execDBConn")
	defer span.Finish()
	defer qre.logStats.AddRewrittenSQL(sql, time.Now())

	qd := NewQueryDetail(qre.logStats.Ctx, conn)

	if err := qre.tsv.statelessql.Add(qd); err != nil {
		return nil, err
	}
	defer qre.tsv.statelessql.Remove(qd)

	if err := qre.resetLastInsertIDIfNeeded(ctx, conn); err != nil {
		return nil, err
	}

	exec, err := conn.Exec(ctx, sql, int(qre.tsv.qe.maxResultSize.Load()), wantfields)
	if err != nil {
		return nil, err
	}

	if err := qre.fetchLastInsertID(ctx, conn, exec); err != nil {
		return nil, err
	}

	return exec, nil
}

func (qre *QueryExecutor) execStatefulConn(conn *StatefulConnection, sql string, wantfields bool) (*sqltypes.Result, error) {
	span, ctx := trace.NewSpan(qre.ctx, "QueryExecutor.execStatefulConn")
	defer span.Finish()
	defer qre.logStats.AddRewrittenSQL(sql, time.Now())

	qd := NewQueryDetail(qre.logStats.Ctx, conn)

	if err := qre.tsv.statefulql.Add(qd); err != nil {
		return nil, err
	}
	defer qre.tsv.statefulql.Remove(qd)

	if err := qre.resetLastInsertIDIfNeeded(ctx, conn.UnderlyingDBConn().Conn); err != nil {
		return nil, err
	}

	exec, err := conn.Exec(ctx, sql, qre.getMaxResultSize(), wantfields)
	if err != nil {
		return nil, err
	}

	if err := qre.fetchLastInsertID(ctx, conn.UnderlyingDBConn().Conn, exec); err != nil {
		return nil, err
	}

	return exec, nil
}

func (qre *QueryExecutor) getMaxResultSize() int {
	if qre.plan.PlanID == p.PlanSelectNoLimit {
		return mysql.FETCH_ALL_ROWS
	}
	return int(qre.tsv.qe.maxResultSize.Load())
}

func (qre *QueryExecutor) resetLastInsertIDIfNeeded(ctx context.Context, conn *connpool.Conn) error {
	if qre.options.GetFetchLastInsertId() {
		// if the query contains a last_insert_id(x) function,
		// we need to reset the last insert id to check if it was set by the query or not
		_, err := conn.Exec(ctx, resetLastIDQuery, 1, false)
		if err != nil {
			return err
		}
	}
	return nil
}

func (qre *QueryExecutor) fetchLastInsertID(ctx context.Context, conn *connpool.Conn, exec *sqltypes.Result) error {
	if exec.InsertIDUpdated() || !qre.options.GetFetchLastInsertId() {
		return nil
	}

	result, err := conn.Exec(ctx, "select last_insert_id()", 1, false)
	if err != nil {
		return err
	}

	cell := result.Rows[0][0]
	insertID, err := cell.ToCastUint64()
	if err != nil {
		return err
	}
	if resetLastIDValue != insertID {
		exec.InsertID = insertID
		exec.InsertIDChanged = true
	}
	return nil
}

func (qre *QueryExecutor) execStreamSQL(conn *connpool.PooledConn, isTransaction bool, sql string, callback func(*sqltypes.Result) error) error {
	span, ctx := trace.NewSpan(qre.ctx, "QueryExecutor.execStreamSQL")
	defer span.Finish()
	trace.AnnotateSQL(span, sqlparser.Preview(sql))

	start := time.Now()
	defer qre.logStats.AddRewrittenSQL(sql, start)

	// Add query detail object into QueryExecutor TableServer list w.r.t if it is a transactional or not. Previously we were adding it
	// to olapql list regardless but that resulted in problems, where long-running stream queries which can be stateful (or transactional)
	// weren't getting cleaned up during unserveCommon>terminateAllQueries in state_manager.go.
	// This change will ensure that long-running streaming stateful queries get gracefully shutdown during ServingTypeChange
	// once their grace period is over.
	qd := NewQueryDetail(qre.logStats.Ctx, conn.Conn)

	if err := qre.resetLastInsertIDIfNeeded(ctx, conn.Conn); err != nil {
		return err
	}

	lastInsertIDSet := false
	cb := func(result *sqltypes.Result) error {
		if result != nil && result.InsertIDUpdated() {
			lastInsertIDSet = true
		}
		return callback(result)
	}

	var err error
	if isTransaction {
		err = qre.tsv.statefulql.Add(qd)
		if err != nil {
			return err
		}
		defer qre.tsv.statefulql.Remove(qd)
		err = conn.Conn.StreamOnce(ctx, sql, cb, allocStreamResult, int(qre.tsv.qe.streamBufferSize.Load()), sqltypes.IncludeFieldsOrDefault(qre.options))
	} else {
		err = qre.tsv.olapql.Add(qd)
		if err != nil {
			return err
		}
		defer qre.tsv.olapql.Remove(qd)
		err = conn.Conn.Stream(ctx, sql, cb, allocStreamResult, int(qre.tsv.qe.streamBufferSize.Load()), sqltypes.IncludeFieldsOrDefault(qre.options))
	}

	if err != nil || lastInsertIDSet || !qre.options.GetFetchLastInsertId() {
		return err
	}
	res := &sqltypes.Result{}
	if err = qre.fetchLastInsertID(ctx, conn.Conn, res); err != nil {
		return err
	}
	if res.InsertIDUpdated() {
		return callback(res)
	}
	return nil
}

func (qre *QueryExecutor) recordUserQuery(queryType string, duration int64) {
	var username string
	if qre.tsv.config.SkipUserMetrics {
		username = userLabelDisabled
	} else {
		username = callerid.GetPrincipal(callerid.EffectiveCallerIDFromContext(qre.ctx))
		if username == "" {
			username = callerid.GetUsername(callerid.ImmediateCallerIDFromContext(qre.ctx))
		}
	}
	tableName := qre.plan.TableName().String()
	qre.tsv.Stats().UserTableQueryCount.Add([]string{tableName, username, queryType}, 1)
	qre.tsv.Stats().UserTableQueryTimesNs.Add([]string{tableName, username, queryType}, duration)
}

func (qre *QueryExecutor) GetSchemaDefinitions(tableType querypb.SchemaTableType, tableNames []string, callback func(schemaRes *querypb.GetSchemaResponse) error) error {
	switch tableType {
	case querypb.SchemaTableType_VIEWS:
		// Only fetch view definitions if views are enabled in the configuration.
		// When views are disabled, return nil (empty result).
		if qre.tsv.config.EnableViews {
			return qre.getViewDefinitions(tableNames, callback)
		}
		return nil
	case querypb.SchemaTableType_TABLES:
		return qre.getTableDefinitions(tableNames, callback)
	case querypb.SchemaTableType_ALL:
		// When requesting all schema definitions, only include views if they are enabled.
		// If views are disabled, fall back to returning only table definitions.
		if qre.tsv.config.EnableViews {
			return qre.getAllDefinitions(tableNames, callback)
		}
		return qre.getTableDefinitions(tableNames, callback)
	case querypb.SchemaTableType_UDFS:
		return qre.getUDFs(callback)
	}
	return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid table type %v", tableType)
}

func (qre *QueryExecutor) getViewDefinitions(viewNames []string, callback func(schemaRes *querypb.GetSchemaResponse) error) error {
	query, err := eschema.GetFetchViewQuery(viewNames, qre.tsv.env.Parser())
	if err != nil {
		return err
	}
	return qre.executeGetSchemaQuery(query, callback)
}

func (qre *QueryExecutor) getTableDefinitions(tableNames []string, callback func(schemaRes *querypb.GetSchemaResponse) error) error {
	query, err := eschema.GetFetchTableQuery(tableNames, qre.tsv.env.Parser())
	if err != nil {
		return err
	}
	return qre.executeGetSchemaQuery(query, callback)
}

func (qre *QueryExecutor) getAllDefinitions(tableNames []string, callback func(schemaRes *querypb.GetSchemaResponse) error) error {
	query, err := eschema.GetFetchTableAndViewsQuery(tableNames, qre.tsv.env.Parser())
	if err != nil {
		return err
	}
	return qre.executeGetSchemaQuery(query, callback)
}

func (qre *QueryExecutor) executeGetSchemaQuery(query string, callback func(schemaRes *querypb.GetSchemaResponse) error) error {
	conn, err := qre.getStreamConn()
	if err != nil {
		return err
	}
	defer conn.Recycle()

	return qre.execStreamSQL(conn, false /* isTransaction */, query, func(result *sqltypes.Result) error {
		schemaDef := make(map[string]string)
		for _, row := range result.Rows {
			tableName := row[0].ToString()
			// Schema RPC should ignore the internal table in the response.
			if schema.IsInternalOperationTableName(tableName) {
				continue
			}
			schemaDef[tableName] = row[1].ToString()
		}
		return callback(&querypb.GetSchemaResponse{TableDefinition: schemaDef})
	})
}

func (qre *QueryExecutor) getUDFs(callback func(schemaRes *querypb.GetSchemaResponse) error) error {
	query, err := eschema.GetFetchUDFsQuery(qre.tsv.env.Parser())
	if err != nil {
		return err
	}

	conn, err := qre.getStreamConn()
	if err != nil {
		return err
	}
	defer conn.Recycle()

	return qre.execStreamSQL(conn, false /* isTransaction */, query, func(result *sqltypes.Result) error {
		var udfs []*querypb.UDFInfo
		for _, row := range result.Rows {
			aggr := strings.EqualFold(row[2].ToString(), "aggregate")
			udf := &querypb.UDFInfo{
				Name:        row[0].ToString(),
				Aggregating: aggr,
				ReturnType:  sqlparser.SQLTypeToQueryType(row[1].ToString(), false),
			}
			udfs = append(udfs, udf)
		}
		return callback(&querypb.GetSchemaResponse{
			Udfs: udfs,
		})
	})
}
