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
	"strconv"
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
	"vitess.io/vitess/go/vt/vttablet/queryservice"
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
	// transactionID is the open transaction the query runs in, or 0. Unlike connID, it is 0
	// for a reserved connection without a transaction.
	transactionID int64
}

const (
	streamRowsSize    = 256
	resetLastIDQuery  = "select last_insert_id(18446744073709547416)"
	resetLastIDValue  = 18446744073709547416
	userLabelDisabled = "UserLabelDisabled"

	// sessionWaitTimeoutProbeTimeout caps the best-effort probe of a reserved
	// connection's @@session.wait_timeout, run before a temporary-table DDL
	// until a capture succeeds; see captureSessionWaitTimeout.
	sessionWaitTimeoutProbeTimeout = 5 * time.Second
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

	if err = qre.throttle(); err != nil {
		return nil, err
	}

	if qre.plan.PlanID == p.PlanNextval {
		return qre.execNextval()
	}

	if qre.connID != 0 {
		var conn *StatefulConnection
		// Need upfront connection for DMLs and transactions
		// A temp-table activity refresh locks the connection under a purpose
		// that colliding client commands briefly wait out (see
		// TxPool.GetAndLock) instead of failing with an in-use error.
		lockPurpose := "for query"
		if queryservice.IsReservedConnActivityRefresh(qre.ctx) {
			lockPurpose = reservedActivityRefreshPurpose
		}
		conn, err = qre.tsv.te.txPool.GetAndLock(qre.ctx, qre.connID, lockPurpose)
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
	// SelectLockFunc reaches this pooled path only for the release functions
	// (get_lock still requires a reserved connection): vtgate sends them as
	// plain executes when the session holds no locks, and a pooled connection
	// can hold no user-level lock, so they run like an ordinary select.
	case p.PlanSelect, p.PlanSelectImpossible, p.PlanShow, p.PlanSelectLockFunc:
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
		result, err := qre.execSet(conn)
		if err == nil && setsWaitTimeout(qre.plan.FullStmt) {
			// The SET changed the deadline mysqld enforces on this connection:
			// re-capture it for the temp-table idle timeout.
			conn.forgetSessionWaitTimeout()
			qre.captureSessionWaitTimeout(conn)
		}
		return result, err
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

// streamAdminPlan runs the OnlineDDL and throttler admin plans for Stream(),
// aligned with the Execute codepath: outside a transaction each plan runs its
// dedicated executor, while inside a transaction txConnExec serves SHOW
// VITESS_MIGRATIONS on the transaction's connection and rejects the rest as
// unexpected. This alignment should be revisited on both execution paths —
// ideally vtgate stops sending admin statements inside a transaction
// altogether, the way it commits before DDL.
func (qre *QueryExecutor) streamAdminPlan() (*sqltypes.Result, error) {
	if qre.connID != 0 {
		return qre.txConnStreamExec()
	}
	switch qre.plan.PlanID {
	case p.PlanShowMigrations:
		return qre.execShowMigrations(nil)
	case p.PlanShowMigrationLogs:
		return qre.execShowMigrationLogs()
	case p.PlanShowThrottledApps:
		return qre.execShowThrottledApps()
	case p.PlanShowThrottlerStatus:
		return qre.execShowThrottlerStatus()
	case p.PlanAlterMigration:
		return qre.execAlterMigration()
	case p.PlanRevertMigration:
		return qre.execRevertMigration()
	}
	return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] %s unexpected plan type", qre.plan.PlanID.String())
}

// txConnStreamExec runs the plan through txConnExec on the client's
// transaction or reserved connection, mirroring how Execute dispatches
// stateful plans, for streamed plans that run a dedicated executor rather
// than the generic streaming SQL path.
func (qre *QueryExecutor) txConnStreamExec() (*sqltypes.Result, error) {
	conn, err := qre.tsv.te.txPool.GetAndLock(qre.ctx, qre.connID, "for streaming query")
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

// planStreamsUnbounded reports whether a plan is exempt from the query
// timeout on the streaming path. Transactionless streaming carries no query
// timeout so OLAP reads can stream indefinitely; that exemption is only for
// reads, including CALL, which can stream a procedure's result set and ran
// without a timeout before state-changing plans were admitted to this path.
func planStreamsUnbounded(planID p.PlanType) bool {
	switch planID {
	case p.PlanSelect, p.PlanSelectImpossible, p.PlanSelectLockFunc, p.PlanShow,
		p.PlanOtherRead, p.PlanCallProc, p.PlanShowMigrations, p.PlanShowMigrationLogs,
		p.PlanShowThrottledApps, p.PlanShowThrottlerStatus:
		return true
	}
	return false
}

// Stream performs a streaming query execution.
func (qre *QueryExecutor) Stream(callback StreamCallback) (err error) {
	qre.logStats.PlanType = qre.plan.PlanID.String()

	// State-changing plans get the query timeout Execute would apply, since
	// the streaming path's unbounded execution is only for OLAP reads. Inside
	// a transaction this stacks with the transaction timeout applied by
	// streamExecute, like Execute's own min(query, transaction) bound.
	if !planStreamsUnbounded(qre.plan.PlanID) {
		var cancel context.CancelFunc
		qre.ctx, cancel = withTimeout(qre.ctx, qre.tsv.loadQueryTimeoutWithOptions(qre.options), qre.options)
		defer cancel()
	}

	defer func(start time.Time) {
		qre.tsv.stats.QueryTimings.Record(qre.plan.PlanID.String(), start)
		qre.tsv.stats.QueryTimingsByTabletType.Record(qre.targetTabletType.String(), start)
		qre.recordUserQuery("Stream", int64(time.Since(start)))
	}(time.Now())

	// DML on the streaming path runs checkPermissions and the request throttler
	// inside streamDML, so its stats defer is registered before those checks and
	// records per-table error stats for their rejections too, matching Execute.
	switch qre.plan.PlanID {
	case p.PlanInsert, p.PlanUpdate, p.PlanDelete, p.PlanUpdateLimit, p.PlanDeleteLimit, p.PlanLoad:
		return qre.streamDML(callback)
	}

	// Record the per-table and per-plan stats that the DML path records in
	// streamDML, so reads on the streaming path match Execute. Registered after
	// the DML dispatch above so DML statements are not double-counted.
	// rowsAffected is only known for dedicated-executor plans, which produce a
	// single result; the generic streaming path leaves it 0 because a stream
	// only carries rows, not the final OK packet's rows-affected count.
	var totalRows int64
	var rowsAffected uint64
	defer func(start time.Time) {
		duration := time.Since(start)
		mysqlTime := qre.logStats.MysqlResponseTime
		tableName := qre.plan.TableName().String()
		if tableName == "" {
			tableName = "Join"
		}
		errCode := vterrors.Code(err).String()
		var errCount int64
		if err != nil {
			errCount = 1
		}
		qre.tsv.qe.AddStats(qre.plan, tableName, qre.options.GetWorkloadName(), qre.targetTabletType, 1, duration, mysqlTime, int64(rowsAffected), totalRows, errCount, errCode)
		qre.plan.AddStats(1, duration, mysqlTime, rowsAffected, uint64(totalRows), uint64(errCount))
		// Like Execute, only successful queries contribute a result-size
		// sample; failed ones would skew the histogram toward empty results.
		if err == nil {
			qre.tsv.Stats().ResultHistogram.Add(totalRows)
		}
	}(time.Now())

	// Wrap the callback to track total rows for the stats recorded above.
	countingCallback := func(result *sqltypes.Result) error {
		totalRows += int64(len(result.Rows))
		return callback(result)
	}

	if err := qre.checkPermissions(); err != nil {
		return err
	}

	if err := qre.throttle(); err != nil {
		return err
	}

	// Plans that don't use generic SQL execution run a dedicated executor and
	// stream its single result, matching Execute(). Most carry a nil FullQuery,
	// so they must not fall through to the generic SQL path below, which would
	// send the Vitess-internal statement to MySQL; DDL falls through with real
	// SQL but would skip execDDL's table-count limit, online-DDL detection,
	// in-transaction guard, and schema reload.
	var result *sqltypes.Result
	handled := true
	switch qre.plan.PlanID {
	case p.PlanNextval:
		result, err = qre.execNextval()
	case p.PlanDDL:
		if qre.connID != 0 {
			result, err = qre.txConnStreamExec()
		} else {
			result, err = qre.execDDL(nil)
		}
	case p.PlanSavepoint, p.PlanSRollback, p.PlanRelease:
		if qre.connID != 0 {
			result, err = qre.txConnStreamExec()
		} else {
			result, err = qre.execOther(qre.savepointQuery())
		}
	case p.PlanSet:
		switch {
		case qre.connID != 0:
			result, err = qre.txConnStreamExec()
		case qre.setting == nil:
			err = vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "[BUG] %s not allowed without setting connection", qre.query)
		default:
			// The execution is not required as this setting will be applied when any other query type is executed.
			result = &sqltypes.Result{}
		}
	case p.PlanUnlockTables:
		if qre.connID != 0 {
			result, err = qre.txConnStreamExec()
		} else {
			err = vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "unlock tables should be executed with an existing connection")
		}
	case p.PlanShowMigrations, p.PlanShowMigrationLogs, p.PlanShowThrottledApps,
		p.PlanShowThrottlerStatus, p.PlanAlterMigration, p.PlanRevertMigration:
		result, err = qre.streamAdminPlan()
	default:
		handled = false
	}
	if handled {
		if err != nil {
			return err
		}
		// Execute() tolerates a dedicated executor returning a nil result on
		// success, and the RPC layer serializes that as an empty result; the
		// streaming path must deliver the same shape rather than dereference it.
		if result == nil {
			result = &sqltypes.Result{}
		}
		// The single result is fully in hand, so record the rows-affected
		// stats and query-log fields that Execute records for these plans.
		rowsAffected = result.RowsAffected
		qre.logStats.RowsAffected = int(result.RowsAffected)
		qre.logStats.Rows = result.Rows
		// Honor the caller's field-metadata setting the way Execute does in
		// tabletserver.execute; the generic streaming path applies it through
		// execStreamSQL's IncludeFields argument.
		result = result.StripMetadata(sqltypes.IncludeFieldsOrDefault(qre.options))
		return qre.streamSingleResult(result, countingCallback)
	}

	// Only the plan types enumerated here run as generic streaming SQL below.
	// Anything else must have been dispatched above, so reject it the way
	// Execute rejects unknown plan types, rather than sending its raw SQL to
	// MySQL with none of the semantics its executor provides.
	switch qre.plan.PlanID {
	case p.PlanSelect, p.PlanSelectImpossible, p.PlanShow, p.PlanSelectLockFunc:
		// Same case list as txConnExec. Only PlanSelect and PlanSelectLockFunc
		// can actually carry the BvReplaceSchemaName marker — SHOW statements
		// can't contain bind variables and an impossible-WHERE query can't
		// reference :__vtschemaname — so the other two are here only for
		// consistency and should eventually be dropped from both execution
		// paths.
		if qre.bindVars[sqltypes.BvReplaceSchemaName] != nil {
			qre.bindVars[sqltypes.BvSchemaName] = sqltypes.StringBindVariable(qre.tsv.config.DB.DBName)
		}
	case p.PlanOtherRead, p.PlanOtherAdmin, p.PlanFlush, p.PlanCallProc:
		// Plain SQL statements with no bind-variable rewriting.
	default:
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] %s unexpected plan type", qre.plan.PlanID.String())
	}

	// Produce the SQL to send to MySQL. Templated plans (SELECT, SHOW, ...)
	// carry a ParsedQuery that generateFinalSQL resolves with the bind
	// variables. Plans without one (OPTIMIZE, SHOW GRANTS, ... — statements
	// that can't carry bind variables and that Execute also sends verbatim via
	// execOther) fall back to the client's original text. The comment-less
	// form is the stream consolidator's dedup key, so identical queries
	// consolidate regardless of their margin comments.
	var sql string
	var sqlWithoutComments string
	if qre.plan.FullQuery != nil {
		var err error
		sql, sqlWithoutComments, err = qre.generateFinalSQL(qre.plan.FullQuery, qre.bindVars)
		if err != nil {
			return err
		}
	} else {
		var err error
		sql, err = qre.clientText()
		if err != nil {
			return err
		}
		sqlWithoutComments, _ = qre.tsv.env.Parser().SplitMarginComments(sql)
	}

	var replaceKeyspace string
	if sqltypes.IncludeFieldsOrDefault(qre.options) == querypb.ExecuteOptions_ALL && qre.tsv.sm.target.Keyspace != qre.tsv.config.DB.DBName {
		replaceKeyspace = qre.tsv.sm.target.Keyspace
	}

	if consolidator := qre.tsv.qe.streamConsolidator; consolidator != nil {
		if qre.connID == 0 && qre.plan.PlanID == p.PlanSelect && qre.shouldConsolidate() {
			return consolidator.Consolidate(qre.tsv.stats.WaitTimings, qre.logStats, qre.consolidationKey(sqlWithoutComments), countingCallback,
				func(callback StreamCallback) error {
					dbConn, err := qre.getStreamConn()
					if err != nil {
						return err
					}
					defer dbConn.Recycle()
					// isStateful is false by construction: this branch requires
					// connID == 0, so the stream conn is never a reserved connection.
					return qre.execStreamSQL(dbConn, false /* isStateful */, false /* insideTxn */, sql, func(result *sqltypes.Result) error {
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

		totalRows += int64(len(result.Rows))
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
		txConn, err := qre.tsv.te.txPool.GetAndLock(qre.ctx, qre.connID, "for streaming query")
		if err != nil {
			return err
		}
		defer txConn.Unlock()
		if qre.setting != nil {
			applied, err := txConn.ApplySetting(qre.ctx, qre.setting)
			if err != nil {
				return vterrors.Wrap(err, "failed to execute system setting on the connection")
			}
			// If we have applied the settings on the connection, then we should record the query detail.
			// This is required for redoing the transaction in case of a failure.
			if applied {
				txConn.TxProperties().RecordQueryDetail(qre.setting.ApplyQuery(), nil)
			}
		}

		conn := txConn.UnderlyingDBConn()
		if qre.plan.PlanID == p.PlanCallProc {
			// see execProc: the procedure body may leave session state behind
			txConn.MarkSessionDiverged()
		}
		err = qre.execStreamSQL(conn, true /* isStateful */, txConn.IsInTransaction(), sql, streamCallback)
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
	err = qre.execStreamSQL(dbConn, false /* isStateful */, false /* insideTxn */, sql, streamCallback)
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

// streamSingleResult delivers a fully-materialized result from a dedicated
// executor over the streaming callback, splitting it into the fields-then-rows
// packet sequence the StreamExecute contract expects. vtgate's scatter merge
// only suppresses field-only packets, so a combined fields+rows packet from one
// shard would re-emit fields midstream; sending fields first keeps result-set
// plans (SHOW VITESS_MIGRATIONS, throttler SHOWs, NEXT VALUE, ...) conforming.
// Results with no fields (OK-packet plans like SET and DDL) carry no result set
// to split and pass through unchanged.
func (qre *QueryExecutor) streamSingleResult(result *sqltypes.Result, callback StreamCallback) error {
	if len(result.Fields) == 0 {
		return callback(result)
	}
	if err := callback(&sqltypes.Result{Fields: result.Fields}); err != nil {
		return err
	}
	if len(result.Rows) == 0 {
		return nil
	}
	return callback(&sqltypes.Result{Rows: result.Rows, RowsAffected: result.RowsAffected})
}

// streamDML executes a DML statement on the streaming path. A DML produces a
// single rows-affected result with no rows to stream, so it runs through the
// same transactional machinery as Execute (an implicit autocommit transaction
// when none exists, or the active transaction when one does) and the result is
// delivered through the streaming callback.
func (qre *QueryExecutor) streamDML(callback StreamCallback) (err error) {
	var reply *sqltypes.Result

	// The query timeout is already applied by Stream, which dispatches every
	// DML plan here.

	// Record the per-table and per-plan query stats, just like Execute's deferred
	// block. Stream's own defer already records QueryTimings, QueryTimingsByTabletType
	// and the user-query stats, so here we only add the stats the streaming path would
	// otherwise miss for DML: the QueryEngine/plan counters (including error counts on
	// the failure path), the query-log fields and the result histogram.
	defer func(start time.Time) {
		duration := time.Since(start)
		mysqlTime := qre.logStats.MysqlResponseTime
		// Plans without a single table (e.g. multi-table statements) have an
		// empty TableName; bucket their stats under "Join", like Execute.
		tableName := qre.plan.TableName().String()
		if tableName == "" {
			tableName = "Join"
		}
		errCode := vterrors.Code(err).String()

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
		return err
	}

	if err = qre.throttle(); err != nil {
		return err
	}

	switch {
	case qre.connID != 0:
		// Run the DML on the existing transaction or reserved connection, just
		// like Execute's connID != 0 branch (e.g. a DML following Begin via
		// BeginStreamExecute).
		reply, err = qre.txConnStreamExec()
	case qre.plan.PlanID == p.PlanUpdateLimit || qre.plan.PlanID == p.PlanDeleteLimit:
		reply, err = qre.execAsTransaction(qre.txConnExec)
	default:
		reply, err = qre.execAutocommit(qre.txConnExec)
	}
	if err != nil {
		return err
	}
	err = callback(reply)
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

// throttle returns the query throttler's error if it rejects the query. The query
// throttler itself skips statements inside a transaction. throttle also skips statements
// whose rejection costs more than running them:
//   - A sequence fetch. VTGate sends it outside the user's transaction, so rejecting it
//     fails a statement inside that transaction, and VTGate rolls back the whole
//     transaction when the fetch was an explicit SELECT NEXT.
//   - A statement that takes or releases an advisory lock, so that clients can still
//     release their locks while a rule rejects queries.
//   - A SELECT that names no table. VTGate sends them to check a SET and to keep a lock
//     session or a temporary table's connection alive, and /debug/health runs one. The skip
//     keys on the tables the statement names, so it also covers a SELECT that names none but
//     still loads the server, such as one that calls a stored function that reads tables.
func (qre *QueryExecutor) throttle() error {
	switch {
	case qre.plan.PlanID == p.PlanNextval,
		qre.plan.PlanID == p.PlanSelectLockFunc || qre.plan.KillsConnOnTimeout,
		qre.plan.StatementType() == sqlparser.StmtSelect && len(qre.plan.Permissions) == 0:
		return nil
	}
	return qre.tsv.queryThrottler.Throttle(qre.ctx, qre.targetTabletType, qre.plan.FullQuery, qre.plan.StatementType(), qre.transactionID, qre.options)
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
	// CREATE TABLE, ALTER TABLE or CREATE INDEX, a CREATE or ALTER TABLE
	// that sets a CONNECTION string, and any statement that calls a stored
	// function). Some or all of it is opaque to the planner, and it can
	// still read or modify tables the permissions above do not name, so the
	// per-table loop alone would let any authenticated caller run it under
	// strict table ACL. It runs after the loop so that a caller is denied on
	// a table the planner did derive by name, and a dry run records it. The
	// planner flags such statements in the one switch that must account for
	// every statement type (BuildPermissions), and the query engine flags
	// the calls to stored functions (checkFunctions), so this needs no list
	// of its own. Two kinds of caller can still run them: one in the exempt
	// ACL applied above, and one holding every role in a table group that
	// covers every table ("%"), except for CALL and LOAD DATA, which stay
	// exempt-only (see checkUndeterminedTableAccess).
	if qre.plan.TablesUndetermined {
		return qre.checkUndeterminedTableAccess(callerID)
	}

	return nil
}

func (qre *QueryExecutor) checkAccess(authorized *tableacl.ACLResult, tableName string, callerID *querypb.VTGateCallerID) error {
	var aclState acl.ACLState
	defer func() {
		statsKey := qre.generateACLStatsKey(tableName, authorized, callerID)
		qre.recordACLStats(statsKey, aclState)
	}()
	if !authorized.IsMember(callerID) {
		if qre.tsv.qe.enableTableACLDryRun {
			aclState = acl.ACLPseudoDenied
			return nil
		}

		if qre.tsv.qe.strictTableACL {
			aclState = acl.ACLDenied
			errStr := fmt.Sprintf("%s command denied to user '%s'%s for table '%s' (ACL check error)", qre.plan.PlanID.String(), callerID.Username, aclGroupsSuffix(callerID), tableName)
			qre.tsv.qe.accessCheckerLogger.Info("command denied (ACL check error)",
				slog.String("plan_type", qre.plan.PlanID.String()),
				slog.String("user", callerID.Username),
				slog.Any("groups", aclGroups(callerID)),
				slog.String("table", tableName),
			)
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
		if function := qre.plan.StoredFunction; function != "" {
			// The counter has only the plan type and the user, which don't tell the
			// operator what to look for.
			qre.tsv.qe.functionDryRunLogger.Warn("table ACL dry run: allowing a statement that calls a "+
				"function not built into MySQL, which strict table ACL denies",
				slog.String("plan_type", qre.plan.PlanID.String()),
				slog.String("user", callerID.Username),
				slog.Any("groups", aclGroups(callerID)),
				slog.String("function", function),
			)
		}
		return nil
	}
	if !qre.tsv.qe.strictTableACL {
		return nil
	}
	aclState = acl.ACLDenied
	if err := qre.plan.functionCheckErr; err != nil {
		return err
	}
	var reason string
	if function := qre.plan.StoredFunction; function != "" {
		reason = fmt.Sprintf(": it calls function '%s', which is not built into MySQL", function)
	}
	errStr := fmt.Sprintf("%s command denied to user '%s'%s for a table set that cannot be determined%s (ACL check error)", qre.plan.PlanID.String(), callerID.Username, aclGroupsSuffix(callerID), reason)
	qre.tsv.qe.accessCheckerLogger.Info("command denied for a table set that cannot be determined (ACL check error)",
		slog.String("plan_type", qre.plan.PlanID.String()),
		slog.String("user", callerID.Username),
		slog.Any("groups", aclGroups(callerID)),
		slog.String("function", qre.plan.StoredFunction),
	)
	return vterrors.Errorf(vtrpcpb.Code_PERMISSION_DENIED, "%s", errStr)
}

// aclGroups returns the caller's groups for an ACL denial log record. A
// caller with no groups logs an empty list, not null.
func aclGroups(callerID *querypb.VTGateCallerID) []string {
	if callerID.Groups == nil {
		return []string{}
	}
	return callerID.Groups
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
	// Reject CREATE TABLE/VIEW before reaching MySQL if it would push the
	// schema engine past its configured table-count limit.
	if err := qre.checkCreateTableLimit(); err != nil {
		return nil, err
	}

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

	isTemporaryTable := false
	if ddlStmt, ok := qre.plan.FullStmt.(sqlparser.DDLStatement); ok {
		isTemporaryTable = ddlStmt.IsTemporary()
	}
	// Only a CREATE gives the connection temp-table state to protect; a DROP
	// is temporary DDL too but must not mark or probe (vtgate marks the
	// session on CREATE only).
	_, isCreate := qre.plan.FullStmt.(*sqlparser.CreateTable)
	createsTemporaryTable := isTemporaryTable && isCreate

	// A DDL statement should commit the current transaction in the VTGate.
	// The change was made in PR: https://github.com/vitessio/vitess/pull/14110 in v18.
	// DDL statement received by vttablet will be outside of a transaction.
	// Temporary-table DDL is the exception: MySQL gives it no implicit
	// commit, and vtgate deliberately preserves the open transaction for it,
	// so it runs on the transaction's connection like any other statement.
	if conn.txProps != nil && !isTemporaryTable {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "DDL statement executed inside a transaction")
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
				log.Error("failed to reload schema", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			}
		}()
	}
	if createsTemporaryTable {
		// Capture before the DDL: keeping the connection through a probe
		// failure is only best-effort, so the probe must precede the
		// user-visible state change — a connection it costs then surfaces as
		// this statement's error instead of silently undoing a DDL already
		// reported successful.
		qre.captureSessionWaitTimeout(conn)
	}
	result, err = qre.execStatefulConn(conn, sql, true)
	if err != nil {
		return nil, err
	}
	if createsTemporaryTable {
		// The session holds temporary-table state on this connection, so the
		// temp-table idle timeout may govern its reclamation.
		conn.markHoldsTempTables()
	}
	return result, nil
}

// setsWaitTimeout reports whether a SET statement assigns wait_timeout.
func setsWaitTimeout(stmt sqlparser.Statement) bool {
	set, ok := stmt.(*sqlparser.Set)
	if !ok {
		return false
	}
	for _, expr := range set.Exprs {
		if expr.Var.Name.EqualString("wait_timeout") {
			return true
		}
	}
	return false
}

// captureSessionWaitTimeout records the connection's own
// @@session.wait_timeout for the temp-table idle timeout's auto mode: it is
// the deadline mysqld actually enforces on this connection, fixed when the
// connection's thread started, unlike the pool's global mirror which follows
// runtime SET GLOBAL changes. Best-effort: on a benign failure (probe error,
// unusable value) the connection falls back to the global mirror until a
// later temporary-table DDL's probe captures a value. The probe stops once a
// capture succeeds, and runs BEFORE the temporary-table DDL that needs it:
// preserving the connection through a probe timeout is itself only
// best-effort (a KILL QUERY that fails or does not unblock the statement
// escalates to killing the whole connection, and inside a transaction the
// connection is always killed), so the probe precedes the user-visible state
// change and any connection loss it causes surfaces as the DDL's own error
// rather than silently undoing a statement already reported successful.
// Because no user-visible state exists before the DDL, the probe runs under
// the request's own context — a canceled or expired request sends nothing and
// gives the reservation straight back — capped at the probe timeout so a
// stuck mysqld cannot pin the connection to a long request deadline.
func (qre *QueryExecutor) captureSessionWaitTimeout(conn *StatefulConnection) {
	if qre.tsv.config.TempTableIdleTimeout >= 0 {
		return
	}
	if conn.sessionWaitTimeout != 0 {
		return
	}
	if qre.ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(qre.ctx, sessionWaitTimeoutProbeTimeout)
	defer cancel()
	qr, err := conn.Exec(ctx, "select @@session.wait_timeout", 1, false, true /* keepConnOnTimeout */)
	if err != nil || len(qr.Rows) != 1 || len(qr.Rows[0]) != 1 {
		return
	}
	seconds, err := qr.Rows[0][0].ToCastInt64()
	if err != nil || seconds <= 0 {
		return
	}
	conn.captureSessionWaitTimeout(time.Duration(seconds) * time.Second)
}

// checkCreateTableLimit rejects a CREATE TABLE/VIEW that would exceed the
// schema engine's configured table-count limit. Other DDL is a no-op for the
// count, so short-circuit it before acquiring the schema-engine lock.
func (qre *QueryExecutor) checkCreateTableLimit() error {
	switch qre.plan.FullStmt.(type) {
	case *sqlparser.CreateTable, *sqlparser.CreateView:
	default:
		return nil
	}
	return eschema.CheckCreateTableLimit(qre.tsv.se, []sqlparser.Statement{qre.plan.FullStmt}, 0)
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
					log.Warn("Sequence next ID value is below the currently cached max, updating it to max", slog.Int64("next_value", nextID), slog.Int64("last_value", lastVal))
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

// consolidationSettingsPrefix starts the consolidation key of a query that runs with
// connection settings.
const consolidationSettingsPrefix = "/* settings "

// consolidationKey returns the key under which identical queries are consolidated.
// The connection settings are part of the key because they are applied only to the
// pool connection that runs the query: a query that joined a leader with different
// settings would get a result computed under the leader's settings. The apply query, not
// the *Setting pointer, is used so that equal settings match even when they are separate
// instances.
//
// The settings come first, in a comment that also holds the length of the apply query,
// so that the debug page shows a readable key and can split it whatever the settings and
// the query contain. A query without settings keeps its text as its key, which is
// generated from its plan and so never starts with a comment.
func (qre *QueryExecutor) consolidationKey(sqlWithoutComments string) string {
	if qre.setting == nil {
		return sqlWithoutComments
	}
	applyQuery := qre.setting.ApplyQuery()
	return consolidationSettingsPrefix + strconv.Itoa(len(applyQuery)) + ": " + applyQuery + " */ " + sqlWithoutComments
}

// splitConsolidationKey returns the query of key, a consolidation key, and whether key
// has connection settings.
func splitConsolidationKey(key string) (string, bool) {
	rest, ok := strings.CutPrefix(key, consolidationSettingsPrefix)
	if !ok {
		return key, false
	}
	length, rest, ok := strings.Cut(rest, ": ")
	n, err := strconv.Atoi(length)
	if !ok || err != nil || n < 0 || n > len(rest) {
		return key, false
	}
	query, ok := strings.CutPrefix(rest[n:], " */ ")
	if !ok {
		return key, false
	}
	return query, true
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
		q, original := qre.tsv.qe.consolidator.Create(qre.consolidationKey(sqlWithoutComments))
		waiterCapExceeded := false
		if original {
			defer q.Broadcast()
			conn, err := qre.getConn()

			if err != nil {
				q.SetErr(err)
			} else {
				defer conn.Recycle()
				res, err := qre.execDBConn(conn.Conn, sql, true)
				if qre.tsv.config.ConsolidatorCacheProto3Rows && q.HasWaiters() {
					res.CacheProto3Rows()
				}
				q.SetResult(res)
				q.SetErr(err)
			}
		} else {
			waiterCap := qre.tsv.config.ConsolidatorQueryWaiterCap
			if waiterCap == 0 || qre.tsv.qe.consolidator.TotalWaiterCount() <= waiterCap {
				qre.logStats.QuerySources |= tabletenv.QuerySourceConsolidator
				startTime := time.Now()
				q.Wait()
				qre.tsv.stats.WaitTimings.Record("Consolidations", startTime)
			} else if qre.tsv.config.ConsolidatorRejectOnCap {
				q.AddWaiterCounter(-1)
				return nil, vterrors.Errorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, "consolidator waiter cap exceeded")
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
		log.Warn("row count exceeds warning threshold",
			slog.String("user", callerID.Username),
			slog.Int64("row_count", count),
			slog.Int64("warn_result_size", warnThreshold),
			slog.String("query", queryAsString(qre.plan.FullQuery.Query, qre.bindVars, qre.tsv.Config().SanitizeLogMessages, true, qre.tsv.env.Parser())),
		)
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
			slog.Any("error", err), slog.Int64("connection_id", conn.ID()))
		log.Warn("the failed SET that could not be undone",
			slog.Any("error", cause), slog.Int64("connection_id", conn.ID()))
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
		// A stored procedure can start a transaction that Vitess does not
		// track. A reserved-connection timeout now kills only the query (KILL
		// QUERY) and leaves the connection open, so a procedure that had begun
		// a transaction before failing would leave mysqld in a transaction
		// while Vitess believes the connection is idle — and the keepalive
		// would hold it (and its locks) open indefinitely. Close the connection
		// on a CALL error so no untracked transaction survives — but only
		// outside a Vitess-tracked transaction: inside one, a query timeout
		// still kills the whole connection (ExecOnce insideTxn), so the hazard
		// does not exist, and closing here on a benign statement error (a
		// SIGNAL from the procedure, a typo'd name) would destroy the client's
		// open transaction, which MySQL itself leaves usable.
		if !conn.IsInTransaction() {
			conn.Close()
		}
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
		return qre.tsv.onlineDDLExecutor.CleanupAllMigrations(qre.ctx, alterMigration.Context)
	case sqlparser.LaunchMigrationType:
		return qre.tsv.onlineDDLExecutor.LaunchMigration(qre.ctx, alterMigration.UUID, alterMigration.Shards)
	case sqlparser.LaunchAllMigrationType:
		return qre.tsv.onlineDDLExecutor.LaunchMigrations(qre.ctx, alterMigration.Context)
	case sqlparser.CompleteMigrationType:
		return qre.tsv.onlineDDLExecutor.CompleteMigration(qre.ctx, alterMigration.UUID, alterMigration.Shards)
	case sqlparser.CompleteAllMigrationType:
		return qre.tsv.onlineDDLExecutor.CompletePendingMigrations(qre.ctx, alterMigration.Context)
	case sqlparser.PostponeCompleteMigrationType:
		return qre.tsv.onlineDDLExecutor.PostponeCompleteMigration(qre.ctx, alterMigration.UUID)
	case sqlparser.PostponeCompleteAllMigrationType:
		return qre.tsv.onlineDDLExecutor.PostponeCompletePendingMigrations(qre.ctx, alterMigration.Context)
	case sqlparser.CancelMigrationType:
		return qre.tsv.onlineDDLExecutor.CancelMigration(qre.ctx, alterMigration.UUID, "CANCEL issued by user", true)
	case sqlparser.CancelAllMigrationType:
		return qre.tsv.onlineDDLExecutor.CancelPendingMigrations(qre.ctx, alterMigration.Context, true)
	case sqlparser.ThrottleMigrationType:
		return qre.tsv.onlineDDLExecutor.ThrottleMigration(qre.ctx, alterMigration.UUID, alterMigration.Expire, alterMigration.Ratio)
	case sqlparser.ThrottleAllMigrationType:
		return qre.tsv.onlineDDLExecutor.ThrottleAllMigrations(qre.ctx, alterMigration.Expire, alterMigration.Ratio, alterMigration.Context)
	case sqlparser.UnthrottleMigrationType:
		return qre.tsv.onlineDDLExecutor.UnthrottleMigration(qre.ctx, alterMigration.UUID)
	case sqlparser.UnthrottleAllMigrationType:
		return qre.tsv.onlineDDLExecutor.UnthrottleAllMigrations(qre.ctx, alterMigration.Context)
	case sqlparser.ForceCutOverMigrationType:
		return qre.tsv.onlineDDLExecutor.ForceCutOverMigration(qre.ctx, alterMigration.UUID)
	case sqlparser.ForceCutOverAllMigrationType:
		return qre.tsv.onlineDDLExecutor.ForceCutOverPendingMigrations(qre.ctx, alterMigration.Context)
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

// planKeepsConnOnTimeout reports whether a timed-out statement of this plan
// type may keep its stateful connection (KILL QUERY only) instead of losing it.
// Only reads and DML qualify: a killed read leaves nothing behind, and InnoDB
// rolls a killed DML statement back atomically. Everything else — SET (whose
// session-scope assignments apply left-to-right and are not rolled back by a
// kill), lock functions (a lock can be granted just as the kill lands), CALL,
// DDL, admin statements — can leave session or server state the session never
// recorded, so a timeout kills the whole connection, exactly as it always did,
// and the session self-heals by re-reserving and re-applying its settings.
func planKeepsConnOnTimeout(planID p.PlanType) bool {
	switch planID {
	case p.PlanSelect, p.PlanSelectImpossible, p.PlanSelectNoLimit, p.PlanShow,
		p.PlanInsert, p.PlanUpdate, p.PlanDelete, p.PlanInsertMessage,
		p.PlanUpdateLimit, p.PlanDeleteLimit:
		return true
	}
	return false
}

// keepsConnOnTimeout is the per-query timeout decision: a safe plan may keep
// its connection unless the statement carries state a kill does not roll
// back. A last_insert_id(expr) assignment survives KILL QUERY on the
// connection even when the statement's row changes roll back, and the error
// return skips the post-exec fetch that reports the new value to the vtgate
// session. DML containing a mutating lock function (plan.KillsConnOnTimeout)
// has the same shape: the rows roll back but the lock grant or release can
// race the kill. Keeping such a connection would leave it holding state the
// session never recorded, so it is closed instead.
func (qre *QueryExecutor) keepsConnOnTimeout() bool {
	return planKeepsConnOnTimeout(qre.plan.PlanID) &&
		!qre.plan.KillsConnOnTimeout &&
		!qre.options.GetFetchLastInsertId()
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

	exec, err := conn.Exec(ctx, sql, qre.getMaxResultSize(), wantfields, qre.keepsConnOnTimeout())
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

func (qre *QueryExecutor) execStreamSQL(conn *connpool.PooledConn, isStateful, insideTxn bool, sql string, callback func(*sqltypes.Result) error) error {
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
	if isStateful {
		err = qre.tsv.statefulql.Add(qd)
		if err != nil {
			return err
		}
		defer qre.tsv.statefulql.Remove(qd)
		// Same timeout decision as the buffered path (see execStatefulConn):
		// only a statement whose interruption leaves no session state behind
		// may keep the connection on a mid-statement deadline. A streaming SET
		// or admin statement that times out must lose the whole connection, or
		// its half-applied session state would survive on a connection the
		// temp-table keepalive then pins alive.
		if insideTxn || !qre.keepsConnOnTimeout() {
			err = conn.Conn.StreamOnce(ctx, sql, cb, allocStreamResult, int(qre.tsv.qe.streamBufferSize.Load()), sqltypes.IncludeFieldsOrDefault(qre.options))
		} else {
			err = conn.Conn.StreamOnceKeepConnOnTimeout(ctx, sql, cb, allocStreamResult, int(qre.tsv.qe.streamBufferSize.Load()), sqltypes.IncludeFieldsOrDefault(qre.options))
		}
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

	return qre.execStreamSQL(conn, false /* isStateful */, false /* insideTxn */, query, func(result *sqltypes.Result) error {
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

	return qre.execStreamSQL(conn, false /* isStateful */, false /* insideTxn */, query, func(result *sqltypes.Result) error {
		var udfs []*querypb.UDFInfo
		if len(result.Rows) > 0 {
			udfs = make([]*querypb.UDFInfo, 0, len(result.Rows))
		}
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
