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
	"errors"
	"io"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/concurrency"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
)

// ScatterConn is used for executing queries across
// multiple shard level connections.
type ScatterConn struct {
	timings              *stats.MultiTimings
	tabletCallErrorCount *stats.CountersWithMultiLabels
	txConn               *TxConn
	gateway              *TabletGateway
}

// shardActionFunc defines the contract for a shard action
// outside of a transaction. Every such function executes the
// necessary action on a shard, sends the results to sResults, and
// return an error if any.  multiGo is capable of executing
// multiple shardActionFunc actions in parallel and
// consolidating the results and errors for the caller.
type shardActionFunc func(rs *srvtopo.ResolvedShard, i int) error

// shardActionTransactionFunc defines the contract for a shard action
// that may be in a transaction. Every such function executes the
// necessary action on a shard (with an optional Begin call), aggregates
// the results, and return an error if any.
// multiGoTransaction is capable of executing multiple
// shardActionTransactionFunc actions in parallel and consolidating
// the results and errors for the caller.
type shardActionTransactionFunc func(rs *srvtopo.ResolvedShard, i int, shardActionInfo *shardActionInfo) (*shardActionInfo, error)

type (
	nullResultsObserver struct{}
)

func (nullResultsObserver) Observe(*sqltypes.Result) {}

// NewScatterConn creates a new ScatterConn.
func NewScatterConn(statsName string, txConn *TxConn, gw *TabletGateway) *ScatterConn {
	// this only works with TabletGateway
	tabletCallErrorCountStatsName := ""
	if statsName != "" {
		tabletCallErrorCountStatsName = statsName + "ErrorCount"
	}
	return &ScatterConn{
		timings: stats.NewMultiTimings(
			statsName,
			"Scatter connection timings",
			[]string{"Operation", "Keyspace", "ShardName", "DbType"}),
		tabletCallErrorCount: stats.NewCountersWithMultiLabels(
			tabletCallErrorCountStatsName,
			"Error count from tablet calls in scatter conns",
			[]string{"Operation", "Keyspace", "ShardName", "DbType"}),
		txConn:  txConn,
		gateway: gw,
	}
}

func (stc *ScatterConn) startAction(name string, target *querypb.Target) (time.Time, []string) {
	statsKey := []string{name, target.Keyspace, target.Shard, topoproto.TabletTypeLString(target.TabletType)}
	startTime := time.Now()
	return startTime, statsKey
}

func (stc *ScatterConn) endAction(startTime time.Time, allErrors *concurrency.AllErrorRecorder, statsKey []string, err *error, session *econtext.SafeSession) {
	if *err != nil {
		allErrors.RecordError(*err)
		// Don't increment the error counter for duplicate
		// keys or bad queries, as those errors are caused by
		// client queries and are not VTGate's fault.
		ec := vterrors.Code(*err)
		if ec != vtrpcpb.Code_ALREADY_EXISTS && ec != vtrpcpb.Code_INVALID_ARGUMENT {
			stc.tabletCallErrorCount.Add(statsKey, 1)
		}
		if ec == vtrpcpb.Code_RESOURCE_EXHAUSTED || ec == vtrpcpb.Code_ABORTED {
			session.SetRollback()
		}
	}
	stc.timings.Record(statsKey, startTime)
}

func (stc *ScatterConn) endLockAction(startTime time.Time, allErrors *concurrency.AllErrorRecorder, statsKey []string, err *error) {
	if *err != nil {
		allErrors.RecordError(*err)
		stc.tabletCallErrorCount.Add(statsKey, 1)
	}
	stc.timings.Record(statsKey, startTime)
}

type reset int

const (
	none reset = iota
	shard
	newQS
	// otherShardSession means the shard session was reset, and another one
	// still serves the target, so the action should use that one instead of
	// reserving a new connection.
	otherShardSession
)

// errOtherShardSession is returned by a shard's action when it reset the
// shard session it used, and another one still serves the target. The action
// is then run again with that shard session. A target that names a pool of
// tablet types can match more than one shard session for a shard, and
// reserving a new connection instead would leave two shard sessions with the
// same target.
var errOtherShardSession = vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] shard session was reset, but another one serves the target")

// ExecuteMultiShard is like Execute,
// but each shard gets its own Sql Queries and BindVariables.
//
// It always returns a non-nil query result and an array of
// shard errors which may be nil so that callers can optionally
// process a partially-successful operation.
func (stc *ScatterConn) ExecuteMultiShard(
	ctx context.Context,
	primitive engine.Primitive,
	rss []*srvtopo.ResolvedShard,
	queries []*querypb.BoundQuery,
	session *econtext.SafeSession,
	autocommit bool,
	ignoreMaxMemoryRows bool,
	resultsObserver econtext.ResultsObserver,
	fetchLastInsertID bool,
) (qr *sqltypes.Result, errs []error) {
	if len(rss) != len(queries) {
		return nil, []error{vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] got mismatched number of queries and shards")}
	}

	qr = new(sqltypes.Result)
	allErrors := stc.executeMultiShard(ctx, primitive, rss, queries, session, autocommit, resultsObserver, fetchLastInsertID,
		func(_ int, innerqr *sqltypes.Result) {
			// Don't append more rows if row count is exceeded.
			if ignoreMaxMemoryRows || len(qr.Rows) <= maxMemoryRows {
				qr.AppendResult(innerqr)
			}
		},
	)

	if !ignoreMaxMemoryRows && len(qr.Rows) > maxMemoryRows {
		return nil, []error{vterrors.NewErrorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, vterrors.NetPacketTooLarge, "in-memory row count exceeded allowed limit of %d", maxMemoryRows)}
	}

	return qr, allErrors.GetErrors()
}

// ExecuteMultiShardPerShard is like ExecuteMultiShard but returns each shard's
// result separately, aligned by index to rss, instead of merging them into one
// result. It reuses the same concurrent fan-out, retry, transaction and session
// machinery; the only difference is that per-shard results are preserved so the
// caller can attribute each to its shard (used by VEXPLAIN MYSQLPLAN, which keys
// per-shard EXPLAIN output by shard). A shard whose query errored has a nil entry.
func (stc *ScatterConn) ExecuteMultiShardPerShard(
	ctx context.Context,
	primitive engine.Primitive,
	rss []*srvtopo.ResolvedShard,
	queries []*querypb.BoundQuery,
	session *econtext.SafeSession,
	autocommit bool,
	resultsObserver econtext.ResultsObserver,
	fetchLastInsertID bool,
) (results []*sqltypes.Result, errs []error) {
	if len(rss) != len(queries) {
		return nil, []error{vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] got mismatched number of queries and shards")}
	}

	results = make([]*sqltypes.Result, len(rss))
	allErrors := stc.executeMultiShard(ctx, primitive, rss, queries, session, autocommit, resultsObserver, fetchLastInsertID,
		func(i int, innerqr *sqltypes.Result) {
			results[i] = innerqr
		},
	)

	return results, allErrors.GetErrors()
}

// executeMultiShard runs one query per shard concurrently against rss, handling
// transactions, reserved connections and retries. For each shard whose query
// succeeds it calls collect with the shard's index into rss and the shard's
// result; collect is serialized across shards, so implementations do not need
// their own locking. It is the shared core of ExecuteMultiShard (which merges the
// per-shard results) and ExecuteMultiShardPerShard (which keeps them separate).
func (stc *ScatterConn) executeMultiShard(
	ctx context.Context,
	primitive engine.Primitive,
	rss []*srvtopo.ResolvedShard,
	queries []*querypb.BoundQuery,
	session *econtext.SafeSession,
	autocommit bool,
	resultsObserver econtext.ResultsObserver,
	fetchLastInsertID bool,
	collect func(i int, innerqr *sqltypes.Result),
) *concurrency.AllErrorRecorder {
	// mu serializes the results observer and the collect callback across shards.
	var mu sync.Mutex

	if session.InLockSession() && triggerLockHeartBeat(session) {
		go stc.runLockQuery(ctx, session)
	}

	// Build a per-call copy of the execute options carrying the statement's
	// options and the requested FetchLastInsertId. Mutating the shared session
	// options in place races with concurrent sources marshalling them (e.g. a
	// streamed UNION runs each source through its own StreamExecuteMulti
	// against the same session).
	callOptions := econtext.ExecuteOptions(ctx, session)
	if callOptions != nil {
		callOptions.FetchLastInsertId = fetchLastInsertID
	}

	return stc.multiGoTransaction(
		ctx,
		"Execute",
		rss,
		session,
		autocommit,
		func(rs *srvtopo.ResolvedShard, i int, info *shardActionInfo) (*shardActionInfo, error) {
			var (
				innerqr    *sqltypes.Result
				err        error
				opts       *querypb.ExecuteOptions
				alias      *topodatapb.TabletAlias
				tabletType topodatapb.TabletType
				qs         queryservice.QueryService
				target     *querypb.Target
			)
			transactionID := info.transactionID
			reservedID := info.reservedID

			opts = callOptions

			if opts == nil && fetchLastInsertID {
				opts = &querypb.ExecuteOptions{FetchLastInsertId: fetchLastInsertID}
			}

			if autocommit {
				// As this is auto-commit, the transactionID is supposed to be zero.
				if transactionID != int64(0) {
					return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "in autocommit mode, transactionID should be zero but was: %d", transactionID)
				}
			}

			qs, target, err = getQueryService(ctx, rs, info, session, false)
			if err != nil {
				return nil, err
			}

			retryRequest := func(exec func()) {
				retry := checkAndResetShardSession(info, err, session, target, rs.Target)
				switch retry {
				case otherShardSession:
					err = errOtherShardSession
				case newQS:
					// Current tablet is not available, try querying new tablet using gateway.
					qs = rs.Gateway
					target = rs.Target
					fallthrough
				case shard:
					// if we need to reset a reserved connection, here is our chance to try executing again,
					// against a new connection
					exec()
				}
			}

			switch info.actionNeeded {
			case nothing:
				err = catchUpSettings(ctx, primitive, qs, session, rs, target, info, opts)
				if err == nil {
					innerqr, err = qs.Execute(ctx, session, target, queries[i].Sql, queries[i].BindVariables, info.transactionID, info.reservedID, opts)
				}
				if err != nil {
					retryRequest(func() {
						// we seem to have lost our connection. it was a reserved connection, let's try to recreate it
						info.actionNeeded = reserve
						info.ignoreOldSession = true
						var state queryservice.ReservedState
						state, innerqr, err = qs.ReserveExecute(ctx, session, target, session.SetPreQueries(), queries[i].Sql, queries[i].BindVariables, 0 /*transactionId*/, opts)
						reservedID = state.ReservedID
						alias = state.TabletAlias
						tabletType = state.TabletType
					})
				}
			case begin:
				err = catchUpSettings(ctx, primitive, qs, session, rs, target, info, opts)
				if err == nil {
					var state queryservice.TransactionState
					state, innerqr, err = qs.BeginExecute(ctx, session, target, session.SavePoints(), queries[i].Sql, queries[i].BindVariables, reservedID, opts)
					transactionID = state.TransactionID
					alias = state.TabletAlias
					tabletType = state.TabletType
				}
				if err != nil {
					retryRequest(func() {
						// we seem to have lost our connection. it was a reserved connection, let's try to recreate it
						info.actionNeeded = reserveBegin
						info.ignoreOldSession = true
						var state queryservice.ReservedTransactionState
						state, innerqr, err = qs.ReserveBeginExecute(ctx, session, target, session.SetPreQueries(), session.SavePoints(), queries[i].Sql, queries[i].BindVariables, opts)
						transactionID = state.TransactionID
						reservedID = state.ReservedID
						alias = state.TabletAlias
						tabletType = state.TabletType
					})
				}
			case reserve:
				var state queryservice.ReservedState
				state, innerqr, err = qs.ReserveExecute(ctx, session, target, session.SetPreQueries(), queries[i].Sql, queries[i].BindVariables, transactionID, opts)
				reservedID = state.ReservedID
				alias = state.TabletAlias
				tabletType = state.TabletType
			case reserveBegin:
				var state queryservice.ReservedTransactionState
				state, innerqr, err = qs.ReserveBeginExecute(ctx, session, target, session.SetPreQueries(), session.SavePoints(), queries[i].Sql, queries[i].BindVariables, opts)
				transactionID = state.TransactionID
				reservedID = state.ReservedID
				alias = state.TabletAlias
				tabletType = state.TabletType
			default:
				return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] unexpected actionNeeded on query execution: %v", info.actionNeeded)
			}
			session.Log(primitive, rs.Target, rs.Gateway, queries[i].Sql, info.actionNeeded == begin || info.actionNeeded == reserveBegin, queries[i].BindVariables)

			// We need to new shard info irrespective of the error.
			newInfo := info.updateTransactionAndReservedID(transactionID, reservedID, alias, tabletType, innerqr)
			if err != nil {
				return newInfo, err
			}
			mu.Lock()
			defer mu.Unlock()

			if innerqr != nil {
				resultsObserver.Observe(innerqr)
			}

			collect(i, innerqr)
			return newInfo, nil
		},
	)
}

func triggerLockHeartBeat(session *econtext.SafeSession) bool {
	now := time.Now().Unix()
	lastHeartbeat := session.GetLockHeartbeat()
	return now-lastHeartbeat >= int64(lockHeartbeatTime.Seconds())
}

func (stc *ScatterConn) runLockQuery(ctx context.Context, session *econtext.SafeSession) {
	rs := &srvtopo.ResolvedShard{Target: session.LockSession.Target, Gateway: stc.gateway}
	query := &querypb.BoundQuery{Sql: "select 1", BindVariables: nil}
	_, lockErr := stc.ExecuteLock(ctx, rs, query, session, sqlparser.IsUsedLock, true /* heartbeat */)
	if lockErr != nil {
		log.Warn("Locking heartbeat failed, held locks might be released", slog.Any("error", lockErr))
	}
}

// checkAndResetShardSession resets the shard session of a reserved
// connection that failed with err on target, and returns how to retry.
// queryTarget is the query's own target: if another shard session still
// serves it, the retry should use that one.
func checkAndResetShardSession(info *shardActionInfo, err error, session *econtext.SafeSession, target, queryTarget *querypb.Target) reset {
	retry := none
	if info.reservedID != 0 && info.transactionID == 0 {
		if wasConnectionClosed(err) {
			retry = shard
		}
		// A session pinned to a tablet alias can't move to another tablet,
		// so it fails until the tablet is back.
		if requireNewQS(err, target) && session.GetTargetTabletAlias() == nil {
			retry = newQS
		}
	}
	if retry != none {
		if session.ResetShard(info.alias, info.reservedID) == nil && session.HasShardSession(queryTarget) {
			return otherShardSession
		}
	}
	return retry
}

// shardSessionTarget returns the target to store in a new shard session. For
// a target that names a pool of tablet types, that is the tablet type the call
// that made the shard session was sent with, which is the chosen tablet's own
// type, with no pool: later calls reach the tablet by alias with it, as they
// do for a single tablet type. If that type is unknown, it is the pool's first
// type. Other targets are returned as they are.
func shardSessionTarget(target *querypb.Target, tabletType topodatapb.TabletType) *querypb.Target {
	if len(target.GetTabletTypes()) == 0 {
		return target
	}
	if tabletType == topodatapb.TabletType_UNKNOWN {
		tabletType = target.TabletType
	}
	return &querypb.Target{
		Keyspace:   target.Keyspace,
		Shard:      target.Shard,
		TabletType: tabletType,
		Cell:       target.Cell,
	}
}

// tabletTypeAllowed reports whether this vtgate's --allowed-tablet-types
// allows tabletType.
func tabletTypeAllowed(tabletType topodatapb.TabletType) bool {
	return len(discovery.AllowedTabletTypes) == 0 || slices.Contains(discovery.AllowedTabletTypes, tabletType)
}

// getQueryService returns the query service for the shard, and the target to
// send it. A shard session's tablet is reached by alias with the shard
// session's own target. Otherwise the gateway picks a tablet for rs.Target.
func getQueryService(ctx context.Context, rs *srvtopo.ResolvedShard, info *shardActionInfo, session *econtext.SafeSession, skipReset bool) (queryservice.QueryService, *querypb.Target, error) {
	if info.alias == nil {
		return rs.Gateway, rs.Target, nil
	}
	target := info.sessionTarget
	if target == nil {
		target = rs.Target
	}
	// The gateway checks --allowed-tablet-types when it picks a tablet, but a
	// call by alias doesn't go through that. A session can hold a shard
	// session of a type this vtgate doesn't allow, such as one carried from
	// another vtgate, so check it here.
	if !tabletTypeAllowed(target.GetTabletType()) {
		return nil, nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "tablet type %v of the session's tablet is not part of the allowed tablet types for this vtgate: %+v", target.GetTabletType(), discovery.AllowedTabletTypes)
	}
	qs, err := rs.Gateway.QueryServiceByAlias(ctx, info.alias, target)
	if err != nil && info.transactionID != 0 {
		err = vterrors.VT15001(vterrors.Code(err), err.Error())
	}

	if err == nil || skipReset {
		return qs, target, err
	}
	// If the session info has only reserved connection and no transaction then we will route it through gateway
	// Otherwise, we will fail.
	// A session pinned to a tablet alias can't move to another tablet, so it
	// fails until the tablet is back.
	if info.reservedID == 0 || info.transactionID != 0 || session.GetTargetTabletAlias() != nil {
		return nil, nil, err
	}
	err = session.ResetShard(info.alias, info.reservedID)
	if err != nil {
		return nil, nil, err
	}
	if session.HasShardSession(rs.Target) {
		return nil, nil, errOtherShardSession
	}
	// The reserved connection is gone with its tablet, so reserve a new one
	// on whichever healthy tablet the gateway picks for the target.
	info.reserveAgain()
	return rs.Gateway, rs.Target, nil
}

func (stc *ScatterConn) processOneStreamingResult(mu *sync.Mutex, fieldSent *bool, qr *sqltypes.Result, callback func(*sqltypes.Result) error) error {
	mu.Lock()
	defer mu.Unlock()
	if *fieldSent {
		if len(qr.Rows) == 0 {
			// It's another field info result. Don't send.
			return nil
		}
	} else {
		if len(qr.Fields) == 0 {
			// Unreachable: this can happen only if vttablet misbehaves.
			return vterrors.VT13001("received rows before fields")
		}
		*fieldSent = true
	}

	return callback(qr)
}

// StreamExecuteMulti is like StreamExecute,
// but each shard gets its own bindVars. If len(shards) is not equal to
// len(bindVars), the function panics.
// Unlike MessageStream, the callback is not serialized through
// processOneStreamingResult: each shard's stream runs in its own goroutine
// and invokes the callback directly, so the callback must synchronize any
// shared state it touches.
func (stc *ScatterConn) StreamExecuteMulti(
	ctx context.Context,
	primitive engine.Primitive,
	query string,
	rss []*srvtopo.ResolvedShard,
	bindVars []map[string]*querypb.BindVariable,
	session *econtext.SafeSession,
	autocommit bool,
	callback func(reply *sqltypes.Result) error,
	resultsObserver econtext.ResultsObserver,
	fetchLastInsertID bool,
) []error {
	if session.InLockSession() && triggerLockHeartBeat(session) {
		go stc.runLockQuery(ctx, session)
	}

	observedCallback := func(reply *sqltypes.Result) error {
		if reply != nil {
			resultsObserver.Observe(reply)
		}
		return callback(reply)
	}

	// Build a per-call copy of the execute options carrying the statement's
	// options and the requested FetchLastInsertId. Mutating the shared session
	// options in place races with concurrent sources marshalling them (e.g. a
	// streamed UNION runs each source through its own StreamExecuteMulti
	// against the same session).
	callOptions := econtext.ExecuteOptions(ctx, session)
	if callOptions != nil {
		callOptions.FetchLastInsertId = fetchLastInsertID
	}

	allErrors := stc.multiGoTransaction(
		ctx,
		"StreamExecute",
		rss,
		session,
		autocommit,
		func(rs *srvtopo.ResolvedShard, i int, info *shardActionInfo) (*shardActionInfo, error) {
			var (
				err        error
				opts       *querypb.ExecuteOptions
				alias      *topodatapb.TabletAlias
				tabletType topodatapb.TabletType
				qs         queryservice.QueryService
				target     *querypb.Target
			)
			transactionID := info.transactionID
			reservedID := info.reservedID

			opts = callOptions

			if opts == nil && fetchLastInsertID {
				opts = &querypb.ExecuteOptions{FetchLastInsertId: fetchLastInsertID}
			}

			if autocommit {
				// As this is auto-commit, the transactionID is supposed to be zero.
				if transactionID != int64(0) {
					return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "in autocommit mode, transactionID should be zero but was: %d", transactionID)
				}
			}

			qs, target, err = getQueryService(ctx, rs, info, session, false)
			if err != nil {
				return nil, err
			}

			retryRequest := func(exec func()) {
				retry := checkAndResetShardSession(info, err, session, target, rs.Target)
				switch retry {
				case otherShardSession:
					err = errOtherShardSession
				case newQS:
					// Current tablet is not available, try querying new tablet using gateway.
					qs = rs.Gateway
					target = rs.Target
					fallthrough
				case shard:
					// if we need to reset a reserved connection, here is our chance to try executing again,
					// against a new connection
					exec()
				}
			}

			switch info.actionNeeded {
			case nothing:
				err = catchUpSettings(ctx, primitive, qs, session, rs, target, info, opts)
				if err == nil {
					err = qs.StreamExecute(ctx, session, target, query, bindVars[i], transactionID, reservedID, opts, observedCallback)
				}
				if err != nil {
					retryRequest(func() {
						// we seem to have lost our connection. it was a reserved connection, let's try to recreate it
						info.actionNeeded = reserve
						info.ignoreOldSession = true
						var state queryservice.ReservedState
						state, err = qs.ReserveStreamExecute(ctx, session, target, session.SetPreQueries(), query, bindVars[i], 0 /*transactionId*/, opts, observedCallback)
						reservedID = state.ReservedID
						alias = state.TabletAlias
						tabletType = state.TabletType
					})
				}
			case begin:
				err = catchUpSettings(ctx, primitive, qs, session, rs, target, info, opts)
				if err == nil {
					var state queryservice.TransactionState
					state, err = qs.BeginStreamExecute(ctx, session, target, session.SavePoints(), query, bindVars[i], reservedID, opts, observedCallback)
					transactionID = state.TransactionID
					alias = state.TabletAlias
					tabletType = state.TabletType
				}
				if err != nil {
					retryRequest(func() {
						// we seem to have lost our connection. it was a reserved connection, let's try to recreate it
						info.actionNeeded = reserveBegin
						info.ignoreOldSession = true
						var state queryservice.ReservedTransactionState
						state, err = qs.ReserveBeginStreamExecute(ctx, session, target, session.SetPreQueries(), session.SavePoints(), query, bindVars[i], opts, observedCallback)
						transactionID = state.TransactionID
						reservedID = state.ReservedID
						alias = state.TabletAlias
						tabletType = state.TabletType
					})
				}
			case reserve:
				var state queryservice.ReservedState
				state, err = qs.ReserveStreamExecute(ctx, session, target, session.SetPreQueries(), query, bindVars[i], transactionID, opts, observedCallback)
				reservedID = state.ReservedID
				alias = state.TabletAlias
				tabletType = state.TabletType
			case reserveBegin:
				var state queryservice.ReservedTransactionState
				state, err = qs.ReserveBeginStreamExecute(ctx, session, target, session.SetPreQueries(), session.SavePoints(), query, bindVars[i], opts, observedCallback)
				transactionID = state.TransactionID
				reservedID = state.ReservedID
				alias = state.TabletAlias
				tabletType = state.TabletType
			default:
				return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] unexpected actionNeeded on query execution: %v", info.actionNeeded)
			}
			session.Log(primitive, rs.Target, rs.Gateway, query, info.actionNeeded == begin || info.actionNeeded == reserveBegin, bindVars[i])

			// We need the new shard info irrespective of the error.
			newInfo := info.updateTransactionAndReservedID(transactionID, reservedID, alias, tabletType, nil)
			if err != nil {
				return newInfo, err
			}

			return newInfo, nil
		},
	)
	return allErrors.GetErrors()
}

// timeTracker is a convenience wrapper used by MessageStream
// to track how long a stream has been unavailable.
type timeTracker struct {
	mu         sync.Mutex
	timestamps map[*querypb.Target]time.Time
}

func newTimeTracker() *timeTracker {
	return &timeTracker{
		timestamps: make(map[*querypb.Target]time.Time),
	}
}

// Reset resets the timestamp set by Record.
func (tt *timeTracker) Reset(target *querypb.Target) {
	tt.mu.Lock()
	defer tt.mu.Unlock()
	delete(tt.timestamps, target)
}

// Record records the time to Now if there was no previous timestamp,
// and it keeps returning that value until the next Reset.
func (tt *timeTracker) Record(target *querypb.Target) time.Time {
	tt.mu.Lock()
	defer tt.mu.Unlock()
	last, ok := tt.timestamps[target]
	if !ok {
		last = time.Now()
		tt.timestamps[target] = last
	}
	return last
}

// MessageStream streams messages from the specified shards.
// Note we guarantee the callback will not be called concurrently
// by multiple go routines, through processOneStreamingResult.
func (stc *ScatterConn) MessageStream(ctx context.Context, rss []*srvtopo.ResolvedShard, name string, callback func(*sqltypes.Result) error) error {
	// The cancelable context is used for handling errors
	// from individual streams.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// mu is used to merge multiple callback calls into one.
	var mu sync.Mutex
	fieldSent := false
	lastErrors := newTimeTracker()
	allErrors := stc.multiGo("MessageStream", rss, func(rs *srvtopo.ResolvedShard, i int) error {
		// This loop handles the case where a reparent happens, which can cause
		// an individual stream to end. If we don't succeed on the retries for
		// messageStreamGracePeriod, we abort and return an error.
		for {
			err := rs.Gateway.MessageStream(ctx, rs.Target, name, func(qr *sqltypes.Result) error {
				lastErrors.Reset(rs.Target)
				return stc.processOneStreamingResult(&mu, &fieldSent, qr, callback)
			})
			// nil and EOF are equivalent. UNAVAILABLE can be returned by vttablet if it's demoted
			// from primary to replica. For any of these conditions, we have to retry.
			if err != nil && err != io.EOF && vterrors.Code(err) != vtrpcpb.Code_UNAVAILABLE {
				cancel()
				return err
			}

			// There was no error. We have to see if we need to retry.
			// If context was canceled, likely due to client disconnect,
			// return normally without retrying.
			select {
			case <-ctx.Done():
				return nil
			default:
			}
			firstErrorTimeStamp := lastErrors.Record(rs.Target)
			if time.Since(firstErrorTimeStamp) >= messageStreamGracePeriod {
				// Cancel all streams and return an error.
				cancel()
				return vterrors.Errorf(vtrpcpb.Code_DEADLINE_EXCEEDED, "message stream from %v has repeatedly failed for longer than %v", rs.Target, messageStreamGracePeriod)
			}

			// It's not been too long since our last good send. Wait and retry.
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(messageStreamGracePeriod / 5):
			}
		}
	})
	return allErrors.AggrError(vterrors.Aggregate)
}

// Close closes the underlying Gateway.
func (stc *ScatterConn) Close() error {
	return stc.gateway.Close(context.Background())
}

// GetGatewayCacheStatus returns a displayable version of the Gateway cache.
func (stc *ScatterConn) GetGatewayCacheStatus() TabletCacheStatusList {
	return stc.gateway.CacheStatus()
}

// GetHealthCheckCacheStatus returns a displayable version of the HealthCheck cache.
func (stc *ScatterConn) GetHealthCheckCacheStatus() discovery.TabletsCacheStatusList {
	return stc.gateway.TabletsCacheStatus()
}

// multiGo performs the requested 'action' on the specified
// shards in parallel. This does not handle any transaction state.
// The action function must match the shardActionFunc2 signature.
func (stc *ScatterConn) multiGo(
	name string,
	rss []*srvtopo.ResolvedShard,
	action shardActionFunc,
) (allErrors *concurrency.AllErrorRecorder) {
	allErrors = new(concurrency.AllErrorRecorder)
	if len(rss) == 0 {
		return allErrors
	}

	oneShard := func(rs *srvtopo.ResolvedShard, i int) {
		var err error
		startTime, statsKey := stc.startAction(name, rs.Target)
		// Send a dummy session.
		// TODO(sougou): plumb a real session through this call.
		defer stc.endAction(startTime, allErrors, statsKey, &err, econtext.NewSafeSession(nil))
		err = action(rs, i)
	}

	if len(rss) == 1 {
		// only one shard, do it synchronously.
		oneShard(rss[0], 0)
		return allErrors
	}

	var wg sync.WaitGroup
	for i, rs := range rss {
		wg.Add(1)
		go func(rs *srvtopo.ResolvedShard, i int) {
			defer wg.Done()
			oneShard(rs, i)
		}(rs, i)
	}
	wg.Wait()
	return allErrors
}

// panicData is used to capture panics during parallel execution.
type panicData struct {
	p     any
	trace []byte
}

// multiGoTransaction performs the requested 'action' on the specified
// ResolvedShards in parallel. For each shard, if the requested
// session is in a transaction, it opens a new transactions on the connection,
// and updates the Session with the transaction id. If the session already
// contains a transaction id for the shard, it reuses it.
// The action function must match the shardActionTransactionFunc signature.
//
// It returns an error recorder in which each shard error is recorded positionally,
// i.e. if rss[2] had an error, then the error recorder will store that error
// in the second position.
func (stc *ScatterConn) multiGoTransaction(
	ctx context.Context,
	name string,
	rss []*srvtopo.ResolvedShard,
	session *econtext.SafeSession,
	autocommit bool,
	action shardActionTransactionFunc,
) (allErrors *concurrency.AllErrorRecorder) {
	numShards := len(rss)
	allErrors = new(concurrency.AllErrorRecorder)

	if numShards == 0 {
		return allErrors
	}
	oneShard := func(rs *srvtopo.ResolvedShard, i int) {
		var err error
		startTime, statsKey := stc.startAction(name, rs.Target)
		defer stc.endAction(startTime, allErrors, statsKey, &err, session)

		var info *shardActionInfo
		var shardSession *vtgatepb.Session_ShardSession
		for {
			info, shardSession, err = actionInfo(ctx, rs.Target, session, autocommit, stc.txConn.txMode.TransactionMode())
			if err != nil {
				return
			}
			info, err = action(rs, i, info)
			// Each errOtherShardSession follows the removal of a shard
			// session, so this ends.
			if !errors.Is(err, errOtherShardSession) {
				break
			}
		}
		if info == nil {
			return
		}
		if info.ignoreOldSession {
			shardSession = nil
		}
		if shardSession != nil && info.rowsAffected {
			// We might not always update or append in the session.
			// We need to track if rows were affected in the transaction.
			shardSession.RowsAffected = info.rowsAffected
		}
		if info.actionNeeded != nothing && (info.transactionID != 0 || info.reservedID != 0) {
			target := rs.Target
			if shardSession == nil {
				target = shardSessionTarget(rs.Target, info.tabletType)
			}
			appendErr := session.AppendOrUpdate(target, info, shardSession, stc.txConn.txMode.TransactionMode())
			if appendErr != nil {
				err = appendErr
			}
		}
	}

	if numShards == 1 {
		// only one shard, do it synchronously.
		for i, rs := range rss {
			oneShard(rs, i)
		}
	} else {
		var panicRecord atomic.Value
		var wg sync.WaitGroup
		for i, rs := range rss {
			wg.Add(1)
			go func(rs *srvtopo.ResolvedShard, i int) {
				defer wg.Done()
				defer func() {
					if r := recover(); r != nil {
						panicRecord.Store(&panicData{
							p:     r,
							trace: debug.Stack(),
						})
					}
				}()
				oneShard(rs, i)
			}(rs, i)
		}
		wg.Wait()
		if pr, ok := panicRecord.Load().(*panicData); ok {
			log.Error("caught a panic during parallel execution", slog.String("stack", string(pr.trace)))
			panic(pr.p) // rethrow the captured panic in the main thread
		}
	}

	if session.MustRollback() {
		_ = stc.txConn.Rollback(ctx, session)
	}
	return allErrors
}

// ExecuteLock performs the requested 'action' on the specified
// ResolvedShard. If the lock session already has a reserved connection,
// it reuses it. Otherwise open a new reserved connection.
// The action function must match the shardActionTransactionFunc signature.
//
// It returns an error recorder in which each shard error is recorded positionally,
// i.e. if rss[2] had an error, then the error recorder will store that error
// in the second position.
func (stc *ScatterConn) ExecuteLock(ctx context.Context, rs *srvtopo.ResolvedShard, query *querypb.BoundQuery, session *econtext.SafeSession, lockFuncType sqlparser.LockingFuncType, heartbeat bool) (*sqltypes.Result, error) {
	var (
		qr    *sqltypes.Result
		err   error
		opts  *querypb.ExecuteOptions
		alias *topodatapb.TabletAlias
	)
	allErrors := new(concurrency.AllErrorRecorder)
	startTime, statsKey := stc.startAction("ExecuteLock", rs.Target)
	defer stc.endLockAction(startTime, allErrors, statsKey, &err)

	if session == nil || session.Session == nil {
		return nil, vterrors.VT13001("session cannot be nil")
	}

	opts = econtext.ExecuteOptions(ctx, session)
	info, err := lockInfo(rs.Target, session, lockFuncType, heartbeat)
	// Lock session is created on alphabetic sorted keyspace.
	// This error will occur if the existing session target does not match the current target.
	// This will happen either due to re-sharding or a new keyspace which comes before the existing order.
	// In which case, we will try to release old locks and return error.
	if err != nil {
		_ = stc.txConn.ReleaseLock(ctx, session)
		return nil, vterrors.Wrap(err, "Any previous held locks are released")
	}
	qs, target, err := getQueryService(ctx, rs, info, nil, true)
	if err != nil {
		return nil, err
	}
	reservedID := info.reservedID

	switch info.actionNeeded {
	case nothing:
		err = catchUpSettings(ctx, nil, qs, session, rs, target, info, opts)
		if err == nil {
			qr, err = qs.Execute(ctx, session, target, query.Sql, query.BindVariables, 0 /* transactionID */, reservedID, opts)
		}
		if err != nil && wasConnectionClosed(err) {
			// TODO: try to acquire lock again.
			session.ResetLock()
			err = vterrors.Wrap(err, "held locks released")
		}
		if reservedID != 0 {
			session.UpdateLockHeartbeat()
		}
	case reserve:
		var state queryservice.ReservedState
		state, qr, err = qs.ReserveExecute(ctx, session, target, session.SetPreQueries(), query.Sql, query.BindVariables, 0 /* transactionID */, opts)
		reservedID = state.ReservedID
		alias = state.TabletAlias
		if err != nil && reservedID != 0 {
			_ = stc.txConn.ReleaseLock(ctx, session)
		}

		if reservedID != 0 {
			session.SetLockSession(&vtgatepb.Session_ShardSession{
				Target:      shardSessionTarget(rs.Target, state.TabletType),
				ReservedId:  reservedID,
				TabletAlias: alias,
			})
		}
	default:
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] unexpected actionNeeded on lock execution: %v", info.actionNeeded)
	}

	if err != nil {
		return nil, err
	}
	return qr, err
}

func wasConnectionClosed(err error) bool {
	sqlErr := sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError)
	message := sqlErr.Error()

	switch sqlErr.Number() {
	case sqlerror.CRServerGone, sqlerror.CRServerLost:
		return true
	case sqlerror.ERQueryInterrupted:
		return vterrors.TxClosed.MatchString(message)
	default:
		return false
	}
}

// requireNewQS this checks if we need to fallback to new tablet.
func requireNewQS(err error, target *querypb.Target) bool {
	code := vterrors.Code(err)
	msg := err.Error()
	switch code {
	// when the tablet or mysql is unavailable for any reason.
	case vtrpcpb.Code_UNAVAILABLE:
		return true
	// when received wrong tablet error message.
	case vtrpcpb.Code_FAILED_PRECONDITION:
		return vterrors.RxWrongTablet.MatchString(msg)
	// when received cluster_event from tablet and tablet is not operational.
	// this will also help in buffering the query if needed.
	case vtrpcpb.Code_CLUSTER_EVENT:
		return (target != nil && target.TabletType == topodatapb.TabletType_PRIMARY) || vterrors.RxOp.MatchString(msg)
	}
	return false
}

// actionInfo looks at the current session, and returns information about what needs to be done for this tablet
func actionInfo(ctx context.Context, target *querypb.Target, session *econtext.SafeSession, autocommit bool, txMode vtgatepb.TransactionMode) (*shardActionInfo, *vtgatepb.Session_ShardSession, error) {
	if !session.InTransaction() && !session.InReservedConn() {
		// Check for tablet-specific routing for non-transactional queries
		if alias := session.GetTargetTabletAlias(); alias != nil {
			return &shardActionInfo{
				actionNeeded: nothing,
				alias:        alias,
			}, nil, nil
		}
		return &shardActionInfo{}, nil, nil
	}
	ignoreSession := ctx.Value(engine.IgnoreReserveTxn)
	if ignoreSession != nil {
		return &shardActionInfo{}, nil, nil
	}
	// No need to protect ourselves from the race condition between
	// Find and AppendOrUpdate. The higher level functions ensure that no
	// duplicate (target) tuples can execute
	// this at the same time.
	sessionInfo, err := session.FindAndChangeSessionIfInSingleTxMode(target, txMode)
	if err != nil {
		return nil, nil, err
	}
	shardSession := sessionInfo.ShardSession

	shouldReserve := session.InReservedConn() && (shardSession == nil || shardSession.ReservedId == 0)
	shouldBegin := session.InTransaction() && (shardSession == nil || shardSession.TransactionId == 0) && !autocommit

	act := nothing
	switch {
	case shouldBegin && shouldReserve:
		act = reserveBegin
	case shouldReserve:
		act = reserve
	case shouldBegin:
		act = begin
	}

	info := &shardActionInfo{
		actionNeeded: act,
	}
	if shardSession != nil {
		info.transactionID = shardSession.TransactionId
		info.reservedID = shardSession.ReservedId
		info.alias = shardSession.TabletAlias
		info.rowsAffected = shardSession.RowsAffected
		info.needsSettingsCatchUp = sessionInfo.NeedsSettingsCatchUp
		info.sessionTarget = shardSession.Target
	}
	// Set tablet alias for routing if tablet-specific targeting is active
	if targetAlias := session.GetTargetTabletAlias(); targetAlias != nil {
		if info.alias == nil {
			info.alias = targetAlias
		} else if !proto.Equal(info.alias, targetAlias) {
			return nil, nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"cannot change tablet target mid-transaction: session has %s, target is %s",
				topoproto.TabletAliasString(info.alias), topoproto.TabletAliasString(targetAlias))
		}
	}
	return info, shardSession, nil
}

// lockSessionServesTarget reports whether the lock session, made for
// lockTarget, serves target. A lock session stores the tablet type of the
// tablet it was made on, so a target that names a pool of tablet types is
// served by a lock session of any type in the pool.
func lockSessionServesTarget(lockTarget, target *querypb.Target) bool {
	if len(target.GetTabletTypes()) == 0 {
		return proto.Equal(target, lockTarget)
	}
	return lockTarget.GetKeyspace() == target.GetKeyspace() &&
		lockTarget.GetShard() == target.GetShard() &&
		lockTarget.GetCell() == target.GetCell() &&
		slices.Contains(target.GetTabletTypes(), lockTarget.GetTabletType())
}

// lockInfo looks at the current session, and returns information about what needs to be done for this tablet
func lockInfo(target *querypb.Target, session *econtext.SafeSession, lockFuncType sqlparser.LockingFuncType, heartbeat bool) (*shardActionInfo, error) {
	info := &shardActionInfo{actionNeeded: nothing}
	if session.LockSession != nil {
		if !lockSessionServesTarget(session.LockSession.Target, target) {
			return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "target does match the existing lock session target: (%v, %v)", target, session.LockSession.Target)
		}
		info.reservedID = session.LockSession.ReservedId
		info.alias = session.LockSession.TabletAlias
		// The heartbeat runs beside the session's statements, so it leaves the
		// settings to the next lock query.
		info.needsSettingsCatchUp = !heartbeat && session.LockSession.SettingsVersion != session.SettingsVersion
		info.sessionTarget = session.LockSession.Target
	}
	// Only GetLock needs to start a reserved connection.
	// Once in reserved connection, it will be used for other calls as well.
	// But, we don't want to start a reserved connection for other calls like IsFreeLock, IsUsedLock, etc.
	if lockFuncType != sqlparser.GetLock {
		return info, nil
	}
	if info.reservedID == 0 {
		info.actionNeeded = reserve
	}
	return info, nil
}

type shardActionInfo struct {
	actionNeeded              actionNeeded
	reservedID, transactionID int64
	alias                     *topodatapb.TabletAlias

	// tabletType is the tablet type of the target the call that made the
	// transaction or reservation was sent with, which the tablet accepted.
	tabletType topodatapb.TabletType

	// sessionTarget is the target of the shard session the action uses, if
	// any. It names the tablet type of the tablet the shard session was made
	// on, even when the query's target names a pool of tablet types, so calls
	// by alias send it.
	sessionTarget *querypb.Target

	// ignoreOldSession is used when there is a retry on the same shard due to connection loss for a reserved connection.
	// The old reference should be ignored and new shard session should be added to the session.
	ignoreOldSession     bool
	rowsAffected         bool
	needsSettingsCatchUp bool
}

// reserveAgain makes the action reserve a new connection in place of the
// lost one, and record it as a new shard session.
func (sai *shardActionInfo) reserveAgain() {
	switch sai.actionNeeded {
	case nothing:
		sai.actionNeeded = reserve
	case begin:
		sai.actionNeeded = reserveBegin
	}
	sai.reservedID = 0
	sai.alias = nil
	sai.tabletType = topodatapb.TabletType_UNKNOWN
	sai.sessionTarget = nil
	sai.ignoreOldSession = true
}

func (sai *shardActionInfo) TransactionID() int64 {
	return sai.transactionID
}

func (sai *shardActionInfo) ReservedID() int64 {
	return sai.reservedID
}

func (sai *shardActionInfo) RowsAffected() bool {
	return sai.rowsAffected
}

func (sai *shardActionInfo) Alias() *topodatapb.TabletAlias {
	return sai.alias
}

func (sai *shardActionInfo) updateTransactionAndReservedID(txID int64, rID int64, alias *topodatapb.TabletAlias, tabletType topodatapb.TabletType, qr *sqltypes.Result) *shardActionInfo {
	firstTimeRowsAffected := false
	if txID != 0 && qr != nil && !sai.rowsAffected {
		firstTimeRowsAffected = qr.RowsAffected > 0
	}
	if txID == sai.transactionID && rID == sai.reservedID && !firstTimeRowsAffected {
		// As transaction id and reserved id have not changed, there is nothing to update in session shard sessions.
		return nil
	}
	newInfo := *sai
	newInfo.reservedID = rID
	newInfo.transactionID = txID
	newInfo.alias = alias
	newInfo.tabletType = tabletType
	newInfo.rowsAffected = firstTimeRowsAffected
	return &newInfo
}

// catchUpSettings sends the session's pre-queries to a reserved connection
// that holds older settings, and records that it holds the session's. It runs
// before a begin, so a stored transaction_isolation applies to the
// transaction. Stored names are never removed, so the pre-queries reset every
// variable an earlier failed catch-up left.
func catchUpSettings(ctx context.Context, primitive engine.Primitive, qs queryservice.QueryService, session *econtext.SafeSession, rs *srvtopo.ResolvedShard, target *querypb.Target, info *shardActionInfo, opts *querypb.ExecuteOptions) error {
	if !info.needsSettingsCatchUp {
		return nil
	}
	if opts.GetFetchLastInsertId() {
		// The tablet's LAST_INSERT_ID reset and fetch belong to the query.
		opts = opts.CloneVT()
		opts.FetchLastInsertId = false
	}
	for _, sql := range session.SetPreQueries() {
		if _, err := qs.Execute(ctx, session, target, sql, nil, info.transactionID, info.reservedID, opts); err != nil {
			return err
		}
		session.Log(primitive, target, rs.Gateway, sql, false, nil)
	}
	session.RecordSettingsVersion(info.alias, info.reservedID)
	return nil
}

type actionNeeded int

const (
	nothing actionNeeded = iota
	reserveBegin
	reserve
	begin
)
