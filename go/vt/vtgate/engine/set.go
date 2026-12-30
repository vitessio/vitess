/*
Copyright 2020 The Vitess Authors.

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

package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/sysvars"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

type (
	// Set contains the instructions to perform set.
	Set struct {
		noTxNeeded
		noFields

		Ops   []SetOp
		Input Primitive
	}

	// SetOp is an interface that different type of set operations implements.
	SetOp interface {
		Execute(ctx context.Context, vcursor VCursor, env *evalengine.ExpressionEnv) error
		VariableName() string
	}

	// UserDefinedVariable implements the SetOp interface to execute user defined variables.
	UserDefinedVariable struct {
		Name string
		Expr evalengine.Expr
	}

	// SysVarIgnore implements the SetOp interface to ignore the settings.
	SysVarIgnore struct {
		Name string
		Expr string
	}

	// SysVarCheckAndIgnore implements the SetOp interface to check underlying setting and ignore if same.
	SysVarCheckAndIgnore struct {
		Name              string
		Keyspace          *vindexes.Keyspace
		TargetDestination key.ShardDestination `json:",omitempty"`
		Expr              string
	}

	// SysVarReservedConn implements the SetOp interface and will write the changes variable into the session
	SysVarReservedConn struct {
		Name              string
		Keyspace          *vindexes.Keyspace
		TargetDestination key.ShardDestination `json:",omitempty"`
		Expr              string
		SupportSetVar     bool
		// Value is Expr as vtgate can evaluate it, set when Expr is a
		// literal or a bind argument. A SET of a variable the session
		// already stores evaluates it in vtgate instead of the probe.
		Value evalengine.Expr `json:"-"`
	}

	// SysVarSetAware implements the SetOp interface and will write the changes variable into the session
	// The special part is that these settings change the sessions behaviour in different ways
	SysVarSetAware struct {
		Name string
		Expr evalengine.Expr
	}

	// VitessMetadata implements the SetOp interface and will write the changes variable into the topo server
	VitessMetadata struct {
		Name, Value string
	}
)

var _ Primitive = (*Set)(nil)

// TryExecute implements the Primitive interface method.
func (s *Set) TryExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool) (*sqltypes.Result, error) {
	input, err := vcursor.ExecutePrimitive(ctx, s.Input, bindVars, false)
	if err != nil {
		return nil, err
	}
	if len(input.Rows) != 1 {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "should get a single row")
	}
	env := evalengine.NewExpressionEnv(ctx, bindVars, vcursor)
	env.Row = input.Rows[0]
	for _, setOp := range s.Ops {
		err := setOp.Execute(ctx, vcursor, env)
		if err != nil {
			return nil, err
		}
	}
	return &sqltypes.Result{}, nil
}

// TryStreamExecute implements the Primitive interface method.
func (s *Set) TryStreamExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool, callback func(*sqltypes.Result) error) error {
	result, err := s.TryExecute(ctx, vcursor, bindVars, wantfields)
	if err != nil {
		return err
	}
	return callback(result)
}

// Inputs implements the Primitive interface
func (s *Set) Inputs() ([]Primitive, []map[string]any) {
	return []Primitive{s.Input}, nil
}

func (s *Set) description() PrimitiveDescription {
	other := map[string]any{
		"Ops": s.Ops,
	}
	return PrimitiveDescription{
		OperatorType: "Set",
		Other:        other,
	}
}

var _ SetOp = (*UserDefinedVariable)(nil)

// MarshalJSON provides the type to SetOp for plan json
func (u *UserDefinedVariable) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type string
		Name string
		Expr string
	}{
		Type: "UserDefinedVariable",
		Name: u.Name,
		Expr: sqlparser.String(u.Expr),
	})
}

// VariableName implements the SetOp interface method.
func (u *UserDefinedVariable) VariableName() string {
	return u.Name
}

// Execute implements the SetOp interface method.
func (u *UserDefinedVariable) Execute(ctx context.Context, vcursor VCursor, env *evalengine.ExpressionEnv) error {
	value, err := env.Evaluate(u.Expr)
	if err != nil {
		return err
	}
	v := value.Value(vcursor.ConnCollation())
	if v.Type() == sqltypes.Tuple {
		// A row value is not a scalar: MySQL rejects it here with 1241, and
		// stored it could never be read back as a bind variable.
		return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.OperandColumns, "Operand should contain %d column(s)", 1)
	}
	return vcursor.Session().SetUDV(u.Name, v)
}

var _ SetOp = (*SysVarIgnore)(nil)

// MarshalJSON provides the type to SetOp for plan json
func (svi *SysVarIgnore) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type string
		SysVarIgnore
	}{
		Type:         "SysVarIgnore",
		SysVarIgnore: *svi,
	})
}

// VariableName implements the SetOp interface method.
func (svi *SysVarIgnore) VariableName() string {
	return svi.Name
}

// Execute implements the SetOp interface method.
func (svi *SysVarIgnore) Execute(context.Context, VCursor, *evalengine.ExpressionEnv) error {
	return nil
}

var _ SetOp = (*SysVarCheckAndIgnore)(nil)

// MarshalJSON provides the type to SetOp for plan json
func (svci *SysVarCheckAndIgnore) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type string
		SysVarCheckAndIgnore
	}{
		Type:                 "SysVarCheckAndIgnore",
		SysVarCheckAndIgnore: *svci,
	})
}

// VariableName implements the SetOp interface method
func (svci *SysVarCheckAndIgnore) VariableName() string {
	return svci.Name
}

// Execute implements the SetOp interface method
func (svci *SysVarCheckAndIgnore) Execute(ctx context.Context, vcursor VCursor, env *evalengine.ExpressionEnv) error {
	rss, _, err := vcursor.ResolveDestinations(ctx, svci.Keyspace.Name, nil, []key.ShardDestination{svci.TargetDestination})
	if err != nil {
		return err
	}

	if len(rss) != 1 {
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "Unexpected error, DestinationKeyspaceID mapping to multiple shards: %v", svci.TargetDestination)
	}
	checkSysVarQuery := fmt.Sprintf("select 1 from dual where @@%s = %s", svci.Name, svci.Expr)
	if svci.Name == "sql_mode" {
		checkSysVarQuery = sqlModeJudgmentQuery(svci.Expr)
	}
	qr, err := execShard(ctx, nil, vcursor, checkSysVarQuery, env.BindVars, rss[0], false /* rollbackOnError */, false /* canAutocommit */, false)
	if err != nil {
		// Rather than returning the error, we will just log the error
		// as the intention for executing the query it to validate the current setting and eventually ignore it anyways.
		// There is no benefit of returning the error back to client.
		log.Warn("unable to validate the current settings", slog.String("system_variable", svci.Name), slog.Any("error", err))
		return nil
	}
	if svci.Name == "sql_mode" {
		// The assignment is ignored, but an unsupported sql_mode is an error all the
		// same: constants were rejected at plan time, and a non-constant value gets
		// the same judgment here, once evaluated, so that the client does not go on
		// believing it runs under a mode the Vitess parser cannot honor.
		if _, _, err := sqlModeChangedValue(qr); err != nil {
			return err
		}
	}
	return nil
}

var _ SetOp = (*SysVarReservedConn)(nil)

// MarshalJSON provides the type to SetOp for plan json
func (svs *SysVarReservedConn) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type string
		SysVarReservedConn
	}{
		Type:               "SysVarSet",
		SysVarReservedConn: *svs,
	})
}

// VariableName implements the SetOp interface method
func (svs *SysVarReservedConn) VariableName() string {
	return svs.Name
}

// Execute implements the SetOp interface method
func (svs *SysVarReservedConn) Execute(ctx context.Context, vcursor VCursor, env *evalengine.ExpressionEnv) error {
	// The queries that evaluate the value belong to the SET, so they run
	// after MySQL refuses their connection's catch-up, as its set does, and
	// a corrective SET reaches a connection that refuses a stored value.
	vcursor.Session().SetRunsAfterRefusedCatchUp(true)
	defer vcursor.Session().SetRunsAfterRefusedCatchUp(false)
	// For those running on advanced vitess settings.
	if svs.TargetDestination != nil {
		rss, _, err := vcursor.ResolveDestinations(ctx, svs.Keyspace.Name, nil, []key.ShardDestination{svs.TargetDestination})
		if err != nil {
			return err
		}
		if len(rss) == 0 {
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "no shard for the target of SET %s: %v", svs.Name, svs.TargetDestination)
		}
		// A SET of a variable the session already stores is evaluated in
		// vtgate, so a catch-up of a value MySQL refuses doesn't run before
		// a corrective SET.
		localValue, local, err := svs.evaluateLocally(vcursor, env)
		if err != nil {
			return err
		}
		// In a transaction the target hasn't joined yet, the evaluation on
		// the target opens the transaction first, with the session's
		// settings, as the set would carry a value stored before it to the
		// new transaction, where MySQL may refuse it until the transaction
		// ends. A value the session already holds sends nothing, so the
		// target doesn't join the transaction for it.
		if local && svs.changesStored(vcursor, localValue) && vcursor.Session().InTransaction() && !vcursor.Session().InTransactionOn(rss[:1]) {
			local = false
		}
		// A SET doesn't reach the lock connection, so with one the target
		// checks the value.
		if local && len(vcursor.Session().ShardSession()) == 0 && vcursor.Session().LockSession() == nil {
			// With no connection, the value reaches the connection the next
			// query reserves in its pre-queries, so it needs no RPC.
			svs.store(vcursor, localValue)
			return nil
		}
		// A targeted session's SET is evaluated once on the target shard, like
		// an untargeted one's, and the value is what the SET applies and the
		// session stores. The session replays the stored text as a connection
		// setting on every reserved connection, where an expression would be
		// re-evaluated each time and a subquery would read tables outside the
		// table ACL. sql_mode gets the same judgment as an untargeted one's:
		// constants were judged at plan time, and a non-constant expression
		// must not reach the session or the shard unjudged.
		//
		// The connection is reserved before the expression is evaluated, as
		// it was before the SET carried the expression itself: an expression
		// can depend on connection state, and the tablet refuses a lock
		// function such as get_lock() outside a reserved connection, so the
		// evaluation runs on the connection the SET is then applied to.
		// When the evaluation is refused, by the table ACL on a subquery or
		// by the sql_mode judgment, a session that was not reserved before
		// is unmarked again, unless a connection was reserved along the way:
		// the tablet reserves one before retrying a query it first refused
		// for lacking it, and a failed reservation is still recorded in the
		// session, so the mark must then stay with it.
		wasReserved := vcursor.Session().InReservedConn()
		vcursor.Session().NeedsReservedConn()
		storedValue := localValue
		if !local {
			value, err := svs.evaluateOnShard(ctx, vcursor, env, rss[0])
			if err != nil {
				if !wasReserved && len(vcursor.Session().ShardSession()) == 0 {
					vcursor.Session().ResetReservedConn()
				}
				return err
			}
			var buf strings.Builder
			value.EncodeSQL(&buf)
			storedValue = buf.String()
		}
		target := rss[0].Target
		// With no connection on the target, a set that changes the value goes
		// before the value is stored, and reserves one. Stored first, the
		// value would reach the tablet as a setting, and the tablet returns OK
		// for a set with settings without running it, so MySQL wouldn't check
		// the value. A value the session already holds sends nothing.
		if !hasShardSession(vcursor, target) && svs.changesStored(vcursor, storedValue) {
			return svs.sendThenStore(ctx, vcursor, rss[:1], env, storedValue)
		}
		// The value is stored before the set, so a transaction on the target
		// with no reserved connection gets it in its pre-queries. Storing
		// bumps the settings version, so the other reserved connections get
		// the value in their next catch-up.
		restore := vcursor.Session().SetSysVarToSend(svs.Name, storedValue, rss[:1])
		if restore == nil {
			// A value the session already holds still goes to the target's
			// reserved connection, as the targeted set always runs there,
			// since a procedure can leave the connection with another value.
			// In a transaction the target hasn't joined, it sends nothing,
			// so the target doesn't join the transaction for it.
			if !hasReservedConn(vcursor, target) || vcursor.Session().InTransaction() && !vcursor.Session().InTransactionOn(rss[:1]) {
				return nil
			}
			restore = func() {}
		}
		// The expression was evaluated on rss[0] only, so the set runs only
		// there.
		errs, _ := svs.execSetStatement(ctx, vcursor, rss[:1], env, storedValue)
		if err := vterrors.Aggregate(errs); err != nil {
			// The statement failed, so the session must not store its value,
			// unless a transaction with no reserved connection may hold it:
			// it can't be marked, as sendToConnections explains.
			if !mayHaveApplied(err) || !vcursor.Session().InTransactionWithoutReservedConn(rss[:1]) {
				restore()
			}
			// With no known outcome, the reserved connection may have applied
			// it anyway, so its next catch-up sends the session's value.
			if mayHaveApplied(err) {
				vcursor.Session().MarkSysVarUncertain(target, svs.Name)
			}
			return err
		}
		// A set that lost its connection is retried on a new reservation
		// with the session's settings, now including this value, and the
		// tablet returns OK for it without running it, and without a
		// reserved connection. So the set runs again before the value is
		// stored, as with no connection.
		if !hasShardSession(vcursor, target) {
			restore()
			return svs.sendThenStore(ctx, vcursor, rss[:1], env, storedValue)
		}
		return nil
	}
	changed, storedValue, err := svs.checkAndUpdateSysVar(ctx, vcursor, env)
	if err != nil || !changed {
		return err
	}
	rss := vcursor.Session().ShardSession()
	if len(rss) == 0 {
		svs.store(vcursor, storedValue)
		return nil
	}
	if svs.SupportSetVar && vcursor.CanUseSetVar() && sysvars.IsSafeSetVarValue(storedValue) {
		// A SET_VAR hint carries the value to a query with no reserved
		// connection. The reserved connections get the set, so MySQL checks
		// the value. A transaction with no reserved connection isn't reserved
		// for it. In a transaction, only the reserved connections already in
		// it get the set. The others catch up before their next query, so the
		// set doesn't join them to the transaction. When none is in it, the
		// first one joins it to check the value, as the probe's shard joined
		// it on main. The set writes no data, so it counts as a read
		// for a SINGLE transaction, as the probe does.
		rss = vcursor.Session().ReservedConnShards()
		if vcursor.Session().InTransaction() {
			if inTransaction := inTransaction(vcursor, rss); len(inTransaction) > 0 {
				rss = inTransaction
			} else if len(rss) > 0 {
				rss = rss[:1]
			}
		}
		if len(rss) == 0 {
			vcursor.Session().SetSysVar(svs.Name, storedValue)
			return nil
		}
		vcursor.Session().SetExecReadQuery(true)
		defer vcursor.Session().SetExecReadQuery(false)
		return svs.sendToConnections(ctx, vcursor, env, rss, storedValue, false)
	}
	return svs.sendToConnections(ctx, vcursor, env, rss, storedValue, true)
}

// sendToConnections stores the value and sends the set to the shard sessions,
// and returns MySQL's error when one refuses it. The send to every shard
// session is kept for one release, for a gRPC session that moves to an older
// vtgate during an upgrade, which doesn't bring a reserved connection up to
// the session's settings. After that, one connection would do: a transaction
// first, then the probe's shard, then any reserved connection. The lock
// connection doesn't get the set, since the lock heartbeat may be running on
// it. It catches up before its next lock function, which runs even when
// MySQL refuses the catch-up.
//
// The value is stored before the send, so a transaction with no reserved
// connection gets it in the pre-queries the tablet applies and tracks. A set
// outside them would stay on the connection when it goes back to the pool. A
// failed send restores the previous value. A connection that was behind may
// have applied the value in its catch-up before the set, so the restore
// marks it. When a shard session may hold the value, because its set
// succeeded or failed with an error that doesn't show MySQL refused it or
// the connection was lost, every shard session is marked. One whose own
// error shows MySQL refused the value holds the restored one, so it isn't,
// unless the value stays stored, as below.
//
// A transaction with no reserved connection can't be marked. The tablet
// applies the session's settings to it with each query, and a restored value
// that doesn't name the variable leaves it on the new one. So when such a
// transaction may hold the new value, the value stays stored, as it does
// when the send succeeds. The connections that accepted it hold it. Each
// other one gets it with its next query, or is marked under no transaction,
// so a 1766 in the transaction doesn't clear the mark, and MySQL refuses the
// value again until a corrective SET or the end of the transaction.
func (svs *SysVarReservedConn) sendToConnections(ctx context.Context, vcursor VCursor, env *evalengine.ExpressionEnv, rss []*srvtopo.ResolvedShard, storedValue string, needReservedConn bool) error {
	// In a transaction, a connection that hasn't joined it yet opens it
	// first, with the session's settings, as the set would carry a value
	// stored before it into the connection's catch-up ahead of the new
	// transaction, where MySQL may refuse it until the transaction ends. In
	// a reserved session, a value the session already holds comes here only
	// when the probe found that its connection holds another value, as a
	// procedure can leave it, so the set goes too. The probe compares a list
	// of flags with the connection's whole list, so a list that merges to
	// the stored one comes here too. In a transaction, such a set goes only
	// to the connections in it, so none joins the transaction for it.
	// Otherwise a value the session already holds sends nothing.
	changes := svs.changesStored(vcursor, storedValue)
	send := changes || vcursor.Session().InReservedConn()
	if !changes && vcursor.Session().InTransaction() {
		rss = inTransaction(vcursor, rss)
	}
	if send {
		if err := openTransactions(ctx, vcursor, rss); err != nil {
			return err
		}
	}
	restore := vcursor.Session().SetSysVarToSend(svs.Name, storedValue, rss)
	if needReservedConn {
		vcursor.Session().NeedsReservedConn()
	}
	if restore == nil && (!send || len(rss) == 0) {
		return nil
	}
	shardErrs, errsByShard := svs.execSetStatement(ctx, vcursor, rss, env, storedValue)
	shardErr := vterrors.Aggregate(shardErrs)
	if shardErr == nil {
		return nil
	}
	shardsMayHold := len(shardErrs) < len(rss) || slices.ContainsFunc(shardErrs, mayHaveApplied)
	kept := shardsMayHold && vcursor.Session().InTransactionWithoutReservedConn(rss)
	if !kept && restore != nil {
		restore()
	}
	if shardsMayHold {
		for i, rs := range rss {
			if !kept && errsByShard != nil && IsSettingRejection(errsByShard[i]) {
				continue
			}
			if kept {
				vcursor.Session().MarkSysVarKept(rs.Target, svs.Name)
			} else {
				vcursor.Session().MarkSysVarUncertain(rs.Target, svs.Name)
			}
		}
	}
	return shardErr
}

// changesStored reports whether storing value changes the session's value of
// the variable. It merges a list of flags as a reserved session stores it: it
// is reached only in a reserved session, in one the SET reserves before it
// stores the value, or with a list that starts over with the default command,
// which replaces the stored one either way.
func (svs *SysVarReservedConn) changesStored(vcursor VCursor, value string) bool {
	old, ok := vcursor.Session().GetSysVar(svs.Name)
	return !ok || sysvars.MergeFlags(svs.Name, old, value) != old
}

// sendThenStore runs a targeted set on rs, a target with no connection, and
// stores its value only after MySQL accepts it.
func (svs *SysVarReservedConn) sendThenStore(ctx context.Context, vcursor VCursor, rss []*srvtopo.ResolvedShard, env *evalengine.ExpressionEnv, value string) error {
	errs, _ := svs.execSetStatement(ctx, vcursor, rss, env, value)
	if err := vterrors.Aggregate(errs); err != nil {
		if mayHaveApplied(err) {
			vcursor.Session().MarkSysVarUncertain(rss[0].Target, svs.Name)
		}
		return err
	}
	vcursor.Session().SetSysVarToSend(svs.Name, value, rss)
	return nil
}

// openTransactions begins the session's transaction on each shard session on
// rss that hasn't joined it yet.
func openTransactions(ctx context.Context, vcursor VCursor, rss []*srvtopo.ResolvedShard) error {
	if !vcursor.Session().InTransaction() {
		return nil
	}
	var open []*srvtopo.ResolvedShard
	var queries []*querypb.BoundQuery
	for _, rs := range rss {
		if !vcursor.Session().InTransactionOn([]*srvtopo.ResolvedShard{rs}) {
			open = append(open, rs)
			queries = append(queries, &querypb.BoundQuery{Sql: "select 1 from dual"})
		}
	}
	if len(open) == 0 {
		return nil
	}
	_, errs := vcursor.ExecuteMultiShard(ctx, nil /*primitive*/, open, queries, false /*rollbackOnError*/, false /*canAutocommit*/, false /*fetchLastInsertID*/)
	return vterrors.Aggregate(errs)
}

// inTransaction returns the shard sessions on rss that have joined the
// session's transaction.
func inTransaction(vcursor VCursor, rss []*srvtopo.ResolvedShard) []*srvtopo.ResolvedShard {
	return slices.DeleteFunc(slices.Clone(rss), func(rs *srvtopo.ResolvedShard) bool {
		return !vcursor.Session().InTransactionOn([]*srvtopo.ResolvedShard{rs})
	})
}

// hasShardSession reports whether the session holds a connection on target:
// a reserved connection, or a transaction. A shard session whose transaction
// ended holds neither.
func hasShardSession(vcursor VCursor, target *querypb.Target) bool {
	rs := &srvtopo.ResolvedShard{Target: target}
	return vcursor.Session().InTransactionOn([]*srvtopo.ResolvedShard{rs}) || hasReservedConn(vcursor, target)
}

// hasReservedConn reports whether the session holds a reserved connection on
// target.
func hasReservedConn(vcursor VCursor, target *querypb.Target) bool {
	for _, rs := range vcursor.Session().ReservedConnShards() {
		if rs.Target.Keyspace == target.Keyspace && rs.Target.Shard == target.Shard && rs.Target.TabletType == target.TabletType {
			return true
		}
	}
	return false
}

// mayHaveApplied reports whether a set that failed with err may have applied
// its value: MySQL didn't refuse it, and the connection wasn't lost.
func mayHaveApplied(err error) bool {
	return !IsSettingRejection(err) && !WasConnectionClosed(err)
}

// evaluateOnShard evaluates a targeted SET's expression on the target shard and
// returns the value the SET applies and the session stores. sql_mode gets the
// judgment an untargeted SET's value gets, evaluated there.
func (svs *SysVarReservedConn) evaluateOnShard(ctx context.Context, vcursor VCursor, env *evalengine.ExpressionEnv, rs *srvtopo.ResolvedShard) (sqltypes.Value, error) {
	if svs.Name == "sql_mode" {
		qr, err := execShard(ctx, nil /*primitive*/, vcursor, sqlModeJudgmentQuery(svs.Expr), env.BindVars, rs, false /* rollbackOnError */, false /* canAutocommit */, false /*fetchLastInsertID*/)
		if err != nil {
			return sqltypes.Value{}, err
		}
		_, value, err := sqlModeChangedValue(qr)
		return value, err
	}
	qr, err := execShard(ctx, nil /*primitive*/, vcursor, fmt.Sprintf("select %s from dual", svs.Expr), env.BindVars, rs, false /* rollbackOnError */, false /* canAutocommit */, false /*fetchLastInsertID*/)
	if err != nil {
		return sqltypes.Value{}, err
	}
	if len(qr.Rows) != 1 || len(qr.Rows[0]) != 1 {
		return sqltypes.Value{}, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected result evaluating %s: %d rows", svs.Name, len(qr.Rows))
	}
	return qr.Rows[0][0], nil
}

// execSetStatement executes `set <name> = <value>` on the given shard sessions,
// and returns the error of each that failed. When vcursor can tell which
// shard each error came from, it also returns them aligned by index to rss.
func (svs *SysVarReservedConn) execSetStatement(ctx context.Context, vcursor VCursor, rss []*srvtopo.ResolvedShard, env *evalengine.ExpressionEnv, value string) (errs []error, errsByShard []error) {
	queries := make([]*querypb.BoundQuery, len(rss))
	for i := range rss {
		queries[i] = &querypb.BoundQuery{
			Sql:           fmt.Sprintf("set %s = %s", svs.Name, value),
			BindVariables: env.BindVars,
		}
	}
	if executor, ok := vcursor.(MultiShardErrorsExecutor); ok {
		_, errs, errsByShard = executor.ExecuteMultiShardWithShardErrors(ctx, nil /*primitive*/, rss, queries, false /*rollbackOnError*/, false /*canAutocommit*/, false /*fetchLastInsertID*/)
		return errs, errsByShard
	}
	_, errs = vcursor.ExecuteMultiShard(ctx, nil /*primitive*/, rss, queries, false /*rollbackOnError*/, false /*canAutocommit*/, false /*fetchLastInsertID*/)
	return errs, nil
}

// checkAndUpdateSysVar evaluates the assignment, on a shard unless vtgate
// decides it. It returns whether the SET goes on to store and send the
// value, and the value to store.
func (svs *SysVarReservedConn) checkAndUpdateSysVar(ctx context.Context, vcursor VCursor, res *evalengine.ExpressionEnv) (changed bool, storedValue string, err error) {
	// A session with no reserved connection carries its settings in
	// SET_VAR hints, which the probe doesn't carry, so the probe would read
	// the connection's own value instead of the session's.
	localValue, local, err := svs.evaluateLocally(vcursor, res)
	if err != nil {
		return false, "", err
	}
	if local && !vcursor.Session().InReservedConn() {
		return true, localValue, nil
	}
	sysVarExprValidationQuery := fmt.Sprintf("select %s from dual where @@%s != %s", svs.Expr, svs.Name, svs.Expr)
	if svs.Name == "sql_mode" {
		sysVarExprValidationQuery = sqlModeJudgmentQuery(svs.Expr)
	}
	rss, _, err := vcursor.ResolveDestinations(ctx, svs.Keyspace.Name, nil, []key.ShardDestination{key.DestinationKeyspaceID{0}})
	if err != nil {
		return false, "", err
	}
	// The probe writes no data. When the value goes through a SET_VAR hint,
	// the set that follows counts as a read, so the probe counts as a read
	// for a SINGLE transaction too. Otherwise the set counts as a write, and
	// the probe stays a write, so a SINGLE transaction the set would make
	// cross-shard fails here, before anything is reserved or sent, as on main.
	if svs.SupportSetVar && vcursor.CanUseSetVar() && sysvars.IsSafeSetVarValue(svs.Expr) {
		vcursor.Session().SetExecReadQuery(true)
		defer vcursor.Session().SetExecReadQuery(false)
	}
	qr, err := execShard(ctx, nil /*primitive*/, vcursor, sysVarExprValidationQuery, res.BindVars, rss[0], false /* rollbackOnError */, false /* canAutocommit */, false /*fetchLastInsertID*/)
	// A reserved connection runs the probe after a refused catch-up. With
	// none on the probe's shard, the tablet applies the session's settings
	// to the probe, and MySQL refuses every query there while it refuses a
	// stored value. When select 1 fails there with the same error, the
	// settings failed the probe and not the value, so the value is decided
	// in vtgate, and a corrective SET goes through.
	if err != nil && local && IsSettingRejection(err) && (!hasShardSession(vcursor, rss[0].Target) || vcursor.Session().InTransactionWithoutReservedConn(rss[:1])) {
		_, checkErr := execShard(ctx, nil /*primitive*/, vcursor, "select 1 from dual", nil, rss[0], false /* rollbackOnError */, false /* canAutocommit */, false /*fetchLastInsertID*/)
		if checkErr != nil && SettingErrorCode(checkErr) == SettingErrorCode(err) {
			return svs.changesStored(vcursor, localValue), localValue, nil
		}
	}
	if err != nil {
		return false, "", err
	}
	var value sqltypes.Value
	if svs.Name == "sql_mode" {
		// the judgment query always returns one row; the judgment decides whether
		// the value changed, and a malformed result is an error rather than "no change"
		changed, value, err = sqlModeChangedValue(qr)
		if err != nil {
			return false, "", err
		}
	} else {
		changed = len(qr.Rows) > 0
		if changed {
			value = qr.Rows[0][0]
		}
	}
	// The probe compares @@name with the value under MySQL's comparison
	// rules, not the rules MySQL applies when it sets the variable. A
	// connection that holds the session's value of the variable decides the
	// change. One that doesn't may hold an old value, so a value the session
	// stores is judged against the stored one. A stored value with no
	// version may be missing on another connection, so outside a
	// transaction it is sent.
	_, stored := vcursor.Session().GetSysVar(svs.Name)
	behind := stored && !vcursor.Session().HoldsSetting(rss[0], svs.Name)
	resend := stored && !vcursor.Session().SysVarVersioned(svs.Name) && !vcursor.Session().InTransaction()
	if !behind && !resend {
		if !changed {
			return false, "", nil
		}
		var buf strings.Builder
		value.EncodeSQL(&buf)
		return true, buf.String(), nil
	}
	if !changed && svs.Name != "sql_mode" {
		// the probe returns no row when the connection holds the value
		value, err = svs.evaluateOnShard(ctx, vcursor, res, rss[0])
		if err != nil {
			return false, "", err
		}
	}
	if value.IsNull() {
		return false, "", nil
	}
	var buf strings.Builder
	value.EncodeSQL(&buf)
	return resend || svs.changesStored(vcursor, buf.String()), buf.String(), nil
}

// evaluateLocally evaluates Value in vtgate when the session already stores
// the variable, encoded as the probe encodes MySQL's result, and reports
// whether it did. MySQL counts some values with other text as equal, such as
// 'off' and 0, so other text doesn't mean a change. A NULL value goes to the
// probe, which stores nothing for it.
func (svs *SysVarReservedConn) evaluateLocally(vcursor VCursor, env *evalengine.ExpressionEnv) (storedValue string, ok bool, err error) {
	if svs.Value == nil {
		return "", false, nil
	}
	// A stored value with no version may be missing on a connection, so the
	// probe judges the value against one, as on main.
	if _, stored := vcursor.Session().GetSysVar(svs.Name); !stored || !vcursor.Session().SysVarVersioned(svs.Name) {
		return "", false, nil
	}
	res, err := env.Evaluate(svs.Value)
	if err != nil {
		return "", false, err
	}
	value := res.Value(vcursor.ConnCollation())
	if value.IsNull() {
		return "", false, nil
	}
	var buf strings.Builder
	value.EncodeSQL(&buf)
	return buf.String(), true, nil
}

// store stores the value in the session, and marks the session reserved when
// a SET_VAR hint cannot carry it.
func (svs *SysVarReservedConn) store(vcursor VCursor, storedValue string) {
	vcursor.Session().SetSysVar(svs.Name, storedValue)

	// If the condition below is true, we want to use reserved connection instead of SET_VAR query hint.
	// MySQL supports SET_VAR only in MySQL80 and for a limited set of system variables, and the
	// hint cannot carry a value that would terminate the comment it lives in.
	if !svs.SupportSetVar || !vcursor.CanUseSetVar() || !sysvars.IsSafeSetVarValue(storedValue) {
		vcursor.Session().NeedsReservedConn()
	}
}

// sqlModeJudgmentQuery selects the session's current sql_mode alongside the assigned
// expression's value, for sqlModeChangedValue to judge.
func sqlModeJudgmentQuery(expr string) string {
	return fmt.Sprintf("select @@sql_mode orig, %s new", expr)
}

// sqlModeChangedValue reports whether the sql_mode assignment changes the session's
// current value, after validating the assigned value the way MySQL validates a SET (see
// sqlmode.Validate). Validation runs before the change detection, so an invalid or
// unsupported value is rejected even when the assignment would not change the value —
// name lists, numeric bitmasks, and combination modes like ANSI included.
func sqlModeChangedValue(qr *sqltypes.Result) (bool, sqltypes.Value, error) {
	if len(qr.Fields) != 2 || len(qr.Rows) != 1 || len(qr.Rows[0]) != 2 {
		// the verification query selects exactly two columns of one row; anything else
		// means the value cannot be judged, which must fail rather than pass as "no change"
		return false, sqltypes.Value{}, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected result reading sql_mode: %d fields, %d rows", len(qr.Fields), len(qr.Rows))
	}
	newMode, err := sqlmode.Validate(qr.Rows[0][1])
	if err != nil {
		return false, sqltypes.Value{}, err
	}
	orig, err := sqlmode.Parse(qr.Rows[0][0].ToString())
	if err != nil {
		// The backend reported a value these semantics cannot parse; treat the
		// assignment as a change and let the backend judge it.
		return true, qr.Rows[0][1], nil
	}
	return orig.Expand() != newMode, qr.Rows[0][1], nil
}

var _ SetOp = (*SysVarSetAware)(nil)

// MarshalJSON marshals all the json
func (svss *SysVarSetAware) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type string
		Name string
		Expr string
	}{
		Type: "SysVarAware",
		Name: svss.Name,
		Expr: sqlparser.String(svss.Expr),
	})
}

// Execute implements the SetOp interface method
func (svss *SysVarSetAware) Execute(ctx context.Context, vcursor VCursor, env *evalengine.ExpressionEnv) error {
	var err error
	switch svss.Name {
	case sysvars.Autocommit.Name:
		err = svss.setBoolSysVar(ctx, env, vcursor.Session().SetAutocommit)
	case sysvars.ClientFoundRows.Name:
		err = svss.setBoolSysVar(ctx, env, vcursor.Session().SetClientFoundRows)
	case sysvars.SkipQueryPlanCache.Name:
		err = svss.setBoolSysVar(ctx, env, vcursor.Session().SetSkipQueryPlanCache)
	case sysvars.TxReadOnly.Name,
		sysvars.TransactionReadOnly.Name:
		// TODO (4127): This is a dangerous NOP.
		noop := func(context.Context, bool) error { return nil }
		err = svss.setBoolSysVar(ctx, env, noop)
	case sysvars.SQLSelectLimit.Name:
		intValue, err := svss.evalAsInt64(env, vcursor)
		if err != nil {
			return err
		}
		vcursor.Session().SetSQLSelectLimit(intValue) //nolint:errcheck
	case sysvars.TransactionMode.Name:
		str, err := svss.evalAsString(env, vcursor)
		if err != nil {
			return err
		}
		out, ok := vtgatepb.TransactionMode_value[strings.ToUpper(str)]
		if !ok {
			return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongValueForVar, "invalid transaction_mode: %s", str)
		}
		vcursor.Session().SetTransactionMode(vtgatepb.TransactionMode(out))
	case sysvars.Workload.Name:
		str, err := svss.evalAsString(env, vcursor)
		if err != nil {
			return err
		}
		out, ok := querypb.ExecuteOptions_Workload_value[strings.ToUpper(str)]
		if !ok {
			return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongValueForVar, "invalid workload: %s", str)
		}
		vcursor.Session().SetWorkload(querypb.ExecuteOptions_Workload(out))
	case sysvars.DDLStrategy.Name:
		str, err := svss.evalAsString(env, vcursor)
		if err != nil {
			return err
		}
		if _, err := schema.ParseDDLStrategy(str); err != nil {
			return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongValueForVar, "invalid DDL strategy: %s", str)
		}
		vcursor.Session().SetDDLStrategy(str)
	case sysvars.MigrationContext.Name:
		str, err := svss.evalAsString(env, vcursor)
		if err != nil {
			return err
		}
		if err := schema.ValidateMigrationContext(str); err != nil {
			return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongValueForVar, "invalid migration_context: %s", str)
		}
		vcursor.Session().SetMigrationContext(str)
	case sysvars.QueryTimeout.Name:
		queryTimeout, err := svss.evalAsInt64(env, vcursor)
		if err != nil {
			return err
		}
		vcursor.Session().SetQueryTimeout(queryTimeout)
	case sysvars.TransactionTimeout.Name:
		transactionTimeout, err := svss.evalAsInt64(env, vcursor)
		if err != nil {
			return err
		}
		vcursor.Session().SetTransactionTimeout(transactionTimeout)
	case sysvars.SessionEnableSystemSettings.Name:
		err = svss.setBoolSysVar(ctx, env, vcursor.Session().SetSessionEnableSystemSettings)
	case sysvars.Charset.Name, sysvars.Names.Name:
		str, err := svss.evalAsString(env, vcursor)
		if err != nil {
			return err
		}
		switch strings.ToLower(str) {
		case "", "utf8", "utf8mb4", "latin1", "default":
			// do nothing
			break
		default:
			return vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "charset/name %v is not supported", str)
		}
	case sysvars.ReadAfterWriteGTID.Name:
		str, err := svss.evalAsString(env, vcursor)
		if err != nil {
			return err
		}
		vcursor.Session().SetReadAfterWriteGTID(str)
	case sysvars.ReadAfterWriteTimeOut.Name:
		val, err := svss.evalAsFloat(env, vcursor)
		if err != nil {
			return err
		}
		vcursor.Session().SetReadAfterWriteTimeout(val)
	case sysvars.SessionTrackGTIDs.Name:
		str, err := svss.evalAsString(env, vcursor)
		if err != nil {
			return err
		}
		switch strings.ToLower(str) {
		case "off":
			vcursor.Session().SetSessionTrackGTIDs(false)
		case "own_gtid":
			vcursor.Session().SetSessionTrackGTIDs(true)
		default:
			return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongValueForVar, "variable 'session_track_gtids' can't be set to the value of '%s'", str)
		}
	default:
		return vterrors.NewErrorf(vtrpcpb.Code_NOT_FOUND, vterrors.UnknownSystemVariable, "unknown system variable '%s'", svss.Name)
	}

	return err
}

func (svss *SysVarSetAware) evalAsInt64(env *evalengine.ExpressionEnv, vcursor VCursor) (int64, error) {
	value, err := env.Evaluate(svss.Expr)
	if err != nil {
		return 0, err
	}

	v := value.Value(vcursor.ConnCollation())
	if !v.IsIntegral() {
		return 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongTypeForVar, "incorrect argument type to variable '%s': %s", svss.Name, v.Type().String())
	}
	intValue, err := v.ToInt64()
	if err != nil {
		return 0, err
	}
	return intValue, nil
}

func (svss *SysVarSetAware) evalAsFloat(env *evalengine.ExpressionEnv, vcursor VCursor) (float64, error) {
	value, err := env.Evaluate(svss.Expr)
	if err != nil {
		return 0, err
	}

	v := value.Value(vcursor.ConnCollation())
	floatValue, err := v.ToFloat64()
	if err != nil {
		return 0, vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongTypeForVar, "incorrect argument type to variable '%s': %s", svss.Name, v.Type().String())
	}
	return floatValue, nil
}

func (svss *SysVarSetAware) evalAsString(env *evalengine.ExpressionEnv, vcursor VCursor) (string, error) {
	value, err := env.Evaluate(svss.Expr)
	if err != nil {
		return "", err
	}
	v := value.Value(vcursor.ConnCollation())
	if !v.IsText() && !v.IsBinary() {
		return "", vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongTypeForVar, "incorrect argument type to variable '%s': %s", svss.Name, v.Type().String())
	}

	return v.ToString(), nil
}

func (svss *SysVarSetAware) setBoolSysVar(ctx context.Context, env *evalengine.ExpressionEnv, setter func(context.Context, bool) error) error {
	value, err := env.Evaluate(svss.Expr)
	if err != nil {
		return err
	}
	boolValue, err := value.ToBooleanStrict()
	if err != nil {
		return vterrors.NewErrorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongValueForVar, "variable '%s' can't be set to the value: %s", svss.Name, err.Error())
	}
	return setter(ctx, boolValue)
}

// VariableName implements the SetOp interface method
func (svss *SysVarSetAware) VariableName() string {
	return svss.Name
}

var _ SetOp = (*VitessMetadata)(nil)

func (v *VitessMetadata) Execute(ctx context.Context, vcursor VCursor, env *evalengine.ExpressionEnv) error {
	return vcursor.SetExec(ctx, v.Name, v.Value)
}

func (v *VitessMetadata) VariableName() string {
	return v.Name
}
