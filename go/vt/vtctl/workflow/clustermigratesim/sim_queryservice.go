/*
Copyright 2026 The Vitess Authors.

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

package clustermigratesim

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

type stagedSQLOp struct {
	op      RowOp
	table   string
	rowID   int64
	payload string
}

// SimTabletQueryService adapts a SimTablet into a real queryservice.QueryService
// so real vtgate.Executor, TabletGateway, peerGateway, SafeSession, and
// buffer.Buffer execute real SQL statements and multi-statement transactions
// directly against simulated tablets.
type SimTabletQueryService struct {
	*sandboxconn.SandboxConn

	tablet   *SimTablet
	parser   *sqlparser.Parser
	onCommit func(ops []stagedSQLOp)

	txMu      sync.Mutex
	nextTxID  atomic.Int64
	activeTxs map[int64][]stagedSQLOp
}

func newSimTabletQueryService(t *SimTablet, onCommit func(ops []stagedSQLOp)) *SimTabletQueryService {
	qs := &SimTabletQueryService{
		SandboxConn: sandboxconn.NewSandboxConn(t.Tablet),
		tablet:      t,
		parser:      sqlparser.NewTestParser(),
		onCommit:    onCommit,
		activeTxs:   make(map[int64][]stagedSQLOp),
	}
	qs.nextTxID.Store(1000)
	return qs
}

func (q *SimTabletQueryService) Begin(
	_ context.Context,
	_ queryservice.Session,
	target *querypb.Target,
	_ *querypb.ExecuteOptions,
) (queryservice.TransactionState, error) {
	if target != nil && target.TabletType == topodatapb.TabletType_PRIMARY {
		if err := q.tablet.checkNotDemoted(); err != nil {
			return queryservice.TransactionState{}, err
		}
	}
	txID := q.nextTxID.Add(1)
	q.txMu.Lock()
	q.activeTxs[txID] = nil
	q.txMu.Unlock()
	return queryservice.TransactionState{
		TransactionID: txID,
		TabletAlias:   q.tablet.Tablet.Alias,
	}, nil
}

func (q *SimTabletQueryService) BeginExecute(
	ctx context.Context,
	session queryservice.Session,
	target *querypb.Target,
	_ []string,
	query string,
	bindVars map[string]*querypb.BindVariable,
	reservedID int64,
	options *querypb.ExecuteOptions,
) (queryservice.TransactionState, *sqltypes.Result, error) {
	state, err := q.Begin(ctx, session, target, options)
	if err != nil {
		return queryservice.TransactionState{}, nil, err
	}
	res, err := q.Execute(ctx, session, target, query, bindVars, state.TransactionID, reservedID, options)
	if err != nil {
		_, _ = q.Rollback(ctx, target, state.TransactionID)
		return queryservice.TransactionState{}, nil, err
	}
	return state, res, nil
}

func (q *SimTabletQueryService) Execute(
	_ context.Context,
	_ queryservice.Session,
	target *querypb.Target,
	query string,
	bindVars map[string]*querypb.BindVariable,
	transactionID int64,
	_ int64,
	_ *querypb.ExecuteOptions,
) (*sqltypes.Result, error) {
	stmt, err := q.parser.Parse(query)
	if err != nil {
		return nil, vterrors.Wrapf(err, "sim_qs: parse failed for %q", query)
	}
	isPrimary := target == nil || target.TabletType == topodatapb.TabletType_PRIMARY

	switch s := stmt.(type) {
	case *sqlparser.Insert:
		return q.execInsert(s, bindVars, transactionID, isPrimary)
	case *sqlparser.Update:
		return q.execUpdate(s, bindVars, transactionID, isPrimary)
	case *sqlparser.Delete:
		return q.execDelete(s, bindVars, transactionID, isPrimary)
	case *sqlparser.Select:
		return q.execSelect(s, bindVars, transactionID, isPrimary)
	default:
		return &sqltypes.Result{}, nil
	}
}

func (q *SimTabletQueryService) Commit(_ context.Context, _ *querypb.Target, transactionID int64) (int64, error) {
	q.txMu.Lock()
	ops, ok := q.activeTxs[transactionID]
	delete(q.activeTxs, transactionID)
	q.txMu.Unlock()
	if !ok {
		return 0, nil
	}
	if len(ops) == 0 {
		return 0, nil
	}

	q.tablet.mu.Lock()
	if q.tablet.demoted {
		q.tablet.mu.Unlock()
		return 0, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"sim: tablet %s on %s/%s is demoted (not primary)", q.tablet.Tablet.Hostname, q.tablet.Cluster, q.tablet.Shard)
	}
	// Apply all staged statements atomically into the tablet and binlog.
	for _, op := range ops {
		if err := q.tablet.commitLocked(op.op, op.table, op.rowID, op.payload, false); err != nil {
			q.tablet.mu.Unlock()
			return 0, err
		}
	}
	q.tablet.mu.Unlock()

	if q.onCommit != nil {
		q.onCommit(ops)
	}
	return 0, nil
}

func (q *SimTabletQueryService) Rollback(_ context.Context, _ *querypb.Target, transactionID int64) (int64, error) {
	q.txMu.Lock()
	delete(q.activeTxs, transactionID)
	q.txMu.Unlock()
	return 0, nil
}

func (q *SimTabletQueryService) checkTableWritable(table string, isPrimary bool) error {
	q.tablet.mu.Lock()
	defer q.tablet.mu.Unlock()
	if !isPrimary || q.tablet.demoted {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"sim: tablet %s on %s/%s is not writable primary", q.tablet.Tablet.Hostname, q.tablet.Cluster, q.tablet.Shard)
	}
	if q.tablet.tabletDenied[table] {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"target: %s.%s.primary: disallowed due to rule: enforce denied tables (table=%s)", q.tablet.Keyspace, q.tablet.Shard, table)
	}
	if _, ok := q.tablet.tables[table]; !ok {
		return vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "table %s does not exist on %s/%s", table, q.tablet.Cluster, q.tablet.Shard)
	}
	return nil
}

func (q *SimTabletQueryService) applyOrStage(transactionID int64, ops []stagedSQLOp) error {
	if transactionID != 0 {
		q.txMu.Lock()
		q.activeTxs[transactionID] = append(q.activeTxs[transactionID], ops...)
		q.txMu.Unlock()
		return nil
	}
	q.tablet.mu.Lock()
	if q.tablet.demoted {
		q.tablet.mu.Unlock()
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"sim: tablet %s on %s/%s is demoted (not primary)", q.tablet.Tablet.Hostname, q.tablet.Cluster, q.tablet.Shard)
	}
	for _, op := range ops {
		if q.tablet.tabletDenied[op.table] {
			q.tablet.mu.Unlock()
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"target: %s.%s.primary: disallowed due to rule: enforce denied tables (table=%s)", q.tablet.Keyspace, q.tablet.Shard, op.table)
		}
		if err := q.tablet.commitLocked(op.op, op.table, op.rowID, op.payload, false); err != nil {
			q.tablet.mu.Unlock()
			return err
		}
	}
	q.tablet.mu.Unlock()
	if q.onCommit != nil {
		q.onCommit(ops)
	}
	return nil
}

func (q *SimTabletQueryService) execInsert(ins *sqlparser.Insert, bv map[string]*querypb.BindVariable, txID int64, isPrimary bool) (*sqltypes.Result, error) {
	tbl := sqlparser.GetTableName(ins.Table.Expr).String()
	if err := q.checkTableWritable(tbl, isPrimary); err != nil {
		return nil, err
	}
	rows, ok := ins.Rows.(sqlparser.Values)
	if !ok {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "sim_qs: unsupported insert rows %T", ins.Rows)
	}
	idIdx, payloadIdx := 0, 1
	for i, col := range ins.Columns {
		switch col.Lowered() {
		case "id":
			idIdx = i
		case "payload":
			payloadIdx = i
		}
	}
	ops := make([]stagedSQLOp, 0, len(rows))
	for _, tuple := range rows {
		if idIdx >= len(tuple) || payloadIdx >= len(tuple) {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "sim_qs: insert tuple missing columns")
		}
		idVal, err := evalIntExpr(tuple[idIdx], bv)
		if err != nil {
			return nil, err
		}
		payloadVal, err := evalStringExpr(tuple[payloadIdx], bv)
		if err != nil {
			return nil, err
		}
		ops = append(ops, stagedSQLOp{
			op:      RowOpInsert,
			table:   tbl,
			rowID:   idVal,
			payload: payloadVal,
		})
	}
	if err := q.applyOrStage(txID, ops); err != nil {
		return nil, err
	}
	return &sqltypes.Result{RowsAffected: uint64(len(ops))}, nil
}

func (q *SimTabletQueryService) execUpdate(upd *sqlparser.Update, bv map[string]*querypb.BindVariable, txID int64, isPrimary bool) (*sqltypes.Result, error) {
	tbl := extractSimpleTableName(upd.TableExprs)
	if err := q.checkTableWritable(tbl, isPrimary); err != nil {
		return nil, err
	}
	rowID, hasID, err := extractWhereID(upd.Where, bv)
	if err != nil || !hasID {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "sim_qs: update requires WHERE id = ...")
	}
	var payload string
	for _, expr := range upd.Exprs {
		if expr.Name.Name.Lowered() == "payload" {
			payload, err = evalStringExpr(expr.Expr, bv)
			if err != nil {
				return nil, err
			}
		}
	}
	op := stagedSQLOp{op: RowOpUpdate, table: tbl, rowID: rowID, payload: payload}
	if err := q.applyOrStage(txID, []stagedSQLOp{op}); err != nil {
		return nil, err
	}
	return &sqltypes.Result{RowsAffected: 1}, nil
}

func (q *SimTabletQueryService) execDelete(del *sqlparser.Delete, bv map[string]*querypb.BindVariable, txID int64, isPrimary bool) (*sqltypes.Result, error) {
	tbl := extractSimpleTableName(del.TableExprs)
	if err := q.checkTableWritable(tbl, isPrimary); err != nil {
		return nil, err
	}
	rowID, hasID, err := extractWhereID(del.Where, bv)
	if err != nil || !hasID {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "sim_qs: delete requires WHERE id = ...")
	}
	op := stagedSQLOp{op: RowOpDelete, table: tbl, rowID: rowID}
	if err := q.applyOrStage(txID, []stagedSQLOp{op}); err != nil {
		return nil, err
	}
	return &sqltypes.Result{RowsAffected: 1}, nil
}

func (q *SimTabletQueryService) execSelect(sel *sqlparser.Select, bv map[string]*querypb.BindVariable, txID int64, isPrimary bool) (*sqltypes.Result, error) {
	tbl := extractSimpleTableName(sel.From)
	if tbl == "" {
		// e.g. SELECT 1
		return sqltypes.MakeTestResult(sqltypes.MakeTestFields("1", "int64"), "1"), nil
	}
	rowID, hasID, err := extractWhereID(sel.Where, bv)
	if err != nil {
		return nil, err
	}

	fields := sqltypes.MakeTestFields("id|payload", "int64|varchar")
	if hasID {
		// Read-your-own-writes inside an open transaction first.
		if txID != 0 {
			q.txMu.Lock()
			staged := append([]stagedSQLOp(nil), q.activeTxs[txID]...)
			q.txMu.Unlock()
			for _, s := range slices.Backward(staged) {
				if s.table == tbl && s.rowID == rowID {
					if s.op == RowOpDelete {
						return &sqltypes.Result{Fields: fields}, nil
					}
					return &sqltypes.Result{
						Fields: fields,
						Rows: [][]sqltypes.Value{{
							sqltypes.NewInt64(rowID),
							sqltypes.NewVarChar(s.payload),
						}},
					}, nil
				}
			}
		}
		val, exists, rErr := q.tablet.ReadRow(tbl, rowID, isPrimary)
		if rErr != nil {
			return nil, rErr
		}
		if !exists {
			return &sqltypes.Result{Fields: fields}, nil
		}
		return &sqltypes.Result{
			Fields: fields,
			Rows: [][]sqltypes.Value{{
				sqltypes.NewInt64(rowID),
				sqltypes.NewVarChar(val),
			}},
		}, nil
	}

	// Scatter SELECT id, payload FROM <table>
	q.tablet.mu.Lock()
	if isPrimary {
		if q.tablet.demoted {
			q.tablet.mu.Unlock()
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "sim: tablet demoted")
		}
		if q.tablet.tabletDenied[tbl] {
			q.tablet.mu.Unlock()
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"target: %s.%s.primary: disallowed due to rule: enforce denied tables (table=%s)", q.tablet.Keyspace, q.tablet.Shard, tbl)
		}
	}
	tObj, ok := q.tablet.tables[tbl]
	if !ok {
		q.tablet.mu.Unlock()
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "table %s does not exist", tbl)
	}
	ids := make([]int64, 0, len(tObj.Rows))
	for id := range tObj.Rows {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	rows := make([][]sqltypes.Value, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, []sqltypes.Value{
			sqltypes.NewInt64(id),
			sqltypes.NewVarChar(tObj.Rows[id]),
		})
	}
	q.tablet.mu.Unlock()
	return &sqltypes.Result{Fields: fields, Rows: rows}, nil
}

func extractSimpleTableName(exprs sqlparser.TableExprs) string {
	for _, te := range exprs {
		if aliased, ok := te.(*sqlparser.AliasedTableExpr); ok {
			if tn, ok := aliased.Expr.(sqlparser.TableName); ok {
				return tn.Name.String()
			}
		}
	}
	return ""
}

func extractWhereID(where *sqlparser.Where, bv map[string]*querypb.BindVariable) (int64, bool, error) {
	if where == nil || where.Expr == nil {
		return 0, false, nil
	}
	return findIDComparison(where.Expr, bv)
}

func findIDComparison(expr sqlparser.Expr, bv map[string]*querypb.BindVariable) (int64, bool, error) {
	switch e := expr.(type) {
	case *sqlparser.ComparisonExpr:
		if e.Operator == sqlparser.EqualOp {
			if col, ok := e.Left.(*sqlparser.ColName); ok && col.Name.Lowered() == "id" {
				v, err := evalIntExpr(e.Right, bv)
				return v, err == nil, err
			}
		}
	case *sqlparser.AndExpr:
		if v, ok, err := findIDComparison(e.Left, bv); ok || err != nil {
			return v, ok, err
		}
		return findIDComparison(e.Right, bv)
	}
	return 0, false, nil
}

func evalIntExpr(expr sqlparser.Expr, bv map[string]*querypb.BindVariable) (int64, error) {
	switch v := expr.(type) {
	case *sqlparser.Literal:
		return strconv.ParseInt(v.Val, 10, 64)
	case *sqlparser.Argument:
		name := v.Name
		if len(name) > 0 && name[0] == ':' {
			name = name[1:]
		}
		b, ok := bv[name]
		if !ok {
			return 0, fmt.Errorf("sim_qs: missing bind var %q", name)
		}
		val, err := sqltypes.BindVariableToValue(b)
		if err != nil {
			return 0, err
		}
		return val.ToInt64()
	default:
		return 0, fmt.Errorf("sim_qs: unsupported int expr %T (%s)", expr, sqlparser.String(expr))
	}
}

func evalStringExpr(expr sqlparser.Expr, bv map[string]*querypb.BindVariable) (string, error) {
	switch v := expr.(type) {
	case *sqlparser.Literal:
		return v.Val, nil
	case *sqlparser.Argument:
		name := v.Name
		if len(name) > 0 && name[0] == ':' {
			name = name[1:]
		}
		b, ok := bv[name]
		if !ok {
			return "", fmt.Errorf("sim_qs: missing bind var %q", name)
		}
		val, err := sqltypes.BindVariableToValue(b)
		if err != nil {
			return "", err
		}
		return val.ToString(), nil
	default:
		return "", fmt.Errorf("sim_qs: unsupported string expr %T (%s)", expr, sqlparser.String(expr))
	}
}
