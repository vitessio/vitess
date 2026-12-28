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

// Package sandboxconn provides a fake QueryService implementation for tests.
// It can return real results, and simulate error cases.
package sandboxconn

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
)

// SandboxConn satisfies the QueryService interface
type SandboxConn struct {
	tablet *topodatapb.Tablet

	// These errors work for all functions.
	MustFailCodes map[vtrpcpb.Code]int

	// ServingKeyspaces is a list of serving keyspaces
	ServingKeyspaces []string

	// These errors are triggered only for specific functions.
	// For now these are just for the 2PC functions.
	MustFailPrepare              int
	MustFailCommitPrepared       int
	MustFailRollbackPrepared     int
	MustFailCreateTransaction    int
	MustFailStartCommit          int
	MustFailStartCommitUncertain int
	MustFailSetRollback          int
	MustFailConcludeTransaction  int
	// MustFailExecute is keyed by the statement type and stores the number
	// of times to fail when it sees that statement type.
	// Once, exhausted it will start returning non-error response.
	MustFailExecute map[sqlparser.StatementType]int

	// These Count vars report how often the corresponding
	// functions were called.
	ExecCount                   atomic.Int64
	BeginCount                  atomic.Int64
	CommitCount                 atomic.Int64
	RollbackCount               atomic.Int64
	AsTransactionCount          atomic.Int64
	PrepareCount                atomic.Int64
	CommitPreparedCount         atomic.Int64
	RollbackPreparedCount       atomic.Int64
	CreateTransactionCount      atomic.Int64
	StartCommitCount            atomic.Int64
	SetRollbackCount            atomic.Int64
	ConcludeTransactionCount    atomic.Int64
	ReadTransactionCount        atomic.Int64
	UnresolvedTransactionsCount atomic.Int64
	ReserveCount                atomic.Int64
	ReleaseCount                atomic.Int64
	GetSchemaCount              atomic.Int64
	ExecDelayResponse           time.Duration
	GetSchemaDelayResponse      time.Duration

	queriesRequireLocking bool
	queriesMu             sync.Mutex
	// Queries stores the non-batch requests received.
	Queries []*querypb.BoundQuery

	// BatchQueries stores the batch requests received
	// Each batch request is inlined as a slice of Queries.
	BatchQueries [][]*querypb.BoundQuery

	// Options stores the options received by all calls.
	Options []*querypb.ExecuteOptions

	// results specifies the results to be returned.
	// They're consumed as results are returned. If there are
	// no results left, SingleRowResult is returned.
	results []*sqltypes.Result

	// ReadTransactionResults is used for returning results for ReadTransaction.
	ReadTransactionResults []*querypb.TransactionMetadata

	// UnresolvedTransactionsResult is used for returning results for UnresolvedTransactions.
	UnresolvedTransactionsResult []*querypb.TransactionMetadata

	MessageIDs []*querypb.Value

	// vstream expectations.
	StartPos          string
	vstreamEventsMu   sync.Mutex // protects VStreamEvents and VStreamErrors
	VStreamEvents     [][]*binlogdatapb.VEvent
	VStreamErrors     []error
	VStreamCh         chan *binlogdatapb.VEvent
	VStreamEventDelay time.Duration // Any sleep that should be introduced before each event is streamed
	// VStreamRequests records every VStreamRequest received by VStream so tests can inspect
	// what was sent to the tablet (e.g. Options.NoTimeouts).
	VStreamRequests []*binlogdatapb.VStreamRequest

	// BinlogDump expectations.
	BinlogDumpResponses []*binlogdatapb.BinlogDumpResponse
	BinlogDumpError     error

	// transaction id generator
	TransactionID atomic.Int64

	// reserve id generator
	ReserveID atomic.Int64

	mapMu     sync.Mutex // protects the map txIDToRID
	txIDToRID map[int64]int64

	sExecMu sync.Mutex
	execMu  sync.Mutex

	// this error will only happen once
	EphemeralShardErr error

	// SQLErrors maps a statement to the errors Execute returns for it, one
	// per call, in order. A nil error, or none left, runs it as usual.
	SQLErrors map[string][]error

	// SettingsPool makes the Reserve calls return no reserved ID, as a
	// tablet does when it runs the query on its settings pool or on the
	// connection of a transaction the session already has open.
	SettingsPool bool

	// KeepAliveGoneIDs, when set, makes a reserved-connection keepalive touch
	// report the listed reserved ids as gone (as the real tablet would when a
	// reserved connection no longer exists).
	KeepAliveGoneIDs map[int64]bool

	// KeepAliveBatches records the reserved ids of every keepalive touch this
	// connection received, one entry per touch, so tests can assert on what
	// the vtgate sweeper sent (the signal travels in the context, not in the
	// recorded ExecuteOptions).
	KeepAliveBatches [][]int64

	// ExecuteReservedIDs records the reservedID parameter of every Execute
	// call, in order, so tests can assert which calls ran on a reserved
	// connection.
	ExecuteReservedIDs []int64

	// KeepAliveUnsupported, when set, makes the connection behave like a tablet
	// that predates the keepalive option: it ignores the option and runs the
	// query, returning an ordinary result instead of the gone-id result.
	KeepAliveUnsupported bool

	// if this is not nil, any calls will panic the tablet
	panicThis any

	NotServing bool

	getSchemaResult []SchemaResult

	parser *sqlparser.Parser

	streamHealthResponse *querypb.StreamHealthResponse
}

type SchemaResult struct {
	TablesAndViews map[string]string
	UDFs           []*querypb.UDFInfo
}

var _ queryservice.QueryService = (*SandboxConn)(nil) // compile-time interface check

// NewSandboxConn returns a new SandboxConn targeted to the provided tablet.
func NewSandboxConn(t *topodatapb.Tablet) *SandboxConn {
	return &SandboxConn{
		tablet:          t,
		MustFailCodes:   make(map[vtrpcpb.Code]int),
		MustFailExecute: make(map[sqlparser.StatementType]int),
		txIDToRID:       make(map[int64]int64),
		parser:          sqlparser.NewTestParser(),
	}
}

func (sbc *SandboxConn) waitForExecDelay(ctx context.Context) error {
	if sbc.ExecDelayResponse <= 0 {
		return nil
	}

	timer := time.NewTimer(sbc.ExecDelayResponse)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ResetCounter resets the counters in the sandboxconn.
func (sbc *SandboxConn) ResetCounter() {
	sbc.ExecCount.Store(0)
	sbc.BeginCount.Store(0)
	sbc.CommitCount.Store(0)
	sbc.RollbackCount.Store(0)
	sbc.AsTransactionCount.Store(0)
	sbc.PrepareCount.Store(0)
	sbc.CommitPreparedCount.Store(0)
	sbc.RollbackPreparedCount.Store(0)
	sbc.CreateTransactionCount.Store(0)
	sbc.StartCommitCount.Store(0)
	sbc.SetRollbackCount.Store(0)
	sbc.ConcludeTransactionCount.Store(0)
	sbc.ReadTransactionCount.Store(0)
	sbc.UnresolvedTransactionsCount.Store(0)
	sbc.ReserveCount.Store(0)
	sbc.ReleaseCount.Store(0)
	sbc.GetSchemaCount.Store(0)
}

// RequireQueriesLocking sets the sandboxconn to require locking the access of Queries field.
func (sbc *SandboxConn) RequireQueriesLocking() {
	sbc.queriesRequireLocking = true
	sbc.queriesMu = sync.Mutex{}
}

// GetQueries gets the Queries from sandboxconn.
func (sbc *SandboxConn) GetQueries() []*querypb.BoundQuery {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	return sbc.Queries
}

// GetFinalQueries gets the final queries as strings from sandboxconn.
func (sbc *SandboxConn) GetFinalQueries() ([]string, error) {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	var queries []string
	for _, q := range sbc.Queries {
		stmt, err := sbc.parser.Parse(q.Sql)
		if err != nil {
			return nil, err
		}
		pq := sqlparser.NewParsedQuery(stmt)
		query, err := pq.GenerateQuery(q.BindVariables, nil)
		if err != nil {
			return nil, err
		}
		queries = append(queries, query)
	}
	return queries, nil
}

// ClearQueries clears the Queries in sandboxconn.
func (sbc *SandboxConn) ClearQueries() {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	sbc.Queries = nil
}

// appendToQueries appends to the Queries in sandboxconn.
func (sbc *SandboxConn) appendToQueries(q *querypb.BoundQuery) {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	sbc.Queries = append(sbc.Queries, q)
}

// GetOptions gets the Options from sandboxconn.
func (sbc *SandboxConn) GetOptions() []*querypb.ExecuteOptions {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	return sbc.Options
}

// ClearOptions clears the Options in sandboxconn.
func (sbc *SandboxConn) ClearOptions() {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	sbc.Options = nil
}

// appendToExecuteReservedIDs appends to ExecuteReservedIDs in sandboxconn.
func (sbc *SandboxConn) appendToExecuteReservedIDs(reservedID int64) {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	sbc.ExecuteReservedIDs = append(sbc.ExecuteReservedIDs, reservedID)
}

// GetExecuteReservedIDs returns the recorded Execute reservedID parameters.
func (sbc *SandboxConn) GetExecuteReservedIDs() []int64 {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	return append([]int64(nil), sbc.ExecuteReservedIDs...)
}

// appendToOptions appends to the Options in sandboxconn.
func (sbc *SandboxConn) appendToOptions(o *querypb.ExecuteOptions) {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	sbc.Options = append(sbc.Options, o)
}

func (sbc *SandboxConn) getError() error {
	for code, count := range sbc.MustFailCodes {
		if count == 0 {
			continue
		}
		sbc.MustFailCodes[code] = count - 1
		return vterrors.New(code, fmt.Sprintf("%v error", code))
	}
	if sbc.EphemeralShardErr != nil {
		err := sbc.EphemeralShardErr
		sbc.EphemeralShardErr = nil
		return err
	}
	return nil
}

// SetResults sets what this con should return next time.
func (sbc *SandboxConn) SetResults(r []*sqltypes.Result) {
	sbc.results = r
}

// SetSchemaResult sets what GetSchema should return on each call.
func (sbc *SandboxConn) SetSchemaResult(r []SchemaResult) {
	sbc.getSchemaResult = r
}

// Execute is part of the QueryService interface.
func (sbc *SandboxConn) Execute(ctx context.Context, session queryservice.Session, target *querypb.Target, query string, bindVars map[string]*querypb.BindVariable, transactionID, reservedID int64, options *querypb.ExecuteOptions) (*sqltypes.Result, error) {
	sbc.panicIfNeeded()
	sbc.execMu.Lock()
	defer sbc.execMu.Unlock()
	sbc.ExecCount.Add(1)
	if sbc.NotServing {
		return nil, vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, vterrors.NotServing)
	}
	if sbc.tablet.Type != target.TabletType {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "%s: %v, want: %v", vterrors.WrongTablet, target.TabletType, sbc.tablet.Type)
	}
	bv := make(map[string]*querypb.BindVariable)
	maps.Copy(bv, bindVars)
	sbc.appendToQueries(&querypb.BoundQuery{
		Sql:           query,
		BindVariables: bv,
	})
	sbc.appendToOptions(options)
	sbc.appendToExecuteReservedIDs(reservedID)
	if err := sbc.getError(); err != nil {
		return nil, err
	}
	if errs := sbc.SQLErrors[query]; len(errs) > 0 {
		sbc.SQLErrors[query] = errs[1:]
		if errs[0] != nil {
			return nil, errs[0]
		}
	}
	if err := sbc.waitForExecDelay(ctx); err != nil {
		return nil, err
	}

	if keepAliveIDs, isKeepAlive := queryservice.ReservedConnKeepAliveIDs(ctx); isKeepAlive {
		if sbc.queriesRequireLocking {
			sbc.queriesMu.Lock()
		}
		sbc.KeepAliveBatches = append(sbc.KeepAliveBatches, append([]int64(nil), keepAliveIDs...))
		if sbc.queriesRequireLocking {
			sbc.queriesMu.Unlock()
		}
		if sbc.KeepAliveUnsupported {
			// Simulate a tablet that predates the request field: it ignores it
			// and runs the query, returning its own ordinary result (a row that
			// must not be misparsed as a gone reserved id).
			return &sqltypes.Result{
				Fields: []*querypb.Field{{Name: "1", Type: sqltypes.Int64}},
				Rows:   []sqltypes.Row{{sqltypes.NewInt64(1)}},
			}, nil
		}
		// Simulate the tablet's batched keepalive touch: return which of the
		// touched reserved ids are gone.
		result := &sqltypes.Result{Fields: []*querypb.Field{{Name: queryservice.ReservedConnKeepAliveGoneField, Type: sqltypes.Int64}}}
		for _, id := range append([]int64{reservedID}, keepAliveIDs...) {
			if sbc.KeepAliveGoneIDs[id] {
				result.Rows = append(result.Rows, sqltypes.Row{sqltypes.NewInt64(id)})
			}
		}
		return result, nil
	}

	stmt, _ := sbc.parser.Parse(query) // knowingly ignoring the error
	if sbc.MustFailExecute[sqlparser.ASTToStatementType(stmt)] > 0 {
		sbc.MustFailExecute[sqlparser.ASTToStatementType(stmt)] = sbc.MustFailExecute[sqlparser.ASTToStatementType(stmt)] - 1
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "failed query: %v", query)
	}
	return sbc.getNextResult(stmt), nil
}

// StreamExecute is part of the QueryService interface.
func (sbc *SandboxConn) StreamExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, query string, bindVars map[string]*querypb.BindVariable, transactionID int64, reservedID int64, options *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) error {
	sbc.panicIfNeeded()
	sbc.sExecMu.Lock()
	sbc.ExecCount.Add(1)
	bv := make(map[string]*querypb.BindVariable)
	maps.Copy(bv, bindVars)
	sbc.appendToQueries(&querypb.BoundQuery{
		Sql:           query,
		BindVariables: bv,
	})
	sbc.appendToOptions(options)
	err := sbc.getError()
	if err != nil {
		sbc.sExecMu.Unlock()
		return err
	}
	if err := sbc.waitForExecDelay(ctx); err != nil {
		sbc.sExecMu.Unlock()
		return err
	}
	parse, _ := sbc.parser.Parse(query)

	if sbc.results == nil {
		nextRs := sbc.getNextResult(parse)
		sbc.sExecMu.Unlock()
		return callback(nextRs)
	}

	for len(sbc.results) > 0 {
		nextRs := sbc.getNextResult(parse)
		sbc.sExecMu.Unlock()
		err := callback(nextRs)
		if err != nil {
			return err
		}
		sbc.sExecMu.Lock()
	}

	sbc.sExecMu.Unlock()
	return nil
}

// Begin is part of the QueryService interface.
func (sbc *SandboxConn) Begin(ctx context.Context, session queryservice.Session, target *querypb.Target, options *querypb.ExecuteOptions) (queryservice.TransactionState, error) {
	sbc.panicIfNeeded()
	return sbc.begin(ctx, session, target, nil, 0, options)
}

func (sbc *SandboxConn) begin(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, reservedID int64, options *querypb.ExecuteOptions) (queryservice.TransactionState, error) {
	sbc.BeginCount.Add(1)
	err := sbc.getError()
	if err != nil {
		return queryservice.TransactionState{}, err
	}

	transactionID := reservedID
	if transactionID == 0 {
		transactionID = sbc.TransactionID.Add(1)
	}
	for _, preQuery := range preQueries {
		_, err := sbc.Execute(ctx, session, target, preQuery, nil, transactionID, reservedID, options)
		if err != nil {
			return queryservice.TransactionState{}, err
		}
	}
	return queryservice.TransactionState{TransactionID: transactionID, TabletAlias: sbc.tablet.Alias}, nil
}

// Commit is part of the QueryService interface.
func (sbc *SandboxConn) Commit(ctx context.Context, target *querypb.Target, transactionID int64) (int64, error) {
	sbc.panicIfNeeded()
	sbc.CommitCount.Add(1)
	reservedID := sbc.getTxReservedID(transactionID)
	if reservedID != 0 {
		reservedID = sbc.ReserveID.Add(1)
	}
	return reservedID, sbc.getError()
}

// Rollback is part of the QueryService interface.
func (sbc *SandboxConn) Rollback(ctx context.Context, target *querypb.Target, transactionID int64) (int64, error) {
	sbc.RollbackCount.Add(1)
	reservedID := sbc.getTxReservedID(transactionID)
	if reservedID != 0 {
		reservedID = sbc.ReserveID.Add(1)
	}
	return reservedID, sbc.getError()
}

// Prepare prepares the specified transaction.
func (sbc *SandboxConn) Prepare(ctx context.Context, target *querypb.Target, transactionID int64, dtid string) (err error) {
	sbc.panicIfNeeded()
	sbc.PrepareCount.Add(1)
	if sbc.MustFailPrepare > 0 {
		sbc.MustFailPrepare--
		return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "error: err")
	}
	return sbc.getError()
}

// CommitPrepared commits the prepared transaction.
func (sbc *SandboxConn) CommitPrepared(ctx context.Context, target *querypb.Target, dtid string) (err error) {
	sbc.panicIfNeeded()
	sbc.CommitPreparedCount.Add(1)
	if sbc.MustFailCommitPrepared > 0 {
		sbc.MustFailCommitPrepared--
		return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "error: err")
	}
	return sbc.getError()
}

// RollbackPrepared rolls back the prepared transaction.
func (sbc *SandboxConn) RollbackPrepared(ctx context.Context, target *querypb.Target, dtid string, originalID int64) (err error) {
	sbc.panicIfNeeded()
	sbc.RollbackPreparedCount.Add(1)
	if sbc.MustFailRollbackPrepared > 0 {
		sbc.MustFailRollbackPrepared--
		return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "error: err")
	}
	return sbc.getError()
}

// CreateTransaction creates the metadata for a 2PC transaction.
func (sbc *SandboxConn) CreateTransaction(ctx context.Context, target *querypb.Target, dtid string, participants []*querypb.Target) (err error) {
	sbc.CreateTransactionCount.Add(1)
	if sbc.MustFailCreateTransaction > 0 {
		sbc.MustFailCreateTransaction--
		return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "error: err")
	}
	return sbc.getError()
}

// StartCommit atomically commits the transaction along with the
// decision to commit the associated 2pc transaction.
func (sbc *SandboxConn) StartCommit(context.Context, *querypb.Target, int64, string) (state querypb.StartCommitState, err error) {
	sbc.panicIfNeeded()
	sbc.StartCommitCount.Add(1)
	if sbc.MustFailStartCommit > 0 {
		sbc.MustFailStartCommit--
		return querypb.StartCommitState_Fail, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "error: err")
	}
	if sbc.MustFailStartCommitUncertain > 0 {
		sbc.MustFailStartCommitUncertain--
		return querypb.StartCommitState_Unknown, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "uncertain error")
	}
	err = sbc.getError()
	if err != nil {
		return querypb.StartCommitState_Unknown, err
	}
	return querypb.StartCommitState_Success, nil
}

// SetRollback transitions the 2pc transaction to the Rollback state.
// If a transaction id is provided, that transaction is also rolled back.
func (sbc *SandboxConn) SetRollback(ctx context.Context, target *querypb.Target, dtid string, transactionID int64) (err error) {
	sbc.panicIfNeeded()
	sbc.SetRollbackCount.Add(1)
	if sbc.MustFailSetRollback > 0 {
		sbc.MustFailSetRollback--
		return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "error: err")
	}
	return sbc.getError()
}

// ConcludeTransaction deletes the 2pc transaction metadata
// essentially resolving it.
func (sbc *SandboxConn) ConcludeTransaction(ctx context.Context, target *querypb.Target, dtid string) (err error) {
	sbc.ConcludeTransactionCount.Add(1)
	if sbc.MustFailConcludeTransaction > 0 {
		sbc.MustFailConcludeTransaction--
		return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "error: err")
	}
	return sbc.getError()
}

// ReadTransaction returns the metadata for the specified dtid.
func (sbc *SandboxConn) ReadTransaction(ctx context.Context, target *querypb.Target, dtid string) (metadata *querypb.TransactionMetadata, err error) {
	sbc.ReadTransactionCount.Add(1)
	if err := sbc.getError(); err != nil {
		return nil, err
	}
	if len(sbc.ReadTransactionResults) >= 1 {
		res := sbc.ReadTransactionResults[0]
		sbc.ReadTransactionResults = sbc.ReadTransactionResults[1:]
		return res, nil
	}
	return nil, nil
}

// UnresolvedTransactions is part of the QueryService interface.
func (sbc *SandboxConn) UnresolvedTransactions(context.Context, *querypb.Target, int64) ([]*querypb.TransactionMetadata, error) {
	sbc.UnresolvedTransactionsCount.Add(1)
	if err := sbc.getError(); err != nil {
		return nil, err
	}
	return sbc.UnresolvedTransactionsResult, nil
}

// BeginExecute is part of the QueryService interface.
func (sbc *SandboxConn) BeginExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, query string, bindVars map[string]*querypb.BindVariable, reservedID int64, options *querypb.ExecuteOptions) (queryservice.TransactionState, *sqltypes.Result, error) {
	sbc.panicIfNeeded()
	state, err := sbc.begin(ctx, session, target, preQueries, reservedID, options)
	if state.TransactionID != 0 {
		sbc.setTxReservedID(state.TransactionID, reservedID)
	}
	if err != nil {
		return queryservice.TransactionState{}, nil, err
	}
	result, err := sbc.Execute(ctx, session, target, query, bindVars, state.TransactionID, reservedID, options)
	return state, result, err
}

// BeginStreamExecute is part of the QueryService interface.
func (sbc *SandboxConn) BeginStreamExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, sql string, bindVariables map[string]*querypb.BindVariable, reservedID int64, options *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.TransactionState, error) {
	sbc.panicIfNeeded()
	state, err := sbc.begin(ctx, session, target, preQueries, reservedID, options)
	if state.TransactionID != 0 {
		sbc.setTxReservedID(state.TransactionID, reservedID)
	}
	if err != nil {
		return queryservice.TransactionState{}, err
	}
	err = sbc.StreamExecute(ctx, session, target, sql, bindVariables, state.TransactionID, reservedID, options, callback)
	return state, err
}

// MessageStream is part of the QueryService interface.
func (sbc *SandboxConn) MessageStream(ctx context.Context, target *querypb.Target, name string, callback func(*sqltypes.Result) error) (err error) {
	if err := sbc.getError(); err != nil {
		return err
	}
	r := sbc.getNextResult(nil)
	if r == nil {
		return nil
	}
	callback(r)
	return nil
}

// MessageAck is part of the QueryService interface.
func (sbc *SandboxConn) MessageAck(ctx context.Context, target *querypb.Target, name string, ids []*querypb.Value) (count int64, err error) {
	sbc.MessageIDs = ids
	return int64(len(ids)), nil
}

// SandboxSQRowCount is the default number of fake splits returned.
var SandboxSQRowCount = int64(10)

// SetStreamHealthResponse sets the StreamHealthResponse to be returned in StreamHealth.
func (sbc *SandboxConn) SetStreamHealthResponse(res *querypb.StreamHealthResponse) {
	sbc.mapMu.Lock()
	defer sbc.mapMu.Unlock()
	sbc.streamHealthResponse = res
}

// StreamHealth always mocks a "healthy" result by default. If you want to override this behavior you
// can call SetStreamHealthResponse.
func (sbc *SandboxConn) StreamHealth(ctx context.Context, callback func(*querypb.StreamHealthResponse) error) error {
	sbc.mapMu.Lock()
	defer sbc.mapMu.Unlock()
	if sbc.streamHealthResponse != nil {
		return callback(sbc.streamHealthResponse)
	}
	return nil
}

// ExpectVStreamStartPos makes the conn verify that that the next vstream request has the right startPos.
func (sbc *SandboxConn) ExpectVStreamStartPos(startPos string) {
	sbc.StartPos = startPos
}

// AddVStreamEvents adds a set of VStream events to be returned.
func (sbc *SandboxConn) AddVStreamEvents(events []*binlogdatapb.VEvent, err error) {
	sbc.vstreamEventsMu.Lock()
	defer sbc.vstreamEventsMu.Unlock()
	sbc.VStreamEvents = append(sbc.VStreamEvents, events)
	sbc.VStreamErrors = append(sbc.VStreamErrors, err)
}

func (sbc *SandboxConn) popVStreamEvents() ([]*binlogdatapb.VEvent, bool, error) {
	sbc.vstreamEventsMu.Lock()
	defer sbc.vstreamEventsMu.Unlock()
	if len(sbc.VStreamEvents) == 0 {
		return nil, false, nil
	}
	ev, err := sbc.VStreamEvents[0], sbc.VStreamErrors[0]
	sbc.VStreamEvents = sbc.VStreamEvents[1:]
	sbc.VStreamErrors = sbc.VStreamErrors[1:]
	return ev, true, err
}

// VStream is part of the QueryService interface.
func (sbc *SandboxConn) VStream(ctx context.Context, request *binlogdatapb.VStreamRequest, send func([]*binlogdatapb.VEvent) error) error {
	sbc.VStreamRequests = append(sbc.VStreamRequests, request)
	if sbc.StartPos != "" && sbc.StartPos != request.Position {
		log.Error("unexpected startPos",
			slog.String("target", fmt.Sprint(request.Target)),
			slog.String("start_position", request.Position),
			slog.String("expected_start_position", sbc.StartPos))
		return fmt.Errorf("startPos(%v): %v, want %v", request.Target, request.Position, sbc.StartPos)
	}
	done := false
	// for testing the minimize stream skew feature (TestStreamSkew) we need the ability to send events in specific sequences from
	// multiple streams. We introduce a channel in the sandbox that we listen on and vstream those events
	// as we receive them. We also need to simulate vstreamer heartbeats since the skew detection logic depends on it
	// in case of shards where there are no real events within a second
	if sbc.VStreamCh != nil {
		lastTimestamp := int64(0)
		for !done {
			timer := time.NewTimer(1 * time.Second)
			select {
			case <-timer.C:
				events := []*binlogdatapb.VEvent{{
					Type:        binlogdatapb.VEventType_HEARTBEAT,
					Timestamp:   lastTimestamp,
					CurrentTime: lastTimestamp,
				}, {
					Type:        binlogdatapb.VEventType_COMMIT,
					Timestamp:   lastTimestamp,
					CurrentTime: lastTimestamp,
				}}

				if err := send(events); err != nil {
					log.Info("error sending event in test sandbox", slog.Any("error", err))
					return err
				}
				lastTimestamp++

			case ev := <-sbc.VStreamCh:
				if ev == nil {
					done = true
				}
				if err := send([]*binlogdatapb.VEvent{ev}); err != nil {
					log.Info("error sending event in test sandbox", slog.Any("error", err))
					return err
				}
				lastTimestamp = ev.Timestamp
			}
		}
	} else {
		// this path is followed for all vstream tests other than the skew tests
		for {
			ev, ok, err := sbc.popVStreamEvents()
			if !ok {
				break
			}
			if ev == nil {
				return err
			}
			if sbc.VStreamEventDelay > 0 {
				time.Sleep(sbc.VStreamEventDelay)
			}
			if err := send(ev); err != nil {
				return err
			}
		}
	}
	// Don't return till context is canceled.
	<-ctx.Done()
	return ctx.Err()
}

// VStreamRows is part of the QueryService interface.
func (sbc *SandboxConn) VStreamRows(ctx context.Context, request *binlogdatapb.VStreamRowsRequest, send func(*binlogdatapb.VStreamRowsResponse) error) error {
	return errors.New("not implemented in test")
}

// VStreamTables is part of the QueryService interface.
func (sbc *SandboxConn) VStreamTables(ctx context.Context, request *binlogdatapb.VStreamTablesRequest, send func(response *binlogdatapb.VStreamTablesResponse) error) error {
	return errors.New("not implemented in test")
}

// VStreamResults is part of the QueryService interface.
func (sbc *SandboxConn) VStreamResults(ctx context.Context, target *querypb.Target, query string, send func(*binlogdatapb.VStreamResultsResponse) error) error {
	return errors.New("not implemented in test")
}

// BinlogDumpGTID is part of the QueryService interface.
func (sbc *SandboxConn) BinlogDumpGTID(ctx context.Context, request *binlogdatapb.BinlogDumpGTIDRequest, send func(*binlogdatapb.BinlogDumpResponse) error) error {
	if sbc.BinlogDumpError != nil {
		return sbc.BinlogDumpError
	}
	for _, response := range sbc.BinlogDumpResponses {
		if err := send(response); err != nil {
			return err
		}
	}
	return nil
}

// QueryServiceByAlias is part of the Gateway interface.
func (sbc *SandboxConn) QueryServiceByAlias(_ context.Context, _ *topodatapb.TabletAlias, _ *querypb.Target) (queryservice.QueryService, error) {
	return sbc, nil
}

// GetServingKeyspaces returns list of serving keyspaces.
func (sbc *SandboxConn) GetServingKeyspaces() []string {
	return sbc.ServingKeyspaces
}

// HandlePanic is part of the QueryService interface.
func (sbc *SandboxConn) HandlePanic(err *error) {
}

// ReserveBeginExecute implements the QueryService interface
func (sbc *SandboxConn) ReserveBeginExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, postBeginQueries []string, sql string, bindVariables map[string]*querypb.BindVariable, options *querypb.ExecuteOptions) (queryservice.ReservedTransactionState, *sqltypes.Result, error) {
	sbc.panicIfNeeded()
	reservedID, err := sbc.reserve(ctx, session, target, preQueries, bindVariables, 0, options)
	if err != nil {
		return queryservice.ReservedTransactionState{}, nil, err
	}
	if sbc.SettingsPool {
		reservedID = 0
	}
	state, result, err := sbc.BeginExecute(ctx, session, target, postBeginQueries, sql, bindVariables, reservedID, options)
	if state.TransactionID != 0 {
		sbc.setTxReservedID(state.TransactionID, reservedID)
	}
	return queryservice.ReservedTransactionState{
		ReservedID:    reservedID,
		TransactionID: state.TransactionID,
		TabletAlias:   state.TabletAlias,
	}, result, err
}

// ReserveBeginStreamExecute is part of the QueryService interface.
func (sbc *SandboxConn) ReserveBeginStreamExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, postBeginQueries []string, sql string, bindVariables map[string]*querypb.BindVariable, options *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.ReservedTransactionState, error) {
	sbc.panicIfNeeded()
	reservedID, err := sbc.reserve(ctx, session, target, preQueries, bindVariables, 0, options)
	if err != nil {
		return queryservice.ReservedTransactionState{}, err
	}
	if sbc.SettingsPool {
		reservedID = 0
	}
	state, err := sbc.BeginStreamExecute(ctx, session, target, postBeginQueries, sql, bindVariables, reservedID, options, callback)
	if state.TransactionID != 0 {
		sbc.setTxReservedID(state.TransactionID, reservedID)
	}
	return queryservice.ReservedTransactionState{
		ReservedID:    reservedID,
		TransactionID: state.TransactionID,
		TabletAlias:   state.TabletAlias,
	}, err
}

// ReserveExecute implements the QueryService interface
func (sbc *SandboxConn) ReserveExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, sql string, bindVariables map[string]*querypb.BindVariable, transactionID int64, options *querypb.ExecuteOptions) (queryservice.ReservedState, *sqltypes.Result, error) {
	sbc.panicIfNeeded()
	isSet := sqlparser.Preview(sql) == sqlparser.StmtSet
	if sbc.SettingsPool && isSet && len(preQueries) > 0 && transactionID == 0 {
		// A tablet takes a set with settings outside a transaction as the
		// settings for the next query, and returns OK without running either.
		sbc.ReserveCount.Add(1)
		return queryservice.ReservedState{TabletAlias: sbc.tablet.Alias}, &sqltypes.Result{}, nil
	}
	reservedID, err := sbc.reserve(ctx, session, target, preQueries, bindVariables, transactionID, options)
	if err != nil {
		return queryservice.ReservedState{}, nil, err
	}
	// A set with no settings needs a reserved connection.
	if sbc.SettingsPool && !(isSet && len(preQueries) == 0) {
		reservedID = 0
	}
	result, err := sbc.Execute(ctx, session, target, sql, bindVariables, transactionID, reservedID, options)
	if transactionID != 0 {
		sbc.setTxReservedID(transactionID, reservedID)
	}
	return queryservice.ReservedState{
		ReservedID:  reservedID,
		TabletAlias: sbc.tablet.Alias,
	}, result, err
}

// ReserveStreamExecute is part of the QueryService interface.
func (sbc *SandboxConn) ReserveStreamExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, sql string, bindVariables map[string]*querypb.BindVariable, transactionID int64, options *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.ReservedState, error) {
	sbc.panicIfNeeded()
	reservedID, err := sbc.reserve(ctx, session, target, preQueries, bindVariables, transactionID, options)
	if err != nil {
		return queryservice.ReservedState{}, err
	}
	if sbc.SettingsPool {
		reservedID = 0
	}
	err = sbc.StreamExecute(ctx, session, target, sql, bindVariables, transactionID, reservedID, options, callback)
	if transactionID != 0 {
		sbc.setTxReservedID(transactionID, reservedID)
	}
	return queryservice.ReservedState{
		ReservedID:  reservedID,
		TabletAlias: sbc.tablet.Alias,
	}, err
}

func (sbc *SandboxConn) reserve(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, bindVariables map[string]*querypb.BindVariable, transactionID int64, options *querypb.ExecuteOptions) (int64, error) {
	sbc.ReserveCount.Add(1)
	for _, query := range preQueries {
		// A tablet returns a failed setting at once, without the query.
		if _, err := sbc.Execute(ctx, session, target, query, bindVariables, transactionID, 0, options); err != nil {
			return 0, err
		}
	}
	if transactionID != 0 {
		return transactionID, nil
	}
	return sbc.ReserveID.Add(1), nil
}

// Release implements the QueryService interface
func (sbc *SandboxConn) Release(ctx context.Context, target *querypb.Target, transactionID, reservedID int64) error {
	sbc.ReleaseCount.Add(1)
	return sbc.getError()
}

// GetSchema implements the QueryService interface
func (sbc *SandboxConn) GetSchema(ctx context.Context, target *querypb.Target, tableType querypb.SchemaTableType, tableNames []string, callback func(schemaRes *querypb.GetSchemaResponse) error) error {
	sbc.GetSchemaCount.Add(1)
	if sbc.GetSchemaDelayResponse > 0 {
		time.Sleep(sbc.GetSchemaDelayResponse)
	}
	if len(sbc.getSchemaResult) == 0 {
		return nil
	}
	resp := sbc.getSchemaResult[0]
	sbc.getSchemaResult = sbc.getSchemaResult[1:]

	response := &querypb.GetSchemaResponse{
		TableDefinition: resp.TablesAndViews,
		Udfs:            resp.UDFs,
	}
	return callback(response)
}

// Close does not change ExecCount
func (sbc *SandboxConn) Close(ctx context.Context) error {
	return nil
}

// Tablet is part of the QueryService interface.
func (sbc *SandboxConn) Tablet() *topodatapb.Tablet {
	return sbc.tablet
}

// ChangeTabletType changes the tablet type.
func (sbc *SandboxConn) ChangeTabletType(typ topodatapb.TabletType) {
	sbc.tablet.Type = typ
}

func (sbc *SandboxConn) getNextResult(stmt sqlparser.Statement) *sqltypes.Result {
	switch stmt.(type) {
	case *sqlparser.Savepoint,
		*sqlparser.SRollback,
		*sqlparser.Release:
		return &sqltypes.Result{}
	}
	if len(sbc.results) != 0 {
		r := sbc.results[0]
		sbc.results = sbc.results[1:]
		return r
	}
	if stmt == nil {
		// if we didn't get a valid query, we'll assume we need a SELECT
		return getSingleRowResult()
	}
	switch stmt.(type) {
	case *sqlparser.Select,
		*sqlparser.Union,
		*sqlparser.Show,
		sqlparser.Explain,
		*sqlparser.Analyze:
		return getSingleRowResult()
	case *sqlparser.Set,
		sqlparser.DDLStatement,
		*sqlparser.AlterVschema,
		*sqlparser.Use,
		*sqlparser.OtherAdmin:
		return &sqltypes.Result{}
	}

	// for everything else we fake a single row being affected
	return &sqltypes.Result{RowsAffected: 1}
}

func (sbc *SandboxConn) setTxReservedID(transactionID int64, reservedID int64) {
	sbc.mapMu.Lock()
	defer sbc.mapMu.Unlock()
	sbc.txIDToRID[transactionID] = reservedID
}

func (sbc *SandboxConn) getTxReservedID(txID int64) int64 {
	sbc.mapMu.Lock()
	defer sbc.mapMu.Unlock()
	return sbc.txIDToRID[txID]
}

// StringQueries returns the queries executed as a slice of strings
func (sbc *SandboxConn) StringQueries() []string {
	if sbc.queriesRequireLocking {
		sbc.queriesMu.Lock()
		defer sbc.queriesMu.Unlock()
	}
	result := make([]string, len(sbc.Queries))
	for i, query := range sbc.Queries {
		result[i] = query.Sql
	}
	return result
}

// getSingleRowResult is used to get a SingleRowResult but it creates separate fields because some tests change the fields
// If these fields are not created separately then the constants value also changes which leads to some other tests failing later
func getSingleRowResult() *sqltypes.Result {
	singleRowResult := &sqltypes.Result{
		InsertID:    SingleRowResult.InsertID,
		StatusFlags: SingleRowResult.StatusFlags,
		Rows:        SingleRowResult.Rows,
	}

	fields := SingleRowResult.Fields
	for _, field := range fields {
		singleRowResult.Fields = append(singleRowResult.Fields, &querypb.Field{
			Name:    field.Name,
			Type:    field.Type,
			Charset: field.Charset,
			Flags:   field.Flags,
		})
	}

	return singleRowResult
}

// SingleRowResult is returned when there is no pre-stored result.
var SingleRowResult = &sqltypes.Result{
	Fields: []*querypb.Field{
		{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		{Name: "value", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID},
	},
	InsertID: 0,
	Rows: [][]sqltypes.Value{{
		sqltypes.NewInt32(1),
		sqltypes.NewVarChar("foo"),
	}},
	StatusFlags: sqltypes.ServerStatusAutocommit,
}

// StreamRowResult is SingleRowResult with RowsAffected set to 0.
var StreamRowResult = &sqltypes.Result{
	Fields: []*querypb.Field{
		{Name: "id", Type: sqltypes.Int32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
		{Name: "value", Type: sqltypes.VarChar, Charset: collations.CollationUtf8mb4ID},
	},
	Rows: [][]sqltypes.Value{{
		sqltypes.NewInt32(1),
		sqltypes.NewVarChar("foo"),
	}},
}

func (sbc *SandboxConn) SetPanic(i any) {
	sbc.panicThis = i
}

func (sbc *SandboxConn) panicIfNeeded() {
	if sbc.panicThis != nil {
		panic(sbc.panicThis)
	}
}
