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

package vreplication

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

const beginStmtLen = int64(len("begin;"))

// vdbClient is a wrapper on binlogplayer.DBClient.
// It allows us to retry a failed transactions on lock errors.
type vdbClient struct {
	binlogplayer.DBClient
	stats                            *binlogplayer.Stats
	InTransaction                    bool
	foreignKeyChecksEnabled          bool
	foreignKeyChecksStateInitialized bool
	trxForeignKeyChecks              trxForeignKeyChecks
	startTime                        time.Time
	queries                          []string
	queriesPos                       int64
	batchSize                        int64
	maxBatchSize                     int64
	relayLogMaxItems                 int
}

// trxForeignKeyChecks is the session's foreign_key_checks value when the
// current transaction began, if known. The transaction can change it on the
// way, and a rollback doesn't restore it. If it isn't known, the transaction's
// first row event sets it.
type trxForeignKeyChecks struct {
	known   bool
	enabled bool
}

func newVDBClient(dbclient binlogplayer.DBClient, stats *binlogplayer.Stats, relayLogMaxItems int) *vdbClient {
	return &vdbClient{
		DBClient:         dbclient,
		stats:            stats,
		relayLogMaxItems: relayLogMaxItems,
	}
}

func (vc *vdbClient) Begin() error {
	if vc.InTransaction {
		return nil
	}
	if vc.maxBatchSize > 0 {
		// We are batching the contents of the transaction, which
		// starts with the BEGIN and ends with the COMMIT, so we
		// do not send a BEGIN down the wire ahead of time.
		vc.queriesPos = int64(len(vc.queries))
		vc.batchSize = beginStmtLen
	} else {
		// We're not batching so we start the transaction here
		// by sending the BEGIN down the wire.
		if err := vc.DBClient.Begin(); err != nil {
			return err
		}
	}
	vc.queries = append(vc.queries, "begin")
	vc.trxForeignKeyChecks = trxForeignKeyChecks{
		known:   vc.foreignKeyChecksStateInitialized,
		enabled: vc.foreignKeyChecksEnabled,
	}
	vc.InTransaction = true
	vc.startTime = time.Now()
	return nil
}

// BeginImmediate starts a real transaction on the server even when batch mode
// is enabled. This is needed for commit paths that must execute a couple of
// statements immediately on one connection and still commit them atomically.
func (vc *vdbClient) BeginImmediate() error {
	if vc.InTransaction {
		return nil
	}
	if err := vc.DBClient.Begin(); err != nil {
		return err
	}
	// The "begin" entry is for Retry's replay loop, which calls vc.Begin()
	// when it sees "begin" in the buffer. BEGIN has already gone down the
	// wire above, so advance queriesPos past it: any later
	// ExecuteTrxQueryBatch / CommitTrxQueryBatch must not include this
	// "begin" in its multi-statement, because a nested BEGIN would
	// implicit-commit the current transaction and break atomicity with
	// the immediate writes the caller is about to do.
	vc.queries = []string{"begin"}
	vc.queriesPos = 1
	vc.batchSize = 0
	vc.InTransaction = true
	vc.startTime = time.Now()
	return nil
}

func (vc *vdbClient) Commit() error {
	if err := vc.DBClient.Commit(); err != nil {
		return err
	}
	vc.recordCommit()
	return nil
}

// commitKeepConn is Commit, but unlike DBClient.Commit it closes the
// connection only on a connection error, so the caller can apply the
// transaction again after its COMMIT timed out waiting for a lock.
func (vc *vdbClient) commitKeepConn() error {
	if _, err := vc.DBClient.ExecuteFetch("commit", 1); err != nil {
		return err
	}
	vc.recordCommit()
	return nil
}

// recordCommit resets the transaction's state after its COMMIT.
func (vc *vdbClient) recordCommit() {
	vc.InTransaction = false
	vc.queries = nil
	vc.batchSize = 0
	vc.stats.Timings.Record(binlogplayer.BlplTransaction, vc.startTime)
}

// CommitTrxQueryBatch sends the current transaction's query batch -- which
// is often the full contents of the transaction, unless we've crossed
// the maxBatchSize one or more times -- down the wire to the database,
// including the final commit.
func (vc *vdbClient) CommitTrxQueryBatch() error {
	vc.queries = append(vc.queries, "commit")
	queries := strings.Join(vc.queries[vc.queriesPos:], ";")
	if _, err := vc.ExecuteFetchMulti(queries, -1); err != nil {
		return err
	}
	vc.InTransaction = false
	vc.queries = nil
	vc.queriesPos = 0
	vc.batchSize = 0
	vc.stats.TrxQueryBatchCount.Add("with_commit", 1)
	vc.stats.Timings.Record(binlogplayer.BlplBatchTransaction, vc.startTime)
	return nil
}

func (vc *vdbClient) Rollback() error {
	if !vc.InTransaction {
		return nil
	}
	if err := vc.DBClient.Rollback(); err != nil {
		return err
	}
	vc.InTransaction = false
	// Don't reset queries to allow for vplayer to retry.
	return nil
}

func (vc *vdbClient) ExecuteFetch(query string, maxrows int) (*sqltypes.Result, error) {
	defer vc.stats.Timings.Record(binlogplayer.BlplQuery, time.Now())

	if !vc.InTransaction {
		vc.queries = []string{query}
	} else {
		vc.queries = append(vc.queries, query)
	}
	qr, err := vc.DBClient.ExecuteFetch(query, maxrows)
	return qr, err
}

// AddQueryToTrxBatch adds the query to the current transaction's query
// batch. If this new query would cause the current batch to exceed
// the maxBatchSize, then the current unsent batch is sent down the
// wire and this query will be included in the next batch.
func (vc *vdbClient) AddQueryToTrxBatch(query string) error {
	if !vc.InTransaction {
		return vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "cannot batch query outside of a transaction: %s", query)
	}

	addedSize := int64(len(query)) + 1 // Plus 1 for the semicolon
	if vc.batchSize+addedSize > vc.maxBatchSize {
		if _, err := vc.ExecuteTrxQueryBatch(); err != nil {
			return err
		}
	}
	vc.queries = append(vc.queries, query)
	vc.batchSize += addedSize

	return nil
}

// ExecuteTrxQueryBatch sends the transaction's current batch of queries
// down the wire to the database. It sends nothing when the batch has no
// unsent queries, as when a second setStateWithDBClient follows one that
// already flushed it: MySQL rejects an empty query (error 1065).
func (vc *vdbClient) ExecuteTrxQueryBatch() ([]*sqltypes.Result, error) {
	if vc.queriesPos >= int64(len(vc.queries)) {
		return nil, nil
	}
	defer vc.stats.Timings.Record(binlogplayer.BlplMultiQuery, time.Now())

	queries := strings.Join(vc.queries[vc.queriesPos:], ";")
	qrs, err := vc.ExecuteFetchMulti(queries, -1)
	if err != nil {
		return nil, err
	}
	vc.stats.TrxQueryBatchCount.Add("without_commit", 1)
	vc.queriesPos += int64(len(vc.queries[vc.queriesPos:]))
	vc.batchSize = 0

	return qrs, nil
}

// markTrxBatchedQueriesFlushed advances the batch position past every
// query currently buffered. ExecuteFetch appends each query it runs to
// the trx batch buffer (so Retry can replay them), but in batch-commit
// mode that buffer is also what CommitTrxQueryBatch sends as a single
// multi-statement, which double-executes any query that was already
// run on the wire via ExecuteFetch. Callers that have already executed
// queries through ExecuteFetch mid-batch use this to keep them out of
// the upcoming CommitTrxQueryBatch replay.
func (vc *vdbClient) markTrxBatchedQueriesFlushed() {
	vc.queriesPos = int64(len(vc.queries))
	vc.batchSize = 0
}

// Execute is ExecuteFetch without the maxrows.
func (vc *vdbClient) Execute(query string) (*sqltypes.Result, error) {
	// Number of rows should never exceed relayLogMaxItems.
	return vc.ExecuteFetch(query, vc.relayLogMaxItems)
}

func (vc *vdbClient) ExecuteWithRetry(ctx context.Context, query string) (*sqltypes.Result, error) {
	qr, err := vc.Execute(query)
	for err != nil {
		if sqlErr, ok := err.(*sqlerror.SQLError); ok && (sqlErr.Number() == sqlerror.ERLockDeadlock || sqlErr.Number() == sqlerror.ERLockWaitTimeout) {
			log.Info("retryable error, waiting and retrying", slog.Any("error", sqlErr), slog.Duration("retry_delay", dbLockRetryDelay))
			if err := vc.Rollback(); err != nil {
				return nil, err
			}
			time.Sleep(dbLockRetryDelay)
			// Check context here. Otherwise this can become an infinite loop.
			select {
			case <-ctx.Done():
				return nil, io.EOF
			default:
			}
			qr, err = vc.Retry()
			continue
		}
		return qr, err
	}
	return qr, nil
}

// replayTrx applies the last transaction again after it was rolled back: it
// begins a new transaction and executes the statements recorded since the
// last BEGIN, in one batch when batching, leaving the transaction open. They
// start with the foreign_key_checks value that they first ran with. The
// parallel applier uses it to apply a transaction again after rolling it
// back, to resolve a commit-order deadlock or because its commit waited too
// long for a lock.
func (vc *vdbClient) replayTrx() (err error) {
	begin := -1
	for i, query := range slices.Backward(vc.queries) {
		if query == "begin" {
			begin = i
			break
		}
	}
	if begin < 0 {
		return vterrors.Errorf(vtrpc.Code_INTERNAL, "no transaction to replay")
	}
	fkChecks := vc.trxForeignKeyChecks
	if fkChecks.known {
		query := "set @@session.foreign_key_checks=" + strconv.FormatBool(fkChecks.enabled)
		// This goes around ExecuteFetch, which would record it.
		if _, err := vc.DBClient.ExecuteFetch(query, 1); err != nil {
			return err
		}
	}
	statements := append([]string(nil), vc.queries[begin+1:]...)
	// Executing the statements records them again, so a failure leaves only
	// the ones before it recorded. Record all of them again, or the next
	// replay would apply part of the transaction and commit it with the
	// whole transaction's position.
	defer func() {
		if err != nil {
			vc.queries = append([]string{"begin"}, statements...)
		}
	}()
	vc.queries = nil
	vc.queriesPos = 0
	vc.batchSize = 0
	if err := vc.Begin(); err != nil {
		return err
	}
	vc.trxForeignKeyChecks = fkChecks
	if vc.maxBatchSize > 0 {
		for _, statement := range statements {
			if err := vc.AddQueryToTrxBatch(statement); err != nil {
				return err
			}
		}
		_, err := vc.ExecuteTrxQueryBatch()
		return err
	}
	for _, statement := range statements {
		if _, err := vc.ExecuteFetch(statement, vc.relayLogMaxItems); err != nil {
			return err
		}
	}
	return nil
}

func (vc *vdbClient) Retry() (*sqltypes.Result, error) {
	var qr *sqltypes.Result
	for _, q := range vc.queries {
		if q == "begin" {
			if err := vc.Begin(); err != nil {
				return nil, err
			}
			continue
		}
		// Number of rows should never exceed relayLogMaxItems.
		result, err := vc.DBClient.ExecuteFetch(q, vc.relayLogMaxItems)
		if err != nil {
			return nil, err
		}
		qr = result
	}
	return qr, nil
}
