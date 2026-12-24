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

const (
	beginStmtLen             = int64(len("begin;"))
	setSessionFKChecksPrefix = "set @@session.foreign_key_checks="
)

func parseSetForeignKeyChecks(query string) (bool, bool) {
	valStr, ok := strings.CutPrefix(strings.ToLower(strings.TrimSpace(query)), setSessionFKChecksPrefix)
	if !ok {
		return false, false
	}
	val, err := strconv.ParseBool(strings.TrimSpace(valStr))
	if err != nil {
		return false, false
	}
	return val, true
}

// vdbClient is a wrapper on binlogplayer.DBClient.
// It allows us to retry a failed transactions on lock errors.
type vdbClient struct {
	binlogplayer.DBClient
	stats               *binlogplayer.Stats
	InTransaction       bool
	startTime           time.Time
	queries             []string
	queriesPos          int64
	batchSize           int64
	maxBatchSize        int64
	relayLogMaxItems    int
	hasFKChecks         bool
	fkChecks            bool
	hasFKChecksAtBegin  bool
	fkChecksAtBegin     bool
	fkChecksChangedInTx bool
	retrying            bool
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
	vc.InTransaction = true
	vc.startTime = time.Now()
	if !vc.retrying {
		vc.hasFKChecksAtBegin = vc.hasFKChecks
		vc.fkChecksAtBegin = vc.fkChecks
		vc.fkChecksChangedInTx = false
	}
	return nil
}

func (vc *vdbClient) Commit() error {
	if err := vc.DBClient.Commit(); err != nil {
		return err
	}
	vc.InTransaction = false
	vc.queries = nil
	vc.batchSize = 0
	vc.fkChecksChangedInTx = false
	vc.stats.Timings.Record(binlogplayer.BlplTransaction, vc.startTime)
	return nil
}

// CommitTrxQueryBatch sends the current transaction's query batch -- which
// is often the full contents of the transaction, unless we've crossed
// the maxBatchSize one or more times -- down the wire to the database,
// including the final commit.
func (vc *vdbClient) CommitTrxQueryBatch() error {
	vc.queries = append(vc.queries, "commit")
	queries := strings.Join(vc.queries[vc.queriesPos:], ";")
	for _, err := vc.ExecuteFetchMulti(queries, -1); err != nil; {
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
	if err == nil {
		if val, ok := parseSetForeignKeyChecks(query); ok {
			vc.hasFKChecks = true
			vc.fkChecks = val
			if vc.InTransaction {
				vc.fkChecksChangedInTx = true
			}
		}
	}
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

// ExecuteQueryBatch sends the transaction's current batch of queries
// down the wire to the database.
func (vc *vdbClient) ExecuteTrxQueryBatch() ([]*sqltypes.Result, error) {
	defer vc.stats.Timings.Record(binlogplayer.BlplMultiQuery, time.Now())

	qrs, err := vc.ExecuteFetchMulti(strings.Join(vc.queries[vc.queriesPos:], ";"), -1)
	if err != nil {
		return nil, err
	}
	vc.stats.TrxQueryBatchCount.Add("without_commit", 1)
	vc.queriesPos += int64(len(vc.queries[vc.queriesPos:]))
	vc.batchSize = 0

	return qrs, nil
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

func (vc *vdbClient) Retry() (*sqltypes.Result, error) {
	vc.retrying = true
	defer func() {
		vc.retrying = false
	}()

	restoreFK := vc.hasFKChecksAtBegin && vc.fkChecksChangedInTx
	var qr *sqltypes.Result
	for _, q := range vc.queries {
		if q == "begin" {
			if err := vc.Begin(); err != nil {
				return nil, err
			}
			// MySQL ROLLBACK does not restore session variables. If this
			// transaction changed @@session.foreign_key_checks, restore the
			// value from BEGIN before replaying the first statements.
			if restoreFK {
				restoreQuery := setSessionFKChecksPrefix + strconv.FormatBool(vc.fkChecksAtBegin)
				if _, err := vc.DBClient.ExecuteFetch(restoreQuery, vc.relayLogMaxItems); err != nil {
					return nil, err
				}
				vc.fkChecks = vc.fkChecksAtBegin
			}
			continue
		}
		// Number of rows should never exceed relayLogMaxItems.
		result, err := vc.DBClient.ExecuteFetch(q, vc.relayLogMaxItems)
		if err != nil {
			return nil, err
		}
		if val, ok := parseSetForeignKeyChecks(q); ok {
			vc.hasFKChecks = true
			vc.fkChecks = val
		}
		qr = result
	}
	return qr, nil
}
