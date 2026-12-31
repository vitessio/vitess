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

package vreplication

import (
	"context"
	"errors"
	"fmt"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/vterrors"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

type applyWorker struct {
	ctx context.Context
	vr  *vreplicator
	// conns holds a pair of MySQL connections for double-buffering. While
	// one connection is being committed by the commitLoop, the worker can
	// immediately start applying the next transaction on the other. This
	// decouples the worker's apply phase from the serial commitLoop,
	// allowing true pipeline parallelism.
	conns  [2]*vdbClient
	active int
	// client points to conns[active] for convenience. Updated by rotate().
	client *vdbClient
	// batchMode indicates whether this worker buffers SQL statements and
	// flushes them as a single multi-statement request. When true, the
	// apply phase buffers INSERTs via AddQueryToTrxBatch (near-zero cost),
	// then flushWorkerBatch sends them all to MySQL in one ExecuteFetchMulti
	// call. This happens during the parallel apply phase, so all workers
	// execute their multi-statement batches concurrently. The commitLoop
	// then just does a quick COMMIT + position update.
	batchMode bool
	// query executes a SQL statement on this worker's active connection.
	// Rebound by rotate() to use the new active connection.
	query func(ctx context.Context, sql string) (*sqltypes.Result, error)
	// commit commits the current transaction on this worker's active connection.
	// Rebound by rotate() alongside query.
	commit func() error
}

// parallelWaitTimeout is the wait_timeout of the parallel applier's
// connections, in seconds: a year, the most that MySQL accepts.
const parallelWaitTimeout = 365 * 24 * 60 * 60

// setParallelWaitTimeout keeps MySQL from closing a connection of the parallel
// applier that has nothing to run for longer than the server's wait_timeout (8
// hours by default), which would make the stream fail and restart.
func setParallelWaitTimeout(dbClient binlogplayer.DBClient) error {
	query := fmt.Sprintf("set @@session.wait_timeout = %d", parallelWaitTimeout)
	_, err := dbClient.ExecuteFetch(query, 1)
	return err
}

// createWorkerConn creates a single configured vdbClient for a worker.
func createWorkerConn(ctx context.Context, vr *vreplicator) (*vdbClient, error) {
	dbClient := vr.vre.dbClientFactoryFiltered()
	if err := dbClient.Connect(); err != nil {
		return nil, err
	}
	if err := setDBClientSettings(dbClient, vr.workflowConfig); err != nil {
		dbClient.Close()
		return nil, err
	}
	// Workers apply transactions concurrently. The writeset scheduler models
	// PK/unique/FK conflicts, but it cannot model InnoDB gap/next-key locks,
	// which REPEATABLE READ takes even for point operations on absent rows
	// (e.g. DELETE of a row that does not exist, or delete-marking in a
	// non-unique secondary index). A later-ordered transaction's gap lock can
	// block an earlier-ordered transaction's INSERT while the commitLoop's
	// strict ordering keeps that gap lock held until the earlier transaction
	// commits — a deadlock InnoDB's detector cannot see because half the
	// cycle lives in the commitLoop (MySQL's MTA has its Commit_order_manager
	// for exactly this). READ COMMITTED takes no gap locks for row-image
	// application and is MySQL's own recommendation for row-based parallel
	// appliers. Statement-based events force-serialize, so RC cannot change
	// their outcome either.
	//
	// Use the SQL-standard statement form rather than setting the
	// transaction_isolation sysvar: this connection goes directly to the
	// target mysqld (no vtgate sysvar compatibility layer), and the sysvar
	// spelling is flavor-specific (MariaDB used tx_isolation until 11.1;
	// MySQL only added transaction_isolation in 5.7.20). Keep it lowercase
	// to match the other session-setup statements (set names, set @@session.*).
	if _, err := dbClient.ExecuteFetch("set session transaction isolation level read committed", 1); err != nil {
		dbClient.Close()
		return nil, err
	}
	// InnoDB is limited to row-based logging at READ COMMITTED, so with
	// binlog_format=STATEMENT every DML would fail
	// (ER_BINLOG_STMT_MODE_AND_ROW_ENGINE). Say why, and what to change.
	qr, err := dbClient.ExecuteFetch("select @@session.binlog_format", 1)
	if err != nil {
		dbClient.Close()
		return nil, err
	}
	if len(qr.Rows) == 1 && qr.Rows[0][0].ToString() == "STATEMENT" {
		dbClient.Close()
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"parallel apply cannot run on a target with binlog_format=STATEMENT: its workers apply at READ COMMITTED, where InnoDB is limited to row-based logging; set binlog_format to ROW or MIXED, or set vreplication-parallel-replication-workers to 1 to disable parallel apply")
	}
	// Even under READ COMMITTED, InnoDB takes gap locks on a unique index
	// when an INSERT finds a delete-marked entry with the same value, so a
	// later-ordered transaction waiting for its turn to commit can hold a
	// lock an earlier one needs. That wait ends with a lock wait timeout,
	// which aborts the later transactions (see applyScheduler.abortGen), so
	// keep it short. Lowercase, like the other session-setup statements.
	if _, err := dbClient.ExecuteFetch(fmt.Sprintf("set @@session.innodb_lock_wait_timeout = %d", workerLockWaitTimeout), 1); err != nil {
		dbClient.Close()
		return nil, err
	}
	// A transaction waiting for its turn to commit also holds a SHARED_WRITE
	// metadata lock on each table it wrote. A DDL or LOCK TABLES on one of
	// them waits for an exclusive lock behind it, and an earlier transaction
	// writing that table waits behind the DDL: the same cycle, through
	// metadata locks, which lock_wait_timeout bounds.
	if _, err := dbClient.ExecuteFetch(fmt.Sprintf("set @@session.lock_wait_timeout = %d", workerLockWaitTimeout), 1); err != nil {
		dbClient.Close()
		return nil, err
	}
	// A worker connection is idle for as long as the stream is quiet.
	if err := setParallelWaitTimeout(dbClient); err != nil {
		dbClient.Close()
		return nil, err
	}
	vdbc := newVDBClient(dbClient, vr.stats, vr.workflowConfig.RelayLogMaxItems)
	if _, err := vr.setSQLMode(ctx, vdbc); err != nil {
		dbClient.Close()
		return nil, err
	}
	if err := vr.resetFKCheckAfterCopy(vdbc); err != nil {
		dbClient.Close()
		return nil, err
	}
	if err := vr.resetFKRestrictAfterCopy(vdbc); err != nil {
		dbClient.Close()
		return nil, err
	}
	return vdbc, nil
}

// newApplyWorker constructs a worker with two DB connections so its apply
// phase can overlap with the commitLoop's commit phase: one connection
// handles the current txn while the other is ready for the next. In batch
// mode it also reads MySQL's max_allowed_packet to size the multi-statement
// flush so a worker's batched INSERTs cannot exceed the wire limit.
func newApplyWorker(ctx context.Context, vr *vreplicator) (*applyWorker, error) {
	batchMode := vr.workflowConfig.ExperimentalFlags&vttablet.VReplicationExperimentalFlagVPlayerBatching != 0

	var conns [2]*vdbClient
	for i := range 2 {
		vdbc, err := createWorkerConn(ctx, vr)
		if err != nil {
			// Close any previously created connections.
			for j := range i {
				conns[j].Close()
			}
			return nil, err
		}
		conns[i] = vdbc
	}

	if batchMode {
		// Connections do not negotiate multi statement support by default, so
		// turn it on before the client is allowed to build a batch.
		for _, c := range conns {
			if err := c.SetMultiStatements(true); err != nil {
				// Classify before closing: a closed connection reads as a
				// lost one, which would make a refusal look retryable.
				err = multiStatementsConfigError(err, c)
				for _, c := range conns {
					c.Close()
				}
				return nil, err
			}
		}
		maxBatchSize := vr.maxQuerySize(conns[0])
		for _, c := range conns {
			c.maxBatchSize = maxBatchSize
		}
	}

	worker := &applyWorker{
		ctx:       ctx,
		vr:        vr,
		conns:     conns,
		active:    0,
		client:    conns[0],
		batchMode: batchMode,
	}
	worker.bindFunctions()
	return worker, nil
}

// bindFunctions sets the query and commit closures to use the active connection.
func (w *applyWorker) bindFunctions() {
	vdbc := w.client
	if w.batchMode {
		w.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
			if !vdbc.InTransaction {
				return vdbc.Execute(sql)
			}
			return nil, vdbc.AddQueryToTrxBatch(sql)
		}
		w.commit = func() error {
			return vdbc.Commit()
		}
	} else {
		w.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
			// Unlike the serial vplayer, a worker must not retry a lock wait
			// timeout or deadlock in place: the commitLoop commits in source
			// order, so a later-ordered worker can hold a lock this worker
			// waits on while itself waiting for this worker to commit. InnoDB
			// cannot see that cycle, so an in-place retry would wait on it
			// forever. The error reaches the worker loop, which rolls the
			// transaction back and resolves the cycle (see
			// resolveCommitOrderLockWait).
			return vdbc.Execute(sql)
		}
		// The commitLoop applies the transaction again on this connection
		// when its COMMIT times out waiting for a lock.
		w.commit = vdbc.commitKeepConn
	}
}

// rotate switches the worker to its spare connection for the next transaction.
// The commitLoop will continue committing the previous transaction on the old
// connection. This double-buffering allows the worker's apply phase to overlap
// with the commitLoop's commit phase, enabling true pipeline parallelism.
func (w *applyWorker) rotate() {
	w.active = 1 - w.active
	w.client = w.conns[w.active]
	w.bindFunctions()
}

// flushWorkerBatch sends all buffered SQL statements to MySQL in one
// multi-statement call via ExecuteTrxQueryBatch. This is called after
// the worker has finished applying all events for a transaction, moving
// the MySQL work into the parallel apply phase (before the serial
// commitLoop). If batch mode is disabled, this is a no-op. So is a
// transaction whose events were all skipped (statement DML on the
// mysql.rds_* and percona.checksums tables): it never began, so it has
// nothing unsent, and MySQL rejects an empty batch (error 1065).
func (w *applyWorker) flushWorkerBatch() error {
	if !w.batchMode || w.client == nil || !w.client.InTransaction {
		return nil
	}
	_, err := w.client.ExecuteTrxQueryBatch()
	return err
}

// close releases both of the worker's DB connections, rolling back first if
// either is mid-transaction so no half-applied worker state leaks back into
// the pool.
func (w *applyWorker) close() {
	for _, c := range w.conns {
		if c != nil {
			if c.InTransaction {
				_ = c.Rollback()
			}
			c.Close()
		}
	}
}

// rollback discards in-progress work on the worker's active connection after
// an apply error, so the next rotate() does not leave a stale partial txn
// hanging on the connection we are about to park.
func (w *applyWorker) rollback() {
	if w.client != nil {
		_ = w.client.Rollback()
		// The worker applies a rolled-back transaction again from its events,
		// not from the statements the connection recorded, so drop them
		// rather than let each retry add another copy. In batch mode a failed
		// flush may not have run a queued foreign_key_checks SET, so forget
		// the value tracked for the session: the next event sets it again.
		w.client.queries = nil
		w.client.queriesPos = 0
		w.client.batchSize = 0
		w.client.foreignKeyChecksStateInitialized = false
	}
}

// applyEvent dispatches through the shared vplayer.applyEvent code path while
// temporarily rebinding vp.dbClient/query/commit to this worker's active
// connection. Bindings are restored on return so the orchestrator's vplayer
// (shared by the scheduler and commitLoop) never ends up pointing at
// worker-owned state.
func (w *applyWorker) applyEvent(ctx context.Context, event *binlogdatapb.VEvent, mustSave bool, vp *vplayer) error {
	if w.client == nil {
		return errors.New("apply worker has no active client")
	}
	prevLocal := vp.dbClient
	prevQuery := vp.query
	prevCommit := vp.commit
	vp.query = w.query
	vp.commit = w.commit
	vp.dbClient = w.client
	defer func() {
		vp.dbClient = prevLocal
		vp.query = prevQuery
		vp.commit = prevCommit
	}()
	return vp.applyEvent(ctx, event, mustSave)
}

// stats exposes the underlying vreplication stats so helpers that only hold
// an *applyWorker can record counters without reaching through w.vr.
func (w *applyWorker) stats() *binlogplayer.Stats {
	return w.vr.stats
}
