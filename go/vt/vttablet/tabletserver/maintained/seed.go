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

package maintained

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
)

// UnsupportedError marks err, returned by Maintainer.Seed, as one that
// retrying won't fix until the table's schema or data, or the instance's
// settings, change: a column type the maintainer can't read, say. The
// instance is invalid with ReasonUnsupported, and retried only every
// Config.MaxReseedDelay.
func UnsupportedError(err error) error {
	if err == nil {
		return nil
	}
	return &unsupportedError{err}
}

type unsupportedError struct{ err error }

func (e *unsupportedError) Error() string { return e.err.Error() }
func (e *unsupportedError) Unwrap() error { return e.err }

// seedFailureReason classifies a failed seed's error.
func seedFailureReason(err error) Reason {
	if _, ok := asError[*unsupportedError](err); ok {
		return ReasonUnsupported
	}
	if _, ok := asError[*chunkOrderError](err); ok {
		return ReasonCopy
	}
	if sqlErr, ok := asError[*sqlerror.SQLError](err); ok && sqlErr.Number() == sqlerror.ERNoSuchTable {
		return ReasonTableMissing
	}
	return ReasonSeedFailed
}

// asError is errors.AsType that also follows the causes of vterrors.Wrap,
// which don't implement Unwrap.
func asError[T error](err error) (T, bool) {
	for err != nil {
		if t, ok := errors.AsType[T](err); ok {
			return t, true
		}
		wrapped, cause := vterrors.Unwrap(err)
		if !wrapped {
			break
		}
		err = cause
	}
	var zero T
	return zero, false
}

// seedSessionQueries make a seed connection read values the way row images
// carry them: in each column's own character set. The snapshot already reads
// TIMESTAMP values in UTC, as row images do.
var seedSessionQueries = []string{"set @@session.character_set_results = binary"}

// cascadingFKQuery finds foreign keys that let a change to another table
// change this table's rows. MySQL 8.0 and 8.4 don't binlog the changes a
// cascade makes, so such a table can't be kept from the binlog.
const cascadingFKQuery = "select constraint_name from information_schema.referential_constraints " +
	"where constraint_schema = %a and table_name = %a " +
	"and (delete_rule in ('CASCADE', 'SET NULL', 'SET DEFAULT') or update_rule in ('CASCADE', 'SET NULL', 'SET DEFAULT')) " +
	"limit 1"

// seedInstance seeds in. A table that can't be seeded in chunks, or that one
// chunk reads to its end, is seeded from one snapshot, and its value is
// returned for seed to install. A larger table is seeded in chunks, which are
// installed as they are read (see chunk.go); seedInstance then returns a nil
// Value once the last has caught up and the instance serves.
func (e *Engine) seedInstance(ctx context.Context, in *instance) (Value, replication.Position, error) {
	in.mu.Lock()
	whole, try := in.wholeSeeds, in.tryCheckpoint
	in.tryCheckpoint = false
	in.mu.Unlock()
	if try {
		if v, pos, ok := e.resume(ctx, in); ok {
			return v, pos, nil
		}
	}
	if _, ok := in.maint.(ChunkMaintainer); !ok || e.cfg.SeedChunkDuration <= 0 || whole {
		return e.seedValue(ctx, in, nil)
	}
	c := &chunkScan{batch: e.cfg.SeedBatchRows}
	v, pos, err := e.seedValue(ctx, in, c)
	if err != nil || c.done || c.batch == 0 {
		return v, pos, err
	}
	gen, err := in.startCopy(v, pos, c.key, c.through)
	if err != nil {
		return nil, replication.Position{}, err
	}
	c.gen = gen
	e.stats.seedChunk()
	for failures := 0; ; {
		if err := in.waitChunkMerged(ctx, gen); err != nil {
			return nil, replication.Position{}, err
		}
		through := c.through
		c.after, c.done = &through, false
		v, pos, err := e.seedValue(ctx, in, c)
		if err != nil {
			// A chunk that failed, say on its table lock, is read again:
			// the chunks read so far stay current meanwhile. Its buffer
			// would only fill up meanwhile.
			in.dropChunkBuffer(gen)
			if failures++; failures >= e.cfg.MaxStreamFailures || ctx.Err() != nil || seedFailureReason(err) != ReasonSeedFailed {
				return nil, replication.Position{}, err
			}
			log.Warn("Maintained-state seed chunk failed", slog.String("instance", in.spec.Key().String()), slog.Any("error", err))
			select {
			case <-time.After(e.backoff(failures)):
			case <-ctx.Done():
				return nil, replication.Position{}, ctx.Err()
			}
			continue
		}
		failures = 0
		if !c.hasThrough {
			// Nothing is left above the last chunk: it was the last.
			c.through = through
		}
		restarted, err := in.addChunk(gen, v, pos, c.through, c.done, c.base)
		if err != nil {
			return nil, replication.Position{}, err
		}
		e.stats.seedChunk()
		if restarted {
			e.stats.seedChunkRestart()
		}
		if c.done {
			return nil, replication.Position{}, in.waitChunkMerged(ctx, gen)
		}
	}
}

// seedValue takes a consistent snapshot of the instance's table and has its
// maintainer seed a value from it. It waits for the throttler first, if the
// engine has one. Only one seed per Config.MaxConcurrentSeeds runs at a time;
// cancelling ctx kills the seed's statements.
//
// If c is set, the seed reads one chunk of a chunked seed, described by c. A
// first chunk (c.after nil) plans the chunks; if the table can't be seeded in
// chunks, it reads the whole table and sets c.batch to zero.
func (e *Engine) seedValue(ctx context.Context, in *instance, c *chunkScan) (Value, replication.Position, error) {
	if err := e.waitThrottler(ctx, in); err != nil {
		return nil, replication.Position{}, err
	}
	select {
	case e.seedSem <- struct{}{}:
		defer func() { <-e.seedSem }()
	case <-ctx.Done():
		return nil, replication.Position{}, ctx.Err()
	}

	table := in.spec.Key().Table
	var snap *vstreamer.Snapshot
	if c != nil && c.gen != 0 {
		// A later chunk of a chunked seed: buffer the changes above the
		// copied range from before its snapshot on.
		in.startChunkBuffer(c.gen, e.bufBudget)
		c.skip, c.base = nil, nil
		if len(c.pk) > 0 && e.cfg.SeedChunkBuffer > 0 {
			var err error
			if snap, err = e.lockFreeSnapshot(ctx, in, c); err != nil {
				return nil, replication.Position{}, err
			}
		}
	}
	if snap == nil {
		var err error
		snap, err = vstreamer.StartSnapshot(ctx, e.cp, vstreamer.SnapshotOptions{
			Tables:          []string{table},
			LockWaitTimeout: e.cfg.LockWaitTimeout,
		})
		if err != nil {
			return nil, replication.Position{}, err
		}
	}
	defer snap.Close()
	conn := snap.Conns[0]
	stop := vstreamer.KillOnDone(ctx, e.cp, conn)
	defer stop()

	src := &SeedSource{Table: table, Position: snap.Position, Conn: conn}
	if c == nil || c.after == nil {
		if err := checkNoCascadingFK(conn, e.dbName, table); err != nil {
			return nil, replication.Position{}, err
		}
	}
	if c != nil {
		if c.after == nil {
			key, ok, err := planChunkKey(conn, e.collEnv, table)
			if err != nil {
				return nil, replication.Position{}, err
			}
			c.key = key
			if !ok {
				c.batch = 0
			} else if !e.cfg.LockChunks {
				if c.pk, err = lockFreeKeys(conn, e.collEnv, table); err != nil {
					return nil, replication.Position{}, err
				}
			}
		}
		if c.batch > 0 {
			c.deadline = time.Now().Add(e.cfg.SeedChunkDuration)
			c.hasThrough, c.done = false, false
			src.chunk = c
		}
	}
	for _, q := range seedSessionQueries {
		if _, err := conn.ExecuteFetch(q, 0, false); err != nil {
			return nil, replication.Position{}, err
		}
	}
	v, err := in.maint.Seed(ctx, in.spec, src)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, replication.Position{}, ctxErr
		}
		return nil, replication.Position{}, err
	}
	return v, snap.Position, nil
}

func checkNoCascadingFK(conn *mysql.Conn, dbName, table string) error {
	q, err := sqlparser.ParseAndBind(cascadingFKQuery, sqltypes.StringBindVariable(dbName), sqltypes.StringBindVariable(table))
	if err != nil {
		return err
	}
	qr, err := conn.ExecuteFetch(q, 1, false)
	if err != nil {
		return err
	}
	if len(qr.Rows) > 0 {
		return UnsupportedError(vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"table %s has a cascading foreign key (%s), whose changes the binlog doesn't carry", table, qr.Rows[0][0].ToString()))
	}
	return nil
}

// lockFreeSnapshot takes a lock-free snapshot for a later chunk of a chunked
// seed, and sets c's window from the stream (see lockfree.go). It returns a
// nil Snapshot if the chunk must take a locked one instead.
func (e *Engine) lockFreeSnapshot(ctx context.Context, in *instance, c *chunkScan) (*vstreamer.Snapshot, error) {
	hooks := lockFreeHooks.Load()
	opts := vstreamer.LockFreeSnapshotOptions{After: in.chunkBufferStart(c.gen), Wait: e.cfg.LockWaitTimeout}
	if hooks != nil {
		opts.Pause = hooks.pause
	}
	snap, low, high, err := vstreamer.StartLockFreeSnapshot(ctx, e.cp, opts)
	if err == nil {
		var w *lockFreeWindow
		if w, err = in.waitLockFreeWindow(ctx, c.gen, c.pk, low, high, e.cfg.SeedStreamWait, e.cfg.LockWaitTimeout); err == nil {
			if c.skip, err = w.skip(); err == nil {
				if hooks != nil && hooks.window != nil {
					hooks.window(len(w.touched), len(w.base))
				}
				c.base = w.base
				e.stats.chunkSnapshot("lock-free")
				return snap, nil
			}
		}
		snap.Close()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if _, stopped := errors.AsType[*copyStoppedError](err); stopped {
		return nil, err
	}
	log.Info("Maintained-state chunk takes a locked snapshot", slog.String("instance", in.spec.Key().String()), slog.Any("reason", err))
	e.stats.chunkSnapshot("fallback")
	return nil, nil
}
