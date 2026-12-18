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

package vstreamer

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/log"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
)

// SnapshotOptions configures StartSnapshot.
type SnapshotOptions struct {
	// Tables are the tables to read. They are locked with LOCK TABLES ... READ
	// while the snapshot transactions start. At least one is required.
	Tables []string
	// Conns is the number of connections that share the snapshot. Zero means 1.
	Conns int
	// LockWaitTimeout bounds how long LOCK TABLES waits for metadata locks held
	// by other sessions. Zero means the vstreamer default (30s). It is rounded
	// up to whole seconds, the unit of lock_wait_timeout.
	LockWaitTimeout time.Duration
}

// Snapshot is a set of connections whose transactions all read the same
// consistent snapshot, taken at Position. It is the same handshake that the
// VReplication copy phase uses through RowStreamer.
//
// Each connection has an open read-only REPEATABLE READ transaction with
// time_zone '+00:00', so TIMESTAMP values read the same as in row events.
// Callers may change other session settings, such as character_set_results,
// before reading.
type Snapshot struct {
	// Position is the GTID position that every connection's snapshot reflects.
	Position replication.Position
	// Conns share the snapshot. They are owned by the Snapshot until Close.
	Conns []*mysql.Conn

	cp dbconfigs.Connector
}

// StartSnapshot takes a consistent snapshot of opts.Tables on opts.Conns
// connections. The order is:
//
//  1. LOCK TABLES t1 READ, t2 READ, ... on a separate lock connection, with a
//     bounded lock_wait_timeout.
//  2. Read the GTID position.
//  3. START TRANSACTION WITH CONSISTENT SNAPSHOT on each connection.
//  4. UNLOCK TABLES.
//
// Writes to the tables can't commit between 1 and 4, so every connection sees
// the tables exactly at Position. The lock is held only for steps 2 and 3, not
// while the caller reads.
//
// If ctx is done while StartSnapshot runs, the statement in flight on each of
// its connections is killed, so a waiting LOCK TABLES returns promptly. Use
// KillOnDone to extend that to the caller's reads.
func StartSnapshot(ctx context.Context, cp dbconfigs.Connector, opts SnapshotOptions) (*Snapshot, error) {
	if len(opts.Tables) == 0 {
		return nil, vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, "snapshot needs at least one table")
	}
	n := opts.Conns
	if n <= 0 {
		n = 1
	}
	lockWait := opts.LockWaitTimeout
	if lockWait <= 0 {
		lockWait = snapshotLockWaitTimeout
	}

	snap := &Snapshot{cp: cp}
	ok := false
	defer func() {
		if !ok {
			snap.Close()
		}
	}()
	for range n {
		conn, err := mysqlConnect(ctx, cp)
		if err != nil {
			return nil, err
		}
		snap.Conns = append(snap.Conns, conn)
	}

	lockConn, err := mysqlConnect(ctx, cp)
	if err != nil {
		return nil, err
	}
	defer func() {
		// Always unlock, even if LOCK TABLES failed.
		if _, err := lockConn.ExecuteFetch("unlock tables", 0, false); err != nil {
			log.Warn("Unlock tables failed", slog.Any("error", err))
		}
		lockConn.Close()
	}()

	stop := KillOnDone(ctx, cp, append([]*mysql.Conn{lockConn}, snap.Conns...)...)
	defer stop()

	seconds := int((lockWait + time.Second - 1) / time.Second)
	if _, err := lockConn.ExecuteFetch(fmt.Sprintf("set session lock_wait_timeout = %d", seconds), 1, false); err != nil {
		return nil, vterrors.Wrapf(err, "failed to set session lock_wait_timeout = %d", seconds)
	}
	clauses := make([]string, 0, len(opts.Tables))
	for _, table := range opts.Tables {
		clauses = append(clauses, sqlparser.String(sqlparser.NewIdentifierCS(table))+" read")
	}
	if _, err := lockConn.ExecuteFetch("lock tables "+strings.Join(clauses, ", "), 1, false); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, vterrors.Wrapf(err, "failed to lock %d table(s) for a snapshot", len(clauses))
	}
	pos, err := lockConn.PrimaryPosition()
	if err != nil {
		return nil, err
	}
	for _, conn := range snap.Conns {
		if err := beginSnapshotTransaction(conn); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snap.Position = pos
	ok = true
	return snap, nil
}

// StartLockFreeSnapshot starts a consistent snapshot on one connection
// without locking any table, so that writes never wait for it. Its position
// isn't exact: it returns low and high, which bound it. Every transaction in
// low is in the snapshot, and every transaction in the snapshot is in high.
//
// MySQL makes a transaction's rows visible in the engine before it adds the
// transaction's GTID to gtid_executed, so gtid_executed read after the
// snapshot can miss a transaction the snapshot sees. A GTID is owned from
// when it is assigned, before the engine commit, until it is in
// gtid_executed. So high is gtid_owned, read after the snapshot, and then
// gtid_executed: each GTID the snapshot sees is in one of the two. Reading
// gtid_owned first means a GTID that moves from owned to executed in
// between is still read.
//
// The returned Snapshot's Position is low. It needs MySQL's GTID sets; with
// another flavor, or a gtid_owned it can't parse, it returns an error.
//
// See LockFreeSnapshotOptions for opts.
func StartLockFreeSnapshot(ctx context.Context, cp dbconfigs.Connector, opts LockFreeSnapshotOptions) (_ *Snapshot, low, high replication.Position, err error) {
	snap := &Snapshot{cp: cp}
	ok := false
	defer func() {
		if !ok {
			snap.Close()
		}
	}()
	conn, err := mysqlConnect(ctx, cp)
	if err != nil {
		return nil, low, high, err
	}
	snap.Conns = append(snap.Conns, conn)
	stop := KillOnDone(ctx, cp, conn)
	defer stop()

	if !opts.After.IsZero() && opts.Wait > 0 {
		// The result says whether the wait timed out; either way, low is
		// read next, and the caller checks it against After.
		q := fmt.Sprintf("select wait_for_executed_gtid_set(%s, %.3f)", sqltypes.EncodeStringSQL(opts.After.GTIDSet.String()), opts.Wait.Seconds())
		if _, err := conn.ExecuteFetch(q, 1, false); err != nil {
			return nil, low, high, err
		}
	}
	if low, err = conn.PrimaryPosition(); err != nil {
		return nil, low, high, err
	}
	if opts.Pause != nil {
		opts.Pause()
	}
	if err := beginSnapshotTransaction(conn); err != nil {
		return nil, low, high, err
	}
	if opts.Pause != nil {
		opts.Pause()
	}
	qr, err := conn.ExecuteFetch("select @@global.gtid_owned", 1, false)
	if err != nil {
		return nil, low, high, err
	}
	if len(qr.Rows) != 1 {
		return nil, low, high, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected result for gtid_owned: %v", qr.Rows)
	}
	owned := qr.Rows[0][0].ToString()
	executed, err := conn.PrimaryPosition()
	if err != nil {
		return nil, low, high, err
	}
	set, isMySQL := executed.GTIDSet.(replication.Mysql56GTIDSet)
	if !isMySQL {
		return nil, low, high, vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "a lock-free snapshot needs MySQL GTIDs, not %T", executed.GTIDSet)
	}
	if set, err = addGTIDOwned(set, owned); err != nil {
		return nil, low, high, err
	}
	high = replication.Position{GTIDSet: set}
	if err := ctx.Err(); err != nil {
		return nil, low, high, err
	}
	snap.Position = low
	ok = true
	return snap, low, high, nil
}

// LockFreeSnapshotOptions configures StartLockFreeSnapshot.
type LockFreeSnapshotOptions struct {
	// After, if set, is a position low should include: before it reads
	// low, StartLockFreeSnapshot waits up to Wait for gtid_executed to
	// include After. MySQL can send a transaction to binlog streams before
	// it adds the transaction's GTID to gtid_executed: between its group
	// commit's sync and commit stages, which on a semi-sync primary include
	// waiting for a replica's acknowledgment. So a stream's position, read
	// just before the snapshot, can be ahead of gtid_executed.
	After replication.Position
	Wait  time.Duration
	// Pause, if set, is called after low is read and after the snapshot
	// starts, so that tests can widen the window between low and high.
	Pause func()
}

// ParseGTIDOwned parses @@global.gtid_owned, a list of GTIDs each followed
// by the ID of the thread that owns it, as in "uuid:5#12,uuid:6#14".
func ParseGTIDOwned(s string) (replication.Mysql56GTIDSet, error) {
	return addGTIDOwned(replication.Mysql56GTIDSet{}, s)
}

// addGTIDOwned adds the GTIDs of gtid_owned s to set. Adding them one by one
// merges adjacent ones into one interval, as Contains expects.
func addGTIDOwned(set replication.Mysql56GTIDSet, s string) (replication.Mysql56GTIDSet, error) {
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if i := strings.IndexByte(part, '#'); i >= 0 {
			part = part[:i]
		}
		if part == "" {
			continue
		}
		gtid, err := replication.ParseMysql56GTID(part)
		if err != nil {
			return nil, err
		}
		set = set.AddGTID(gtid).(replication.Mysql56GTIDSet)
	}
	return set, nil
}

// Close rolls back each connection's transaction and closes it.
func (s *Snapshot) Close() {
	for _, conn := range s.Conns {
		_, _ = conn.ExecuteFetch("rollback", 1, false)
		conn.Close()
	}
	s.Conns = nil
}

// KillOnDone kills the statements running on conns, on a new connection from
// cp, once ctx is done. Calling the returned stop function cancels that. It
// returns false if the kill already started, in which case conns should not be
// reused.
func KillOnDone(ctx context.Context, cp dbconfigs.Connector, conns ...*mysql.Conn) (stop func() bool) {
	ids := make([]int64, 0, len(conns))
	for _, conn := range conns {
		ids = append(ids, conn.ID())
	}
	var wg sync.WaitGroup
	wg.Add(1)
	stopAfter := context.AfterFunc(ctx, func() {
		defer wg.Done()
		// ctx is done, so the kill uses its own short deadline.
		killCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		killConn, err := mysqlConnect(killCtx, cp)
		if err != nil {
			log.Warn("Could not connect to kill snapshot connections", slog.Any("error", err))
			return
		}
		defer killConn.Close()
		for _, id := range ids {
			if _, err := killConn.ExecuteFetch(fmt.Sprintf("kill %d", id), 1, false); err != nil {
				log.Warn("Could not kill snapshot connection", slog.Int64("connection_id", id), slog.Any("error", err))
			}
		}
	})
	return func() bool {
		if stopAfter() {
			return true
		}
		// The kill is running or done; wait so the caller never races it.
		wg.Wait()
		return false
	}
}

// beginSnapshotTransaction starts the read-only consistent-snapshot
// transaction that every snapshot connection uses.
func beginSnapshotTransaction(conn *mysql.Conn) error {
	if _, err := conn.ExecuteFetch("set transaction isolation level repeatable read", 1, false); err != nil {
		return err
	}
	if _, err := conn.ExecuteFetch("start transaction with consistent snapshot, read only", 1, false); err != nil {
		return err
	}
	if _, err := conn.ExecuteFetch("set @@session.time_zone = '+00:00'", 1, false); err != nil {
		return err
	}
	return nil
}
