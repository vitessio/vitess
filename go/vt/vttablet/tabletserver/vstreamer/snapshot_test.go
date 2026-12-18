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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

func TestStartSnapshotNeedsTables(t *testing.T) {
	_, err := StartSnapshot(t.Context(), env.TabletEnv.Config().DB.AppWithDB(), SnapshotOptions{})
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
}

// TestStartSnapshotSharedView checks that all connections of a snapshot see
// the same rows across two tables, matching the snapshot position, while
// writers keep committing to both tables.
func TestStartSnapshotSharedView(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	execStatements(t, []string{
		"create table snap_a(id int, primary key(id))",
		"create table snap_b(id int, primary key(id))",
		"insert into snap_a values (1)",
		"insert into snap_b values (1)",
	})
	t.Cleanup(func() { execStatements(t, []string{"drop table snap_a", "drop table snap_b"}) })

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// Each writer transaction inserts the same id into both tables, so in any
	// consistent view the two tables have the same row count.
	var next atomic.Int64
	next.Store(1)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			cp := env.TabletEnv.Config().DB.AppWithDB()
			conn, err := cp.Connect(context.Background())
			if err != nil {
				t.Errorf("connect: %v", err)
				return
			}
			defer conn.Close()
			for ctx.Err() == nil {
				id := next.Add(1)
				for _, q := range []string{
					"begin",
					fmt.Sprintf("insert into snap_a values (%d)", id),
					fmt.Sprintf("insert into snap_b values (%d)", id),
					"commit",
				} {
					if _, err := conn.ExecuteFetch(q, 0, false); err != nil {
						t.Errorf("%s: %v", q, err)
						return
					}
				}
			}
		})
	}
	t.Cleanup(func() { cancel(); wg.Wait() })

	time.Sleep(100 * time.Millisecond)
	snap, err := StartSnapshot(ctx, env.TabletEnv.Config().DB.AppWithDB(), SnapshotOptions{
		Tables: []string{"snap_a", "snap_b"},
		Conns:  3,
	})
	require.NoError(t, err)
	defer snap.Close()
	require.Len(t, snap.Conns, 3)
	assert.False(t, snap.Position.IsZero())

	// Let more writes commit after the snapshot.
	time.Sleep(100 * time.Millisecond)

	var counts []string
	for _, conn := range snap.Conns {
		qr, err := conn.ExecuteFetch("select (select count(*) from snap_a), (select count(*) from snap_b)", 1, false)
		require.NoError(t, err)
		a, b := qr.Rows[0][0].ToString(), qr.Rows[0][1].ToString()
		assert.Equal(t, a, b, "both tables must be read at the same point")
		counts = append(counts, a)
	}
	for _, c := range counts[1:] {
		assert.Equal(t, counts[0], c, "every connection must see the same snapshot")
	}

	// The tables are not locked once StartSnapshot returns.
	execStatement(t, "insert into snap_a values (-1)")
}

// TestStartSnapshotCancel checks that cancelling the context ends a
// StartSnapshot that is waiting for a table lock, well before
// lock_wait_timeout.
func TestStartSnapshotCancel(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	execStatements(t, []string{"create table snap_c(id int, primary key(id))"})
	t.Cleanup(func() { execStatements(t, []string{"drop table snap_c"}) })

	cp := env.TabletEnv.Config().DB.AppWithDB()
	holder, err := cp.Connect(t.Context())
	require.NoError(t, err)
	defer holder.Close()
	_, err = holder.ExecuteFetch("lock tables snap_c write", 0, false)
	require.NoError(t, err)
	defer holder.ExecuteFetch("unlock tables", 0, false)

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = StartSnapshot(ctx, cp, SnapshotOptions{
		Tables:          []string{"snap_c"},
		LockWaitTimeout: 30 * time.Second,
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 10*time.Second)
}

// TestStartSnapshotLockWaitTimeout checks that LockWaitTimeout bounds the wait.
func TestStartSnapshotLockWaitTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	execStatements(t, []string{"create table snap_d(id int, primary key(id))"})
	t.Cleanup(func() { execStatements(t, []string{"drop table snap_d"}) })

	cp := env.TabletEnv.Config().DB.AppWithDB()
	holder, err := cp.Connect(t.Context())
	require.NoError(t, err)
	defer holder.Close()
	_, err = holder.ExecuteFetch("lock tables snap_d write", 0, false)
	require.NoError(t, err)
	defer holder.ExecuteFetch("unlock tables", 0, false)

	start := time.Now()
	_, err = StartSnapshot(t.Context(), cp, SnapshotOptions{
		Tables:          []string{"snap_d"},
		LockWaitTimeout: time.Second,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Lock wait timeout")
	assert.Less(t, time.Since(start), 10*time.Second)
}

func TestKillOnDoneStop(t *testing.T) {
	cp := env.TabletEnv.Config().DB.AppWithDB()
	conn, err := cp.Connect(t.Context())
	require.NoError(t, err)
	defer conn.Close()

	ctx, cancel := context.WithCancel(t.Context())
	stop := KillOnDone(ctx, cp, conn)
	assert.True(t, stop(), "stop before cancel must prevent the kill")
	cancel()
	_, err = conn.ExecuteFetch("select 1", 1, false)
	require.NoError(t, err, "the connection must not have been killed")

	ctx, cancel = context.WithCancel(t.Context())
	stop = KillOnDone(ctx, cp, conn)
	cancel()
	assert.False(t, stop(), "stop after cancel must report that the kill ran")
	_, err = conn.ExecuteFetch("select 1", 1, false)
	require.Error(t, err, "the connection must have been killed")
}

// TestStartLockFreeSnapshot: low holds what was executed before the snapshot,
// and high also holds a GTID that a session owns but hasn't executed, as a
// transaction does between its engine commit and its GTID reaching
// gtid_executed.
func TestStartLockFreeSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	execStatements(t, []string{"create table snap_lf(id int, primary key(id))", "insert into snap_lf values (1)"})
	t.Cleanup(func() { execStatements(t, []string{"drop table snap_lf"}) })

	cp := env.TabletEnv.Config().DB.DbaWithDB()
	owner, err := cp.Connect(t.Context())
	require.NoError(t, err)
	defer owner.Close()
	qr, err := owner.ExecuteFetch("select @@global.server_uuid", 1, false)
	require.NoError(t, err)
	gtid := qr.Rows[0][0].ToString() + ":1000000"
	for _, q := range []string{"set gtid_next = '" + gtid + "'", "begin", "insert into snap_lf values (2)"} {
		_, err := owner.ExecuteFetch(q, 0, false)
		require.NoError(t, err, q)
	}
	defer func() {
		_, _ = owner.ExecuteFetch("rollback", 0, false)
		_, _ = owner.ExecuteFetch("set gtid_next = 'automatic'", 0, false)
	}()

	var pauses int
	snap, low, high, err := StartLockFreeSnapshot(t.Context(), cp, LockFreeSnapshotOptions{Pause: func() { pauses++ }})
	require.NoError(t, err)
	defer snap.Close()
	assert.Equal(t, 2, pauses)
	assert.True(t, snap.Position.Equal(low))
	assert.True(t, high.AtLeast(low))
	owned, err := replication.ParseMysql56GTIDSet(gtid)
	require.NoError(t, err)
	assert.False(t, low.GTIDSet.Contains(owned), "low holds %s", gtid)
	assert.True(t, high.GTIDSet.Contains(owned), "high %v lacks the owned %s", high, gtid)

	// The snapshot reads without the uncommitted row.
	qr, err = snap.Conns[0].ExecuteFetch("select count(*) from snap_lf", 1, false)
	require.NoError(t, err)
	assert.Equal(t, "1", qr.Rows[0][0].ToString())

	// After: a GTID that never reaches gtid_executed times the wait out,
	// and low still lacks it.
	after := replication.Position{GTIDSet: low.GTIDSet.Union(owned)}
	start := time.Now()
	snap2, low2, _, err := StartLockFreeSnapshot(t.Context(), cp, LockFreeSnapshotOptions{After: after, Wait: 300 * time.Millisecond})
	require.NoError(t, err)
	snap2.Close()
	assert.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)
	assert.False(t, low2.AtLeast(after))

	// The next GTID, executed while the snapshot waits for it, is in low.
	// (Committing the owned GTID instead would leave a gap in
	// gtid_executed, which other tests don't expect.)
	for _, q := range []string{"rollback", "set gtid_next = 'automatic'"} {
		_, err := owner.ExecuteFetch(q, 0, false)
		require.NoError(t, err, q)
	}
	pos := primaryPosition(t)
	index := strings.LastIndexByte(pos, '-')
	last, err := strconv.Atoi(pos[index+1:])
	require.NoError(t, err, pos)
	next, err := replication.DecodePosition(pos[:index+1] + strconv.Itoa(last+1))
	require.NoError(t, err)
	after = next
	inserted := make(chan error, 1)
	go func() {
		time.Sleep(200 * time.Millisecond)
		_, err := owner.ExecuteFetch("insert into snap_lf values (2)", 0, false)
		inserted <- err
	}()
	snap3, low3, _, err := StartLockFreeSnapshot(t.Context(), cp, LockFreeSnapshotOptions{After: after, Wait: 10 * time.Second})
	require.NoError(t, <-inserted)
	require.NoError(t, err)
	defer snap3.Close()
	assert.True(t, low3.AtLeast(after), "low %v lacks %v", low3, after)
	qr, err = snap3.Conns[0].ExecuteFetch("select count(*) from snap_lf", 1, false)
	require.NoError(t, err)
	assert.Equal(t, "2", qr.Rows[0][0].ToString())
}

func TestParseGTIDOwned(t *testing.T) {
	const a, b = "3e11fa47-71ca-11e1-9e33-c80aa9429562", "3e11fa47-71ca-11e1-9e33-c80aa9429563"
	for in, want := range map[string]string{
		"":                                       "",
		a + ":5#12":                              a + ":5",
		a + ":5#12," + a + ":6#14," + b + ":2#3": a + ":5-6," + b + ":2",
		" " + a + ":7#1 ":                        a + ":7",
	} {
		got, err := ParseGTIDOwned(in)
		require.NoError(t, err, in)
		w, err := replication.ParseMysql56GTIDSet(want)
		require.NoError(t, err)
		assert.True(t, got.Contains(w) && w.Contains(got), "%q: got %v, want %v", in, got, w)
	}
	_, err := ParseGTIDOwned("not a gtid#1")
	assert.Error(t, err)
}
