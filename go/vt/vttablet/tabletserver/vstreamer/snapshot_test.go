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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
