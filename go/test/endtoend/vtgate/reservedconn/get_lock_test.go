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

package reservedconn

import (
	"sync/atomic"
	"testing"
	"time"

	"vitess.io/vitess/go/test/endtoend/utils"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
)

func TestLockUnlock(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.AssertMatches(t, conn, `select release_lock('lock name')`, `[[NULL]]`)
	utils.AssertMatches(t, conn, `select get_lock('lock name', 2)`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn, `select get_lock('lock name', 2)`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn, `select is_free_lock('lock name')`, `[[INT64(0)]]`)
	assert.NotEmpty(t,
		utils.Exec(t, conn, `select is_used_lock('lock name')`))
	utils.AssertMatches(t, conn, `select release_lock('lock name')`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn, `select release_all_locks()`, `[[UINT64(1)]]`)
	utils.AssertMatches(t, conn, `select release_lock('lock name')`, `[[NULL]]`)
}

func TestLocksDontIntersect(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()
	conn2, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn2.Close()

	utils.AssertMatches(t, conn1, `select get_lock('lock1', 2)`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn2, `select get_lock('lock2', 2)`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn1, `select release_lock('lock1')`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn2, `select release_lock('lock2')`, `[[INT64(1)]]`)
}

func TestLocksIntersect(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()
	conn2, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn2.Close()

	utils.AssertMatches(t, conn1, `select get_lock('lock1', 100)`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn2, `select get_lock('lock2', 100)`, `[[INT64(1)]]`)

	// Locks will not succeed.
	utils.AssertMatches(t, conn1, `select get_lock('lock2', 1)`, `[[INT64(0)]]`)
	utils.AssertMatches(t, conn2, `select get_lock('lock1', 1)`, `[[INT64(0)]]`)
	utils.AssertMatches(t, conn1, `select release_lock('lock2')`, `[[INT64(0)]]`)
	utils.AssertMatches(t, conn2, `select release_lock('lock1')`, `[[INT64(0)]]`)

	utils.AssertMatches(t, conn1, `select release_lock('lock1')`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn2, `select release_lock('lock2')`, `[[INT64(1)]]`)
}

func TestLocksAreExplicitlyReleaseAndRegrab(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()
	conn2, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn2.Close()

	utils.AssertMatches(t, conn1, `select get_lock('lock', 2)`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn1, `select release_lock('lock')`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn2, `select get_lock('lock', 2)`, `[[INT64(1)]]`)
}

func TestLocksAreReleasedWhenConnectionIsClosed(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()
	conn2, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn2.Close()

	utils.AssertMatches(t, conn1, `select get_lock('lock', 2)`, `[[INT64(1)]]`)
	conn1.Close()

	utils.AssertMatches(t, conn2, `select get_lock('lock', 2)`, `[[INT64(1)]]`)
}

func TestLocksBlockEachOther(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()

	// in the first connection, grab a lock
	utils.AssertMatches(t, conn1, `select get_lock('lock', 2)`, `[[INT64(1)]]`)

	var released atomic.Bool

	go func() {
		conn2, err := mysql.Connect(t.Context(), &vtParams)
		if !assert.NoError(t, err) {
			return
		}
		defer conn2.Close()

		// in the second connection, we try to grab a lock, and should get blocked
		utils.AssertMatches(t, conn2, `select get_lock('lock', 2)`, `[[INT64(1)]]`)
		assert.True(t, released.Load(), "was not blocked by get_lock")
		utils.AssertMatches(t, conn2, `select release_lock('lock')`, `[[INT64(1)]]`)
	}()

	time.Sleep(1 * time.Second)

	released.Store(true)
	utils.AssertMatches(t, conn1, `select release_lock('lock')`, `[[INT64(1)]]`)
}

func TestLocksBlocksWithTx(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()

	// in the first connection, grab a lock
	utils.AssertMatches(t, conn1, `select get_lock('lock', 2)`, `[[INT64(1)]]`)
	utils.Exec(t, conn1, "begin")
	utils.Exec(t, conn1, "insert into test(id, val1) values(1,'1')") // -80
	utils.Exec(t, conn1, "commit")

	var released atomic.Bool

	go func() {
		conn2, err := mysql.Connect(t.Context(), &vtParams)
		if !assert.NoError(t, err) {
			return
		}
		defer conn2.Close()

		// in the second connection, we try to grab a lock, and should get blocked
		utils.AssertMatches(t, conn2, `select get_lock('lock', 2)`, `[[INT64(1)]]`)
		assert.True(t, released.Load(), "was not blocked by get_lock")
		utils.AssertMatches(t, conn2, `select release_lock('lock')`, `[[INT64(1)]]`)
	}()

	time.Sleep(1 * time.Second)

	released.Store(true)
	utils.AssertMatches(t, conn1, `select release_lock('lock')`, `[[INT64(1)]]`)
	utils.Exec(t, conn1, "delete from test")
}

func TestLocksWithTxFailure(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()

	conn2, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn2.Close()

	// in the first connection, grab a lock for infinite time
	utils.AssertMatches(t, conn1, `select get_lock('lock', -1)`, `[[INT64(1)]]`)

	utils.Exec(t, conn1, "use `ks:80-`")
	utils.Exec(t, conn1, "begin")
	qr := utils.Exec(t, conn1, "select connection_id()")
	utils.Exec(t, conn1, "use ks")
	// kill the mysql connection shard which has transaction open.
	vttablet1 := clusterInstance.Keyspaces[0].Shards[1].PrimaryTablet() // 80-
	vttablet1.VttabletProcess.QueryTablet("kill "+qr.Rows[0][0].ToString(), keyspaceName, false)

	// transaction fails on commit.
	_, err = conn1.ExecuteFetch("commit", 1, true)
	require.Error(t, err)

	// in the second connection, lock acquisition should fail as first connection still hold the lock though the transaction has failed.
	utils.AssertMatches(t, conn2, `select get_lock('lock', 2)`, `[[INT64(0)]]`)
	utils.AssertMatches(t, conn2, `select release_lock('lock')`, `[[INT64(0)]]`)
}

func TestLocksWithTxOngoingAndReleaseLock(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.AssertMatches(t, conn, `select get_lock('lock', -1)`, `[[INT64(1)]]`)
	utils.Exec(t, conn, "begin")
	utils.Exec(t, conn, "insert into test(id, val1) values(1,'1')")
	utils.AssertMatches(t, conn, `select release_lock('lock')`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn, `select id, val1 from test where id = 1`, `[[INT64(1) VARCHAR("1")]]`)
	utils.Exec(t, conn, "rollback")
	assertIsEmpty(t, conn, `select id, val1 from test where id = 1`)
}

func TestLocksWithTxOngoingAndLockFails(t *testing.T) {
	conn1, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn1.Close()

	conn2, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn2.Close()

	utils.AssertMatches(t, conn2, `select get_lock('lock', -1)`, `[[INT64(1)]]`)

	utils.Exec(t, conn1, "begin")
	utils.Exec(t, conn1, "insert into test(id, val1) values(1,'1')")
	utils.AssertMatches(t, conn1, `select get_lock('lock', 1)`, `[[INT64(0)]]`)
	utils.AssertMatches(t, conn1, `select id, val1 from test where id = 1`, `[[INT64(1) VARCHAR("1")]]`)
	utils.Exec(t, conn1, "rollback")
	assertIsEmpty(t, conn1, `select id, val1 from test where id = 1`)

	utils.AssertMatches(t, conn2, `select get_lock('lock', -1)`, `[[INT64(1)]]`)
}

func TestLocksKeepLockConnectionActive(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.AssertMatches(t, conn, `select get_lock('lock', -1)`, `[[INT64(1)]]`)
	time.Sleep(3 * time.Second)                                            // lock heartbeat time is 2 seconds.
	utils.AssertMatches(t, conn, `select * from test where id = 42`, `[]`) // this will trigger heartbeat.
	time.Sleep(3 * time.Second)                                            // lock connection will not timeout after 5 seconds.
	utils.AssertMatches(t, conn, `select is_free_lock('lock')`, `[[INT64(0)]]`)
}

func TestLocksResetLockOnTimeout(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.AssertMatches(t, conn, `select get_lock('lock', -1)`, `[[INT64(1)]]`)
	time.Sleep(6 * time.Second) // lock connection timeout is 5 seconds.
	utils.AssertContainsError(t, conn, `select is_free_lock('lock')`, "held locks released")
	utils.AssertMatches(t, conn, `select is_free_lock('lock')`, `[[INT64(1)]]`)
}

func TestLockWaitOnConnTimeoutWithTxNext(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.AssertMatches(t, conn, `select get_lock('lock', 5)`, `[[INT64(1)]]`)
	time.Sleep(1 * time.Second)
	utils.AssertMatches(t, conn, `select release_lock('lock')`, `[[INT64(1)]]`)
	time.Sleep(12 * time.Second) // wait for reserved connection timeout of 5 seconds and some buffer
	_ = utils.Exec(t, conn, `begin`)
	_ = utils.Exec(t, conn, `insert into test(id, val1) values (1, 'msg')`)
	time.Sleep(1 * time.Second) // some wait for rollback to kick in (won't happen after fix)
	utils.AssertMatches(t, conn, `select id, val1 from test where val1 = 'msg'`, `[[INT64(1) VARCHAR("msg")]]`)
	_ = utils.Exec(t, conn, `commit`)
}

// TestTargetedSetEvaluatesLockFunctionOnReservedConn checks that a targeted
// session's SET whose expression is a lock function is evaluated on the
// reserved connection the SET is then applied to: the tablet refuses get_lock()
// outside a reserved connection, and the lock has to be held by the connection
// the session keeps, so that the session can release it.
func TestTargetedSetEvaluatesLockFunctionOnReservedConn(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer conn.Close()

	utils.Exec(t, conn, "use `ks:-80`")
	// group_concat_max_len is applied through a reserved connection, unlike
	// the Vitess-aware settings such as sql_select_limit.
	utils.Exec(t, conn, `set @@group_concat_max_len = get_lock('targeted set', 2)`)
	utils.AssertMatches(t, conn, `select @@group_concat_max_len`, `[[INT64(1)]]`)
	utils.AssertMatches(t, conn, `select is_free_lock('targeted set')`, `[[INT64(0)]]`)
	utils.AssertMatches(t, conn, `select release_lock('targeted set')`, `[[INT64(1)]]`)
}

// TestLockNameUnderSessionTimeZone: a lock connection reserved before a SET
// of time_zone catches up before its next lock query, so MySQL derives a lock
// name from time_zone as vtgate does.
func TestLockNameUnderSessionTimeZone(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	other, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	defer other.Close()

	utils.AssertMatches(t, conn, `select get_lock('time zone', 2)`, `[[INT64(1)]]`)
	utils.Exec(t, conn, `set time_zone = '+01:00'`)
	// a user variable keeps the planner from folding the name
	utils.Exec(t, conn, `set @epoch = 0`)
	utils.AssertMatches(t, conn, `select get_lock(from_unixtime(@epoch), 2)`, `[[INT64(1)]]`)

	qr := utils.Exec(t, other, `select is_used_lock('1970-01-01 01:00:00')`)
	require.Len(t, qr.Rows, 1)
	assert.False(t, qr.Rows[0][0].IsNull(), "MySQL holds the lock under the name vtgate derived")
	utils.Exec(t, conn, `select release_all_locks()`)
}

// TestReleaseLockAfterRefusedSet: with only a lock connection held, a SET of a time zone
// MySQL refuses is stored, as the SET doesn't send to the lock connection.
// The lock connection's catch-up before its next lock function fails, but the
// lock function still runs, so release_lock() releases the lock.
func TestReleaseLockAfterRefusedSet(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	utils.AssertMatches(t, conn, `select get_lock('bad set', 2)`, `[[INT64(1)]]`)
	utils.Exec(t, conn, `set time_zone = 'No/Such_Zone'`)
	utils.AssertMatches(t, conn, `select release_lock('bad set')`, `[[INT64(1)]]`)
}

// TestReleaseLockAfterPrivilegeRefusedSet: with only a lock connection, the
// session stores a set of min_examined_row_limit unchecked. MySQL refuses
// its catch-up with 1227, since vt_app lacks SESSION_VARIABLES_ADMIN, and
// release_lock() still releases the lock.
func TestReleaseLockAfterPrivilegeRefusedSet(t *testing.T) {
	conn, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	utils.AssertMatches(t, conn, `select get_lock('no privilege', 2)`, `[[INT64(1)]]`)
	utils.Exec(t, conn, `set min_examined_row_limit = 10`)
	utils.AssertMatches(t, conn, `select release_lock('no privilege')`, `[[INT64(1)]]`)

	other, err := mysql.Connect(t.Context(), &vtParams)
	require.NoError(t, err)
	t.Cleanup(other.Close)
	utils.AssertMatches(t, other, `select is_free_lock('no privilege')`, `[[INT64(1)]]`)
}
