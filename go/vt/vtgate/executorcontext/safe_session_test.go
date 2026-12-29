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

package executorcontext

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/mysql/sqlmode"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
)

type fakeInfo struct {
	transactionID int64
	reservedID    int64
	alias         *topodatapb.TabletAlias
}

func (s *fakeInfo) TransactionID() int64 {
	return s.transactionID
}

func (s *fakeInfo) ReservedID() int64 {
	return s.reservedID
}

func (s *fakeInfo) RowsAffected() bool {
	return false
}

func (s *fakeInfo) Alias() *topodatapb.TabletAlias {
	return s.alias
}

func info(txId, uid int) ShardActionInfo {
	return &fakeInfo{transactionID: int64(txId), alias: &topodatapb.TabletAlias{Cell: "cell", Uid: uint32(uid)}}
}

// TestFailToMultiShardWhenSetToSingleDb tests that single db transactions fails on going multi shard.
func TestFailToMultiShardWhenSetToSingleDb(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{
		InTransaction: true, TransactionMode: vtgatepb.TransactionMode_SINGLE,
	})

	err := session.AppendOrUpdate(
		&querypb.Target{Keyspace: "keyspace", Shard: "0"},
		info(1, 0),
		nil,
		vtgatepb.TransactionMode_SINGLE)
	require.NoError(t, err)
	err = session.AppendOrUpdate(
		&querypb.Target{Keyspace: "keyspace", Shard: "1"},
		info(1, 1),
		nil,
		vtgatepb.TransactionMode_SINGLE)
	require.Error(t, err)
}

// TestSingleDbUpdateToMultiShard tests that a single db transaction cannot be updated to multi shard.
func TestSingleDbUpdateToMultiShard(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{
		InTransaction: true, TransactionMode: vtgatepb.TransactionMode_SINGLE,
	})

	// shard session s0 due to a vindex query
	session.execReadQuery = true
	err := session.AppendOrUpdate(
		&querypb.Target{Keyspace: "keyspace", Shard: "0"},
		info(1, 0),
		nil,
		vtgatepb.TransactionMode_SINGLE)
	require.NoError(t, err)
	session.execReadQuery = false

	// shard session s1
	err = session.AppendOrUpdate(
		&querypb.Target{Keyspace: "keyspace", Shard: "1"},
		info(1, 1),
		nil,
		vtgatepb.TransactionMode_SINGLE)
	require.NoError(t, err)

	// shard session s0 with normal query
	err = session.AppendOrUpdate(
		&querypb.Target{Keyspace: "keyspace", Shard: "0"},
		info(1, 1),
		session.ShardSessions[0],
		vtgatepb.TransactionMode_SINGLE)
	require.Error(t, err)
}

// TestSingleDbPreFailOnFind tests that finding a shard session fails
// if already shard session exists on another shard and the query is not from vindex.
func TestSingleDbPreFailOnFind(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{
		InTransaction: true, TransactionMode: vtgatepb.TransactionMode_SINGLE,
	})

	// shard session s0 due to a vindex query
	session.execReadQuery = true
	err := session.AppendOrUpdate(
		&querypb.Target{Keyspace: "keyspace", Shard: "0"},
		info(1, 0),
		nil,
		vtgatepb.TransactionMode_SINGLE)
	require.NoError(t, err)
	session.execReadQuery = false

	// shard session s1
	err = session.AppendOrUpdate(
		&querypb.Target{Keyspace: "keyspace", Shard: "1"},
		info(1, 1),
		nil,
		vtgatepb.TransactionMode_SINGLE)
	require.NoError(t, err)

	// shard session s1 for normal query again - should not fail as already part of the session.
	sessionInfo, err := session.FindAndChangeSessionIfInSingleTxMode(
		"keyspace",
		"1",
		topodatapb.TabletType_UNKNOWN,
		vtgatepb.TransactionMode_SINGLE)
	require.NoError(t, err)
	ss := sessionInfo.ShardSession
	require.NotNil(t, ss)
	require.False(t, ss.ReadOnly)
	require.EqualValues(t, 1, ss.TabletAlias.Uid)

	// shard session s0 for normal query
	_, err = session.FindAndChangeSessionIfInSingleTxMode(
		"keyspace",
		"0",
		topodatapb.TabletType_UNKNOWN,
		vtgatepb.TransactionMode_SINGLE)
	require.Error(t, err)
}

func TestPrequeries(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{
		SystemVariables: map[string]string{
			"s1": "'apa'",
			"s2": "42",
		},
	})

	want := []string{"set s1 = 'apa', s2 = 42"}
	preQueries := session.SetPreQueries()

	assert.Equalf(t, want, preQueries, "got %v but wanted %v", preQueries, want)
}

func TestTimeZone(t *testing.T) {
	testCases := []struct {
		tz   string
		want string
	}{
		{
			tz:   "",
			want: time.Local.String(),
		},
		{
			tz:   "'Europe/Amsterdam'",
			want: "Europe/Amsterdam",
		},
		{
			tz:   "'+02:00'",
			want: "UTC+02:00",
		},
		{
			tz:   "foo",
			want: time.Local.String(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.tz, func(t *testing.T) {
			sysvars := map[string]string{}
			if tc.tz != "" {
				sysvars["time_zone"] = tc.tz
			}
			session := NewSafeSession(&vtgatepb.Session{
				SystemVariables: sysvars,
			})

			assert.Equal(t, tc.want, session.TimeZone().String())
		})
	}
}

// TestTargetTabletAlias tests the SetTargetTabletAlias and GetTargetTabletAlias methods.
func TestTargetTabletAlias(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})

	// Test: initially nil
	assert.Nil(t, session.GetTargetTabletAlias())

	// Test: Set and get
	alias := &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}
	session.SetTargetTabletAlias(alias)
	got := session.GetTargetTabletAlias()
	assert.Equal(t, alias, got)

	// Test: Clear (set to nil)
	session.SetTargetTabletAlias(nil)
	assert.Nil(t, session.GetTargetTabletAlias())
}

// The reserved-connection keepalive is a request-level ExecuteRequest field
// (see queryservice.ContextWithReservedConnKeepAlive), not an ExecuteOptions
// field, precisely so that a client-supplied session cannot carry it — through
// this vtgate or through one predating the feature, which would relay unknown
// option fields to the tablet verbatim. The tablet-side regression test for
// that relay lives with the TabletServer keepalive tests.

func TestClearPrepareData(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})

	// Clearing a name that was never stored is a no-op, including before
	// any statement has been stored at all (nil map).
	session.ClearPrepareData("absent")

	session.StorePrepareData("stmt", &vtgatepb.PrepareData{PrepareStatement: "select 1"})
	require.NotNil(t, session.GetPrepareData("stmt"))

	session.ClearPrepareData("stmt")
	require.Nil(t, session.GetPrepareData("stmt"))
}

func TestPrepareDataConcurrentAccess(t *testing.T) {
	// A session can be accessed from multiple goroutines, which is why
	// StorePrepareData and GetPrepareData hold the session mutex.
	// ClearPrepareData must do the same: an unsynchronized delete on the
	// PrepareStatement map alongside the locked accessors is a map race
	// that crashes the process. This test fails under the race detector
	// if any of the three accessors skips the lock.
	session := NewSafeSession(&vtgatepb.Session{})

	var wg sync.WaitGroup
	for i := range 100 {
		name := fmt.Sprintf("stmt_%d", i%4)
		wg.Add(3)
		go func() {
			defer wg.Done()
			session.StorePrepareData(name, &vtgatepb.PrepareData{PrepareStatement: "select 1"})
		}()
		go func() {
			defer wg.Done()
			session.GetPrepareData(name)
		}()
		go func() {
			defer wg.Done()
			session.ClearPrepareData(name)
		}()
	}
	wg.Wait()
}

// TestShardSessionSnapshots verifies the snapshot accessor: it covers the
// ShardSessions only, and the returned snapshots are copies — a later
// in-place update of the live proto (as AppendOrUpdate performs during query
// execution) must not show through.
func TestShardSessionSnapshots(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	shardSession := func(shard string, reservedID, transactionID int64) *vtgatepb.Session_ShardSession {
		return &vtgatepb.Session_ShardSession{
			Target:        &querypb.Target{Keyspace: "keyspace", Shard: shard},
			TabletAlias:   alias,
			ReservedId:    reservedID,
			TransactionId: transactionID,
		}
	}
	session := NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		PreSessions:    []*vtgatepb.Session_ShardSession{shardSession("pre", 1, 0)},
		ShardSessions:  []*vtgatepb.Session_ShardSession{shardSession("main", 2, 20)},
		PostSessions:   []*vtgatepb.Session_ShardSession{shardSession("post", 3, 0)},
	})

	// Only ShardSessions: temp tables live there alone, and the keepalive
	// sweeper registers exactly that list, so the two must not drift.
	snapshots := session.ShardSessionSnapshots()
	require.Len(t, snapshots, 1)
	assert.Equal(t, "main", snapshots[0].Target.Shard)
	assert.EqualValues(t, 2, snapshots[0].ReservedID)
	assert.EqualValues(t, 20, snapshots[0].TransactionID)
	assert.Equal(t, alias, snapshots[0].TabletAlias)

	session.ShardSessions[0].TransactionId = 999
	assert.EqualValues(t, 20, snapshots[0].TransactionID,
		"a snapshot must not observe later in-place updates of the live shard session")
}

// TestSettingsVersion checks that only a change to a MySQL variable bumps
// the settings version, and that a reserved connection at another version is
// behind until a catch-up on it is recorded.
func TestSettingsVersion(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	session := NewSafeSession(&vtgatepb.Session{
		InReservedConn: true,
		ShardSessions:  []*vtgatepb.Session_ShardSession{{Target: &querypb.Target{Keyspace: "ks", Shard: "-80"}, TabletAlias: alias, ReservedId: 5}},
	})
	session.SetSystemVariable("time_zone", "'+01:00'")
	assert.EqualValues(t, 1, session.SettingsVersion)
	session.SetSystemVariable("time_zone", "'+01:00'")
	assert.EqualValues(t, 1, session.SettingsVersion, "an unchanged value is not a change")
	session.SetSystemVariable("sql_mode", "''")
	assert.EqualValues(t, 2, session.SettingsVersion)
	// a Vitess-aware variable never reaches MySQL
	session.SetSystemVariable("transaction_mode", "'single'")
	assert.EqualValues(t, 2, session.SettingsVersion)

	sessionInfo, err := session.FindAndChangeSessionIfInSingleTxMode("ks", "-80", topodatapb.TabletType_UNKNOWN, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.True(t, sessionInfo.NeedsSettingsCatchUp)

	session.RecordSettingsVersion(alias, 5, session.SettingsVersion)
	sessionInfo, err = session.FindAndChangeSessionIfInSingleTxMode("ks", "-80", topodatapb.TabletType_UNKNOWN, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.False(t, sessionInfo.NeedsSettingsCatchUp)
}

// TestRecordSettingsVersion checks that the session's version is recorded only
// on the shard session or lock session that holds the reserved connection.
func TestRecordSettingsVersion(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	otherAlias := &topodatapb.TabletAlias{Cell: "cell", Uid: 2}
	ss := &vtgatepb.Session_ShardSession{Target: &querypb.Target{Keyspace: "ks", Shard: "-80"}, TabletAlias: alias, ReservedId: 5}
	session := NewSafeSession(&vtgatepb.Session{InReservedConn: true, SettingsVersion: 3, PostSessions: []*vtgatepb.Session_ShardSession{ss}})
	session.RecordSettingsVersion(alias, 6, session.SettingsVersion)
	session.RecordSettingsVersion(otherAlias, 5, session.SettingsVersion)
	assert.Zero(t, ss.SettingsVersion, "another connection")
	session.RecordSettingsVersion(alias, 5, session.SettingsVersion)
	assert.EqualValues(t, 3, ss.SettingsVersion)

	ls := &vtgatepb.Session_ShardSession{ReservedId: 6, TabletAlias: alias}
	session.SetLockSession(ls)
	assert.EqualValues(t, 3, ls.SettingsVersion, "a new lock session holds the session's settings")
	session.SetSystemVariable("time_zone", "'+01:00'")
	session.RecordSettingsVersion(alias, 6, session.SettingsVersion)
	assert.EqualValues(t, 4, ls.SettingsVersion)
	assert.EqualValues(t, 3, ss.SettingsVersion)

	session.SetCommitOrder(vtgatepb.CommitOrder_POST)
	require.NoError(t, session.ResetShard(alias))
	session.RecordSettingsVersion(alias, 5, session.SettingsVersion)
	assert.EqualValues(t, 3, ss.SettingsVersion, "a removed shard session")
}

// settingsSession returns a session with one reserved shard session on
// alias, reserved ID 5, at settings version 0.
func settingsSession(alias *topodatapb.TabletAlias) (*SafeSession, *vtgatepb.Session_ShardSession) {
	ss := &vtgatepb.Session_ShardSession{Target: &querypb.Target{Keyspace: "ks", Shard: "-80"}, TabletAlias: alias, ReservedId: 5}
	return NewSafeSession(&vtgatepb.Session{InReservedConn: true, ShardSessions: []*vtgatepb.Session_ShardSession{ss}}), ss
}

func catchUpSQL(cu SettingsCatchUp) []string {
	out := []string{cu.SQL}
	for _, s := range cu.Settings {
		out = append(out, s.SQL)
	}
	return out
}

// TestSettingsSince checks that a catch-up sends the names changed since
// the connection's settings version and the marked names, and resets a
// marked name the session doesn't store.
func TestSettingsSince(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})
	session.SetSystemVariable("time_zone", "'+01:00'")
	session.SetSystemVariable("sql_safe_updates", "1")
	session.SetSystemVariable("foreign_key_checks", "0")

	cu := session.SettingsSince(1, nil)
	assert.EqualValues(t, 3, cu.Version)
	assert.Equal(t, []string{
		"set foreign_key_checks = 0, sql_safe_updates = 1",
		"set foreign_key_checks = 0",
		"set sql_safe_updates = 1",
	}, catchUpSQL(cu))
	assert.Equal(t, cu.Settings, cu.Combined())

	cu = session.SettingsSince(3, marks(map[string]int64{"time_zone": 0}))
	assert.Equal(t, []string{"set time_zone = '+01:00'", "set time_zone = '+01:00'"}, catchUpSQL(cu))

	cu = session.SettingsSince(3, nil)
	assert.Empty(t, cu.Settings)
	assert.Empty(t, cu.SQL)

	// marked names the session doesn't store
	cu = session.SettingsSince(3, marks(map[string]int64{"default_week_format": 0, "unique_checks": 0}))
	// the global isn't a constant, so unique_checks is sent by itself
	assert.Equal(t, []string{
		"set default_week_format = default",
		"set default_week_format = default",
		"set unique_checks = @@global.unique_checks",
	}, catchUpSQL(cu))
	require.Len(t, cu.Combined(), 1)
	assert.Equal(t, "default_week_format", cu.Combined()[0].Name)
}

// TestSettingsSinceFlagsMark checks that a marked list of flags that isn't
// above the connection's settings version starts over with the default command, since MySQL merges
// an assigned list into the connection's.
func TestSettingsSinceFlagsMark(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})
	session.SetSystemVariable("optimizer_switch", "'index_merge=off'")
	session.SetSystemVariable("optimizer_trace", "_binary'enabled=on'")

	cu := session.SettingsSince(2, marks(map[string]int64{"optimizer_switch": 0, "optimizer_trace": 0}))
	assert.Equal(t, []string{
		"set optimizer_switch = 'default,index_merge=off', optimizer_trace = _binary'default,enabled=on'",
		"set optimizer_switch = 'default,index_merge=off'",
		"set optimizer_trace = _binary'default,enabled=on'",
	}, catchUpSQL(cu))

	// above the settings version, the stored list is sent as is unless it is
	// marked:
	// the list merges into whatever flag a lost set changed
	cu = session.SettingsSince(0, nil)
	assert.Equal(t, "set optimizer_switch = 'index_merge=off', optimizer_trace = _binary'enabled=on'", cu.SQL)
	cu = session.SettingsSince(0, marks(map[string]int64{"optimizer_switch": 0}))
	assert.Equal(t, "set optimizer_switch = 'default,index_merge=off', optimizer_trace = _binary'enabled=on'", cu.SQL)

	cu = session.SettingsSince(2, marks(map[string]int64{"optimizer_trace_features": 0}))
	assert.Equal(t, "set optimizer_trace_features = default", cu.SQL, "a name the session doesn't store")
}

// TestSetSystemVariableMergesFlagsWhenReserved checks that a list of flags
// merges into the stored one only in a reserved session. A session that
// isn't reserved carries the list only in a SET_VAR hint, which MySQL ignores
// whole when one flag is bad, so a SET replaces the list there.
func TestSetSystemVariableMergesFlagsWhenReserved(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})
	session.SetSystemVariable("optimizer_switch", "'bogus=on'")
	session.SetSystemVariable("optimizer_switch", "'index_merge=off'")
	assert.Equal(t, "'index_merge=off'", session.SystemVariables["optimizer_switch"])

	session.SetReservedConn(true)
	session.SetSystemVariable("optimizer_switch", "'mrr=off'")
	assert.Equal(t, "'index_merge=off,mrr=off'", session.SystemVariables["optimizer_switch"])
}

// TestReplacedFlagsMarkLockSession checks that a list of flags replaced in a
// session that isn't reserved marks the lock connection, since MySQL merges
// its catch-up into the connection's flags, and that a SET that changes
// nothing doesn't.
func TestReplacedFlagsMarkLockSession(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})
	session.SetSystemVariable("optimizer_switch", "_binary'mrr=off'")
	session.SetLockSession(&vtgatepb.Session_ShardSession{Target: &querypb.Target{Keyspace: "ks", Shard: "-80"}, ReservedId: 1})
	session.SetSystemVariable("optimizer_switch", "_binary'mrr=off'")
	assert.Empty(t, uncertainOf(session.LockSession), "an unchanged list")

	session.SetSystemVariable("optimizer_switch", "'index_merge=off'")
	assert.Equal(t, map[string]int64{"optimizer_switch": 0}, uncertainOf(session.LockSession))
	cu := session.SettingsSince(session.LockSession.SettingsVersion, session.LockSession.AppliedSettings)
	assert.Equal(t, "set optimizer_switch = 'default,index_merge=off'", cu.SQL)
}

// TestSetSystemVariableToSend checks that a value stored ahead of a set
// moves each current reserved connection to the new version, and that a
// failed send restores the previous value and version.
func TestSetSystemVariableToSend(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	session, ss := settingsSession(alias)
	behind := &vtgatepb.Session_ShardSession{Target: &querypb.Target{Keyspace: "ks", Shard: "80-"}, TabletAlias: alias, ReservedId: 6}
	notSent := &vtgatepb.Session_ShardSession{Target: &querypb.Target{Keyspace: "other", Shard: "0"}, TabletAlias: alias, ReservedId: 7}
	session.ShardSessions = append(session.ShardSessions, behind, notSent)
	session.SetSystemVariable("time_zone", "'+01:00'")
	session.RecordSettingsVersion(alias, 5, 1)
	session.RecordSettingsVersion(alias, 7, 1)
	targets := []*querypb.Target{ss.Target, behind.Target}

	restore := session.SetSystemVariableToSend("time_zone", "'+02:00'", targets)
	require.NotNil(t, restore)
	assert.EqualValues(t, 2, session.SettingsVersion)
	assert.EqualValues(t, 2, ss.SettingsVersion, "a current connection gets the value from the set")
	assert.Zero(t, behind.SettingsVersion, "a connection behind still catches up")
	assert.EqualValues(t, 1, notSent.SettingsVersion, "a connection the set doesn't reach")
	assert.Nil(t, session.SetSystemVariableToSend("time_zone", "'+02:00'", targets), "an unchanged value")

	restore()
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	assert.EqualValues(t, 1, session.SystemVariableVersions["time_zone"])
	assert.EqualValues(t, 2, session.SettingsVersion, "the counter never goes back")

	restore = session.SetSystemVariableToSend("sql_safe_updates", "1", targets)
	restore()
	assert.NotContains(t, session.SystemVariables, "sql_safe_updates")
	assert.NotContains(t, session.SystemVariableVersions, "sql_safe_updates")

	// the session carries versions and setting states through a round trip
	session.MarkUncertain(alias, 5, []string{"time_zone"}, 7)
	cu := session.SettingsSince(behind.SettingsVersion, behind.AppliedSettings)
	require.Equal(t, "time_zone", cu.Settings[0].Name)
	session.AcceptSetting(alias, 6, cu.Settings[0])
	data, err := session.MarshalVT()
	require.NoError(t, err)
	got := &vtgatepb.Session{}
	require.NoError(t, got.UnmarshalVT(data))
	assert.True(t, proto.Equal(session.Session, got))
	assert.Equal(t, map[string]int64{"time_zone": 7}, uncertainOf(got.ShardSessions[0]))
	assert.True(t, proto.Equal(&vtgatepb.SettingState{Version: 1, Value: "'+01:00'"}, got.ShardSessions[1].AppliedSettings["time_zone"]))
	assert.NotEmpty(t, got.SystemVariableVersions)
}

// TestRestoreMarksWhereTheValueReached checks that a failed SET's restore
// marks a connection that was behind only when its catch-up may have applied
// the SET's value: it caught the connection up, or MySQL accepted the value
// alone. A connection where MySQL refused the value, or that never got it,
// holds the restored value and isn't marked.
func TestRestoreMarksWhereTheValueReached(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	for name, tc := range map[string]struct {
		catchUp func(session *SafeSession, s Setting)
		want    map[string]int64
	}{
		"caught up": {func(session *SafeSession, s Setting) {
			session.AcceptSetting(alias, 6, s)
			session.RecordSettingsVersion(alias, 6, session.SettingsVersion)
		}, map[string]int64{"min_examined_row_limit": 0}},
		"accepted alone, then a refusal": {func(session *SafeSession, s Setting) {
			session.AcceptSetting(alias, 6, s)
		}, map[string]int64{"min_examined_row_limit": 0}},
		"refused alone, then a timeout": {func(session *SafeSession, s Setting) {
			session.Refused(alias, 6, 0, 0, s, sqlerror.ERWrongValueForVar)
			session.MarkUncertain(alias, 6, []string{"time_zone"}, 0)
		}, map[string]int64{"time_zone": 0}},
		"not sent": {func(*SafeSession, Setting) {}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			session, ss := settingsSession(alias)
			behind := &vtgatepb.Session_ShardSession{Target: &querypb.Target{Keyspace: "ks", Shard: "80-"}, TabletAlias: alias, ReservedId: 6}
			session.ShardSessions = append(session.ShardSessions, behind)
			session.SetSystemVariable("time_zone", "'+01:00'")
			session.RecordSettingsVersion(alias, 5, session.SettingsVersion)

			restore := session.SetSystemVariableToSend("min_examined_row_limit", "10", []*querypb.Target{ss.Target, behind.Target})
			require.NotNil(t, restore)
			cu := session.SettingsSince(behind.SettingsVersion, nil)
			require.Equal(t, "min_examined_row_limit", cu.Settings[0].Name)
			tc.catchUp(session, cu.Settings[0])
			restore()
			assert.Equal(t, tc.want, uncertainOf(behind))
		})
	}
}

// TestUncertainMarks checks that marks force a catch-up and stay with the
// connection until a catch-up sends them or the connection is gone.
func TestUncertainMarks(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	session, ss := settingsSession(alias)
	session.SetSystemVariable("time_zone", "'+01:00'")
	session.RecordSettingsVersion(alias, 5, 1)

	session.MarkUncertain(alias, 5, []string{"time_zone", "sql_mode"}, 3)
	session.MarkUncertain(alias, 5, []string{"time_zone"}, 4)
	session.MarkUncertain(alias, 6, []string{"profiling"}, 4)
	assert.Equal(t, map[string]int64{"time_zone": 3, "sql_mode": 3}, uncertainOf(ss), "a mark keeps its transaction")

	info, err := session.FindAndChangeSessionIfInSingleTxMode("ks", "-80", topodatapb.TabletType_UNKNOWN, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.True(t, info.NeedsSettingsCatchUp, "a current settings version with a mark")
	assert.Equal(t, ss.AppliedSettings, info.AppliedSettings)

	session.RecordSettingsVersion(alias, 5, 1)
	assert.Empty(t, uncertainOf(ss))
	info, err = session.FindAndChangeSessionIfInSingleTxMode("ks", "-80", topodatapb.TabletType_UNKNOWN, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.False(t, info.NeedsSettingsCatchUp)

	// a commit that renews the reserved ID in place and ResetTx keep them
	session.MarkUncertain(alias, 5, []string{"time_zone"}, 3)
	ss.TransactionId = 0
	session.ResetTx()
	require.Len(t, session.ShardSessions, 1)
	assert.Equal(t, map[string]int64{"time_zone": 3}, uncertainOf(session.ShardSessions[0]))

	// a slot with no reservation never catches up
	ss.ReservedId = 0
	info, err = session.FindAndChangeSessionIfInSingleTxMode("ks", "-80", topodatapb.TabletType_UNKNOWN, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.False(t, info.NeedsSettingsCatchUp)

	// a new reserved ID is a connection that received every setting
	require.NoError(t, session.AppendOrUpdate(ss.Target, &fakeInfo{reservedID: 8, alias: alias}, ss, vtgatepb.TransactionMode_MULTI))
	assert.Empty(t, uncertainOf(ss))

	session.MarkUncertain(alias, 8, []string{"time_zone"}, 0)
	require.NoError(t, session.ResetShard(alias))
	assert.Empty(t, session.ShardSessions)

	ls := &vtgatepb.Session_ShardSession{ReservedId: 6, TabletAlias: alias}
	session.SetLockSession(ls)
	session.MarkUncertain(alias, 6, []string{"time_zone"}, 0)
	assert.True(t, session.LockSessionInfo().NeedsSettingsCatchUp)
	session.ResetLock()
	assert.Nil(t, session.LockSessionInfo().ShardSession)
}

// TestRefusedKeepsMarks checks that a 1766 in the transaction doesn't clear
// a mark that a set of a kept value left, or a mark the restore left before
// the transaction began, so the connection's catch-up keeps sending the
// session's value.
func TestRefusedKeepsMarks(t *testing.T) {
	setting := Setting{Name: "explicit_defaults_for_timestamp"}
	t.Run("a kept value", func(t *testing.T) {
		alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
		session, ss := settingsSession(alias)
		ss.TransactionId = 7
		require.NotNil(t, session.SetSystemVariableToSend(setting.Name, "1", []*querypb.Target{ss.Target}))
		require.Equal(t, session.SettingsVersion, ss.SettingsVersion, "the set moved the connection to the new version")

		session.MarkSystemVariableKept(ss.Target, setting.Name)
		assert.False(t, session.Refused(alias, 5, 7, ss.SettingsVersion, setting, sqlerror.ERVariableNotSettableInTransaction))
		assert.Equal(t, map[string]int64{setting.Name: 0}, uncertainOf(ss))
	})
	t.Run("a kept value over a mark in the transaction", func(t *testing.T) {
		alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
		session, ss := settingsSession(alias)
		ss.TransactionId = 7
		session.MarkUncertain(alias, 5, []string{setting.Name}, 7)

		session.MarkSystemVariableKept(ss.Target, setting.Name)
		assert.Equal(t, map[string]int64{setting.Name: 0}, uncertainOf(ss))
		assert.False(t, session.Refused(alias, 5, 7, ss.SettingsVersion, setting, sqlerror.ERVariableNotSettableInTransaction))
		assert.Equal(t, map[string]int64{setting.Name: 0}, uncertainOf(ss))
	})
	t.Run("a timeout in the transaction after the restore's mark", func(t *testing.T) {
		alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
		session, ss := settingsSession(alias)
		session.MarkUncertain(alias, 5, []string{setting.Name}, 0)
		ss.TransactionId = 7

		session.MarkUncertain(alias, 5, []string{setting.Name}, 7)
		assert.False(t, session.Refused(alias, 5, 7, ss.SettingsVersion, setting, sqlerror.ERVariableNotSettableInTransaction))
		assert.Equal(t, map[string]int64{setting.Name: 0}, uncertainOf(ss))
	})
	t.Run("a mark in the transaction at the connection's version", func(t *testing.T) {
		alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
		session, ss := settingsSession(alias)
		ss.TransactionId = 7
		require.NotNil(t, session.SetSystemVariableToSend(setting.Name, "1", []*querypb.Target{ss.Target}))
		require.Equal(t, session.SystemVariableVersions[setting.Name], ss.SettingsVersion)

		session.MarkUncertain(alias, 5, []string{setting.Name}, 7)
		assert.True(t, session.Refused(alias, 5, 7, ss.SettingsVersion, setting, sqlerror.ERVariableNotSettableInTransaction))
		assert.Empty(t, uncertainOf(ss))
	})
	// MySQL refuses the variable with these codes for every value, so the set
	// that marked the connection was refused too: 1227 to a user without the
	// privilege, and 1193, 1229 and 1238 on a server that has no session
	// variable of the name or can't set it.
	restricted := Setting{Name: "min_examined_row_limit"}
	for _, code := range []sqlerror.ErrorCode{sqlerror.ERSpecifiedAccessDenied, sqlerror.ERUnknownSystemVariable, sqlerror.ERGlobalVariable, sqlerror.ERIncorrectGlobalLocalVar} {
		t.Run(fmt.Sprintf("a reset refused with %d", code), func(t *testing.T) {
			alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
			session, ss := settingsSession(alias)
			session.MarkUncertain(alias, 5, []string{restricted.Name}, 0)

			assert.True(t, session.Refused(alias, 5, 0, ss.SettingsVersion, restricted, code))
			assert.Empty(t, uncertainOf(ss))
		})
	}
	t.Run("a reset refused for its value", func(t *testing.T) {
		alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
		session, ss := settingsSession(alias)
		session.MarkUncertain(alias, 5, []string{restricted.Name}, 0)

		assert.False(t, session.Refused(alias, 5, 0, ss.SettingsVersion, restricted, sqlerror.ERWrongValueForVar))
		assert.Equal(t, map[string]int64{restricted.Name: 0}, uncertainOf(ss))
	})
	t.Run("a stored value refused for a privilege", func(t *testing.T) {
		alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
		session, ss := settingsSession(alias)
		session.SetSystemVariable(restricted.Name, "10")
		ss.SettingsVersion = session.SettingsVersion
		session.MarkSystemVariableKept(ss.Target, restricted.Name)

		assert.False(t, session.Refused(alias, 5, 0, ss.SettingsVersion, restricted, sqlerror.ERSpecifiedAccessDenied))
		assert.Equal(t, map[string]int64{restricted.Name: 0}, uncertainOf(ss))
	})
}

// TestSettingsSinceNonConstantReset checks that a reset value that isn't a
// constant is sent by itself and the other names together: the tablet
// refuses a non-constant sql_mode in a set with other assignments.
func TestSettingsSinceNonConstantReset(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})
	session.SetSystemVariable("time_zone", "'+01:00'")

	session.SetSystemVariable("sql_safe_updates", "1")

	cu := session.SettingsSince(0, marks(map[string]int64{"sql_mode": 0}))
	assert.Equal(t, []string{
		"set sql_safe_updates = 1, time_zone = '+01:00'",
		"set sql_mode = " + sqlmode.NeutralizedGlobalExpr,
		"set sql_safe_updates = 1",
		"set time_zone = '+01:00'",
	}, catchUpSQL(cu))
	assert.True(t, cu.Settings[0].SendAlone)

	cu = session.SettingsSince(2, marks(map[string]int64{"sql_mode": 0}))
	assert.Empty(t, cu.SQL, "nothing is combined")
	require.Len(t, cu.Settings, 1)

	cu = session.SettingsSince(0, marks(map[string]int64{"profiling": 0}))
	assert.Equal(t, "set profiling = default, sql_safe_updates = 1, time_zone = '+01:00'", cu.SQL, "default is a constant")
}

// TestAppendOrUpdateKeepsVersionOnSameConnection: a transaction that begins
// on a reserved connection after a refused catch-up leaves the connection
// behind, so its next query catches up again. A new reservation applied
// every setting as pre-queries, so it is current.
func TestAppendOrUpdateKeepsVersionOnSameConnection(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	session, ss := settingsSession(alias)
	session.SetSystemVariable("time_zone", "'+01:00'")
	require.NotZero(t, session.SettingsVersion)

	require.NoError(t, session.AppendOrUpdate(ss.Target, &fakeInfo{transactionID: 5, reservedID: 5, alias: alias}, ss, vtgatepb.TransactionMode_MULTI))
	assert.Zero(t, ss.SettingsVersion, "the same connection stays behind")

	require.NoError(t, session.AppendOrUpdate(ss.Target, &fakeInfo{reservedID: 8, alias: alias}, ss, vtgatepb.TransactionMode_MULTI))
	assert.Equal(t, session.SettingsVersion, ss.SettingsVersion, "a new reservation is current")
}

// marks returns setting states that mark each name UNCERTAIN under its
// transaction ID.
func marks(m map[string]int64) map[string]*vtgatepb.SettingState {
	states := map[string]*vtgatepb.SettingState{}
	for name, txID := range m {
		states[name] = &vtgatepb.SettingState{Application: vtgatepb.SettingState_UNCERTAIN, TransactionId: txID}
	}
	return states
}

// uncertainOf returns the transaction ID of each name ss marks UNCERTAIN.
func uncertainOf(ss *vtgatepb.Session_ShardSession) map[string]int64 {
	var m map[string]int64
	for name, state := range ss.AppliedSettings {
		if state.Application == vtgatepb.SettingState_UNCERTAIN {
			if m == nil {
				m = map[string]int64{}
			}
			m[name] = state.TransactionId
		}
	}
	return m
}
