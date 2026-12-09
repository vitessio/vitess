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
	sentSettings  bool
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

func (s *fakeInfo) SentSettings() bool {
	return s.sentSettings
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
// marked name a rollback
// deleted.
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

	cu = session.SettingsSince(3, map[string]int64{"time_zone": 0})
	assert.Equal(t, []string{"set time_zone = '+01:00'", "set time_zone = '+01:00'"}, catchUpSQL(cu))

	cu = session.SettingsSince(3, nil)
	assert.Empty(t, cu.Settings)
	assert.Empty(t, cu.SQL)

	// a rollback deletes a name with no previous value
	session.rejected = map[string]uint64{"time_zone": 1, "foreign_key_checks": 3}
	session.hasRejected.Store(true)
	session.ResolvePendingSettings()
	cu = session.SettingsSince(3, map[string]int64{"time_zone": 0, "foreign_key_checks": 0})
	// the global isn't a constant, so foreign_key_checks is sent by itself
	assert.Equal(t, []string{
		"set time_zone = default",
		"set foreign_key_checks = @@global.foreign_key_checks",
		"set time_zone = default",
	}, catchUpSQL(cu))
	require.Len(t, cu.Combined(), 1)
	assert.Equal(t, "time_zone", cu.Combined()[0].Name)
}

// TestSettingsSinceFlagsMark checks that a marked list of flags that isn't
// above the connection's settings version starts over with the default command, since MySQL merges
// an assigned list into the connection's.
func TestSettingsSinceFlagsMark(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})
	session.SetSystemVariable("optimizer_switch", "'index_merge=off'")
	session.SetSystemVariable("optimizer_trace", "_binary'enabled=on'")

	cu := session.SettingsSince(2, map[string]int64{"optimizer_switch": 0, "optimizer_trace": 0})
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
	cu = session.SettingsSince(0, map[string]int64{"optimizer_switch": 0})
	assert.Equal(t, "set optimizer_switch = 'default,index_merge=off', optimizer_trace = _binary'enabled=on'", cu.SQL)

	session.rejected = map[string]uint64{"optimizer_switch": 1}
	session.hasRejected.Store(true)
	session.ResolvePendingSettings()
	cu = session.SettingsSince(2, map[string]int64{"optimizer_switch": 0})
	assert.Equal(t, "set optimizer_switch = default", cu.SQL)
}

// TestPendingSystemVariable checks that a stored value is pending with the
// value it replaced until a connection the session keeps applies it, and
// that a refusal
// rolls it back at the end of the statement unless a connection accepted it.
func TestPendingSystemVariable(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	session, ss := settingsSession(alias)

	session.SetSystemVariable("time_zone", "'+01:00'")
	assert.True(t, session.IsPendingSystemVariable("time_zone"))
	assert.Nil(t, session.PendingSystemVariables["time_zone"].Previous, "no previous value")
	session.RecordSettingsVersion(alias, 5, 1)
	assert.False(t, session.IsPendingSystemVariable("time_zone"))

	// a value the session never applied is replaced, keeping the committed one
	session.SetSystemVariable("time_zone", "'+02:00'")
	session.SetSystemVariable("time_zone", "'+03:00'")
	pending := session.PendingSystemVariables["time_zone"]
	assert.Equal(t, "'+01:00'", pending.GetPrevious())
	assert.EqualValues(t, 1, pending.PreviousVersion)
	assert.EqualValues(t, 3, session.SystemVariableVersions["time_zone"])

	// a SET back to the previous value is a change at a fresh version
	session.SetSystemVariable("time_zone", "'+01:00'")
	assert.EqualValues(t, 4, session.SystemVariableVersions["time_zone"])
	assert.True(t, session.IsPendingSystemVariable("time_zone"))
	session.SetSystemVariable("time_zone", "'+03:00'")

	// a refusal rolls back at the end of the statement, to the old version
	assert.False(t, session.Refused(alias, 5, 0, 1, Setting{Name: "time_zone"}, sqlerror.ERUnknownTimeZone))
	assert.Equal(t, "'+03:00'", session.SystemVariables["time_zone"], "resolved at the end of the statement")
	session.ResolvePendingSettings()
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"])
	assert.EqualValues(t, 1, session.SystemVariableVersions["time_zone"])
	assert.False(t, session.IsPendingSystemVariable("time_zone"))
	assert.EqualValues(t, 5, session.SettingsVersion, "the counter never goes back")

	// an acceptance anywhere in the statement wins over a refusal
	session.SetSystemVariable("time_zone", "'+04:00'")
	assert.False(t, session.Refused(alias, 5, 0, 1, Setting{Name: "time_zone"}, sqlerror.ERUnknownTimeZone))
	session.AcceptSetting(alias, 5, Setting{Name: "time_zone", Version: 6})
	session.ResolvePendingSettings()
	assert.Equal(t, "'+04:00'", session.SystemVariables["time_zone"])
	assert.False(t, session.IsPendingSystemVariable("time_zone"))

	// a rollback with no previous value deletes the name
	session.SetSystemVariable("sql_safe_updates", "1")
	session.Refused(alias, 5, 0, ss.SettingsVersion, Setting{Name: "sql_safe_updates"}, sqlerror.ERWrongValueForVar)
	session.ResolvePendingSettings()
	assert.NotContains(t, session.SystemVariables, "sql_safe_updates")
	assert.NotContains(t, session.SystemVariableVersions, "sql_safe_updates")

	// a settings version set by a call that applied the settings commits, one
	// set by a call that didn't doesn't
	session.SetSystemVariable("sql_safe_updates", "1")
	require.NoError(t, session.AppendOrUpdate(ss.Target, &fakeInfo{transactionID: 9, alias: alias}, &vtgatepb.Session_ShardSession{Target: ss.Target}, vtgatepb.TransactionMode_MULTI))
	assert.True(t, session.IsPendingSystemVariable("sql_safe_updates"), "a plain begin sends no settings")
	require.NoError(t, session.AppendOrUpdate(ss.Target, &fakeInfo{transactionID: 9, sentSettings: true, alias: alias}, &vtgatepb.Session_ShardSession{Target: ss.Target}, vtgatepb.TransactionMode_MULTI))
	assert.False(t, session.IsPendingSystemVariable("sql_safe_updates"), "a reserveBegin sent them")

	// a value an older vtgate overwrote leaves a dead pending entry
	session.SetSystemVariable("default_week_format", "1")
	session.SystemVariables["default_week_format"] = "2"
	assert.False(t, session.IsPendingSystemVariable("default_week_format"))
	session.Refused(alias, 5, 0, 0, Setting{Name: "default_week_format"}, sqlerror.ERWrongValueForVar)
	session.ResolvePendingSettings()
	assert.Equal(t, "2", session.SystemVariables["default_week_format"])

	// the session carries versions, pending values and marks through a round trip
	session.MarkUncertain(alias, 5, []string{"time_zone"}, 7)
	data, err := session.MarshalVT()
	require.NoError(t, err)
	got := &vtgatepb.Session{}
	require.NoError(t, got.UnmarshalVT(data))
	assert.True(t, proto.Equal(session.Session, got))
	assert.Equal(t, map[string]int64{"time_zone": 7}, got.ShardSessions[0].UncertainSettings)
	assert.NotEmpty(t, got.PendingSystemVariables)
	assert.NotEmpty(t, got.SystemVariableVersions)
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
	assert.Equal(t, map[string]int64{"time_zone": 4, "sql_mode": 3}, ss.UncertainSettings)

	info, err := session.FindAndChangeSessionIfInSingleTxMode("ks", "-80", topodatapb.TabletType_UNKNOWN, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.True(t, info.NeedsSettingsCatchUp, "a current settings version with a mark")
	assert.Equal(t, ss.UncertainSettings, info.UncertainSettings)

	session.RecordSettingsVersion(alias, 5, 1)
	assert.Empty(t, ss.UncertainSettings)
	info, err = session.FindAndChangeSessionIfInSingleTxMode("ks", "-80", topodatapb.TabletType_UNKNOWN, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.False(t, info.NeedsSettingsCatchUp)

	// a commit that renews the reserved ID in place and ResetTx keep them
	session.MarkUncertain(alias, 5, []string{"time_zone"}, 3)
	ss.TransactionId = 0
	session.ResetTx()
	require.Len(t, session.ShardSessions, 1)
	assert.Equal(t, map[string]int64{"time_zone": 3}, session.ShardSessions[0].UncertainSettings)

	// a slot with no reservation never catches up
	ss.ReservedId = 0
	info, err = session.FindAndChangeSessionIfInSingleTxMode("ks", "-80", topodatapb.TabletType_UNKNOWN, vtgatepb.TransactionMode_MULTI)
	require.NoError(t, err)
	assert.False(t, info.NeedsSettingsCatchUp)

	// a new reserved ID is a connection that received every setting
	require.NoError(t, session.AppendOrUpdate(ss.Target, &fakeInfo{reservedID: 8, sentSettings: true, alias: alias}, ss, vtgatepb.TransactionMode_MULTI))
	assert.Empty(t, ss.UncertainSettings)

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

// TestSettingsSinceNonConstantReset checks that a reset value that isn't a
// constant is sent by itself and the other names together: the tablet
// refuses a non-constant sql_mode in a set with other assignments.
func TestSettingsSinceNonConstantReset(t *testing.T) {
	session := NewSafeSession(&vtgatepb.Session{})
	session.SetSystemVariable("time_zone", "'+01:00'")

	session.SetSystemVariable("sql_safe_updates", "1")

	cu := session.SettingsSince(0, map[string]int64{"sql_mode": 0})
	assert.Equal(t, []string{
		"set sql_safe_updates = 1, time_zone = '+01:00'",
		"set sql_mode = " + sqlmode.NeutralizedGlobalExpr,
		"set sql_safe_updates = 1",
		"set time_zone = '+01:00'",
	}, catchUpSQL(cu))
	assert.True(t, cu.Settings[0].SendAlone)

	cu = session.SettingsSince(2, map[string]int64{"sql_mode": 0})
	assert.Empty(t, cu.SQL, "nothing is combined")
	require.Len(t, cu.Settings, 1)

	cu = session.SettingsSince(0, map[string]int64{"profiling": 0})
	assert.Equal(t, "set profiling = default, sql_safe_updates = 1, time_zone = '+01:00'", cu.SQL, "default is a constant")
}

// TestNestedStatementDoesNotResolve checks that only the outermost
// statement on a session rolls back refused values: a nested one may run
// beside a sibling that is applying the value.
func TestNestedStatementDoesNotResolve(t *testing.T) {
	alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
	session, _ := settingsSession(alias)
	session.SetSystemVariable("time_zone", "'+01:00'")

	session.BeginStatement()
	session.BeginStatement()
	session.Refused(alias, 5, 0, 0, Setting{Name: "time_zone"}, sqlerror.ERUnknownTimeZone)
	session.EndStatement()
	assert.Equal(t, "'+01:00'", session.SystemVariables["time_zone"], "a nested statement")
	session.EndStatement()
	assert.NotContains(t, session.SystemVariables, "time_zone")
}
