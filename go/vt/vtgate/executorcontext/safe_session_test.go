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

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/vterrors"
)

type fakeInfo struct {
	transactionID int64
	alias         *topodatapb.TabletAlias
}

func (s *fakeInfo) TransactionID() int64 {
	return s.transactionID
}

func (s *fakeInfo) ReservedID() int64 {
	return 0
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
	ss, err := session.FindAndChangeSessionIfInSingleTxMode(
		"keyspace",
		"1",
		topodatapb.TabletType_UNKNOWN,
		vtgatepb.TransactionMode_SINGLE)
	require.NoError(t, err)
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

func makeResolvedShards(ks string, n int, tabletType topodatapb.TabletType) []*srvtopo.ResolvedShard {
	rss := make([]*srvtopo.ResolvedShard, n)
	for i := range n {
		rss[i] = &srvtopo.ResolvedShard{
			Target: &querypb.Target{
				Keyspace:   ks,
				Shard:      fmt.Sprintf("shard-%04d", i),
				TabletType: tabletType,
			},
		}
	}
	return rss
}

// TestFindAndChangeSessionsIfInSingleTxMode verifies batched shard-session lookups,
// commit orders, duplicate first-match behavior, and SINGLE-mode ReadOnly promotion.
func TestFindAndChangeSessionsIfInSingleTxMode(t *testing.T) {
	t.Run("empty rss", func(t *testing.T) {
		session := NewSafeSession(&vtgatepb.Session{InTransaction: true})
		found, errs := session.FindAndChangeSessionsIfInSingleTxMode(nil, vtgatepb.TransactionMode_MULTI)
		assert.Empty(t, found)
		assert.Nil(t, errs)
	})

	t.Run("cold session", func(t *testing.T) {
		session := NewSafeSession(&vtgatepb.Session{InTransaction: true})
		rss := makeResolvedShards("ks", 40, topodatapb.TabletType_PRIMARY)

		found, errs := session.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_MULTI)
		assert.Nil(t, found)
		assert.Nil(t, errs)
	})

	t.Run("unmatched targets", func(t *testing.T) {
		session := NewSafeSession(&vtgatepb.Session{
			InTransaction:   true,
			TransactionMode: vtgatepb.TransactionMode_MULTI,
		})
		existing := makeResolvedShards("other_ks", 4, topodatapb.TabletType_PRIMARY)
		for i, rs := range existing {
			err := session.AppendOrUpdate(rs.Target, info(i+1, i+1), nil, vtgatepb.TransactionMode_MULTI)
			require.NoError(t, err)
		}

		rss := makeResolvedShards("ks", 4, topodatapb.TabletType_PRIMARY)
		found, errs := session.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_MULTI)
		assert.Nil(t, found)
		assert.Nil(t, errs)
	})

	for _, count := range []int{4, 64} {
		t.Run(fmt.Sprintf("lookup_and_commit_orders/N=%d", count), func(t *testing.T) {
			for _, tc := range []struct {
				name  string
				order vtgatepb.CommitOrder
			}{
				{name: "normal", order: vtgatepb.CommitOrder_NORMAL},
				{name: "pre", order: vtgatepb.CommitOrder_PRE},
				{name: "post", order: vtgatepb.CommitOrder_POST},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rss := makeResolvedShards("ks", count, topodatapb.TabletType_PRIMARY)
					session := NewSafeSession(&vtgatepb.Session{
						InTransaction:   true,
						TransactionMode: vtgatepb.TransactionMode_MULTI,
					})
					session.SetCommitOrder(tc.order)

					for i := range count {
						if i%2 == 0 {
							err := session.AppendOrUpdate(rss[i].Target, info(i+1, i+1), nil, vtgatepb.TransactionMode_MULTI)
							require.NoError(t, err)
						}
					}

					queryRss := append([]*srvtopo.ResolvedShard{}, rss...)
					queryRss = append(queryRss,
						&srvtopo.ResolvedShard{Target: &querypb.Target{Keyspace: "other_ks", Shard: "shard-0000", TabletType: topodatapb.TabletType_PRIMARY}},
						&srvtopo.ResolvedShard{Target: &querypb.Target{Keyspace: "ks", Shard: "shard-0000", TabletType: topodatapb.TabletType_REPLICA}},
					)

					found, errs := session.FindAndChangeSessionsIfInSingleTxMode(queryRss, vtgatepb.TransactionMode_MULTI)
					require.Len(t, found, len(queryRss))
					assert.Nil(t, errs)

					for i := range count {
						if i%2 == 0 {
							require.NotNil(t, found[i])
							assert.EqualValues(t, i+1, found[i].TransactionId)
						} else {
							assert.Nil(t, found[i])
						}
					}
					assert.Nil(t, found[count])
					assert.Nil(t, found[count+1])
				})
			}
		})

		t.Run(fmt.Sprintf("duplicate_first_match/N=%d", count), func(t *testing.T) {
			rss := makeResolvedShards("ks", count, topodatapb.TabletType_PRIMARY)
			sessions := make([]*vtgatepb.Session_ShardSession, 0, count+1)
			for i := range count {
				sessions = append(sessions, &vtgatepb.Session_ShardSession{
					Target:        rss[i].Target,
					TransactionId: int64(100 + i),
				})
			}
			sessions = append(sessions, &vtgatepb.Session_ShardSession{
				Target:        rss[0].Target,
				TransactionId: 999999,
			})

			session := NewSafeSession(&vtgatepb.Session{
				InTransaction: true,
				ShardSessions: sessions,
			})

			found, errs := session.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_MULTI)
			require.Len(t, found, count)
			assert.Nil(t, errs)
			require.NotNil(t, found[0])
			assert.EqualValues(t, 100, found[0].TransactionId)
		})

		t.Run(fmt.Sprintf("single_mode_readonly_promotion/N=%d", count), func(t *testing.T) {
			rss := makeResolvedShards("ks", count, topodatapb.TabletType_PRIMARY)
			session := NewSafeSession(&vtgatepb.Session{
				InTransaction:   true,
				TransactionMode: vtgatepb.TransactionMode_SINGLE,
			})
			session.SetExecReadQuery(true)
			for i := range count {
				err := session.AppendOrUpdate(rss[i].Target, info(i+1, i+1), nil, vtgatepb.TransactionMode_SINGLE)
				require.NoError(t, err)
			}

			found, errs := session.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_SINGLE)
			require.Len(t, found, count)
			assert.Nil(t, errs)
			for i := range count {
				require.NotNil(t, found[i])
				assert.True(t, found[i].ReadOnly)
			}

			session.SetExecReadQuery(false)
			queryRss := append([]*srvtopo.ResolvedShard{}, rss...)
			queryRss = append(queryRss, &srvtopo.ResolvedShard{
				Target: &querypb.Target{Keyspace: "ks", Shard: "missing", TabletType: topodatapb.TabletType_PRIMARY},
			})

			found, errs = session.FindAndChangeSessionsIfInSingleTxMode(queryRss, vtgatepb.TransactionMode_SINGLE)
			require.Len(t, found, len(queryRss))
			require.Len(t, errs, len(queryRss))

			require.NotNil(t, found[0])
			require.NoError(t, errs[0])
			assert.False(t, found[0].ReadOnly)
			assert.True(t, session.MustRollback())

			for i := 1; i < count; i++ {
				assert.Nil(t, found[i])
				require.ErrorContains(t, errs[i], "multi-db transaction attempted")
				assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(errs[i]))
			}

			assert.Nil(t, found[count])
			require.NoError(t, errs[count])
		})

		t.Run(fmt.Sprintf("single_mode_existing_rw_session/N=%d", count), func(t *testing.T) {
			rss := makeResolvedShards("ks", count, topodatapb.TabletType_PRIMARY)
			session := NewSafeSession(&vtgatepb.Session{
				InTransaction:   true,
				TransactionMode: vtgatepb.TransactionMode_SINGLE,
			})
			session.SetExecReadQuery(true)
			for i := range count {
				if i == 1 {
					continue
				}
				err := session.AppendOrUpdate(rss[i].Target, info(i+1, i+1), nil, vtgatepb.TransactionMode_SINGLE)
				require.NoError(t, err)
			}
			session.SetExecReadQuery(false)
			err := session.AppendOrUpdate(rss[1].Target, info(2, 2), nil, vtgatepb.TransactionMode_SINGLE)
			require.NoError(t, err)

			found, errs := session.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_SINGLE)
			require.Len(t, found, count)
			require.Len(t, errs, count)

			for i := range count {
				if i == 1 {
					require.NotNil(t, found[i])
					require.NoError(t, errs[i])
					assert.False(t, found[i].ReadOnly)
				} else {
					assert.Nil(t, found[i])
					require.Error(t, errs[i])
					assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(errs[i]))
				}
			}
		})

		t.Run(fmt.Sprintf("multi_mode_clears_readonly/N=%d", count), func(t *testing.T) {
			rss := makeResolvedShards("ks", count, topodatapb.TabletType_PRIMARY)
			session := NewSafeSession(&vtgatepb.Session{
				InTransaction:   true,
				TransactionMode: vtgatepb.TransactionMode_MULTI,
			})
			session.SetExecReadQuery(true)
			for i := range count {
				err := session.AppendOrUpdate(rss[i].Target, info(i+1, i+1), nil, vtgatepb.TransactionMode_MULTI)
				require.NoError(t, err)
			}
			session.SetExecReadQuery(false)

			found, errs := session.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_MULTI)
			require.Len(t, found, count)
			assert.Nil(t, errs)
			for i := range count {
				require.NotNil(t, found[i])
				assert.False(t, found[i].ReadOnly)
			}
		})

		t.Run(fmt.Sprintf("single_mode_pre_post_clears_readonly/N=%d", count), func(t *testing.T) {
			for _, tc := range []struct {
				name  string
				order vtgatepb.CommitOrder
			}{
				{name: "pre", order: vtgatepb.CommitOrder_PRE},
				{name: "post", order: vtgatepb.CommitOrder_POST},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rss := makeResolvedShards("ks", count, topodatapb.TabletType_PRIMARY)
					session := NewSafeSession(&vtgatepb.Session{
						InTransaction:   true,
						TransactionMode: vtgatepb.TransactionMode_SINGLE,
					})
					require.NoError(t, session.AppendOrUpdate(rss[0].Target, info(1, 1), nil, vtgatepb.TransactionMode_SINGLE))

					session.SetCommitOrder(tc.order)
					session.SetExecReadQuery(true)
					for i := range count {
						require.NoError(t, session.AppendOrUpdate(rss[i].Target, info(i+10, i+10), nil, vtgatepb.TransactionMode_SINGLE))
					}
					session.SetExecReadQuery(false)

					found, errs := session.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_SINGLE)
					require.Len(t, found, count)
					assert.Nil(t, errs)
					assert.False(t, session.MustRollback())
					for i := range count {
						require.NotNil(t, found[i])
						assert.False(t, found[i].ReadOnly)
					}
				})
			}
		})
	}
}

// TestFindAndChangeSessionsIfInSingleTxModeSmallLookupAvoidsMapAlloc verifies that
// small target or session counts stay on the linear scan without allocating an index map.
func TestFindAndChangeSessionsIfInSingleTxModeSmallLookupAvoidsMapAlloc(t *testing.T) {
	for _, tc := range []struct {
		name        string
		numSessions int
		numTargets  int
	}{
		{name: "small targets large sessions", numSessions: 64, numTargets: 4},
		{name: "large targets small sessions", numSessions: 4, numTargets: 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rss := makeResolvedShards("ks", max(tc.numSessions, tc.numTargets), topodatapb.TabletType_PRIMARY)
			session := NewSafeSession(&vtgatepb.Session{
				InTransaction:   true,
				TransactionMode: vtgatepb.TransactionMode_MULTI,
			})
			for i := range tc.numSessions {
				err := session.AppendOrUpdate(rss[i].Target, info(i+1, i+1), nil, vtgatepb.TransactionMode_MULTI)
				require.NoError(t, err)
			}

			queryRss := rss[:tc.numTargets]
			allocs := testing.AllocsPerRun(100, func() {
				found, errs := session.FindAndChangeSessionsIfInSingleTxMode(queryRss, vtgatepb.TransactionMode_MULTI)
				if len(found) != len(queryRss) || errs != nil {
					t.Fatalf("unexpected result: len=%d errs=%v", len(found), errs)
				}
			})
			assert.LessOrEqual(t, allocs, 1.0)
		})
	}
}

// TestFindAndChangeSessionsIfInSingleTxModeSparseLookup verifies that sparse
// multi-shard lookups against a larger session list preserve first-match,
// duplicate-target, and SINGLE-mode promotion semantics while sizing the map
// to the target count rather than all sessions.
func TestFindAndChangeSessionsIfInSingleTxModeSparseLookup(t *testing.T) {
	t.Run("first match, duplicate targets, and unmatched target", func(t *testing.T) {
		allRss := makeResolvedShards("ks", 128, topodatapb.TabletType_PRIMARY)
		sessions := make([]*vtgatepb.Session_ShardSession, 0, len(allRss)+1)
		for i, rs := range allRss {
			sessions = append(sessions, &vtgatepb.Session_ShardSession{
				Target:        rs.Target,
				TransactionId: int64(100 + i),
			})
		}
		sessions = append(sessions, &vtgatepb.Session_ShardSession{
			Target:        allRss[0].Target,
			TransactionId: 999999,
		})

		session := NewSafeSession(&vtgatepb.Session{
			InTransaction: true,
			ShardSessions: sessions,
		})

		queryRss := make([]*srvtopo.ResolvedShard, 0, 36)
		for i := range 34 {
			queryRss = append(queryRss, allRss[i*3])
		}
		queryRss = append(queryRss, allRss[0])
		queryRss = append(queryRss, &srvtopo.ResolvedShard{
			Target: &querypb.Target{Keyspace: "ks", Shard: "missing", TabletType: topodatapb.TabletType_PRIMARY},
		})

		found, errs := session.FindAndChangeSessionsIfInSingleTxMode(queryRss, vtgatepb.TransactionMode_MULTI)
		require.Len(t, found, len(queryRss))
		assert.Nil(t, errs)

		for i := range 34 {
			require.NotNil(t, found[i])
			assert.EqualValues(t, 100+i*3, found[i].TransactionId)
		}
		require.NotNil(t, found[34])
		assert.EqualValues(t, 100, found[34].TransactionId)
		assert.Nil(t, found[35])
	})

	t.Run("single mode readonly promotion across sparse targets", func(t *testing.T) {
		allRss := makeResolvedShards("ks", 128, topodatapb.TabletType_PRIMARY)
		session := NewSafeSession(&vtgatepb.Session{
			InTransaction:   true,
			TransactionMode: vtgatepb.TransactionMode_SINGLE,
		})
		session.SetExecReadQuery(true)
		for i, rs := range allRss {
			require.NoError(t, session.AppendOrUpdate(rs.Target, info(i+1, i+1), nil, vtgatepb.TransactionMode_SINGLE))
		}
		session.SetExecReadQuery(false)

		queryRss := allRss[10:46]
		found, errs := session.FindAndChangeSessionsIfInSingleTxMode(queryRss, vtgatepb.TransactionMode_SINGLE)
		require.Len(t, found, len(queryRss))
		require.Len(t, errs, len(queryRss))
		assert.True(t, session.MustRollback())

		require.NotNil(t, found[0])
		assert.False(t, found[0].ReadOnly)
		require.NoError(t, errs[0])
		for i := 1; i < len(queryRss); i++ {
			assert.Nil(t, found[i])
			require.Error(t, errs[i])
			assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(errs[i]))
		}
	})

	t.Run("sparse lookup sizes map to targets instead of sessions", func(t *testing.T) {
		allRss := makeResolvedShards("ks", 2048, topodatapb.TabletType_PRIMARY)
		session := NewSafeSession(&vtgatepb.Session{
			InTransaction:   true,
			TransactionMode: vtgatepb.TransactionMode_MULTI,
		})
		for i, rs := range allRss {
			require.NoError(t, session.AppendOrUpdate(rs.Target, info(i+1, i+1), nil, vtgatepb.TransactionMode_MULTI))
		}

		queryRss := allRss[:32]
		allocs := testing.AllocsPerRun(100, func() {
			found, errs := session.FindAndChangeSessionsIfInSingleTxMode(queryRss, vtgatepb.TransactionMode_MULTI)
			if len(found) != len(queryRss) || errs != nil {
				t.Fatalf("unexpected result: len=%d errs=%v", len(found), errs)
			}
		})
		assert.LessOrEqual(t, allocs, 5.0)
	})
}
