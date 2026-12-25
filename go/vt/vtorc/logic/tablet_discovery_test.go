/*
Copyright 2022 The Vitess Authors.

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

package logic

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/vt/external/golib/sqlutils"
	"vitess.io/vitess/go/vt/key"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/faketopo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtctl/grpcvtctldserver/testutil"
	"vitess.io/vitess/go/vt/vtorc/db"
	"vitess.io/vitess/go/vt/vtorc/inst"
)

var (
	keyspace = "ks"
	shard    = "0"
	hostname = "localhost"
	cell1    = "zone-1"
	tab100   = &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: cell1,
			Uid:  100,
		},
		Hostname:      hostname,
		Keyspace:      keyspace,
		Shard:         shard,
		Type:          topodatapb.TabletType_PRIMARY,
		MysqlHostname: hostname,
		MysqlPort:     100,
		PrimaryTermStartTime: &vttime.Time{
			Seconds: 15,
		},
	}
	tab101 = &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: cell1,
			Uid:  101,
		},
		Hostname:      hostname,
		Keyspace:      keyspace,
		Shard:         shard,
		Type:          topodatapb.TabletType_REPLICA,
		MysqlHostname: hostname,
		MysqlPort:     101,
	}
	tab102 = &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: cell1,
			Uid:  102,
		},
		Hostname:      hostname,
		Keyspace:      keyspace,
		Shard:         shard,
		Type:          topodatapb.TabletType_RDONLY,
		MysqlHostname: hostname,
		MysqlPort:     102,
	}
	tab103 = &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: cell1,
			Uid:  103,
		},
		Hostname:      hostname,
		Keyspace:      keyspace,
		Shard:         shard,
		Type:          topodatapb.TabletType_PRIMARY,
		MysqlHostname: hostname,
		MysqlPort:     103,
		PrimaryTermStartTime: &vttime.Time{
			// Higher time than tab100
			Seconds: 3500,
		},
	}
)

// TestRefreshTabletsDeletesSeriesOfDeletedTablet covers the reconcile path end
// to end through CheckAndRecover: a tablet whose cell name contains a dot (the
// multi-label gauge's key holds the escaped alias, while vitess_tablet stores
// the raw alias) keeps its gauge series while its vitess_tablet row exists,
// and both gauges drop its series on the tick after the row is removed, while
// a sibling tablet keeps its series.
func TestRefreshTabletsDeletesSeriesOfDeletedTablet(t *testing.T) {
	oldTs := ts
	detectedProblems.ResetAll()
	defer func() {
		ts = oldTs
		detectedProblems.ResetAll()
	}()
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	db.ClearVTOrcDatabase()

	// The forgotten tablet's cell contains a dot, so its escaped alias in the
	// gauge key ("zone_1-0000009001") differs from the raw alias stored in
	// vitess_tablet ("zone.1-0000009001").
	forgottenTablet := &topodatapb.Tablet{
		Alias:         &topodatapb.TabletAlias{Cell: "zone.1", Uid: 9001},
		Hostname:      hostname,
		Keyspace:      keyspace,
		Shard:         shard,
		Type:          topodatapb.TabletType_REPLICA,
		MysqlHostname: hostname,
		MysqlPort:     9001,
	}
	stayingTablet := &topodatapb.Tablet{
		Alias:         &topodatapb.TabletAlias{Cell: cell1, Uid: 9002},
		Hostname:      hostname,
		Keyspace:      keyspace,
		Shard:         shard,
		Type:          topodatapb.TabletType_REPLICA,
		MysqlHostname: hostname,
		MysqlPort:     9002,
	}
	forgottenAlias := topoproto.TabletAliasString(forgottenTablet.Alias)
	stayingAlias := topoproto.TabletAliasString(stayingTablet.Alias)

	// Create a memory topo-server and create the keyspace and shard records
	ctx := t.Context()
	ts = memorytopo.NewServer(ctx, cell1, "zone.1")
	_, err := ts.GetOrCreateShard(ctx, keyspace, shard)
	require.NoError(t, err)
	for _, tablet := range []*topodatapb.Tablet{forgottenTablet, stayingTablet} {
		require.NoError(t, ts.CreateTablet(ctx, tablet))
	}

	// Discover both tablets so they get vitess_tablet rows.
	refreshTabletsInKeyspaceShard(ctx, keyspace, shard, func(*topodatapb.TabletAlias) {}, false, nil)

	// Seed both gauges. The detected-problems key holds the escaped alias;
	// the errant-GTID gauge's key holds the raw alias.
	detectedProblems.Set([]string{string(inst.ReplicationStopped), forgottenAlias, keyspace, shard}, 1)
	detectedProblems.Set([]string{string(inst.ReplicationStopped), stayingAlias, keyspace, shard}, 1)
	inst.SetErrantGTIDCountForTest(forgottenAlias, 1)
	inst.SetErrantGTIDCountForTest(stayingAlias, 1)

	// First tick through CheckAndRecover: both tablets still have
	// vitess_tablet rows, so every series must survive the reconcile. (A bug
	// comparing the escaped alias in the gauge key against the raw backend
	// alias deleted the dotted-cell tablet's series on every tick.) The
	// detected-problems series are reset to 0 by the gauge update, because no
	// analysis is active in this test; only the series' existence matters.
	CheckAndRecover()

	forgottenKey := detectedProblems.GetLabelName(string(inst.ReplicationStopped), forgottenAlias, keyspace, shard)
	stayingKey := detectedProblems.GetLabelName(string(inst.ReplicationStopped), stayingAlias, keyspace, shard)
	_, ok := detectedProblems.Counts()[forgottenKey]
	assert.True(t, ok, "the dotted-cell tablet's detected-problems series must survive the tick while its vitess_tablet row exists")
	_, ok = detectedProblems.Counts()[stayingKey]
	assert.True(t, ok, "the sibling tablet's detected-problems series must survive the tick")
	_, ok = inst.ErrantGTIDGaugeCounts()[forgottenAlias]
	assert.True(t, ok, "the dotted-cell tablet's errant-GTID series must survive the tick while its vitess_tablet row exists")
	assert.EqualValues(t, 1, inst.ErrantGTIDGaugeCounts()[stayingAlias],
		"the sibling tablet's errant-GTID series must survive the tick")

	// Delete the dotted-cell tablet from the topo and refresh again: the
	// refresh forgets it and removes its vitess_tablet row.
	require.NoError(t, ts.DeleteTablet(ctx, forgottenTablet.Alias))
	refreshTabletsInKeyspaceShard(ctx, keyspace, shard, func(*topodatapb.TabletAlias) {}, false, nil)

	// Second tick: the reconcile step inside CheckAndRecover must delete the
	// removed tablet's series from both gauges.
	CheckAndRecover()

	_, ok = detectedProblems.Counts()[forgottenKey]
	assert.False(t, ok, "the deleted tablet's detected-problems series must be deleted by the reconcile step")
	_, ok = detectedProblems.Counts()[stayingKey]
	assert.True(t, ok, "the sibling tablet's detected-problems series must survive the reconcile step")
	_, ok = inst.ErrantGTIDGaugeCounts()[forgottenAlias]
	assert.False(t, ok, "the deleted tablet's errant-GTID series must be deleted by the reconcile step")
	assert.EqualValues(t, 1, inst.ErrantGTIDGaugeCounts()[stayingAlias],
		"the sibling tablet's errant-GTID series must survive the reconcile step")
}

func TestReconcileGaugeSeriesKeepsSeriesOnReadError(t *testing.T) {
	detectedProblems.ResetAll()
	defer detectedProblems.ResetAll()
	defer func() {
		db.ClearVTOrcDatabase()
	}()
	db.ClearVTOrcDatabase()

	alias := "zone1-0000009101"
	detectedProblems.Set([]string{string(inst.ReplicationStopped), alias, keyspace, shard}, 1)
	inst.SetErrantGTIDCountForTest(alias, 1)

	// A failed read of vitess_tablet must not be mistaken for "no tablet
	// exists": reconcileGaugeSeries returns before deleting anything.
	_, err := db.ExecVTOrc("DROP TABLE vitess_tablet")
	require.NoError(t, err)

	reconcileGaugeSeries()

	key := detectedProblems.GetLabelName(string(inst.ReplicationStopped), alias, keyspace, shard)
	_, ok := detectedProblems.Counts()[key]
	assert.True(t, ok, "a failed backend read must keep the detected-problems series")
	_, ok = inst.ErrantGTIDGaugeCounts()[alias]
	assert.True(t, ok, "a failed backend read must keep the errant-GTID series")
}

func TestShouldWatchTablet(t *testing.T) {
	oldClustersToWatch := clustersToWatch
	defer func() {
		clustersToWatch = oldClustersToWatch
		shardsToWatch = nil
	}()

	testCases := []struct {
		in                  []string
		tablet              *topodatapb.Tablet
		expectedShouldWatch bool
	}{
		{
			in: []string{},
			tablet: &topodatapb.Tablet{
				Keyspace: keyspace,
				Shard:    shard,
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{keyspace},
			tablet: &topodatapb.Tablet{
				Keyspace: keyspace,
				Shard:    shard,
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{keyspace + "/-"},
			tablet: &topodatapb.Tablet{
				Keyspace: keyspace,
				Shard:    shard,
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{keyspace + "/" + shard},
			tablet: &topodatapb.Tablet{
				Keyspace: keyspace,
				Shard:    shard,
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{"ks/-70", "ks/70-"},
			tablet: &topodatapb.Tablet{
				Keyspace: "ks",
				KeyRange: key.NewKeyRange([]byte{0x50}, []byte{0x70}),
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{"ks/-70", "ks/70-"},
			tablet: &topodatapb.Tablet{
				Keyspace: "ks",
				KeyRange: key.NewKeyRange([]byte{0x40}, []byte{0x50}),
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{"ks/-70", "ks/70-"},
			tablet: &topodatapb.Tablet{
				Keyspace: "ks",
				KeyRange: key.NewKeyRange([]byte{0x70}, []byte{0x90}),
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{"ks/-70", "ks/70-"},
			tablet: &topodatapb.Tablet{
				Keyspace: "ks",
				KeyRange: key.NewKeyRange([]byte{0x60}, []byte{0x90}),
			},
			expectedShouldWatch: false,
		},
		{
			in: []string{"ks/50-70"},
			tablet: &topodatapb.Tablet{
				Keyspace: "ks",
				KeyRange: key.NewKeyRange([]byte{0x50}, []byte{0x70}),
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{"ks2/-70", "ks2/70-", "unknownKs/-", "ks/-80"},
			tablet: &topodatapb.Tablet{
				Keyspace: "ks",
				KeyRange: key.NewKeyRange([]byte{0x60}, []byte{0x80}),
			},
			expectedShouldWatch: true,
		},
		{
			in: []string{"ks2/-70", "ks2/70-", "unknownKs/-", "ks/-80"},
			tablet: &topodatapb.Tablet{
				Keyspace: "ks",
				KeyRange: key.NewKeyRange([]byte{0x80}, []byte{0x90}),
			},
			expectedShouldWatch: false,
		},
		{
			in: []string{"ks2/-70", "ks2/70-", "unknownKs/-", "ks/-80"},
			tablet: &topodatapb.Tablet{
				Keyspace: "ks",
				KeyRange: key.NewKeyRange([]byte{0x90}, []byte{0xa0}),
			},
			expectedShouldWatch: false,
		},
	}

	for _, tt := range testCases {
		t.Run(fmt.Sprintf("clusters=%v,Tablet-%v-%v-%v", strings.Join(tt.in, ","), tt.tablet.GetAlias().GetCell(), tt.tablet.GetKeyspace(), tt.tablet.GetShard()), func(t *testing.T) {
			clustersToWatch = tt.in
			err := initializeShardsToWatch()
			require.NoError(t, err)
			assert.Equal(t, tt.expectedShouldWatch, shouldWatchTablet(tt.tablet))
		})
	}
}

// setRingConfig sets the consistent hash ring flags for the duration of a test.
func setRingConfig(t *testing.T, size, index, watchersPerShard int) {
	t.Helper()
	origSize, origIndex, origWatchers := ringSize, ringIndex, ringWatchersPerShard
	t.Cleanup(func() {
		ringSize, ringIndex, ringWatchersPerShard = origSize, origIndex, origWatchers
	})
	ringSize, ringIndex, ringWatchersPerShard = size, index, watchersPerShard
}

// TestShouldWatchTablet_Ring tests that the consistent hash ring gates which
// tablets are watched, and that it composes with `--clusters-to-watch` as an
// intersection: a tablet is watched only if this instance is one of its shard's
// ring watchers and the tablet is within the clusters to watch.
//
// With a ring of 4 and one watcher per shard, ring index 0 is the only watcher
// of every `ks` shard and ring index 2 is the only watcher of `other/0`. These
// owners were computed with an independent xxhash64 implementation.
func TestShouldWatchTablet_Ring(t *testing.T) {
	oldClustersToWatch := clustersToWatch
	t.Cleanup(func() {
		clustersToWatch = oldClustersToWatch
		shardsToWatch = nil
	})

	ksMinus80 := &topodatapb.Tablet{Keyspace: "ks", Shard: "-80", KeyRange: key.NewKeyRange(nil, []byte{0x80})}
	ks80Plus := &topodatapb.Tablet{Keyspace: "ks", Shard: "80-", KeyRange: key.NewKeyRange([]byte{0x80}, nil)}
	otherZero := &topodatapb.Tablet{Keyspace: "other", Shard: "0"}

	testCases := []struct {
		name             string
		ringSize         int
		ringIndex        int
		watchersPerShard int
		clusters         []string
		tablet           *topodatapb.Tablet
		want             bool
	}{
		{name: "ring watcher watches the tablet", ringSize: 4, ringIndex: 0, watchersPerShard: 1, tablet: ksMinus80, want: true},
		{name: "ring non-watcher skips the tablet", ringSize: 4, ringIndex: 1, watchersPerShard: 1, tablet: ksMinus80, want: false},
		{name: "second-ranked ring watcher watches the tablet", ringSize: 4, ringIndex: 3, watchersPerShard: 2, tablet: ksMinus80, want: true},
		{name: "third-ranked ring instance skips the tablet", ringSize: 4, ringIndex: 1, watchersPerShard: 2, tablet: ksMinus80, want: false},
		{name: "ring watcher of another keyspace", ringSize: 4, ringIndex: 2, watchersPerShard: 1, tablet: otherZero, want: true},
		{name: "ring non-watcher of another keyspace", ringSize: 4, ringIndex: 0, watchersPerShard: 1, tablet: otherZero, want: false},
		{name: "ring size at watchers per shard watches everything", ringSize: 3, ringIndex: 1, watchersPerShard: 3, tablet: otherZero, want: true},
		{name: "ring watcher and in clusters", ringSize: 4, ringIndex: 0, watchersPerShard: 1, clusters: []string{"ks"}, tablet: ksMinus80, want: true},
		{name: "ring watcher but outside clusters", ringSize: 4, ringIndex: 0, watchersPerShard: 1, clusters: []string{"ks/-80"}, tablet: ks80Plus, want: false},
		{name: "in clusters but not a ring watcher", ringSize: 4, ringIndex: 1, watchersPerShard: 1, clusters: []string{"ks/-80"}, tablet: ksMinus80, want: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			setRingConfig(t, tc.ringSize, tc.ringIndex, tc.watchersPerShard)
			clustersToWatch = tc.clusters
			require.NoError(t, initializeShardsToWatch())
			assert.Equal(t, tc.want, shouldWatchTablet(tc.tablet))
		})
	}
}

// TestInitializeShardsToWatch tests that we initialize the shardsToWatch map correctly
// using the `--clusters_to_watch` flag.
func TestInitializeShardsToWatch(t *testing.T) {
	oldClustersToWatch := clustersToWatch
	defer func() {
		clustersToWatch = oldClustersToWatch
		shardsToWatch = nil
	}()

	testCases := []struct {
		in          []string
		expected    map[string][]*topodatapb.KeyRange
		expectedErr string
	}{
		{
			in:       []string{},
			expected: map[string][]*topodatapb.KeyRange{},
		},
		{
			in: []string{"unknownKs"},
			expected: map[string][]*topodatapb.KeyRange{
				"unknownKs": {
					key.NewCompleteKeyRange(),
				},
			},
		},
		{
			in: []string{"test/-"},
			expected: map[string][]*topodatapb.KeyRange{
				"test": {
					key.NewCompleteKeyRange(),
				},
			},
		},
		{
			in:          []string{"test/324"},
			expectedErr: `invalid key range "324" while parsing clusters to watch`,
		},
		{
			in: []string{"test/0"},
			expected: map[string][]*topodatapb.KeyRange{
				"test": {
					key.NewCompleteKeyRange(),
				},
			},
		},
		{
			in: []string{"test/-", "test2/-80", "test2/80-"},
			expected: map[string][]*topodatapb.KeyRange{
				"test": {
					key.NewCompleteKeyRange(),
				},
				"test2": {
					key.NewKeyRange(nil, []byte{0x80}),
					key.NewKeyRange([]byte{0x80}, nil),
				},
			},
		},
		{
			// known keyspace
			in: []string{keyspace},
			expected: map[string][]*topodatapb.KeyRange{
				keyspace: {
					key.NewCompleteKeyRange(),
				},
			},
		},
		{
			// keyspace with trailing-slash
			in: []string{keyspace + "/"},
			expected: map[string][]*topodatapb.KeyRange{
				keyspace: {
					key.NewCompleteKeyRange(),
				},
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(strings.Join(testCase.in, ","), func(t *testing.T) {
			defer func() {
				shardsToWatch = make(map[string][]*topodatapb.KeyRange, 0)
			}()
			clustersToWatch = testCase.in
			err := initializeShardsToWatch()
			if testCase.expectedErr != "" {
				require.EqualError(t, err, testCase.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, testCase.expected, shardsToWatch)
		})
	}
}

func TestRefreshTabletsInKeyspaceShard(t *testing.T) {
	// Store the old flags and restore on test completion
	oldTs := ts
	defer func() {
		ts = oldTs
	}()

	// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
	defer func() {
		db.ClearVTOrcDatabase()
	}()

	// Init forgetAliases cache in go/vt/vtorc/inst
	inst.InitializeForgetAliasesCache()

	// Create a memory topo-server and create the keyspace and shard records
	ctx := t.Context()

	ts = memorytopo.NewServer(ctx, cell1)
	_, err := ts.GetOrCreateShard(t.Context(), keyspace, shard)
	require.NoError(t, err)

	// Add tablets to the topo-server
	tablets := []*topodatapb.Tablet{tab100, tab101, tab102}
	for _, tablet := range tablets {
		err := ts.CreateTablet(t.Context(), tablet)
		require.NoError(t, err)
	}

	t.Run("initial call to refreshTabletsInKeyspaceShard", func(t *testing.T) {
		// We expect all 3 tablets to be refreshed since they are being discovered for the first time
		verifyRefreshTabletsInKeyspaceShard(t, false, 3, tablets, nil)
	})

	t.Run("call refreshTabletsInKeyspaceShard again - no force refresh", func(t *testing.T) {
		// We expect no tablets to be refreshed since they are all already upto date
		verifyRefreshTabletsInKeyspaceShard(t, false, 0, tablets, nil)
	})

	t.Run("call refreshTabletsInKeyspaceShard again - force refresh", func(t *testing.T) {
		// We expect all 3 tablets to be refreshed since we requested force refresh
		verifyRefreshTabletsInKeyspaceShard(t, true, 3, tablets, nil)
	})

	t.Run("call refreshTabletsInKeyspaceShard again - force refresh with ignore", func(t *testing.T) {
		// We expect 2 tablets to be refreshed since we requested force refresh, but we are ignoring one of them.
		verifyRefreshTabletsInKeyspaceShard(t, true, 2, tablets, []*topodatapb.TabletAlias{tab100.Alias})
	})

	t.Run("tablet shutdown removes mysql hostname and port. We shouldn't forget the tablet", func(t *testing.T) {
		startPort := tab100.MysqlPort
		startHostname := tab100.MysqlHostname
		defer func() {
			tab100.MysqlPort = startPort
			tab100.MysqlHostname = startHostname
			_, err = ts.UpdateTabletFields(t.Context(), tab100.Alias, func(tablet *topodatapb.Tablet) error {
				tablet.MysqlHostname = startHostname
				tablet.MysqlPort = startPort
				return nil
			})
		}()
		// Let's assume tab100 shutdown. This would clear its tablet hostname and port.
		tab100.MysqlPort = 0
		tab100.MysqlHostname = ""
		_, err = ts.UpdateTabletFields(t.Context(), tab100.Alias, func(tablet *topodatapb.Tablet) error {
			tablet.MysqlHostname = ""
			tablet.MysqlPort = 0
			return nil
		})
		require.NoError(t, err)
		// tab100 shouldn't be forgotten
		verifyRefreshTabletsInKeyspaceShard(t, false, 1, tablets, nil)
	})

	t.Run("change a tablet and call refreshTabletsInKeyspaceShard again", func(t *testing.T) {
		startTimeInitially := tab100.PrimaryTermStartTime.Seconds
		defer func() {
			tab100.PrimaryTermStartTime.Seconds = startTimeInitially
			_, err = ts.UpdateTabletFields(t.Context(), tab100.Alias, func(tablet *topodatapb.Tablet) error {
				tablet.PrimaryTermStartTime.Seconds = startTimeInitially
				return nil
			})
		}()
		tab100.PrimaryTermStartTime.Seconds = 1000
		_, err = ts.UpdateTabletFields(t.Context(), tab100.Alias, func(tablet *topodatapb.Tablet) error {
			tablet.PrimaryTermStartTime.Seconds = 1000
			return nil
		})
		require.NoError(t, err)
		// We expect 1 tablet to be refreshed since that is the only one that has changed
		verifyRefreshTabletsInKeyspaceShard(t, false, 1, tablets, nil)
	})

	t.Run("change the port and call refreshTabletsInKeyspaceShard again", func(t *testing.T) {
		defer func() {
			_, err = ts.UpdateTabletFields(t.Context(), tab100.Alias, func(tablet *topodatapb.Tablet) error {
				tablet.MysqlPort = 100
				return nil
			})
			tab100.MysqlPort = 100
			// We refresh once more to ensure we don't affect the next tests since we've made a change again.
			refreshTabletsInKeyspaceShard(ctx, keyspace, shard, func(tabletAlias *topodatapb.TabletAlias) {}, false, nil)
		}()
		// Let's assume tab100 restarted on a different pod. This would change its tablet hostname and port
		_, err = ts.UpdateTabletFields(t.Context(), tab100.Alias, func(tablet *topodatapb.Tablet) error {
			tablet.MysqlPort = 39293
			return nil
		})
		require.NoError(t, err)
		tab100.MysqlPort = 39293
		// We expect 1 tablet to be refreshed since that is the only one that has changed
		// Also the old tablet should be forgotten
		verifyRefreshTabletsInKeyspaceShard(t, false, 1, tablets, nil)
	})

	t.Run("Replica becomes a drained tablet", func(t *testing.T) {
		defer func() {
			_, err = ts.UpdateTabletFields(t.Context(), tab101.Alias, func(tablet *topodatapb.Tablet) error {
				tablet.Type = topodatapb.TabletType_REPLICA
				return nil
			})
			tab101.Type = topodatapb.TabletType_REPLICA
			// We refresh once more to ensure we don't affect the next tests since we've made a change again.
			refreshTabletsInKeyspaceShard(ctx, keyspace, shard, func(tabletAlias *topodatapb.TabletAlias) {}, false, nil)
		}()
		// A replica tablet can be converted to drained type if it has an errant GTID.
		_, err = ts.UpdateTabletFields(t.Context(), tab101.Alias, func(tablet *topodatapb.Tablet) error {
			tablet.Type = topodatapb.TabletType_DRAINED
			return nil
		})
		tab101.Type = topodatapb.TabletType_DRAINED
		// We expect 1 tablet to be refreshed since its type has been changed.
		verifyRefreshTabletsInKeyspaceShard(t, false, 1, tablets, nil)
	})
}

func TestShardPrimary(t *testing.T) {
	testcases := []*struct {
		name            string
		tablets         []*topodatapb.Tablet
		expectedPrimary *topodatapb.Tablet
		expectedErr     string
	}{
		{
			name:            "One primary type tablet",
			tablets:         []*topodatapb.Tablet{tab100, tab101, tab102},
			expectedPrimary: tab100,
		}, {
			name:    "Two primary type tablets",
			tablets: []*topodatapb.Tablet{tab100, tab101, tab102, tab103},
			// In this case we expect the tablet with higher PrimaryTermStartTime to be the primary tablet
			expectedPrimary: tab103,
		}, {
			name:        "No primary type tablets",
			tablets:     []*topodatapb.Tablet{tab101, tab102},
			expectedErr: "no primary tablet found",
		},
	}

	oldTs := ts
	defer func() {
		ts = oldTs
	}()

	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			// Clear the database after the test. The easiest way to do that is to run all the initialization commands again.
			defer func() {
				db.ClearVTOrcDatabase()
			}()

			// Create a memory topo-server and create the keyspace and shard records
			ctx := t.Context()
			ts = memorytopo.NewServer(ctx, cell1)
			_, err := ts.GetOrCreateShard(t.Context(), keyspace, shard)
			require.NoError(t, err)

			// Add tablets to the topo-server
			for _, tablet := range testcase.tablets {
				err := ts.CreateTablet(t.Context(), tablet)
				require.NoError(t, err)
			}

			// refresh the tablet info so that they are stored in the orch backend
			verifyRefreshTabletsInKeyspaceShard(t, false, len(testcase.tablets), testcase.tablets, nil)

			primary, err := shardPrimary(keyspace, shard)
			if testcase.expectedErr != "" {
				assert.Contains(t, err.Error(), testcase.expectedErr)
				assert.Nil(t, primary)
			} else {
				require.NoError(t, err)
				diff := cmp.Diff(primary, testcase.expectedPrimary, cmp.Comparer(proto.Equal))
				assert.Empty(t, diff)
			}
		})
	}
}

// verifyRefreshTabletsInKeyspaceShard calls refreshTabletsInKeyspaceShard with the forceRefresh parameter provided and verifies that
// the number of instances refreshed matches the parameter and all the tablets match the ones provided
func verifyRefreshTabletsInKeyspaceShard(t *testing.T, forceRefresh bool, instanceRefreshRequired int, tablets []*topodatapb.Tablet, tabletsToIgnore []*topodatapb.TabletAlias) {
	var instancesRefreshed atomic.Int32
	instancesRefreshed.Store(0)
	// call refreshTabletsInKeyspaceShard while counting all the instances that are refreshed
	refreshTabletsInKeyspaceShard(t.Context(), keyspace, shard, func(*topodatapb.TabletAlias) {
		instancesRefreshed.Add(1)
	}, forceRefresh, tabletsToIgnore)
	// Verify that all the tablets are present in the database
	for _, tablet := range tablets {
		verifyTabletInfo(t, tablet, "")
	}
	verifyTabletCount(t, len(tablets))
	// Verify that refresh as many tablets as expected
	assert.EqualValues(t, instanceRefreshRequired, instancesRefreshed.Load())
}

// verifyTabletInfo verifies that the tablet information read from the vtorc database
// is the same as the one provided or reading it gives the same error as expected
func verifyTabletInfo(t *testing.T, tabletWanted *topodatapb.Tablet, errString string) {
	t.Helper()
	tablet, err := inst.ReadTablet(tabletWanted.Alias)
	if errString != "" {
		assert.EqualError(t, err, errString)
	} else {
		require.NoError(t, err)
		assert.True(t, topoproto.TabletAliasEqual(tabletWanted.Alias, tablet.Alias), "expected %v, got %v", tabletWanted.Alias, tablet.Alias)
		diff := cmp.Diff(tablet, tabletWanted, cmp.Comparer(proto.Equal))
		assert.Empty(t, diff)
	}
}

// verifyTabletCount verifies that the number of tablets in the vitess_tablet table match the given count
func verifyTabletCount(t *testing.T, countWanted int) {
	t.Helper()
	totalTablets := 0
	err := db.QueryVTOrc("select count(*) as total_tablets from vitess_tablet", nil, func(rowMap sqlutils.RowMap) error {
		totalTablets = rowMap.GetInt("total_tablets")
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, countWanted, totalTablets)
}

func TestGetLockAction(t *testing.T) {
	tests := []struct {
		analysedInstance *topodatapb.TabletAlias
		code             inst.AnalysisCode
		want             string
	}{
		{
			analysedInstance: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			code:             inst.DeadPrimary,
			want:             "VTOrc Recovery for DeadPrimary on zone1-0000000100",
		}, {
			analysedInstance: &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
			code:             inst.ReplicationStopped,
			want:             "VTOrc Recovery for ReplicationStopped on zone1-0000000200",
		},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%v-%v", tt.analysedInstance, tt.code), func(t *testing.T) {
			require.Equal(t, tt.want, getLockAction(tt.analysedInstance, tt.code))
		})
	}
}

func TestSetReadOnly(t *testing.T) {
	tests := []struct {
		name             string
		tablet           *topodatapb.Tablet
		tmc              *testutil.TabletManagerClient
		remoteOpTimeout  time.Duration
		errShouldContain string
	}{
		{
			name:   "Success",
			tablet: tab100,
			tmc: &testutil.TabletManagerClient{
				SetReadOnlyResults: map[string]error{
					"zone-1-0000000100": nil,
				},
			},
		}, {
			name:   "Failure",
			tablet: tab100,
			tmc: &testutil.TabletManagerClient{
				SetReadOnlyResults: map[string]error{
					"zone-1-0000000100": errors.New("testing error"),
				},
			},
			errShouldContain: "testing error",
		}, {
			name:            "Timeout",
			tablet:          tab100,
			remoteOpTimeout: 100 * time.Millisecond,
			tmc: &testutil.TabletManagerClient{
				SetReadOnlyResults: map[string]error{
					"zone-1-0000000100": nil,
				},
				SetReadOnlyDelays: map[string]time.Duration{
					"zone-1-0000000100": 200 * time.Millisecond,
				},
			},
			errShouldContain: "context deadline exceeded",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldTmc := tmc
			oldRemoteOpTimeout := topo.RemoteOperationTimeout
			defer func() {
				tmc = oldTmc
				topo.RemoteOperationTimeout = oldRemoteOpTimeout
			}()

			tmc = tt.tmc
			if tt.remoteOpTimeout != 0 {
				topo.RemoteOperationTimeout = tt.remoteOpTimeout
			}

			err := setReadOnly(t.Context(), tt.tablet)
			if tt.errShouldContain == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.errShouldContain)
		})
	}
}

func TestTabletUndoDemotePrimary(t *testing.T) {
	tests := []struct {
		name             string
		tablet           *topodatapb.Tablet
		tmc              *testutil.TabletManagerClient
		remoteOpTimeout  time.Duration
		errShouldContain string
	}{
		{
			name:   "Success",
			tablet: tab100,
			tmc: &testutil.TabletManagerClient{
				UndoDemotePrimaryResults: map[string]error{
					"zone-1-0000000100": nil,
				},
			},
		}, {
			name:   "Failure",
			tablet: tab100,
			tmc: &testutil.TabletManagerClient{
				UndoDemotePrimaryResults: map[string]error{
					"zone-1-0000000100": errors.New("testing error"),
				},
			},
			errShouldContain: "testing error",
		}, {
			name:            "Timeout",
			tablet:          tab100,
			remoteOpTimeout: 100 * time.Millisecond,
			tmc: &testutil.TabletManagerClient{
				UndoDemotePrimaryResults: map[string]error{
					"zone-1-0000000100": nil,
				},
				UndoDemotePrimaryDelays: map[string]time.Duration{
					"zone-1-0000000100": 200 * time.Millisecond,
				},
			},
			errShouldContain: "context deadline exceeded",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldTmc := tmc
			oldRemoteOpTimeout := topo.RemoteOperationTimeout
			defer func() {
				tmc = oldTmc
				topo.RemoteOperationTimeout = oldRemoteOpTimeout
			}()

			tmc = tt.tmc
			if tt.remoteOpTimeout != 0 {
				topo.RemoteOperationTimeout = tt.remoteOpTimeout
			}

			err := tabletUndoDemotePrimary(t.Context(), tt.tablet, false)
			if tt.errShouldContain == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.errShouldContain)
		})
	}
}

func TestChangeTabletType(t *testing.T) {
	tests := []struct {
		name             string
		tablet           *topodatapb.Tablet
		tmc              *testutil.TabletManagerClient
		remoteOpTimeout  time.Duration
		errShouldContain string
	}{
		{
			name:   "Success",
			tablet: tab100,
			tmc: &testutil.TabletManagerClient{
				ChangeTabletTypeResult: map[string]error{
					"zone-1-0000000100": nil,
				},
			},
		}, {
			name:   "Failure",
			tablet: tab100,
			tmc: &testutil.TabletManagerClient{
				ChangeTabletTypeResult: map[string]error{
					"zone-1-0000000100": errors.New("testing error"),
				},
			},
			errShouldContain: "testing error",
		}, {
			name:            "Timeout",
			tablet:          tab100,
			remoteOpTimeout: 100 * time.Millisecond,
			tmc: &testutil.TabletManagerClient{
				ChangeTabletTypeResult: map[string]error{
					"zone-1-0000000100": nil,
				},
				ChangeTabletTypeDelays: map[string]time.Duration{
					"zone-1-0000000100": 200 * time.Millisecond,
				},
			},
			errShouldContain: "context deadline exceeded",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldTmc := tmc
			oldRemoteOpTimeout := topo.RemoteOperationTimeout
			defer func() {
				tmc = oldTmc
				topo.RemoteOperationTimeout = oldRemoteOpTimeout
			}()

			tmc = tt.tmc
			if tt.remoteOpTimeout != 0 {
				topo.RemoteOperationTimeout = tt.remoteOpTimeout
			}

			err := changeTabletType(t.Context(), tt.tablet, topodatapb.TabletType_REPLICA, false)
			if tt.errShouldContain == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.errShouldContain)
		})
	}
}

func TestSetReplicationSource(t *testing.T) {
	tests := []struct {
		name             string
		tablet           *topodatapb.Tablet
		tmc              *testutil.TabletManagerClient
		remoteOpTimeout  time.Duration
		errShouldContain string
	}{
		{
			name:   "Success",
			tablet: tab100,
			tmc: &testutil.TabletManagerClient{
				SetReplicationSourceResults: map[string]error{
					"zone-1-0000000100": nil,
				},
			},
		}, {
			name:   "Failure",
			tablet: tab100,
			tmc: &testutil.TabletManagerClient{
				SetReplicationSourceResults: map[string]error{
					"zone-1-0000000100": errors.New("testing error"),
				},
			},
			errShouldContain: "testing error",
		}, {
			name:            "Timeout",
			tablet:          tab100,
			remoteOpTimeout: 100 * time.Millisecond,
			tmc: &testutil.TabletManagerClient{
				SetReplicationSourceResults: map[string]error{
					"zone-1-0000000100": nil,
				},
				SetReplicationSourceDelays: map[string]time.Duration{
					"zone-1-0000000100": 200 * time.Millisecond,
				},
			},
			errShouldContain: "context deadline exceeded",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldTmc := tmc
			oldRemoteOpTimeout := topo.RemoteOperationTimeout
			defer func() {
				tmc = oldTmc
				topo.RemoteOperationTimeout = oldRemoteOpTimeout
			}()

			tmc = tt.tmc
			if tt.remoteOpTimeout != 0 {
				topo.RemoteOperationTimeout = tt.remoteOpTimeout
			}

			err := setReplicationSource(t.Context(), tt.tablet, tab101, false, 0)
			if tt.errShouldContain == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.errShouldContain)
		})
	}
}

func TestGetAllTablets(t *testing.T) {
	tablet := &topodatapb.Tablet{
		Hostname: t.Name(),
	}
	tabletProto, _ := tablet.MarshalVT()

	factory := faketopo.NewFakeTopoFactory()

	// zone1 (success)
	goodCell1 := faketopo.NewFakeConnection()
	goodCell1.AddListResult("tablets", []topo.KVInfo{
		{
			Key:   []byte("zone1-00000001"),
			Value: tabletProto,
		},
	})
	factory.SetCell("zone1", goodCell1)

	// zone2 (success)
	goodCell2 := faketopo.NewFakeConnection()
	goodCell2.AddListResult("tablets", []topo.KVInfo{
		{
			Key:   []byte("zone2-00000002"),
			Value: tabletProto,
		},
	})
	factory.SetCell("zone2", goodCell2)

	// zone3 (fail)
	badCell1 := faketopo.NewFakeConnection()
	badCell1.AddListError(true)
	factory.SetCell("zone3", badCell1)

	// zone4 (fail)
	badCell2 := faketopo.NewFakeConnection()
	badCell2.AddListError(true)
	factory.SetCell("zone4", badCell2)

	oldTs := ts
	defer func() {
		ts = oldTs
	}()
	ctx := t.Context()
	ts = faketopo.NewFakeTopoServer(ctx, factory)

	// confirm zone1 + zone2 succeeded and zone3 + zone4 failed
	tabletsByCell, failedCells := getAllTablets(ctx, []string{"zone1", "zone2", "zone3", "zone4"})
	require.Len(t, tabletsByCell, 2)
	slices.Sort(failedCells)
	require.Equal(t, []string{"zone3", "zone4"}, failedCells)
	for _, tablets := range tabletsByCell {
		require.Len(t, tablets, 1)
		for _, tablet := range tablets {
			require.Equal(t, t.Name(), tablet.GetHostname())
		}
	}
}

// TestValidateCellsNoRecovery verifies that validateCellsNoRecovery accepts an
// empty list and cells that exist in the topology, and rejects a cell name that
// is not a known topo cell (guarding against typos silently disabling the
// recovery-skip protection).
func TestValidateCellsNoRecovery(t *testing.T) {
	oldTs := ts
	oldCellsNoRecovery := cellsNoRecovery
	defer func() {
		ts = oldTs
		cellsNoRecovery = oldCellsNoRecovery
	}()

	cell2 := "zone-2"
	ctx := t.Context()
	ts = memorytopo.NewServer(ctx, cell1, cell2)

	tests := []struct {
		name            string
		cellsNoRecovery []string
		wantErr         bool
	}{
		{
			name:            "empty list is valid",
			cellsNoRecovery: nil,
			wantErr:         false,
		},
		{
			name:            "single known cell is valid",
			cellsNoRecovery: []string{cell1},
			wantErr:         false,
		},
		{
			name:            "multiple known cells are valid",
			cellsNoRecovery: []string{cell1, cell2},
			wantErr:         false,
		},
		{
			name:            "unknown cell is rejected",
			cellsNoRecovery: []string{cell1, "nonexistent-cell"},
			wantErr:         true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cellsNoRecovery = tt.cellsNoRecovery
			err := validateCellsNoRecovery(ctx)
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "does not exist in the topology")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
