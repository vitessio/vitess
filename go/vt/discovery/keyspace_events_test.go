/*
Copyright 2023 The Vitess Authors.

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

package discovery

import (
	"context"
	"encoding/hex"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/faketopo"
	"vitess.io/vitess/go/vt/topo/memorytopo"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

func TestSrvKeyspaceWithNilNewKeyspace(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	cell := "cell"
	keyspace := "testks"
	factory := faketopo.NewFakeTopoFactory()
	factory.AddCell(cell)
	ts := faketopo.NewFakeTopoServer(ctx, factory)
	ts2 := &fakeTopoServer{}
	hc := NewHealthCheck(ctx, 1*time.Millisecond, time.Hour, ts, cell, "", nil)
	defer hc.Close()
	kew := NewKeyspaceEventWatcher(ctx, ts2, hc, cell)
	kss := &keyspaceState{
		kew:      kew,
		keyspace: keyspace,
		shards:   make(map[string]*shardState),
	}
	kss.lastKeyspace = &topodatapb.SrvKeyspace{}
	require.True(t, kss.onSrvKeyspace(nil, nil))
}

// TestKeyspaceEventConcurrency confirms that the keyspace event watcher
// does not fail to broadcast received keyspace events to subscribers.
// This verifies that no events are lost when there's a high number of
// concurrent keyspace events.
func TestKeyspaceEventConcurrency(t *testing.T) {
	cell := "cell1"
	factory := faketopo.NewFakeTopoFactory()
	factory.AddCell(cell)
	sts := &fakeTopoServer{}
	hc := NewFakeHealthCheck(make(chan *TabletHealth))
	defer hc.Close()
	kew := &KeyspaceEventWatcher{
		hc:        hc,
		ts:        sts,
		localCell: cell,
		keyspaces: make(map[string]*keyspaceState),
		subs:      make(map[chan *KeyspaceEvent]struct{}),
	}

	// Subscribe to the watcher's broadcasted keyspace events.
	receiver := kew.Subscribe()

	updates := atomic.Uint32{}
	updates.Store(0)
	wg := sync.WaitGroup{}
	concurrency := 100
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-receiver:
				updates.Add(1)
			}
		}
	}()
	// Start up concurent go-routines that will broadcast keyspace events.
	for i := 1; i <= concurrency; i++ {
		wg.Go(func() {
			kew.broadcast(&KeyspaceEvent{})
		})
	}
	wg.Wait()
	for {
		select {
		case <-ctx.Done():
			require.Equal(t, concurrency, int(updates.Load()), "expected %d updates, got %d", concurrency, updates.Load())
			return
		default:
			if int(updates.Load()) == concurrency { // Pass
				cancel()
				return
			}
		}
	}
}

// TestKeyspaceEventTypes confirms that the keyspace event watcher determines
// that the unavailability event is caused by the correct scenario. We should
// consider it to be caused by a resharding operation when the following
// conditions are present:
// 1. The keyspace is inconsistent (in the middle of an availability event)
// 2. The target tablet is a primary
// 3. The keyspace has overlapping shards
// 4. The overlapping shard's tablet is serving
// And we should consider the cause to be a primary not serving when the
// following conditions exist:
// 1. The keyspace is inconsistent (in the middle of an availability event)
// 2. The target tablet is a primary
// 3. The target tablet is not serving
// 4. The shard's externallyReparented time is not 0
// 5. The shard's currentPrimary state is not nil
// We should never consider both as a possible cause given the same
// keyspace state.
func TestKeyspaceEventTypes(t *testing.T) {
	utils.EnsureNoLeaks(t)
	ctx := t.Context()
	cell := "cell"
	keyspace := "testks"
	factory := faketopo.NewFakeTopoFactory()
	factory.AddCell(cell)
	ts := faketopo.NewFakeTopoServer(ctx, factory)
	ts2 := &fakeTopoServer{}
	hc := NewHealthCheck(ctx, 1*time.Millisecond, time.Hour, ts, cell, "", nil)
	defer hc.Close()
	kew := NewKeyspaceEventWatcher(ctx, ts2, hc, cell)

	type testCase struct {
		name               string
		kss                *keyspaceState
		shardToCheck       string
		expectResharding   bool
		expectShouldBuffer bool
	}

	testCases := []testCase{
		{
			name: "one to two resharding in progress",
			kss: &keyspaceState{
				kew:      kew,
				keyspace: keyspace,
				shards: map[string]*shardState{
					"-": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "-",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: false,
					},
					"-80": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "-80",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: true,
					},
					"80-": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "80-",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: false,
					},
				},
				consistent: false,
			},
			shardToCheck:       "-",
			expectResharding:   true,
			expectShouldBuffer: false,
		},
		{
			name: "two to four resharding in progress",
			kss: &keyspaceState{
				kew:      kew,
				keyspace: keyspace,
				shards: map[string]*shardState{
					"-80": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "-80",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: false,
					},
					"80-": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "80-",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: true,
					},
					"-40": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "-40",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: true,
					},
					"40-80": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "40-80",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: true,
					},
					"80-c0": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "80-c0",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: false,
					},
					"c0-": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "c0-",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: false,
					},
				},
				consistent: false,
			},
			shardToCheck:       "-80",
			expectResharding:   true,
			expectShouldBuffer: false,
		},
		{
			name: "unsharded primary not serving",
			kss: &keyspaceState{
				kew:      kew,
				keyspace: keyspace,
				shards: map[string]*shardState{
					"-": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "-",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving:              false,
						externallyReparented: time.Now().UnixNano(),
						currentPrimary: &topodatapb.TabletAlias{
							Cell: cell,
							Uid:  100,
						},
					},
				},
				consistent: false,
			},
			shardToCheck:       "-",
			expectResharding:   false,
			expectShouldBuffer: true,
		},
		{
			name: "sharded primary not serving",
			kss: &keyspaceState{
				kew:      kew,
				keyspace: keyspace,
				shards: map[string]*shardState{
					"-80": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "-80",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving:              false,
						externallyReparented: time.Now().UnixNano(),
						currentPrimary: &topodatapb.TabletAlias{
							Cell: cell,
							Uid:  100,
						},
					},
					"80-": {
						target: &querypb.Target{
							Keyspace:   keyspace,
							Shard:      "80-",
							TabletType: topodatapb.TabletType_PRIMARY,
						},
						serving: true,
					},
				},
				consistent: false,
			},
			shardToCheck:       "-80",
			expectResharding:   false,
			expectShouldBuffer: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kew.mu.Lock()
			kew.keyspaces[keyspace] = tc.kss
			kew.mu.Unlock()

			require.NotNil(t, tc.kss.shards[tc.shardToCheck], "the specified shardToCheck of %q does not exist in the shardState", tc.shardToCheck)

			resharding := kew.TargetIsBeingResharded(ctx, tc.kss.shards[tc.shardToCheck].target)
			require.Equal(t, resharding, tc.expectResharding, "TargetIsBeingResharded should return %t", tc.expectResharding)

			_, shouldBuffer := kew.ShouldStartBufferingForTarget(ctx, tc.kss.shards[tc.shardToCheck].target)
			require.Equal(t, shouldBuffer, tc.expectShouldBuffer, "ShouldStartBufferingForTarget should return %t", tc.expectShouldBuffer)
		})
	}
}

// TestWaitForConsistentKeyspaces tests the behaviour of WaitForConsistent for different scenarios.
func TestWaitForConsistentKeyspaces(t *testing.T) {
	testcases := []struct {
		name        string
		ksMap       map[string]*keyspaceState
		ksList      []string
		errExpected string
	}{
		{
			name:   "Empty keyspace list",
			ksList: nil,
			ksMap: map[string]*keyspaceState{
				"ks1": {},
			},
			errExpected: "",
		},
		{
			name:   "All keyspaces consistent",
			ksList: []string{"ks1", "ks2"},
			ksMap: map[string]*keyspaceState{
				"ks1": {
					consistent: true,
				},
				"ks2": {
					consistent: true,
				},
			},
			errExpected: "",
		},
		{
			name:   "One keyspace inconsistent",
			ksList: []string{"ks1", "ks2"},
			ksMap: map[string]*keyspaceState{
				"ks1": {
					consistent: true,
				},
				"ks2": {
					consistent: false,
				},
			},
			errExpected: "context canceled",
		},
		{
			name:   "One deleted keyspace - consistent",
			ksList: []string{"ks1", "ks2"},
			ksMap: map[string]*keyspaceState{
				"ks1": {
					consistent: true,
				},
				"ks2": {
					deleted: true,
				},
			},
			errExpected: "",
		},
	}

	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			// We create a cancelable context and immediately cancel it.
			// We don't want the unit tests to wait, so we only test the first
			// iteration of whether the keyspace event watcher returns
			// that the keyspaces are consistent or not.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			kew := KeyspaceEventWatcher{
				keyspaces:        tt.ksMap,
				missingKeyspaces: make(map[string]time.Time),
				mu:               sync.Mutex{},
				ts:               &fakeTopoServer{},
			}
			err := kew.WaitForConsistentKeyspaces(ctx, tt.ksList)
			if tt.errExpected != "" {
				require.ErrorContains(t, err, tt.errExpected)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestOnHealthCheck(t *testing.T) {
	testcases := []struct {
		name                     string
		ss                       *shardState
		th                       *TabletHealth
		wantServing              bool
		wantWaitForReparent      bool
		wantExternallyReparented int64
		wantUID                  uint32
	}{
		{
			name: "Non primary tablet health ignored",
			ss: &shardState{
				serving:              false,
				waitForReparent:      false,
				externallyReparented: 10,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  1,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_REPLICA,
				},
				Serving: true,
			},
			wantServing:              false,
			wantWaitForReparent:      false,
			wantExternallyReparented: 10,
			wantUID:                  1,
		}, {
			name: "Serving primary seen in non-serving shard",
			ss: &shardState{
				serving:              false,
				waitForReparent:      false,
				externallyReparented: 10,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  1,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Serving:              true,
				PrimaryTermStartTime: 20,
				Tablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: testCell,
						Uid:  2,
					},
				},
			},
			wantServing:              true,
			wantWaitForReparent:      false,
			wantExternallyReparented: 20,
			wantUID:                  2,
		}, {
			name: "Serving former primary with an older term seen in non-serving shard",
			ss: &shardState{
				serving:              false,
				waitForReparent:      false,
				externallyReparented: 20,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  2,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Serving:              true,
				PrimaryTermStartTime: 10,
				Tablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: testCell,
						Uid:  1,
					},
				},
			},
			wantServing:              false,
			wantWaitForReparent:      false,
			wantExternallyReparented: 20,
			wantUID:                  2,
		}, {
			name: "New serving primary seen while waiting for reparent",
			ss: &shardState{
				serving:              false,
				waitForReparent:      true,
				externallyReparented: 10,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  1,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Serving:              true,
				PrimaryTermStartTime: 20,
				Tablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: testCell,
						Uid:  2,
					},
				},
			},
			wantServing:              true,
			wantWaitForReparent:      false,
			wantExternallyReparented: 20,
			wantUID:                  2,
		}, {
			name: "Old serving primary seen while waiting for reparent",
			ss: &shardState{
				serving:              false,
				waitForReparent:      true,
				externallyReparented: 10,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  1,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Serving:              true,
				PrimaryTermStartTime: 10,
				Tablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: testCell,
						Uid:  1,
					},
				},
			},
			wantServing:              false,
			wantWaitForReparent:      true,
			wantExternallyReparented: 10,
			wantUID:                  1,
		}, {
			name: "Old non-serving primary seen while waiting for reparent",
			ss: &shardState{
				serving:              false,
				waitForReparent:      true,
				externallyReparented: 10,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  1,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Serving:              false,
				PrimaryTermStartTime: 10,
				Tablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: testCell,
						Uid:  1,
					},
				},
			},
			wantServing:              false,
			wantWaitForReparent:      false,
			wantExternallyReparented: 10,
			wantUID:                  1,
		}, {
			name: "Non-serving former primary with an older term seen while waiting for reparent",
			ss: &shardState{
				serving:              false,
				waitForReparent:      true,
				externallyReparented: 20,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  2,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Serving:              false,
				PrimaryTermStartTime: 10,
				Tablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: testCell,
						Uid:  1,
					},
				},
			},
			wantServing:              false,
			wantWaitForReparent:      true,
			wantExternallyReparented: 20,
			wantUID:                  2,
		}, {
			name: "New serving primary while already serving",
			ss: &shardState{
				serving:              true,
				waitForReparent:      false,
				externallyReparented: 10,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  1,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Serving:              true,
				PrimaryTermStartTime: 20,
				Tablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: testCell,
						Uid:  2,
					},
				},
			},
			wantServing:              true,
			wantWaitForReparent:      false,
			wantExternallyReparented: 20,
			wantUID:                  2,
		}, {
			name: "Primary goes non serving",
			ss: &shardState{
				serving:              true,
				waitForReparent:      false,
				externallyReparented: 10,
				currentPrimary: &topodatapb.TabletAlias{
					Cell: testCell,
					Uid:  1,
				},
			},
			th: &TabletHealth{
				Target: &querypb.Target{
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				Serving:              false,
				PrimaryTermStartTime: 10,
				Tablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: testCell,
						Uid:  1,
					},
				},
			},
			wantServing:              false,
			wantWaitForReparent:      false,
			wantExternallyReparented: 10,
			wantUID:                  1,
		},
	}

	ksName := "ks"
	shard := "-80"
	kss := &keyspaceState{
		mu:       sync.Mutex{},
		keyspace: ksName,
		shards:   make(map[string]*shardState),
	}
	// Adding this so that we don't run any topo calls from ensureConsistentLocked.
	kss.moveTablesState = &MoveTablesState{
		Typ:   MoveTablesRegular,
		State: MoveTablesSwitching,
	}
	for _, tt := range testcases {
		t.Run(tt.name, func(t *testing.T) {
			kss.shards[shard] = tt.ss
			tt.th.Target.Keyspace = ksName
			tt.th.Target.Shard = shard
			kss.onHealthCheck(tt.th)
			require.Equal(t, tt.wantServing, tt.ss.serving)
			require.Equal(t, tt.wantWaitForReparent, tt.ss.waitForReparent)
			require.Equal(t, tt.wantExternallyReparented, tt.ss.externallyReparented)
			require.Equal(t, tt.wantUID, tt.ss.currentPrimary.Uid)
		})
	}
}

// TestPrimaryRecoveryWithoutReparentResolvesKeyspaceEvent verifies that a
// primary recovering without a reparent or after a graceful restart resolves
// the keyspace event, and that a reparent still waits for a primary with a
// newer term, even after a former primary reports not serving.
func TestPrimaryRecoveryWithoutReparentResolvesKeyspaceEvent(t *testing.T) {
	ctx := t.Context()

	kss := &keyspaceState{
		keyspace: "ks",
		shards:   make(map[string]*shardState),
		lastKeyspace: &topodatapb.SrvKeyspace{
			Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{{
				ServedType:      topodatapb.TabletType_PRIMARY,
				ShardReferences: []*topodatapb.ShardReference{{Name: "0"}},
			}},
		},
	}

	kew := &KeyspaceEventWatcher{
		ts:               &fakeTopoServer{},
		localCell:        "cell",
		keyspaces:        map[string]*keyspaceState{"ks": kss},
		missingKeyspaces: make(map[string]time.Time),
		subs:             make(map[chan *KeyspaceEvent]struct{}),
	}
	kss.kew = kew

	events := kew.Subscribe()

	target := &querypb.Target{Keyspace: "ks", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY}

	// primaryHealth builds a PRIMARY healthcheck for tablet uid.
	primaryHealth := func(uid uint32, serving bool, termStart int64) *TabletHealth {
		return &TabletHealth{
			Tablet:               &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "cell", Uid: uid}},
			Target:               target,
			Serving:              serving,
			PrimaryTermStartTime: termStart,
		}
	}

	// requireResolved checks without blocking whether a keyspace event was
	// broadcast. It relies on onHealthCheck broadcasting before it returns.
	requireResolved := func(want bool, msg string) {
		t.Helper()

		got := false
		select {
		case <-events:
			got = true
		default:
		}

		require.Equal(t, want, got, "keyspace event broadcast after %s", msg)
	}

	kss.onHealthCheck(primaryHealth(100, true, 10))
	requireResolved(true, "initial healthy primary")

	// Fail the primary healthcheck and start buffering.
	kss.onHealthCheck(primaryHealth(100, false, 10))
	_, shouldBuffer := kew.ShouldStartBufferingForTarget(ctx, target)
	require.True(t, shouldBuffer)
	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))

	// Recover the same primary with the same term.
	kss.onHealthCheck(primaryHealth(100, true, 10))
	requireResolved(true, "same primary recovered without a reparent")

	// Stop the primary gracefully and start buffering. A stopping primary
	// reports a negative term.
	kss.onHealthCheck(primaryHealth(100, false, time.Time{}.Unix()))
	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))

	kss.onHealthCheck(primaryHealth(100, true, 10))
	requireResolved(true, "same primary restarted gracefully")

	// Start a reparent while the old primary still reports serving.
	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))
	kss.onHealthCheck(primaryHealth(100, true, 10))
	requireResolved(false, "stale serving healthcheck from the demoted primary")

	kss.onHealthCheck(primaryHealth(101, true, 20))
	requireResolved(true, "new primary with a newer term")

	// Fail a healthcheck retry to a dead former primary this vtgate never
	// reached, then start another reparent while the current primary still
	// reports serving. An unreached tablet reports no term.
	kss.onHealthCheck(primaryHealth(99, false, 0))
	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))
	kss.onHealthCheck(primaryHealth(101, true, 20))
	requireResolved(false, "stale serving healthcheck from the demoted primary after a former primary failed")

	kss.onHealthCheck(primaryHealth(102, true, 30))
	requireResolved(true, "new primary with a newer term after a former primary failed")

	// Fail the current primary and fail over to a new one, then start a
	// reparent while the new primary still reports serving.
	kss.onHealthCheck(primaryHealth(102, false, 30))
	kss.onHealthCheck(primaryHealth(103, true, 40))
	requireResolved(true, "new primary after the current primary failed")

	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))
	kss.onHealthCheck(primaryHealth(103, true, 40))
	requireResolved(false, "stale serving healthcheck from the demoted primary after a failover")
}

// realTopoBackedServer is a fakeTopoServer whose GetTopoServer returns a real
// (memorytopo) *topo.Server, so code under test can read global topo records
// such as the Shard records getMoveTablesStatus fetches.
type realTopoBackedServer struct {
	fakeTopoServer
	ts *topo.Server
}

func (f *realTopoBackedServer) GetTopoServer() (*topo.Server, error) {
	return f.ts, nil
}

// TestGetMoveTablesStatusScopedToKeyspace verifies that getMoveTablesStatus
// only reports a MoveTables workflow for a keyspace when the routing rules
// actually reference that keyspace. Routing rules for unrelated keyspaces must
// not produce a MoveTables state — nor trigger the shard-record scan behind
// it. A single stray routing rule anywhere in the cluster used to make every
// keyspaceState on every vtgate fetch every one of its keyspace's shard
// records from the global topo server on each SrvVSchema update.
func TestGetMoveTablesStatusScopedToKeyspace(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "zone1")
	defer ts.Close()

	const keyspace = "source"
	shards := []string{"-80", "80-"}

	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{}))
	for _, shard := range shards {
		require.NoError(t, ts.CreateShard(ctx, keyspace, shard))
	}

	// setDeniedTables sets the PRIMARY denied tables of each shard to the
	// given list, in order, and clears the denial on all others.
	setDeniedTables := func(t *testing.T, deniedTables map[string][]string) {
		t.Helper()
		for _, shard := range shards {
			_, err := ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
				si.TabletControls = nil
				if tables := deniedTables[shard]; len(tables) > 0 {
					si.TabletControls = []*topodatapb.Shard_TabletControl{{
						TabletType:   topodatapb.TabletType_PRIMARY,
						DeniedTables: tables,
					}}
				}
				return nil
			})
			require.NoError(t, err)
		}
	}

	kss := &keyspaceState{
		kew:      &KeyspaceEventWatcher{ts: &realTopoBackedServer{ts: ts}},
		keyspace: keyspace,
		shards:   make(map[string]*shardState),
	}
	for _, shard := range shards {
		kss.shards[shard] = &shardState{
			target: &querypb.Target{Keyspace: keyspace, Shard: shard},
		}
	}

	// unscannedKss is a keyspaceState for the same keyspace whose only shard
	// was never created in the topo, so any attempt to read shard records
	// fails. The cases that must exit the gate early run against it too: the
	// point of the gate is avoiding the fleet-wide topo reads, so a gate that
	// fell through has to surface here as an error rather than only as a
	// different MoveTables state.
	unscannedKss := &keyspaceState{
		kew:      kss.kew,
		keyspace: keyspace,
		shards: map[string]*shardState{
			"c0-": {target: &querypb.Target{Keyspace: keyspace, Shard: "c0-"}},
		},
	}

	testCases := []struct {
		name string
		vs   *vschemapb.SrvVSchema
		// deniedShards is which of the keyspace's shards deny table t1 when
		// getMoveTablesStatus runs.
		deniedShards []string
		// deniedTables, when set, replaces deniedShards: each shard's PRIMARY
		// denied tables, in the order the shard record lists them.
		deniedTables map[string][]string
		wantType     MoveTablesType
		wantState    MoveTablesStatus
		// wantNoScan marks a case that must exit the gate before reading any
		// shard record.
		wantNoScan bool
		// wantLog, if set, is the msg of an INFO record that must be logged
		// with wantLogAttrs.
		wantLog      string
		wantLogAttrs map[string]any
		// wantNoLog, if set, is the msg of a record that must not be logged.
		wantNoLog string
	}{
		{
			// Also the shape of a --no-routing-rules workflow between Create
			// and its first traffic switch: setupInitialDeniedTables has
			// denied the tables on the target shards, but no rule names the
			// keyspace. It is deliberately not reported, and must not cost a
			// scan; the case below pins that the switch itself is detected.
			name:         "no routing rules",
			vs:           &vschemapb.SrvVSchema{},
			deniedShards: shards,
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
			wantNoScan:   true,
		},
		{
			name: "table routing rules referencing only unrelated keyspaces",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "other.t1", ToTables: []string{"othertarget.t1"}},
						{FromTable: "t1", ToTables: []string{"othertarget.t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
			wantNoScan:   true,
		},
		{
			name: "shard routing rules referencing only unrelated keyspaces",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "othertarget", Shard: "-80"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
			wantNoScan:   true,
		},
		{
			// The rule set MoveTables creates while writes still route to the
			// source: unqualified and keyspace-qualified rules all point at
			// the source keyspace.
			name: "regular MoveTables before switching writes",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "target.t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"source.t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// After SwitchWrites the rules point at the target keyspace; the
			// source keyspace is still referenced by the qualified from-table.
			// This is also what bounds the --no-routing-rules window: that
			// flag is create-time only and the traffic switcher never consults
			// it, so a workflow created with it reaches exactly this rule
			// shape at SwitchWrites and is reported from then on.
			name: "regular MoveTables after switching writes",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"target.t1"}},
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
			wantLog:      "getMoveTablesStatus: declaring regular move tables",
			wantLogAttrs: map[string]any{"keyspace": "source", "state": "{Type: Regular, State: Switched}"},
		},
		{
			// The switched rule set again, with a primary keyspace routing rule
			// an operator applied by hand that routes the source keyspace to
			// itself. A self route changes no routing (findRoutedKeyspace returns
			// the keyspace unchanged and the table rules still apply) and an
			// ordinary SwitchWrites never touches it, so it must not stop the
			// table rules from reporting the writes as switched.
			name: "regular MoveTables after switching writes with a manual self-routing keyspace rule",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"target.t1"}},
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
					},
				},
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "source"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// SwitchWrites for a shard-by-shard migration of -80 writes the
			// source.-80 -> target shard rule (changeWriteRoute), so writes to
			// the tables denied on -80 go to the target: that shard has
			// switched. 80- has no rule that routes its denied table anywhere,
			// so it says nothing about a MoveTables.
			name: "shard-by-shard MoveTables with a rule for a denied shard",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesShardByShard,
			wantState:    MoveTablesSwitched,
		},
		{
			// The only denied shard (-80) has no rule that routes its denied
			// table -- the remaining rule is for 80-, which is not denied -- so
			// no MoveTables state can be inferred from it. That 80- rule is
			// still what keeps the keyspace referenced: the gate sees any rule
			// naming the keyspace, not just rules for its denied shards.
			name: "shard-by-shard MoveTables with no rule for the denied shard",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "80-"},
					},
				},
			},
			deniedShards: []string{"-80"},
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
		},
		{
			// The create-time shape of a shard-by-shard migration
			// (createDefaultShardRoutingRules): rules are keyed by the target
			// keyspace and route back to the source, and setupInitialDeniedTables
			// is skipped for a partial migration, so the source has no denied
			// tables for a scan to find. With no table rules, it is referenced
			// only as a rule's to-keyspace and must exit the gate without
			// reading its shards.
			name: "shard-by-shard MoveTables create-time reverse rules",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "-80"},
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
					},
				},
			},
			deniedShards: nil,
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
			wantNoScan:   true,
		},
		{
			// A multi-tenant migration routes whole keyspaces and writes no
			// table rule, but stopSourceWrites still denies the tables on the
			// source shards. Once SwitchWrites points the source's primary
			// rule at the target, writes are switched: without recognizing
			// that rule the keyspace exits the gate as MoveTablesNone and
			// vtgate keeps buffering until the failover timeout.
			name: "multi-tenant MoveTables after switching writes",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target"},
						{FromKeyspace: "source@replica", ToKeyspace: "target"},
						{FromKeyspace: "source@rdonly", ToKeyspace: "target"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
			wantLog:      "getMoveTablesStatus: MoveTables writes switched by a keyspace routing rule",
			wantLogAttrs: map[string]any{"keyspace": "source", "routed_to": "target"},
		},
		{
			// What setupInitialRoutingRules actually writes at Create: a self
			// route for every tablet type. The denied tables are on the target
			// at this point, so the scan finds none here and reports nothing.
			name: "multi-tenant MoveTables at create",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "source"},
						{FromKeyspace: "source@replica", ToKeyspace: "source"},
						{FromKeyspace: "source@rdonly", ToKeyspace: "source"},
					},
				},
			},
			deniedShards: nil,
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
		},
		{
			// The window inside SwitchWrites: stopSourceWrites has denied the
			// tables on the source, but changeWriteRoute has not repointed the
			// rule yet, so it still routes the keyspace to itself. A
			// SrvVSchema update landing here must report the migration as
			// switching rather than concluding nothing is going on, or vtgate
			// stops buffering while the source is already refusing writes.
			name: "multi-tenant MoveTables while switching writes",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "source"},
						{FromKeyspace: "source@replica", ToKeyspace: "target"},
						{FromKeyspace: "source@rdonly", ToKeyspace: "target"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// The same in-flight shape with the rules listed the other way
			// round, tablet-type routes first: buildKeyspaceRoutingRules emits
			// the rules from a map, so nothing fixes their order, and
			// primaryKeyspaceRoute takes the first rule whose source is the
			// keyspace. That is only right because the workflow package keys
			// the replica and rdonly routes as source@replica and source@rdonly
			// (tabletTypeSuffixes), which never equal the keyspace; this pins
			// the exact match so a prefix match or a split on "@" cannot pick
			// up the target of a switched read route instead.
			name: "multi-tenant MoveTables while switching writes with the tablet-type rules listed first",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source@replica", ToKeyspace: "target"},
						{FromKeyspace: "source@rdonly", ToKeyspace: "target"},
						{FromKeyspace: "source", ToKeyspace: "source"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// Stale shard routing rules of some other keyspace -- a completed
			// shard-by-shard migration leaves its source's rules in place --
			// must not capture a multi-tenant source mid-switch as
			// shard-by-shard, which would report it switched while its writes
			// are still denied. The classification is scoped to rules naming
			// this keyspace, and the keyspace route decides first.
			name: "multi-tenant MoveTables while switching writes with stale shard rules of another keyspace",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "source"},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "othertarget", Shard: "-80"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			name: "multi-tenant MoveTables after switching writes with stale shard rules of another keyspace",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target"},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "othertarget", Shard: "-80"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// A stale rule of this very keyspace, left by an earlier completed
			// shard-by-shard migration of it, would otherwise hold a switched
			// multi-tenant source at Switching indefinitely: the rule's key
			// matches a denied shard. The keyspace route takes precedence.
			name: "multi-tenant MoveTables after switching writes with stale shard rules of this keyspace",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target"},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "oldtarget", Shard: "-80"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// The same scoping protects a regular MoveTables: another
			// keyspace's stale shard rules used to turn it into ShardByShard
			// and skip the table-rule check that reports it switched.
			name: "regular MoveTables after switching writes with stale shard rules of another keyspace",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"target.t1"}},
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "othertarget", Shard: "-80"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// UpdateDeniedTables appends a workflow's tables after the ones
			// already denied, so a table no workflow owns (left by an earlier
			// operation, or set with SetShardTabletControl) comes first. It
			// has no routing rule, so it must not decide the state: the
			// workflow's table has switched (#22416).
			name: "regular MoveTables after switching writes with an unowned denied table listed first",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"target.t1"}},
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"junk", "t1"}, "80-": {"junk", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// Only a table no workflow owns is denied, while a MoveTables of
			// another table is created: nothing routes the denied table, so
			// no MoveTables is reported and the keyspace's events are not
			// held back (#22416).
			name: "only an unowned denied table while another table's MoveTables is created",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "target.t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"source.t1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"junk"}},
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
		},
		{
			// Workflow A has switched writes for a1 but is not complete, so
			// a1 is still denied, ahead of t1, which workflow B is switching.
			// B's writes still route to the source, so the keyspace is still
			// switching (#22416).
			name: "a switched workflow's table listed before a table still switching",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "a1", ToTables: []string{"targeta.a1"}},
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"source.t1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}, "80-": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
			wantLog:      "getMoveTablesStatus: declaring regular move tables",
			wantLogAttrs: map[string]any{"keyspace": "source", "switching_table": "t1"},
		},
		{
			// The keyspace-qualified rule decides before the unqualified one,
			// which can belong to a same-named table of another keyspace.
			name: "keyspace-qualified table rule decides before the unqualified one",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"other.t1"}},
						{FromTable: "source.t1", ToTables: []string{"source.t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// ReverseTraffic with this keyspace as the forward target: it
			// denies t1 here before changeWriteRoute runs, and the forward
			// switch deleted this keyspace's own qualified rule, so the
			// rules that name this keyspace's table as their target decide.
			name: "regular MoveTables while reversing writes",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "other.t1", ToTables: []string{"source.t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// The same reverse window when another keyspace's workflow of a
			// same-named table owns the unqualified rule. The forward
			// source's other.t1 -> source.t1 rule still sends writes here.
			name: "regular MoveTables while reversing writes with another workflow's unqualified rule",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"elsewhere.t1"}},
						{FromTable: "other.t1", ToTables: []string{"source.t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// A keyspace route away decides the table rules, but a shard
			// rule of the keyspace it routes to still applies after it, as in
			// vtgate: here it sends -80's writes back, so the keyspace has
			// not switched and the keyspace-route log must not say it has.
			name: "keyspace route away with a shard rule routing a shard back",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target"},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "-80"},
					},
				},
			},
			deniedShards: []string{"-80"},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
			wantNoLog:    "getMoveTablesStatus: MoveTables writes switched by a keyspace routing rule",
		},
		{
			// Shard-by-shard with one workflow per shard: completing an
			// earlier shard's workflow deleted the table rules all of them
			// share (deleteRoutingRules), -80 has switched and 80- is inside
			// SwitchWrites. The create-time target.80- -> source rule still
			// sends 80-'s writes here.
			name: "shard-by-shard MoveTables switching a shard after a sibling workflow completed",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesShardByShard,
			wantState:    MoveTablesSwitching,
		},
		{
			// A MoveTables into this keyspace created with --no-routing-rules
			// denies t1 here, and SwitchTraffic for replica and rdonly then
			// writes only read rules. No write is routed here, so the denied
			// table says nothing about a switch of writes.
			name: "only read routing rules for a denied table",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1@replica", ToTables: []string{"source.t1"}},
						{FromTable: "other.t1@replica", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1@replica", ToTables: []string{"source.t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
		},
		{
			// Shard routing rules apply after the keyspace route, as in
			// vtgate (FindRoutedShard): under a self route, this keyspace's
			// own shard rules send every denied shard's writes elsewhere.
			name: "multi-tenant MoveTables while switching writes with this keyspace's shard rules",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "source"},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "other", Shard: "-80"},
						{FromKeyspace: "source", ToKeyspace: "other", Shard: "80-"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// A rule whose target names no keyspace says nothing about
			// where the write lands, so the table is skipped.
			name: "table rule without a keyspace-qualified target",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.t1", ToTables: []string{"t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesNone,
			wantState:    MoveTablesUnknown,
		},
		{
			// Known limit: under a keyspace self route a multi-tenant
			// migration's tables have no table rule, so a denied table no
			// workflow owns can't be told apart from them and keeps the
			// keyspace switching, as on main.
			name: "multi-tenant MoveTables at create with an unowned denied table",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "source"},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"junk"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// Shard-by-shard SwitchWrites for -80 has denied t1 there, but
			// changeWriteRoute has not replaced the create-time
			// target.-80 -> source rule yet, and the table rules Create
			// wrote route to the source.
			name: "shard-by-shard MoveTables while switching writes",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"source.t1"}},
						{FromTable: "target.t1", ToTables: []string{"source.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "-80"},
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
					},
				},
			},
			deniedShards: []string{"-80"},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// After shard-by-shard SwitchWrites for -80: the source.-80 ->
			// target rule sends writes for -80 to the target although the
			// table rules still route to the source (#22417).
			name: "shard-by-shard MoveTables after switching writes",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"source.t1"}},
						{FromTable: "target.t1", ToTables: []string{"source.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
					},
				},
			},
			deniedShards: []string{"-80"},
			wantType:     MoveTablesShardByShard,
			wantState:    MoveTablesSwitched,
		},
		{
			// -80 has switched, and SwitchWrites for 80- has denied t1 there
			// but not yet replaced its target.80- -> source rule.
			name: "shard-by-shard MoveTables switching a second shard",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"source.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesShardByShard,
			wantState:    MoveTablesSwitching,
		},
		{
			// ReverseTraffic of a shard-by-shard migration into this keyspace
			// (as the forward target) has denied t1 on -80 here. The table
			// rules route to the forward source, whose other.-80 -> source
			// rule still sends the writes back here.
			name: "shard-by-shard MoveTables while reversing writes",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"other.t1"}},
						{FromTable: "source.t1", ToTables: []string{"other.t1"}},
						{FromTable: "other.t1", ToTables: []string{"other.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "source", Shard: "-80"},
					},
				},
			},
			deniedShards: []string{"-80"},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// A completed shard-by-shard migration into this keyspace left
			// its other.-80 -> source rule behind. A later regular MoveTables
			// out of this keyspace has switched t1: the table rule sends its
			// writes to the new target, and no shard rule of that keyspace
			// sends them back.
			name: "regular MoveTables after switching writes with a stale shard rule into this keyspace",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"target.t1"}},
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "source", Shard: "-80"},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			deniedTables := tc.deniedTables
			if deniedTables == nil {
				deniedTables = make(map[string][]string, len(tc.deniedShards))
				for _, shard := range tc.deniedShards {
					deniedTables[shard] = []string{"t1"}
				}
			}
			setDeniedTables(t, deniedTables)

			logs := logtest.Capture(t, slog.LevelInfo)
			state, err := kss.getMoveTablesStatus(tc.vs)
			require.NoError(t, err)
			require.NotNil(t, state)
			require.Equal(t, tc.wantType, state.Typ, "unexpected MoveTables type %s", state)
			require.Equal(t, tc.wantState, state.State, "unexpected MoveTables state %s", state)
			if tc.wantLog != "" {
				record := logs.Record(t, tc.wantLog)
				assert.Equal(t, "INFO", record["level"])
				for key, want := range tc.wantLogAttrs {
					assert.Equal(t, want, record[key], key)
				}
			}

			if tc.wantNoLog != "" {
				for _, record := range logs.Records(t) {
					assert.NotEqual(t, tc.wantNoLog, record["msg"])
				}
			}

			if tc.wantNoScan {
				// Reading a shard record here fails, so this only succeeds if
				// the gate returned before the scan.
				state, err := unscannedKss.getMoveTablesStatus(tc.vs)
				require.NoError(t, err, "the gate read shard records for a keyspace no routing rule references")
				require.NotNil(t, state)
				require.Equal(t, MoveTablesNone, state.Typ, "unexpected MoveTables type %s", state)
			}
		})
	}
}

func TestRulesReferenceKeyspace(t *testing.T) {
	testCases := []struct {
		name string
		vs   *vschemapb.SrvVSchema
		want bool
	}{
		{
			name: "empty vschema",
			vs:   &vschemapb.SrvVSchema{},
			want: false,
		},
		{
			name: "keyspace referenced by a to-table",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
					},
				},
			},
			want: true,
		},
		{
			name: "keyspace referenced by a qualified from-table",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
					},
				},
			},
			want: true,
		},
		{
			name: "keyspace referenced by a from-table with a tablet type suffix",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.t1@replica", ToTables: []string{"target.t1"}},
					},
				},
			},
			want: true,
		},
		{
			name: "keyspace name is a prefix of the referenced keyspace",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source2.t1", ToTables: []string{"source2ndtarget.t1"}},
					},
				},
			},
			want: false,
		},
		{
			name: "unqualified table named like the keyspace",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source", ToTables: []string{"other.source"}},
					},
				},
			},
			want: false,
		},
		{
			name: "keyspace is the source of a shard routing rule",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
					},
				},
			},
			want: true,
		},
		{
			// The keyspace a shard rule routes to never holds denied tables:
			// at Create the partial migration has none, and after a switch
			// they sit on the rule's source. While a reverse switch denies
			// them on it, the table rules Create wrote still name it.
			// Admitting it would only scan.
			name: "keyspace is the target of a shard routing rule",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "source", Shard: "-80"},
					},
				},
			},
			want: false,
		},
		{
			name: "shard routing rule between unrelated keyspaces",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "othertarget", Shard: "-80"},
					},
				},
			},
			want: false,
		},
		{
			// The self route setupInitialRoutingRules writes at Create. It has
			// to be admitted too: stopSourceWrites denies the source's tables
			// before changeWriteRoute repoints this rule, so the window in
			// between has denied tables while the rule still points here.
			name: "keyspace is the source of a self-routing primary keyspace rule",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "source"},
					},
				},
			},
			want: true,
		},
		{
			// A multi-tenant SwitchWrites points the source keyspace's primary
			// rule at the target, and the source keeps the denied tables that
			// stopSourceWrites added, so the source must still be scanned.
			name: "keyspace is the source of a primary keyspace routing rule",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target"},
					},
				},
			},
			want: true,
		},
		{
			// The target of that rule has no denied tables of its own, so
			// admitting it would reintroduce the scan this gate avoids.
			name: "keyspace is the target of a primary keyspace routing rule",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "source"},
					},
				},
			},
			want: false,
		},
		{
			// Only the primary rule matters: the ones for the other tablet
			// types carry a suffix in their from-keyspace.
			name: "keyspace is the source of a replica keyspace routing rule",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "source@replica", ToKeyspace: "target"},
					},
				},
			},
			want: false,
		},
		{
			name: "keyspace routing rule between unrelated keyspaces",
			vs: &vschemapb.SrvVSchema{
				KeyspaceRoutingRules: &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "othertarget"},
					},
				},
			},
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, rulesReferenceKeyspace(tc.vs, "source"))
		})
	}
}

type fakeTopoServer struct{}

// GetTopoServer returns the full topo.Server instance.
func (f *fakeTopoServer) GetTopoServer() (*topo.Server, error) {
	return nil, nil
}

// GetSrvKeyspaceNames returns the list of keyspaces served in
// the provided cell.
func (f *fakeTopoServer) GetSrvKeyspaceNames(ctx context.Context, cell string, staleOK bool) ([]string, error) {
	return []string{"ks1"}, nil
}

// GetSrvKeyspace returns the SrvKeyspace for a cell/keyspace.
func (f *fakeTopoServer) GetSrvKeyspace(ctx context.Context, cell, keyspace string) (*topodatapb.SrvKeyspace, error) {
	zeroHexBytes, _ := hex.DecodeString("")
	eightyHexBytes, _ := hex.DecodeString("80")
	ks := &topodatapb.SrvKeyspace{
		Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
			{
				ServedType: topodatapb.TabletType_PRIMARY,
				ShardReferences: []*topodatapb.ShardReference{
					{Name: "-80", KeyRange: &topodatapb.KeyRange{Start: zeroHexBytes, End: eightyHexBytes}},
					{Name: "80-", KeyRange: &topodatapb.KeyRange{Start: eightyHexBytes, End: zeroHexBytes}},
				},
			},
		},
	}
	return ks, nil
}

// GetSrvVSchema returns the SrvVSchema for a cell.
func (f *fakeTopoServer) GetSrvVSchema(ctx context.Context, cell string) (*vschemapb.SrvVSchema, error) {
	vs := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"ks1": {
				Sharded: true,
			},
		},
		RoutingRules: &vschemapb.RoutingRules{
			Rules: []*vschemapb.RoutingRule{
				{
					FromTable: "db1.t1",
					ToTables:  []string{"db1.t1"},
				},
			},
		},
	}
	return vs, nil
}

func (f *fakeTopoServer) WatchSrvKeyspace(ctx context.Context, cell, keyspace string, callback func(*topodatapb.SrvKeyspace, error) bool) {
	ks, err := f.GetSrvKeyspace(ctx, cell, keyspace)
	callback(ks, err)
}

// WatchSrvVSchema starts watching the SrvVSchema object for
// the provided cell.  It will call the callback when
// a new value or an error occurs.
func (f *fakeTopoServer) WatchSrvVSchema(ctx context.Context, cell string, callback func(*vschemapb.SrvVSchema, error) bool) {
	sv, err := f.GetSrvVSchema(ctx, cell)
	callback(sv, err)
}

// fakeMissingKeyspaceTopoServer is a fakeTopoServer whose WatchSrvKeyspace
// returns NoNode for keyspaces in the missing set, simulating a keyspace
// that exists in the cluster but has no SrvKeyspace in the local cell.
// It also counts how many times each Watch is invoked so tests can assert
// the negative cache and the SrvVSchema-skip behavior in
// KeyspaceEventWatcher.
type fakeMissingKeyspaceTopoServer struct {
	fakeTopoServer
	missing               map[string]struct{}
	watchSrvKeyspaceCalls atomic.Int64
	watchSrvVSchemaCalls  atomic.Int64
}

func (f *fakeMissingKeyspaceTopoServer) WatchSrvKeyspace(ctx context.Context, cell, keyspace string, callback func(*topodatapb.SrvKeyspace, error) bool) {
	f.watchSrvKeyspaceCalls.Add(1)
	if _, ok := f.missing[keyspace]; ok {
		callback(nil, topo.NewError(topo.NoNode, keyspace))
		return
	}
	f.fakeTopoServer.WatchSrvKeyspace(ctx, cell, keyspace, callback)
}

func (f *fakeMissingKeyspaceTopoServer) WatchSrvVSchema(ctx context.Context, cell string, callback func(*vschemapb.SrvVSchema, error) bool) {
	f.watchSrvVSchemaCalls.Add(1)
	f.fakeTopoServer.WatchSrvVSchema(ctx, cell, callback)
}

// TestKeyspaceEventWatcherMissingKeyspaceCache verifies that healthchecks for
// a keyspace whose SrvKeyspace does not exist in the local cell don't allocate
// a new keyspaceState (and don't register a SrvVSchema listener) on every
// event. Without the negative cache and the SrvVSchema-skip, this path used
// to fire on every healthcheck event and pin orphan keyspaceStates in the
// SrvVSchema watcher's listeners slice (onSrvVSchema always returns true,
// so the listener was never reaped).
func TestKeyspaceEventWatcherMissingKeyspaceCache(t *testing.T) {
	cell := "cell1"
	missing := "missing-keyspace"

	sts := &fakeMissingKeyspaceTopoServer{
		missing: map[string]struct{}{missing: {}},
	}
	hc := NewFakeHealthCheck(make(chan *TabletHealth))
	t.Cleanup(func() { hc.Close() })

	kew := &KeyspaceEventWatcher{
		hc:               hc,
		ts:               sts,
		localCell:        cell,
		keyspaces:        make(map[string]*keyspaceState),
		missingKeyspaces: make(map[string]time.Time),
		subs:             make(map[chan *KeyspaceEvent]struct{}),
	}

	const lookups = 100
	for range lookups {
		require.Nil(t, kew.getKeyspaceStatus(t.Context(), missing),
			"getKeyspaceStatus must return nil for a keyspace missing from localCell")
	}

	assert.Equal(t, int64(1), sts.watchSrvKeyspaceCalls.Load(),
		"WatchSrvKeyspace should be called at most once within missingKeyspaceTTL — the negative cache should short-circuit subsequent lookups")
	assert.Equal(t, int64(0), sts.watchSrvVSchemaCalls.Load(),
		"WatchSrvVSchema must never be called when SrvKeyspace returns NoNode synchronously — otherwise onSrvVSchema (always returning true) pins an orphan keyspaceState in the listeners slice")

	// Force expiry of the negative cache and confirm exactly one re-allocation.
	kew.mu.Lock()
	for k := range kew.missingKeyspaces {
		kew.missingKeyspaces[k] = time.Now().Add(-2 * missingKeyspaceTTL)
	}
	kew.mu.Unlock()

	require.Nil(t, kew.getKeyspaceStatus(t.Context(), missing))
	assert.Equal(t, int64(2), sts.watchSrvKeyspaceCalls.Load(),
		"after the negative-cache TTL elapses, the next lookup should re-probe SrvKeyspace exactly once")
	assert.Equal(t, int64(0), sts.watchSrvVSchemaCalls.Load(),
		"WatchSrvVSchema must still not be called after re-probing a missing keyspace")
}

// TestOnSrvVSchemaUnregistersAfterDelete covers the async-deletion path: a
// keyspace exists in localCell when newKeyspaceState registers onSrvVSchema,
// then later disappears. onSrvKeyspace marks the state deleted and returns
// false (reaping itself), but onSrvVSchema must also return false on its next
// invocation — for every payload shape, including the nil "server shutting
// down" case. Otherwise the resilient SrvVSchema watcher keeps the closure
// (and the orphan keyspaceState it captures) in its listeners slice forever
// and re-runs the callback's work on every SrvVSchema update.
func TestOnSrvVSchemaUnregistersAfterDelete(t *testing.T) {
	cases := []struct {
		name string
		vs   *vschemapb.SrvVSchema
		err  error
	}{
		{"non-nil payload", &vschemapb.SrvVSchema{}, nil},
		{"nil payload (server shutdown)", nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kss := &keyspaceState{
				keyspace: "ks1",
				shards:   make(map[string]*shardState),
			}

			// Simulate the async deletion: SrvKeyspace returns NoNode for localCell.
			require.False(t, kss.onSrvKeyspace(nil, topo.NewError(topo.NoNode, "ks1")),
				"onSrvKeyspace must return false on NoNode so the SrvKeyspace watcher reaps it")
			require.True(t, kss.isDeleted())

			// The next SrvVSchema update must reap the orphan listener
			// regardless of payload shape.
			require.False(t, kss.onSrvVSchema(tc.vs, tc.err),
				"onSrvVSchema must return false once the keyspace is deleted, otherwise the listener pins an orphan keyspaceState")
		})
	}
}

// TestMoveTablesBufferingLifecycle drives a KeyspaceEventWatcher through the
// buffering of a MoveTables switch of writes: MarkShardMoveTablesSwitching
// starts it, and only a SrvVSchema update that shows the switch or its cancel,
// a read of the marked shard (when the mark starts, and on each serving health
// update of its primary) that finds no switch, or the mark's expiry ends it.
func TestMoveTablesBufferingLifecycle(t *testing.T) {
	t.Run("health update during the switch doesn't release", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		l.healthUpdate(t, "-80")
		l.requireNoEvent(t, "a serving health update from the source primary")
	})

	t.Run("health update after a cancel releases", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		// cancelMigration allows the writes on the source again, with no
		// SrvVSchema update.
		l.deny(t, "-80")
		l.requireNoEvent(t, "the cancel's revert, before a health update")
		l.healthUpdate(t, "-80")
		ev := l.requireEvent(t, "a health update after the cancel's revert")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("health update of another shard doesn't read the marked one", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		l.deny(t, "-80")
		l.primary(t, "80-", 2, true, 10)
		l.requireNoEvent(t, "a health update from a shard with no mark")
	})

	t.Run("switched SrvVSchema releases without a health update", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		l.switched()
		ev := l.requireEvent(t, "switched SrvVSchema")
		assert.Equal(t, MoveTablesSwitched, ev.MoveTablesState.State)
	})

	t.Run("SrvVSchema update after a cancel releases", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		l.deny(t, "-80")
		l.unswitched()
		ev := l.requireEvent(t, "cancelled switch")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("stale error releases after the read", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.deny(t, "-80", "t1")
		l.switched()
		l.requireEvent(t, "switched SrvVSchema")
		l.mark(t, "-80")
		ev := l.requireEvent(t, "a mark whose shard has switched")
		assert.Equal(t, MoveTablesSwitched, ev.MoveTablesState.State)
		// The release forgot -80's mark and its hold, so the next buffering
		// is decided by its own shard alone.
		assert.True(t, l.deadline().IsZero())
		l.deny(t, "80-", "junk")
		l.mark(t, "80-")
		ev = l.requireEvent(t, "a later mark whose shard denies only an unowned table")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("unowned denied table releases after the read", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.unswitched()
		l.deny(t, "-80", "junk")
		l.mark(t, "-80")
		ev := l.requireEvent(t, "a mark whose shard denies only an unowned table")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("a shard with no verdict doesn't release another still switching", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.unswitched()
		l.deny(t, "-80", "t1")
		l.deny(t, "80-", "junk")
		l.mark(t, "-80")
		deadline := l.deadline()
		l.mark(t, "80-")
		l.requireNoEvent(t, "80- has no verdict while -80 is switching")
		assert.Equal(t, deadline, l.deadline(), "a later mark doesn't extend the hold")
		l.switched()
		ev := l.requireEvent(t, "switched SrvVSchema")
		assert.Equal(t, MoveTablesSwitched, ev.MoveTablesState.State)
	})

	t.Run("a switched shard doesn't release another still switching", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		// -80 has switched its writes shard by shard, and 80- is switching.
		l.apply(l.unswitchedRules(), []*vschemapb.ShardRoutingRule{
			{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
			{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
		})
		l.deny(t, "-80", "t1")
		l.deny(t, "80-", "t1")
		l.mark(t, "80-")
		l.mark(t, "-80")
		l.requireNoEvent(t, "-80 has switched while 80- is switching")
		l.apply(l.unswitchedRules(), []*vschemapb.ShardRoutingRule{
			{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
			{FromKeyspace: "source", ToKeyspace: "target", Shard: "80-"},
		})
		ev := l.requireEvent(t, "80-'s shard rule switched")
		assert.Equal(t, MoveTablesSwitched, ev.MoveTablesState.State)
	})

	t.Run("a mark doesn't overrule a SrvVSchema that found the switch", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		// An unrelated SrvVSchema update inside the switch classifies every
		// shard and finds -80 switching.
		l.unswitched()
		l.deny(t, "80-", "junk")
		l.mark(t, "80-")
		l.requireNoEvent(t, "80- has no verdict while the SrvVSchema found -80 switching")
		// Once the hold expires and is released, a later mark no longer
		// counts the SrvVSchema's finding.
		l.kss.mu.Lock()
		l.kss.markDeadline = time.Now().Add(-time.Second)
		l.kss.mu.Unlock()
		l.primary(t, "-80", 1, true, 10)
		l.requireEvent(t, "a health update after the marks expired")
		l.mark(t, "80-")
		ev := l.requireEvent(t, "a later mark whose shard denies only an unowned table")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("a late read of an earlier mark on the same shard is dropped", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		first := l.generation("-80")
		l.kss.mu.Lock()
		l.kss.markDeadline = time.Now().Add(-time.Second)
		l.kss.mu.Unlock()
		l.primary(t, "-80", 1, true, 10)
		l.requireEvent(t, "a health update after the mark expired")
		l.mark(t, "-80")
		// The first mark's read was slower than its hold.
		l.kss.applyMarkVerdict("-80", first, l.undenied())
		l.requireNoEvent(t, "the first mark's read returning after the second mark")
	})

	t.Run("a read after a failed SrvVSchema classification applies", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		logs := logtest.Capture(t, slog.LevelWarn)
		l.unswitched()
		require.NoError(t, l.ts.DeleteShard(t.Context(), "source", "-80"))
		require.True(t, l.kew.MarkShardMoveTablesSwitching(t.Context(), "source", "-80", time.Minute))
		logs.Wait(t, "MarkShardMoveTablesSwitching: failed to read the marked shard")
		// This classification fails on the missing shard record, so it
		// replaces neither the mark nor its state.
		l.unswitched()
		l.requireNoEvent(t, "a SrvVSchema update that failed to classify")
		l.kss.applyMarkVerdict("-80", l.generation("-80"), l.undenied())
		ev := l.requireEvent(t, "the mark's read with the current rules")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("expired marks don't hold a later mark", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		l.kss.mu.Lock()
		l.kss.markDeadline = time.Now().Add(-time.Second)
		l.kss.mu.Unlock()
		l.deny(t, "80-", "junk")
		l.mark(t, "80-")
		ev := l.requireEvent(t, "a mark whose shard denies only an unowned table")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("SrvVSchema update after a cancel the last one found switching releases", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.deny(t, "-80", "t1")
		l.unswitched()
		l.requireNoEvent(t, "the SrvVSchema found -80 switching")
		l.deny(t, "-80")
		l.unswitched()
		ev := l.requireEvent(t, "cancelled switch")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("mark expires", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		generation := l.generation("-80")
		l.kss.mu.Lock()
		l.kss.markDeadline = time.Now().Add(-time.Second)
		l.kss.mu.Unlock()
		l.primary(t, "-80", 1, true, 10)
		l.requireEvent(t, "a health update after the mark expired")
		// A read still in flight when the expired mark was released finds
		// its mark gone.
		l.kss.applyMarkVerdict("-80", generation, l.undenied())
		// The release forgot -80's mark, so the next buffering is decided
		// by its own shard alone.
		l.deny(t, "80-", "junk")
		l.mark(t, "80-")
		ev := l.requireEvent(t, "a later mark whose shard denies only an unowned table")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("SrvVSchema update replaces the mark's expiring state", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		l.unswitched()
		l.kss.mu.Lock()
		defer l.kss.mu.Unlock()
		assert.Equal(t, MoveTablesSwitching, l.kss.moveTablesState.State)
		assert.False(t, l.kss.markExpiredLocked())
		assert.True(t, l.kss.markDeadline.IsZero(), "a SrvVSchema classification doesn't expire")
		assert.Empty(t, l.kss.marks)
	})

	t.Run("failed read keeps buffering", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		logs := logtest.Capture(t, slog.LevelWarn)
		l.unswitched()
		require.NoError(t, l.ts.DeleteShard(t.Context(), "source", "-80"))
		require.True(t, l.kew.MarkShardMoveTablesSwitching(t.Context(), "source", "-80", time.Minute))
		logs.Wait(t, "MarkShardMoveTablesSwitching: failed to read the marked shard")
		l.waitForRead(t, "-80")
		reads := l.topo.reads.Load()
		l.healthUpdate(t, "-80")
		assert.Equal(t, reads+1, l.topo.reads.Load(), "the health update read the shard again")
		l.requireNoEvent(t, "a health update while the mark's reads fail")
	})

	t.Run("health updates read a held shard one read at a time", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		reads := l.topo.reads.Load()
		gate := make(chan struct{})
		l.topo.gate = gate
		for range 3 {
			l.deliver("-80", 1, true, 10)
		}
		require.Eventually(t, func() bool {
			return l.topo.reads.Load() == reads+1
		}, 30*time.Second, time.Millisecond, "the first health update didn't read the shard")
		assert.Never(t, func() bool {
			return l.topo.reads.Load() > reads+1
		}, 100*time.Millisecond, time.Millisecond, "a health update read the shard while a read was in flight")
		close(gate)
		l.waitForRead(t, "-80")
		l.requireNoEvent(t, "health updates during the switch")
	})

	t.Run("health updates don't read a shard that isn't switching", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.unswitched()
		l.deny(t, "-80", "t1")
		l.deny(t, "80-", "junk")
		l.mark(t, "-80")
		l.mark(t, "80-")
		reads := l.topo.reads.Load()
		l.healthUpdate(t, "80-")
		assert.Equal(t, reads, l.topo.reads.Load(), "a health update read a shard with no switch")
		l.requireNoEvent(t, "80- has no verdict while -80 is switching")
	})

	t.Run("a not-serving health update doesn't read", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		reads := l.topo.reads.Load()
		l.primary(t, "-80", 1, false, 10)
		assert.Equal(t, reads, l.topo.reads.Load(), "a not-serving health update read the shard")
	})

	t.Run("health updates don't read once the hold has expired", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		// 80- has no serving primary, so the expired hold isn't released.
		l.primary(t, "80-", 2, false, 10)
		l.kss.mu.Lock()
		l.kss.markDeadline = time.Now().Add(-time.Second)
		l.kss.mu.Unlock()
		reads := l.topo.reads.Load()
		l.healthUpdate(t, "-80")
		assert.Equal(t, reads, l.topo.reads.Load(), "a health update read a shard no longer held")
		l.requireNoEvent(t, "80- has no serving primary")
	})

	t.Run("health update retries a failed read", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		logs := logtest.Capture(t, slog.LevelWarn)
		l.unswitched()
		l.kew.ts = &fakeTopoServer{}
		require.True(t, l.kew.MarkShardMoveTablesSwitching(t.Context(), "source", "-80", time.Minute))
		logs.Wait(t, "MarkShardMoveTablesSwitching: failed to read the marked shard")
		l.waitForRead(t, "-80")
		l.kew.ts = l.topo
		l.healthUpdate(t, "-80")
		ev := l.requireEvent(t, "a health update whose read finds no denied table")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("reparent during MoveTables buffering", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		l.primary(t, "-80", 1, false, 10)
		l.switched()
		l.requireNoEvent(t, "switched while -80 has no serving primary")
		l.primary(t, "-80", 3, true, 20)
		ev := l.requireEvent(t, "the new primary serves")
		assert.Equal(t, MoveTablesSwitched, ev.MoveTablesState.State)
	})

	t.Run("reparent with an unowned denied table and an unrelated workflow", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.deny(t, "-80", "junk")
		l.unswitched()
		l.primary(t, "-80", 1, false, 10)
		l.primary(t, "-80", 3, true, 20)
		l.requireEvent(t, "the new primary serves")
	})

	t.Run("mark with no SrvVSchema", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.deny(t, "-80", "t1")
		l.mark(t, "-80")
		ev := l.requireEvent(t, "a mark with no routing rules to resolve")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})

	t.Run("keyspace deleted during read", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		l.startSwitch(t)
		l.kss.mu.Lock()
		l.kss.deleted = true
		l.kss.mu.Unlock()
		l.kss.applyMarkVerdict("-80", l.generation("-80"), l.undenied())
		l.requireNoEvent(t, "a read that returns after the keyspace was deleted")
	})

	t.Run("no topo server keeps buffering", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		logs := logtest.Capture(t, slog.LevelWarn)
		l.unswitched()
		// Test topo servers that serve no topo.Server, which gateway tests
		// use, return none.
		l.kew.ts = &fakeTopoServer{}
		require.True(t, l.kew.MarkShardMoveTablesSwitching(t.Context(), "source", "-80", time.Minute))
		logs.Wait(t, "MarkShardMoveTablesSwitching: failed to read the marked shard")
		l.requireNoEvent(t, "a mark whose read had no topo server")
	})

	t.Run("unknown shard", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		assert.False(t, l.kew.MarkShardMoveTablesSwitching(t.Context(), "source", "c0-", time.Minute))
		assert.True(t, l.kss.isConsistent())
	})

	t.Run("shard-by-shard switch releases on its shard rule", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		create := []*vschemapb.ShardRoutingRule{
			{FromKeyspace: "target", ToKeyspace: "source", Shard: "-80"},
			{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
		}
		l.apply(l.unswitchedRules(), create)
		l.deny(t, "-80", "t1")
		l.mark(t, "-80")
		l.primary(t, "-80", 1, true, 10)
		l.requireNoEvent(t, "a serving health update from the source primary")
		l.apply(l.unswitchedRules(), []*vschemapb.ShardRoutingRule{
			{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
			{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
		})
		ev := l.requireEvent(t, "-80's shard rule switched")
		assert.Equal(t, MoveTablesShardByShard, ev.MoveTablesState.Typ)
		assert.Equal(t, MoveTablesSwitched, ev.MoveTablesState.State)
	})

	t.Run("a shard-by-shard switch whose table rules are deleted keeps buffering", func(t *testing.T) {
		l := newMoveTablesLifecycle(t)
		create := []*vschemapb.ShardRoutingRule{
			{FromKeyspace: "target", ToKeyspace: "source", Shard: "-80"},
			{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
		}
		l.apply(l.unswitchedRules(), create)
		l.deny(t, "-80", "t1")
		l.mark(t, "-80")
		// The 80- workflow's Cancel deletes the table rules the workflows
		// share and its own shard rule, so no rule names the source as a
		// from-keyspace any more.
		l.apply(nil, create[:1])
		l.requireNoEvent(t, "a SrvVSchema update without the table rules while -80 is switching")
		l.deny(t, "-80")
		l.apply(nil, create[:1])
		ev := l.requireEvent(t, "cancelled switch")
		assert.Equal(t, MoveTablesNone, ev.MoveTablesState.Typ)
	})
}

// moveTablesLifecycle is the fixture of TestMoveTablesBufferingLifecycle: a
// watcher over a memorytopo keyspace "source" with shards -80 and 80-, both
// with a serving primary, and a subscription to its keyspace events.
type moveTablesLifecycle struct {
	ts     *topo.Server
	topo   *countingTopoServer
	kew    *KeyspaceEventWatcher
	kss    *keyspaceState
	events chan *KeyspaceEvent
}

func newMoveTablesLifecycle(t *testing.T) *moveTablesLifecycle {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	t.Cleanup(ts.Close)
	require.NoError(t, ts.CreateKeyspace(ctx, "source", &topodatapb.Keyspace{}))
	kss := &keyspaceState{
		keyspace:   "source",
		consistent: true,
		lastKeyspace: &topodatapb.SrvKeyspace{
			Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{{
				ServedType: topodatapb.TabletType_PRIMARY,
				ShardReferences: []*topodatapb.ShardReference{
					{Name: "-80"}, {Name: "80-"},
				},
			}},
		},
		shards: make(map[string]*shardState),
	}
	for i, shard := range []string{"-80", "80-"} {
		require.NoError(t, ts.CreateShard(ctx, "source", shard))
		kss.shards[shard] = &shardState{
			target: &querypb.Target{
				Keyspace: "source", Shard: shard, TabletType: topodatapb.TabletType_PRIMARY,
			},
			serving:              true,
			externallyReparented: 10,
			currentPrimary:       &topodatapb.TabletAlias{Cell: "zone1", Uid: uint32(i + 1)},
		}
	}
	counting := &countingTopoServer{}
	counting.ts = ts
	kew := &KeyspaceEventWatcher{
		ts:               counting,
		localCell:        "zone1",
		keyspaces:        map[string]*keyspaceState{"source": kss},
		missingKeyspaces: make(map[string]time.Time),
		subs:             make(map[chan *KeyspaceEvent]struct{}),
	}
	kss.kew = kew
	return &moveTablesLifecycle{
		ts: ts, topo: counting, kew: kew, kss: kss, events: kew.Subscribe(),
	}
}

// countingTopoServer serves a topo.Server and counts the shard reads that ask
// for it. While gate is set, they block until it is closed.
type countingTopoServer struct {
	realTopoBackedServer
	reads atomic.Int32
	gate  chan struct{}
}

func (c *countingTopoServer) GetTopoServer() (*topo.Server, error) {
	c.reads.Add(1)
	if c.gate != nil {
		<-c.gate
	}
	return c.ts, nil
}

// deny sets the PRIMARY denied tables of the shard without a SrvVSchema
// update, as stopSourceWrites does.
func (l *moveTablesLifecycle) deny(t *testing.T, shard string, tables ...string) {
	t.Helper()
	_, err := l.ts.UpdateShardFields(t.Context(), "source", shard, func(si *topo.ShardInfo) error {
		si.TabletControls = nil
		if len(tables) > 0 {
			si.TabletControls = []*topodatapb.Shard_TabletControl{{
				TabletType:   topodatapb.TabletType_PRIMARY,
				DeniedTables: tables,
			}}
		}
		return nil
	})
	require.NoError(t, err)
}

// apply delivers a SrvVSchema with the given rules, as the SrvVSchema watcher
// does, and returns it.
func (l *moveTablesLifecycle) apply(
	tables []*vschemapb.RoutingRule, shards []*vschemapb.ShardRoutingRule,
) *vschemapb.SrvVSchema {
	vs := &vschemapb.SrvVSchema{
		RoutingRules:      &vschemapb.RoutingRules{Rules: tables},
		ShardRoutingRules: &vschemapb.ShardRoutingRules{Rules: shards},
	}
	l.kss.onSrvVSchema(vs, nil)
	return vs
}

// unswitchedRules are MoveTables's table rules for t1 from Create until
// SwitchWrites.
func (l *moveTablesLifecycle) unswitchedRules() []*vschemapb.RoutingRule {
	return []*vschemapb.RoutingRule{
		{FromTable: "t1", ToTables: []string{"source.t1"}},
		{FromTable: "source.t1", ToTables: []string{"source.t1"}},
		{FromTable: "target.t1", ToTables: []string{"source.t1"}},
	}
}

// unswitched and switched deliver MoveTables's rules for t1 before and after
// SwitchWrites.
func (l *moveTablesLifecycle) unswitched() *vschemapb.SrvVSchema {
	return l.apply(l.unswitchedRules(), nil)
}

func (l *moveTablesLifecycle) switched() *vschemapb.SrvVSchema {
	return l.apply([]*vschemapb.RoutingRule{
		{FromTable: "t1", ToTables: []string{"target.t1"}},
		{FromTable: "source.t1", ToTables: []string{"target.t1"}},
	}, nil)
}

// startSwitch is SwitchWrites up to the first buffered write: the rules of
// Create, t1 denied on -80, and -80 marked.
func (l *moveTablesLifecycle) startSwitch(t *testing.T) {
	t.Helper()
	l.unswitched()
	l.deny(t, "-80", "t1")
	l.mark(t, "-80")
	l.requireNoEvent(t, "a mark whose shard is switching")
}

// generation returns the generation of the shard's mark.
func (l *moveTablesLifecycle) generation(shard string) uint64 {
	l.kss.mu.Lock()
	defer l.kss.mu.Unlock()
	return l.kss.marks[shard].generation
}

// deadline returns when the marks stop holding back keyspace events.
func (l *moveTablesLifecycle) deadline() time.Time {
	l.kss.mu.Lock()
	defer l.kss.mu.Unlock()
	return l.kss.markDeadline
}

// undenied is a record of -80 that denies no table, as a mark's read can
// return.
func (l *moveTablesLifecycle) undenied() *topo.ShardInfo {
	return topo.NewShardInfo("source", "-80", &topodatapb.Shard{}, nil)
}

// primary delivers a PRIMARY health update for the shard and waits until every
// read of a mark it started has finished.
func (l *moveTablesLifecycle) primary(
	t *testing.T, shard string, uid uint32, serving bool, termStart int64,
) {
	t.Helper()
	l.deliver(shard, uid, serving, termStart)
	for _, marked := range []string{"-80", "80-"} {
		l.waitForRead(t, marked)
	}
}

// deliver delivers a PRIMARY health update for the shard.
func (l *moveTablesLifecycle) deliver(shard string, uid uint32, serving bool, termStart int64) {
	l.kss.onHealthCheck(&TabletHealth{
		Tablet: &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: uid}},
		Target: &querypb.Target{
			Keyspace: "source", Shard: shard, TabletType: topodatapb.TabletType_PRIMARY,
		},
		Serving:              serving,
		PrimaryTermStartTime: termStart,
	})
}

// healthUpdate delivers a serving health update from the shard's primary and
// waits until any read of a mark it started has finished.
func (l *moveTablesLifecycle) healthUpdate(t *testing.T, shard string) {
	t.Helper()
	l.kss.mu.Lock()
	primary := l.kss.shards[shard].currentPrimary
	l.kss.mu.Unlock()
	l.primary(t, shard, primary.GetUid(), true, 10)
}

// waitForRead waits until no read of the shard's mark is in flight. A read
// applies its verdict and broadcasts any event under kss.mu, so both are done
// once this returns.
func (l *moveTablesLifecycle) waitForRead(t *testing.T, shard string) {
	t.Helper()
	require.Eventually(t, func() bool {
		l.kss.mu.Lock()
		defer l.kss.mu.Unlock()
		return !l.kss.marks[shard].reading
	}, 30*time.Second, time.Millisecond, "the read of the mark of %s did not finish", shard)
}

// mark marks the shard as buffering for a MoveTables switch and waits until
// the mark's shard read has been applied. The read applies its verdict and
// broadcasts any event under kss.mu, so both are done once this returns.
func (l *moveTablesLifecycle) mark(t *testing.T, shard string) {
	t.Helper()
	require.True(t, l.kew.MarkShardMoveTablesSwitching(t.Context(), "source", shard, time.Minute))
	require.Eventually(t, func() bool {
		l.kss.mu.Lock()
		defer l.kss.mu.Unlock()
		mark, ok := l.kss.marks[shard]
		return !ok || !mark.pending
	}, 30*time.Second, time.Millisecond, "the read of the mark of %s was not applied", shard)
}

// requireEvent returns the next keyspace event, waiting for it.
func (l *moveTablesLifecycle) requireEvent(t *testing.T, msg string) *KeyspaceEvent {
	t.Helper()
	select {
	case ev := <-l.events:
		return ev
	case <-time.After(30 * time.Second):
		require.FailNow(t, "no keyspace event", msg)
	}
	return nil
}

// requireNoEvent asserts that no keyspace event has been broadcast. Every
// broadcast happens before the call that causes it returns.
func (l *moveTablesLifecycle) requireNoEvent(t *testing.T, msg string) {
	t.Helper()
	select {
	case ev := <-l.events:
		require.FailNow(t, "unexpected keyspace event", "%s: %+v", msg, ev)
	default:
	}
}
