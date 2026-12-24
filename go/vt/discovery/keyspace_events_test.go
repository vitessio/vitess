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
	kew := NewKeyspaceEventWatcher(ctx, ts2, hc, cell, false)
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
	kew := NewKeyspaceEventWatcher(ctx, ts2, hc, cell, false)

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

// TestNeverReachedFormerPrimaryDoesNotEndReparentBuffering verifies that a
// failed healthcheck from a dead former primary, still PRIMARY in topo and
// never reached by this vtgate, does not let a stale serving healthcheck from
// the primary being demoted resolve the keyspace event, which ends buffering
// before the reparent finishes. The healthcheck reports such a tablet as a not
// serving PRIMARY with no term each time its health stream fails.
func TestNeverReachedFormerPrimaryDoesNotEndReparentBuffering(t *testing.T) {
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
		localCell:        testCell,
		keyspaces:        map[string]*keyspaceState{"ks": kss},
		missingKeyspaces: make(map[string]time.Time),
		subs:             make(map[chan *KeyspaceEvent]struct{}),
	}
	kss.kew = kew
	events := kew.Subscribe()

	target := &querypb.Target{Keyspace: "ks", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY}
	primaryHealth := func(uid uint32, serving bool, termStart int64) *TabletHealth {
		alias := &topodatapb.TabletAlias{Cell: testCell, Uid: uid}
		return &TabletHealth{
			Tablet:               &topodatapb.Tablet{Alias: alias},
			Target:               target,
			Serving:              serving,
			PrimaryTermStartTime: termStart,
		}
	}

	// An ERS promoted 101 with term 20, and this vtgate sees it serving.
	kss.onHealthCheck(primaryHealth(101, true, 20))
	require.Len(t, events, 1, "keyspace event for the initial primary")
	<-events

	// A reparent, such as an ERS to 102, starts demoting 101, and buffering
	// starts. A PRS can't run while 100 is unreachable.
	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))

	// A healthcheck retry to dead former primary 100 fails.
	kss.onHealthCheck(primaryHealth(100, false, 0))

	// A stale serving healthcheck from 101 must not resolve the keyspace event.
	kss.onHealthCheck(primaryHealth(101, true, 20))
	select {
	case ev := <-events:
		require.Failf(t,
			"stale serving healthcheck from demoting primary 101 resolved the keyspace event",
			"shards: %v", ev.Shards)
	default:
	}
}

// TestStoppingFormerPrimaryDoesNotEndReparentBuffering verifies that a
// stopping former primary does not let a stale serving healthcheck from the
// primary being demoted resolve the keyspace event. StopService reports a
// negative term (time.Time{}.Unix()), which is not the current primary and
// not a newer term, so it must not clear waitForReparent.
func TestStoppingFormerPrimaryDoesNotEndReparentBuffering(t *testing.T) {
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
		localCell:        testCell,
		keyspaces:        map[string]*keyspaceState{"ks": kss},
		missingKeyspaces: make(map[string]time.Time),
		subs:             make(map[chan *KeyspaceEvent]struct{}),
	}
	kss.kew = kew
	events := kew.Subscribe()

	target := &querypb.Target{Keyspace: "ks", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY}
	primaryHealth := func(uid uint32, serving bool, termStart int64) *TabletHealth {
		alias := &topodatapb.TabletAlias{Cell: testCell, Uid: uid}
		return &TabletHealth{
			Tablet:               &topodatapb.Tablet{Alias: alias},
			Target:               target,
			Serving:              serving,
			PrimaryTermStartTime: termStart,
		}
	}

	// An ERS promoted 101 with term 20, and this vtgate sees it serving.
	kss.onHealthCheck(primaryHealth(101, true, 20))
	require.Len(t, events, 1, "keyspace event for the initial primary")
	<-events

	// A reparent, such as an ERS to 102, starts demoting 101, and buffering
	// starts. A PRS can't run while 100 is unreachable.
	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))

	// Former primary 100 stops gracefully and reports a negative term.
	kss.onHealthCheck(primaryHealth(100, false, time.Time{}.Unix()))

	// A stale serving healthcheck from 101 must not resolve the keyspace event.
	kss.onHealthCheck(primaryHealth(101, true, 20))
	select {
	case ev := <-events:
		require.Failf(t,
			"stale serving healthcheck from demoting primary 101 resolved the keyspace event",
			"shards: %v", ev.Shards)
	default:
	}
}

// TestCurrentPrimaryNotServingWithoutTermEndsReparentBuffering verifies that a
// not-serving check from the current primary still clears waitForReparent
// even when it carries no term, so a same-term recovery resolves the keyspace
// event. The healthcheck broadcasts such a check from the topo record before
// the first stream response, for example when the primary's address changes
// mid-reparent.
func TestCurrentPrimaryNotServingWithoutTermEndsReparentBuffering(t *testing.T) {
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
		localCell:        testCell,
		keyspaces:        map[string]*keyspaceState{"ks": kss},
		missingKeyspaces: make(map[string]time.Time),
		subs:             make(map[chan *KeyspaceEvent]struct{}),
	}
	kss.kew = kew
	events := kew.Subscribe()

	target := &querypb.Target{Keyspace: "ks", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY}
	primaryHealth := func(uid uint32, serving bool, termStart int64) *TabletHealth {
		alias := &topodatapb.TabletAlias{Cell: testCell, Uid: uid}
		return &TabletHealth{
			Tablet:               &topodatapb.Tablet{Alias: alias},
			Target:               target,
			Serving:              serving,
			PrimaryTermStartTime: termStart,
		}
	}

	// An ERS promoted 101 with term 20, and this vtgate sees it serving.
	kss.onHealthCheck(primaryHealth(101, true, 20))
	require.Len(t, events, 1, "keyspace event for the initial primary")
	<-events

	// A reparent starts demoting 101, and buffering starts.
	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))

	// The current primary's address changes, so the healthcheck broadcasts a
	// not-serving check for 101 with no term before the first stream response.
	kss.onHealthCheck(primaryHealth(101, false, 0))

	// The same primary recovers with the same term, which must resolve the
	// keyspace event instead of waiting out the buffer's max duration.
	kss.onHealthCheck(primaryHealth(101, true, 20))
	select {
	case <-events:
	default:
		require.Fail(t, "same-term recovery from the current primary did not resolve the keyspace event")
	}
}

// TestNewPrimaryNotServingWithNewerTermEndsReparentBuffering verifies that a
// newly promoted primary whose first check is not serving with its new term
// still clears waitForReparent, so its next serving check with the same term
// resolves the keyspace event. Without the newer-term clause, the not-serving
// check leaves waitForReparent set while recording the new primary with that
// term, so the following serving check is not newer than externallyReparented
// and buffering runs to its max duration.
func TestNewPrimaryNotServingWithNewerTermEndsReparentBuffering(t *testing.T) {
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
		localCell:        testCell,
		keyspaces:        map[string]*keyspaceState{"ks": kss},
		missingKeyspaces: make(map[string]time.Time),
		subs:             make(map[chan *KeyspaceEvent]struct{}),
	}
	kss.kew = kew
	events := kew.Subscribe()

	target := &querypb.Target{Keyspace: "ks", Shard: "0", TabletType: topodatapb.TabletType_PRIMARY}
	primaryHealth := func(uid uint32, serving bool, termStart int64) *TabletHealth {
		alias := &topodatapb.TabletAlias{Cell: testCell, Uid: uid}
		return &TabletHealth{
			Tablet:               &topodatapb.Tablet{Alias: alias},
			Target:               target,
			Serving:              serving,
			PrimaryTermStartTime: termStart,
		}
	}

	// An ERS promoted 101 with term 20, and this vtgate sees it serving.
	kss.onHealthCheck(primaryHealth(101, true, 20))
	require.Len(t, events, 1, "keyspace event for the initial primary")
	<-events

	// A reparent starts demoting 101, and buffering starts.
	require.True(t, kew.MarkShardNotServing(ctx, "ks", "0", true /* isReparentErr */))

	// The newly promoted primary 102 first reports not serving with its new
	// term 30; the newer-term clause must clear waitForReparent here.
	kss.onHealthCheck(primaryHealth(102, false, 30))

	// 102 recovers with the same term, which must resolve the keyspace event
	// instead of waiting out the buffer's max duration.
	kss.onHealthCheck(primaryHealth(102, true, 30))
	select {
	case <-events:
	default:
		require.Fail(t, "same-term recovery from the newly promoted primary did not resolve the keyspace event")
	}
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
		kew:      &KeyspaceEventWatcher{ts: &realTopoBackedServer{ts: ts}, shardRouting: true},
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
		// noShardRouting runs the case as a vtgate that doesn't follow shard
		// routing rules (no --enable-partial-keyspace-migration).
		noShardRouting bool
		wantType       MoveTablesType
		wantState      MoveTablesStatus
		// wantNoScan marks a case that must exit the gate before reading any
		// shard record.
		wantNoScan bool
		// wantLog, if set, is the msg of an INFO record that must be logged
		// with wantLogAttrs.
		wantLog      string
		wantLogAttrs map[string]any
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
			wantLog:      "getMoveTablesStatus: declaring regular move tables",
			wantLogAttrs: map[string]any{"keyspace": "source", "switching_table": "t1"},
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
			wantLog:      "getMoveTablesStatus: writes have been switched for table",
			wantLogAttrs: map[string]any{"keyspace": "source", "table": "t1", "routed_to": "target.t1"},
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
			// which is also what a shard-by-shard switch of 80- created with
			// --no-routing-rules looks like, so the keyspace is still
			// switching.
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
			wantState:    MoveTablesSwitching,
		},
		{
			// The only denied shard (-80) has no rule that routes its denied
			// table -- the remaining rule is for 80-, which is not denied -- so
			// the shard-by-shard check reports it switched. That 80- rule is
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
			wantType:     MoveTablesShardByShard,
			wantState:    MoveTablesSwitched,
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
			// A switch leaves the denied tables sorted (allowTargetWrites
			// re-adds them), so a table no workflow owns -- left by an earlier
			// operation, or set with SetShardTabletControl -- can come first.
			// No rule names it, so it must not decide the state: the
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
			// The same with another keyspace's shard rule for -80, which
			// sends nothing to this keyspace (#22416).
			name: "regular MoveTables after switching writes with an unowned table and another keyspace's shard rule",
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
			deniedTables: map[string][]string{"-80": {"junk", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// Only a table no workflow owns is denied, while a MoveTables of
			// another table is created. Nothing routes the denied table, as
			// for a table a --no-routing-rules workflow is switching, so the
			// keyspace is switching, as it always has been.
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
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// Workflow A has switched writes for a1 but is not complete, so
			// a1 is still denied, ahead of t1, which workflow B is switching.
			// The classification judges by a1 and reports switched. Holding
			// the keyspace for t1 would hold it for longer than it always
			// has, so the switched verdict stands.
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
			wantState:    MoveTablesSwitched,
		},
		{
			// The classification reads the unqualified rule, which here belongs
			// to a same-named table of another keyspace, and reports switched.
			// That stands, although the keyspace-qualified rule still routes
			// the writes here.
			name: "unqualified table rule of another keyspace's table",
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
			wantState:    MoveTablesSwitched,
		},
		{
			// ReverseTraffic with this keyspace as the forward target: it
			// denies t1 here before changeWriteRoute runs, and the forward
			// switch deleted this keyspace's own qualified rule, so the
			// rules that name this keyspace's table as their target decide,
			// even next to another workflow's switched table.
			name: "regular MoveTables while reversing writes",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "other.t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}, "80-": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// The same reverse window when another keyspace's workflow of a
			// same-named table owns the unqualified rule. The classification
			// reads that rule and reports switched, which stands although the
			// forward source's other.t1 -> source.t1 rule still sends writes
			// here.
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
			wantState:    MoveTablesSwitched,
		},
		{
			// The reverse window with only the forward source's qualified
			// rule naming this keyspace's table as its target, next to another
			// workflow's switched table.
			name: "regular MoveTables while reversing writes with only the forward source's rule",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "other.t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}, "80-": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// A keyspace route away reports the writes switched, although a
			// shard rule of the keyspace it routes to still applies after it,
			// as in vtgate, and here sends -80's writes back.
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
			wantState:    MoveTablesSwitched,
			wantLog:      "getMoveTablesStatus: MoveTables writes switched by a keyspace routing rule",
			wantLogAttrs: map[string]any{"keyspace": "source", "routed_to": "target"},
		},
		{
			// Shard-by-shard with one workflow per shard: completing an
			// earlier shard's workflow deleted the table rules all of them
			// share (deleteRoutingRules), -80 has switched and 80- is inside
			// SwitchWrites. The create-time target.80- -> source rule still
			// sends 80-'s writes here, even next to another workflow's
			// switched table.
			name: "shard-by-shard MoveTables switching a shard after a sibling workflow completed",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"t1"}, "80-": {"a1", "t1"}},
			wantType:     MoveTablesShardByShard,
			wantState:    MoveTablesSwitching,
		},
		{
			// The same rules with 80- denying only a table no workflow owns.
			// The shard-by-shard check finds no rule keyed by 80- and reports
			// switched. That stands: holding the keyspace for the create-time
			// rule would hold its events through the whole copy phase.
			name: "shard-by-shard MoveTables with an unowned table denied on an unswitched shard",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
						{FromKeyspace: "target", ToKeyspace: "source", Shard: "80-"},
					},
				},
			},
			deniedTables: map[string][]string{"80-": {"junk"}},
			wantType:     MoveTablesShardByShard,
			wantState:    MoveTablesSwitched,
		},
		{
			// A MoveTables into this keyspace created with --no-routing-rules
			// denies t1 here, and SwitchTraffic for replica and rdonly then
			// writes only read rules. No write rule routes t1, but the read
			// rules show a workflow owns it, so the keyspace is switching, as
			// it always has been, even next to another workflow's switched
			// table.
			name: "only read routing rules for a denied table",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1@replica", ToTables: []string{"source.t1"}},
						{FromTable: "other.t1@replica", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1@replica", ToTables: []string{"source.t1"}},
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}, "80-": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// Each name a read rule carries counts on its own: the
			// unqualified one here, and the qualified one in the next case.
			name: "only an unqualified read rule names a denied table",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1@replica", ToTables: []string{"source.t1"}},
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			name: "only a qualified read rule names a denied table",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.t1@replica", ToTables: []string{"source.t1"}},
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// After a full switch to target, the reverse workflow has
			// switched only reads back. Its read rules route t1 here, but
			// writes go to target, so the unowned table listed first doesn't
			// hold the keyspace (#22416).
			name: "regular after reversing only reads with an unowned table denied",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1@replica", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1@replica", ToTables: []string{"source.t1"}},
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
			// vtgate looks up the @primary rule before the untyped one, so
			// writes still land here.
			name: "an @primary rule routes a denied table here over its untyped rule",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
						{FromTable: "source.t1@primary", ToTables: []string{"source.t1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"junk", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// Writes follow the @primary rule to target, whatever its place
			// in the list, not the untyped rule to other, whose shard rule
			// would send them back here.
			name: "an @primary rule routes a denied table away over its untyped rule",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
						{FromTable: "source.t1@primary", ToTables: []string{"target.t1"}},
						{FromTable: "source.t1", ToTables: []string{"other.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "source", Shard: "-80"},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// The same, with the untyped rule listed first.
			name: "an @primary rule listed second routes a denied table away over its untyped rule",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
						{FromTable: "source.t1", ToTables: []string{"other.t1"}},
						{FromTable: "source.t1@primary", ToTables: []string{"target.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "source", Shard: "-80"},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitched,
		},
		{
			// Writes to other.t1 follow its @primary rule here.
			name: "another name's @primary rule routes a denied table here",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "other.t1@primary", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"junk", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// Writes to t1 land here through the unqualified rule, and so do
			// writes to source.t1, through other's shard rule for -80, while
			// this keyspace's own shard rule sends -80 to target.
			name: "a denied table's own rule routes it back here through another keyspace's shard rule",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"other.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
						{FromKeyspace: "other", ToKeyspace: "source", Shard: "-80"},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"t1"}},
			wantType:     MoveTablesShardByShard,
			wantState:    MoveTablesSwitching,
		},
		{
			// Writes that name t1 without a keyspace still land here.
			name: "an unqualified rule routes a denied table here over its qualified rule",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t1", ToTables: []string{"source.t1"}},
						{FromTable: "source.t1", ToTables: []string{"target.t1"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"junk", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// t1's table rule sends it to other, whose shard rule sends -80
			// back here.
			name: "another keyspace's shard rule routes a denied table back here",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.a1", ToTables: []string{"targeta.a1"}},
						{FromTable: "source.t1", ToTables: []string{"other.t1"}},
					},
				},
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "other", ToKeyspace: "source", Shard: "-80"},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"a1", "t1"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// A keyspace routing rule rules out a shard-by-shard migration of
			// the keyspace, so its own shard rules under a self route are
			// stale ones, which vtgate only follows with
			// --enable-partial-keyspace-migration. They don't end the switch.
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
			wantState:    MoveTablesSwitching,
		},
		{
			// A rule whose target names no keyspace says nothing about
			// where the write lands, so the keyspace is switching, as it
			// always has been.
			name: "table rule without a keyspace-qualified target",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "source.t1", ToTables: []string{"t1"}},
					},
				},
			},
			deniedShards: shards,
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
		},
		{
			// Only an unqualified rule routes t2, and it can belong to a
			// same-named table of another keyspace, so t2 doesn't count as
			// switched next to a table no workflow owns. The t3 rule of
			// another workflow references the keyspace.
			name: "only an unqualified table rule routes a denied table away",
			vs: &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{FromTable: "t2", ToTables: []string{"target.t2"}},
						{FromTable: "t3", ToTables: []string{"source.t3"}},
					},
				},
			},
			deniedTables: map[string][]string{"-80": {"junk", "t2"}},
			wantType:     MoveTablesRegular,
			wantState:    MoveTablesSwitching,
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
			// A manual self route on the source of an ordinary MoveTables
			// that has switched t1, with a table no workflow owns listed
			// first. Under a self route a table without a rule can be a
			// multi-tenant migration's, so it holds the shard.
			name: "regular MoveTables after switching writes with a manual self route and an unowned denied table",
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
			deniedTables: map[string][]string{"-80": {"junk", "t1"}},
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
			// The same rules on a vtgate that doesn't follow shard routing
			// rules: the table rules send the writes here.
			name: "shard-by-shard MoveTables after switching writes without shard routing",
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
			deniedShards:   []string{"-80"},
			noShardRouting: true,
			wantType:       MoveTablesShardByShard,
			wantState:      MoveTablesSwitching,
		},
		{
			// After shard-by-shard SwitchWrites for -80, when a sibling
			// workflow's Complete has deleted the table rules they shared:
			// only the source.-80 -> target rule routes t1 (#22417).
			name: "shard-by-shard MoveTables after switching writes without table rules",
			vs: &vschemapb.SrvVSchema{
				ShardRoutingRules: &vschemapb.ShardRoutingRules{
					Rules: []*vschemapb.ShardRoutingRule{
						{FromKeyspace: "source", ToKeyspace: "target", Shard: "-80"},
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
			// rules route to the forward source, so the classification
			// reports switched, which stands although the source's
			// other.-80 -> source rule still sends the writes back here.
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
			wantState:    MoveTablesSwitched,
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
			kss.kew.shardRouting = !tc.noShardRouting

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
