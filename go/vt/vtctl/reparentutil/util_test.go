/*
Copyright 20201 The Vitess Authors.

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

package reparentutil

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtctl/grpcvtctldserver/testutil"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/promotionrule"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topo/topoproto"
)

type chooseNewPrimaryTestTMClient struct {
	tmclient.TabletManagerClient
	replicationStatuses map[string]*replicationdatapb.Status
	replicationErrors   map[string]error
	primaryStatuses     map[string]*replicationdatapb.PrimaryStatus
	primaryStatusErrors map[string]error
}

func (fake *chooseNewPrimaryTestTMClient) ReplicationStatus(ctx context.Context, tablet *topodatapb.Tablet) (*replicationdatapb.Status, error) {
	key := topoproto.TabletAliasString(tablet.Alias)

	if err, ok := fake.replicationErrors[key]; ok {
		return nil, err
	}

	if status, ok := fake.replicationStatuses[key]; ok {
		return status, nil
	}

	return nil, assert.AnError
}

func (fake *chooseNewPrimaryTestTMClient) PrimaryStatus(ctx context.Context, tablet *topodatapb.Tablet) (*replicationdatapb.PrimaryStatus, error) {
	key := topoproto.TabletAliasString(tablet.Alias)

	if err, ok := fake.primaryStatusErrors[key]; ok {
		return nil, err
	}

	if status, ok := fake.primaryStatuses[key]; ok {
		return status, nil
	}

	return nil, assert.AnError
}

func TestElectNewPrimary(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name                    string
		tmc                     *chooseNewPrimaryTestTMClient
		shardInfo               *topo.ShardInfo
		tabletMap               map[string]*topo.TabletInfo
		innodbBufferPoolData    map[string]int
		newPrimaryAlias         *topodatapb.TabletAlias
		avoidPrimaryAlias       *topodatapb.TabletAlias
		tolerableReplLag        time.Duration
		allowCrossCellPromotion bool
		expected                *topodatapb.TabletAlias
		// expectVersionWarning asserts whether ElectNewPrimary logs the warning that
		// version-correct election could not be honored (it elected a more-advanced,
		// higher-version candidate on a no-catch-up path).
		expectVersionWarning bool
		errContains          []string
	}{
		{
			name: "found a replica",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102 and zone1-102 has a tolerable replication lag
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
					"zone1-0000000102": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ReplicationLagSeconds: 20,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			name: "more advanced replica has an unknown replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102 bug zone1-102 has an unknown replication lag, hence picking zone1-101
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						ReplicationLagSeconds: 10,
					},
					"zone1-0000000102": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ReplicationLagUnknown: true,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "replica with unknown replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102 bug zone1-102 has an unknown replication lag, hence picking zone1-101
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						ReplicationLagUnknown: true,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: nil,
			errContains: []string{
				"zone1-0000000101 position known but unknown replication status",
			},
		},
		{
			name: "Two good replicas, but one of them is taking a backup so we pick the other one",
			tmc: &chooseNewPrimaryTestTMClient{
				// both zone1-101 and zone1-102 are equivalent from a replicaiton PoV, but zone1-102 is taking a backup
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						BackupRunning: true,
					},
					"zone1-0000000102": {
						Position:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						BackupRunning: false,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			name: "Only one replica, but it's taking a backup. We don't elect it.",
			tmc: &chooseNewPrimaryTestTMClient{
				// both zone1-101 and zone1-102 are equivalent from a replicaiton PoV, but zone1-102 is taking a backup
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						BackupRunning: true,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected:    nil,
			errContains: []string{"zone1-0000000101 is taking a backup"},
		},
		{
			name: "Only one replica taking a backup with no tolerable replication lag. We don't elect it.",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						BackupRunning: true,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected:    nil,
			errContains: []string{"cannot find a tablet to reparent to", "zone1-0000000101 is taking a backup"},
		},
		{
			name: "Only one replica with unknown replication lag and no tolerable replication lag. We don't elect it.",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ReplicationLagUnknown: true,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: nil,
			errContains: []string{
				"cannot find a tablet to reparent to",
				"zone1-0000000101 position known but unknown replication status",
			},
		},
		{
			name: "Only one replica with replication lag and no tolerable replication lag. Lag is ignored and we elect it.",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ReplicationLagSeconds: 2,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
		},
		{
			name: "new primary alias provided - no tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			newPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "new primary alias provided taking a backup - no tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						BackupRunning: true,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			newPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			expected:    nil,
			errContains: []string{"cannot find a tablet to reparent to", "zone1-0000000101 is taking a backup"},
		},
		{
			name: "new primary alias provided with unknown replication lag - no tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						ReplicationLagUnknown: true,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			newPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			expected: nil,
			errContains: []string{
				"cannot find a tablet to reparent to",
				"zone1-0000000101 position known but unknown replication status",
			},
		},
		{
			name: "new primary alias provided with unknown replication lag and no current primary - no tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						ReplicationLagUnknown: true,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				PrimaryTermStartTime: &vttime.Time{Seconds: 1000},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			newPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
		},
		{
			// A deleted recorded primary leaves two replicas: one healthy, one
			// with a stopped applier that has received more transactions than
			// it has executed. The unknown-lag replica must be skipped so the
			// healthy replica is elected, as on main.
			name: "two replicas with no current primary and one unknown replication lag - healthy replica elected",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
					"zone1-0000000102": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-3",
						RelayLogPosition:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-10",
						ReplicationLagUnknown: true,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				PrimaryTermStartTime: &vttime.Time{Seconds: 1000},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "new primary alias provided with unknown replication lag, no current primary, and non-zero tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						ReplicationLagUnknown: true,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				PrimaryTermStartTime: &vttime.Time{Seconds: 1000},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			newPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			expected: nil,
			errContains: []string{
				"cannot find a tablet to reparent to",
				"zone1-0000000101 position known but unknown replication status",
			},
		},
		{
			name: "no current primary with sole replica taking a backup - no tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						BackupRunning: true,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				PrimaryTermStartTime: &vttime.Time{Seconds: 1000},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			expected:    nil,
			errContains: []string{"cannot find a tablet to reparent to", "zone1-0000000101 is taking a backup"},
		},
		{
			// A tablet without replication configured returns ERNotReplica from
			// ReplicationStatus, which does not include backup state. The backup state
			// must still come from PrimaryStatus so an uninitialized replica taking a
			// backup is not promoted.
			name: "initial shard with sole uninitialized replica taking a backup - no tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationErrors: map[string]error{
					"zone1-0000000101": vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
				},
				primaryStatuses: map[string]*replicationdatapb.PrimaryStatus{
					"zone1-0000000101": {
						BackupRunning: proto.Bool(true),
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo:        topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			expected:    nil,
			errContains: []string{"cannot find a tablet to reparent to", "zone1-0000000101 is taking a backup"},
		},
		{
			// If backup state cannot be read for an uninitialized replica, it must not
			// be elected on the assumption that no backup is running.
			name: "initial shard with sole uninitialized replica whose backup state cannot be verified - not elected",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationErrors: map[string]error{
					"zone1-0000000101": vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
				},
				primaryStatusErrors: map[string]error{
					"zone1-0000000101": assert.AnError,
				},
			},
			tolerableReplLag: 0,
			shardInfo:        topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			expected:    nil,
			errContains: []string{"failed to verify backup state for tablet zone1-0000000101"},
		},
		{
			// An older vttablet in a mixed-version cluster omits backup_running. Its
			// absence decodes as nil, not false, and must not be treated as proof that
			// no backup is running.
			name: "initial shard with sole uninitialized replica whose primary status omits backup state - not elected",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationErrors: map[string]error{
					"zone1-0000000101": vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
				},
				primaryStatuses: map[string]*replicationdatapb.PrimaryStatus{
					"zone1-0000000101": {ServerVersion: "Ver 8.0.35"},
				},
			},
			tolerableReplLag: 0,
			shardInfo:        topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			expected:    nil,
			errContains: []string{"failed to verify backup state for tablet zone1-0000000101: PrimaryStatus did not report backup_running"},
		},
		{
			name: "initial shard with named uninitialized replica taking a backup - no tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationErrors: map[string]error{
					"zone1-0000000101": vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
					"zone1-0000000102": vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
				},
				primaryStatuses: map[string]*replicationdatapb.PrimaryStatus{
					"zone1-0000000101": {BackupRunning: proto.Bool(false)},
					"zone1-0000000102": {BackupRunning: proto.Bool(true)},
				},
			},
			tolerableReplLag: 0,
			shardInfo:        topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			newPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			expected:    nil,
			errContains: []string{"cannot find a tablet to reparent to", "zone1-0000000102 is taking a backup"},
		},
		{
			// Preserve initial-shard promotion: a not-yet-replicating tablet that is
			// not taking a backup remains electable with an empty position.
			name: "initial shard with sole uninitialized replica not taking a backup - elected",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationErrors: map[string]error{
					"zone1-0000000101": vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
				},
				primaryStatuses: map[string]*replicationdatapb.PrimaryStatus{
					"zone1-0000000101": {
						ServerVersion: "Ver 8.0.35",
						BackupRunning: proto.Bool(false),
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo:        topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "new primary alias provided - with tolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-102 has a tolerable replication lag
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000102": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ReplicationLagSeconds: 20,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			newPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			name: "new primary alias provided - with intolerable replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-102 has an intolerable replication lag
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000102": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ReplicationLagSeconds: 100,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			newPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			expected: nil,
			errContains: []string{
				`cannot find a tablet to reparent to`,
				`zone1-0000000100 does not match the new primary alias provided`,
				`zone1-0000000101 does not match the new primary alias provided`,
				`zone1-0000000102 has 1m40s replication lag which is more than the tolerable amount`,
			},
		},
		{
			name: "found a replica ignoring replica lag",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102 and we don't care about the replication lag
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
					"zone1-0000000102": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ReplicationLagSeconds: 230,
					},
				},
			},
			tolerableReplLag: 0,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			name: "found a replica - ignore one with replication lag",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
					"zone1-0000000102": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ReplicationLagSeconds: 232,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "Two replicas, first one with too much lag, another one taking a backup - none is a good candidate",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:              "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						ReplicationLagSeconds: 55,
					},
					"zone1-0000000102": {
						Position:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						BackupRunning: true,
					},
				},
			},
			tolerableReplLag: 50 * time.Second,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: nil,
			errContains: []string{
				"zone1-0000000101 has 55s replication lag which is more than the tolerable amount",
				"zone1-0000000102 is taking a backup",
			},
		},
		{
			name: "found a replica - more advanced relay log position",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102
				// since the relay log position for zone1-102 is more advanced
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-2",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
				},
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			name: "found a replica - more advanced innodb buffer pool",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-2",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-2",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-2",
					},
				},
			},
			innodbBufferPoolData: map[string]int{
				"zone1-0000000101": 200,
				"zone1-0000000102": 100,
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "lower MySQL version preferred when positions are equal",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "Ver 8.4.0",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "Ver 8.0.35",
					},
				},
			},
			innodbBufferPoolData: map[string]int{},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			name: "same MySQL version falls through to position",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "Ver 8.0.35",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
						ServerVersion:    "Ver 8.0.35",
					},
				},
			},
			innodbBufferPoolData: map[string]int{},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "unknown MySQL version sorts last",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "Ver 8.0.35",
					},
				},
			},
			innodbBufferPoolData: map[string]int{},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			name: "lower MySQL release wins even when slightly behind in position",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "Ver 8.4.0",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-3",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-3",
						ServerVersion:    "Ver 8.0.35",
					},
				},
			},
			innodbBufferPoolData: map[string]int{},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			// Buffer-pool tiebreaking must be skipped unless every VALID tablet has
			// a value. A missing entry (e.g. a MariaDB replica that doesn't expose
			// Innodb_buffer_pool_pages_data) used to be treated as a legitimate 0,
			// which could unfairly outrank a tablet with a legitimately low buffer
			// pool. When one valid tablet is missing data we fall back to the
			// next tiebreaker (alias).
			//
			// Setup: 101 and 102 tied on position; 102 has buffer data, 101 doesn't.
			// If tiebreaking applied: 102 would win (higher buffer). The gate
			// rejects partial data, falls through to alias, and 101 wins.
			name: "buffer pool tiebreaking skipped when a valid tablet lacks data",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
					"zone1-0000000102": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
				},
			},
			innodbBufferPoolData: map[string]int{
				"zone1-0000000102": 50,
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			// The buffer-pool gate is on validTablets (post-RPC filtering), not on
			// all candidates. An ineligible candidate (taking a backup, lagging
			// beyond the tolerable threshold, etc.) that lacks buffer-pool data
			// must NOT disable tiebreaking for the rest. Here 103 is taking a
			// backup and has no buffer-pool entry; tiebreaking still applies for
			// 101 vs 102 and 102 wins on higher buffer pool.
			name: "buffer pool tiebreaking applies when only an ineligible candidate lacks data",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
					"zone1-0000000102": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
					"zone1-0000000103": {
						Position:      "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						BackupRunning: true,
					},
				},
			},
			innodbBufferPoolData: map[string]int{
				"zone1-0000000101": 50,
				"zone1-0000000102": 100,
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica3": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  103,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			errContains: nil,
		},
		{
			name: "no active primary in shard",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
				},
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "avoid primary alias is nil",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
				},
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: nil,
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "avoid primary alias and shard primary are nil",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000100": {
						Position: "",
					},
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
				},
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: nil,
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			errContains: nil,
		},
		{
			name: "no replicas in primary cell",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
					"zone1-0000000102": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
				},
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: nil,
			errContains: []string{
				`cannot find a tablet to reparent to`,
				`zone2-0000000200 is not a replica`,
				`zone1-0000000101 is not in the same cell as the previous primary`,
				`zone1-0000000102 is not in the same cell as the previous primary`,
			},
		},
		{
			name: "no replicas in primary cell but cross cell allowed",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
					"zone1-0000000102": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
				},
			},
			allowCrossCellPromotion: true,
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
		},
		{
			name: "only available tablet is AvoidPrimary",
			tmc: &chooseNewPrimaryTestTMClient{
				// zone1-101 is behind zone1-102
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1",
					},
					"zone1-0000000102": {
						Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
					},
				},
			},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"avoid-primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			expected: nil,
			errContains: []string{
				`cannot find a tablet to reparent to
zone1-0000000101 matches the primary alias to avoid`,
			},
		},
		{
			name: "no replicas in shard",
			tmc:  &chooseNewPrimaryTestTMClient{},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: nil,
			errContains: []string{
				`cannot find a tablet to reparent to
zone1-0000000100 is not a replica`,
			},
		},
		{
			// No clear current primary but the shard has had one before
			// (PrimaryTermStartTime set): this is the no-clear-primary PRS path, which
			// promotes without catching the elect up. zone1-101 is a newer MySQL version
			// but is ahead on received (relay-log) position; zone1-102 is a lower version
			// but behind. Election must be position-first here (electing the newer, more
			// advanced 101) so a demoted replica's received-but-unapplied transactions
			// cannot be discarded, and it must warn that version-correct election could
			// not be honored.
			name: "no clear primary: position wins over lower version and warns",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-10",
						ServerVersion:    "Ver 8.4.0",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "Ver 8.0.35",
					},
				},
			},
			innodbBufferPoolData: map[string]int{},
			// A primary existed before (PrimaryTermStartTime set) but none is currently
			// present in the tablet map, so FindCurrentPrimary returns nil.
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryTermStartTime: &vttime.Time{Seconds: 100},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
						Type:  topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 102},
						Type:  topodatapb.TabletType_REPLICA,
					},
				},
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			expectVersionWarning: true,
			errContains:          nil,
		},
		{
			// Fresh initialization: no current primary and the shard has never had one
			// (PrimaryTermStartTime nil). Nothing has ever replicated, so version-aware
			// election is retained: the lower-version 102 is elected even though it is
			// behind, and no version warning is logged. Same candidates as the
			// no-clear-primary case above; only PrimaryTermStartTime differs.
			name: "fresh init: version-aware election is retained, no warning",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-10",
						ServerVersion:    "Ver 8.4.0",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "Ver 8.0.35",
					},
				},
			},
			innodbBufferPoolData: map[string]int{},
			shardInfo:            topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
						Type:  topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 102},
						Type:  topodatapb.TabletType_REPLICA,
					},
				},
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			expectVersionWarning: false,
			errContains:          nil,
		},
		{
			// Graceful path: a current primary is present, so the elect will be caught up
			// to the old primary's position before promotion. Version-aware election is
			// retained (lower-version 102 wins despite being behind) and no warning is
			// logged. Same candidate versions/positions as the no-clear-primary case.
			name: "graceful (current primary present): version-aware election is retained, no warning",
			tmc: &chooseNewPrimaryTestTMClient{
				replicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000101": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-10",
						ServerVersion:    "Ver 8.4.0",
					},
					"zone1-0000000102": {
						Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						ServerVersion:    "Ver 8.0.35",
					},
				},
			},
			innodbBufferPoolData: map[string]int{},
			shardInfo: topo.NewShardInfo("testkeyspace", "-", &topodatapb.Shard{
				PrimaryAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			}, nil),
			tabletMap: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
						Type:  topodatapb.TabletType_PRIMARY,
					},
				},
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
						Type:  topodatapb.TabletType_REPLICA,
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 102},
						Type:  topodatapb.TabletType_REPLICA,
					},
				},
			},
			avoidPrimaryAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  0,
			},
			expected: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			expectVersionWarning: false,
			errContains:          nil,
		},
	}

	durability, err := policy.GetDurabilityPolicy(policy.DurabilityNone)
	require.NoError(t, err)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger := logutil.NewMemoryLogger()
			options := &PlannedReparentOptions{
				NewPrimaryAlias:         tt.newPrimaryAlias,
				AvoidPrimaryAlias:       tt.avoidPrimaryAlias,
				TolerableReplLag:        tt.tolerableReplLag,
				durability:              durability,
				AllowCrossCellPromotion: tt.allowCrossCellPromotion,
				WaitReplicasTimeout:     time.Millisecond * 50,
			}
			actual, err := ElectNewPrimary(ctx, tt.tmc, tt.shardInfo, tt.tabletMap, tt.innodbBufferPoolData, options, logger)
			if len(tt.errContains) > 0 {
				for _, errC := range tt.errContains {
					require.ErrorContains(t, err, errC)
				}
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, actual)

			var loggedVersionWarning bool
			for _, e := range logger.Events {
				if strings.Contains(e.Value, "could not honor version-correct election") {
					loggedVersionWarning = true
					break
				}
			}
			assert.Equal(t, tt.expectVersionWarning, loggedVersionWarning, "version-correct-election warning presence")
		})
	}
}

func TestFindPositionForTablet(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	logger := logutil.NewMemoryLogger()
	tests := []struct {
		name                   string
		tmc                    *testutil.TabletManagerClient
		tablet                 *topodatapb.Tablet
		expectedPosition       string
		expectedLag            time.Duration
		expectedErr            string
		expectedTakingBackup   bool
		expectedUnknownReplLag bool
		expectedServerVersion  string
	}{
		{
			name: "executed gtid set",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Position: &replicationdatapb.Status{
							Position:              "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							RelayLogPosition:      "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							ReplicationLagSeconds: 201,
						},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedLag:      201 * time.Second,
			expectedPosition: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		}, {
			name: "Host is taking a backup",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Position: &replicationdatapb.Status{
							Position:              "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							RelayLogPosition:      "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							ReplicationLagSeconds: 201,
						},
					},
				},
				TabletsBackupState: map[string]bool{"zone1-0000000100": true},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedLag:          201 * time.Second,
			expectedTakingBackup: true,
			expectedPosition:     "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		}, {
			name: "no replication status",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Error: vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
					},
				},
				PrimaryStatusResults: map[string]struct {
					Status *replicationdatapb.PrimaryStatus
					Error  error
				}{
					"zone1-0000000100": {
						Status: &replicationdatapb.PrimaryStatus{},
					},
				},
				TabletsBackupState: map[string]bool{"zone1-0000000100": false},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedLag:      0,
			expectedPosition: "",
		}, {
			// A not-yet-replicating tablet (ERNotReplica) has an empty position but its
			// MySQL version is still recovered from PrimaryStatus so version-aware
			// election can consider it during an uninitialized-shard bootstrap.
			name: "no replication status recovers version from PrimaryStatus",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Error: vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
					},
				},
				PrimaryStatusResults: map[string]struct {
					Status *replicationdatapb.PrimaryStatus
					Error  error
				}{
					"zone1-0000000100": {
						Status: &replicationdatapb.PrimaryStatus{ServerVersion: "Ver 8.0.35"},
					},
				},
				TabletsBackupState: map[string]bool{"zone1-0000000100": false},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedLag:           0,
			expectedPosition:      "",
			expectedServerVersion: "Ver 8.0.35",
		}, {
			// A tablet without replication configured can still be taking an online
			// backup. ReplicationStatus returns ERNotReplica before setting
			// BackupRunning, so backup state must come from PrimaryStatus.
			name: "no replication status while taking a backup",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Error: vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
					},
				},
				PrimaryStatusResults: map[string]struct {
					Status *replicationdatapb.PrimaryStatus
					Error  error
				}{
					"zone1-0000000100": {
						Status: &replicationdatapb.PrimaryStatus{ServerVersion: "Ver 8.0.35"},
					},
				},
				TabletsBackupState: map[string]bool{"zone1-0000000100": true},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedLag:           0,
			expectedPosition:      "",
			expectedTakingBackup:  true,
			expectedServerVersion: "Ver 8.0.35",
		}, {
			// When the tablet is not replicating and PrimaryStatus also fails, its
			// backup state cannot be verified, so the candidate must be rejected.
			name: "no replication status returns error when PrimaryStatus fails",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Error: vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
					},
				},
				PrimaryStatusResults: map[string]struct {
					Status *replicationdatapb.PrimaryStatus
					Error  error
				}{
					"zone1-0000000100": {Error: assert.AnError},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedErr: "failed to verify backup state for tablet zone1-0000000100: assert.AnError general error for testing",
		}, {
			// An older vttablet omits backup_running. The absent field must be treated
			// as unknown backup state, not as no backup running.
			name: "no replication status returns error when PrimaryStatus omits backup state",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Error: vterrors.ToGRPC(vterrors.Wrap(mysql.ErrNotReplica, "before status failed")),
					},
				},
				PrimaryStatusResults: map[string]struct {
					Status *replicationdatapb.PrimaryStatus
					Error  error
				}{
					"zone1-0000000100": {
						Status: &replicationdatapb.PrimaryStatus{ServerVersion: "Ver 8.0.35"},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedErr: "failed to verify backup state for tablet zone1-0000000100: PrimaryStatus did not report backup_running",
		}, {
			name: "relay log",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Position: &replicationdatapb.Status{
							Position:              "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-2",
							RelayLogPosition:      "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							ReplicationLagSeconds: 291,
						},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedLag:      291 * time.Second,
			expectedPosition: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		}, {
			name: "error in parsing position",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Position: &replicationdatapb.Status{
							Position: "unused",
						},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedErr: `parse error: unknown GTIDSet flavor ""`,
		}, {
			name: "unknown replication lag",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Position: &replicationdatapb.Status{
							Position:              "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							RelayLogPosition:      "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							ReplicationLagUnknown: true,
						},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedLag:            0,
			expectedPosition:       "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
			expectedUnknownReplLag: true,
		}, {
			name: "server version returned",
			tmc: &testutil.TabletManagerClient{
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Position: &replicationdatapb.Status{
							Position:              "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							RelayLogPosition:      "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
							ReplicationLagSeconds: 10,
							ServerVersion:         "Ver 8.0.35",
						},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expectedLag:           10 * time.Second,
			expectedPosition:      "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
			expectedServerVersion: "Ver 8.0.35",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pos, lag, takingBackup, replUnknown, serverVersion, err := findTabletPositionLagBackupStatus(ctx, test.tablet, logger, test.tmc, 10*time.Second)
			if test.expectedErr != "" {
				require.EqualError(t, err, test.expectedErr)
				return
			}
			require.NoError(t, err)
			posString := replication.EncodePosition(pos.Combined)
			require.Equal(t, test.expectedPosition, posString)
			require.Equal(t, test.expectedLag, lag)
			require.Equal(t, test.expectedTakingBackup, takingBackup)
			require.Equal(t, test.expectedUnknownReplLag, replUnknown)
			require.Equal(t, test.expectedServerVersion, serverVersion)
		})
	}
}

func TestFindCurrentPrimary(t *testing.T) {
	t.Parallel()

	// The exact values of the tablet aliases don't matter to this function, but
	// we need them to be non-nil, so we'll just make one and reuse it.
	alias := &topodatapb.TabletAlias{
		Cell: "zone1",
		Uid:  100,
	}
	logger := logutil.NewMemoryLogger()
	tests := []struct {
		name     string
		in       map[string]*topo.TabletInfo
		expected *topo.TabletInfo
	}{
		{
			name: "single current primary",
			in: map[string]*topo.TabletInfo{
				"primary": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 100,
						},
						Hostname: "primary-tablet",
					},
				},
				"replica": {
					Tablet: &topodatapb.Tablet{
						Alias:    alias,
						Type:     topodatapb.TabletType_REPLICA,
						Hostname: "replica-tablet",
					},
				},
				"rdonly": {
					Tablet: &topodatapb.Tablet{
						Alias:    alias,
						Type:     topodatapb.TabletType_RDONLY,
						Hostname: "rdonly-tablet",
					},
				},
			},
			expected: &topo.TabletInfo{
				Tablet: &topodatapb.Tablet{
					Alias: alias,
					Type:  topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 100,
					},
					Hostname: "primary-tablet",
				},
			},
		},
		{
			name: "no primaries",
			in: map[string]*topo.TabletInfo{
				"replica1": {
					Tablet: &topodatapb.Tablet{
						Alias:    alias,
						Type:     topodatapb.TabletType_REPLICA,
						Hostname: "replica-tablet-1",
					},
				},
				"replica2": {
					Tablet: &topodatapb.Tablet{
						Alias:    alias,
						Type:     topodatapb.TabletType_REPLICA,
						Hostname: "replica-tablet-2",
					},
				},
				"rdonly": {
					Tablet: &topodatapb.Tablet{
						Alias:    alias,
						Type:     topodatapb.TabletType_RDONLY,
						Hostname: "rdonly-tablet",
					},
				},
			},
			expected: nil,
		},
		{
			name: "multiple primaries with one true primary",
			in: map[string]*topo.TabletInfo{
				"stale-primary": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 100,
						},
						Hostname: "stale-primary-tablet",
					},
				},
				"true-primary": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						Hostname: "true-primary-tablet",
					},
				},
				"rdonly": {
					Tablet: &topodatapb.Tablet{
						Alias:    alias,
						Type:     topodatapb.TabletType_RDONLY,
						Hostname: "rdonly-tablet",
					},
				},
			},
			expected: &topo.TabletInfo{
				Tablet: &topodatapb.Tablet{
					Alias: alias,
					Type:  topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
					Hostname: "true-primary-tablet",
				},
			},
		},
		{
			name: "multiple primaries with same term start",
			in: map[string]*topo.TabletInfo{
				"primary1": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 100,
						},
						Hostname: "primary-tablet-1",
					},
				},
				"primary2": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 100,
						},
						Hostname: "primary-tablet-2",
					},
				},
				"rdonly": {
					Tablet: &topodatapb.Tablet{
						Alias:    alias,
						Type:     topodatapb.TabletType_RDONLY,
						Hostname: "rdonly-tablet",
					},
				},
			},
			expected: nil,
		},
		{
			// Two stale PRIMARY records tied at an older term, plus one unique newer
			// primary. Only a tie at the *latest* term makes the primary
			// indeterminate; a tie below a unique maximum must not. The result must be
			// the newer primary regardless of map iteration order (Go randomizes it),
			// so election ordering and promotion-path dispatch — which call this
			// separately — always agree.
			name: "tied stale primaries below a unique latest term",
			in: map[string]*topo.TabletInfo{
				"stale-primary-1": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 100,
						},
						Hostname: "stale-primary-tablet-1",
					},
				},
				"stale-primary-2": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 100,
						},
						Hostname: "stale-primary-tablet-2",
					},
				},
				"true-primary": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						Hostname: "true-primary-tablet",
					},
				},
			},
			expected: &topo.TabletInfo{
				Tablet: &topodatapb.Tablet{
					Alias: alias,
					Type:  topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
					Hostname: "true-primary-tablet",
				},
			},
		},
		{
			// A genuine tie at the latest term (two at 1000) coexisting with a stale
			// lower record (at 100). This must still return nil: the reset that clears
			// a superseded tie when a newer term is found must not clear a legitimate
			// tie at the maximum term itself, regardless of the order the newer term
			// and the stale record are visited.
			name: "tie at latest term with a stale lower record still returns nil",
			in: map[string]*topo.TabletInfo{
				"primary1": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						Hostname: "primary-tablet-1",
					},
				},
				"primary2": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						Hostname: "primary-tablet-2",
					},
				},
				"stale-primary": {
					Tablet: &topodatapb.Tablet{
						Alias: alias,
						Type:  topodatapb.TabletType_PRIMARY,
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 100,
						},
						Hostname: "stale-primary-tablet",
					},
				},
			},
			expected: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Run repeatedly: FindCurrentPrimary iterates a map (randomized order),
			// so a single pass could pass by luck. The result must be stable across
			// orders.
			for range 50 {
				actual := FindCurrentPrimary(tt.in, logger)
				assert.Equal(t, tt.expected, actual)
			}
		})
	}
}

func TestGetValidCandidatesAndPositionsAsList(t *testing.T) {
	sid1 := replication.SID{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	mysqlGTID1 := replication.Mysql56GTID{
		Server:   sid1,
		Sequence: 9,
	}
	mysqlGTID2 := replication.Mysql56GTID{
		Server:   sid1,
		Sequence: 10,
	}
	mysqlGTID3 := replication.Mysql56GTID{
		Server:   sid1,
		Sequence: 11,
	}

	positionMostAdvanced := &RelayLogPositions{
		Combined: replication.Position{GTIDSet: replication.Mysql56GTIDSet{}},
		Executed: replication.Position{GTIDSet: replication.Mysql56GTIDSet{}},
	}
	positionMostAdvanced.Combined.GTIDSet = positionMostAdvanced.Combined.GTIDSet.AddGTID(mysqlGTID1)
	positionMostAdvanced.Combined.GTIDSet = positionMostAdvanced.Combined.GTIDSet.AddGTID(mysqlGTID2)
	positionMostAdvanced.Combined.GTIDSet = positionMostAdvanced.Combined.GTIDSet.AddGTID(mysqlGTID3)
	positionMostAdvanced.Executed.GTIDSet = positionMostAdvanced.Executed.GTIDSet.AddGTID(mysqlGTID1)
	positionMostAdvanced.Executed.GTIDSet = positionMostAdvanced.Executed.GTIDSet.AddGTID(mysqlGTID2)

	positionAlmostMostAdvanced := &RelayLogPositions{
		Combined: replication.Position{GTIDSet: replication.Mysql56GTIDSet{}},
		Executed: replication.Position{GTIDSet: replication.Mysql56GTIDSet{}},
	}
	positionAlmostMostAdvanced.Combined.GTIDSet = positionAlmostMostAdvanced.Combined.GTIDSet.AddGTID(mysqlGTID1)
	positionAlmostMostAdvanced.Combined.GTIDSet = positionAlmostMostAdvanced.Combined.GTIDSet.AddGTID(mysqlGTID2)
	positionAlmostMostAdvanced.Combined.GTIDSet = positionAlmostMostAdvanced.Combined.GTIDSet.AddGTID(mysqlGTID3)
	positionAlmostMostAdvanced.Executed.GTIDSet = positionAlmostMostAdvanced.Executed.GTIDSet.AddGTID(mysqlGTID1)

	positionIntermediate1 := &RelayLogPositions{
		Combined: replication.Position{GTIDSet: replication.Mysql56GTIDSet{}},
		Executed: replication.Position{GTIDSet: replication.Mysql56GTIDSet{}},
	}
	positionIntermediate1.Combined.GTIDSet = positionIntermediate1.Combined.GTIDSet.AddGTID(mysqlGTID1)
	positionIntermediate1.Executed.GTIDSet = positionIntermediate1.Executed.GTIDSet.AddGTID(mysqlGTID1)

	positionIntermediate2 := &RelayLogPositions{
		Combined: replication.Position{GTIDSet: replication.Mysql56GTIDSet{}},
		Executed: replication.Position{GTIDSet: replication.Mysql56GTIDSet{}},
	}
	positionIntermediate2.Combined.GTIDSet = positionIntermediate2.Combined.GTIDSet.AddGTID(mysqlGTID1)
	positionIntermediate2.Combined.GTIDSet = positionIntermediate2.Combined.GTIDSet.AddGTID(mysqlGTID2)
	positionIntermediate2.Executed.GTIDSet = positionIntermediate2.Executed.GTIDSet.AddGTID(mysqlGTID2)

	tests := []struct {
		name            string
		validCandidates map[string]*RelayLogPositions
		tabletMap       map[string]*topo.TabletInfo
		tabletRes       []*topodatapb.Tablet
	}{
		{
			name: "test conversion",
			validCandidates: map[string]*RelayLogPositions{
				"zone1-0000000100": positionMostAdvanced,
				"zone1-0000000101": positionIntermediate1,
				"zone1-0000000102": positionIntermediate2,
				"zone1-0000000103": positionAlmostMostAdvanced,
			},
			tabletMap: map[string]*topo.TabletInfo{
				"zone1-0000000100": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Hostname: "primary-elect",
					},
				},
				"zone1-0000000101": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
					},
				},
				"zone1-0000000102": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Hostname: "requires force start",
					},
				},
				"zone1-0000000103": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  103,
						},
						Hostname: "2nd primary-elect",
					},
				},
				"zone1-0000000404": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  404,
						},
						Hostname: "ignored tablet",
					},
				},
			},
			tabletRes: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Hostname: "primary-elect",
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  103,
					},
					Hostname: "2nd primary-elect",
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  102,
					},
					Hostname: "requires force start",
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tabletRes, posRes, err := getValidCandidatesAndPositionsAsList(test.validCandidates, test.tabletMap)
			require.NoError(t, err)
			assert.ElementsMatch(t, test.tabletRes, tabletRes)
			assert.Len(t, posRes, len(tabletRes))
			for i, tablet := range tabletRes {
				assert.Equal(t, test.validCandidates[topoproto.TabletAliasString(tablet.Alias)], posRes[i])
			}
		})
	}
}

func TestWaitForCatchUp(t *testing.T) {
	tests := []struct {
		name       string
		tmc        tmclient.TabletManagerClient
		source     *topodatapb.Tablet
		newPrimary *topodatapb.Tablet
		err        string
	}{
		{
			name: "success",
			tmc: &testutil.TabletManagerClient{
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Position: "abc",
						Error:    nil,
					},
				},
				WaitForPositionResults: map[string]map[string]error{
					"zone1-0000000101": {
						"abc": nil,
					},
				},
			},
			source: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			newPrimary: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				},
			},
		}, {
			name: "error in primary position",
			tmc: &testutil.TabletManagerClient{
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Position: "abc",
						Error:    errors.New("found error in primary position"),
					},
				},
				WaitForPositionResults: map[string]map[string]error{
					"zone1-0000000101": {
						"abc": nil,
					},
				},
			},
			source: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			newPrimary: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				},
			},
			err: "found error in primary position",
		}, {
			name: "error in waiting for position",
			tmc: &testutil.TabletManagerClient{
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Position: "abc",
						Error:    nil,
					},
				},
				WaitForPositionResults: map[string]map[string]error{
					"zone1-0000000101": {
						"abc": errors.New("found error in waiting for position"),
					},
				},
			},
			source: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			newPrimary: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				},
			},
			err: "found error in waiting for position",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			logger := logutil.NewMemoryLogger()
			err := waitForCatchUp(ctx, test.tmc, logger, test.newPrimary, test.source, 2*time.Second)
			if test.err != "" {
				assert.EqualError(t, err, test.err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestRestrictValidCandidates(t *testing.T) {
	tests := []struct {
		name            string
		validCandidates map[string]*RelayLogPositions
		tabletMap       map[string]*topo.TabletInfo
		result          map[string]*RelayLogPositions
	}{
		{
			name: "remove invalid tablets",
			validCandidates: map[string]*RelayLogPositions{
				"zone1-0000000100": {},
				"zone1-0000000101": {},
				"zone1-0000000102": {},
				"zone1-0000000103": {},
				"zone1-0000000104": {},
				"zone1-0000000105": {},
			},
			tabletMap: map[string]*topo.TabletInfo{
				"zone1-0000000100": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type: topodatapb.TabletType_PRIMARY,
					},
				},
				"zone1-0000000101": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type: topodatapb.TabletType_RDONLY,
					},
				},
				"zone1-0000000102": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type: topodatapb.TabletType_RESTORE,
					},
				},
				"zone1-0000000103": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  103,
						},
						Type: topodatapb.TabletType_DRAINED,
					},
				},
				"zone1-0000000104": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  104,
						},
						Type: topodatapb.TabletType_SPARE,
					},
				},
				"zone1-0000000105": {
					Tablet: &topodatapb.Tablet{
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  103,
						},
						Type: topodatapb.TabletType_BACKUP,
					},
				},
			},
			result: map[string]*RelayLogPositions{
				"zone1-0000000100": {},
				"zone1-0000000101": {},
				"zone1-0000000104": {},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			res, err := restrictValidCandidates(test.validCandidates, test.tabletMap)
			require.NoError(t, err)
			assert.Equal(t, res, test.result)
		})
	}
}

func Test_findCandidate(t *testing.T) {
	tests := []struct {
		name               string
		intermediateSource *topodatapb.Tablet
		possibleCandidates []*topodatapb.Tablet
		versionMap         map[string]mysqlctl.ServerVersion
		candidate          *topodatapb.Tablet
	}{
		{
			name:      "empty possible candidates list",
			candidate: nil,
		}, {
			name: "intermediate source in possible candidates list",
			intermediateSource: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  103,
				},
			},
			possibleCandidates: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  103,
					},
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  102,
					},
				},
			},
			candidate: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  103,
				},
			},
		}, {
			name: "intermediate source not in possible candidates list",
			intermediateSource: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  103,
				},
			},
			possibleCandidates: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  104,
					},
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  102,
					},
				},
			},
			candidate: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				},
			},
		}, {
			name: "lower version candidate preferred over intermediate source",
			intermediateSource: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			possibleCandidates: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
				},
			},
			versionMap: map[string]mysqlctl.ServerVersion{
				"zone1-0000000100": {Major: 8, Minor: 4, Patch: 0},
				"zone1-0000000101": {Major: 8, Minor: 0, Patch: 35},
			},
			candidate: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				},
			},
		}, {
			name: "same version prefers intermediate source",
			intermediateSource: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			possibleCandidates: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			versionMap: map[string]mysqlctl.ServerVersion{
				"zone1-0000000100": {Major: 8, Minor: 0, Patch: 35},
				"zone1-0000000101": {Major: 8, Minor: 0, Patch: 35},
			},
			candidate: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
		}, {
			name: "unknown version intermediate source defers to known version candidate",
			intermediateSource: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			possibleCandidates: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
				},
			},
			versionMap: map[string]mysqlctl.ServerVersion{
				"zone1-0000000101": {Major: 8, Minor: 0, Patch: 35},
			},
			candidate: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := findCandidate(tt.intermediateSource, tt.possibleCandidates, tt.versionMap)
			if tt.candidate == nil {
				require.Nil(t, res)
			} else {
				require.NotNil(t, res)
				require.Equal(t, topoproto.TabletAliasString(tt.candidate.Alias), topoproto.TabletAliasString(res.Alias))
			}
		})
	}
}

func Test_getTabletsWithPromotionRules(t *testing.T) {
	var (
		primaryTablet = &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone-1",
				Uid:  1,
			},
			Type: topodatapb.TabletType_PRIMARY,
		}
		replicaTablet = &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone-1",
				Uid:  2,
			},
			Type: topodatapb.TabletType_REPLICA,
		}
		rdonlyTablet = &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone-1",
				Uid:  3,
			},
			Type: topodatapb.TabletType_RDONLY,
		}
		replicaCrossCellTablet = &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone-2",
				Uid:  2,
			},
			Type: topodatapb.TabletType_REPLICA,
		}
		rdonlyCrossCellTablet = &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone-2",
				Uid:  3,
			},
			Type: topodatapb.TabletType_RDONLY,
		}
	)
	allTablets := []*topodatapb.Tablet{primaryTablet, replicaTablet, rdonlyTablet, replicaCrossCellTablet, rdonlyCrossCellTablet}
	tests := []struct {
		name            string
		tablets         []*topodatapb.Tablet
		rule            promotionrule.CandidatePromotionRule
		filteredTablets []*topodatapb.Tablet
	}{
		{
			name:            "filter candidates with Neutral promotion rule",
			tablets:         allTablets,
			rule:            promotionrule.Neutral,
			filteredTablets: []*topodatapb.Tablet{primaryTablet, replicaTablet, replicaCrossCellTablet},
		},
		{
			name:            "filter candidates with MustNot promotion rule",
			tablets:         allTablets,
			rule:            promotionrule.MustNot,
			filteredTablets: []*topodatapb.Tablet{rdonlyTablet, rdonlyCrossCellTablet},
		},
		{
			name:            "filter candidates with Must promotion rule",
			tablets:         allTablets,
			rule:            promotionrule.Must,
			filteredTablets: nil,
		},
	}
	durability, _ := policy.GetDurabilityPolicy(policy.DurabilityNone)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := getTabletsWithPromotionRules(durability, tt.tablets, tt.rule)
			require.Equal(t, tt.filteredTablets, res)
		})
	}
}

func TestShardReplicationStatusesLogsSortedTablets(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	defer ts.Close()
	// Drained tablets are skipped, so no tablet manager calls are made.
	for _, uid := range []uint32{102, 100, 101} {
		testutil.AddTablet(ctx, t, ts, &topodatapb.Tablet{
			Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: uid},
			Keyspace: "ks",
			Shard:    "0",
			Type:     topodatapb.TabletType_DRAINED,
		}, nil)
	}

	logs := logtest.Capture(t, slog.LevelInfo)
	_, _, err := ShardReplicationStatuses(ctx, ts, nil, "ks", "0")
	require.NoError(t, err)
	record := logs.Record(t, "Gathering tablet replication status")
	assert.Equal(t, "INFO", record["level"])
	assert.Equal(t, []any{"zone1-0000000100", "zone1-0000000101", "zone1-0000000102"}, record["tablets"])
}

func TestGetBackupCandidates(t *testing.T) {
	var (
		primaryTablet = &topo.TabletInfo{
			Tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  1,
				},
				Type: topodatapb.TabletType_PRIMARY,
			},
		}
		replicaTablet = &topo.TabletInfo{
			Tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  2,
				},
				Type: topodatapb.TabletType_REPLICA,
			},
		}
		rdonlyTablet = &topo.TabletInfo{
			Tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  3,
				},
				Type: topodatapb.TabletType_RDONLY,
			},
		}
		spareTablet = &topo.TabletInfo{
			Tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  4,
				},
				Type: topodatapb.TabletType_SPARE,
			},
		}
	)
	tests := []struct {
		name     string
		in       []*topo.TabletInfo
		expected []*topo.TabletInfo
		status   []*replicationdatapb.Status
	}{
		{
			name:     "one primary tablet with status",
			in:       []*topo.TabletInfo{primaryTablet},
			expected: []*topo.TabletInfo{primaryTablet},
			status:   []*replicationdatapb.Status{{}},
		},
		{
			name:     "one primary tablet with no status",
			in:       []*topo.TabletInfo{primaryTablet},
			expected: []*topo.TabletInfo{primaryTablet},
			status:   []*replicationdatapb.Status{nil},
		},
		{
			name:     "4 tablets with no status",
			in:       []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet, spareTablet},
			expected: []*topo.TabletInfo{primaryTablet},
			status:   []*replicationdatapb.Status{nil, nil, nil, nil},
		},
		{
			name:     "4 tablets with full status",
			in:       []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet, spareTablet},
			expected: []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet, spareTablet},
			status:   []*replicationdatapb.Status{{}, {}, {}, {}},
		},
		{
			name:     "4 tablets with no primaryTablet status",
			in:       []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet, spareTablet},
			expected: []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet, spareTablet},
			status:   []*replicationdatapb.Status{nil, {}, {}, {}},
		},
		{
			name:     "4 tablets with no replicaTablet status",
			in:       []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet, spareTablet},
			expected: []*topo.TabletInfo{primaryTablet, rdonlyTablet, spareTablet},
			status:   []*replicationdatapb.Status{{}, nil, {}, {}},
		},
		{
			name:     "4 tablets with no rdonlyTablet status",
			in:       []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet, spareTablet},
			expected: []*topo.TabletInfo{primaryTablet, replicaTablet, spareTablet},
			status:   []*replicationdatapb.Status{{}, {}, nil, {}},
		},
		{
			name:     "4 tablets with no spareTablet status",
			in:       []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet, spareTablet},
			expected: []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet},
			status:   []*replicationdatapb.Status{{}, {}, {}, nil},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := GetBackupCandidates(tt.in, tt.status)
			require.Equal(t, tt.expected, res)
		})
	}
}

func TestChooseBackupTablet(t *testing.T) {
	tablet := func(uid uint32, tabletType topodatapb.TabletType) *topo.TabletInfo {
		return &topo.TabletInfo{
			Tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: uid},
				Type:  tabletType,
			},
		}
	}

	var (
		primaryTablet  = tablet(1, topodatapb.TabletType_PRIMARY)
		replicaTablet  = tablet(2, topodatapb.TabletType_REPLICA)
		replica2Tablet = tablet(3, topodatapb.TabletType_REPLICA)
		rdonlyTablet   = tablet(4, topodatapb.TabletType_RDONLY)
		spareTablet    = tablet(5, topodatapb.TabletType_SPARE)
	)

	tests := []struct {
		name        string
		tablets     []*topo.TabletInfo
		stats       []*replicationdatapb.Status
		tabletTypes []topodatapb.TabletType
		expected    *topo.TabletInfo
	}{
		{
			name:     "no types given picks the lowest lag of any backup type",
			tablets:  []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet},
			stats:    []*replicationdatapb.Status{nil, {ReplicationLagSeconds: 10}, {ReplicationLagSeconds: 2}},
			expected: rdonlyTablet,
		},
		{
			name:     "no types given never picks the primary, which reports zero lag",
			tablets:  []*topo.TabletInfo{primaryTablet, replicaTablet},
			stats:    []*replicationdatapb.Status{{ReplicationLagSeconds: 0}, {ReplicationLagSeconds: 9}},
			expected: replicaTablet,
		},
		{
			name:        "rdonly preferred even when the replica and primary have less lag",
			tablets:     []*topo.TabletInfo{primaryTablet, replicaTablet, rdonlyTablet},
			stats:       []*replicationdatapb.Status{{ReplicationLagSeconds: 0}, {ReplicationLagSeconds: 1}, {ReplicationLagSeconds: 30}},
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_REPLICA},
			expected:    rdonlyTablet,
		},
		{
			name:        "falls back to the next type when the preferred one has no tablet",
			tablets:     []*topo.TabletInfo{primaryTablet, replicaTablet},
			stats:       []*replicationdatapb.Status{nil, {ReplicationLagSeconds: 5}},
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_REPLICA},
			expected:    replicaTablet,
		},
		{
			name:        "falls back when the preferred tablet has unknown lag",
			tablets:     []*topo.TabletInfo{rdonlyTablet, replicaTablet},
			stats:       []*replicationdatapb.Status{{ReplicationLagUnknown: true}, {ReplicationLagSeconds: 5}},
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_REPLICA},
			expected:    replicaTablet,
		},
		{
			name:        "no fallback when only the preferred type is given",
			tablets:     []*topo.TabletInfo{primaryTablet, replicaTablet},
			stats:       []*replicationdatapb.Status{nil, {ReplicationLagSeconds: 5}},
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY},
			expected:    nil,
		},
		{
			name:        "lowest lag wins within the preferred type",
			tablets:     []*topo.TabletInfo{replicaTablet, replica2Tablet},
			stats:       []*replicationdatapb.Status{{ReplicationLagSeconds: 9}, {ReplicationLagSeconds: 3}},
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
			expected:    replica2Tablet,
		},
		{
			name:        "a listed primary never matches",
			tablets:     []*topo.TabletInfo{primaryTablet, replicaTablet},
			stats:       []*replicationdatapb.Status{{ReplicationLagSeconds: 0}, {ReplicationLagSeconds: 5}},
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_PRIMARY},
			expected:    nil,
		},
		{
			name:        "an earlier type still wins over a listed primary",
			tablets:     []*topo.TabletInfo{primaryTablet, rdonlyTablet},
			stats:       []*replicationdatapb.Status{{ReplicationLagSeconds: 0}, {ReplicationLagSeconds: 60}},
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_PRIMARY},
			expected:    rdonlyTablet,
		},
		{
			name:     "spare is eligible",
			tablets:  []*topo.TabletInfo{primaryTablet, spareTablet},
			stats:    []*replicationdatapb.Status{nil, {ReplicationLagSeconds: 7}},
			expected: spareTablet,
		},
		{
			name:     "a missing status does not select or panic",
			tablets:  []*topo.TabletInfo{replicaTablet, rdonlyTablet},
			stats:    []*replicationdatapb.Status{nil, nil},
			expected: nil,
		},
		{
			name:     "fewer stats than tablets does not panic",
			tablets:  []*topo.TabletInfo{replicaTablet, rdonlyTablet},
			stats:    []*replicationdatapb.Status{{ReplicationLagSeconds: 4}},
			expected: replicaTablet,
		},
		{
			name:     "no tablets at all",
			tablets:  nil,
			stats:    nil,
			expected: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expected, ChooseBackupTablet(tt.tablets, tt.stats, tt.tabletTypes))
		})
	}
}

func TestUnsupportedBackupTabletTypes(t *testing.T) {
	tests := []struct {
		name        string
		tabletTypes []topodatapb.TabletType
		expected    []topodatapb.TabletType
	}{
		{
			name:        "no types",
			tabletTypes: nil,
			expected:    nil,
		},
		{
			name:        "all supported",
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_REPLICA, topodatapb.TabletType_SPARE},
			expected:    nil,
		},
		{
			name:        "primary is reported",
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_PRIMARY},
			expected:    []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
		},
		{
			name:        "a type that cannot back up is reported",
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_DRAINED, topodatapb.TabletType_REPLICA},
			expected:    []topodatapb.TabletType{topodatapb.TabletType_DRAINED},
		},
		{
			name:        "reported in the order given",
			tabletTypes: []topodatapb.TabletType{topodatapb.TabletType_BACKUP, topodatapb.TabletType_REPLICA, topodatapb.TabletType_DRAINED},
			expected:    []topodatapb.TabletType{topodatapb.TabletType_BACKUP, topodatapb.TabletType_DRAINED},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expected, UnsupportedBackupTabletTypes(tt.tabletTypes))
		})
	}
}
