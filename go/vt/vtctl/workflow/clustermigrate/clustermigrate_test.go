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

package clustermigrate

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

func TestBuildInitialAndReadRoutes(t *testing.T) {
	meta := &clusterMigrateMeta{
		Workflow:       "to_fed",
		SourceKeyspace: "commerce",
		TargetKeyspace: "commerce",
		SourceCluster:  "local_topo",
		TargetCluster:  "fed_topo",
	}

	local := topo.KeyspaceRoute{Keyspace: "commerce"}
	toSource := topo.KeyspaceRoute{ExternalCluster: "local_topo", Keyspace: "commerce"}
	toTarget := topo.KeyspaceRoute{ExternalCluster: "fed_topo", Keyspace: "commerce"}

	srcInit, dstInit := buildInitialRoutes(meta)
	assert.Equal(t, map[string]topo.KeyspaceRoute{
		"commerce":         local,
		"commerce@replica": local,
		"commerce@rdonly":  local,
	}, srcInit)
	assert.Equal(t, map[string]topo.KeyspaceRoute{
		"commerce":         toSource,
		"commerce@replica": toSource,
		"commerce@rdonly":  toSource,
	}, dstInit)

	srcFwd, dstFwd := buildReadRoutes(meta, true, false, DirectionForward)
	assert.Equal(t, map[string]topo.KeyspaceRoute{"commerce@replica": toTarget}, srcFwd)
	assert.Equal(t, map[string]topo.KeyspaceRoute{"commerce@replica": local}, dstFwd)

	srcRev, dstRev := buildReadRoutes(meta, true, true, DirectionBackward)
	assert.Equal(t, map[string]topo.KeyspaceRoute{
		"commerce@replica": local,
		"commerce@rdonly":  local,
	}, srcRev)
	assert.Equal(t, map[string]topo.KeyspaceRoute{
		"commerce@replica": toSource,
		"commerce@rdonly":  toSource,
	}, dstRev)
}

func TestBuildReverseRuleFilter(t *testing.T) {
	parser := sqlparser.NewTestParser()

	unshardedShard := topo.NewShardInfo("commerce", "0", &topodatapb.Shard{}, nil)
	filter, err := buildReverseRuleFilter("orders", "commerce", "commerce", unshardedShard, unshardedShard, nil, nil, false)
	require.NoError(t, err)
	assert.Equal(t, "select * from `orders`", filter)

	shardedVSchema := &vschemapb.Keyspace{
		Sharded: true,
		Vindexes: map[string]*vschemapb.Vindex{
			"hash": {Type: "hash"},
		},
		Tables: map[string]*vschemapb.Table{
			"orders": {
				ColumnVindexes: []*vschemapb.ColumnVindex{
					{Columns: []string{"tenant_id", "id"}, Name: "hash"},
				},
			},
		},
	}
	ksSchema, err := vindexes.BuildKeyspaceSchema(shardedVSchema, "commerce", parser)
	require.NoError(t, err)

	shardedShard := topo.NewShardInfo("commerce", "-80", &topodatapb.Shard{
		KeyRange: &topodatapb.KeyRange{End: []byte{0x80}},
	}, nil)
	targetSplitShard := topo.NewShardInfo("commerce_fed", "-40", &topodatapb.Shard{
		KeyRange: &topodatapb.KeyRange{End: []byte{0x40}},
	}, nil)
	// Equal ranges with matching primary vindexes need no in_keyrange filter.
	filter, err = buildReverseRuleFilter("orders", "commerce", "commerce_fed", shardedShard, shardedShard, ksSchema, ksSchema, false)
	require.NoError(t, err)
	assert.Equal(t, "select * from `orders`", filter)

	// Unequal shard ranges qualify the vindex with toKs when present on target.
	filter, err = buildReverseRuleFilter("orders", "commerce", "commerce_fed", shardedShard, targetSplitShard, ksSchema, ksSchema, false)
	require.NoError(t, err)
	assert.Equal(t, "select * from `orders` where in_keyrange(tenant_id, id, 'commerce_fed.hash', '-80')", filter)

	// Sharded-to-unsharded falls back to the native vindex type when toKs has no vindex.
	filter, err = buildReverseRuleFilter("orders", "commerce", "commerce_fed", shardedShard, unshardedShard, ksSchema, nil, true)
	require.NoError(t, err)
	assert.Equal(t, "select * from `orders` where in_keyrange(tenant_id, id, 'hash', '-80')", filter)
}

func TestParseTabletTypes(t *testing.T) {
	p, r, ro, err := parseTabletTypes(nil)
	require.NoError(t, err)
	assert.True(t, p && r && ro)

	p, r, ro, err = parseTabletTypes([]topodatapb.TabletType{topodatapb.TabletType_REPLICA})
	require.NoError(t, err)
	assert.False(t, p)
	assert.True(t, r)
	assert.False(t, ro)

	_, _, _, err = parseTabletTypes([]topodatapb.TabletType{topodatapb.TabletType_BACKUP})
	require.Error(t, err)
}

func TestSwitchJournalResumeDecisions(t *testing.T) {
	preFwd := &clusterMigrateJournal{Direction: "forward", Phase: journalPhasePrePoNR}
	ponrFwd := &clusterMigrateJournal{Direction: "forward", Phase: journalPhasePoNR}
	ponrRev := &clusterMigrateJournal{Direction: "backward", Phase: journalPhasePoNR}

	assert.False(t, shouldResumePostPoNR(nil, DirectionForward, true))
	assert.False(t, shouldResumePostPoNR(preFwd, DirectionForward, true))
	assert.False(t, shouldResumePostPoNR(ponrFwd, DirectionForward, false))
	assert.False(t, shouldResumePostPoNR(ponrRev, DirectionForward, true))
	assert.True(t, shouldResumePostPoNR(ponrFwd, DirectionForward, true))
	assert.True(t, shouldResumePostPoNR(ponrRev, DirectionBackward, true))

	assert.True(t, shouldRecoverPrePoNR(preFwd, DirectionForward))
	assert.False(t, shouldRecoverPrePoNR(preFwd, DirectionBackward))
	assert.False(t, shouldRecoverPrePoNR(ponrFwd, DirectionForward))
}
