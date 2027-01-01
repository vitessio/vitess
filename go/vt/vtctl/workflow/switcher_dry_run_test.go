/*
Copyright 2024 The Vitess Authors.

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

package workflow

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	"vitess.io/vitess/go/vt/topotools"
)

func newTrafficSwitcherEnv(t *testing.T, tables []string, sourceKeyspaceName string, sourceShards []string, targetKeyspaceName string, targetShards []string, workflowName string) (*testEnv, *trafficSwitcher) {
	ctx := t.Context()
	schema := map[string]*tabletmanagerdatapb.SchemaDefinition{}
	for _, tableName := range tables {
		schema[tableName] = &tabletmanagerdatapb.SchemaDefinition{
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{
					Name:   tableName,
					Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
				},
			},
		}
	}

	sourceKeyspace := &testKeyspace{
		KeyspaceName: sourceKeyspaceName,
		ShardNames:   sourceShards,
	}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   targetShards,
	}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	env.tmc.schema = schema

	ts, _, err := env.ws.getWorkflowState(ctx, targetKeyspaceName, workflowName)
	require.NoError(t, err)
	return env, ts
}

func TestDropTargetVReplicationStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"0"}, "targetks", []string{"-80", "80-"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.dropTargetVReplicationStreams(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]

	// Make sure both the target streams are included in the logs
	assert.Contains(t, log, "-80")
	assert.Contains(t, log, "80-")
}

func TestStartReverseVReplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"-80", "80-"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.startReverseVReplication(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]

	// Make sure both the source tablets are included in the logs
	assert.Contains(t, log, "tablet:100")
	assert.Contains(t, log, "tablet:110")
}

func TestRemoveSourceTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"-80", "80-"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.removeSourceTables(ctx, RenameTable)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]

	assert.Contains(t, log, "Renaming")
	// Make sure both the source tablets are included in the logs
	assert.Contains(t, log, "tablet:100")
	assert.Contains(t, log, "tablet:110")

	err = dr.removeSourceTables(ctx, DropTable)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 2)
	log = drLog.logs[1]

	assert.Contains(t, log, "Dropping")
	// Make sure both the source tablets are included in the logs
	assert.Contains(t, log, "tablet:100")
	assert.Contains(t, log, "tablet:110")
}

func TestDropShards(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"-80", "80-"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.dropSourceShards(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]

	// Make sure both the source shards are included in the logs
	assert.Contains(t, log, "[-80]")
	assert.Contains(t, log, "[80-]")

	err = dr.dropTargetShards(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 2)
	log = drLog.logs[1]
	assert.Contains(t, log, "[0]")
}

func TestDropSourceReverseVReplicationStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1"}, "sourceks", []string{"-80", "80-"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.dropSourceReverseVReplicationStreams(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]

	// Make sure both the source streams are included in the logs
	assert.Contains(t, log, "-80")
	assert.Contains(t, log, "80-")
	assert.Contains(t, log, "wf1_reverse")
}

func TestDropSourceDeniedTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1", "t2"}, "sourceks", []string{"-80", "80-"}, "targetks", []string{"0"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.dropSourceDeniedTables(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]

	// Make sure both the source streams are included in the logs
	assert.Contains(t, log, "-80")
	assert.Contains(t, log, "80-")
	// Make sure both the tables are included in the logs
	assert.Contains(t, log, "t1")
	assert.Contains(t, log, "t2")
}

func TestDropTargetDeniedTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1", "t2"}, "sourceks", []string{"0"}, "targetks", []string{"-80", "80-"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.dropTargetDeniedTables(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]

	// Make sure both the target streams are included in the logs
	assert.Contains(t, log, "-80")
	assert.Contains(t, log, "80-")
	// Make sure both the tables are included in the logs
	assert.Contains(t, log, "t1")
	assert.Contains(t, log, "t2")
}

func TestRemoveTargetTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1", "t2"}, "sourceks", []string{"0"}, "targetks", []string{"-80", "80-"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.removeTargetTables(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]

	assert.Contains(t, log, "targetks")
	// Make sure both the target streams are included in the logs
	assert.Contains(t, log, "-80")
	assert.Contains(t, log, "80-")
	// Make sure both the tables are included in the logs
	assert.Contains(t, log, "t1")
	assert.Contains(t, log, "t2")
}

func TestSwitchKeyspaceReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	env, ts := newTrafficSwitcherEnv(t, []string{"t1", "t2"}, sourceKeyspaceName, []string{"0"}, targetKeyspaceName, []string{"-80", "80-"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.switchKeyspaceReads(ctx, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_RDONLY})
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]
	assert.Contains(t, log, fmt.Sprintf("keyspace %s to keyspace %s", sourceKeyspaceName, targetKeyspaceName))
	assert.Contains(t, log, "PRIMARY")
	assert.Contains(t, log, "RDONLY")
}

func TestSwitchShardReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	env, ts := newTrafficSwitcherEnv(t, []string{"t1", "t2"}, sourceKeyspaceName, []string{"0"}, targetKeyspaceName, []string{"-80", "80-"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	err := dr.switchShardReads(ctx, nil, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_RDONLY}, DirectionForward)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	log := drLog.logs[0]
	assert.Contains(t, log, fmt.Sprintf("keyspace %s to keyspace %s", sourceKeyspaceName, targetKeyspaceName))
	assert.Contains(t, log, "-80")
	assert.Contains(t, log, "80-")
	assert.Contains(t, log, "[0]")

	err = dr.switchShardReads(ctx, nil, []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_RDONLY}, DirectionBackward)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 2)
	log = drLog.logs[1]
	// Ensure the reverse direction is logged.
	assert.Contains(t, log, fmt.Sprintf("keyspace %s to keyspace %s", targetKeyspaceName, sourceKeyspaceName))
	assert.Contains(t, log, "-80")
	assert.Contains(t, log, "80-")
	assert.Contains(t, log, "[0]")
}

func TestChangeRouting(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	sourceKeyspaceName := "sourceks"
	targetKeyspaceName := "targetks"

	env, ts := newTrafficSwitcherEnv(t, []string{"t1", "t2"}, sourceKeyspaceName, []string{"0"}, targetKeyspaceName, []string{"-80", "80-"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	ts.migrationType = binlogdatapb.MigrationType_TABLES
	err := dr.changeRouting(ctx)
	require.NoError(t, err)
	assert.Len(t, drLog.logs, 2)
	assert.Contains(t, drLog.logs[0], fmt.Sprintf("keyspace %s to keyspace %s", sourceKeyspaceName, targetKeyspaceName))
	assert.Contains(t, drLog.logs[1], "t1")
	assert.Contains(t, drLog.logs[1], "t2")

	ts.migrationType = binlogdatapb.MigrationType_SHARDS
	err = dr.changeRouting(ctx)
	require.NoError(t, err)
	assert.Len(t, drLog.logs, 5)
	assert.Contains(t, drLog.logs[3], "false")
	assert.Contains(t, drLog.logs[3], "shard:0")
	assert.Contains(t, drLog.logs[4], "true")
	assert.Contains(t, drLog.logs[4], "shard:-80")
	assert.Contains(t, drLog.logs[4], "shard:80-")
}

func TestDeleteMirrorRulesDryRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	env, ts := newTrafficSwitcherEnv(t, []string{"t1", "t2"}, "sourceks", []string{"0"}, "targetks", []string{"-80", "80-"}, "wf1")
	defer env.close()

	drLog := NewLogRecorder()
	dr := switcherDryRun{
		ts:    ts,
		drLog: drLog,
	}

	// Without mirror rules for the workflow's tables, e.g. for a Reshard
	// workflow or a MoveTables workflow that never mirrored traffic, nothing
	// is logged.
	err := dr.deleteMirrorRules(ctx)
	require.NoError(t, err)
	require.Empty(t, drLog.logs)

	// With mirror rules for the workflow's tables, the dry run reports that
	// they will be deleted.
	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, map[string]map[string]float32{
		"sourceks.t1":         {"targetks.t1": 100},
		"sourceks.t1@replica": {"targetks.t1": 100},
		"sourceks.t1@rdonly":  {"targetks.t1": 100},
		"sourceks.t2":         {"targetks.t2": 50},
		"sourceks.t2@rdonly":  {"targetks.t2": 50},
		"otherks.unrelated":   {"anotherks.unrelated": 25},
	}))
	err = dr.deleteMirrorRules(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	assert.Contains(t, drLog.logs[0], "Mirror rules")

	// After a failed partial cleanup the global rules can already be gone
	// while a cell's SrvVSchema still has them. Publish the saved rules to the
	// cells and then clear only the global rules.
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))
	require.NoError(t, topotools.SaveMirrorRules(ctx, env.ts, nil))
	cellDrLog := NewLogRecorder()
	cellDr := switcherDryRun{
		ts:    ts,
		drLog: cellDrLog,
	}
	err = cellDr.deleteMirrorRules(ctx)
	require.NoError(t, err)
	require.Len(t, cellDrLog.logs, 1)
	assert.Contains(t, cellDrLog.logs[0], "Mirror rules")

	// A missing cell SrvVSchema fails dry run the same way as real cleanup.
	require.NoError(t, env.ts.DeleteSrvVSchema(ctx, defaultCellName))
	err = cellDr.deleteMirrorRules(ctx)
	require.ErrorContains(t, err, "node doesn't exist")

	// Partial and multi-tenant workflows cannot have mirror rules, so they are
	// skipped even when a cell SrvVSchema is missing.
	ts.isPartialMigration = true
	err = cellDr.deleteMirrorRules(ctx)
	require.NoError(t, err)
	require.Len(t, cellDrLog.logs, 1)
	ts.isPartialMigration = false

	ts.options = &vtctldatapb.WorkflowOptions{TenantId: "123"}
	err = cellDr.deleteMirrorRules(ctx)
	require.NoError(t, err)
	require.Len(t, cellDrLog.logs, 1)
	ts.options = nil

	// Reshard workflows are skipped even if matching mirror rules exist.
	ts.migrationType = binlogdatapb.MigrationType_SHARDS
	err = dr.deleteMirrorRules(ctx)
	require.NoError(t, err)
	require.Len(t, drLog.logs, 1)
	err = cellDr.deleteMirrorRules(ctx)
	require.NoError(t, err)
	require.Len(t, cellDrLog.logs, 1)
}
