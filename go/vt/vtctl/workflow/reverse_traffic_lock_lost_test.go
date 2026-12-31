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

package workflow

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"

	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// TestReverseTrafficKeepsOriginalWorkflowFrozenWhenLocksAreLost confirms that
// when ReverseTraffic loses a keyspace lock right after it recreates the
// original workflow's streams, before any journal is written, those streams
// are left frozen, as they were before the switch.
func TestReverseTrafficKeepsOriginalWorkflowFrozenWhenLocksAreLost(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	const (
		workflowName       = "wf1"
		tableName          = "t1"
		sourceKeyspaceName = "sourceks"
		targetKeyspaceName = "targetks"
	)
	sourceKeyspace := &testKeyspace{KeyspaceName: sourceKeyspaceName, ShardNames: []string{"0"}}
	targetKeyspace := &testKeyspace{KeyspaceName: targetKeyspaceName, ShardNames: []string{"-80", "80-"}}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	t.Cleanup(env.close)
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}

	// Writes were switched earlier, so ReverseTraffic runs wf1_reverse, whose
	// source keyspace, targetks, holds the original workflow wf1.
	env.tmc.reverse.Store(true)
	env.updateTableRoutingRules(t, ctx, allTabletTypes, []string{tableName},
		sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)

	// Every statement that targetks's primaries run once wf1's streams are
	// recreated, by tablet UID, in order.
	var mu sync.Mutex
	recorded := make(map[uint32][]string)
	record := func(_ context.Context, tablet *topodatapb.Tablet, query string) {
		mu.Lock()
		defer mu.Unlock()
		recorded[tablet.Alias.Uid] = append(recorded[tablet.Alias.Uid], query)
	}
	var loseLocks sync.Once
	createWFQR := &queryResult{
		query:  "/insert into _vt.vreplication.*",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(ctx context.Context, tablet *topodatapb.Tablet, query string) {
			record(ctx, tablet, query)
			// The keyspace locks are lost once the streams are recreated.
			loseLocks.Do(func() {
				env.topoFactory.AddOperationError(memorytopo.CheckLock, "^keyspaces/",
					errors.New("lock lease expired"))
			})
		},
	}
	// Whatever targetks's primaries run afterwards is accepted and recorded,
	// so that the check below doesn't depend on how wf1 is kept frozen.
	anyQR := &queryResult{
		query:            "/.*",
		result:           &querypb.QueryResult{},
		beforeReturnHook: record,
	}

	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
		query:  "/select vrepl_id, table_name, lastpk from _vt.copy_state.*",
		result: &querypb.QueryResult{},
	})
	for range targetKeyspace.ShardNames { // Per stream
		env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
			query:  "/select val from _vt.resharding_journal.*",
			result: &querypb.QueryResult{},
		})
	}
	for range targetKeyspace.ShardNames { // Per stream
		env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
			query:  fmt.Sprintf("LOCK TABLES `%s` READ", tableName),
			result: &querypb.QueryResult{},
		})
	}
	for range targetKeyspace.ShardNames { // Per stream of wf1_reverse
		env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
			query:  "/update _vt.vreplication set state='Stopped', message='stopped for cutover' where id=.*",
			result: &querypb.QueryResult{},
		})
	}
	// Each target shard's primary has one wf1 stream, which is deleted and
	// recreated.
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
		query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
			targetKeyspaceName, workflowName),
		result: &querypb.QueryResult{},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, createWFQR)
	for range 3 {
		env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, anyQR)
	}

	_, err := env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:    targetKeyspaceName,
		Workflow:    workflowName,
		Direction:   int32(DirectionBackward),
		TabletTypes: allTabletTypes,
	})
	require.ErrorContains(t, err, "locks were lost")
	require.ErrorContains(t, err, "lock lease expired")

	// Every expected query up to the recreation of wf1's streams ran.
	env.tmc.mu.Lock()
	for tabletID, queries := range env.tmc.vrQueries {
		for _, query := range queries {
			assert.Same(t, anyQR, query, "query %q not run on tablet %d", query.query, tabletID)
		}
	}
	env.tmc.mu.Unlock()

	// wf1's streams were recreated on each target shard's primary, no journal
	// was created, and the last statement there that sets wf1's message left
	// it frozen.
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, recorded, len(targetKeyspace.ShardNames))
	frozenMessage := fmt.Sprintf("'%s'", Frozen)
	wf1Filter := regexp.MustCompile(fmt.Sprintf(`workflow\s*=\s*'%s'`, workflowName))
	setMessage := regexp.MustCompile(`message\s*=\s*'([^']*)'`)
	for tabletID, queries := range recorded {
		require.True(t, strings.HasPrefix(queries[0], "insert into _vt.vreplication"),
			"tablet %d: %s", tabletID, queries[0])
		frozen := strings.Contains(queries[0], frozenMessage)
		for _, query := range queries[1:] {
			assert.NotContains(t, query, "insert into _vt.resharding_journal", "tablet %d", tabletID)
			if !wf1Filter.MatchString(query) {
				continue
			}
			if match := setMessage.FindStringSubmatch(query); match != nil {
				frozen = match[1] == Frozen
			}
		}
		assert.True(t, frozen, "tablet %d: the original workflow's recreated stream is not frozen: %q",
			tabletID, queries)
	}
}

// sequenceHookTMClient runs a hook once the sequence tables are updated.
type sequenceHookTMClient struct {
	*testTMClient
	afterUpdate func()
}

func (tmc *sequenceHookTMClient) UpdateSequenceTables(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.UpdateSequenceTablesRequest) (*tabletmanagerdatapb.UpdateSequenceTablesResponse, error) {
	defer tmc.afterUpdate()
	return tmc.testTMClient.UpdateSequenceTables(ctx, tablet, req)
}

// TestReverseTrafficKeepsOriginalWorkflowFrozenWhenLocksAreLostAfterSequences
// confirms that the original workflow is also left frozen when the keyspace
// locks are lost later, while initializing the target sequences, which is the
// last step before the journal is created.
func TestReverseTrafficKeepsOriginalWorkflowFrozenWhenLocksAreLostAfterSequences(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	// Sequences are only initialized when moving from an unsharded keyspace to
	// a sharded one, which here is the direction of the reversal.
	env := newTestEnv(t, ctx, defaultCellName,
		&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"-80", "80-"}},
		&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"0"}})
	t.Cleanup(env.close)
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		"t1": {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{Name: "t1", Schema: "CREATE TABLE t1 (id BIGINT, PRIMARY KEY (id))"},
			},
		},
	}
	require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name: "sourceks",
		Keyspace: &vschemapb.Keyspace{
			Sharded:  true,
			Vindexes: map[string]*vschemapb.Vindex{"hash": {Type: "hash"}},
			Tables: map[string]*vschemapb.Table{
				"t1": {
					ColumnVindexes: []*vschemapb.ColumnVindex{{Column: "id", Name: "hash"}},
					AutoIncrement:  &vschemapb.AutoIncrement{Column: "id", Sequence: "seqks.t1_seq"},
				},
			},
		},
	}))
	env.addTablet(t, ctx, 300, "seqks", "0", topodatapb.TabletType_PRIMARY, true)
	require.NoError(t, env.ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name:     "seqks",
		Keyspace: &vschemapb.Keyspace{Tables: map[string]*vschemapb.Table{"t1_seq": {Type: "sequence"}}},
	}))
	require.NoError(t, env.ts.RebuildSrvVSchema(ctx, nil))
	env.tmc.reverse.Store(true)
	env.updateTableRoutingRules(t, ctx, allTabletTypes, []string{"t1"}, "sourceks", "targetks", "targetks")

	var sequencesUpdated bool
	env.ws = NewServer(vtenv.NewTestEnv(), env.ts, &sequenceHookTMClient{
		testTMClient: env.tmc,
		afterUpdate: func() {
			sequencesUpdated = true
			env.topoFactory.AddOperationError(memorytopo.CheckLock, "^keyspaces/", errors.New("lock lease expired"))
		},
	})

	expect := func(keyspace, query string) {
		env.tmc.expectVRQueryResultOnKeyspaceTablets(keyspace, &queryResult{query: query, result: &querypb.QueryResult{}})
	}
	expect("sourceks", "/select vrepl_id, table_name, lastpk from _vt.copy_state.*")
	expect("sourceks", "/update _vt.vreplication set state='Stopped', message='stopped for cutover' where id=.*")
	// Switching reads and switching writes each check the journal.
	expect("targetks", "/select val from _vt.resharding_journal.*")
	expect("targetks", "/select val from _vt.resharding_journal.*")
	for range lockTablesCycles {
		expect("targetks", "LOCK TABLES `t1` READ")
	}
	expect("targetks", "delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'")
	for range 2 { // Per stream
		expect("targetks", "/insert into _vt.vreplication .*options, message\\) values \\('wf1'.*'Stopped'.*'FROZEN'\\)$")
	}

	// No other queries are expected, so creating the journal or changing the
	// original workflow's streams again would fail with a different error.
	_, err := env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:                  "targetks",
		Workflow:                  "wf1",
		Direction:                 int32(DirectionBackward),
		TabletTypes:               allTabletTypes,
		InitializeTargetSequences: true,
	})
	require.ErrorContains(t, err, "locks were lost")
	require.True(t, sequencesUpdated)
	for tabletID, queries := range env.tmc.vrQueries {
		assert.Empty(t, queries, "queries not run on tablet %d", tabletID)
	}
}

// TestReverseTrafficRetryAfterUnfreezeFails confirms that when clearing the
// original workflow's frozen message fails, which is after the journal was
// created, running ReverseTraffic again finds that journal and only finishes
// the switch.
func TestReverseTrafficRetryAfterUnfreezeFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	env := newTestEnv(t, ctx, defaultCellName,
		&testKeyspace{KeyspaceName: "sourceks", ShardNames: []string{"0"}},
		&testKeyspace{KeyspaceName: "targetks", ShardNames: []string{"-80", "80-"}})
	t.Cleanup(env.close)
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		"t1": {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
				{Name: "t1", Schema: "CREATE TABLE t1 (id BIGINT, PRIMARY KEY (id))"},
			},
		},
	}
	env.tmc.reverse.Store(true)
	env.updateTableRoutingRules(t, ctx, allTabletTypes, []string{"t1"}, "sourceks", "targetks", "targetks")

	const unfreeze = "update _vt.vreplication set message = '' where db_name='vt_targetks' and workflow='wf1'"
	req := &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:    "targetks",
		Workflow:    "wf1",
		Direction:   int32(DirectionBackward),
		TabletTypes: allTabletTypes,
	}
	expect := func(keyspace, query string) {
		env.tmc.expectVRQueryResultOnKeyspaceTablets(keyspace, &queryResult{query: query, result: &querypb.QueryResult{}})
	}
	requireAllQueriesRun := func() {
		t.Helper()
		for tabletID, queries := range env.tmc.vrQueries {
			require.Empty(t, queries, "queries not run on tablet %d", tabletID)
		}
	}

	// The first attempt creates the journal and switches the traffic, but
	// fails to clear the message on one of the two shards.
	expect("sourceks", "/select vrepl_id, table_name, lastpk from _vt.copy_state.*")
	for range 2 { // Per stream
		expect("sourceks", "/update _vt.vreplication set state='Stopped', message='stopped for cutover' where id=.*")
	}
	// Switching reads and switching writes each check the journal.
	expect("targetks", "/select val from _vt.resharding_journal.*")
	expect("targetks", "/select val from _vt.resharding_journal.*")
	for range lockTablesCycles {
		expect("targetks", "LOCK TABLES `t1` READ")
	}
	expect("targetks", "delete from _vt.vreplication where db_name = 'vt_targetks' and workflow = 'wf1'")
	expect("targetks", "/insert into _vt.vreplication .*'wf1'.*'FROZEN'")
	var journalID string
	env.tmc.expectVRQueryResultOnKeyspaceTablets("targetks", &queryResult{
		query:  "/insert into _vt.resharding_journal.*",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(_ context.Context, _ *topodatapb.Tablet, query string) {
			if match := regexp.MustCompile(`values \((\d+),`).FindStringSubmatch(query); match != nil {
				journalID = match[1]
			}
		},
	})
	env.tmc.expectVRQuery(startingTargetTabletUID, unfreeze, &sqltypes.Result{})
	failedUID := startingTargetTabletUID + tabletUIDStep
	env.tmc.vrQueries[failedUID] = append(env.tmc.vrQueries[failedUID], &queryResult{query: unfreeze, err: errors.New("tablet unavailable")})

	_, err := env.ws.WorkflowSwitchTraffic(ctx, req)
	require.ErrorContains(t, err, "failed to unfreeze the original workflow wf1 in the targetks keyspace")
	require.ErrorContains(t, err, "tablet unavailable")
	requireAllQueriesRun()
	require.NotEmpty(t, journalID)

	// The retry looks for that same journal and finds it. It then must not stop
	// or recreate any streams: it only clears the message, on both shards, and
	// freezes the reverse workflow.
	journalQR := &queryResult{
		query: "select val from _vt.resharding_journal where id=" + journalID,
		result: sqltypes.ResultToProto3(sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("val", "blob"), fmt.Sprintf(`id:%s migration_type:TABLES tables:"t1"`, journalID))),
	}
	env.tmc.expectVRQueryResultOnKeyspaceTablets("targetks", journalQR)
	env.tmc.expectVRQueryResultOnKeyspaceTablets("targetks", journalQR)
	expect("targetks", unfreeze)
	expect("sourceks", "update _vt.vreplication set message = 'FROZEN' where db_name='vt_sourceks' and workflow='wf1_reverse'")

	resp, err := env.ws.WorkflowSwitchTraffic(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "Reads Not Switched. Writes Not Switched", resp.CurrentState)
	requireAllQueriesRun()
}
