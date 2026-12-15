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

package wrangler

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/ptr"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vschema"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vtctl/workflow"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

var noResult = &sqltypes.Result{}

func getMoveTablesWorkflow(t *testing.T, cells, tabletTypes string) *VReplicationWorkflow {
	p := &VReplicationWorkflowParams{
		Workflow:                        "wf1",
		SourceKeyspace:                  "sourceks",
		TargetKeyspace:                  "targetks",
		Tables:                          "customer,corder",
		Cells:                           cells,
		TabletTypes:                     tabletTypes,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
		OnDDL:                           binlogdatapb.OnDDLAction_EXEC.String(),
	}
	mtwf := &VReplicationWorkflow{
		workflowType: MoveTablesWorkflow,
		ctx:          t.Context(),
		wr:           nil,
		params:       p,
		ts:           nil,
		ws:           nil,
	}
	return mtwf
}

func testComplete(t *testing.T, vrwf *VReplicationWorkflow) error {
	_, err := vrwf.Complete()
	return err
}

func TestReshardingWorkflowErrorsAndMisc(t *testing.T) {
	mtwf := getMoveTablesWorkflow(t, "cell1,cell2", "replica,rdonly")
	require.False(t, mtwf.Exists())
	mtwf.ws = &workflow.State{}
	require.True(t, mtwf.Exists())
	require.Errorf(t, testComplete(t, mtwf), ErrWorkflowNotFullySwitched)
	mtwf.ws.WritesSwitched = true
	require.Errorf(t, mtwf.Cancel(), ErrWorkflowPartiallySwitched)

	tabletTypes, _, err := discovery.ParseTabletTypesAndOrder(mtwf.params.TabletTypes)
	require.NoError(t, err)

	require.ElementsMatch(t, mtwf.getCellsAsArray(), []string{"cell1", "cell2"})
	require.ElementsMatch(t, tabletTypes, []topodata.TabletType{topodata.TabletType_REPLICA, topodata.TabletType_RDONLY})
	hasReplica, hasRdonly, hasPrimary, err := mtwf.parseTabletTypes()
	require.NoError(t, err)
	require.True(t, hasReplica)
	require.True(t, hasRdonly)
	require.False(t, hasPrimary)

	mtwf.params.TabletTypes = "replica,rdonly,primary"
	tabletTypes, _, err = discovery.ParseTabletTypesAndOrder(mtwf.params.TabletTypes)
	require.NoError(t, err)
	require.ElementsMatch(t, tabletTypes,
		[]topodata.TabletType{topodata.TabletType_REPLICA, topodata.TabletType_RDONLY, topodata.TabletType_PRIMARY})

	hasReplica, hasRdonly, hasPrimary, err = mtwf.parseTabletTypes()
	require.NoError(t, err)
	require.True(t, hasReplica)
	require.True(t, hasRdonly)
	require.True(t, hasPrimary)
}

func expectCanSwitchQueries(t *testing.T, tme *testMigraterEnv, keyspace, state string, currentLag int64) {
	now := time.Now().Unix()
	rowTemplate := "1|||||%s|vt_%s|%d|%d|0|0|||"
	row := fmt.Sprintf(rowTemplate, state, keyspace, now, now-currentLag)
	replicationResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"id|source|pos|stop_pos|max_replication_lag|state|db_name|time_updated|transaction_timestamp|time_heartbeat|time_throttled|component_throttled|message|tags",
		"int64|varchar|int64|int64|int64|varchar|varchar|int64|int64|int64|int64|varchar|varchar|varchar"),
		row)
	copyStateResult := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("vrepl_id|table|lastpk", "int64|varchar|varchar"),
		"1|t1|pk1",
		"1|t2|pk2",
	)

	for _, db := range tme.dbTargetClients {
		db.addInvariant(streamExtInfoKs2, replicationResult)

		if state == "Copying" {
			db.addInvariant(fmt.Sprintf(copyStateQuery, "1", "1"), copyStateResult)
		} else {
			db.addInvariant(fmt.Sprintf(copyStateQuery, "1", "1"), noResult)
		}
	}
}

// TestCanSwitch validates the logic to determine if traffic can be switched or not
func TestCanSwitch(t *testing.T) {
	var wf *VReplicationWorkflow
	ctx := t.Context()
	workflowName := "test"
	p := &VReplicationWorkflowParams{
		Workflow:       workflowName,
		SourceKeyspace: "ks1",
		TargetKeyspace: "ks2",
		Tables:         "t1,t2",
		Cells:          "cell1,cell2",
		TabletTypes:    "replica,rdonly,primary",
		Timeout:        DefaultActionTimeout,
	}
	tme := newTestTableMigrater(ctx, t)
	defer tme.stopTablets(t)
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	expectCopyProgressQueries(t, tme)

	type testCase struct {
		name                  string
		state                 string
		streamLag, allowedLag int64 /* seconds */
		expectedReason        *regexp.Regexp
	}

	testCases := []testCase{
		{"In Copy Phase", binlogdatapb.VReplicationWorkflowState_Copying.String(), 0, 0, regexp.MustCompile(cannotSwitchCopyIncomplete)},
		{"High Lag", binlogdatapb.VReplicationWorkflowState_Running.String(), 6, 5, regexp.MustCompile(strings.ReplaceAll(cannotSwitchHighLag, "%d", "(\\d+)"))},
		{"Acceptable Lag", binlogdatapb.VReplicationWorkflowState_Running.String(), 4, 5, nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expectCanSwitchQueries(t, tme, "ks2", tc.state, tc.streamLag)
			p.MaxAllowedTransactionLagSeconds = tc.allowedLag
			reason, err := wf.canSwitch("ks2", workflowName)
			require.NoError(t, err)

			if tc.expectedReason != nil {
				require.Regexp(t, tc.expectedReason, reason)

				m := tc.expectedReason.FindStringSubmatch(reason)
				switch tc.expectedReason.NumSubexp() {
				case 0:
					// cannotSwitchCopyIncomplete, nothing else to do
				case 2:
					// cannotSwitchHighLag, assert streamLag > allowedLag
					curLag, err := strconv.ParseInt(m[1], 10, 64)
					require.NoError(t, err, "could not parse current lag %s as int", m[1])

					allowedLag, err := strconv.ParseInt(m[2], 10, 64)
					require.NoError(t, err, "could not parse allowed lag %s as int", m[2])

					require.Greater(t, curLag, allowedLag, "current lag %d should be strictly greater than allowed lag %d (from reason %q)", curLag, allowedLag, reason)
				default:
					// unexpected regexp, fail loudly
					require.Failf(t, "unknown reason regexp", "%s -- did you add a new test case?", tc.expectedReason)
				}
			} else {
				require.Empty(t, reason, "should be able to switch, but cannot because %s", reason)
			}
		})
	}
}

func TestCopyProgress(t *testing.T) {
	var err error
	var wf *VReplicationWorkflow
	ctx := t.Context()
	workflowName := "test"
	p := &VReplicationWorkflowParams{
		Workflow:       workflowName,
		SourceKeyspace: "ks1",
		TargetKeyspace: "ks2",
		Tables:         "t1,t2",
		Cells:          "cell1,cell2",
		TabletTypes:    "replica,rdonly,primary",
		Timeout:        DefaultActionTimeout,
	}
	tme := newTestTableMigrater(ctx, t)
	defer tme.stopTablets(t)
	wf, err = tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())

	expectCopyProgressQueries(t, tme)

	var cp *CopyProgress
	cp, err = wf.GetCopyProgress()
	require.NoError(t, err)
	log.Info(fmt.Sprintf("CopyProgress is %+v,%+v", (*cp)["t1"], (*cp)["t2"]))

	require.Equal(t, int64(800), (*cp)["t1"].SourceRowCount)
	require.Equal(t, int64(200), (*cp)["t1"].TargetRowCount)
	require.Equal(t, int64(4000), (*cp)["t1"].SourceTableSize)
	require.Equal(t, int64(2000), (*cp)["t1"].TargetTableSize)

	require.Equal(t, int64(2000), (*cp)["t2"].SourceRowCount)
	require.Equal(t, int64(400), (*cp)["t2"].TargetRowCount)
	require.Equal(t, int64(4000), (*cp)["t2"].SourceTableSize)
	require.Equal(t, int64(1000), (*cp)["t2"].TargetTableSize)
}

func expectCopyProgressQueries(t *testing.T, tme *testMigraterEnv) {
	db := tme.tmeDB
	query := "select distinct table_name from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = 1"
	rows := []string{"t1", "t2"}
	result := sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"table_name",
		"varchar"),
		rows...)
	db.AddQuery(query, result)
	query = "select distinct table_name from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = 2"
	db.AddQuery(query, result)

	query = "select table_name, table_rows, data_length from information_schema.tables where table_schema = 'vt_ks2' and table_name in ('t1','t2')"
	result = sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"table_name|table_rows|data_length",
		"varchar|int64|int64"),
		"t1|100|1000",
		"t2|200|500")
	db.AddQuery(query, result)

	query = "select table_name, table_rows, data_length from information_schema.tables where table_schema = 'vt_ks1' and table_name in ('t1','t2')"
	result = sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"table_name|table_rows|data_length",
		"varchar|int64|int64"),
		"t1|400|2000",
		"t2|1000|2000")
	db.AddQuery(query, result)

	for _, id := range []int{1, 2} {
		query = fmt.Sprintf("select distinct 1 from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = %d", id)
		result = sqltypes.MakeTestResult(sqltypes.MakeTestFields(
			"dummy",
			"int64"),
			"1")
		db.AddQuery(query, result)
	}
}

const defaultMaxAllowedTransactionLagSeconds = 30

func TestMoveTablesV2(t *testing.T) {
	ctx := t.Context()
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks1",
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "REPLICA,RDONLY,PRIMARY",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
		OnDDL:                           binlogdatapb.OnDDLAction_STOP.String(),
	}
	tme := newTestTableMigrater(ctx, t)
	defer tme.stopTablets(t)
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)
	tme.expectNoPreviousJournals()
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, WorkflowStateAllSwitched, wf.CurrentState())

	tme.expectNoPreviousJournals()
	tme.expectNoPreviousReverseJournals()
	require.NoError(t, testReverse(t, wf))
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
}

// TestPartialMoveTables ensures that shard by shard migrations work
// as expected. This test moves tables from one sharded keyspace (ks1)
// to another sharded keyspace (ks2), but only for the -80 shard.
func TestPartialMoveTables(t *testing.T) {
	ctx := t.Context()
	shards := []string{"-80", "80-"}
	shardsToMove := shards[0:1]
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		WorkflowType:                    MoveTablesWorkflow,
		SourceKeyspace:                  "ks1",
		SourceShards:                    shardsToMove, // shard by shard
		TargetShards:                    shardsToMove, // shard by shard
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "REPLICA,RDONLY,PRIMARY",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
		OnDDL:                           binlogdatapb.OnDDLAction_STOP.String(),
	}
	tme := newTestTablePartialMigrater(ctx, t, shards, shards[0:1], "select * %s")
	defer tme.stopTablets(t)

	// Add the schema for the primary tablets, so that we don't fail while applying the denied table rules.
	schm := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name: "t1",
		}, {
			Name: "t2",
		}},
	}
	for _, primary := range append(tme.sourcePrimaries, tme.targetPrimaries...) {
		primary.FakeMysqlDaemon.Schema = schm
	}

	// Save some unrelated shard routing rules to be sure that
	// they don't interfere in any way.
	srr, err := tme.ts.GetShardRoutingRules(ctx)
	require.NoError(t, err)
	srr.Rules = append(srr.Rules, []*vschema.ShardRoutingRule{
		{
			FromKeyspace: "wut",
			Shard:        "40-80",
			ToKeyspace:   "bloop",
		},
		{
			FromKeyspace: "haylo",
			Shard:        "-80",
			ToKeyspace:   "blarg",
		},
	}...)
	err = tme.ts.SaveShardRoutingRules(ctx, srr)
	require.NoError(t, err)

	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	require.True(t, wf.ts.isPartialMigration, "expected partial shard migration")

	// The default shard routing rule for the keyspace's other shard would
	// normally be put in place, but the unit test does not execute the
	// wrangler.MoveTables function which adds all of the default shard
	// routing rules in the topo for the keyspace when the first workflow
	// is run against it. So we simulate it here.
	srr, err = tme.ts.GetShardRoutingRules(ctx)
	require.NoError(t, err)
	srr.Rules = append(srr.Rules, &vschema.ShardRoutingRule{
		FromKeyspace: "ks2",
		Shard:        "80-",
		ToKeyspace:   "ks1",
	})
	err = tme.ts.SaveShardRoutingRules(ctx, srr)
	require.NoError(t, err)

	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)
	tme.expectNoPreviousJournals()
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, "Reads partially switched, for shards: -80. Writes partially switched, for shards: -80", wf.CurrentState())
	require.NoError(t, err)

	tme.expectNoPreviousJournals()
	tme.expectNoPreviousReverseJournals()
	require.NoError(t, testReverse(t, wf))
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
}

func TestPartialMoveTablesCancel(t *testing.T) {
	ctx := t.Context()
	shards := []string{"-80", "80-"}
	shardsToMove := shards[0:1]
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		WorkflowType:                    MoveTablesWorkflow,
		SourceKeyspace:                  "ks1",
		SourceShards:                    shardsToMove,
		TargetShards:                    shardsToMove,
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "REPLICA,RDONLY,PRIMARY",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
		OnDDL:                           binlogdatapb.OnDDLAction_STOP.String(),
	}

	t.Run("refuses cancel after shard writes are switched", func(t *testing.T) {
		tme := newTestTablePartialMigrater(ctx, t, shards, shardsToMove, "select * %s")
		defer tme.stopTablets(t)

		srr, err := tme.ts.GetShardRoutingRules(ctx)
		require.NoError(t, err)
		srr.Rules = []*vschema.ShardRoutingRule{
			{FromKeyspace: "ks1", Shard: "-80", ToKeyspace: "ks2"},
			{FromKeyspace: "ks2", Shard: "80-", ToKeyspace: "ks1"},
		}
		require.NoError(t, tme.ts.SaveShardRoutingRules(ctx, srr))
		defaultTableRules := map[string][]string{
			"t1":     {"ks1.t1"},
			"ks1.t1": {"ks1.t1"},
			"ks2.t1": {"ks1.t1"},
			"t2":     {"ks1.t2"},
			"ks1.t2": {"ks1.t2"},
			"ks2.t2": {"ks1.t2"},
		}
		require.NoError(t, topotools.SaveRoutingRules(ctx, tme.ts, defaultTableRules))

		wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
		require.NoError(t, err)
		require.True(t, wf.ts.isPartialMigration)

		err = wf.Cancel()
		require.EqualError(t, err, ErrWorkflowPartiallySwitched)

		gotSRR, err := topotools.GetShardRoutingRules(ctx, tme.ts)
		require.NoError(t, err)
		require.Equal(t, map[string]string{
			"ks1.-80": "ks2",
			"ks2.80-": "ks1",
		}, gotSRR)

		gotRR, err := topotools.GetRoutingRules(ctx, tme.ts)
		require.NoError(t, err)
		require.Equal(t, defaultTableRules, gotRR)
	})

	t.Run("allows cancel when only sibling shard writes are switched", func(t *testing.T) {
		tme := newTestTablePartialMigrater(ctx, t, shards, shardsToMove, "select * %s")
		defer tme.stopTablets(t)

		srr, err := tme.ts.GetShardRoutingRules(ctx)
		require.NoError(t, err)
		srr.Rules = []*vschema.ShardRoutingRule{
			{FromKeyspace: "ks2", Shard: "-80", ToKeyspace: "ks1"},
			{FromKeyspace: "ks1", Shard: "80-", ToKeyspace: "ks2"},
		}
		require.NoError(t, tme.ts.SaveShardRoutingRules(ctx, srr))
		require.NoError(t, topotools.SaveRoutingRules(ctx, tme.ts, map[string][]string{
			"t1":     {"ks1.t1"},
			"ks1.t1": {"ks1.t1"},
			"ks2.t1": {"ks1.t1"},
			"t2":     {"ks1.t2"},
			"ks1.t2": {"ks1.t2"},
			"ks2.t2": {"ks1.t2"},
		}))

		expectMoveTablesQueries(t, tme, p)
		wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
		require.NoError(t, err)
		require.True(t, wf.ts.isPartialMigration)

		expectMoveTablesQueries(t, tme, p)
		require.NoError(t, wf.Cancel())

		gotSRR, err := topotools.GetShardRoutingRules(ctx, tme.ts)
		require.NoError(t, err)
		require.Equal(t, map[string]string{
			"ks1.80-": "ks2",
		}, gotSRR)
	})

	t.Run("refuses cancel after table writes are switched", func(t *testing.T) {
		tme := newTestTablePartialMigrater(ctx, t, shards, shardsToMove, "select * %s")
		defer tme.stopTablets(t)

		// Empty shard routing rules, with table routing rules switched by changeWriteRoute.
		require.NoError(t, tme.ts.SaveShardRoutingRules(ctx, &vschema.ShardRoutingRules{}))
		switchedTableRules := map[string][]string{
			"t1":     {"ks2.t1"},
			"ks1.t1": {"ks2.t1"},
			"t2":     {"ks2.t2"},
			"ks1.t2": {"ks2.t2"},
		}
		require.NoError(t, topotools.SaveRoutingRules(ctx, tme.ts, switchedTableRules))

		wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
		require.NoError(t, err)
		require.True(t, wf.ts.isPartialMigration)

		err = wf.Cancel()
		require.EqualError(t, err, ErrWorkflowPartiallySwitched)

		gotRR, err := topotools.GetRoutingRules(ctx, tme.ts)
		require.NoError(t, err)
		require.Equal(t, switchedTableRules, gotRR)
	})

	t.Run("allows partial reverse check with default MoveTables Create routing rules", func(t *testing.T) {
		tme := newTestTablePartialMigrater(ctx, t, shards, shardsToMove, "select * %s")
		defer tme.stopTablets(t)

		wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
		require.NoError(t, err)
		require.True(t, wf.ts.isPartialMigration)

		// Flip traffic switcher fields to match partial _reverse while writes are
		// on ks2 and default Create table routing rules still point to ks1.
		wf.ts.sourceKeyspace = "ks2"
		wf.ts.targetKeyspace = "ks1"
		wf.ts.workflow = workflow.ReverseWorkflowName(wf.ts.workflow)
		require.NoError(t, topotools.SaveShardRoutingRules(ctx, tme.ts, map[string]string{
			"ks1.-80": "ks2",
			"ks2.80-": "ks1",
		}))
		require.NoError(t, topotools.SaveRoutingRules(ctx, tme.ts, map[string][]string{
			"t1":     {"ks1.t1"},
			"ks1.t1": {"ks1.t1"},
			"ks2.t1": {"ks1.t1"},
			"t2":     {"ks1.t2"},
			"ks1.t2": {"ks1.t2"},
			"ks2.t2": {"ks1.t2"},
		}))

		switched, err := workflow.PartialWorkflowWritesSwitched(ctx, wf.ts)
		require.NoError(t, err)
		require.False(t, switched)
	})

	t.Run("DropTargets refuses cleanup under keyspace locks when shard or table writes are switched", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			shardRules map[string]string
			tableRules map[string][]string
		}{
			{
				name: "shard routing switched",
				shardRules: map[string]string{
					"ks1.-80": "ks2",
					"ks2.80-": "ks1",
				},
				tableRules: map[string][]string{
					"t1":     {"ks1.t1"},
					"ks1.t1": {"ks1.t1"},
					"ks2.t1": {"ks1.t1"},
					"t2":     {"ks1.t2"},
					"ks1.t2": {"ks1.t2"},
					"ks2.t2": {"ks1.t2"},
				},
			},
			{
				name:       "table routing switched",
				shardRules: map[string]string{},
				tableRules: map[string][]string{
					"t1":     {"ks2.t1"},
					"ks1.t1": {"ks2.t1"},
					"t2":     {"ks2.t2"},
					"ks1.t2": {"ks2.t2"},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tme := newTestTablePartialMigrater(ctx, t, shards, shardsToMove, "select * %s")
				defer tme.stopTablets(t)

				require.NoError(t, topotools.SaveShardRoutingRules(ctx, tme.ts, tc.shardRules))
				require.NoError(t, topotools.SaveRoutingRules(ctx, tme.ts, tc.tableRules))
				expectMoveTablesQueries(t, tme, p)

				_, err := tme.wr.DropTargets(ctx, "ks2", p.Workflow, false, false, false)
				require.EqualError(t, err, ErrWorkflowPartiallySwitched)

				gotSRR, err := topotools.GetShardRoutingRules(ctx, tme.ts)
				require.NoError(t, err)
				require.Equal(t, tc.shardRules, gotSRR)

				gotRR, err := topotools.GetRoutingRules(ctx, tme.ts)
				require.NoError(t, err)
				require.Equal(t, tc.tableRules, gotRR)
			})
		}
	})
}

type hookTopoFactory struct {
	base *topo.Server

	mu         sync.RWMutex
	onLock     func(ctx context.Context, dirPath string)
	onLockName func(ctx context.Context, dirPath string)
}

func (f *hookTopoFactory) HasGlobalReadOnlyCell(serverAddr, root string) bool {
	return false
}

func (f *hookTopoFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	if cell == "" {
		cell = topo.GlobalCell
	}
	conn, err := f.base.ConnForCell(context.Background(), cell)
	if err != nil {
		return nil, err
	}
	return &hookTopoConn{Conn: conn, factory: f}, nil
}

func (f *hookTopoFactory) setHooks(onLock, onLockName func(ctx context.Context, dirPath string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onLock = onLock
	f.onLockName = onLockName
}

func (f *hookTopoFactory) getHooks() (func(ctx context.Context, dirPath string), func(ctx context.Context, dirPath string)) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.onLock, f.onLockName
}

type hookTopoConn struct {
	topo.Conn
	factory *hookTopoFactory
}

// Close is a no-op because hookTopoConn shares the underlying Server's cached connections.
func (c *hookTopoConn) Close() {}

func (c *hookTopoConn) Lock(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	onLock, _ := c.factory.getHooks()
	if onLock != nil {
		onLock(ctx, dirPath)
	}
	return c.Conn.Lock(ctx, dirPath, contents)
}

func (c *hookTopoConn) LockName(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	_, onLockName := c.factory.getHooks()
	if onLockName != nil {
		onLockName(ctx, dirPath)
	}
	return c.Conn.LockName(ctx, dirPath, contents)
}

type concurrentWorkflowTestTMC struct {
	tmclient.TabletManagerClient
	sourceKs        string
	targetKs        string
	workflow        string
	shards          []string
	tables          []string
	workflowDeleted *atomic.Bool
	workflowFrozen  *atomic.Bool

	mu            sync.Mutex
	droppedTables []string

	deleteWorkflowCalls atomic.Int64
	onReadWorkflow      func(req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest)
	onBeforeVExec       func(tablet *topodata.Tablet, query string)
}

func (c *concurrentWorkflowTestTMC) ReadVReplicationWorkflow(ctx context.Context, tablet *topodata.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
	if c.onReadWorkflow != nil {
		c.onReadWorkflow(req)
	}
	if c.workflowDeleted.Load() || tablet.Keyspace != c.targetKs || req.Workflow != c.workflow || !slices.Contains(c.shards, tablet.Shard) {
		return &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
			Workflow:        req.Workflow,
			WorkflowType:    binlogdatapb.VReplicationWorkflowType_MoveTables,
			WorkflowSubType: binlogdatapb.VReplicationWorkflowSubType_Partial,
		}, nil
	}
	var msg string
	if c.workflowFrozen.Load() {
		msg = "FROZEN"
	}
	rules := make([]*binlogdatapb.Rule, 0, len(c.tables))
	for _, table := range c.tables {
		rules = append(rules, &binlogdatapb.Rule{
			Match:  table,
			Filter: fmt.Sprintf("select * from %s where in_keyrange('%s')", table, tablet.Shard),
		})
	}
	now := protoutil.TimeToProto(time.Now())
	return &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
		Workflow:        c.workflow,
		WorkflowType:    binlogdatapb.VReplicationWorkflowType_MoveTables,
		WorkflowSubType: binlogdatapb.VReplicationWorkflowSubType_Partial,
		Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
			{
				Id:                   1,
				State:                binlogdatapb.VReplicationWorkflowState_Running,
				Message:              msg,
				Pos:                  "MariaDB/5-456-892",
				TimeUpdated:          now,
				TimeHeartbeat:        now,
				TransactionTimestamp: now,
				Bls: &binlogdatapb.BinlogSource{
					Keyspace: c.sourceKs,
					Shard:    tablet.Shard,
					Tables:   c.tables,
					Filter:   &binlogdatapb.Filter{Rules: rules},
				},
			},
		},
	}, nil
}

func (c *concurrentWorkflowTestTMC) ReadVReplicationWorkflows(ctx context.Context, tablet *topodata.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowsRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowsResponse, error) {
	if len(req.IncludeWorkflows) > 0 && !slices.Contains(req.IncludeWorkflows, c.workflow) {
		return &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{}, nil
	}
	if slices.Contains(req.ExcludeWorkflows, c.workflow) {
		return &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{}, nil
	}
	resp, err := c.ReadVReplicationWorkflow(ctx, tablet, &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
		Workflow: c.workflow,
	})
	if err != nil {
		return nil, err
	}
	if len(resp.Streams) == 0 {
		return &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{}, nil
	}
	return &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{
		Workflows: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse{resp},
	}, nil
}

func (c *concurrentWorkflowTestTMC) UpdateVReplicationWorkflow(ctx context.Context, tablet *topodata.Tablet, req *tabletmanagerdatapb.UpdateVReplicationWorkflowRequest) (*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse, error) {
	if req.Message != nil && *req.Message == "FROZEN" {
		c.workflowFrozen.Store(true)
	}
	return &tabletmanagerdatapb.UpdateVReplicationWorkflowResponse{
		Result: &querypb.QueryResult{RowsAffected: 1},
	}, nil
}

func (c *concurrentWorkflowTestTMC) DeleteVReplicationWorkflow(ctx context.Context, tablet *topodata.Tablet, req *tabletmanagerdatapb.DeleteVReplicationWorkflowRequest) (*tabletmanagerdatapb.DeleteVReplicationWorkflowResponse, error) {
	c.deleteWorkflowCalls.Add(1)
	c.workflowDeleted.Store(true)
	return &tabletmanagerdatapb.DeleteVReplicationWorkflowResponse{
		Result: &querypb.QueryResult{RowsAffected: 1},
	}, nil
}

func (c *concurrentWorkflowTestTMC) ExecuteFetchAsDba(ctx context.Context, tablet *topodata.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteFetchAsDbaRequest) (*querypb.QueryResult, error) {
	query := string(req.Query)
	if strings.Contains(strings.ToLower(query), "drop table") {
		c.mu.Lock()
		c.droppedTables = append(c.droppedTables, fmt.Sprintf("%s.%s:%s", tablet.Keyspace, tablet.Shard, query))
		c.mu.Unlock()
	}
	return c.TabletManagerClient.ExecuteFetchAsDba(ctx, tablet, usePool, req)
}

func (c *concurrentWorkflowTestTMC) VReplicationExec(ctx context.Context, tablet *topodata.Tablet, query string) (*querypb.QueryResult, error) {
	if c.onBeforeVExec != nil {
		c.onBeforeVExec(tablet, query)
	}
	if c.workflowDeleted.Load() &&
		strings.Contains(query, fmt.Sprintf("workflow='%s'", c.workflow)) &&
		strings.Contains(query, fmt.Sprintf("db_name='vt_%s'", c.targetKs)) {
		return sqltypes.ResultToProto3(sqltypes.MakeTestResult(sqltypes.MakeTestFields(
			"id|source|message|cell|tablet_types|workflow_type|workflow_sub_type|defer_secondary_keys",
			"int64|varchar|varchar|varchar|varchar|int64|int64|int64",
		))), nil
	}
	if strings.Contains(query, "delete from _vt.vreplication") && tablet.Keyspace == c.targetKs {
		c.workflowDeleted.Store(true)
	}
	if strings.Contains(query, "message = 'FROZEN'") {
		c.workflowFrozen.Store(true)
	}
	return c.TabletManagerClient.VReplicationExec(ctx, tablet, query)
}

func (c *concurrentWorkflowTestTMC) getDroppedTables() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.droppedTables)
}

type concurrentWorkflowTestEnv struct {
	tme             *testMigraterEnv
	params          *VReplicationWorkflowParams
	ws              *workflow.Server
	wsFactory       *hookTopoFactory
	wrFactory       *hookTopoFactory
	wsTMC           *concurrentWorkflowTestTMC
	wrTMC           *concurrentWorkflowTestTMC
	workflowDeleted *atomic.Bool
}

func newConcurrentWorkflowTestEnv(ctx context.Context, t *testing.T) *concurrentWorkflowTestEnv {
	t.Helper()
	shards := []string{"-80", "80-"}
	shardsToMove := shards[0:1]
	tme := newTestTablePartialMigrater(ctx, t, shards, shardsToMove, "select * %s")
	t.Cleanup(func() {
		tme.stopTablets(t)
	})

	schm := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{Name: "t1"},
			{Name: "t2"},
		},
	}
	for _, primary := range append(tme.sourcePrimaries, tme.targetPrimaries...) {
		primary.FakeMysqlDaemon.Schema = schm
	}

	params := &VReplicationWorkflowParams{
		Workflow:                        "test",
		WorkflowType:                    MoveTablesWorkflow,
		SourceKeyspace:                  "ks1",
		SourceShards:                    shardsToMove,
		TargetShards:                    shardsToMove,
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "REPLICA,RDONLY,PRIMARY",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
		OnDDL:                           binlogdatapb.OnDDLAction_STOP.String(),
	}

	require.NoError(t, topotools.SaveShardRoutingRules(ctx, tme.ts, map[string]string{
		"ks2.80-": "ks1",
	}))
	require.NoError(t, topotools.SaveRoutingRules(ctx, tme.ts, map[string][]string{
		"t1":     {"ks1.t1"},
		"ks1.t1": {"ks1.t1"},
		"ks2.t1": {"ks1.t1"},
		"t2":     {"ks1.t2"},
		"ks1.t2": {"ks1.t2"},
		"ks2.t2": {"ks1.t2"},
	}))
	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, params)
	tme.expectNoPreviousJournals()

	wsFactory := &hookTopoFactory{base: tme.ts}
	wrFactory := &hookTopoFactory{base: tme.ts}
	wsTS, err := topo.NewWithFactory(wsFactory, "", "")
	require.NoError(t, err)
	wrTS, err := topo.NewWithFactory(wrFactory, "", "")
	require.NoError(t, err)

	baseTMC := tme.wr.tmc
	workflowDeleted := &atomic.Bool{}
	workflowFrozen := &atomic.Bool{}
	wsTMC := &concurrentWorkflowTestTMC{
		TabletManagerClient: baseTMC,
		sourceKs:            "ks1",
		targetKs:            "ks2",
		workflow:            "test",
		shards:              shardsToMove,
		tables:              []string{"t1", "t2"},
		workflowDeleted:     workflowDeleted,
		workflowFrozen:      workflowFrozen,
	}
	wrTMC := &concurrentWorkflowTestTMC{
		TabletManagerClient: baseTMC,
		sourceKs:            "ks1",
		targetKs:            "ks2",
		workflow:            "test",
		shards:              shardsToMove,
		tables:              []string{"t1", "t2"},
		workflowDeleted:     workflowDeleted,
		workflowFrozen:      workflowFrozen,
	}
	tme.wr.ts = wrTS
	tme.wr.tmc = wrTMC

	return &concurrentWorkflowTestEnv{
		tme:             tme,
		params:          params,
		ws:              workflow.NewServer(vtenv.NewTestEnv(), wsTS, wsTMC),
		wsFactory:       wsFactory,
		wrFactory:       wrFactory,
		wsTMC:           wsTMC,
		wrTMC:           wrTMC,
		workflowDeleted: workflowDeleted,
	}
}

func TestWorkflowDeleteAndSwitchWritesConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	t.Run("WorkflowDelete refuses after SwitchWrites switched while it waited for the lock", func(t *testing.T) {
		cenv := newConcurrentWorkflowTestEnv(ctx, t)

		// Pause SwitchWrites inside checkJournals right after it acquires ks1 and ks2
		// locks, BEFORE it updates shard routing rules.
		wrHoldsLocks := make(chan struct{})
		allowSwitchProceed := make(chan struct{})
		var releaseSwitchOnce sync.Once
		releaseSwitch := func() { releaseSwitchOnce.Do(func() { close(allowSwitchProceed) }) }
		t.Cleanup(releaseSwitch)
		var wrOnce sync.Once
		cenv.wrTMC.onBeforeVExec = func(_ *topodata.Tablet, query string) {
			if strings.Contains(query, "select val from _vt.resharding_journal") {
				wrOnce.Do(func() {
					close(wrHoldsLocks)
					<-allowSwitchProceed
				})
			}
		}

		// Record that WorkflowDelete ran its initial ReadVReplicationWorkflow check
		// on its own TMC before attempting and blocking on the ks2 keyspace lock.
		wsReadInitial := make(chan struct{})
		var wsReadOnce sync.Once
		cenv.wsTMC.onReadWorkflow = func(*tabletmanagerdatapb.ReadVReplicationWorkflowRequest) {
			wsReadOnce.Do(func() {
				close(wsReadInitial)
			})
		}
		wsWaitingTargetLock := make(chan struct{})
		var wsLockOnce sync.Once
		cenv.wsFactory.setHooks(func(_ context.Context, dirPath string) {
			if dirPath == "keyspaces/ks2" {
				wsLockOnce.Do(func() {
					close(wsWaitingTargetLock)
				})
			}
		}, nil)

		switchDone := make(chan error, 1)
		go func() {
			_, _, err := cenv.tme.wr.SwitchWrites(ctx, "ks2", "test", DefaultActionTimeout, false, false, false, false, false)
			switchDone <- err
		}()

		select {
		case <-wrHoldsLocks:
		case err := <-switchDone:
			t.Fatalf("SwitchWrites finished unexpectedly early: err=%v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		type deleteRes struct {
			resp *vtctldatapb.WorkflowDeleteResponse
			err  error
		}
		deleteDone := make(chan deleteRes, 1)
		go func() {
			resp, err := cenv.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
				Keyspace:             "ks2",
				Workflow:             "test",
				KeepData:             ptr.Of(false),
				IgnoreSourceKeyspace: true,
			})
			deleteDone <- deleteRes{resp: resp, err: err}
		}()

		select {
		case <-wsReadInitial:
		case res := <-deleteDone:
			t.Fatalf("WorkflowDelete finished before reading initial state: resp=%v err=%v", res.resp, res.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		select {
		case <-wsWaitingTargetLock:
		case res := <-deleteDone:
			t.Fatalf("WorkflowDelete finished before attempting target lock: resp=%v err=%v", res.resp, res.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		// Release SwitchWrites so it switches shard routing to ks2 and releases locks.
		releaseSwitch()
		require.NoError(t, <-switchDone)

		// WorkflowDelete now acquires ks2, rechecks routing rules under the lock,
		// and refuses destructive cleanup.
		delRes := <-deleteDone
		require.ErrorIs(t, delRes.err, workflow.ErrWorkflowDeleteWritesSwitched)
		require.Nil(t, delRes.resp)

		require.Empty(t, cenv.wsTMC.getDroppedTables())
		require.Zero(t, cenv.wsTMC.deleteWorkflowCalls.Load())
		require.False(t, cenv.workflowDeleted.Load())

		gotSRR, err := topotools.GetShardRoutingRules(ctx, cenv.tme.ts)
		require.NoError(t, err)
		require.Equal(t, "ks2", gotSRR["ks1.-80"])
	})
}

func TestLegacyCancelAndModernSwitchTrafficConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	t.Run("legacy Cancel refuses after WorkflowSwitchTraffic switched while it waited for LockName", func(t *testing.T) {
		cenv := newConcurrentWorkflowTestEnv(ctx, t)

		wf, err := cenv.tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, cenv.params)
		require.NoError(t, err)

		// Pause WorkflowSwitchTraffic inside switchWrites right after acquiring
		// LockName, ks1, and ks2 locks, before changing routing.
		wsHoldsLocks := make(chan struct{})
		allowSwitchFinish := make(chan struct{})
		var releaseSwitchOnce sync.Once
		releaseSwitch := func() { releaseSwitchOnce.Do(func() { close(allowSwitchFinish) }) }
		t.Cleanup(releaseSwitch)
		var wsOnce sync.Once
		cenv.wsTMC.onBeforeVExec = func(_ *topodata.Tablet, query string) {
			if strings.Contains(query, "select val from _vt.resharding_journal") {
				wsOnce.Do(func() {
					close(wsHoldsLocks)
					<-allowSwitchFinish
				})
			}
		}

		wrWaitingLockName := make(chan struct{})
		var wrLockOnce sync.Once
		cenv.wrFactory.setHooks(nil, func(_ context.Context, dirPath string) {
			if strings.HasSuffix(dirPath, "/ks2/test") {
				wrLockOnce.Do(func() {
					close(wrWaitingLockName)
				})
			}
		})

		switchDone := make(chan error, 1)
		go func() {
			_, err := cenv.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
				Keyspace:                 "ks2",
				Workflow:                 "test",
				Direction:                int32(workflow.DirectionForward),
				TabletTypes:              []topodata.TabletType{topodata.TabletType_PRIMARY},
				EnableReverseReplication: false,
			})
			switchDone <- err
		}()

		select {
		case <-wsHoldsLocks:
		case err := <-switchDone:
			t.Fatalf("WorkflowSwitchTraffic finished unexpectedly early: err=%v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		cancelDone := make(chan error, 1)
		go func() {
			cancelDone <- wf.Cancel()
		}()

		select {
		case <-wrWaitingLockName:
		case err := <-cancelDone:
			t.Fatalf("legacy Cancel finished before attempting LockName: err=%v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		// Let WorkflowSwitchTraffic finish switching writes and release locks.
		releaseSwitch()
		require.NoError(t, <-switchDone)

		// Legacy Cancel acquires LockName and keyspace locks, refreshes state, detects
		// switched routing, and refuses destructive cleanup without dropping tables.
		cancelErr := <-cancelDone
		require.EqualError(t, cancelErr, ErrWorkflowPartiallySwitched)
		require.Empty(t, cenv.wrTMC.getDroppedTables())
		require.False(t, cenv.workflowDeleted.Load())

		gotSRR, err := topotools.GetShardRoutingRules(ctx, cenv.tme.ts)
		require.NoError(t, err)
		require.Equal(t, "ks2", gotSRR["ks1.-80"])
	})
}

// TestPartialMoveTablesShardSubset is a version of TestPartialMoveTables which uses the --shards option.
func TestPartialMoveTablesShardSubset(t *testing.T) {
	ctx := t.Context()
	shards := []string{"-40", "40-80", "80-c0", "c0-"}
	shardsToMove := shards[0:2]
	otherShards := shards[2:]
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		WorkflowType:                    MoveTablesWorkflow,
		SourceKeyspace:                  "ks1",
		SourceShards:                    shardsToMove, // shard by shard
		TargetShards:                    shardsToMove, // shard by shard
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "REPLICA,RDONLY,PRIMARY",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
		OnDDL:                           binlogdatapb.OnDDLAction_STOP.String(),
	}
	tme := newTestTablePartialMigrater(ctx, t, shards, shardsToMove, "select * %s")
	defer tme.stopTablets(t)
	// Add the schema for the primary tablets, so that we don't fail while applying the denied table rules.
	schm := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name: "t1",
		}, {
			Name: "t2",
		}},
	}
	for _, primary := range append(tme.sourcePrimaries, tme.targetPrimaries...) {
		primary.FakeMysqlDaemon.Schema = schm
	}

	// Save some unrelated shard routing rules to be sure that
	// they don't interfere in any way.
	srr, err := tme.ts.GetShardRoutingRules(ctx)
	require.NoError(t, err)
	srr.Rules = append(srr.Rules, []*vschema.ShardRoutingRule{
		{
			FromKeyspace: "wut",
			Shard:        "40-80",
			ToKeyspace:   "bloop",
		},
		{
			FromKeyspace: "haylo",
			Shard:        "-80",
			ToKeyspace:   "blarg",
		},
	}...)
	err = tme.ts.SaveShardRoutingRules(ctx, srr)
	require.NoError(t, err)

	// Providing an incorrect shard should result in the workflow not being found.
	p.ShardSubset = otherShards
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.Nil(t, wf.ts)

	p.ShardSubset = shardsToMove
	wf, err = tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	require.True(t, wf.ts.isPartialMigration, "expected partial shard migration")

	srr, err = tme.ts.GetShardRoutingRules(ctx)
	require.NoError(t, err)
	srr.Rules = append(srr.Rules, &vschema.ShardRoutingRule{
		FromKeyspace: "ks2",
		Shard:        "80-",
		ToKeyspace:   "ks1",
	})
	err = tme.ts.SaveShardRoutingRules(ctx, srr)
	require.NoError(t, err)

	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)
	tme.expectNoPreviousJournals()
	wf.params.ShardSubset = shardsToMove
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, "Reads partially switched, for shards: -40,40-80. Writes partially switched, for shards: -40,40-80", wf.CurrentState())
	require.NoError(t, err)

	tme.expectNoPreviousJournals()
	tme.expectNoPreviousReverseJournals()
	require.NoError(t, testReverse(t, wf))
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
}

func validateRoutingRuleCount(ctx context.Context, t *testing.T, ts *topo.Server, cnt int) {
	rr, err := ts.GetRoutingRules(ctx)
	require.NoError(t, err)
	require.NotNil(t, rr)
	rules := rr.Rules
	require.Len(t, rules, cnt)
}

func checkIfTableExistInVSchema(ctx context.Context, t *testing.T, ts *topo.Server, keyspace string, table string) bool {
	vschema, err := ts.GetVSchema(ctx, keyspace)
	require.NoError(t, err)
	require.NotNil(t, vschema)
	_, ok := vschema.Tables[table]
	return ok
}

func TestMoveTablesV2Complete(t *testing.T) {
	ctx := t.Context()
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks1",
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "replica,rdonly,primary",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
	}
	tme := newTestTableMigrater(ctx, t)
	defer tme.stopTablets(t)
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)
	tme.expectNoPreviousJournals()
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, WorkflowStateAllSwitched, wf.CurrentState())

	// 16 rules, 8 per table t1,t2 eg: t1,t1@replica,t1@rdonly,ks1.t1,ks1.t1@replica,ks1.t1@rdonly,ks2.t1@replica,ks2.t1@rdonly
	validateRoutingRuleCount(ctx, t, wf.wr.ts, 16)
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks1", "t1"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks1", "t2"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks2", "t1"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks2", "t2"))
	require.NoError(t, testComplete(t, wf))
	require.False(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks1", "t1"))
	require.False(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks1", "t2"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks2", "t1"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks2", "t2"))

	validateRoutingRuleCount(ctx, t, wf.wr.ts, 0)
}

func testSwitchForward(t *testing.T, wf *VReplicationWorkflow) error {
	_, err := wf.SwitchTraffic(workflow.DirectionForward)
	return err
}

func testReverse(t *testing.T, wf *VReplicationWorkflow) error {
	_, err := wf.ReverseTraffic()
	return err
}

func TestMoveTablesV2SwitchTraffic(t *testing.T) {
	ctx := t.Context()
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks1",
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "replica,rdonly,primary",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
	}
	tme := newTestTableMigrater(ctx, t)
	defer tme.stopTablets(t)
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)

	tme.expectNoPreviousJournals()
	wf.params.TabletTypes = "RDONLY"
	wf.params.Cells = "cell1"
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, "Reads partially switched. Replica not switched. Rdonly switched in cells: cell1. Writes Not Switched", wf.CurrentState())

	tme.expectNoPreviousJournals()
	wf.params.TabletTypes = "rdonly"
	wf.params.Cells = "cell2"
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, "Reads partially switched. Replica not switched. All Rdonly Reads Switched. Writes Not Switched", wf.CurrentState())

	tme.expectNoPreviousJournals()
	wf.params.TabletTypes = "REPLICA"
	wf.params.Cells = "cell1,cell2"
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, WorkflowStateReadsSwitched, wf.CurrentState())

	tme.expectNoPreviousJournals()
	wf.params.TabletTypes = "replica,rdonly"
	require.NoError(t, testReverse(t, wf))
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())

	tme.expectNoPreviousJournals()
	wf.params.TabletTypes = "replica"
	wf.params.Cells = "cell1"
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, "Reads partially switched. Replica switched in cells: cell1. Rdonly switched in cells: cell1. Writes Not Switched", wf.CurrentState())

	tme.expectNoPreviousJournals()
	wf.params.TabletTypes = "replica"
	wf.params.Cells = "cell2"
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, "All Reads Switched. Writes Not Switched", wf.CurrentState())
}

func TestMoveTablesV2Cancel(t *testing.T) {
	ctx := t.Context()
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks1",
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "replica,rdonly,primary",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
	}
	tme := newTestTableMigrater(ctx, t)
	defer tme.stopTablets(t)
	expectMoveTablesQueries(t, tme, p)
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	expectMoveTablesQueries(t, tme, p)
	validateRoutingRuleCount(ctx, t, wf.wr.ts, 4) // rules set up by test env

	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks1", "t1"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks1", "t2"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks2", "t1"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks2", "t2"))

	require.NoError(t, wf.Cancel())

	validateRoutingRuleCount(ctx, t, wf.wr.ts, 0)

	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks1", "t1"))
	require.True(t, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks1", "t2"))

	// Should target vschema table entries be deleted upon Cancel. For unsharded
	// keyspaces they should be as they are empty table entries that we also
	// create when the workflow is Created.
	// If the target keyspace is sharded -- which it is today in the test -- the
	// vschema must be created by the user before the workflow is started. Thus
	// we should also not delete the vschema table entries upon Cancel as the
	// management of the sharded vschema is up to the user.
	targetVSchemaEntriesRemain := len(tme.targetShards) > 1

	require.Equal(t, targetVSchemaEntriesRemain, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks2", "t1"))
	require.Equal(t, targetVSchemaEntriesRemain, checkIfTableExistInVSchema(ctx, t, wf.wr.ts, "ks2", "t2"))
}

func TestReshardV2(t *testing.T) {
	ctx := t.Context()
	sourceShards := []string{"-40", "40-"}
	targetShards := []string{"-80", "80-"}
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks",
		TargetKeyspace:                  "ks",
		SourceShards:                    sourceShards,
		TargetShards:                    targetShards,
		Cells:                           "cell1,cell2",
		TabletTypes:                     "replica,rdonly,primary",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
		OnDDL:                           binlogdatapb.OnDDLAction_EXEC_IGNORE.String(),
	}
	tme := newTestShardMigrater(ctx, t, sourceShards, targetShards)
	defer tme.stopTablets(t)
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, ReshardWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	tme.expectNoPreviousJournals()
	expectReshardQueries(t, tme, p)
	tme.expectNoPreviousJournals()
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, WorkflowStateAllSwitched, wf.CurrentState())
	require.NoError(t, testComplete(t, wf))
	si, err := wf.wr.ts.GetShard(ctx, "ks", "-40")
	require.Contains(t, err.Error(), "node doesn't exist")
	require.Nil(t, si)
	si, err = wf.wr.ts.GetShard(ctx, "ks", "-80")
	require.NoError(t, err)
	require.NotNil(t, si)
}

func TestVRWSchemaValidation(t *testing.T) {
	ctx := t.Context()
	sourceShards := []string{"-80", "80-"}
	targetShards := []string{"-40", "40-80", "80-c0", "c0-"}
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks",
		TargetKeyspace:                  "ks",
		SourceShards:                    sourceShards,
		TargetShards:                    targetShards,
		Cells:                           "cell1,cell2",
		TabletTypes:                     "replica,rdonly,primary",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
	}
	schm := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name:              "not_in_vschema",
			Columns:           []string{"c1", "c2"},
			PrimaryKeyColumns: []string{"c1"},
			Fields:            sqltypes.MakeTestFields("c1|c2", "int64|int64"),
		}},
	}
	tme := newTestShardMigrater(ctx, t, sourceShards, targetShards)
	for _, primary := range tme.sourcePrimaries {
		primary.FakeMysqlDaemon.Schema = schm
	}

	defer tme.stopTablets(t)
	vrwf, err := tme.wr.NewVReplicationWorkflow(ctx, ReshardWorkflow, p)
	vrwf.ws = nil
	require.NoError(t, err)
	require.NotNil(t, vrwf)
	shouldErr := vrwf.Create(ctx)
	require.Contains(t, shouldErr.Error(), "Create ReshardWorkflow failed: ValidateVSchema")
}

func TestReshardV2Cancel(t *testing.T) {
	ctx := t.Context()
	sourceShards := []string{"-40", "40-"}
	targetShards := []string{"-80", "80-"}
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks",
		TargetKeyspace:                  "ks",
		SourceShards:                    sourceShards,
		TargetShards:                    targetShards,
		Cells:                           "cell1,cell2",
		TabletTypes:                     "replica,rdonly,primary",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
	}
	tme := newTestShardMigrater(ctx, t, sourceShards, targetShards)
	defer tme.stopTablets(t)
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, ReshardWorkflow, p)
	require.NoError(t, err)
	require.NotNil(t, wf)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	tme.expectNoPreviousJournals()
	expectReshardQueries(t, tme, p)
	require.NoError(t, wf.Cancel())
}

func expectReshardQueries(t *testing.T, tme *testShardMigraterEnv, params *VReplicationWorkflowParams) {
	vdiffDeleteQuery := fmt.Sprintf(`delete from vd, vdt, vdl using _vt.vdiff as vd inner join _vt.vdiff_table as vdt on (vd.id = vdt.vdiff_id)
						inner join _vt.vdiff_log as vdl on (vd.id = vdl.vdiff_id)
						where vd.keyspace = '%s' and vd.workflow = '%s'`,
		params.TargetKeyspace, params.Workflow)
	vdiffDeleteReverseQuery := fmt.Sprintf(`delete from vd, vdt, vdl using _vt.vdiff as vd inner join _vt.vdiff_table as vdt on (vd.id = vdt.vdiff_id)
						inner join _vt.vdiff_log as vdl on (vd.id = vdl.vdiff_id)
						where vd.keyspace = '%s' and vd.workflow = '%s_reverse'`,
		params.SourceKeyspace, params.Workflow)

	sourceQueries := []string{
		"select id, workflow, source, pos, workflow_type, workflow_sub_type, defer_secondary_keys from _vt.vreplication where db_name='vt_ks' and workflow != 'test_reverse' and state = 'Stopped' and message != 'FROZEN'",
		"select id, workflow, source, pos, workflow_type, workflow_sub_type, defer_secondary_keys from _vt.vreplication where db_name='vt_ks' and workflow != 'test_reverse'",
	}
	noResult := &sqltypes.Result{}
	for _, dbclient := range tme.dbSourceClients {
		for _, query := range sourceQueries {
			dbclient.addInvariant(query, noResult)
		}
		dbclient.addInvariant("select id from _vt.vreplication where db_name = 'vt_ks' and workflow = 'test_reverse'", resultid1)
		dbclient.addInvariant("delete from _vt.vreplication where id in (1)", noResult)
		dbclient.addInvariant("delete from _vt.copy_state where vrepl_id in (1)", noResult)
		dbclient.addInvariant("delete from _vt.post_copy_action where vrepl_id in (1)", noResult)
		dbclient.addInvariant("insert into _vt.vreplication (workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, workflow_type, workflow_sub_type, options)", &sqltypes.Result{InsertID: uint64(1)})
		dbclient.addInvariant("select id from _vt.vreplication where id = 1", resultid1)
		dbclient.addInvariant("select id from _vt.vreplication where id = 2", resultid2)
		dbclient.addInvariant("select * from _vt.vreplication where id = 1", runningResult(1))
		dbclient.addInvariant("select * from _vt.vreplication where id = 2", runningResult(2))
		dbclient.addInvariant("insert into _vt.resharding_journal", noResult)
		dbclient.addInvariant("alter table _vt.copy_state auto_increment = 1", noResult)
	}

	targetQueries := []string{
		"select id, workflow, source, pos, workflow_type, workflow_sub_type, defer_secondary_keys from _vt.vreplication where db_name='vt_ks' and workflow != 'test_reverse' and state = 'Stopped' and message != 'FROZEN'",
	}

	for _, dbclient := range tme.dbTargetClients {
		for _, query := range targetQueries {
			dbclient.addInvariant(query, noResult)
		}
		dbclient.addInvariant("select id from _vt.vreplication where id = 1", resultid1)
		dbclient.addInvariant("select id from _vt.vreplication where id = 2", resultid2)
		dbclient.addInvariant("update _vt.vreplication set state = 'Stopped', message = 'stopped for cutover' where id in (1)", noResult)
		dbclient.addInvariant("update _vt.vreplication set state = 'Stopped', message = 'stopped for cutover' where id in (2)", noResult)
		dbclient.addInvariant("select * from _vt.vreplication where id = 1", runningResult(1))
		dbclient.addInvariant("select * from _vt.vreplication where id = 2", runningResult(2))
		state := sqltypes.MakeTestResult(sqltypes.MakeTestFields(
			"pos|state|message",
			"varchar|varchar|varchar"),
			"MariaDB/5-456-892|Running")
		dbclient.addInvariant("select pos, state, message from _vt.vreplication where id=2", state)
		dbclient.addInvariant("select pos, state, message from _vt.vreplication where id=1", state)
		dbclient.addInvariant("select id from _vt.vreplication where db_name = 'vt_ks' and workflow = 'test'", resultid1)
		dbclient.addInvariant("update _vt.vreplication set message = 'FROZEN'", noResult)
		dbclient.addInvariant("delete from _vt.vreplication where id in (1)", noResult)
		dbclient.addInvariant("delete from _vt.copy_state where vrepl_id in (1)", noResult)
		dbclient.addInvariant("delete from _vt.post_copy_action where vrepl_id in (1)", noResult)
	}
	tme.tmeDB.AddQuery("USE `vt_ks`", noResult)
	tme.tmeDB.AddQuery("select distinct table_name from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = 1", noResult)
	tme.tmeDB.AddQuery("select distinct table_name from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = 2", noResult)
	tme.tmeDB.AddQuery(vdiffDeleteQuery, noResult)
	tme.tmeDB.AddQuery(vdiffDeleteReverseQuery, noResult)
	tme.tmeDB.AddQuery("alter table _vt.copy_state auto_increment = 1", noResult)
	tme.tmeDB.AddQuery("optimize table _vt.copy_state", noResult)
}

func expectMoveTablesQueries(t *testing.T, tme *testMigraterEnv, params *VReplicationWorkflowParams) {
	vdiffDeleteQuery := fmt.Sprintf(`delete from vd, vdt, vdl using _vt.vdiff as vd inner join _vt.vdiff_table as vdt on (vd.id = vdt.vdiff_id)
	inner join _vt.vdiff_log as vdl on (vd.id = vdl.vdiff_id)
	where vd.keyspace = '%s' and vd.workflow = '%s'`,
		params.TargetKeyspace, params.Workflow)
	vdiffDeleteReverseQuery := fmt.Sprintf(`delete from vd, vdt, vdl using _vt.vdiff as vd inner join _vt.vdiff_table as vdt on (vd.id = vdt.vdiff_id)
	inner join _vt.vdiff_log as vdl on (vd.id = vdl.vdiff_id)
	where vd.keyspace = '%s' and vd.workflow = '%s_reverse'`,
		params.SourceKeyspace, params.Workflow)

	var query string
	noResult := &sqltypes.Result{}
	for _, dbclient := range tme.dbTargetClients {
		query = "update _vt.vreplication set state = 'Running', message = '' where id in (1)"
		dbclient.addInvariant(query, noResult)
		dbclient.addInvariant("select id from _vt.vreplication where db_name = 'vt_ks2' and workflow = 'test'", resultid1)
		dbclient.addInvariant("select * from _vt.vreplication where id = 1", runningResult(1))
		dbclient.addInvariant("select * from _vt.vreplication where id = 2", runningResult(2))
		query = "update _vt.vreplication set message='Picked source tablet: cell:\"cell1\" uid:10 ' where id=1"
		dbclient.addInvariant(query, noResult)
		dbclient.addInvariant("select id from _vt.vreplication where id = 1", resultid1)
		dbclient.addInvariant("select id from _vt.vreplication where id = 2", resultid2)
		dbclient.addInvariant("update _vt.vreplication set state = 'Stopped', message = 'stopped for cutover' where id in (1)", noResult)
		dbclient.addInvariant("update _vt.vreplication set state = 'Stopped', message = 'stopped for cutover' where id in (2)", noResult)
		dbclient.addInvariant("insert into _vt.vreplication (workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, workflow_type, workflow_sub_type, options)", &sqltypes.Result{InsertID: uint64(1)})
		dbclient.addInvariant("update _vt.vreplication set message = 'FROZEN'", noResult)
		dbclient.addInvariant("select 1 from _vt.vreplication where db_name='vt_ks2' and workflow='test' and message!='FROZEN'", noResult)
		dbclient.addInvariant("delete from _vt.vreplication where id in (1)", noResult)
		dbclient.addInvariant("delete from _vt.copy_state where vrepl_id in (1)", noResult)
		dbclient.addInvariant("delete from _vt.post_copy_action where vrepl_id in (1)", noResult)
		dbclient.addInvariant("insert into _vt.resharding_journal", noResult)
		dbclient.addInvariant("select val from _vt.resharding_journal", noResult)
		dbclient.addInvariant("select id, source, message, cell, tablet_types from _vt.vreplication where workflow='test_reverse' and db_name='vt_ks1'",
			sqltypes.MakeTestResult(sqltypes.MakeTestFields(
				"id|source|message|cell|tablet_types",
				"int64|varchar|varchar|varchar|varchar"),
				""),
		)
	}

	for _, dbclient := range tme.dbSourceClients {
		dbclient.addInvariant("select val from _vt.resharding_journal", noResult)
		dbclient.addInvariant("update _vt.vreplication set message = 'FROZEN'", noResult)
		dbclient.addInvariant("insert into _vt.vreplication (workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, workflow_type, workflow_sub_type, options)", &sqltypes.Result{InsertID: uint64(1)})
		dbclient.addInvariant("update _vt.vreplication set state = 'Stopped', message = 'stopped for cutover' where id in (1)", noResult)
		dbclient.addInvariant("update _vt.vreplication set state = 'Stopped', message = 'stopped for cutover' where id in (2)", noResult)
		dbclient.addInvariant("select id from _vt.vreplication where id = 1", resultid1)
		dbclient.addInvariant("select id from _vt.vreplication where id = 2", resultid2)
		dbclient.addInvariant("select id from _vt.vreplication where db_name = 'vt_ks1' and workflow = 'test_reverse'", resultid1)
		dbclient.addInvariant("delete from _vt.vreplication where id in (1)", noResult)
		dbclient.addInvariant("delete from _vt.copy_state where vrepl_id in (1)", noResult)
		dbclient.addInvariant("delete from _vt.post_copy_action where vrepl_id in (1)", noResult)
		dbclient.addInvariant("insert into _vt.vreplication (workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, workflow_type, workflow_sub_type, options)", &sqltypes.Result{InsertID: uint64(1)})
		dbclient.addInvariant("select * from _vt.vreplication where id = 1", runningResult(1))
		dbclient.addInvariant("select * from _vt.vreplication where id = 2", runningResult(2))
		dbclient.addInvariant("insert into _vt.resharding_journal", noResult)
		dbclient.addInvariant(reverseStreamExtInfoKs1, noResult)
	}
	state := sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"pos|state|message",
		"varchar|varchar|varchar"),
		"MariaDB/5-456-892|Running",
	)
	tme.dbTargetClients[0].addInvariant("select pos, state, message from _vt.vreplication where id=1", state)
	tme.dbTargetClients[0].addInvariant("select pos, state, message from _vt.vreplication where id=2", state)
	tme.dbTargetClients[1].addInvariant("select pos, state, message from _vt.vreplication where id=1", state)
	tme.dbTargetClients[1].addInvariant("select pos, state, message from _vt.vreplication where id=2", state)

	state = sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"pos|state|message",
		"varchar|varchar|varchar"),
		"MariaDB/5-456-893|Running",
	)
	tme.dbSourceClients[0].addInvariant("select pos, state, message from _vt.vreplication where id=1", state)
	tme.dbSourceClients[0].addInvariant("select pos, state, message from _vt.vreplication where id=2", state)
	tme.dbSourceClients[1].addInvariant("select pos, state, message from _vt.vreplication where id=1", state)
	tme.dbSourceClients[1].addInvariant("select pos, state, message from _vt.vreplication where id=2", state)
	tme.tmeDB.AddQuery("SET SESSION foreign_key_checks = OFF", &sqltypes.Result{})
	tme.tmeDB.AddQuery("USE `vt_ks1`", noResult)
	tme.tmeDB.AddQuery("USE `vt_ks2`", noResult)
	tme.tmeDB.AddQuery("drop table `vt_ks1`.`t1`", noResult)
	tme.tmeDB.AddQuery("drop table `vt_ks1`.`t2`", noResult)
	tme.tmeDB.AddQuery("drop table `vt_ks2`.`t1`", noResult)
	tme.tmeDB.AddQuery("drop table `vt_ks2`.`t2`", noResult)
	tme.tmeDB.AddQuery("SET SESSION foreign_key_checks = ON", &sqltypes.Result{})
	tme.tmeDB.AddQuery("update _vt.vreplication set message='Picked source tablet: cell:\"cell1\" uid:10 ' where id=1", noResult)
	tme.tmeDB.AddQuery("lock tables `t1` read,`t2` read", &sqltypes.Result{})
	tme.tmeDB.AddQuery("select distinct table_name from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = 1", noResult)
	tme.tmeDB.AddQuery("select distinct table_name from _vt.copy_state cs, _vt.vreplication vr where vr.id = cs.vrepl_id and vr.id = 2", noResult)
	tme.tmeDB.AddQuery(vdiffDeleteQuery, noResult)
	tme.tmeDB.AddQuery(vdiffDeleteReverseQuery, noResult)
	tme.tmeDB.AddQuery("alter table _vt.copy_state auto_increment = 1", noResult)
	tme.tmeDB.AddQuery("optimize table _vt.copy_state", noResult)
}
