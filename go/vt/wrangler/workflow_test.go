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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vschema"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vtctl/workflow"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/vindexes"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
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

	// The rules that the current MoveTables create writes.
	currentCreateRules := map[string][]string{
		"t1":     {"ks1.t1"},
		"ks1.t1": {"ks1.t1"},
		"ks2.t1": {"ks1.t1"},
		"t2":     {"ks1.t2"},
		"ks1.t2": {"ks1.t2"},
		"ks2.t2": {"ks1.t2"},
	}
	// The rules that the legacy MoveTables Create writes. It never writes the
	// <source>.<table> rule for primary traffic.
	legacyCreateRules := map[string][]string{}
	for _, table := range []string{"t1", "t2"} {
		toSource := []string{"ks1." + table}
		for _, typ := range []string{"", "@replica", "@rdonly"} {
			legacyCreateRules[table+typ] = toSource
			legacyCreateRules["ks2."+table+typ] = toSource
		}
		legacyCreateRules["ks1."+table+"@replica"] = toSource
		legacyCreateRules["ks1."+table+"@rdonly"] = toSource
	}

	reverseCases := []struct {
		name         string
		shardRules   map[string]string
		tableRules   map[string][]string
		wantSwitched bool
	}{
		{
			name:       "reverse is not switched after the cutover with the current MoveTables create rules",
			shardRules: map[string]string{"ks1.-80": "ks2", "ks2.80-": "ks1"},
			tableRules: currentCreateRules,
		},
		{
			name:       "reverse is not switched after the cutover with the legacy MoveTables Create rules",
			shardRules: map[string]string{"ks1.-80": "ks2", "ks2.80-": "ks1"},
			tableRules: legacyCreateRules,
		},
		{
			name:         "reverse is switched when reversed back to the source with the legacy MoveTables Create rules",
			shardRules:   map[string]string{"ks2.-80": "ks1", "ks2.80-": "ks1"},
			tableRules:   legacyCreateRules,
			wantSwitched: true,
		},
		{
			name:         "reverse is switched when the table rules are switched and no shard rule routes its shard to its source",
			shardRules:   map[string]string{},
			tableRules:   legacyCreateRules,
			wantSwitched: true,
		},
	}
	for _, tc := range reverseCases {
		t.Run(tc.name, func(t *testing.T) {
			tme := newTestTablePartialMigrater(ctx, t, shards, shardsToMove, "select * %s")
			defer tme.stopTablets(t)

			wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
			require.NoError(t, err)
			require.True(t, wf.ts.isPartialMigration)

			// Flip the traffic switcher to what the partial _reverse workflow
			// sees. SourceKeyspaceName() reads the name from sourceKSSchema.
			wf.ts.sourceKeyspace = "ks2"
			wf.ts.sourceKSSchema = &vindexes.KeyspaceSchema{Keyspace: &vindexes.Keyspace{Name: "ks2"}}
			wf.ts.targetKeyspace = "ks1"
			wf.ts.workflow = workflow.ReverseWorkflowName(wf.ts.workflow)
			require.Equal(t, "ks2", wf.ts.SourceKeyspaceName())
			require.Equal(t, "ks1", wf.ts.TargetKeyspaceName())
			require.Equal(t, "test_reverse", wf.ts.WorkflowName())

			require.NoError(t, topotools.SaveShardRoutingRules(ctx, tme.ts, tc.shardRules))
			require.NoError(t, topotools.SaveRoutingRules(ctx, tme.ts, tc.tableRules))

			switched, err := workflow.PartialWorkflowWritesSwitched(ctx, wf.ts)
			require.NoError(t, err)
			require.Equal(t, tc.wantSwitched, switched)

			// The legacy Cancel uses the same check.
			if tc.wantSwitched {
				require.EqualError(t, wf.Cancel(), ErrWorkflowPartiallySwitched)
			}
		})
	}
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

// setStreamWorkflowType rewrites the workflow_type column of the stream info
// that the fake tablets return for the "test" workflow and its reverse.
func setStreamWorkflowType(t *testing.T, tme *testMigraterEnv, workflowType binlogdatapb.VReplicationWorkflowType) {
	t.Helper()
	rewrite := func(dbclient *fakeDBClient, query string) {
		result := dbclient.getInvariant(query)
		require.NotNil(t, result, "no stream info for %s", query)
		rewritten := result.Copy()
		column := -1
		for i, field := range rewritten.Fields {
			if field.Name == "workflow_type" {
				column = i
			}
		}
		require.GreaterOrEqual(t, column, 0)
		for _, row := range rewritten.Rows {
			row[column] = sqltypes.NewInt64(int64(workflowType))
		}
		dbclient.addInvariant(query, rewritten)
	}
	for _, dbclient := range tme.dbTargetClients {
		rewrite(dbclient, streamInfoKs2)
	}
	for _, dbclient := range tme.dbSourceClients {
		rewrite(dbclient, reverseStreamInfoKs1)
	}
}

// TestSwitchTrafficAndCompleteRejectNonMigrationWorkflows checks that the
// legacy SwitchTraffic and Complete refuse a workflow whose stored type has no
// traffic to switch, whatever command it is addressed through, and that
// nothing is written for it.
func TestSwitchTrafficAndCompleteRejectNonMigrationWorkflows(t *testing.T) {
	workflowTypes := []binlogdatapb.VReplicationWorkflowType{
		binlogdatapb.VReplicationWorkflowType_Materialize,
		binlogdatapb.VReplicationWorkflowType_CreateLookupIndex,
		binlogdatapb.VReplicationWorkflowType_OnlineDDL,
	}
	for _, workflowType := range workflowTypes {
		t.Run(workflowType.String(), func(t *testing.T) {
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
			t.Cleanup(func() { tme.stopTablets(t) })
			setStreamWorkflowType(t, tme, workflowType)

			// The workflow is addressed through the MoveTables command.
			wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
			require.NoError(t, err)
			require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
			rulesBefore, err := topotools.GetRoutingRules(ctx, tme.ts)
			require.NoError(t, err)

			_, err = wf.SwitchTraffic(workflow.DirectionForward)
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: SwitchTraffic", workflowType))
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

			_, err = wf.Complete()
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: Complete", workflowType))
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

			// The Migrate command completes a workflow by deleting its
			// target streams, so it must check the stored type as well.
			migrateWf, err := tme.wr.NewVReplicationWorkflow(ctx, MigrateWorkflow, p)
			require.NoError(t, err)
			_, err = migrateWf.Complete()
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: Complete", workflowType))
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

			assert.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
			rulesAfter, err := topotools.GetRoutingRules(ctx, tme.ts)
			require.NoError(t, err)
			assert.Equal(t, rulesBefore, rulesAfter)
			assert.True(t, checkIfTableExistInVSchema(ctx, t, tme.ts, "ks1", "t1"))
		})
	}
}

// TestReverseTrafficAllowedForNonMigrationWorkflow checks that a Materialize
// workflow whose reads were already switched, as an older release allowed, can
// still be reversed, and that it can then neither be switched nor completed.
func TestReverseTrafficAllowedForNonMigrationWorkflow(t *testing.T) {
	ctx := t.Context()
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks1",
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "replica,rdonly",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
	}
	tme := newTestTableMigrater(ctx, t)
	t.Cleanup(func() { tme.stopTablets(t) })
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)

	// Switch the reads while the streams still say MoveTables, which stands in
	// for the switch that an older release performed on a Materialize workflow.
	tme.expectNoPreviousJournals()
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, WorkflowStateReadsSwitched, wf.CurrentState())

	setStreamWorkflowType(t, tme, binlogdatapb.VReplicationWorkflowType_Materialize)
	require.Equal(t, WorkflowStateReadsSwitched, wf.CurrentState())

	_, err = wf.Complete()
	require.EqualError(t, err, "invalid action for Materialize workflow: Complete")
	_, err = wf.SwitchTraffic(workflow.DirectionForward)
	require.EqualError(t, err, "invalid action for Materialize workflow: SwitchTraffic")
	require.Equal(t, WorkflowStateReadsSwitched, wf.CurrentState())

	tme.expectNoPreviousJournals()
	require.NoError(t, testReverse(t, wf))
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
}

// TestReverseTrafficRejectsReverseOfNonMigrationWorkflow checks that a
// backward request that names the _reverse workflow of a Materialize workflow
// is refused: its write switch would load the original workflow and switch
// its writes to the target.
func TestReverseTrafficRejectsReverseOfNonMigrationWorkflow(t *testing.T) {
	ctx := t.Context()
	p := &VReplicationWorkflowParams{
		Workflow:                        "test",
		SourceKeyspace:                  "ks1",
		TargetKeyspace:                  "ks2",
		Tables:                          "t1,t2",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "primary",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
	}
	tme := newTestTableMigrater(ctx, t)
	t.Cleanup(func() { tme.stopTablets(t) })
	setStreamWorkflowType(t, tme, binlogdatapb.VReplicationWorkflowType_Materialize)
	// Without the check, the write switch finds every query it needs.
	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)
	tme.expectNoPreviousJournals()
	rulesBefore, err := topotools.GetRoutingRules(ctx, tme.ts)
	require.NoError(t, err)

	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, &VReplicationWorkflowParams{
		Workflow:                        "test_reverse",
		TargetKeyspace:                  "ks1",
		Cells:                           "cell1,cell2",
		TabletTypes:                     "primary",
		Timeout:                         DefaultActionTimeout,
		MaxAllowedTransactionLagSeconds: defaultMaxAllowedTransactionLagSeconds,
	})
	require.NoError(t, err)
	require.True(t, wf.Exists())

	_, err = wf.ReverseTraffic()
	require.EqualError(t, err, "invalid action for Materialize workflow: SwitchTraffic")
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

	rulesAfter, err := topotools.GetRoutingRules(ctx, tme.ts)
	require.NoError(t, err)
	assert.Equal(t, rulesBefore, rulesAfter)
	original, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	assert.Equal(t, WorkflowStateNotSwitched, original.CurrentState())
}

// TestValidateMigrationWorkflowType checks every stored workflow type: only
// MoveTables, Reshard and Migrate may be switched or completed.
func TestValidateMigrationWorkflowType(t *testing.T) {
	allowed := map[binlogdatapb.VReplicationWorkflowType]bool{
		binlogdatapb.VReplicationWorkflowType_MoveTables: true,
		binlogdatapb.VReplicationWorkflowType_Reshard:    true,
		binlogdatapb.VReplicationWorkflowType_Migrate:    true,
	}
	for value, name := range binlogdatapb.VReplicationWorkflowType_name {
		workflowType := binlogdatapb.VReplicationWorkflowType(value)
		t.Run(name, func(t *testing.T) {
			vrw := &VReplicationWorkflow{ts: &trafficSwitcher{workflowType: workflowType}}
			err := vrw.validateMigrationWorkflowType("SwitchTraffic")
			if allowed[workflowType] {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, fmt.Sprintf("invalid action for %s workflow: SwitchTraffic", name))
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		})
	}
	// A workflow that does not exist has no stored type to check.
	require.NoError(t, (&VReplicationWorkflow{}).validateMigrationWorkflowType("Complete"))
}

// TestSwitchTrafficRejectsStoredMigrateWorkflow checks that a workflow stored
// as Migrate cannot be switched through the MoveTables command, and that
// nothing is written for it.
func TestSwitchTrafficRejectsStoredMigrateWorkflow(t *testing.T) {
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
	t.Cleanup(func() { tme.stopTablets(t) })
	setStreamWorkflowType(t, tme, binlogdatapb.VReplicationWorkflowType_Migrate)
	// Without the check, the switch finds every query it needs.
	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)
	tme.expectNoPreviousJournals()

	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	rulesBefore, err := topotools.GetRoutingRules(ctx, tme.ts)
	require.NoError(t, err)

	_, err = wf.SwitchTraffic(workflow.DirectionForward)
	require.EqualError(t, err, "invalid action for Migrate workflow: SwitchTraffic")
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

	assert.Equal(t, WorkflowStateNotSwitched, wf.CurrentState())
	rulesAfter, err := topotools.GetRoutingRules(ctx, tme.ts)
	require.NoError(t, err)
	assert.Equal(t, rulesBefore, rulesAfter)
}

// TestCompleteStoredMigrateWorkflowKeepsSourceTables checks that completing a
// workflow stored as Migrate through the MoveTables command only deletes the
// target streams. The workflow is first switched as a MoveTables workflow,
// which is the state that an older release could leave a Migrate workflow in:
// completing it as MoveTables would drop the source tables, and for a Migrate
// workflow those are in the external cluster.
func TestCompleteStoredMigrateWorkflowKeepsSourceTables(t *testing.T) {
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
	t.Cleanup(func() { tme.stopTablets(t) })
	wf, err := tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	tme.expectNoPreviousJournals()
	expectMoveTablesQueries(t, tme, p)
	tme.expectNoPreviousJournals()
	require.NoError(t, testSwitchForward(t, wf))
	require.Equal(t, WorkflowStateAllSwitched, wf.CurrentState())

	setStreamWorkflowType(t, tme, binlogdatapb.VReplicationWorkflowType_Migrate)
	wf, err = tme.wr.NewVReplicationWorkflow(ctx, MoveTablesWorkflow, p)
	require.NoError(t, err)
	require.Equal(t, WorkflowStateAllSwitched, wf.CurrentState())

	require.NoError(t, testComplete(t, wf))

	for _, table := range []string{"t1", "t2"} {
		assert.True(t, checkIfTableExistInVSchema(ctx, t, tme.ts, "ks1", table), "source table %s must stay in the vschema", table)
		assert.True(t, checkIfTableExistInVSchema(ctx, t, tme.ts, "ks2", table))
		assert.Zero(t, tme.tmeDB.GetQueryCalledNum(fmt.Sprintf("drop table `vt_ks1`.`%s`", table)), "source table %s must not be dropped", table)
	}
}

// TestIsMigrateWorkflow checks what counts as a Migrate workflow: the Migrate
// command, a workflow stored as Migrate, and a workflow whose streams read
// from an external cluster, which is how the legacy Migrate command stores
// its workflows.
func TestIsMigrateWorkflow(t *testing.T) {
	testCases := []struct {
		name string
		vrw  *VReplicationWorkflow
		want bool
	}{
		{
			name: "Migrate command, workflow not created",
			vrw:  &VReplicationWorkflow{workflowType: MigrateWorkflow},
			want: true,
		},
		{
			name: "MoveTables command, workflow not created",
			vrw:  &VReplicationWorkflow{workflowType: MoveTablesWorkflow},
		},
		{
			name: "MoveTables command, stored as Migrate",
			vrw: &VReplicationWorkflow{
				workflowType: MoveTablesWorkflow,
				ts:           &trafficSwitcher{workflowType: binlogdatapb.VReplicationWorkflowType_Migrate},
			},
			want: true,
		},
		{
			name: "MoveTables command, stored as MoveTables with an external cluster",
			vrw: &VReplicationWorkflow{
				workflowType: MoveTablesWorkflow,
				ts:           &trafficSwitcher{workflowType: binlogdatapb.VReplicationWorkflowType_MoveTables, externalCluster: "ext1"},
			},
			want: true,
		},
		{
			name: "MoveTables command, stored as MoveTables",
			vrw: &VReplicationWorkflow{
				workflowType: MoveTablesWorkflow,
				ts:           &trafficSwitcher{workflowType: binlogdatapb.VReplicationWorkflowType_MoveTables},
			},
		},
		{
			name: "Reshard command, stored as Reshard",
			vrw: &VReplicationWorkflow{
				workflowType: ReshardWorkflow,
				ts:           &trafficSwitcher{workflowType: binlogdatapb.VReplicationWorkflowType_Reshard},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.vrw.isMigrateWorkflow())
		})
	}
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
