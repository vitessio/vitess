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

package vreplication

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vterrors"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
)

func TestMoveTablesBuffering(t *testing.T) {
	ogReplicas := defaultReplicas
	ogRdOnly := defaultRdonly
	defer func() {
		defaultReplicas = ogReplicas
		defaultRdonly = ogRdOnly
	}()
	defaultRdonly = 0
	defaultReplicas = 0
	vc = setupMinimalCluster(t)
	defer vc.TearDown()

	currentWorkflowType = binlogdatapb.VReplicationWorkflowType_MoveTables
	setupMinimalTargetKeyspace(t)
	tables := "loadtest"
	err := tstWorkflowExec(t, defaultCellName, defaultWorkflowName, defaultSourceKs, defaultTargetKs,
		tables, workflowActionCreate, "", "", "", defaultWorkflowExecOptions)
	require.NoError(t, err)
	require.NoError(t, waitForWorkflowState(vc, defaultKsWorkflow, binlogdatapb.VReplicationWorkflowState_Running.String()))

	lg := newLoadGenerator(t, vc)
	go func() {
		lg.start()
	}()
	lg.waitForCount(1000)

	catchup(t, targetTab1, defaultWorkflowName, "MoveTables")
	catchup(t, targetTab2, defaultWorkflowName, "MoveTables")
	vdiff(t, defaultTargetKs, defaultWorkflowName, "", nil)
	waitForLowLag(t, defaultTargetKs, defaultWorkflowName)
	// A table that no workflow owns, denied on the source, must not keep the
	// buffering until its maximum duration (#22416). Denied before the
	// switches, it stays listed before the workflow's tables.
	err = vc.VtctldClient.ExecuteCommand("SetShardTabletControl", "--denied-tables=a_unowned_table",
		defaultSourceKs+"/0", "primary")
	require.NoError(t, err)
	slowSwitch := false
	timeSwitch := func(switchTraffic func(*testing.T)) {
		start := time.Now()
		switchTraffic(t)
		slowSwitch = slowSwitch || switchOutlastsBuffering(time.Since(start))
	}
	for range 10 {
		timeSwitch(tstWorkflowSwitchReadsAndWrites)
		lg.waitForTrafficToResume()
		timeSwitch(tstWorkflowReverseReadsAndWrites)
		lg.waitForTrafficToResume()
	}
	log.Info("SwitchWrites done")
	lg.stop()
	assertBufferEndsBeforeMaxDuration(t, defaultSourceKs, slowSwitch)
	assertBufferEndsBeforeMaxDuration(t, defaultTargetKs, slowSwitch)

	assertPartiallyDeniedUpdateRunsOnce(t)

	log.Info("TestMoveTablesBuffering: done")
}

// assertPartiallyDeniedUpdateRunsOnce checks that vtgate returns an error, and
// doesn't run a MULTI_SHARD_AUTOCOMMIT update again, when one shard denies the
// table and the other one commits the update (#22668).
func assertPartiallyDeniedUpdateRunsOnce(t *testing.T) {
	conn := getConnection(t, vc.ClusterConfig.hostname, vc.ClusterConfig.vtgateMySQLPort)
	defer conn.Close()

	// The workflow doesn't move this table, so no routing rule applies to it.
	// Its reverse_bits vindex puts id1=2 on shard -80 and id1=1 on 80-.
	execQuery(t, conn, "use `"+defaultTargetKs+"`")
	execQuery(t, conn, "create table ukTable (id1 int not null, id2 int not null, name varchar(20), primary key(id1))")
	execQuery(t, conn, "insert into ukTable(id1, id2) values (1, 0), (2, 0)")

	deniedShard := defaultTargetKs + "/80-"
	err := vc.VtctldClient.ExecuteCommand("SetShardTabletControl", "--denied-tables=ukTable", deniedShard, "primary")
	require.NoError(t, err)
	// The primary applies the denied tables when it refreshes its state.
	err = vc.VtctldClient.ExecuteCommand("RefreshStateByShard", deniedShard)
	require.NoError(t, err)

	_, updateErr := conn.ExecuteFetch("update /*vt+ MULTI_SHARD_AUTOCOMMIT=1 */ ukTable set id2 = id2 + 1", 1, false)
	require.ErrorContains(t, updateErr, "enforce denied tables")

	// Ask MySQL directly, as the tablet of the denied shard rejects reads too.
	for _, tc := range []struct {
		tablet *cluster.VttabletProcess
		want   string
	}{
		{tablet: targetTab1, want: "[[INT32(2) INT32(1)]]"},
		{tablet: targetTab2, want: "[[INT32(1) INT32(0)]]"},
	} {
		qr, err := tc.tablet.QueryTablet("select id1, id2 from ukTable", defaultTargetKs, true)
		require.NoError(t, err)
		assert.Equal(t, tc.want, fmt.Sprintf("%v", qr.Rows), "rows on shard %s", tc.tablet.Shard)
	}
	require.ErrorContains(t, updateErr, vterrors.PartialExecCommitted)
}
