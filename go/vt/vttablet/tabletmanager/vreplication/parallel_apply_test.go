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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/timer"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/mysqlctl"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
)

// testCtx returns the test context, which is cancelled when the test ends.
// This is essential for tests that create an applyScheduler, because
// newApplyScheduler spawns a goroutine that blocks on ctx.Done().
func testCtx(t *testing.T) context.Context {
	t.Helper()
	return t.Context()
}

// ---------- computeLastEventTimestamp tests ----------

func TestComputeLastEventTimestamp_EmptyEvents(t *testing.T) {
	ts, ct := computeLastEventTimestamp(nil)
	assert.Equal(t, int64(0), ts)
	assert.Equal(t, int64(0), ct)

	ts, ct = computeLastEventTimestamp([]*binlogdatapb.VEvent{})
	assert.Equal(t, int64(0), ts)
	assert.Equal(t, int64(0), ct)
}

func TestComputeLastEventTimestamp_LastEventHasTimestamp(t *testing.T) {
	events := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_ROW, Timestamp: 100, CurrentTime: 200},
		{Type: binlogdatapb.VEventType_ROW, Timestamp: 300, CurrentTime: 400},
	}
	ts, ct := computeLastEventTimestamp(events)
	assert.Equal(t, int64(300), ts)
	assert.Equal(t, int64(400), ct)
}

func TestComputeLastEventTimestamp_SkipsZeroTimestamp(t *testing.T) {
	events := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_ROW, Timestamp: 100, CurrentTime: 200},
		{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 0, CurrentTime: 0},
	}
	ts, ct := computeLastEventTimestamp(events)
	assert.Equal(t, int64(100), ts)
	assert.Equal(t, int64(200), ct)
}

func TestComputeLastEventTimestamp_SkipsThrottledHeartbeat(t *testing.T) {
	events := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_ROW, Timestamp: 100, CurrentTime: 200},
		{Type: binlogdatapb.VEventType_HEARTBEAT, Timestamp: 500, CurrentTime: 600, Throttled: true},
	}
	ts, ct := computeLastEventTimestamp(events)
	assert.Equal(t, int64(100), ts)
	assert.Equal(t, int64(200), ct)
}

func TestComputeLastEventTimestamp_NonThrottledHeartbeatCounts(t *testing.T) {
	events := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_ROW, Timestamp: 100, CurrentTime: 200},
		{Type: binlogdatapb.VEventType_HEARTBEAT, Timestamp: 500, CurrentTime: 600, Throttled: false},
	}
	ts, ct := computeLastEventTimestamp(events)
	assert.Equal(t, int64(500), ts)
	assert.Equal(t, int64(600), ct)
}

func TestComputeLastEventTimestamp_AllZeroTimestamp(t *testing.T) {
	events := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 0},
		{Type: binlogdatapb.VEventType_BEGIN, Timestamp: 0},
	}
	ts, ct := computeLastEventTimestamp(events)
	assert.Equal(t, int64(0), ts)
	assert.Equal(t, int64(0), ct)
}

// ---------- sync.Pool helpers tests ----------

func TestAcquireReleaseApplyTxn(t *testing.T) {
	txn := acquireApplyTxn()
	require.NotNil(t, txn)

	// Set some fields
	txn.order = 42
	txn.sequenceNumber = 10
	txn.forceGlobal = true

	// Release should zero out the struct
	releaseApplyTxn(txn)

	// Acquire again — may get the same or a new object, but it should be zeroed
	txn2 := acquireApplyTxn()
	require.NotNil(t, txn2)
	assert.Equal(t, int64(0), txn2.order)
	assert.Equal(t, int64(0), txn2.sequenceNumber)
	assert.False(t, txn2.forceGlobal)
	releaseApplyTxn(txn2)
}

func TestAcquireReleaseApplyTxnPayload(t *testing.T) {
	p := acquireApplyTxnPayload()
	require.NotNil(t, p)

	p.timestamp = 999
	p.mustSave = true

	// Attach to a txn and release
	txn := acquireApplyTxn()
	txn.payload = p
	releaseApplyTxn(txn)

	p2 := acquireApplyTxnPayload()
	require.NotNil(t, p2)
	assert.Equal(t, int64(0), p2.timestamp)
	assert.False(t, p2.mustSave)
	applyTxnPayloadPool.Put(p2)
}

func TestReleaseApplyTxnNilPayload(t *testing.T) {
	txn := acquireApplyTxn()
	txn.order = 5
	txn.payload = nil
	// Should not panic
	releaseApplyTxn(txn)
}

// ---------- scheduler gaps: waitForIdle, close ----------

func TestApplySchedulerWaitForIdle(t *testing.T) {
	ctx := testCtx(t)
	s := newApplyScheduler(ctx)

	// Empty scheduler: waitForIdle returns immediately
	err := s.waitForIdle(ctx)
	require.NoError(t, err)

	// Enqueue and dequeue a txn, mark committed, then waitForIdle
	txn := &applyTxn{order: 1, writeset: []uint64{100}}
	require.NoError(t, s.enqueue(txn))
	got, err := s.nextReady(ctx)
	require.NoError(t, err)

	// With inflight txn, waitForIdle should block
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- s.waitForIdle(ctx)
	}()

	assert.Never(t, func() bool {
		return len(doneCh) > 0
	}, 50*time.Millisecond, 5*time.Millisecond)

	// Mark committed → idle
	require.NoError(t, s.markCommitted(got))

	assert.Eventually(t, func() bool {
		return len(doneCh) > 0
	}, 200*time.Millisecond, 5*time.Millisecond)
	require.NoError(t, <-doneCh)

	// A dispatched-but-uncommitted noConflict txn (e.g. a position-only save)
	// must also keep waitForIdle blocked: the DDL barrier relies on it to
	// guarantee ALL scheduled work has been applied before the next fetch.
	// noConflict txns bump only inflightNoConflict, so an idle check that
	// omits that counter would let the barrier return too early.
	noConflict := &applyTxn{order: 2, noConflict: true}
	require.NoError(t, s.enqueue(noConflict))
	gotNoConflict, err := s.nextReady(ctx)
	require.NoError(t, err)
	require.Same(t, noConflict, gotNoConflict)

	noConflictDone := make(chan error, 1)
	go func() {
		noConflictDone <- s.waitForIdle(ctx)
	}()
	assert.Never(t, func() bool {
		return len(noConflictDone) > 0
	}, 50*time.Millisecond, 5*time.Millisecond)

	require.NoError(t, s.markCommitted(gotNoConflict))
	assert.Eventually(t, func() bool {
		return len(noConflictDone) > 0
	}, 200*time.Millisecond, 5*time.Millisecond)
	require.NoError(t, <-noConflictDone)
}

func TestApplySchedulerWaitForIdleCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := newApplyScheduler(ctx)

	txn := &applyTxn{order: 1, forceGlobal: true}
	require.NoError(t, s.enqueue(txn))
	_, err := s.nextReady(ctx)
	require.NoError(t, err)

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- s.waitForIdle(ctx)
	}()

	cancel()

	assert.Eventually(t, func() bool {
		return len(doneCh) > 0
	}, 200*time.Millisecond, 5*time.Millisecond)
	err = <-doneCh
	require.Error(t, err)
}

func TestApplySchedulerClose(t *testing.T) {
	ctx := testCtx(t)
	s := newApplyScheduler(ctx)

	// Enqueue some transactions
	require.NoError(t, s.enqueue(&applyTxn{order: 1, writeset: []uint64{100}}))
	require.NoError(t, s.enqueue(&applyTxn{order: 2, writeset: []uint64{200}}))

	s.mu.Lock()
	assert.Equal(t, 2, s.pendingCount)
	s.mu.Unlock()

	err := s.close()
	require.Error(t, err) // returns io.EOF

	s.mu.Lock()
	assert.Equal(t, 2, s.pendingCount)
	assert.Len(t, s.pending, 2)
	assert.Equal(t, 0, s.pendingOff)
	s.mu.Unlock()
}

// ---------- noConflict scheduling tests ----------

func TestApplySchedulerNoConflictAlwaysReady(t *testing.T) {
	ctx := testCtx(t)
	s := newApplyScheduler(ctx)

	// A forceGlobal txn is inflight
	global := &applyTxn{order: 1, forceGlobal: true}
	require.NoError(t, s.enqueue(global))
	got, err := s.nextReady(ctx)
	require.NoError(t, err)
	require.Equal(t, global, got)

	// Now enqueue a noConflict txn — should be ready even with inflight global
	nc := &applyTxn{order: 2, noConflict: true}
	require.NoError(t, s.enqueue(nc))

	gotNC, err := s.nextReady(ctx)
	require.NoError(t, err)
	require.Equal(t, nc, gotNC)

	require.NoError(t, s.markCommitted(got))
	require.NoError(t, s.markCommitted(gotNC))
}

// ---------- removePendingLocked compaction tests ----------

func TestApplySchedulerRemovePendingCompaction(t *testing.T) {
	ctx := testCtx(t)
	s := newApplyScheduler(ctx)

	// Enqueue 4 transactions with independent writesets
	for i := int64(1); i <= 4; i++ {
		require.NoError(t, s.enqueue(&applyTxn{order: i, writeset: []uint64{uint64(i)}}))
	}

	// Dequeue all 4 — this exercises removePendingLocked compaction
	for range 4 {
		got, err := s.nextReady(ctx)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.NoError(t, s.markCommitted(got))
	}

	s.mu.Lock()
	assert.Equal(t, 0, s.pendingCount)
	s.mu.Unlock()
}

// ---------- snapshotTablePlans tests ----------

func TestSnapshotTablePlans_Nil(t *testing.T) {
	mu := &sync.RWMutex{}
	version := &atomic.Int64{}
	var cachedVersion int64
	result := snapshotTablePlans(mu, nil, version, &cachedVersion, nil)
	assert.Nil(t, result)
}

func TestSnapshotTablePlans_CopiesMap(t *testing.T) {
	mu := &sync.RWMutex{}
	plans := map[string]*TablePlan{
		"t1": {TargetName: "t1"},
		"t2": {TargetName: "t2"},
	}
	version := &atomic.Int64{}
	version.Store(1)
	var cachedVersion int64

	snap := snapshotTablePlans(mu, plans, version, &cachedVersion, nil)
	require.Len(t, snap, 2)
	assert.Equal(t, "t1", snap["t1"].TargetName)
	assert.Equal(t, "t2", snap["t2"].TargetName)
	assert.Equal(t, int64(1), cachedVersion)

	// Modify original — snapshot should not be affected
	plans["t3"] = &TablePlan{TargetName: "t3"}
	assert.Len(t, snap, 2)
}

func TestSnapshotTablePlans_UsesCacheWhenVersionMatches(t *testing.T) {
	mu := &sync.RWMutex{}
	plans := map[string]*TablePlan{
		"t1": {TargetName: "t1"},
	}
	version := &atomic.Int64{}
	version.Store(5)
	var cachedVersion int64 = 5
	cached := map[string]*TablePlan{
		"cached": {TargetName: "cached"},
	}

	snap := snapshotTablePlans(mu, plans, version, &cachedVersion, cached)
	// Should return the cached map since versions match
	require.Len(t, snap, 1)
	assert.Equal(t, "cached", snap["cached"].TargetName)
}

func TestSnapshotTablePlans_RefreshesCacheWhenVersionChanges(t *testing.T) {
	mu := &sync.RWMutex{}
	plans := map[string]*TablePlan{
		"t1": {TargetName: "t1"},
	}
	version := &atomic.Int64{}
	version.Store(6)
	var cachedVersion int64 = 5
	cached := map[string]*TablePlan{
		"stale": {TargetName: "stale"},
	}

	snap := snapshotTablePlans(mu, plans, version, &cachedVersion, cached)
	require.Len(t, snap, 1)
	assert.Equal(t, "t1", snap["t1"].TargetName)
	assert.Equal(t, int64(6), cachedVersion)
}

// ---------- scheduleItems tests ----------

// testVPlayer creates a minimal vplayer stub for testing scheduleItems.
// The returned vplayer has mocked query/commit functions and a mock DB client.
func testVPlayer(t *testing.T) (*vplayer, *binlogplayer.MockDBClient) {
	t.Helper()
	mockDB := binlogplayer.NewMockDBClient(t)
	stats := binlogplayer.NewStats()
	stats.VReplicationLagGauges.Stop()
	t.Cleanup(stats.Stop)

	config, err := vttablet.NewVReplicationConfig(nil)
	require.NoError(t, err)
	vr := &vreplicator{
		id:             1,
		stats:          stats,
		dbClient:       newVDBClient(mockDB, stats, config.RelayLogMaxItems),
		mysqld:         &stubMysqld{},
		workflowConfig: config,
		vre:            &Engine{},
		source:         &binlogdatapb.BinlogSource{OnDdl: binlogdatapb.OnDDLAction_IGNORE},
	}

	vp := &vplayer{
		vr:                vr,
		tablePlansMu:      &sync.RWMutex{},
		tablePlans:        make(map[string]*TablePlan),
		tablePlansVersion: &atomic.Int64{},
		serialMu:          &sync.Mutex{},
		parallelOrder:     &atomic.Int64{},
		lagSnapshot:       &atomic.Pointer[lagSnapshot]{},
		timeLastSaved:     time.Now(),
		idStr:             "1",
		query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
			return &sqltypes.Result{}, nil
		},
		commit: func() error {
			return nil
		},
		dbClient: vr.dbClient,
	}
	return vp, mockDB
}

// stubMysqld is a mysqld that cannot be connected to, as when it is down, but
// that returns the given triggers, or error, for queryTriggers. Its other
// methods are not implemented.
type stubMysqld struct {
	mysqlctl.MysqlDaemon
	triggers    *sqltypes.Result
	triggersErr error
	// onTriggers is called, if set, when the triggers are read.
	onTriggers func()
}

func (*stubMysqld) GetDbaConnection(ctx context.Context) (*dbconnpool.DBConnection, error) {
	return nil, errors.New("mysqld is unreachable")
}

func (*stubMysqld) GetSchema(
	ctx context.Context, dbName string, request *tabletmanagerdatapb.GetSchemaRequest,
) (*tabletmanagerdatapb.SchemaDefinition, error) {
	return nil, errors.New("mysqld is unreachable")
}

func (m *stubMysqld) FetchSuperQuery(ctx context.Context, query string) (*sqltypes.Result, error) {
	if !strings.Contains(query, "information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA = ") {
		return nil, fmt.Errorf("unexpected query: %s", query)
	}
	if m.onTriggers != nil {
		m.onTriggers()
	}
	if m.triggersErr != nil {
		return nil, m.triggersErr
	}
	if m.triggers == nil {
		return &sqltypes.Result{}, nil
	}
	return m.triggers, nil
}

func TestTestVPlayerDoesNotMutateDefaultWorkflowConfig(t *testing.T) {
	defaults := vttablet.InitVReplicationConfigDefaults()
	savedWorkers := defaults.ParallelReplicationWorkers
	t.Cleanup(func() {
		defaults.ParallelReplicationWorkers = savedWorkers
	})
	defaults.ParallelReplicationWorkers = 1

	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	config, err := vttablet.NewVReplicationConfig(nil)
	require.NoError(t, err)
	assert.Equal(t, 1, config.ParallelReplicationWorkers)
}

func TestExtractDDLAffectedTables_MixedCaseDDLMatchesLowercasePlan(t *testing.T) {
	tracked, conservative := extractDDLAffectedTables(
		"alter table T1 add column c1 bigint",
		sqlparser.NewTestParser(),
		map[string]*TablePlan{
			"t1": {TargetName: "t1"},
		},
		nil,
	)

	require.False(t, conservative)
	require.Contains(t, tracked, "t1")
	require.Contains(t, tracked["t1"].refreshedPlans, "t1")
}

func TestResolvedPostDDLStalePlans_MixedCaseDroppedNameMatchesLowercaseBarrier(t *testing.T) {
	stalePlan := &TablePlan{TargetName: "t1"}
	resolved := resolvedPostDDLStalePlans(
		map[string]*TablePlan{"t1": stalePlan},
		map[string]struct{}{"T1": {}},
		map[string]postDDLStalePlan{
			"t1": {
				stalePlan:      stalePlan,
				refreshedPlans: map[string]*TablePlan{"t1": stalePlan},
				allowDisappear: true,
			},
		},
	)

	require.Contains(t, resolved, "t1")
}

func TestSnapshotPostDDLStalePlans_MixedCaseDroppedNameSkipsLowercasePlan(t *testing.T) {
	tracked := snapshotPostDDLStalePlans(
		map[string]*TablePlan{"t1": {TargetName: "t1"}},
		map[string]struct{}{"T1": {}},
	)

	assert.Nil(t, tracked)
}

func TestUnresolvedPostDDLStalePlans_MixedCaseRefreshNameMatchesLowercasePlan(t *testing.T) {
	unresolved := unresolvedPostDDLStalePlans(
		map[string]*TablePlan{"t1_new": {TargetName: "t1_new"}},
		nil,
		map[string]postDDLStalePlan{
			"t1": {
				stalePlan:      &TablePlan{TargetName: "t1"},
				refreshedPlans: map[string]*TablePlan{"T1_NEW": nil},
			},
		},
	)

	assert.Nil(t, unresolved)
}

func TestTxnTouchesPostDDLBarrier_MixedCaseRefreshTargetMatchesLowercaseRow(t *testing.T) {
	touches := txnTouchesPostDDLBarrier(
		[]*binlogdatapb.VEvent{{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName:  "t1_new",
				RowChanges: []*binlogdatapb.RowChange{{}},
			},
		}},
		map[string]postDDLStalePlan{
			"t1": {
				stalePlan:      &TablePlan{TargetName: "t1"},
				refreshedPlans: map[string]*TablePlan{"T1_NEW": nil},
			},
		},
		false,
	)

	assert.True(t, touches)
}

func TestApplyEvent_FieldClearsMixedCaseDroppedTableEntry(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 1
	vp.postDDLDroppedTables = map[string]struct{}{"T1": {}}
	mockDB.AddInvariant("begin", &sqltypes.Result{})
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {
			TargetName:       "t1",
			IdentityColumns:  []string{"id"},
			Insert:           sqlparser.BuildParsedQuery("insert into t1 values (:a)"),
			TablePlanBuilder: &tablePlanBuilder{},
		},
	}}

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: "t1",
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
			},
		},
	}, false))

	assert.Empty(t, vp.postDDLDroppedTables)
}

// publishExecutedDDLBarrier mirrors commitLoop's post-DDL publication so the
// scheduler tests can model only DDLs that actually executed on the target. It
// leaves out rebuildPostDDLTablePlans, so the barrier stays as it does for a
// table whose plan the commit cannot rebuild.
func publishExecutedDDLBarrier(t *testing.T, vp *vplayer, statement string) {
	t.Helper()
	vp.serialMu.Lock()
	defer vp.serialMu.Unlock()
	vp.targetSchemaVersion++
	vp.tablePlansMu.RLock()
	ddlStalePlans, conservative := extractDDLAffectedTables(statement, vp.vr.vre.env.Parser(), vp.tablePlans, vp.postDDLDroppedTables)
	for name := range resolvedPostDDLStalePlans(vp.tablePlans, vp.postDDLDroppedTables, vp.postDDLStalePlans) {
		if _, ok := ddlStalePlans[name]; ok {
			delete(vp.postDDLStalePlans, name)
		}
	}
	renameTargets := extractDDLRenameTargets(statement, vp.vr.vre.env.Parser())
	retargetPostDDLStalePlans(vp.postDDLStalePlans, renameTargets, vp.tablePlans)
	vp.tablePlansMu.RUnlock()
	vp.postDDLStalePlans = mergePostDDLStalePlans(vp.postDDLStalePlans, ddlStalePlans)
	vp.postDDLConservative = vp.postDDLConservative || conservative
	vp.postDDLDroppedTables = mergeDroppedTables(vp.postDDLDroppedTables, extractDroppedTables(statement, vp.vr.vre.env.Parser()))
}

// commitScheduledExecutedDDL models a commitLoop DDL commit and then syncs the
// resulting barrier into scheduler state the way the next fetch would observe it.
func commitScheduledExecutedDDL(t *testing.T, ctx context.Context, scheduler *applyScheduler, state *parallelScheduleState, vp *vplayer) {
	t.Helper()
	ddlTxn, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.Equal(t, binlogdatapb.VEventType_DDL, ddlTxn.payload.events[0].Type)
	publishExecutedDDLBarrier(t, vp, ddlTxn.payload.events[0].Statement)
	require.NoError(t, scheduler.markCommitted(ddlTxn))
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, nil))
}

func TestApplyEventsParallelCanceledContext(t *testing.T) {
	vp, _ := testVPlayer(t)

	ctx, cancel := context.WithCancel(testCtx(t))
	cancel()

	vp.vr.workflowConfig.ParallelReplicationWorkers = 1

	relay := newRelayLog(ctx, 10, 100, nil)

	err := vp.applyEventsParallel(ctx, relay)
	require.ErrorIs(t, err, context.Canceled)
}

func TestApplyEventsParallelReturnsScheduleError(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)

	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	// The default config batches, and batching workers turn on multi
	// statement support for their connections.
	mockDB.AllowMultiStatements = true

	mockDB.AddInvariant("set @@session.time_zone", &sqltypes.Result{})
	mockDB.AddInvariant("set session transaction isolation level read committed", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.innodb_lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("select @@session.binlog_format", &sqltypes.Result{})
	mockDB.AddInvariant("set names 'binary'", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_read_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_write_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.sql_mode", &sqltypes.Result{})
	mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
	mockDB.AddInvariant("select pos, stop_pos, max_tps, max_replication_lag, state, workflow_type, workflow, workflow_sub_type, defer_secondary_keys, options from _vt.vreplication where id=1", sqlModeWorkflowSettingsResult(binlogdatapb.VReplicationWorkflowType_MoveTables))
	mockDB.AddInvariant("select @@session.sql_mode as sql_mode", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("sql_mode", "varchar"),
		"STRICT_TRANS_TABLES",
	))
	mockDB.AddInvariant("select count(distinct table_name) from _vt.copy_state where vrepl_id=1", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("count(distinct table_name)", "int64"),
		"0",
	))
	mockDB.AddInvariant("max_allowed_packet", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("max_allowed_packet", "int64"),
		"4194304",
	))
	mockDB.AddInvariant("rollback", &sqltypes.Result{})

	if vp.vr.vre == nil {
		vp.vr.vre = &Engine{}
	}
	if vp.vr.vre.throttlerClient == nil {
		vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope)
	}
	if vp.vr.vre.dbClientFactoryFiltered == nil {
		vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient { return mockDB }
	}

	relay := newRelayLog(ctx, 10, 100, nil)
	invalidGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"}
	require.NoError(t, relay.Send([]*binlogdatapb.VEvent{invalidGTID}))

	err := vp.applyEventsParallel(ctx, relay)
	require.Error(t, err)
}

func TestApplyEventsParallelCommitsScheduledPrefixBeforeScheduleError(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)

	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	// The default config batches, and batching workers turn on multi
	// statement support for their connections.
	mockDB.AllowMultiStatements = true
	vp.vr.workflowConfig.StoreCompressedGTID = false

	mockDB.AddInvariant("set @@session.time_zone", &sqltypes.Result{})
	mockDB.AddInvariant("set session transaction isolation level read committed", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.innodb_lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("select @@session.binlog_format", &sqltypes.Result{})
	mockDB.AddInvariant("set names 'binary'", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_read_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_write_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.sql_mode", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.foreign_key_checks", &sqltypes.Result{})
	mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
	mockDB.AddInvariant("select pos, stop_pos, max_tps, max_replication_lag, state, workflow_type, workflow, workflow_sub_type, defer_secondary_keys, options from _vt.vreplication where id=1", sqlModeWorkflowSettingsResult(binlogdatapb.VReplicationWorkflowType_MoveTables))
	mockDB.AddInvariant("select count(distinct table_name) from _vt.copy_state where vrepl_id=1", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("count(distinct table_name)", "int64"),
		"0",
	))
	mockDB.AddInvariant("max_allowed_packet", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("max_allowed_packet", "int64"),
		"4194304",
	))
	mockDB.ExpectRequestRE("update _vt\\.vreplication set pos=", &sqltypes.Result{}, nil)
	mockDB.AddInvariant("rollback", &sqltypes.Result{})
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return vp.dbClient.Execute(sql)
	}
	vp.commit = vp.dbClient.Commit

	if vp.vr.vre == nil {
		vp.vr.vre = &Engine{}
	}
	if vp.vr.vre.throttlerClient == nil {
		vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope)
	}
	if vp.vr.vre.dbClientFactoryFiltered == nil {
		vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient { return mockDB }
	}

	relay := newRelayLog(ctx, 10, 100, nil)
	validGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}
	otherEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_OTHER, Timestamp: 100}
	invalidGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"}
	require.NoError(t, relay.Send([]*binlogdatapb.VEvent{validGTID, otherEvent, invalidGTID}))

	err := vp.applyEventsParallel(ctx, relay)
	require.Error(t, err)
	mockDB.Wait()
}

func TestApplyEventsParallelReturnsNilAfterScheduledStopPosEvenIfLaterScheduleFails(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)

	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	// The default config batches, and batching workers turn on multi
	// statement support for their connections.
	mockDB.AllowMultiStatements = true
	vp.vr.workflowConfig.StoreCompressedGTID = false

	mockDB.AddInvariant("set @@session.time_zone", &sqltypes.Result{})
	mockDB.AddInvariant("set session transaction isolation level read committed", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.innodb_lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("select @@session.binlog_format", &sqltypes.Result{})
	mockDB.AddInvariant("set names 'binary'", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_read_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_write_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.sql_mode", &sqltypes.Result{})
	mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
	mockDB.AddInvariant("select pos, stop_pos, max_tps, max_replication_lag, state, workflow_type, workflow, workflow_sub_type, defer_secondary_keys, options from _vt.vreplication where id=1", sqlModeWorkflowSettingsResult(binlogdatapb.VReplicationWorkflowType_MoveTables))
	mockDB.AddInvariant("select @@session.sql_mode as sql_mode", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("sql_mode", "varchar"),
		"STRICT_TRANS_TABLES",
	))
	mockDB.AddInvariant("select count(distinct table_name) from _vt.copy_state where vrepl_id=1", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("count(distinct table_name)", "int64"),
		"0",
	))
	mockDB.AddInvariant("max_allowed_packet", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("max_allowed_packet", "int64"),
		"4194304",
	))
	mockDB.ExpectRequestRE("update _vt\\.vreplication set pos=", &sqltypes.Result{}, nil)
	mockDB.AddInvariant("rollback", &sqltypes.Result{})
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return vp.dbClient.Execute(sql)
	}
	vp.commit = vp.dbClient.Commit

	if vp.vr.vre == nil {
		vp.vr.vre = &Engine{}
	}
	if vp.vr.vre.throttlerClient == nil {
		vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope)
	}
	if vp.vr.vre.dbClientFactoryFiltered == nil {
		vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient { return mockDB }
	}

	stopPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.stopPos = stopPos

	relay := newRelayLog(ctx, 10, 100, nil)
	validGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: replication.EncodePosition(stopPos)}
	otherEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_OTHER, Timestamp: 100}
	invalidGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"}
	require.NoError(t, relay.Send([]*binlogdatapb.VEvent{validGTID, otherEvent, invalidGTID}))

	err = vp.applyEventsParallel(ctx, relay)
	require.NoError(t, err)
	mockDB.Wait()
}

func TestApplyEventsParallelReturnsNilAfterEmptyTxnStopPosEvenIfLaterScheduleFails(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)

	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	// The default config batches, and batching workers turn on multi
	// statement support for their connections.
	mockDB.AllowMultiStatements = true
	vp.vr.workflowConfig.StoreCompressedGTID = false

	mockDB.AddInvariant("set @@session.time_zone", &sqltypes.Result{})
	mockDB.AddInvariant("set session transaction isolation level read committed", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.innodb_lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("select @@session.binlog_format", &sqltypes.Result{})
	mockDB.AddInvariant("set names 'binary'", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_read_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_write_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.sql_mode", &sqltypes.Result{})
	mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
	mockDB.AddInvariant("select pos, stop_pos, max_tps, max_replication_lag, state, workflow_type, workflow, workflow_sub_type, defer_secondary_keys, options from _vt.vreplication where id=1", sqlModeWorkflowSettingsResult(binlogdatapb.VReplicationWorkflowType_MoveTables))
	mockDB.AddInvariant("select @@session.sql_mode as sql_mode", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("sql_mode", "varchar"),
		"STRICT_TRANS_TABLES",
	))
	mockDB.AddInvariant("select count(distinct table_name) from _vt.copy_state where vrepl_id=1", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("count(distinct table_name)", "int64"),
		"0",
	))
	mockDB.AddInvariant("max_allowed_packet", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("max_allowed_packet", "int64"),
		"4194304",
	))
	mockDB.ExpectRequestRE("update _vt\\.vreplication set pos=", &sqltypes.Result{}, nil)
	mockDB.AddInvariant("rollback", &sqltypes.Result{})
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return vp.dbClient.Execute(sql)
	}
	vp.commit = vp.dbClient.Commit

	if vp.vr.vre == nil {
		vp.vr.vre = &Engine{}
	}
	if vp.vr.vre.throttlerClient == nil {
		vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope)
	}
	if vp.vr.vre.dbClientFactoryFiltered == nil {
		vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient { return mockDB }
	}

	stopPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.stopPos = stopPos

	relay := newRelayLog(ctx, 10, 100, nil)
	validGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: replication.EncodePosition(stopPos)}
	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 100}
	invalidGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"}
	require.NoError(t, relay.Send([]*binlogdatapb.VEvent{validGTID, commitEvent, invalidGTID}))

	err = vp.applyEventsParallel(ctx, relay)
	require.NoError(t, err)
	mockDB.Wait()
}

func TestApplyEventsParallelReturnsNilAfterScheduledStopDDLEvenIfLaterScheduleFails(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)

	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	// The default config batches, and batching workers turn on multi
	// statement support for their connections.
	mockDB.AllowMultiStatements = true
	vp.vr.workflowConfig.StoreCompressedGTID = false
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_STOP

	mockDB.AddInvariant("set @@session.time_zone", &sqltypes.Result{})
	mockDB.AddInvariant("set session transaction isolation level read committed", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.innodb_lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("select @@session.binlog_format", &sqltypes.Result{})
	mockDB.AddInvariant("set names 'binary'", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_read_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_write_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.sql_mode", &sqltypes.Result{})
	mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
	mockDB.AddInvariant("select pos, stop_pos, max_tps, max_replication_lag, state, workflow_type, workflow, workflow_sub_type, defer_secondary_keys, options from _vt.vreplication where id=1", sqlModeWorkflowSettingsResult(binlogdatapb.VReplicationWorkflowType_MoveTables))
	mockDB.AddInvariant("select @@session.sql_mode as sql_mode", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("sql_mode", "varchar"),
		"STRICT_TRANS_TABLES",
	))
	mockDB.AddInvariant("select count(distinct table_name) from _vt.copy_state where vrepl_id=1", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("count(distinct table_name)", "int64"),
		"0",
	))
	mockDB.AddInvariant("max_allowed_packet", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("max_allowed_packet", "int64"),
		"4194304",
	))
	mockDB.ExpectRequestRE("update _vt\\.vreplication set pos=", &sqltypes.Result{}, nil)
	mockDB.ExpectRequestRE("update _vt\\.vreplication set state=", &sqltypes.Result{}, nil)
	mockDB.AddInvariant("begin", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("rollback", &sqltypes.Result{})
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return vp.dbClient.Execute(sql)
	}
	vp.commit = vp.dbClient.Commit

	if vp.vr.vre == nil {
		vp.vr.vre = &Engine{}
	}
	if vp.vr.vre.throttlerClient == nil {
		vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope)
	}
	if vp.vr.vre.dbClientFactoryFiltered == nil {
		vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient { return mockDB }
	}

	relay := newRelayLog(ctx, 10, 100, nil)
	validGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}
	ddlEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_DDL, Statement: "alter table t1 add column c1 int", Timestamp: 100}
	invalidGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"}
	require.NoError(t, relay.Send([]*binlogdatapb.VEvent{validGTID, ddlEvent, invalidGTID}))

	err := vp.applyEventsParallel(ctx, relay)
	require.NoError(t, err)
}

func TestApplyEventsParallelReturnsNilAfterScheduledRelevantJournalEvenIfLaterScheduleFails(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)

	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	// The default config batches, and batching workers turn on multi
	// statement support for their connections.
	mockDB.AllowMultiStatements = true
	vp.vr.workflowConfig.StoreCompressedGTID = false
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {TargetName: "t1"},
	}}

	mockDB.AddInvariant("set @@session.time_zone", &sqltypes.Result{})
	mockDB.AddInvariant("set session transaction isolation level read committed", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.innodb_lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.lock_wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("select @@session.binlog_format", &sqltypes.Result{})
	mockDB.AddInvariant("set names 'binary'", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_read_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.net_write_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("set @@session.sql_mode", &sqltypes.Result{})
	mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
	mockDB.AddInvariant("select pos, stop_pos, max_tps, max_replication_lag, state, workflow_type, workflow, workflow_sub_type, defer_secondary_keys, options from _vt.vreplication where id=1", sqlModeWorkflowSettingsResult(binlogdatapb.VReplicationWorkflowType_MoveTables))
	mockDB.AddInvariant("select @@session.sql_mode as sql_mode", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("sql_mode", "varchar"),
		"STRICT_TRANS_TABLES",
	))
	mockDB.AddInvariant("select count(distinct table_name) from _vt.copy_state where vrepl_id=1", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("count(distinct table_name)", "int64"),
		"0",
	))
	mockDB.AddInvariant("max_allowed_packet", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("max_allowed_packet", "int64"),
		"4194304",
	))
	mockDB.AddInvariant("rollback", &sqltypes.Result{})
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return vp.dbClient.Execute(sql)
	}
	vp.commit = vp.dbClient.Commit

	if vp.vr.vre == nil {
		vp.vr.vre = &Engine{}
	}
	if vp.vr.vre.throttlerClient == nil {
		vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope)
	}
	if vp.vr.vre.dbClientFactoryFiltered == nil {
		vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient { return mockDB }
	}
	vp.vr.vre.isOpen = true
	vp.vr.vre.journaler = make(map[string]*journalEvent)
	vp.vr.vre.controllers = map[int32]*controller{
		vp.vr.id: {
			workflow: "wf",
			source: &binlogdatapb.BinlogSource{
				Keyspace: "ks",
				Shard:    "0",
			},
		},
		2: {
			workflow: "wf",
			source: &binlogdatapb.BinlogSource{
				Keyspace: "ks",
				Shard:    "1",
			},
		},
	}

	relay := newRelayLog(ctx, 10, 100, nil)
	validGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}
	journalEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_JOURNAL, Timestamp: 100, Journal: &binlogdatapb.Journal{
		Id:            1,
		MigrationType: binlogdatapb.MigrationType_TABLES,
		Participants: []*binlogdatapb.KeyspaceShard{{
			Keyspace: "ks",
			Shard:    "0",
		}, {
			Keyspace: "ks",
			Shard:    "1",
		}},
		Tables: []string{"t1"},
	}}
	invalidGTID := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"}
	require.NoError(t, relay.Send([]*binlogdatapb.VEvent{validGTID, journalEvent, invalidGTID}))

	err := vp.applyEventsParallel(ctx, relay)
	require.NoError(t, err)
}

func TestApplyEventsParallelReturnsWorkerErrorEvenIfCancellationLooksLikeEOF(t *testing.T) {
	// Terminal errors: the controller reads a vterror's code and a MySQL
	// error's number, so both have to survive the parallel applier for it to
	// classify them as it would the serial applier's.
	tcases := []struct {
		name     string
		err      error
		conflict bool
	}{
		{name: "vterror", err: vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "worker apply failed")},
		{name: "mysql error", err: sqlerror.NewSQLError(sqlerror.ERDupEntry, sqlerror.SSConstraintViolation, "Duplicate entry '1' for key 't1.PRIMARY'"), conflict: true},
	}
	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			vp, mockDB := testVPlayer(t)
			ctx := testCtx(t)

			vp.vr.workflowConfig.ParallelReplicationWorkers = 2
			vp.vr.workflowConfig.ExperimentalFlags = 0
			vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
				"t1": {
					TargetName:       "t1",
					IdentityColumns:  []string{"id"},
					Insert:           sqlparser.BuildParsedQuery("insert into t1 values (:a_id)"),
					Fields:           []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
					PKIndices:        []bool{true},
					PKReferences:     []string{"id"},
					Stats:            vp.vr.stats,
					TablePlanBuilder: &tablePlanBuilder{},
					WorkflowConfig:   vp.vr.workflowConfig,
				},
			}}
			vp.tablePlans["t1"] = vp.replicatorPlan.TablePlans["t1"]
			vp.tablePlansVersion.Store(1)

			// The main connection can be idle while the workers are busy.
			mockDB.ExpectRequest("set @@session.wait_timeout = 31536000", &sqltypes.Result{}, nil)
			mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
			mockDB.AddInvariant("select count(distinct table_name) from _vt.copy_state where vrepl_id=1", sqltypes.MakeTestResult(
				sqltypes.MakeTestFields("count(distinct table_name)", "int64"),
				"0",
			))
			mockDB.AddInvariant("rollback", &sqltypes.Result{})

			if vp.vr.vre == nil {
				vp.vr.vre = &Engine{}
			}
			if vp.vr.vre.throttlerClient == nil {
				vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope)
			}
			vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient {
				return &failingDBClient{failOnQuery: map[string]error{
					"insert into t1": tcase.err,
				}}
			}

			relay := newRelayLog(ctx, 10, 100, nil)
			require.NoError(t, relay.Send([]*binlogdatapb.VEvent{
				{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
				{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
					TableName:  "t1",
					RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
				}, Timestamp: 100},
				{Type: binlogdatapb.VEventType_COMMIT},
			}))

			logs := logtest.Capture(t, slog.LevelInfo)
			// A worker error that is swallowed instead of returned leaves the
			// applier waiting for more events, so bound the wait to fail fast.
			errCh := make(chan error, 1)
			go func() { errCh <- vp.applyEventsParallel(ctx, relay) }()
			var err error
			select {
			case err = <-errCh:
			case <-time.After(30 * time.Second):
				require.FailNow(t, "applyEventsParallel did not return the worker error")
			}
			// Like the serial applier's, the error names the table and the
			// position, and is counted under Apply and logged.
			require.ErrorContains(t, err, "error applying event for table t1 while processing position 3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5: "+tcase.err.Error())
			assert.Equal(t, map[string]int64{"Apply": 1}, vp.vr.stats.ErrorCounts.Counts())
			record := logs.Record(t, "Error applying event")
			assert.Equal(t, "t1", record["table"])
			assert.Equal(t, "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5", record["processing_position"])
			assert.Contains(t, record["error"], tcase.err.Error())
			assert.Equal(t, vterrors.Code(tcase.err), vterrors.Code(err))
			assert.True(t, isUnrecoverableError(err))
			assert.Equal(t, tcase.conflict, isParallelApplyConflictError(err))

			// The e2e tests rely on this record to know the parallel path ran.
			started := logs.Record(t, "Parallel applier started")
			assert.EqualValues(t, 2, started["workers"])
			mockDB.Wait()
		})
	}
}

type blockingBatchDBClient struct {
	recordingDBClient
	blockMulti chan struct{}
	entered    chan struct{}
	closed     chan struct{}
}

func (b *blockingBatchDBClient) ExecuteFetchMulti(query string, maxrows int) ([]*sqltypes.Result, error) {
	b.queries = append(b.queries, query)
	select {
	case b.entered <- struct{}{}:
	default:
	}
	select {
	case <-b.blockMulti:
	case <-b.closed:
		return nil, context.Canceled
	}
	return []*sqltypes.Result{{}}, nil
}

func (b *blockingBatchDBClient) Close() {
	select {
	case <-b.closed:
	default:
		close(b.closed)
	}
}

func TestWorkerLoopCancelDoesNotUnblockBlockedBatchFlush(t *testing.T) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	vp, _ := testVPlayer(t)
	vp.vr.storeState(binlogdatapb.VReplicationWorkflowState_Running)
	vp.batchMode = true
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {
			TargetName:       "t1",
			IdentityColumns:  []string{"id"},
			Insert:           sqlparser.BuildParsedQuery("insert into t1 values (:a_id)"),
			Fields:           []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
			PKIndices:        []bool{true},
			PKReferences:     []string{"id"},
			Stats:            vp.vr.stats,
			TablePlanBuilder: &tablePlanBuilder{},
			WorkflowConfig:   vp.vr.workflowConfig,
		},
	}}
	vp.tablePlans["t1"] = vp.replicatorPlan.TablePlans["t1"]
	vp.tablePlansVersion.Store(1)

	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 1)
	blockingClient := &blockingBatchDBClient{
		blockMulti: make(chan struct{}),
		entered:    make(chan struct{}, 1),
		closed:     make(chan struct{}),
	}
	workerClient := newVDBClient(blockingClient, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	workerClient.maxBatchSize = 1024
	worker := &applyWorker{
		ctx:       ctx,
		conns:     [2]*vdbClient{workerClient, workerClient},
		client:    workerClient,
		batchMode: true,
	}
	worker.bindFunctions()

	txn := acquireApplyTxn()
	t.Cleanup(func() {
		close(blockingClient.blockMulti)
	})
	txn.order = 1
	txn.payload = &applyTxnPayload{events: []*binlogdatapb.VEvent{{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{{
				After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}},
			}},
		},
	}}}
	require.NoError(t, scheduler.enqueue(txn))

	errCh := make(chan error, 1)
	go func() {
		errCh <- vp.workerLoop(ctx, scheduler, commitCh, worker)
	}()

	select {
	case <-blockingClient.entered:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for blocking batch flush")
	}

	cancel()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("workerLoop remained stuck after cancellation while batch flush was blocked")
	}
}

// TestCommitLoopCancelUnblocksBlockedCommit tests cancellation while the
// commitLoop is blocked inside a commit's wire call (CommitTrxQueryBatch on
// a stalled MySQL connection). The worker's apply-phase cancellation hook
// does not cover this: the worker clears activeApplyClient before handing
// the connection to the commitLoop, and worker.close() only runs after the
// commitLoop returns. Without a commit-phase hook that closes the committing
// connection on ctx.Done(), applyEventsParallel's `<-commitDone` wait — and
// with it the controller's shutdown — hangs indefinitely. Nor may the wait
// for the interrupted commit to land (see
// TestCommitLoopCancelWaitsForInterruptedCommit) hang it when mysqld cannot
// be reached: the commitLoop returns at once.
func TestCommitLoopCancelUnblocksBlockedCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	// Longer than the wait for the commitLoop to return below.
	oldTimeout := interruptedCommitWaitTimeout
	interruptedCommitWaitTimeout = time.Minute
	t.Cleanup(func() { interruptedCommitWaitTimeout = oldTimeout })
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	blockingClient := &blockingBatchDBClient{
		blockMulti: make(chan struct{}),
		entered:    make(chan struct{}, 1),
		closed:     make(chan struct{}),
	}
	t.Cleanup(func() {
		select {
		case <-blockingClient.blockMulti:
		default:
			close(blockingClient.blockMulti)
		}
	})
	workerClient := newVDBClient(blockingClient, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	workerClient.maxBatchSize = 1024
	// Open the deferred-begin batch transaction, as a batch-mode worker
	// does before applying row events.
	require.NoError(t, workerClient.Begin())

	// A worker row transaction handed to the commitLoop in batch mode:
	// client set, query/commit nil, so the commitLoop takes the batch fast
	// path and blocks inside CommitTrxQueryBatch's ExecuteFetchMulti.
	txn := acquireApplyTxn()
	txn.order = 1
	txn.payload = &applyTxnPayload{client: workerClient}

	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn

	done := make(chan error, 1)
	go func() {
		done <- vp.commitLoop(ctx, scheduler, commitCh)
	}()

	select {
	case <-blockingClient.entered:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for the commitLoop to block in the commit")
	}

	cancel()

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "commitLoop remained stuck after cancellation while the commit's wire call was blocked")
	}
}

// TestCommitLoopCancelWaitsForInterruptedCommit pins what follows when the
// commitLoop closes a connection mid-commit on cancellation: mysqld finishes
// a COMMIT it has received after its client has gone away, so the commit can
// land after the commit call has returned, and a restart that read the
// stream's position before then would apply the transaction again. The
// commitLoop must not return until the transaction has landed or rolled
// back, and must not wait for it indefinitely either. FLUSH TABLES WITH READ
// LOCK holds the commit, as a slow commit (e.g. one waiting for a semi-sync
// ACK) would.
func TestCommitLoopCancelWaitsForInterruptedCommit(t *testing.T) {
	for _, lands := range []bool{true, false} {
		t.Run(fmt.Sprintf("lands=%v", lands), func(t *testing.T) {
			testCommitLoopCancelWaitsForInterruptedCommit(t, lands)
		})
	}
}

func testCommitLoopCancelWaitsForInterruptedCommit(t *testing.T, lands bool) {
	if !lands {
		oldTimeout := interruptedCommitWaitTimeout
		interruptedCommitWaitTimeout = 2 * time.Second
		t.Cleanup(func() { interruptedCommitWaitTimeout = oldTimeout })
	}
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	tableName := fmt.Sprintf("parallel_apply_interrupted_commit_%v", lands)
	vp, qualifiedTableName := newCommitOrderDeadlockVPlayer(t, ctx, tableName)

	// Closing this connection releases the lock.
	locker, err := env.Mysqld.GetDbaConnection(ctx)
	require.NoError(t, err)
	t.Cleanup(locker.Close)

	// A connection of its own, whose commit can wait on the lock for longer
	// than a worker connection's lock_wait_timeout.
	db := &realDBClient{nolog: true}
	require.NoError(t, db.Connect())
	t.Cleanup(db.Close)
	qr, err := db.ExecuteFetch("select connection_id()", 1)
	require.NoError(t, err)
	connID := qr.Rows[0][0].ToString()
	client := newVDBClient(db, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	require.NoError(t, client.Begin())
	_, err = client.ExecuteFetch("insert into "+qualifiedTableName+" values (4, 12)", 1)
	require.NoError(t, err)

	readPos := func() string {
		qr, err := env.Mysqld.FetchSuperQuery(t.Context(), fmt.Sprintf("select pos from _vt.vreplication where id = %d", vp.vr.id))
		require.NoError(t, err)
		return qr.Rows[0][0].ToString()
	}
	oldPos := readPos()
	pos, err := binlogplayer.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	locked := make(chan struct{})
	txn := &applyTxn{order: 1, done: make(chan struct{}, 1), payload: &applyTxnPayload{
		pos: pos, client: client,
		query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
			qr, err := client.Execute(sql)
			if err != nil {
				return nil, err
			}
			// The position update holds the stream's row: hold the commit.
			_, err = locker.ExecuteFetch("flush tables with read lock", 1, false)
			close(locked)
			return qr, err
		},
		commit: client.Commit,
	}}

	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	var loops sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		// Release the lock first, so that the commitLoop can return.
		locker.Close()
		loops.Wait()
	})
	done := make(chan error, 1)
	loops.Go(func() { done <- vp.commitLoop(ctx, scheduler, commitCh) })

	processState := func(where string) string {
		qr, err := env.Mysqld.FetchSuperQuery(t.Context(), "select ifnull(state, '') from information_schema.processlist where "+where)
		if err != nil {
			t.Logf("processlist query failed: %v", err)
			return ""
		}
		if len(qr.Rows) != 1 {
			return ""
		}
		return qr.Rows[0][0].ToString()
	}
	select {
	case <-locked:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for the commitLoop to update the position")
	}
	require.Eventually(t, func() bool {
		return processState("id = "+connID) == "Waiting for commit lock"
	}, 30*time.Second, 10*time.Millisecond, "the commit must wait on the lock")

	cancel()
	if !lands {
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			require.FailNow(t, "the commitLoop must stop waiting for the interrupted commit")
		}
		assert.Equal(t, "Waiting for commit lock", processState("id = "+connID), "the interrupted commit must still be waiting")
		assert.Equal(t, oldPos, readPos())
		return
	}
	require.Eventually(t, func() bool {
		return processState("info like 'select pos from %vreplication where id = "+strconv.Itoa(int(vp.vr.id))+" for update'") != ""
	}, 30*time.Second, 10*time.Millisecond, "the commitLoop must wait for the interrupted commit")
	require.Empty(t, done, "the commitLoop must not return while the interrupted commit waits")

	_, err = locker.ExecuteFetch("unlock tables", 1, false)
	require.NoError(t, err)
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the commitLoop must return once the interrupted commit lands")
	}
	// The commit landed before the commitLoop returned.
	require.Equal(t, replication.EncodePosition(pos), readPos())
}

// closeTrackingDBClient records whether its connection was closed.
type closeTrackingDBClient struct {
	recordingDBClient
	closed atomic.Bool
}

func (c *closeTrackingDBClient) Close() { c.closed.Store(true) }

// TestCommitLoopCancelLetsMainConnectionWorkFinish pins the opposite of
// TestCommitLoopCancelUnblocksBlockedCommit for the work the commitLoop does
// on the main connection. A DDL cannot commit atomically with its position,
// and mysqld finishes a statement whose client has gone away, so closing the
// main connection mid-DDL on cancellation would leave the DDL applied without
// its position; the restarted workflow would replay it and fail on it (e.g.
// with a duplicate column error, which ends the workflow). And the
// cancellation can come from a worker failure, whose error the stream then
// writes on the main connection, so closing it mid position save would lose
// that error. Like the serial vplayer, the commitLoop has to let the work
// finish.
func TestCommitLoopCancelLetsMainConnectionWorkFinish(t *testing.T) {
	pos, err := binlogplayer.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	t.Run("DDL", func(t *testing.T) {
		testCommitLoopCancelLetsMainConnectionWorkFinish(t, &applyTxnPayload{
			commitOnly: true,
			pos:        pos,
			events: []*binlogdatapb.VEvent{{
				Type:      binlogdatapb.VEventType_DDL,
				Statement: "alter table t1 add column c int",
				Timestamp: 100,
			}},
		}, "alter table", 2)
	})
	t.Run("position save", func(t *testing.T) {
		testCommitLoopCancelLetsMainConnectionWorkFinish(t, &applyTxnPayload{
			commitOnly:    true,
			updatePosOnly: true,
			pos:           pos,
			timestamp:     100,
		}, "update _vt.vreplication set pos=", 1)
	})
}

// testCommitLoopCancelLetsMainConnectionWorkFinish cancels the commitLoop
// while the main connection runs the payload's query starting with blockOn,
// and checks that the work finishes, with wantQueries queries, the last of
// them the position update.
func testCommitLoopCancelLetsMainConnectionWorkFinish(t *testing.T, payload *applyTxnPayload, blockOn string, wantQueries int) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	vp, _ := testVPlayer(t)
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	scheduler := newApplyScheduler(ctx)

	mainClient := &closeTrackingDBClient{}
	vp.dbClient = newVDBClient(mainClient, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	// The FK metadata refresh after an executed DDL reads on the main
	// connection too.
	vp.vr.dbClient = vp.dbClient

	entered := make(chan struct{})
	release := make(chan struct{})
	var queriesMu sync.Mutex
	var queries []string
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		queriesMu.Lock()
		queries = append(queries, sql)
		queriesMu.Unlock()
		if strings.HasPrefix(sql, blockOn) {
			close(entered)
			<-release
		}
		return &sqltypes.Result{}, nil
	}

	txn := acquireApplyTxn()
	txn.order = 1
	txn.forceGlobal = true
	txn.payload = payload
	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	close(commitCh)

	done := make(chan error, 1)
	go func() {
		done <- vp.commitLoop(ctx, scheduler, commitCh)
	}()

	select {
	case <-entered:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for the commitLoop to run the query")
	}

	cancel()
	assert.Never(t, mainClient.closed.Load, time.Second, 10*time.Millisecond,
		"the main connection must not be closed while the commitLoop runs a query on it")
	close(release)

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "commitLoop did not return after the query finished")
	}
	queriesMu.Lock()
	defer queriesMu.Unlock()
	require.Len(t, queries, wantQueries)
	assert.Contains(t, queries[wantQueries-1], "update _vt.vreplication set pos=", "the position must be saved")
}

// TestCommitLoopSpentCancellationNeverTouchesConnection pins the terminal
// state a missed-cancellation race would leave behind: the commitLoop's
// one-shot cancellation callback already spent (fired with no published
// connection). From that state, a queued commit must never enter a blocking
// wire call — nothing could unblock it — so the loop must return without
// touching the connection. Together with the recheck-after-publish in
// commitWorkerTxn (which closes the window between the ctx check and the
// connection's publication), this keeps every blocking call reachable only
// while a closer is armed.
func TestCommitLoopSpentCancellationNeverTouchesConnection(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx, cancel := context.WithCancel(testCtx(t))
	scheduler := newApplyScheduler(ctx)

	blockingClient := &blockingBatchDBClient{
		blockMulti: make(chan struct{}),
		entered:    make(chan struct{}, 1),
		closed:     make(chan struct{}),
	}
	t.Cleanup(func() {
		select {
		case <-blockingClient.blockMulti:
		default:
			close(blockingClient.blockMulti)
		}
	})
	workerClient := newVDBClient(blockingClient, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	workerClient.maxBatchSize = 1024
	require.NoError(t, workerClient.Begin())

	txn := acquireApplyTxn()
	txn.order = 1
	txn.payload = &applyTxnPayload{client: workerClient}
	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn

	// Cancel before the loop runs: its cancellation callback is spent
	// immediately, with no connection published.
	cancel()

	done := make(chan error, 1)
	go func() {
		done <- vp.commitLoop(ctx, scheduler, commitCh)
	}()

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "commitLoop did not return with cancellation already spent")
	}
	assert.Empty(t, blockingClient.queries, "a commit entered a wire call with the cancellation callback already spent")
}

func TestApplyEventsParallelCancelledContext(t *testing.T) {
	vp, _ := testVPlayer(t)

	ctx, cancel := context.WithCancel(testCtx(t))
	cancel()

	vp.vr.workflowConfig.ParallelReplicationWorkers = 1

	relay := newRelayLog(ctx, 10, 100, nil)

	err := vp.applyEventsParallel(ctx, relay)
	require.ErrorIs(t, err, context.Canceled)
}

func TestApplyEventsParallelParallelWorkersFailFastOnCanceledContext(t *testing.T) {
	vp, _ := testVPlayer(t)

	ctx, cancel := context.WithCancel(testCtx(t))
	cancel()

	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient {
		panic("worker factory should not be called for canceled context")
	}

	relay := newRelayLog(ctx, 10, 100, nil)

	var err error
	require.NotPanics(t, func() {
		err = vp.applyEventsParallel(ctx, relay)
	})
	require.ErrorIs(t, err, context.Canceled)
}

// TestApplyEventsParallelCanceledWhileReadingTriggers checks that a stream that
// stops while the applier reads the target's triggers does not report the
// canceled query as an error.
func TestApplyEventsParallelCanceledWhileReadingTriggers(t *testing.T) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	vp, mockDB := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	vp.vr.workflowConfig.ExperimentalFlags = 0
	mockDB.AddInvariant("set @@session.wait_timeout", &sqltypes.Result{})
	mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
	mockDB.AddInvariant("from _vt.copy_state", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("count(distinct table_name)", "int64"), "0"))
	vp.vr.vre = &Engine{
		dbClientFactoryFiltered: func() binlogplayer.DBClient { return &failingDBClient{} },
	}
	vp.vr.mysqld = &stubMysqld{
		triggersErr: vterrors.Wrapf(context.Canceled, "query failed"),
		onTriggers:  cancel,
	}

	require.NoError(t, vp.applyEventsParallel(ctx, newRelayLog(ctx, 10, 100, nil)))
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}

func TestScheduleItems_GTIDAndROWAndCOMMIT(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	// Set up a table plan so writeset can be built
	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{
				{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}},
			},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	// Should have enqueued exactly one transaction
	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(1), got.order)
	assert.NotNil(t, got.payload)
	assert.Len(t, got.payload.events, 1) // ROW event only
	assert.Equal(t, binlogdatapb.VEventType_ROW, got.payload.events[0].Type)
	assert.True(t, got.payload.rowOnly)
}

// endingVStreamer ends its stream at once or, when it stalls, once the relay log
// has been full for too long. It closes canceled when the stream's context ends.
type endingVStreamer struct {
	VStreamerClient
	stalls   bool
	canceled chan struct{}
}

func (v *endingVStreamer) VStream(
	ctx context.Context, startPos string, tablePKs []*binlogdatapb.TableLastPK,
	filter *binlogdatapb.Filter, send func([]*binlogdatapb.VEvent) error,
	options *binlogdatapb.VStreamOptions,
) error {
	context.AfterFunc(ctx, func() { close(v.canceled) })
	for v.stalls {
		if err := send([]*binlogdatapb.VEvent{deleteRow(1)}); err != nil {
			return err
		}
	}
	return nil
}

// blockedDBClient fails to connect, but only once canceled is closed.
type blockedDBClient struct {
	binlogplayer.DBClient
	canceled chan struct{}
}

func (dbc *blockedDBClient) Connect() error {
	<-dbc.canceled
	return errors.New("canceled")
}

// TestFetchAndApplyParallelApplyStuck tests when a stream that ends without
// having saved a position tells the controller to fall back to the serial
// applier: only when it stalled, and doesn't use that applier already. Neither
// applier gets anywhere here: the parallel one waits for its first worker's
// connection, and the serial one for its first statement.
func TestFetchAndApplyParallelApplyStuck(t *testing.T) {
	savedDeadline := vplayerProgressDeadline
	t.Cleanup(func() { vplayerProgressDeadline = savedDeadline })
	vplayerProgressDeadline = 100 * time.Millisecond

	tests := []struct {
		name    string
		workers int
		stalls  bool
		wantErr string
		want    bool
	}{
		{name: "parallel, stalled", workers: 2, stalls: true, wantErr: relayLogIOStalledMsg, want: true},
		{name: "parallel, stream ended", workers: 2, wantErr: "vstream ended"},
		{name: "serial, stalled", workers: 1, stalls: true, wantErr: relayLogIOStalledMsg},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vp, _ := testVPlayer(t)
			useRecordingMainConn(vp)
			setIDValPlan(t, vp)
			vp.vr.workflowConfig.ParallelReplicationWorkers = tt.workers
			vp.vr.workflowConfig.RelayLogMaxItems = 1
			vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(
				nil, throttlerapp.VReplicationName, base.UndefinedScope)
			canceled := make(chan struct{})
			vp.vr.sourceVStreamer = &endingVStreamer{stalls: tt.stalls, canceled: canceled}
			vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient {
				return &blockedDBClient{canceled: canceled}
			}
			vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				<-canceled
				return nil, errors.New("canceled")
			}

			err := vp.fetchAndApply(testCtx(t))
			require.ErrorContains(t, err, tt.wantErr)
			assert.Equal(t, tt.want, vp.vr.parallelApplyStuck)
		})
	}
}

func TestScheduleItemsBackpressuresOutstandingOrderedTransactions(t *testing.T) {
	// Each of the four transactions carries one row whose value is one byte
	// long, so either cap holds the fourth back while three are outstanding.
	testCases := []struct {
		name                 string
		maxOutstandingOrders int64
		maxOutstandingBytes  int64
	}{
		{name: "order cap", maxOutstandingOrders: 3},
		{name: "byte budget", maxOutstandingBytes: 3},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(testCtx(t))
			defer cancel()

			vp, _ := testVPlayer(t)
			scheduler := newApplyScheduler(ctx)
			scheduler.maxOutstandingOrders = tc.maxOutstandingOrders
			scheduler.maxOutstandingBytes = tc.maxOutstandingBytes
			state := &parallelScheduleState{
				lastFlushTime:        time.Now(),
				lastHeartbeatRefresh: time.Now(),
				maxBatchedCommits:    1,
			}

			vp.tablePlans["t1"] = &TablePlan{
				TargetName: "t1",
				Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
				PKIndices:  []bool{true},
			}
			vp.tablePlansVersion.Store(1)

			batch := make([]*binlogdatapb.VEvent, 0, 12)
			for i := 1; i <= 4; i++ {
				gtid := fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", i)
				value := strconv.Itoa(i)
				batch = append(batch,
					&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: gtid},
					&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
						TableName: "t1",
						RowChanges: []*binlogdatapb.RowChange{{
							After: &querypb.Row{Values: []byte(value), Lengths: []int64{int64(len(value))}},
						}},
					}, Timestamp: int64(100 + i)},
					&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT},
				)
			}

			errCh := make(chan error, 1)
			go func() {
				errCh <- vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{batch})
			}()

			assert.Eventually(t, func() bool {
				scheduler.mu.Lock()
				defer scheduler.mu.Unlock()
				return scheduler.pendingCount >= 3
			}, 30*time.Second, 5*time.Millisecond)

			assert.Never(t, func() bool {
				scheduler.mu.Lock()
				defer scheduler.mu.Unlock()
				return scheduler.pendingCount > 3
			}, 100*time.Millisecond, 5*time.Millisecond)

			assert.Never(t, func() bool {
				return len(errCh) > 0
			}, 100*time.Millisecond, 5*time.Millisecond)

			// The outstanding transactions' bytes are their row data.
			scheduler.mu.Lock()
			assert.Equal(t, int64(3), scheduler.outstandingBytes)
			scheduler.mu.Unlock()

			cancel()
			require.ErrorIs(t, <-errCh, context.Canceled)
		})
	}
}

// TestMaxOpenTxnBytes tests that the limit on a transaction that is still
// arriving follows the relay log's size, up to the scheduler's byte budget, and
// that a relay log of size 0 doesn't turn it off.
func TestMaxOpenTxnBytes(t *testing.T) {
	assert.Equal(t, int64(500_000), maxOpenTxnBytes(250_000))
	assert.Equal(t, int64(maxOutstandingTxnBytes), maxOpenTxnBytes(maxOutstandingTxnBytes))
	assert.Equal(t, int64(1), maxOpenTxnBytes(0))
}

// TestScheduleItemsAppliesLargeOpenTransactionAsItArrives tests that a
// transaction that passes the stream's limit while it is still arriving is not
// held whole until its COMMIT and then given to one worker: once the
// earlier transactions have committed, it is applied as it arrives, on the
// main connection, and committed there with its position. This is a scaled
// down version of one DELETE of 65,536 rows of 8KB, which the parallel
// applier used to buffer whole (about 830MB of heap with four workers, against
// 25MB for the serial applier). The transaction arrives over several fetches,
// as a large one does, with a heartbeat-only fetch in the middle, and the
// stream either goes on or reaches its stop position at the COMMIT. A
// transaction of statements, which have no row data, counts their text.
func TestScheduleItemsAppliesLargeOpenTransactionAsItArrives(t *testing.T) {
	const gtidPrefix = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:"
	testCases := []struct {
		name         string
		stopAtCommit bool
		statements   bool
	}{
		{name: "stream goes on"},
		{name: "stop position reached at the commit", stopAtCommit: true},
		{name: "statements", statements: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testCtx(t)
			vp, _ := testVPlayer(t)
			recording := &recordingDBClient{}
			vp.vr.dbClient = newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
			vp.dbClient = vp.vr.dbClient
			vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				return vp.vr.dbClient.ExecuteFetch(sql, 1)
			}
			commits := 0
			vp.commit = func() error {
				commits++
				return vp.vr.dbClient.Commit()
			}
			if tc.stopAtCommit {
				stopPos, err := binlogplayer.DecodePosition(gtidPrefix + "1-5")
				require.NoError(t, err)
				vp.stopPos = stopPos
				vp.saveStop = true
			}
			// Let the heartbeat in the middle of the transaction write if it
			// wrongly takes the stream for caught up.
			vp.numAccumulatedHeartbeats = 1000

			setIDValPlan(t, vp)

			// Each deleted row has 9 bytes of row data, or a statement of 25,
			// so the transaction passes the limit in the first fetch.
			const limit = 16
			deleteEvent := deleteRow
			if tc.statements {
				vp.canAcceptStmtEvents = true
				deleteEvent = func(id int) *binlogdatapb.VEvent {
					return &binlogdatapb.VEvent{
						Type:      binlogdatapb.VEventType_DELETE,
						Dml:       fmt.Sprintf("delete from t1 where id=%d", id),
						Timestamp: 100,
					}
				}
			}
			scheduler := newApplyScheduler(ctx)
			state := &parallelScheduleState{
				lastFlushTime:        time.Now(),
				lastHeartbeatRefresh: time.Now(),
				maxBatchedCommits:    8,
				maxOpenTxnBytes:      limit,
			}
			deletes := func() []string {
				var got []string
				for _, query := range recording.queries {
					if strings.HasPrefix(query, "delete from t1") {
						got = append(got, query)
					}
				}
				return got
			}
			heartbeat := &binlogdatapb.VEvent{
				Type:        binlogdatapb.VEventType_HEARTBEAT,
				Timestamp:   time.Now().Unix(),
				CurrentTime: time.Now().UnixNano(),
			}
			fetches := [][]*binlogdatapb.VEvent{
				{{Type: binlogdatapb.VEventType_GTID, Gtid: gtidPrefix + "1-5"}, deleteEvent(1), deleteEvent(2)},
				{deleteEvent(3)},
				{heartbeat},
				{deleteEvent(4), deleteEvent(5)},
				{deleteEvent(6), {Type: binlogdatapb.VEventType_COMMIT, Timestamp: 101}},
			}

			// The transaction passes the limit while an earlier transaction
			// is uncommitted: it waits for that one to commit before applying
			// anything.
			inflight := dispatchUncommittedRowTxn(t, ctx, scheduler)
			errCh := make(chan error, 1)
			go func() {
				errCh <- vp.scheduleItems(ctx, scheduler, state, fetches[:1])
			}()
			assert.Never(t, func() bool {
				return len(errCh) > 0
			}, 100*time.Millisecond, 5*time.Millisecond)
			require.NoError(t, scheduler.markCommitted(inflight))
			require.NoError(t, <-errCh)
			assert.Len(t, deletes(), 2, "the rows received so far are applied")

			for i, fetch := range fetches[1:] {
				err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{fetch})
				if tc.stopAtCommit && i == len(fetches)-2 {
					require.ErrorIs(t, err, io.EOF)
				} else {
					require.NoError(t, err)
				}
				assert.LessOrEqual(t, state.curBytes, int64(limit), "fetch %d", i+1)
				assert.LessOrEqual(t, eventsSize(state.curEvents), limit, "fetch %d", i+1)
				if fetch[0] == heartbeat {
					// The rows applied so far are uncommitted, so the
					// heartbeat must not report the stream caught up.
					assert.Greater(t, vp.vr.stats.ReplicationLagSeconds.Load(), int64(3600),
						"a heartbeat must not report the lag while the transaction is uncommitted")
				}
			}

			assert.Len(t, deletes(), 6, "every row is applied")
			assert.Equal(t, 1, commits, "the transaction commits once, at its COMMIT")
			var positionSaves []string
			for _, query := range recording.queries {
				if strings.HasPrefix(query, "update _vt.vreplication set pos=") {
					positionSaves = append(positionSaves, query)
				}
			}
			require.Len(t, positionSaves, 1, "the position is saved with the transaction")
			assert.Contains(t, positionSaves[0], "1-5")
			stoppedStateWrites := 0
			for _, query := range recording.queries {
				if strings.Contains(query, "set state='Stopped'") {
					stoppedStateWrites++
				}
			}
			if tc.stopAtCommit {
				assert.Equal(t, 1, stoppedStateWrites, "the stream is stopped with the transaction")
			} else {
				assert.Zero(t, stoppedStateWrites)
			}
			assert.Zero(t, countHeartbeatWrites(recording),
				"a heartbeat must not report caught-up while the transaction is uncommitted")
			assert.False(t, state.streaming)
			assert.False(t, state.streamedRows)
			assert.Equal(t, !tc.statements, vp.committed)
			assert.Zero(t, vp.parallelOrder.Load(), "nothing is scheduled for the transaction")
			assert.True(t, scheduler.idle())
			if tc.stopAtCommit {
				return
			}

			// The next transaction passes the limit too, but it arrives whole,
			// so it is scheduled as usual.
			require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
				{Type: binlogdatapb.VEventType_GTID, Gtid: gtidPrefix + "1-6"},
				deleteEvent(7), deleteEvent(8),
				{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 102},
			}}))
			assert.Len(t, deletes(), 6)
			require.Equal(t, int64(1), vp.parallelOrder.Load(), "the transaction is scheduled")
			got, err := scheduler.nextReady(ctx)
			require.NoError(t, err)
			assert.Len(t, got.payload.events, 2)
			assert.Greater(t, got.bytes, int64(limit))
			require.NoError(t, scheduler.markCommitted(got))
		})
	}
}

// setIDValPlan gives vp the replicator plan and the table plan of a table t1
// with the columns id, its primary key, and val.
func setIDValPlan(t *testing.T, vp *vplayer) {
	t.Helper()
	testEnv := vtenv.NewTestEnv()
	plan, err := (&vreplicator{workflowConfig: vp.vr.workflowConfig}).buildReplicatorPlan(
		getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "t1"}}}),
		map[string][]*ColumnInfo{"t1": {{Name: "id", IsPK: true}, {Name: "val"}}},
		nil,
		vp.vr.stats,
		testEnv.CollationEnv(),
		testEnv.Parser(),
	)
	require.NoError(t, err)
	vp.replicatorPlan = plan
	tablePlan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{
		TableName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "val", Type: querypb.Type_VARBINARY},
		},
	})
	require.NoError(t, err)
	vp.tablePlans["t1"] = tablePlan
	vp.tablePlansVersion.Store(1)
}

// deleteRow is the ROW event of the delete of a row of setIDValPlan's table,
// with 9 bytes of row data. It is decades old, so the lag it reports is large.
func deleteRow(id int) *binlogdatapb.VEvent {
	value := strconv.Itoa(id) + "abcdefgh"
	return &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{{
				Before: &querypb.Row{Values: []byte(value), Lengths: []int64{1, 8}},
			}},
		},
		Timestamp: 100,
	}
}

// dispatchUncommittedRowTxn puts the scheduler into a busy state: one ordered
// row transaction dispatched to a worker but not yet committed. The caller
// gets it back so it can markCommitted it to return the scheduler to idle.
func dispatchUncommittedRowTxn(t *testing.T, ctx context.Context, scheduler *applyScheduler) *applyTxn {
	t.Helper()
	txn := acquireApplyTxn()
	txn.order = 1
	txn.writeset = []uint64{42}
	txn.payload = acquireApplyTxnPayload()
	require.NoError(t, scheduler.enqueue(txn))
	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.Same(t, txn, got)
	return txn
}

// countHeartbeatWrites counts _vt.vreplication heartbeat updates
// (time_updated=time_heartbeat=now) recorded by the fake DB client. Such a
// write tells getVReplicationTrxLag that the stream is fully caught up, so it
// must only ever happen when no scheduled work remains uncommitted.
func countHeartbeatWrites(recording *recordingDBClient) int {
	count := 0
	for _, q := range recording.queries {
		if strings.Contains(q, "time_heartbeat") {
			count++
		}
	}
	return count
}

// TestScheduleItemsHeartbeatRefreshWaitsForPendingWork tests the empty
// transaction path's periodic time_updated refresh: while an ordered data
// transaction is dispatched but not yet committed, the refresh must not run —
// it would set time_updated==time_heartbeat, which the workflow lag metric
// (getVReplicationTrxLag) reads as "fully caught up", hiding the pending
// work from max_v_replication_lag. Once the pipeline is idle again the
// refresh must resume.
func TestScheduleItemsHeartbeatRefreshWaitsForPendingWork(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	recording := &recordingDBClient{}
	vp.vr.dbClient = newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)

	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{
		lastFlushTime:        time.Now(),
		lastHeartbeatRefresh: time.Now().Add(-2 * idleTimeout),
	}
	emptyTxn := func(gtid string) []*binlogdatapb.VEvent {
		return []*binlogdatapb.VEvent{
			{Type: binlogdatapb.VEventType_GTID, Gtid: gtid},
			{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 100},
		}
	}

	// While an ordered row transaction is dispatched but uncommitted, an
	// empty (filtered) transaction's heartbeat refresh must not fire.
	inflight := dispatchUncommittedRowTxn(t, ctx, scheduler)
	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{emptyTxn("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")})
	require.NoError(t, err)
	assert.Zero(t, countHeartbeatWrites(recording),
		"heartbeat refresh must not report caught-up while an ordered transaction is uncommitted")

	// Once the pipeline is idle, the refresh must resume.
	require.NoError(t, scheduler.markCommitted(inflight))
	state.lastHeartbeatRefresh = time.Now().Add(-2 * idleTimeout)
	err = vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{emptyTxn("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6")})
	require.NoError(t, err)
	assert.Equal(t, 1, countHeartbeatWrites(recording),
		"heartbeat refresh must resume once all scheduled work has committed")
}

// TestScheduleItemsHeartbeatEventWaitsForPendingWork tests HEARTBEAT event
// handling: the time_updated=time_heartbeat write must not happen while an
// ordered transaction is uncommitted, nor while row events are accumulated
// locally awaiting their COMMIT — in both cases the stream is not caught up,
// and the write would hide that from max_v_replication_lag. The serial
// applier gets this for free (it only sees heartbeats between fully
// committed transactions); the parallel scheduler must check explicitly.
// The same goes for clearing the error that a retry keeps from the failed
// run: like the serial applier, an idle heartbeat of the replicate phase
// clears it, and no other heartbeat does.
func TestScheduleItemsHeartbeatEventWaitsForPendingWork(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	recording := &recordingDBClient{}
	vp.vr.dbClient = newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)

	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{
		lastFlushTime:        time.Now(),
		lastHeartbeatRefresh: time.Now(),
	}
	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)
	// Ensure the accumulated-heartbeats threshold never gates the write in
	// this test; only the pending-work checks should.
	vp.numAccumulatedHeartbeats = 1000
	// The stream is a retry that keeps the previous run's error, which an
	// idle heartbeat clears, as in the serial applier, and only then.
	vp.vr.preserveMessage.Store(true)
	clearKeptError := fmt.Sprintf("update _vt.vreplication set message='' where id=%d", vp.vr.id)

	heartbeat := func() []*binlogdatapb.VEvent {
		now := time.Now()
		return []*binlogdatapb.VEvent{{
			Type:        binlogdatapb.VEventType_HEARTBEAT,
			Timestamp:   now.Unix(),
			CurrentTime: now.UnixNano(),
		}}
	}

	// In the copy phase, only the copy itself shows that a retry recovered.
	vp.phase = "catchup"
	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{heartbeat()})
	require.NoError(t, err)
	assert.NotContains(t, recording.queries, clearKeptError)
	recording.queries = nil
	vp.numAccumulatedHeartbeats = 1000
	vp.phase = replicatePhase

	// While an ordered row transaction is dispatched but uncommitted, a
	// heartbeat must not write time_updated/time_heartbeat. It is still
	// recorded in the stats, as the serial applier records every heartbeat
	// between transactions.
	inflight := dispatchUncommittedRowTxn(t, ctx, scheduler)
	start := time.Now()
	err = vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{heartbeat()})
	require.NoError(t, err)
	assert.Zero(t, countHeartbeatWrites(recording),
		"heartbeat must not report caught-up while an ordered transaction is uncommitted")
	assert.GreaterOrEqual(t, vp.vr.stats.Heartbeat(), start.Unix(),
		"a received heartbeat must be recorded in the stats while work is in flight")
	require.NoError(t, scheduler.markCommitted(inflight))

	// A heartbeat arriving mid-transaction (row events accumulated, COMMIT
	// not yet seen) must not write either, even with an idle scheduler.
	midTxn := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{{
				After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}},
			}},
		}, Timestamp: 100},
	}
	midTxn = append(midTxn, heartbeat()...)
	err = vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{midTxn})
	require.NoError(t, err)
	assert.Zero(t, countHeartbeatWrites(recording),
		"heartbeat must not report caught-up while row events are accumulated awaiting COMMIT")
	assert.NotContains(t, recording.queries, clearKeptError,
		"the kept error must stay while work is uncommitted")
	assert.True(t, vp.vr.preserveMessage.Load())

	// Complete the accumulated transaction and drain it so the pipeline is
	// fully idle again.
	err = vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 100},
	}})
	require.NoError(t, err)
	rowTxn, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.NoError(t, scheduler.markCommitted(rowTxn))

	// Idle pipeline, no accumulated events: the heartbeat write must happen.
	err = vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{heartbeat()})
	require.NoError(t, err)
	assert.Equal(t, 1, countHeartbeatWrites(recording),
		"heartbeat write must resume once the pipeline is idle")
	assert.Contains(t, recording.queries, clearKeptError,
		"an idle heartbeat must clear the kept error")
	assert.False(t, vp.vr.preserveMessage.Load())
}

func TestScheduleLoopCanceledContext(t *testing.T) {
	vp, _ := testVPlayer(t)

	ctx, cancel := context.WithCancel(testCtx(t))
	cancel()

	scheduler := newApplyScheduler(ctx)
	relay := newRelayLog(ctx, 10, 100, nil)

	err := vp.scheduleLoop(ctx, relay, scheduler)
	require.ErrorIs(t, err, context.Canceled)
}

// TestScheduleLoopProcessesItems tests that the scheduleLoop schedules the
// transactions of a fetch merged up to its limit, 64 for each worker. With
// fewer, a stream whose commits take time is much slower than with the serial
// applier; with no limit, one worker gets all of a large fetch.
func TestScheduleLoopProcessesItems(t *testing.T) {
	for _, tc := range []struct{ workers, wantBatch int }{{2, 128}, {4, 256}} {
		t.Run(fmt.Sprintf("%d workers", tc.workers), func(t *testing.T) {
			vp, _ := testVPlayer(t)
			vp.vr.workflowConfig.ParallelReplicationWorkers = tc.workers
			vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(
				nil, throttlerapp.VReplicationName, base.UndefinedScope)
			setIDValPlan(t, vp)

			ctx, cancel := context.WithTimeout(testCtx(t), 30*time.Second)
			defer cancel()
			scheduler := newApplyScheduler(ctx)
			relay := newRelayLog(ctx, 10, 100, nil)

			// One transaction more than the limit.
			var fetch []*binlogdatapb.VEvent
			for i := 1; i <= tc.wantBatch+1; i++ {
				fetch = append(fetch,
					&binlogdatapb.VEvent{
						Type: binlogdatapb.VEventType_GTID,
						Gtid: fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", i),
					},
					deleteRow(i%10),
					&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT},
				)
			}
			require.NoError(t, relay.Send(fetch))
			errCh := make(chan error, 1)
			go func() {
				errCh <- vp.scheduleLoop(ctx, relay, scheduler)
			}()

			for _, want := range []int{tc.wantBatch, 1} {
				ready, err := scheduler.nextReady(ctx)
				require.NoError(t, err)
				require.Len(t, ready.payload.events, want)
				require.NoError(t, scheduler.markCommitted(ready))
			}

			cancel()
			err := <-errCh
			require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, io.EOF), "got %v", err)
		})
	}
}

// TestScheduleLoopStartsFromStreamPosition tests that a transaction that
// commits before the stream has received any GTID saves the position that the
// stream started from. The vstreamer sends no GTID for a transaction that ends
// in a Query COMMIT, such as one on a MyISAM table. An empty position would
// make the stream copy its tables again when it restarts.
func TestScheduleLoopStartsFromStreamPosition(t *testing.T) {
	startPos, err := binlogplayer.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp, _ := testVPlayer(t)
	vp.startPos = startPos
	vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(
		nil, throttlerapp.VReplicationName, base.UndefinedScope)
	setIDValPlan(t, vp)

	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	scheduler := newApplyScheduler(ctx)
	relay := newRelayLog(ctx, 10, 100, nil)
	require.NoError(t, relay.Send([]*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_BEGIN},
		deleteRow(1),
		{Type: binlogdatapb.VEventType_COMMIT},
	}))
	errCh := make(chan error, 1)
	go func() {
		errCh <- vp.scheduleLoop(ctx, relay, scheduler)
	}()

	ready, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.Equal(t, startPos, ready.payload.pos)

	cancel()
	err = <-errCh
	require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, io.EOF), "got %v", err)
}

// TestScheduleLoopHoldsIdleSaveWhileStreaming tests that the scheduleLoop does
// not schedule the idle save of an earlier empty transaction's position while
// it applies a transaction as it arrives. The commitLoop would write that
// position on the main connection, which the scheduleLoop is using for the
// transaction's rows. The empty transaction stays unsaved that long because
// the GTID that supersedes it only arrives at the end of the large one. Once
// that one has committed, the loop saves an idle stream's position again.
func TestScheduleLoopHoldsIdleSaveWhileStreaming(t *testing.T) {
	const gtidPrefix = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:"
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	vp, _ := testVPlayer(t)
	vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(
		nil, throttlerapp.VReplicationName, base.UndefinedScope)
	recording := &recordingDBClient{}
	vp.vr.dbClient = newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	applied := make(chan string, 10)
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		applied <- sql
		return &sqltypes.Result{}, nil
	}
	vp.commit = func() error {
		applied <- "commit"
		return vp.vr.dbClient.Commit()
	}
	setIDValPlan(t, vp)
	// setIdleSaveDue makes the save of an empty transaction's position due, or
	// keeps it from becoming due however slowly the test runs. It returns the
	// unsaved empty transaction, if any.
	setIdleSaveDue := func(due bool) *binlogdatapb.VEvent {
		vp.serialMu.Lock()
		defer vp.serialMu.Unlock()
		vp.timeLastSaved = time.Now().Add(time.Hour)
		if due {
			vp.timeLastSaved = time.Time{}
		}
		return vp.unsavedEvent
	}
	setIdleSaveDue(false)
	scheduler := newApplyScheduler(ctx)
	// Any row passes the limit of a transaction that is still arriving.
	vp.vr.workflowConfig.RelayLogMaxSize = 1
	relay := newRelayLog(ctx, 10, 1000, nil)
	send := func(events ...*binlogdatapb.VEvent) {
		t.Helper()
		require.NoError(t, relay.Send(events))
	}
	sendGTID := func(gtidSet string) {
		t.Helper()
		send(
			&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: gtidPrefix + gtidSet},
			&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 100},
		)
	}
	waitApplied := func(prefix string) {
		t.Helper()
		select {
		case sql := <-applied:
			require.True(t, strings.HasPrefix(sql, prefix), "got %s", sql)
		case <-time.After(30 * time.Second):
			require.FailNow(t, "timed out waiting for a statement", prefix)
		}
	}

	sendGTID("1-5")
	send(deleteRow(1))
	errCh := make(chan error, 1)
	go func() {
		errCh <- vp.scheduleLoop(ctx, relay, scheduler)
	}()
	waitApplied("delete from t1")

	// The empty transaction's position is now due to be saved. Applying the
	// second of two more fetches shows that the loop has been through its idle
	// check since.
	require.NotNil(t, setIdleSaveDue(true))
	send(deleteRow(2))
	waitApplied("delete from t1")
	send(deleteRow(3))
	waitApplied("delete from t1")
	assert.Zero(t, vp.parallelOrder.Load(), "no save is scheduled while the transaction is open")

	sendGTID("1-6")
	waitApplied("update _vt.vreplication set pos='" + gtidPrefix + "1-6'")
	waitApplied("commit")
	assert.Zero(t, vp.parallelOrder.Load(), "the transaction's own commit saves the position")

	// The next empty transaction's position is saved as usual when it is due.
	setIdleSaveDue(false)
	sendGTID("1-7")
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NotNil(c, setIdleSaveDue(false))
	}, 30*time.Second, 5*time.Millisecond)
	setIdleSaveDue(true)
	saveCtx, cancelSave := context.WithTimeout(ctx, 30*time.Second)
	defer cancelSave()
	defer context.AfterFunc(saveCtx, func() { _ = scheduler.close() })()
	save, err := scheduler.nextReady(saveCtx)
	require.NoError(t, err)
	assert.True(t, save.payload.updatePosOnly)
	assert.Contains(t, save.payload.pos.String(), "1-7")

	cancel()
	err = <-errCh
	require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, io.EOF), "got %v", err)
}

func TestScheduleLoopThrottledUpdates(t *testing.T) {
	vp, mockDB := testVPlayer(t)

	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	if globalStats.ThrottledCount == nil {
		globalStats.ThrottledCount = stats.NewCounter("", "")
	}

	mockDB.AddInvariant("rollback", &sqltypes.Result{})
	mockDB.AddInvariant("time_throttled", &sqltypes.Result{})

	if vp.vr.vre == nil {
		vp.vr.vre = &Engine{}
	}
	if vp.vr.vre.throttlerClient == nil {
		vp.vr.vre.throttlerClient = throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope)
	}
	vp.throttlerAppName = throttlerapp.TestingAlwaysThrottledName.String()
	if vp.vr.throttleUpdatesRateLimiter == nil {
		vp.vr.throttleUpdatesRateLimiter = timer.NewRateLimiter(time.Millisecond)
		defer vp.vr.throttleUpdatesRateLimiter.Stop()
	}

	scheduler := newApplyScheduler(ctx)
	relay := newRelayLog(ctx, 10, 100, nil)

	errCh := make(chan error, 1)
	go func() {
		errCh <- vp.scheduleLoop(ctx, relay, scheduler)
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, io.EOF))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for scheduleLoop")
	}
}

func TestScheduleLoopCancelledContext(t *testing.T) {
	vp, _ := testVPlayer(t)

	ctx, cancel := context.WithCancel(testCtx(t))
	cancel()

	scheduler := newApplyScheduler(ctx)
	relay := newRelayLog(ctx, 10, 100, nil)

	err := vp.scheduleLoop(ctx, relay, scheduler)
	require.ErrorIs(t, err, context.Canceled)
}

func TestScheduleItems_EmptyTransaction(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	commitEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_COMMIT,
		Timestamp: 100,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	// Empty transaction should NOT be enqueued — it just sets unsavedEvent
	vp.serialMu.Lock()
	assert.Equal(t, commitEvent, vp.unsavedEvent)
	vp.serialMu.Unlock()
}

func TestScheduleItems_EmptyTxnAfterIdleTimeoutEnqueuesPositionSave(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.serialMu.Lock()
	vp.timeLastSaved = time.Now().Add(-2 * idleTimeout)
	vp.serialMu.Unlock()

	gtidEvent := &binlogdatapb.VEvent{
		Type:           binlogdatapb.VEventType_GTID,
		Gtid:           "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		SequenceNumber: 7,
		CommitParent:   6,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_COMMIT,
		Timestamp: 100,
	}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, commitEvent}})
	require.NoError(t, err)

	scheduler.mu.Lock()
	require.Equal(t, 1, scheduler.pendingCount)
	scheduler.mu.Unlock()

	got, gerr := scheduler.nextReady(ctx)
	require.NoError(t, gerr)
	require.NotNil(t, got)
	assert.True(t, got.payload.commitOnly)
	assert.True(t, got.payload.updatePosOnly)
	assert.True(t, got.noConflict)
	assert.Equal(t, int64(7), got.sequenceNumber)
	assert.Equal(t, int64(6), got.commitParent)
	assert.True(t, got.hasCommitMeta)

	vp.serialMu.Lock()
	assert.Nil(t, vp.unsavedEvent)
	vp.serialMu.Unlock()
}

func TestScheduleItems_VERSIONIsIgnoredLikeEmptyTransaction(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	versionEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_VERSION,
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_COMMIT,
		Timestamp: 100,
	}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, versionEvent, commitEvent}})
	require.NoError(t, err)

	vp.serialMu.Lock()
	assert.Equal(t, commitEvent, vp.unsavedEvent)
	vp.serialMu.Unlock()
}

func TestScheduleItems_ROWSQUERYOnlyTransactionIsEmpty(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	beginEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_BEGIN,
	}
	rowsQueryEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_ROWS_QUERY,
		Statement: "update t1 set id = id where id = 1",
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_COMMIT,
		Timestamp: 100,
	}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, beginEvent, rowsQueryEvent, commitEvent}})
	require.NoError(t, err)

	vp.serialMu.Lock()
	assert.Equal(t, commitEvent, vp.unsavedEvent)
	vp.serialMu.Unlock()

	scheduler.mu.Lock()
	assert.Equal(t, 0, scheduler.pendingCount)
	scheduler.mu.Unlock()
}

func TestScheduleItems_EmptyTxnWithCommitMeta_IsNotEnqueued(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	gtidEvent := &binlogdatapb.VEvent{
		Type:           binlogdatapb.VEventType_GTID,
		Gtid:           "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		SequenceNumber: 7,
		CommitParent:   6,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	scheduler.mu.Lock()
	assert.Equal(t, 0, scheduler.pendingCount)
	scheduler.mu.Unlock()
}

func TestScheduleItems_BEGINIsIgnored(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	beginEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_BEGIN,
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{
				{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}},
			},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	// BEGIN should not be added to curEvents
	items := [][]*binlogdatapb.VEvent{{gtidEvent, beginEvent, rowEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	// Should only have the ROW event, not BEGIN
	assert.Len(t, got.payload.events, 1)
	assert.Equal(t, binlogdatapb.VEventType_ROW, got.payload.events[0].Type)
}

func TestScheduleItems_DDLIsForceGlobal(t *testing.T) {
	gtidEvent := func(seq int) *binlogdatapb.VEvent {
		return &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_GTID,
			Gtid: fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", seq),
		}
	}

	// A DDL that is not executed on the target (IGNORE) only advances the
	// position, so it may skip the wait for inflight row transactions. A DDL that
	// is executed (EXEC, EXEC_IGNORE) changes the schema, so it must wait for
	// every earlier transaction to drain.
	tests := []struct {
		onDdl          binlogdatapb.OnDDLAction
		wantNoConflict bool
	}{
		{binlogdatapb.OnDDLAction_EXEC, false},
		{binlogdatapb.OnDDLAction_EXEC_IGNORE, false},
		{binlogdatapb.OnDDLAction_IGNORE, true},
	}
	for _, tt := range tests {
		t.Run(tt.onDdl.String(), func(t *testing.T) {
			vp, _ := testVPlayer(t)
			ctx := testCtx(t)
			scheduler := newApplyScheduler(ctx)
			state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
			vp.vr.source.OnDdl = tt.onDdl
			vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

			ddlEvent := &binlogdatapb.VEvent{
				Type:      binlogdatapb.VEventType_DDL,
				Timestamp: 200,
			}

			items := [][]*binlogdatapb.VEvent{{gtidEvent(5), ddlEvent}}
			err := vp.scheduleItems(ctx, scheduler, state, items)
			require.NoError(t, err)

			got, err := scheduler.nextReady(ctx)
			require.NoError(t, err)
			assert.True(t, got.forceGlobal)
			assert.Equal(t, tt.wantNoConflict, got.noConflict)
			assert.True(t, got.payload.commitOnly)
			assert.Len(t, got.payload.events, 1)
			assert.Equal(t, binlogdatapb.VEventType_DDL, got.payload.events[0].Type)
		})
	}

	// An executed DDL may change the schema or FK topology, so every later
	// transaction in the same relay fetch must run alone. No commitLoop runs
	// here, so no stale plan barrier can be what serializes it. The DDL may also
	// create a trigger, which the applier does not know about until the DDL
	// commits, so the transaction runs on the main connection.
	for _, onDdl := range []binlogdatapb.OnDDLAction{binlogdatapb.OnDDLAction_EXEC, binlogdatapb.OnDDLAction_EXEC_IGNORE} {
		t.Run("SerializesLaterTxnInSameFetch/"+onDdl.String(), func(t *testing.T) {
			vp, _ := testVPlayer(t)
			ctx := testCtx(t)
			recording := useRecordingMainConn(vp)
			scheduler := newApplyScheduler(ctx)
			state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
			vp.vr.source.OnDdl = onDdl
			vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
			setIDValPlan(t, vp)

			errCh := make(chan error, 1)
			go func() {
				errCh <- vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
					gtidEvent(5),
					{Type: binlogdatapb.VEventType_DDL, Statement: "create trigger t1_bi before insert on t1 for each row set new.val = 'a'", Timestamp: 200},
					gtidEvent(6),
					deleteRow(1),
					{Type: binlogdatapb.VEventType_COMMIT},
				}})
			}()

			ddlTxn, err := scheduler.nextReady(ctx)
			require.NoError(t, err)
			require.Equal(t, binlogdatapb.VEventType_DDL, ddlTxn.payload.events[0].Type)
			require.Never(t, func() bool { return len(errCh) > 0 }, 100*time.Millisecond, 5*time.Millisecond,
				"the transaction must wait for the DDL to commit")
			require.NoError(t, scheduler.markCommitted(ddlTxn))
			select {
			case err := <-errCh:
				require.NoError(t, err)
			case <-time.After(30 * time.Second):
				require.FailNow(t, "timed out waiting for the transaction after the DDL")
			}

			assert.Equal(t, int64(1), vp.parallelOrder.Load(), "only the DDL is scheduled")
			require.Len(t, recording.queries, 2)
			assert.Contains(t, recording.queries[0], "delete from t1")
			assert.Contains(t, recording.queries[1], "update _vt.vreplication set pos=")
		})
	}

	// The transactions that run on the main connection can also be ones whose rows
	// the filter dropped. They commit, but that is no progress.
	t.Run("transaction without rows on the main connection", func(t *testing.T) {
		vp, _ := testVPlayer(t)
		ctx := testCtx(t)
		recording := useRecordingMainConn(vp)
		setIDValPlan(t, vp)
		vp.targetHasTriggers = true

		state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
		require.NoError(t, vp.scheduleItems(ctx, newApplyScheduler(ctx), state, [][]*binlogdatapb.VEvent{{
			gtidEvent(5),
			{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{
				TableName: "t1",
				Fields: []*querypb.Field{
					{Name: "id", Type: querypb.Type_INT64},
					{Name: "val", Type: querypb.Type_VARBINARY},
				},
			}},
			{Type: binlogdatapb.VEventType_COMMIT},
		}}))
		require.Len(t, recording.queries, 1)
		assert.Contains(t, recording.queries[0], "update _vt.vreplication set pos=")
		assert.Zero(t, vp.parallelOrder.Load())
		assert.False(t, vp.committed)
	})
}

// useRecordingMainConn replaces the main connection of vp with one that
// records the statements it executes, without batching.
func useRecordingMainConn(vp *vplayer) *recordingDBClient {
	recording := &recordingDBClient{}
	vp.vr.dbClient = newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return vp.vr.dbClient.ExecuteFetch(sql, 1)
	}
	vp.commit = vp.vr.dbClient.Commit
	return recording
}

// TestScheduleItemsMainConnErrorPosition tests which position the error names
// when a transaction that is applied as it arrives fails. vstreamer sends the
// transaction's GTID event after its rows, so before that event the position is
// unknown, and the error must not name the previous transaction's.
func TestScheduleItemsMainConnErrorPosition(t *testing.T) {
	const gtidPrefix = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:"
	begin := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_BEGIN}
	gtid := func(gtidSet string) *binlogdatapb.VEvent {
		return &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: gtidPrefix + gtidSet}
	}
	commit := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT}
	const processing = " while processing position 3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"
	tests := []struct {
		name    string
		fetches [][]*binlogdatapb.VEvent
		// commitFails is whether the COMMIT fails, rather than the row.
		commitFails bool
		want        string
	}{
		{
			name:    "still arriving, after an empty transaction",
			fetches: [][]*binlogdatapb.VEvent{{begin, gtid("1-5"), commit, begin, deleteRow(1)}},
			want:    "error applying event for table t1: boom",
		},
		{
			name:    "arrived up to its GTID",
			fetches: [][]*binlogdatapb.VEvent{{begin, deleteRow(1), gtid("1-6")}},
			want:    "error applying event for table t1" + processing + ": boom",
		},
		{
			name:        "commit",
			fetches:     [][]*binlogdatapb.VEvent{{begin, deleteRow(1)}, {gtid("1-6"), commit}},
			commitFails: true,
			want:        "error applying event" + processing + ": boom",
		},
		{
			// As on a MyISAM table, whose transactions end in a Query COMMIT.
			name: "commit without a GTID",
			fetches: [][]*binlogdatapb.VEvent{
				{begin, gtid("1-5"), commit, begin, deleteRow(1)}, {commit},
			},
			commitFails: true,
			want:        "error applying event: boom",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vp, _ := testVPlayer(t)
			useRecordingMainConn(vp)
			setIDValPlan(t, vp)
			if tt.commitFails {
				vp.commit = func() error { return errors.New("boom") }
			} else {
				vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
					return nil, errors.New("boom")
				}
			}
			ctx := testCtx(t)
			scheduler := newApplyScheduler(ctx)
			state := &parallelScheduleState{maxOpenTxnBytes: 1}
			var err error
			for _, fetch := range tt.fetches {
				require.NoError(t, err)
				err = vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{fetch})
			}
			require.EqualError(t, err, tt.want)
			assert.False(t, vp.committed)
		})
	}
}

// TestScheduleItemsStopOnMainConnIsNotAnError tests that a stream that stops
// while a transaction is applied on the main connection does not report that
// as an error.
func TestScheduleItemsStopOnMainConnIsNotAnError(t *testing.T) {
	tests := []struct {
		name string
		// queryErr is what the transaction's statement returns.
		queryErr error
		canceled bool
		want     error
	}{
		// Without batching, the connection returns io.EOF when the stream stops
		// while it retries after a lock wait timeout.
		{name: "EOF", queryErr: io.EOF, want: io.EOF},
		// errors.Is does not find a cancellation that vterrors wrapped.
		{name: "wrapped cancellation", queryErr: vterrors.Wrapf(context.Canceled, "reading the schema"), canceled: true, want: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(testCtx(t))
			defer cancel()
			vp, _ := testVPlayer(t)
			useRecordingMainConn(vp)
			setIDValPlan(t, vp)
			vp.targetHasTriggers = true
			vp.cascadeUnsafeTables = map[string]string{"t1": writesetReasonTriggers + "t1_bi"}
			vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				if tt.canceled {
					cancel()
				}
				return nil, tt.queryErr
			}

			err := vp.scheduleItems(ctx, newApplyScheduler(ctx), &parallelScheduleState{}, [][]*binlogdatapb.VEvent{{
				{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
				deleteRow(1),
				{Type: binlogdatapb.VEventType_COMMIT},
			}})
			assert.Equal(t, tt.want, err)
			assert.Empty(t, vp.vr.stats.ErrorCounts.Counts())
		})
	}
}

func TestScheduleItems_PostDDLComplexDDLDoesNotClearOnUnrelatedPlanRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	staleT1 := &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	staleT2 := &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	staleT3 := &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t1"] = staleT1
	vp.tablePlans["t2"] = staleT2
	vp.tablePlans["t3"] = staleT3
	vp.tablePlansVersion.Store(1)

	ddlItems := [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t1_new, t2 to t2_new", Timestamp: 200},
	}}
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, ddlItems))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	require.Contains(t, state.postDDLStalePlans, "t1")
	require.Contains(t, state.postDDLStalePlans, "t2")
	require.NotContains(t, state.postDDLStalePlans, "t3")

	// Simulate an unrelated plan refresh while plans for DDL-affected tables remain stale.
	vp.tablePlansMu.Lock()
	vp.tablePlans["t3"] = &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansMu.Unlock()

	rowItems := [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, rowItems))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	assert.NotNil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLRenameClearsAfterRenamedTableFieldRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t1_new", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1_new"] = &TablePlan{
		TargetName: "t1_new",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1_new",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLUnknownDDLRetainsConservativeBarrier(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	staleT1 := &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	staleT2 := &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t1"] = staleT1
	vp.tablePlans["t2"] = staleT2
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "this is not valid ddl", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)

	vp.tablePlansMu.Lock()
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	assert.NotNil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLDropDoesNotClearOnUnrelatedPlanRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {TargetName: "t1", Insert: sqlparser.BuildParsedQuery("insert into t1 values (:a)")},
	}}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "drop table t1", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	assert.Nil(t, state.postDDLStalePlans)

	vp.tablePlansMu.Lock()
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLDropClearsAfterDroppedTableSatisfied(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {TargetName: "t1", Insert: sqlparser.BuildParsedQuery("insert into t1 values (:a)")},
	}}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "drop table t1", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	assert.Nil(t, state.postDDLStalePlans)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLDroppedTablesSnapshotDoesNotAliasVPlayer(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.postDDLDroppedTables = map[string]struct{}{"t1": {}}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, nil))
	require.Equal(t, map[string]struct{}{"t1": {}}, state.postDDLDroppedTables)

	delete(vp.postDDLDroppedTables, "t1")
	vp.postDDLDroppedTables["t2"] = struct{}{}

	require.Equal(t, map[string]struct{}{"t1": {}}, state.postDDLDroppedTables)
}

func TestScheduleItems_PostDDLAlterRenameClearsAfterRenamedTableFieldRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "alter table t1 rename to t1_new", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1_new"] = &TablePlan{TargetName: "t1_new", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1_new",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLAlterClearsAfterSameTableFieldRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	// Entering and leaving the barrier is logged once each, not once per fetch.
	var logBuf bytes.Buffer
	oldLogger := log.SwapLogger(slog.New(slog.NewTextHandler(&logBuf, nil)))
	t.Cleanup(func() { log.SwapLogger(oldLogger) })

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "alter table t1 add column c1 int", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	require.Contains(t, state.postDDLStalePlans, "t1")
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, nil))
	assert.Equal(t, 1, strings.Count(logBuf.String(), "Parallel apply is draining the pipeline"))
	assert.NotContains(t, logBuf.String(), "post-DDL barrier cleared")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
	assert.Equal(t, 1, strings.Count(logBuf.String(), "Parallel apply is draining the pipeline"))
	assert.Equal(t, 1, strings.Count(logBuf.String(), "post-DDL barrier cleared"))
}

func TestScheduleItems_PostDDLSecondDDLDoesNotReplaceEarlierUnresolvedBarrier(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t3"] = &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t1_new", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	require.Contains(t, state.postDDLStalePlans, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "alter table t2 add column c1 int", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")
	require.Contains(t, state.postDDLStalePlans, "t2")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t3",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	require.NotNil(t, state.postDDLStalePlans)
	assert.Contains(t, state.postDDLStalePlans, "t1")
}

func TestScheduleItems_PostDDLUnknownSecondDDLExpandsBarrierConservatively(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t3"] = &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t1_new", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")
	require.NotContains(t, state.postDDLStalePlans, "t2")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "this is not valid ddl", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")
	require.Contains(t, state.postDDLStalePlans, "t2")
	require.Contains(t, state.postDDLStalePlans, "t3")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlans["t3"] = &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	require.NotNil(t, state.postDDLStalePlans)
	assert.Contains(t, state.postDDLStalePlans, "t1")
}

func TestScheduleItems_PostDDLRenameThenUnknownStillBlocksAfterRenamedTableRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {TargetName: "t1", Insert: sqlparser.BuildParsedQuery("insert into t1 values (:a)")},
	}}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t1_new", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "this is not valid ddl", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1_new"] = &TablePlan{TargetName: "t1_new", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1_new",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	require.NotNil(t, state.postDDLStalePlans)
	assert.Contains(t, state.postDDLStalePlans, "t1")
}

func TestScheduleItems_PostDDLRenameRetiresOldNameFromLaterUnknownBarrier(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t1_new", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1_new"] = &TablePlan{TargetName: "t1_new", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1_new",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 250},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	require.NoError(t, scheduler.markCommitted(got))
	assert.Nil(t, state.postDDLStalePlans)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "this is not valid ddl", Timestamp: 300},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	assert.NotContains(t, state.postDDLStalePlans, "t1")
	assert.Contains(t, state.postDDLStalePlans, "t1_new")
	assert.Contains(t, state.postDDLStalePlans, "t2")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1_new"] = &TablePlan{TargetName: "t1_new", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-8"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}}}},
		}, Timestamp: 350},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err = scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLRenameRetiresOldNameEvenWhenAnotherBarrierRemains(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t3"] = &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t1_new", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "alter table t3 add column c1 int", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")
	require.Contains(t, state.postDDLStalePlans, "t3")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1_new"] = &TablePlan{TargetName: "t1_new", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1_new",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	require.NoError(t, scheduler.markCommitted(got))
	require.NotNil(t, state.postDDLStalePlans)
	assert.NotContains(t, state.postDDLStalePlans, "t1")
	assert.Contains(t, state.postDDLStalePlans, "t3")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-8"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "this is not valid ddl", Timestamp: 350},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	assert.NotContains(t, state.postDDLStalePlans, "t1")
	assert.Contains(t, state.postDDLStalePlans, "t1_new")
	assert.Contains(t, state.postDDLStalePlans, "t3")
}

func TestScheduleItems_PostDDLRenameSwapRequiresBothTablesToRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t2, t2 to t1", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
}

func TestScheduleItems_PostDDLCreateTableDoesNotBlockUnrelatedTable(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "create table t3(id bigint primary key)", Timestamp: 200},
	}}))

	ddlTxn, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.Equal(t, binlogdatapb.VEventType_DDL, ddlTxn.payload.events[0].Type)
	_, err = vp.applyDDLEvent(ctx, ddlTxn.payload.events[0])
	require.NoError(t, err)
	require.NoError(t, scheduler.markCommitted(ddlTxn))

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
}

func TestScheduleItems_PostDDLDropTableDoesNotBlockUnrelatedTable(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "drop table t1", Timestamp: 200},
	}}))

	ddlTxn, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.Equal(t, binlogdatapb.VEventType_DDL, ddlTxn.payload.events[0].Type)
	require.NoError(t, scheduler.markCommitted(ddlTxn))

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
}

func TestScheduleItems_PostDDLExecIgnoreFailureDoesNotBlockAffectedTable(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC_IGNORE
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	mockDB.AddInvariant("update _vt.vreplication set", &sqltypes.Result{})
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		if sql == "alter table t1 add column c1 int" {
			return nil, errors.New("ddl failed")
		}
		return &sqltypes.Result{}, nil
	}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "alter table t1 add column c1 int", Timestamp: 200},
	}}))

	ddlTxn, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.Equal(t, binlogdatapb.VEventType_DDL, ddlTxn.payload.events[0].Type)
	require.NoError(t, vp.applyEvent(ctx, ddlTxn.payload.events[0], ddlTxn.payload.mustSave))
	require.NoError(t, scheduler.markCommitted(ddlTxn))

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
}

func TestScheduleItems_PostDDLDropThenUnknownStillClearsAfterDropSatisfaction(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "drop table t1", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	assert.Nil(t, state.postDDLStalePlans)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "this is not valid ddl", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	assert.NotContains(t, state.postDDLStalePlans, "t1")
	assert.Contains(t, state.postDDLStalePlans, "t2")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLRecreatedDroppedTableIsTrackedAgain(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {TargetName: "t1", Insert: sqlparser.BuildParsedQuery("insert into t1 values (:a)")},
	}}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "drop table t1", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Nil(t, state.postDDLStalePlans)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "this is not valid ddl", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	require.NotContains(t, state.postDDLStalePlans, "t1")
	require.Contains(t, state.postDDLStalePlans, "t2")

	fieldEvent := &binlogdatapb.FieldEvent{
		TableName: "t1",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "c1", Type: querypb.Type_INT64},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_FIELD, FieldEvent: fieldEvent}, false))

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "this is not valid ddl", Timestamp: 300},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	assert.Contains(t, state.postDDLStalePlans, "t1")
	assert.Contains(t, state.postDDLStalePlans, "t2")
}

func TestScheduleItems_PostDDLDropThenCreateSameTableBlocksUntilFieldRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	staleT1 := &TablePlan{
		TargetName:              "t1",
		Fields:                  []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:               []bool{true},
		IdentityColumns:         []string{"id"},
		HasExtraUniqueSecondary: false,
	}
	vp.tablePlans["t1"] = staleT1
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "drop table t1", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Nil(t, state.postDDLStalePlans)
	require.Contains(t, vp.postDDLDroppedTables, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "create table t1(id bigint primary key, email bigint unique)", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	require.Contains(t, state.postDDLStalePlans, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	require.NotNil(t, state.postDDLStalePlans)
	assert.Contains(t, state.postDDLStalePlans, "t1")
	require.NoError(t, scheduler.markCommitted(got))

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1"] = &TablePlan{
		TargetName:              "t1",
		Fields:                  []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "email", Type: querypb.Type_INT64}},
		PKIndices:               []bool{true, false},
		IdentityColumns:         []string{"id"},
		HasExtraUniqueSecondary: true,
	}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-8"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 350},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err = scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLDropThenRenameToDroppedNameBlocksUntilFieldRefresh(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t3"] = &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "drop table t1", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Nil(t, state.postDDLStalePlans)
	require.Contains(t, vp.postDDLDroppedTables, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t2 to t1", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	require.Contains(t, state.postDDLStalePlans, "t2")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	require.NoError(t, scheduler.markCommitted(got))

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-8"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t3",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 350},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err = scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLRenameThenCreateSameNameRequiresBothFieldRefreshes(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t2", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	require.Contains(t, state.postDDLStalePlans, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "create table t1(id bigint primary key)", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.NotNil(t, state.postDDLStalePlans)
	require.Contains(t, state.postDDLStalePlans, "t1")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t2",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}}}},
		}, Timestamp: 300},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	require.NoError(t, scheduler.markCommitted(got))
	require.NotNil(t, state.postDDLStalePlans)
	require.Contains(t, state.postDDLStalePlans, "t1")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "email", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-8"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}}}},
		}, Timestamp: 350},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err = scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLDropCreateRenameRetargetsBarrierToFinalName(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "drop table t1", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "create table t1(id bigint primary key)", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t2", Timestamp: 300},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, nil))
	assert.Nil(t, state.postDDLStalePlans)
}

func TestScheduleItems_PostDDLRenameChainRetargetsBarrierToFinalName(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	vp.tablePlans["t1"] = &TablePlan{TargetName: "t1", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t2"] = &TablePlan{TargetName: "t2", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlans["t3"] = &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}, PKIndices: []bool{true}}
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t1 to t2", Timestamp: 200},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "rename table t2 to t3", Timestamp: 250},
	}}))
	commitScheduledExecutedDDL(t, ctx, scheduler, state, vp)
	require.Contains(t, state.postDDLStalePlans, "t1")
	require.Contains(t, state.postDDLStalePlans, "t2")

	vp.tablePlansMu.Lock()
	vp.tablePlans["t3"] = &TablePlan{TargetName: "t3", Fields: []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}, {Name: "c1", Type: querypb.Type_INT64}}, PKIndices: []bool{true, false}}
	vp.tablePlansVersion.Add(1)
	vp.tablePlansMu.Unlock()

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, nil))
	assert.Nil(t, state.postDDLStalePlans)
}

func TestMergeDroppedTables_DoesNotMutateInput(t *testing.T) {
	original := map[string]struct{}{"t1": {}}
	merged := mergeDroppedTables(original, map[string]struct{}{"t2": {}})

	assert.Equal(t, map[string]struct{}{"t1": {}}, original)
	assert.Equal(t, map[string]struct{}{"t1": {}, "t2": {}}, merged)
}

func TestRetargetPostDDLStalePlans_RenameSwapUsesOriginalRefreshNames(t *testing.T) {
	t1Old := &TablePlan{TargetName: "t1"}
	t2Old := &TablePlan{TargetName: "t2"}
	t1New := &TablePlan{TargetName: "t1"}
	t2New := &TablePlan{TargetName: "t2"}

	stalePlans := map[string]postDDLStalePlan{
		"barrier": {
			stalePlan: t1Old,
			refreshedPlans: map[string]*TablePlan{
				"t1": t1Old,
				"t2": t2Old,
			},
		},
	}

	retargetPostDDLStalePlans(stalePlans, map[string]string{"t1": "t2", "t2": "t1"}, map[string]*TablePlan{"t1": t1New, "t2": t2New})

	require.Contains(t, stalePlans, "barrier")
	assert.Equal(t, map[string]*TablePlan{"t1": t1New, "t2": t2New}, stalePlans["barrier"].refreshedPlans)
}

func TestRetargetPostDDLStalePlans_MixedCaseRenameTargetsUseMatchingLiveKeys(t *testing.T) {
	t1Old := &TablePlan{TargetName: "t1"}
	t2New := &TablePlan{TargetName: "t2"}

	stalePlans := map[string]postDDLStalePlan{
		"t1": {
			stalePlan: t1Old,
			refreshedPlans: map[string]*TablePlan{
				"t1": t1Old,
			},
		},
	}

	retargetPostDDLStalePlans(stalePlans, map[string]string{"T1": "T2"}, map[string]*TablePlan{"t2": t2New})

	require.Contains(t, stalePlans, "t1")
	assert.Equal(t, map[string]*TablePlan{"t2": t2New}, stalePlans["t1"].refreshedPlans)
}

func TestScheduleItems_OTHERIsForceGlobal(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	otherEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_OTHER,
		Timestamp: 200,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, otherEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	assert.True(t, got.noConflict)
	assert.True(t, got.payload.commitOnly)
}

func TestScheduleItems_CopyStateForceGlobal(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	// When copyState is non-empty, all transactions should be forceGlobal
	vp.copyState = map[string]*sqltypes.Result{"t1": {}}
	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{
				{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}},
			},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
}

func TestScheduleItems_CascadeUnsafeTableForceGlobal(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	// grandparent sits at the top of a multi-level cascading FK chain: its
	// cascades can implicitly touch rows the writeset cannot see, so its
	// transactions must serialize. safe has no such reach and stays parallel.
	vp.cascadeUnsafeTables = map[string]string{"grandparent": writesetReasonCascadeUnsafe}
	for _, table := range []string{"grandparent", "safe"} {
		vp.tablePlans[table] = &TablePlan{
			TargetName: table,
			Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
			PKIndices:  []bool{true},
		}
	}
	vp.tablePlansVersion.Store(1)

	rowEvent := func(table string) *binlogdatapb.VEvent {
		return &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName: table,
				RowChanges: []*binlogdatapb.RowChange{
					{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}},
				},
			},
			Timestamp: 100,
		}
	}
	gtidEvent := func(seq int) *binlogdatapb.VEvent {
		return &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_GTID,
			Gtid: fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", seq),
		}
	}
	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT}

	// Schedule the two transactions in separate calls: consecutive commits
	// within one relay fetch merge into a single batched transaction, and
	// this test needs two distinct txns to compare their classification.
	for _, item := range [][]*binlogdatapb.VEvent{
		{gtidEvent(5), rowEvent("grandparent"), commitEvent},
		{gtidEvent(6), rowEvent("safe"), commitEvent},
	} {
		err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{item})
		require.NoError(t, err)
	}

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal, "txn touching a cascade-unsafe table must serialize")

	require.NoError(t, scheduler.markCommitted(got))
	got, err = scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal, "txn touching only cascade-safe tables must stay parallel")
	assert.NotEmpty(t, got.writeset)
}

// targetCharsetField returns a streamed text field carrying the target
// column's real collation, the way an actual vstreamer FIELD event always
// does (vstreamer populates Field.Charset from the source column, falling
// back to the connection default). A charset-less text field would be
// hashed as raw bytes and trip the streamed-vs-target collation guard.
func targetCharsetField(t *testing.T, vp *vplayer, tableName, colName string, fieldType querypb.Type) *querypb.Field {
	t.Helper()
	for _, colInfo := range vp.vr.colInfoMap[tableName] {
		if colInfo == nil || !strings.EqualFold(colInfo.Name, colName) {
			continue
		}
		require.NotEmpty(t, colInfo.Collation, "no collation recorded for %s.%s", tableName, colName)
		id := vp.vr.vre.env.CollationEnv().LookupByName(colInfo.Collation)
		require.NotEqual(t, collations.Unknown, id, "unknown collation %q", colInfo.Collation)
		return &querypb.Field{Name: colName, Type: fieldType, Charset: uint32(id)}
	}
	require.FailNowf(t, "column not found", "column %s not found in colInfoMap for %s", colName, tableName)
	return nil
}

// keyReadHookMysqld calls afterFirstRead, if set, once the target's schema or
// its deferred keys have been read, whichever comes first. deferredKeysErr, if
// set, fails the read of the deferred keys. noDefinition leaves the tables'
// definitions out of the schema, as when they are dropped while it is read.
type keyReadHookMysqld struct {
	mysqlctl.MysqlDaemon
	afterFirstRead  func()
	deferredKeysErr error
	noDefinition    bool
}

func (m *keyReadHookMysqld) callHook() {
	if hook := m.afterFirstRead; hook != nil {
		m.afterFirstRead = nil
		hook()
	}
}

func (m *keyReadHookMysqld) GetSchema(
	ctx context.Context, dbName string, request *tabletmanagerdatapb.GetSchemaRequest,
) (*tabletmanagerdatapb.SchemaDefinition, error) {
	defer m.callHook()
	schema, err := m.MysqlDaemon.GetSchema(ctx, dbName, request)
	if err == nil && m.noDefinition {
		for _, definition := range schema.TableDefinitions {
			definition.Schema = ""
		}
	}
	return schema, err
}

func (m *keyReadHookMysqld) FetchSuperQuery(ctx context.Context, query string) (*sqltypes.Result, error) {
	if strings.Contains(query, "post_copy_action") {
		defer m.callHook()
		if m.deferredKeysErr != nil {
			return nil, m.deferredKeysErr
		}
	}
	return m.MysqlDaemon.FetchSuperQuery(ctx, query)
}

// TestScheduleItems_UniqueSecondaryIndexEmitsWritesetKey pins that a plain
// unique secondary no longer force-serializes: the scheduled txn carries a
// writeset that includes the unique-key conflict key (so colliding unique
// values serialize against each other while non-colliding rows run in
// parallel), rather than being marked forceGlobal.
// The same holds for a key that another stream dropped for its copy phase.
// If the keys dropped that way or the table's definition can't be read, the
// FIELD event fails instead, and the stream retries.
func TestScheduleItems_UniqueSecondaryIndexEmitsWritesetKey(t *testing.T) {
	tests := []struct {
		name string
		// prepare is called before the FIELD event, which reads the target's keys.
		prepare func(t *testing.T, copying *vreplicator, mysqld *keyReadHookMysqld, tableName string)
		// wantErr is the error that the FIELD event ends the run with.
		wantErr string
	}{
		{name: "on the target"},
		{
			name: "deferred",
			prepare: func(t *testing.T, copying *vreplicator, _ *keyReadHookMysqld, tableName string) {
				require.NoError(t, copying.stashSecondaryKeys(t.Context(), tableName))
			},
		},
		{
			name: "deferred between the reads of the schema and of the deferred keys",
			prepare: func(t *testing.T, copying *vreplicator, mysqld *keyReadHookMysqld, tableName string) {
				mysqld.afterFirstRead = func() {
					require.NoError(t, copying.stashSecondaryKeys(t.Context(), tableName))
				}
			},
		},
		{
			// Going on without the key could fail the ALTER TABLE that adds it
			// again.
			name: "deferred and unreadable",
			prepare: func(t *testing.T, copying *vreplicator, mysqld *keyReadHookMysqld, tableName string) {
				require.NoError(t, copying.stashSecondaryKeys(t.Context(), tableName))
				mysqld.deferredKeysErr = errors.New("injected read error")
			},
			wantErr: "failed to read the deferred secondary keys of table " +
				"parallel_apply_unique_secondary_idx: injected read error",
		},
		{
			// The parser rejects an empty definition too, but the next read can
			// return the definition.
			name: "unreadable definition",
			prepare: func(_ *testing.T, _ *vreplicator, mysqld *keyReadHookMysqld, _ string) {
				mysqld.noDefinition = true
			},
			wantErr: "no CREATE TABLE statement returned from GetSchema call for table " +
				`"parallel_apply_unique_secondary_idx"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testCtx(t)
			vp, _ := testVPlayer(t)
			scheduler := newApplyScheduler(ctx)
			state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
			vp.vr.workflowConfig.ParallelReplicationWorkers = 2

			tableName := "parallel_apply_unique_secondary_idx"
			qualifiedTableName := vrepldb + "." + tableName
			t.Cleanup(func() {
				execStatements(t, []string{
					"delete from _vt.vreplication where id = 1",
					"drop table if exists " + qualifiedTableName,
					"delete from _vt.post_copy_action where vrepl_id = 1",
				})
			})
			execStatements(t, []string{
				"create table " + qualifiedTableName + " (id int not null, email varchar(128) not null, primary key(id), unique key uk_email(email))",
				// The stream that copies.
				"insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, " +
					"time_updated, transaction_timestamp, state, db_name, options) " +
					"values (1, 'test', '', '', 99999, 99999, 0, 0, 'Copying', '" + vrepldb + "', '{}')",
				// It has also dropped a key of a table that this test doesn't use.
				"insert into _vt.post_copy_action (vrepl_id, table_name, action) values (1, 'other', " +
					`'{"type": 1, "task": "alter table other add unique key uk_name(name)"}')`,
			})

			realDB := &realDBClient{nolog: true}
			require.NoError(t, realDB.Connect())
			t.Cleanup(realDB.Close)

			vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
			vp.dbClient = vp.vr.dbClient
			vp.vr.vre = &Engine{
				env: vtenv.NewTestEnv(),
				dbClientFactoryFiltered: func() binlogplayer.DBClient {
					return &realDBClient{nolog: true}
				},
			}
			mysqld := &keyReadHookMysqld{MysqlDaemon: &infoSchemaMysqld{MysqlDaemon: env.Mysqld}}
			vp.vr.mysqld = mysqld
			// Another stream that copies into the same table.
			copying := &vreplicator{
				id:             vp.vr.id,
				vre:            vp.vr.vre,
				dbClient:       vp.vr.dbClient,
				mysqld:         env.Mysqld,
				stats:          vp.vr.stats,
				workflowConfig: vp.vr.workflowConfig,
				WorkflowType:   int32(binlogdatapb.VReplicationWorkflowType_Reshard),
			}
			vp.vr.id++
			vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

			colInfoMap, err := vp.vr.buildColInfoMap(ctx)
			require.NoError(t, err)
			vp.vr.colInfoMap = colInfoMap

			vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
				vp.vr.source,
				vp.vr.colInfoMap,
				nil,
				vp.vr.stats,
				vp.vr.vre.env.CollationEnv(),
				vp.vr.vre.env.Parser(),
			)
			require.NoError(t, err)

			if tc.prepare != nil {
				tc.prepare(t, copying, mysqld, tableName)
			}
			err = vp.applyEvent(ctx, &binlogdatapb.VEvent{
				Type: binlogdatapb.VEventType_FIELD,
				FieldEvent: &binlogdatapb.FieldEvent{
					TableName: tableName,
					Fields: []*querypb.Field{
						{Name: "id", Type: querypb.Type_INT32},
						targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
					},
				},
			}, false)
			require.NoError(t, vp.dbClient.Rollback())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.False(t, isUnrecoverableError(err))
				require.NotContains(t, vp.tablePlans, tableName)
				return
			}
			require.NoError(t, err)

			// Confirm the FIELD handler classified the plain unique secondary as
			// hashable (emits a writeset key) rather than force-serializing.
			require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
			require.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)

			err = vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
				{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
				{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
					TableName: tableName,
					RowChanges: []*binlogdatapb.RowChange{{
						After: &querypb.Row{Values: []byte("1a"), Lengths: []int64{1, 1}},
					}},
				}, Timestamp: 100},
				{Type: binlogdatapb.VEventType_COMMIT},
			}})
			require.NoError(t, err)

			got, err := scheduler.nextReady(ctx)
			require.NoError(t, err)
			// The txn runs in parallel (not force-serialized) and carries the
			// unique-key conflict key for email="a".
			assert.False(t, got.forceGlobal)
			expectedUniqueKey := map[uint64]struct{}{}
			require.NoError(t, writesetKeysForUniqueKey(
				tableName, 0, []int{1},
				vp.tablePlans[tableName].Fields,
				nil,
				[]sqltypes.Value{sqltypes.NewInt32(1), sqltypes.NewVarChar("a")},
				expectedUniqueKey,
			))
			require.Len(t, expectedUniqueKey, 1)
			for key := range expectedUniqueKey {
				assert.Contains(t, got.writeset, key,
					"scheduled txn writeset must include the unique-key conflict key")
			}
		})
	}
}

func TestScheduleItems_UnsupportedWritesetMappingForcesGlobal(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	env := vtenv.NewTestEnv()
	plan, err := (&vreplicator{workflowConfig: vp.vr.workflowConfig}).buildReplicatorPlan(
		getSource(&binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select a + b as c1, c as c2 from t1",
		}}}),
		map[string][]*ColumnInfo{"t1": {{Name: "c1", IsPK: true}, {Name: "c2"}}},
		nil,
		vp.vr.stats,
		env.CollationEnv(),
		env.Parser(),
	)
	require.NoError(t, err)

	tplan, err := plan.buildExecutionPlan(&binlogdatapb.FieldEvent{
		TableName: "t1",
		Fields: []*querypb.Field{
			{Name: "a", Type: querypb.Type_INT64},
			{Name: "b", Type: querypb.Type_INT64},
			{Name: "c", Type: querypb.Type_INT64},
		},
	})
	require.NoError(t, err)
	require.True(t, tplan.HasUnsupportedWritesetMapping)

	vp.tablePlans["t1"] = tplan
	vp.tablePlansVersion.Store(1)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("123"), Lengths: []int64{1, 1, 1}}}},
		}, Timestamp: 100},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	require.NoError(t, scheduler.markCommitted(got))
}

// TestScheduleItems_ExtraUniqueSecondaryForceGlobal pins that a txn touching a
// table with a unique secondary index the writeset cannot hash serializes,
// while a txn touching only tables without one stays parallel, and that the
// stream logs the serialized table with its reason when it sees the table's
// plan, and again for a new plan only when the reason changes.
func TestScheduleItems_ExtraUniqueSecondaryForceGlobal(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	logs := logtest.Capture(t, slog.LevelInfo)
	serializedTableLogs := func() []map[string]any {
		var records []map[string]any
		for _, record := range logs.Records(t) {
			if record["msg"] == "Parallel apply: transactions on this table will serialize" {
				records = append(records, record)
			}
		}
		return records
	}

	for _, table := range []string{"extra_unique", "plain"} {
		vp.tablePlans[table] = &TablePlan{
			TargetName:              table,
			Fields:                  []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
			PKIndices:               []bool{true},
			HasExtraUniqueSecondary: table == "extra_unique",
		}
	}
	vp.tablePlans["extra_unique"].ExtraUniqueSecondaryReason = writesetReasonDerivedUniqueKey
	vp.tablePlansVersion.Store(1)

	// Schedule the transactions in separate calls: consecutive commits within
	// one relay fetch merge into a single batched transaction.
	for i, table := range []string{"extra_unique", "plain"} {
		require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
			{Type: binlogdatapb.VEventType_GTID, Gtid: fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", 5+i)},
			{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
				TableName:  table,
				RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
			}, Timestamp: 100},
			{Type: binlogdatapb.VEventType_COMMIT},
		}}))
	}

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal, "txn touching a table with an extra unique secondary index must serialize")
	require.NoError(t, scheduler.markCommitted(got))

	got, err = scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal, "txn touching only tables without one must stay parallel")
	assert.NotEmpty(t, got.writeset)
	require.NoError(t, scheduler.markCommitted(got))

	records := serializedTableLogs()
	require.Len(t, records, 1, "only the serialized table is logged, once")
	assert.Equal(t, "extra_unique", records[0]["table"])
	assert.Equal(t, writesetReasonDerivedUniqueKey, records[0]["reason"])

	// replacePlans gives the tables new plans, as a FIELD event or a DDL
	// does, and has the stream see them.
	gtid := 7
	replacePlans := func(tables []string, update func(table string, plan *TablePlan)) {
		for _, table := range tables {
			plan := *vp.tablePlans[table]
			update(table, &plan)
			vp.tablePlans[table] = &plan
		}
		if len(tables) > 0 {
			vp.tablePlansVersion.Add(1)
		}
		require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
			{
				Type: binlogdatapb.VEventType_GTID,
				Gtid: fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", gtid),
			},
		}}))
		gtid++
	}

	bothTables := []string{"extra_unique", "plain"}
	// New plans with the same reasons are not logged again.
	replacePlans(bothTables, func(string, *TablePlan) {})
	assert.Len(t, serializedTableLogs(), 1)

	// Once the interval has passed, a new plan is logged again, but a plan
	// that did not change is not, even when another table's did.
	seen := state.serializedTables["extra_unique"]
	seen.loggedAt = time.Now().Add(-serializedTableLogInterval)
	state.serializedTables["extra_unique"] = seen
	replacePlans([]string{"plain"}, func(string, *TablePlan) {})
	assert.Len(t, serializedTableLogs(), 1)
	replacePlans([]string{"extra_unique"}, func(string, *TablePlan) {})
	require.Len(t, serializedTableLogs(), 2)
	logs.Reset()

	// A table that becomes serialized without a new plan is logged, here by a
	// DDL that adds a cascading foreign key, and again when another one adds a
	// trigger.
	for i, triggers := range []map[string]string{nil, {"plain": "plain_ad, plain_ai"}} {
		vp.cascadeUnsafeTables = buildCascadeUnsafeTables(map[string][]fkConstraintRef{
			"child": {{ParentTable: "plain", DeleteRule: "CASCADE", UpdateRule: "NO ACTION"}},
		}, triggers)
		replacePlans(nil, nil)
		require.Len(t, serializedTableLogs(), i+1)
	}
	plainReason := writesetReasonCascadeUnsafe + "; " + writesetReasonTriggers + "plain_ad, plain_ai"

	// A changed reason is logged, with every reason the plan has.
	replacePlans([]string{"extra_unique"}, func(_ string, plan *TablePlan) {
		plan.ExtraUniqueSecondaryReason = writesetReasonNoPrimaryKey
		plan.UnsupportedWritesetMappingReason = writesetReasonColumnMapping
	})
	reasons := map[any]any{}
	for _, record := range serializedTableLogs() {
		reasons[record["table"]] = record["reason"]
	}
	assert.Equal(t, map[any]any{
		"extra_unique": writesetReasonColumnMapping + "; " + writesetReasonNoPrimaryKey,
		"plain":        plainReason,
	}, reasons)

	// A dropped table's plan is let go of, but when it was logged is kept.
	loggedAt := state.serializedTables["plain"].loggedAt
	delete(vp.tablePlans, "plain")
	replacePlans([]string{"extra_unique"}, func(string, *TablePlan) {})
	assert.Equal(t, serializedTableLog{reason: plainReason, loggedAt: loggedAt},
		state.serializedTables["plain"])
}

func TestApplyEvent_FIELDEmitsWritesetKeyForUniqueSecondaryIndex(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_field_unique_secondary_idx"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, email varchar(128) not null, primary key(id), unique key uk_email(email))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
			},
		},
	}, false))
	require.NoError(t, vp.dbClient.Rollback())

	// A plain (non-prefix, non-expression) unique secondary not covered by
	// the identity no longer force-serializes; it emits a writeset unique
	// key instead.
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)
}

func TestApplyEvent_FIELDMarksAlternateIdentityAgainstPrimaryKeyAsUnsafe(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_field_alt_identity_primary_key_conflict"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, email varchar(128) not null, primary key(id), unique key uk_email(email))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
		Match:                  tableName,
		Filter:                 "select id, email from " + tableName,
		TargetUniqueKeyColumns: "email",
	}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				{Name: "email", Type: querypb.Type_VARCHAR},
			},
		},
	}, false))
	require.NoError(t, vp.dbClient.Rollback())

	require.Equal(t, []string{"email"}, vp.tablePlans[tableName].IdentityColumns)
	// PK(id) does not match the chosen identity (email): the writeset hasher
	// can't reason about it, so force-serialize and emit no unique keys.
	require.True(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)
}

func TestApplyEvent_FIELDCachesExtraUniqueSecondaryLookup(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_cached_unique_secondary_idx"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, email varchar(128) not null, primary key(id), unique key uk_email(email))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
			},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())

	vp.vr.mysqld = nil

	// Second FIELD reuses the cached unique-key analysis (mysqld is nil, so a
	// fresh schema fetch would fail): a plain unique secondary emits a
	// writeset unique key, no force-serialization.
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)
}

func TestApplyEvent_FIELDCachesNoExtraUniqueSecondaryLookup(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_cached_no_unique_secondary_idx"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, email varchar(128) not null, primary key(id), key idx_email(email))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
			},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.Contains(t, vp.tablePlans, tableName)
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)

	vp.vr.mysqld = nil

	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)
}

func TestApplyEvent_FIELDEmitsWritesetKeyForNullableUniqueSecondaryIndex(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_field_nullable_unique_secondary_idx"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, email varchar(128) null, primary key(id), unique key uk_email(email))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
			},
		},
	}, false))
	require.NoError(t, vp.dbClient.Rollback())

	// A NULLABLE plain unique secondary is still hashable: NULL key values
	// simply emit no key at write time (MySQL permits multiple NULLs), so we
	// emit a writeset unique key rather than force-serializing.
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)
}

func TestApplyEvent_FIELDIgnoresIdentityEquivalentReorderedUniqueSecondaryIndex(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_field_reordered_identity_equivalent_unique_idx"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (a int not null, b int not null, c varchar(128) not null, primary key(a, b), unique key uk_b_a(b, a))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "a", Type: querypb.Type_INT32},
				{Name: "b", Type: querypb.Type_INT32},
				{Name: "c", Type: querypb.Type_VARCHAR},
			},
		},
	}, false))
	require.NoError(t, vp.dbClient.Rollback())

	require.Equal(t, []string{"a", "b"}, vp.tablePlans[tableName].IdentityColumns)
	// The unique secondary covers the full identity, so it can't create
	// cross-identity conflicts: no force-serialization, no extra unique key.
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)
}

// TestApplyEvent_FIELDIgnoresUniqueSecondaryIndexThatContainsIdentity covers a
// unique secondary index whose column set is a strict superset of the
// identity. UNIQUE(id, name) where id is the PK cannot introduce conflicts
// beyond what PK(id) already enforces, so the table must not be flagged as
// having an "extra" unique secondary index. The pre-fix code short-circuited
// on column-count mismatch, forcing unnecessary global serialization.
func TestApplyEvent_FIELDIgnoresUniqueSecondaryIndexThatContainsIdentity(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_field_unique_secondary_contains_identity"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, name varchar(128) not null, primary key(id), unique key uk_id_name(id, name))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				{Name: "name", Type: querypb.Type_VARCHAR},
			},
		},
	}, false))
	require.NoError(t, vp.dbClient.Rollback())

	require.Equal(t, []string{"id"}, vp.tablePlans[tableName].IdentityColumns)
	// UNIQUE(id, name) is a superset of the identity (id), so it adds no
	// conflicts beyond the PK: no force-serialization, no extra unique key.
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)
}

func TestApplyEvent_FIELDIgnoresIdentityEquivalentReorderedPrimaryKey(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_field_reordered_identity_equivalent_primary_key"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (a int not null, b int not null, c varchar(128) not null, primary key(a, b), unique key uk_b_a(b, a))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
		Match:                  tableName,
		Filter:                 "select a, b, c from " + tableName,
		TargetUniqueKeyColumns: "b,a",
	}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "a", Type: querypb.Type_INT32},
				{Name: "b", Type: querypb.Type_INT32},
				{Name: "c", Type: querypb.Type_VARCHAR},
			},
		},
	}, false))
	require.NoError(t, vp.dbClient.Rollback())

	require.Equal(t, []string{"b", "a"}, vp.tablePlans[tableName].IdentityColumns)
	// The unique secondary's column set equals the identity (reordered), so
	// it can't create cross-identity conflicts: no force-serialization, no
	// extra unique key.
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)
}

func TestApplyEvent_FIELDMarksPrefixUniqueIndexAsExtraUniqueSecondary(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_field_prefix_unique_secondary_idx"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (email varchar(128) not null, payload varchar(128), primary key(email), unique key uk_email_prefix(email(10)))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "email", Type: querypb.Type_VARCHAR},
				{Name: "payload", Type: querypb.Type_VARCHAR},
			},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())

	require.Equal(t, []string{"email"}, vp.tablePlans[tableName].IdentityColumns)
	// A prefix unique index enforces uniqueness over a derived value the
	// hasher can't reproduce, so it force-serializes and emits no unique key.
	require.True(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	reason := vp.tablePlans[tableName].ExtraUniqueSecondaryReason
	require.Equal(t, writesetReasonDerivedUniqueKey, reason)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)

	// The same FIELD event again reuses the analysis, with its reason, in a
	// new plan.
	firstPlan := vp.tablePlans[tableName]
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.NotSame(t, firstPlan, vp.tablePlans[tableName])
	require.True(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	reason = vp.tablePlans[tableName].ExtraUniqueSecondaryReason
	require.Equal(t, writesetReasonDerivedUniqueKey, reason)
}

func TestApplyEvent_FIELDAfterExecutedDDLRefreshesUniqueSecondaryLookup(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC

	tableName := "parallel_apply_field_refresh_after_unique_ddl"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, email varchar(128) not null, primary key(id), key idx_email(email))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
			},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	// Before the DDL: only a non-unique secondary, so no unique keys.
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)

	ddlEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_DDL,
		Statement: "alter table " + tableName + " add unique key uk_email(email)",
		Timestamp: 100,
	}
	execStatements(t, []string{"alter table " + qualifiedTableName + " add unique key uk_email(email)"})
	publishExecutedDDLBarrier(t, vp, ddlEvent.Statement)

	// After the DDL barrier the FIELD handler re-runs the unique-key analysis:
	// the new plain unique secondary emits a writeset unique key.
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)

	savedMysqld := vp.vr.mysqld
	vp.vr.mysqld = nil

	// The refreshed analysis is cached; a later FIELD reuses it (mysqld nil).
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)

	// A FIELD whose fields changed, as after a source DDL under
	// on-ddl=IGNORE, must not reuse the cached analysis: the unique key
	// column now streams under a collation other than the target's, so its
	// values can no longer be hashed as the target compares them and the
	// table must serialize.
	vp.vr.mysqld = savedMysqld
	binCollation := uint32(collations.MySQL8().LookupByName("utf8mb4_bin"))
	require.NotZero(t, binCollation)
	require.NotEqual(t, targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR).Charset, binCollation)
	changedFieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				{Name: "email", Type: querypb.Type_VARCHAR, Charset: binCollation},
			},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, changedFieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.True(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)

	// Same for a changed column type with the same querypb type (e.g. after a
	// source ALTER of varchar(128) to varchar(64)): the target can normalize
	// streamed-distinct values to the same stored value, so the table must
	// serialize.
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	resizedEmail := targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR)
	resizedEmail.ColumnType = "varchar(64)"
	resizedFieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields:    []*querypb.Field{{Name: "id", Type: querypb.Type_INT32}, resizedEmail},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, resizedFieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.True(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)

	// After a DDL, a FIELD event compares the fields with the target's columns
	// as they are now, and a later one reuses the result. The mock of
	// information_schema only knows one collation, so read the real one.
	vp.vr.mysqld = env.Mysqld
	generalCollation := collations.MySQL8().LookupByName("utf8mb4_general_ci")
	require.NotEqual(t, collations.Unknown, generalCollation)
	alterColumns := "modify id bigint not null, " +
		"modify email varchar(64) collate utf8mb4_general_ci not null"
	execStatements(t, []string{"alter table " + qualifiedTableName + " " + alterColumns})
	publishExecutedDDLBarrier(t, vp, "alter table "+tableName+" "+alterColumns)
	alteredFieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64, ColumnType: "bigint"},
				{
					Name: "email", Type: querypb.Type_VARCHAR,
					Charset: uint32(generalCollation), ColumnType: "varchar(64)",
				},
			},
		},
	}
	var analyzedPlan *TablePlan
	for _, mysqld := range []mysqlctl.MysqlDaemon{env.Mysqld, nil} {
		vp.vr.mysqld = mysqld
		require.NoError(t, vp.applyEvent(ctx, alteredFieldEvent, false))
		require.NoError(t, vp.dbClient.Rollback())
		require.NotSame(t, analyzedPlan, vp.tablePlans[tableName])
		analyzedPlan = vp.tablePlans[tableName]
		require.Empty(t, analyzedPlan.WritesetCollationMismatchColumns)
		require.Empty(t, analyzedPlan.WritesetTypeMismatchColumns)
		require.False(t, analyzedPlan.HasUnsupportedWritesetMapping)
		require.Empty(t, analyzedPlan.UnsupportedWritesetMappingReason)
		require.False(t, analyzedPlan.HasExtraUniqueSecondary)
		require.Empty(t, analyzedPlan.ExtraUniqueSecondaryReason)
		require.Equal(t, [][]string{{"email"}}, analyzedPlan.UniqueKeyColumns)
	}
	vp.vr.mysqld = savedMysqld

	// A FIELD event in which only a column's nullability changed doesn't reuse
	// the analysis: the target generates a value for a NULL in its
	// AUTO_INCREMENT column.
	addSequence := "add column seq bigint not null auto_increment, add key k_seq(seq)"
	execStatements(t, []string{"alter table " + qualifiedTableName + " " + addSequence})
	publishExecutedDDLBarrier(t, vp, "alter table "+tableName+" "+addSequence)
	for _, tc := range []struct {
		flags  uint32
		reason string
	}{
		{flags: uint32(querypb.MySqlFlag_NOT_NULL_FLAG)},
		{reason: writesetReasonAutoIncrement},
	} {
		require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_FIELD,
			FieldEvent: &binlogdatapb.FieldEvent{
				TableName: tableName,
				Fields: []*querypb.Field{
					{Name: "id", Type: querypb.Type_INT32},
					targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
					{Name: "seq", Type: querypb.Type_INT64, Flags: tc.flags},
				},
			},
		}, false))
		require.NoError(t, vp.dbClient.Rollback())
		require.Equal(t, tc.reason, vp.tablePlans[tableName].ExtraUniqueSecondaryReason)
	}
}

func TestWorkerLoop_FIELDRefreshesPublishedDDLBarrierState(t *testing.T) {
	for _, onDDL := range []binlogdatapb.OnDDLAction{
		binlogdatapb.OnDDLAction_EXEC, binlogdatapb.OnDDLAction_EXEC_IGNORE,
	} {
		t.Run(onDDL.String(), func(t *testing.T) {
			testWorkerLoopFIELDRefreshesPublishedDDLBarrierState(t, onDDL)
		})
	}
}

func testWorkerLoopFIELDRefreshesPublishedDDLBarrierState(
	t *testing.T, onDDL binlogdatapb.OnDDLAction,
) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	vp.vr.source.OnDdl = onDDL

	tableName := "parallel_apply_worker_field_refresh_after_unique_ddl"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, email varchar(128) not null, primary key(id), key idx_email(email))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
			},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)

	workerDB := &recordingDBClient{}
	workerClient := newVDBClient(workerDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	worker := &applyWorker{
		ctx:    ctx,
		conns:  [2]*vdbClient{workerClient, workerClient},
		client: workerClient,
		query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
			return &sqltypes.Result{}, nil
		},
		commit: func() error {
			return nil
		},
	}

	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 2)
	errCh := make(chan error, 1)
	go func() {
		errCh <- vp.workerLoop(ctx, scheduler, commitCh, worker)
	}()

	commitOnlyTxn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			commitOnly: true,
			events: []*binlogdatapb.VEvent{{
				Type: binlogdatapb.VEventType_OTHER,
			}},
		},
	}
	require.NoError(t, scheduler.enqueue(commitOnlyTxn))
	require.Same(t, commitOnlyTxn, <-commitCh)
	require.NoError(t, scheduler.markCommitted(commitOnlyTxn))

	execStatements(t, []string{"alter table " + qualifiedTableName + " add unique key uk_email(email)"})
	publishExecutedDDLBarrier(t, vp, "alter table "+tableName+" add unique key uk_email(email)")

	fieldTxn := &applyTxn{
		order:      2,
		noConflict: true,
		payload: &applyTxnPayload{
			events: []*binlogdatapb.VEvent{fieldEvent},
		},
	}
	require.NoError(t, scheduler.enqueue(fieldTxn))
	require.Same(t, fieldTxn, <-commitCh)

	// The worker-loop FIELD refresh re-ran the unique-key analysis after the
	// published DDL barrier: the new plain unique secondary emits a writeset
	// unique key (it does not force-serialize).
	assert.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	assert.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)

	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
}

func TestWorkerLoop_FIELDRefreshClearsPublishedDroppedTablesAfterCommit(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_worker_field_does_not_clear_dropped_state"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, primary key(id))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields:    []*querypb.Field{{Name: "id", Type: querypb.Type_INT32}},
		},
	}
	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())

	// Swap in a cloned dropped-tables map rather than copying the vplayer
	// struct: vplayer contains an atomic.Int64 and must not be copied.
	originalDroppedTables := map[string]struct{}{tableName: {}}
	vp.postDDLDroppedTables = cloneDroppedTables(originalDroppedTables)

	require.NoError(t, vp.applyEvent(ctx, fieldEvent, false))
	require.NoError(t, vp.dbClient.Rollback())
	vp.postDDLDroppedTables = originalDroppedTables
	require.Contains(t, vp.postDDLDroppedTables, tableName)

	scheduler := newApplyScheduler(ctx)
	payload := acquireApplyTxnPayload()
	payload.pos = vp.pos
	payload.timestamp = 123
	payload.events = []*binlogdatapb.VEvent{fieldEvent}
	payload.query = func(context.Context, string) (*sqltypes.Result, error) {
		return &sqltypes.Result{}, nil
	}
	payload.commit = func() error { return nil }
	payload.client = vp.dbClient
	// The commitLoop returns txn to the pool once it commits it.
	txn := acquireApplyTxn()
	txn.order = 1
	txn.payload = payload

	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	close(commitCh)
	require.NoError(t, vp.commitLoop(ctx, scheduler, commitCh))
	assert.NotContains(t, vp.postDDLDroppedTables, tableName)
}

func TestApplyEvent_FIELDWithoutParallelApplySkipsUniqueSecondaryLookup(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 1
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {
			TargetName:       "t1",
			IdentityColumns:  []string{"id"},
			Insert:           sqlparser.BuildParsedQuery("insert into t1 values (:a)"),
			TablePlanBuilder: &tablePlanBuilder{},
		},
	}}

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: "t1",
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
			},
		},
	}, false))

	require.Contains(t, vp.tablePlans, "t1")
	require.False(t, vp.tablePlans["t1"].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans["t1"].UniqueKeyColumns)

	// During the copy phase (catchup/fastforward run the SERIAL applier and
	// this vplayer's table plans die with it), the lookup must be skipped
	// even when parallel workers are configured: the schema fetch is a
	// wasted mysqld round-trip and a needless failure mode. vr.mysqld is
	// nil here, so reaching the lookup would fail loudly.
	vp.vr.workflowConfig.ParallelReplicationWorkers = 4
	vp.copyState = map[string]*sqltypes.Result{"t1": nil}
	delete(vp.tablePlans, "t1")
	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: "t1",
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
			},
		},
	}, false))
	require.Contains(t, vp.tablePlans, "t1")
	require.False(t, vp.tablePlans["t1"].HasExtraUniqueSecondary)
	require.Nil(t, vp.tablePlans["t1"].UniqueKeyColumns)
}

func TestApplyEvent_VERSIONIsIgnored(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)

	gtid := "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"
	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: gtid}, false))

	versionEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_VERSION, Timestamp: 100}
	require.NoError(t, vp.applyEvent(ctx, versionEvent, false))
	require.False(t, vp.dbClient.InTransaction)
	require.Nil(t, vp.unsavedEvent)

	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 100}
	require.NoError(t, vp.applyEvent(ctx, commitEvent, false))
	require.Equal(t, commitEvent, vp.unsavedEvent)
}

// TestApplyEvent_JournalDoesNotPersistPositionBeforeTransition pins that a
// JOURNAL event must NOT durably advance the saved position when it is
// registered. registerJournal returns nil as soon as THIS participant has
// joined — here participant ks:1 has not — and the engine's journaler state
// is in-memory only. If the position were saved past the journal and the
// tablet restarted before all participants joined, the stream would resume
// past the journal, never re-register, and the workflow would hang forever
// waiting for a transition that can no longer happen.
func TestApplyEvent_JournalDoesNotPersistPositionBeforeTransition(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)

	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {TargetName: "t1"},
	}}

	oldPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5540")
	require.NoError(t, err)
	journalPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5541")
	require.NoError(t, err)
	vp.pos = oldPos
	vp.stopPos = journalPos

	recording := &recordingDBClient{}
	mainClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.vr.dbClient = mainClient
	vp.dbClient = mainClient
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return mainClient.Execute(sql)
	}
	vp.commit = mainClient.Commit

	vp.vr.vre = &Engine{
		isOpen:    true,
		journaler: make(map[string]*journalEvent),
		controllers: map[int32]*controller{
			vp.vr.id: {
				workflow: "wf",
				source: &binlogdatapb.BinlogSource{
					Keyspace: "ks",
					Shard:    "0",
				},
			},
			2: {
				workflow: "wf",
				source: &binlogdatapb.BinlogSource{
					Keyspace: "ks",
					Shard:    "1",
				},
			},
		},
	}

	err = vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_JOURNAL,
		Timestamp: 100,
		EventGtid: "3e11fa47-71ca-11e1-9e33-c80aa9429562:5541",
		Journal: &binlogdatapb.Journal{
			Id:            1,
			MigrationType: binlogdatapb.MigrationType_TABLES,
			Participants: []*binlogdatapb.KeyspaceShard{{
				Keyspace: "ks",
				Shard:    "0",
			}, {
				Keyspace: "ks",
				Shard:    "1",
			}},
			Tables: []string{"t1"},
		},
	}, true)
	require.ErrorIs(t, err, io.EOF)

	// This participant registered with the journaler...
	require.Contains(t, vp.vr.vre.journaler, "wf:1")
	// ...but the in-memory and durable positions must remain BEFORE the
	// journal event so a restart re-delivers it and re-registers.
	assert.Equal(t, oldPos, vp.pos)
	for _, query := range recording.queries {
		assert.NotContains(t, query, "update _vt.vreplication set pos=", "no position may be persisted at journal registration; queries: %v", recording.queries)
	}
}

// TestVPlayerLagSnapshotIsAtomic pins the invariant that lag-state reads
// never observe a torn pair of (lastTimestampNs, timeOffsetNs). The two
// values are written together (commitLoop.updateLag and the heartbeat
// store path), and the throttled-path lag estimator reads them both. If
// they were independent atomics, a reader could see (new ts, old offset)
// and report nonsense lag values. We pack them into a single atomic
// snapshot so loads are naturally consistent.
//
// The test pairs ts and offset (offset = ts + sentinelOffset) on every
// write, then a concurrent reader checks the relationship on every load.
// A torn read would produce a pair that violates the invariant.
func TestVPlayerLagSnapshotIsAtomic(t *testing.T) {
	vp, _ := testVPlayer(t)
	const sentinelOffset = int64(0xDEADBEEF)
	const iterations = 50_000

	stop := make(chan struct{})
	var writeWG sync.WaitGroup
	writeWG.Go(func() {
		for i := int64(1); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			vp.storeLagSnapshot(i, i+sentinelOffset)
		}
	})

	var readWG sync.WaitGroup
	mismatches := atomic.Int64{}
	readWG.Go(func() {
		for range iterations {
			snap := vp.loadLagSnapshot()
			if snap.timestampNs == 0 {
				continue
			}
			if snap.offsetNs != snap.timestampNs+sentinelOffset {
				mismatches.Add(1)
			}
		}
	})

	readWG.Wait()
	close(stop)
	writeWG.Wait()

	require.Equal(t, int64(0), mismatches.Load(), "lag snapshot reads must always observe a consistent ts/offset pair")
}

// TestScheduleItems_FIELDIncrementsPendingRefreshBeforeEnqueue pins the
// ordering invariant: when scheduleItems processes a FIELD event, the
// vp.pendingFieldRefreshTables increment must happen BEFORE the txn is
// enqueued into the scheduler. Otherwise a worker can pick up the txn and
// commitLoop's matching decrement loop can run with an empty map (no-op),
// leaving the counter permanently stuck at 1 and force-serializing every
// future ROW txn that touches this table.
//
// The test stubs the scheduler-dispatch path by reading the increment via a
// nextReady call from the same goroutine immediately after scheduleItems
// returns; the contract is that pendingFieldRefreshTables must be visible
// before the txn becomes pickable. We additionally assert that on a
// scheduler-closed enqueue error, the speculative increment is rolled back
// so a transient teardown does not poison the next workflow restart.
func TestScheduleItems_FIELDIncrementsPendingRefreshBeforeEnqueue(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: "t1",
			Fields:    []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, fieldEvent, commitEvent}})
	require.NoError(t, err)

	// As a worker would: pull the txn out of the scheduler. By the time the
	// scheduler hands a worker any txn that carries a FIELD refresh, the
	// pendingFieldRefreshTables count for that table MUST already be at
	// least 1 — otherwise commitLoop's decrement could race past the
	// increment and leave the counter permanently stuck.
	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.NotNil(t, got)

	vp.serialMu.Lock()
	count := vp.pendingFieldRefreshTables["t1"]
	vp.serialMu.Unlock()
	require.GreaterOrEqual(t, count, 1, "pendingFieldRefreshTables[t1] must be incremented before the txn is dispatched to a worker")
}

func TestScheduleItems_FIELDRollsBackPendingRefreshOnEnqueueError(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	// Close the scheduler so any subsequent enqueue returns io.EOF.
	require.ErrorIs(t, scheduler.close(), io.EOF)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: "t1",
			Fields:    []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, fieldEvent, commitEvent}})
	require.ErrorIs(t, err, io.EOF)

	vp.serialMu.Lock()
	count := vp.pendingFieldRefreshTables["t1"]
	vp.serialMu.Unlock()
	require.Equal(t, 0, count, "pendingFieldRefreshTables[t1] must roll back to 0 when enqueue fails")
}

// TestScheduleItems_FieldEventWithoutRowsWaitsForEarlierRows checks that a
// transaction with a FIELD event for a table, but no row for it, waits for the
// earlier transactions on the table: it replaces the plan that they use.
// vstreamer sends such a transaction when it filters the table's rows out.
func TestScheduleItems_FieldEventWithoutRowsWaitsForEarlierRows(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	fields := []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}}
	for _, table := range []string{"t1", "t2"} {
		vp.tablePlans[table] = &TablePlan{
			TargetName: table,
			Fields:     fields,
			PKIndices:  []bool{true},
		}
	}
	vp.tablePlansVersion.Store(1)

	rowEvent := func(table string) *binlogdatapb.VEvent {
		return &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName: table,
				RowChanges: []*binlogdatapb.RowChange{
					{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}},
				},
			},
			Timestamp: 100,
		}
	}
	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	fieldEvent := &binlogdatapb.VEvent{
		Type:       binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{TableName: "t1", Fields: fields},
		Timestamp:  100,
	}
	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT}

	// One fetch each, so that they are not merged.
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state,
		[][]*binlogdatapb.VEvent{{rowEvent("t1"), gtidEvent, commitEvent}}))
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state,
		[][]*binlogdatapb.VEvent{{fieldEvent, rowEvent("t2"), gtidEvent, commitEvent}}))

	rows, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, rows.forceGlobal)

	scheduler.mu.Lock()
	early := scheduler.popReadyLocked()
	scheduler.mu.Unlock()
	require.Nil(t, early, "the FIELD event must wait for the rows that use the old plan")

	require.NoError(t, scheduler.markCommitted(rows))
	refresh, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, refresh.forceGlobal)
	assert.Len(t, refresh.payload.events, 2)
}

func TestScheduleItems_ROWSQUERYEventDoesNotForceGlobal(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	rowsQueryEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_ROWS_QUERY,
		Statement: "insert into t1 values (1)",
		Timestamp: 100,
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{
				{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}},
			},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, rowsQueryEvent, rowEvent, commitEvent}})
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	require.Len(t, got.payload.events, 2)
	assert.Equal(t, binlogdatapb.VEventType_ROWS_QUERY, got.payload.events[0].Type)
	assert.Equal(t, binlogdatapb.VEventType_ROW, got.payload.events[1].Type)
	require.Len(t, got.writeset, 1)
}

func TestScheduleItems_UnknownVEventTypeFailsFast(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType(12345)},
		{Type: binlogdatapb.VEventType_COMMIT},
	}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported vevent type")

	// The serial applier keeps skipping unknown event types, so a target
	// keeps replicating from a newer source that sends a type it does not
	// know, as in earlier versions. It warns once per type, not once per
	// event, as such a source can send one with every transaction.
	logs := logtest.Capture(t, slog.LevelInfo)
	for range 3 {
		require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{Type: binlogdatapb.VEventType(12345)}, false))
	}
	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{Type: binlogdatapb.VEventType(12346)}, false))
	var warnings []map[string]any
	for _, record := range logs.Records(t) {
		if record["msg"] == "Skipping unsupported vevent type" {
			warnings = append(warnings, record)
		}
	}
	require.Len(t, warnings, 2)
	for _, record := range warnings {
		assert.EqualValues(t, 1, record["stream_id"])
	}
}

func TestScheduleItems_InsertStatementEventDoesNotFailFast(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_INSERT, Dml: "insert into t1(id) values (1)", Timestamp: 100},
		{Type: binlogdatapb.VEventType_COMMIT},
	}})
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	require.Len(t, got.payload.events, 1)
	assert.Equal(t, binlogdatapb.VEventType_INSERT, got.payload.events[0].Type)
}

func TestScheduleItems_TimestampTracking(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_GTID,
		Gtid:      "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		Timestamp: 50,
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{
				{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}},
			},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	// Without a COMMIT timestamp, the ROW event's is tracked.
	assert.Equal(t, int64(100), got.payload.timestamp)
	assert.Equal(t, int64(100), got.payload.lastEventTimestamp)
	require.NoError(t, scheduler.markCommitted(got))

	// Like the serial applier, a transaction saves its COMMIT's timestamp
	// and computes its lag from the COMMIT.
	commitEvent = &binlogdatapb.VEvent{
		Type:        binlogdatapb.VEventType_COMMIT,
		Timestamp:   105,
		CurrentTime: 106_000_000_000,
	}
	gtidEvent = &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6",
	}
	items = [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, items))
	got, err = scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(105), got.payload.timestamp)
	assert.Equal(t, int64(105), got.payload.lastEventTimestamp)
	assert.Equal(t, int64(106_000_000_000), got.payload.lastEventCurrentTime)
}

func TestScheduleItems_WritesetBuild(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{
				{After: &querypb.Row{Values: []byte("42"), Lengths: []int64{2}}},
			},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.False(t, got.forceGlobal)
	assert.Contains(t, got.payload.events[0].RowEvent.TableName, "t1")
	// Writeset should contain PK-based key
	require.Len(t, got.writeset, 1)
	expected := testWritesetHash("t1", sqltypes.MakeTrusted(querypb.Type_INT64, []byte("42")))
	assert.Equal(t, expected, got.writeset[0])
}

func TestScheduleItems_MissingTablePlanReturnsWritesetError(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	// No table plan for "t1" — writeset build should fail closed.
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{
				{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}},
			},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	assert.Contains(t, err.Error(), "missing table plan for t1")
}

func TestScheduleItems_FieldThenRowWithoutCachedPlanForcesGlobal(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	fieldEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: "t1",
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
			},
		},
		Timestamp: 100,
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{{
				After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}},
			}},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT}

	err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, fieldEvent, rowEvent, commitEvent}})
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	require.Len(t, got.payload.events, 2)
	assert.Equal(t, binlogdatapb.VEventType_FIELD, got.payload.events[0].Type)
	assert.Equal(t, binlogdatapb.VEventType_ROW, got.payload.events[1].Type)
	assert.Nil(t, got.writeset)
}

func TestScheduleItems_RowAfterPendingFieldRefreshForKnownTableForcesGlobal(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"customer": {
			TargetName: "customer",
			SendRule:   &binlogdatapb.Rule{Match: "customer", Filter: "select * from customer"},
		},
	}}

	fieldTxn := [][]*binlogdatapb.VEvent{{
		{
			Type:           binlogdatapb.VEventType_GTID,
			Gtid:           "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
			SequenceNumber: 5,
			CommitParent:   4,
		},
		{
			Type: binlogdatapb.VEventType_FIELD,
			FieldEvent: &binlogdatapb.FieldEvent{
				TableName: "customer",
				Fields: []*querypb.Field{
					{Name: "cid", Type: querypb.Type_INT64},
					{Name: "name", Type: querypb.Type_VARCHAR},
				},
			},
			Timestamp: 100,
		},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, fieldTxn))

	fieldReady, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	// The FIELD event replaces the table's plan, so it runs alone even without
	// a row for the table.
	assert.True(t, fieldReady.forceGlobal)
	require.Len(t, fieldReady.payload.events, 1)
	assert.Equal(t, binlogdatapb.VEventType_FIELD, fieldReady.payload.events[0].Type)

	rowTxn := [][]*binlogdatapb.VEvent{{
		{
			Type:           binlogdatapb.VEventType_GTID,
			Gtid:           "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6",
			SequenceNumber: 6,
			CommitParent:   5,
		},
		{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName: "customer",
				RowChanges: []*binlogdatapb.RowChange{{
					After: &querypb.Row{Values: []byte("1alice"), Lengths: []int64{1, 5}},
				}},
			},
			Timestamp: 101,
		},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, rowTxn))

	scheduler.mu.Lock()
	require.Equal(t, 1, scheduler.pendingCount)
	var queued *applyTxn
	for _, pending := range scheduler.pending {
		if pending != nil {
			queued = pending
			break
		}
	}
	scheduler.mu.Unlock()
	require.NotNil(t, queued)
	assert.True(t, queued.forceGlobal)
	require.Len(t, queued.payload.events, 1)
	assert.Equal(t, binlogdatapb.VEventType_ROW, queued.payload.events[0].Type)
	assert.Nil(t, queued.writeset)

	require.NoError(t, scheduler.markCommitted(fieldReady))
	ready, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.Same(t, queued, ready)
	require.NoError(t, scheduler.markCommitted(ready))
}

func TestScheduleItems_PartialRowImageFallsBackToSerializedApply(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields: []*querypb.Field{
			{Name: "a", Type: querypb.Type_INT64},
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "b", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{false, true, false},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "t1",
			RowChanges: []*binlogdatapb.RowChange{{
				After: &querypb.Row{Values: []byte("23"), Lengths: []int64{1, 1}},
				DataColumns: &binlogdatapb.RowChange_Bitmap{
					Count: 3,
					Cols:  []byte{0x06},
				},
			}},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	logs := logtest.Capture(t, slog.LevelInfo)
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	assert.Empty(t, got.writeset)

	// The serialization is logged with its reason, once for all transactions
	// that hit it within the interval.
	const msg = "Parallel apply: transactions will serialize, their writeset cannot be built"
	record := logs.Record(t, msg)
	assert.Equal(t, "partial row image on table t1: forcing serialization", record["reason"])

	scheduler.mu.Lock()
	assert.Zero(t, scheduler.pendingCount)
	assert.Equal(t, 1, scheduler.inflightGlobal)
	assert.Zero(t, scheduler.inflightMissingMeta)
	assert.Zero(t, scheduler.inflightCommitMeta)
	assert.Empty(t, scheduler.pending)
	assert.Empty(t, scheduler.inflightWriteset)
	scheduler.mu.Unlock()

	scheduleAgain := func(gtid string) {
		require.NoError(t, scheduler.markCommitted(got))
		next := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: gtid}
		require.NoError(t, vp.scheduleItems(ctx, scheduler, state,
			[][]*binlogdatapb.VEvent{{next, rowEvent, commitEvent}}))
		got, err = scheduler.nextReady(ctx)
		require.NoError(t, err)
		assert.True(t, got.forceGlobal)
	}
	scheduleAgain("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6")
	logs.Record(t, msg)
	reason := record["reason"].(string)
	state.writesetErrorsLoggedAt[reason] = state.writesetErrorsLoggedAt[reason].Add(
		-serializedTableLogInterval)
	scheduleAgain("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7")
	var count int
	for _, r := range logs.Records(t) {
		if r["msg"] == msg {
			count++
		}
	}
	assert.Equal(t, 2, count, "logged again once the interval has passed")
}

func TestScheduleItems_MissingFKColumnFallsBackToSerializedApply(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["child"] = &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true},
	}
	vp.tablePlansVersion.Store(1)
	vp.fkRefs = map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}
	vp.parentFKRefs = buildParentFKRefs(vp.fkRefs)

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "child",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 100},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	assert.Empty(t, got.writeset)

	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	assert.Zero(t, scheduler.pendingCount)
	assert.Equal(t, 1, scheduler.inflightGlobal)
	assert.Zero(t, scheduler.inflightMissingMeta)
	assert.Zero(t, scheduler.inflightCommitMeta)
	assert.Empty(t, scheduler.pending)
	assert.Empty(t, scheduler.inflightWriteset)
}

func TestScheduleItems_CommitMeta(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type:           binlogdatapb.VEventType_GTID,
		Gtid:           "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		SequenceNumber: 10,
		CommitParent:   9,
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.hasCommitMeta)
	assert.Equal(t, int64(10), got.sequenceNumber)
	assert.Equal(t, int64(9), got.commitParent)
}

func TestScheduleItems_DDLCommitOnlyPreservesCommitMetaFromGTID(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC

	gtidEvent := &binlogdatapb.VEvent{
		Type:           binlogdatapb.VEventType_GTID,
		Gtid:           "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		SequenceNumber: 10,
		CommitParent:   9,
	}
	ddlEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_DDL,
		Timestamp: 200,
	}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{gtidEvent, ddlEvent}}))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.payload.commitOnly)
	assert.True(t, got.hasCommitMeta)
	assert.Equal(t, int64(10), got.sequenceNumber)
	assert.Equal(t, int64(9), got.commitParent)
}

func TestScheduleItems_BatchingMixedCommitMetaStaysMissingMeta(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2
	state.maxBatchedCommits = 2

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	items := [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 100},
		{Type: binlogdatapb.VEventType_COMMIT},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6", SequenceNumber: 11, CommitParent: 10},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("2"), Lengths: []int64{1}}}},
		}, Timestamp: 200},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, items))

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.False(t, got.hasCommitMeta)
	assert.Zero(t, got.sequenceNumber)
	assert.Zero(t, got.commitParent)
	assert.Len(t, got.payload.events, 2)
	assert.NotNil(t, got.writeset)
	require.NoError(t, scheduler.markCommitted(got))
}

func TestScheduleItems_HeartbeatSetsMustSave(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.vr.workflowConfig.HeartbeatUpdateInterval = math.MaxInt

	vp.numAccumulatedHeartbeats = 1

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	// recordHeartbeat() calls vr.stats.RecordHeartbeat (no DB) then
	// mustUpdateHeartbeat() → false (numAccumulatedHeartbeats=0), so no DB call.
	_ = mockDB

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		},
		Timestamp: 100,
	}
	heartbeatEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_HEARTBEAT,
		Timestamp: 200,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}
	secondGTIDEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6",
	}
	secondRowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("2"), Lengths: []int64{1}}}},
		},
		Timestamp: 100,
	}

	// GTID, ROW, HEARTBEAT, COMMIT, then a second transaction. The heartbeat
	// arrives with accumulated events, so it forces the first COMMIT to
	// flush rather than batch with the second transaction ahead of it.
	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, heartbeatEvent, commitEvent, secondGTIDEvent, secondRowEvent, commitEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	scheduler.mu.Lock()
	pending := scheduler.pendingCount
	scheduler.mu.Unlock()
	require.Equal(t, 2, pending, "the heartbeat must stop the first COMMIT from batching into the second")
	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(1), got.order)
	assert.True(t, got.payload.mustSave)
	assert.Equal(t, []*binlogdatapb.VEvent{rowEvent}, got.payload.events)

	// A heartbeat ahead of an empty transaction's COMMIT does not stop the
	// stream: only the stop position does.
	rowsQueryEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_ROWS_QUERY,
		Statement: "update t1 set id = id where id = 3",
	}
	thirdGTIDEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7",
	}
	items = [][]*binlogdatapb.VEvent{{thirdGTIDEvent, rowsQueryEvent, heartbeatEvent, commitEvent}}
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, items))
	vp.serialMu.Lock()
	assert.Equal(t, commitEvent, vp.unsavedEvent)
	vp.serialMu.Unlock()
	assert.False(t, state.curMustSave)
}

// TestScheduleItems_BatchingSkipsFlushWhenAnotherCommitAhead tests that the
// transactions of one relay log fetch are merged into one, also on the tables
// of a foreign key: a commit for each of theirs would make the stream slower
// than the serial applier. The merged transaction keeps the foreign key's
// writeset keys, which order it against others on the parent or the child.
func TestScheduleItems_BatchingSkipsFlushWhenAnotherCommitAhead(t *testing.T) {
	fkRefs := map[string][]fkConstraintRef{
		"child": {{
			ParentTable:           "parent",
			ChildColumnNames:      []string{"ref"},
			ReferencedColumnNames: []string{"id"},
			DeleteRule:            "NO ACTION",
			UpdateRule:            "NO ACTION",
		}},
	}
	testCases := []struct {
		name   string
		table  string
		fkRefs map[string][]fkConstraintRef
		// wantKeys is the writeset size: one primary key value a row, and for
		// each child row the parent value it references.
		wantKeys int
	}{
		{name: "no foreign key", table: "child", wantKeys: 2},
		{name: "child of a foreign key", table: "child", fkRefs: fkRefs, wantKeys: 4},
		// The referenced column is the primary key, which hashes to one key.
		{name: "parent of a foreign key", table: "parent", fkRefs: fkRefs, wantKeys: 2},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			vp, _ := testVPlayer(t)
			ctx, cancel := context.WithTimeout(testCtx(t), 30*time.Second)
			defer cancel()
			scheduler := newApplyScheduler(ctx)
			// No lastFlushTime: the 500ms bound must not split the batch.
			state := &parallelScheduleState{lastHeartbeatRefresh: time.Now()}
			vp.tablePlans[tc.table] = &TablePlan{
				TargetName: tc.table,
				Fields: []*querypb.Field{
					{Name: "id", Type: querypb.Type_INT64},
					{Name: "ref", Type: querypb.Type_INT64},
				},
				PKIndices: []bool{true, false},
			}
			vp.tablePlansVersion.Store(1)
			vp.fkRefs = tc.fkRefs
			vp.parentFKRefs = buildParentFKRefs(tc.fkRefs)
			row := func(values string) *binlogdatapb.VEvent {
				change := &binlogdatapb.RowChange{
					After: &querypb.Row{Values: []byte(values), Lengths: []int64{1, 2}},
				}
				return &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_ROW,
					RowEvent: &binlogdatapb.RowEvent{
						TableName:  tc.table,
						RowChanges: []*binlogdatapb.RowChange{change},
					},
					Timestamp: 100,
				}
			}
			items := [][]*binlogdatapb.VEvent{{
				{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
				row("112"),
				{Type: binlogdatapb.VEventType_COMMIT},
				{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
				row("223"),
				{Type: binlogdatapb.VEventType_COMMIT},
			}}
			require.NoError(t, vp.scheduleItems(ctx, scheduler, state, items))

			got, err := scheduler.nextReady(ctx)
			require.NoError(t, err)
			assert.Len(t, got.payload.events, 2, "both transactions are merged")
			assert.False(t, got.forceGlobal)
			assert.Len(t, got.writeset, tc.wantKeys)
			assert.Equal(t, int64(1), vp.parallelOrder.Load(), "one transaction is scheduled")
		})
	}
}

func TestScheduleItems_StopPosSetsMustSave(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	// Set a stop position
	stopPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.stopPos = stopPos

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-10", // at or past stopPos
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		},
		Timestamp: 100,
	}
	commitEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COMMIT,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, commitEvent}}
	err = vp.scheduleItems(ctx, scheduler, state, items)
	require.ErrorIs(t, err, io.EOF)

	got, gerr := scheduler.nextReady(ctx)
	require.NoError(t, gerr)
	require.NotNil(t, got)
	assert.True(t, got.payload.mustSave)
}

func TestScheduleItems_StopPosStopsSchedulingLaterTransactionsInSameFetch(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	stopPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.stopPos = stopPos

	items := [][]*binlogdatapb.VEvent{
		{
			{Type: binlogdatapb.VEventType_GTID, Gtid: replication.EncodePosition(stopPos)},
			{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
				TableName:  "t1",
				RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
			}, Timestamp: 100},
			{Type: binlogdatapb.VEventType_COMMIT},
		},
		{
			{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
			{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
				TableName:  "t1",
				RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("2"), Lengths: []int64{1}}}},
			}, Timestamp: 200},
			{Type: binlogdatapb.VEventType_COMMIT},
		},
	}

	err = vp.scheduleItems(ctx, scheduler, state, items)
	require.ErrorIs(t, err, io.EOF)

	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	assert.Equal(t, 1, scheduler.pendingCount)
}

func TestScheduleItems_HeartbeatUpdatesLag(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.vr.workflowConfig.HeartbeatUpdateInterval = math.MaxInt

	vp.numAccumulatedHeartbeats = 1

	// Before any timestamp is known, a fetch with no events can't estimate
	// the lag, and leaves it alone.
	vp.vr.stats.ReplicationLagSeconds.Store(0)
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, nil))
	assert.Zero(t, vp.vr.stats.ReplicationLagSeconds.Load())

	hbEvent := &binlogdatapb.VEvent{
		Type:        binlogdatapb.VEventType_HEARTBEAT,
		Timestamp:   100,
		CurrentTime: time.Now().UnixNano(),
	}

	items := [][]*binlogdatapb.VEvent{{hbEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	assert.Equal(t, int64(100*1e9), vp.loadLagSnapshot().timestampNs)
	assert.Equal(t, 2, vp.numAccumulatedHeartbeats)

	// While an older transaction is uncommitted, a heartbeat leaves the lag
	// alone: its own timestamp would report about zero lag until that
	// transaction's commit reported an older one. First, events accumulated
	// for a transaction that is not scheduled yet.
	rowEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW}
	state.curEvents = append(state.curEvents, rowEvent)
	hbEvent = &binlogdatapb.VEvent{
		Type:        binlogdatapb.VEventType_HEARTBEAT,
		Timestamp:   200,
		CurrentTime: time.Now().UnixNano(),
	}
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{hbEvent}}))
	assert.Equal(t, int64(100*1e9), vp.loadLagSnapshot().timestampNs)

	// Then a scheduled transaction that is not committed yet.
	state.curEvents = nil
	commitEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 150}
	require.NoError(t, vp.enqueueCommitOnly(ctx, scheduler, commitEvent, true, true, 0, 0, false))
	hbEvent = &binlogdatapb.VEvent{
		Type:        binlogdatapb.VEventType_HEARTBEAT,
		Timestamp:   300,
		CurrentTime: time.Now().UnixNano(),
	}
	vp.vr.stats.ReplicationLagSeconds.Store(0)
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{hbEvent}}))
	assert.Equal(t, int64(100*1e9), vp.loadLagSnapshot().timestampNs)
	// The lag is estimated from the last known timestamp instead, the first
	// heartbeat's, 100 seconds after the epoch, so it keeps growing.
	assert.Greater(t, vp.vr.stats.ReplicationLagSeconds.Load(), int64(time.Hour/time.Second))
	// Nor do the events of a newer transaction still arriving.
	now := time.Now()
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_BEGIN, Timestamp: 400, CurrentTime: now.UnixNano()},
		{
			Type: binlogdatapb.VEventType_ROW, Timestamp: 400, CurrentTime: now.UnixNano(),
			RowEvent: &binlogdatapb.RowEvent{TableName: "t1"},
		},
	}}))
	require.NotEmpty(t, state.curEvents)
	assert.Equal(t, int64(100*1e9), vp.loadLagSnapshot().timestampNs)
	// But a fetch with no events estimates the lag from the last known
	// timestamp, the first heartbeat's, 100 seconds after the epoch.
	vp.vr.stats.ReplicationLagSeconds.Store(0)
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, nil))
	assert.Greater(t, vp.vr.stats.ReplicationLagSeconds.Load(), int64(time.Hour/time.Second))

	// With nothing uncommitted, a transaction still arriving reports the
	// lag of its own events, here a minute old.
	scheduler = newApplyScheduler(ctx)
	state = &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.stats.ReplicationLagSeconds.Store(0)
	minuteAgo := now.Add(-time.Minute).Unix()
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_BEGIN, Timestamp: minuteAgo, CurrentTime: now.UnixNano()},
		{
			Type: binlogdatapb.VEventType_ROW, Timestamp: minuteAgo, CurrentTime: now.UnixNano(),
			RowEvent: &binlogdatapb.RowEvent{TableName: "t1"},
		},
	}}))
	require.NotEmpty(t, state.curEvents)
	assert.GreaterOrEqual(t, vp.vr.stats.ReplicationLagSeconds.Load(), int64(59))

	// A fetch that returns no events, while the transaction is still
	// arriving, estimates the lag from that transaction's events, so it
	// keeps growing while the source is silent.
	vp.vr.stats.ReplicationLagSeconds.Store(0)
	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, nil))
	assert.GreaterOrEqual(t, vp.vr.stats.ReplicationLagSeconds.Load(), int64(59))
}

func TestScheduleItems_ThrottledHeartbeatEstimatesLag(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.vr.workflowConfig.HeartbeatUpdateInterval = math.MaxInt
	vp.vr.throttleUpdatesRateLimiter = timer.NewRateLimiter(time.Second)
	t.Cleanup(vp.vr.throttleUpdatesRateLimiter.Stop)

	vp.numAccumulatedHeartbeats = 1

	// Set last known timestamp so estimateLag works
	vp.storeLagSnapshot(time.Now().Add(-5*time.Second).UnixNano(), 0)

	// updateTimeThrottled calls dbClient.ExecuteFetch
	mockDB.AddInvariant("update _vt.vreplication set", &sqltypes.Result{})

	hbEvent := &binlogdatapb.VEvent{
		Type:            binlogdatapb.VEventType_HEARTBEAT,
		Timestamp:       100,
		CurrentTime:     time.Now().UnixNano(),
		Throttled:       true,
		ThrottledReason: "test",
	}

	items := [][]*binlogdatapb.VEvent{{hbEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	// Lag should be estimated (non-zero)
	lag := vp.vr.stats.ReplicationLagSeconds.Load()
	assert.GreaterOrEqual(t, lag, int64(4))
}

func BenchmarkScheduleItems_WritesetFKResolutionForRepeatedTable(b *testing.B) {
	const (
		tableCount = 256
		txnCount   = 32
	)

	ctx := context.Background()
	vp, _ := testVPlayer(&testing.T{})
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	fkRefs := make(map[string][]fkConstraintRef, tableCount)
	for i := range tableCount {
		parentTable := fmt.Sprintf("parent%d", i)
		childTable := fmt.Sprintf("child%d", i)
		vp.tablePlans[parentTable] = &TablePlan{
			TargetName: parentTable,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
			},
			PKIndices: []bool{true},
		}
		vp.tablePlans[childTable] = &TablePlan{
			TargetName: childTable,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
				{Name: "parent_id", Type: querypb.Type_INT64},
			},
			PKIndices: []bool{true, false},
		}
		fkRefs[childTable] = []fkConstraintRef{{
			ParentTable:           parentTable,
			ChildColumnNames:      []string{"parent_id"},
			ReferencedColumnNames: []string{"id"},
		}}
	}
	vp.tablePlansVersion.Store(1)
	vp.fkRefs = fkRefs
	vp.parentFKRefs = buildParentFKRefs(fkRefs)

	items := make([][]*binlogdatapb.VEvent, 1)
	batch := make([]*binlogdatapb.VEvent, 0, txnCount*3)
	for range txnCount {
		batch = append(batch,
			&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
			&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
				TableName: "child0",
				RowChanges: []*binlogdatapb.RowChange{{
					After: &querypb.Row{Values: []byte("11"), Lengths: []int64{1, 1}},
				}},
			}},
			&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT},
		)
	}
	items[0] = batch

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		scheduler := newApplyScheduler(ctx)
		state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
		if err := vp.scheduleItems(ctx, scheduler, state, items); err != nil {
			b.Fatal(err)
		}
		_ = scheduler.close()
	}
}

// ---------- commitLoop tests ----------

func TestCommitLoop_InOrderCommit(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	// commitLoop calls commitTxn → updatePos → vp.query/commit on each txn.
	// For commitOnly+updatePosOnly, it calls vp.updatePos which calls
	// vp.query (binlogplayer.GenerateUpdatePos).
	// We mock the DB to accept any update/commit.
	mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	commitCh := make(chan *applyTxn, 3)

	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")

	// Send 3 transactions in order
	for i := int64(1); i <= 3; i++ {
		txn := &applyTxn{
			order: i,
			payload: &applyTxnPayload{
				pos:                pos1,
				timestamp:          100 * i,
				commitOnly:         true,
				updatePosOnly:      true,
				lastEventTimestamp: 100 * i,
			},
			done: make(chan struct{}),
		}
		commitCh <- txn
	}
	close(commitCh)

	err := vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)
}

func TestCommitLoop_OutOfOrderReordering(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	commitCh := make(chan *applyTxn, 3)

	// Each txn records its position write through its own query closure.
	// commitLoop is single-goroutine, so plain slices are safe here.
	var committedOrders []int64
	var committedSQL []string
	makeTxn := func(order int64) *applyTxn {
		pos, err := replication.DecodePosition(fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", 4+order))
		require.NoError(t, err)
		return &applyTxn{
			order: order,
			payload: &applyTxnPayload{
				pos:                pos,
				timestamp:          100 * order,
				commitOnly:         true,
				updatePosOnly:      true,
				lastEventTimestamp: 100 * order,
				query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
					committedOrders = append(committedOrders, order)
					committedSQL = append(committedSQL, sql)
					return &sqltypes.Result{}, nil
				},
			},
			done: make(chan struct{}),
		}
	}

	// Send transactions out of order: 2, 1, 3
	for _, order := range []int64{2, 1, 3} {
		commitCh <- makeTxn(order)
	}
	close(commitCh)

	err := vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)

	// The position writes must happen in strict order despite arrival order,
	// and each write must carry its own txn's position.
	require.Equal(t, []int64{1, 2, 3}, committedOrders)
	require.Len(t, committedSQL, 3)
	assert.Contains(t, committedSQL[0], ":1-5")
	assert.Contains(t, committedSQL[1], ":1-6")
	assert.Contains(t, committedSQL[2], ":1-7")

	scheduler.mu.Lock()
	lastCommittedOrder := scheduler.lastCommittedOrder
	scheduler.mu.Unlock()
	assert.Equal(t, int64(3), lastCommittedOrder)
}

// TestCommitLoop_ZeroOrderIsRejected pins the invariant that every txn
// reaching commitLoop must carry a positive order. All production enqueue
// paths use parallelOrder.Add(1) (>= 1), so an order==0 txn indicates a
// regression that would silently bypass strict commit ordering — and silently
// regress the monotonic position invariant on _vt.vreplication.pos. Fail
// fast so the workflow restarts cleanly instead of corrupting position state.
func TestCommitLoop_ZeroOrderIsRejected(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	commitCh := make(chan *applyTxn, 1)

	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")

	txn := &applyTxn{
		order: 0,
		payload: &applyTxnPayload{
			pos:                pos1,
			timestamp:          100,
			commitOnly:         true,
			updatePosOnly:      true,
			lastEventTimestamp: 100,
		},
		done: make(chan struct{}),
	}
	commitCh <- txn
	close(commitCh)

	err := vp.commitLoop(ctx, scheduler, commitCh)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parallel apply commit txn missing order")
}

func TestCommitLoop_PendingLeftover(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	commitCh := make(chan *applyTxn, 2)
	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")

	// Send order 3 and 1, but no order 2 → should error about missing order
	for _, order := range []int64{3, 1} {
		txn := &applyTxn{
			order: order,
			payload: &applyTxnPayload{
				pos:                pos1,
				timestamp:          100,
				commitOnly:         true,
				updatePosOnly:      true,
				lastEventTimestamp: 100,
			},
			done: make(chan struct{}),
		}
		commitCh <- txn
	}
	close(commitCh)

	err := vp.commitLoop(ctx, scheduler, commitCh)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parallel apply commit missing order")
}

func TestCommitLoop_MarksCommittedOnScheduler(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	commitCh := make(chan *applyTxn, 1)
	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")

	txn := &applyTxn{
		order:          1,
		sequenceNumber: 7,
		hasCommitMeta:  true,
		payload: &applyTxnPayload{
			pos:                pos1,
			timestamp:          100,
			commitOnly:         true,
			updatePosOnly:      true,
			lastEventTimestamp: 100,
		},
		done: make(chan struct{}),
	}
	commitCh <- txn
	close(commitCh)

	err := vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)

	scheduler.mu.Lock()
	assert.Equal(t, int64(1), scheduler.lastCommittedOrder)
	scheduler.mu.Unlock()

	// lastCommittedOrder should be 1
	scheduler.mu.Lock()
	assert.Equal(t, int64(1), scheduler.lastCommittedOrder)
	scheduler.mu.Unlock()
}

func TestCommitLoop_UpdatesLag(t *testing.T) {
	vp, mockDB := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	commitCh := make(chan *applyTxn, 1)
	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")

	now := time.Now()
	txn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:                  pos1,
			timestamp:            100,
			commitOnly:           true,
			updatePosOnly:        true,
			lastEventTimestamp:   now.Add(-3 * time.Second).Unix(),
			lastEventCurrentTime: now.UnixNano(),
		},
		done: make(chan struct{}),
	}
	commitCh <- txn
	close(commitCh)

	err := vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)

	// Lag should be approximately 3 seconds
	lag := vp.vr.stats.ReplicationLagSeconds.Load()
	assert.GreaterOrEqual(t, lag, int64(2))
	assert.LessOrEqual(t, lag, int64(5))
}

func TestCommitLoop_UpdatePosOnlyKeepsLaterUnsavedEvent(t *testing.T) {
	// The scheduleLoop can record a later empty transaction as the unsaved
	// event while an earlier position save waits in the commitLoop. Saving
	// the earlier position must neither forget the later event nor refresh
	// the idle timer behind it, or an idle stream keeps its saved position
	// at the earlier one. That holds for every commit-only save, including
	// the ones an OTHER event or an ignored DDL makes.
	tests := []struct {
		name    string
		payload func(pos replication.Position) *applyTxnPayload
	}{
		{
			name: "position-only save",
			payload: func(pos replication.Position) *applyTxnPayload {
				return &applyTxnPayload{pos: pos, timestamp: 100, commitOnly: true, updatePosOnly: true}
			},
		},
		{
			name: "OTHER event",
			payload: func(pos replication.Position) *applyTxnPayload {
				return &applyTxnPayload{
					pos: pos, timestamp: 100, commitOnly: true, mustSave: true,
					events: []*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_OTHER, Timestamp: 100}},
				}
			},
		},
		{
			name: "ignored DDL",
			payload: func(pos replication.Position) *applyTxnPayload {
				return &applyTxnPayload{
					pos: pos, timestamp: 100, commitOnly: true,
					events: []*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_DDL, Statement: "alter table t1 add column c int", Timestamp: 100}},
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testCtx(t)
			vp, mockDB := testVPlayer(t)
			scheduler := newApplyScheduler(ctx)

			mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
			mockDB.AddInvariant("commit", &sqltypes.Result{})
			mockDB.AddInvariant("begin", &sqltypes.Result{})

			pos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
			require.NoError(t, err)

			laterPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6")
			require.NoError(t, err)
			laterUnsaved := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 200}
			lastSaved := time.Now().Add(-time.Minute)
			vp.serialMu.Lock()
			// The scheduleLoop has already moved the position on to the
			// later empty transaction.
			vp.pos = laterPos
			vp.unsavedEvent = laterUnsaved
			vp.timeLastSaved = lastSaved
			vp.serialMu.Unlock()

			commitCh := make(chan *applyTxn, 1)
			commitCh <- &applyTxn{order: 1, payload: tc.payload(pos), done: make(chan struct{})}
			close(commitCh)

			err = vp.commitLoop(ctx, scheduler, commitCh)
			require.NoError(t, err)

			vp.serialMu.Lock()
			defer vp.serialMu.Unlock()
			require.Same(t, laterUnsaved, vp.unsavedEvent)
			require.Equal(t, lastSaved, vp.timeLastSaved)
		})
	}
}

func TestCommitLoop_UpdatePosOnlyDoesNotRefreshIdleTimerBehindLaterUnsavedEvent(t *testing.T) {
	ctx := testCtx(t)
	vp, mockDB := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	committedPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	laterPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-9")
	require.NoError(t, err)

	laterUnsaved := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 200}
	oldSavedAt := time.Now().Add(-2 * idleTimeout)
	vp.serialMu.Lock()
	vp.pos = laterPos
	vp.unsavedEvent = laterUnsaved
	vp.timeLastSaved = oldSavedAt
	vp.serialMu.Unlock()

	commitCh := make(chan *applyTxn, 1)
	commitCh <- &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:           committedPos,
			timestamp:     100,
			commitOnly:    true,
			updatePosOnly: true,
		},
		done: make(chan struct{}),
	}
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)

	vp.serialMu.Lock()
	defer vp.serialMu.Unlock()
	require.Same(t, laterUnsaved, vp.unsavedEvent)
	assert.Equal(t, laterPos, vp.pos)
	assert.Equal(t, oldSavedAt, vp.timeLastSaved)
}

func TestCommitLoop_UpdatePosOnlyWithoutTimestampRefreshesHeartbeat(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	recording := &recordingDBClient{}
	mainClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.vr.dbClient = mainClient
	vp.dbClient = mainClient
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return mainClient.Execute(sql)
	}
	vp.commit = mainClient.Commit

	pos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)

	commitCh := make(chan *applyTxn, 1)
	commitCh <- &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:           pos,
			timestamp:     0,
			commitOnly:    true,
			updatePosOnly: true,
		},
		done: make(chan struct{}),
	}
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)

	require.Len(t, recording.queries, 2)
	assert.Contains(t, recording.queries[0], "update _vt.vreplication set pos=")
	assert.NotContains(t, recording.queries[0], "transaction_timestamp=")
	assert.Contains(t, recording.queries[1], "time_heartbeat=")
	assert.False(t, vp.committed, "a position alone is no progress")
}

func TestCommitLoop_WorkerCommitDoesNotRefreshIdleTimerBehindLaterUnsavedEvent(t *testing.T) {
	ctx := testCtx(t)
	vp, mockDB := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	committedPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	laterPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-9")
	require.NoError(t, err)

	workerClient := newVDBClient(&recordingDBClient{}, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	require.NoError(t, workerClient.Begin())
	t.Cleanup(func() {
		_ = workerClient.Rollback()
	})

	laterUnsaved := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 200}
	oldSavedAt := time.Now().Add(-2 * idleTimeout)
	vp.serialMu.Lock()
	vp.pos = laterPos
	vp.unsavedEvent = laterUnsaved
	vp.timeLastSaved = oldSavedAt
	vp.serialMu.Unlock()

	doneCh := make(chan struct{}, 1)
	commitCh := make(chan *applyTxn, 1)
	commitCh <- &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:       committedPos,
			timestamp: 100,
			query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				return workerClient.Execute(sql)
			},
			commit: workerClient.Commit,
			client: workerClient,
		},
		done: doneCh,
	}
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)

	select {
	case <-doneCh:
	default:
		t.Fatal("worker done was not signaled")
	}

	vp.serialMu.Lock()
	defer vp.serialMu.Unlock()
	require.Same(t, laterUnsaved, vp.unsavedEvent)
	assert.Equal(t, laterPos, vp.pos)
	assert.Equal(t, oldSavedAt, vp.timeLastSaved)
}

func TestCommitLoop_CommitOnlyAppliesEvent(t *testing.T) {
	ctx := testCtx(t)
	vp, mockDB := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})
	mockDB.AddInvariant("insert", &sqltypes.Result{})

	commitCh := make(chan *applyTxn, 1)
	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")

	heartbeatEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_HEARTBEAT,
		Timestamp: 100,
	}

	txn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:                pos1,
			timestamp:          100,
			commitOnly:         true,
			updatePosOnly:      false,
			mustSave:           true,
			events:             []*binlogdatapb.VEvent{heartbeatEvent},
			lastEventTimestamp: 100,
		},
		done: make(chan struct{}),
	}
	commitCh <- txn
	close(commitCh)

	err := vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)
}

func TestCommitLoop_UpdatePosOnlyStopPosReached(t *testing.T) {
	ctx := testCtx(t)
	vp, mockDB := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	stopPos, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	vp.stopPos = stopPos

	commitCh := make(chan *applyTxn, 1)
	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")

	txn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:                pos1,
			timestamp:          100,
			commitOnly:         true,
			updatePosOnly:      true,
			mustSave:           true,
			lastEventTimestamp: 100,
		},
		done: make(chan struct{}),
	}
	commitCh <- txn
	close(commitCh)

	err := vp.commitLoop(ctx, scheduler, commitCh)
	require.ErrorIs(t, err, io.EOF)
}

func TestCommitLoop_UpdatePosOnlyStopPosStateFailureKeepsTransactionOpen(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	stopPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.stopPos = stopPos
	vp.saveStop = true

	stateErr := errors.New("set state failed")
	mainClient := newVDBClient(&failingDBClient{failOnQuery: map[string]error{
		"update _vt.vreplication set state=": stateErr,
	}}, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	t.Cleanup(func() {
		_ = mainClient.Rollback()
	})
	vp.vr.dbClient = mainClient
	vp.dbClient = mainClient
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return mainClient.Execute(sql)
	}
	vp.commit = mainClient.Commit

	commitCh := make(chan *applyTxn, 1)
	commitCh <- &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:                stopPos,
			timestamp:          100,
			commitOnly:         true,
			updatePosOnly:      true,
			mustSave:           true,
			lastEventTimestamp: 100,
		},
		done: make(chan struct{}),
	}
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.ErrorContains(t, err, stateErr.Error())
	assert.True(t, mainClient.InTransaction)
	assert.Contains(t, mainClient.queries, "begin")

	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	assert.Zero(t, scheduler.lastCommittedOrder)
	assert.Zero(t, scheduler.inflightGlobal)
	assert.Zero(t, scheduler.inflightMissingMeta)
	assert.Zero(t, scheduler.inflightCommitMeta)
}

func TestCommitLoop_WorkerStopPosStateFailureDoesNotCommit(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	stopPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.stopPos = stopPos
	vp.saveStop = true

	stateErr := errors.New("set state failed")
	vp.vr.dbClient = newVDBClient(&failingDBClient{failOnQuery: map[string]error{
		"update _vt.vreplication set state=": stateErr,
	}}, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)

	workerClient := newVDBClient(&failingDBClient{failOnQuery: map[string]error{
		"update _vt.vreplication set state=": stateErr,
	}}, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	require.NoError(t, workerClient.Begin())
	t.Cleanup(func() {
		_ = workerClient.Rollback()
	})

	doneCh := make(chan struct{}, 1)
	txn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:       stopPos,
			timestamp: 100,
			query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				return workerClient.Execute(sql)
			},
			commit:             workerClient.Commit,
			client:             workerClient,
			lastEventTimestamp: 100,
		},
		done: doneCh,
	}

	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.ErrorContains(t, err, stateErr.Error())
	assert.True(t, workerClient.InTransaction)
	assert.NotContains(t, workerClient.queries, "commit")
	select {
	case <-doneCh:
		t.Fatal("worker done signaled before stop-state update succeeded")
	default:
	}

	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	assert.Zero(t, scheduler.lastCommittedOrder)
	assert.Zero(t, scheduler.inflightGlobal)
	assert.Zero(t, scheduler.inflightMissingMeta)
	assert.Zero(t, scheduler.inflightCommitMeta)
}

// TestCommitLoop_ReapplyFailureIsWrapped checks that when the commitLoop
// cannot apply an aborted transaction again, the error is counted and wrapped
// like an error from the serial applier.
func TestCommitLoop_ReapplyFailureIsWrapped(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	pos1, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	// The client recorded no transaction, so there is nothing to replay.
	commitCh := make(chan *applyTxn, 1)
	commitCh <- &applyTxn{order: 1, done: make(chan struct{}, 1), payload: &applyTxnPayload{
		pos:     pos1,
		client:  newVDBClient(&recordingDBClient{}, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems),
		aborted: true,
	}}
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.ErrorContains(t, err, "error applying event while processing position 3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5: failed to apply transaction 1 again after a lock wait rolled it back: no transaction to replay")
	assert.Equal(t, map[string]int64{"Apply": 1}, vp.vr.stats.ErrorCounts.Counts())
}

// TestCommitLoop_WorkerPosUpdateFailureDoesNotCommit pins the failure path
// where the position update on the worker's connection fails: the commitLoop
// must return the error without committing the worker's transaction, without
// signaling the worker's done channel (the connection is in an unknown state
// and must not be reused), and without advancing the scheduler.
func TestCommitLoop_WorkerPosUpdateFailureDoesNotCommit(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	posErr := errors.New("pos update failed")
	workerClient := newVDBClient(&failingDBClient{failOnQuery: map[string]error{
		"update _vt.vreplication set pos=": posErr,
	}}, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	require.NoError(t, workerClient.Begin())
	t.Cleanup(func() {
		_ = workerClient.Rollback()
	})

	pos1, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)

	doneCh := make(chan struct{}, 1)
	txn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:       pos1,
			timestamp: 100,
			query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				return workerClient.Execute(sql)
			},
			commit:             workerClient.Commit,
			client:             workerClient,
			lastEventTimestamp: 100,
		},
		done: doneCh,
	}

	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.ErrorContains(t, err, posErr.Error())
	// Like the serial applier's, the error names the position and is
	// counted under Apply.
	assert.True(t, strings.HasPrefix(err.Error(), "error applying event while processing position 3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5: "), err.Error())
	assert.Equal(t, map[string]int64{"Apply": 1}, vp.vr.stats.ErrorCounts.Counts())
	assert.True(t, workerClient.InTransaction)
	assert.NotContains(t, workerClient.queries, "commit")
	select {
	case <-doneCh:
		require.Fail(t, "worker done signaled after failed position update")
	default:
	}

	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	assert.Zero(t, scheduler.lastCommittedOrder)
	assert.Zero(t, scheduler.inflightGlobal)
	assert.Zero(t, scheduler.inflightMissingMeta)
	assert.Zero(t, scheduler.inflightCommitMeta)
}

// TestCommitLoop_WorkerCommitFailureKeepsTransactionOpen pins the failure
// path where the position update succeeds but the COMMIT itself fails: the
// commitLoop must return the error, the vdbClient must still consider the
// transaction open (a failed COMMIT leaves the server-side state unknown),
// the worker must not be signaled to reuse the connection, and the scheduler
// must not record the txn as committed.
func TestCommitLoop_WorkerCommitFailureKeepsTransactionOpen(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	commitErr := errors.New("commit failed")
	workerClient := newVDBClient(&failingCommitDBClient{commitErr: commitErr}, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	require.NoError(t, workerClient.Begin())
	t.Cleanup(func() {
		_ = workerClient.Rollback()
	})

	pos1, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)

	doneCh := make(chan struct{}, 1)
	txn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:       pos1,
			timestamp: 100,
			query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				return workerClient.Execute(sql)
			},
			commit:             workerClient.Commit,
			client:             workerClient,
			lastEventTimestamp: 100,
		},
		done: doneCh,
	}

	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.ErrorContains(t, err, commitErr.Error())
	assert.True(t, workerClient.InTransaction)
	select {
	case <-doneCh:
		require.Fail(t, "worker done signaled after failed commit")
	default:
	}

	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	assert.Zero(t, scheduler.lastCommittedOrder)
	assert.Zero(t, scheduler.inflightGlobal)
	assert.Zero(t, scheduler.inflightMissingMeta)
	assert.Zero(t, scheduler.inflightCommitMeta)
}

func TestCommitLoop_CommitOnlyEOFStillMarksCommitted(t *testing.T) {
	ctx := testCtx(t)
	vp, mockDB := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	mockDB.AddInvariant("update _vt.vreplication set state=", &sqltypes.Result{})
	mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
	mockDB.AddInvariant("commit", &sqltypes.Result{})
	mockDB.AddInvariant("begin", &sqltypes.Result{})

	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_STOP

	pos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.pos = pos
	vp.stopPos = pos

	txn := &applyTxn{
		order:          1,
		forceGlobal:    true,
		hasCommitMeta:  true,
		sequenceNumber: 7,
		payload: &applyTxnPayload{
			pos:           pos,
			timestamp:     100,
			commitOnly:    true,
			updatePosOnly: false,
			events: []*binlogdatapb.VEvent{{
				Type:      binlogdatapb.VEventType_DDL,
				Statement: "alter table t1 add column c1 int",
				Timestamp: 100,
			}},
			lastEventTimestamp: 100,
		},
		done: make(chan struct{}),
	}
	require.NoError(t, scheduler.enqueue(txn))

	ready, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.Same(t, txn, ready)

	commitCh := make(chan *applyTxn, 1)
	commitCh <- ready
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.ErrorIs(t, err, io.EOF)
	assert.False(t, vp.committed, "a DDL that isn't executed is no progress")

	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	assert.Equal(t, int64(1), scheduler.lastCommittedOrder)
	assert.Zero(t, scheduler.inflightGlobal)
	assert.Zero(t, scheduler.inflightMissingMeta)
	assert.Zero(t, scheduler.inflightCommitMeta)
}

func TestCommitLoop_EXECIGNOREIdempotentDropForeignKeyRefreshesFKAndTriggerMetadata(t *testing.T) {
	ctx := testCtx(t)
	vp, mockDB := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC_IGNORE
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}

	oldFKRefs := map[string][]fkConstraintRef{
		"child": {{ParentTable: "parent", ChildColumnNames: []string{"parent_id"}, ReferencedColumnNames: []string{"id"}}},
	}
	vp.fkRefs = oldFKRefs
	vp.parentFKRefs = buildParentFKRefs(oldFKRefs)

	mockDB.RemoveInvariant("information_schema.key_column_usage")
	mockDB.ExpectRequestRE("update _vt\\.vreplication set pos='MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5', time_updated=.*", &sqltypes.Result{}, nil)
	mockDB.ExpectRequestRE(
		"SELECT kcu\\.TABLE_NAME, kcu\\.CONSTRAINT_NAME, kcu\\.COLUMN_NAME, kcu\\.REFERENCED_TABLE_NAME, kcu\\.REFERENCED_COLUMN_NAME, .* FROM information_schema\\.KEY_COLUMN_USAGE kcu JOIN information_schema\\.COLUMNS child_cols .* JOIN information_schema\\.COLUMNS parent_cols .* WHERE kcu\\.TABLE_SCHEMA = 'db' AND kcu\\.REFERENCED_TABLE_NAME IS NOT NULL ORDER BY kcu\\.TABLE_NAME, kcu\\.CONSTRAINT_NAME, kcu\\.ORDINAL_POSITION",
		&sqltypes.Result{},
		nil,
	)
	// The refresh reads the triggers too.
	vp.vr.mysqld = &stubMysqld{triggers: sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("EVENT_OBJECT_TABLE|names", "varchar|varchar"), "parent|parent_ad")}
	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		if sql == "alter table child drop foreign key fk_child_parent" {
			return nil, sqlerror.NewSQLErrorf(sqlerror.ERCantDropFieldOrKey, sqlerror.SSBadFieldError, "Can't DROP 'fk_child_parent'; check that column/key exists")
		}
		return vp.vr.dbClient.Execute(sql)
	}

	pos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)

	txn := &applyTxn{
		order:       1,
		forceGlobal: true,
		payload: &applyTxnPayload{
			pos:           pos,
			timestamp:     100,
			commitOnly:    true,
			updatePosOnly: false,
			events: []*binlogdatapb.VEvent{{
				Type:      binlogdatapb.VEventType_DDL,
				Statement: "alter table child drop foreign key fk_child_parent",
				Timestamp: 100,
			}},
			lastEventTimestamp: 100,
		},
		done: make(chan struct{}),
	}

	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)
	assert.True(t, vp.committed, "the next run starts after the DDL")
	assert.Nil(t, vp.fkRefs)
	assert.Nil(t, vp.parentFKRefs)
	assert.Equal(t, map[string]string{"parent": writesetReasonTriggers + "parent_ad"}, vp.cascadeUnsafeTables)
	mockDB.Wait()

	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.tablePlans["child"] = &TablePlan{
		TargetName: "child",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "parent_id", Type: querypb.Type_INT64},
		},
		PKIndices: []bool{true, false},
	}
	vp.tablePlansVersion.Store(1)

	items := [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "child",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("112"), Lengths: []int64{1, 2}}}},
		}, Timestamp: 200},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}

	require.NoError(t, vp.scheduleItems(ctx, scheduler, state, items))
	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.Len(t, got.payload.events, 1)
	assert.False(t, got.forceGlobal)
}

// TestCommitLoop_DDLMetadataRefreshError checks that the commitLoop fails when
// it cannot read the foreign keys and triggers again after a DDL, and that a
// read that ends because the stream stops is not reported as such a failure:
// the stream would show it as its error.
func TestCommitLoop_DDLMetadataRefreshError(t *testing.T) {
	for _, stopped := range []bool{false, true} {
		t.Run(fmt.Sprintf("stopped=%v", stopped), func(t *testing.T) {
			ctx, cancel := context.WithCancel(testCtx(t))
			defer cancel()
			vp, mockDB := testVPlayer(t)
			vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
			vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
			mockDB.AddInvariant("information_schema.key_column_usage", &sqltypes.Result{})
			mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
			mysqld := &stubMysqld{triggersErr: assert.AnError}
			if stopped {
				mysqld.onTriggers = cancel
			}
			vp.vr.mysqld = mysqld

			commitCh := make(chan *applyTxn, 1)
			commitCh <- &applyTxn{order: 1, forceGlobal: true, payload: &applyTxnPayload{
				timestamp:  100,
				commitOnly: true,
				events: []*binlogdatapb.VEvent{{
					Type:      binlogdatapb.VEventType_DDL,
					Statement: "alter table t1 add column c int",
					Timestamp: 100,
				}},
			}}
			close(commitCh)

			err := vp.commitLoop(ctx, newApplyScheduler(ctx), commitCh)
			// The next run starts after the DDL, even if it took so long that it
			// stalled the stream.
			assert.True(t, vp.committed)
			if stopped {
				require.ErrorIs(t, err, context.Canceled)
				return
			}
			require.ErrorContains(t, err, "failed to refresh FK and trigger metadata after DDL")
		})
	}

	// EXEC_IGNORE goes on after a DDL that failed, however long it took. A unique
	// key makes the applier read the target's schema first, which fails here, as it
	// does when the stream has stopped by then.
	t.Run("EXEC_IGNORE, schema read fails", func(t *testing.T) {
		ctx := testCtx(t)
		vp, mockDB := testVPlayer(t)
		vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC_IGNORE
		vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
		setIDValPlan(t, vp)
		mockDB.AddInvariant("update _vt.vreplication set pos=", &sqltypes.Result{})
		vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
			if strings.HasPrefix(sql, "alter table") {
				return nil, sqlerror.NewSQLError(sqlerror.ERDupEntry, sqlerror.SSConstraintViolation, "Duplicate entry")
			}
			return vp.vr.dbClient.Execute(sql)
		}

		commitCh := make(chan *applyTxn, 1)
		commitCh <- &applyTxn{order: 1, forceGlobal: true, payload: &applyTxnPayload{
			timestamp:  100,
			commitOnly: true,
			events: []*binlogdatapb.VEvent{{
				Type:      binlogdatapb.VEventType_DDL,
				Statement: "alter table t1 add unique key uk_val(val)",
				Timestamp: 100,
			}},
		}}
		close(commitCh)

		err := vp.commitLoop(ctx, newApplyScheduler(ctx), commitCh)
		require.ErrorContains(t, err, "failed to inspect EXEC_IGNORE DDL target schema")
		assert.True(t, vp.committed)
	})
}

func TestCommitLoop_EXECIGNOREIdempotentAddUniqueIndexInvalidatesUniqueSecondaryCache(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC_IGNORE
	vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	tableName := "parallel_apply_execignore_idempotent_add_unique_idx"
	qualifiedTableName := vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, email varchar(128) not null, primary key(id), unique key uk_email(email))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	realDB := &realDBClient{nolog: true}
	require.NoError(t, realDB.Connect())
	t.Cleanup(realDB.Close)

	vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}}

	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap

	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
		vp.vr.source,
		vp.vr.colInfoMap,
		nil,
		vp.vr.stats,
		vp.vr.vre.env.CollationEnv(),
		vp.vr.vre.env.Parser(),
	)
	require.NoError(t, err)

	stalePlan := &TablePlan{
		TargetName:              tableName,
		Fields:                  []*querypb.Field{{Name: "id", Type: querypb.Type_INT32}, {Name: "email", Type: querypb.Type_VARCHAR}},
		PKIndices:               []bool{true, false},
		IdentityColumns:         []string{"id"},
		HasExtraUniqueSecondary: false,
	}
	vp.tablePlans[tableName] = stalePlan
	vp.tablePlansVersion.Store(1)

	vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		if sql == "alter table "+tableName+" add unique key uk_email(email)" {
			return nil, sqlerror.NewSQLErrorf(sqlerror.ERDupKeyName, sqlerror.SSAccessDeniedError, "Duplicate key name 'uk_email'")
		}
		return vp.vr.dbClient.Execute(sql)
	}

	pos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)

	txn := &applyTxn{
		order:       1,
		forceGlobal: true,
		payload: &applyTxnPayload{
			pos:           pos,
			timestamp:     100,
			commitOnly:    true,
			updatePosOnly: false,
			events: []*binlogdatapb.VEvent{{
				Type:      binlogdatapb.VEventType_DDL,
				Statement: "alter table " + tableName + " add unique key uk_email(email)",
				Timestamp: 100,
			}},
			lastEventTimestamp: 100,
		},
		done: make(chan struct{}),
	}
	require.NoError(t, scheduler.enqueue(txn))

	ready, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.Same(t, txn, ready)

	commitCh := make(chan *applyTxn, 1)
	commitCh <- ready
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.NoError(t, err)
	// The idempotent EXEC_IGNORE add-unique-index DDL published a barrier,
	// and the commit rebuilt the plan with the target's unique-key analysis:
	// the plain unique secondary emits a writeset unique key, and no barrier
	// waits for the table's FIELD event.
	require.NotContains(t, vp.postDDLStalePlans, tableName)
	require.NotSame(t, stalePlan, vp.tablePlans[tableName])
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)

	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
			},
		},
	}, false))
	require.NoError(t, vp.dbClient.Rollback())

	// A later FIELD event keeps the unique-key analysis.
	require.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
	require.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)
}

// TestCommitLoop_PostDDLRebuildsInPlaceTablePlans drives executed DDLs through
// scheduleItems and the real commitLoop. When a DDL changes a table in place,
// the commit rebuilds the table's plan, so the barrier clears though the table
// gets no further FIELD or row event. The DDLs whose plans need the source's
// FIELD event keep the barrier, including a later DDL on a table whose earlier
// barrier has resolved but is still recorded. Some DDLs leave the table with
// neither. In every case, the table's next FIELD event leaves its plan with the
// target's unique-key analysis.
func TestCommitLoop_PostDDLRebuildsInPlaceTablePlans(t *testing.T) {
	tableName := "parallel_apply_post_ddl_rebuild"
	otherTableName := "parallel_apply_post_ddl_rebuild_other"
	oldTableName := "parallel_apply_post_ddl_rebuild_old"
	createTable := "create table " + tableName + " (id int not null, email varchar(128) not null, primary key(id), key idx_email(email))"
	addUniqueKey := "alter table " + tableName + " add unique key uk_email(email)"
	unparsedDDL := "this is not valid ddl"

	createUniqueTable := func(table string) string {
		return "create table " + table + " (id int not null, email varchar(128) not null, primary key(id), unique key uk_email(email))"
	}

	// A step is one fetch: its DDLs, which the commitLoop commits, or, when
	// field is set, that table's FIELD event with its fields unchanged. When
	// outside is set, it is statements that something else runs on the target.
	type step struct {
		ddls    []string
		field   string
		outside []string
	}
	ddls := func(statements ...string) step { return step{ddls: statements} }
	field := func(table string) step { return step{field: table} }
	outside := func(statements ...string) step { return step{outside: statements} }

	testCases := []struct {
		name  string
		steps []step
		// execIgnore sets on-ddl to EXEC_IGNORE instead of EXEC.
		execIgnore bool
		// noMysqld makes the target schema unreadable when the DDLs commit.
		noMysqld bool
		// rebuilt is whether the last DDL's commit rebuilds the plan of
		// tableName and clears that table's barrier.
		rebuilt bool
		// dropped is whether tableName ends dropped, so that its barrier
		// clears with no rebuild or FIELD event.
		dropped bool
		// fieldOnly is whether tableName ends with neither a barrier nor a
		// rebuilt plan, so that only its FIELD event reads its new keys.
		fieldOnly bool
		// otherPending is whether the other table's barrier is still up after
		// the plan of tableName is rebuilt.
		otherPending bool
		// unsafe is the cascade-unsafe tables that the last DDL's commit
		// reads, with their reasons.
		unsafe map[string]string
	}{{
		name:    "alter in place",
		steps:   []step{ddls(addUniqueKey)},
		rebuilt: true,
	}, {
		// The plan for the table's name must now come from the other table's
		// source fields.
		name:  "rename onto the table's name",
		steps: []step{ddls("rename table " + tableName + " to " + oldTableName + ", " + otherTableName + " to " + tableName)},
	}, {
		name:  "unparsed DDL",
		steps: []step{ddls(unparsedDDL)},
	}, {
		// The parser doesn't support it, but the target runs it.
		name:   "create trigger",
		steps:  []step{ddls("create trigger rebuild_bi before insert on " + tableName + " for each row set new.id = new.id")},
		unsafe: map[string]string{tableName: writesetReasonTriggers + "rebuild_bi"},
	}, {
		name:  "table recreated after a drop",
		steps: []step{ddls("drop table " + tableName), ddls(createTable)},
	}, {
		name:     "unreadable target schema",
		steps:    []step{ddls(addUniqueKey)},
		noMysqld: true,
	}, {
		// The drop's barrier has resolved when the create commits.
		name:  "table dropped and recreated in one fetch",
		steps: []step{ddls("drop table "+tableName, strings.Replace(createTable, "key idx_email", "unique key uk_email", 1))},
	}, {
		// The rename's barrier keeps the alter's resolved barrier recorded.
		name: "second DDL on the table while a rename's barrier is pending",
		steps: []step{
			ddls("rename table " + otherTableName + " to " + oldTableName),
			ddls("alter table " + tableName + " add index idx_id_email(id, email)"),
			field(tableName),
			ddls(addUniqueKey),
		},
		noMysqld: true,
	}, {
		// The unparsed DDL's barrier keeps the table's resolved barrier
		// recorded, and then clears with the other table's FIELD event.
		name:  "second DDL on the table while an unparsed DDL's barrier is pending",
		steps: []step{ddls(unparsedDDL), field(tableName), ddls(addUniqueKey), field(otherTableName)},
	}, {
		// The unparsed DDL's barrier keeps the table's resolved barrier
		// recorded, and the renames must not retarget it.
		name: "table renamed, altered and renamed back while an unparsed DDL's barrier is pending",
		steps: []step{
			ddls(unparsedDDL),
			field(tableName),
			ddls("rename table " + tableName + " to " + oldTableName),
			ddls("alter table " + oldTableName + " add unique key uk_email(email)"),
			ddls("rename table " + oldTableName + " to " + tableName),
		},
	}, {
		// The scheduler copied the first rename's barrier, which waits for the
		// old name, before the last rename's commit rebuilds the plan.
		name: "table renamed, altered and renamed back in separate fetches",
		steps: []step{
			ddls("rename table " + tableName + " to " + oldTableName),
			ddls("alter table " + oldTableName + " add unique key uk_email(email)"),
			ddls("rename table " + oldTableName + " to " + tableName),
		},
		rebuilt: true,
	}, {
		name: "table renamed, altered and renamed back while a rename's barrier is pending",
		steps: []step{
			ddls("rename table " + otherTableName + " to " + otherTableName + "_old"),
			ddls("rename table " + tableName + " to " + oldTableName),
			ddls("alter table " + oldTableName + " add unique key uk_email(email)"),
			ddls("rename table " + oldTableName + " to " + tableName),
		},
		rebuilt:      true,
		otherPending: true,
	}, {
		// Neither table is back under its own name.
		name: "rename onto the table's name in separate fetches",
		steps: []step{
			ddls("rename table " + tableName + " to " + oldTableName),
			ddls("rename table " + otherTableName + " to " + tableName),
		},
	}, {
		// The barrier waits for both names' FIELD events.
		name:  "table renamed and its name created again in separate fetches",
		steps: []step{ddls("rename table " + tableName + " to " + oldTableName), ddls(createTable)},
	}, {
		name:    "table dropped, recreated and dropped in one fetch",
		steps:   []step{ddls("drop table "+tableName, createTable, "drop table "+tableName)},
		dropped: true,
	}, {
		name:    "table dropped and recreated in one fetch, then dropped",
		steps:   []step{ddls("drop table "+tableName, createTable), ddls("drop table " + tableName)},
		dropped: true,
	}, {
		name:    "table dropped, recreated and dropped in separate fetches",
		steps:   []step{ddls("drop table " + tableName), ddls(createTable), ddls("drop table " + tableName)},
		dropped: true,
	}, {
		// Neither name has an entry when the rename commits: the new table never
		// had a plan, and the drop's barrier has resolved.
		name: "new table renamed onto the dropped table's name",
		steps: []step{
			ddls(createUniqueTable(oldTableName)),
			ddls("drop table " + tableName),
			ddls("rename table " + oldTableName + " to " + tableName),
		},
		fieldOnly: true,
	}, {
		name: "table replaced outside the stream before a rename that EXEC_IGNORE skips",
		steps: []step{
			outside("drop table "+vrepldb+"."+tableName, createUniqueTable(vrepldb+"."+tableName)),
			ddls("rename table " + oldTableName + " to " + tableName),
		},
		execIgnore: true,
		fieldOnly:  true,
	}, {
		// When the alter commits, the rename's barrier still waits for the other
		// name and keeps the entry with the table's plan from before its first
		// FIELD event. The other name's FIELD event then clears it.
		name: "second DDL on a recreated table while its rename's barrier is pending",
		steps: []step{
			ddls("drop table " + otherTableName),
			ddls("rename table " + tableName + " to " + otherTableName),
			ddls(createTable),
			field(tableName),
			ddls(addUniqueKey),
			field(otherTableName),
		},
		fieldOnly: true,
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Bounds the waits on the commitLoop if it fails.
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			vp, _ := testVPlayer(t)
			vp.vr.workflowConfig.ParallelReplicationWorkers = 2
			vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC
			if tc.execIgnore {
				vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_EXEC_IGNORE
			}

			execStatements(t, []string{
				strings.Replace(createTable, "create table ", "create table "+vrepldb+".", 1),
				"create table " + vrepldb + "." + otherTableName + " (id int not null, primary key(id))",
			})
			t.Cleanup(func() {
				execStatements(t, []string{"drop table if exists " + vrepldb + "." + tableName + ", " + vrepldb + "." + otherTableName + ", " + vrepldb + "." + otherTableName + "_old, " + vrepldb + "." + oldTableName})
			})

			realDB := &realDBClient{nolog: true}
			require.NoError(t, realDB.Connect())
			t.Cleanup(realDB.Close)

			vp.vr.dbClient = newVDBClient(realDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
			vp.dbClient = vp.vr.dbClient
			mysqld := &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
			vp.vr.mysqld = mysqld
			vp.vr.vre = &Engine{env: vtenv.NewTestEnv()}
			vp.vr.source.Filter = &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}, {Match: otherTableName}}}

			colInfoMap, err := vp.vr.buildColInfoMap(ctx)
			require.NoError(t, err)
			vp.vr.colInfoMap = colInfoMap
			vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(
				vp.vr.source,
				vp.vr.colInfoMap,
				nil,
				vp.vr.stats,
				vp.vr.vre.env.CollationEnv(),
				vp.vr.vre.env.Parser(),
			)
			require.NoError(t, err)
			fieldEvents := map[string]*binlogdatapb.FieldEvent{
				tableName: {
					TableName: tableName,
					Fields: []*querypb.Field{
						{Name: "id", Type: querypb.Type_INT32},
						targetCharsetField(t, vp, tableName, "email", querypb.Type_VARCHAR),
					},
				},
				otherTableName: {
					TableName: otherTableName,
					Fields:    []*querypb.Field{{Name: "id", Type: querypb.Type_INT32}},
				},
			}
			applyField := func(table string) {
				require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_FIELD, FieldEvent: fieldEvents[table]}, false))
				require.NoError(t, vp.dbClient.Rollback())
			}
			applyField(tableName)
			applyField(otherTableName)
			require.Nil(t, vp.tablePlans[tableName].UniqueKeyColumns)

			vp.query = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				if sql == unparsedDDL {
					// Stands in for a DDL that the target runs and the parser
					// rejects.
					return &sqltypes.Result{}, nil
				}
				return vp.vr.dbClient.Execute(sql)
			}
			vp.commit = vp.vr.dbClient.Commit

			scheduler := newApplyScheduler(ctx)
			state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
			commitCh := make(chan *applyTxn, 1)
			commitDone := make(chan error, 1)
			go func() {
				commitDone <- vp.commitLoop(ctx, scheduler, commitCh)
			}()
			sequence := 5
			nextGTID := func() string {
				sequence++
				return fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", sequence)
			}
			// planBeforeLastDDL is the table's plan that the last DDL found.
			var planBeforeLastDDL *TablePlan
			for _, next := range tc.steps {
				if next.field != "" {
					applyField(next.field)
					continue
				}
				if len(next.outside) != 0 {
					execStatements(t, next.outside)
					continue
				}
				planBeforeLastDDL = vp.tablePlans[tableName]
				var items []*binlogdatapb.VEvent
				for _, ddl := range next.ddls {
					items = append(items,
						&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: nextGTID()},
						&binlogdatapb.VEvent{Type: binlogdatapb.VEventType_DDL, Statement: ddl, Timestamp: 100})
				}
				require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{items}))
				if tc.noMysqld {
					vp.vr.mysqld = &stubMysqld{}
				}
				for range next.ddls {
					ddlTxn, err := scheduler.nextReady(ctx)
					require.NoError(t, err)
					// The commitLoop releases the txn once it commits it.
					order := ddlTxn.order
					commitCh <- ddlTxn
					require.NoError(t, scheduler.waitForTurn(ctx, order+1))
				}
				// The scheduleLoop drains after a fetch with a DDL.
				require.NoError(t, scheduler.waitForIdle(ctx))
				vp.vr.mysqld = mysqld
			}
			close(commitCh)
			require.NoError(t, <-commitDone)
			assert.Len(t, vp.cascadeUnsafeTables, len(tc.unsafe))
			assert.Subset(t, vp.cascadeUnsafeTables, tc.unsafe)

			// The next fetches have a row event for the table, without a FIELD
			// event, and then one for the other table. scheduleRow returns
			// whether the row's transaction is forced global, and commits it
			// and anything scheduled before it. With a trigger on the target,
			// a transaction that is forced global runs on the main connection
			// and is not scheduled.
			fetchRow := func(table string, values string, lengths ...int64) {
				require.NoError(t, vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{{
					{Type: binlogdatapb.VEventType_GTID, Gtid: nextGTID()},
					{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
						TableName:  table,
						RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte(values), Lengths: lengths}}},
					}, Timestamp: 200},
					{Type: binlogdatapb.VEventType_COMMIT},
				}}))
			}
			scheduleRow := func(table string, values string, lengths ...int64) bool {
				ordered := vp.parallelOrder.Load()
				fetchRow(table, values, lengths...)
				if vp.parallelOrder.Load() == ordered {
					require.True(t, vp.targetHasTriggers)
					return true
				}
				for {
					txn, err := scheduler.nextReady(ctx)
					require.NoError(t, err)
					events := txn.payload.events
					isRow := len(events) == 1 && events[0].RowEvent != nil && events[0].RowEvent.TableName == table
					forceGlobal := txn.forceGlobal
					require.NoError(t, scheduler.markCommitted(txn))
					if isRow {
						return forceGlobal
					}
				}
			}
			if tc.dropped {
				// The table can get no FIELD event, and no barrier is left.
				scheduleRow(otherTableName, "2", 1)
				assert.False(t, state.ddlSeen)
				assert.Nil(t, state.postDDLStalePlans)
				return
			}
			if tc.fieldOnly {
				scheduleRow(otherTableName, "2", 1)
				assert.Nil(t, state.postDDLStalePlans)
				assert.Same(t, planBeforeLastDDL, vp.tablePlans[tableName])
			} else if tableForceGlobal := scheduleRow(tableName, "1a", 1, 1); tc.rebuilt {
				otherForceGlobal := scheduleRow(otherTableName, "2", 1)
				// The table has no barrier left, so its row transaction is not
				// forced global. The other table's is only if a rename's
				// barrier is still up for it. Without one, the scheduleLoop no
				// longer drains after every fetch.
				assert.False(t, state.ddlSeen)
				assert.NotContains(t, state.postDDLStalePlans, tableName)
				assert.Equal(t, tc.otherPending, state.postDDLStalePlans != nil)
				assert.False(t, tableForceGlobal)
				assert.Equal(t, tc.otherPending, otherForceGlobal)
				assert.NotSame(t, planBeforeLastDDL, vp.tablePlans[tableName])
				assert.False(t, vp.tablePlans[tableName].HasExtraUniqueSecondary)
				assert.Equal(t, [][]string{{"email"}}, vp.tablePlans[tableName].UniqueKeyColumns)
			} else {
				assert.Contains(t, state.postDDLStalePlans, tableName)
				assert.True(t, tableForceGlobal)
				assert.Same(t, planBeforeLastDDL, vp.tablePlans[tableName])
			}

			// The table's next FIELD event, with its fields unchanged, leaves
			// the plan with the target's unique-key analysis.
			applyField(tableName)
			plan := vp.tablePlans[tableName]
			uniqueKeys, serializeReason, err := vp.vr.writesetUniqueKeys(ctx, tableName, plan)
			require.NoError(t, err)
			assert.Equal(t, uniqueKeys, plan.UniqueKeyColumns)
			assert.Equal(t, serializeReason != "", plan.HasExtraUniqueSecondary)
			assert.Equal(t, serializeReason, plan.ExtraUniqueSecondaryReason)

			// While a transaction that inserts a value into the unique key is
			// not committed, one that inserts the same value for another row
			// must wait. A barrier that is still up makes it wait anyway.
			if tc.rebuilt || tc.fieldOnly {
				require.NotEmpty(t, uniqueKeys)
			}
			if len(uniqueKeys) == 0 {
				return
			}
			fetchRow(tableName, "3b", 1, 1)
			fetchRow(tableName, "4b", 1, 1)
			first, err := scheduler.nextReady(ctx)
			require.NoError(t, err)
			if tc.rebuilt || tc.fieldOnly {
				assert.False(t, first.forceGlobal)
			}
			scheduler.mu.Lock()
			defer scheduler.mu.Unlock()
			assert.Nil(t, scheduler.popReadyLocked())
		})
	}
}

// TestCommitLoop_WorkerTxnCommitProtocol drives a single worker transaction
// through the real commitLoop and pins the commit protocol end-to-end: the
// position update and COMMIT run on the worker's connection, the worker's
// done channel is signaled, and the scheduler observes the committed order.
func TestCommitLoop_WorkerTxnCommitProtocol(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	recording := &recordingDBClient{}
	workerClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	require.NoError(t, workerClient.Begin())

	pos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)

	doneCh := make(chan struct{}, 1)
	txn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:       pos,
			timestamp: 100,
			events:    []*binlogdatapb.VEvent{deleteRow(1)},
			query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				return workerClient.Execute(sql)
			},
			commit:             workerClient.Commit,
			client:             workerClient,
			lastEventTimestamp: 100,
		},
		done: doneCh,
	}

	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	close(commitCh)

	oldSavedAt := time.Now().Add(-2 * idleTimeout)
	vp.serialMu.Lock()
	vp.timeLastSaved = oldSavedAt
	vp.numAccumulatedHeartbeats = 3
	vp.serialMu.Unlock()
	// A retry keeps the previous run's error until it makes progress.
	vp.phase = replicatePhase
	vp.vr.preserveMessage.Store(true)

	require.NoError(t, vp.commitLoop(ctx, scheduler, commitCh))

	// The commit counts as a position save: the stream's last position is
	// published, and the heartbeat count and idle timer are reset. Like the
	// serial applier's, the save clears the kept error, and the stream no
	// longer keeps the message on later state writes.
	assert.Equal(t, pos, vp.vr.stats.LastPosition())
	assert.False(t, vp.vr.preserveMessage.Load())
	vp.serialMu.Lock()
	assert.Zero(t, vp.numAccumulatedHeartbeats)
	assert.True(t, vp.timeLastSaved.After(oldSavedAt))
	vp.serialMu.Unlock()

	require.NotEmpty(t, recording.queries)
	assert.Contains(t, recording.queries[0], "update _vt.vreplication set pos=")
	assert.False(t, workerClient.InTransaction, "commitLoop must commit the worker's transaction")
	assert.True(t, vp.committed)
	select {
	case <-doneCh:
	default:
		t.Fatal("commitLoop must signal the worker's done channel after committing")
	}
	scheduler.mu.Lock()
	assert.Equal(t, int64(1), scheduler.lastCommittedOrder)
	scheduler.mu.Unlock()

	// A batching worker whose events were all skipped (e.g. statement DML on
	// mysql.rds_* tables) never began a transaction. Its position still has
	// to be saved, in a transaction of its own; batching the position update
	// outside of one fails the same way on every retry.
	t.Run("batching worker that never began a transaction", func(t *testing.T) {
		scheduler := newApplyScheduler(ctx)
		recording := &recordingDBClient{}
		workerClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
		workerClient.maxBatchSize = 1024
		require.False(t, workerClient.InTransaction)

		commitCh := make(chan *applyTxn, 1)
		commitCh <- &applyTxn{
			order:   1,
			payload: &applyTxnPayload{pos: pos, timestamp: 100, client: workerClient},
			done:    make(chan struct{}, 1),
		}
		close(commitCh)

		vp.vr.preserveMessage.Store(true)
		require.NoError(t, vp.commitLoop(ctx, scheduler, commitCh))
		require.Len(t, recording.queries, 1)
		assert.Contains(t, recording.queries[0], "update _vt.vreplication set pos=")
		assert.Contains(t, recording.queries[0], "message=''")
		assert.False(t, workerClient.InTransaction)
		assert.False(t, vp.vr.preserveMessage.Load())
		assert.True(t, vp.committed, "the earlier transaction changed rows")
	})
}

// TestCommitLoop_WorkerStopPosSetsStateAndStops pins the stop-position path
// of the worker commit protocol: when the transaction's position reaches
// stopPos, the Stopped state update is written on the worker's connection
// (inside the same MySQL transaction as the position update), the
// transaction commits, the worker is unblocked, and commitLoop returns
// io.EOF to stop the stream.
func TestCommitLoop_WorkerStopPosSetsStateAndStops(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	pos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.stopPos = pos
	vp.saveStop = true

	recording := &recordingDBClient{}
	workerClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	require.NoError(t, workerClient.Begin())

	doneCh := make(chan struct{}, 1)
	txn := &applyTxn{
		order: 1,
		payload: &applyTxnPayload{
			pos:       pos,
			timestamp: 100,
			query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				return workerClient.Execute(sql)
			},
			commit:             workerClient.Commit,
			client:             workerClient,
			lastEventTimestamp: 100,
		},
		done: doneCh,
	}

	commitCh := make(chan *applyTxn, 1)
	commitCh <- txn
	close(commitCh)

	err = vp.commitLoop(ctx, scheduler, commitCh)
	require.ErrorIs(t, err, io.EOF, "reaching the stop position must stop the stream")

	assert.False(t, workerClient.InTransaction, "the worker's transaction must be committed")
	var sawPosUpdate, sawStateUpdate bool
	for _, q := range recording.queries {
		if strings.Contains(q, "update _vt.vreplication set pos=") {
			sawPosUpdate = true
		}
		if strings.Contains(q, "update _vt.vreplication set state=") {
			sawStateUpdate = true
		}
	}
	assert.True(t, sawPosUpdate, "position update must run on the worker's connection")
	assert.True(t, sawStateUpdate, "the Stopped state update must run on the worker's connection so it commits atomically with the position")
	select {
	case <-doneCh:
	default:
		t.Fatal("commitLoop must signal the worker's done channel after committing")
	}

	// A batching worker leaves payload.query and payload.commit nil and is
	// committed through its batch; it must be marked Stopped too.
	t.Run("batching worker", func(t *testing.T) {
		scheduler := newApplyScheduler(ctx)
		recording := &recordingDBClient{}
		workerClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
		workerClient.maxBatchSize = 1024
		require.NoError(t, workerClient.Begin())

		doneCh := make(chan struct{}, 1)
		commitCh := make(chan *applyTxn, 1)
		commitCh <- &applyTxn{
			order:   1,
			payload: &applyTxnPayload{pos: pos, timestamp: 100, client: workerClient, lastEventTimestamp: 100},
			done:    doneCh,
		}
		close(commitCh)

		err := vp.commitLoop(ctx, scheduler, commitCh)
		require.ErrorIs(t, err, io.EOF, "reaching the stop position must stop the stream")

		assert.False(t, workerClient.InTransaction, "the worker's transaction must be committed")
		var sawPosUpdate, sawStateUpdate bool
		for _, q := range recording.queries {
			if strings.Contains(q, "update _vt.vreplication set pos=") {
				sawPosUpdate = true
			}
			if strings.Contains(q, "update _vt.vreplication set state=") {
				sawStateUpdate = true
			}
		}
		assert.True(t, sawPosUpdate, "position update must run on the worker's connection")
		assert.True(t, sawStateUpdate, "the Stopped state update must run on the worker's connection so it commits atomically with the position")
		select {
		case <-doneCh:
		default:
			t.Fatal("commitLoop must signal the worker's done channel after committing")
		}
	})
}

// TestSetState_BatchedTransactionExecutesImmediatelyWithoutReplay pins the
// mid-batch setState contract: the pending batch is flushed first (inside
// the same open MySQL transaction, preserving stop-path atomicity), the
// state UPDATE and insertLog statements execute immediately, and the batch
// buffer is marked flushed so the later CommitTrxQueryBatch sends only
// "commit" — replaying nothing. Deferring the state UPDATE into the batch
// (the previous design) double-executed insertLog's SELECT/INSERT on
// replay, duplicating vreplication_log rows. A second setState in the same
// transaction has nothing left to flush and must send nothing.
func TestSetState_BatchedTransactionExecutesImmediatelyWithoutReplay(t *testing.T) {
	vp, _ := testVPlayer(t)
	recording := &recordingDBClient{}

	vp.vr.dbClient = newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.vr.storeState(binlogdatapb.VReplicationWorkflowState_Stopped)
	vp.vr.dbClient.maxBatchSize = 1024

	require.NoError(t, vp.vr.dbClient.Begin())
	require.NoError(t, vp.vr.setState(binlogdatapb.VReplicationWorkflowState_Stopped, ""))
	// The state UPDATE executed on the wire immediately (after the batch
	// flush), within the open transaction.
	require.NotEmpty(t, recording.queries)
	sawStateUpdate := 0
	for _, q := range recording.queries {
		if strings.Contains(q, "update _vt.vreplication set state='Stopped'") {
			sawStateUpdate++
		}
	}
	require.Equal(t, 1, sawStateUpdate)

	// The later batch commit must replay nothing: only "commit" goes out.
	preCommit := len(recording.queries)
	require.NoError(t, vp.vr.dbClient.CommitTrxQueryBatch())
	require.Len(t, recording.queries, preCommit+1)
	assert.Equal(t, "commit", recording.queries[len(recording.queries)-1])
	// Still exactly one state UPDATE — no double execution.
	sawStateUpdate = 0
	for _, q := range recording.queries {
		if strings.Contains(q, "update _vt.vreplication set state='Stopped'") {
			sawStateUpdate++
		}
	}
	require.Equal(t, 1, sawStateUpdate)

	// With on-ddl=STOP, a stop position at the DDL's GTID sets the state twice
	// in one transaction: the stop position's setState flushes the batch, and
	// applyDDLEvent's own setState then finds it empty. Only a real connection
	// shows MySQL rejecting an empty query (error 1065): recordingDBClient and
	// realDBClient both accept one.
	t.Run("stop at a DDL at the stop position on a real connection", func(t *testing.T) {
		vp, _ := testVPlayer(t)
		dbClient := binlogplayer.NewDBClient(env.Dbcfgs.AppWithDB(), vtenv.NewTestEnv().Parser())
		require.NoError(t, dbClient.Connect())
		t.Cleanup(dbClient.Close)
		bls := &binlogdatapb.BinlogSource{
			Keyspace: env.KeyspaceName, Shard: env.ShardName, OnDdl: binlogdatapb.OnDDLAction_STOP,
		}
		// Insert the stream's row directly rather than through the engine, so
		// nothing streams it.
		qr, err := dbClient.ExecuteFetch(binlogplayer.CreateVReplication("stop_at_ddl", bls,
			"MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-4", math.MaxInt64, math.MaxInt64, 0,
			vrepldb, binlogdatapb.VReplicationWorkflowType_MoveTables, 0, false), 1)
		require.NoError(t, err)
		id := qr.InsertID
		t.Cleanup(func() {
			// A failed subtest can leave the transaction open, and closing the
			// connection would then roll these deletes back too.
			assert.NoError(t, dbClient.Rollback())
			_, err := dbClient.ExecuteFetch(
				fmt.Sprintf("delete from _vt.vreplication where id = %d", id), 1)
			assert.NoError(t, err)
			_, err = dbClient.ExecuteFetch(
				fmt.Sprintf("delete from _vt.vreplication_log where vrepl_id = %d", id), 10)
			assert.NoError(t, err)
		})

		vp.vr.id = int32(id)
		vp.vr.source = bls
		vp.vr.dbClient = newVDBClient(dbClient, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
		vp.vr.storeState(binlogdatapb.VReplicationWorkflowState_Running)
		pos, err := binlogplayer.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
		require.NoError(t, err)
		settings := binlogplayer.VRSettings{StartPos: pos, StopPos: pos}
		vp = newVPlayer(vp.vr, settings, nil, replication.Position{}, "")
		require.True(t, vp.batchMode)
		require.NoError(t, vp.setConnectionBatchMode())

		_, err = vp.applyDDLEvent(t.Context(), &binlogdatapb.VEvent{
			Type:      binlogdatapb.VEventType_DDL,
			Statement: "alter table t1 add column c1 int",
			Timestamp: 100,
		})
		require.ErrorIs(t, err, io.EOF)

		qr, err = dbClient.ExecuteFetch(fmt.Sprintf(
			"select state, message, pos from _vt.vreplication where id = %d", id), 1)
		require.NoError(t, err)
		require.Len(t, qr.Rows, 1)
		assert.Equal(t, "Stopped", qr.Rows[0][0].ToString())
		assert.Equal(t, "Stopped at DDL alter table t1 add column c1 int", qr.Rows[0][1].ToString())
		assert.Equal(t, replication.EncodePosition(pos), qr.Rows[0][2].ToString())
	})
}

// TestSetStateImmediate_BatchedTransactionDoesNotDuplicateWrites exercises
// the worker batch-mode stop-position pattern at parallel_apply.go: the
// caller buffers the position update with AddQueryToTrxBatch, then flushes
// the batch with ExecuteTrxQueryBatch so the upcoming immediate writes share
// the same MySQL transaction, runs setStateWithDBClientImmediate to emit
// the state UPDATE and vreplication_log INSERT via ExecuteFetch, marks
// those already-executed queries as flushed, and finally calls
// CommitTrxQueryBatch which must send only ";commit" — not a replay of
// every prior query. Skipping any step in this dance doubles the
// vreplication_log row and (in the previous fix) broke atomicity with the
// position save by implicit-committing the active transaction via a
// nested BEGIN.
func TestSetStateImmediate_BatchedTransactionDoesNotDuplicateWrites(t *testing.T) {
	vp, _ := testVPlayer(t)
	recording := &recordingDBClient{}

	dbClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.vr.dbClient = dbClient
	vp.vr.storeState(binlogdatapb.VReplicationWorkflowState_Running)
	dbClient.maxBatchSize = 1024

	require.NoError(t, dbClient.Begin())
	require.NoError(t, dbClient.AddQueryToTrxBatch(
		"update _vt.vreplication set pos='MySQL56/x:1-5', time_updated=1 where id=1"))
	require.NoError(t, vp.vr.setStateWithDBClientImmediate(
		dbClient, binlogdatapb.VReplicationWorkflowState_Stopped, "Stopped at position foo"))
	require.NoError(t, dbClient.CommitTrxQueryBatch())

	joined := strings.Join(recording.queries, ";")
	assert.Equal(t, 1, strings.Count(joined, "update _vt.vreplication set state='Stopped'"),
		"state UPDATE must be sent exactly once. Queries: %v", recording.queries)
	assert.Equal(t, 1, strings.Count(joined, "insert into _vt.vreplication_log"),
		"vreplication_log INSERT must be sent exactly once. Queries: %v", recording.queries)
	assert.Equal(t, 1, strings.Count(joined, "update _vt.vreplication set pos="),
		"position UPDATE must be sent exactly once. Queries: %v", recording.queries)
}

// TestSetStateImmediate_FollowedByAddQueryToTrxBatchPreservesNoDuplicate
// covers the failure mode the immediate path was designed to defeat:
// after setStateWithDBClientImmediate flushes pre-batched queries and
// runs the state UPDATE on the wire, queriesPos is advanced. A subsequent
// AddQueryToTrxBatch (the natural pattern: immediate write, then more
// batched work, then commit) must NOT replay the immediate queries when
// CommitTrxQueryBatch sends queries[queriesPos:]. If a future regression
// removed the markTrxBatchedQueriesFlushed call inside
// setStateWithDBClient, this test would catch it because the state UPDATE
// would appear twice in the recorded queries.
func TestSetStateImmediate_FollowedByAddQueryToTrxBatchPreservesNoDuplicate(t *testing.T) {
	vp, _ := testVPlayer(t)
	recording := &recordingDBClient{}

	dbClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.vr.dbClient = dbClient
	vp.vr.storeState(binlogdatapb.VReplicationWorkflowState_Running)
	dbClient.maxBatchSize = 1024

	require.NoError(t, dbClient.Begin())
	require.NoError(t, dbClient.AddQueryToTrxBatch(
		"update _vt.vreplication set pos='MySQL56/x:1-5', time_updated=1 where id=1"))
	require.NoError(t, vp.vr.setStateWithDBClientImmediate(
		dbClient, binlogdatapb.VReplicationWorkflowState_Stopped, "Stopped at position foo"))
	// Future-style follow-up batched work after the immediate write.
	require.NoError(t, dbClient.AddQueryToTrxBatch(
		"insert into _vt.vreplication_log(vrepl_id, type, message) values (1, 'Note', 'after')"))
	require.NoError(t, dbClient.CommitTrxQueryBatch())

	joined := strings.Join(recording.queries, ";")
	assert.Equal(t, 1, strings.Count(joined, "update _vt.vreplication set state='Stopped'"),
		"state UPDATE must be sent exactly once even with later batched work. Queries: %v", recording.queries)
	// We expect 2 vreplication_log inserts: one from the immediate setState
	// (LogStateChange) and one from the follow-up AddQueryToTrxBatch.
	assert.Equal(t, 2, strings.Count(joined, "insert into _vt.vreplication_log"),
		"each vreplication_log INSERT must be sent exactly once. Queries: %v", recording.queries)
}

// TestBeginImmediate_AdvancesQueriesPosPastBeginSeed pins that BeginImmediate
// leaves vc.queriesPos past the synthetic "begin" entry it seeds. BEGIN was
// already sent on the wire by BeginImmediate; the buffer entry only exists so
// Retry's replay loop calls vc.Begin() instead of ExecuteFetch("begin"). Any
// subsequent ExecuteTrxQueryBatch / CommitTrxQueryBatch must not include it
// in its multi-statement, or the nested BEGIN would implicit-commit the
// active transaction and break atomicity with whatever the caller has done
// so far.
func TestBeginImmediate_AdvancesQueriesPosPastBeginSeed(t *testing.T) {
	vp, _ := testVPlayer(t)
	recording := &recordingDBClient{}
	dbClient := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	dbClient.maxBatchSize = 1024

	require.NoError(t, dbClient.BeginImmediate())
	assert.Equal(t, []string{"begin"}, dbClient.queries)
	assert.Equal(t, int64(1), dbClient.queriesPos)
}

// ---------- enqueueCommitOnly tests ----------

func TestEnqueueCommitOnly(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	// Set up a known position
	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	vp.serialMu.Lock()
	vp.pos = pos1
	vp.serialMu.Unlock()

	event := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_COMMIT,
		Timestamp: 200,
	}

	err := vp.enqueueCommitOnly(ctx, scheduler, event, true, true, 0, 0, false)
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, got.forceGlobal)
	assert.True(t, got.noConflict)
	assert.True(t, got.payload.commitOnly)
	assert.True(t, got.payload.updatePosOnly)
	assert.True(t, got.payload.mustSave)
	assert.Equal(t, int64(200), got.payload.timestamp)
}

func TestEnqueueCommitOnly_NotUpdatePosOnly(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	vp.serialMu.Lock()
	vp.pos = pos1
	vp.serialMu.Unlock()

	event := &binlogdatapb.VEvent{
		Type:           binlogdatapb.VEventType_COMMIT,
		Timestamp:      200,
		SequenceNumber: 5,
		CommitParent:   4,
	}

	err := vp.enqueueCommitOnly(ctx, scheduler, event, false, false, event.SequenceNumber, event.CommitParent, true)
	require.NoError(t, err)

	got, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	assert.True(t, got.forceGlobal)
	assert.False(t, got.noConflict) // updatePosOnly=false → noConflict=false
	assert.False(t, got.payload.mustSave)
	assert.False(t, got.payload.updatePosOnly)
	assert.True(t, got.hasCommitMeta) // SequenceNumber=5
	assert.Equal(t, int64(5), got.sequenceNumber)
}

func TestEnqueueCommitOnly_IncrementsOrder(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	event := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 100}

	require.NoError(t, vp.enqueueCommitOnly(ctx, scheduler, event, true, true, 0, 0, false))
	require.NoError(t, vp.enqueueCommitOnly(ctx, scheduler, event, true, true, 0, 0, false))

	got1, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	got2, err := scheduler.nextReady(ctx)
	require.NoError(t, err)

	assert.Equal(t, int64(1), got1.order)
	assert.Equal(t, int64(2), got2.order)
}

// ---------- workerLoop tests ----------

func TestWorkerLoop_CommitOnlyBypassesApply(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 1)

	pos1, _ := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")

	// Enqueue a commitOnly transaction
	payload := &applyTxnPayload{
		pos:                pos1,
		commitOnly:         true,
		timestamp:          100,
		lastEventTimestamp: 100,
	}
	txn := &applyTxn{
		order:   1,
		payload: payload,
	}
	require.NoError(t, scheduler.enqueue(txn))

	// Worker is nil since commitOnly doesn't need it
	worker := &applyWorker{ctx: ctx}

	// Run workerLoop in background
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- vp.workerLoop(ctx, scheduler, commitCh, worker)
	}()

	// Should forward to commitCh
	assert.Eventually(t, func() bool {
		return len(commitCh) > 0
	}, 200*time.Millisecond, 5*time.Millisecond)

	got := <-commitCh
	assert.Equal(t, txn, got)

	// Cancel to stop worker loop
	cancel()

	assert.Eventually(t, func() bool {
		return len(doneCh) > 0
	}, 200*time.Millisecond, 5*time.Millisecond)
}

func TestWorkerLoop_AppliesAndDispatches(t *testing.T) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 1)

	worker := &applyWorker{
		ctx: ctx,
		query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
			return &sqltypes.Result{}, nil
		},
		commit: func() error {
			return nil
		},
	}
	activeClient := newVDBClient(&recordingDBClient{}, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	worker.client = activeClient

	event := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}
	payload := &applyTxnPayload{events: []*binlogdatapb.VEvent{event}}
	gotTxn := &applyTxn{order: 1, payload: payload}

	require.NoError(t, scheduler.enqueue(gotTxn))

	errCh := make(chan error, 1)
	go func() {
		errCh <- vp.workerLoop(ctx, scheduler, commitCh, worker)
	}()

	select {
	case txn := <-commitCh:
		require.NotNil(t, txn)
		assert.NotNil(t, txn.payload.query)
		assert.NotNil(t, txn.payload.commit)
		assert.Same(t, activeClient, txn.payload.client)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for commitCh")
	}

	cancel()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for workerLoop exit")
	}
}

func TestWorkerLoop_ErrorRollsBack(t *testing.T) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 1)

	mockDB := binlogplayer.NewMockDBClient(t)
	mockDB.AddInvariant("rollback", &sqltypes.Result{})

	worker := &applyWorker{
		ctx:    ctx,
		client: newVDBClient(mockDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems),
	}

	badEvent := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"}
	payload := &applyTxnPayload{events: []*binlogdatapb.VEvent{badEvent}}
	gotTxn := &applyTxn{order: 1, payload: payload}

	require.NoError(t, scheduler.enqueue(gotTxn))

	errCh := make(chan error, 1)
	go func() {
		errCh <- vp.workerLoop(ctx, scheduler, commitCh, worker)
	}()

	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for workerLoop error")
	}
}

// ---------- Batch time bound test ----------

func TestScheduleItems_BatchTimeBoundForcesSave(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)

	// Set lastFlushTime to long ago to trigger the 500ms time bound
	state := &parallelScheduleState{
		lastFlushTime:        time.Now().Add(-1 * time.Second),
		lastHeartbeatRefresh: time.Now(),
	}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	// Two transactions in same batch — but time bound should force flush
	items := [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		}, Timestamp: 100},
		{Type: binlogdatapb.VEventType_COMMIT},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("2"), Lengths: []int64{1}}}},
		}, Timestamp: 200},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}

	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	// Time bound forced a flush — should have 2 separate transactions
	got1, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	got2, err := scheduler.nextReady(ctx)
	require.NoError(t, err)

	assert.Equal(t, int64(1), got1.order)
	assert.Equal(t, int64(2), got2.order)
}

// ---------- Empty txn with stop position enqueues commitOnly ----------

func TestScheduleItems_EmptyTxnWithStopPos(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	stopPos, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	vp.stopPos = stopPos

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-10",
	}
	commitEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_COMMIT,
		Timestamp: 300,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, commitEvent}}
	err = vp.scheduleItems(ctx, scheduler, state, items)
	require.ErrorIs(t, err, io.EOF)

	// Empty txn at/past stop pos → enqueueCommitOnly should fire
	got, gerr := scheduler.nextReady(ctx)
	require.NoError(t, gerr)
	require.NotNil(t, got)
	assert.True(t, got.forceGlobal)
	assert.True(t, got.payload.commitOnly)
}

// ---------- JOURNAL is ForceGlobal ----------

func TestScheduleItems_JOURNALIsForceGlobal(t *testing.T) {
	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	journalEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_JOURNAL,
		Timestamp: 200,
		Journal: &binlogdatapb.Journal{
			MigrationType: binlogdatapb.MigrationType_TABLES,
			Tables:        []string{"t1"},
		},
	}
	testCases := []struct {
		name   string
		events []*binlogdatapb.VEvent
	}{
		{
			name:   "journal alone",
			events: []*binlogdatapb.VEvent{gtidEvent, journalEvent},
		},
		{
			// What the vstreamer sends when the source has
			// binlog_rows_query_log_events enabled.
			name: "journal after its rows query",
			events: []*binlogdatapb.VEvent{
				{Type: binlogdatapb.VEventType_BEGIN},
				{
					Type:      binlogdatapb.VEventType_ROWS_QUERY,
					Statement: "insert into _vt.resharding_journal values (1)",
				},
				journalEvent,
				gtidEvent,
				{Type: binlogdatapb.VEventType_COMMIT},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			vp, _ := testVPlayer(t)
			ctx := testCtx(t)
			scheduler := newApplyScheduler(ctx)
			state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
			vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
				"t1": {TargetName: "t1"},
			}}

			err := vp.scheduleItems(ctx, scheduler, state, [][]*binlogdatapb.VEvent{tc.events})
			require.ErrorIs(t, err, io.EOF)

			got, err := scheduler.nextReady(ctx)
			require.NoError(t, err)
			assert.True(t, got.forceGlobal)
			assert.True(t, got.payload.commitOnly)
			assert.Equal(t, []*binlogdatapb.VEvent{journalEvent}, got.payload.events)
			assert.Equal(t, int64(1), vp.parallelOrder.Load(), "only the journal is scheduled")
		})
	}
}

func TestScheduleItems_RelevantJournalStopsSchedulingLaterEventsInSameFetch(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {TargetName: "t1"},
	}}

	items := [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{
			Type:      binlogdatapb.VEventType_JOURNAL,
			Timestamp: 200,
			Journal: &binlogdatapb.Journal{
				MigrationType: binlogdatapb.MigrationType_TABLES,
				Tables:        []string{"t1"},
			},
		},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"},
	}}

	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.ErrorIs(t, err, io.EOF)

	scheduler.mu.Lock()
	assert.Equal(t, 1, scheduler.pendingCount)
	scheduler.mu.Unlock()

	got, gerr := scheduler.nextReady(ctx)
	require.NoError(t, gerr)
	require.NotNil(t, got)
	assert.Equal(t, binlogdatapb.VEventType_JOURNAL, got.payload.events[0].Type)
	assert.True(t, got.payload.commitOnly)
}

// TestScheduleItems_TablesJournalLookupVindexDoesNotTerminate mirrors the
// serial applier's gate from https://github.com/vitessio/vitess/pull/20917
// for the parallel scheduler: a lookup vindex backfill stream never follows
// a TABLES journal — the commit path ignores it — so the journal must not
// terminate scheduling either. Terminating would shut the applier down at a
// journal the commit path then refuses to act on, restarting the workflow at
// the same position forever. Scheduling must continue with the events that
// follow the journal in the same fetch.
func TestScheduleItems_TablesJournalLookupVindexDoesNotTerminate(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.replicatorPlan = &ReplicatorPlan{TablePlans: map[string]*TablePlan{
		"t1": {TargetName: "t1"},
	}}
	vp.vr.WorkflowType = int32(binlogdatapb.VReplicationWorkflowType_CreateLookupIndex)

	items := [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_BEGIN},
		{Type: binlogdatapb.VEventType_ROWS_QUERY, Statement: "insert into _vt.resharding_journal values (1)"},
		{
			Type:      binlogdatapb.VEventType_JOURNAL,
			Timestamp: 200,
			Journal: &binlogdatapb.Journal{
				MigrationType: binlogdatapb.MigrationType_TABLES,
				Tables:        []string{"t1"},
			},
		},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_COMMIT},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6"},
		{Type: binlogdatapb.VEventType_OTHER, Timestamp: 201},
	}}

	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err,
		"a TABLES journal must not terminate a lookup vindex workflow's scheduling")

	// Both the (ignored-at-commit) journal and the post-journal txn must have
	// been scheduled: scheduling continued past the journal.
	scheduler.mu.Lock()
	assert.Equal(t, 2, scheduler.pendingCount,
		"the events after the journal must still be scheduled")
	scheduler.mu.Unlock()
	assert.Empty(t, state.curEvents, "the journal's rows query must not join the next transaction")

	got, gerr := scheduler.nextReady(ctx)
	require.NoError(t, gerr)
	require.NotNil(t, got)
	assert.Equal(t, binlogdatapb.VEventType_JOURNAL, got.payload.events[0].Type)
	assert.True(t, got.payload.commitOnly)
}

func TestScheduleItems_StopDDLStopsSchedulingLaterEventsInSameFetch(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}
	vp.vr.source.OnDdl = binlogdatapb.OnDDLAction_STOP

	items := [][]*binlogdatapb.VEvent{{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"},
		{Type: binlogdatapb.VEventType_DDL, Statement: "alter table t1 add column c1 int", Timestamp: 200},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "invalid"},
	}}

	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.ErrorIs(t, err, io.EOF)

	scheduler.mu.Lock()
	assert.Equal(t, 1, scheduler.pendingCount)
	scheduler.mu.Unlock()

	got, gerr := scheduler.nextReady(ctx)
	require.NoError(t, gerr)
	require.NotNil(t, got)
	assert.Equal(t, binlogdatapb.VEventType_DDL, got.payload.events[0].Type)
	assert.True(t, got.payload.commitOnly)
}

// ---------- DDL after accumulated ROW events flushes first ----------

func TestScheduleItems_DDLFlushesAccumulatedEvents(t *testing.T) {
	vp, _ := testVPlayer(t)
	ctx := testCtx(t)
	scheduler := newApplyScheduler(ctx)
	state := &parallelScheduleState{lastFlushTime: time.Now(), lastHeartbeatRefresh: time.Now()}

	vp.tablePlans["t1"] = &TablePlan{
		TargetName: "t1",
		Fields:     []*querypb.Field{{Name: "id", Type: querypb.Type_INT64}},
		PKIndices:  []bool{true},
	}
	vp.tablePlansVersion.Store(1)

	gtidEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
	}
	rowEvent := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  "t1",
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Values: []byte("1"), Lengths: []int64{1}}}},
		},
		Timestamp: 100,
	}
	ddlEvent := &binlogdatapb.VEvent{
		Type:      binlogdatapb.VEventType_DDL,
		Timestamp: 200,
	}

	items := [][]*binlogdatapb.VEvent{{gtidEvent, rowEvent, ddlEvent}}
	err := vp.scheduleItems(ctx, scheduler, state, items)
	require.NoError(t, err)

	// Should have 2 transactions: the flush of ROW events, then the DDL
	got1, err := scheduler.nextReady(ctx)
	require.NoError(t, err)
	require.NoError(t, scheduler.markCommitted(got1))

	got2, err := scheduler.nextReady(ctx)
	require.NoError(t, err)

	// First is the row data flush
	assert.Len(t, got1.payload.events, 1)
	assert.Equal(t, binlogdatapb.VEventType_ROW, got1.payload.events[0].Type)

	// Second is the DDL (commitOnly, forceGlobal)
	assert.True(t, got2.forceGlobal)
	assert.Equal(t, binlogdatapb.VEventType_DDL, got2.payload.events[0].Type)
}

// TestRecoverParallelApplyCatchesPanic verifies that the panic-recovery
// helper used by every parallel-applier goroutine turns a panic into a
// normal error routed through the supplied callback (which in production
// pushes onto the orchestrator's error channel and cancels ctx). Without
// this helper a panic in any worker would crash the entire vttablet.
func TestRecoverParallelApplyCatchesPanic(t *testing.T) {
	vr := &vreplicator{id: 7, WorkflowName: "wf"}

	t.Run("nil callback does not panic", func(t *testing.T) {
		// Explicitly runs the helper with no callback supplied to ensure
		// the nil-cb branch is safe.
		func() {
			defer recoverParallelApply(vr, "testGoroutine", nil)
			panic("boom")
		}()
	})

	t.Run("callback receives a wrapped error on panic", func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelInfo)
		var got error
		func() {
			defer recoverParallelApply(vr, "worker-1", func(err error) { got = err })
			panic("ouch")
		}()
		require.Error(t, got)
		require.ErrorContains(t, got, "worker-1")
		require.ErrorContains(t, got, "panicked")

		// The log names the stream, like the rest of vreplication's logs.
		record := logs.Record(t, "parallel apply goroutine panicked")
		assert.Equal(t, "wf", record["workflow"])
		assert.EqualValues(t, 7, record["stream_id"])
		assert.Equal(t, "worker-1", record["goroutine"])
	})

	t.Run("no panic means no callback invocation", func(t *testing.T) {
		invoked := false
		func() {
			defer recoverParallelApply(vr, "happy", func(err error) { invoked = true })
		}()
		require.False(t, invoked, "callback must not fire without a panic")
	})

	t.Run("runtime panic types are caught and surfaced", func(t *testing.T) {
		var got error
		func() {
			defer recoverParallelApply(vr, "oob", func(err error) { got = err })
			// Force a runtime-panic path (slice index OOB) rather than an
			// explicit panic() call to exercise Go's typed-panic surface.
			s := []int{1, 2, 3}
			idx := len(s) + 1 // silence staticcheck's constant-OOB check
			_ = s[idx]
		}()
		require.Error(t, got)
		require.ErrorContains(t, got, "oob")
	})
}

// newCommitOrderDeadlockVPlayer sets up a parallel vplayer applying to a real
// table, (id int primary key, uk int unique) with rows (1, 10) and (3, 15),
// for the commit-order deadlock tests.
func newCommitOrderDeadlockVPlayer(t *testing.T, ctx context.Context, tableName string) (vp *vplayer, qualifiedTableName string) {
	t.Helper()
	vp, _ = testVPlayer(t)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 2

	qualifiedTableName = vrepldb + "." + tableName
	execStatements(t, []string{
		"create table " + qualifiedTableName + " (id int not null, uk int not null, primary key(id), unique key uk_uk(uk))",
		"insert into " + qualifiedTableName + " values (1, 10), (3, 15)",
	})
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists " + qualifiedTableName})
	})

	mainDB := &realDBClient{nolog: true}
	require.NoError(t, mainDB.Connect())
	t.Cleanup(mainDB.Close)
	// Worker connections read the workflow's settings from its stream row.
	// Insert one directly rather than through the engine, so nothing streams it.
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName, Shard: env.ShardName,
		Filter: &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: tableName}}},
	}
	qr, err := mainDB.ExecuteFetch(binlogplayer.CreateVReplication(tableName, bls, "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-4",
		9223372036854775807, 9223372036854775807, 0, vrepldb, binlogdatapb.VReplicationWorkflowType_MoveTables, 0, false), 1)
	require.NoError(t, err)
	vp.vr.id = int32(qr.InsertID)
	t.Cleanup(func() {
		_ = env.Mysqld.ExecuteSuperQuery(context.Background(), fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID))
	})
	vp.vr.dbClient = newVDBClient(mainDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	vp.dbClient = vp.vr.dbClient
	vp.vr.mysqld = &infoSchemaMysqld{MysqlDaemon: env.Mysqld}
	vp.vr.vre = &Engine{
		env:             vtenv.NewTestEnv(),
		throttlerClient: throttle.NewBackgroundClient(nil, throttlerapp.VReplicationName, base.UndefinedScope),
		dbClientFactoryFiltered: func() binlogplayer.DBClient {
			return &realDBClient{nolog: true}
		},
	}
	vp.vr.source.Filter = bls.Filter
	colInfoMap, err := vp.vr.buildColInfoMap(ctx)
	require.NoError(t, err)
	vp.vr.colInfoMap = colInfoMap
	vp.replicatorPlan, err = vp.vr.buildReplicatorPlan(vp.vr.source, vp.vr.colInfoMap, nil, vp.vr.stats,
		vp.vr.vre.env.CollationEnv(), vp.vr.vre.env.Parser())
	require.NoError(t, err)
	require.NoError(t, vp.applyEvent(ctx, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: tableName,
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT32},
				{Name: "uk", Type: querypb.Type_INT32},
			},
		},
	}, false))
	require.NoError(t, vp.dbClient.Rollback())
	return vp, qualifiedTableName
}

// TestCommitOrderDeadlockAbortsLaterTransaction reproduces, on a real InnoDB,
// the commit-order deadlocks that a unique secondary index and a DDL can
// cause, and pins that the parallel applier resolves them as MySQL's replica
// does: by rolling back the later transaction and applying it again once the
// earlier one has committed. Transaction 2 has applied and waits in the
// commitLoop for transaction 1 to commit, but transaction 1 inserts (4, 12)
// and waits on a lock transaction 2 holds: a cycle MySQL cannot see. Their
// writesets are disjoint, so nothing keeps them from running concurrently.
//
// With a unique secondary index, transaction 2 deletes the row with uk=10 and
// inserts another with uk=10 (as the applier does for a primary key change).
// Finding the delete-marked uk=10 entry, InnoDB takes next-key locks on the
// unique index, even under READ COMMITTED, that block inserting uk=12.
//
// With a DDL, transaction 2 inserts a row, so it holds a SHARED_WRITE
// metadata lock on the table until it commits. An ALTER TABLE from outside
// the stream waits behind it for an exclusive metadata lock, and transaction
// 1 waits behind the ALTER.
func TestCommitOrderDeadlockAbortsLaterTransaction(t *testing.T) {
	testCases := []struct {
		name      string
		tableName string
		// later are transaction 2's statements, with %s for the table.
		later []string
		// ddl, if set, runs from another connection, with %s for the table,
		// once transaction 2 has applied.
		ddl  string
		want string
	}{{
		name:      "unique key gap lock",
		tableName: "parallel_apply_commit_order_deadlock",
		later:     []string{"delete from %s where id = 1", "insert into %s values (2, 10)"},
		want:      "[[INT32(2) INT32(10)] [INT32(3) INT32(15)] [INT32(4) INT32(12)]]",
	}, {
		name:      "metadata lock",
		tableName: "parallel_apply_commit_order_deadlock_mdl",
		later:     []string{"insert into %s values (5, 50)"},
		ddl:       "alter table %s comment = 'commit order deadlock'",
		want:      "[[INT32(1) INT32(10)] [INT32(3) INT32(15)] [INT32(4) INT32(12)] [INT32(5) INT32(50)]]",
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			testCommitOrderDeadlockAbortsLaterTransaction(t, tc.tableName, tc.later, tc.ddl, tc.want)
		})
	}
}

func testCommitOrderDeadlockAbortsLaterTransaction(t *testing.T, tableName string, laterStatements []string, ddl, want string) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	vp, qualifiedTableName := newCommitOrderDeadlockVPlayer(t, ctx, tableName)
	var err error

	// Transaction 2, applied on a READ COMMITTED connection of its own and
	// waiting in the commitLoop for its turn.
	laterDB := &realDBClient{nolog: true}
	require.NoError(t, laterDB.Connect())
	t.Cleanup(laterDB.Close)
	_, err = laterDB.ExecuteFetch("set session transaction isolation level read committed", 1)
	require.NoError(t, err)
	laterClient := newVDBClient(laterDB, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
	require.NoError(t, laterClient.Begin())
	for _, statement := range laterStatements {
		_, err = laterClient.ExecuteFetch(fmt.Sprintf(statement, qualifiedTableName), 1)
		require.NoError(t, err)
	}

	var ddlErr chan error
	if ddl != "" {
		ddlDB := &realDBClient{nolog: true}
		require.NoError(t, ddlDB.Connect())
		t.Cleanup(ddlDB.Close)
		qr, err := ddlDB.ExecuteFetch("select connection_id()", 1)
		require.NoError(t, err)
		ddlConnID := qr.Rows[0][0].ToString()
		ddlErr = make(chan error, 1)
		go func() {
			_, err := ddlDB.ExecuteFetch(fmt.Sprintf(ddl, qualifiedTableName), 1)
			ddlErr <- err
		}()
		require.Eventually(t, func() bool {
			qr, err := env.Mysqld.FetchSuperQuery(ctx, "select state from information_schema.processlist where id = "+ddlConnID)
			return err == nil && len(qr.Rows) == 1 && qr.Rows[0][0].ToString() == "Waiting for table metadata lock"
		}, 30*time.Second, 10*time.Millisecond, "the DDL must wait on transaction 2's metadata lock")
	}

	pos1, err := binlogplayer.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	pos2, err := binlogplayer.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6")
	require.NoError(t, err)
	later := &applyTxn{
		order: 2,
		payload: &applyTxnPayload{
			pos:    pos2,
			client: laterClient,
			query: func(ctx context.Context, sql string) (*sqltypes.Result, error) {
				return laterClient.Execute(sql)
			},
			commit: laterClient.Commit,
		},
		done: make(chan struct{}, 1),
	}
	// Transaction 1, applied by a worker.
	earlier := &applyTxn{
		order:    1,
		writeset: []uint64{1},
		payload: &applyTxnPayload{
			pos: pos1,
			events: []*binlogdatapb.VEvent{{
				Type: binlogdatapb.VEventType_ROW,
				RowEvent: &binlogdatapb.RowEvent{
					TableName: tableName,
					RowChanges: []*binlogdatapb.RowChange{{
						After: &querypb.Row{Values: []byte("412"), Lengths: []int64{1, 2}},
					}},
				},
			}},
		},
		done: make(chan struct{}, 1),
	}

	logs := logtest.Capture(t, slog.LevelInfo)
	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 2)
	commitCh <- later
	worker, err := newApplyWorker(ctx, vp.vr)
	require.NoError(t, err)
	t.Cleanup(worker.close)
	// Registered after the connections' cleanups so it runs before them:
	// stop the loops before their connections are closed, even on failure.
	var loops sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		loops.Wait()
	})
	commitErr := make(chan error, 1)
	loops.Go(func() { commitErr <- vp.commitLoop(ctx, scheduler, commitCh) })
	require.NoError(t, scheduler.enqueue(earlier))
	workerErr := make(chan error, 1)
	loops.Go(func() { workerErr <- vp.workerLoop(ctx, scheduler, commitCh, worker) })

	require.Eventually(t, func() bool {
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return scheduler.lastCommittedOrder == 2
	}, 30*time.Second, 50*time.Millisecond, "both transactions must commit")
	select {
	case err := <-workerErr:
		require.FailNow(t, "the worker must resolve the lock wait, not fail", "%v", err)
	case err := <-commitErr:
		require.FailNow(t, "the commitLoop must not fail", "%v", err)
	default:
	}
	if ddlErr != nil {
		require.Eventually(t, func() bool { return len(ddlErr) == 1 }, 30*time.Second, 10*time.Millisecond, "the DDL must finish")
		require.NoError(t, <-ddlErr)
	}
	cancel()

	qr, err := env.Mysqld.FetchSuperQuery(context.Background(), "select id, uk from "+qualifiedTableName+" order by id")
	require.NoError(t, err)
	require.Equal(t, want, fmt.Sprintf("%v", qr.Rows))
	require.Positive(t, vp.vr.stats.ErrorCounts.Counts()["CommitOrderDeadlock"])

	// The lock wait's log names the stream, the error's code and the table,
	// and leaves out the error's text, which holds the statement with its
	// row values.
	const msg = "Parallel apply lock wait: aborting later uncommitted transactions"
	record := logs.Wait(t, msg)
	assert.EqualValues(t, vp.vr.id, record["stream_id"])
	assert.EqualValues(t, int(sqlerror.ERLockWaitTimeout), record["errno"])
	assert.Equal(t, "HY000", record["sqlstate"])
	assert.Equal(t, []any{tableName}, record["tables"])
	assert.EqualValues(t, 1, record["order"])
	assert.NotContains(t, record, "error")
	for _, record := range logs.Records(t) {
		if record["msg"] == msg {
			assert.NotContains(t, fmt.Sprint(record), "insert into")
		}
	}
}

// rowEventTxn builds a worker transaction of ROW events on tableName, each
// row change given as before and after (id, uk) values, or nil.
func rowEventTxn(order int64, writeset []uint64, pos replication.Position, tableName string, changes ...[2][]int) *applyTxn {
	row := func(values []int) *querypb.Row {
		if values == nil {
			return nil
		}
		id, uk := strconv.Itoa(values[0]), strconv.Itoa(values[1])
		return &querypb.Row{Values: []byte(id + uk), Lengths: []int64{int64(len(id)), int64(len(uk))}}
	}
	rowChanges := make([]*binlogdatapb.RowChange, 0, len(changes))
	for _, change := range changes {
		rowChanges = append(rowChanges, &binlogdatapb.RowChange{Before: row(change[0]), After: row(change[1])})
	}
	return &applyTxn{
		order:    order,
		writeset: writeset,
		payload: &applyTxnPayload{
			pos: pos,
			events: []*binlogdatapb.VEvent{{
				Type:     binlogdatapb.VEventType_ROW,
				RowEvent: &binlogdatapb.RowEvent{TableName: tableName, RowChanges: rowChanges},
			}},
		},
		done: make(chan struct{}, 1),
	}
}

// TestCommitOrderDeadlockAbortsTransactionHeldByWorker covers the other place
// a later transaction can hold its locks: applied by a worker that waits for
// its own previous transaction to commit before handing it over. The abort
// has to reach it there, as well as the previous transaction, buffered in the
// commitLoop.
//
// Worker 2 applies transaction 2 (an unrelated insert) and hands it to the
// commitLoop, then applies transaction 3, a primary key change from (1, 10)
// to (2, 10) that takes the gap locks on the unique index, and waits for
// transaction 2 to commit. Worker 1 then applies transaction 1, inserting
// uk=12, and waits on those locks.
func TestCommitOrderDeadlockAbortsTransactionHeldByWorker(t *testing.T) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	tableName := "parallel_apply_commit_order_deadlock_held"
	vp, qualifiedTableName := newCommitOrderDeadlockVPlayer(t, ctx, tableName)

	pos := func(gno int) replication.Position {
		p, err := binlogplayer.DecodePosition(fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", gno))
		require.NoError(t, err)
		return p
	}
	txn1 := rowEventTxn(1, []uint64{1}, pos(5), tableName, [2][]int{nil, {4, 12}})
	txn2 := rowEventTxn(2, []uint64{2}, pos(6), tableName, [2][]int{nil, {5, 50}})
	txn3 := rowEventTxn(3, []uint64{3}, pos(7), tableName, [2][]int{{1, 10}, {2, 10}})

	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 4)
	worker1, err := newApplyWorker(ctx, vp.vr)
	require.NoError(t, err)
	t.Cleanup(worker1.close)
	worker2, err := newApplyWorker(ctx, vp.vr)
	require.NoError(t, err)
	t.Cleanup(worker2.close)
	// Registered after the connections' cleanups so it runs before them:
	// stop the loops before their connections are closed, even on failure.
	var loops sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		loops.Wait()
	})
	commitErr := make(chan error, 1)
	loops.Go(func() { commitErr <- vp.commitLoop(ctx, scheduler, commitCh) })
	require.NoError(t, scheduler.enqueue(txn2))
	require.NoError(t, scheduler.enqueue(txn3))
	worker2Err := make(chan error, 1)
	loops.Go(func() { worker2Err <- vp.workerLoop(ctx, scheduler, commitCh, worker2) })
	// Wait for worker 2 to have taken both: it then holds transaction 3,
	// applied, while it waits for transaction 2 to commit.
	require.Eventually(t, func() bool {
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return scheduler.pendingCount == 0
	}, 30*time.Second, 10*time.Millisecond)

	require.NoError(t, scheduler.enqueue(txn1))
	worker1Err := make(chan error, 1)
	loops.Go(func() { worker1Err <- vp.workerLoop(ctx, scheduler, commitCh, worker1) })

	require.Eventually(t, func() bool {
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return scheduler.lastCommittedOrder == 3
	}, 30*time.Second, 50*time.Millisecond, "all three transactions must commit")
	for _, errCh := range []chan error{worker1Err, worker2Err, commitErr} {
		select {
		case err := <-errCh:
			require.FailNow(t, "the workers and the commitLoop must resolve the lock wait, not fail", "%v", err)
		default:
		}
	}
	cancel()

	qr, err := env.Mysqld.FetchSuperQuery(context.Background(), "select id, uk from "+qualifiedTableName+" order by id")
	require.NoError(t, err)
	require.Equal(t, "[[INT32(2) INT32(10)] [INT32(3) INT32(15)] [INT32(4) INT32(12)] [INT32(5) INT32(50)]]", fmt.Sprintf("%v", qr.Rows))
	require.Positive(t, vp.vr.stats.ErrorCounts.Counts()["CommitOrderDeadlock"])
}

// TestCommitOrderDeadlockReapplyAbortsTxnInCommitCh covers the commitLoop's
// own reapply hitting a lock wait. Transaction 1, aborted while buffered, is
// replayed by the commitLoop at its turn. Transaction 2 began applying after
// that abort (dispatch resumes once the abort's requester commits), took the
// gap locks transaction 1 needs, and was handed to the commitLoop, where it
// still sits in commitCh. The commitLoop is not reading commitCh while it
// replays, so its own abort has to reach the transactions waiting there.
// Transaction 1 has a second statement after the one that waits, which the
// replay that follows must still apply, batching or not.
func TestCommitOrderDeadlockReapplyAbortsTxnInCommitCh(t *testing.T) {
	for _, batched := range []bool{false, true} {
		t.Run(fmt.Sprintf("batched=%v", batched), func(t *testing.T) {
			testCommitOrderDeadlockReapplyAbortsTxnInCommitCh(t, batched)
		})
	}
}

func testCommitOrderDeadlockReapplyAbortsTxnInCommitCh(t *testing.T, batched bool) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	tableName := fmt.Sprintf("parallel_apply_commit_order_deadlock_reapply_%v", batched)
	vp, qualifiedTableName := newCommitOrderDeadlockVPlayer(t, ctx, tableName)

	// Transaction 1: applied, then rolled back by an earlier abort.
	firstClient, err := createWorkerConn(ctx, vp.vr)
	require.NoError(t, err)
	t.Cleanup(firstClient.Close)
	require.NoError(t, firstClient.Begin())
	_, err = firstClient.ExecuteFetch("insert into "+qualifiedTableName+" values (4, 12)", 1)
	require.NoError(t, err)
	_, err = firstClient.ExecuteFetch("insert into "+qualifiedTableName+" values (6, 60)", 1)
	require.NoError(t, err)
	require.NoError(t, firstClient.Rollback())
	if batched {
		// Small enough that the replay sends the first statement on its own
		// before it buffers the second, as it does for a transaction larger
		// than the connection's batch limit.
		require.NoError(t, firstClient.SetMultiStatements(true))
		firstClient.maxBatchSize = beginStmtLen + int64(len("insert into "+qualifiedTableName+" values (4, 12)")) + 2
	}

	// Transaction 2: applied after that abort, holding the gap locks.
	secondClient, err := createWorkerConn(ctx, vp.vr)
	require.NoError(t, err)
	t.Cleanup(secondClient.Close)
	require.NoError(t, secondClient.Begin())
	_, err = secondClient.ExecuteFetch("delete from "+qualifiedTableName+" where id = 1", 1)
	require.NoError(t, err)
	_, err = secondClient.ExecuteFetch("insert into "+qualifiedTableName+" values (2, 10)", 1)
	require.NoError(t, err)

	pos1, err := binlogplayer.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	pos2, err := binlogplayer.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6")
	require.NoError(t, err)
	first := &applyTxn{order: 1, done: make(chan struct{}, 1), payload: &applyTxnPayload{
		pos: pos1, client: firstClient, aborted: true,
		query:  func(ctx context.Context, sql string) (*sqltypes.Result, error) { return firstClient.Execute(sql) },
		commit: firstClient.Commit,
	}}
	second := &applyTxn{order: 2, done: make(chan struct{}, 1), payload: &applyTxnPayload{
		pos: pos2, client: secondClient,
		query:  func(ctx context.Context, sql string) (*sqltypes.Result, error) { return secondClient.Execute(sql) },
		commit: secondClient.Commit,
	}}

	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 8)
	commitCh <- first
	commitCh <- second
	// Registered after the connections' cleanups so it runs before them.
	var loops sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		loops.Wait()
	})
	commitErr := make(chan error, 1)
	loops.Go(func() { commitErr <- vp.commitLoop(ctx, scheduler, commitCh) })

	require.Eventually(t, func() bool {
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return scheduler.lastCommittedOrder == 2
	}, 30*time.Second, 50*time.Millisecond, "both transactions must commit")
	select {
	case err := <-commitErr:
		require.FailNow(t, "the commitLoop must resolve the lock wait, not fail", "%v", err)
	default:
	}
	cancel()

	qr, err := env.Mysqld.FetchSuperQuery(context.Background(), "select id, uk from "+qualifiedTableName+" order by id")
	require.NoError(t, err)
	require.Equal(t, "[[INT32(2) INT32(10)] [INT32(3) INT32(15)] [INT32(4) INT32(12)] [INT32(6) INT32(60)]]", fmt.Sprintf("%v", qr.Rows))
	require.Positive(t, vp.vr.stats.ErrorCounts.Counts()["CommitOrderDeadlock"], "the replay must have waited on transaction 2's locks")
}

// hookedDBClient is a realDBClient that calls hook before each statement it
// executes, each one of a batch included, and committed after each successful
// COMMIT, with the number of position updates in the transaction.
type hookedDBClient struct {
	*realDBClient
	hook       func(query string)
	committed  func(posUpdates int)
	posUpdates int
}

func (dbc *hookedDBClient) Begin() error {
	_, err := dbc.ExecuteFetch("begin", 1)
	return err
}

func (dbc *hookedDBClient) ExecuteFetch(query string, maxrows int) (*sqltypes.Result, error) {
	dbc.hook(query)
	qr, err := dbc.realDBClient.ExecuteFetch(query, maxrows)
	if err != nil {
		return nil, err
	}
	switch {
	case query == "begin":
		dbc.posUpdates = 0
	case strings.HasPrefix(query, "update _vt.vreplication set pos="):
		dbc.posUpdates++
	case query == "commit":
		dbc.committed(dbc.posUpdates)
		dbc.posUpdates = 0
	}
	return qr, nil
}

func (dbc *hookedDBClient) ExecuteFetchMulti(query string, maxrows int) ([]*sqltypes.Result, error) {
	queries, err := sqlparser.NewTestParser().SplitStatementToPieces(query)
	if err != nil {
		return nil, err
	}
	results := make([]*sqltypes.Result, 0, len(queries))
	for _, query := range queries {
		qr, err := dbc.ExecuteFetch(query, maxrows)
		if err != nil {
			return nil, err
		}
		results = append(results, qr)
	}
	return results, nil
}

// TestCommitLockWaitAppliesTransactionAgain checks, on a real MySQL, that the
// stream goes on when the position update or the COMMIT of a worker
// transaction waits for a lock past the worker connection's timeout: the
// transaction is applied again until it commits, with its rows and position,
// once. Another connection takes the lock right before the statement: the lock
// on the stream's row, as the throttler's time_throttled write does on the
// stream's main connection, or a global read lock, as a backup does. After a
// COMMIT that times out behind the latter, MySQL has already rolled the rows
// back.
func TestCommitLockWaitAppliesTransactionAgain(t *testing.T) {
	const posUpdate = "update _vt.vreplication set pos="
	rowLock := []string{"begin", "update _vt.vreplication set time_throttled = 1 where id = %d"}
	globalLock := []string{"flush tables with read lock"}
	testCases := []struct {
		name string
		// lockBefore is the prefix of the first transaction's statement that
		// has to wait, and lock the statements that take the lock, with %d for
		// the stream's id.
		lockBefore string
		lock       []string
		// skipped is whether the first transaction has only a statement that
		// the applier skips, so its position is all there is to save.
		skipped bool
		// stop is whether the first transaction reaches the stop position.
		stop bool
	}{
		{name: "position update", lockBefore: posUpdate, lock: rowLock},
		{name: "commit", lockBefore: "commit", lock: globalLock},
		{name: "commit at the stop position", lockBefore: "commit", lock: globalLock, stop: true},
		{name: "position update without rows", lockBefore: posUpdate, lock: rowLock, skipped: true},
	}
	for i, tc := range testCases {
		for _, batched := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/batched=%v", tc.name, batched), func(t *testing.T) {
				tableName := fmt.Sprintf("parallel_apply_commit_lock_wait_%d_%v", i, batched)
				testCommitLockWaitAppliesTransactionAgain(t, tableName, batched, tc.lockBefore, tc.lock, tc.skipped, tc.stop)
			})
		}
	}
}

func testCommitLockWaitAppliesTransactionAgain(
	t *testing.T, tableName string, batched bool, lockBefore string, lock []string, skipped, stop bool,
) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	vp, qualifiedTableName := newCommitOrderDeadlockVPlayer(t, ctx, tableName)
	vp.vr.storeState(binlogdatapb.VReplicationWorkflowState_Running)
	vp.batchMode = batched
	vp.vr.workflowConfig.ExperimentalFlags &^= vttablet.VReplicationExperimentalFlagVPlayerBatching
	if batched {
		vp.vr.workflowConfig.ExperimentalFlags |= vttablet.VReplicationExperimentalFlagVPlayerBatching
	}

	// Closing this connection releases the lock.
	locker, err := env.Mysqld.GetDbaConnection(ctx)
	require.NoError(t, err)
	t.Cleanup(locker.Close)
	locked := make(chan error, 1)
	takeLock := sync.OnceFunc(func() {
		for _, query := range lock {
			query = strings.ReplaceAll(query, "%d", strconv.Itoa(int(vp.vr.id)))
			if _, err := locker.ExecuteFetch(query, 1, false); err != nil {
				locked <- err
				return
			}
		}
		locked <- nil
	})
	var posUpdatesMu sync.Mutex
	var posUpdates []int
	vp.vr.vre.dbClientFactoryFiltered = func() binlogplayer.DBClient {
		return &hookedDBClient{
			realDBClient: &realDBClient{nolog: true},
			hook: func(query string) {
				if strings.HasPrefix(query, lockBefore) {
					takeLock()
				}
			},
			committed: func(count int) {
				posUpdatesMu.Lock()
				defer posUpdatesMu.Unlock()
				posUpdates = append(posUpdates, count)
			},
		}
	}

	positions := make([]replication.Position, 0, 2)
	for _, gno := range []int{5, 6} {
		pos, err := binlogplayer.DecodePosition(fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", gno))
		require.NoError(t, err)
		positions = append(positions, pos)
	}
	// An insert fails when it is applied a second time without a rollback.
	first := rowEventTxn(1, []uint64{1}, positions[0], tableName, [2][]int{nil, {5, 50}}, [2][]int{nil, {6, 60}})
	want := []string{"1:10", "3:15", "5:50", "6:60"}
	if skipped {
		first.payload.events = []*binlogdatapb.VEvent{{
			Type: binlogdatapb.VEventType_INSERT, Statement: "insert into mysql.rds_heartbeat2 values (1)",
		}}
		want = []string{"1:10", "3:15"}
	}
	txns := []*applyTxn{first}
	if stop {
		vp.stopPos = positions[0]
		vp.saveStop = true
	} else {
		// The next transaction uses the worker's other connection.
		txns = append(txns, rowEventTxn(2, []uint64{2}, positions[1], tableName, [2][]int{nil, {7, 70}}))
		want = append(want, "7:70")
	}

	logs := logtest.Capture(t, slog.LevelWarn)
	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 4)
	worker, err := newApplyWorker(ctx, vp.vr)
	require.NoError(t, err)
	t.Cleanup(worker.close)
	// Registered after the connections' cleanups so it runs before them.
	var loops sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		locker.Close()
		loops.Wait()
	})
	for _, txn := range txns {
		require.NoError(t, scheduler.enqueue(txn))
	}
	commitErr := make(chan error, 1)
	workerErr := make(chan error, 1)
	loops.Go(func() { commitErr <- vp.commitLoop(ctx, scheduler, commitCh) })
	loops.Go(func() { workerErr <- vp.workerLoop(ctx, scheduler, commitCh, worker) })

	select {
	case err := <-locked:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for the statement that has to wait")
	}
	// Keep the lock until a second attempt has waited for it too. Behind the
	// global read lock, that one waits when it applies the rows.
	require.Eventually(t, func() bool {
		counts := vp.vr.stats.ErrorCounts.Counts()
		return len(commitErr) > 0 || counts["CommitLockWait"]+counts["CommitOrderDeadlock"] >= 2
	}, 30*time.Second, 10*time.Millisecond, "the commit must be tried again")
	require.Empty(t, commitErr, "the commitLoop must not fail")
	scheduler.mu.Lock()
	require.Zero(t, scheduler.lastCommittedOrder)
	scheduler.mu.Unlock()
	if stop {
		assert.Equal(t, "Running", vp.vr.stats.State.Load(), "the stream has not stopped yet")
	}
	locker.Close()

	last := int64(len(txns))
	require.Eventually(t, func() bool {
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return scheduler.lastCommittedOrder == last || len(commitErr) > 0
	}, 30*time.Second, 10*time.Millisecond, "every transaction must commit")
	if stop {
		select {
		case err := <-commitErr:
			require.ErrorIs(t, err, io.EOF)
		case <-time.After(30 * time.Second):
			require.FailNow(t, "the commitLoop must end at the stop position")
		}
	}
	require.Empty(t, commitErr, "the commitLoop must not fail")
	require.Empty(t, workerErr, "the worker must not fail")

	qr, err := env.Mysqld.FetchSuperQuery(t.Context(), "select id, uk from "+qualifiedTableName+" order by id")
	require.NoError(t, err)
	got := make([]string, 0, len(qr.Rows))
	for _, row := range qr.Rows {
		got = append(got, row[0].ToString()+":"+row[1].ToString())
	}
	assert.Equal(t, want, got)
	posUpdatesMu.Lock()
	assert.Equal(t, slices.Repeat([]int{1}, len(txns)), posUpdates,
		"each transaction commits once, with one position update")
	posUpdatesMu.Unlock()
	qr, err = env.Mysqld.FetchSuperQuery(t.Context(), fmt.Sprintf(
		"select pos, state, (select count(*) from _vt.vreplication_log where vrepl_id = v.id and state = 'Stopped') "+
			"from _vt.vreplication v where id = %d", vp.vr.id))
	require.NoError(t, err)
	require.Len(t, qr.Rows, 1)
	savedPos, err := binlogplayer.DecodePosition(qr.Rows[0][0].ToString())
	require.NoError(t, err)
	assert.Equal(t, positions[len(txns)-1], savedPos)
	if stop {
		assert.Equal(t, "Stopped", vp.vr.stats.State.Load())
		assert.Equal(t, "Stopped", qr.Rows[0][1].ToString())
		assert.Equal(t, "1", qr.Rows[0][2].ToString(), "the stop is logged with the transaction that commits")
	}

	counts := vp.vr.stats.ErrorCounts.Counts()
	assert.Positive(t, counts["CommitLockWait"])
	assert.Zero(t, counts["Apply"])
	record := logs.Wait(t, "Parallel apply: a commit waited too long for a lock, applying its transaction again")
	assert.EqualValues(t, vp.vr.id, record["stream_id"])
	assert.EqualValues(t, int(sqlerror.ERLockWaitTimeout), record["errno"])
	assert.NotContains(t, record, "error")
}

// TestCommitOrderDeadlockStress runs transactions that change primary keys
// (deleting and reinserting a unique key value) and insert into the
// neighbouring unique key gaps, with disjoint writesets, through eight
// workers and the commitLoop on a real InnoDB, in random order, batching and
// not. Commit-order deadlocks happen along the way; every transaction must
// still commit, once, with the same result as applying them serially.
func TestCommitOrderDeadlockStress(t *testing.T) {
	for _, batching := range []bool{false, true} {
		for seed := int64(1); seed <= 3; seed++ {
			t.Run(fmt.Sprintf("batching=%v/seed=%d", batching, seed), func(t *testing.T) {
				testCommitOrderDeadlockStress(t, batching, seed)
			})
		}
	}
}

func testCommitOrderDeadlockStress(t *testing.T, batching bool, seed int64) {
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	tableName := fmt.Sprintf("parallel_apply_commit_order_deadlock_stress_%v_%d", batching, seed)
	vp, qualifiedTableName := newCommitOrderDeadlockVPlayer(t, ctx, tableName)
	vp.vr.workflowConfig.ParallelReplicationWorkers = 8
	if batching {
		vp.vr.workflowConfig.ExperimentalFlags |= vttablet.VReplicationExperimentalFlagVPlayerBatching
		vp.batchMode = true
	} else {
		vp.vr.workflowConfig.ExperimentalFlags &^= vttablet.VReplicationExperimentalFlagVPlayerBatching
		vp.batchMode = false
	}

	const keys = 15
	rows := make([]string, 0, keys)
	for i := 1; i <= keys; i++ {
		rows = append(rows, fmt.Sprintf("(%d, %d)", i*100, i*100))
	}
	execStatements(t, []string{
		"delete from " + qualifiedTableName,
		"insert into " + qualifiedTableName + " values " + strings.Join(rows, ", "),
	})

	// For each key: move its row to a new primary key, keeping the unique
	// value, and insert rows with unique values on either side of it.
	var changes [][][2][]int
	for i := 1; i <= keys; i++ {
		changes = append(changes,
			[][2][]int{{{i * 100, i * 100}, {i*100 + 1, i * 100}}},
			[][2][]int{{nil, {1000000 + i, i*100 + 30}}},
			[][2][]int{{nil, {2000000 + i, i*100 - 30}}},
		)
	}
	rand.New(rand.NewPCG(uint64(seed), uint64(seed))).Shuffle(len(changes), func(a, b int) {
		changes[a], changes[b] = changes[b], changes[a]
	})

	scheduler := newApplyScheduler(ctx)
	commitCh := make(chan *applyTxn, 16)
	workers := make([]*applyWorker, 0, 8)
	for range 8 {
		worker, err := newApplyWorker(ctx, vp.vr)
		require.NoError(t, err)
		t.Cleanup(worker.close)
		workers = append(workers, worker)
	}
	// Registered after the connections' cleanups so it runs before them.
	var loops sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		loops.Wait()
	})
	loopErr := make(chan error, len(workers)+1)
	loops.Go(func() { loopErr <- vp.commitLoop(ctx, scheduler, commitCh) })
	for i, change := range changes {
		order := int64(i + 1)
		pos, err := binlogplayer.DecodePosition(fmt.Sprintf("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-%d", 4+order))
		require.NoError(t, err)
		require.NoError(t, scheduler.enqueue(rowEventTxn(order, []uint64{uint64(order)}, pos, tableName, change...)))
	}
	for _, worker := range workers {
		loops.Go(func() { loopErr <- vp.workerLoop(ctx, scheduler, commitCh, worker) })
	}

	last := int64(len(changes))
	require.Eventually(t, func() bool {
		select {
		case err := <-loopErr:
			require.FailNow(t, "a worker or the commitLoop failed", "%v", err)
		default:
		}
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return scheduler.lastCommittedOrder == last
	}, 120*time.Second, 50*time.Millisecond, "every transaction must commit")
	cancel()

	qr, err := env.Mysqld.FetchSuperQuery(context.Background(), "select id, uk from "+qualifiedTableName+" order by id")
	require.NoError(t, err)
	got := make([]string, 0, len(qr.Rows))
	for _, row := range qr.Rows {
		got = append(got, row[0].ToString()+":"+row[1].ToString())
	}
	want := make([]string, 0, len(changes))
	for i := 1; i <= keys; i++ {
		want = append(want, fmt.Sprintf("%d:%d", i*100+1, i*100), fmt.Sprintf("%d:%d", 1000000+i, i*100+30), fmt.Sprintf("%d:%d", 2000000+i, i*100-30))
	}
	slices.Sort(got)
	slices.Sort(want)
	require.Equal(t, want, got)
}

// TestCommitLoopAbortSkipsTransactionThatNeverBegan pins that a commit-order
// deadlock abort leaves alone a buffered worker transaction that never began
// a MySQL transaction (e.g. one whose events were all skipped statement DML):
// it holds no locks, so it cannot block the transaction that requested the
// abort, and it has no recorded statements to replay. The commitLoop saves
// its position in a transaction of its own, as it does without an abort.
func TestCommitLoopAbortSkipsTransactionThatNeverBegan(t *testing.T) {
	ctx := testCtx(t)
	vp, _ := testVPlayer(t)
	scheduler := newApplyScheduler(ctx)

	pos1, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
	require.NoError(t, err)
	pos2, err := replication.DecodePosition("MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-6")
	require.NoError(t, err)

	newTxn := func(order int64, pos replication.Position, begin bool) (*applyTxn, *recordingDBClient) {
		recording := &recordingDBClient{}
		client := newVDBClient(recording, vp.vr.stats, vp.vr.workflowConfig.RelayLogMaxItems)
		client.maxBatchSize = 1024
		if begin {
			require.NoError(t, client.Begin())
			require.NoError(t, client.AddQueryToTrxBatch("insert into t values (1)"))
		}
		return &applyTxn{
			order:   order,
			payload: &applyTxnPayload{pos: pos, timestamp: 100, client: client},
			done:    make(chan struct{}, 1),
		}, recording
	}
	first, _ := newTxn(1, pos1, true)
	unstarted, unstartedRecording := newTxn(2, pos2, false)

	// The transaction ordered first requests an abort, which covers the
	// unstarted one.
	scheduler.requestAbortAfter(1)

	commitCh := make(chan *applyTxn, 2)
	commitCh <- unstarted
	commitCh <- first
	close(commitCh)
	require.NoError(t, vp.commitLoop(ctx, scheduler, commitCh))

	scheduler.mu.Lock()
	require.Equal(t, int64(2), scheduler.lastCommittedOrder)
	scheduler.mu.Unlock()
	require.Len(t, unstartedRecording.queries, 1)
	assert.Contains(t, unstartedRecording.queries[0], "update _vt.vreplication set pos=")
}
