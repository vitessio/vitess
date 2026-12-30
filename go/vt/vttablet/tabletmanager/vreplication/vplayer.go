/*
Copyright 2019 The Vitess Authors.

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
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/tb"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vterrors"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const failedToRecordHeartbeatMsg = "failed to record heartbeat"

// replicatePhase is the phase of the vplayer that runs once the copy phase is
// done, as opposed to the catch-up and fast-forward of the copy phase.
const replicatePhase = "replicate"

var (
	// At what point should we consider the vplayer to be stalled and return an error.
	// 5 minutes is well beyond a reasonable amount of time for a transaction to be
	// replicated.
	vplayerProgressDeadline = time.Duration(5 * time.Minute)

	// The error to return when we have detected a stall in the vplayer.
	errVPlayerStalled = errors.New("progress stalled; vplayer was unable to replicate the transaction in a timely manner; examine the target mysqld instance health and the replicated queries' EXPLAIN output to see why queries are taking unusually long")

	// vplayerThrottleEpoch is the reference instant for throttle-denial
	// offsets: it carries a monotonic clock reading, so durations measured
	// against it are immune to wall clock steps in either direction.
	vplayerThrottleEpoch = time.Now()
)

// vplayer replays binlog events by pulling them from a vstreamer.
type vplayer struct {
	vr        *vreplicator
	startPos  replication.Position
	stopPos   replication.Position
	saveStop  bool
	copyState map[string]*sqltypes.Result

	replicatorPlan    *ReplicatorPlan
	tablePlansMu      *sync.RWMutex
	tablePlans        map[string]*TablePlan
	tablePlansVersion *atomic.Int64

	// These are set when creating the VPlayer based on whether the VPlayer
	// is in batch (stmt and trx) execution mode or not.
	query    func(ctx context.Context, sql string) (*sqltypes.Result, error)
	commit   func() error
	dbClient *vdbClient
	// warnedUnknownEventTypes holds the vevent types the serial applier has
	// already warned about skipping.
	warnedUnknownEventTypes map[binlogdatapb.VEventType]struct{}

	// If the VPlayer is in batch mode, we accumulate each transaction's statements
	// that are then sent as a single multi-statement protocol request to the database.
	batchMode bool
	// maxBatchSize is the size a transaction's batch may reach before it is sent,
	// and is zero when this player does not batch. It is handed to the client by
	// setConnectionBatchMode, once the connection is known to accept a batch.
	maxBatchSize int64

	pos replication.Position
	// unsavedEvent is set any time we skip an event without
	// saving, which is on an empty commit.
	// If nothing else happens for idleTimeout since timeLastSaved,
	// the position of the unsavedEvent gets saved.
	unsavedEvent *binlogdatapb.VEvent
	// timeLastSaved tracks when the latest pending position was durably saved.
	// Older saves behind a later unsavedEvent must not refresh it.
	timeLastSaved time.Time
	// committed is whether the parallel applier has committed a transaction with
	// row changes, or got past a DDL that it ran, so a new run doesn't start with
	// the same work. A transaction whose rows the filter dropped doesn't count, even
	// if its position was saved or a worker applied its FIELD event: each run can
	// commit the next one of these without ever getting past the transaction that
	// follows them.
	committed bool
	// lagSnapshot packs the parallel applier's last timestamp seen and clock
	// offset to the source tablet into a single atomic struct. Storing them
	// together (vs two independent atomic.Int64 fields) prevents its
	// throttled-path lag estimator from seeing a torn pair (new ts with
	// stale offset, or vice versa) when the commitLoop's updateLag races
	// with the scheduleLoop's reader. The serial applier keeps its own.
	lagSnapshot *atomic.Pointer[lagSnapshot]
	// numAccumulatedHeartbeats keeps track of how many heartbeats have been received since we updated the time_updated column of _vt.vreplication
	numAccumulatedHeartbeats int

	// canAcceptStmtEvents is set to true if the current player can accept events in statement mode. Only true for filters that are match all.
	canAcceptStmtEvents bool

	phase string

	throttlerAppName string
	// lastThrottledNano is when applyEvents was last denied by the
	// throttler, as monotonic nanoseconds since vplayerThrottleEpoch.
	// The relay log uses it to defer the stall verdict: a
	// throttle-denied applier does not drain the relay log, so that
	// time must not count toward vplayerProgressDeadline.
	lastThrottledNano atomic.Int64

	serialMu      *sync.Mutex
	parallelOrder *atomic.Int64

	// fkRefs maps child table name → FK constraints for that table.
	// Used by the parallel applier to generate writeset keys that
	// create conflicts between child and parent table transactions.
	fkRefs map[string][]fkConstraintRef
	// parentFKRefs is the reverse map: parent table name → FK constraints
	// that reference it. Used to generate parent-side writeset keys that
	// match child FK keys, ensuring correct conflict detection even when
	// FKs reference non-PK unique keys.
	parentFKRefs map[string][]parentFKRef
	// cascadeUnsafeTables holds tables whose changes can implicitly modify
	// rows their own row events never mention, via cascading referential
	// actions or triggers, with the reason for each. Transactions touching
	// them must go through the global path — their writeset cannot cover the
	// child rows the cascade deletes or rewrites (nor any grandchild rows
	// those changes lock), nor the rows a trigger touches. It also holds
	// both tables of an FK whose column definitions writeset hashing cannot
	// match. See buildCascadeUnsafeTables.
	//
	// Like fkRefs, it is read when the parallel applier starts and after a
	// DDL that the stream executes. The triggers are also read again every
	// triggerRefreshInterval: one added outside the stream need not cause an
	// error, which would make the stream fall back to the serial applier.
	cascadeUnsafeTables map[string]string
	// targetHasTriggers is whether any table on the target has a trigger. It is
	// read with cascadeUnsafeTables.
	targetHasTriggers bool
	// postDDLDroppedTables records dropped table names from executed DDLs so the
	// parallel scheduler can clear post-DDL barriers without mutating tablePlans.
	postDDLDroppedTables map[string]struct{}
	// postDDLStalePlans records the still-stale table plans left behind by the
	// most recently executed EXEC* DDLs. scheduleLoop snapshots this under
	// serialMu so commitLoop can publish real runtime DDL effects without
	// racing the scheduler.
	postDDLStalePlans map[string]postDDLStalePlan
	// postDDLConservative keeps unknown DDL barriers fail-closed until every
	// currently tracked plan refreshes.
	postDDLConservative bool
	// targetSchemaVersion counts the DDLs that the parallel applier ran on the
	// target, including those that EXEC_IGNORE skipped after an error. A DDL
	// can change the unique keys behind a table's name without a barrier entry
	// for its plan, as when a new table is renamed onto a dropped table's name,
	// and a skipped one can mean that the target had already changed. So a
	// FIELD event only reuses the unique-key analysis of the table's last plan
	// if no DDL ran since (see TablePlan.targetSchemaVersion). serialMu guards
	// it, and each worker's view gets a copy per transaction. That copy stays
	// current, because a DDL runs alone.
	targetSchemaVersion int64
	// pendingFieldRefreshTables tracks tables whose FIELD refresh was scheduled
	// but has not committed yet, so later row transactions do not hash against a
	// still-cold table-plan cache.
	pendingFieldRefreshTables map[string]int

	// idStr is vp.idStr, cached to avoid repeated
	// conversions on every lag gauge update.
	idStr string
}

// lagSnapshot pairs the most-recent source-side timestamp seen by the
// applier with the corresponding clock offset to the source. It is stored
// behind an atomic.Pointer so readers always see a consistent (ts, offset)
// pair instead of a torn mix from two concurrent writers.
type lagSnapshot struct {
	timestampNs int64
	offsetNs    int64
}

// loadLagSnapshot returns the latest snapshot, or a zero-value snapshot if
// nothing has been stored yet. Callers can compare timestampNs against zero
// to detect "no data yet".
func (vp *vplayer) loadLagSnapshot() lagSnapshot {
	snap := vp.lagSnapshot.Load()
	if snap == nil {
		return lagSnapshot{}
	}
	return *snap
}

// storeLagSnapshot atomically replaces the lag snapshot with a new (ts, offset)
// pair. A reader's loadLagSnapshot will either see the entire previous
// snapshot or the entire new one — never a mix.
func (vp *vplayer) storeLagSnapshot(timestampNs, offsetNs int64) {
	vp.lagSnapshot.Store(&lagSnapshot{timestampNs: timestampNs, offsetNs: offsetNs})
}

// NoForeignKeyCheckFlagBitmask is the bitmask for the 2nd bit (least significant) of the flags in a binlog row event.
// This bit is set if foreign key checks are disabled.
const NoForeignKeyCheckFlagBitmask uint32 = 1 << 1

// newVPlayer creates a new vplayer. Parameters:
// vreplicator: the outer replicator. It's used for common functions like setState.
//
//	Also used to access the engine for registering journal events.
//
// settings: current settings read from _vt.vreplication.
// copyState: if set, contains the list of tables yet to be copied, or in the process
//
//	of being copied. If copyState is non-nil, the plans generated make sure that
//	replication is only applied to parts that have been copied so far.
//
// pausePos: if set, replication will stop at that position without updating the state to "Stopped".
//
//	This is used by the fastForward function during copying.
func newVPlayer(vr *vreplicator, settings binlogplayer.VRSettings, copyState map[string]*sqltypes.Result, pausePos replication.Position, phase string) *vplayer {
	saveStop := true
	if !pausePos.IsZero() {
		settings.StopPos = pausePos
		saveStop = false
	}
	log.Info("Starting VReplication player",
		vr.logAttrs(
			slog.String("start_position", replication.EncodePosition(settings.StartPos)),
			slog.String("stop_position", replication.EncodePosition(settings.StopPos)),
		)...)
	log.Debug("Starting VReplication player", vr.logAttrs(slog.String("filter", fmt.Sprintf("%+v", vr.source.Filter)))...)
	queryFunc := func(ctx context.Context, sql string) (*sqltypes.Result, error) {
		return vr.dbClient.ExecuteWithRetry(ctx, sql)
	}
	commitFunc := func() error {
		return vr.dbClient.Commit()
	}
	// We only do batching in the running/replicating phase.
	batchMode := len(copyState) == 0 && vr.workflowConfig.ExperimentalFlags&vttablet.VReplicationExperimentalFlagVPlayerBatching != 0

	var maxBatchSize int64
	if batchMode {
		maxBatchSize = vr.maxQuerySize(vr.dbClient)
		queryFunc = func(ctx context.Context, sql string) (*sqltypes.Result, error) {
			if !vr.dbClient.InTransaction { // Should be sent down the wire immediately
				return vr.dbClient.Execute(sql)
			}
			return nil, vr.dbClient.AddQueryToTrxBatch(sql) // Should become part of the trx batch
		}
		commitFunc = func() error {
			return vr.dbClient.CommitTrxQueryBatch() // Commit the current trx batch
		}
	}

	return &vplayer{
		vr:                        vr,
		startPos:                  settings.StartPos,
		pos:                       settings.StartPos,
		stopPos:                   settings.StopPos,
		saveStop:                  saveStop,
		copyState:                 copyState,
		timeLastSaved:             time.Now(),
		lagSnapshot:               &atomic.Pointer[lagSnapshot]{},
		tablePlansMu:              &sync.RWMutex{},
		tablePlans:                make(map[string]*TablePlan),
		tablePlansVersion:         &atomic.Int64{},
		serialMu:                  &sync.Mutex{},
		parallelOrder:             &atomic.Int64{},
		phase:                     phase,
		throttlerAppName:          throttlerapp.VPlayerName.ConcatenateString(vr.throttlerAppName()),
		pendingFieldRefreshTables: make(map[string]int),
		query:                     queryFunc,
		commit:                    commitFunc,
		batchMode:                 batchMode,
		maxBatchSize:              maxBatchSize,
		dbClient:                  vr.dbClient,
		idStr:                     strconv.Itoa(int(vr.id)),
	}
}

// setConnectionBatchMode lets the connection send several statements in a
// single query while, and only while, this player batches transactions, and
// hands the client the batch size to match.
//
// The connection is shared by the copy and the replicate phase, which do not
// batch alike, and a re-created connection comes back through here when the
// controller restarts the workflow, so the state is set for every run rather
// than once per connection.
//
// The client is only allowed to build a batch after the connection has accepted
// one, so that the two can never disagree: an error here leaves the client
// unable to batch rather than batching onto a connection that would reject it.
// A player that batches gives the capability back with clearConnectionBatchMode
// once it is done with it, and a player that does not batch takes it away here,
// so a connection only carries it while a batch can actually be sent.
func (vp *vplayer) setConnectionBatchMode() error {
	// Take the ability to build a batch away for the duration of the exchange,
	// so that a failure can never leave the client batching onto a connection
	// whose state we did not get to set.
	vp.vr.dbClient.maxBatchSize = 0

	if err := vp.vr.dbClient.SetMultiStatements(vp.batchMode); err != nil {
		return multiStatementsConfigError(err, vp.vr.dbClient)
	}

	vp.vr.dbClient.maxBatchSize = vp.maxBatchSize
	return nil
}

// multiStatementsConfigError classifies a failure to change a connection's
// multi statement support.
func multiStatementsConfigError(err error, client *vdbClient) error {
	if sqlerror.IsConnErr(err) || client.IsClosed() {
		// Losing the connection says nothing about whether it could have
		// batched. The client already dropped it, so the workflow gets a new
		// one on the next run: keep the error as it came so that it is
		// retried rather than ending the workflow. The connection is also
		// dropped when the server's answer leaves its state unknown, which
		// is not reported as a connection error, so ask the client too.
		return vterrors.Wrapf(err, "failed to configure multi statement support for the vplayer")
	}
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "failed to configure multi statement support for the vplayer (%v); clear the vplayer batching bit (%d) of --vreplication-experimental-flags to replay without batching",
		err, vttablet.VReplicationExperimentalFlagVPlayerBatching)
}

// clearConnectionBatchMode takes the ability to send several statements in a
// single query away again, once this player is done with it, so that a
// connection outlives the capability by as little as possible.
//
// The client loses the ability to build a batch before the connection loses the
// ability to run one, so that the two can never disagree. A failure is logged
// rather than returned: the player is on its way out and has an error of its own
// to report, and the next one sets the state it needs from scratch.
func (vp *vplayer) clearConnectionBatchMode() {
	vp.vr.dbClient.maxBatchSize = 0

	// A connection that is already gone took the capability with it, and closing
	// it leaves the capability it negotiated on record, so asking would write to
	// a dead connection for nothing. This is the ordinary outcome whenever the
	// query that ended the run is what killed the connection.
	if vp.vr.dbClient.IsClosed() {
		return
	}

	if err := vp.vr.dbClient.SetMultiStatements(false); err != nil {
		log.Warn("failed to disable multi statement support",
			vp.vr.logAttrs(
				slog.Any("error", err),
			)...)
	}
}

// writesetFieldsMatch reports whether two streamed field lists have the same
// names, types, column types, collations and nullability, in the same order: the
// inputs of the unique key analysis.
func writesetFieldsMatch(a, b []*querypb.Field) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].GetName() != b[i].GetName() || a[i].GetType() != b[i].GetType() ||
			a[i].GetColumnType() != b[i].GetColumnType() || a[i].GetCharset() != b[i].GetCharset() {
			return false
		}
		if (a[i].GetFlags()^b[i].GetFlags())&uint32(querypb.MySqlFlag_NOT_NULL_FLAG) != 0 {
			return false
		}
	}
	return true
}

// activeDBClient returns the vplayer's current DB connection. In the parallel
// applier, workers swap vp.dbClient to their own connection before applying
// events, so this returns whichever connection is currently active. Falls back
// to vr.dbClient (the main connection) when vp.dbClient is nil.
func (vp *vplayer) activeDBClient() *vdbClient {
	if vp.dbClient != nil {
		return vp.dbClient
	}
	return vp.vr.dbClient
}

// play is the entry point for playing binlogs.
func (vp *vplayer) play(ctx context.Context) error {
	if !vp.stopPos.IsZero() && vp.startPos.AtLeast(vp.stopPos) {
		log.Info("Stop position already reached",
			vp.vr.logAttrs(
				slog.String("start_position", replication.EncodePosition(vp.startPos)),
				slog.String("stop_position", replication.EncodePosition(vp.stopPos)),
			)...)
		if vp.saveStop {
			return vp.vr.setState(binlogdatapb.VReplicationWorkflowState_Stopped, fmt.Sprintf("Stop position %v already reached: %v", vp.startPos, vp.stopPos))
		}
		return nil
	}

	// A player that has nothing left to replay sends no batch, so the connection
	// is only configured once there is something to replay.
	if err := vp.setConnectionBatchMode(); err != nil {
		return err
	}
	if vp.batchMode {
		// A player that does not batch has already turned the capability off
		// above, so only the one that turned it on has something to give back.
		defer vp.clearConnectionBatchMode()
	}

	plan, err := vp.vr.buildReplicatorPlan(vp.vr.source, vp.vr.colInfoMap, vp.copyState, vp.vr.stats, vp.vr.vre.env.CollationEnv(), vp.vr.vre.env.Parser())
	if err != nil {
		vp.vr.stats.ErrorCounts.Add([]string{"Plan"}, 1)
		return err
	}
	vp.replicatorPlan = plan

	// We can't run in statement mode if there are filters defined.
	vp.canAcceptStmtEvents = true
	for _, rule := range vp.vr.source.Filter.Rules {
		if rule.Filter != "" || rule.Match != "/.*" {
			vp.canAcceptStmtEvents = false
			break
		}
	}

	return vp.fetchAndApply(ctx)
}

// updateFKCheck updates the @@session.foreign_key_checks variable based on the binlog row event flags.
// The function only does it if it has changed to avoid redundant updates, using the cached state on the active db session.
// The foreign_key_checks value for a transaction is determined by the 2nd bit (least significant) of the flags:
// - If set (1), foreign key checks are disabled.
// - If unset (0), foreign key checks are enabled.
// updateFKCheck also updates the state for the first row event that this vplayer, and hence the db connection, sees.
func (vp *vplayer) updateFKCheck(ctx context.Context, flags2 uint32) error {
	mustUpdate := false
	if vp.vr.WorkflowSubType == int32(binlogdatapb.VReplicationWorkflowSubType_AtomicCopy) {
		// If this is an atomic copy, we must update the foreign_key_checks state even when the vplayer runs during
		// the copy phase, i.e., for catchup and fastforward.
		mustUpdate = true
	} else if vp.vr.getState() == binlogdatapb.VReplicationWorkflowState_Running {
		// If the vreplication workflow is in Running state, we must update the foreign_key_checks
		// state for all workflow types.
		mustUpdate = true
	}
	if !mustUpdate {
		return nil
	}
	dbForeignKeyChecksEnabled := flags2&NoForeignKeyCheckFlagBitmask != NoForeignKeyCheckFlagBitmask

	activeClient := vp.activeDBClient()
	if activeClient.foreignKeyChecksStateInitialized /* already set earlier */ &&
		dbForeignKeyChecksEnabled == activeClient.foreignKeyChecksEnabled /* no change in the state, no need to update */ {
		return nil
	}
	log.Info("Setting this session's foreign_key_checks", vp.vr.logAttrs(slog.Bool("foreign_key_checks", dbForeignKeyChecksEnabled))...)
	if _, err := vp.query(ctx, "set @@session.foreign_key_checks="+strconv.FormatBool(dbForeignKeyChecksEnabled)); err != nil {
		return fmt.Errorf("failed to set session foreign_key_checks: %w", err)
	}
	activeClient.foreignKeyChecksEnabled = dbForeignKeyChecksEnabled
	if !activeClient.foreignKeyChecksStateInitialized {
		log.Info("First foreign_key_checks update", vp.vr.logAttrs(slog.Bool("foreign_key_checks", dbForeignKeyChecksEnabled))...)
		activeClient.foreignKeyChecksStateInitialized = true
	}
	return nil
}

// runWithRecover invokes fn and converts any panic into an error so the
// caller's child goroutine doesn't crash the entire vttablet process. The
// panic value and stack are logged with workflow context. Used to wrap
// fetchAndApply's child goroutine bodies (#20360) which would otherwise
// escape controller.runBlp's recover (that runs on a different goroutine).
func runWithRecover(workflow, where string, fn func() error) (err error) {
	defer func() {
		if x := recover(); x != nil {
			log.Error("caught panic",
				slog.String("workflow", workflow),
				slog.String("where", where),
				slog.Any("panic", x),
				slog.String("stack", string(tb.Stack(4))),
			)
			err = fmt.Errorf("panic in %s: %v", where, x)
		}
	}()
	return fn()
}

// fetchAndApply performs the fetching and application of the binlogs.
// This is done by two different threads. The fetcher thread pulls
// events from the vstreamer and adds them to the relayLog.
// The applyEvents thread pulls accumulated events from the relayLog
// to apply them to mysql. The reason for this separation is because
// commits are slow during apply. So, more events can accumulate in
// the relay log during a commit. In such situations, the next iteration
// of apply combines all the transactions in the relay log into a single
// one. This allows for the apply thread to catch up more quickly if
// a backlog builds up.
func (vp *vplayer) fetchAndApply(ctx context.Context) (err error) {
	log.Info("Starting VReplication player",
		vp.vr.logAttrs(
			slog.String("start_position", replication.EncodePosition(vp.startPos)),
			slog.String("stop_position", replication.EncodePosition(vp.stopPos)),
		)...)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	relay := newRelayLog(ctx, vp.vr.workflowConfig.RelayLogMaxItems, vp.vr.workflowConfig.RelayLogMaxSize, &vp.lastThrottledNano)

	parallel := vp.vr.workflowConfig.ParallelReplicationWorkers > 1 && len(vp.copyState) == 0
	// stalled is set before the stream ends, so read it after streamErr.
	stalled := false
	streamErr := make(chan error, 1)
	go func() {
		streamErr <- runWithRecover(vp.vr.WorkflowName, "vstream", func() error {
			vstreamOptions := &binlogdatapb.VStreamOptions{
				ConfigOverrides: vp.vr.workflowConfig.SourceOverrides(),
			}
			return vp.vr.sourceVStreamer.VStream(ctx, replication.EncodePosition(vp.startPos), nil,
				vp.replicatorPlan.VStreamFilter, func(events []*binlogdatapb.VEvent) error {
					err := relay.Send(events)
					stalled = vterrors.RootCause(err) == errVPlayerStalled
					return err
				}, vstreamOptions)
		})
	}()

	applyErr := make(chan error, 1)
	go func() {
		applyErr <- runWithRecover(vp.vr.WorkflowName, "applyEvents", func() error {
			if parallel {
				err := vp.applyEventsParallel(ctx, relay)
				vp.vr.parallelApplyErr = err
				return err
			}
			return vp.applyEvents(ctx, relay)
		})
	}()

	select {
	case err := <-applyErr:
		defer func() {
			// cancel and wait for the other thread to finish.
			cancel()
			<-streamErr
		}()

		// If the apply thread ends with io.EOF, it means either the Engine
		// is shutting down and canceled the context, or stop position was reached,
		// or a journal event was encountered.
		// If so, we return nil which will cause the controller to not retry.
		if err == io.EOF {
			return nil
		}
		return err
	case err := <-streamErr:
		defer func() {
			// cancel and wait for the other thread to finish.
			cancel()
			<-applyErr
			vp.vr.parallelApplyStuck = parallel && stalled && !vp.committed
		}()
		// If context is done, don't return an error.
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		// If the stream ends normally we have to return an error indicating
		// that the controller has to retry a different vttablet.
		if err == nil || err == io.EOF {
			return errors.New("vstream ended")
		}
		return err
	}
}

// applyStmtEvent applies an actual DML statement received from the source, directly onto the backend database
func (vp *vplayer) applyStmtEvent(ctx context.Context, event *binlogdatapb.VEvent) error {
	sql := event.Statement
	if sql == "" {
		sql = event.Dml
	}
	if event.Type == binlogdatapb.VEventType_SAVEPOINT || vp.canAcceptStmtEvents {
		start := time.Now()
		_, err := vp.query(ctx, sql)
		vp.vr.stats.QueryTimings.Record(vp.phase, start)
		vp.vr.stats.QueryCount.Add(vp.phase, 1)
		return err
	}
	return fmt.Errorf("filter rules are not supported for SBR replication: %v", vp.vr.source.Filter.GetRules())
}

// bulkApplicableShapes scans a row event's changes and reports whether they
// are all delete-shaped (Before image only) or all insert-shaped (After image
// only). A single event can mix shapes: when only one side of an update passes
// the source vstreamer's workflow filter (e.g. a sharding-key update that
// moves rows across an in_keyrange boundary), only that side's image is
// emitted, so one multi-row UPDATE can yield insert-shaped, delete-shaped and
// update-shaped changes in the same event. The bulk DELETE/INSERT statements
// assume a homogeneous event, so a mixed event must be applied per-change.
// A change with no images at all (nil, or present but empty) is malformed --
// the vstreamer never produces one -- and is rejected with an error rather
// than being routed to either apply path: the per-change path would
// dereference a nil change and silently treat an empty one as a no-op.
// The scan visits every change, even once the event is already known not to
// be bulk-applicable, so a malformed entry is detected regardless of its
// position.
func bulkApplicableShapes(tableName string, rowChanges []*binlogdatapb.RowChange) (deletesOnly, insertsOnly bool, err error) {
	deletesOnly, insertsOnly = true, true
	for _, change := range rowChanges {
		// An image that is present but has no column values is the malformed
		// shape from issue #20360: MakeRowTrusted returns an empty row that
		// later indexing panics on, so it cannot be treated as either a
		// usable or a missing image.
		if (change.GetBefore() != nil && len(change.GetBefore().GetLengths()) == 0) ||
			(change.GetAfter() != nil && len(change.GetAfter().GetLengths()) == 0) {
			return false, false, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"vreplication: malformed row change with an empty row image in event for table %s", tableName)
		}
		switch {
		case change.GetBefore() == nil && change.GetAfter() == nil:
			return false, false, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"vreplication: malformed row change with no row images in event for table %s", tableName)
		case change.GetBefore() != nil && change.GetAfter() == nil:
			insertsOnly = false
		case change.GetBefore() == nil && change.GetAfter() != nil:
			deletesOnly = false
		default: // Update-shaped (both images).
			deletesOnly, insertsOnly = false, false
		}
	}
	return deletesOnly, insertsOnly, nil
}

func (vp *vplayer) applyRowEvent(ctx context.Context, rowEvent *binlogdatapb.RowEvent) error {
	if err := vp.updateFKCheck(ctx, rowEvent.Flags); err != nil {
		return err
	}
	vp.tablePlansMu.RLock()
	tplan := vp.tablePlans[rowEvent.TableName]
	vp.tablePlansMu.RUnlock()
	if tplan == nil {
		return fmt.Errorf("unexpected event on table %s", rowEvent.TableName)
	}
	applyFunc := func(sql string) (*sqltypes.Result, error) {
		start := time.Now()
		qr, err := vp.query(ctx, sql)
		vp.vr.stats.QueryCount.Add(vp.phase, 1)
		vp.vr.stats.QueryTimings.Record(vp.phase, start)
		return qr, err
	}

	if vp.batchMode && len(rowEvent.RowChanges) > 1 {
		deletesOnly, insertsOnly, err := bulkApplicableShapes(rowEvent.TableName, rowEvent.RowChanges)
		if err != nil {
			return err
		}
		// If we have multiple delete row events for a table with a single PK column
		// then we can perform a simple bulk DELETE using an IN clause.
		if deletesOnly && tplan.MultiDelete != nil {
			_, err := tplan.applyBulkDeleteChanges(rowEvent.RowChanges, applyFunc, vp.activeDBClient().maxBatchSize)
			return err
		}
		// If we're done with the copy phase then we will be replicating all INSERTS
		// regardless of the PK value and can use a single INSERT statment with
		// multiple VALUES clauses.
		if len(vp.copyState) == 0 && insertsOnly {
			_, err := tplan.applyBulkInsertChanges(rowEvent.RowChanges, applyFunc, vp.activeDBClient().maxBatchSize)
			return err
		}
	}

	for _, change := range rowEvent.RowChanges {
		if _, err := tplan.applyChange(change, applyFunc); err != nil {
			return err
		}
	}

	return nil
}

// updatePos should get called at a minimum of vreplicationMinimumHeartbeatUpdateInterval.
func (vp *vplayer) generateUpdatePosQuery(pos replication.Position, ts int64) string {
	// In the copy phase (catch-up and fast-forward), keep an error kept from
	// a failed run: replaying the binlog does not show that this run got
	// past it. The first save of the replicate phase clears it.
	return vp.vr.generateUpdatePos(pos, ts, vp.phase != replicatePhase)
}

// updatePosWithoutStop writes the position update through the supplied
// query function without applying the stop-position state transition.
// The parallel commitLoop uses this because the position update,
// COMMIT, and workflow state update must all run on the worker's
// connection — activeDBClient() would pick the wrong one here.
func (vp *vplayer) updatePosWithoutStop(ctx context.Context, pos replication.Position, ts int64, query func(context.Context, string) (*sqltypes.Result, error)) (posReached bool, err error) {
	if _, err := query(ctx, vp.generateUpdatePosQuery(pos, ts)); err != nil {
		return false, fmt.Errorf("error %v updating position", err)
	}
	return !vp.stopPos.IsZero() && pos.AtLeast(vp.stopPos), nil
}

// recordPositionSave updates the in-memory bookkeeping that follows a
// successful position write (clear unsaved-event state, refresh the
// idle-flush timer, advance the lag gauge, and in the replicate phase stop
// keeping a retry's error, which the write cleared). Split out of updatePos so
// the parallel commitLoop can record the save after committing the
// worker's transaction instead of during apply.
func (vp *vplayer) recordPositionSave(pos replication.Position, clearUnsavedEvent bool) {
	// A position save of the replicate phase clears the message kept from a
	// failed run (see generateUpdatePosQuery): this run has got past it.
	if vp.phase == replicatePhase {
		vp.vr.preserveMessage.Store(false)
	}
	vp.numAccumulatedHeartbeats = 0
	refreshIdleTimer := clearUnsavedEvent || vp.unsavedEvent == nil || !vp.pos.AtLeast(pos) || vp.pos.Equal(pos)
	if clearUnsavedEvent {
		vp.unsavedEvent = nil
	}
	if refreshIdleTimer {
		vp.timeLastSaved = time.Now()
	}
	vp.vr.stats.SetLastPosition(pos)
}

// setStopPositionState marks the workflow as Stopped using the given
// dbClient's batch mode (if any). Used from the serial applier path
// where the stop-state write can ride along with the rest of the
// batched flush.
func (vp *vplayer) setStopPositionState(dbClient *vdbClient) error {
	log.Info("Stopped at position", vp.vr.logAttrs(slog.String("stop_position", replication.EncodePosition(vp.stopPos)))...)
	if !vp.saveStop {
		return nil
	}
	return vp.vr.setStateWithDBClient(dbClient, binlogdatapb.VReplicationWorkflowState_Stopped, fmt.Sprintf("Stopped at position %v", vp.stopPos))
}

// setStopPositionStateImmediate marks the workflow as Stopped using a
// direct (non-batched) write. The parallel commitLoop uses this after
// the worker has flushed its batch and is about to COMMIT, so the
// state row update has to stay inside the same transaction rather than
// deferring to a later batch flush.
func (vp *vplayer) setStopPositionStateImmediate(dbClient *vdbClient) error {
	log.Info("Stopped at position", vp.vr.logAttrs(slog.String("stop_position", replication.EncodePosition(vp.stopPos)))...)
	if !vp.saveStop {
		return nil
	}
	return vp.vr.setStateWithDBClientImmediate(dbClient, binlogdatapb.VReplicationWorkflowState_Stopped, fmt.Sprintf("Stopped at position %v", vp.stopPos))
}

// updatePos persists the current position, records the save, and —
// if the stop position has been reached — transitions the workflow to
// Stopped on the active DB client. The serial applier uses this
// end-to-end; the parallel flow calls the constituent helpers
// (updatePosWithoutStop, recordPositionSave,
// setStopPositionStateImmediate) on the worker connection instead.
func (vp *vplayer) updatePos(ctx context.Context, ts int64) (posReached bool, err error) {
	posReached, err = vp.updatePosWithoutStop(ctx, vp.pos, ts, vp.query)
	if err != nil {
		return false, err
	}
	vp.recordPositionSave(vp.pos, true)
	if posReached {
		if err := vp.setStopPositionState(vp.activeDBClient()); err != nil {
			return false, err
		}
	}
	return posReached, nil
}

func (vp *vplayer) mustUpdateHeartbeat() bool {
	return vp.numAccumulatedHeartbeats >= vp.vr.workflowConfig.HeartbeatUpdateInterval ||
		vp.numAccumulatedHeartbeats >= vreplicationMinimumHeartbeatUpdateInterval
}

func (vp *vplayer) recordHeartbeat() error {
	tm := time.Now().Unix()
	vp.vr.stats.RecordHeartbeat(tm)
	if !vp.mustUpdateHeartbeat() {
		return nil
	}
	if err := vp.vr.updateHeartbeatTime(tm); err != nil {
		return vterrors.Wrapf(errVPlayerStalled, "%s: %v", failedToRecordHeartbeatMsg, err)
	}
	// Only reset the pending heartbeat count if the update was successful.
	// Otherwise the vplayer may not actually be making progress and nobody
	// is aware of it -- resulting in the com_binlog_dump connection on the
	// source that is managed by the binlog_player getting closed by mysqld
	// when the source_net_timeout is hit.
	vp.numAccumulatedHeartbeats = 0
	return nil
}

// applyEvents is the main thread that applies the events. It has the following use
// cases to take into account:
//   - Normal transaction that has row mutations. In this case, the transaction
//     is committed along with an update of the position.
//   - DDL event: the action depends on the OnDDL setting.
//   - OTHER event: the current position of the event is saved.
//   - JOURNAL event: if the event is relevant to the current stream, invoke registerJournal
//     of the engine, and terminate.
//   - HEARTBEAT: update ReplicationLagSeconds.
//   - Empty transaction: The event is remembered as an unsavedEvent. If no commits
//     happen for idleTimeout since timeLastSaved, the current position of the unsavedEvent
//     is committed (updatePos).
//   - An empty transaction: Empty transactions are necessary because the current
//     position of that transaction may be the stop position. If so, we have to record it.
//     If not significant, we should avoid saving these empty transactions individually
//     because they can cause unnecessary churn and binlog bloat. We should
//     also not go for too long without saving because we should not fall way behind
//     on the current replication position. Additionally, WaitForPos or other external
//     agents could be waiting on that specific position by watching the vreplication
//     record.
//   - A group of transactions: Combine them into a single transaction.
//   - Partial transaction: Replay the events received so far and refetch from relay log
//     for more.
//   - A combination of any of the above: The trickier case is the one where a group
//     of transactions come in, with the last one being partial. In this case, all transactions
//     up to the last one have to be committed, and the final one must be partially applied.
//
// Of the above events, the saveable ones are COMMIT, DDL, and OTHER. Even though
// a GTID comes as a separate event, it's not saveable until a subsequent saveable
// event occurs. VStreamer currently sequences the GTID to be sent just before
// a saveable event, but we do not rely on this. To handle this, we only remember
// the position when a GTID is encountered. The next saveable event causes the
// current position to be saved.
//
// In order to handle the above use cases, we use an implicit transaction scheme:
// A BEGIN does not really start a transaction. Only a ROW event does. With this
// approach, no transaction gets started if an empty one arrives. If a we receive
// a commit, and a we are not in a transaction, we infer that the transaction was
// empty, and remember it as an unsaved event. The next GTID event will reset the
// unsaved event. If the next commit is also an empty transaction, then the latest
// one gets remembered as unsaved. A non-empty transaction, a must-save event,
// or a timeout will eventually cause the next save.
// The timeout (1s) plays another significant role: If the source and target shards of
// the replication are the same, then a commit of an unsaved event will generate
// another empty event. This is an infinite loop, and the timeout prevents
// this from becoming a tight loop.
// TODO(sougou): we can look at recognizing self-generated events and find a better
// way to handle them.
func (vp *vplayer) applyEvents(ctx context.Context, relay *relayLog) error {
	defer vp.vr.dbClient.Rollback()

	// The last timestamp seen and the clock offset to the source tablet, for
	// estimating the lag. Only this goroutine reads them, so unlike the
	// parallel applier it keeps them in plain variables: storing a
	// lagSnapshot would allocate on every event.
	var lastTimestampNs, timeOffsetNs int64
	estimateLag := func() {
		behind := time.Now().UnixNano() - lastTimestampNs - timeOffsetNs
		behindSecs := behind / 1e9
		vp.vr.stats.ReplicationLagSeconds.Store(behindSecs)
		vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, behindSecs)
	}

	// If we're not running, set ReplicationLagSeconds to be very high.
	// TODO(sougou): if we also stored the time of the last event, we
	// can estimate this value more accurately.
	defer vp.vr.stats.ReplicationLagSeconds.Store(math.MaxInt64)
	defer vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, math.MaxInt64)
	var lag int64
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Check throttler.
		if checkResult, ok := vp.vr.vre.throttlerClient.ThrottleCheckOKOrWaitAppName(ctx, throttlerapp.Name(vp.throttlerAppName)); !ok {
			// While denied we are deliberately not draining the relay log,
			// so this time must not count toward the relay log's stall
			// deadline.
			vp.lastThrottledNano.Store(int64(time.Since(vplayerThrottleEpoch)))
			_ = vp.vr.updateTimeThrottled(throttlerapp.VPlayerName, checkResult.Summary())
			estimateLag()
			continue
		}

		items, err := relay.Fetch()
		if err != nil {
			return err
		}

		// Empty transactions are saved at most once every idleTimeout.
		// This covers two situations:
		// 1. Fetch was idle for idleTimeout.
		// 2. We've been receiving empty events for longer than idleTimeout.
		// In both cases, now > timeLastSaved. If so, the GTID of the last unsavedEvent
		// must be saved.
		if time.Since(vp.timeLastSaved) >= idleTimeout && vp.unsavedEvent != nil {
			posReached, err := vp.updatePos(ctx, vp.unsavedEvent.Timestamp)
			if err != nil {
				return err
			}
			if posReached {
				// Unreachable.
				return nil
			}
		}

		lag = -1
		for i, events := range items {
			for j, event := range events {
				mustSave := false
				switch event.Type {
				case binlogdatapb.VEventType_COMMIT:
					// If we've reached the stop position, we must save the current commit
					// even if it's empty. So, the next applyEvent is invoked with the
					// mustSave flag.
					if !vp.stopPos.IsZero() && vp.pos.AtLeast(vp.stopPos) {
						mustSave = true
						break
					}
					// In order to group multiple commits into a single one, we look ahead for
					// the next commit. If there is one, we skip the current commit, which ends up
					// applying the next set of events as part of the current transaction. This approach
					// also handles the case where the last transaction is partial. In that case,
					// we only group the transactions with commits we've seen so far.
					if hasAnotherCommit(items, i, j+1) {
						continue
					}
				}
				if err := vp.applyEvent(ctx, event, mustSave); err != nil {
					if err != io.EOF {
						pos, ok := getNextPosition(items, i, j+1)
						err = vp.applyEventError(err, event, pos, ok)
					}
					return err
				}
				// Calculate the lag now that we've applied the event.
				if event.Timestamp != 0 {
					// If the event is a heartbeat sent while throttled then do not update
					// the lag based on it.
					// If the batch consists only of throttled heartbeat events then we cannot
					// determine the actual lag, as the vstreamer is fully throttled, and we
					// will estimate it after processing the batch.
					if event.Type != binlogdatapb.VEventType_HEARTBEAT || !event.Throttled {
						lastTimestampNs = event.Timestamp * 1e9
						now := time.Now().UnixNano()
						timeOffsetNs = now - event.CurrentTime
						lag = now - lastTimestampNs - timeOffsetNs
					}
				}
			}
		}

		if lag >= 0 {
			lagSecs := lag / 1e9
			vp.vr.stats.ReplicationLagSeconds.Store(lagSecs)
			vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, lagSecs)
		} else { // We couldn't determine the lag, so we need to estimate it
			estimateLag()
		}
	}
}

func hasAnotherCommit(items [][]*binlogdatapb.VEvent, i, j int) bool {
	for i < len(items) {
		for j < len(items[i]) {
			// We skip GTID, BEGIN, FIELD, ROW and DMLs.
			switch items[i][j].Type {
			case binlogdatapb.VEventType_COMMIT:
				return true
			case binlogdatapb.VEventType_DDL, binlogdatapb.VEventType_OTHER, binlogdatapb.VEventType_JOURNAL:
				return false
			}
			j++
		}
		j = 0
		i++
	}
	return false
}

// applyEventError counts and logs an error from applying event, and wraps it
// with the event's table and, if known, the position being processed.
func (vp *vplayer) applyEventError(err error, event *binlogdatapb.VEvent, pos replication.Position, havePos bool) error {
	vp.vr.stats.ErrorCounts.Add([]string{"Apply"}, 1)
	var table, tableLogMsg, gtidLogMsg string
	switch {
	case event.GetFieldEvent() != nil:
		table = event.GetFieldEvent().TableName
	case event.GetRowEvent() != nil:
		table = event.GetRowEvent().TableName
	}
	attrs := vp.vr.logAttrs()
	if table != "" {
		tableLogMsg = " for table " + table
		attrs = append(attrs, slog.String("table", table))
	}
	if havePos && pos.String() != "" {
		gtidLogMsg = " while processing position " + pos.String()
		attrs = append(attrs, slog.String("processing_position", replication.EncodePosition(pos)))
	}
	log.Error("Error applying event", append(attrs, slog.Any("error", err))...)
	return vterrors.Wrapf(err, "error applying event%s%s", tableLogMsg, gtidLogMsg)
}

// getNextPosition returns the GTID set/position we would be at if the current
// transaction was committed. This is useful for error handling as we can then
// determine which GTID we're failing to process from the source and examine the
// binlog events for that GTID directly on the source to debug the issue.
// This is needed as it's not as simple as the user incrementing the current
// position in the stream by 1 as we may be skipping N intermediate GTIDs in the
// stream due to filtering. For GTIDs that we filter out we still replicate the
// GTID event itself, just without any internal events and a COMMIT event (see
// the unsavedEvent handling).
func getNextPosition(items [][]*binlogdatapb.VEvent, i, j int) (replication.Position, bool) {
	for i < len(items) {
		for j < len(items[i]) {
			switch items[i][j].Type {
			case binlogdatapb.VEventType_GTID:
				pos, err := binlogplayer.DecodePosition(items[i][j].Gtid)
				if err != nil {
					return replication.Position{}, false
				}
				return pos, true
			}
			j++
		}
		j = 0
		i++
	}
	return replication.Position{}, false
}

func (vp *vplayer) applyEvent(ctx context.Context, event *binlogdatapb.VEvent, mustSave bool) error {
	switch event.Type {
	case binlogdatapb.VEventType_GTID:
		pos, err := binlogplayer.DecodePosition(event.Gtid)
		if err != nil {
			return err
		}
		vp.pos = pos
		// A new position should not be saved until a saveable event occurs.
		vp.unsavedEvent = nil
		if vp.stopPos.IsZero() {
			return nil
		}
	case binlogdatapb.VEventType_BEGIN:
		// No-op: begin is called as needed.
	case binlogdatapb.VEventType_COMMIT:
		if mustSave {
			if err := vp.activeDBClient().Begin(); err != nil {
				return err
			}
		}

		if !vp.activeDBClient().InTransaction {
			// We're skipping an empty transaction. We may have to save the position on inactivity.
			vp.unsavedEvent = event
			return nil
		}
		posReached, err := vp.updatePos(ctx, event.Timestamp)
		if err != nil {
			return err
		}
		if err := vp.commit(); err != nil {
			return err
		}
		if posReached {
			return io.EOF
		}
	case binlogdatapb.VEventType_FIELD:
		if err := vp.activeDBClient().Begin(); err != nil {
			return err
		}
		tplan, err := vp.replicatorPlan.buildExecutionPlan(event.FieldEvent)
		if err != nil {
			return err
		}
		// HasExtraUniqueSecondary only matters to the parallel applier's
		// writeset scheduling, which runs only in the replication phase
		// (fetchAndApply requires len(copyState) == 0). During copy-phase
		// catchup/fastforward this vplayer is serial and its table plans
		// die with it, so the schema lookup would be a wasted mysqld
		// round-trip and a needless failure mode.
		if vp.vr.workflowConfig.ParallelReplicationWorkers > 1 && len(vp.copyState) == 0 {
			vp.tablePlansMu.RLock()
			cachedPlan := vp.tablePlans[event.FieldEvent.TableName]
			vp.tablePlansMu.RUnlock()
			vp.serialMu.Lock()
			tplan.targetSchemaVersion = vp.targetSchemaVersion
			vp.serialMu.Unlock()
			// Reuse the cached analysis only while the stream has run no DDL on
			// the target since, and the streamed fields are unchanged: a
			// changed field type, column type or collation (e.g. after a source
			// DDL under on-ddl=IGNORE) changes how the unique key columns hash,
			// and a changed nullability whether the target can generate values.
			if cachedPlan != nil && cachedPlan.TargetName == tplan.TargetName &&
				cachedPlan.targetSchemaVersion == tplan.targetSchemaVersion &&
				writesetFieldsMatch(cachedPlan.Fields, tplan.Fields) {
				tplan.HasExtraUniqueSecondary = cachedPlan.HasExtraUniqueSecondary
				tplan.ExtraUniqueSecondaryReason = cachedPlan.ExtraUniqueSecondaryReason
				tplan.UniqueKeyColumns = cachedPlan.UniqueKeyColumns
			} else {
				uniqueKeys, serializeReason, err := vp.vr.writesetUniqueKeys(
					ctx, tplan.TargetName, tplan)
				if err != nil {
					return err
				}
				tplan.UniqueKeyColumns = uniqueKeys
				tplan.HasExtraUniqueSecondary = serializeReason != ""
				tplan.ExtraUniqueSecondaryReason = serializeReason
			}
		}
		fieldTableName := event.FieldEvent.TableName
		vp.tablePlansMu.Lock()
		vp.tablePlans[fieldTableName] = tplan
		vp.tablePlansVersion.Add(1)
		vp.tablePlansMu.Unlock()
		vp.serialMu.Lock()
		// FIELD means this table name is live again, so later DDL barriers must
		// treat it as tracked instead of as a previously dropped name.
		delete(vp.postDDLDroppedTables, canonicalPostDDLTableKey(vp.postDDLDroppedTables, fieldTableName))
		vp.serialMu.Unlock()

	case binlogdatapb.VEventType_INSERT, binlogdatapb.VEventType_DELETE, binlogdatapb.VEventType_UPDATE,
		binlogdatapb.VEventType_REPLACE, binlogdatapb.VEventType_SAVEPOINT:
		// use event.Statement if available, preparing for deprecation in 8.0
		sql := event.Statement
		if sql == "" {
			sql = event.Dml
		}
		// If the event is for one of the AWS RDS "special" or pt-table-checksum tables, we skip
		if !strings.Contains(sql, " mysql.rds_") && !strings.Contains(sql, " percona.checksums") {
			// This is a player using statement based replication
			if err := vp.activeDBClient().Begin(); err != nil {
				return err
			}
			if err := vp.applyStmtEvent(ctx, event); err != nil {
				return err
			}
		}
	case binlogdatapb.VEventType_ROW:
		// This player is configured for row based replication
		if err := vp.activeDBClient().Begin(); err != nil {
			return err
		}
		if err := vp.applyRowEvent(ctx, event.RowEvent); err != nil {
			log.Info("Error applying row event", vp.vr.logAttrs(slog.Any("error", err))...)
			return err
		}
	case binlogdatapb.VEventType_OTHER:
		if vp.activeDBClient().InTransaction {
			// Unreachable
			log.Error("internal error: vplayer is in a transaction on event", vp.vr.logAttrs(slog.String("event", fmt.Sprint(event)))...)
			return fmt.Errorf("internal error: vplayer is in a transaction on event: %v", event)
		}
		// Just update the position.
		posReached, err := vp.updatePos(ctx, event.Timestamp)
		if err != nil {
			return err
		}
		if posReached {
			return io.EOF
		}
	case binlogdatapb.VEventType_DDL:
		if vp.activeDBClient().InTransaction {
			// Unreachable
			log.Error("internal error: vplayer is in a transaction on event", vp.vr.logAttrs(slog.String("event", fmt.Sprint(event)))...)
			return fmt.Errorf("internal error: vplayer is in a transaction on event: %v", event)
		}
		_, err := vp.applyDDLEvent(ctx, event)
		return err
	case binlogdatapb.VEventType_ROWS_QUERY:
		// The original SQL query is informational only; VReplication applies row changes directly.
	case binlogdatapb.VEventType_VERSION:
		// VERSION only tells downstream consumers that schema_version changed.
		// vplayer does not apply any data for it.
	case binlogdatapb.VEventType_JOURNAL:
		if vp.activeDBClient().InTransaction {
			// Unreachable
			log.Error("internal error: vplayer is in a transaction on event", vp.vr.logAttrs(slog.String("event", fmt.Sprint(event)))...)
			return fmt.Errorf("internal error: vplayer is in a transaction on event: %v", event)
		}
		// Ensure that we don't have a partial set of table matches in the journal.
		switch event.Journal.MigrationType {
		case binlogdatapb.MigrationType_SHARDS:
			// All tables of the source were migrated. So, no validation needed.
		case binlogdatapb.MigrationType_TABLES:
			// Lookup vindex backfill streams must never follow a TABLES
			// journal (written by MoveTables SwitchTraffic/ReverseTraffic):
			// their filter selects keyspace_id(), which the vstreamer
			// resolves against the serving keyspace's vschema, so a
			// relocated stream either fails to plan or computes wrong
			// keyspace_id values and corrupts the lookup table. The
			// stream's current source keeps receiving the owner table's
			// writes via the paired workflow after the switch -- when
			// reverse replication is running, which is the default -- so
			// we ignore the journal and keep replicating from it. With
			// --enable-reverse-replication=false nothing feeds the
			// current source and the backfill goes stale until reverse
			// replication is started or the switch is reversed. SHARDS
			// (Reshard) journals are still followed: the keyspace -- and
			// with it the filter's validity -- does not change.
			if binlogdatapb.VReplicationWorkflowType(vp.vr.WorkflowType) == binlogdatapb.VReplicationWorkflowType_CreateLookupIndex {
				log.Info("Ignoring TABLES journal for lookup vindex workflow",
					vp.vr.logAttrs(
						slog.Int64("journal_id", event.Journal.Id),
						slog.Any("journal_tables", event.Journal.Tables),
					)...)
				return nil
			}
			// Validate that all or none of the tables are in the journal.
			jtables := make(map[string]bool)
			for _, table := range event.Journal.Tables {
				jtables[table] = true
			}
			found := false
			notFound := false
			for tableName := range vp.replicatorPlan.TablePlans {
				if _, ok := jtables[tableName]; ok {
					found = true
				} else {
					notFound = true
				}
			}
			switch {
			case found && notFound:
				// Some were found and some were not found. We can't handle this.
				if err := vp.vr.setState(binlogdatapb.VReplicationWorkflowState_Stopped, "unable to handle journal event: tables were partially matched"); err != nil {
					return err
				}
				return io.EOF
			case notFound:
				// None were found. Ignore journal.
				return nil
			}
			// All were found. We must register journal.
		}
		// We must NOT persist the position past the journal event here.
		// registerJournal returns nil as soon as THIS participant has
		// registered, even when other participants of the journal have not
		// joined yet, and the engine's journaler state is in-memory only.
		// The position is only safe to advance once transitionJournal has
		// durably rewritten the participating streams. If we saved the
		// position now and the tablet restarted before all participants
		// joined, this stream would resume past the journal, never
		// re-register, and the workflow would hang forever waiting for a
		// transition that can no longer happen. Keeping the saved position
		// before the journal means a restart re-delivers the journal event,
		// and registerJournal is idempotent (per-key lookup,
		// existing-participant guard), so re-registering is safe.
		log.Info("Binlog event registering journal event", vp.vr.logAttrs(slog.String("journal", fmt.Sprintf("%+v", event.Journal)))...)
		if err := vp.vr.vre.registerJournal(event.Journal, vp.vr.id); err != nil {
			if err := vp.vr.setState(binlogdatapb.VReplicationWorkflowState_Stopped, err.Error()); err != nil {
				return err
			}
			return io.EOF
		}
		return io.EOF
	case binlogdatapb.VEventType_HEARTBEAT:
		if event.Throttled {
			if err := vp.vr.updateTimeThrottled(throttlerapp.VStreamerName, event.ThrottledReason); err != nil {
				return err
			}
		}
		if !vp.activeDBClient().InTransaction {
			// In the copy phase, the copy itself has to make progress (see
			// clearPreservedMessageOnCopyProgress). A throttled heartbeat
			// has already cleared the kept error in updateTimeThrottled.
			if vp.phase == replicatePhase {
				vp.vr.clearPreservedMessageOnIdle()
			}
			vp.numAccumulatedHeartbeats++
			if err := vp.recordHeartbeat(); err != nil {
				return err
			}
		}
	default:
		// Skip event types this version does not know, as earlier versions
		// did, so that a target keeps replicating from a newer source that
		// sends a new type. The parallel applier's scheduler fails closed on
		// them instead.
		// Warn once per type: such a source can send one with every
		// transaction. Only the serial applier gets here, from a single
		// goroutine.
		if _, warned := vp.warnedUnknownEventTypes[event.Type]; !warned {
			if vp.warnedUnknownEventTypes == nil {
				vp.warnedUnknownEventTypes = make(map[binlogdatapb.VEventType]struct{})
			}
			vp.warnedUnknownEventTypes[event.Type] = struct{}{}
			log.Warn("Skipping unsupported vevent type", vp.vr.logAttrs(slog.String("type", event.Type.String()))...)
		}
	}

	return nil
}

// applyDDLEvent executes the DDL handling policy and reports whether the target
// schema was actually changed, so commitLoop can publish only real EXEC* side effects.
func (vp *vplayer) applyDDLEvent(ctx context.Context, event *binlogdatapb.VEvent) (bool, error) {
	vp.vr.stats.DDLEventActions.Add(vp.vr.source.OnDdl.String(), 1)
	switch vp.vr.source.OnDdl {
	case binlogdatapb.OnDDLAction_IGNORE:
		posReached, err := vp.updatePos(ctx, event.Timestamp)
		if err != nil {
			return false, err
		}
		if posReached {
			return false, io.EOF
		}
		return false, nil
	case binlogdatapb.OnDDLAction_STOP:
		if err := vp.activeDBClient().Begin(); err != nil {
			return false, err
		}
		if _, err := vp.updatePos(ctx, event.Timestamp); err != nil {
			return false, err
		}
		if err := vp.vr.setState(binlogdatapb.VReplicationWorkflowState_Stopped, "Stopped at DDL "+event.Statement); err != nil {
			return false, err
		}
		if err := vp.commit(); err != nil {
			return false, err
		}
		return false, io.EOF
	case binlogdatapb.OnDDLAction_EXEC:
		// DDL and position save cannot be committed atomically, so we only
		// publish the post-DDL barrier after the statement itself succeeds.
		if _, err := vp.query(ctx, event.Statement); err != nil {
			return false, err
		}
		posReached, err := vp.updatePos(ctx, event.Timestamp)
		if err != nil {
			return false, err
		}
		if posReached {
			return true, io.EOF
		}
		return true, nil
	case binlogdatapb.OnDDLAction_EXEC_IGNORE:
		executed := true
		if _, err := vp.query(ctx, event.Statement); err != nil {
			executed = false
			log.Info("Ignoring error for DDL", vp.vr.logAttrs(slog.Any("error", err), slog.String("query", event.Statement))...)
		}
		posReached, err := vp.updatePos(ctx, event.Timestamp)
		if err != nil {
			return executed, err
		}
		if posReached {
			return executed, io.EOF
		}
		return executed, nil
	default:
		return false, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "unsupported ddl action: %v", vp.vr.source.OnDdl)
	}
}
