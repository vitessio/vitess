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

/*
Functionality of this Executor is tested in go/test/endtoend/onlineddl/...
*/

package onlineddl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/pflag"
	"google.golang.org/protobuf/encoding/prototext"

	"vitess.io/vitess/go/constants/sidecar"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/capabilities"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/textutil"
	"vitess.io/vitess/go/timer"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/schemadiff"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/connpool"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	// ErrExecutorNotWritableTablet is generated when executor is asked to run a migration on a read-only server
	ErrExecutorNotWritableTablet = errors.New("cannot run migration on non-writable tablet")
	// ErrExecutorMigrationAlreadyRunning is generated when an attempt is made to run an operation that conflicts with a running migration
	ErrExecutorMigrationAlreadyRunning = errors.New("cannot run migration since a migration is already running")
	// ErrMigrationNotFound is returned by readMigration when given UUI cannot be found
	ErrMigrationNotFound = errors.New("migration not found")
)

var staleMigrationMinutesStats = stats.NewGauge("OnlineDDLStaleMigrationMinutes", "longest stale migration in minutes")

var (
	emptyResult                           = &sqltypes.Result{}
	acceptableDropTableIfExistsErrorCodes = []sqlerror.ErrorCode{sqlerror.ERCantFindFile, sqlerror.ERNoSuchTable}
	copyAlgorithm                         = sqlparser.AlgorithmValue(sqlparser.CopyStr)
)

var (
	migrationCheckInterval  = 1 * time.Minute
	retainOnlineDDLTables   = 24 * time.Hour
	maxConcurrentOnlineDDLs = 256

	migrationNextCheckIntervals = []time.Duration{1 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second}
	cutoverIntervals            = []time.Duration{0, 1 * time.Minute, 5 * time.Minute, 10 * time.Minute, 30 * time.Minute}
)

const (
	defaultCutOverThreshold  = 10 * time.Second
	minCutOverThreshold      = 5 * time.Second
	maxCutOverThreshold      = 30 * time.Second
	waitTimeoutDuringCutOver = 365 * 24 * time.Hour // maximum MySQL wait_timeout
)

func init() {
	servenv.OnParseFor("vtcombo", registerOnlineDDLFlags)
	servenv.OnParseFor("vttablet", registerOnlineDDLFlags)
}

func registerOnlineDDLFlags(fs *pflag.FlagSet) {
	utils.SetFlagDurationVar(fs, &migrationCheckInterval, "migration-check-interval", migrationCheckInterval, "Interval between migration checks")
	utils.SetFlagDurationVar(fs, &retainOnlineDDLTables, "retain-online-ddl-tables", retainOnlineDDLTables, "How long should vttablet keep an old migrated table before purging it")
	utils.SetFlagIntVar(fs, &maxConcurrentOnlineDDLs, "max-concurrent-online-ddl", maxConcurrentOnlineDDLs, "Maximum number of online DDL changes that may run concurrently")
}

const (
	staleMigrationFailMinutes            = 180
	staleMigrationWarningMinutes         = 5
	progressPctStarted           float64 = 0
	progressPctFull              float64 = 100.0
	etaSecondsUnknown                    = -1
	etaSecondsNow                        = 0
	rowsCopiedUnknown                    = 0
	emptyHint                            = ""
	readyToCompleteHint                  = "ready_to_complete"
	databasePoolSize                     = 3
	qrBufferExtraTimeout                 = 5 * time.Second
	grpcTimeout                          = 30 * time.Second
	// reviewQueryTimeout bounds the sidecar queries the migration review
	// issues while holding migrationMutex: the tick's context has no
	// deadline, and a stalled query must not hold the mutex indefinitely.
	reviewQueryTimeout               = 30 * time.Second
	vreplicationTestSuiteWaitSeconds = 5
)

// Executor is a state machine running migrations
type Executor struct {
	env                   tabletenv.Env
	pool                  *connpool.Pool
	tabletTypeFunc        func() topodatapb.TabletType
	ts                    *topo.Server
	lagThrottler          *throttle.Throttler
	toggleBufferTableFunc func(cancelCtx context.Context, tableName string, timeout time.Duration, bufferQueries bool)
	isPreparedPoolEmpty   func(tableName string) bool
	requestGCChecksFunc   func()
	tabletAlias           *topodatapb.TabletAlias

	keyspace string
	shard    string
	dbName   string

	initMutex      sync.Mutex
	migrationMutex sync.Mutex
	submitMutex    sync.Mutex // used when submitting migrations
	// ownedRunningMigrations lists UUIDs owned by this executor (consider this a map[string]bool)
	// A UUID listed in this map stands for a migration that is executing, and that this executor can control.
	// Migrations found to be running which are not listed in this map will either:
	// - be adopted by this executor (possible for vreplication migrations), or
	// - be terminated
	// The Executor auto-reviews the map and cleans up migrations thought to be running which are not running.
	ownedRunningMigrations sync.Map
	vreplicationLastError  map[string]*vterrors.LastError
	// vreplicationProgress records each stream observed since Open, with its
	// last observed copy-phase checkpoint; see vreplStreamShowsLiveness.
	vreplicationProgress map[string]vreplStreamProgress
	// vreplicationPendingCancel records cancellations (uuid -> reason) whose
	// terminal status transition has not landed yet. Internal cancellations
	// leave no durable cancelled_timestamp, and a successful stream stop
	// erases the Error verdict that triggered them, so this record is what
	// the review loop re-drives. Lost on restart like the other tracking; the
	// stale-migration fallback still converges.
	vreplicationPendingCancel map[string]string
	// vreplicationPendingRepair records streams whose repair RPC failed. The
	// engine applies the repair's write before it builds the replacement
	// controller, so the row may already read Running with no controller
	// behind it; the review re-drives the start, see redriveVReplRepair.
	// Cleared by Open like the other tracking, but the park record outlives
	// it: the first review since Open reconstructs the intent from a record
	// still behind a running row.
	vreplicationPendingRepair     map[string]bool
	tickReentranceFlag            atomic.Int64
	reviewedRunningMigrationsFlag bool

	ticks  *timer.Timer
	isOpen atomic.Int64

	// This will be a pointer to the executeQuery function unless
	// a custom sidecar database is used, then it will point to
	// the executeQueryWithSidecarDBReplacement function. This
	// variable assignment must be managed in the Open function.
	execQuery func(ctx context.Context, query string) (result *sqltypes.Result, err error)
}

type cancellableMigration struct {
	uuid    string
	message string
}

// resolveVReplStreamAction converts any stream verdict into a cancellation
// when the migration has an unfulfilled cancellation intent: a healthy stream
// produces no verdict of its own, so re-driving the cancellation here is what
// gets the migration out of 'running'.
func resolveVReplStreamAction(action vreplStreamAction, cancellationRequested bool) vreplStreamAction {
	if cancellationRequested {
		return vreplStreamCancel
	}
	return action
}

// forgetVReplStream drops a migration's in-memory stream tracking once it
// reaches a terminal status or is retried, so a finished migration's retry
// window cannot leak into a later RETRY of the same UUID. Callers must hold
// migrationMutex.
func (e *Executor) forgetVReplStream(uuid string) {
	delete(e.vreplicationLastError, uuid)
	delete(e.vreplicationPendingCancel, uuid)
	delete(e.vreplicationProgress, uuid)
	delete(e.vreplicationPendingRepair, uuid)
}

// forgetFinishedVReplStreams drops the stream tracking of every migration
// that is neither running nor pending. Migrations reach a terminal status by
// many paths (a successful cut-over has no single point to hook), so the
// tracking is reconciled against the migrations found on each review tick.
// Pending migrations keep theirs: a ready one may still carry a cancellation
// intent. Callers must hold migrationMutex.
func (e *Executor) forgetFinishedVReplStreams(uuidsFoundRunning, uuidsFoundPending map[string]bool) {
	forgetUnlessLive := func(uuid string) {
		if !uuidsFoundRunning[uuid] && !uuidsFoundPending[uuid] {
			e.forgetVReplStream(uuid)
		}
	}
	// Deleting during range is well-defined in Go.
	for uuid := range e.vreplicationLastError {
		forgetUnlessLive(uuid)
	}
	for uuid := range e.vreplicationPendingCancel {
		forgetUnlessLive(uuid)
	}
	for uuid := range e.vreplicationProgress {
		forgetUnlessLive(uuid)
	}
	for uuid := range e.vreplicationPendingRepair {
		forgetUnlessLive(uuid)
	}
}

// vreplStreamProgress holds the copy-phase progress checkpoint last observed
// for a migration's vreplication stream: the newest _vt.copy_state row id,
// or zero past the copy phase. Its presence records that the executor has
// observed the stream since it opened.
type vreplStreamProgress struct {
	copyStateID int64
}

// vreplThrottleLivenessWindow is how recent a stream's time_throttled stamp
// must be for active throttling to count as copy-phase liveness. Throttle
// updates are rate-limited on the stream side, so the window is generous.
const vreplThrottleLivenessWindow = 15 * time.Minute

// vreplStreamShowsLiveness reports whether the stream's advanced time_updated
// may count as liveness for the stale-migration policy, along with the
// observation to record: the copy-phase checkpoint, zero past the copy phase,
// nil on a failed lookup. It does not record it: refreshMigrationLiveness
// commits it as the new baseline only once the liveness refresh it earned has
// landed.
//
// Past the copy phase an advanced time_updated always counts: heartbeats only
// reach the applier once the stream is caught up. During the copy phase
// heartbeats also flow between failing copy attempts, so liveness additionally
// requires copy progress or active throttling. Progress is shown by either:
//   - a newer _vt.copy_state checkpoint than the last one observed, which
//     every committed batch inserts; or
//   - a stream rows_copied past the value the migration record holds, which
//     the executor acknowledges from the stream on every tick
//     (updateRowsCopied). The stream only counts committed batches, so
//     exceeding the acknowledged value proves durable progress since. It is
//     secondary because it can miss progress: rows_copied is a 30s-ticker
//     write of an in-memory counter, and a retried migration keeps its
//     earlier record.
//
// The first observation since this executor opened (a restart or a failover)
// counts on the advanced time_updated alone, as every observation did before
// this gate existed: the stale review runs later in the same tick, and a
// migration adopted after an outage longer than staleMigrationFailMinutes
// would otherwise be failed while its copy is active, before any checkpoint
// could be compared. The cost is bounded: the tracking is in-memory, so a
// stuck copy earns one budget per executor restart, not one per tick.
//
// The replication position is not a progress signal: catchup advances it
// before every copy attempt, whether or not the copy then succeeds. A failed
// copy-state lookup is not liveness either; it is re-evaluated on the next
// tick.
func (e *Executor) vreplStreamShowsLiveness(ctx context.Context, uuid string, s *VReplStream, acknowledgedRowsCopied int64) (showsLiveness bool, observed *vreplStreamProgress) {
	// The review holds migrationMutex on a tick context with no deadline.
	ctx, cancel := context.WithTimeout(ctx, reviewQueryTimeout)
	defer cancel()
	query, err := sqlparser.ParseAndBind(sqlReadCopyStateProgress,
		sqltypes.Int32BindVariable(s.id),
	)
	var csRow sqltypes.RowNamedValues
	if err == nil {
		var r *sqltypes.Result
		if r, err = e.execQuery(ctx, query); err == nil {
			if csRow = r.Named().Row(); csRow == nil {
				err = errors.New("no row returned")
			}
		}
	}
	if err != nil {
		log.Error("Online DDL: failed to read copy state for liveness evaluation; not refreshing liveness this tick",
			slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)), slog.Any("error", err))
		return false, nil
	}
	if csRow.AsInt64("cnt", 0) == 0 {
		// Copy phase complete: nothing to compare, but the observation is
		// still recorded.
		return true, &vreplStreamProgress{}
	}
	observed = &vreplStreamProgress{copyStateID: csRow.AsInt64("maxid", 0)}
	if s.rowsCopied > acknowledgedRowsCopied {
		return true, observed
	}
	if s.timeThrottled > 0 && time.Since(time.Unix(s.timeThrottled, 0)) <= vreplThrottleLivenessWindow {
		return true, observed
	}
	last, seen := e.vreplicationProgress[uuid]
	if !seen {
		// First observation since this executor opened: the advanced
		// time_updated counts, and the baseline recorded from here makes
		// every later observation require progress.
		return true, observed
	}
	return observed.copyStateID > last.copyStateID, observed
}

// refreshMigrationLiveness refreshes the migration's liveness_timestamp when
// the stream's time_updated has advanced past lastIndicator (the value the
// executor last acknowledged) and counts as liveness. The first observation
// since the executor opened is exempt from that comparison: on the first tick
// after adoption the restarted stream may not have written anything yet, and
// the stale review runs later in that same tick.
//
// The durable indicator and the in-memory baseline advance only once the
// timestamp write has landed: advancing either on a failed write would
// acknowledge the time_updated — and consume the checkpoint that earned it —
// while liveness_timestamp stayed stale, leaving nothing to retry until the
// next checkpoint. Left as they were, the next tick retries the refresh. The
// rows_copied acknowledgment is not held back the same way: updateRowsCopied
// runs later in the tick regardless, and the retained checkpoint credit is
// what carries the retry.
func (e *Executor) refreshMigrationLiveness(ctx context.Context, uuid string, s *VReplStream, acknowledgedRowsCopied int64, lastIndicator int64) {
	if _, seen := e.vreplicationProgress[uuid]; seen && lastIndicator >= s.livenessTimeIndicator() {
		return
	}
	showsLiveness, observed := e.vreplStreamShowsLiveness(ctx, uuid, s, acknowledgedRowsCopied)
	if showsLiveness {
		if err := e.updateMigrationTimestamp(ctx, "liveness_timestamp", uuid); err != nil {
			log.Error("Online DDL: failed to refresh migration liveness; will retry on the next tick",
				slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Any("error", err))
			return
		}
		_ = e.updateVitessLivenessIndicator(ctx, uuid, s.livenessTimeIndicator())
	}
	if observed != nil {
		e.vreplicationProgress[uuid] = *observed
	}
}

// cancellationRequestedByUserMessage is the reason recorded for a user
// cancellation re-driven without its recorded intent (which does not survive
// an executor restart): the durable cancelled_timestamp proves the request,
// but not its original text.
const cancellationRequestedByUserMessage = "cancellation requested by user"

// vreplStreamAction is reviewVReplStreamError's decision on what
// reviewRunningMigrations should do about a running migration's
// vreplication stream.
type vreplStreamAction int

const (
	// vreplStreamNoAction: the stream reports no error, or a transient
	// error still within the LastError retry window; leave it alone.
	vreplStreamNoAction vreplStreamAction = iota
	// vreplStreamCancel: the stream's error is terminal for the migration;
	// cancel (fail) the migration.
	vreplStreamCancel
	// vreplStreamRepair: the stream parked on a retries-exhausted error,
	// which only a stream created before the retry-forever override existed
	// can do (e.g. across a rolling upgrade); restart it with the override
	// installed rather than fail the migration.
	vreplStreamRepair
)

// pendingMigration carries both the UUID and migration context of a pending migration.
// The context is required so that in-order completion logic can be scoped per-context:
// migrations from different contexts form independent sequences and must not block each other.
type pendingMigration struct {
	uuid             string
	migrationContext string
}

func newCancellableMigration(uuid string, message string) *cancellableMigration {
	return &cancellableMigration{uuid: uuid, message: message}
}

// newGCTableRetainTime returns the time until which a new GC table is to be retained
func newGCTableRetainTime() time.Time {
	return time.Now().UTC().Add(retainOnlineDDLTables)
}

// safeMigrationCutOverThreshold receives a desired threshold, and returns a cut-over threshold that
// is reasonable to use
func safeMigrationCutOverThreshold(threshold time.Duration) (time.Duration, error) {
	switch {
	case threshold == 0:
		return defaultCutOverThreshold, nil
	case threshold < minCutOverThreshold:
		return defaultCutOverThreshold, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cut-over min value is %v", minCutOverThreshold)
	case threshold > maxCutOverThreshold:
		return defaultCutOverThreshold, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cut-over max value is %v", maxCutOverThreshold)
	default:
		return threshold, nil
	}
}

// NewExecutor creates a new executor.
func NewExecutor(env tabletenv.Env, tabletAlias *topodatapb.TabletAlias, ts *topo.Server,
	lagThrottler *throttle.Throttler,
	tabletTypeFunc func() topodatapb.TabletType,
	toggleBufferTableFunc func(cancelCtx context.Context, tableName string, timeout time.Duration, bufferQueries bool),
	requestGCChecksFunc func(),
	isPreparedPoolEmpty func(tableName string) bool,
) *Executor {
	// sanitize flags
	if maxConcurrentOnlineDDLs < 1 {
		maxConcurrentOnlineDDLs = 1 // or else nothing will ever run
	}
	return &Executor{
		env:         env,
		tabletAlias: tabletAlias.CloneVT(),

		pool: connpool.NewPool(env, "OnlineDDLExecutorPool", tabletenv.ConnPoolConfig{
			Size:        databasePoolSize,
			IdleTimeout: env.Config().OltpReadPool.IdleTimeout,
		}),
		tabletTypeFunc:        tabletTypeFunc,
		ts:                    ts,
		lagThrottler:          lagThrottler,
		toggleBufferTableFunc: toggleBufferTableFunc,
		isPreparedPoolEmpty:   isPreparedPoolEmpty,
		requestGCChecksFunc:   requestGCChecksFunc,
		ticks:                 timer.NewTimer(migrationCheckInterval),
		// Gracefully return an error if any caller tries to execute
		// a query before the executor has been fully opened.
		execQuery: func(ctx context.Context, query string) (result *sqltypes.Result, err error) {
			return nil, vterrors.New(vtrpcpb.Code_UNAVAILABLE, "onlineddl executor is closed")
		},
	}
}

func (e *Executor) executeQuery(ctx context.Context, query string) (result *sqltypes.Result, err error) {
	defer e.env.LogError()

	conn, err := e.pool.Get(ctx, nil)
	if err != nil {
		return result, err
	}
	defer conn.Recycle()

	return conn.Conn.Exec(ctx, query, -1, true)
}

func (e *Executor) executeQueryWithSidecarDBReplacement(ctx context.Context, query string) (result *sqltypes.Result, err error) {
	defer e.env.LogError()

	conn, err := e.pool.Get(ctx, nil)
	if err != nil {
		return result, err
	}
	defer conn.Recycle()

	// Replace any provided sidecar DB qualifiers with the correct one.
	uq, err := e.env.Environment().Parser().ReplaceTableQualifiers(query, sidecar.DefaultName, sidecar.GetName())
	if err != nil {
		return nil, err
	}
	return conn.Conn.Exec(ctx, uq, -1, true)
}

// TabletAliasString returns tablet alias as string (duh)
func (e *Executor) TabletAliasString() string {
	return topoproto.TabletAliasString(e.tabletAlias)
}

// migrationLogAttrs returns the attributes that identify onlineDDL in log
// records, followed by attrs.
func (e *Executor) migrationLogAttrs(onlineDDL *schema.OnlineDDL, attrs ...slog.Attr) []slog.Attr {
	logAttrs := make([]slog.Attr, 0, 3+len(attrs))
	logAttrs = append(logAttrs, slog.String("uuid", onlineDDL.UUID), slog.String("table", onlineDDL.Table), slog.String("tablet", e.TabletAliasString()))
	return append(logAttrs, attrs...)
}

// InitDBConfig initializes keyspace
func (e *Executor) InitDBConfig(keyspace, shard, dbName string) {
	e.keyspace = keyspace
	e.shard = shard
	e.dbName = dbName
}

// Open opens database pool and initializes the schema
func (e *Executor) Open() error {
	e.initMutex.Lock()
	defer e.initMutex.Unlock()
	if e.isOpen.Load() > 0 || !e.env.Config().EnableOnlineDDL {
		return nil
	}
	log.Info("onlineDDL Executor Open()")

	e.reviewedRunningMigrationsFlag = false // will be set as "true" by reviewRunningMigrations()
	e.ownedRunningMigrations.Range(func(k, _ any) bool {
		e.ownedRunningMigrations.Delete(k)
		return true
	})
	e.vreplicationLastError = make(map[string]*vterrors.LastError)
	e.vreplicationPendingCancel = make(map[string]string)
	e.vreplicationProgress = make(map[string]vreplStreamProgress)
	e.vreplicationPendingRepair = make(map[string]bool)

	if sidecar.GetName() != sidecar.DefaultName {
		e.execQuery = e.executeQueryWithSidecarDBReplacement
	} else {
		e.execQuery = e.executeQuery
	}

	e.pool.Open(e.env.Config().DB.AppWithDB(), e.env.Config().DB.DbaWithDB(), e.env.Config().DB.AppDebugWithDB())
	e.ticks.Start(e.onMigrationCheckTick)
	e.triggerNextCheckInterval()

	e.isOpen.Store(1)

	return nil
}

// Close frees resources
func (e *Executor) Close() {
	e.initMutex.Lock()
	defer e.initMutex.Unlock()
	if e.isOpen.Load() == 0 {
		return
	}
	log.Info("onlineDDL Executor Close()")

	e.ticks.Stop()
	e.pool.Close()
	e.isOpen.Store(0)
}

// triggerNextCheckInterval the next tick sooner than normal
func (e *Executor) triggerNextCheckInterval() {
	for _, interval := range migrationNextCheckIntervals {
		e.ticks.TriggerAfter(interval)
	}
}

// matchesShards checks whether given comma delimited shard names include this tablet's shard. If the input param is empty then
// that implicitly means "true"
func (e *Executor) matchesShards(commaDelimitedShards string) bool {
	shards := textutil.SplitDelimitedList(commaDelimitedShards)
	if len(shards) == 0 {
		// Nothing explicitly defined, so implicitly all shards are allowed
		return true
	}
	return slices.Contains(shards, e.shard)
}

// countOwnedRunningMigrations returns an estimate of current count of running migrations; this is
// normally an accurate number, but can be inexact because the executor periodically reviews
// e.ownedRunningMigrations and adds/removes migrations based on actual migration state.
func (e *Executor) countOwnedRunningMigrations() (count int) {
	e.ownedRunningMigrations.Range(func(_, val any) bool {
		if _, ok := val.(*schema.OnlineDDL); ok {
			count++
		}
		return true // continue iteration
	})
	return count
}

// allowConcurrentMigration checks if the given migration is allowed to run concurrently.
// First, the migration itself must declare --allow-concurrent. But then, there's also some
// restrictions on which migrations exactly are allowed such concurrency.
func (e *Executor) allowConcurrentMigration(onlineDDL *schema.OnlineDDL) (action sqlparser.DDLAction, allowConcurrent bool) {
	if !onlineDDL.StrategySetting().IsAllowConcurrent() {
		return action, false
	}

	var err error
	action, err = onlineDDL.GetAction(e.env.Environment().Parser())
	if err != nil {
		return action, false
	}
	switch action {
	case sqlparser.CreateDDLAction, sqlparser.DropDDLAction:
		// CREATE TABLE, DROP TABLE are allowed to run concurrently.
		return action, true
	case sqlparser.AlterDDLAction:
		// ALTER is only allowed concurrent execution if this is a Vitess migration
		strategy := onlineDDL.StrategySetting().Strategy
		return action, (strategy == schema.DDLStrategyOnline || strategy == schema.DDLStrategyVitess)
	case sqlparser.RevertDDLAction:
		// REVERT is allowed to run concurrently.
		// Reminder that REVERT is supported for CREATE, DROP and for 'vitess' ALTER, but never for
		// 'direct' or 'mysql' ALTERs
		return action, true
	}
	return action, false
}

func (e *Executor) proposedMigrationConflictsWithRunningMigration(runningMigration, proposedMigration *schema.OnlineDDL) bool {
	if runningMigration.Table == proposedMigration.Table {
		// migrations operate on same table
		return true
	}
	_, isRunningMigrationAllowConcurrent := e.allowConcurrentMigration(runningMigration)
	proposedMigrationAction, isProposedMigrationAllowConcurrent := e.allowConcurrentMigration(proposedMigration)
	if !isRunningMigrationAllowConcurrent && !isProposedMigrationAllowConcurrent {
		// neither allowed concurrently
		return true
	}
	if proposedMigrationAction == sqlparser.AlterDDLAction {
		// A new ALTER migration conflicts with an existing migration if the existing migration is still not ready to complete.
		// Specifically, if the running migration is an ALTER, and is still busy with copying rows (copy_state), then
		// we consider the two to be conflicting. But, if the running migration is done copying rows, and is now only
		// applying binary logs, and is up-to-date, then we consider a new ALTER migration to be non-conflicting.
		if atomic.LoadInt64(&runningMigration.WasReadyToComplete) == 0 && runningMigration.MigrationContext == proposedMigration.MigrationContext {
			return true
		}
	}
	return false
}

// isAnyConflictingMigrationRunning checks if there's any running migration that conflicts with the
// given migration, such that they can't both run concurrently.
func (e *Executor) isAnyConflictingMigrationRunning(onlineDDL *schema.OnlineDDL) (conflictFound bool, conflictingMigration *schema.OnlineDDL) {
	e.ownedRunningMigrations.Range(func(_, val any) bool {
		runningMigration, ok := val.(*schema.OnlineDDL)
		if !ok {
			return true // continue iteration
		}
		if e.proposedMigrationConflictsWithRunningMigration(runningMigration, onlineDDL) {
			conflictingMigration = runningMigration
			return false // stop iteration, no need to review other migrations
		}
		return true // continue iteration
	})
	return (conflictingMigration != nil), conflictingMigration
}

// buildIdentifierQuery builds a query from a template whose %a placeholders are
// all identifiers, escaping each one.
//
// sqlparser.BuildParsedQuery writes a %a argument verbatim; the escaping in
// ParsedQuery.GenerateQuery only happens for callers that bind variables, and
// the callers here execute the statement text as it stands. A table name reaches
// us straight from the tenant's DDL, so it has to be escaped before the
// statement text exists. Otherwise a name holding a back quote closes its own
// quoting, and the rest of the name becomes part of the statement, which can then
// name other tables or add clauses, and some of these statements run on the DBA
// connection. The connections do not negotiate CLIENT_MULTI_STATEMENTS, so a ';'
// does not start another statement, but the one statement is already the wrong
// one.
//
// sqlescape.EscapeID supplies the back quotes and doubles any inside the name,
// so the templates must not quote %a themselves.
//
// The template type is what pairs a template with this builder rather than with
// buildLiteralQuery or with sqlparser.BuildParsedQuery; see the note on
// identifierQueryTemplate.
//
// What comes back is the statement text, not the *ParsedQuery BuildParsedQuery
// produced. That ParsedQuery still holds a bind location for every %a, now
// pointing at text we have already escaped, so binding it would fail with a
// missing bind variable. No caller wants that, and returning a string leaves
// nothing to misuse.
func buildIdentifierQuery(template identifierQueryTemplate, identifiers ...string) string {
	args := make([]any, len(identifiers))
	for i, identifier := range identifiers {
		args[i] = sqlescape.EscapeID(identifier)
	}
	return sqlparser.BuildParsedQuery(string(template), args...).Query
}

// buildLiteralQuery builds a query from a template whose %a placeholders are all
// string literals, encoding each one. See buildIdentifierQuery for why the
// encoding cannot be left to GenerateQuery. The encoder supplies the quotes, so
// the templates must not quote %a themselves.
func buildLiteralQuery(template literalQueryTemplate, literals ...string) string {
	args := make([]any, len(literals))
	for i, literal := range literals {
		args[i] = sqltypes.EncodeStringSQL(literal)
	}
	return sqlparser.BuildParsedQuery(string(template), args...).Query
}

// likePatternEscaper escapes a table name for use as a LIKE pattern that matches
// only that name: the escape character itself first, then the '%' and '_'
// wildcards, all of which a table name may hold.
var likePatternEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// buildTableExistsQuery builds the SHOW TABLES LIKE query used to test for the
// existence of a single table, with a pattern that matches only that table.
func buildTableExistsQuery(tableName string) string {
	return buildLiteralQuery(sqlShowTablesLike, likePatternEscaper.Replace(tableName))
}

// buildTableStatusQuery builds the SHOW TABLE STATUS LIKE query for a single
// table, with a pattern that matches only that table: its caller requires
// exactly one row.
func buildTableStatusQuery(tableName string) string {
	return buildLiteralQuery(sqlShowTableStatus, likePatternEscaper.Replace(tableName))
}

// tableExists checks if a given table exists.
func (e *Executor) tableExists(ctx context.Context, tableName string) (bool, error) {
	rs, err := e.execQuery(ctx, buildTableExistsQuery(tableName))
	if err != nil {
		return false, err
	}
	row := rs.Named().Row()
	return (row != nil), nil
}

// showCreateTable returns the SHOW CREATE statement for a table or a view
func (e *Executor) showCreateTable(ctx context.Context, tableName string) (string, error) {
	showCreateQuery := buildIdentifierQuery(sqlShowCreateTable, tableName)
	rs, err := e.execQuery(ctx, showCreateQuery)
	if err != nil {
		return "", err
	}
	if len(rs.Rows) == 0 {
		return "", nil
	}
	row := rs.Rows[0]
	return row[1].ToString(), nil
}

// getCreateTableStatement gets a formal AlterTable representation of the given table
func (e *Executor) getCreateTableStatement(ctx context.Context, tableName string) (*sqlparser.CreateTable, error) {
	showCreateTable, err := e.showCreateTable(ctx, tableName)
	if err != nil {
		return nil, vterrors.Wrapf(err, "in Executor.getCreateTableStatement()")
	}
	stmt, err := e.env.Environment().Parser().ParseStrictDDL(showCreateTable)
	if err != nil {
		return nil, err
	}
	createTable, ok := stmt.(*sqlparser.CreateTable)
	if !ok {
		return nil, schemadiff.ErrExpectedCreateTable
	}
	return createTable, nil
}

// executeDirectly runs a DDL query directly on the backend MySQL server.
// This is primarily used for CREATE/DROP/RENAME TABLE statements.
func (e *Executor) executeDirectly(ctx context.Context, onlineDDL *schema.OnlineDDL, acceptableMySQLErrorCodes ...sqlerror.ErrorCode) (acceptableErrorCodeFound bool, err error) {
	conn, err := dbconnpool.NewDBConnection(ctx, e.env.Config().DB.DbaWithDB())
	if err != nil {
		return false, err
	}
	defer conn.Close()

	restoreSessionVariablesFunc, err := e.initMigrationSessionVariables(ctx, onlineDDL, conn)
	defer restoreSessionVariablesFunc()
	if err != nil {
		return false, err
	}
	restoreSQLModeFunc, err := e.initMigrationSQLMode(ctx, onlineDDL, conn)
	defer restoreSQLModeFunc()
	if err != nil {
		return false, err
	}

	_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusRunning, false, progressPctStarted, etaSecondsUnknown, rowsCopiedUnknown, emptyHint)
	if onlineDDL.StrategySetting().IsAllowForeignKeysFlag() {
		// Foreign key support is curently "unsafe". We further put the burden on the user
		// by disabling foreign key checks. With this, the user is able to create cyclic
		// foreign key references (e.g. t1<->t2) without going through the trouble of
		// CREATE TABLE t1->CREATE TABLE t2->ALTER TABLE t1 ADD FOREIGN KEY ... REFERENCES ts
		// Grab current sql_mode value
		if _, err := conn.ExecuteFetch(`set @vt_onlineddl_foreign_key_checks=@@foreign_key_checks`, 0, false); err != nil {
			return false, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "could not read foreign_key_checks: %v", err)
		}
		_, err = conn.ExecuteFetch("SET foreign_key_checks=0", 0, false)
		if err != nil {
			return false, err
		}
		defer conn.ExecuteFetch("SET foreign_key_checks=@vt_onlineddl_foreign_key_checks", 0, false)
	}
	restoreLockWaitTimeout, err := e.initDBConnectionLockWaitTimeout(conn, onlineDDL.CutOverThreshold)
	if err != nil {
		return false, vterrors.Wrap(err, "failed to set lock_wait_timeout on direct connection")
	}
	defer restoreLockWaitTimeout()
	_, err = conn.ExecuteFetch(onlineDDL.SQL, 0, false)
	if err != nil {
		// let's see if this error is actually acceptable
		if merr, ok := err.(*sqlerror.SQLError); ok {
			if slices.Contains(acceptableMySQLErrorCodes, merr.Num) {
				// we don't consider this to be an error.
				acceptableErrorCodeFound = true
				err = nil
			}
		}
	}
	if err != nil {
		return false, err
	}
	defer e.reloadSchema(ctx)
	_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, rowsCopiedUnknown, emptyHint)

	return acceptableErrorCodeFound, nil
}

// doesConnectionInfoMatch checks if theres a MySQL connection in PROCESSLIST whose Info matches given text
func (e *Executor) doesConnectionInfoMatch(ctx context.Context, connID int64, submatch string) (bool, error) {
	findProcessQuery, err := sqlparser.ParseAndBind(sqlFindProcess,
		sqltypes.Int64BindVariable(connID),
		sqltypes.StringBindVariable("%"+submatch+"%"),
	)
	if err != nil {
		return false, err
	}
	rs, err := e.execQuery(ctx, findProcessQuery)
	if err != nil {
		return false, err
	}
	return len(rs.Rows) == 1, nil
}

// tableParticipatesInForeignKeyRelationship checks if a given table is either a parent or a child in at least one foreign key constraint
func (e *Executor) tableParticipatesInForeignKeyRelationship(ctx context.Context, schema string, table string) (bool, error) {
	for _, fkQuery := range []string{selSelectCountFKParentConstraints, selSelectCountFKChildConstraints} {
		query, err := sqlparser.ParseAndBind(fkQuery,
			sqltypes.StringBindVariable(schema),
			sqltypes.StringBindVariable(table),
		)
		if err != nil {
			return false, err
		}
		r, err := e.execQuery(ctx, query)
		if err != nil {
			return false, err
		}
		row := r.Named().Row()
		if row == nil {
			return false, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "unexpected result from INFORMATION_SCHEMA.KEY_COLUMN_USAGE query: %s", query)
		}
		countFKConstraints := row.AsInt64("num_fk_constraints", 0)
		if countFKConstraints > 0 {
			return true, nil
		}
	}
	return false, nil
}

func (e *Executor) validateTableForAlterAction(ctx context.Context, onlineDDL *schema.OnlineDDL) (err error) {
	participatesInFK, err := e.tableParticipatesInForeignKeyRelationship(ctx, onlineDDL.Schema, onlineDDL.Table)
	if err != nil {
		return vterrors.Wrapf(err, "error while attempting to validate whether table %s participates in FOREIGN KEY constraint", onlineDDL.Table)
	}
	if participatesInFK {
		if !onlineDDL.StrategySetting().IsAllowForeignKeysFlag() {
			// FK migrations not allowed
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "table %s participates in a FOREIGN KEY constraint and FOREIGN KEY constraints are not supported in Online DDL unless the *experimental and unsafe* --unsafe-allow-foreign-keys strategy flag is specified", onlineDDL.Table)
		}
		// FK migrations allowed. Validate that underlying MySQL server supports it.
		preserveFKSupported, err := e.isPreserveForeignKeySupported(ctx)
		if err != nil {
			return vterrors.Wrapf(err, "error while attempting to validate whether 'rename_table_preserve_foreign_key' is supported")
		}
		if !preserveFKSupported {
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "table %s participates in a FOREIGN KEY constraint and underlying database server does not support `rename_table_preserve_foreign_key`", onlineDDL.Table)
		}
	}
	return nil
}

// primaryPosition returns the MySQL/MariaDB position (typically GTID pos) on the tablet
func (e *Executor) primaryPosition(ctx context.Context) (pos replication.Position, err error) {
	conn, err := dbconnpool.NewDBConnection(ctx, e.env.Config().DB.DbaWithDB())
	if err != nil {
		return pos, err
	}
	defer conn.Close()

	pos, err = conn.PrimaryPosition()
	return pos, err
}

// terminateVReplMigration stops vreplication, then removes the _vt.vreplication entry for the given migration
func (e *Executor) terminateVReplMigration(ctx context.Context, uuid string, deleteEntry bool) error {
	tablet, err := e.ts.GetTablet(ctx, e.tabletAlias)
	if err != nil {
		return err
	}
	query, err := sqlparser.ParseAndBind(sqlStopVReplStream,
		sqltypes.StringBindVariable(e.dbName),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	// When a delete follows, the stop is only a graceful act and its failure
	// is just logged. Without one, the stop IS the termination and its
	// failure must propagate: CancelMigration gates the terminal transition
	// on it, and swallowing it would fail the migration while its stream
	// keeps applying changes.
	if _, err := e.vreplicationExec(ctx, tablet.Tablet, query); err != nil {
		log.Error("FAIL vreplicationExec",
			slog.String("uuid", uuid),
			slog.String("query", query),
			slog.Any("error", err),
			slog.String("error_code", vterrors.Code(err).String()),
		)
		if !deleteEntry {
			return err
		}
	}
	if deleteEntry {
		if err := e.deleteVReplicationEntry(ctx, uuid); err != nil {
			return err
		}
	}

	return nil
}

func (e *Executor) startVReplication(ctx context.Context, tablet *topodatapb.Tablet, workflow string) (err error) {
	query, err := sqlparser.ParseAndBind(sqlStartVReplStream,
		sqltypes.StringBindVariable(e.dbName),
		sqltypes.StringBindVariable(workflow),
	)
	if err != nil {
		return err
	}
	if _, err := e.vreplicationExec(ctx, tablet, query); err != nil {
		return vterrors.Wrapf(err, "FAIL vreplicationExec: uuid=%s, query=%v", workflow, query)
	}
	return nil
}

// killTableLockHoldersAndAccessors kills any active queries using the given table, and also kills
// connections with open transactions, holding locks on the table.
// This is done on a best-effort basis, by issuing `KILL` and `KILL QUERY` commands. As MySQL goes,
// it is not guaranteed that the queries/transactions will terminate in a timely manner.
func (e *Executor) killTableLockHoldersAndAccessors(ctx context.Context, uuid string, tableName string, excludeIds ...int64) error {
	log.Info("killTableLockHoldersAndAccessors", slog.String("uuid", uuid), slog.String("table", tableName))
	conn, err := dbconnpool.NewDBConnection(ctx, e.env.Config().DB.DbaWithDB())
	if err != nil {
		return err
	}
	defer conn.Close()

	skipKill := func(threadId int64) bool {
		return slices.Contains(excludeIds, threadId)
	}
	{
		// First, let's look at PROCESSLIST for queries that _might_ be operating on our table. This may have
		// plenty false positives as we're simply looking for the table name as a query substring.
		likeVariable := "%" + tableName + "%"
		query, err := sqlparser.ParseAndBind(sqlFindProcessByInfo, sqltypes.StringBindVariable(likeVariable))
		if err != nil {
			return err
		}
		rs, err := conn.Conn.ExecuteFetch(query, -1, true)
		if err != nil {
			return vterrors.Wrapf(err, "finding queries potentially operating on table")
		}

		log.Info("killTableLockHoldersAndAccessors: found potential queries", slog.String("uuid", uuid), slog.Int("query_count", len(rs.Rows)))
		// Now that we have some list of queries, we actually parse them to find whether the query actually references our table:
		for _, row := range rs.Named().Rows {
			threadId := row.AsInt64("id", 0)
			if skipKill(threadId) {
				log.Info("killTableLockHoldersAndAccessors: skipping thread as it is excluded", slog.String("uuid", uuid), slog.Int64("connection_id", threadId))
				continue
			}
			infoQuery := row.AsString("info", "")
			stmt, err := e.env.Environment().Parser().Parse(infoQuery)
			if err != nil {
				log.Error("unable to parse processlist Info query",
					slog.String("uuid", uuid),
					slog.String("query", infoQuery),
					slog.Any("error", err),
					slog.String("error_code", vterrors.Code(err).String()),
				)
				continue
			}
			queryUsesTable := false
			_ = sqlparser.Walk(func(node sqlparser.SQLNode) (kontinue bool, err error) {
				switch node := node.(type) {
				case *sqlparser.TableName:
					if node.Name.String() == tableName {
						queryUsesTable = true
						return false, nil
					}
				case *sqlparser.AliasedTableExpr:
					if alasedTableName, ok := node.Expr.(sqlparser.TableName); ok {
						if alasedTableName.Name.String() == tableName {
							queryUsesTable = true
							return false, nil
						}
					}
				}
				return true, nil
			}, stmt)

			if queryUsesTable {
				log.Info("killTableLockHoldersAndAccessors: killing query",
					slog.String("uuid", uuid),
					slog.Int64("connection_id", threadId),
					slog.String("query", fmt.Sprintf("%.100s", infoQuery)),
				)
				killQuery := fmt.Sprintf("KILL QUERY %d", threadId)
				if _, err := conn.Conn.ExecuteFetch(killQuery, 1, false); err != nil {
					log.Error("could not kill query. Ignoring",
						slog.String("uuid", uuid),
						slog.Int64("connection_id", threadId),
						slog.Any("error", err),
					)
				}
			}
		}
	}
	capableOf := mysql.ServerVersionCapableOf(conn.ServerVersion)
	terminateTransactions := func(capability capabilities.FlavorCapability, query string, column string, description string) error {
		capable, err := capableOf(capability)
		if err != nil {
			return err
		}
		if !capable {
			return nil
		}
		query, err = sqlparser.ParseAndBind(query, sqltypes.StringBindVariable(tableName))
		if err != nil {
			return err
		}
		rs, err := conn.Conn.ExecuteFetch(query, -1, true)
		if err != nil {
			return vterrors.Wrapf(err, "finding transactions locking table `%s` %s", tableName, description)
		}
		log.Info("terminateTransactions: found transactions locking table",
			slog.String("uuid", uuid),
			slog.Int("transaction_count", len(rs.Rows)),
			slog.String("table", tableName),
			slog.String("lock_type", description),
		)
		for _, row := range rs.Named().Rows {
			threadId := row.AsInt64(column, 0)
			if skipKill(threadId) {
				log.Info("terminateTransactions: skipping thread as it is excluded", slog.String("uuid", uuid), slog.Int64("connection_id", threadId))
				continue
			}
			log.Info("terminateTransactions: killing connection with transaction locking table",
				slog.String("uuid", uuid),
				slog.Int64("connection_id", threadId),
				slog.String("table", tableName),
				slog.String("lock_type", description),
			)
			killConnection := fmt.Sprintf("KILL %d", threadId)
			_, err = conn.Conn.ExecuteFetch(killConnection, 1, false)
			if err != nil {
				log.Error("terminateTransactions: unable to kill the connection locking table",
					slog.String("uuid", uuid),
					slog.Int64("connection_id", threadId),
					slog.String("table", tableName),
					slog.String("lock_type", description),
					slog.Any("error", err),
				)
			}
		}
		return nil
	}
	if err := terminateTransactions(capabilities.PerformanceSchemaDataLocksTableCapability, sqlProcessWithLocksOnTable, "trx_mysql_thread_id", "data"); err != nil {
		return err
	}
	if err := terminateTransactions(capabilities.PerformanceSchemaMetadataLocksTableCapability, sqlProcessWithMetadataLocksOnTable, "processlist_id", "metadata"); err != nil {
		return err
	}

	return nil
}

// cutOverVReplMigration stops vreplication, then removes the _vt.vreplication entry for the given migration
func (e *Executor) cutOverVReplMigration(ctx context.Context, s *VReplStream, shouldForceCutOver bool) error {
	if err := e.incrementCutoverAttempts(ctx, s.workflow); err != nil {
		return vterrors.Wrapf(err, "cutover: failed incrementing cutover attempts")
	}

	tmClient := e.tabletManagerClient()
	defer tmClient.Close()

	// sanity checks:
	vreplTable, err := getVreplTable(s)
	if err != nil {
		return vterrors.Wrapf(err, "cutover: failed getting vreplication table")
	}

	// get topology client & entities:
	tablet, err := e.ts.GetTablet(ctx, e.tabletAlias)
	if err != nil {
		return vterrors.Wrapf(err, "cutover: failed reading vreplication table")
	}

	// information about source tablet
	onlineDDL, row, err := e.readMigration(ctx, s.workflow)
	if err != nil {
		return vterrors.Wrapf(err, "cutover: failed reading migration")
	}
	cutOverLogAttrs := func(attrs ...slog.Attr) []slog.Attr {
		return e.migrationLogAttrs(onlineDDL, append([]slog.Attr{slog.String("workflow", s.workflow), slog.Int64("stream_id", int64(s.id))}, attrs...)...)
	}
	needsShadowTableAnalysis := row["shadow_analyzed_timestamp"].IsNull()
	isVreplicationTestSuite := onlineDDL.StrategySetting().IsVreplicationTestSuite()
	e.updateMigrationStage(ctx, onlineDDL.UUID, "starting cut-over")

	var sentryTableName string

	waitForPos := func(s *VReplStream, pos replication.Position, timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		// Wait for target to reach the up-to-date pos
		if err := tmClient.VReplicationWaitForPos(ctx, tablet.Tablet, s.id, replication.EncodePosition(pos)); err != nil {
			if s, _ := e.readVReplStream(ctx, s.workflow, true); s != nil {
				err = vterrors.Wrapf(err, "read vrepl position %v", s.pos)
			}
			return vterrors.Wrapf(err, "failed waiting for position %v", replication.EncodePosition(pos))
		}
		// Target is now in sync with source!
		return nil
	}

	if !isVreplicationTestSuite {
		// A bit early on, we generate a name for the sentry table
		// We do this here because right now we're in a safe place where nothing happened yet. If there's an error now, bail out
		// and no harm done.
		// Later on, when traffic is blocked and tables renamed, that's a more dangerous place to be in; we want as little logic
		// in that place as possible.
		sentryTableName, err = schema.GenerateGCTableName(schema.HoldTableGCState, newGCTableRetainTime())
		if err != nil {
			return vterrors.Wrapf(err, "failed creating sentry table name")
		}

		// We create the sentry table before toggling writes, because this involves a WaitForPos, which takes some time. We
		// don't want to overload the buffering time with this excessive wait.

		if err := e.updateArtifacts(ctx, onlineDDL.UUID, sentryTableName); err != nil {
			return vterrors.Wrapf(err, "failed updating artifacts with sentry table name")
		}

		dropSentryTableQuery := buildIdentifierQuery(sqlDropTableIfExists, sentryTableName)
		defer func() {
			// cut-over attempts may fail. We create a new, unique sentry table for every
			// cut-over attempt. We could just leave them hanging around, and let gcArtifacts()
			// and the table GC mechanism to take care of them. But then again, if we happen
			// to have many cut-over attempts, that just proliferates and overloads the schema,
			// and also bloats the `artifacts` column.
			// The thing is, the sentry table is empty, and we really don't need it once the cut-over
			// step is done (whether successful or failed). So, it's a cheap operation to drop the
			// table right away, which we do, and then also reduce the `artifact` column length by
			// removing the entry
			_, err := e.execQuery(ctx, dropSentryTableQuery)
			if err == nil {
				e.clearSingleArtifact(ctx, onlineDDL.UUID, sentryTableName)
			}
			// This was a best effort optimization. Possibly the error is not nil. Which means we
			// still have a record of the sentry table, and gcArtifacts() will still be able to take
			// care of it in the future.
		}()

		preparation := func() error {
			preparationsConn, err := e.pool.Get(ctx, nil)
			if err != nil {
				return vterrors.Wrap(err, "failed getting preparation connection")
			}
			defer preparationsConn.Recycle()
			// Set large enough `@@lock_wait_timeout` so that it does not interfere with the cut-over operation.
			// The code will ensure everything that needs to be terminated by `onlineDDL.CutOverThreshold` will be terminated.
			preparationConnRestoreLockWaitTimeout, err := e.initConnectionLockWaitTimeout(ctx, preparationsConn.Conn, 3*onlineDDL.CutOverThreshold)
			if err != nil {
				return vterrors.Wrap(err, "failed setting lock_wait_timeout on locking connection")
			}
			defer preparationConnRestoreLockWaitTimeout()

			if needsShadowTableAnalysis {
				// Run `ANALYZE TABLE` on the vreplication table so that it has up-to-date statistics at cut-over.
				// The statement will be replicated, so that in case there's a PRS/ERS shortly after cut-over, the
				// promoted replica will have good statistics.
				analyzeQuery := buildIdentifierQuery(sqlAnalyzeTable, vreplTable)
				_, analyzeErr := preparationsConn.Conn.Exec(ctx, analyzeQuery, -1, false)
				e.recordShadowTableAnalysis(ctx, s.workflow, analyzeErr)
				// This command will have blocked the table for writes, presumably only for a brief time. But this can cause
				// vreplication to now lag. Thankfully we're gonna create the sentry table and waitForPos.
			}
			createSentryQuery := buildIdentifierQuery(sqlCreateSentryTable, sentryTableName)
			if _, err := preparationsConn.Conn.Exec(ctx, createSentryQuery, 1, false); err != nil {
				return vterrors.Wrapf(err, "failed creating sentry table")
			}
			e.updateMigrationStage(ctx, onlineDDL.UUID, "sentry table created: %s", sentryTableName)
			return nil
		}
		if err := preparation(); err != nil {
			return vterrors.Wrapf(err, "failed preparation")
		}
		postSentryPos, err := e.primaryPosition(ctx)
		if err != nil {
			return vterrors.Wrapf(err, "failed getting primary pos after sentry creation")
		}
		e.updateMigrationStage(ctx, onlineDDL.UUID, "waiting for post-sentry pos: %v", replication.EncodePosition(postSentryPos))
		// We have not yet locked anything, stopped anything, or done anything that otherwise
		// impacts query serving so we wait for a multiple of the cutover threshold here, with
		// that variable primarily serving to limit the max time we later spend waiting for
		// a position again AFTER we've taken the locks and table access is blocked.
		if err := waitForPos(s, postSentryPos, 3*onlineDDL.CutOverThreshold); err != nil {
			return vterrors.Wrapf(err, "failed waiting for pos after sentry creation")
		}
		e.updateMigrationStage(ctx, onlineDDL.UUID, "post-sentry pos reached")
	}

	renameWasSuccessful := false
	lockConn, err := e.pool.Get(ctx, nil)
	if err != nil {
		return vterrors.Wrapf(err, "failed getting locking connection")
	}
	defer lockConn.Recycle()
	defer func() {
		// Always attempt UNLOCK TABLES first, as it releases locks immediately on this
		// connection. Then kill the connection as a fallback to guarantee any held locks
		// are released, even if UNLOCK TABLES were to fail.
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := lockConn.Conn.Exec(unlockCtx, sqlUnlockTables, 1, false); err != nil {
			log.Warn("Failed to UNLOCK TABLES in OnlineDDL migration", e.migrationLogAttrs(onlineDDL,
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)...)
		}
		if err := lockConn.Conn.Kill("closing lock tables connection", 0); err != nil {
			log.Error("Failed to kill lock tables connection in OnlineDDL migration", e.migrationLogAttrs(onlineDDL,
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)...)
		}
	}()

	// Set large enough `@@lock_wait_timeout` so that it does not interfere with the cut-over operation.
	// The code will ensure everything that needs to be terminated by `onlineDDL.CutOverThreshold` will be terminated.
	lockConnRestoreLockWaitTimeout, err := e.initConnectionLockWaitTimeout(ctx, lockConn.Conn, 3*onlineDDL.CutOverThreshold)
	if err != nil {
		return vterrors.Wrapf(err, "failed setting lock_wait_timeout on locking connection")
	}
	defer lockConnRestoreLockWaitTimeout()
	lockConnRestoreWaitTimeout, err := e.initConnectionSessionTimeout(ctx, lockConn.Conn, "wait_timeout", waitTimeoutDuringCutOver)
	if err != nil {
		return vterrors.Wrapf(err, "failed ensuring wait_timeout on locking connection")
	}
	defer lockConnRestoreWaitTimeout()

	// Buffered so that the RENAME goroutine can always deliver its result and
	// exit, even when the cut-over has already returned (e.g. after a failed
	// post-lock position wait) and nobody receives from the channel anymore.
	renameCompleteChan := make(chan error, 1)
	renameConn, err := e.pool.Get(ctx, nil)
	if err != nil {
		return vterrors.Wrapf(err, "failed getting rename connection")
	}
	defer renameConn.Recycle()
	// Set large enough `@@lock_wait_timeout` so that it does not interfere with the cut-over operation.
	// The code will ensure everything that needs to be terminated by `onlineDDL.CutOverThreshold` will be terminated.
	renameConnRestoreLockWaitTimeout, err := e.initConnectionLockWaitTimeout(ctx, renameConn.Conn, 2*onlineDDL.CutOverThreshold)
	if err != nil {
		return vterrors.Wrapf(err, "failed setting lock_wait_timeout on rename connection")
	}
	defer renameConnRestoreLockWaitTimeout()
	renameConnRestoreWaitTimeout, err := e.initConnectionSessionTimeout(ctx, renameConn.Conn, "wait_timeout", waitTimeoutDuringCutOver)
	if err != nil {
		return vterrors.Wrapf(err, "failed ensuring wait_timeout on rename connection")
	}
	defer renameConnRestoreWaitTimeout()
	// This defer is registered after the session-variable restores above so that it
	// runs before them. On a failed cut-over the RENAME is still in flight on this
	// connection, blocked behind lockConn's LOCK TABLES, so any restore sent first
	// would queue behind it until its own timeout killed it. Killing the connection
	// first aborts the RENAME immediately; the restores then see a closed
	// connection and skip, which is fine, since the connection is discarded anyway.
	defer func() {
		if !renameWasSuccessful {
			err := renameConn.Conn.Kill("premature exit while renaming tables", 0)
			if err != nil {
				log.Warn("Failed to kill connection being used to rename tables in OnlineDDL migration", e.migrationLogAttrs(onlineDDL,
					slog.Any("error", err),
					slog.String("error_code", vterrors.Code(err).String()),
				)...)
			}
		}
	}()

	// See if backend MySQL server supports 'rename_table_preserve_foreign_key' variable
	preserveFKSupported, err := e.isPreserveForeignKeySupported(ctx)
	if err != nil {
		return vterrors.Wrapf(err, "failed checking for 'rename_table_preserve_foreign_key' support")
	}
	if preserveFKSupported {
		// This code is only applicable when MySQL supports the 'rename_table_preserve_foreign_key' variable. This variable
		// does not exist in vanilla MySQL.
		// See
		// - https://github.com/planetscale/mysql-server/commit/bb777e3e86387571c044fb4a2beb4f8c60462ced
		// - https://github.com/planetscale/mysql-server/commit/c2f1344a6863518d749f2eb01a4c74ca08a5b889
		// as part of https://github.com/planetscale/mysql-server/releases/tag/8.0.34-ps3.
		log.Info("@@rename_table_preserve_foreign_key supported")
	}

	renameQuery := buildIdentifierQuery(sqlSwapTables, onlineDDL.Table, sentryTableName, vreplTable, onlineDDL.Table, sentryTableName, vreplTable)
	waitForRenameProcess := func() error {
		// This function waits until it finds the RENAME TABLE... query running in MySQL's PROCESSLIST, or until timeout
		// The function assumes that one of the renamed tables is locked, thus causing the RENAME to block. If nothing
		// is locked, then the RENAME will be near-instantaneous and it's unlikely that the function will find it.
		renameWaitCtx, cancel := context.WithTimeout(ctx, onlineDDL.CutOverThreshold)
		defer cancel()

		for {
			renameProcessFound, err := e.doesConnectionInfoMatch(renameWaitCtx, renameConn.Conn.ID(), "rename")
			if err != nil {
				return vterrors.Wrapf(err, "searching for rename process")
			}
			if renameProcessFound {
				return nil
			}
			select {
			case <-renameWaitCtx.Done():
				return vterrors.Errorf(vtrpcpb.Code_ABORTED, "timeout for rename query: %s", renameQuery)
			case err := <-renameCompleteChan:
				// We expect the RENAME to run and block, not yet complete. The caller of this function
				// will only unblock the RENAME after the function is complete
				return vterrors.Errorf(vtrpcpb.Code_ABORTED, "rename returned unexpectedly: err=%v", err)
			case <-time.After(time.Second):
				// sleep
			}
		}
	}

	bufferingCtx, bufferingContextCancel := context.WithCancel(ctx)
	defer bufferingContextCancel()
	// Preparation is complete. We proceed to cut-over.
	toggleBuffering := func(bufferQueries bool) error {
		log.Info("toggling buffering in migration", e.migrationLogAttrs(onlineDDL, slog.Bool("buffer_queries", bufferQueries))...)
		timeout := onlineDDL.CutOverThreshold + qrBufferExtraTimeout

		e.toggleBufferTableFunc(bufferingCtx, onlineDDL.Table, timeout, bufferQueries)
		if !bufferQueries {
			grpcCtx, cancel := context.WithTimeout(ctx, grpcTimeout)
			defer cancel()
			// called after new table is in place.
			// unbuffer existing queries:
			bufferingContextCancel()
			// force re-read of tables
			if err := tmClient.RefreshState(grpcCtx, tablet.Tablet); err != nil {
				return vterrors.Wrapf(err, "refreshing table state")
			}
		}
		log.Info("toggled buffering in migration", e.migrationLogAttrs(onlineDDL, slog.Bool("buffer_queries", bufferQueries))...)
		return nil
	}

	var reenableOnce sync.Once
	reenableWritesOnce := func() {
		reenableOnce.Do(func() {
			log.Info("re-enabling writes in migration", e.migrationLogAttrs(onlineDDL)...)
			toggleBuffering(false)
			go log.Info("cutOverVReplMigration: unbuffered queries", cutOverLogAttrs()...)
		})
	}

	shouldWaitForParallelApply, err := migrationUsesParallelApply(s)
	if err != nil {
		return vterrors.Wrapf(err, "failed parsing vreplication workflow options before pre-buffer wait")
	}

	e.updateMigrationStage(ctx, onlineDDL.UUID, "buffering queries")
	// stop writes on source:
	err = toggleBuffering(true)
	defer reenableWritesOnce()
	if err != nil {
		return vterrors.Wrapf(err, "failed enabling buffering")
	}
	// Give a fraction of a second for a scenario where a query is in
	// query executor, it passed the ACLs and is _about to_ execute. This will be nicer to those queries:
	// they will be able to complete before the rename, rather than block briefly on the rename only to find
	// the table no longer exists.
	e.updateMigrationStage(ctx, onlineDDL.UUID, "graceful wait for buffering")
	time.Sleep(100 * time.Millisecond)

	if shouldForceCutOver {
		// We should only proceed with forceful cut over if there is no pending atomic transaction for the table.
		// This will help in keeping the atomicity guarantee of a prepared transaction.
		if err := e.checkOnPreparedPool(ctx, onlineDDL.Table, 100*time.Millisecond); err != nil {
			return vterrors.Wrapf(err, "checking prepared pool for table")
		}
		if err := e.killTableLockHoldersAndAccessors(ctx, onlineDDL.UUID, onlineDDL.Table); err != nil {
			return vterrors.Wrapf(err, "failed killing table lock holders and accessors")
		}
	}

	var postWritesPos replication.Position
	if isVreplicationTestSuite {
		// The testing suite may inject queries internally from the server via a recurring EVENT.
		// Those queries are unaffected by query rules (ACLs) because they don't go through Vitess.
		// We therefore hard-rename the table into an agreed upon name, and we won't swap it with
		// the original table. We will actually make the table disappear, creating a void.
		testSuiteBeforeTableName := onlineDDL.Table + "_before"
		renameBeforeQuery := buildIdentifierQuery(sqlRenameTable, onlineDDL.Table, testSuiteBeforeTableName)
		if _, err := e.execQuery(ctx, renameBeforeQuery); err != nil {
			return err
		}
		// No write to the table can follow the RENAME, so the position right after it covers
		// all of them. Reading it before the stage writes below makes the position end in the
		// RENAME itself, which VReplication saves at once, rather than in the stage writes,
		// which reach the stream as empty transactions that it saves only after its idle
		// timeout.
		if postWritesPos, err = e.primaryPosition(ctx); err != nil {
			return vterrors.Wrapf(err, "failed reading pos after renaming")
		}
		e.updateMigrationStage(ctx, onlineDDL.UUID, "test suite 'before' table renamed")
	} else {
		// real production

		e.updateMigrationStage(ctx, onlineDDL.UUID, "locking tables")
		lockCtx, killWhileRenamingCancel := context.WithTimeout(ctx, onlineDDL.CutOverThreshold)
		defer killWhileRenamingCancel()
		lockTableQuery := buildIdentifierQuery(sqlLockTwoTablesWrite, sentryTableName, onlineDDL.Table)
		if _, err := lockConn.Conn.Exec(lockCtx, lockTableQuery, 1, false); err != nil {
			return vterrors.Wrapf(err, "failed locking tables")
		}

		if shouldWaitForParallelApply {
			// With the parallel applier, wait for the stream to catch up before
			// queuing the RENAME rather than after, as the serial path does. Either
			// order is correct: LOCK TABLES ... WRITE waits for the writes to the
			// original table to commit, so this position covers all of them.
			//
			// The order was changed because early versions of the parallel applier
			// stalled in stress tests. The queued RENAME does not block the stream:
			// it takes its metadata locks in name order and waits on the first table
			// held by LOCK TABLES, the sentry or the original table, so it never
			// requests the shadow table's. The likely cause is a commit-order
			// deadlock, which this wait can meet in either order: a transaction waits
			// for a row lock on the shadow table that a later one holds until its
			// turn to commit. Those versions retried the lock wait forever. Now the
			// lock wait times out after a second and the later transactions are rolled
			// back, see applyScheduler.abortGen in the vreplication package.
			e.updateMigrationStage(ctx, onlineDDL.UUID, "post-lock: waiting for vreplication to catch up")
			preRenamePos, err := e.primaryPosition(ctx)
			if err != nil {
				return vterrors.Wrapf(err, "failed reading primary position before renaming")
			}
			if s, err = e.readVReplStream(ctx, s.workflow, false); err != nil {
				return vterrors.Wrapf(err, "failed reading vreplication stream before renaming")
			}
			if err := waitForPos(s, preRenamePos, onlineDDL.CutOverThreshold); err != nil {
				return vterrors.Wrapf(err, "failed waiting for vreplication to catch up before renaming")
			}
			go log.Info("cutOverVReplMigration: post-lock waitForPos reached", cutOverLogAttrs(slog.String("position", replication.EncodePosition(preRenamePos)))...)
		}

		e.updateMigrationStage(ctx, onlineDDL.UUID, "renaming tables")
		killWhileRenamingContext, killWhileRenamingCancel := context.WithCancel(ctx)
		defer killWhileRenamingCancel()
		// We run the RENAME in a goroutine, so that we can wait for
		go func() {
			defer close(renameCompleteChan)
			_, err := renameConn.Conn.Exec(ctx, renameQuery, 1, false)
			renameCompleteChan <- err
			killWhileRenamingCancel() // RENAME is done, no need to kill queries anymore
		}()
		// the rename should block, because of the LOCK. Wait for it to show up.
		e.updateMigrationStage(ctx, onlineDDL.UUID, "waiting for RENAME to block")
		if err := waitForRenameProcess(); err != nil {
			return vterrors.Wrapf(err, "failed waiting for rename process")
		}
		e.updateMigrationStage(ctx, onlineDDL.UUID, "RENAME found")

		if shouldForceCutOver {
			log.Info("cutOverVReplMigration: force cut-over requested, killing table lock holders and accessors while RENAME is in place", cutOverLogAttrs()...)
			if err := e.killTableLockHoldersAndAccessors(killWhileRenamingContext, onlineDDL.UUID, onlineDDL.Table, lockConn.Conn.ID(), renameConn.Conn.ID()); err != nil {
				return vterrors.Wrapf(err, "failed killing table lock holders and accessors")
			}
		}

		e.updateMigrationStage(ctx, onlineDDL.UUID, "reading post-lock pos")
		if postWritesPos, err = e.primaryPosition(ctx); err != nil {
			return vterrors.Wrapf(err, "failed reading pos after locking")
		}
	}

	// Right now: new queries are buffered, any existing query will have executed, and worst case scenario is
	// that some leftover query finds the table is not actually there anymore...
	// At any case, there's definitely no more writes to the table since it does not exist. We can
	// safely take the (GTID) pos now.
	_ = e.updateMigrationTimestamp(ctx, "liveness_timestamp", s.workflow)

	// Writes are now disabled on table. Read up-to-date vreplication info, specifically to get latest (and fixed) pos:
	s, err = e.readVReplStream(ctx, s.workflow, false)
	if err != nil {
		return vterrors.Wrapf(err, "failed reading vreplication table after locking")
	}

	// With the parallel applier, the production branch above already waited
	// for the stream to catch up before queuing the RENAME, so this wait is
	// redundant there. The test-suite branch never did that wait, so it must
	// still wait here — otherwise StopVReplication below can fire before the
	// stream has caught up to postWritesPos and the cutover loses tail writes.
	if !shouldWaitForParallelApply || isVreplicationTestSuite {
		e.updateMigrationStage(ctx, onlineDDL.UUID, "waiting for post-lock pos: %v", replication.EncodePosition(postWritesPos))
		if err := waitForPos(s, postWritesPos, onlineDDL.CutOverThreshold); err != nil {
			e.updateMigrationStage(ctx, onlineDDL.UUID, "timeout while waiting for post-lock pos: %v", err)
			return vterrors.Wrapf(err, "failed waiting for pos after locking")
		}
		go log.Info("cutOverVReplMigration: done waiting for position", cutOverLogAttrs(slog.String("position", replication.EncodePosition(postWritesPos)))...)
	}
	// Stop vreplication
	e.updateMigrationStage(ctx, onlineDDL.UUID, "stopping vreplication")
	if _, err := e.vreplicationExec(ctx, tablet.Tablet, binlogplayer.StopVReplication(s.id, "stopped for online DDL cutover")); err != nil {
		return vterrors.Wrapf(err, "failed stopping vreplication")
	}
	go log.Info("cutOverVReplMigration: stopped vreplication", cutOverLogAttrs()...)

	defer func() {
		if !renameWasSuccessful {
			// Restarting vreplication
			if err := e.startVReplication(ctx, tablet.Tablet, s.workflow); err != nil {
				log.Error("cutOverVReplMigration: failed restarting vreplication after cutover failure", cutOverLogAttrs(
					slog.Any("error", err),
					slog.String("error_code", vterrors.Code(err).String()),
				)...)
			}
			go log.Info("cutOverVReplMigration: started vreplication after cutover failure", cutOverLogAttrs()...)
		}
	}()

	// rename tables atomically (remember, writes on source tables are stopped)
	{
		if isVreplicationTestSuite {
			// this is used in Vitess endtoend testing suite
			testSuiteAfterTableName := onlineDDL.Table + "_after"
			renameAfterQuery := buildIdentifierQuery(sqlRenameTable, vreplTable, testSuiteAfterTableName)
			if _, err := e.execQuery(ctx, renameAfterQuery); err != nil {
				return err
			}
			e.updateMigrationStage(ctx, onlineDDL.UUID, "test suite 'after' table renamed")
		} else {
			e.updateMigrationStage(ctx, onlineDDL.UUID, "validating rename is still in place")
			if err := waitForRenameProcess(); err != nil {
				return vterrors.Wrapf(err, "failed waiting for rename process before dropping sentry table")
			}

			// Normal (non-testing) alter table
			e.updateMigrationStage(ctx, onlineDDL.UUID, "dropping sentry table")

			{
				dropTableQuery := buildIdentifierQuery(sqlDropTable, sentryTableName)
				lockCtx, cancel := context.WithTimeout(ctx, onlineDDL.CutOverThreshold)
				defer cancel()
				if _, err := lockConn.Conn.Exec(lockCtx, dropTableQuery, 1, false); err != nil {
					return vterrors.Wrapf(err, "failed dropping sentry table")
				}
			}
			{
				lockCtx, cancel := context.WithTimeout(ctx, onlineDDL.CutOverThreshold)
				defer cancel()
				e.updateMigrationStage(ctx, onlineDDL.UUID, "unlocking tables")
				if _, err := lockConn.Conn.Exec(lockCtx, sqlUnlockTables, 1, false); err != nil {
					return vterrors.Wrapf(err, "failed unlocking tables")
				}
			}
			{
				lockCtx, cancel := context.WithTimeout(ctx, onlineDDL.CutOverThreshold)
				defer cancel()
				e.updateMigrationStage(lockCtx, onlineDDL.UUID, "waiting for RENAME to complete")
				if err := <-renameCompleteChan; err != nil {
					return vterrors.Wrapf(err, "failed waiting for rename to complete")
				}
				renameWasSuccessful = true // Migration effectively successful
			}
		}
	}
	e.updateMigrationStage(ctx, onlineDDL.UUID, "cut-over complete")
	e.ownedRunningMigrations.Delete(onlineDDL.UUID)

	go func() {
		// Tables are swapped! Let's take the opportunity to ReloadSchema now
		// We do this in a goroutine because it might take time on a schema with thousands of tables, and we don't want to delay
		// the cut-over.
		// this means ReloadSchema is not in sync with the actual schema change. Users will still need to run tracker if they want to sync.
		// In the future, we will want to reload the single table, instead of reloading the schema.
		if err := e.reloadSchema(ctx); err != nil {
			vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Error on ReloadSchema while cutting over vreplication migration UUID: %+v", onlineDDL.UUID)
		}
	}()

	// Tables are now swapped! Migration is successful
	e.updateMigrationStage(ctx, onlineDDL.UUID, "re-enabling writes")
	reenableWritesOnce() // this function is also deferred, in case of early return; but now would be a good time to resume writes, before we publish the migration as "complete"
	go log.Info("cutOverVReplMigration: marking as complete", cutOverLogAttrs()...)
	_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, s.rowsCopied, emptyHint)
	return nil

	// deferred function will re-enable writes now
}

// migrationUsesParallelApply reports whether the VReplication stream backing
// this migration runs with parallel apply enabled (>1 worker), taking
// workflow-level config overrides into account. The cut-over waits for the
// stream to catch up before queuing the RENAME when it does.
func migrationUsesParallelApply(s *VReplStream) (bool, error) {
	workers := vttablet.InitVReplicationConfigDefaults().ParallelReplicationWorkers
	if s == nil || s.options == "" {
		return workers > 1, nil
	}

	var options vtctldatapb.WorkflowOptions
	if err := json.Unmarshal([]byte(s.options), &options); err != nil {
		return false, err
	}
	if len(options.Config) == 0 {
		return workers > 1, nil
	}

	workerOverrides := map[string]string{}
	if value, ok := options.Config["vreplication-parallel-replication-workers"]; ok {
		workerOverrides["vreplication-parallel-replication-workers"] = value
	}
	if len(workerOverrides) == 0 {
		return workers > 1, nil
	}

	config, err := vttablet.NewVReplicationConfig(workerOverrides)
	if err != nil {
		return false, err
	}
	return config.ParallelReplicationWorkers > 1, nil
}

// initMigrationSQLMode sets sql_mode according to DDL strategy, and returns a function that
// restores sql_mode to original state
func (e *Executor) initMigrationSQLMode(ctx context.Context, onlineDDL *schema.OnlineDDL, conn *dbconnpool.DBConnection) (deferFunc func(), err error) {
	deferFunc = func() {}
	if !onlineDDL.StrategySetting().IsAllowZeroInDateFlag() {
		// No need to change sql_mode.
		return deferFunc, nil
	}

	// Grab current sql_mode value
	rs, err := conn.ExecuteFetch(`select @@session.sql_mode as sql_mode`, 1, true)
	if err != nil {
		return deferFunc, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "could not read sql_mode: %v", err)
	}
	sqlMode, err := rs.Named().Row().ToString("sql_mode")
	if err != nil {
		return deferFunc, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "could not read sql_mode: %v", err)
	}
	// Pre-calculate restore function
	deferFunc = func() {
		restoreSQLModeQuery := fmt.Sprintf("set @@session.sql_mode='%s'", sqlMode)
		conn.ExecuteFetch(restoreSQLModeQuery, 0, false)
	}
	// Change sql_mode
	changeSQLModeQuery := fmt.Sprintf("set @@session.sql_mode=REPLACE(REPLACE('%s', 'NO_ZERO_DATE', ''), 'NO_ZERO_IN_DATE', '')", sqlMode)
	if _, err := conn.ExecuteFetch(changeSQLModeQuery, 0, false); err != nil {
		return deferFunc, err
	}
	return deferFunc, nil
}

// initMigrationSessionVariables saves and applies requested session variables,
// returning a function that restores them in reverse order.
func (e *Executor) initMigrationSessionVariables(ctx context.Context, onlineDDL *schema.OnlineDDL, conn *dbconnpool.DBConnection) (deferFunc func(), err error) {
	restoreQueries := []string{}
	deferFunc = func() {
		for _, restoreQuery := range slices.Backward(restoreQueries) {
			conn.ExecuteFetch(restoreQuery, 0, false)
		}
	}
	sessionVariables, err := onlineDDL.StrategySetting().SessionVariables()
	if err != nil {
		return deferFunc, err
	}
	for i, variable := range sessionVariables {
		setQuery, err := variable.SetStatement()
		if err != nil {
			return deferFunc, err
		}
		savedVariableName := fmt.Sprintf("vt_onlineddl_session_variable_%d", i)
		saveQuery := fmt.Sprintf("set @%s=@@session.%s", savedVariableName, variable.Name)
		if _, err := conn.ExecuteFetch(saveQuery, 0, false); err != nil {
			return deferFunc, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "could not read session variable %s: %v", variable.Name, err)
		}
		restoreQueries = append(restoreQueries, fmt.Sprintf("set @@session.%s=@%s", variable.Name, savedVariableName))
		if _, err := conn.ExecuteFetch(setQuery, 0, false); err != nil {
			return deferFunc, err
		}
	}
	return deferFunc, nil
}

// initConnectionSessionTimeout saves the current value of the given session variable, sets it to the given duration,
// and returns a deferred restore function.
func (e *Executor) initConnectionSessionTimeout(ctx context.Context, conn *connpool.Conn, variable string, timeout time.Duration) (deferFunc func(), err error) {
	deferFunc = func() {}

	saveQuery, err := sqlparser.ParseAndBind(
		fmt.Sprintf("set @%s=@@session.%s", variable, variable),
	)
	if err != nil {
		return deferFunc, err
	}
	if _, err := conn.Exec(ctx, saveQuery, 0, false); err != nil {
		return deferFunc, vterrors.Wrapf(err, "could not read %s", variable)
	}
	setQuery, err := sqlparser.ParseAndBind(
		fmt.Sprintf("set @@session.%s=%%a", variable),
		sqltypes.Int64BindVariable(int64(timeout.Seconds())),
	)
	if err != nil {
		return deferFunc, err
	}
	if _, err := conn.Exec(ctx, setQuery, 0, false); err != nil {
		return deferFunc, err
	}
	restoreQuery, err := sqlparser.ParseAndBind(
		fmt.Sprintf("set @@session.%s=@%s", variable, variable),
	)
	if err != nil {
		return deferFunc, err
	}
	deferFunc = func() {
		if conn.IsClosed() {
			// The connection was killed (e.g. the rename connection after a failed
			// cut-over). There is no session left to restore.
			return
		}
		restoreCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// ExecOnce rather than Exec: Exec reconnects when the connection is lost and
		// would run the restore on a fresh session, which has nothing to restore.
		// And when restoreCtx expires, Exec kills the query first and the connection
		// only if that doesn't work, so the connection could go back to the pool
		// with the variable still changed. ExecOnce kills the connection, so that it
		// is discarded.
		conn.ExecOnce(restoreCtx, restoreQuery, 0, false)
	}
	return deferFunc, nil
}

// initConnectionLockWaitTimeout sets the given lock_wait_timeout for the given connection, with a deferred value restoration function.
func (e *Executor) initConnectionLockWaitTimeout(ctx context.Context, conn *connpool.Conn, timeout time.Duration) (func(), error) {
	return e.initConnectionSessionTimeout(ctx, conn, "lock_wait_timeout", timeout)
}

// initDBConnectionLockWaitTimeout sets the given lock_wait_timeout for the given direct connection, with a deferred value restoration function.
func (e *Executor) initDBConnectionLockWaitTimeout(conn *dbconnpool.DBConnection, lockWaitTimeout time.Duration) (deferFunc func(), err error) {
	deferFunc = func() {}

	if _, err := conn.ExecuteFetch("set @lock_wait_timeout=@@session.lock_wait_timeout", 0, false); err != nil {
		return deferFunc, vterrors.Wrap(err, "could not read lock_wait_timeout")
	}
	timeoutSeconds := int64(lockWaitTimeout.Seconds())
	setQuery := fmt.Sprintf("set @@session.lock_wait_timeout=%d", timeoutSeconds)
	if _, err := conn.ExecuteFetch(setQuery, 0, false); err != nil {
		return deferFunc, err
	}
	deferFunc = func() {
		conn.ExecuteFetch("set @@session.lock_wait_timeout=@lock_wait_timeout", 0, false)
	}
	return deferFunc, nil
}

// createDuplicateTableLike creates the table named by `newTableName` in the likeness of onlineDDL.Table
// This function emulates MySQL's `CREATE TABLE LIKE ...` statement. The difference is that this function takes control over the generated CONSTRAINT names,
// if any, such that they are deterministic across shards, as well as preserve original names where possible.
func (e *Executor) createDuplicateTableLike(ctx context.Context, newTableName string, onlineDDL *schema.OnlineDDL, conn *dbconnpool.DBConnection) (
	originalCreateTable *sqlparser.CreateTable,
	constraintMap map[string]string,
	err error,
) {
	originalCreateTable, err = e.getCreateTableStatement(ctx, onlineDDL.Table)
	if err != nil {
		return nil, nil, err
	}
	vreplCreateTable, constraintMap, err := schemadiff.DuplicateCreateTable(originalCreateTable, onlineDDL.UUID, newTableName, onlineDDL.StrategySetting().IsAllowForeignKeysFlag())
	if err != nil {
		return nil, nil, err
	}
	// Create the vrepl (shadow) table:
	if _, err := conn.ExecuteFetch(sqlparser.CanonicalString(vreplCreateTable), 0, false); err != nil {
		return nil, nil, err
	}
	return originalCreateTable, constraintMap, nil
}

// initVreplicationOriginalMigration performs the first steps towards running a VRepl ALTER migration:
// - analyze the original table
// - formalize a new CreateTable statement
// - inspect the ALTER TABLE query
// - formalize an AlterTable statement
// - create the vrepl table
// - modify the vrepl table
// - Create and return a VRepl instance
func (e *Executor) initVreplicationOriginalMigration(ctx context.Context, onlineDDL *schema.OnlineDDL, conn *dbconnpool.DBConnection) (v *VRepl, err error) {
	restoreSessionVariablesFunc, err := e.initMigrationSessionVariables(ctx, onlineDDL, conn)
	defer restoreSessionVariablesFunc()
	if err != nil {
		return v, err
	}
	restoreSQLModeFunc, err := e.initMigrationSQLMode(ctx, onlineDDL, conn)
	defer restoreSQLModeFunc()
	if err != nil {
		return v, err
	}

	vreplTableName, err := schema.GenerateInternalTableName(schema.InternalTableVreplicationHint.String(), onlineDDL.UUID, time.Now())
	if err != nil {
		return v, err
	}
	if err := e.updateArtifacts(ctx, onlineDDL.UUID, vreplTableName); err != nil {
		return v, err
	}
	originalCreateTable, constraintMap, err := e.createDuplicateTableLike(ctx, vreplTableName, onlineDDL, conn)
	if err != nil {
		return nil, err
	}

	stmt, err := e.env.Environment().Parser().ParseStrictDDL(onlineDDL.SQL)
	if err != nil {
		return nil, err
	}
	alterTable, ok := stmt.(*sqlparser.AlterTable)
	if !ok {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "expected AlterTable statement, got: %v", sqlparser.CanonicalString(stmt))
	}
	// ALTER TABLE should apply to the vrepl table
	alterTable.SetTable(alterTable.GetTable().Qualifier.CompliantName(), vreplTableName)
	// Also, change any constraint names:

	capableOf := mysql.ServerVersionCapableOf(conn.ServerVersion)
	alters, err := schemadiff.ValidateAndEditAlterTableStatement(onlineDDL.Table, onlineDDL.UUID, capableOf, alterTable, constraintMap)
	if err != nil {
		return v, err
	}
	// Apply ALTER TABLE to materialized table
	for _, alter := range alters {
		if _, err := conn.ExecuteFetch(sqlparser.CanonicalString(alter), 0, false); err != nil {
			return v, err
		}
	}

	vreplCreateTable, err := e.getCreateTableStatement(ctx, vreplTableName)
	if err != nil {
		return v, err
	}

	v, err = NewVRepl(e.env.Environment(), onlineDDL.UUID, e.keyspace, e.shard, e.dbName, originalCreateTable, vreplCreateTable, alterTable, onlineDDL.StrategySetting().IsAnalyzeTableFlag())
	if err != nil {
		return v, err
	}
	return v, nil
}

// postInitVreplicationOriginalMigration runs extra changes after a vreplication online DDL has been initialized.
// This function is called after both source and target tables have been analyzed, so there's more information
// about the two, and about the transition between the two.
func (e *Executor) postInitVreplicationOriginalMigration(ctx context.Context, onlineDDL *schema.OnlineDDL, v *VRepl, conn *dbconnpool.DBConnection) (err error) {
	if v.analysis.SourceAutoIncrement > 0 && !v.alterTableAnalysis.IsAutoIncrementChangeRequested {
		restoreSessionVariablesFunc, err := e.initMigrationSessionVariables(ctx, onlineDDL, conn)
		defer restoreSessionVariablesFunc()
		if err != nil {
			return err
		}
		restoreSQLModeFunc, err := e.initMigrationSQLMode(ctx, onlineDDL, conn)
		defer restoreSQLModeFunc()
		if err != nil {
			return err
		}

		// Apply ALTER TABLE AUTO_INCREMENT=?
		parsed := sqlparser.BuildParsedQuery(sqlAlterTableAutoIncrement, sqlescape.EscapeID(v.targetTableName()), ":auto_increment")
		bindVars := map[string]*querypb.BindVariable{
			"auto_increment": sqltypes.Uint64BindVariable(v.analysis.SourceAutoIncrement),
		}
		bound, err := parsed.GenerateQuery(bindVars, nil)
		if err != nil {
			return err
		}
		if _, err := conn.ExecuteFetch(bound, 0, false); err != nil {
			return err
		}
	}
	return nil
}

func (e *Executor) initVreplicationRevertMigration(ctx context.Context, onlineDDL *schema.OnlineDDL, revertMigration *schema.OnlineDDL) (v *VRepl, err error) {
	// Getting here we've already validated that migration is revertible

	// Validation: vreplication still exists for reverted migration
	revertStream, err := e.readVReplStream(ctx, revertMigration.UUID, false)
	if err != nil {
		// cannot read the vreplication stream which we want to revert
		return nil, fmt.Errorf("can not revert vreplication migration %s because vreplication stream %s was not found", revertMigration.UUID, revertMigration.UUID)
	}

	onlineDDL.Table = revertMigration.Table
	if err := e.updateMySQLTable(ctx, onlineDDL.UUID, onlineDDL.Table); err != nil {
		return nil, err
	}

	vreplTableName, err := getVreplTable(revertStream)
	if err != nil {
		return nil, err
	}

	if err := e.updateArtifacts(ctx, onlineDDL.UUID, vreplTableName); err != nil {
		return v, err
	}
	originalCreateTable, err := e.getCreateTableStatement(ctx, onlineDDL.Table)
	if err != nil {
		return v, err
	}
	vreplCreateTable, err := e.getCreateTableStatement(ctx, vreplTableName)
	if err != nil {
		return v, err
	}
	v, err = NewVRepl(e.env.Environment(), onlineDDL.UUID, e.keyspace, e.shard, e.dbName, originalCreateTable, vreplCreateTable, nil, false)
	if err != nil {
		return v, err
	}
	v.pos = revertStream.pos
	return v, nil
}

// ExecuteWithVReplication sets up the grounds for a vreplication schema migration
func (e *Executor) ExecuteWithVReplication(ctx context.Context, onlineDDL *schema.OnlineDDL, revertMigration *schema.OnlineDDL) error {
	// make sure there's no vreplication workflow running under same name
	_ = e.terminateVReplMigration(ctx, onlineDDL.UUID, true)

	if e.tabletTypeFunc() != topodatapb.TabletType_PRIMARY {
		return ErrExecutorNotWritableTablet
	}

	conn, err := dbconnpool.NewDBConnection(ctx, e.env.Config().DB.DbaWithDB())
	if err != nil {
		return err
	}
	defer conn.Close()

	e.ownedRunningMigrations.Store(onlineDDL.UUID, onlineDDL)
	if err := e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusRunning, false, progressPctStarted, etaSecondsUnknown, rowsCopiedUnknown, emptyHint); err != nil {
		return err
	}

	var v *VRepl
	if revertMigration == nil {
		// Original ALTER TABLE request for vreplication
		v, err = e.initVreplicationOriginalMigration(ctx, onlineDDL, conn)
	} else {
		// this is a revert request
		v, err = e.initVreplicationRevertMigration(ctx, onlineDDL, revertMigration)
	}
	if err != nil {
		return err
	}
	if err := v.analyze(ctx, conn); err != nil {
		return err
	}
	if err := e.updateMigrationTableRows(ctx, onlineDDL.UUID, v.tableRows); err != nil {
		return err
	}

	if err := e.updateSchemaAnalysis(ctx, onlineDDL.UUID,
		v.analysis.AddedUniqueKeys.Len(),
		v.analysis.RemovedUniqueKeys.Len(),
		strings.Join(sqlescape.EscapeIDs(v.analysis.RemovedUniqueKeys.Names()), ","),
		strings.Join(sqlescape.EscapeIDs(v.analysis.RemovedForeignKeyNames), ","),
		strings.Join(sqlescape.EscapeIDs(v.analysis.DroppedNoDefaultColumns.Names()), ","),
		strings.Join(sqlescape.EscapeIDs(v.analysis.ExpandedColumns.Names()), ","),
		v.analysis.RevertibleNotes,
	); err != nil {
		return err
	}
	if revertMigration == nil {
		// Original ALTER TABLE request for vreplication
		if err := e.validateTableForAlterAction(ctx, onlineDDL); err != nil {
			return err
		}
		if err := e.postInitVreplicationOriginalMigration(ctx, onlineDDL, v, conn); err != nil {
			return err
		}
	}

	{
		// We need to talk to tabletmanager's VREngine. But we're on TabletServer. While we live in the same
		// process as VREngine, it is actually simpler to get hold of it via gRPC, just like wrangler does.
		tablet, err := e.ts.GetTablet(ctx, e.tabletAlias)
		if err != nil {
			return err
		}

		// reload schema before migration
		if err := e.reloadSchema(ctx); err != nil {
			return err
		}

		// create vreplication entry
		insertVReplicationQuery, err := v.generateInsertStatement()
		if err != nil {
			return err
		}
		if _, err := e.vreplicationExec(ctx, tablet.Tablet, insertVReplicationQuery); err != nil {
			return err
		}

		{
			// temporary hack. todo: this should be done when inserting any _vt.vreplication record across all workflow types
			query := fmt.Sprintf("update _vt.vreplication set workflow_type = %d where workflow = %s",
				binlogdatapb.VReplicationWorkflowType_OnlineDDL, sqltypes.EncodeStringSQL(v.workflow))
			if _, err := e.vreplicationExec(ctx, tablet.Tablet, query); err != nil {
				return vterrors.Wrapf(err, "VReplicationExec(%v, %s)", tablet.Tablet, query)
			}
		}
		// start stream!
		startVReplicationQuery, err := v.generateStartStatement()
		if err != nil {
			return err
		}
		if _, err := e.vreplicationExec(ctx, tablet.Tablet, startVReplicationQuery); err != nil {
			return err
		}
	}
	return nil
}

func (e *Executor) readMigration(ctx context.Context, uuid string) (onlineDDL *schema.OnlineDDL, row sqltypes.RowNamedValues, err error) {
	query, err := sqlparser.ParseAndBind(sqlSelectMigration,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return onlineDDL, nil, err
	}
	r, err := e.execQuery(ctx, query)
	if err != nil {
		return onlineDDL, nil, err
	}
	row = r.Named().Row()
	if row == nil {
		// No results
		return nil, nil, ErrMigrationNotFound
	}
	onlineDDL = &schema.OnlineDDL{
		Keyspace:           row["keyspace"].ToString(),
		Table:              row["mysql_table"].ToString(),
		Schema:             row["mysql_schema"].ToString(),
		SQL:                row["migration_statement"].ToString(),
		UUID:               row["migration_uuid"].ToString(),
		Strategy:           schema.DDLStrategy(row["strategy"].ToString()),
		Options:            row["options"].ToString(),
		Status:             schema.OnlineDDLStatus(row["migration_status"].ToString()),
		Retries:            row.AsInt64("retries", 0),
		ReadyToComplete:    row.AsInt64("ready_to_complete", 0),
		WasReadyToComplete: row.AsInt64("was_ready_to_complete", 0),
		TabletAlias:        row["tablet"].ToString(),
		MigrationContext:   row["migration_context"].ToString(),
		CutOverThreshold:   time.Second * time.Duration(row.AsInt64("cutover_threshold_seconds", 0)),
	}
	onlineDDL.CutOverThreshold, _ = safeMigrationCutOverThreshold(onlineDDL.CutOverThreshold)
	return onlineDDL, row, nil
}

// readPendingMigrations returns pending migrations (queued/ready/running) with their migration contexts.
func (e *Executor) readPendingMigrations(ctx context.Context) ([]pendingMigration, error) {
	r, err := e.execQuery(ctx, sqlSelectPendingMigrations)
	if err != nil {
		return nil, err
	}
	migrations := make([]pendingMigration, 0, len(r.Named().Rows))
	for _, row := range r.Named().Rows {
		migrations = append(migrations, pendingMigration{
			uuid:             row["migration_uuid"].ToString(),
			migrationContext: row["migration_context"].ToString(),
		})
	}
	return migrations, nil
}

// terminateMigration attempts to interrupt and hard-stop a running migration
func (e *Executor) terminateMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) (foundRunning bool, err error) {
	log.Info("terminateMigration: request to terminate", e.migrationLogAttrs(onlineDDL)...)
	// It's possible the killing the migration fails for whatever reason, in which case
	// the logic will retry killing it later on.
	// Whatever happens in this function, this executor stops owning the given migration.
	defer e.ownedRunningMigrations.Delete(onlineDDL.UUID)

	switch onlineDDL.Strategy {
	case schema.DDLStrategyOnline, schema.DDLStrategyVitess:
		// migration could have started by a different tablet. We need to actively verify if it is running
		s, _ := e.readVReplStream(ctx, onlineDDL.UUID, true)
		foundRunning = (s != nil && s.isRunning())
		if err := e.terminateVReplMigration(ctx, onlineDDL.UUID, false); err != nil {
			// Wrap rather than format: the stop RPC's error code must reach
			// the CANCEL caller.
			return foundRunning, vterrors.Wrapf(err, "error terminating migration, vreplication exec error")
		}
	}
	return foundRunning, nil
}

// CancelMigration attempts to abort a scheduled or a running migration
func (e *Executor) CancelMigration(ctx context.Context, uuid string, message string, issuedByUser bool) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	log.Info("CancelMigration: request to cancel with message", slog.String("uuid", uuid), slog.String("message", message))

	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	var rowsAffected uint64

	onlineDDL, _, err := e.readMigration(ctx, uuid)
	if err != nil {
		return nil, err
	}

	switch onlineDDL.Status {
	case schema.OnlineDDLStatusComplete, schema.OnlineDDLStatusFailed, schema.OnlineDDLStatusCancelled:
		log.Info("CancelMigration: migration is in non-cancellable status", e.migrationLogAttrs(onlineDDL, slog.String("status", string(onlineDDL.Status)))...)
		return emptyResult, nil
	}
	// From this point on, we're actually cancelling a migration
	if issuedByUser {
		// if this was issued by the user, then we mark the `cancelled_timestamp`, and based on that,
		// the migration state will be 'cancelled'.
		// If this was not issued by the user, then this is an internal state machine cancellation of the
		// migration, e.g. because it is stale or has an unrecoverable error. In this case we do not mark
		// the timestamp, and as result, the state will transition to 'failed'
		if err := e.updateMigrationTimestamp(ctx, "cancelled_timestamp", uuid); err != nil {
			return nil, err
		}
	}
	// The terminal transition, and the tracking cleanup that must follow it,
	// are deferred until termination has been attempted. The transition runs
	// on a bounded, non-cancellable context: the caller's may have been
	// exhausted by terminateMigration.
	defer func() {
		if err != nil {
			// Termination unconfirmed: failing the migration now would
			// orphan a possibly live stream (once out of 'running', nothing
			// reviews it until artifact GC). Leave it running, record the
			// intent so the next review tick re-drives the cancellation, and
			// restore the ownership terminateMigration dropped so the
			// scheduler's conflict checks keep seeing it.
			e.vreplicationPendingCancel[uuid] = message
			e.ownedRunningMigrations.Store(uuid, onlineDDL)
			log.Error("CancelMigration: not transitioning migration to a terminal state as termination did not complete; the cancellation will be re-driven",
				slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Any("error", err))
			return
		}
		tctx, tcancel := context.WithTimeout(context.WithoutCancel(ctx), grpcTimeout)
		defer tcancel()
		if ferr := e.terminallyFailMigration(tctx, onlineDDL, errors.New(message)); ferr != nil {
			// The stop erased the Error verdict that triggered an internal
			// cancellation, and internal cancellations leave no durable
			// cancelled_timestamp: record the intent so the review loop can
			// re-drive the transition. Keep ownership only if the migration
			// was actually running.
			e.vreplicationPendingCancel[uuid] = message
			if onlineDDL.Status == schema.OnlineDDLStatusRunning {
				e.ownedRunningMigrations.Store(uuid, onlineDDL)
			}
			log.Error("CancelMigration: failed to transition migration to a terminal state",
				slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Any("error", ferr))
			// The cancellation is not complete: the caller must not be
			// told otherwise, and CANCEL ALL must be able to report it.
			err = vterrors.Wrapf(ferr, "cancellation of migration %s recorded, but its terminal transition failed and will be retried", uuid)
			return
		}
		e.forgetVReplStream(uuid)
	}()
	defer e.triggerNextCheckInterval()

	switch onlineDDL.Status {
	case schema.OnlineDDLStatusQueued, schema.OnlineDDLStatusReady:
		log.Info("CancelMigration: cancelling with status", e.migrationLogAttrs(onlineDDL, slog.String("status", string(onlineDDL.Status)))...)
		return &sqltypes.Result{RowsAffected: 1}, nil
	}

	migrationFound, err := e.terminateMigration(ctx, onlineDDL)
	if migrationFound {
		log.Info("CancelMigration: terminated with status", e.migrationLogAttrs(onlineDDL, slog.String("status", string(onlineDDL.Status)))...)
		rowsAffected = 1
	} else {
		log.Info("CancelMigration: migration wasn't found to be running", e.migrationLogAttrs(onlineDDL)...)
	}
	if err != nil {
		return result, err
	}

	result = &sqltypes.Result{
		RowsAffected: rowsAffected,
	}
	return result, nil
}

// cancelMigrations attempts to abort every listed migration: one failing to
// cancel must not leave the rest running, or free to start. It returns the
// combined result of the cancellations that succeeded, and the failures
// aggregated: Aggregate keeps every message and the highest-priority Vitess
// error code, which a client maps to a MySQL error (errors.Join would report
// UNKNOWN).
func (e *Executor) cancelMigrations(ctx context.Context, cancellable []*cancellableMigration, issuedByUser bool) (result *sqltypes.Result, err error) {
	result = &sqltypes.Result{}
	var errs []error
	for _, migration := range cancellable {
		log.Info("cancelMigrations: cancelling migration", slog.String("uuid", migration.uuid), slog.String("message", migration.message))
		res, err := e.CancelMigration(ctx, migration.uuid, migration.message, issuedByUser)
		if err != nil {
			errs = append(errs, vterrors.Wrapf(err, "cancelling migration %s", migration.uuid))
			continue
		}
		result.AppendResult(res)
	}
	return result, vterrors.Aggregate(errs)
}

// CancelPendingMigrations cancels all pending migrations (that are expected to run or are running)
// for this keyspace. When migrationContext is non-empty only migrations whose migration_context
// matches are cancelled (CANCEL CONTEXT 'ctx'). When migrationContext is empty all pending
// migrations are cancelled (CANCEL ALL). Every matching migration is attempted, see cancelMigrations.
func (e *Executor) CancelPendingMigrations(ctx context.Context, migrationContext string, issuedByUser bool) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}

	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return result, err
	}
	log.Info("CancelPendingMigrations: iterating migrations", slog.Int("migration_count", len(pendingMigrations)))

	message := "CANCEL ALL issued by user"
	if migrationContext != "" {
		message = fmt.Sprintf("CANCEL CONTEXT '%s' issued by user", migrationContext)
	}

	var cancellable []*cancellableMigration
	for _, pending := range pendingMigrations {
		if migrationContext == "" || migrationContext == pending.migrationContext {
			cancellable = append(cancellable, newCancellableMigration(pending.uuid, message))
		}
	}
	log.Info("CancelPendingMigrations: matched pending migrations", slog.Int("matched_count", len(cancellable)), slog.Int("migration_count", len(pendingMigrations)))
	return e.cancelMigrations(ctx, cancellable, issuedByUser)
}

func (e *Executor) validateThrottleParams(ctx context.Context, expireString string, ratioLiteral *sqlparser.Literal) (duration time.Duration, ratio float64, err error) {
	duration = time.Hour * 24 * 365 * 100
	if expireString != "" {
		duration, err = time.ParseDuration(expireString)
		if err != nil || duration < 0 {
			return duration, ratio, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid EXPIRE value: %s. Try '120s', '30m', '1h', etc. Allowed units are (s)ec, (m)in, (h)hour", expireString)
		}
	}
	ratio = throttle.DefaultThrottleRatio
	if ratioLiteral != nil {
		ratio, err = strconv.ParseFloat(ratioLiteral.Val, 64)
		if err != nil || ratio < 0 || ratio > 1 {
			return duration, ratio, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid RATIO value: %s. Try any decimal number between '0.0' (no throttle) and `1.0` (fully throttled)", ratioLiteral.Val)
		}
	}
	return duration, ratio, nil
}

// ThrottleMigration
func (e *Executor) ThrottleMigration(ctx context.Context, uuid string, expireString string, ratioLiteral *sqlparser.Literal) (result *sqltypes.Result, err error) {
	duration, ratio, err := e.validateThrottleParams(ctx, expireString, ratioLiteral)
	if err != nil {
		return nil, err
	}
	if err := e.lagThrottler.CheckIsOpen(); err != nil {
		return nil, err
	}
	_ = e.lagThrottler.ThrottleApp(uuid, time.Now().Add(duration), ratio, false)
	return emptyResult, nil
}

// ThrottleAllMigrations throttles all pending migrations. When migrationContext is non-empty only
// migrations whose migration_context matches are throttled (THROTTLE CONTEXT 'ctx'). When
// migrationContext is empty all pending migrations are throttled (THROTTLE ALL).
func (e *Executor) ThrottleAllMigrations(ctx context.Context, expireString string, ratioLiteral *sqlparser.Literal, migrationContext string) (result *sqltypes.Result, err error) {
	duration, ratio, err := e.validateThrottleParams(ctx, expireString, ratioLiteral)
	if err != nil {
		return nil, err
	}
	if err := e.lagThrottler.CheckIsOpen(); err != nil {
		return nil, err
	}
	if migrationContext == "" {
		_ = e.lagThrottler.ThrottleApp(throttlerapp.OnlineDDLName.String(), time.Now().Add(duration), ratio, false)
		return emptyResult, nil
	}
	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return nil, err
	}
	result = &sqltypes.Result{}
	for _, pm := range pendingMigrations {
		if pm.migrationContext != migrationContext {
			continue
		}
		res, err := e.ThrottleMigration(ctx, pm.uuid, expireString, ratioLiteral)
		if err != nil {
			return result, err
		}
		result.AppendResult(res)
	}
	return result, nil
}

// UnthrottleMigration
func (e *Executor) UnthrottleMigration(ctx context.Context, uuid string) (result *sqltypes.Result, err error) {
	if err := e.lagThrottler.CheckIsOpen(); err != nil {
		return nil, err
	}
	defer e.triggerNextCheckInterval()
	_ = e.lagThrottler.UnthrottleApp(uuid)
	return emptyResult, nil
}

// UnthrottleAllMigrations unthrottles all pending migrations. When migrationContext is non-empty
// only migrations whose migration_context matches are unthrottled (UNTHROTTLE CONTEXT 'ctx'). When
// migrationContext is empty all pending migrations are unthrottled (UNTHROTTLE ALL).
func (e *Executor) UnthrottleAllMigrations(ctx context.Context, migrationContext string) (result *sqltypes.Result, err error) {
	if err := e.lagThrottler.CheckIsOpen(); err != nil {
		return nil, err
	}
	if migrationContext == "" {
		defer e.triggerNextCheckInterval()
		_ = e.lagThrottler.UnthrottleApp(throttlerapp.OnlineDDLName.String())
		return emptyResult, nil
	}
	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return nil, err
	}
	result = &sqltypes.Result{}
	for _, pm := range pendingMigrations {
		if pm.migrationContext != migrationContext {
			continue
		}
		res, err := e.UnthrottleMigration(ctx, pm.uuid)
		if err != nil {
			return result, err
		}
		result.AppendResult(res)
	}
	return result, nil
}

// scheduleNextMigration attempts to schedule a single migration to run next.
// possibly there are migrations to run.
// The effect of this function is to move a migration from 'queued' state to 'ready' state, is all.
func (e *Executor) scheduleNextMigration(ctx context.Context) error {
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	var onlyScheduleOneMigration sync.Once

	r, err := e.execQuery(ctx, sqlSelectQueuedMigrations)
	if err != nil {
		return vterrors.Wrapf(err, "in scheduleNextMigration()")
	}
	for _, row := range r.Named().Rows {
		uuid := row["migration_uuid"].ToString()

		postponeLaunch := row.AsBool("postpone_launch", false)
		postponeCompletion := row.AsBool("postpone_completion", false)
		readyToComplete := row.AsBool("ready_to_complete", false)
		isImmediateOperation := row.AsBool("is_immediate_operation", false)

		if postponeLaunch {
			// We don't even look into this migration until its postpone_launch flag is cleared
			continue
		}

		if !readyToComplete {
			// see if we need to update ready_to_complete
			if isImmediateOperation {
				// Whether postponed or not, CREATE and DROP operations, as well as VIEW operations,
				// are inherently "ready to complete" because their operation is immediate.
				if err := e.updateMigrationReadyToComplete(ctx, uuid, true); err != nil {
					return err
				}
			}
		}

		if !isImmediateOperation || !postponeCompletion {
			// Any non-postponed migration can be scheduled
			// postponed ALTER can be scheduled (because vreplication will postpone the cut-over)
			// We only schedule a single migration in the execution of this function
			onlyScheduleOneMigration.Do(func() {
				err = e.updateMigrationStatus(ctx, uuid, schema.OnlineDDLStatusReady)
				attrs := []slog.Attr{slog.String("uuid", uuid)}
				if err != nil {
					attrs = append(attrs, slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
				}
				log.Info("Executor.scheduleNextMigration: scheduling migration", attrs...)
				e.triggerNextCheckInterval()
			})
			if err != nil {
				return err
			}
		}
	}
	return err
}

// reviewEmptyTableRevertMigrations reviews a queued REVERT migration. Such a migration has the following SQL:
// "REVERT VITESS_MIGRATION '...'"
// There's nothing in this SQL to indicate:
// - which table is involved?
// - is this a table or a view?
// - Are we reverting a CREATE? A DROP? An ALTER?
// This function fills in the blanks and updates the database row.
func (e *Executor) reviewEmptyTableRevertMigrations(ctx context.Context, onlineDDL *schema.OnlineDDL) (changesMade bool, err error) {
	if onlineDDL.Table != "" {
		return false, nil
	}
	// Table name is empty. Let's populate it.

	// Try to update table name and ddl_action
	// Failure to do so fails the migration
	revertUUID, err := onlineDDL.GetRevertUUID(e.env.Environment().Parser())
	if err != nil {
		return false, e.failMigration(ctx, onlineDDL, fmt.Errorf("cannot analyze revert UUID for revert migration %s: %v", onlineDDL.UUID, err))
	}
	revertedMigration, revertedRow, err := e.readMigration(ctx, revertUUID)
	if err != nil {
		return false, e.failMigration(ctx, onlineDDL, fmt.Errorf("cannot read migration %s reverted by migration %s: %s", revertUUID, onlineDDL.UUID, err))
	}
	revertedActionStr := revertedRow["ddl_action"].ToString()

	mimickedActionStr := ""
	switch revertedActionStr {
	case sqlparser.CreateStr:
		mimickedActionStr = sqlparser.DropStr
	case sqlparser.DropStr:
		mimickedActionStr = sqlparser.CreateStr
	case sqlparser.AlterStr:
		mimickedActionStr = sqlparser.AlterStr
	default:
		return false, e.failMigration(ctx, onlineDDL, fmt.Errorf("cannot run migration %s reverting %s: unexpected action %s", onlineDDL.UUID, revertedMigration.UUID, revertedActionStr))
	}
	if err := e.updateDDLAction(ctx, onlineDDL.UUID, mimickedActionStr); err != nil {
		return false, err
	}
	if err := e.updateMigrationIsView(ctx, onlineDDL.UUID, revertedRow.AsBool("is_view", false)); err != nil {
		return false, err
	}
	if err := e.updateMySQLTable(ctx, onlineDDL.UUID, revertedMigration.Table); err != nil {
		return false, err
	}
	return true, nil
}

// reviewImmediateOperations reviews a queued migration and determines whether it is an "immediate operation".
// Immediate operations are ones that can be performed within a split second, or rather, do not require long
// running processes. Immediate operations are:
// - CREATE TABLE
// - DROP TABLE (which we convert into RENAME)
// - All VIEW operations
// - An INSTANT DDL accompanied by relevant ddl strategy flags
// Non immediate operations are:
// - A vitess (vreplication) migration
func (e *Executor) reviewImmediateOperations(
	ctx context.Context,
	capableOf capabilities.CapableOf,
	onlineDDL *schema.OnlineDDL,
	ddlAction string,
	isRevert bool,
	isView bool,
) (bool, error) {
	switch ddlAction {
	case sqlparser.CreateStr, sqlparser.DropStr:
		return true, nil
	case sqlparser.AlterStr:
		switch {
		case isView:
			return true, nil
		case isRevert:
			// REVERT for a true ALTER TABLE. not an immediate operation
			return false, nil
		default:
			specialPlan, err := e.analyzeSpecialAlterPlan(ctx, onlineDDL, capableOf)
			if err != nil {
				return false, err
			}
			return (specialPlan != nil), nil
		}
	}
	return false, nil
}

// reviewQueuedMigration investigates a single migration found in `queued` state.
// It analyzes whether the migration can & should be fulfilled immediately (e.g. via INSTANT DDL or just because it's a CREATE or DROP),
// or backfills necessary information if it's a REVERT.
// If all goes well, it sets `reviewed_timestamp` which then allows the state machine to schedule the migration.
func (e *Executor) reviewQueuedMigration(ctx context.Context, uuid string, capableOf capabilities.CapableOf) error {
	onlineDDL, row, err := e.readMigration(ctx, uuid)
	if err != nil {
		return err
	}
	// handle REVERT migrations: populate table name and update ddl action and is_view:
	ddlAction := row["ddl_action"].ToString()
	isRevert := false
	if ddlAction == schema.RevertActionStr {
		isRevert = true
		rowModified, err := e.reviewEmptyTableRevertMigrations(ctx, onlineDDL)
		if err != nil {
			return err
		}
		if rowModified {
			// re-read migration and entire row
			onlineDDL, row, err = e.readMigration(ctx, uuid)
			if err != nil {
				return err
			}
			ddlAction = row["ddl_action"].ToString()
		}
	}
	isView := row.AsBool("is_view", false)
	isImmediate, err := e.reviewImmediateOperations(ctx, capableOf, onlineDDL, ddlAction, isRevert, isView)
	if err != nil {
		return err
	}
	if isImmediate {
		if err := e.updateMigrationSetImmediateOperation(ctx, onlineDDL.UUID); err != nil {
			return err
		}
	}
	// Find conditions where the migration cannot take place:
	switch onlineDDL.Strategy {
	case schema.DDLStrategyMySQL:
		strategySetting := onlineDDL.StrategySetting()
		if strategySetting.IsPostponeCompletion() {
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--postpone-completion not supported in 'mysql' strategy")
		}
		if strategySetting.IsAllowZeroInDateFlag() {
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--allow-zero-in-date not supported in 'mysql' strategy")
		}
	}

	// The review is complete. We've backfilled details on the migration row. We mark
	// the migration as having been reviewed. The function scheduleNextMigration() will then
	// have access to this row.
	if err := e.updateMigrationTimestamp(ctx, "reviewed_timestamp", uuid); err != nil {
		return err
	}
	return nil
}

// reviewQueuedMigrations iterates through queued migrations and sees if any information needs to be updated.
// The function analyzes the queued migration and fills in some blanks:
// - If this is a REVERT migration, what table is affected? What's the operation?
// - Is this migration an "immediate operation"?
func (e *Executor) reviewQueuedMigrations(ctx context.Context) error {
	conn, err := dbconnpool.NewDBConnection(ctx, e.env.Config().DB.DbaWithDB())
	if err != nil {
		return err
	}
	defer conn.Close()
	capableOf := mysql.ServerVersionCapableOf(conn.ServerVersion)

	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	r, err := e.execQuery(ctx, sqlSelectQueuedUnreviewedMigrations)
	if err != nil {
		return err
	}

	for _, uuidRow := range r.Named().Rows {
		uuid := uuidRow["migration_uuid"].ToString()
		if err := e.reviewQueuedMigration(ctx, uuid, capableOf); err != nil {
			e.failMigration(ctx, &schema.OnlineDDL{UUID: uuid}, err)
		}
	}
	return nil
}

func (e *Executor) validateMigrationRevertible(ctx context.Context, revertMigration *schema.OnlineDDL, revertingMigrationUUID string) (err error) {
	// Validation: migration to revert exists and is in complete state
	action, actionStr, err := revertMigration.GetActionStr(e.env.Environment().Parser())
	if err != nil {
		return err
	}
	switch action {
	case sqlparser.AlterDDLAction:
		if revertMigration.Strategy != schema.DDLStrategyOnline && revertMigration.Strategy != schema.DDLStrategyVitess {
			return fmt.Errorf("can only revert a %s strategy migration. Migration %s has %s strategy", schema.DDLStrategyOnline, revertMigration.UUID, revertMigration.Strategy)
		}
	case sqlparser.RevertDDLAction:
	case sqlparser.CreateDDLAction:
	case sqlparser.DropDDLAction:
	default:
		return fmt.Errorf("cannot revert migration %s: unexpected action %s", revertMigration.UUID, actionStr)
	}
	if revertMigration.Status != schema.OnlineDDLStatusComplete {
		return fmt.Errorf("can only revert a migration in a '%s' state. Migration %s is in '%s' state", schema.OnlineDDLStatusComplete, revertMigration.UUID, revertMigration.Status)
	}
	{
		// Validation: see if there's a pending migration on this table:
		r, err := e.execQuery(ctx, sqlSelectPendingMigrations)
		if err != nil {
			return err
		}
		// we identify running migrations on requested table
		for _, row := range r.Named().Rows {
			pendingUUID := row["migration_uuid"].ToString()
			if pendingUUID == revertingMigrationUUID {
				// that's fine; the migration we're looking at is the very one that's trying to issue this revert
				continue
			}
			keyspace := row["keyspace"].ToString()
			table := row["mysql_table"].ToString()
			status := schema.OnlineDDLStatus(row["migration_status"].ToString())

			if keyspace == e.keyspace && table == revertMigration.Table {
				return fmt.Errorf("can not revert migration %s on table %s because migration %s is in %s status. May only revert if all migrations on this table are completed or failed", revertMigration.UUID, revertMigration.Table, pendingUUID, status)
			}
		}
		{
			// Validation: see that we're reverting the last successful migration on this table:
			query, err := sqlparser.ParseAndBind(sqlSelectCompleteMigrationsOnTable,
				sqltypes.StringBindVariable(e.keyspace),
				sqltypes.StringBindVariable(revertMigration.Table),
			)
			if err != nil {
				return err
			}
			r, err := e.execQuery(ctx, query)
			if err != nil {
				return err
			}
			for _, row := range r.Named().Rows {
				completeUUID := row["migration_uuid"].ToString()
				if completeUUID != revertMigration.UUID {
					return fmt.Errorf("can not revert migration %s on table %s because it is not the last migration to complete on that table. The last migration to complete was %s", revertMigration.UUID, revertMigration.Table, completeUUID)
				}
			}
		}
	}
	return nil
}

// executeRevert is called for 'revert' migrations (SQL is of the form "revert 99caeca2_74e2_11eb_a693_f875a4d24e90", not a real SQL of course).
// In this function we:
// - figure out whether the revert is valid: can we really revert requested migration?
// - what type of migration we're reverting? (CREATE/DROP/ALTER)
// - revert appropriately to the type of migration
func (e *Executor) executeRevert(ctx context.Context, onlineDDL *schema.OnlineDDL) (err error) {
	revertUUID, err := onlineDDL.GetRevertUUID(e.env.Environment().Parser())
	if err != nil {
		return fmt.Errorf("cannot run a revert migration %v: %+v", onlineDDL.UUID, err)
	}

	revertMigration, row, err := e.readMigration(ctx, revertUUID)
	if err != nil {
		return err
	}
	if err := e.validateMigrationRevertible(ctx, revertMigration, onlineDDL.UUID); err != nil {
		return err
	}

	revertedActionStr := row["ddl_action"].ToString()
	switch revertedActionStr {
	case sqlparser.CreateStr:
		{
			// We are reverting a CREATE migration. The revert is to DROP, only we don't actually
			// drop the table, we rename it into lifecycle
			// Possibly this was a CREATE TABLE IF NOT EXISTS, and possibly the table already existed
			// before the DDL, in which case the CREATE was a noop. In that scenario we _do not_ drop
			// the table.
			// We can tell the difference by looking at the artifacts. A successful CREATE TABLE, where
			// a table actually gets created, has a sentry, dummy artifact. A noop has not.

			artifacts := row["artifacts"].ToString()
			artifactTables := textutil.SplitDelimitedList(artifacts)
			if len(artifactTables) > 1 {
				return fmt.Errorf("cannot run migration %s reverting %s: found %d artifact tables, expected maximum 1", onlineDDL.UUID, revertMigration.UUID, len(artifactTables))
			}
			if len(artifactTables) == 0 {
				// This indicates no table was actually created. this must have been a CREATE TABLE IF NOT EXISTS where the table already existed.
				_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, rowsCopiedUnknown, emptyHint)
			}

			for _, artifactTable := range artifactTables {
				if err := e.updateArtifacts(ctx, onlineDDL.UUID, artifactTable); err != nil {
					return err
				}
				onlineDDL.SQL = buildIdentifierQuery(sqlRenameTable, revertMigration.Table, artifactTable)
				if _, err := e.executeDirectly(ctx, onlineDDL); err != nil {
					return err
				}
			}
		}
	case sqlparser.DropStr:
		{
			// We are reverting a DROP migration. But the table wasn't really dropped, because that's not how
			// we run DROP migrations. It was renamed. So we need to rename it back.
			// But we impose as if we are now CREATE-ing the table.

			artifacts := row["artifacts"].ToString()
			artifactTables := textutil.SplitDelimitedList(artifacts)
			if len(artifactTables) > 1 {
				return fmt.Errorf("cannot run migration %s reverting %s: found %d artifact tables, expected maximum 1", onlineDDL.UUID, revertMigration.UUID, len(artifactTables))
			}
			if len(artifactTables) == 0 {
				// Could happen on `DROP TABLE IF EXISTS` where the table did not exist...
				_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, rowsCopiedUnknown, emptyHint)
			}
			for _, artifactTable := range artifactTables {
				if err := e.updateArtifacts(ctx, onlineDDL.UUID, artifactTable); err != nil {
					return err
				}
				onlineDDL.SQL = buildIdentifierQuery(sqlRenameTable, artifactTable, revertMigration.Table)
				if _, err := e.executeDirectly(ctx, onlineDDL); err != nil {
					return err
				}
			}
		}
	case sqlparser.AlterStr:
		{
			if row.AsBool("is_view", false) {
				artifacts := row["artifacts"].ToString()
				artifactTables := textutil.SplitDelimitedList(artifacts)
				if len(artifactTables) > 1 {
					return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot run migration %s reverting %s: found %d artifact tables, expected maximum 1", onlineDDL.UUID, revertMigration.UUID, len(artifactTables))
				}
				if len(artifactTables) == 0 {
					return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot run migration %s reverting %s: found %d artifact tables, expected 1", onlineDDL.UUID, revertMigration.UUID, len(artifactTables))
				}
				for _, artifactTable := range artifactTables {
					if err := e.updateArtifacts(ctx, onlineDDL.UUID, artifactTable); err != nil {
						return err
					}
					onlineDDL.SQL, _, err = e.generateSwapTablesStatement(ctx, onlineDDL.Table, artifactTable)
					if err != nil {
						return err
					}
					if _, err := e.executeDirectly(ctx, onlineDDL); err != nil {
						return err
					}
				}
				return nil
			}
			// Real table
			if err := e.ExecuteWithVReplication(ctx, onlineDDL, revertMigration); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("cannot run migration %s reverting %s: unexpected action %s", onlineDDL.UUID, revertMigration.UUID, revertedActionStr)
	}

	return nil
}

// evaluateDeclarativeDiff is called for -declarative CREATE statements, where the table already exists. The function generates a SQL diff, which can be:
// - empty, in which case the migration is noop and implicitly successful, or
// - non-empty, in which case the migration turns to be an ALTER
func (e *Executor) evaluateDeclarativeDiff(ctx context.Context, onlineDDL *schema.OnlineDDL) (diff schemadiff.EntityDiff, err error) {
	// Modify the CREATE TABLE statement to indicate a different, made up table name, known as the "comparison table"
	ddlStmt, _, err := schema.ParseOnlineDDLStatement(onlineDDL.SQL, e.env.Environment().Parser())
	if err != nil {
		return nil, err
	}
	// Is this CREATE TABLE or CREATE VIEW?
	comparisonTableName, err := schema.GenerateGCTableName(schema.HoldTableGCState, newGCTableRetainTime())
	if err != nil {
		return nil, err
	}

	conn, err := dbconnpool.NewDBConnection(ctx, e.env.Config().DB.DbaWithDB())
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	{
		// Create the comparison table
		ddlStmt.SetTable("", comparisonTableName)
		modifiedCreateSQL := sqlparser.String(ddlStmt)

		restoreSessionVariablesFunc, err := e.initMigrationSessionVariables(ctx, onlineDDL, conn)
		defer restoreSessionVariablesFunc()
		if err != nil {
			return nil, err
		}
		restoreSQLModeFunc, err := e.initMigrationSQLMode(ctx, onlineDDL, conn)
		defer restoreSQLModeFunc()
		if err != nil {
			return nil, err
		}

		if _, err := conn.ExecuteFetch(modifiedCreateSQL, 0, false); err != nil {
			return nil, err
		}

		defer func() {
			// Drop the comparison table
			dropComparisonTableQuery := buildIdentifierQuery(sqlDropTable, comparisonTableName)
			_, _ = conn.ExecuteFetch(dropComparisonTableQuery, 0, false)
			// Nothing bad happens for not checking the error code. The table is GC/HOLD. If we
			// can't drop it now, it still gets collected later by tablegc mechanism
		}()
	}

	existingShowCreateTable, err := e.showCreateTable(ctx, onlineDDL.Table)
	if err != nil {
		return nil, vterrors.Wrapf(err, "in evaluateDeclarativeDiff(), for onlineDDL.Table")
	}
	if existingShowCreateTable == "" {
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "unexpected: cannot find table or view %v", onlineDDL.Table)
	}
	newShowCreateTable, err := e.showCreateTable(ctx, comparisonTableName)
	if err != nil {
		return nil, vterrors.Wrapf(err, "in evaluateDeclarativeDiff(), for comparisonTableName")
	}
	if newShowCreateTable == "" {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected: cannot find table or view even as it was just created: %v", onlineDDL.Table)
	}
	senv := schemadiff.NewEnv(e.env.Environment(), e.env.Environment().CollationEnv().DefaultConnectionCharset())
	hints := &schemadiff.DiffHints{
		AutoIncrementStrategy: schemadiff.AutoIncrementApplyHigher,
	}
	switch ddlStmt.(type) {
	case *sqlparser.CreateTable:
		diff, err = schemadiff.DiffCreateTablesQueries(senv, existingShowCreateTable, newShowCreateTable, hints)
	case *sqlparser.CreateView:
		diff, err = schemadiff.DiffCreateViewsQueries(senv, existingShowCreateTable, newShowCreateTable, hints)
	default:
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "expected CREATE TABLE or CREATE VIEW in online DDL statement: %v", onlineDDL.SQL)
	}
	if err != nil {
		return nil, err
	}
	return diff, nil
}

// getCompletedMigrationByContextAndSQL checks if there exists a completed migration with exact same
// context and SQL as given migration. If so, it returns its UUID.
func (e *Executor) getCompletedMigrationByContextAndSQL(ctx context.Context, onlineDDL *schema.OnlineDDL) (completedUUID string, err error) {
	if onlineDDL.MigrationContext == "" {
		// only applies to migrations with an explicit context
		return "", nil
	}
	query, err := sqlparser.ParseAndBind(sqlSelectCompleteMigrationsByContextAndSQL,
		sqltypes.StringBindVariable(e.keyspace),
		sqltypes.StringBindVariable(onlineDDL.MigrationContext),
		sqltypes.StringBindVariable(onlineDDL.SQL),
	)
	if err != nil {
		return "", err
	}
	r, err := e.execQuery(ctx, query)
	if err != nil {
		return "", err
	}
	for _, row := range r.Named().Rows {
		completedUUID = row["migration_uuid"].ToString()
	}
	return completedUUID, nil
}

// readFailedCancelledMigrationsInContextBeforeMigration returns UUIDs for migrations that are failed/cancelled
// and are in the same context as given migration and _precede_ it chronologically (have lower `id` value)
func (e *Executor) readFailedCancelledMigrationsInContextBeforeMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) (uuids []string, err error) {
	if onlineDDL.MigrationContext == "" {
		// only applies to migrations with an explicit context
		return nil, nil
	}
	query, err := sqlparser.ParseAndBind(sqlSelectFailedCancelledMigrationsInContextBeforeMigration,
		sqltypes.StringBindVariable(onlineDDL.MigrationContext),
		sqltypes.StringBindVariable(onlineDDL.UUID),
	)
	if err != nil {
		return nil, err
	}
	r, err := e.execQuery(ctx, query)
	if err != nil {
		return uuids, err
	}
	for _, row := range r.Named().Rows {
		uuid := row["migration_uuid"].ToString()
		uuids = append(uuids, uuid)
	}
	return uuids, err
}

// terminallyFailMigration transitions a migration to failed/cancelled and
// reports whether that durable transition succeeded. The message is written
// first: once the status is terminal the migration leaves every review path,
// so a message failure after the transition could never be repaired, whereas
// one before it aborts the transition for the caller's re-drive to retry
// whole. This executor stops owning the migration only once the transition
// has landed: until then the migration is still running, and a disowned
// running migration lets the scheduler start conflicting or over-limit work
// before the review re-adopts it.
func (e *Executor) terminallyFailMigration(ctx context.Context, onlineDDL *schema.OnlineDDL, withError error) error {
	defer e.triggerNextCheckInterval()
	if withError != nil {
		if err := e.updateMigrationMessage(ctx, onlineDDL.UUID, withError.Error()); err != nil {
			return err
		}
	}
	// Count only migrations that actually reached a terminal state; the
	// review loop re-drives a failed transition on every tick.
	if err := e.updateMigrationStatusFailedOrCancelled(ctx, onlineDDL.UUID); err != nil {
		return err
	}
	e.ownedRunningMigrations.Delete(onlineDDL.UUID)
	failedMigrations.Add(1)
	return nil
}

// failMigration marks a migration as failed and returns the causing error,
// so callers can fail-and-propagate in one statement. A failed terminal
// transition is logged; the stale-migration review is the backstop that
// eventually fails a migration stuck in 'running'.
func (e *Executor) failMigration(ctx context.Context, onlineDDL *schema.OnlineDDL, withError error) error {
	if err := e.terminallyFailMigration(ctx, onlineDDL, withError); err != nil {
		log.Error("Online DDL: failed to transition migration to a terminal state",
			slog.String("uuid", onlineDDL.UUID), slog.String("tablet", e.TabletAliasString()), slog.Any("cause", withError), slog.Any("error", err))
	}
	return withError
}

// validateInOrderMigration checks whether an in-order migration should be forced to fail, either before running or
// while running.
// This may happen if a prior migration in the same context has failed or was cancelled.
func (e *Executor) validateInOrderMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) (wasFailed bool, err error) {
	if !onlineDDL.StrategySetting().IsInOrderCompletion() {
		return false, nil
	}
	uuids, err := e.readFailedCancelledMigrationsInContextBeforeMigration(ctx, onlineDDL)
	if err != nil {
		return false, err
	}
	if len(uuids) == 0 {
		return false, err
	}
	return true, e.failMigration(ctx, onlineDDL, fmt.Errorf("migration %v cannot run because prior migration %v in same context has failed/was cancelled", onlineDDL.UUID, uuids[0]))
}

// analyzeDropDDLActionMigration analyzes a DROP <TABLE|VIEW> migration.
func (e *Executor) analyzeDropDDLActionMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) error {
	// Schema analysis:
	originalShowCreateTable, err := e.showCreateTable(ctx, onlineDDL.Table)
	if err != nil {
		if sqlErr, isSQLErr := sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError); isSQLErr {
			switch sqlErr.Num {
			case sqlerror.ERNoSuchTable:
				// The table does not exist. For analysis purposed, that's fine.
				return nil
			default:
				return vterrors.Wrapf(err, "attempting to read definition of %v", onlineDDL.Table)
			}
		}
	}
	stmt, err := e.env.Environment().Parser().ParseStrictDDL(originalShowCreateTable)
	if err != nil {
		return err
	}

	var removedForeignKeyNames []string
	if createTable, ok := stmt.(*sqlparser.CreateTable); ok {
		// This is a table rather than a view.

		// Analyze foreign keys:

		for _, constraint := range createTable.TableSpec.Constraints {
			if schemadiff.GetConstraintType(constraint.Details) == schemadiff.ForeignKeyConstraintType {
				removedForeignKeyNames = append(removedForeignKeyNames, constraint.Name.String())
			}
		}
		// Write analysis:
	}
	if err := e.updateSchemaAnalysis(ctx, onlineDDL.UUID,
		0, 0, "", strings.Join(sqlescape.EscapeIDs(removedForeignKeyNames), ","), "", "", nil,
	); err != nil {
		return err
	}
	return nil
}

func (e *Executor) executeDropDDLActionMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) error {
	failMigration := func(err error) error {
		return e.failMigration(ctx, onlineDDL, err)
	}
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	// Drop statement.
	// Normally, we're going to modify DROP to RENAME (see later on). But if table name is
	// already a GC-lifecycle table, then we don't put it through yet another GC lifecycle,
	// we just drop it.
	if schema.IsGCTableName(onlineDDL.Table) {
		if _, err := e.executeDirectly(ctx, onlineDDL); err != nil {
			return failMigration(err)
		}
		return nil
	}

	// We transform a DROP TABLE into a RENAME TABLE statement, so as to remove the table safely and asynchronously.

	ddlStmt, _, err := schema.ParseOnlineDDLStatement(onlineDDL.SQL, e.env.Environment().Parser())
	if err != nil {
		return failMigration(err)
	}

	if err := e.analyzeDropDDLActionMigration(ctx, onlineDDL); err != nil {
		return failMigration(err)
	}

	var toTableName string
	onlineDDL.SQL, toTableName, err = schema.GenerateRenameStatementWithUUID(onlineDDL.Table, schema.HoldTableGCState, onlineDDL.GetGCUUID(), newGCTableRetainTime())
	if err != nil {
		return failMigration(err)
	}
	if err := e.updateArtifacts(ctx, onlineDDL.UUID, toTableName); err != nil {
		return err
	}

	acceptableErrorCodes := []sqlerror.ErrorCode{}
	if ddlStmt.GetIfExists() {
		acceptableErrorCodes = acceptableDropTableIfExistsErrorCodes
	}
	acceptableErrCodeFound, err := e.executeDirectly(ctx, onlineDDL, acceptableErrorCodes...)
	if err != nil {
		return failMigration(err)
	}
	if acceptableErrCodeFound {
		// Table did not exist after all. There is no artifact
		if err := e.clearArtifacts(ctx, onlineDDL.UUID); err != nil {
			return err
		}
	}

	return nil
}

func (e *Executor) executeCreateDDLActionMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) error {
	failMigration := func(err error) error {
		return e.failMigration(ctx, onlineDDL, err)
	}
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	ddlStmt, _, err := schema.ParseOnlineDDLStatement(onlineDDL.SQL, e.env.Environment().Parser())
	if err != nil {
		return failMigration(err)
	}
	if _, isCreateView := ddlStmt.(*sqlparser.CreateView); isCreateView {
		if ddlStmt.GetIsReplace() {
			// This is a CREATE OR REPLACE VIEW
			exists, err := e.tableExists(ctx, onlineDDL.Table)
			if err != nil {
				return failMigration(err)
			}
			if exists {
				// the view already exists. This CREATE OR REPLACE VIEW statement should
				// actually turn into an ALTER
				if err := e.executeAlterViewOnline(ctx, onlineDDL); err != nil {
					return failMigration(err)
				}
				return nil
			}
		}
	}
	if originalCreateTable, ok := ddlStmt.(*sqlparser.CreateTable); ok {
		newCreateTable := sqlparser.Clone(originalCreateTable)
		// Rewrite this CREATE TABLE statement such that CONSTRAINT names are edited,
		// specifically removing any <tablename> prefix.
		if _, err := schemadiff.ValidateAndEditCreateTableStatement(onlineDDL.Table, onlineDDL.UUID, newCreateTable, onlineDDL.StrategySetting().IsAllowForeignKeysFlag()); err != nil {
			return failMigration(err)
		}
		ddlStmt = newCreateTable
		onlineDDL.SQL = sqlparser.String(newCreateTable)
	}

	// from now on, whether a VIEW or a TABLE, they get the same treatment

	sentryArtifactTableName, err := schema.GenerateGCTableName(schema.HoldTableGCState, newGCTableRetainTime())
	if err != nil {
		return failMigration(err)
	}
	// we create a dummy artifact. Its existence means the table was created by this migration.
	// It will be read by the revert operation.
	if err := e.updateArtifacts(ctx, onlineDDL.UUID, sentryArtifactTableName); err != nil {
		return err
	}

	if ddlStmt.GetIfNotExists() {
		// This is a CREATE TABLE IF NOT EXISTS
		// We want to know if the table actually exists before running this migration.
		// If so, then the operation is noop, and when we revert the migration, we also do a noop.
		exists, err := e.tableExists(ctx, onlineDDL.Table)
		if err != nil {
			return failMigration(err)
		}
		if exists {
			// the table already exists. This CREATE TABLE IF NOT EXISTS statement is a noop.
			// We therefore clear the artifact field. A revert operation will use this as a hint.
			if err := e.clearArtifacts(ctx, onlineDDL.UUID); err != nil {
				return failMigration(err)
			}
		}
	}
	if _, err := e.executeDirectly(ctx, onlineDDL); err != nil {
		return failMigration(err)
	}
	return nil
}

// generateSwapTablesStatement creates a RENAME statement that swaps two tables, with assistance
// of temporary third table. It returns the name of generated third table, though normally
// that table should not exist before & after operation, only _during_ operation time.
func (e *Executor) generateSwapTablesStatement(ctx context.Context, tableName1, tableName2 string) (query string, swapTableName string, err error) {
	swapTableName, err = schema.GenerateGCTableName(schema.HoldTableGCState, newGCTableRetainTime())
	if err != nil {
		return "", swapTableName, err
	}
	swapQuery := buildIdentifierQuery(sqlSwapTables,
		tableName1, swapTableName,
		tableName2, tableName1,
		swapTableName, tableName2,
	)
	return swapQuery, swapTableName, nil
}

func (e *Executor) executeAlterViewOnline(ctx context.Context, onlineDDL *schema.OnlineDDL) (err error) {
	artifactViewName, err := schema.GenerateGCTableName(schema.HoldTableGCState, newGCTableRetainTime())
	if err != nil {
		return err
	}
	stmt, _, err := schema.ParseOnlineDDLStatement(onlineDDL.SQL, e.env.Environment().Parser())
	if err != nil {
		return err
	}
	switch viewStmt := stmt.(type) {
	case *sqlparser.CreateView:
		stmt.SetTable("", artifactViewName)
	case *sqlparser.AlterView:
		// consolidate the logic. We treat ALTER like we treat CREATE OR REPLACE
		// it actually easier for us to issue a CREATE OR REPLACE, because it
		// actually creates a view...
		stmt = &sqlparser.CreateView{
			Algorithm:   viewStmt.Algorithm,
			Definer:     viewStmt.Definer,
			Security:    viewStmt.Security,
			Columns:     viewStmt.Columns,
			Select:      viewStmt.Select,
			CheckOption: viewStmt.CheckOption,
			IsReplace:   true,
			Comments:    sqlparser.Clone(viewStmt.Comments),
		}
		stmt.SetTable("", artifactViewName)
	default:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "executeAlterViewOnline only supports CreateView and AlterView statements. Got: %v", sqlparser.String(viewStmt))
	}
	artifactViewCreateSQL := sqlparser.String(stmt)

	conn, err := dbconnpool.NewDBConnection(ctx, e.env.Config().DB.DbaWithDB())
	if err != nil {
		return err
	}
	defer conn.Close()
	restoreSessionVariablesFunc, err := e.initMigrationSessionVariables(ctx, onlineDDL, conn)
	defer restoreSessionVariablesFunc()
	if err != nil {
		return err
	}

	_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusRunning, false, progressPctStarted, etaSecondsUnknown, rowsCopiedUnknown, emptyHint)

	if _, err := conn.ExecuteFetch(artifactViewCreateSQL, 0, false); err != nil {
		return err
	}
	if err := e.clearArtifacts(ctx, onlineDDL.UUID); err != nil {
		return err
	}
	if err := e.updateArtifacts(ctx, onlineDDL.UUID, artifactViewName); err != nil {
		return err
	}

	// view created in requested format, but under different name. We now swap the views
	swapQuery, _, err := e.generateSwapTablesStatement(ctx, onlineDDL.Table, artifactViewName)
	if err != nil {
		return err
	}
	if _, err := conn.ExecuteFetch(swapQuery, 0, false); err != nil {
		return err
	}
	// Make sure this is considered as an ALTER.
	// Either the user issued a ALTER VIEW, and the action is trivially ALTER,
	// or the user issues a CREATE OR REPLACE, and the view existed, in which case this is implicitly an ALTER
	if err := e.updateDDLAction(ctx, onlineDDL.UUID, sqlparser.AlterStr); err != nil {
		return err
	}

	_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, rowsCopiedUnknown, emptyHint)

	return nil
}

// executeSpecialAlterDirectDDLActionMigration executes a special plan using a direct ALTER TABLE statement.
func (e *Executor) executeSpecialAlterDirectDDLActionMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) (err error) {
	forceCutOverAfter, err := onlineDDL.StrategySetting().ForceCutOverAfter()
	if err != nil {
		return err
	}

	bufferingCtx, bufferingContextCancel := context.WithCancel(ctx)
	defer bufferingContextCancel()

	// Buffer queries while issuing the ALTER TABLE statement (we assume this ALTER is going to be quick,
	// as in ALGORITHM=INSTANT or a quick partition operation)
	toggleBuffering := func(bufferQueries bool) {
		log.Info("toggling buffering in migration", e.migrationLogAttrs(onlineDDL, slog.Bool("buffer_queries", bufferQueries))...)
		timeout := onlineDDL.CutOverThreshold + qrBufferExtraTimeout

		e.toggleBufferTableFunc(bufferingCtx, onlineDDL.Table, timeout, bufferQueries)
		if !bufferQueries {
			// unbuffer existing queries:
			bufferingContextCancel()
		}
		log.Info("toggled buffering in migration", e.migrationLogAttrs(onlineDDL, slog.Bool("buffer_queries", bufferQueries))...)
	}
	defer toggleBuffering(false)
	toggleBuffering(true)

	// Give a fraction of a second for a scenario where a query is in
	// query executor, it passed the ACLs and is _about to_ execute. This will be nicer to those queries:
	// they will be able to complete before the ALTER.
	e.updateMigrationStage(ctx, onlineDDL.UUID, "graceful wait for buffering")
	time.Sleep(100 * time.Millisecond)

	if forceCutOverAfter > 0 {
		// Irrespective of the --force-cut-over-after flag value, as long as it's nonzero, we now terminate
		// connections and transactions on the migrated table.
		// --force-cut-over-after was designed to work with `vitess` migrations, that could cut-over multiple times,
		// and was meant to set a limit to the overall duration of the attempts, for example 1 hour.
		// With INSTANT DDL or other quick operations, this becomes meaningless. Once we begin the operation, there
		// is no going back. We submit it to MySQL, and it takes however long it takes.
		// In this particular function, we expect *very quick* operation.
		// So we take --force-cut-over-after as a hint that we should force terminate connections and transactions.
		//
		// We should only proceed with forceful cut over if there is no pending atomic transaction for the table.
		// This will help in keeping the atomicity guarantee of a prepared transaction.
		if err := e.checkOnPreparedPool(ctx, onlineDDL.Table, 100*time.Millisecond); err != nil {
			return vterrors.Wrapf(err, "checking prepared pool for table")
		}
		if err := e.killTableLockHoldersAndAccessors(ctx, onlineDDL.UUID, onlineDDL.Table); err != nil {
			return vterrors.Wrapf(err, "failed killing table lock holders and accessors")
		}
	}

	if _, err := e.executeDirectly(ctx, onlineDDL); err != nil {
		return err
	}
	return nil
}

// executeSpecialAlterDDLActionMigrationIfApplicable sees if the given migration can be executed via special execution path, that isn't a full blown online schema change process.
func (e *Executor) executeSpecialAlterDDLActionMigrationIfApplicable(ctx context.Context, onlineDDL *schema.OnlineDDL) (specialMigrationExecuted bool, err error) {
	// Before we jump on to strategies... Some ALTERs can be optimized without having to run through
	// a full online schema change process. Let's find out if this is the case!
	conn, err := dbconnpool.NewDBConnection(ctx, e.env.Config().DB.DbaWithDB())
	if err != nil {
		return false, err
	}
	defer conn.Close()
	capableOf := mysql.ServerVersionCapableOf(conn.ServerVersion)

	specialPlan, err := e.analyzeSpecialAlterPlan(ctx, onlineDDL, capableOf)
	if err != nil {
		return false, err
	}
	if specialPlan == nil {
		return false, nil
	}

	switch specialPlan.operation {
	case instantDDLSpecialOperation:
		schemadiff.AddInstantAlgorithm(specialPlan.alterTable)
		onlineDDL.SQL = sqlparser.CanonicalString(specialPlan.alterTable)
		if err := e.executeSpecialAlterDirectDDLActionMigration(ctx, onlineDDL); err != nil {
			return false, err
		}
	case rangePartitionSpecialOperation:
		if err := e.executeSpecialAlterDirectDDLActionMigration(ctx, onlineDDL); err != nil {
			return false, err
		}
	default:
		return false, nil
	}
	if err := e.updateMigrationSpecialPlan(ctx, onlineDDL.UUID, specialPlan.String()); err != nil {
		return true, err
	}
	_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, rowsCopiedUnknown, emptyHint)
	return true, nil
}

// executeAlterDDLActionMigration
func (e *Executor) executeAlterDDLActionMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) error {
	failMigration := func(err error) error {
		return e.failMigration(ctx, onlineDDL, err)
	}
	ddlStmt, _, err := schema.ParseOnlineDDLStatement(onlineDDL.SQL, e.env.Environment().Parser())
	if err != nil {
		return failMigration(err)
	}
	if _, isAlterView := ddlStmt.(*sqlparser.AlterView); isAlterView {
		// Same treatment for all online strategies
		exists, err := e.tableExists(ctx, onlineDDL.Table)
		if err != nil {
			return failMigration(err)
		}
		if !exists {
			// We cannot ALTER VIEW if the view does not exist. We could bail out directly here,
			// but we prefer to actually get an authentic MySQL error. We know MySQL will fail running
			// this statement.
			_, err := e.executeDirectly(ctx, onlineDDL)
			return failMigration(err)
		}
		// OK, view exists
		if err := e.executeAlterViewOnline(ctx, onlineDDL); err != nil {
			return failMigration(err)
		}
		return nil
	}
	// This is a real TABLE and not a VIEW

	// Before we jump on to strategies... Some ALTERs can be optimized without having to run through
	// a full online schema change process. Let's find out if this is the case!
	specialMigrationExecuted, err := e.executeSpecialAlterDDLActionMigrationIfApplicable(ctx, onlineDDL)
	if err != nil {
		return failMigration(err)
	}
	if specialMigrationExecuted {
		return nil
	}

	// OK, nothing special about this ALTER. Let's go ahead and execute it.
	switch onlineDDL.Strategy {
	case schema.DDLStrategyOnline, schema.DDLStrategyVitess:
		if err := e.ExecuteWithVReplication(ctx, onlineDDL, nil); err != nil {
			return failMigration(err)
		}
	case schema.DDLStrategyMySQL:
		if _, err := e.executeDirectly(ctx, onlineDDL); err != nil {
			return failMigration(err)
		}
	default:
		{
			return failMigration(fmt.Errorf("Unsupported strategy: %+v", onlineDDL.Strategy))
		}
	}
	return nil
}

// executeMigration executes a single migration. It analyzes the migration type:
// - is it declarative?
// - is it CREATE / DROP / ALTER?
// - it is a Revert request?
// - what's the migration strategy?
// The function invokes the appropriate handlers for each of those cases.
func (e *Executor) executeMigration(ctx context.Context, onlineDDL *schema.OnlineDDL) error {
	defer e.triggerNextCheckInterval()
	failMigration := func(err error) error {
		return e.failMigration(ctx, onlineDDL, err)
	}

	ddlAction, err := onlineDDL.GetAction(e.env.Environment().Parser())
	if err != nil {
		return failMigration(err)
	}

	// See if this is a duplicate submission. A submission is considered duplicate if it has the exact same
	// migration context and DDL as a previous one. We are only interested in our scenario in a duplicate
	// whose predecessor is "complete". If this is the case, then we can mark our own migration as
	// implicitly "complete", too.
	{
		completedUUID, err := e.getCompletedMigrationByContextAndSQL(ctx, onlineDDL)
		if err != nil {
			return err
		}
		if completedUUID != "" {
			// Yep. We mark this migration as implicitly complete, and we're done with it!
			_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, rowsCopiedUnknown, emptyHint)
			_ = e.updateMigrationMessage(ctx, onlineDDL.UUID, fmt.Sprintf("duplicate DDL as %s for migration context %s", completedUUID, onlineDDL.MigrationContext))
			return nil
		}
	}

	if onlineDDL.StrategySetting().IsDeclarative() {
		switch ddlAction {
		case sqlparser.RevertDDLAction:
			// No special action. Declarative Revert migrations are handled like any normal Revert migration.
		case sqlparser.AlterDDLAction:
			return failMigration(vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "strategy is declarative. ALTER cannot run in declarative mode for migration %v", onlineDDL.UUID))
		case sqlparser.DropDDLAction:
			// This DROP is declarative, meaning it may:
			// - actually DROP a table, if that table exists, or
			// - Implicitly do nothing, if the table does not exist
			{
				// Sanity: reject IF NOT EXISTS statements, because they don't make sense (or are ambiguous) in declarative mode
				ddlStmt, _, err := schema.ParseOnlineDDLStatement(onlineDDL.SQL, e.env.Environment().Parser())
				if err != nil {
					return failMigration(err)
				}
				if ddlStmt.GetIfExists() {
					return failMigration(vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "strategy is declarative. IF EXISTS does not work in declarative mode for migration %v", onlineDDL.UUID))
				}
			}
			exists, err := e.tableExists(ctx, onlineDDL.Table)
			if err != nil {
				return failMigration(err)
			}
			if exists {
				// table does exist, so this declarative DROP turns out to really be an actual DROP. No further action is needed here
			} else {
				// table does not exist. We mark this DROP as implicitly successful
				_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, rowsCopiedUnknown, emptyHint)
				_ = e.updateMigrationMessage(ctx, onlineDDL.UUID, "no change")
				return nil
			}
		case sqlparser.CreateDDLAction:
			// This CREATE is declarative, meaning it may:
			// - actually CREATE a table, if that table does not exist, or
			// - ALTER the table, if it exists and is different, or
			// - Implicitly do nothing, if the table exists and is identical to CREATE statement

			// Sanity: reject IF NOT EXISTS statements, because they don't make sense (or are ambiguous) in declarative mode
			ddlStmt, _, err := schema.ParseOnlineDDLStatement(onlineDDL.SQL, e.env.Environment().Parser())
			if err != nil {
				return failMigration(err)
			}
			if ddlStmt.GetIfNotExists() {
				return failMigration(vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "strategy is declarative. IF NOT EXISTS does not work in declarative mode for migration %v", onlineDDL.UUID))
			}
			if ddlStmt.GetIsReplace() {
				return failMigration(vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "strategy is declarative. OR REPLACE does not work in declarative mode for migration %v", onlineDDL.UUID))
			}

			exists, err := e.tableExists(ctx, onlineDDL.Table)
			if err != nil {
				return failMigration(err)
			}
			if exists {
				diff, err := e.evaluateDeclarativeDiff(ctx, onlineDDL)
				if err != nil {
					return failMigration(err)
				}
				if diff == nil || diff.IsEmpty() {
					// No diff! We mark this CREATE as implicitly successful
					_ = e.onSchemaMigrationStatus(ctx, onlineDDL.UUID, schema.OnlineDDLStatusComplete, false, progressPctFull, etaSecondsNow, rowsCopiedUnknown, emptyHint)
					_ = e.updateMigrationMessage(ctx, onlineDDL.UUID, "no change")
					return nil
				}
				// alterClause is non empty. We convert this migration into an ALTER
				if err := e.updateDDLAction(ctx, onlineDDL.UUID, sqlparser.AlterStr); err != nil {
					return failMigration(err)
				}
				if createViewStmt, isCreateView := ddlStmt.(*sqlparser.CreateView); isCreateView {
					// Rewrite as CREATE OR REPLACE
					// this will be handled later on.
					createViewStmt.IsReplace = true
					onlineDDL.SQL = sqlparser.String(createViewStmt)
				} else {
					// a TABLE
					ddlAction = sqlparser.AlterDDLAction
					onlineDDL.SQL = diff.CanonicalStatementString()
				}
				_ = e.updateMigrationMessage(ctx, onlineDDL.UUID, diff.CanonicalStatementString())
			} else {
				{
					// table does not exist, so this declarative CREATE turns out to really be an actual CREATE. No further action is needed here.
					// the statement is empty, but I want to keep the 'else' clause here just for sake of this comment.
				}
			}
		}
	} // endif onlineDDL.IsDeclarative()
	// Noting that if the migration is declarative, then it may have been modified in the above block, to meet the next operations.

	switch ddlAction {
	case sqlparser.DropDDLAction:
		go func() error {
			return e.executeDropDDLActionMigration(ctx, onlineDDL)
		}()
	case sqlparser.CreateDDLAction:
		go func() error {
			return e.executeCreateDDLActionMigration(ctx, onlineDDL)
		}()
	case sqlparser.AlterDDLAction:
		return e.executeAlterDDLActionMigration(ctx, onlineDDL)
	case sqlparser.RevertDDLAction:
		if err := e.executeRevert(ctx, onlineDDL); err != nil {
			failMigration(err)
		}
	}
	return nil
}

// getNonConflictingMigration finds a single 'ready' migration which does not conflict with running migrations.
// Conflicts are:
// - a migration is 'ready' but is not set to run _concurrently_, and there's a running migration that is also non-concurrent
// - a migration is 'ready' but there's another migration 'running' on the exact same table
func (e *Executor) getNonConflictingMigration(ctx context.Context) (*schema.OnlineDDL, error) {
	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return nil, err
	}
	r, err := e.execQuery(ctx, sqlSelectReadyMigrations)
	if err != nil {
		return nil, err
	}
	for _, row := range r.Named().Rows {
		uuid := row["migration_uuid"].ToString()
		onlineDDL, migrationRow, err := e.readMigration(ctx, uuid)
		if err != nil {
			return nil, err
		}
		isImmediateOperation := migrationRow.AsBool("is_immediate_operation", false)

		// A candidate with an unfulfilled cancellation intent must not be
		// scheduled: queued/ready selection ignores cancellation, and only
		// the running-migrations review consumes the intent. Re-drive the
		// terminal transition here instead.
		pendingCancelMessage, hasPendingCancel := e.vreplicationPendingCancel[uuid]
		if hasPendingCancel || !migrationRow["cancelled_timestamp"].IsNull() {
			if pendingCancelMessage == "" {
				pendingCancelMessage = "cancellation requested before migration start"
			}
			ferr := func() error {
				// Bound the writes: the scheduling pass holds migrationMutex
				// on a tick context with no deadline.
				tctx, cancel := context.WithTimeout(ctx, reviewQueryTimeout)
				defer cancel()
				return e.terminallyFailMigration(tctx, onlineDDL, errors.New(pendingCancelMessage))
			}()
			if ferr != nil {
				log.Error("getNonConflictingMigration: failed to transition cancelled migration to a terminal state",
					slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Any("error", ferr))
			} else {
				e.forgetVReplStream(uuid)
			}
			continue
		}

		if conflictFound, _ := e.isAnyConflictingMigrationRunning(onlineDDL); conflictFound {
			continue // this migration conflicts with a running one
		}
		if e.countOwnedRunningMigrations() >= maxConcurrentOnlineDDLs {
			return nil, nil // too many running migrations
		}
		if isImmediateOperation && onlineDDL.StrategySetting().IsInOrderCompletion() {
			// This migration is immediate: if we run it now, it will complete within a second or two at most.
			// For in-order completion, an immediate migration must be the first pending one in its context —
			// if anything in the same context precedes it, we must wait for that to complete first.
			// We scope the check to the same context because different contexts are independent sequences:
			// a pending migration in another context should not delay this one.
			firstInContext := ""
			for _, pm := range pendingMigrations {
				if pm.migrationContext == onlineDDL.MigrationContext {
					firstInContext = pm.uuid
					break
				}
			}
			if firstInContext != onlineDDL.UUID {
				continue
			}
		}
		// We will fail an in-order migration if there's _prior_ migrations within the same migration-context
		// which have failed.
		if onlineDDL.StrategySetting().IsInOrderCompletion() {
			wasFailed, err := e.validateInOrderMigration(ctx, onlineDDL)
			if err != nil {
				return nil, err
			}
			if wasFailed {
				continue
			}
		}
		// This migration seems good to go
		return onlineDDL, err
	}
	// no non-conflicting migration found...
	// Either all ready migrations are conflicting, or there are no ready migrations...
	return nil, nil
}

// reviewInOrderMigrations reviews all pending migrations that are also `--in-order` to see whether
// they should be failed due to prior failed/cancelled migrations in same context.
func (e *Executor) reviewInOrderMigrations(ctx context.Context) error {
	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return err
	}
	for _, pm := range pendingMigrations {
		uuid := pm.uuid
		onlineDDL, _, err := e.readMigration(ctx, uuid)
		if err != nil {
			return err
		}
		wasFailed, err := e.validateInOrderMigration(ctx, onlineDDL)
		if err != nil {
			return err
		}
		if wasFailed {
			log.Info("reviewInOrderMigrations: failing in-order migration due to previous failed/cancelled migrations in same context",
				e.migrationLogAttrs(onlineDDL, slog.String("migration_context", onlineDDL.MigrationContext))...)
		} else {
			pendingMigrationsCount := getInOrderCompletionPendingCount(onlineDDL, pendingMigrations)
			if err := e.updateInOrderCompletionPendingCount(ctx, uuid, pendingMigrationsCount); err != nil {
				return vterrors.Wrapf(err, "failed to update in order completion pending count for migration %s", uuid)
			}
		}
	}
	return nil
}

// runNextMigration picks up to one 'ready' migration that is able to run, and executes it.
// Possible scenarios:
// - no migration is in 'ready' state -- nothing to be done
// - a migration is 'ready', but conflicts with other running migrations -- try another 'ready' migration
// - multiple migrations are 'ready' -- we just handle one here
// Note that per the above breakdown, and due to potential conflicts, it is possible to have one or
// more 'ready' migration, and still none is executed.
func (e *Executor) runNextMigration(ctx context.Context) error {
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	if !e.reviewedRunningMigrationsFlag {
		// Since Open(), we havent's once executed reviewRunningMigrations() successfully.
		// This means we may not have a good picture of what is actually running. Perhaps there's
		// a vreplication migration from a pre-PRS/ERS that we still need to learn about?
		// We're going to be careful here, and avoid running new migrations until we have
		// a better picture. It will likely take a couple seconds till next iteration.
		// This delay only takes place shortly after Open().
		return nil
	}

	onlineDDL, err := e.getNonConflictingMigration(ctx)
	if err != nil {
		return err
	}
	if onlineDDL == nil {
		// nothing to do
		return nil
	}
	{
		// We strip out any VT query comments because our simplified parser doesn't work well with comments
		ddlStmt, _, err := schema.ParseOnlineDDLStatement(onlineDDL.SQL, e.env.Environment().Parser())
		if err == nil {
			ddlStmt.SetComments(sqlparser.Comments{})
			onlineDDL.SQL = sqlparser.String(ddlStmt)
		}
	}
	log.Info("Executor.runNextMigration: migration is non conflicting and will be executed next", e.migrationLogAttrs(onlineDDL)...)
	e.executeMigration(ctx, onlineDDL)
	return nil
}

// overrideStateFromHistory decides whether a historical terminal-error row
// from _vt.vreplication_log overrides the live stream state. Unrecoverable
// and legacy terminal errors stay sticky, as the scan always intended: the
// stream can never progress past them. A retries-exhausted row does not: it
// records a recoverable-class error, so a live running stream supersedes it
// (forcing Error would trigger repairs against a healthy stream); the review
// retires such a row once the stream is past it (retireVReplParkRecord), and
// this exemption covers it until then. A live Error row is always
// authoritative: setState writes it before the best-effort history insert,
// so the newest history row can lag behind it.
func overrideStateFromHistory(liveState binlogdatapb.VReplicationWorkflowState, historicalMessage string) bool {
	if liveState == binlogdatapb.VReplicationWorkflowState_Error {
		return false
	}
	return !isRetriesExhaustedMessage(historicalMessage)
}

// readVReplStream reads _vt.vreplication entries for given workflow
func (e *Executor) readVReplStream(ctx context.Context, uuid string, okIfMissing bool) (*VReplStream, error) {
	query, err := sqlparser.ParseAndBind(sqlReadVReplStream,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return nil, err
	}
	r, err := e.execQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	if len(r.Rows) == 0 && okIfMissing {
		return nil, nil
	}
	row := r.Named().Row()
	if row == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Cannot find unique workflow for UUID: %+v", uuid)
	}
	s := &VReplStream{
		id:                   row.AsInt32("id", 0),
		workflow:             row.AsString("workflow", ""),
		source:               row.AsString("source", ""),
		options:              row.AsString("options", ""),
		pos:                  row.AsString("pos", ""),
		timeUpdated:          row.AsInt64("time_updated", 0),
		timeHeartbeat:        row.AsInt64("time_heartbeat", 0),
		timeThrottled:        row.AsInt64("time_throttled", 0),
		componentThrottled:   row.AsString("component_throttled", ""),
		reasonThrottled:      row.AsString("reason_throttled", ""),
		transactionTimestamp: row.AsInt64("transaction_timestamp", 0),
		state:                binlogdatapb.VReplicationWorkflowState(binlogdatapb.VReplicationWorkflowState_value[row.AsString("state", "")]),
		message:              row.AsString("message", ""),
		rowsCopied:           row.AsInt64("rows_copied", 0),
		bls:                  &binlogdatapb.BinlogSource{},
	}
	if err := prototext.Unmarshal([]byte(s.source), s.bls); err != nil {
		return nil, err
	}
	{
		// It's possible that an earlier error was overshadowed by a new non-error `message` values.
		// Let's read _vt.vreplication_log to see whether there's any terminal errors in vreplication's history.
		query, err := sqlparser.ParseAndBind(sqlReadVReplLogErrors,
			sqltypes.Int32BindVariable(s.id),
			sqltypes.StringBindVariable(vreplication.TerminalErrorIndicator),
		)
		if err != nil {
			return nil, err
		}
		r, err := e.execQuery(ctx, query)
		if err != nil {
			return nil, err
		}
		// The query has LIMIT 1, ie returns at most one row
		if row := r.Named().Row(); row != nil {
			historicalMessage := row.AsString("message", "")
			if overrideStateFromHistory(s.state, historicalMessage) {
				s.state = binlogdatapb.VReplicationWorkflowState_Error
				if historicalMessage != "" {
					s.message = vreplMessageWrapperPrefix + historicalMessage
				}
			} else if s.state != binlogdatapb.VReplicationWorkflowState_Error && isRetriesExhaustedMessage(historicalMessage) {
				s.hasStaleParkRecord = true
			}
		}
	}
	return s, nil
}

// isPreserveForeignKeySupported checks if the underlying MySQL server supports 'rename_table_preserve_foreign_key'
// Online DDL is not possible on vanilla MySQL 8.0 for reasons described in https://vitess.io/blog/2021-06-15-online-ddl-why-no-fk/.
// However, Online DDL is made possible in via these changes:
// - https://github.com/planetscale/mysql-server/commit/bb777e3e86387571c044fb4a2beb4f8c60462ced
// - https://github.com/planetscale/mysql-server/commit/c2f1344a6863518d749f2eb01a4c74ca08a5b889
// as part of https://github.com/planetscale/mysql-server/releases/tag/8.0.34-ps3.
// Said changes introduce a new global/session boolean variable named 'rename_table_preserve_foreign_key'. It defaults 'false'/0 for backwards compatibility.
// When enabled, a `RENAME TABLE` to a FK parent "pins" the children's foreign keys to the table name rather than the table pointer. Which means after the RENAME,
// the children will point to the newly instated table rather than the original, renamed table.
// (Note: this applies to a particular type of RENAME where we swap tables, see the above blog post).
func (e *Executor) isPreserveForeignKeySupported(ctx context.Context) (isSupported bool, err error) {
	rs, err := e.execQuery(ctx, sqlShowVariablesLikePreserveForeignKey)
	if err != nil {
		return false, err
	}
	return len(rs.Rows) > 0, nil
}

// isVReplMigrationReadyToCutOver sees if the vreplication migration has completed the row copy
// and is up to date with the binlogs.
func (e *Executor) isVReplMigrationReadyToCutOver(ctx context.Context, onlineDDL *schema.OnlineDDL, s *VReplStream) (isReady bool, err error) {
	// Check all the cases where migration is still running:
	// when ready to cut-over, pos must have some value
	if s.pos == "" {
		return false, nil
	}
	// Both time_updated and transaction_timestamp must be in close proximity to each
	// other and to the time now, otherwise that means we're lagging and it's not a good time
	// to cut-over
	if s.Lag() > onlineDDL.CutOverThreshold {
		return false, nil
	}
	// copy_state must have no entries for this vreplication id: if entries are
	// present that means copy is still in progress
	query, err := sqlparser.ParseAndBind(sqlReadCountCopyState,
		sqltypes.Int32BindVariable(s.id),
	)
	if err != nil {
		return false, err
	}
	r, err := e.execQuery(ctx, query)
	if err != nil {
		return false, err
	}
	csRow := r.Named().Row()
	if csRow == nil {
		return false, err
	}
	count := csRow.AsInt64("cnt", 0)
	if count > 0 {
		// Still copying
		return false, nil
	}

	return true, nil
}

// shouldCutOverAccordingToBackoff is called when a vitess migration (ALTER TABLE) is generally ready to cut-over.
// This function further determines whether the migration should cut-over or not, by considering:
//   - backoff: we cut-over by increasing intervals, see `cutoverIntervals`
//   - forced cut-over: either via `--force-cut-over-after` DDL strategy, or via user command, we override
//     any backoff (and will also potentially KILL queries and connections holding locks on the migrated tabl)
func shouldCutOverAccordingToBackoff(
	shouldForceCutOverIndicator bool,
	forceCutOverAfter time.Duration,
	sinceReadyToComplete time.Duration,
	sinceLastCutoverAttempt time.Duration,
	cutoverAttempts int64,
) (
	shouldCutOver bool, shouldForceCutOver bool,
) {
	if shouldForceCutOverIndicator {
		// That's very simple: the user indicated they want to force cut over.
		return true, true
	}
	// shouldForceCutOver means the time since migration was ready to complete
	// is beyond the --force-cut-over-after setting, or the column `force_cutover` is "1", and this means:
	// - we do not want to backoff, we want to cutover asap
	// - we agree to brute-force KILL any pending queries on the migrated table so as to ensure it's unlocked.
	if forceCutOverAfter > 0 {
		if sinceReadyToComplete > forceCutOverAfter {
			// time since migration was ready to complete is beyond the --force-cut-over-after setting
			return true, true
		}
		if forceCutOverAfter <= time.Millisecond {
			// --force-cut-over-after is set so low that it is effectively "now", even if "sinceReadyToComplete" is lower.
			return true, true
		}
	}
	// Backoff mechanism. Do not attempt to cut-over every single minute. Check how much time passed since last cut-over attempt
	desiredTimeSinceLastCutover := cutoverIntervals[len(cutoverIntervals)-1]
	if int(cutoverAttempts) < len(cutoverIntervals) {
		desiredTimeSinceLastCutover = cutoverIntervals[cutoverAttempts]
	}
	if sinceLastCutoverAttempt >= desiredTimeSinceLastCutover {
		// Yes! Time since last cut-over complies with our expected cut-over interval
		return true, false
	}
	// Don't cut-over yet
	return false, false
}

// getInOrderCompletionPendingCount returns a count of migrations that must cut-over in-order, before the
// provided migration is able to proceed. This count is relevant only if the migration uses the
// --in-order-completion option. Only migrations within the same migration context are counted: each
// context is an independent ordered sequence, so a pending migration in a different context must not
// hold up this one.
func getInOrderCompletionPendingCount(onlineDDL *schema.OnlineDDL, pendingMigrations []pendingMigration) uint64 {
	var pendingCount uint64
	for _, pm := range pendingMigrations {
		if pm.uuid == onlineDDL.UUID {
			break
		}
		if pm.migrationContext == onlineDDL.MigrationContext {
			pendingCount++
		}
	}
	return pendingCount
}

// reviewVReplStreamError decides what to do about a running migration's
// stream. Transient errors are recorded in the migration's LastError and
// cancel it only once the same error has persisted past the retry window. An
// Error-state stream cancels it immediately — streams pin retry-forever (see
// generateInsertStatement), so only a genuinely unrecoverable error parks
// them — except a retries-exhausted park, which only a pre-override stream
// can hit and which is repaired instead, unless the park has itself outlived
// the retry window.
func (e *Executor) reviewVReplStreamError(uuid string, s *VReplStream) vreplStreamAction {
	if _, ok := e.vreplicationLastError[uuid]; !ok {
		e.vreplicationLastError[uuid] = vterrors.NewLastError(
			fmt.Sprintf("Online DDL migration %v", uuid),
			staleMigrationFailMinutes*time.Minute,
		)
	}
	lastError := e.vreplicationLastError[uuid]
	isTerminal, vreplError := s.hasError()
	lastError.Record(vreplError)
	if !lastError.ShouldRetry() {
		return vreplStreamCancel
	}
	if isTerminal {
		if isRetriesExhaustedMessage(s.message) {
			return vreplStreamRepair
		}
		return vreplStreamCancel
	}
	return vreplStreamNoAction
}

// repairVReplicationQuery restarts a stream parked on a retries-exhausted
// error with the retry-forever override installed. The override is merged
// into the stored options (json_insert only creates a missing config
// container; json_set sets the one key) so overrides applied via `Workflow
// update --config-overrides` survive. The Error-state guard avoids clobbering
// a stream that recovered concurrently.
func repairVReplicationQuery(id int32) string {
	return fmt.Sprintf(`update _vt.vreplication set state='Running', message='', options=json_set(json_insert(coalesce(nullif(options, ''), '{}'), '$.config', json_object()), '$.config."%s"', '%s') where id=%d and state='Error'`,
		retryForeverConfigKey, retryForeverConfigValue, id)
}

// retireVReplParkRecordQuery turns a stream's retries-exhausted park rows in
// _vt.vreplication_log into the record of the stream's resumption, keeping
// the parked error text. They must not stay Error rows: a previous release's
// history scan takes any Error row as authoritative, so after a downgrade
// the older executor would fail the migration on them.
//
// The message column is a TEXT, and a park record may already be at its
// limit (insertLog truncates to exactly that), so the prefix must never push
// the rewrite past it: under strict SQL mode the update would then fail on
// every review and the row would stay an Error row. A message that would
// overflow is cut to a character count that fits under the limit in any
// charset, keeping its head, which carries the classification.
func retireVReplParkRecordQuery(id int32) string {
	const (
		prefix = "Online DDL: the stream resumed after: "
		// vreplLogMessageMaxBytes is the TEXT column's limit in bytes.
		vreplLogMessageMaxBytes = 65535
		// utf8mb4 characters take up to four bytes.
		maxBytesPerChar = 4
	)
	return fmt.Sprintf(`update _vt.vreplication_log set state='Running', message=concat('%s', if(length(message) + %d <= %d, message, left(message, %d))) where vrepl_id=%d and state='Error' and message like '%s:%%'`,
		prefix, len(prefix), vreplLogMessageMaxBytes, (vreplLogMessageMaxBytes-len(prefix))/maxBytesPerChar, id, vreplication.RetriesExhaustedIndicator)
}

// redriveVReplRepair re-drives the controller start for a stream whose repair
// RPC failed after its write landed. The engine applies the update before it
// builds the replacement controller, so the row can read Running with no
// controller behind it, and nothing else would ever start one: the row no
// longer matches the repair, and the history scan trusts a Running row. A
// no-op state update through the engine makes it rebuild the controller;
// against one that did start, it merely restarts the stream. The intent is
// cleared once the RPC succeeds and kept, for the next tick, otherwise. It
// reports whether the re-drive succeeded: until it has, the row must not be
// reviewed further, since nothing may be behind it. Callers must hold
// migrationMutex.
func (e *Executor) redriveVReplRepair(ctx context.Context, uuid string, s *VReplStream) bool {
	ctx, cancel := context.WithTimeout(ctx, grpcTimeout)
	defer cancel()
	tablet, err := e.ts.GetTablet(ctx, e.tabletAlias)
	if err != nil {
		log.Error("Online DDL: failed to get tablet to re-drive a vreplication stream repair; will retry on the next tick",
			slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)), slog.Any("error", err))
		return false
	}
	if err := e.startVReplication(ctx, tablet.Tablet, uuid); err != nil {
		log.Error("Online DDL: failed to re-drive a vreplication stream repair whose RPC had failed; will retry on the next tick",
			slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)), slog.Any("error", err))
		return false
	}
	delete(e.vreplicationPendingRepair, uuid)
	log.Info("Online DDL: re-drove the start of a repaired vreplication stream whose repair RPC had failed",
		slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)))
	return true
}

// retireVReplParkRecord rewrites the park records a stream has moved past
// (repaired, or otherwise resumed) into the record of its resumption, so
// that a previous release's executor does not fail the migration on them
// after a downgrade. The review calls it for as long as readVReplStream
// keeps reporting such a record and no repair of the stream is pending, so
// a rewrite that fails is retried on the next tick, and a record is never
// retired ahead of the repair it traces; the repair branch also calls it
// directly once its RPC has succeeded. Callers must hold migrationMutex.
func (e *Executor) retireVReplParkRecord(ctx context.Context, uuid string, s *VReplStream) {
	ctx, cancel := context.WithTimeout(ctx, reviewQueryTimeout)
	defer cancel()
	if _, err := e.execQuery(ctx, retireVReplParkRecordQuery(s.id)); err != nil {
		log.Error("Online DDL: failed to retire the vreplication stream's park record in _vt.vreplication_log; will retry on the next tick",
			slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)), slog.Any("error", err))
		return
	}
	log.Info("Online DDL: retired the vreplication stream's park record in _vt.vreplication_log",
		slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)))
}

// reviewRunningMigrations iterates migrations in 'running' state. Normally there's only one running, which was
// spawned by this tablet; but vreplication migrations could also resume from failure.
func (e *Executor) reviewRunningMigrations(ctx context.Context) (countRunnning int, cancellable []*cancellableMigration, err error) {
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	if e.isOpen.Load() == 0 {
		return countRunnning, cancellable, nil
	}

	var onlineddlUserThrottleRatio float64

	// No point in reviewing throttler info if it's not enabled&open
	for _, app := range e.lagThrottler.ThrottledApps() {
		if throttlerapp.OnlineDDLName.Equals(app.AppName) {
			onlineddlUserThrottleRatio = app.Ratio
			break
		}
	}

	r, err := e.execQuery(ctx, sqlSelectRunningMigrations)
	if err != nil {
		return countRunnning, cancellable, err
	}
	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return countRunnning, cancellable, err
	}
	uuidsFoundRunning := map[string]bool{}
	for _, row := range r.Named().Rows {
		uuid := row["migration_uuid"].ToString()
		cutoverAttempts := row.AsInt64("cutover_attempts", 0)
		sinceLastCutoverAttempt := time.Second * time.Duration(row.AsInt64("seconds_since_last_cutover_attempt", 0))
		sinceReadyToComplete := time.Microsecond * time.Duration(row.AsInt64("microseconds_since_ready_to_complete", 0))
		onlineDDL, migrationRow, err := e.readMigration(ctx, uuid)
		if err != nil {
			return countRunnning, cancellable, err
		}
		postponeCompletion := row.AsBool("postpone_completion", false)
		shouldForceCutOver := row.AsBool("force_cutover", false)
		elapsedSeconds := row.AsInt64("elapsed_seconds", 0)
		strategySetting := onlineDDL.StrategySetting()
		// --force-cut-over-after flag is validated when DDL strategy is first parsed.
		// There should never be an error here. But if there is, we choose to skip it,
		// otherwise migrations will never complete.
		forceCutOverAfter, errForceCutOverAfter := strategySetting.ForceCutOverAfter()
		if errForceCutOverAfter != nil {
			forceCutOverAfter = 0
		}

		uuidsFoundRunning[uuid] = true

		var migrationUserThrottleRatio float64
		for _, app := range e.lagThrottler.ThrottledApps() {
			m := app.Name().SplitMap()
			if m[uuid] {
				migrationUserThrottleRatio = app.Ratio
				break
			}
		}
		userThrottleRatio := max(onlineddlUserThrottleRatio, migrationUserThrottleRatio)
		_ = e.updateMigrationUserThrottleRatio(ctx, uuid, userThrottleRatio)

		switch strategySetting.Strategy {
		case schema.DDLStrategyOnline, schema.DDLStrategyVitess:
			reviewVReplRunningMigration := func() error {
				// We check the _vt.vreplication table
				s, err := e.readVReplStream(ctx, uuid, true)
				if err != nil {
					return err
				}
				isVreplicationTestSuite := strategySetting.IsVreplicationTestSuite()
				if isVreplicationTestSuite {
					e.triggerNextCheckInterval()
				}
				// A cancellation intent is signalled by cancelled_timestamp
				// (user-issued) or by the in-memory pending record.
				pendingCancelMessage, hasPendingCancel := e.vreplicationPendingCancel[uuid]
				cancellationRequested := hasPendingCancel || !migrationRow["cancelled_timestamp"].IsNull()
				if s == nil {
					// A missing stream is benign (a starting migration may
					// not have one yet), but a pending cancellation has no
					// stream verdict to ride on and must be re-driven here.
					if cancellationRequested {
						if pendingCancelMessage == "" {
							pendingCancelMessage = "cancellation requested; vreplication stream not found"
						}
						cancellable = append(cancellable, newCancellableMigration(uuid, pendingCancelMessage))
					}
					return nil
				}
				if s.hasStaleParkRecord && !e.vreplicationPendingRepair[uuid] {
					// Not while a repair is unconfirmed: until the re-drive
					// succeeds, the park record is the durable trace of the
					// repair still owed to this stream.
					if !e.reviewedRunningMigrationsFlag && s.isRunning() {
						// First review since Open. That intent lived only in
						// memory, which Open cleared, and the engine is opened
						// and closed with the tablet type rather than with the
						// query service: a serving bounce reopens this
						// executor while the engine, never reopened, may have
						// no controller behind the row. Reconstruct the intent
						// from the record and let the re-drive below confirm
						// the repair before the record is retired; a stream
						// that already runs is merely restarted, once.
						log.Info("Online DDL: reconstructing the pending repair of a vreplication stream from its park record after Open; re-driving the start",
							slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)))
						e.vreplicationPendingRepair[uuid] = true
					} else {
						e.retireVReplParkRecord(ctx, uuid, s)
					}
				}
				action := resolveVReplStreamAction(
					e.reviewVReplStreamError(uuid, s),
					cancellationRequested,
				)
				if action == vreplStreamCancel {
					// Prefer the recorded reason: the stream stop rewrites
					// only the state, so s.message may be a stale pre-stop
					// error. A cancellation requested without a recorded
					// reason is a durable user cancellation whose intent did
					// not survive an executor restart; the stream's message
					// is not its reason either. Only a cancellation the
					// stream's own error triggered takes that message.
					cancelMessage := s.message
					switch {
					case hasPendingCancel && pendingCancelMessage != "":
						cancelMessage = pendingCancelMessage
					case cancellationRequested:
						cancelMessage = cancellationRequestedByUserMessage
					}
					cancellable = append(cancellable, newCancellableMigration(uuid, cancelMessage))
					// Stop here: a cancel verdict can ride on a healthy
					// stream, and continuing into the cutover flow could
					// complete the migration before cancelMigrations runs.
					return nil
				}
				if action == vreplStreamRepair {
					// Own the migration so the scheduler's checks see it
					// while it recovers. On failure, leave the park in
					// place: the next tick retries, and the retry window and
					// stale policy bound a park that never repairs.
					e.ownedRunningMigrations.Store(uuid, onlineDDL)
					// The repair rewrites the live row and the park record,
					// so this is where the parked error stays correlated
					// with the recovery.
					log.Info("Online DDL: repairing vreplication stream parked on a retries-exhausted error; restarting it with the retry-forever override",
						slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)), slog.String("parked_error", s.message))
					query := repairVReplicationQuery(s.id)
					// Bound the lookup and the RPC: we hold migrationMutex
					// and the tick's context has no deadline.
					repairCtx, cancel := context.WithTimeout(ctx, grpcTimeout)
					defer cancel()
					tablet, err := e.ts.GetTablet(repairCtx, e.tabletAlias)
					if err != nil {
						log.Error("Online DDL: failed to get tablet for vreplication repair",
							slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Any("error", err))
						return nil
					}
					if _, err := e.vreplicationExec(repairCtx, tablet.Tablet, query); err != nil {
						// The write may have landed regardless: the engine
						// applies it before it builds the replacement
						// controller. Record the intent so the next review
						// re-drives the start if the row reads Running.
						e.vreplicationPendingRepair[uuid] = true
						log.Error("Online DDL: failed to repair vreplication stream parked on a retries-exhausted error; will retry or re-drive on the next tick",
							slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)), slog.Any("error", err))
						return nil
					}
					delete(e.vreplicationPendingRepair, uuid)
					log.Info("Online DDL: repaired vreplication stream parked on a retries-exhausted error; restarted with the retry-forever override",
						slog.String("uuid", uuid), slog.String("tablet", e.TabletAliasString()), slog.Int64("stream_id", int64(s.id)))
					// The repair is confirmed: retire the park record now, so
					// that a downgrade before the next review does not find
					// an Error row. A rewrite that fails is retried by the
					// review for as long as the record remains.
					e.retireVReplParkRecord(ctx, uuid, s)
					return nil
				}
				if !s.isRunning() {
					log.Info("migration in 'running' state but vreplication state is not running",
						e.migrationLogAttrs(onlineDDL, slog.String("vreplication_state", s.state.String()))...)
					return nil
				}
				// This VRepl migration may have started from outside this tablet, so
				// this executor may not own the migration _yet_. We make sure to own it.
				// VReplication migrations are unique in this respect: we are able to complete
				// a vreplication migration started by another tablet.
				e.ownedRunningMigrations.Store(uuid, onlineDDL)
				if e.vreplicationPendingRepair[uuid] {
					// The repair's write landed (the row reads Running) but
					// its RPC failed, so a controller may never have started.
					if !e.redriveVReplRepair(ctx, uuid, s) {
						// Nothing may be behind this row yet: neither its
						// liveness nor its readiness to cut over can be
						// judged on it. The next review re-drives again.
						return nil
					}
					if s.hasStaleParkRecord {
						// The re-drive confirmed the repair: retire the park
						// record now, the check above having deferred it, so
						// that a downgrade before the next review does not
						// find an Error row.
						e.retireVReplParkRecord(ctx, uuid, s)
					}
				}
				e.refreshMigrationLiveness(ctx, uuid, s, migrationRow.AsInt64("rows_copied", 0), migrationRow.AsInt64("vitess_liveness_indicator", 0))
				if onlineDDL.TabletAlias != e.TabletAliasString() {
					_ = e.updateMigrationTablet(ctx, uuid)
					log.Info("migration adopted by tablet", e.migrationLogAttrs(onlineDDL)...)
				}
				_ = e.updateRowsCopied(ctx, uuid, s.rowsCopied)
				_ = e.updateMigrationProgressByRowsCopied(ctx, uuid, s.rowsCopied)
				_ = e.updateMigrationVreplicationLagSeconds(ctx, uuid, int64(s.Lag().Seconds()))
				_ = e.updateMigrationETASecondsByProgress(ctx, uuid)
				if s.timeThrottled != 0 {
					// Avoid creating a 0000-00-00 00:00:00 timestamp
					_ = e.updateMigrationLastThrottled(ctx, uuid, time.Unix(s.timeThrottled, 0), s.componentThrottled, s.reasonThrottled)
				}
				if onlineDDL.StrategySetting().IsInOrderCompletion() {
					// We will fail an in-order migration if there's _prior_ migrations within the same migration-context
					// which have failed.
					wasFailed, err := e.validateInOrderMigration(ctx, onlineDDL)
					if err != nil {
						return err
					}
					if wasFailed {
						return nil
					}
				}

				// Check if the migration is ready to cut-over, and proceed to do so if it is.
				isReady, err := e.isVReplMigrationReadyToCutOver(ctx, onlineDDL, s)
				if err != nil {
					_ = e.updateMigrationMessage(ctx, uuid, err.Error())
					return err
				}
				if isReady && isVreplicationTestSuite {
					// This is a endtoend test suite execution. We intentionally delay it by at least
					// vreplicationTestSuiteWaitSeconds
					if elapsedSeconds < vreplicationTestSuiteWaitSeconds {
						isReady = false
					}
				}
				// Indicate to outside observers whether the migration is generally ready to complete.
				// In the case of a postponed migration, we will not complete it, but the user will
				// understand whether "now is a good time" or "not there yet"
				_ = e.updateMigrationReadyToComplete(ctx, uuid, isReady)
				if !isReady {
					// The migration is not ready yet.
					return nil
				}
				if strategySetting.IsInOrderCompletion() {
					pendingMigrationsCount := getInOrderCompletionPendingCount(onlineDDL, pendingMigrations)
					if pendingMigrationsCount > 0 {
						postponeCompletion = true
					}
					// Update in_order_completion_pending_count state if we are waiting or if we find we are no longer waiting (0).
					if err = e.updateInOrderCompletionPendingCount(ctx, onlineDDL.UUID, pendingMigrationsCount); err != nil {
						return err
					}
				}
				if postponeCompletion {
					// override. Even if migration is ready, we do not complete it.
					return nil
				}
				shouldCutOver, shouldForceCutOver := shouldCutOverAccordingToBackoff(
					shouldForceCutOver, forceCutOverAfter, sinceReadyToComplete, sinceLastCutoverAttempt, cutoverAttempts,
				)
				if !shouldCutOver {
					return nil
				}
				if err := e.cutOverVReplMigration(ctx, s, shouldForceCutOver); err != nil {
					_ = e.updateMigrationMessage(ctx, uuid, err.Error())
					log.Error("cutOverVReplMigration failed", e.migrationLogAttrs(onlineDDL,
						slog.Any("error", err),
						slog.String("error_code", vterrors.Code(err).String()),
					)...)

					if sqlErr, isSQLErr := sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError); isSQLErr && sqlErr != nil {
						// let's see if this error is actually acceptable
						switch sqlErr.Num {
						case sqlerror.ERTooLongIdent:
							go e.CancelMigration(ctx, uuid, err.Error(), false)
						}
					}
					return err
				}
				return nil
			}
			if err := reviewVReplRunningMigration(); err != nil {
				return countRunnning, cancellable, err
			}
		default:
			// A requested cancellation of a migration without a vreplication
			// stream has no stream verdict to ride on: re-drive its terminal
			// transition here. A pending intent carries its reason; a durable
			// cancelled_timestamp without one is a user cancellation whose
			// intent did not survive a restart.
			if pendingCancelMessage, hasPendingCancel := e.vreplicationPendingCancel[uuid]; hasPendingCancel || !migrationRow["cancelled_timestamp"].IsNull() {
				if pendingCancelMessage == "" {
					pendingCancelMessage = cancellationRequestedByUserMessage
				}
				cancellable = append(cancellable, newCancellableMigration(uuid, pendingCancelMessage))
			}
		}
		countRunnning++
	}
	{
		// now, let's look at UUIDs we own and _think_ should be running, and see which of them _isn't_ actually running or pending...
		uuidsFoundPending := map[string]bool{}
		for _, pm := range pendingMigrations {
			uuidsFoundPending[pm.uuid] = true
		}

		e.ownedRunningMigrations.Range(func(k, _ any) bool {
			uuid, ok := k.(string)
			if !ok {
				return true
			}
			// due to race condition, it's possible that ownedRunningMigrations will list a migration
			// that is _just about to run_ but is still, in fact, in `ready` state. This is fine.
			// If we find such a migration, we do nothing. We're only looking for migrations we really
			// don't have any information of.
			if !uuidsFoundRunning[uuid] && !uuidsFoundPending[uuid] {
				log.Info("removing migration from ownedRunningMigrations because it's not running and not pending", slog.String("uuid", uuid))
				e.ownedRunningMigrations.Delete(uuid)
			}
			return true
		})
		// Likewise drop the stream tracking of finished migrations.
		e.forgetFinishedVReplStreams(uuidsFoundRunning, uuidsFoundPending)
	}

	e.reviewedRunningMigrationsFlag = true
	return countRunnning, cancellable, nil
}

// monitorStaleMigrations checks for stale migrations, i.e. migrations that are in 'running' state
// but have not updated their liveness timestamp in past X minutes. It updates the stats
// staleMigrationMinutesStats with the maximum number of stale minutes found, and logs a warning
// for each stale migration found.
func (e *Executor) monitorStaleMigrations(ctx context.Context) error {
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	var maxStaleMinutes int64

	query, err := sqlparser.ParseAndBind(sqlSelectStaleMigrations,
		sqltypes.Int64BindVariable(staleMigrationWarningMinutes),
	)
	if err != nil {
		return err
	}
	r, err := e.execQuery(ctx, query)
	if err != nil {
		return err
	}
	for _, row := range r.Named().Rows {
		uuid := row["migration_uuid"].ToString()
		staleMinutes := row.AsInt64("stale_minutes", 0)

		onlineDDL, row, err := e.readMigration(ctx, uuid)
		if err != nil {
			return err
		}
		livenessTimestamp := row.AsString("liveness_timestamp", "")
		log.Warn("monitorStaleMigrations: stale migration found running but indicates no liveness", e.migrationLogAttrs(onlineDDL,
			slog.Int64("stale_minutes", staleMinutes),
			slog.String("liveness_timestamp", livenessTimestamp),
		)...)

		maxStaleMinutes = max(maxStaleMinutes, staleMinutes)
	}
	staleMigrationMinutesStats.Set(maxStaleMinutes)

	return nil
}

// reviewStaleMigrations marks as 'failed' migrations whose status is 'running' but which have
// shown no liveness in past X minutes. It also attempts to terminate them
func (e *Executor) reviewStaleMigrations(ctx context.Context) error {
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	query, err := sqlparser.ParseAndBind(sqlSelectStaleMigrations,
		sqltypes.Int64BindVariable(staleMigrationFailMinutes),
	)
	if err != nil {
		return err
	}
	r, err := e.execQuery(ctx, query)
	if err != nil {
		return err
	}
	for _, row := range r.Named().Rows {
		uuid := row["migration_uuid"].ToString()

		onlineDDL, _, err := e.readMigration(ctx, uuid)
		if err != nil {
			return err
		}
		log.Info("reviewStaleMigrations: stale migration found", e.migrationLogAttrs(onlineDDL)...)
		message := fmt.Sprintf("stale migration %s: found running but indicates no liveness in the past %v minutes", onlineDDL.UUID, staleMigrationFailMinutes)
		if onlineDDL.TabletAlias != e.TabletAliasString() {
			// This means another tablet started the migration, and the migration has failed due to the tablet failure (e.g. primary failover)
			if err := e.updateTabletFailure(ctx, onlineDDL.UUID); err != nil {
				return err
			}
			message = fmt.Sprintf("%s; executed by different tablet %s", message, onlineDDL.TabletAlias)
		}
		if _, err := e.terminateMigration(ctx, onlineDDL); err != nil {
			message = fmt.Sprintf("error terminating migration (%v): %v", message, err)
			e.updateMigrationMessage(ctx, onlineDDL.UUID, message)
			// Termination unconfirmed: the migration is still running, so
			// restore the ownership terminateMigration dropped — the
			// scheduler's conflict and concurrency checks consult ownership
			// alone, and run before the next review could re-adopt it.
			e.ownedRunningMigrations.Store(uuid, onlineDDL)
			continue // we still want to handle rest of migrations
		}
		if err := e.failStaleMigration(ctx, onlineDDL, message); err != nil {
			return err
		}
	}

	return nil
}

// failStaleMigration applies the terminal transition to a stale migration
// whose stream has just been stopped. It uses the failed-or-cancelled
// transition and prefers a pending cancellation's reason: a user cancellation
// whose own termination failed transiently is left running with
// cancelled_timestamp set, and this review — later in the same tick — may be
// what finally terminates it, in which case the result must be 'cancelled'
// with the user's reason. The transition also sets completed_timestamp, which
// artifact cleanup relies on. Tracking is dropped only once the transition has
// landed; until then the still-running migration stays owned so the scheduler
// keeps seeing it. Callers must hold migrationMutex.
func (e *Executor) failStaleMigration(ctx context.Context, onlineDDL *schema.OnlineDDL, staleMessage string) error {
	message := staleMessage
	if pendingCancelMessage, ok := e.vreplicationPendingCancel[onlineDDL.UUID]; ok && pendingCancelMessage != "" {
		message = pendingCancelMessage
	}
	if err := e.terminallyFailMigration(ctx, onlineDDL, errors.New(message)); err != nil {
		e.ownedRunningMigrations.Store(onlineDDL.UUID, onlineDDL)
		return err
	}
	e.forgetVReplStream(onlineDDL.UUID)
	_ = e.updateMigrationStartedTimestamp(ctx, onlineDDL.UUID)
	return nil
}

// retryTabletFailureMigrations looks for migrations failed by tablet failure (e.g. by failover)
// and retry them (put them back in the queue)
func (e *Executor) retryTabletFailureMigrations(ctx context.Context) error {
	_, err := e.retryMigrationWhere(ctx, sqlWhereTabletFailure)
	return err
}

func (e *Executor) tabletManagerClient() tmclient.TabletManagerClient {
	return tmclient.NewTabletManagerClient()
}

// vreplicationExec runs a vreplication query, and makes sure to initialize vreplication
func (e *Executor) vreplicationExec(ctx context.Context, tablet *topodatapb.Tablet, query string) (*querypb.QueryResult, error) {
	tmClient := e.tabletManagerClient()
	defer tmClient.Close()

	grpcCtx, cancel := context.WithTimeout(ctx, grpcTimeout)
	defer cancel()

	return tmClient.VReplicationExec(grpcCtx, tablet, query)
}

// reloadSchema issues a ReloadSchema on this tablet
func (e *Executor) reloadSchema(ctx context.Context) error {
	tmClient := e.tabletManagerClient()
	defer tmClient.Close()

	tablet, err := e.ts.GetTablet(ctx, e.tabletAlias)
	if err != nil {
		return err
	}

	grpcCtx, cancel := context.WithTimeout(ctx, grpcTimeout)
	defer cancel()

	return tmClient.ReloadSchema(grpcCtx, tablet.Tablet, "")
}

// deleteVReplicationEntry cleans up a _vt.vreplication entry; this function is called as part of
// migration termination and as part of artifact cleanup
func (e *Executor) deleteVReplicationEntry(ctx context.Context, uuid string) error {
	query, err := sqlparser.ParseAndBind(sqlDeleteVReplStream,
		sqltypes.StringBindVariable(e.dbName),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	tablet, err := e.ts.GetTablet(ctx, e.tabletAlias)
	if err != nil {
		return err
	}

	if _, err := e.vreplicationExec(ctx, tablet.Tablet, query); err != nil {
		return err
	}
	return nil
}

// gcArtifactTable garbage-collects a single table
func (e *Executor) gcArtifactTable(ctx context.Context, artifactTable, uuid string, t time.Time) (string, error) {
	tableExists, err := e.tableExists(ctx, artifactTable)
	if err != nil {
		return "", err
	}
	if !tableExists {
		return "", nil
	}
	// The fact we're here means the table is not needed anymore. We can throw it away.
	// We do so by renaming it into a GC table. We use the HOLD state and with a timestamp that is
	// in the past. So as we rename the table:
	// - The Online DDL executor completely loses it and has no more access to its data
	// - TableGC will find it on next iteration, see that it's been on HOLD "long enough", and will
	//   take it from there to transition it into PURGE or EVAC, or DROP, and eventually drop it.
	renameStatement, toTableName, err := schema.GenerateRenameStatementWithUUID(artifactTable, schema.HoldTableGCState, schema.OnlineDDLToGCUUID(uuid), t)
	if err != nil {
		return toTableName, err
	}
	_, err = e.execQuery(ctx, renameStatement)
	return toTableName, err
}

// gcArtifacts garbage-collects migration artifacts from completed/failed migrations
func (e *Executor) gcArtifacts(ctx context.Context) error {
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	query, err := sqlparser.ParseAndBind(sqlSelectUncollectedArtifacts,
		sqltypes.Int64BindVariable(int64(retainOnlineDDLTables.Seconds())),
	)
	if err != nil {
		return err
	}
	r, err := e.execQuery(ctx, query)
	if err != nil {
		return err
	}
	for _, row := range r.Named().Rows {
		uuid := row["migration_uuid"].ToString()
		artifacts := row["artifacts"].ToString()
		logPath := row["log_path"].ToString()

		log.Info("Executor.gcArtifacts: will GC artifacts for migration", slog.String("uuid", uuid))
		// Remove tables:
		artifactTables := textutil.SplitDelimitedList(artifacts)

		timeNow := time.Now()
		for i, artifactTable := range artifactTables {
			// We wish to generate distinct timestamp values for each table in this UUID,
			// because all tables will be renamed as _something_UUID_timestamp. Since UUID
			// is shared for multiple artifacts in this loop, we differentiate via timestamp.
			// Also, the timestamp we create is in the past, so that the table GC mechanism can
			// take it away from there on next iteration.
			log.Info("Executor.gcArtifacts: will GC artifact for migration", slog.String("uuid", uuid), slog.String("artifact_table", artifactTable))
			timestampInThePast := timeNow.Add(time.Duration(-i) * time.Second).UTC()
			toTableName, err := e.gcArtifactTable(ctx, artifactTable, uuid, timestampInThePast)
			if err == nil {
				// artifact was renamed away and is gone. There' no need to list it in `artifacts` column.
				e.clearSingleArtifact(ctx, uuid, artifactTable)
				e.requestGCChecksFunc()
			} else {
				return vterrors.Wrapf(err, "in gcArtifacts() for %s", artifactTable)
			}
			log.Info("Executor.gcArtifacts: renamed away artifact",
				slog.String("uuid", uuid),
				slog.String("artifact_table", artifactTable),
				slog.String("to_table", toTableName),
			)
		}

		// Remove logs:
		{
			// logPath is in 'hostname:/path/to/logs' format
			tokens := strings.SplitN(logPath, ":", 2)
			logPath = tokens[len(tokens)-1]
			if err := os.RemoveAll(logPath); err != nil {
				return err
			}
		}

		// while the next function only applies to 'online' strategy ALTER and REVERT, there is no
		// harm in invoking it for other migrations.
		if err := e.deleteVReplicationEntry(ctx, uuid); err != nil {
			return err
		}

		if err := e.updateMigrationTimestamp(ctx, "cleanup_timestamp", uuid); err != nil {
			return err
		}
		log.Info("Executor.gcArtifacts: done migration", slog.String("uuid", uuid))
	}

	return nil
}

// onMigrationCheckTick runs all migrations life cycle
func (e *Executor) onMigrationCheckTick() {
	// This function can be called by multiple triggers. First, there's the normal ticker.
	// Then, any time a migration completes, we set a timer to trigger this function.
	// also, any time a new INSERT arrives, we set a timer to trigger this function.
	// Some of these may be correlated. To avoid spamming of this function we:
	// - ensure the function is non-reentrant, using tickReentranceFlag
	// - clean up tickReentranceFlag 1 second after function completes; this throttles calls to
	//   this function at no more than 1/sec rate.
	if e.tickReentranceFlag.CompareAndSwap(0, 1) {
		defer time.AfterFunc(time.Second, func() { e.tickReentranceFlag.Store(0) })
	} else {
		// An instance of this function is already running
		return
	}

	if e.tabletTypeFunc() != topodatapb.TabletType_PRIMARY {
		return
	}
	if e.keyspace == "" {
		log.Error("Executor.onMigrationCheckTick(): empty keyspace")
		return
	}

	errAttrs := func(err error) []slog.Attr {
		return []slog.Attr{slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String())}
	}
	ctx := context.Background()
	if err := e.retryTabletFailureMigrations(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): retryTabletFailureMigrations failed", errAttrs(err)...)
	}
	if err := e.reviewQueuedMigrations(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): reviewQueuedMigrations failed", errAttrs(err)...)
	}
	if err := e.scheduleNextMigration(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): scheduleNextMigration failed", errAttrs(err)...)
	}
	if err := e.reviewInOrderMigrations(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): reviewInOrderMigrations failed", errAttrs(err)...)
	}
	if err := e.runNextMigration(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): runNextMigration failed", errAttrs(err)...)
	}
	if _, cancellable, err := e.reviewRunningMigrations(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): reviewRunningMigrations failed", errAttrs(err)...)
	} else if _, err := e.cancelMigrations(ctx, cancellable, false); err != nil {
		log.Error("Executor.onMigrationCheckTick(): cancelMigrations failed", errAttrs(err)...)
	}
	if err := e.monitorStaleMigrations(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): monitorStaleMigrations failed", errAttrs(err)...)
	}
	if err := e.reviewStaleMigrations(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): reviewStaleMigrations failed", errAttrs(err)...)
	}
	if err := e.gcArtifacts(ctx); err != nil {
		log.Error("Executor.onMigrationCheckTick(): gcArtifacts failed", errAttrs(err)...)
	}
}

func (e *Executor) updateMigrationStartedTimestamp(ctx context.Context, uuid string) error {
	parsed := sqlparser.BuildParsedQuery(sqlUpdateMigrationStartedTimestamp,
		":migration_uuid",
	)
	bindVars := map[string]*querypb.BindVariable{
		"migration_uuid": sqltypes.StringBindVariable(uuid),
	}
	bound, err := parsed.GenerateQuery(bindVars, nil)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, bound)
	if err != nil {
		log.Error("FAIL updateMigrationStartedTimestamp",
			slog.String("uuid", uuid),
			slog.Any("error", err),
			slog.String("error_code", vterrors.Code(err).String()),
		)
	}
	return err
}

func (e *Executor) updateMigrationTimestamp(ctx context.Context, timestampColumn string, uuid string) error {
	parsed := sqlparser.BuildParsedQuery(sqlUpdateMigrationTimestamp, timestampColumn,
		":migration_uuid",
	)
	bindVars := map[string]*querypb.BindVariable{
		"migration_uuid": sqltypes.StringBindVariable(uuid),
	}
	bound, err := parsed.GenerateQuery(bindVars, nil)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, bound)
	if err != nil {
		log.Error("FAIL updateMigrationTimestamp",
			slog.String("uuid", uuid),
			slog.String("timestamp_column", timestampColumn),
			slog.Any("error", err),
			slog.String("error_code", vterrors.Code(err).String()),
		)
	}
	return err
}

// recordShadowTableAnalysis records the result of running `ANALYZE TABLE` on the shadow table while
// preparing the cut-over. It's best effort only: a failure doesn't fail the migration.
func (e *Executor) recordShadowTableAnalysis(ctx context.Context, uuid string, analyzeErr error) {
	if analyzeErr != nil {
		_ = e.updateMigrationMessage(ctx, uuid, "failed ANALYZE shadow table")
		return
	}
	_ = e.updateMigrationTimestamp(ctx, "shadow_analyzed_timestamp", uuid)
}

func (e *Executor) updateArtifacts(ctx context.Context, uuid string, artifacts ...string) error {
	bindArtifacts := strings.Join(artifacts, ",")
	query, err := sqlparser.ParseAndBind(sqlUpdateArtifacts,
		sqltypes.StringBindVariable(bindArtifacts),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) clearSingleArtifact(ctx context.Context, uuid string, artifact string) error {
	query, err := sqlparser.ParseAndBind(sqlClearSingleArtifact,
		sqltypes.StringBindVariable(artifact),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) clearArtifacts(ctx context.Context, uuid string) error {
	query, err := sqlparser.ParseAndBind(sqlClearArtifacts,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationSpecialPlan(ctx context.Context, uuid string, specialPlan string) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateSpecialPlan,
		sqltypes.StringBindVariable(specialPlan),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationStage(ctx context.Context, uuid string, stage string, args ...any) error {
	msg := fmt.Sprintf(stage, args...)
	log.Info("updateMigrationStage", slog.String("uuid", uuid), slog.String("stage", msg))
	query, err := sqlparser.ParseAndBind(sqlUpdateStage,
		sqltypes.StringBindVariable(msg),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) incrementCutoverAttempts(ctx context.Context, uuid string) error {
	query, err := sqlparser.ParseAndBind(sqlIncrementCutoverAttempts,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

// updateMigrationTablet sets 'tablet' column to be this executor's tablet alias for given migration
func (e *Executor) updateMigrationTablet(ctx context.Context, uuid string) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateTablet,
		sqltypes.StringBindVariable(e.TabletAliasString()),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

// updateTabletFailure marks a given migration as "tablet_failed"
func (e *Executor) updateTabletFailure(ctx context.Context, uuid string) error {
	parsed := sqlparser.BuildParsedQuery(sqlUpdateTabletFailure,
		":migration_uuid",
	)
	bindVars := map[string]*querypb.BindVariable{
		"migration_uuid": sqltypes.StringBindVariable(uuid),
	}
	bound, err := parsed.GenerateQuery(bindVars, nil)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, bound)
	return err
}

func (e *Executor) updateMigrationStatusFailedOrCancelled(ctx context.Context, uuid string) error {
	log.Info("updateMigrationStatus: transitioning migration into status failed or cancelled", slog.String("uuid", uuid))
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationStatusFailedOrCancelled,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationStatus(ctx context.Context, uuid string, status schema.OnlineDDLStatus) error {
	log.Info("updateMigrationStatus: transitioning migration into status", slog.String("uuid", uuid), slog.String("status", string(status)))
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationStatus,
		sqltypes.StringBindVariable(string(status)),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	if err != nil {
		log.Error("FAIL updateMigrationStatus",
			slog.String("uuid", uuid),
			slog.String("query", query),
			slog.Any("error", err),
			slog.String("error_code", vterrors.Code(err).String()),
		)
	}
	return err
}

func (e *Executor) updateDDLAction(ctx context.Context, uuid string, actionStr string) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateDDLAction,
		sqltypes.StringBindVariable(actionStr),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationMessage(ctx context.Context, uuid string, message string) error {
	log.Info("updateMigrationMessage", slog.String("uuid", uuid), slog.String("message", message))

	maxlen := 16383
	update := func(message string) error {
		if len(message) > maxlen {
			message = message[0:maxlen]
		}
		message = strings.ToValidUTF8(message, "�")
		query, err := sqlparser.ParseAndBind(sqlUpdateMessage,
			sqltypes.StringBindVariable(message),
			sqltypes.StringBindVariable(uuid),
		)
		if err != nil {
			return err
		}
		_, err = e.execQuery(ctx, query)
		return err
	}
	err := update(message)
	if err != nil {
		// If, for some reason, we're unable to update the error message, let's write a generic message
		err = update("unable to update with original migration error message")
	}
	return err
}

func (e *Executor) updateSchemaAnalysis(ctx context.Context, uuid string,
	addedUniqueKeys, removedUniqueKeys int, removedUniqueKeyNames string,
	removedForeignKeyNames string,
	droppedNoDefaultColumnNames string, expandedColumnNames string,
	revertibleNotes []string,
) error {
	notes := strings.Join(revertibleNotes, "\n")
	query, err := sqlparser.ParseAndBind(sqlUpdateSchemaAnalysis,
		sqltypes.Int64BindVariable(int64(addedUniqueKeys)),
		sqltypes.Int64BindVariable(int64(removedUniqueKeys)),
		sqltypes.StringBindVariable(removedUniqueKeyNames),
		sqltypes.StringBindVariable(removedForeignKeyNames),
		sqltypes.StringBindVariable(droppedNoDefaultColumnNames),
		sqltypes.StringBindVariable(expandedColumnNames),
		sqltypes.StringBindVariable(notes),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMySQLTable(ctx context.Context, uuid string, tableName string) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMySQLTable,
		sqltypes.StringBindVariable(tableName),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationETASeconds(ctx context.Context, uuid string, etaSeconds int64) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationETASeconds,
		sqltypes.Int64BindVariable(etaSeconds),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationProgress(ctx context.Context, uuid string, progress float64) error {
	if progress <= 0 {
		// progress starts at 0, and can only increase.
		// A value of "0" either means "This is the actual current progress" or "No information"
		// In both cases there's nothing to update
		return nil
	}
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationProgress,
		sqltypes.Float64BindVariable(progress),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationProgressByRowsCopied(ctx context.Context, uuid string, rowsCopied int64) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationProgressByRowsCopied,
		sqltypes.Int64BindVariable(rowsCopied),
		sqltypes.Int64BindVariable(rowsCopied),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationETASecondsByProgress(ctx context.Context, uuid string) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationETASecondsByProgress,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationLastThrottled(
	ctx context.Context,
	uuid string,
	lastThrottledTime time.Time,
	throttledCompnent string,
	reasonThrottled string,
) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateLastThrottled,
		sqltypes.StringBindVariable(lastThrottledTime.Format(sqltypes.TimestampFormat)),
		sqltypes.StringBindVariable(throttledCompnent),
		sqltypes.StringBindVariable(reasonThrottled),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationTableRows(ctx context.Context, uuid string, tableRows int64) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationTableRows,
		sqltypes.Int64BindVariable(tableRows),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateRowsCopied(ctx context.Context, uuid string, rowsCopied int64) error {
	if rowsCopied <= 0 {
		// Number of rows can only be positive. Zero or negative must mean "no information" and
		// we don't update the table value.
		return nil
	}
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationRowsCopied,
		sqltypes.Int64BindVariable(rowsCopied),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationVreplicationLagSeconds(ctx context.Context, uuid string, vreplicationLagSeconds int64) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationVreplicationLagSeconds,
		sqltypes.Int64BindVariable(vreplicationLagSeconds),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateVitessLivenessIndicator(ctx context.Context, uuid string, livenessIndicator int64) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationVitessLivenessIndicator,
		sqltypes.Int64BindVariable(livenessIndicator),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationIsView(ctx context.Context, uuid string, isView bool) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationIsView,
		sqltypes.BoolBindVariable(isView),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationSetImmediateOperation(ctx context.Context, uuid string) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationSetImmediateOperation,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateMigrationReadyToComplete(ctx context.Context, uuid string, isReady bool) error {
	var queryTemplate string
	if isReady {
		queryTemplate = sqlSetMigrationReadyToComplete
	} else {
		queryTemplate = sqlClearMigrationReadyToComplete
	}
	query, err := sqlparser.ParseAndBind(queryTemplate,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	if _, err := e.execQuery(ctx, query); err != nil {
		return err
	}
	if val, ok := e.ownedRunningMigrations.Load(uuid); ok {
		if runningMigration, ok := val.(*schema.OnlineDDL); ok {
			var storeValue int64
			if isReady {
				storeValue = 1
				atomic.StoreInt64(&runningMigration.WasReadyToComplete, 1) // WasReadyToComplete is set once and never cleared
			}
			atomic.StoreInt64(&runningMigration.ReadyToComplete, storeValue)
		}
	}
	log.Info("updateMigrationReadyToComplete", slog.String("uuid", uuid), slog.Bool("ready_to_complete", isReady))

	if isReady {
		// We set progress to 100%. Remember that progress is based on table rows estimation. We can get here
		// with progress 87% or another value that is way off. But once we realize the migration is ready to complete,
		// we know row copy is fully complete _and_ that vplayer is not far behind. So it's a better DX to report 100%.
		if err = e.updateMigrationProgress(ctx, uuid, progressPctFull); err != nil {
			return err
		}
		// We also set the ETA seconds to zero because progress is 100% and the migration is ready to complete, so ETA
		// should also be zero.
		if err = e.updateMigrationETASeconds(ctx, uuid, 0); err != nil {
			return err
		}
	}
	return nil
}

func (e *Executor) updateMigrationUserThrottleRatio(ctx context.Context, uuid string, ratio float64) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateMigrationUserThrottleRatio,
		sqltypes.Float64BindVariable(ratio),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

func (e *Executor) updateInOrderCompletionPendingCount(
	ctx context.Context,
	uuid string,
	pendingCompletions uint64,
) error {
	query, err := sqlparser.ParseAndBind(sqlUpdateInOrderCompletionPendingCount,
		sqltypes.Uint64BindVariable(pendingCompletions),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return err
	}
	_, err = e.execQuery(ctx, query)
	return err
}

// retryMigrationWhere retries a migration based on a given WHERE clause
func (e *Executor) retryMigrationWhere(ctx context.Context, whereExpr string) (result *sqltypes.Result, err error) {
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()
	parsed := sqlparser.BuildParsedQuery(sqlRetryMigrationWhere, ":tablet", whereExpr)
	bindVars := map[string]*querypb.BindVariable{
		"tablet": sqltypes.StringBindVariable(e.TabletAliasString()),
	}
	bound, err := parsed.GenerateQuery(bindVars, nil)
	if err != nil {
		return nil, err
	}
	result, err = e.execQuery(ctx, bound)
	return result, err
}

// RetryMigration marks given migration for retry
func (e *Executor) RetryMigration(ctx context.Context, uuid string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	if !schema.IsOnlineDDLUUID(uuid) {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Not a valid migration ID in RETRY: %s", uuid)
	}
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	query, err := sqlparser.ParseAndBind(sqlRetryMigration,
		sqltypes.StringBindVariable(e.TabletAliasString()),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return nil, err
	}
	defer e.triggerNextCheckInterval()
	result, err = e.execQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	if result.RowsAffected > 0 {
		// Only an actual requeue gets fresh tracking: a no-op RETRY against a
		// non-terminal migration must not clear an active stream's.
		e.forgetVReplStream(uuid)
	}
	return result, nil
}

// CleanupMigration sets migration is ready for artifact cleanup. Artifacts are not immediately deleted:
// all we do is set retain_artifacts_seconds to a very small number (it's actually a negative) so that the
// next iteration of gcArtifacts() picks up the migration's artifacts and schedules them for deletion
func (e *Executor) CleanupMigration(ctx context.Context, uuid string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	if !schema.IsOnlineDDLUUID(uuid) {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Not a valid migration ID in CLEANUP: %s", uuid)
	}
	log.Info("CleanupMigration: request to cleanup migration", slog.String("uuid", uuid))
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	query, err := sqlparser.ParseAndBind(sqlUpdateReadyForCleanup,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return nil, err
	}
	rs, err := e.execQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	log.Info("CleanupMigration: migration marked as ready to clean up", slog.String("uuid", uuid))
	defer e.triggerNextCheckInterval()
	return rs, nil
}

// CleanupAllMigrations marks terminal migrations (complete/cancelled/failed) as ready for artifact
// cleanup by setting retain_artifacts_seconds to a negative value; the next gcArtifacts() run then
// schedules their artifacts for deletion. When migrationContext is non-empty only migrations whose
// migration_context matches are affected (CLEANUP CONTEXT 'ctx'). When migrationContext is empty
// all eligible migrations are affected (CLEANUP ALL).
func (e *Executor) CleanupAllMigrations(ctx context.Context, migrationContext string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	log.Info("CleanupMigration: request to cleanup all terminal migrations")
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	var rs *sqltypes.Result
	if migrationContext == "" {
		rs, err = e.execQuery(ctx, sqlUpdateReadyForCleanupAll)
	} else {
		query, bindErr := sqlparser.ParseAndBind(sqlUpdateReadyForCleanupAllByContext,
			sqltypes.StringBindVariable(migrationContext),
		)
		if bindErr != nil {
			return nil, bindErr
		}
		rs, err = e.execQuery(ctx, query)
	}
	if err != nil {
		return nil, err
	}
	log.Info("CleanupAllMigrations: migrations marked as ready to clean up", slog.Uint64("migration_count", rs.RowsAffected))
	defer e.triggerNextCheckInterval()
	return rs, nil
}

// ForceCutOverMigration markes the given migration for forced cut-over. This has two implications:
//   - No backoff for the given migration's cut-over (cut-over will be attempted at the next scheduler cycle,
//     irrespective of how many cut-over attempts have been made and when these attempts have been made).
//   - During the cut-over, Online DDL will try and temrinate all existing queries on the migrated table, and
//     transactions (killing their connections) holding a lock on the migrated table. This is likely to cause the
//     cut-over to succeed. Of course, it's not guaranteed, and it's possible that next cut-over will fail.
//     The force_cutover flag, once set, remains set, and so all future cut-over attempts will again KILL interfering
//     queries and connections.
func (e *Executor) ForceCutOverMigration(ctx context.Context, uuid string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	if !schema.IsOnlineDDLUUID(uuid) {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Not a valid migration ID in FORCE_CUTOVER: %s", uuid)
	}
	log.Info("ForceCutOverMigration: request to force cut-over migration", slog.String("uuid", uuid))
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	query, err := sqlparser.ParseAndBind(sqlUpdateForceCutOver,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return nil, err
	}
	rs, err := e.execQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	e.triggerNextCheckInterval()
	log.Info("ForceCutOverMigration: migration marked for forced cut-over", slog.String("uuid", uuid))
	return rs, nil
}

// ForceCutOverPendingMigrations sets the force_cutover flag for pending migrations. When
// migrationContext is non-empty only migrations whose migration_context matches are affected
// (FORCE_CUTOVER CONTEXT 'ctx'). When migrationContext is empty all pending migrations are
// affected (FORCE_CUTOVER ALL).
func (e *Executor) ForceCutOverPendingMigrations(ctx context.Context, migrationContext string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}

	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return result, err
	}
	log.Info("ForceCutOverPendingMigrations: iterating migrations", slog.Int("migration_count", len(pendingMigrations)))

	result = &sqltypes.Result{}
	matched := 0
	for _, pm := range pendingMigrations {
		if migrationContext != "" && migrationContext != pm.migrationContext {
			continue
		}
		matched++
		log.Info("ForceCutOverPendingMigrations: applying to migration", slog.String("uuid", pm.uuid))
		res, err := e.ForceCutOverMigration(ctx, pm.uuid)
		if err != nil {
			return result, err
		}
		result.AppendResult(res)
	}
	log.Info("ForceCutOverPendingMigrations: done iterating migrations", slog.Int("migration_count", len(pendingMigrations)), slog.Int("matched_count", matched))
	return result, nil
}

func (e *Executor) SetMigrationCutOverThreshold(ctx context.Context, uuid string, thresholdString string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	if !schema.IsOnlineDDLUUID(uuid) {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Not a valid migration ID in FORCE_CUTOVER: %s", uuid)
	}
	threshold, err := time.ParseDuration(thresholdString)
	if err != nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid cut-over threshold value: %s. Try '5s' to '30s'", thresholdString)
	}

	log.Info("SetMigrationCutOverThreshold: request to set cut-over threshold on migration", slog.String("uuid", uuid), slog.Duration("cut_over_threshold", threshold))
	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	threshold, err = safeMigrationCutOverThreshold(threshold)
	if err != nil {
		return nil, err
	}
	query, err := sqlparser.ParseAndBind(sqlUpdateCutOverThresholdSeconds,
		sqltypes.Int64BindVariable(int64(threshold.Seconds())),
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return nil, err
	}
	rs, err := e.execQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	e.triggerNextCheckInterval()
	log.Info("SetMigrationCutOverThreshold: migration cut-over threshold was set", slog.String("uuid", uuid), slog.Duration("cut_over_threshold", threshold))
	return rs, nil
}

// CompleteMigration clears the postpone_completion flag for a given migration, assuming it was set in the first place
func (e *Executor) CompleteMigration(ctx context.Context, uuid string, shardsArg string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	if !schema.IsOnlineDDLUUID(uuid) {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Not a valid migration ID in COMPLETE: %s", uuid)
	}
	if !e.matchesShards(shardsArg) {
		// Does not apply to this shard!
		return &sqltypes.Result{}, nil
	}
	log.Info("CompleteMigration: request to complete migration", slog.String("uuid", uuid))

	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	query, err := sqlparser.ParseAndBind(sqlClearPostponeCompletion,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return nil, err
	}
	defer e.triggerNextCheckInterval()
	rs, err := e.execQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	log.Info("CompleteMigration: migration marked as unpostponed", slog.String("uuid", uuid))
	return rs, nil
}

// CompletePendingMigrations completes all pending migrations for this keyspace. When
// migrationContext is non-empty only migrations whose migration_context matches are completed
// (COMPLETE CONTEXT 'ctx'). When migrationContext is empty all pending migrations are completed
// (COMPLETE ALL).
func (e *Executor) CompletePendingMigrations(ctx context.Context, migrationContext string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}

	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return result, err
	}
	log.Info("CompletePendingMigrations: iterating migrations", slog.Int("migration_count", len(pendingMigrations)))

	result = &sqltypes.Result{}
	matched := 0
	for _, pm := range pendingMigrations {
		if migrationContext != "" && migrationContext != pm.migrationContext {
			continue
		}
		matched++
		log.Info("CompletePendingMigrations: completing migration", slog.String("uuid", pm.uuid))
		res, err := e.CompleteMigration(ctx, pm.uuid, "")
		if err != nil {
			return result, err
		}
		result.AppendResult(res)
	}
	log.Info("CompletePendingMigrations: done iterating migrations", slog.Int("migration_count", len(pendingMigrations)), slog.Int("matched_count", matched))
	return result, nil
}

// PostponeCompleteMigration sets the postpone_completion flag for a given migration, assuming it was not set in the first place
func (e *Executor) PostponeCompleteMigration(ctx context.Context, uuid string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	if !schema.IsOnlineDDLUUID(uuid) {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Not a valid migration ID in POSTPONE COMPLETE: %s", uuid)
	}
	log.Info("PostponeCompleteMigration: request to postpone complete migration", slog.String("uuid", uuid))

	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	query, err := sqlparser.ParseAndBind(sqlPostponeCompletion,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return nil, err
	}
	defer e.triggerNextCheckInterval()
	rs, err := e.execQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	log.Info("PostponeCompleteMigration: migration marked as postponed", slog.String("uuid", uuid))
	return rs, nil
}

// PostponeCompletePendingMigrations sets postpone_completion for all pending migrations for this
// keyspace. When migrationContext is non-empty only migrations whose migration_context matches are
// affected (POSTPONE COMPLETE CONTEXT 'ctx'). When migrationContext is empty all pending
// migrations are affected (POSTPONE COMPLETE ALL).
func (e *Executor) PostponeCompletePendingMigrations(ctx context.Context, migrationContext string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}

	pendingMigrations, err := e.readPendingMigrations(ctx)
	if err != nil {
		return result, err
	}
	log.Info("PostponeCompletePendingMigrations: iterating migrations", slog.Int("migration_count", len(pendingMigrations)))

	result = &sqltypes.Result{}
	matched := 0
	for _, pm := range pendingMigrations {
		if migrationContext != "" && migrationContext != pm.migrationContext {
			continue
		}
		matched++
		log.Info("PostponeCompletePendingMigrations: postpone completion of migration", slog.String("uuid", pm.uuid))
		res, err := e.PostponeCompleteMigration(ctx, pm.uuid)
		if err != nil {
			return result, err
		}
		result.AppendResult(res)
	}
	log.Info("PostponeCompletePendingMigrations: done iterating migrations", slog.Int("migration_count", len(pendingMigrations)), slog.Int("matched_count", matched))
	return result, nil
}

// LaunchMigration clears the postpone_launch flag for a given migration, assuming it was set in the first place
func (e *Executor) LaunchMigration(ctx context.Context, uuid string, shardsArg string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	if !schema.IsOnlineDDLUUID(uuid) {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "Not a valid migration ID in EXECUTE: %s", uuid)
	}
	if !e.matchesShards(shardsArg) {
		// Does not apply  to this shard!
		return &sqltypes.Result{}, nil
	}
	log.Info("LaunchMigration: request to launch migration", slog.String("uuid", uuid))

	e.migrationMutex.Lock()
	defer e.migrationMutex.Unlock()

	query, err := sqlparser.ParseAndBind(sqlUpdateLaunchMigration,
		sqltypes.StringBindVariable(uuid),
	)
	if err != nil {
		return nil, err
	}
	defer e.triggerNextCheckInterval()
	rs, err := e.execQuery(ctx, query)
	if err != nil {
		return nil, err
	}
	log.Info("LaunchMigration: migration marked as unpostponed", slog.String("uuid", uuid))
	return rs, nil
}

// LaunchMigrations launches all launch-postponed queued migrations for this keyspace. When
// migrationContext is non-empty only migrations whose migration_context matches are launched
// (LAUNCH CONTEXT 'ctx'). When migrationContext is empty all postponed migrations are launched
// (LAUNCH ALL).
func (e *Executor) LaunchMigrations(ctx context.Context, migrationContext string) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}

	r, err := e.execQuery(ctx, sqlSelectQueuedMigrations)
	if err != nil {
		return result, err
	}
	rows := r.Named().Rows
	log.Info("LaunchMigrations: iterating migrations", slog.Int("migration_count", len(rows)))
	result = &sqltypes.Result{}
	for _, row := range rows {
		uuid := row["migration_uuid"].ToString()
		mc := row["migration_context"].ToString()
		if migrationContext != "" && migrationContext != mc {
			continue
		}
		log.Info("LaunchMigrations: unpostponing migration", slog.String("uuid", uuid))
		res, err := e.LaunchMigration(ctx, uuid, "")
		if err != nil {
			return result, err
		}
		result.AppendResult(res)
	}
	log.Info("LaunchMigrations: done iterating migrations", slog.Int("migration_count", len(rows)))
	return result, nil
}

func (e *Executor) submittedMigrationConflictsWithPendingMigrationInSingletonContext(
	ctx context.Context, submittedMigration, pendingOnlineDDL *schema.OnlineDDL,
) bool {
	if pendingOnlineDDL.MigrationContext == submittedMigration.MigrationContext {
		// same migration context. this is obviously allowed
		return false
	}
	// Let's see if the pending migration is a revert:
	if _, err := pendingOnlineDDL.GetRevertUUID(e.env.Environment().Parser()); err != nil {
		// Not a revert. So the pending migration definitely conflicts with our migration.
		return true
	}

	// The pending migration is a revert
	if !pendingOnlineDDL.StrategySetting().IsSingletonContext() {
		// Aha! So, our "conflict" is with a REVERT migration, which does _not_ have a -singleton-context
		// flag. Because we want to allow REVERT migrations to run as concurrently as possible, we allow this scenario.
		return false
	}
	return true
}

// submitCallbackIfNonConflicting is called internally by SubmitMigration, and is given a callback to execute
// if the given migration does not conflict any terms. Specifically, this function looks for singleton or
// singleton-context conflicts.
// The call back can be an insertion of a new migration, or a retry of an existing migration, or whatnot.
func (e *Executor) submitCallbackIfNonConflicting(
	ctx context.Context,
	onlineDDL *schema.OnlineDDL,
	callback func() (*sqltypes.Result, error),
) (
	result *sqltypes.Result, err error,
) {
	if !onlineDDL.StrategySetting().IsSingleton() && !onlineDDL.StrategySetting().IsSingletonContext() && !onlineDDL.StrategySetting().IsSingletonTable() {
		// not a singleton. No conflict
		return callback()
	}
	// This is either singleton or singleton-context

	// This entire next logic is wrapped in an anonymous func just to get the migrationMutex released
	// before calling the callback function. Reason is: the callback function itself may need to acquire
	// the mutex. And specifically, one of the callback functions used is e.RetryMigration(), which does
	// lock the mutex...
	err = func() error {
		e.migrationMutex.Lock()
		defer e.migrationMutex.Unlock()

		rs, err := e.execQuery(ctx, sqlSelectPendingMigrations)
		if err != nil {
			return err
		}
		rows := rs.Named().Rows

		switch {
		case onlineDDL.StrategySetting().IsSingleton():
			// We will reject this migration if there's any pending migration
			if len(rows) > 0 {
				samplePendingUUID := rows[0]["migration_uuid"].ToString()
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "singleton migration rejected: found pending migrations [sample: %s]", samplePendingUUID)
			}
		case onlineDDL.StrategySetting().IsSingletonContext():
			// We will reject this migration if there's any pending migration within a different context
			for _, row := range rows {
				migrationContext := row["migration_context"].ToString()
				if onlineDDL.MigrationContext == migrationContext {
					// obviously no conflict here. We can skip the next checks, which are more expensive
					// as they require reading each migration separately.
					continue
				}
				pendingUUID := row["migration_uuid"].ToString()
				pendingOnlineDDL, _, err := e.readMigration(ctx, pendingUUID)
				if err != nil {
					return vterrors.Wrapf(err, "validateSingleton() migration: %s", pendingUUID)
				}
				if e.submittedMigrationConflictsWithPendingMigrationInSingletonContext(ctx, onlineDDL, pendingOnlineDDL) {
					return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "singleton-context migration rejected: found pending migration: %s in different context: %s", pendingUUID, pendingOnlineDDL.MigrationContext)
				}
				// no conflict? continue looking for other pending migrations
			}
		case onlineDDL.StrategySetting().IsSingletonTable():
			// We will reject this migration if there's any pending migration for the same table
			for _, row := range rows {
				pendingTableName := row["mysql_table"].ToString()
				if onlineDDL.Table == pendingTableName {
					pendingUUID := row["migration_uuid"].ToString()
					return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "singleton-table migration rejected: found pending migration: %s for the same table: %s", pendingUUID, onlineDDL.Table)
				}
			}
		}
		return nil
	}()
	if err != nil {
		return nil, err
	}
	// OK to go!
	return callback()
}

// SubmitMigration inserts a new migration request
func (e *Executor) SubmitMigration(
	ctx context.Context,
	stmt sqlparser.Statement,
) (*sqltypes.Result, error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}

	log.Info("SubmitMigration: request to submit migration with statement", slog.String("query", fmt.Sprintf("%0.50s...", sqlparser.CanonicalString(stmt))))
	if ddlStmt, ok := stmt.(sqlparser.DDLStatement); ok {
		// This validation should have taken place on submission. However, the query may have mutated
		// during transfer, and this validation is here to catch any malformed mutation.
		if !ddlStmt.IsFullyParsed() {
			return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "error parsing statement")
		}
	}

	onlineDDL, err := schema.OnlineDDLFromCommentedStatement(stmt)
	if err != nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "Error submitting migration %s: %v", sqlparser.String(stmt), err)
	}

	// The logic below has multiple steps. We hence protect the rest of the code with a mutex, only used by this function.
	e.submitMutex.Lock()
	defer e.submitMutex.Unlock()

	// Is there already a migration by this same UUID?
	storedMigration, _, err := e.readMigration(ctx, onlineDDL.UUID)
	if err != nil && err != ErrMigrationNotFound {
		return nil, vterrors.Wrapf(err, "while checking whether migration %s exists", onlineDDL.UUID)
	}
	if storedMigration != nil {
		log.Info("SubmitMigration: migration already exists", e.migrationLogAttrs(onlineDDL, slog.String("migration_context", storedMigration.MigrationContext))...)
		// A migration already exists with the same UUID. This is fine, we allow re-submitting migrations
		// with the same UUID, as we provide idempotency.
		// So we will _mostly_ ignore the request: we will not submit a new migration. However, we will do
		// these things:

		// 1. Check that the requested submitted migration matches the existing one's migration-context, otherwise
		//    this doesn't seem right, not the idempotency we were looking for
		if storedMigration.MigrationContext != onlineDDL.MigrationContext {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "migration rejected: found migration %s with different context: %s than submitted migration's context: %s", onlineDDL.UUID, storedMigration.MigrationContext, onlineDDL.MigrationContext)
		}
		// 2. Possibly, the existing migration is in 'failed' or 'cancelled' state, in which case this
		//    resubmission should retry the migration.
		return e.submitCallbackIfNonConflicting(
			ctx, onlineDDL,
			func() (*sqltypes.Result, error) { return e.RetryMigration(ctx, onlineDDL.UUID) },
		)
	}

	// OK, this is a new UUID

	_, actionStr, err := onlineDDL.GetActionStr(e.env.Environment().Parser())
	if err != nil {
		return nil, err
	}
	log.Info("SubmitMigration: request to submit migration", e.migrationLogAttrs(onlineDDL,
		slog.String("ddl_action", actionStr),
		slog.String("ddl_strategy", string(onlineDDL.Strategy)),
	)...)

	revertedUUID, _ := onlineDDL.GetRevertUUID(e.env.Environment().Parser()) // Empty value if the migration is not actually a REVERT. Safe to ignore error.
	retainArtifactsSeconds := int64(retainOnlineDDLTables.Seconds())
	if retainArtifacts, _ := onlineDDL.StrategySetting().RetainArtifactsDuration(); retainArtifacts != 0 {
		// Explicit retention indicated by `--retain-artifact` DDL strategy flag for this migration. Override!
		retainArtifactsSeconds = int64(retainArtifacts.Seconds())
	}
	cutoverThreshold, err := onlineDDL.StrategySetting().CutOverThreshold()
	if err != nil {
		return nil, vterrors.Wrapf(err, "parsing cut-over threshold in migration %v", onlineDDL.UUID)
	}
	cutoverThreshold, err = safeMigrationCutOverThreshold(cutoverThreshold)
	if err != nil {
		return nil, vterrors.Wrapf(err, "validating cut-over threshold in migration %v", onlineDDL.UUID)
	}
	_, allowConcurrentMigration := e.allowConcurrentMigration(onlineDDL)
	submitQuery, err := sqlparser.ParseAndBind(sqlInsertMigration,
		sqltypes.StringBindVariable(onlineDDL.UUID),
		sqltypes.StringBindVariable(e.keyspace),
		sqltypes.StringBindVariable(e.shard),
		sqltypes.StringBindVariable(e.dbName),
		sqltypes.StringBindVariable(onlineDDL.Table),
		sqltypes.StringBindVariable(onlineDDL.SQL),
		sqltypes.StringBindVariable(string(onlineDDL.Strategy)),
		sqltypes.StringBindVariable(onlineDDL.Options),
		sqltypes.StringBindVariable(actionStr),
		sqltypes.StringBindVariable(onlineDDL.MigrationContext),
		sqltypes.StringBindVariable(string(schema.OnlineDDLStatusQueued)),
		sqltypes.StringBindVariable(e.TabletAliasString()),
		sqltypes.Int64BindVariable(retainArtifactsSeconds),
		sqltypes.Int64BindVariable(int64(cutoverThreshold.Seconds())),
		sqltypes.BoolBindVariable(onlineDDL.StrategySetting().IsPostponeLaunch()),
		sqltypes.BoolBindVariable(onlineDDL.StrategySetting().IsPostponeCompletion()),
		sqltypes.BoolBindVariable(allowConcurrentMigration),
		sqltypes.StringBindVariable(revertedUUID),
		sqltypes.BoolBindVariable(onlineDDL.IsView(e.env.Environment().Parser())),
	)
	if err != nil {
		return nil, err
	}
	result, err := e.submitCallbackIfNonConflicting(
		ctx, onlineDDL,
		func() (*sqltypes.Result, error) { return e.execQuery(ctx, submitQuery) },
	)
	if err != nil {
		return nil, vterrors.Wrapf(err, "submitting migration %v", onlineDDL.UUID)
	}
	log.Info("SubmitMigration: migration submitted", e.migrationLogAttrs(onlineDDL)...)

	defer e.triggerNextCheckInterval()

	return result, nil
}

// ShowMigrations shows migrations, optionally filtered by a condition
func (e *Executor) ShowMigrations(ctx context.Context, show *sqlparser.Show) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	showBasic, ok := show.Internal.(*sqlparser.ShowBasic)
	if !ok {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] ShowMigrations expects a ShowBasic statement. Got: %s", sqlparser.String(show))
	}
	if showBasic.Command != sqlparser.VitessMigrations {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] ShowMigrations expects a VitessMigrations command, got %+v. Statement: %s", showBasic.Command, sqlparser.String(show))
	}
	whereExpr := ""
	if showBasic.Filter != nil {
		if showBasic.Filter.Filter != nil {
			whereExpr = " where " + sqlparser.String(showBasic.Filter.Filter)
		} else if showBasic.Filter.Like != "" {
			lit := sqlparser.String(sqlparser.NewStrLiteral(showBasic.Filter.Like))
			whereExpr = fmt.Sprintf(" where migration_uuid LIKE %s OR migration_context LIKE %s OR migration_status LIKE %s", lit, lit, lit)
		}
	}
	query := sqlparser.BuildParsedQuery(sqlShowMigrationsWhere, whereExpr).Query
	return e.execQuery(ctx, query)
}

// ShowMigrationLogs reads the migration log for a given migration
func (e *Executor) ShowMigrationLogs(ctx context.Context, stmt *sqlparser.ShowMigrationLogs) (result *sqltypes.Result, err error) {
	if e.isOpen.Load() == 0 {
		return nil, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, schema.ErrOnlineDDLDisabled.Error())
	}
	_, row, err := e.readMigration(ctx, stmt.UUID)
	if err != nil {
		return nil, err
	}
	logFile := row["log_file"].ToString()
	if logFile == "" {
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "No log file for migration %v", stmt.UUID)
	}
	content, err := os.ReadFile(logFile)
	if err != nil {
		return nil, err
	}

	result = &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name: "migration_log",
				Type: sqltypes.VarChar,
			},
		},
		Rows: [][]sqltypes.Value{},
	}
	result.Rows = append(result.Rows, []sqltypes.Value{
		sqltypes.NewVarChar(string(content)),
	})
	return result, nil
}

// onSchemaMigrationStatus is called when a status is set/changed for a running migration
func (e *Executor) onSchemaMigrationStatus(ctx context.Context,
	uuid string, status schema.OnlineDDLStatus, dryRun bool, progressPct float64, etaSeconds int64, rowsCopied int64, hint string,
) (err error) {
	if dryRun && status != schema.OnlineDDLStatusFailed {
		// We don't consider dry-run reports unless there's a failure
		return nil
	}
	switch status {
	case schema.OnlineDDLStatusReady:
		{
			err = e.updateMigrationTimestamp(ctx, "ready_timestamp", uuid)
		}
	case schema.OnlineDDLStatusRunning:
		{
			_ = e.updateMigrationStartedTimestamp(ctx, uuid)
			err = e.updateMigrationTimestamp(ctx, "liveness_timestamp", uuid)
			startedMigrations.Add(1)
		}
	case schema.OnlineDDLStatusComplete:
		{
			progressPct = progressPctFull
			_ = e.updateMigrationStartedTimestamp(ctx, uuid)
			err = e.updateMigrationTimestamp(ctx, "completed_timestamp", uuid)
			successfulMigrations.Add(1)
		}
	case schema.OnlineDDLStatusFailed:
		{
			_ = e.updateMigrationStartedTimestamp(ctx, uuid)
			err = e.updateMigrationTimestamp(ctx, "completed_timestamp", uuid)
			failedMigrations.Add(1)
		}
	}
	if err != nil {
		return err
	}
	if err = e.updateMigrationStatus(ctx, uuid, status); err != nil {
		return err
	}
	if err = e.updateMigrationProgress(ctx, uuid, progressPct); err != nil {
		return err
	}
	if err = e.updateMigrationETASeconds(ctx, uuid, etaSeconds); err != nil {
		return err
	}
	if err := e.updateRowsCopied(ctx, uuid, rowsCopied); err != nil {
		return err
	}
	if hint == readyToCompleteHint {
		if err := e.updateMigrationReadyToComplete(ctx, uuid, true); err != nil {
			return err
		}
	}
	if !dryRun {
		switch status {
		case schema.OnlineDDLStatusComplete, schema.OnlineDDLStatusFailed:
			e.triggerNextCheckInterval()
		}
	}

	return nil
}

// checkOnPreparedPool checks if there are any cross-shard prepared transactions on the given table
func (e *Executor) checkOnPreparedPool(ctx context.Context, table string, waitTime time.Duration) error {
	if e.isPreparedPoolEmpty(table) {
		return nil
	}

	select {
	case <-ctx.Done():
		// Return context error if context is done
		return ctx.Err()
	case <-time.After(waitTime):
		if e.isPreparedPoolEmpty(table) {
			return nil
		}
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot force cut-over on non-empty prepared pool for table: %s", table)
	}
}
