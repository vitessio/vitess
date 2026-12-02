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

package tabletmanager

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/bufferpool"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	vttimepb "vitess.io/vitess/go/vt/proto/vttime"
)

const (
	// bufferPoolDumpTimeout bounds the dump of the whole buffer pool.
	bufferPoolDumpTimeout = 5 * time.Minute
	// bufferPoolDumpPoll is how often the dump status is read.
	bufferPoolDumpPoll = 100 * time.Millisecond
	// bufferPoolChunkSize is the most bytes of the page file in one message.
	bufferPoolChunkSize = 1 << 20
	// bufferPoolTablespacesPerMessage is the most tablespaces in one message.
	bufferPoolTablespacesPerMessage = 1000
	// bufferPoolFetchTimeout bounds the fetch of the primary's page list, its
	// stream included: a stream that hangs would hold the primary's dump slot.
	bufferPoolFetchTimeout = 15 * time.Minute
	// bufferPoolDefaultLoadTimeout bounds the load when the request sets no timeout.
	bufferPoolDefaultLoadTimeout = time.Hour
	// bufferPoolIncomingSuffix names the fetched page list, next to the dump
	// file, until it replaces that file.
	bufferPoolIncomingSuffix = ".vtincoming"
	// bufferPoolReceiverPoll is how often the replication receiver's state is
	// read while the restart waits for it to run.
	bufferPoolReceiverPoll = 100 * time.Millisecond
	// bufferPoolAckerDropPoll is how often the primary's semi-sync replicas
	// are counted while the drain waits for the count to fall.
	bufferPoolAckerDropPoll = 250 * time.Millisecond

	bufferPoolDumpAtShutdownQuery = "select @@global.innodb_buffer_pool_dump_at_shutdown"
	bufferPoolLoadAtStartupQuery  = "select @@global.innodb_buffer_pool_load_at_startup"
	bufferPoolDumpAtShutdownOff   = "set global innodb_buffer_pool_dump_at_shutdown = off"
	bufferPoolDumpAtShutdownOn    = "set global innodb_buffer_pool_dump_at_shutdown = on"
	bufferPoolLoadNow             = "set global innodb_buffer_pool_load_now = on"
	// bufferPoolProbeQuery asks whether mysqld still answers.
	bufferPoolProbeQuery = "select 1"
)

// The waits of a buffer pool restart. They are variables so that tests can
// shorten them.
var (
	// bufferPoolShardLockWait bounds the wait for the shard lock, and then for
	// tm.lock, before the drain and in each attempt of the return.
	bufferPoolShardLockWait = time.Minute
	// bufferPoolAckerDropWait bounds the wait, after the drain of an acker,
	// for the primary to count one semi-sync replica fewer.
	bufferPoolAckerDropWait = 30 * time.Second
	// bufferPoolShutdownMargin is how much longer than its own timeout the
	// shutdown of mysqld may take.
	bufferPoolShutdownMargin = time.Minute
	// bufferPoolProbeTimeout bounds the query that asks whether mysqld still
	// answers after a failed shutdown.
	bufferPoolProbeTimeout = 5 * time.Second
	// bufferPoolStartTimeout bounds the start of mysqld.
	bufferPoolStartTimeout = 10 * time.Minute
	// bufferPoolLoadPoll is how often the load status is read.
	bufferPoolLoadPoll = time.Second
	// bufferPoolReturnLockWait bounds the attempts to take the shard lock and
	// tm.lock after the load. Others can hold them then, since the job does
	// not.
	bufferPoolReturnLockWait = 10 * time.Minute
	// bufferPoolLockRetryDelay is the pause between two of those attempts.
	bufferPoolLockRetryDelay = time.Second
	// bufferPoolReceiverWait bounds the wait for the replication receiver to
	// run after the restart.
	bufferPoolReceiverWait = 30 * time.Second
)

// bufferPoolLoad is a buffer pool warm-up or self-restart job.
type bufferPoolLoad struct {
	phase tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_Phase
	// err is why the job failed.
	err error
	// startedAt is when the job started, and finishedAt when it became COMPLETE
	// or FAILED, or zero until then.
	startedAt, finishedAt time.Time
}

// LoadBufferPoolPagesFromPrimary checks that this REPLICA can warm its buffer
// pool from the shard primary's page list, starts the warm-up job, and returns.
// GetBufferPoolPageLoadStatus reports the job's progress.
func (tm *TabletManager) LoadBufferPoolPagesFromPrimary(
	ctx context.Context,
	req *tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest,
) (*tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse, error) {
	primary, err := tm.bufferPoolJobPreconditions(ctx, topodatapb.TabletType_REPLICA)
	if err != nil {
		return nil, err
	}
	stopTimeout := shutdownTimeout(logutil.NewConsoleLogger(), req.MysqlShutdownTimeout)
	loadTimeout := bufferPoolLoadTimeout(req.LoadTimeout)
	fetching := tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING
	err = tm.startBufferPoolJob(fetching, func(ctx context.Context) error {
		return tm.runBufferPoolWarmUp(ctx, primary, stopTimeout, loadTimeout)
	})
	if err != nil {
		return nil, err
	}
	return &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse{}, nil
}

// RestartWithBufferPoolPrewarm checks that this REPLICA or RDONLY can restart,
// starts the job, and returns. The job restarts mysqld with
// innodb_buffer_pool_dump_pct at 100 and dump_at_shutdown on, so the shutdown
// dumps every page and the startup loads them, and the tablet stays DRAINED
// until the load ends. GetBufferPoolPageLoadStatus reports the job's progress.
func (tm *TabletManager) RestartWithBufferPoolPrewarm(
	ctx context.Context,
	req *tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest,
) (*tabletmanagerdatapb.RestartWithBufferPoolPrewarmResponse, error) {
	allowed := []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}
	if _, err := tm.bufferPoolJobPreconditions(ctx, allowed...); err != nil {
		return nil, err
	}
	restart := bufferPoolRestart{
		allowed: allowed,
		prepare: func(ctx context.Context) (func(context.Context) error, error) {
			return bufferpool.PrepareFullDumpAtShutdown(ctx, tm.MysqlDaemon)
		},
		stopTimeout: shutdownTimeout(logutil.NewConsoleLogger(), req.MysqlShutdownTimeout),
		loadTimeout: bufferPoolLoadTimeout(req.LoadTimeout),
	}
	restarting := tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING
	err := tm.startBufferPoolJob(restarting, func(ctx context.Context) error {
		return tm.restartForBufferPoolLoad(ctx, restart)
	})
	if err != nil {
		return nil, err
	}
	return &tabletmanagerdatapb.RestartWithBufferPoolPrewarmResponse{}, nil
}

// bufferPoolJobPreconditions refuses a buffer pool job with FAILED_PRECONDITION
// unless this tablet's type is one of allowed, vttablet manages its mysqld, no
// backup or deferred replication initialization is pending, and draining this
// tablet leaves the shard primary enough semi-sync ackers. It returns the shard
// primary. A restore needs no check: a restoring tablet's type is RESTORE,
// which no job allows.
func (tm *TabletManager) bufferPoolJobPreconditions(
	ctx context.Context, allowed ...topodatapb.TabletType,
) (*topo.TabletInfo, error) {
	tablet := tm.Tablet()
	if err := checkBufferPoolType(tablet.Type, allowed); err != nil {
		return nil, err
	}
	if tm.Cnf == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a buffer pool job needs a my.cnf, and this tablet has none")
	}
	if mysqlctl.DisableActiveReparents {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a buffer pool job cannot run on an unmanaged tablet")
	}
	tm.mutex.Lock()
	backup := tm._isBackupRunning
	tm.mutex.Unlock()
	if backup {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a backup is running on this tablet")
	}
	if tm.tmState.replicationInitPending() {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a deferred replication initialization is pending on this tablet")
	}
	primary, _, err := tm.checkBufferPoolPrimary(ctx, tablet, nil)
	return primary, err
}

// checkBufferPoolType refuses with FAILED_PRECONDITION a tablet type that is
// not one of allowed.
func checkBufferPoolType(tabletType topodatapb.TabletType, allowed []topodatapb.TabletType) error {
	if slices.Contains(allowed, tabletType) {
		return nil
	}
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
		"tablet type %v cannot run a buffer pool job, only %v can", tabletType, allowed)
}

// checkBufferPoolPrimary returns the primary of tablet's shard after checking
// that it is not tablet, that it is source when source is set, and that
// draining tablet leaves it enough semi-sync ackers. It also returns what
// checkSemiSyncAckers does.
func (tm *TabletManager) checkBufferPoolPrimary(
	ctx context.Context, tablet *topodatapb.Tablet, source *topodatapb.TabletAlias,
) (*topo.TabletInfo, uint32, error) {
	// A job's context has no deadline, so bound the reads and the call to the primary.
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	primary, err := tm.bufferPoolShardPrimary(ctx, tablet, source)
	if err != nil {
		return nil, 0, err
	}
	clients, err := tm.checkSemiSyncAckers(ctx, primary.Tablet)
	if err != nil {
		return nil, 0, err
	}
	return primary, clients, nil
}

// bufferPoolShardPrimary returns the primary of tablet's shard, and refuses
// with FAILED_PRECONDITION when the shard has none, tablet is the primary, or
// source is set and is not the primary.
func (tm *TabletManager) bufferPoolShardPrimary(
	ctx context.Context, tablet *topodatapb.Tablet, source *topodatapb.TabletAlias,
) (*topo.TabletInfo, error) {
	shard, err := tm.TopoServer.GetShard(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		return nil, vterrors.Wrapf(err, "reading shard %v/%v", tablet.Keyspace, tablet.Shard)
	}
	if !shard.HasPrimary() {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"shard %v/%v has no primary", tablet.Keyspace, tablet.Shard)
	}
	if topoproto.TabletAliasEqual(shard.PrimaryAlias, tablet.Alias) {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"this tablet is the shard primary")
	}
	// Compared before the read, so a new primary whose record is missing is
	// still reported as a change.
	if source != nil && !topoproto.TabletAliasEqual(shard.PrimaryAlias, source) {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"the shard primary changed from %v to %v", topoproto.TabletAliasString(source),
			topoproto.TabletAliasString(shard.PrimaryAlias))
	}
	primary, err := tm.TopoServer.GetTablet(ctx, shard.PrimaryAlias)
	if err != nil {
		return nil, vterrors.Wrapf(err, "reading shard primary %v",
			topoproto.TabletAliasString(shard.PrimaryAlias))
	}
	return primary, nil
}

// checkSemiSyncAckers refuses with FAILED_PRECONDITION when this tablet acks
// semi-sync writes and the primary would have too few other ackers while this
// tablet is drained: Vitess's MySQL configuration waits for acks without a
// timeout, so every write on the primary would block for that long. It also
// refuses when it cannot read whether this tablet acks. ctx bounds the call to
// the primary.
//
// When this tablet acks and the primary waits for acks, it returns the number
// of semi-sync replicas that the primary counts, this tablet among them, so at
// least 1. Otherwise it returns 0.
func (tm *TabletManager) checkSemiSyncAckers(
	ctx context.Context, primary *topodatapb.Tablet,
) (uint32, error) {
	// Not SemiSyncEnabled, which reports a state it cannot read as off: the
	// check would then pass an acker. An unreadable state refuses instead.
	_, acks, err := tm.MysqlDaemon.ReadSemiSyncEnabled(ctx)
	if err != nil {
		return 0, vterrors.Wrap(err, "reading whether this tablet acks semi-sync writes")
	}
	if !acks {
		return 0, nil
	}
	alias := topoproto.TabletAliasString(primary.Alias)
	status, err := tm.tmc.FullStatus(ctx, primary)
	if err != nil {
		return 0, vterrors.Wrapf(err, "reading the semi-sync state of primary %v", alias)
	}
	if !status.SemiSyncPrimaryEnabled {
		return 0, nil
	}
	// This tablet is one of the clients while it is connected. When it is not,
	// the count is lower and the check refuses sooner.
	others := int64(status.SemiSyncPrimaryClients) - 1
	if others < int64(status.SemiSyncWaitForReplicaCount) {
		return 0, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"primary %v has %d semi-sync replicas connected and waits for %d of them "+
				"to ack: draining this tablet would block its writes",
			alias, status.SemiSyncPrimaryClients, status.SemiSyncWaitForReplicaCount)
	}
	return status.SemiSyncPrimaryClients, nil
}

// startBufferPoolJob starts a buffer pool job in phase first. The job runs run
// on the tablet manager's context rather than the RPC's, and ends COMPLETE when
// run returns nil, or FAILED with its error. It refuses with
// FAILED_PRECONDITION while another job or a backup runs. The checks and the
// start happen under one hold of tm.mutex, which a backup takes to begin, so a
// job and a backup cannot both start.
func (tm *TabletManager) startBufferPoolJob(
	first tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_Phase,
	run func(ctx context.Context) error,
) error {
	switch first {
	case tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING:
	default:
		return vterrors.VT13001("a buffer pool job cannot start in phase " + first.String())
	}
	tm.mutex.Lock()
	defer tm.mutex.Unlock()
	if tm.bufferPoolJobActiveLocked() {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a buffer pool job is already running on this tablet")
	}
	if tm._isBackupRunning {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a backup is running on this tablet")
	}
	tm._bufferPoolLoad = &bufferPoolLoad{phase: first, startedAt: time.Now()}
	// The tablet manager owns the job, which ends when run returns: run bounds
	// its steps, and tm.BatchCtx ends when the tablet manager does.
	go func() {
		if err := run(tm.BatchCtx); err != nil {
			log.Error("Buffer pool job failed", slog.Any("error", err))
			failed := tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FAILED
			tm.setBufferPoolPhase(failed, err)
			return
		}
		log.Info("Buffer pool job completed")
		tm.setBufferPoolPhase(tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_COMPLETE, nil)
	}()
	return nil
}

// bufferPoolJobActiveLocked reports whether a buffer pool job is running. The
// caller holds tm.mutex.
func (tm *TabletManager) bufferPoolJobActiveLocked() bool {
	if tm._bufferPoolLoad == nil {
		return false
	}
	switch tm._bufferPoolLoad.phase {
	case tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_LOADING:
		return true
	}
	return false
}

// refuseDuringBufferPoolJob refuses with FAILED_PRECONDITION while a buffer
// pool job runs, for a restore or a SendBufferPoolPages dump, which the job
// excludes.
func (tm *TabletManager) refuseDuringBufferPoolJob() error {
	tm.mutex.Lock()
	defer tm.mutex.Unlock()
	return tm.refuseDuringBufferPoolJobLocked()
}

// refuseDuringBufferPoolJobLocked is refuseDuringBufferPoolJob for a caller
// that holds tm.mutex, such as beginBackup.
func (tm *TabletManager) refuseDuringBufferPoolJobLocked() error {
	if !tm.bufferPoolJobActiveLocked() {
		return nil
	}
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
		"a buffer pool job is running on tablet: %v", topoproto.TabletAliasString(tm.tabletAlias))
}

// setBufferPoolPhase moves the current job to phase, with err, and stamps the
// job's end when phase is COMPLETE or FAILED.
func (tm *TabletManager) setBufferPoolPhase(
	phase tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_Phase, err error,
) {
	tm.mutex.Lock()
	defer tm.mutex.Unlock()
	job := tm._bufferPoolLoad
	if job == nil {
		// Only a job sets its phase, and nothing removes a job.
		log.Error("A buffer pool phase was set without a job", slog.Any("phase", phase))
		return
	}
	job.phase, job.err = phase, err
	switch phase {
	case tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_COMPLETE,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FAILED:
		job.finishedAt = time.Now()
	}
}

// runBufferPoolWarmUp is the warm-up job: it fetches the primary's page list,
// then restarts mysqld to load it. stopTimeout bounds the shutdown of mysqld
// and loadTimeout the load. No fetched file is left behind on any path.
func (tm *TabletManager) runBufferPoolWarmUp(
	ctx context.Context, primary *topo.TabletInfo, stopTimeout, loadTimeout time.Duration,
) (err error) {
	// On error the fetch removes its file itself.
	tmpPath, path, err := tm.fetchBufferPoolPages(ctx, primary.Tablet)
	if err != nil {
		return err
	}
	// Once the prepare step moved the file over the dump file, none is left.
	defer func() {
		removeErr := os.Remove(tmpPath)
		if removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
			err = joinBufferPoolErrors(err, vterrors.Wrapf(removeErr, "removing %q", tmpPath))
		}
	}()
	return tm.restartForBufferPoolLoad(ctx, bufferPoolRestart{
		allowed:     []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
		source:      primary.Alias,
		prepare:     tm.bufferPoolWarmUpPrepare(tmpPath, path),
		stopTimeout: stopTimeout,
		loadTimeout: loadTimeout,
	})
}

// bufferPoolWarmUpPrepare returns the warm-up's prepare step. It turns off
// innodb_buffer_pool_dump_at_shutdown, so the shutdown does not overwrite the
// fetched list, then moves the list at tmpPath over the dump file at path. Its
// undo turns the variable back on if it was on.
func (tm *TabletManager) bufferPoolWarmUpPrepare(
	tmpPath, path string,
) func(context.Context) (func(context.Context) error, error) {
	return func(ctx context.Context) (func(context.Context) error, error) {
		dumpAtShutdown, err := tm.readBufferPoolSwitch(ctx, bufferPoolDumpAtShutdownQuery)
		if err != nil {
			return nil, err
		}
		undo := func(ctx context.Context) error {
			if !dumpAtShutdown {
				return nil
			}
			err := tm.MysqlDaemon.ExecuteSuperQuery(ctx, bufferPoolDumpAtShutdownOn)
			return vterrors.Wrap(err, "turning innodb_buffer_pool_dump_at_shutdown back on")
		}
		// A set that fails may still have taken effect, so it is undone too.
		if err := tm.MysqlDaemon.ExecuteSuperQuery(ctx, bufferPoolDumpAtShutdownOff); err != nil {
			err = vterrors.Wrap(err, "turning off innodb_buffer_pool_dump_at_shutdown")
			return nil, joinBufferPoolErrors(err, runBufferPoolUndo(ctx, undo))
		}
		if err := os.Rename(tmpPath, path); err != nil {
			err = vterrors.Wrapf(err, "moving %q over %q", tmpPath, path)
			return nil, joinBufferPoolErrors(err, runBufferPoolUndo(ctx, undo))
		}
		return undo, nil
	}
}

// readBufferPoolSwitch runs query, which selects one boolean variable.
func (tm *TabletManager) readBufferPoolSwitch(ctx context.Context, query string) (bool, error) {
	res, err := tm.MysqlDaemon.FetchSuperQuery(ctx, query)
	if err != nil {
		return false, vterrors.Wrapf(err, "running %q", query)
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
		return false, vterrors.VT13001("unexpected result shape for " + query)
	}
	on, err := res.Rows[0][0].ToBool()
	if err != nil {
		return false, vterrors.Wrapf(err, "reading the result of %q", query)
	}
	return on, nil
}

// runBufferPoolUndo runs undo on a context that the job's end does not cancel.
func runBufferPoolUndo(ctx context.Context, undo func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), topo.RemoteOperationTimeout)
	defer cancel()
	return vterrors.Wrap(undo(ctx), "undoing the preparation of the restart")
}

// joinBufferPoolErrors combines the errors that are set. Unlike errors.Join,
// it keeps a lone error as it is, and several get the most important of their
// codes, so the job's error keeps its code.
func joinBufferPoolErrors(errs ...error) error {
	set := make([]error, 0, len(errs))
	for _, err := range errs {
		if err != nil {
			set = append(set, err)
		}
	}
	return vterrors.Aggregate(set)
}

// bufferPoolRestart says how a job restarts mysqld; the warm-up and the self-restart
// differ only in these fields.
type bufferPoolRestart struct {
	allowed []topodatapb.TabletType
	// source, when set, must still be the shard primary at the re-check (the warm-up's
	// list came from it).
	source *topodatapb.TabletAlias
	// prepare runs after the drain and before the shutdown. It undoes its own partial
	// work on error, and returns an undo for a later failure before the shutdown.
	prepare     func(ctx context.Context) (undo func(ctx context.Context) error, err error)
	stopTimeout time.Duration
	loadTimeout time.Duration
}

// bufferPoolDrain is what the return to serving restores.
type bufferPoolDrain struct {
	origType       topodatapb.TabletType
	wasReplicating bool
}

// restartForBufferPoolLoad drains this tablet under the shard lock and
// tm.lock, restarts its mysqld, waits for the buffer pool load while still
// DRAINED but without tm.lock, and returns the tablet to its type. A failure
// before the shutdown, or after mysqld is back, returns the tablet to its
// type; one that may leave mysqld down leaves it DRAINED.
//
// ctx is the job's. Until the shutdown, the steps' contexts derive from it,
// so a vttablet shutdown ends the job before mysqld goes down. From the
// shutdown on, they don't, so mysqld comes back and the tablet returns.
func (tm *TabletManager) restartForBufferPoolLoad(
	ctx context.Context, r bufferPoolRestart,
) (err error) {
	if len(r.allowed) == 0 {
		return vterrors.VT13001("a buffer pool restart allows no tablet type")
	}
	if r.prepare == nil {
		return vterrors.VT13001("a buffer pool restart has no prepare step")
	}
	shardCtx, releaseShard, err := tm.lockForBufferPool(ctx, "buffer pool restart",
		bufferPoolShardLockWait)
	if err != nil {
		return err
	}
	// The release runs once; this reports a failed one with the job's result.
	defer func() { err = joinBufferPoolErrors(err, releaseShard()) }()
	drain, drained, err := tm.drainForBufferPoolLoadLocked(ctx, shardCtx, r)
	if !drained {
		tm.unlock()
		return err
	}
	if err != nil {
		// Both locks are still held, as the return needs.
		returnErr := tm.returnFromBufferPoolDrainLocked(ctx, shardCtx, drain, releaseShard)
		tm.unlock()
		return joinBufferPoolErrors(err, returnErr)
	}
	if shardErr := releaseShard(); shardErr != nil {
		log.Error("Releasing the shard lock after a buffer pool drain failed",
			slog.Any("error", shardErr))
	}
	stayDrained, err := tm.restartMysqldForBufferPoolLoadLocked(ctx, r, drain)
	// The return takes the shard lock before tm.lock, so it releases tm.lock first.
	tm.unlock()
	if stayDrained {
		return err
	}
	if err != nil {
		return tm.returnAfterBufferPoolDrain(ctx, drain, err)
	}
	// ERS waits for tm.lock on every tablet it asks, so the load runs without it.
	tm.setBufferPoolPhase(tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_LOADING, nil)
	loadErr := tm.waitForBufferPoolLoad(ctx, r.loadTimeout)
	return tm.returnAfterBufferPoolDrain(ctx, drain, loadErr)
}

// lockForBufferPool takes the shard lock for action, then tm.lock, in the
// order that reparents take them, waiting at most wait for each. On success
// the caller holds tm.lock, and releases the shard lock with the returned
// function, which runs once however often it is called. The returned context
// carries the shard lock, for topo.CheckShardLocked; its deadline is ctx's.
func (tm *TabletManager) lockForBufferPool(
	ctx context.Context, action string, wait time.Duration,
) (context.Context, func() error, error) {
	tablet := tm.Tablet()
	shard := tablet.Keyspace + "/" + tablet.Shard
	shardCtx, unlock, err := tm.TopoServer.LockShard(ctx, tablet.Keyspace, tablet.Shard, action,
		topo.WithAcquireTimeout(wait))
	if err != nil {
		return nil, nil, vterrors.Wrapf(err, "locking shard %v", shard)
	}
	release := sync.OnceValue(func() error {
		var unlockErr error
		unlock(&unlockErr)
		return vterrors.Wrapf(unlockErr, "releasing the lock of shard %v", shard)
	})
	lockCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if err := tm.lock(lockCtx); err != nil {
		err = vterrors.Wrap(err, "waiting for the action lock")
		return nil, nil, joinBufferPoolErrors(err, release())
	}
	return shardCtx, release, nil
}

// lockForBufferPoolReturn takes the locks as lockForBufferPool does, for the
// return after the load, retrying for at most bufferPoolReturnLockWait. Each
// attempt waits at most bufferPoolShardLockWait for each lock, so while
// tm.lock is busy the job holds the shard lock, which reparents and VTOrc's
// recoveries wait for, no longer than that. It also waits at most half the
// time left for each, so the last attempt ends by the deadline. A failed
// attempt releases what it took, and the next one starts
// bufferPoolLockRetryDelay later. It returns the last attempt's error. ctx
// cannot be cancelled: the return runs whatever ended the job.
func (tm *TabletManager) lockForBufferPoolReturn(
	ctx context.Context,
) (context.Context, func() error, error) {
	if bufferPoolLockRetryDelay <= 0 {
		return nil, nil, vterrors.VT13001("the buffer pool lock retry delay must be positive")
	}
	deadline := time.Now().Add(bufferPoolReturnLockWait)
	wait := min(bufferPoolShardLockWait, bufferPoolReturnLockWait/2)
	// Every attempt but the last is followed by the delay, so the deadline
	// leaves room for no more attempts than this.
	attempts := 1 + max(0, int(bufferPoolReturnLockWait/bufferPoolLockRetryDelay))
	var lastErr error
	for range attempts {
		shardCtx, release, err := tm.lockForBufferPool(ctx, "buffer pool return", wait)
		if err == nil {
			return shardCtx, release, nil
		}
		lastErr = err
		wait = min(bufferPoolShardLockWait, (time.Until(deadline)-bufferPoolLockRetryDelay)/2)
		if wait <= 0 {
			break
		}
		log.Warn("Taking the locks to return a buffer pool job's tablet failed; retrying",
			slog.Any("error", err))
		time.Sleep(bufferPoolLockRetryDelay)
	}
	return nil, nil, lastErr
}

// checkBufferPoolShardLock checks that the shard lock, which shardCtx
// carries, is still held: its lease can expire while the job holds it.
func checkBufferPoolShardLock(shardCtx context.Context, tablet *topodatapb.Tablet) error {
	ctx, cancel := context.WithTimeout(shardCtx, topo.RemoteOperationTimeout)
	defer cancel()
	return topo.CheckShardLocked(ctx, tablet.Keyspace, tablet.Shard)
}

// drainForBufferPoolLoadLocked checks the job again and drains the tablet. It
// reports whether the drain began: from then on the tablet must return to its
// type even if the drain fails, which it can after revoking semi-sync acks or
// after publishing DRAINED. The caller holds the shard lock, which shardCtx
// carries, and tm.lock.
//
// After the drain of an acker that the primary counts, it waits for the
// primary to count it no more, so that another job's check, which the shard
// lock holds off until then, does not count it either.
func (tm *TabletManager) drainForBufferPoolLoadLocked(
	ctx, shardCtx context.Context, r bufferPoolRestart,
) (bufferPoolDrain, bool, error) {
	primary, clients, err := tm.recheckBufferPoolJob(ctx, shardCtx, r)
	if err != nil {
		return bufferPoolDrain{}, false, err
	}
	tm.setBufferPoolPhase(tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING, nil)
	statusCtx, cancelStatus := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancelStatus()
	status, err := tm.MysqlDaemon.ReplicationStatus(statusCtx)
	if err != nil {
		return bufferPoolDrain{}, false, vterrors.Wrap(err, "reading the replication status")
	}
	counted, err := tm.bufferPoolAckerCounted(statusCtx, clients, status)
	if err != nil {
		return bufferPoolDrain{}, false, err
	}
	drain := bufferPoolDrain{
		origType:       tm.Tablet().Type,
		wasReplicating: status.IOHealthy() || status.SQLHealthy(),
	}
	drainCtx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	// SemiSyncActionUnset revokes this tablet's acks before it is DRAINED.
	err = tm.changeTypeLocked(drainCtx, topodatapb.TabletType_DRAINED, DBActionNone,
		SemiSyncActionUnset)
	if err != nil {
		return drain, true, vterrors.Wrap(err, "draining the tablet")
	}
	// Only the drain of a tablet that the primary counts lowers the count.
	if !counted {
		return drain, true, nil
	}
	return drain, true, tm.waitForBufferPoolAckerDrop(ctx, primary.Tablet, clients)
}

// bufferPoolAckerCounted reports whether the primary counts this tablet among
// its semi-sync replicas, from clients, what the acker check returned, and
// status, this tablet's replication status. Only a receiver that connected
// with semi-sync on is counted. MySQL reports Rpl_semi_sync_replica_status ON
// as soon as a receiver starts with semi-sync on, before it connects, so the
// receiver must also be running.
func (tm *TabletManager) bufferPoolAckerCounted(
	ctx context.Context, clients uint32, status replication.ReplicationStatus,
) (bool, error) {
	if clients == 0 {
		return false, nil
	}
	if status.IOState != replication.ReplicationStateRunning {
		return false, nil
	}
	acking, err := tm.MysqlDaemon.SemiSyncReplicationStatus(ctx)
	if err != nil {
		return false, vterrors.Wrap(err, "reading whether the replication receiver acks")
	}
	return acking, nil
}

// waitForBufferPoolAckerDrop waits until primary counts fewer semi-sync
// replicas than clients, at most bufferPoolAckerDropWait: the count falls
// only when the primary's dump thread for this tablet's old receiver ends. A
// count that cannot be read is retried.
func (tm *TabletManager) waitForBufferPoolAckerDrop(
	ctx context.Context, primary *topodatapb.Tablet, clients uint32,
) error {
	waitCtx, cancel := context.WithTimeout(ctx, bufferPoolAckerDropWait)
	defer cancel()
	ticker := time.NewTicker(bufferPoolAckerDropPoll)
	defer ticker.Stop()
	alias := topoproto.TabletAliasString(primary.Alias)
	// count is the latest count read, and readErr the error of the latest read
	// that failed, which can be the deadline's.
	count, readErr := "none", "none"
	// The deadline ends the loop.
	for {
		status, err := tm.tmc.FullStatus(waitCtx, primary)
		switch {
		case err != nil:
			readErr = err.Error()
		case status.SemiSyncPrimaryClients < clients:
			return nil
		default:
			count = strconv.FormatUint(uint64(status.SemiSyncPrimaryClients), 10)
		}
		select {
		case <-waitCtx.Done():
			if err := ctx.Err(); err != nil {
				return vterrors.Wrapf(err,
					"waiting for primary %v to count fewer than %d semi-sync replicas",
					alias, clients)
			}
			return vterrors.Errorf(vtrpcpb.Code_DEADLINE_EXCEEDED,
				"primary %v did not count fewer than %d semi-sync replicas within %v after "+
					"the drain; last count: %s, last read error: %s",
				alias, clients, bufferPoolAckerDropWait, count, readErr)
		case <-ticker.C:
		}
	}
}

// recheckBufferPoolJob repeats, under the shard lock and tm.lock, the checks
// that can change while the job runs without them: the type, the shard
// primary, which must still be r.source when that is set, and the semi-sync
// ackers. Then it checks that the shard lock, which shardCtx carries, is still
// held, since a lease can expire during the checks. Every failure is
// FAILED_PRECONDITION, since the job changed nothing. It returns what
// checkBufferPoolPrimary does.
func (tm *TabletManager) recheckBufferPoolJob(
	ctx, shardCtx context.Context, r bufferPoolRestart,
) (*topo.TabletInfo, uint32, error) {
	tablet := tm.Tablet()
	var primary *topo.TabletInfo
	var clients uint32
	err := checkBufferPoolType(tablet.Type, r.allowed)
	if err == nil {
		primary, clients, err = tm.checkBufferPoolPrimary(ctx, tablet, r.source)
	}
	if err == nil {
		err = checkBufferPoolShardLock(shardCtx, tablet)
	}
	if err == nil {
		return primary, clients, nil
	}
	if vterrors.Code(err) != vtrpcpb.Code_FAILED_PRECONDITION {
		err = vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"rechecking the buffer pool job: %v", err)
	}
	return nil, 0, err
}

// restartMysqldForBufferPoolLoadLocked prepares the restart, restarts mysqld
// and points replication at the shard primary. It reports whether the tablet
// must stay DRAINED, because mysqld may be down. The caller holds tm.lock.
func (tm *TabletManager) restartMysqldForBufferPoolLoadLocked(
	ctx context.Context, r bufferPoolRestart, drain bufferPoolDrain,
) (stayDrained bool, err error) {
	prepareCtx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	undo, err := r.prepare(prepareCtx)
	cancel()
	if err != nil {
		return false, vterrors.Wrap(err, "preparing the restart")
	}
	if undo == nil {
		return false, vterrors.VT13001("the prepare step of a buffer pool restart returned no undo")
	}
	// A vttablet that shuts down ends the job here, before mysqld goes down.
	if err := ctx.Err(); err != nil {
		err = vterrors.Wrap(err, "the buffer pool job ended before the restart")
		return false, joinBufferPoolErrors(err, runBufferPoolUndo(ctx, undo))
	}
	stayDrained, err = tm.shutdownForBufferPoolLoad(ctx, r.stopTimeout, undo)
	if err != nil {
		return stayDrained, err
	}
	ctx = context.WithoutCancel(ctx)
	startCtx, cancel := context.WithTimeout(ctx, bufferPoolStartTimeout)
	defer cancel()
	if err := tm.MysqlDaemon.Start(startCtx, tm.Cnf); err != nil {
		return true, vterrors.Wrap(err, "starting mysqld after the shutdown for the buffer "+
			"pool load; the tablet stays DRAINED")
	}
	return false, tm.reconnectAfterBufferPoolRestartLocked(ctx, drain.wasReplicating)
}

// shutdownForBufferPoolLoad shuts mysqld down. After a failed shutdown it asks
// mysqld for a new query. MySQL closes client connections early in its
// shutdown, so a mysqld that answers is taken to be up, and the restart is
// undone. One that does not may be going down, so the tablet must stay
// DRAINED, which it reports.
func (tm *TabletManager) shutdownForBufferPoolLoad(
	ctx context.Context, stopTimeout time.Duration, undo func(context.Context) error,
) (stayDrained bool, err error) {
	ctx = context.WithoutCancel(ctx)
	shutdownCtx, cancel := context.WithTimeout(ctx, stopTimeout+bufferPoolShutdownMargin)
	err = tm.MysqlDaemon.Shutdown(shutdownCtx, tm.Cnf, true, stopTimeout)
	cancel()
	if err == nil {
		return false, nil
	}
	err = vterrors.Wrap(err, "shutting down mysqld")
	probeCtx, cancel := context.WithTimeout(ctx, bufferPoolProbeTimeout)
	_, probeErr := tm.MysqlDaemon.FetchSuperQuery(probeCtx, bufferPoolProbeQuery)
	cancel()
	if probeErr != nil {
		return true, vterrors.Wrapf(err, "mysqld does not answer (%v), so it may be going "+
			"down; the tablet stays DRAINED", probeErr)
	}
	return false, joinBufferPoolErrors(err, runBufferPoolUndo(ctx, undo))
}

// reconnectAfterBufferPoolRestartLocked starts the load if mysqld does not
// load at startup, then points replication at the shard primary, which an ERS
// may have changed during the restart. If replication ran before the drain,
// it starts it and waits until the receiver runs. The tablet is still
// DRAINED, so it does not ack. The caller holds tm.lock.
func (tm *TabletManager) reconnectAfterBufferPoolRestartLocked(
	ctx context.Context, wasReplicating bool,
) error {
	loadCtx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	loadAtStartup, err := tm.readBufferPoolSwitch(loadCtx, bufferPoolLoadAtStartupQuery)
	if err != nil {
		return err
	}
	if !loadAtStartup {
		if err := tm.MysqlDaemon.ExecuteSuperQuery(loadCtx, bufferPoolLoadNow); err != nil {
			return vterrors.Wrap(err, "starting the buffer pool load")
		}
	}
	if _, err := tm.repointBufferPoolReplicaLocked(ctx, wasReplicating); err != nil {
		return vterrors.Wrap(err, "after the restart")
	}
	if !wasReplicating {
		return nil
	}
	return tm.waitForBufferPoolReceiver(ctx)
}

// repointBufferPoolReplicaLocked points replication at the shard primary
// without semi-sync acks, starts it if wasReplicating, and returns the
// primary. The caller holds tm.lock.
func (tm *TabletManager) repointBufferPoolReplicaLocked(
	ctx context.Context, wasReplicating bool,
) (*topo.TabletInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	primary, err := topotools.GetShardPrimaryForTablet(ctx, tm.TopoServer, tm.Tablet())
	if err != nil {
		return nil, vterrors.Wrap(err, "reading the shard primary")
	}
	err = tm.setReplicationSourceLocked(ctx, primary.Alias, 0, "", wasReplicating,
		SemiSyncActionUnset, 0)
	return primary, vterrors.Wrap(err, "pointing replication at the shard primary")
}

// waitForBufferPoolReceiver waits until the replication receiver runs, at
// most bufferPoolReceiverWait. A status that cannot be read is retried.
func (tm *TabletManager) waitForBufferPoolReceiver(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, bufferPoolReceiverWait)
	defer cancel()
	ticker := time.NewTicker(bufferPoolReceiverPoll)
	defer ticker.Stop()
	// The deadline ends the loop.
	for {
		status, err := tm.MysqlDaemon.ReplicationStatus(ctx)
		if err == nil && status.IOState == replication.ReplicationStateRunning {
			return nil
		}
		select {
		case <-ctx.Done():
			return vterrors.Errorf(vtrpcpb.Code_DEADLINE_EXCEEDED,
				"the replication receiver did not run within %v: state %v, error %v",
				bufferPoolReceiverWait, status.IOState, err)
		case <-ticker.C:
		}
	}
}

// waitForBufferPoolLoad polls the buffer pool load until it completes or
// stops, timeout passes, or the tablet is no longer DRAINED. A status that
// cannot be read is retried. A load that does not complete in time keeps
// running: it is never aborted.
func (tm *TabletManager) waitForBufferPoolLoad(ctx context.Context, timeout time.Duration) error {
	if timeout <= 0 {
		return vterrors.VT13001("the buffer pool load timeout must be positive")
	}
	loadCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(bufferPoolLoadPoll)
	defer ticker.Stop()
	// The deadline ends the loop.
	for {
		done, last, err := tm.bufferPoolLoadEnded(ctx)
		if done {
			return err
		}
		select {
		case <-loadCtx.Done():
			if err := ctx.Err(); err != nil {
				return vterrors.Wrap(err, "waiting for the buffer pool load")
			}
			return vterrors.Errorf(vtrpcpb.Code_DEADLINE_EXCEEDED,
				"the buffer pool load did not complete within %v; it continues in the "+
					"background; last status: %s", timeout, last)
		case <-ticker.C:
		}
	}
}

// bufferPoolLoadEnded reports whether the wait for the load ends, and with
// which error: the load completed or stopped, or the tablet's type changed.
// Otherwise it returns the load's status, or why it could not be read.
func (tm *TabletManager) bufferPoolLoadEnded(ctx context.Context) (bool, string, error) {
	if tabletType := tm.Tablet().Type; tabletType != topodatapb.TabletType_DRAINED {
		return true, "", vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"tablet type changed to %v during the buffer pool load", tabletType)
	}
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	status, err := bufferpool.ReadLoadStatus(ctx, tm.MysqlDaemon)
	if err != nil {
		log.Warn("Reading the buffer pool load status failed", slog.Any("error", err))
		return false, "unreadable: " + err.Error(), nil
	}
	switch status.State {
	case bufferpool.StateCompleted:
		return true, status.Raw, nil
	case bufferpool.StateAborted, bufferpool.StateFailed:
		return true, status.Raw, vterrors.Errorf(vtrpcpb.Code_INTERNAL,
			"the buffer pool load stopped: %s", status.Raw)
	}
	return false, status.Raw, nil
}

// returnAfterBufferPoolDrain returns the tablet to its type after the drain,
// when the job no longer holds the locks: it takes the shard lock, then
// tm.lock, as the drain did, with lockForBufferPoolReturn. Without them the
// tablet stays DRAINED, and the error says to change its type back by hand. A
// tablet whose type someone changed is left as it is. It reports cause with
// any error of its own.
func (tm *TabletManager) returnAfterBufferPoolDrain(
	ctx context.Context, drain bufferPoolDrain, cause error,
) error {
	// The load may have ended because ctx did: the tablet still returns.
	ctx = context.WithoutCancel(ctx)
	shardCtx, releaseShard, err := tm.lockForBufferPoolReturn(ctx)
	if err != nil {
		return joinBufferPoolErrors(cause, tm.bufferPoolNotReturned(drain, err))
	}
	defer tm.unlock()
	if tabletType := tm.Tablet().Type; tabletType != topodatapb.TabletType_DRAINED {
		if cause == nil {
			cause = vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"tablet type changed to %v after the buffer pool load; the job left it", tabletType)
		}
		return joinBufferPoolErrors(cause, releaseShard())
	}
	err = tm.returnFromBufferPoolDrainLocked(ctx, shardCtx, drain, releaseShard)
	return joinBufferPoolErrors(cause, err, releaseShard())
}

// bufferPoolNotReturned adds to err, which says why the job could not take
// the locks to return the tablet, what the tablet's type is now, and what to
// do about a tablet that is still DRAINED.
func (tm *TabletManager) bufferPoolNotReturned(drain bufferPoolDrain, err error) error {
	alias := topoproto.TabletAliasString(tm.tabletAlias)
	// Read without tm.lock, so someone may change the type after this read.
	if tabletType := tm.Tablet().Type; tabletType != topodatapb.TabletType_DRAINED {
		return vterrors.Wrapf(err, "tablet %v is %v now, so the job left it", alias, tabletType)
	}
	err = vterrors.Wrapf(err, "tablet %v is still DRAINED; change its type back to %v by hand",
		alias, drain.origType)
	log.Error("A buffer pool job left its tablet DRAINED",
		slog.String("tablet", alias), slog.Any("error", err))
	return err
}

// returnFromBufferPoolDrainLocked returns the tablet to its type. The caller
// holds the shard lock, which shardCtx carries and releaseShard releases, and
// tm.lock.
//
// Under the shard lock it points replication at the shard primary without
// acks, starting it if it ran before the drain. Without the lock, an ERS
// could stop this tablet's receiver during the load and replace the primary
// after the repoint read the old one: this tablet would then ack writes of a
// partitioned old primary that ERS's choice of the new one did not see. So a
// lock whose lease expired, while the job waited for tm.lock, fails the
// repoint. It then releases the shard lock, and under tm.lock alone changes
// the type back and turns on the acks that the durability policy gives the
// type, unless the repoint failed. An ERS that starts later stops this tablet
// only after that, and sees its acks.
//
// The steps run on contexts that the job's end does not cancel. As in Backup,
// the type change bounds only its topo writes: a slow read of the denied
// tables must not let the tablet serve without their rule.
func (tm *TabletManager) returnFromBufferPoolDrainLocked(
	ctx, shardCtx context.Context, drain bufferPoolDrain, releaseShard func() error,
) error {
	ctx = context.WithoutCancel(ctx)
	repointErr := checkBufferPoolShardLock(context.WithoutCancel(shardCtx), tm.Tablet())
	var primary *topo.TabletInfo
	if repointErr == nil {
		primary, repointErr = tm.repointBufferPoolReplicaLocked(ctx, drain.wasReplicating)
	}
	repointErr = vterrors.Wrap(repointErr, "returning the tablet")
	// The caller reports a failed release with its result.
	if err := releaseShard(); err != nil {
		log.Error("Releasing the shard lock to return a buffer pool job's tablet failed",
			slog.Any("error", err))
	}
	topoCtx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	typeErr := tm.changeTypeLockedWithTopoContext(ctx, topoCtx, drain.origType, DBActionNone,
		SemiSyncActionNone)
	cancel()
	typeErr = vterrors.Wrapf(typeErr, "changing the tablet type back to %v", drain.origType)
	if repointErr != nil {
		// Replication may still run from a source that is no longer the
		// primary, which must not get acks; VTOrc repairs the replica.
		return joinBufferPoolErrors(repointErr, typeErr)
	}
	return joinBufferPoolErrors(typeErr,
		tm.restoreBufferPoolAcksLocked(ctx, primary.Tablet, drain.origType))
}

// restoreBufferPoolAcksLocked turns on the semi-sync acks that the keyspace's
// durability policy gives tabletType as a replica of primary, and restarts
// the receiver to apply them. It applies them to the tablet's current type,
// which the type change back sets even when its topo write fails; for a
// tablet that was still DRAINED, fixSemiSync would turn them off instead. The
// caller holds tm.lock.
//
// It does not use fixSemiSyncAndReplication, which restarts the receiver when
// the type's primary eligibility, rather than the policy, differs from
// whether the receiver acks: it would leave the receiver of an RDONLY acker
// under the *_with_rdonly_ack policies running without acks.
func (tm *TabletManager) restoreBufferPoolAcksLocked(
	ctx context.Context, primary *topodatapb.Tablet, tabletType topodatapb.TabletType,
) error {
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	action, err := tm.replicaSemiSyncAction(ctx, primary, tabletType)
	if err != nil {
		return err
	}
	if err := tm.fixSemiSync(ctx, tm.Tablet().Type, action); err != nil {
		return vterrors.Wrap(err, "turning the tablet's semi-sync acks back on")
	}
	if action != SemiSyncActionSet {
		return nil
	}
	err = tm.restartBufferPoolReceiverLocked(ctx)
	return vterrors.Wrap(err, "turning the tablet's semi-sync acks back on")
}

// restartBufferPoolReceiverLocked restarts the replication receiver when it
// runs without acking. A receiver registers with the primary as a semi-sync
// replica only as it starts, and the return's repoint started it without
// acks. A stopped receiver registers when it starts. The caller holds tm.lock.
func (tm *TabletManager) restartBufferPoolReceiverLocked(ctx context.Context) error {
	status, err := tm.MysqlDaemon.ReplicationStatus(ctx)
	if err != nil {
		return vterrors.Wrap(err, "reading the replication status")
	}
	if status.IOState == replication.ReplicationStateStopped {
		return nil
	}
	acking, err := tm.MysqlDaemon.SemiSyncReplicationStatus(ctx)
	if err != nil {
		return vterrors.Wrap(err, "reading whether the replication receiver acks")
	}
	if acking {
		return nil
	}
	log.Info("Restarting the replication receiver so that it acks semi-sync writes")
	err = tm.MysqlDaemon.RestartReplicationReceiver(ctx, tm.hookExtraEnv())
	if !errors.Is(err, mysqlctl.ErrReceiverRestartUnsupported) {
		return vterrors.Wrap(err, "restarting the replication receiver")
	}
	// A flavor that cannot restart the receiver on its own restarts replication.
	if err := tm.MysqlDaemon.StopReplication(ctx, tm.hookExtraEnv()); err != nil {
		return vterrors.Wrap(err, "stopping replication")
	}
	return vterrors.Wrap(tm.startReplicationRecoverable(ctx), "starting replication")
}

// fetchBufferPoolPages streams the primary's page list into a temporary file
// next to this tablet's dump file, with each tablespace ID changed to this
// tablet's by name. It stops once the file holds as many pages as the buffer
// pool, and returns the temporary file's path and the dump file's. On error it
// removes the temporary file, so the tablet is as it was.
func (tm *TabletManager) fetchBufferPoolPages(
	ctx context.Context, primary *topodatapb.Tablet,
) (tmpPath, path string, err error) {
	// The deadline covers the stream, and cancelling releases the stream when
	// the fetch stops reading it early.
	ctx, cancel := context.WithTimeout(ctx, bufferPoolFetchTimeout)
	defer cancel()
	if path, err = bufferpool.ReadPath(ctx, tm.MysqlDaemon); err != nil {
		return "", "", err
	}
	spaces, err := bufferpool.ReadTablespaces(ctx, tm.MysqlDaemon)
	if err != nil {
		return "", "", err
	}
	poolPages, err := bufferpool.ReadPoolPages(ctx, tm.MysqlDaemon)
	if err != nil {
		return "", "", err
	}
	// Create the file before the stream starts, so a tablet that cannot write
	// it does not make the primary dump its buffer pool. mysqld reads it.
	tmpPath = path + bufferPoolIncomingSuffix
	file, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return "", "", vterrors.Wrapf(err, "creating %q", tmpPath)
	}
	written, err := tm.streamBufferPoolPages(ctx, primary, file,
		bufferpool.ByName(spaces), poolPages)
	// After a failed stream the file is removed, so its close error does not matter.
	closeErr := file.Close()
	if err == nil && closeErr != nil {
		err = vterrors.Wrapf(closeErr, "closing %q", tmpPath)
	}
	if err == nil && written == 0 {
		err = vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"no pages of the primary's tablespaces exist on this tablet")
	}
	if err != nil {
		if removeErr := os.Remove(tmpPath); removeErr != nil {
			err = vterrors.Wrapf(err, "removing %q also failed: %v", tmpPath, removeErr)
		}
		return "", "", err
	}
	return tmpPath, path, nil
}

// streamBufferPoolPages streams the primary's page list into w, with each
// tablespace ID changed to the one replica has for its name, and returns the
// number of pages written, which is at most poolPages.
func (tm *TabletManager) streamBufferPoolPages(
	ctx context.Context,
	primary *topodatapb.Tablet,
	w io.Writer,
	replica map[string]uint32,
	poolPages uint64,
) (uint64, error) {
	alias := topoproto.TabletAliasString(primary.Alias)
	stream, err := tm.tmc.SendBufferPoolPages(ctx, primary,
		&tabletmanagerdatapb.SendBufferPoolPagesRequest{})
	if err != nil {
		return 0, vterrors.Wrapf(err, "streaming the buffer pool pages of primary %v", alias)
	}
	spaces, first, err := recvBufferPoolTablespaces(stream)
	if err != nil {
		return 0, vterrors.Wrapf(err, "receiving the tablespaces of primary %v", alias)
	}
	pages := &bufferPoolPagesReader{stream: stream, pending: first}
	written, err := bufferpool.Translate(pages, w, spaces, replica, poolPages)
	if err != nil {
		return 0, vterrors.Wrapf(err, "copying the buffer pool pages of primary %v", alias)
	}
	return written, nil
}

// recvBufferPoolTablespaces receives the tablespaces that start the stream,
// and returns them with the first chunk of pages, which is nil when the stream
// ends without pages. The fetch deadline bounds the loop.
func recvBufferPoolTablespaces(
	stream tmclient.BufferPoolPagesStream,
) (map[uint32]string, []byte, error) {
	spaces := make(map[uint32]string)
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return spaces, nil, nil
		}
		if err != nil {
			return nil, nil, err
		}
		for _, space := range msg.Tablespaces {
			spaces[space.Id] = space.Name
		}
		if len(msg.Pages) > 0 {
			return spaces, msg.Pages, nil
		}
	}
}

// bufferPoolPagesReader reads the page list of a SendBufferPoolPages stream
// whose tablespaces were received. pending is the unread rest of a chunk.
type bufferPoolPagesReader struct {
	stream  tmclient.BufferPoolPagesStream
	pending []byte
}

// Read returns the rest of the last chunk, or else receives one message. A
// message without pages reads 0 bytes, which bufio.Scanner tolerates only a
// bounded number of times in a row.
func (r *bufferPoolPagesReader) Read(p []byte) (int, error) {
	if len(r.pending) == 0 {
		msg, err := r.stream.Recv()
		if err != nil {
			return 0, err
		}
		if len(msg.Tablespaces) > 0 {
			return 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"the primary sent tablespaces after pages")
		}
		r.pending = msg.Pages
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

// bufferPoolLoadTimeout returns the load timeout that d sets, or
// bufferPoolDefaultLoadTimeout when d is unset, not positive or out of range.
func bufferPoolLoadTimeout(d *vttimepb.Duration) time.Duration {
	timeout, _, err := protoutil.DurationFromProto(d)
	if err != nil {
		log.Warn("Using the default buffer pool load timeout", slog.Any("error", err))
		return bufferPoolDefaultLoadTimeout
	}
	// An unset d gives 0.
	if timeout <= 0 {
		return bufferPoolDefaultLoadTimeout
	}
	return timeout
}

// SendBufferPoolPages dumps the full buffer pool page list of this MySQL, then
// streams the tablespace map and the page file to the caller.
func (tm *TabletManager) SendBufferPoolPages(
	ctx context.Context,
	req *tabletmanagerdatapb.SendBufferPoolPagesRequest,
	send func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error,
) error {
	// A dump that straddles a self-restart could read dump_pct as 100 and then
	// restore 100 onto the restarted mysqld.
	if err := tm.refuseDuringBufferPoolJob(); err != nil {
		return err
	}
	// One dump at a time: a concurrent second call would read the raised
	// dump_pct as the original and restore it, and could not tell its own
	// completion status from the first call's.
	if err := tm.bufferPoolDumpSem.Acquire(ctx, 1); err != nil {
		return vterrors.Wrap(err, "waiting for another buffer pool dump")
	}
	defer tm.bufferPoolDumpSem.Release(1)

	dumpCtx, cancel := context.WithTimeout(ctx, bufferPoolDumpTimeout)
	defer cancel()
	if err := bufferpool.Dump(dumpCtx, tm.MysqlDaemon, bufferPoolDumpPoll); err != nil {
		return vterrors.Wrap(err, "dumping the buffer pool")
	}
	path, err := bufferpool.ReadPath(ctx, tm.MysqlDaemon)
	if err != nil {
		return err
	}
	// MySQL renames a later dump over the path, so the open file keeps this dump.
	file, err := os.Open(path)
	if err != nil {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"opening the buffer pool file %q: %v", path, err)
	}
	// Closing a file that was only read cannot lose data.
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return vterrors.Wrapf(err, "reading the size of the buffer pool file %q", path)
	}

	spaces, err := bufferpool.ReadTablespaces(ctx, tm.MysqlDaemon)
	if err != nil {
		return err
	}
	if err := sendBufferPoolTablespaces(spaces, send); err != nil {
		return err
	}
	return sendBufferPoolFile(file, info.Size(), send)
}

// sendBufferPoolTablespaces sends the tablespaces sorted by ID, in messages of
// at most bufferPoolTablespacesPerMessage.
func sendBufferPoolTablespaces(
	spaces map[uint32]string,
	send func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error,
) error {
	ids := make([]uint32, 0, len(spaces))
	for id := range spaces {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for batch := range slices.Chunk(ids, bufferPoolTablespacesPerMessage) {
		msg := &tabletmanagerdatapb.SendBufferPoolPagesResponse{
			Tablespaces: make([]*tabletmanagerdatapb.BufferPoolTablespace, 0, len(batch)),
		}
		for _, id := range batch {
			msg.Tablespaces = append(msg.Tablespaces,
				&tabletmanagerdatapb.BufferPoolTablespace{Id: id, Name: spaces[id]})
		}
		if err := send(msg); err != nil {
			return err
		}
	}
	return nil
}

// sendBufferPoolFile sends r, which holds size bytes, in messages of at most
// bufferPoolChunkSize bytes. It fails if r has not ended after the reads that
// size bytes need, plus the read that returns EOF.
func sendBufferPoolFile(
	r io.Reader,
	size int64,
	send func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error,
) error {
	for range size/bufferPoolChunkSize + 2 {
		// Each message gets its own buffer: gRPC may read a message after send returns.
		buf := make([]byte, bufferPoolChunkSize)
		n, err := io.ReadFull(r, buf)
		if n > 0 {
			msg := &tabletmanagerdatapb.SendBufferPoolPagesResponse{Pages: buf[:n]}
			if sendErr := send(msg); sendErr != nil {
				return sendErr
			}
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil
		}
		if err != nil {
			return vterrors.Wrap(err, "reading the buffer pool file")
		}
	}
	return vterrors.VT13001("the buffer pool file is longer than its size")
}

// GetBufferPoolPageLoadStatus reports the latest buffer pool job, with MySQL's
// buffer pool load status unless the job is fetching, when that status is an
// earlier load's, or restarting, when mysqld may be down. A load status that
// cannot be read fails the call only when no job has run.
func (tm *TabletManager) GetBufferPoolPageLoadStatus(
	ctx context.Context,
	req *tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest,
) (*tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse, error) {
	// No job reads as the zero job, which is in phase NONE.
	var job bufferPoolLoad
	tm.mutex.Lock()
	if tm._bufferPoolLoad != nil {
		job = *tm._bufferPoolLoad
	}
	tm.mutex.Unlock()

	resp := &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{Phase: job.phase}
	if job.err != nil {
		resp.Error = job.err.Error()
	}
	if !job.startedAt.IsZero() {
		resp.StartedAt = protoutil.TimeToProto(job.startedAt)
	}
	if !job.finishedAt.IsZero() {
		resp.FinishedAt = protoutil.TimeToProto(job.finishedAt)
	}
	switch job.phase {
	case tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING:
		return resp, nil
	}
	status, err := bufferpool.ReadLoadStatus(ctx, tm.MysqlDaemon)
	if err != nil {
		if job.phase == tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_NONE {
			return nil, err
		}
		return resp, nil
	}
	resp.PagesLoaded, resp.PagesTotal = status.Done, status.Total
	resp.MysqlLoadStatus = status.Raw
	return resp, nil
}
