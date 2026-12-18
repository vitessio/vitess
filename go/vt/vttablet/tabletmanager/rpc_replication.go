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

package tabletmanager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver"

	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// mysqlVersionCacheTTL bounds how long a cached MySQL version string is served
// before it is refetched. The server version only changes across a mysqld
// restart (e.g. an upgrade), so a short TTL is enough to pick up a change while
// collapsing the many per-RPC lookups down to roughly one query per TTL.
const mysqlVersionCacheTTL = 10 * time.Second

// mysqlVersionCache caches the MySQL server version string behind its own lock
// so lookups never contend with unrelated TabletManager operations.
type mysqlVersionCache struct {
	mu        sync.Mutex
	version   string
	fetchedAt time.Time
}

// getMySQLVersionString returns the MySQL server version string, caching it for
// mysqlVersionCacheTTL. GetVersionString runs a live query against mysqld (and,
// on failure, dials mysqlctld or shells out to mysqld --version), so it is
// deliberately not called on every RPC: via getMySQLVersionStringBounded it feeds
// ReplicationStatus/PrimaryStatus (polled fleet-wide by vtorc) and
// StopReplicationAndGetStatus (on the per-tablet ERS critical path). A stale value
// is harmless — the version only changes across a mysqld restart, and reparent
// degrades gracefully to position-only ordering until the cache refreshes. Errors
// are logged and surface as "", and are not cached so the next call retries.
//
// Callers should generally use getMySQLVersionStringBounded rather than calling
// this directly, so a cold-cache fetch against a slow mysqld cannot consume the
// caller's whole RPC deadline (or, for action-lock holders, pin the lock).
//
// The lock is intentionally not held across GetVersionString, so concurrent
// callers arriving on a cold or expired cache may each fetch once before the
// first write lands; the result is a small, bounded burst rather than a strict
// single query. Single-flighting is deliberately omitted: the fetch is cheap
// and rare, so the extra machinery is not worth it.
func (tm *TabletManager) getMySQLVersionString(ctx context.Context) string {
	c := &tm.mysqlVersion

	c.mu.Lock()
	if c.version != "" && time.Since(c.fetchedAt) < mysqlVersionCacheTTL {
		version := c.version
		c.mu.Unlock()
		return version
	}
	c.mu.Unlock()

	version, err := tm.MysqlDaemon.GetVersionString(ctx)
	if err != nil {
		log.Warn("failed to get MySQL version string", slog.Any("error", err))
		return ""
	}

	c.mu.Lock()
	c.version = version
	c.fetchedAt = time.Now()
	c.mu.Unlock()

	return version
}

// maxVersionLookupBudget caps how long a bounded version lookup may run
// regardless of how much RPC budget remains. On a cold or expired cache the
// underlying GetVersionString query can be slow (it may shell out to
// mysqld --version), so reusing the caller's full context risks two harms: for
// callers that hold the TabletManager action lock (StopReplicationAndGetStatus,
// demotePrimary), a hung fetch keeps that lock and blocks other TabletManager
// operations; and for any caller, it can consume the whole RPC deadline so the
// client sees DEADLINE_EXCEEDED and loses a result that was already ready. The cap
// bounds both. (This is distinct from the version cache's own mutex, which
// getMySQLVersionString deliberately drops before querying mysqld.)
const maxVersionLookupBudget = 2 * time.Second

// getMySQLVersionStringBounded is a best-effort version lookup for callers that
// must return a result even if the version is unavailable — the mutation callers
// that have already applied a state change (StopReplicationAndGetStatus,
// demotePrimary) and still need to return the resulting status, and the read
// callers polled fleet-wide (ReplicationStatus, PrimaryStatus) whose status must
// not be lost to a slow version fetch. Reusing the caller's context unbounded
// risks consuming the remaining deadline so the client sees DEADLINE_EXCEEDED even
// though the response is ready — which in ERS can drop the tablet from the status
// map (so cleanup may not restart it), in PRS can report a demotion that happened
// as failed, and for a vtorc poll simply fails the poll. The lookup is therefore
// always capped at maxVersionLookupBudget — including for a deadline-less caller
// (e.g. an in-process DemotePrimary/StopReplicationAndGetStatus), where an
// unbounded hung fetch would otherwise hold the action lock indefinitely — and is
// tightened further to half the remaining deadline when one exists, reserving the
// other half to return the response. On timeout it returns "" like any other
// lookup failure, degrading to position-only ordering.
func (tm *TabletManager) getMySQLVersionStringBounded(ctx context.Context) string {
	budget := maxVersionLookupBudget
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(time.Until(deadline)/2, budget)
	}
	if budget <= 0 {
		// No budget left; skip the best-effort lookup rather than risk the response.
		return ""
	}

	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	return tm.getMySQLVersionString(ctx)
}

// ReplicationStatus returns the replication status
func (tm *TabletManager) ReplicationStatus(ctx context.Context) (*replicationdatapb.Status, error) {
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return nil, err
	}
	status, err := tm.MysqlDaemon.ReplicationStatus(ctx)
	if err != nil {
		return nil, err
	}

	protoStatus := replication.ReplicationStatusToProto(status)
	protoStatus.BackupRunning = tm.IsBackupRunning()
	protoStatus.ServerVersion = tm.getMySQLVersionStringBounded(ctx)

	return protoStatus, nil
}

// FullStatus returns the full status of MySQL including the replication information, semi-sync information, GTID information among others
func (tm *TabletManager) FullStatus(ctx context.Context) (*replicationdatapb.FullStatus, error) {
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return nil, err
	}

	// Return if the disk is stalled or rejecting writes.
	// If the disk is stalled, we can't be sure if reads will go through
	// or not, so we should not run any reads either.
	if tm.QueryServiceControl.IsDiskStalled() {
		return &replicationdatapb.FullStatus{
			DiskStalled: true,
		}, nil
	}

	// Collect mysql state using CollectFullStatusData.
	status, err := tm.MysqlDaemon.CollectFullStatusData(ctx)
	if err != nil {
		return nil, err
	}
	if status == nil {
		return nil, vterrors.Errorf(vtrpc.Code_INTERNAL, "FullStatus collector returned no data")
	}

	status.SemiSyncBlocked = tm.SemiSyncMonitor.AllWritesBlocked()
	status.TabletType = tm.Tablet().Type
	status.ShardPeerHealth = tm.shardPeerHealthSnapshot()
	status.GroupReplicationEnabled = groupReplicationEnabled()
	if tm.groupReplicationFence.starts.Load() > 0 {
		// A join or a bootstrap of the tablet's own is in progress, which MySQL's processlist may not
		// show yet (the START has not been sent) or anymore (it returned, and the tablet finishes the
		// transition). VTOrc must not bootstrap another member meanwhile.
		if status.GroupReplicationStatus == nil {
			status.GroupReplicationStatus = &replicationdatapb.GroupReplicationStatus{}
		}
		status.GroupReplicationStatus.StartInProgress = true
	}
	// Every decision of the tablet that depends on the durability policy resolves the shard's own
	// policy over its keyspace's (shardDurability). MigrateReplicationMode requires it on the voters.
	status.ShardDurabilityPolicySupported = true
	status.GroupReplicationDemoted = tm.groupReplicationDemoted.Load()
	return status, nil
}

// shardPeerHealthSnapshot returns the latest shard-peer liveness signals, or nil when
// the shard health monitor is not enabled.
func (tm *TabletManager) shardPeerHealthSnapshot() []*replicationdatapb.ShardPeerHealth {
	if tm.shardHealthMonitor == nil {
		return nil
	}
	return tm.shardHealthMonitor.snapshot()
}

// PrimaryStatus returns the replication status for a primary tablet.
func (tm *TabletManager) PrimaryStatus(ctx context.Context) (*replicationdatapb.PrimaryStatus, error) {
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return nil, err
	}
	status, err := tm.MysqlDaemon.PrimaryStatus(ctx)
	if err != nil {
		return nil, err
	}
	protoStatus := replication.PrimaryStatusToProto(status)
	protoStatus.ServerVersion = tm.getMySQLVersionStringBounded(ctx)

	return protoStatus, nil
}

// PrimaryPosition returns the position of a primary database
func (tm *TabletManager) PrimaryPosition(ctx context.Context) (string, error) {
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return "", err
	}
	pos, err := tm.MysqlDaemon.PrimaryPosition(ctx)
	if err != nil {
		return "", err
	}
	return replication.EncodePosition(pos), nil
}

// WaitForPosition waits until replication reaches the desired position
func (tm *TabletManager) WaitForPosition(ctx context.Context, pos string) error {
	log.Info("WaitForPosition", slog.String("position", pos))
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	mpos, err := replication.DecodePosition(pos)
	if err != nil {
		return err
	}
	return tm.MysqlDaemon.WaitSourcePos(ctx, mpos)
}

// StopReplication will stop the mysql. Works both when Vitess manages
// replication or not (using hook if not).
func (tm *TabletManager) StopReplication(ctx context.Context) error {
	log.Info("StopReplication")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	// On an active group replication member, replication is its membership in the group.
	status, err := tm.groupReplicationStatus(ctx)
	if err != nil {
		return err
	}
	if groupReplicationEnabled() {
		tm.groupReplicationRejoinSuspended.Store(true)
	}
	// Nor does a START GROUP_REPLICATION that still runs, which STOP REPLICA would leave to join.
	if mysql.IsGroupMemberActive(status) || status.GetStartInProgress() {
		_, err := tm.stopGroupReplicationLocked(ctx)
		return err
	}

	return tm.stopReplicationLocked(ctx)
}

func (tm *TabletManager) stopReplicationLocked(ctx context.Context) error {
	return tm.MysqlDaemon.StopReplication(ctx, tm.hookExtraEnv())
}

func (tm *TabletManager) stopIOThreadLocked(ctx context.Context) error {
	return tm.MysqlDaemon.StopIOThread(ctx)
}

// StopReplicationMinimum will stop the replication after it reaches at least the
// provided position. Works both when Vitess manages
// replication or not (using hook if not).
func (tm *TabletManager) StopReplicationMinimum(ctx context.Context, position string, waitTime time.Duration) (string, error) {
	log.Info("StopReplicationMinimum", slog.String("position", position), slog.Duration("wait_timeout", waitTime))
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return "", err
	}
	if err := tm.lock(ctx); err != nil {
		return "", err
	}
	defer tm.unlock()

	pos, err := replication.DecodePosition(position)
	if err != nil {
		return "", err
	}
	waitCtx, cancel := context.WithTimeout(ctx, waitTime)
	defer cancel()
	if err := tm.MysqlDaemon.WaitSourcePos(waitCtx, pos); err != nil {
		return "", err
	}
	if err := tm.stopReplicationLocked(ctx); err != nil {
		return "", err
	}
	pos, err = tm.MysqlDaemon.PrimaryPosition(ctx)
	if err != nil {
		return "", err
	}
	return replication.EncodePosition(pos), nil
}

// StartReplication will start the mysql. Works both when Vitess manages
// replication or not (using hook if not).
func (tm *TabletManager) StartReplication(ctx context.Context, semiSync bool) error {
	log.Info("StartReplication")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	// On an active group replication member, or a tablet that the shard record lists as a
	// voter of its group, replication is its membership in the group. Any other tablet
	// replicates asynchronously.
	if groupReplicationEnabled() {
		tm.groupReplicationRejoinSuspended.Store(false)
	}
	status, err := tm.groupReplicationStatus(ctx)
	if err != nil {
		return err
	}
	groupMember := mysql.IsGroupMemberActive(status)
	if !groupMember {
		if groupMember, err = tm.isGroupReplicationVoter(ctx); err != nil {
			return err
		}
	}
	if groupMember {
		_, err := tm.startGroupReplicationLocked(ctx, false /* bootstrap */, nil)
		return err
	}

	semiSyncAction, err := tm.convertBoolToSemiSyncAction(ctx, semiSync)
	if err != nil {
		return err
	}

	if err := tm.fixSemiSync(ctx, tm.Tablet().Type, semiSyncAction); err != nil {
		return err
	}
	return tm.startReplicationRecoverable(ctx)
}

// RestartReplication will stop replication and then start it again
func (tm *TabletManager) RestartReplication(ctx context.Context, semiSync bool) error {
	log.Info("RestartReplication")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	// Stop replication first
	if err := tm.stopReplicationLocked(ctx); err != nil {
		return err
	}

	// Once STOP succeeds, run the post-STOP work with cancellation detached so
	// caller cancellation cannot leave replication stopped. The detached work is
	// bounded by the caller's remaining budget, capped at RemoteOperationTimeout,
	// so the action lock cannot be held well beyond the caller's deadline.
	postStopTimeout := topo.RemoteOperationTimeout
	if deadline, ok := ctx.Deadline(); ok {
		postStopTimeout = min(time.Until(deadline), postStopTimeout)
	}
	postStopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postStopTimeout)
	defer cancel()

	semiSyncAction, err := tm.convertBoolToSemiSyncAction(postStopCtx, semiSync)
	if err != nil {
		return err
	}

	if err := tm.fixSemiSync(postStopCtx, tm.Tablet().Type, semiSyncAction); err != nil {
		return err
	}

	// Start replication
	return tm.startReplicationRecoverable(postStopCtx)
}

// StartReplicationUntilAfter will start the replication and let it catch up
// until and including the transactions in `position`
func (tm *TabletManager) StartReplicationUntilAfter(ctx context.Context, position string, waitTime time.Duration) error {
	log.Info("StartReplicationUntilAfter", slog.String("position", position), slog.Duration("wait_timeout", waitTime))
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	waitCtx, cancel := context.WithTimeout(ctx, waitTime)
	defer cancel()

	pos, err := replication.DecodePosition(position)
	if err != nil {
		return err
	}

	return tm.MysqlDaemon.StartReplicationUntilAfter(waitCtx, pos)
}

// GetReplicas returns the address of all the replicas
func (tm *TabletManager) GetReplicas(ctx context.Context) ([]string, error) {
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return nil, err
	}
	return mysqlctl.FindReplicas(ctx, tm.MysqlDaemon)
}

// ResetReplication completely resets the replication on the host.
// All binary and relay logs are flushed. All replication positions are reset.
func (tm *TabletManager) ResetReplication(ctx context.Context) error {
	log.Info("ResetReplication")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	return tm.MysqlDaemon.ResetReplication(ctx)
}

// InitPrimary enables writes and returns the replication position.
func (tm *TabletManager) InitPrimary(ctx context.Context, semiSync bool) (string, error) {
	log.Info("InitPrimary", slog.Bool("semi_sync", semiSync))
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return "", err
	}
	if err := tm.lock(ctx); err != nil {
		return "", err
	}
	defer tm.unlock()

	// In a keyspace that uses group replication, the primary is the member that bootstraps the
	// shard's group. The caller holds the shard lock. A vttablet that does not run Group
	// Replication refuses: it would make MySQL writable without a group.
	if groupReplicationEnabled() {
		durability, err := tm.shardDurability(ctx)
		if err != nil {
			return "", err
		}
		if policy.IsGroupReplication(durability) {
			if err := tm.bootstrapGroupForInitPrimaryLocked(ctx); err != nil {
				return "", vterrors.Wrapf(err, "failed to bootstrap the group")
			}
		}
	} else if err := tm.refuseGroupReplicationPolicyWithoutFlag(ctx); err != nil {
		return "", err
	}
	if err := tm.checkGroupAllowsReadWrite(ctx); err != nil {
		return "", err
	}

	semiSyncAction, err := tm.convertBoolToSemiSyncAction(ctx, semiSync)
	if err != nil {
		return "", err
	}

	// If semi-sync is enabled, we need to set two pc to be allowed.
	// Otherwise, we block all Prepared calls because atomic transactions require semi-sync for correctness..
	tm.QueryServiceControl.SetTwoPCAllowed(tabletserver.TwoPCAllowed_SemiSync, semiSyncAction == SemiSyncActionSet)

	// Setting super_read_only `OFF` so that we can run the DDL commands
	if _, err := tm.MysqlDaemon.SetSuperReadOnly(ctx, false); err != nil {
		if sqlErr, ok := errors.AsType[*sqlerror.SQLError](err); ok && sqlErr.Number() == sqlerror.ERUnknownSystemVariable {
			log.Warn("server does not know about super_read_only, continuing anyway...")
		} else {
			return "", err
		}
	}

	// we need to generate a binlog entry so that we can get the current position.
	cmd := mysqlctl.GenerateInitialBinlogEntry()
	if err := tm.MysqlDaemon.ExecuteSuperQueryList(ctx, []string{cmd}); err != nil {
		return "", err
	}

	// get the current replication position
	pos, err := tm.MysqlDaemon.PrimaryPosition(ctx)
	if err != nil {
		return "", err
	}

	// Set the server read-write, from now on we can accept real
	// client writes. Note that if semi-sync replication is enabled,
	// we'll still need some replicas to be able to commit transactions.
	if err := tm.changeTypeLocked(ctx, topodatapb.TabletType_PRIMARY, DBActionSetReadWrite, semiSyncAction); err != nil {
		return "", err
	}

	// Enforce semi-sync after changing the tablet type to PRIMARY. Otherwise, the
	// primary will hang while trying to create the database.
	if err := tm.fixSemiSync(ctx, topodatapb.TabletType_PRIMARY, semiSyncAction); err != nil {
		return "", err
	}

	return replication.EncodePosition(pos), nil
}

// refuseGroupReplicationPolicyWithoutFlag returns a FAILED_PRECONDITION error if the shard's policy,
// on a vttablet that does not run Group Replication, is a group replication policy: InitPrimary would
// make MySQL writable without a group. The read runs under the action lock: it is bounded by
// groupReplicationTopoReadTimeout, and a policy that cannot be read is logged, and the initialization
// goes on as it did before the read.
func (tm *TabletManager) refuseGroupReplicationPolicyWithoutFlag(ctx context.Context) error {
	readCtx, cancel := context.WithTimeout(ctx, groupReplicationTopoReadTimeout)
	defer cancel()
	durability, err := tm.shardDurability(readCtx)
	if err != nil {
		log.Warn("InitPrimary: cannot read the shard's durability policy, initializing without Group Replication", slog.Any("error", err))
		return nil
	}
	if policy.IsGroupReplication(durability) {
		return vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION,
			"the shard uses a group replication durability policy, but this vttablet does not run Group Replication; start it with --enable-group-replication")
	}
	return nil
}

// PopulateReparentJournal adds an entry into the reparent_journal table.
func (tm *TabletManager) PopulateReparentJournal(ctx context.Context, timeCreatedNS int64, actionName string, primaryAlias *topodatapb.TabletAlias, position string) error {
	log.Info("PopulateReparentJournal",
		slog.String("action", actionName),
		slog.String("primary_tablet", topoproto.TabletAliasString(primaryAlias)),
		slog.String("position", position),
		slog.Int64("time_created_ns", timeCreatedNS),
	)
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	pos, err := replication.DecodePosition(position)
	if err != nil {
		return err
	}

	cmds := []string{mysqlctl.PopulateReparentJournal(timeCreatedNS, actionName, topoproto.TabletAliasString(primaryAlias), pos)}

	return tm.MysqlDaemon.ExecuteSuperQueryList(ctx, cmds)
}

// ReadReparentJournalInfo reads the information from reparent journal.
func (tm *TabletManager) ReadReparentJournalInfo(ctx context.Context) (int32, error) {
	log.Info("ReadReparentJournalInfo")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return 0, err
	}

	query := mysqlctl.ReadReparentJournalInfoQuery()
	res, err := tm.MysqlDaemon.FetchSuperQuery(ctx, query)
	if err != nil {
		return 0, err
	}
	if len(res.Rows) != 1 {
		return 0, vterrors.Errorf(vtrpc.Code_INTERNAL, "unexpected rows when reading reparent journal, got %v", len(res.Rows))
	}
	return res.Rows[0][0].ToInt32()
}

// InitReplica sets replication primary and position, and waits for the
// reparent_journal table entry up to context timeout
func (tm *TabletManager) InitReplica(ctx context.Context, parent *topodatapb.TabletAlias, position string, timeCreatedNS int64, semiSync bool) error {
	log.Info("InitReplica",
		slog.String("parent_tablet", topoproto.TabletAliasString(parent)),
		slog.String("position", position),
		slog.Int64("time_created_ns", timeCreatedNS),
		slog.Bool("semi_sync", semiSync),
	)
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	semiSyncAction, err := tm.convertBoolToSemiSyncAction(ctx, semiSync)
	if err != nil {
		return err
	}

	// If we were a primary type, switch our type to replica.  This
	// is used on the old primary when using InitShardPrimary with
	// -force, and the new primary is different from the old primary.
	if tm.Tablet().Type == topodatapb.TabletType_PRIMARY {
		if err := tm.changeTypeLocked(ctx, topodatapb.TabletType_REPLICA, DBActionNone, semiSyncAction); err != nil {
			return err
		}
	}

	pos, err := replication.DecodePosition(position)
	if err != nil {
		return err
	}
	ti, err := tm.TopoServer.GetTablet(ctx, parent)
	if err != nil {
		return err
	}

	// If using semi-sync, we need to enable it before connecting to primary.
	// If we were a primary type, we need to switch back to replica settings.
	// Otherwise we won't be able to commit anything.
	tt := tm.Tablet().Type
	if tt == topodatapb.TabletType_PRIMARY {
		tt = topodatapb.TabletType_REPLICA
	}
	if err := tm.fixSemiSync(ctx, tt, semiSyncAction); err != nil {
		return err
	}

	if err := tm.MysqlDaemon.SetReplicationPosition(ctx, pos); err != nil {
		return err
	}

	if err := tm.setReplicationSourceRecoverable(ctx, ti.MysqlHostname, ti.MysqlPort, 0, false, true); err != nil {
		return err
	}

	// wait until we get the replicated row, or our context times out
	return tm.MysqlDaemon.WaitForReparentJournal(ctx, timeCreatedNS)
}

// demotePrimaryLockWaitTimeout is the session lock_wait_timeout used when
// enabling super_read_only during a demotion. 0 leaves it unset and uses the
// default of the MySQL server.
var demotePrimaryLockWaitTimeout time.Duration

func registerDemotePrimaryFlags(fs *pflag.FlagSet) {
	utils.SetFlagDurationVar(fs, &demotePrimaryLockWaitTimeout, "demote-primary-lock-wait-timeout", demotePrimaryLockWaitTimeout,
		"Sets the session lock_wait_timeout when enabling super_read_only during a primary demotion. 0 leaves it unset and uses the default of the MySQL server.")
}

func init() {
	servenv.OnParseFor("vtcombo", registerDemotePrimaryFlags)
	servenv.OnParseFor("vttablet", registerDemotePrimaryFlags)
}

// DemotePrimary prepares a PRIMARY tablet to give up leadership to another tablet.
//
// It attempts to idempotently ensure the following guarantees upon returning
// successfully:
//   - No future writes will be accepted.
//   - No writes are in-flight.
//   - MySQL is in read-only mode.
//   - Semi-sync settings are consistent with a REPLICA tablet.
//
// If necessary, it waits for all in-flight writes to complete or time out.
//
// It should be safe to call this on a PRIMARY tablet that was already demoted,
// or on a tablet that already transitioned to REPLICA.
//
// If a step fails in the middle, it will try to undo any changes it made.
func (tm *TabletManager) DemotePrimary(ctx context.Context, force bool) (*replicationdatapb.PrimaryStatus, error) {
	log.Info("demoting primary", slog.Bool("force", force))
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return nil, err
	}
	// The public version always reverts on partial failure.
	return tm.demotePrimary(ctx, true /* revertPartialFailure */, force)
}

// demotePrimary implements DemotePrimary with an additional, private option.
//
// If revertPartialFailure is true, and a step fails in the middle, it will try
// to undo any changes it made.
func (tm *TabletManager) demotePrimary(ctx context.Context, revertPartialFailure bool, force bool) (primaryStatus *replicationdatapb.PrimaryStatus, finalErr error) {
	log.Info("acquiring action lock")
	if err := tm.lock(ctx); err != nil {
		return nil, err
	}
	defer tm.unlock()
	return tm.demotePrimaryLocked(ctx, revertPartialFailure, force)
}

// demotePrimaryLocked implements demotePrimary. The caller must hold the action lock.
func (tm *TabletManager) demotePrimaryLocked(ctx context.Context, revertPartialFailure bool, force bool) (primaryStatus *replicationdatapb.PrimaryStatus, finalErr error) {
	defer tm.QueryServiceControl.SetDemotePrimaryStalled(false)

	finishCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Read the timeout before starting the goroutine, which may only run after DemotePrimary
	// returned.
	stallTimeout := 10 * topo.RemoteOperationTimeout
	go func() {
		select {
		case <-finishCtx.Done():
		// Finished running DemotePrimary. Nothing to do.
		case <-time.After(stallTimeout):
			// We waited for over 10 times of remote operation timeout, but DemotePrimary is still not done.
			// Collect more information and signal demote primary is indefinitely stalled.
			log.Error("DemotePrimary seems to be stalled. Collecting more information.")
			tm.QueryServiceControl.SetDemotePrimaryStalled(true)
			buf := make([]byte, 1<<16) // 64 KB buffer size
			stackSize := runtime.Stack(buf, true)
			log.Error("Stack trace", slog.String("stack", string(buf[:stackSize])))
			// This condition check is only to handle the race, where we start to set the demote primary stalled
			// but then the function finishes. So, after we set demote primary stalled, we check if the
			// function has finished and if it has, we clear the demote primary stalled.
			if finishCtx.Err() != nil {
				tm.QueryServiceControl.SetDemotePrimaryStalled(false)
			}
		}
	}()

	tablet := tm.Tablet()
	wasPrimary := tablet.Type == topodatapb.TabletType_PRIMARY
	wasServing := tm.QueryServiceControl.IsServing()

	log.Info("reading mysql read_only state")
	wasReadOnly, err := tm.MysqlDaemon.IsReadOnly(ctx)
	if err != nil {
		return nil, err
	}

	// Under a group replication policy, the revert of a partial failure makes MySQL writable and the
	// tablet serve only on a decision on the serving invariant (revertDemotionWithGroupDecisionLocked);
	// stoppedServing and setReadOnly say what it has to revert. Otherwise the reverts below run as
	// they always did. It runs last, after the semi-sync reverts. useGroupRevert decides once, when
	// the first revert runs: the deferred functions run one after the other.
	groupRevertDecided, groupRevert := false, false
	useGroupRevert := func() bool {
		if !groupRevertDecided {
			groupRevertDecided = true
			groupRevert = tm.demotionRevertNeedsGroupDecision(ctx)
		}
		return groupRevert
	}
	stoppedServing, setReadOnly := false, false
	defer func() {
		if finalErr != nil && revertPartialFailure && useGroupRevert() {
			tm.revertDemotionWithGroupDecisionLocked(ctx, tablet, setReadOnly && !wasReadOnly, stoppedServing && wasServing)
		}
	}()

	log.Info(
		"captured initial state",
		slog.String("tablet", topoproto.TabletAliasString(tablet.Alias)),
		slog.Bool("force", force),
		slog.Bool("revert_partial_failure", revertPartialFailure),
		slog.Bool("was_primary", wasPrimary),
		slog.Bool("was_serving", wasServing),
		slog.Bool("was_read_only", wasReadOnly),
	)

	// If we are a primary tablet and not yet read-only, stop accepting new
	// queries and wait for in-flight queries to complete. If we are not primary,
	// or if we are already read-only, there's no need to stop the queryservice
	// in order to ensure the guarantee we are being asked to provide, which is
	// that no writes are occurring.
	if wasPrimary && !wasReadOnly {
		// Note that this may block until the transaction timeout if clients
		// don't finish their transactions in time. Even if some transactions
		// have to be killed at the end of their timeout, this will be
		// considered successful. If we are already not serving, this will be
		// idempotent.
		log.Info("DemotePrimary disabling query service")
		if err := tm.QueryServiceControl.SetServingType(tablet.Type, protoutil.TimeFromProto(tablet.PrimaryTermStartTime).UTC(), false, "demotion in progress"); err != nil {
			return nil, vterrors.Wrap(err, "SetServingType(serving=false) failed")
		}
		stoppedServing = true
		defer func() {
			if finalErr != nil && revertPartialFailure && wasServing && !useGroupRevert() {
				log.Info("reverting query service to serving")
				// A PRIMARY that must not serve for its replication group stays not serving.
				if err := tm.tmState.SetServingUnlessGroupReplicationNotServing(tablet.Type, protoutil.TimeFromProto(tablet.PrimaryTermStartTime).UTC()); err != nil {
					log.Warn("SetServingType(serving=true) failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
				}
			}
		}()
	}

	// A group replication member does not use semi-sync: the group makes transactions durable,
	// and it moves super_read_only itself when it switches primaries.
	groupStatus, err := tm.groupReplicationStatus(ctx)
	if err != nil {
		return nil, err
	}
	groupMember := mysql.IsGroupMemberActive(groupStatus)
	isSemiSyncBlocked := false
	if groupMember {
		log.Info("MySQL is an active group replication member, skipping the semi-sync steps")
	} else {
		log.Info("checking semi-sync status")
		isSemiSyncBlocked, err = tm.MysqlDaemon.IsSemiSyncBlocked(ctx)
		if err != nil {
			return nil, err
		}
	}

	log.Info(
		"checked semi-sync status",
		slog.Bool("force", force),
		slog.Bool("is_semi_sync_blocked", isSemiSyncBlocked),
	)

	// `force` is true when `DemotePrimary` is called for `EmergencyReparentShard` or when a primary notices
	// that a different tablet has been promoted to primary and demotes itself.
	//
	// In both cases, the reason for semi sync being blocked is very likely that there's no replica
	// connected that can send semi-sync ACKs, so we need to disable semi-sync to enable read-only mode.
	// And in either of these cases, it's almost guaranteed that no semi-sync enabled replica will connect
	// to this tablet again.
	//
	// The only way for us to finish the demotion in this scenario is to disable semi-sync - otherwise
	// enabling ``super_read_only` will end up waiting indefinitely for in-flight transactions
	// to complete, which won't happen as they are waiting for semi-sync ACKs.
	//
	// By disabling semi-sync, we allow the blocking in-flight transactions to complete. Note that at this point,
	// the query service is already disabled, so the original sessions that issued those writes
	// will never have seen their transactions commit - they will already have received an error.
	//
	// The demoted primary will end up with errant GTIDs, but that's unavoidable in this scenario.
	if force && isSemiSyncBlocked {
		log.Info("checking primary-side semi-sync state")
		if tm.isPrimarySideSemiSyncEnabled(ctx) {
			// Disable the primary side semi-sync to unblock the writes.
			log.Info("disabling primary-side semi-sync to unblock stuck writes")
			if err := tm.fixSemiSync(ctx, topodatapb.TabletType_REPLICA, SemiSyncActionSet); err != nil {
				return nil, err
			}
			defer func() {
				if finalErr != nil && revertPartialFailure && wasPrimary {
					log.Info("reverting primary-side semi-sync to enabled")
					if err := tm.fixSemiSync(ctx, topodatapb.TabletType_PRIMARY, SemiSyncActionSet); err != nil {
						log.Warn("fixSemiSync(PRIMARY) failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
					}
				}
			}()
		}
	} else if !groupMember {
		// If `force` is false, we're demoting this primary as part of a `PlannedReparentShard` operation,
		// but we might be blocked on semi-sync ACKs.
		//
		// If there's any in-flight transactions waiting for semi-sync ACKs,
		// we won't be able to change the MySQL `super_read_only` because turning on
		// read only mode requires all in-flight transactions to complete.
		//
		// So we're doing a last-ditch effort here trying to wait for in-flight transactions to complete.
		// This will only be successful if at least one semi-sync enabled replica connects back to this primary
		// and a new transaction commit unblocks the semi-sync wait.
		//
		// The scenario where this could happen is some sort of network hiccup during a
		// `PlannedReparentShard` call, where the primary temporarily loses connectivity to
		// all semi-sync enabled replicas.
		//
		// If we can't unblock within the context timeout, the `PlannedReparentShard` operation will fail.
		log.Info("waiting for semi-sync to be unblocked")
		err = tm.SemiSyncMonitor.WaitUntilSemiSyncUnblocked(ctx)
		if err != nil {
			return nil, err
		}
	}

	// We can now set MySQL to super_read_only mode. If we are already super_read_only because of a
	// previous demotion, or because we are not primary anyway, this should be
	// idempotent.
	log.Info("enabling super_read_only")

	if _, err := tm.MysqlDaemon.SetSuperReadOnly(ctx, true, mysqlctl.WithLockWaitTimeout(demotePrimaryLockWaitTimeout)); err != nil {
		if sqlErr, ok := errors.AsType[*sqlerror.SQLError](err); ok && sqlErr.Number() == sqlerror.ERUnknownSystemVariable {
			log.Warn("server does not know about super_read_only, continuing anyway...")
		} else {
			return nil, err
		}
	} else {
		log.Info("enabled super_read_only")
	}
	setReadOnly = true

	defer func() {
		if finalErr != nil && revertPartialFailure && !wasReadOnly && !useGroupRevert() {
			// We need to redo the prepared transactions in read only mode using the dba user to ensure we don't lose them.
			// setting read_only OFF will also set super_read_only OFF if it was set
			log.Info("reverting read-only by redoing prepared transactions")
			if err = tm.redoPreparedTransactionsAndSetReadWrite(ctx); err != nil {
				log.Warn("RedoPreparedTransactionsAndSetReadWrite failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			}
		}
	}()

	log.Info("checking primary-side semi-sync state")
	// If we haven't disabled the primary side semi-sync so far, do it now.
	if !groupMember && tm.isPrimarySideSemiSyncEnabled(ctx) {
		// If using semi-sync, we need to disable primary-side.
		log.Info("disabling primary-side semi-sync")
		if err := tm.fixSemiSync(ctx, topodatapb.TabletType_REPLICA, SemiSyncActionSet); err != nil {
			return nil, err
		}
		defer func() {
			if finalErr != nil && revertPartialFailure && wasPrimary {
				log.Info("reverting primary-side semi-sync to enabled")
				if err := tm.fixSemiSync(ctx, topodatapb.TabletType_PRIMARY, SemiSyncActionSet); err != nil {
					log.Warn("fixSemiSync(PRIMARY) failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
				}
			}
		}()
	}

	// Return the current replication position.
	log.Info("reading primary status")
	status, err := tm.MysqlDaemon.PrimaryStatus(ctx)
	if err != nil {
		return nil, err
	}

	protoStatus := replication.PrimaryStatusToProto(status)
	protoStatus.ServerVersion = tm.getMySQLVersionStringBounded(ctx)

	log.Info("demoted primary", slog.String("position", protoStatus.Position))
	if wasPrimary {
		// Only the caller decides whether this primary serves again (UndoDemotePrimary): the group
		// replication sync loop does not make it serve, nor its MySQL writable, meanwhile.
		tm.groupReplicationDemoted.Store(true)
	}

	return protoStatus, nil
}

// demotionRevertNeedsGroupDecision returns whether the revert of a failed DemotePrimary goes through
// the decision on the serving invariant (revertDemotionWithGroupDecisionLocked): on a tablet that
// supports Group Replication, under a group replication durability policy, or when the policy cannot
// be read. A tablet that does not support Group Replication, or whose shard uses another policy,
// reverts as a semi-sync shard does.
func (tm *TabletManager) demotionRevertNeedsGroupDecision(ctx context.Context) bool {
	return tm.shardMayRunGroup(ctx)
}

// shardMayRunGroup returns whether the tablet's MySQL may be a member of its shard's replication
// group: the tablet supports Group Replication, and its shard uses a group replication durability
// policy, or the policy cannot be read. The read does not inherit the caller's cancellation (the
// caller may have given up, as a demotion's caller does), only a short bound of its own.
func (tm *TabletManager) shardMayRunGroup(ctx context.Context) bool {
	if !groupReplicationEnabled() {
		return false
	}
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), groupReplicationTopoReadTimeout)
	defer cancel()
	durability, err := tm.durabilityForGroupChange(readCtx, time.Now().Add(groupReplicationTopoReadTimeout))
	if err != nil {
		log.Warn("Group replication: cannot read the durability policy, assuming that the shard runs a group", slog.Any("error", err))
		return true
	}
	return policy.IsGroupReplication(durability)
}

// revertDemotionWithGroupDecisionLocked reverts a DemotePrimary that failed after it stopped the
// query service or made MySQL super_read_only, on a tablet that supports Group Replication. It runs
// under the action lock, after the semi-sync reverts. Like UndoDemotePrimary and every promotion
// (changeTypeLocked), it makes MySQL writable and the tablet serve only on a decision on the serving
// invariant: it waits for the end of a primary election, takes the fence snapshot, decides on
// MySQL's status read under the lock (applyGroupReplicationServingDecisionLocked), and makes MySQL
// writable, redoing the prepared transactions, only if the tablet may serve and no fence was decided
// since the snapshot, which it then settles. A tablet that may not serve stays as the demotion left
// it: PRIMARY, not serving, with MySQL read-only and the reason recorded; the sync loop makes it serve
// again (serveAgain) once the decision allows it, and redoes the prepared transactions then. The
// reparent that called DemotePrimary fails either way.
//
// makeWritable is set when the demotion made a writable MySQL super_read_only, serve when it stopped
// the query service of a serving tablet.
func (tm *TabletManager) revertDemotionWithGroupDecisionLocked(ctx context.Context, tablet *topodatapb.Tablet, makeWritable, serve bool) {
	if !makeWritable && !serve {
		return
	}
	log.Info("reverting the failed demotion through the group replication serving decision",
		slog.Bool("make_writable", makeWritable), slog.Bool("serve", serve))
	termStart := protoutil.TimeFromProto(tablet.PrimaryTermStartTime).UTC()
	tm.waitForGroupElectionEnd(ctx)
	fence := &tm.groupReplicationFence
	fences := fence.snapshot()
	reason, status, err := tm.applyGroupReplicationServingDecisionLocked(ctx, nil)
	if err != nil {
		reason = groupReplicationDemotionRevertUndecided
		log.Warn("Group replication: cannot decide whether the tablet serves after the failed demotion, it stays read-only and does not serve", slog.Any("error", err))
		if err := tm.tmState.SetGroupReplicationNotServing(ctx, reason); err != nil {
			log.Warn("SetGroupReplicationNotServing failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		}
	}
	if reason == "" && fence.decidedSince(fences) {
		reason = fence.lastReason()
		log.Warn("Group replication: MySQL was fenced while the tablet decided to serve after the failed demotion", slog.String("reason", reason))
		if err := tm.tmState.SetGroupReplicationNotServing(ctx, reason); err != nil {
			log.Warn("SetGroupReplicationNotServing failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		}
	}
	if reason != "" {
		// The tablet stays PRIMARY: it does not serve, and MySQL stays read-only. The decision that
		// lets it serve again makes MySQL writable, and redoes the prepared transactions.
		if makeWritable {
			tm.groupReplicationRedoPending.Store(true)
		}
		log.Warn("Group replication: the failed demotion is not reverted, the tablet does not serve", slog.String("reason", reason),
			slog.String("member_state", status.GetMemberState()), slog.String("view_id", status.GetViewId()))
		return
	}
	if makeWritable {
		log.Info("reverting read-only by redoing prepared transactions")
		if err := tm.redoPreparedTransactionsAndSetReadWrite(ctx); err != nil {
			log.Warn("RedoPreparedTransactionsAndSetReadWrite failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			tm.groupReplicationRedoPending.Store(true)
			if err := tm.tmState.SetGroupReplicationNotServing(ctx, groupReplicationDemotionRevertFailed); err != nil {
				log.Warn("SetGroupReplicationNotServing failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			}
			return
		}
		tm.groupReplicationRedoPending.Store(false)
	}
	// MySQL takes writes from now on, unless a fence was decided meanwhile: MySQL is then fenced
	// again, and the tablet does not serve.
	if !tm.settleGroupReplicationFenceLocked(ctx, fences) {
		return
	}
	if serve {
		log.Info("reverting query service to serving")
		// A reason set since the decision stands.
		if err := tm.tmState.SetServingUnlessGroupReplicationNotServing(tablet.Type, termStart); err != nil {
			log.Warn("SetServingType(serving=true) failed during revert", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		}
	}
}

// UndoDemotePrimary reverts a previous call to DemotePrimary
// it sets read-only to false, fixes semi-sync
// and returns its primary position.
func (tm *TabletManager) UndoDemotePrimary(ctx context.Context, semiSync bool) error {
	log.Info("UndoDemotePrimary")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	// A group replication member can only serve as the primary while it is the group primary.
	// Check before anything changes. A not-serving reason set after the status is read is decided
	// on a newer state, and stands (see below).
	// The fence check may fence MySQL meanwhile, without the action lock: a fence decided since the
	// snapshot below stands (see groupReplicationFence). Group Replication sets super_read_only when
	// the election that elected MySQL ends: the decision waits for that first.
	if groupReplicationEnabled() {
		tm.waitForGroupElectionEnd(ctx)
	}
	_, servingGen := tm.tmState.GroupReplicationNotServingState()
	fences := tm.groupReplicationFence.snapshot()
	groupStatus, err := tm.groupReplicationStatus(ctx)
	if err != nil {
		return err
	}
	if mysql.IsGroupMemberActive(groupStatus) && !mysql.IsGroupPrimary(groupStatus) {
		return vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION, "cannot undo the demotion: MySQL is no longer the primary of group %s (member %s %s)", groupStatus.GroupName, groupStatus.MemberState, groupStatus.MemberRole)
	}
	// Under a group replication policy that lists voters, only the primary of the shard's
	// recorded group, with a majority of the voters ONLINE in its view, serves: VTOrc's
	// PrimaryIsReadOnly recovery undid the demotion of a PRIMARY tablet whose MySQL was in the
	// ERROR state after its group lost its majority, which cleared super_read_only on a MySQL
	// outside of any group (S7d chaos scenario). The decision is made on MySQL's status read now,
	// under the action lock, and any not-serving reason set before is only cleared at the end.
	if reason, err := tm.groupReplicationServingDecision(ctx, nil, groupStatus); err != nil {
		return err
	} else if reason != "" {
		return vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION, "cannot undo the demotion: %s (member %s %s, view %s)",
			reason, groupStatus.GetMemberState(), groupStatus.GetMemberRole(), groupStatus.GetViewId())
	}
	if groupReplicationEnabled() {
		if err := tm.checkOwnTabletRecord(ctx); err != nil {
			return vterrors.Wrapf(err, "cannot undo the demotion")
		}
	}
	if mysql.IsGroupPrimary(groupStatus) {
		if err := tm.liftOfflineMode(ctx, "MySQL is the primary of its group and serves again"); err != nil {
			return err
		}
	}

	semiSyncAction, err := tm.convertBoolToSemiSyncAction(ctx, semiSync)
	if err != nil {
		return err
	}

	// If semi-sync is enabled, we need to set two pc to be allowed.
	// Otherwise, we block all Prepared calls because atomic transactions require semi-sync for correctness..
	// A group with at least two ONLINE members makes prepared transactions durable as well.
	tm.QueryServiceControl.SetTwoPCAllowed(tabletserver.TwoPCAllowed_SemiSync, twoPCDurable(groupStatus, semiSyncAction == SemiSyncActionSet))

	// If using semi-sync, we need to enable source-side.
	if err := tm.fixSemiSync(ctx, topodatapb.TabletType_PRIMARY, semiSyncAction); err != nil {
		return err
	}

	// Check the display state of the tablet
	tablet := tm.Tablet()
	if tablet.Type != topodatapb.TabletType_PRIMARY {
		// If the tablet display type isn't primary, then we should check the tablet record.
		// If the tablet record type is primary, then we should change the tablet display type to primary.
		ti, err := tm.TopoServer.GetTablet(ctx, tablet.Alias)
		if err != nil {
			return err
		}
		if ti.Type == topodatapb.TabletType_PRIMARY {
			if tm.groupReplicationFence.decidedSince(fences) {
				return errFencedDuringUndoDemotePrimary
			}
			tm.tmState.ClearGroupReplicationNotServingBeforeChange(servingGen)
			err := tm.tmState.updateTypeAndPublish(ctx, topodatapb.TabletType_PRIMARY, ti.PrimaryTermStartTime, DBActionSetReadWrite, 0)
			if !tm.settleGroupReplicationFenceLocked(ctx, fences) {
				return errFencedDuringUndoDemotePrimary
			}
			if err == nil {
				tm.groupReplicationDemoted.Store(false)
				tm.groupReplicationRedoPending.Store(false)
			}
			return err
		}
	}

	if tm.groupReplicationFence.decidedSince(fences) {
		return errFencedDuringUndoDemotePrimary
	}
	// We need to redo the prepared transactions in read only mode using the dba user to ensure we don't lose them.
	if err = tm.redoPreparedTransactionsAndSetReadWrite(ctx); err != nil {
		return err
	}
	tm.groupReplicationRedoPending.Store(false)
	// The decision above holds, and lifts a fence that the fence check set, unless the check fenced
	// MySQL again meanwhile: MySQL is then fenced again, and the tablet does not serve.
	if !tm.settleGroupReplicationFenceLocked(ctx, fences) {
		return errFencedDuringUndoDemotePrimary
	}
	tm.groupReplicationDemoted.Store(false)

	// A replica whose replication initialization is deferred does not serve
	// until it completes.
	if tablet.Type != topodatapb.TabletType_PRIMARY && tm.tmState.replicationInitPending() {
		return nil
	}
	// Update serving graph. A not-serving reason set since the decision above stands.
	log.Info("UndoDemotePrimary re-enabling query service")
	tm.tmState.ClearGroupReplicationNotServingBeforeChange(servingGen)
	if err := tm.tmState.SetServingUnlessGroupReplicationNotServing(tablet.Type, protoutil.TimeFromProto(tablet.PrimaryTermStartTime).UTC()); err != nil {
		return vterrors.Wrap(err, "SetServingType(serving=true) failed")
	}
	return nil
}

// errFencedDuringUndoDemotePrimary is returned by UndoDemotePrimary when the tablet's fence check
// fenced MySQL while UndoDemotePrimary decided that the tablet may serve: the fence may be decided
// on a newer status of MySQL, and stands.
var errFencedDuringUndoDemotePrimary = vterrors.New(vtrpc.Code_FAILED_PRECONDITION,
	"cannot undo the demotion: MySQL was fenced with super_read_only meanwhile, its replication group does not let it serve")

// ReplicaWasPromoted promotes a replica to primary, no questions asked.
func (tm *TabletManager) ReplicaWasPromoted(ctx context.Context) error {
	log.Info("ReplicaWasPromoted")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()
	return tm.changeTypeLocked(ctx, topodatapb.TabletType_PRIMARY, DBActionNone, SemiSyncActionNone)
}

// ResetReplicationParameters resets the replica replication parameters
func (tm *TabletManager) ResetReplicationParameters(ctx context.Context) error {
	log.Info("ResetReplicationParameters")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	err := tm.MysqlDaemon.StopReplication(ctx, tm.hookExtraEnv())
	if err != nil {
		return err
	}

	// MySQL refuses RESET REPLICA ALL on an active group replication member, because it would
	// also reset the channels of the group. Only reset the default channel there.
	groupStatus, err := tm.groupReplicationStatus(ctx)
	if err != nil {
		return err
	}
	if mysql.IsGroupMemberActive(groupStatus) {
		return tm.MysqlDaemon.ExecuteSuperQueryList(ctx, []string{mysql.ResetDefaultReplicationChannelCommand()})
	}

	err = tm.MysqlDaemon.ResetReplicationParameters(ctx)
	if err != nil {
		return err
	}
	return nil
}

// SetReplicationSource sets replication primary, and waits for the
// reparent_journal table entry up to context timeout
func (tm *TabletManager) SetReplicationSource(ctx context.Context, parentAlias *topodatapb.TabletAlias, timeCreatedNS int64, waitPosition string, forceStartReplication bool, semiSync bool, heartbeatInterval float64) error {
	log.Info("SetReplicationSource",
		slog.String("parent_tablet", topoproto.TabletAliasString(parentAlias)),
		slog.String("position", waitPosition),
		slog.Bool("force_start_replication", forceStartReplication),
		slog.Bool("semi_sync", semiSync),
		slog.Int64("time_created_ns", timeCreatedNS),
	)
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	semiSyncAction, err := tm.convertBoolToSemiSyncAction(ctx, semiSync)
	if err != nil {
		return err
	}

	// setReplicationSourceLocked also fixes the semi-sync. In case the tablet type is primary it assumes that it will become a replica if SetReplicationSource
	// is called, so we always call fixSemiSync with a non-primary tablet type. This will always set the source side replication to false.
	return tm.setReplicationSourceLocked(ctx, parentAlias, timeCreatedNS, waitPosition, forceStartReplication, semiSyncAction, heartbeatInterval)
}

func (tm *TabletManager) setReplicationSourceSemiSyncNoAction(ctx context.Context, parentAlias *topodatapb.TabletAlias, timeCreatedNS int64, waitPosition string, forceStartReplication bool) error {
	log.Info("SetReplicationSource",
		slog.String("parent_tablet", topoproto.TabletAliasString(parentAlias)),
		slog.String("position", waitPosition),
		slog.Bool("force_start_replication", forceStartReplication),
	)
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	return tm.setReplicationSourceLocked(ctx, parentAlias, timeCreatedNS, waitPosition, forceStartReplication, SemiSyncActionNone, 0)
}

func (tm *TabletManager) setReplicationSourceLocked(ctx context.Context, parentAlias *topodatapb.TabletAlias, timeCreatedNS int64, waitPosition string, forceStartReplication bool, semiSync SemiSyncAction, heartbeatInterval float64) (err error) {
	// Being sent SetReplicationSource means another PRIMARY has been promoted.
	// If we are still PRIMARY, demote before changing our type to REPLICA. A
	// failed demotion leaves the type unchanged; after a successful demotion,
	// change the type even if the subsequent replication setup fails.
	// Only change PRIMARY tablets so RDONLY tablets retain their type.
	//
	// A primary that ERS could not reach may still have writes blocked on semi-sync
	// when it later handles this RPC. Demote it before disabling source-side
	// semi-sync so those clients receive errors, and read its position only after
	// the blocked commits complete.
	//
	// A group replication member is checked first, before the demotion: while its MySQL is the
	// primary of a group with quorum, another primary cannot have been promoted, so the request is
	// stale (for example from a VTOrc or reparent acting on an old view). Demoting it would take the
	// shard's only writable primary out of service until the group replication sync loop promotes
	// it again.
	//
	// A reparent that records a reparent journal entry (timeCreatedNS) is the exception: a
	// PlannedReparentShard repoints the other tablets while the primary-elect's PromoteReplica
	// switches the group's primary, so the old primary's member can still be the group primary
	// for a moment. Wait until the group moved the primary away from it.
	groupStatus, err := tm.groupReplicationStatus(ctx)
	if err != nil {
		return err
	}
	if mysql.IsGroupPrimary(groupStatus) {
		if timeCreatedNS == 0 {
			return vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION,
				"cannot replicate from %v: MySQL is the primary of replication group %s", topoproto.TabletAliasString(parentAlias), groupStatus.GroupName)
		}
		if groupStatus, err = tm.waitUntilNotGroupPrimary(ctx); err != nil {
			return vterrors.Wrapf(err, "cannot replicate from %v", topoproto.TabletAliasString(parentAlias))
		}
	}
	tablet := tm.Tablet()
	if tablet.Type == topodatapb.TabletType_PRIMARY {
		if _, err := tm.demotePrimaryLocked(ctx, false /* revertPartialFailure */, true /* force */); err != nil {
			return vterrors.Wrap(err, "failed to demote the primary before repointing it")
		}
		if err := tm.tmState.ChangeTabletType(ctx, topodatapb.TabletType_REPLICA, DBActionNone); err != nil {
			return err
		}
	}

	// An active group replication member replicates through its group, never through the
	// default channel.
	if mysql.IsGroupMemberActive(groupStatus) {
		return tm.setGroupMemberReplicationSourceLocked(ctx, groupStatus, parentAlias, timeCreatedNS, waitPosition, semiSync)
	}
	// Nor through the default channel while it is joining its group: a START GROUP_REPLICATION still
	// runs, and completes the join on its own, also after the client that started it gave up. The
	// default channel configured meanwhile would run asynchronous replication next to the membership,
	// which the replication lag poller then reads (the G13 chaos run).
	if groupStatus.GetStartInProgress() {
		return vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION, "cannot replicate from %v: a START GROUP_REPLICATION runs, MySQL is joining replication group %s",
			topoproto.TabletAliasString(parentAlias), groupStatus.GetGroupName())
	}

	// See if we were replicating at all, and should be replicating.
	wasReplicating := false
	shouldbeReplicating := false
	status, err := tm.MysqlDaemon.ReplicationStatus(ctx)
	replicaPosition := status.RelayLogPosition
	if err == mysql.ErrNotReplica {
		// This is a special error that means we actually succeeded in reading
		// the status, but the status is empty because replication is not
		// configured. We assume this means we used to be a primary, so we always
		// try to start replicating once we are told who the new primary is.
		shouldbeReplicating = true
		// Since we continue in the case of this error, make sure 'status' is
		// in a known, empty state.
		status = replication.ReplicationStatus{}
		// The replica position we use for the errant GTID detection should be the executed
		// GTID set since this tablet is not running replication at all.
		replicaPosition, err = tm.MysqlDaemon.PrimaryPosition(ctx)
		if err != nil {
			return err
		}
	} else if err != nil {
		// Abort on any other non-nil error.
		return err
	}
	if status.IOHealthy() || status.SQLHealthy() {
		wasReplicating = true
		shouldbeReplicating = true
	}
	if forceStartReplication {
		shouldbeReplicating = true
	}

	// If using semi-sync, we need to enable it before connecting to primary.
	// If we are currently PRIMARY, assume we are about to become REPLICA.
	tabletType := tm.Tablet().Type
	if tabletType == topodatapb.TabletType_PRIMARY {
		tabletType = topodatapb.TabletType_REPLICA
	}
	if err := tm.fixSemiSync(ctx, tabletType, semiSync); err != nil {
		return err
	}
	// Update the primary/source address only if needed.
	// We don't want to interrupt replication for no reason.
	if parentAlias == nil {
		// if there is no primary in the shard, return an error so that we can retry
		return vterrors.New(vtrpc.Code_FAILED_PRECONDITION, "Shard primaryAlias is nil")
	}
	parent, err := tm.TopoServer.GetTablet(ctx, parentAlias)
	if err != nil {
		return err
	}

	host := parent.MysqlHostname
	port := parent.MysqlPort
	// If host is empty, then we shouldn't even attempt the reparent. That tablet has already shutdown.
	if host == "" {
		return vterrors.New(vtrpc.Code_FAILED_PRECONDITION, "Shard primary has empty mysql hostname")
	}
	// Errant GTID detection.
	{
		// Find the executed GTID set of the tablet that we are reparenting to.
		// We will then compare our own position against it to verify that we don't
		// have an errant GTID. If we find any GTID that we have, but the primary doesn't,
		// we will not enter the replication graph and instead fail replication.
		primaryStatus, err := tm.tmc.PrimaryStatus(ctx, parent.Tablet)
		if err != nil {
			return err
		}
		primaryPosition, err := replication.DecodePosition(primaryStatus.Position)
		if err != nil {
			return err
		}
		primarySid, err := replication.ParseSID(primaryStatus.ServerUuid)
		if err != nil {
			return err
		}
		errantGtid, err := replication.ErrantGTIDsOnReplica(replicaPosition, primaryPosition, primarySid)
		if err != nil {
			return err
		}
		if errantGtid != "" {
			return vterrors.New(vtrpc.Code_FAILED_PRECONDITION, fmt.Sprintf("Errant GTID detected - %s; Primary GTID - %s, Replica GTID - %s", errantGtid, primaryPosition, replicaPosition.String()))
		}
	}
	if status.SourceHost != host || status.SourcePort != port || heartbeatInterval != 0 {
		// This handles both changing the address and starting replication.
		if err := tm.setReplicationSourceRecoverable(ctx, host, port, heartbeatInterval, wasReplicating, shouldbeReplicating); err != nil {
			return err
		}
	} else if shouldbeReplicating {
		// The address is correct. We need to restart replication so that any semi-sync changes if any
		// are taken into account. We don't attempt to recover from the known recoverable errors here
		// because recovery requires running `STOP REPLICA` in order to reset the replication metadata.
		// If we error the first time, we're likely to error the second time as well.
		if err := tm.MysqlDaemon.StopReplication(ctx, tm.hookExtraEnv()); err != nil {
			return err
		}
		if err := tm.startReplicationRecoverable(ctx); err != nil {
			return err
		}
	}
	// A former group member that left its group involuntarily keeps the offline_mode that the
	// OFFLINE_MODE exit state action set. It now replicates from the shard primary, like any
	// asynchronous replica, and its tablet cannot serve until the flag is cleared.
	if groupReplicationEnabled() {
		if err := tm.liftOfflineMode(ctx, "MySQL replicates from the shard primary"); err != nil {
			return err
		}
	}

	// If needed, wait until we replicate to the specified point, or our context
	// times out. Callers can specify the point to wait for as either a
	// GTID-based replication position or a Vitess reparent journal entry,
	// or both.
	if shouldbeReplicating {
		log.Info("Set up MySQL replication; should now be replicating",
			slog.String("parent_tablet", topoproto.TabletAliasString(parentAlias)),
			slog.String("position", waitPosition),
		)
		if waitPosition != "" {
			pos, err := replication.DecodePosition(waitPosition)
			if err != nil {
				return err
			}
			if err := tm.MysqlDaemon.WaitSourcePos(ctx, pos); err != nil {
				return err
			}
		}
		if timeCreatedNS != 0 {
			if err := tm.MysqlDaemon.WaitForReparentJournal(ctx, timeCreatedNS); err != nil {
				return err
			}
		}
	}

	return nil
}

// ReplicaWasRestarted updates the parent record for a tablet.
func (tm *TabletManager) ReplicaWasRestarted(ctx context.Context, parent *topodatapb.TabletAlias) error {
	log.Info("ReplicaWasRestarted", slog.String("parent_tablet", topoproto.TabletAliasString(parent)))
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return err
	}
	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	// Only change type of former PRIMARY tablets.
	// Don't change type of RDONLY
	tablet := tm.Tablet()
	if tablet.Type != topodatapb.TabletType_PRIMARY {
		return nil
	}
	return tm.tmState.ChangeTabletType(ctx, topodatapb.TabletType_REPLICA, DBActionNone)
}

// StopReplicationAndGetStatus stops MySQL replication, and returns the
// current status.
func (tm *TabletManager) StopReplicationAndGetStatus(ctx context.Context, stopReplicationMode replicationdatapb.StopReplicationMode) (StopReplicationAndGetStatusResponse, error) {
	log.Info("StopReplicationAndGetStatus", slog.String("stop_replication_mode", stopReplicationMode.String()))
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return StopReplicationAndGetStatusResponse{}, err
	}
	if err := tm.lock(ctx); err != nil {
		return StopReplicationAndGetStatusResponse{}, err
	}
	defer tm.unlock()

	// Get the status before we stop replication.
	// Doing this first allows us to return the status in the case that stopping replication
	// returns an error, so a user can optionally inspect the status before a stop was called.
	rs, err := tm.MysqlDaemon.ReplicationStatus(ctx)
	if err != nil {
		return StopReplicationAndGetStatusResponse{}, vterrors.Wrap(err, "before status failed")
	}
	before := replication.ReplicationStatusToProto(rs)
	before.BackupRunning = tm.IsBackupRunning()

	// Get semi-sync state before replication is stopped.
	before.SemiSyncPrimaryEnabled, before.SemiSyncReplicaEnabled = tm.MysqlDaemon.SemiSyncEnabled(ctx)
	before.SemiSyncPrimaryStatus, before.SemiSyncReplicaStatus = tm.MysqlDaemon.SemiSyncStatus(ctx)

	if stopReplicationMode == replicationdatapb.StopReplicationMode_IOTHREADONLY {
		if !rs.IOHealthy() {
			before.ServerVersion = tm.getMySQLVersionStringBounded(ctx)
			return StopReplicationAndGetStatusResponse{
				Status: &replicationdatapb.StopReplicationStatus{
					Before: before,
					After:  before,
				},
			}, nil
		}
		if err := tm.stopIOThreadLocked(ctx); err != nil {
			return StopReplicationAndGetStatusResponse{
				Status: &replicationdatapb.StopReplicationStatus{
					Before: before,
				},
			}, vterrors.Wrap(err, "stop io thread failed")
		}
	} else {
		if !rs.Healthy() {
			// no replication is running, just return what we got
			before.ServerVersion = tm.getMySQLVersionStringBounded(ctx)
			return StopReplicationAndGetStatusResponse{
				Status: &replicationdatapb.StopReplicationStatus{
					Before: before,
					After:  before,
				},
			}, nil
		}
		if err := tm.stopReplicationLocked(ctx); err != nil {
			return StopReplicationAndGetStatusResponse{
				Status: &replicationdatapb.StopReplicationStatus{
					Before: before,
				},
			}, vterrors.Wrap(err, "stop replication failed")
		}
	}

	// Get the status after we stop replication so we have up to date position and relay log positions.
	rsAfter, err := tm.MysqlDaemon.ReplicationStatus(ctx)
	if err != nil {
		return StopReplicationAndGetStatusResponse{
			Status: &replicationdatapb.StopReplicationStatus{
				Before: before,
			},
		}, vterrors.Wrap(err, "acquiring replication status failed")
	}
	after := replication.ReplicationStatusToProto(rsAfter)
	after.BackupRunning = tm.IsBackupRunning()

	rs.Position = rsAfter.Position
	rs.RelayLogPosition = rsAfter.RelayLogPosition
	rs.FilePosition = rsAfter.FilePosition
	rs.RelayLogSourceBinlogEquivalentPosition = rsAfter.RelayLogSourceBinlogEquivalentPosition

	before.ServerVersion = tm.getMySQLVersionStringBounded(ctx)
	after.ServerVersion = before.ServerVersion

	return StopReplicationAndGetStatusResponse{
		Status: &replicationdatapb.StopReplicationStatus{
			Before: before,
			After:  after,
		},
	}, nil
}

// StopReplicationAndGetStatusResponse holds the original hybrid Status struct, as well as a new Status field, which
// hold the result of show replica status called before stopping replication, and after stopping replication.
type StopReplicationAndGetStatusResponse struct {
	// Status represents the replication status call right before, and right after telling the replica to stop.
	Status *replicationdatapb.StopReplicationStatus
}

// PromoteReplica makes the current tablet the primary
func (tm *TabletManager) PromoteReplica(ctx context.Context, semiSync bool) (string, error) {
	log.Info("PromoteReplica")
	if err := tm.waitForGrantsToHaveApplied(ctx); err != nil {
		return "", err
	}
	if err := tm.lock(ctx); err != nil {
		return "", err
	}
	defer tm.unlock()

	semiSyncAction, err := tm.convertBoolToSemiSyncAction(ctx, semiSync)
	if err != nil {
		return "", err
	}

	// An active group replication member is promoted by the group, not by clearing its
	// replication configuration.
	groupStatus, err := tm.groupReplicationStatus(ctx)
	if err != nil {
		return "", err
	}
	if mysql.IsGroupMemberActive(groupStatus) {
		return tm.promoteGroupMemberLocked(ctx, groupStatus, semiSyncAction)
	}

	// If semi-sync is enabled, we need to set two pc to be allowed.
	// Otherwise, we block all Prepared calls because atomic transactions require semi-sync for correctness..
	tm.QueryServiceControl.SetTwoPCAllowed(tabletserver.TwoPCAllowed_SemiSync, semiSyncAction == SemiSyncActionSet)

	pos, err := tm.MysqlDaemon.Promote(ctx, tm.hookExtraEnv())
	if err != nil {
		return "", err
	}

	// If using semi-sync, we need to enable it before going read-write.
	if err := tm.fixSemiSync(ctx, topodatapb.TabletType_PRIMARY, semiSyncAction); err != nil {
		return "", err
	}

	if err := tm.changeTypeLocked(ctx, topodatapb.TabletType_PRIMARY, DBActionSetReadWrite, SemiSyncActionNone); err != nil {
		return "", err
	}
	return replication.EncodePosition(pos), nil
}

func isPrimaryEligible(tabletType topodatapb.TabletType) bool {
	switch tabletType {
	case topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA:
		return true
	}

	return false
}

func (tm *TabletManager) fixSemiSync(ctx context.Context, tabletType topodatapb.TabletType, semiSync SemiSyncAction) error {
	// A delayed repoint may request ACKs after the tablet has been drained.
	if tabletType == topodatapb.TabletType_DRAINED && semiSync == SemiSyncActionSet {
		semiSync = SemiSyncActionUnset
	}
	switch semiSync {
	case SemiSyncActionNone:
		return nil
	case SemiSyncActionSet:
		// An active group with at least two ONLINE members supersedes semi-sync. Semi-sync is
		// then disabled rather than enabled: with an infinite timeout, it would block every
		// commit as soon as the last replica acknowledging transactions has joined the group.
		groupStatus, err := tm.groupReplicationStatus(ctx)
		if err != nil {
			return err
		}
		if mysql.GroupSupersedesSemiSync(groupStatus) {
			log.Info("MySQL is a member of a group with at least two ONLINE members, disabling semi-sync instead of enabling it",
				slog.String("group", groupStatus.GroupName))
			return tm.fixSemiSync(ctx, tabletType, SemiSyncActionUnset)
		}
		return tm.enableSemiSync(ctx, tabletType)
	case SemiSyncActionUnset:
		// The nil check is required for vtcombo, which doesn't run the semi-sync monitor
		// but does try to turn off semi-sync.
		if tm.SemiSyncMonitor != nil {
			tm.SemiSyncMonitor.Close()
		}
		return tm.MysqlDaemon.SetSemiSyncEnabled(ctx, false, false)
	default:
		return vterrors.Errorf(vtrpc.Code_INTERNAL, "Unknown SemiSyncAction - %v", semiSync)
	}
}

// enableSemiSync enables semi-sync for a tablet of the given type, whatever group MySQL is in: the
// replica side always, and the primary side on a PRIMARY.
func (tm *TabletManager) enableSemiSync(ctx context.Context, tabletType topodatapb.TabletType) error {
	if tm.SemiSyncMonitor != nil {
		// We want to enable the semi-sync monitor only if the tablet is going to start
		// expecting semi-sync ACKs.
		if tabletType == topodatapb.TabletType_PRIMARY {
			tm.SemiSyncMonitor.Open()
		} else {
			tm.SemiSyncMonitor.Close()
		}
	}
	// Always enable replica-side since it doesn't hurt to keep it on for a primary.
	// The primary-side needs to be off for a replica, or else it will get stuck.
	return tm.MysqlDaemon.SetSemiSyncEnabled(ctx, tabletType == topodatapb.TabletType_PRIMARY, true)
}

func (tm *TabletManager) isPrimarySideSemiSyncEnabled(ctx context.Context) bool {
	semiSyncEnabled, _ := tm.MysqlDaemon.SemiSyncEnabled(ctx)
	return semiSyncEnabled
}

func (tm *TabletManager) fixSemiSyncAndReplication(ctx context.Context, tabletType topodatapb.TabletType, semiSync SemiSyncAction) error {
	if semiSync == SemiSyncActionNone {
		// Semi-sync handling is not required.
		return nil
	}

	if tabletType == topodatapb.TabletType_PRIMARY {
		// Primary is special. It is always handled at the
		// right time by the reparent operations, it doesn't
		// need to be fixed.
		return nil
	}

	if err := tm.fixSemiSync(ctx, tabletType, semiSync); err != nil {
		return vterrors.Wrapf(err, "failed to fixSemiSync(%v)", tabletType)
	}

	// If replication is running, but the status is wrong,
	// we should restart replication. First, let's make sure
	// replication is running.
	status, err := tm.MysqlDaemon.ReplicationStatus(ctx)
	if errors.Is(err, mysql.ErrNotReplica) {
		return nil
	}
	if err != nil {
		return vterrors.Wrap(err, "failed to read replication status")
	}
	// A stopped receiver reads the setting when it starts. A receiver
	// reconnecting after an error needs the restart when ACKs are turned off:
	// reconnecting with them off stops it with error 13117.
	if status.IOState == replication.ReplicationStateStopped {
		return nil
	}

	// shouldAck := semiSync == SemiSyncActionSet
	shouldAck := isPrimaryEligible(tabletType)
	acking, err := tm.MysqlDaemon.SemiSyncReplicationStatus(ctx)
	if err != nil {
		return vterrors.Wrap(err, "failed to get SemiSyncReplicationStatus")
	}
	if shouldAck == acking {
		return nil
	}

	// Only the receiver registers with the source as a semi-sync replica, so
	// restarting it applies the change without waiting for the applier.
	log.Info("Restarting the replication receiver for semi-sync flag change to take effect", slog.Bool("acking", acking), slog.Bool("should_ack", shouldAck))
	err = tm.MysqlDaemon.RestartReplicationReceiver(ctx, tm.hookExtraEnv())
	if !errors.Is(err, mysqlctl.ErrReceiverRestartUnsupported) {
		return vterrors.Wrap(err, "failed to restart the replication receiver")
	}
	// Flavors that can't restart the receiver on its own restart replication.
	if err := tm.MysqlDaemon.StopReplication(ctx, tm.hookExtraEnv()); err != nil {
		return vterrors.Wrap(err, "failed to StopReplication")
	}
	if err := tm.startReplicationRecoverable(ctx); err != nil {
		return vterrors.Wrap(err, "failed to StartReplication")
	}
	return nil
}

// startReplicationRecoverable starts replication and handles recoverable errors by resetting replication.
func (tm *TabletManager) startReplicationRecoverable(ctx context.Context) error {
	err := tm.MysqlDaemon.StartReplication(ctx, tm.hookExtraEnv())
	if err == nil {
		return nil
	}

	// Try to recover from the error.
	if err := tm.handleRecoverableReplicationInitError(ctx, err); err != nil {
		return err
	}

	return nil
}

// setReplicationSourceRecoverable configures the requested replication source and optionally starts
// replication afterward. When possible, certain errors are recovered by reinitializing replication
// metadata.
func (tm *TabletManager) setReplicationSourceRecoverable(ctx context.Context, host string, port int32, heartbeatInterval float64, wasReplicating bool, shouldStartReplication bool) error {
	// Let's first try to apply the requested source without starting replication afterwards. If the
	// replica was replicating before, we stop replication first.
	err := tm.MysqlDaemon.SetReplicationSource(ctx, host, port, heartbeatInterval, wasReplicating, false)
	if err == nil {
		// We succeeded, let's start replication but only if it was requested.
		if !shouldStartReplication {
			return nil
		}

		return tm.startReplicationRecoverable(ctx)
	}

	// We hit an error. If the error is not one of the recoverable ones, we can't recover and should return it.
	if !isRecoverableReplicationInitializationError(err) {
		return err
	}

	log.Warn(
		"Encountered recoverable replication initialization error while changing replication source, resetting "+
			"replication parameters and reapplying source",
		slog.String("source_host", host),
		slog.Int("source_port", int(port)),
		slog.Any("error", err),
	)

	// If the replica was running when the source-change attempt failed, stop it
	// explicitly before resetting replication metadata.
	if wasReplicating {
		if err := tm.MysqlDaemon.StopReplication(ctx, tm.hookExtraEnv()); err != nil {
			return err
		}
	}

	// Recover from the error by reinitializing replication metadata through
	// `RESET REPLICA ALL`.
	if err := tm.MysqlDaemon.ResetReplicationParameters(ctx); err != nil {
		return err
	}

	// Now that we've reinitialized the replication metadata, try setting the source again.
	if err := tm.MysqlDaemon.SetReplicationSource(ctx, host, port, heartbeatInterval, false, false); err != nil {
		return err
	}

	// The replication source has finally been set. Let's also start replication if it was requested.
	if shouldStartReplication {
		return tm.startReplicationRecoverable(ctx)
	}

	return nil
}

// recoverableReplicationInitializationErrorCodes is the set of replication initialization error
// codes that can be recovered from by reinitializing replication metadata.
// MySQL used 1871/1872 for master-info and relay-log-info initialization errors
// through 8.0.32, and reassigned those numbers in 8.0.33 to connection-metadata
// and applier-metadata initialization errors.
var recoverableReplicationInitializationErrorCodes = map[sqlerror.ErrorCode]struct{}{
	sqlerror.ERMasterInfo:                              {},
	sqlerror.ERReplicaConnectionMetadataInitRepository: {},
	sqlerror.ERReplicaApplierMetadataInitRepository:    {},
}

// isRecoverableReplicationInitializationError reports whether an error can be recovered from by
// reinitializing replication metadata.
func isRecoverableReplicationInitializationError(err error) bool {
	sqlErr, ok := sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError)
	if !ok || sqlErr == nil {
		return false
	}

	_, ok = recoverableReplicationInitializationErrorCodes[sqlErr.Number()]
	return ok
}

// handleRecoverableReplicationInitError repairs recoverable replication initialization
// failures by restarting replication.
func (tm *TabletManager) handleRecoverableReplicationInitError(ctx context.Context, err error) error {
	// Attempt to self-heal by restarting replication when initialization fails.
	// see https://bugs.mysql.com/bug.php?id=83713 or https://github.com/vitessio/vitess/issues/5067
	// The same fix also works for https://github.com/vitessio/vitess/issues/10955.
	if isRecoverableReplicationInitializationError(err) {
		log.Warn(
			"Encountered recoverable replication initialization error, restarting replication",
			slog.Any("error", err),
		)

		if err := tm.MysqlDaemon.RestartReplication(ctx, tm.hookExtraEnv()); err != nil {
			return err
		}
		return nil
	}
	return err
}

// waitForGrantsToHaveApplied wait for the grants to have applied for.
func (tm *TabletManager) waitForGrantsToHaveApplied(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-tm._waitForGrantsComplete:
	}
	return nil
}
