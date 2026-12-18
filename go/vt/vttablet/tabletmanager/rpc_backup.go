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
	"time"

	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/netutil"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const (
	backupModeOnline  = "online"
	backupModeOffline = "offline"
)

// Backup takes a db backup and sends it to the BackupStorage.
func (tm *TabletManager) Backup(ctx context.Context, logger logutil.Logger, req *tabletmanagerdatapb.BackupRequest) (retErr error) {
	if tm.Cnf == nil {
		return errors.New("cannot perform backup without my.cnf, please restart vttablet with a my.cnf file specified")
	}

	// Check tablet type current process has.
	// During a network partition it is possible that from the topology perspective this is no longer the primary,
	// but the process didn't find out about this.
	// It is not safe to take backups from tablet in this state
	currentTablet := tm.Tablet()
	if !req.AllowPrimary && currentTablet.Type == topodatapb.TabletType_PRIMARY {
		return errors.New("type PRIMARY cannot take backup. if you really need to do this, rerun the backup command with --allow-primary")
	}

	backupEngine := ""
	if req.BackupEngine != nil {
		backupEngine = *req.BackupEngine
	}

	engine, err := mysqlctl.GetBackupEngine(backupEngine)
	if err != nil {
		return vterrors.Wrap(err, "failed to find backup engine")
	}
	// Get Tablet info from topo so that it is up to date
	tablet, err := tm.TopoServer.GetTablet(ctx, tm.tabletAlias)
	if err != nil {
		return err
	}
	if !req.AllowPrimary && tablet.Type == topodatapb.TabletType_PRIMARY {
		return errors.New("type PRIMARY cannot take backup. if you really need to do this, rerun the backup command with --allow-primary")
	}

	// Create the logger: tee to console and source.
	l := logutil.NewTeeLogger(logutil.NewConsoleLogger(), logger)

	backupParams := mysqlctl.BackupParams{
		Cnf:                  tm.Cnf,
		Mysqld:               tm.MysqlDaemon,
		Logger:               l,
		Concurrency:          int(req.Concurrency),
		IncrementalFromPos:   req.IncrementalFromPos,
		HookExtraEnv:         tm.hookExtraEnv(),
		TopoServer:           tm.TopoServer,
		Keyspace:             tablet.Keyspace,
		Shard:                tablet.Shard,
		TabletAlias:          topoproto.TabletAliasString(tablet.Alias),
		TabletType:           tablet.Type,
		Stats:                backupstats.BackupStats(),
		UpgradeSafe:          req.UpgradeSafe,
		MysqlShutdownTimeout: shutdownTimeout(l, req.MysqlShutdownTimeout),
		BackupEngine:         backupEngine,
		InitSQL:              req.InitSql.CloneVT(),
		IncludeBinlogs:       req.IncludeBinlogs,
	}
	// Refuse an invalid IncludeBinlogs request before the init SQL queries run.
	if err := mysqlctl.ValidateIncludeBinlogs(backupParams); err != nil {
		return err
	}

	// Prevent concurrent backups, and record stats. The init SQL queries are
	// part of the backup, so it begins before they run: a backup that is
	// refused runs none, and the tablet reports the backup while they run.
	backupMode := backupModeOnline
	if engine.ShouldDrainForBackup(req) {
		backupMode = backupModeOffline
	}
	if err := tm.beginBackup(backupMode); err != nil {
		return err
	}
	defer tm.endBackup(backupMode)

	// Perform any requested pre backup initialization queries.
	if err := mysqlctl.ExecuteBackupInitSQL(ctx, &backupParams); err != nil {
		return vterrors.Wrap(err, "failed to execute backup init SQL queries")
	}

	var originalType topodatapb.TabletType
	if engine.ShouldDrainForBackup(req) {
		if err := tm.lock(ctx); err != nil {
			return err
		}
		defer tm.unlock()

		tablet, err := tm.TopoServer.GetTablet(ctx, tm.tabletAlias)
		if err != nil {
			return err
		}
		originalType = tablet.Type
		// The tablet may have been promoted while the backup waited for the lock.
		if !req.AllowPrimary && (originalType == topodatapb.TabletType_PRIMARY || tm.Tablet().Type == topodatapb.TabletType_PRIMARY) {
			return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "tablet became PRIMARY while the backup waited for the action lock")
		}
		backupParams.TabletType = originalType
		// No deferral starts while the backup holds the action lock, but the
		// watcher can end one from a sample taken before the backup: decide the
		// cleanup now.
		deferred := tm.tmState.replicationInitPending()
		// A primary's semi-sync is restored from the policy in effect now, so a
		// policy that can't be read refuses the backup before the type changes.
		// VTOrc reconciles a later policy change once the primary serves again.
		var primarySemiSync SemiSyncAction
		if originalType == topodatapb.TabletType_PRIMARY {
			if primarySemiSync, err = tm.primarySemiSyncAction(ctx, tablet.Tablet); err != nil {
				return err
			}
		}
		// Restore the original type even if the change to BACKUP fails after
		// publishing it.
		defer func() {
			// An earlier error explains why the backup failed; keep it.
			fail := func(err error) {
				if retErr == nil {
					err = vterrors.Wrap(err, "backup completed, but tablet restoration failed")
					retErr = err
				}
				l.Error("Failed to restore tablet after backup", slog.Any("error", err))
			}
			// Each restore step gets a fresh context independent of the RPC. This
			// bounds semi-sync restoration and the primary topology update;
			// subsystem startup and subsequent cleanup may outlive those deadlines.
			withBudget := func(step func(context.Context) error) error {
				ctx, cancel := context.WithTimeout(context.Background(), topo.RemoteOperationTimeout)
				defer cancel()
				return step(ctx)
			}
			// Entering BACKUP turned off semi-sync. A primary turns it back on as
			// its policy required when the backup started, before it serves again.
			restoreSemiSync := originalType == topodatapb.TabletType_PRIMARY && primarySemiSync == SemiSyncActionSet
			if restoreSemiSync {
				if err := withBudget(func(ctx context.Context) error {
					return tm.MysqlDaemon.SetSemiSyncEnabled(ctx, true, true)
				}); err != nil {
					fail(vterrors.Wrapf(err, "failed to restore primary semi-sync, keeping tablet type %v", topodatapb.TabletType_BACKUP))
					return
				}
			}
			// Change our type back to the original value.
			// Original type could be primary so pass in a real value for PrimaryTermStartTime
			bgCtx := context.Background()
			err := withBudget(func(topoCtx context.Context) error {
				return tm.changeTypeLockedWithTopoContext(bgCtx, topoCtx, originalType, DBActionNone, SemiSyncActionNone)
			})
			// The semi-sync monitor runs only on a primary, so it starts once the
			// tablet is PRIMARY locally, even if a later step of the change failed.
			if restoreSemiSync && tm.SemiSyncMonitor != nil && tm.Tablet().Type == topodatapb.TabletType_PRIMARY {
				tm.SemiSyncMonitor.Open()
			}
			if err != nil {
				fail(vterrors.Wrapf(err, "failed to change tablet type from %v to %v", topodatapb.TabletType_BACKUP, originalType))
				return
			}

			// The steps below run while the backup holds the action lock, so a
			// MySQL or topology call that does not return must not keep it.
			replCtx, cancel := context.WithTimeout(context.Background(), topo.RemoteOperationTimeout)
			defer cancel()
			tm.restoreReplicationAfterBackupLocked(replCtx, tablet.Tablet, l, deferred)
		}()

		if err := tm.changeTypeLocked(ctx, topodatapb.TabletType_BACKUP, DBActionNone, SemiSyncActionUnset); err != nil {
			return err
		}
	}

	// Now we can run the backup.
	backupParams.BackupTime = time.Now()
	returnErr := mysqlctl.Backup(ctx, backupParams)

	return returnErr
}

// restoreReplicationAfterBackupLocked points the tablet at the shard's primary again after an
// offline backup, under the action lock: the primary could have changed while the backup ran, which
// can also change whether the tablet sends semi-sync acks. It does nothing on a primary tablet, when
// active reparents are disabled, or when the shard's durability policy cannot be resolved. Nor does
// it on a member of the shard's replication group (groupMemberOfShard): its MySQL replicates through
// the group, which it rejoins through the sync loop or VTOrc, and must not replicate on the default
// channel next to it. With deferred, the tablet's replication initialization is still pending: it
// only restores the semi-sync role that entering BACKUP turned off (see below).
func (tm *TabletManager) restoreReplicationAfterBackupLocked(ctx context.Context, tablet *topodatapb.Tablet, l logutil.Logger, deferred bool) {
	tabletInfo, err := tm.TopoServer.GetTablet(ctx, tablet.Alias)
	if err != nil {
		l.Error("Failed to fetch updated tablet info", slog.Any("error", err))
		return
	}

	// Do not do anything for primary tablets or when active reparenting is disabled
	if mysqlctl.DisableActiveReparents || tabletInfo.Type == topodatapb.TabletType_PRIMARY {
		return
	}

	shardPrimary, err := topotools.GetShardPrimaryForTablet(ctx, tm.TopoServer, tablet)
	if err != nil {
		return
	}

	si, err := tm.TopoServer.GetShard(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		l.Error("Failed to get the shard record", slog.String("keyspace", tablet.Keyspace), slog.String("shard", tablet.Shard), slog.Any("error", err))
		return
	}
	durabilityName, err := tm.TopoServer.GetShardInfoDurability(ctx, si)
	if err != nil {
		l.Error("Failed to get durability policy", slog.String("keyspace", tablet.Keyspace), slog.String("shard", tablet.Shard), slog.Any("error", err))
		return
	}
	durability, err := policy.GetDurabilityPolicy(durabilityName)
	if err != nil {
		l.Error("Failed to get durability with name", slog.String("durability_policy", durabilityName), slog.Any("error", err))
		return
	}
	if groupMemberOfShard(durability, si.GroupReplicationVoters, tabletInfo.Tablet) {
		l.Info("Not configuring replication after the backup: the tablet is a member of the shard's replication group, which it rejoins on its own")
		return
	}

	isSemiSync := policy.IsReplicaSemiSync(durability, shardPrimary.Tablet, tabletInfo.Tablet)
	semiSyncAction, err := tm.convertBoolToSemiSyncAction(ctx, isSemiSync)
	if err != nil {
		l.Error("Failed to convert bool to semisync action", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		return
	}
	// A deferred replication initialization leaves the source to VTOrc,
	// a reparent or an operator, which choose it under the shard lock.
	// This does not hold it, so it only restores the semi-sync role that
	// entering BACKUP turned off, which can restart a running receiver
	// from its configured source. It leaves semi-sync off on a receiver
	// that runs from a source other than the shard primary, which may be
	// the primary a reparent replaces.
	if deferred {
		status, err := tm.MysqlDaemon.ReplicationStatus(ctx)
		if err != nil && !errors.Is(err, mysql.ErrNotReplica) {
			l.Error("Leaving semi-sync off: cannot read the replication status", slog.Any("error", err))
			return
		}
		// A receiver that is connecting acknowledges its source once it connects.
		if err == nil && status.IOState != replication.ReplicationStateStopped && (status.SourceHost != shardPrimary.MysqlHostname || status.SourcePort != shardPrimary.MysqlPort) {
			l.Info("Leaving semi-sync off: replication does not run from the shard primary", slog.String("source", netutil.JoinHostPort(status.SourceHost, status.SourcePort)))
			return
		}
		if err := tm.fixSemiSyncAndReplication(ctx, tabletInfo.Type, semiSyncAction); err != nil {
			l.Error("Failed to restore semi-sync", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		}
		return
	}
	if err := tm.setReplicationSourceLocked(ctx, shardPrimary.Alias, 0, "", false, semiSyncAction, 0); err != nil {
		l.Error("Failed to set replication source", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
	}
}

// primarySemiSyncAction returns the semi-sync action that the shard's
// durability policy requires for the primary.
func (tm *TabletManager) primarySemiSyncAction(ctx context.Context, tablet *topodatapb.Tablet) (SemiSyncAction, error) {
	durabilityName, err := tm.TopoServer.GetShardDurability(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		return SemiSyncActionNone, vterrors.Wrapf(err, "cannot read the durability policy of shard %v/%v", tablet.Keyspace, tablet.Shard)
	}
	durability, err := policy.GetDurabilityPolicy(durabilityName)
	if err != nil {
		return SemiSyncActionNone, vterrors.Wrapf(err, "cannot get durability policy %v", durabilityName)
	}
	return tm.convertBoolToSemiSyncAction(ctx, policy.SemiSyncAckers(durability, tablet) > 0)
}

// RestoreFromBackup deletes all local data and then restores the data from the latest backup [at
// or before the backupTime value if specified]
func (tm *TabletManager) RestoreFromBackup(ctx context.Context, logger logutil.Logger, request *tabletmanagerdatapb.RestoreFromBackupRequest) error {
	var (
		startTime    time.Time
		backupEngine string
		restoreErr   error
	)

	// Declare the hook defer before the lock so it runs after unlock (LIFO).
	// BroadcastHealth intentionally runs outside the action lock so vtgate
	// sees the updated serving state without waiting for the hook to finish.
	defer func() {
		if startTime.IsZero() {
			return
		}
		tm.QueryServiceControl.BroadcastHealth()
		tm.invokeRestoreDoneHook(startTime, restoreErr, backupEngine)
	}()

	if err := tm.lock(ctx); err != nil {
		return err
	}
	defer tm.unlock()

	tablet, err := tm.TopoServer.GetTablet(ctx, tm.tabletAlias)
	if err != nil {
		return err
	}
	if tablet.Type == topodatapb.TabletType_PRIMARY {
		return errors.New("type PRIMARY cannot restore from backup, if you really need to do this, restart vttablet in replica mode")
	}

	// Create the logger: tee to console and source.
	l := logutil.NewTeeLogger(logutil.NewConsoleLogger(), logger)

	// Now we can run restore.
	startTime = time.Now()
	backupEngine, restoreErr = tm.restoreBackupLocked(ctx, l, 0 /* waitForBackupInterval */, true /* deleteBeforeRestore */, request, mysqlShutdownTimeout)

	return restoreErr
}

func (tm *TabletManager) IsBackupRunning() bool {
	return tm._isBackupRunning
}

func (tm *TabletManager) beginBackup(backupMode string) error {
	tm.mutex.Lock()
	defer tm.mutex.Unlock()
	if tm._isBackupRunning {
		return fmt.Errorf("a backup is already running on tablet: %v", tm.tabletAlias)
	}
	// When mode is online we don't take the action lock, so we continue to serve,
	// but let's set _isBackupRunning to true.
	// So that we only allow one online backup at a time.
	// Offline backups also run only one at a time because we take the action lock
	// so this is not really needed in that case, however we are using it to record the state
	tm._isBackupRunning = true
	statsBackupIsRunning.Set([]string{backupMode}, 1)
	return nil
}

func (tm *TabletManager) endBackup(backupMode string) {
	// Now we set _isBackupRunning back to false.
	// Have to take the mutex lock before writing to _ fields.
	tm.mutex.Lock()
	defer tm.mutex.Unlock()
	tm._isBackupRunning = false
	statsBackupIsRunning.Set([]string{backupMode}, 0)
}

func shutdownTimeout(l logutil.Logger, tm *vttime.Duration) time.Duration {
	timeout, ok, err := protoutil.DurationFromProto(tm)
	if err != nil {
		l.Error("failed to parse mysql shutdown timeout, falling back to default", slog.Any("error", err))
		return mysqlShutdownTimeout
	}
	if !ok {
		// Nothing configured, fallback to default
		return mysqlShutdownTimeout
	}
	return timeout
}

// leavesReplicationToGroup returns whether the tablet, which stops being the shard's primary, must
// not be made to replicate from the new primary on the default channel: a member of the shard's
// replication group (groupMemberOfShard), or, on a vttablet that runs Group Replication, a tablet
// whose shard record or policy cannot be read. A tablet that is not a voter of a group's shard
// replicates from the group's primary, as such tablets do. The read does not inherit the caller's
// cancellation, only a short bound of its own.
func (tm *TabletManager) leavesReplicationToGroup(ctx context.Context) bool {
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), groupReplicationTopoReadTimeout)
	defer cancel()
	tablet := tm.Tablet()
	si, err := tm.TopoServer.GetShard(readCtx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		log.Warn("Cannot read the shard record, so cannot tell whether the tablet is a member of the shard's replication group", slog.Any("error", err))
		return groupReplicationEnabled()
	}
	durabilityName, err := tm.TopoServer.GetShardInfoDurability(readCtx, si)
	if err != nil {
		log.Warn("Cannot read the durability policy, so cannot tell whether the tablet is a member of the shard's replication group", slog.Any("error", err))
		return groupReplicationEnabled()
	}
	durability, err := policy.GetDurabilityPolicy(durabilityName)
	if err != nil {
		log.Warn("Cannot resolve the durability policy, so cannot tell whether the tablet is a member of the shard's replication group", slog.String("policy", durabilityName), slog.Any("error", err))
		return groupReplicationEnabled()
	}
	return groupMemberOfShard(durability, si.GroupReplicationVoters, tablet)
}

// groupMemberOfShard returns whether the tablet is a member of its shard's replication group, which
// replicates through the group and never on the default channel: under a group replication policy, a
// listed voter, or, while the shard record lists no voter, a tablet that the policy allows in the
// group (as VTOrc's replicatesThroughGroup). Other tablets of the shard replicate asynchronously from
// the group's primary.
func groupMemberOfShard(durability policy.Durabler, voters []*topodatapb.TabletAlias, tablet *topodatapb.Tablet) bool {
	if !policy.IsGroupReplication(durability) {
		return false
	}
	if len(voters) > 0 {
		return policy.IsVoter(voters, tablet.Alias)
	}
	return policy.IsGroupMember(durability, tablet)
}
