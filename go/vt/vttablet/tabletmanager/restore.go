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
	"fmt"
	"log/slog"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"

	"vitess.io/vitess/go/stats"

	"vitess.io/vitess/go/vt/hook"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
)

// This file handles the initial backup restore upon startup.
// It is only enabled if restore-from-backup is set.

var (
	restoreFromBackup               bool
	restoreFromBackupAllowedEngines []string
	restoreFromBackupTsStr          string
	restoreConcurrency              = 4
	waitForBackupInterval           time.Duration
	restoreWithClone                bool

	statsRestoreBackupTime *stats.String
	statsRestoreBackup     *stats.String
)

// errNoReplicationSource is why finishing a restore defers replication initialization when the restore
// expected replication to catch its data up and none could be started.
var errNoReplicationSource = vterrors.New(vtrpcpb.Code_UNAVAILABLE, "no replication source was available when the restore finished")

func registerRestoreFlags(fs *pflag.FlagSet) {
	utils.SetFlagBoolVar(fs, &restoreFromBackup, "restore-from-backup", restoreFromBackup, "(init restore parameter) will check BackupStorage for a recent backup at startup and start there")
	fs.StringSliceVar(&restoreFromBackupAllowedEngines, "restore-from-backup-allowed-engines", restoreFromBackupAllowedEngines, "(init restore parameter) if set, only backups taken with the specified engines are eligible to be restored")
	utils.SetFlagStringVar(fs, &restoreFromBackupTsStr, "restore-from-backup-ts", restoreFromBackupTsStr, "(init restore parameter) if set, restore the latest backup taken at or before this timestamp. Example: '2021-04-29.133050'")
	utils.SetFlagIntVar(fs, &restoreConcurrency, "restore-concurrency", restoreConcurrency, "(init restore parameter) how many concurrent files to restore at once")
	utils.SetFlagDurationVar(fs, &waitForBackupInterval, "wait-for-backup-interval", waitForBackupInterval, "(init restore parameter) if this is greater than 0, instead of starting up empty when no backups are found, keep checking at this interval for a backup to appear")
	utils.SetFlagBoolVar(fs, &restoreWithClone, "restore-with-clone", restoreWithClone, "(init restore parameter) will restore from a clone, requires either --clone-from-primary or --clone-from-tablet, mutually exclusive with --restore-from-backup")
}

var (
	// Flags for incremental restore (PITR) - new iteration
	restoreToTimestampStr string
	restoreToPos          string
)

func registerIncrementalRestoreFlags(fs *pflag.FlagSet) {
	fs.StringVar(&restoreToTimestampStr, "restore-to-timestamp", restoreToTimestampStr, "(init incremental restore parameter) if set, run a point in time recovery that restores up to the given timestamp, if possible. Given timestamp in RFC3339 format. Example: '2006-01-02T15:04:05Z07:00'")
	fs.StringVar(&restoreToPos, "restore-to-pos", restoreToPos, "(init incremental restore parameter) if set, run a point in time recovery that ends with the given position. This will attempt to use one full backup followed by zero or more incremental backups")
}

func init() {
	servenv.OnParseFor("vtcombo", registerRestoreFlags)
	servenv.OnParseFor("vttablet", registerRestoreFlags)

	servenv.OnParseFor("vtcombo", registerIncrementalRestoreFlags)
	servenv.OnParseFor("vttablet", registerIncrementalRestoreFlags)

	statsRestoreBackupTime = stats.NewString("RestoredBackupTime")
	statsRestoreBackup = stats.NewString("RestorePosition")
}

// RestoreBackup is the main entry point for backup restore. It will either
// work, fail gracefully, or return an error in case of a non-recoverable error.
// It takes the action lock so no RPC interferes.
func (tm *TabletManager) RestoreBackup(
	ctx context.Context,
	logger logutil.Logger,
	waitForBackupInterval time.Duration,
	deleteBeforeRestore bool,
	backupTime time.Time,
	restoreToTimetamp time.Time,
	restoreToPos string,
	allowedBackupEngines []string,
	mysqlShutdownTimeout time.Duration,
) error {
	var (
		err          error
		startTime    time.Time
		backupEngine string
	)

	// Declare the hook defer before the lock so it runs after unlock (LIFO).
	// The hook can block up to 30s and does not need the action lock.
	defer func() {
		if startTime.IsZero() {
			return
		}
		tm.invokeRestoreDoneHook(startTime, err, backupEngine)
	}()

	if lockErr := tm.lock(ctx); lockErr != nil {
		return lockErr
	}
	defer tm.unlock()

	startTime = time.Now()

	req := &tabletmanagerdatapb.RestoreFromBackupRequest{
		BackupTime:           protoutil.TimeToProto(backupTime),
		RestoreToPos:         restoreToPos,
		RestoreToTimestamp:   protoutil.TimeToProto(restoreToTimetamp),
		AllowedBackupEngines: allowedBackupEngines,
	}
	backupEngine, err = tm.restoreBackupLocked(ctx, logger, waitForBackupInterval, deleteBeforeRestore, req, mysqlShutdownTimeout)
	if err != nil {
		return err
	}

	return nil
}

// replicationCatchesUpAfterRestore reports whether replication will catch the restored data up with
// the shard's primary once the restore finishes. That holds for a "NORMAL" keyspace while active
// reparents are enabled and the shard record names another tablet as the primary, whose tablet record
// has a MySQL hostname to replicate from. Without those, initializeReplication starts no replication,
// so the data of an older backup would stay as old as that backup. A shard or primary tablet record
// that cannot be read counts as not catching up.
func (tm *TabletManager) replicationCatchesUpAfterRestore(ctx context.Context, logger logutil.Logger, keyspaceInfo *topo.KeyspaceInfo) bool {
	if keyspaceInfo.KeyspaceType != topodatapb.KeyspaceType_NORMAL || mysqlctl.DisableActiveReparents {
		return false
	}
	tablet := tm.Tablet()
	si, err := tm.TopoServer.GetShard(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		logger.Warn("Restore: cannot read the shard record, so replication is not expected to catch the restored data up",
			slog.String("keyspace", tablet.Keyspace), slog.String("shard", tablet.Shard), slog.Any("error", err))
		return false
	}
	if si.PrimaryAlias == nil || topoproto.TabletAliasEqual(si.PrimaryAlias, tablet.Alias) {
		return false
	}
	primary, err := tm.TopoServer.GetTablet(ctx, si.PrimaryAlias)
	if err != nil {
		logger.Warn("Restore: cannot read the primary tablet record, so replication is not expected to catch the restored data up",
			slog.String("primary", topoproto.TabletAliasString(si.PrimaryAlias)), slog.Any("error", err))
		return false
	}
	return primary.MysqlHostname != ""
}

func (tm *TabletManager) restoreBackupLocked(ctx context.Context, logger logutil.Logger, waitForBackupInterval time.Duration, deleteBeforeRestore bool, request *tabletmanagerdatapb.RestoreFromBackupRequest, mysqlShutdownTimeout time.Duration) (string, error) {
	tablet := tm.Tablet()
	// Try to restore. Depending on the reason for failure, we may be ok.
	// If we're not ok, return an error and the tm will exit the process,
	// causing it to be restarted and the restore retried.

	keyspace := tablet.Keyspace
	keyspaceInfo, err := tm.TopoServer.GetKeyspace(ctx, keyspace)
	if err != nil {
		return "", err
	}

	// For a SNAPSHOT keyspace, we have to look for backups of BaseKeyspace
	// so we will pass the BaseKeyspace in RestoreParams instead of tablet.Keyspace
	if keyspaceInfo.KeyspaceType == topodatapb.KeyspaceType_SNAPSHOT {
		if keyspaceInfo.BaseKeyspace == "" {
			return "", vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, fmt.Sprintf("snapshot keyspace %v has no base_keyspace set", tablet.Keyspace))
		}
		keyspace = keyspaceInfo.BaseKeyspace
		logger.Info("Using base_keyspace to restore keyspace using a backup time",
			slog.String("base_keyspace", keyspace),
			slog.String("keyspace", tablet.Keyspace),
			slog.Time("backup_time", protoutil.TimeFromProto(request.BackupTime).UTC()))
	}

	startTime := protoutil.TimeFromProto(request.BackupTime).UTC()
	if startTime.IsZero() {
		startTime = protoutil.TimeFromProto(keyspaceInfo.SnapshotTime).UTC()
	}

	params := mysqlctl.RestoreParams{
		Cnf:                   tm.Cnf,
		Mysqld:                tm.MysqlDaemon,
		Logger:                logger,
		Concurrency:           restoreConcurrency,
		HookExtraEnv:          tm.hookExtraEnv(),
		DeleteBeforeRestore:   deleteBeforeRestore,
		DbName:                topoproto.TabletDbName(tablet),
		Keyspace:              keyspace,
		Shard:                 tablet.Shard,
		StartTime:             startTime,
		DryRun:                request.DryRun,
		Stats:                 backupstats.RestoreStats(),
		MysqlShutdownTimeout:  mysqlShutdownTimeout,
		AllowedBackupEngines:  request.AllowedBackupEngines,
		CatchesUpAfterRestore: mysqlctl.RestoreFallbackEnabled() && tm.replicationCatchesUpAfterRestore(ctx, logger, keyspaceInfo),
	}
	restoreToTimestamp := protoutil.TimeFromProto(request.RestoreToTimestamp).UTC()
	if request.RestoreToPos != "" && !restoreToTimestamp.IsZero() {
		return "", vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--restore-to-pos and --restore-to-timestamp are mutually exclusive")
	}
	if request.RestoreToPos != "" {
		pos, _, err := replication.DecodePositionMySQL56(request.RestoreToPos)
		if err != nil {
			return "", vterrors.Wrapf(err, "restore failed: unable to decode --restore-to-pos: %s", request.RestoreToPos)
		}
		params.RestoreToPos = pos
	}
	if !restoreToTimestamp.IsZero() {
		// Restore to given timestamp
		params.RestoreToTimestamp = restoreToTimestamp
	}

	rsm := tm.newRestoreStateManager(logger, deleteBeforeRestore)
	rsm.dryRun = params.DryRun

	if ok, err := rsm.start(ctx); !ok || err != nil {
		if err != nil {
			return "", vterrors.Wrap(err, "failed to start restore")
		}
		// Restore cannot be started for a benign reason, e.g. mysqld already
		// has data.
		return "", nil
	}

	// Loop until a backup exists, unless we were told to give up immediately.
	var backupManifest *mysqlctl.BackupManifest
	for {
		backupManifest, err = mysqlctl.Restore(ctx, params)
		if backupManifest != nil && err == nil {
			statsRestoreBackup.Set(replication.EncodePosition(backupManifest.Position))
			statsRestoreBackupTime.Set(backupManifest.BackupTime)
		}
		logger.Info("Restore: got a restore manifest", restoreManifestAttrs(backupManifest, err, waitForBackupInterval)...)
		if waitForBackupInterval == 0 {
			break
		}
		// We only retry a specific set of errors. The rest we return immediately.
		if err != mysqlctl.ErrNoBackup && err != mysqlctl.ErrNoCompleteBackup {
			break
		}

		log.Info("No backup found. Waiting (from --wait-for-backup-interval flag) to check again.", slog.Duration("retry_delay", waitForBackupInterval))
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(waitForBackupInterval):
		}
	}

	var pos replication.Position
	if backupManifest != nil {
		pos = backupManifest.Position
		logger.Info("Restore: position", slog.String("position", replication.EncodePosition(pos)))
	}

	var replCmd replicationCommand
	switch {
	case err == nil && backupManifest != nil:
		// Starting from here we won't be able to recover if we get stopped by a cancelled
		// context. Thus we use the background context to get through to the finish.
		if params.IsIncrementalRecovery() && !params.DryRun {
			// The whole point of point-in-time recovery is that we want to restore up to a given position,
			// and to NOT proceed from that position. We want to disable replication and NOT let the replica catch
			// up with the primary.
			replCmd.action = replicationActionDisable
		} else if keyspaceInfo.KeyspaceType == topodatapb.KeyspaceType_NORMAL {
			// Reconnect to primary only for "NORMAL" keyspaces
			replCmd.action = replicationActionStart
			replCmd.position = &pos
			replCmd.sourceExpected = params.CatchesUpAfterRestore
		}
	case err == mysqlctl.ErrNoBackup:
		// Starting with empty database.
		// We just need to initialize replication
		replCmd.action = replicationActionInitialize
	case err == nil && params.DryRun:
		// Do nothing here, let the rest of code run
		logger.Info("Dry run. No changes made")
	default:
		if err := rsm.abort(); err != nil {
			logger.Error("Failed to abort restore", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		}
		var engine string
		if backupManifest != nil {
			engine = backupManifest.BackupMethod
		}
		return engine, vterrors.Wrap(err, "can't restore backup")
	}

	if params.IsIncrementalRecovery() && !params.DryRun {
		// override
		logger.Info("Restore: will set tablet type to DRAINED as this is a point in time recovery")
		rsm.setNextTabletType(topodatapb.TabletType_DRAINED)
	}

	if err := rsm.finish(ctx, replCmd); err != nil {
		return "", vterrors.Wrap(err, "failed to finish restore")
	}

	var backupEngine string
	if backupManifest != nil {
		backupEngine = backupManifest.BackupMethod
	}

	return backupEngine, nil
}

// restoreManifestAttrs returns the attributes of a restore attempt: the
// fields of the restored backup's manifest m, if there is one, its error, if
// any, and how long the restore waits for a backup before trying again. The
// positions and the backup m was taken from are left out when empty.
// IncrementalDetails is left out too: it is a pointer, which the manifest's
// %v printed as an address.
func restoreManifestAttrs(m *mysqlctl.BackupManifest, err error, waitForBackupInterval time.Duration) []slog.Attr {
	var attrs []slog.Attr
	if m != nil {
		attrs = manifestAttrs(m)
	}
	if err != nil {
		attrs = append(attrs, slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
	}
	return append(attrs, slog.Duration("retry_delay", waitForBackupInterval))
}

func manifestAttrs(m *mysqlctl.BackupManifest) []slog.Attr {
	attrs := []slog.Attr{
		slog.String("backup_name", m.BackupName),
		slog.String("backup_engine", m.BackupMethod),
	}
	if !m.Position.IsZero() {
		attrs = append(attrs, slog.String("position", replication.EncodePosition(m.Position)))
	}
	if !m.PurgedPosition.IsZero() {
		attrs = append(attrs, slog.String("purged_position", replication.EncodePosition(m.PurgedPosition)))
	}
	if !m.FromPosition.IsZero() {
		attrs = append(attrs, slog.String("from_position", replication.EncodePosition(m.FromPosition)))
	}
	if m.FromBackup != "" {
		attrs = append(attrs, slog.String("from_backup", m.FromBackup))
	}
	return append(attrs,
		slog.Bool("incremental", m.Incremental),
		slog.String("manifest_backup_time", m.BackupTime),
		slog.String("manifest_finished_time", m.FinishedTime),
		slog.String("server_uuid", m.ServerUUID),
		slog.String("backup_tablet", m.TabletAlias),
		slog.String("hostname", m.Hostname),
		slog.String("keyspace", m.Keyspace),
		slog.String("shard", m.Shard),
		slog.String("backup_mysql_version", m.MySQLVersion),
		slog.Bool("upgrade_safe", m.UpgradeSafe),
		slog.Bool("includes_binlogs", m.IncludesBinlogs))
}

// restoreFromClone handles the clone-based restore path. It uses the same
// defer-before-lock pattern as RestoreBackup but has no e2e test coverage;
// the clone path is only exercised in production behind a feature gate.
func (tm *TabletManager) restoreFromClone(ctx context.Context, logger logutil.Logger, deleteBeforeRestore bool) error {
	var (
		err       error
		startTime time.Time
	)

	// Declare the hook defer before the lock so it runs after unlock (LIFO).
	defer func() {
		if startTime.IsZero() {
			return
		}
		tm.invokeRestoreDoneHook(startTime, err, "")
	}()

	if lockErr := tm.lock(ctx); lockErr != nil {
		return lockErr
	}
	defer tm.unlock()

	startTime = time.Now()

	err = tm.restoreFromCloneLocked(ctx, logger, deleteBeforeRestore)
	if err != nil {
		return err
	}

	return nil
}

func (tm *TabletManager) restoreFromCloneLocked(
	ctx context.Context,
	logger logutil.Logger,
	deleteBeforeRestore bool,
) error {
	rsm := tm.newRestoreStateManager(logger, deleteBeforeRestore)

	if ok, err := rsm.start(ctx); !ok || err != nil {
		if err != nil {
			return vterrors.Wrap(err, "failed to start restore")
		}
		// Restore cannot be started for a benign reason, e.g. mysqld already
		// has data.
		return nil
	}

	tablet := tm.Tablet()
	// Pass tm.Cnf so clone restore can fall back to a local mysqld restart if
	// CLONE completes but MySQL cannot restart itself.
	// The donor connection's minimal TLS version comes from tm.DBConfigs,
	// which holds the tablet config file's tlsMinVersion as well as the flag.
	pos, err := mysqlctl.CloneFromDonor(ctx, tm.TopoServer, tm.MysqlDaemon, tm.Cnf,
		tm.DBConfigs.TLSMinVersion, tablet.Keyspace, tablet.Shard)
	if err != nil {
		err = vterrors.Wrap(err, "failed to clone from donor")
		if err := rsm.abort(); err != nil {
			logger.Error("Failed to abort restore", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		}
		return err
	}

	statsRestoreBackup.Set(replication.EncodePosition(pos))

	if err := rsm.finish(ctx, replicationCommand{action: replicationActionStart, position: &pos}); err != nil {
		return vterrors.Wrap(err, "failed to finish restore")
	}

	return nil
}

// disableReplication stops and resets replication on the mysql server. It moreover sets impossible replication
// source params, so that the replica can't possibly reconnect. It would take a `CHANGE [MASTER|REPLICATION SOURCE] TO ...` to
// make the mysql server replicate again (available via tm.MysqlDaemon.SetReplicationPosition)
func (tm *TabletManager) disableReplication(ctx context.Context) error {
	if err := tm.MysqlDaemon.StopReplication(ctx, nil); err != nil {
		return vterrors.Wrap(err, "failed to stop replication")
	}
	if err := tm.MysqlDaemon.ResetReplicationParameters(ctx); err != nil {
		return vterrors.Wrap(err, "failed to reset replication")
	}

	if err := tm.setReplicationSourceRecoverable(ctx, "//", 0, 0, false, true); err != nil {
		return vterrors.Wrap(err, "failed to disable replication")
	}

	return nil
}

// startReplication connects restored data to the primary. Restore has already
// set the GTID position to pos, so this only stops and clears the copied
// replication configuration before initializing replication.
func (tm *TabletManager) startReplication(ctx context.Context, logger logutil.Logger, pos replication.Position, tabletType topodatapb.TabletType, sourceExpected bool) error {
	// Stopping and clearing replication cannot revive a receiver, so they do not
	// need the shard lock. Do them even if the context expires.
	if err := tm.MysqlDaemon.StopReplication(context.Background(), nil); err != nil {
		return vterrors.Wrap(err, "failed to stop replication")
	}
	if err := tm.MysqlDaemon.ResetReplicationParameters(context.Background()); err != nil {
		return vterrors.Wrap(err, "failed to reset replication")
	}

	primaryPosStr, err := tm.initializeReplicationUnlessShardLocked(ctx, logger, tabletType, &pos)
	// If we ran into an error while initializing replication, then there is no point in waiting for catch-up.
	if err != nil {
		return err
	}
	// If there is no primary tablet in the shard, we don't need to proceed further. A restore that
	// expected a replication source, such as one that went ahead when it checked for a primary that has
	// since shut down, must not serve the restored data without one.
	if primaryPosStr == "" {
		if sourceExpected && !tm.tmState.replicationInitPending() {
			return tm.deferReplicationInitialization(ctx, logger, errNoReplicationSource, &pos)
		}
		return nil
	}

	primaryPos, err := replication.DecodePosition(primaryPosStr)
	if err != nil {
		return vterrors.Wrapf(err, "can't decode primary replication position: %q", primaryPos)
	}

	if !pos.Equal(primaryPos) {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			status, err := tm.MysqlDaemon.ReplicationStatus(ctx)
			if err != nil {
				return vterrors.Wrap(err, "can't get replication status")
			}
			newPos := status.Position
			if !newPos.Equal(pos) {
				break
			}
			time.Sleep(1 * time.Second)
		}
	}

	return nil
}

func (tm *TabletManager) invokeRestoreDoneHook(startTime time.Time, err error, backupEngine string) {
	stopTime := time.Now()

	h := hook.NewSimpleHook("vttablet_restore_done")
	h.ExtraEnv = tm.hookExtraEnv()
	h.ExtraEnv["TM_RESTORE_DATA_START_TS"] = startTime.UTC().Format(time.RFC3339)
	h.ExtraEnv["TM_RESTORE_DATA_STOP_TS"] = stopTime.UTC().Format(time.RFC3339)
	h.ExtraEnv["TM_RESTORE_DATA_DURATION"] = stopTime.Sub(startTime).String()

	if backupEngine != "" {
		h.ExtraEnv["TM_RESTORE_DATA_BACKUP_ENGINE"] = backupEngine
	}

	if err != nil {
		h.ExtraEnv["TM_RESTORE_DATA_ERROR"] = err.Error()
	}

	// Run the hook synchronously so it completes before either (a) the process
	// exits on restore failure — tm_init.go calls os.Exit immediately, which
	// would kill a background goroutine — or (b) the tablet finishes startup on
	// the success path, where a background goroutine could race with serving.
	//
	// 30s is generous for typical hooks (write a file, emit a metric) while
	// short enough to avoid meaningfully delaying tablet startup.
	hookCtx, hookCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer hookCancel()
	hr := h.ExecuteContext(hookCtx)
	switch hr.ExitStatus {
	case hook.HOOK_SUCCESS:
	case hook.HOOK_DOES_NOT_EXIST:
		log.Info("No vttablet_restore_done hook.")
	case hook.HOOK_TIMEOUT_ERROR:
		log.Warn("vttablet_restore_done hook timed out", slog.Int("exit_status", hr.ExitStatus), slog.String("stderr", hr.Stderr))
	default:
		log.Warn("vttablet_restore_done hook failed", slog.Int("exit_status", hr.ExitStatus), slog.String("stderr", hr.Stderr))
	}
}

type replicationAction int

const (
	replicationActionNone replicationAction = iota
	replicationActionDisable
	replicationActionInitialize
	replicationActionStart
)

// newRestoreStateManager returns a new restoreStateManager, used to perform
// restore functionality that is common across restore methods.
func (tm *TabletManager) newRestoreStateManager(logger logutil.Logger, deleteBeforeRestore bool) *restoreStateManager {
	return &restoreStateManager{
		deleteBeforeRestore: deleteBeforeRestore,
		logger:              logger,
		tm:                  tm,
	}
}

// replicationCommand contains instructions for initializing, starting, or
// disabling replication.
type replicationCommand struct {
	// action is the replication action to take.
	action replicationAction
	// position is used by the replicationActionStart action.
	position *replication.Position
	// sourceExpected is used by the replicationActionStart action. It means that the restore went ahead
	// expecting replication to catch the restored data up, so finishing it defers replication
	// initialization, instead of serving the restored data, if no replication source is available.
	sourceExpected bool
}

// restoreState represents the state of a restoreStateManager.
type restoreState int

const (
	// restoreNotStarted is the initial state of a restore.
	restoreNotStarted restoreState = iota
	// restoreStarted is used to indicate a restore has started.
	restoreStarted
	// restoreDone is used to indicate a restore is either
	// finished or aborted.
	restoreDone
)

// restoreStateManager is used by restore methods (RestoreBackup, restoreClone)
// to perform common routines, such as transitioning the tablet type to and from
// RESTORE, and setting up replication.
type restoreStateManager struct {
	deleteBeforeRestore bool
	// dryRun is set when the restore does not change any data.
	dryRun bool
	logger logutil.Logger
	tm     *TabletManager

	state restoreState

	prevTabletType topodatapb.TabletType
	nextTabletType topodatapb.TabletType
}

// abort reverts the tablet type to its previous state.
func (rt *restoreStateManager) abort() error {
	if rt.state != restoreStarted {
		return vterrors.New(vtrpcpb.Code_INTERNAL, "restore cannot be aborted in current state")
	}

	// Transition to previous tablet type.
	if err := rt.tm.tmState.ChangeTabletType(context.Background(), rt.prevTabletType, DBActionNone); err != nil {
		return vterrors.Wrapf(err, "failed to change tablet type to %q", topoproto.TabletTypeLString(rt.prevTabletType))
	}

	// Mark the state as done.
	rt.state = restoreDone

	return nil
}

// finish completes the restore by reverting the tablet type to its next state
// (either previous state or a different state requested by setNextTabletType),
// and performs the supplied replication command.
func (rt *restoreStateManager) finish(ctx context.Context, replCmd replicationCommand) error {
	if rt.state != restoreStarted {
		return vterrors.New(vtrpcpb.Code_INTERNAL, "restore cannot be finished in current state")
	}

	// The restored data replaces what an earlier deferred replication
	// initialization was for, and replCmd decides replication for it. A dry
	// run leaves the data, and the deferred initialization, unchanged.
	if !rt.dryRun {
		rt.tm.tmState.cancelReplicationInit(ctx)
	}

	// Perform replication command.
	switch replCmd.action {
	case replicationActionDisable:
		rt.logger.Info("Restore: disabling replication")
		if err := rt.tm.disableReplication(context.Background()); err != nil {
			return vterrors.Wrap(err, "failed to disable replication")
		}
	case replicationActionInitialize:
		if _, err := rt.tm.initializeReplicationUnlessShardLocked(ctx, rt.logger, rt.prevTabletType, nil); err != nil {
			return vterrors.Wrap(err, "failed to initialize replication")
		}
	case replicationActionStart:
		if replCmd.position == nil {
			return vterrors.New(vtrpcpb.Code_INTERNAL, "cannot start replication with nil position")
		}
		rt.logger.Info("Restore: starting replication at position", slog.String("position", replication.EncodePosition(*replCmd.position)))
		if err := rt.tm.startReplication(ctx, rt.logger, *replCmd.position, rt.prevTabletType, replCmd.sourceExpected); err != nil {
			return vterrors.Wrapf(err, "failed to start replication with position %q", replCmd.position.String())
		}
	}

	// Transition to next tablet type.
	if err := rt.tm.tmState.ChangeTabletType(context.Background(), rt.nextTabletType, DBActionNone); err != nil {
		return vterrors.Wrapf(err, "failed to change tablet type to %q", topoproto.TabletTypeLString(rt.nextTabletType))
	}

	// Mark the state as done.
	rt.state = restoreDone

	return nil
}

// start the restore by changing the tablet type to RESTORE.
//
// Returns true with nil error if the tablet type is successfully changed to
// RESTORE.
//
// Returns false with nil error if the restore cannot be restarted for a benign
// reason, such as data already exists.
//
// Returns false with error if the restore cannot be started at this time (e.g.
// failed to check if data already exists) or the tablet type could not be
// changed to restore.
func (rt *restoreStateManager) start(ctx context.Context) (bool, error) {
	if rt.state != restoreNotStarted {
		return false, vterrors.New(vtrpcpb.Code_INTERNAL, "restore cannot be started in current state")
	}

	if rt.tm.Cnf == nil {
		return false, vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "cannot perform restore without my.cnf, please restart vttablet with a my.cnf file specified")
	}

	// Check whether we're going to restore before changing to RESTORE type,
	// so we keep our PrimaryTermStartTime (if any) if we aren't actually restoring.
	ok, err := mysqlctl.ShouldRestore(ctx, rt.logger, rt.tm.Cnf, rt.tm.MysqlDaemon,
		topoproto.TabletDbName(rt.tm.Tablet()), rt.deleteBeforeRestore)
	if err != nil {
		return false, vterrors.Wrap(err, "failed to check if should restore")
	}
	if !ok {
		rt.logger.Info("Attempting to restore, but mysqld already contains data. Assuming vttablet was just restarted.")
		return false, nil
	}

	// Store previous tablet type so we can revert back to it later.
	prevTabletType := rt.tm.Tablet().Type
	// We should not become primary after restore, because that would incorrectly
	// start a new primary term, and it's likely our data dir will be out of date.
	if prevTabletType == topodatapb.TabletType_PRIMARY {
		prevTabletType = rt.tm.baseTabletType
	}
	rt.prevTabletType = prevTabletType

	// Prepare next tablet type to transition to from RESTORE state.
	nextTabletType := prevTabletType
	// If we had type BACKUP or RESTORE it's better to set our type to the init-tablet-type to make result of the restore
	// similar to completely clean start from scratch.
	if (prevTabletType == topodatapb.TabletType_BACKUP || prevTabletType == topodatapb.TabletType_RESTORE) && initTabletType != "" {
		initType, err := topoproto.ParseTabletType(initTabletType)
		if err == nil {
			nextTabletType = initType
		}
	}
	rt.nextTabletType = nextTabletType

	// Transition to RESTORE state.
	if err := rt.tm.tmState.ChangeTabletType(ctx, topodatapb.TabletType_RESTORE, DBActionNone); err != nil {
		return false, err
	}

	// Mark the state as started.
	rt.state = restoreStarted

	return true, nil
}

func (rt *restoreStateManager) setNextTabletType(nextTabletType topodatapb.TabletType) {
	rt.nextTabletType = nextTabletType
}
