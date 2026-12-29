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

package mysqlctl

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/textutil"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// This file handles the backup and restore related code

const (
	// the three bases for files to restore
	backupInnodbDataHomeDir     = "InnoDBData"
	backupInnodbLogGroupHomeDir = "InnoDBLog"
	backupBinlogDir             = "BinLog"
	// backupBinlogStripped marks binlogs stored as binlog.<seq> in BinlogFileEntries,
	// restored under the target's binlog basename.
	backupBinlogStripped = "BinLogStripped"
	backupData           = "Data"

	// backupManifestFileName is the MANIFEST file name within a backup.
	backupManifestFileName = "MANIFEST"
	// RestoreState is the name of the sentinel file used to detect whether a previous restore
	// terminated abnormally
	RestoreState = "restore_in_progress"
	// BackupTimestampFormat is the format in which we save BackupTime and FinishedTime
	BackupTimestampFormat = "2006-01-02.150405"

	// closeTimeout is the timeout for closing backup files after writing.
	// The value is a bit arbitrary. How long does it make sense to wait for a Close()? With a cloud-based implementation,
	// network might be an issue. _Seconds_ are probably too short. The whereabouts of a minute us a reasonable value.
	closeTimeout = 1 * time.Minute
)

const (
	// replicationStartDeadline is the deadline for starting replication
	replicationStartDeadline = 30

	// maxRestoreAttempts bounds the total number of restore attempts (the initial attempt plus
	// fallbacks to successively older backups). It prevents an unbounded walk back through
	// history when many recent backups are unusable.
	maxRestoreAttempts = 3
)

var (
	// ErrNoBackup is returned when there is no backup.
	ErrNoBackup = errors.New("no available backup")

	// ErrNoCompleteBackup is returned when there is at least one backup,
	// but none of them are complete.
	ErrNoCompleteBackup = errors.New("backup(s) found but none are complete")

	// backupStorageCompress can be set to false to not use gzip
	// on the backups.
	backupStorageCompress = true

	// backupCompressBlockSize is the splitting size for each
	// compressed block
	backupCompressBlockSize = 250000

	// backupCompressBlocks is the number of blocks that are processed
	// once before the writer blocks
	backupCompressBlocks = 2

	// restoreFallbackToOlderBackup makes a failed restore fall back to the next-older
	// complete backup instead of failing.
	restoreFallbackToOlderBackup = false
)

// RestoreFallbackEnabled reports whether --restore-fallback-to-older-backup is set.
func RestoreFallbackEnabled() bool {
	return restoreFallbackToOlderBackup
}

// EmptyBackupMessage is logged when a backup has no new data to back up.
const EmptyBackupMessage = "no new data to backup, skipping it"

func init() {
	for _, cmd := range []string{"vtcombo", "vttablet", "vttestserver", "vtbackup", "vtctld"} {
		servenv.OnParseFor(cmd, registerBackupFlags)
	}
	// Only these binaries restore backups.
	for _, cmd := range []string{"vttablet", "vtbackup"} {
		servenv.OnParseFor(cmd, registerRestoreFlags)
	}
}

func FormatRFC3339(t time.Time) string {
	return t.Format(time.RFC3339)
}

func ParseRFC3339(timestamp string) (time.Time, error) {
	return time.Parse(time.RFC3339, timestamp)
}

func ParseBinlogTimestamp(timestamp string) (time.Time, error) {
	return time.Parse("060102 15:04:05", timestamp)
}

func registerBackupFlags(fs *pflag.FlagSet) {
	utils.SetFlagBoolVar(fs, &backupStorageCompress, "backup-storage-compress", backupStorageCompress, "if set, the backup files will be compressed.")
	utils.SetFlagIntVar(fs, &backupCompressBlockSize, "backup-storage-block-size", backupCompressBlockSize, "if backup-storage-compress is true, backup-storage-block-size sets the byte size for each block while compressing (default is 250000).")
	utils.SetFlagIntVar(fs, &backupCompressBlocks, "backup-storage-number-blocks", backupCompressBlocks, "if backup-storage-compress is true, backup-storage-number-blocks sets the number of blocks that can be processed, in parallel, before the writer blocks, during compression (default is 2). It should be equal to the number of CPUs available for compression.")
}

func registerRestoreFlags(fs *pflag.FlagSet) {
	utils.SetFlagBoolVar(fs, &restoreFallbackToOlderBackup, "restore-fallback-to-older-backup", restoreFallbackToOlderBackup, fmt.Sprintf("if set, a restore whose selected backup fails falls back to the next-older complete backup, for at most %d attempts in total. Only a full-backup restore falls back, and only if replication then catches the restored data up and the failed restore had already started changing data. Point-in-time and incremental restores never fall back. vttablet also requires --enable-replication-reporter or --heartbeat-enable.", maxRestoreAttempts))
}

// Backup is the main entry point for a backup:
// - uses the BackupStorage service to store a new backup
// - shuts down Mysqld during the backup
// - remember if we were replicating, restore the exact same state
func Backup(ctx context.Context, params BackupParams) error {
	if params.Stats == nil {
		params.Stats = backupstats.NoStats()
	}
	if err := ValidateIncludeBinlogs(params); err != nil {
		return err
	}

	startTs := time.Now()
	backupDir := GetBackupDir(params.Keyspace, params.Shard)
	name := fmt.Sprintf("%v.%v", params.BackupTime.UTC().Format(BackupTimestampFormat), params.TabletAlias)
	// Start the backup with the BackupStorage.
	bs, err := backupstorage.GetBackupStorage()
	if err != nil {
		return vterrors.Wrap(err, "unable to get backup storage")
	}
	defer bs.Close()

	// Scope bsStats to selected storage engine.
	bsStats := params.Stats.Scope(
		backupstats.Component(backupstats.BackupStorage),
		backupstats.Implementation(
			textutil.Title(backupstorage.BackupStorageImplementation),
		),
	)
	bs = bs.WithParams(backupstorage.Params{
		Logger: params.Logger,
		Stats:  bsStats,
	})

	bh, err := bs.StartBackup(ctx, backupDir, name)
	if err != nil {
		return vterrors.Wrap(err, "StartBackup failed")
	}
	params.Logger.Info("Starting backup", slog.String("backup_name", bh.Name()))

	// Scope stats to selected backup engine.
	beParams := params.Copy()
	beParams.Stats = params.Stats.Scope(
		backupstats.Component(backupstats.BackupEngine),
		backupstats.Implementation(textutil.Title(backupEngineImplementation)),
	)
	var be BackupEngine
	if isIncrementalBackup(beParams) {
		// Incremental backups are always done via 'builtin' engine, which copies
		// appropriate binlog files.
		be = BackupRestoreEngineMap[builtinBackupEngineName]
	} else {
		be, err = GetBackupEngine(params.BackupEngine)
		if err != nil {
			return vterrors.Wrap(err, "failed to find backup engine")
		}
	}

	params.Logger.Info("Using backup engine", slog.String("backup_engine", be.Name()))

	// Take the backup, and either AbortBackup or EndBackup.
	backupResult, err := be.ExecuteBackup(ctx, beParams, bh)
	logger := params.Logger
	var finishErr error
	switch backupResult {
	case BackupUnusable:
		logger.Error("backup is not usable, aborting it", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		finishErr = bh.AbortBackup(ctx)
	case BackupEmpty:
		logger.Info(EmptyBackupMessage)
		// While an empty backup is considered "successful", it should leave no trace.
		// We therefore ensire to clean up an backup files/directories/entries.
		finishErr = bh.AbortBackup(ctx)
	case BackupUsable:
		finishErr = bh.EndBackup(ctx)
	}
	if err != nil {
		if finishErr != nil {
			// We have a backup error, and we also failed
			// to finish the backup: just log the backup
			// finish error, return the backup error.
			logger.Error("failed to finish backup", slog.Any("error", finishErr), slog.String("error_code", vterrors.Code(finishErr).String()))
		}
		return err
	}

	// The backup worked, so just return the finish error, if any.
	backupstats.DeprecatedBackupDurationS.Set(int64(time.Since(startTs).Seconds()))
	params.Stats.Scope(backupstats.Operation("Backup")).TimedIncrement(time.Since(startTs))
	return finishErr
}

// ParseBackupName parses the backup name for a given dir/name, according to
// the format generated by mysqlctl.Backup. An error is returned only if the
// backup name does not have the expected number of parts; errors parsing the
// timestamp and tablet alias are logged, and a nil value is returned for those
// fields in case of error.
func ParseBackupName(dir string, name string) (backupTime *time.Time, alias *topodatapb.TabletAlias, err error) {
	parts := strings.Split(name, ".")
	if len(parts) != 3 {
		return nil, nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "cannot backup name %s, expected <date>.<time>.<tablet_alias>", name)
	}

	// parts[0]: date part of BackupTimestampFormat
	// parts[1]: time part of BackupTimestampFormat
	// parts[2]: tablet alias
	timestamp := strings.Join(parts[:2], ".")
	aliasStr := parts[2]

	btime, err := time.Parse(BackupTimestampFormat, timestamp)
	if err != nil {
		log.Error("error parsing backup time", slog.String("dir", dir), slog.String("backup_name", name), slog.Any("error", err))
	} else {
		backupTime = &btime
	}

	alias, err = topoproto.ParseTabletAlias(aliasStr)
	if err != nil {
		log.Error("error parsing tablet alias", slog.String("dir", dir), slog.String("backup_name", name), slog.Any("error", err))
		alias = nil
	}

	return backupTime, alias, nil
}

// checkNoDB makes sure there is no user data already there.
// Used by Restore, as we do not want to destroy an existing DB.
// The user's database name must be given since we ignore all others.
// Returns (true, nil) if the specified DB doesn't exist.
// Returns (false, nil) if the check succeeds but the condition is not
// satisfied (there is a DB).
// Returns (false, non-nil error) if one occurs while trying to perform the check.
func checkNoDB(ctx context.Context, mysqld MysqlDaemon, dbName string) (bool, error) {
	qr, err := mysqld.FetchSuperQuery(ctx, "SHOW DATABASES")
	if err != nil {
		return false, vterrors.Wrap(err, "checkNoDB failed")
	}

	for _, row := range qr.Rows {
		if row[0].ToString() == dbName {
			// found active db
			log.Warn("checkNoDB failed, found active db", slog.String("db_name", dbName))
			return false, nil
		}
	}
	return true, nil
}

// removeExistingFiles will delete existing files in the data dir to prevent
// conflicts with the restored archive. In particular, binlogs can be created
// even during initial bootstrap, and these can interfere with configuring
// replication if kept around after the restore.
func removeExistingFiles(cnf *Mycnf) error {
	paths := map[string]string{
		"BinLogPath.*":          cnf.BinLogPath,
		"DataDir":               cnf.DataDir,
		"InnodbDataHomeDir":     cnf.InnodbDataHomeDir,
		"InnodbLogGroupHomeDir": cnf.InnodbLogGroupHomeDir,
		"RelayLogPath.*":        cnf.RelayLogPath,
		"RelayLogIndexPath":     cnf.RelayLogIndexPath,
		"RelayLogInfoPath":      cnf.RelayLogInfoPath,
	}
	for name, path := range paths {
		if path == "" {
			return vterrors.Errorf(vtrpc.Code_UNKNOWN, "can't remove existing files: %v is unknown", name)
		}

		if strings.HasSuffix(name, ".*") {
			// These paths are actually filename prefixes, not directories.
			// An extension of the form ".###" is appended by mysqld.
			path += ".*"
			log.Info("Restore: removing files", slog.String("mycnf_field", name), slog.String("path", path))
			matches, err := filepath.Glob(path)
			if err != nil {
				return vterrors.Wrapf(err, "can't expand path glob %q", path)
			}
			for _, match := range matches {
				if err := os.Remove(match); err != nil {
					return vterrors.Wrapf(err, "can't remove existing file from %v (%v)", name, match)
				}
			}
			continue
		}

		// Regular directory: delete recursively.
		if _, err := os.Stat(path); os.IsNotExist(err) {
			log.Info("Restore: skipping removal of nonexistent path", slog.String("mycnf_field", name), slog.String("path", path))
			continue
		}
		log.Info("Restore: removing files", slog.String("mycnf_field", name), slog.String("path", path))
		if err := os.RemoveAll(path); err != nil {
			return vterrors.Wrapf(err, "can't remove existing files in %v (%v)", name, path)
		}
	}
	return nil
}

// ShouldRestore checks whether a database with tables already exists
// and returns whether a restore action should be performed
func ShouldRestore(ctx context.Context, logger logutil.Logger, cnf *Mycnf, mysqld MysqlDaemon,
	dbName string, deleteBeforeRestore bool,
) (bool, error) {
	if deleteBeforeRestore || RestoreWasInterrupted(cnf) {
		return true, nil
	}
	logger.Info("Restore: No " + RestoreState + " file found, checking no existing data is present")
	// Wait for mysqld to be ready, in case it was launched in parallel with us.
	// If this doesn't succeed, we should not attempt a restore
	if err := mysqld.Wait(ctx, cnf); err != nil {
		return false, err
	}
	if err := mysqld.WaitForDBAGrants(ctx, DbaGrantWaitTime); err != nil {
		logger.Error("error waiting for the grants", slog.Any("error", err))
		return false, err
	}
	return checkNoDB(ctx, mysqld, dbName)
}

// ensureRestoredGTIDsMatchManifest makes @@gtid_executed and @@gtid_purged equal
// the backup's GTID position. Both usually match already, because a full backup
// is restored without binary logs, but Xtrabackup 2.4 restores @@gtid_purged as
// of the backup. If the backup includes binary logs, it only checks them and
// @@gtid_executed. This runs before the restore state file is removed, so a restore
// interrupted while resetting GTIDs is started again.
func ensureRestoredGTIDsMatchManifest(ctx context.Context, manifest *BackupManifest, params *RestoreParams) error {
	if manifest == nil {
		return nil
	}
	if manifest.IncludesBinlogs {
		// gtid_purged now comes from the first restored binlog, and setting it would
		// RESET the binlogs away; check gtid_executed instead.
		return verifyRestoredBinlogs(ctx, params.Mysqld, params.Cnf, manifest.Position)
	}
	if manifest.Position.GTIDSet == nil {
		return nil
	}
	purged, err := params.Mysqld.GetGTIDPurged(ctx)
	if err != nil {
		return vterrors.Wrapf(err, "failed to read gtid_purged after restore")
	}
	executed, err := params.Mysqld.PrimaryPosition(ctx)
	if err != nil {
		return vterrors.Wrapf(err, "failed to read gtid_executed after restore")
	}
	if purged.Equal(manifest.Position) && executed.Equal(manifest.Position) {
		return nil
	}
	params.Logger.Info("Restore: GTIDs do not equal the manifest's GTID position. Setting them",
		slog.String("executed", executed.String()),
		slog.String("purged", purged.String()),
		slog.String("position", manifest.Position.String()),
	)
	if err := params.Mysqld.SetReplicationPosition(ctx, manifest.Position); err != nil {
		return vterrors.Wrap(err, "error setting replication position")
	}
	return nil
}

// Restore is the main entry point for backup restore.  If there is no
// appropriate backup on the BackupStorage, Restore logs an error
// and returns ErrNoBackup. Any other error is returned.
func Restore(ctx context.Context, params RestoreParams) (*BackupManifest, error) {
	if params.Stats == nil {
		params.Stats = backupstats.NoStats()
	}

	startTs := time.Now()
	// find the right backup handle: most recent one, with a MANIFEST
	params.Logger.Info("Restore: looking for a suitable backup to restore")
	bs, err := backupstorage.GetBackupStorage()
	if err != nil {
		return nil, err
	}
	defer bs.Close()

	// Scope bsStats to selected storage engine.
	bsStats := params.Stats.Scope(
		backupstats.Component(backupstats.BackupStorage),
		backupstats.Implementation(
			textutil.Title(backupstorage.BackupStorageImplementation),
		),
	)
	bs = bs.WithParams(backupstorage.Params{
		Logger: params.Logger,
		Stats:  bsStats,
	})

	// Backups are stored in a directory structure that starts with
	// <keyspace>/<shard>
	backupDir := GetBackupDir(params.Keyspace, params.Shard)
	bhs, err := bs.ListBackups(ctx, backupDir)
	if err != nil {
		return nil, vterrors.Wrap(err, "ListBackups failed")
	}

	if len(bhs) == 0 {
		// There are no backups (not even broken/incomplete ones).
		params.Logger.Error("no backup to restore on BackupStorage. Starting up empty.", slog.String("dir", backupDir))
		// Wait for mysqld to be ready, in case it was launched in parallel with us.
		if err = params.Mysqld.Wait(ctx, params.Cnf); err != nil {
			params.Logger.Error("mysqld is not running", slog.Any("error", err))
			return nil, err
		}
		if err = params.Mysqld.WaitForDBAGrants(ctx, DbaGrantWaitTime); err != nil {
			params.Logger.Error("error waiting for the grants", slog.Any("error", err))
			return nil, err
		}
		// Since this is an empty database make sure we start replication at the beginning
		if err := params.Mysqld.ResetReplication(ctx); err != nil {
			params.Logger.Error("error resetting replication. Continuing", slog.Any("error", err))
		}

		// Always return ErrNoBackup
		return nil, ErrNoBackup
	}

	// Restore the selected backup. When --restore-fallback-to-older-backup is set and restoring the
	// latest suitable backup fails (for example a corrupt or unreadable data file that survives
	// per-file retry), fall back to the next-older complete backup and try again, up to
	// maxRestoreAttempts. This only applies to a normal full-backup restore whose data gets caught
	// up afterwards, and only once the engine started changing data; point-in-time and incremental
	// restores never fall back.
	params.excludeBackupNames = make(map[string]bool)

	var (
		restorePath    *RestorePath
		re             RestoreEngine
		backupManifest *BackupManifest
		manifest       *BackupManifest
		// lastRestoreErr is the error of the most recent failed restore attempt.
		lastRestoreErr error
		attempts       int
		// existingDataRemovalStarted is set once any attempt in this call started removing the
		// existing data. The engines set it through reParams.
		existingDataRemovalStarted bool
	)
	for {
		restorePath, err = FindBackupToRestore(ctx, params, bhs)
		if err != nil {
			if lastRestoreErr != nil && errors.Is(err, ErrNoCompleteBackup) {
				// There is no older backup left to fall back to. Return why the last restore failed,
				// since callers retry on ErrNoCompleteBackup without that context.
				return backupManifest, lastRestoreErr
			}
			return nil, err
		}
		if restorePath.IsEmpty() {
			// This condition should not happen; but we validate for sanity
			return nil, vterrors.Errorf(vtrpc.Code_INTERNAL, "empty restore path")
		}
		bh := restorePath.FullBackupHandle()
		var selectedManifest *BackupManifest
		re, selectedManifest, err = GetRestoreEngineAndManifest(ctx, bh)
		if err != nil {
			// Once an attempt removed the data, a backup that cannot be restored for lack of an engine,
			// or of a readable MANIFEST, is one more failed attempt: the next-older backup is the only
			// way left to a tablet with data. Before that, nothing was removed, and the restore fails
			// with the existing data in place.
			if lastRestoreErr == nil {
				return nil, vterrors.Wrap(err, "Failed to find restore engine")
			}
			attempts++
			params.Logger.Warn("Restore: cannot find the restore engine of a backup, falling back to an older backup",
				slog.String("backup_name", bh.Name()),
				slog.Int("attempt", attempts),
				slog.Int("max_attempts", maxRestoreAttempts),
				slog.Any("error", err))
			if attempts >= maxRestoreAttempts || ctx.Err() != nil {
				return backupManifest, lastRestoreErr
			}
			params.excludeBackupNames[bh.Name()] = true
			continue
		}
		backupManifest = selectedManifest
		params.Logger.Info("Restore: found restore path", slog.String("restore_path", restorePath.String()))
		if params.DryRun {
			return nil, nil
		}
		// Incremental backups are always restored by the builtin engine, which
		// rejects a zero concurrency. Other engines ignore Concurrency, so without
		// this check a point-in-time restore would first replace the data with the
		// full backup and only fail once it reached the first incremental backup.
		if len(restorePath.IncrementalBackupHandles()) > 0 && params.Concurrency == 0 {
			return nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "restore concurrency must not be 0")
		}
		// Scope stats to selected backup engine.
		reParams := params.Copy()
		reParams.Stats = params.Stats.Scope(
			backupstats.Component(backupstats.BackupEngine),
			backupstats.Implementation(textutil.Title(backupEngineImplementation)),
		)

		attempts++
		reParams.existingDataRemovalStarted = &existingDataRemovalStarted
		manifest, err = re.ExecuteRestore(ctx, reParams, bh)
		if err == nil {
			break
		}
		// Once the context is done the next attempt could not run either, so it does not fall back.
		// The next restore replaces the existing data, so an attempt must have started removing it.
		// Otherwise the engine refused the restore with that data still in place, and it stays, as it
		// does without fallback. Once an attempt removed the data, later attempts fall back whatever
		// they refuse, since there is no data left to keep.
		if !params.canFallBackToOlderBackup() || attempts >= maxRestoreAttempts || ctx.Err() != nil || !existingDataRemovalStarted {
			return backupManifest, err
		}
		// The selected backup could not be restored. Exclude it and fall back to the next-older
		// complete backup rather than failing to bring the tablet up.
		params.Logger.Warn("Restore: error restoring from backup, falling back to an older backup",
			slog.String("backup_name", bh.Name()),
			slog.Int("attempt", attempts),
			slog.Int("max_attempts", maxRestoreAttempts),
			slog.Any("error", err))
		params.excludeBackupNames[bh.Name()] = true
		lastRestoreErr = err
		if re.ShouldStartMySQLAfterRestore() {
			params.skipBackupsNeedingRunningMysqld = true
		}
	}

	if re.ShouldStartMySQLAfterRestore() { // all engines except mysqlshell since MySQL is always running there
		// mysqld needs to be running in order for mysql_upgrade to work.
		// If we've just restored from a backup from previous MySQL version then mysqld
		// may fail to start due to a different structure of mysql.* tables. The flag
		// --skip-grant-tables ensures that these tables are not read until mysql_upgrade
		// is executed. And since with --skip-grant-tables anyone can connect to MySQL
		// without password, we are passing --skip-networking to greatly reduce the set
		// of those who can connect.
		params.Logger.Info("Restore: starting mysqld for mysql_upgrade")
		// Note Start will use dba user for waiting, this is fine, it will be allowed.
		if err := params.Mysqld.Start(context.Background(), params.Cnf, "--skip-grant-tables", "--skip-networking"); err != nil {
			return backupManifest, err
		}
	}

	params.Logger.Info("Restore: running mysql_upgrade")
	if err := params.Mysqld.RunMysqlUpgrade(ctx); err != nil {
		return backupManifest, vterrors.Wrap(err, "mysql_upgrade failed")
	}

	// The MySQL manual recommends restarting mysqld after running mysql_upgrade,
	// so that any changes made to system tables take effect.
	params.Logger.Info("Restore: restarting mysqld after mysql_upgrade")
	if err := params.Mysqld.Shutdown(context.Background(), params.Cnf, true, params.MysqlShutdownTimeout); err != nil {
		return backupManifest, err
	}
	if err := params.Mysqld.Start(context.Background(), params.Cnf); err != nil {
		return backupManifest, err
	}
	if err = ensureRestoredGTIDsMatchManifest(ctx, manifest, &params); err != nil {
		return backupManifest, err
	}

	if handles := restorePath.IncrementalBackupHandles(); len(handles) > 0 {
		params.Logger.Info("Restore: applying incremental backups", slog.Int("backup_count", len(handles)))
		// Incremental restores are always done via 'builtin' engine, which copies
		// appropriate binlog files.
		builtInRE := BackupRestoreEngineMap[builtinBackupEngineName]
		for _, bh := range handles {
			manifest, err := builtInRE.ExecuteRestore(ctx, params, bh)
			if err != nil {
				return backupManifest, err
			}
			params.Logger.Info("Restore: applied incremental backup", slog.String("position", replication.EncodePosition(manifest.Position)))
		}
		params.Logger.Info("Restore: done applying incremental backups")
	}

	params.Logger.Info("Restore: removing state file")
	if err = removeStateFile(params.Cnf); err != nil {
		return backupManifest, err
	}

	backupstats.DeprecatedRestoreDurationS.Set(int64(time.Since(startTs).Seconds()))
	params.Stats.Scope(backupstats.Operation("Restore")).TimedIncrement(time.Since(startTs))
	params.Logger.Info("Restore: complete")
	return manifest, nil
}

// scanLinesToLogger scans full lines from the given Reader, which is the
// "stdout" or "stderr" stream of command, and sends each one to the given
// Logger, under the stream's name, until EOF.
func scanLinesToLogger(command, stream string, reader io.Reader, logger logutil.Logger, doneFunc func()) {
	defer doneFunc()

	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		if stream == "stderr" {
			logger.Info("command stderr", slog.String("command", command), slog.String("stderr", scanner.Text()))
		} else {
			logger.Info("command stdout", slog.String("command", command), slog.String("stdout", scanner.Text()))
		}
	}
	if err := scanner.Err(); err != nil {
		// This is usually run in a background goroutine, so there's no point
		// returning an error. Just log it.
		if stream == "stderr" {
			logger.Warn("error scanning lines from command stderr", slog.String("command", command), slog.Any("error", err))
		} else {
			logger.Warn("error scanning lines from command stdout", slog.String("command", command), slog.Any("error", err))
		}
	}
}

func ExecuteBackupInitSQL(ctx context.Context, params *BackupParams) error {
	if params == nil || params.InitSQL == nil || len(params.InitSQL.Queries) == 0 { // Nothing to do
		return nil
	}
	if len(params.InitSQL.TabletTypes) == 0 {
		return errors.New("backup init SQL queries provided but no tablet types on which to run them")
	}
	if !topoproto.IsTypeInList(params.TabletType, params.InitSQL.TabletTypes) {
		params.Logger.Info("Skipping backup init SQL queries as the backup tablet type is not in the provided list",
			slog.Any("queries", params.InitSQL.Queries),
			slog.String("tablet_type", params.TabletType.String()),
			slog.Any("tablet_types", topoproto.MakeStringTypeUnsortedList(params.InitSQL.TabletTypes)))
		return nil
	}
	initTimeout, ok, err := protoutil.DurationFromProto(params.InitSQL.Timeout)
	if err != nil {
		return vterrors.Wrapf(err, "invalid init SQL timeout value provided: %v", params.InitSQL.Timeout)
	}
	if !ok || initTimeout == 0 {
		return vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "backup init SQL queries provided but no timeout provided -- this is dangerous and not allowed")
	}
	queriesCSV := strings.Join(params.InitSQL.Queries, ", ")
	params.Logger.Info("Executing init SQL queries",
		slog.Any("queries", params.InitSQL.Queries),
		slog.Duration("timeout", initTimeout),
		slog.Bool("fail_on_error", params.InitSQL.FailOnError))
	initCtx, cancel := context.WithTimeout(ctx, initTimeout)
	defer cancel()
	// Disable super_read_only before executing init SQL queries, because MySQL
	// may have been started with super-read-only enabled via my.cnf.
	resetFunc, err := params.Mysqld.SetSuperReadOnly(initCtx, false)
	if err != nil {
		if sqlErr, ok := errors.AsType[*sqlerror.SQLError](err); ok && sqlErr.Number() == sqlerror.ERUnknownSystemVariable {
			params.Logger.Info("Server does not support super_read_only, continuing with init SQL queries", slog.Any("error", err))
		} else if params.InitSQL.FailOnError {
			return vterrors.Wrap(err, "failed to disable super_read_only for init SQL queries")
		} else {
			params.Logger.Info("Failed to disable super_read_only for init SQL queries. Will still attempt init SQL queries as fail-on-error is false", slog.Any("error", err))
		}
	}
	if resetFunc != nil {
		defer func() {
			if err := resetFunc(); err != nil {
				params.Logger.Error("Failed to reset super_read_only after init SQL queries", slog.Any("error", err))
			}
		}()
	}
	// Each entry is operator written SQL and may hold several statements.
	// The connection is discarded afterwards: operator-supplied queries may change
	// session state (e.g. sql_mode) that must not leak into the pooled connections
	// Vitess uses for its own SQL.
	if err := params.Mysqld.ExecuteSuperQueryListMulti(initCtx, params.InitSQL.Queries); err != nil {
		if params.InitSQL.FailOnError {
			return vterrors.Wrapf(err, "failed to execute init SQL queries %q and instructed to fail backup in this case", queriesCSV)
		}
		select {
		case <-initCtx.Done():
			params.Logger.Info("Canceling init SQL work due to hitting the configured timeout or the backup itself having been canceled", slog.Duration("timeout", initTimeout))
		default:
			params.Logger.Info("Failed to execute init SQL queries", slog.Any("queries", params.InitSQL.Queries), slog.Any("error", err))
		}
		params.Logger.Info("Continuing with backup after failed init SQL work as fail-on-error is false")
		return nil
	}
	params.Logger.Info("Successfully completed init SQL queries", slog.Any("queries", params.InitSQL.Queries))
	return nil
}
