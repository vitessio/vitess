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
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/os2"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// backupEngineImplementation is the implementation to use for BackupEngine
var backupEngineImplementation = builtinBackupEngineName

// BackupResult classifies the backup that BackupEngine.ExecuteBackup took.
type BackupResult int

const (
	// BackupUnusable means the backup cannot be used, so it is aborted.
	BackupUnusable BackupResult = iota
	// BackupEmpty means an incremental backup found nothing new to back up.
	BackupEmpty
	// BackupUsable means the engine wrote, closed and finished uploading the
	// whole backup, including its MANIFEST, without any upload errors.
	BackupUsable
)

// BackupEngine is the interface to take a backup with a given engine.
type BackupEngine interface {
	ExecuteBackup(ctx context.Context, params BackupParams, bh backupstorage.BackupHandle) (BackupResult, error)
	ShouldDrainForBackup(req *tabletmanagerdatapb.BackupRequest) bool
	Name() string
}

// BackupParams is the struct that holds all params passed to ExecuteBackup
type BackupParams struct {
	Cnf    *Mycnf
	Mysqld MysqlDaemon
	Logger logutil.Logger
	// Concurrency is the value of -concurrency flag given to Backup command
	// It determines how many files are processed in parallel
	Concurrency int
	// Extra env variables used while stopping and starting mysqld
	HookExtraEnv map[string]string
	// TopoServer, Keyspace and Shard are used to discover primary tablet
	TopoServer *topo.Server
	// Keyspace and Shard are used to infer the directory where backups should be stored
	Keyspace string
	Shard    string
	// TabletAlias is used along with backupTime to construct the backup name
	TabletAlias string
	TabletType  topodatapb.TabletType
	// BackupTime is the time at which the backup is being started
	BackupTime time.Time
	// Position of last known backup. If non empty, then this value indicates the backup should be incremental
	// and as of this position
	IncrementalFromPos string
	// Stats let's backup engines report detailed backup timings.
	Stats backupstats.Stats
	// UpgradeSafe indicates whether the backup is safe for upgrade and created with innodb_fast_shutdown=0
	UpgradeSafe bool
	// MysqlShutdownTimeout defines how long we wait during MySQL shutdown if that is part of the backup process.
	MysqlShutdownTimeout time.Duration
	// BackupEngine allows us to override which backup engine should be used for a request
	BackupEngine string
	// Any SQL that you would like to run before initializing the backup.
	InitSQL *tabletmanagerdatapb.BackupRequest_InitSQL
	// IncludeBinlogs includes the source's binlogs in a full builtin backup.
	IncludeBinlogs bool
	// VerifyPosition, if set, is called with the position that the backup's MANIFEST will record,
	// just before each attempt to write the MANIFEST. An error makes the backup unusable, so it is aborted.
	VerifyPosition func(ctx context.Context, pos replication.Position) error
}

func (b *BackupParams) Copy() BackupParams {
	return BackupParams{
		Cnf:                  b.Cnf,
		Mysqld:               b.Mysqld,
		Logger:               b.Logger,
		Concurrency:          b.Concurrency,
		HookExtraEnv:         b.HookExtraEnv,
		TopoServer:           b.TopoServer,
		Keyspace:             b.Keyspace,
		Shard:                b.Shard,
		TabletAlias:          b.TabletAlias,
		TabletType:           b.TabletType,
		BackupTime:           b.BackupTime,
		IncrementalFromPos:   b.IncrementalFromPos,
		Stats:                b.Stats,
		UpgradeSafe:          b.UpgradeSafe,
		MysqlShutdownTimeout: b.MysqlShutdownTimeout,
		InitSQL:              b.InitSQL,
		IncludeBinlogs:       b.IncludeBinlogs,
		VerifyPosition:       b.VerifyPosition,
	}
}

// verifyPosition calls VerifyPosition, if it is set, with the position that the MANIFEST will record.
func (b *BackupParams) verifyPosition(ctx context.Context, pos replication.Position) error {
	if b.VerifyPosition == nil {
		return nil
	}
	if err := b.VerifyPosition(ctx, pos); err != nil {
		return vterrors.Wrap(err, "not writing the backup MANIFEST")
	}
	return nil
}

// RestoreParams is the struct that holds all params passed to ExecuteRestore
type RestoreParams struct {
	Cnf    *Mycnf
	Mysqld MysqlDaemon
	Logger logutil.Logger
	// Concurrency is the value of --restore-concurrency flag (init restore parameter)
	// It determines how many files are processed in parallel
	Concurrency int
	// Extra env variables for pre-restore and post-restore transform hooks
	HookExtraEnv map[string]string
	// DeleteBeforeRestore tells us whether existing data should be deleted before
	// restoring. This is always set to false when starting a tablet with -restore-from-backup,
	// but is set to true when executing a RestoreFromBackup command on an already running vttablet
	DeleteBeforeRestore bool
	// DbName is the name of the managed database / schema
	DbName string
	// Keyspace and Shard are used to infer the directory where backups are stored
	Keyspace string
	Shard    string
	// StartTime: if non-zero, look for a backup that was taken at or before this time
	// Otherwise, find the most recent backup
	StartTime time.Time
	// RestoreToPos hints that a point in time recovery is requested, to recover up to the specific given pos.
	// When empty, the restore is a normal from full backup
	RestoreToPos replication.Position
	// RestoreToTimestamp hints that a  point in time recovery is requested, to recover up to, and excluding, the
	// given timestamp.
	// RestoreToTimestamp and RestoreToPos are mutually exclusive.
	RestoreToTimestamp time.Time
	// When DryRun is set, no restore actually takes place; but some of its steps are validated.
	DryRun bool
	// Stats let's restore engines report detailed restore timings.
	Stats backupstats.Stats
	// MysqlShutdownTimeout defines how long we wait during MySQL shutdown if that is part of the backup process.
	MysqlShutdownTimeout time.Duration
	// AllowedBackupEngines if present will filter out any backups taken with engines not included in the list
	AllowedBackupEngines []string
	// CatchesUpAfterRestore tells that the caller connects the restored data to a source that catches it
	// up, as replication does for a tablet that has a primary to replicate from. A restore only falls
	// back to an older backup when it is set, since nothing would catch up the data of an older backup
	// otherwise.
	CatchesUpAfterRestore bool

	// excludeBackupNames lists the backups that must be skipped when selecting a full backup to restore.
	// Restore adds each backup it fails to restore, so that FindBackupToRestore selects the next-older
	// complete backup instead of retrying one that is corrupt or unreadable.
	excludeBackupNames map[string]bool
	// skipBackupsNeedingRunningMysqld makes FindBackupToRestore skip backups whose engine restores into a
	// running mysqld. Restore sets it once a restore failed with an engine that stops mysqld, which may
	// have left it stopped.
	skipBackupsNeedingRunningMysqld bool
	// existingDataRemovalStarted is set by Restore, and the engine sets what it points to when it is
	// about to remove the tablet's existing data. Restore reads it to know whether a failed attempt
	// left the tablet without that data.
	existingDataRemovalStarted *bool
}

// markExistingDataRemovalStarted tells Restore that the engine is about to remove the tablet's existing
// data. An engine calls it before its first removal, and not earlier, since a restore that fails before
// it leaves the existing data in place.
func (p *RestoreParams) markExistingDataRemovalStarted() {
	if p.existingDataRemovalStarted != nil {
		*p.existingDataRemovalStarted = true
	}
}

func (p *RestoreParams) Copy() RestoreParams {
	return RestoreParams{
		Cnf:                  p.Cnf,
		Mysqld:               p.Mysqld,
		Logger:               p.Logger,
		Concurrency:          p.Concurrency,
		HookExtraEnv:         p.HookExtraEnv,
		DeleteBeforeRestore:  p.DeleteBeforeRestore,
		DbName:               p.DbName,
		Keyspace:             p.Keyspace,
		Shard:                p.Shard,
		StartTime:            p.StartTime,
		RestoreToPos:         p.RestoreToPos,
		RestoreToTimestamp:   p.RestoreToTimestamp,
		DryRun:               p.DryRun,
		Stats:                p.Stats,
		MysqlShutdownTimeout: p.MysqlShutdownTimeout,
	}
}

func (p *RestoreParams) IsIncrementalRecovery() bool {
	if !p.RestoreToPos.IsZero() {
		return true
	}
	if !p.RestoreToTimestamp.IsZero() {
		return true
	}
	return false
}

// canFallBackToOlderBackup reports whether a failed restore may fall back to an older backup.
// Fallback must be enabled with --restore-fallback-to-older-backup, and only a normal full-backup
// restore falls back. Point-in-time and incremental restores must use the exact backup(s)
// resolved for the requested position, so they never fall back. Neither does a restore whose data
// nothing catches up, since the data of an older backup would stay behind.
func (p *RestoreParams) canFallBackToOlderBackup() bool {
	return restoreFallbackToOlderBackup && p.CatchesUpAfterRestore && !p.IsIncrementalRecovery()
}

// RestoreEngine is the interface to restore a backup with a given engine.
// Returns the manifest of a backup if successful, otherwise returns an error
type RestoreEngine interface {
	ExecuteRestore(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle) (*BackupManifest, error)
	ShouldStartMySQLAfterRestore() bool
}

// versionCheckSkipper is an optional interface a RestoreEngine may implement to
// opt out of the MySQL version compatibility check when restoring its backups.
// Engines that don't implement it are treated as requiring the check.
type versionCheckSkipper interface {
	ShouldSkipVersionCheck() bool
}

// BackupRestoreEngine is a combination of BackupEngine and RestoreEngine.
type BackupRestoreEngine interface {
	BackupEngine
	RestoreEngine
}

// BackupRestoreEngineMap contains the registered implementations for
// BackupEngine and RestoreEngine.
var BackupRestoreEngineMap = make(map[string]BackupRestoreEngine)

func init() {
	for _, cmd := range []string{"vtcombo", "vttablet", "vttestserver", "vtctld", "vtbackup"} {
		servenv.OnParseFor(cmd, registerBackupEngineFlags)
	}
}

// isIncrementalBackup is a convenience function to check whether the params indicate an incremental backup request
func isIncrementalBackup(params BackupParams) bool {
	return params.IncrementalFromPos != ""
}

func registerBackupEngineFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &backupEngineImplementation, "backup-engine-implementation", backupEngineImplementation, "Specifies which implementation to use for creating new backups (builtin or xtrabackup). Restores will always be done with whichever engine created a given backup.")
}

// GetBackupEngine returns the BackupEngine implementation that should be used
// to create new backups.
//
// To restore a backup, you should instead get the appropriate RestoreEngine for
// a particular backup by calling GetRestoreEngine().
//
// This must only be called after flags have been parsed.
func GetBackupEngine(backupEngine string) (BackupEngine, error) {
	name := backupEngineImplementation
	if backupEngine != "" {
		name = backupEngine
	}

	be, ok := BackupRestoreEngineMap[name]
	if !ok {
		return nil, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "unknown BackupEngine implementation %q", name)
	}
	return be, nil
}

// GetRestoreEngine returns the RestoreEngine implementation to restore a given backup.
// It reads the MANIFEST file from the backup to check which engine was used to create it.
func GetRestoreEngine(ctx context.Context, backup backupstorage.BackupHandle) (RestoreEngine, error) {
	re, _, err := GetRestoreEngineAndManifest(ctx, backup)
	return re, err
}

// GetRestoreEngineAndManifest returns the RestoreEngine and the BackupManifest
// for a given backup in a single MANIFEST read.
// Note: if BackupMethod is empty (legacy builtin backups), the returned manifest
// will have BackupMethod set to "builtin" — this may differ from what is on disk.
func GetRestoreEngineAndManifest(ctx context.Context, backup backupstorage.BackupHandle) (RestoreEngine, *BackupManifest, error) {
	manifest, err := GetBackupManifest(ctx, backup)
	if err != nil {
		return nil, nil, vterrors.Wrap(err, "can't get backup MANIFEST")
	}
	engine := manifest.BackupMethod
	if engine == "" {
		// The builtin engine is the only one that ever left BackupMethod unset.
		engine = builtinBackupEngineName
		manifest.BackupMethod = engine
	}
	re, ok := BackupRestoreEngineMap[engine]
	if !ok {
		return nil, nil, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "can't restore backup created with %q engine; no such BackupEngine implementation is registered", manifest.BackupMethod)
	}
	return re, manifest, nil
}

// GetBackupManifest returns the common fields of the MANIFEST file for a given backup.
func GetBackupManifest(ctx context.Context, backup backupstorage.BackupHandle) (*BackupManifest, error) {
	manifest := &BackupManifest{}
	if err := getBackupManifestInto(ctx, backup, manifest); err != nil {
		return nil, err
	}
	return manifest, nil
}

// getBackupManifestInto fetches and decodes a MANIFEST file into the specified object.
func getBackupManifestInto(ctx context.Context, backup backupstorage.BackupHandle, outManifest any) error {
	file, err := backup.ReadFile(ctx, backupManifestFileName)
	if err != nil {
		return vterrors.Wrap(err, "can't read MANIFEST")
	}
	defer file.Close()

	if err := json.NewDecoder(file).Decode(outManifest); err != nil {
		return vterrors.Wrap(err, "can't decode MANIFEST")
	}
	return backup.Error()
}

// IncrementalBackupDetails lists some incremental backup specific information
type IncrementalBackupDetails struct {
	FirstTimestamp       string
	FirstTimestampBinlog string
	LastTimestamp        string
	LastTimestampBinlog  string
}

// BackupManifest defines the common fields in the MANIFEST file.
// All backup engines must include at least these fields. They are free to add
// their own custom fields by embedding this struct anonymously into their own
// custom struct, as long as their custom fields don't have conflicting names.
type BackupManifest struct {
	// BackupName is the name of the backup, which is also the name of the directory
	BackupName string

	// BackupMethod is the name of the backup engine that created this backup.
	// If this is empty, the backup engine is assumed to be "builtin" since that
	// was the only engine that ever left this field empty. All new backup
	// engines are required to set this field to the backup engine name.
	BackupMethod string

	// Position is the replication position at which the backup was taken.
	Position replication.Position

	// PurgedPosition stands for purged GTIDs, information that is necessary for PITR recovery. This is specific to MySQL56
	PurgedPosition replication.Position

	// FromPosition is only applicable to incremental backups, and stands for the position from
	// which incremental changes are backed up.
	FromPosition replication.Position

	// FromBackup indicates the backup name on which this incremental backup is based, assumign this is an incremental backup with "auto" pos``
	FromBackup string

	// Incremental indicates whether this is an incremental backup
	Incremental bool

	// BackupTime is when the backup was taken in UTC time (RFC 3339 format)
	BackupTime string

	// FinishedTime is the time (in RFC 3339 format, UTC) at which the backup finished, if known.
	// Some backups may not set this field if they were created before the field was added.
	FinishedTime string

	// ServerUUID identifies the server from which backup was taken
	ServerUUID string

	TabletAlias string

	Hostname string

	Keyspace string

	Shard string

	// MySQLversion is the version of MySQL when the backup was taken.
	MySQLVersion string

	// UpgradeSafe indicates whether the backup is safe to use for an upgrade to a newer MySQL version
	UpgradeSafe bool

	// IncludesBinlogs is true when the backup contains the source's binlogs, which
	// a restore installs and keeps instead of resetting gtid_purged.
	IncludesBinlogs bool `json:",omitempty"`

	// IncrementalDetails is nil for non-incremental backups
	IncrementalDetails *IncrementalBackupDetails
}

func (m *BackupManifest) HashKey() string {
	return fmt.Sprintf("%v/%v/%v/%t/%v", m.BackupMethod, m.Position, m.FromPosition, m.Incremental, m.BackupTime)
}

// ManifestHandleMap is a utility container to map manifests to handles, making it possible to search for, and iterate, handles based on manifests.
type ManifestHandleMap struct {
	mp map[string]backupstorage.BackupHandle
}

func NewManifestHandleMap() *ManifestHandleMap {
	return &ManifestHandleMap{
		mp: map[string]backupstorage.BackupHandle{},
	}
}

// Map assigns a handle to a manifest
func (m *ManifestHandleMap) Map(manifest *BackupManifest, handle backupstorage.BackupHandle) {
	if manifest == nil {
		return
	}
	m.mp[manifest.HashKey()] = handle
}

// Handle returns the backup handles assigned to given manifest
func (m *ManifestHandleMap) Handle(manifest *BackupManifest) (handle backupstorage.BackupHandle) {
	return m.mp[manifest.HashKey()]
}

// Handles returns an ordered list of handles, by given list of manifests
func (m *ManifestHandleMap) Handles(manifests []*BackupManifest) (handles []backupstorage.BackupHandle) {
	handles = make([]backupstorage.BackupHandle, 0, len(manifests))
	for _, manifest := range manifests {
		handles = append(handles, m.mp[manifest.HashKey()])
	}
	return handles
}

// RestorePath is an ordered sequence of backup handles & manifests, that can be used to restore from backup.
// The path could be empty, in which case it's invalid, there's no way to restore. Otherwise, the path
// consists of exactly one full backup, followed by zero or more incremental backups.
type RestorePath struct {
	manifests         []*BackupManifest
	manifestHandleMap *ManifestHandleMap
}

func (p *RestorePath) IsEmpty() bool {
	return len(p.manifests) == 0
}

func (p *RestorePath) Len() int {
	return len(p.manifests)
}

func (p *RestorePath) Add(m *BackupManifest) {
	p.manifests = append(p.manifests, m)
}

// FullBackupHandle returns the single (if any) full backup handle, which is always the first handle in the sequence
func (p *RestorePath) FullBackupHandle() backupstorage.BackupHandle {
	if p.IsEmpty() {
		return nil
	}
	return p.manifestHandleMap.Handle(p.manifests[0])
}

// IncrementalBackupHandles returns an ordered list of backup handles comprising of the incremental (non-full) path
func (p *RestorePath) IncrementalBackupHandles() []backupstorage.BackupHandle {
	if p.IsEmpty() {
		return nil
	}
	return p.manifestHandleMap.Handles(p.manifests[1:])
}

func (p *RestorePath) String() string {
	var sb strings.Builder
	sb.WriteString("RestorePath: [")
	for i, m := range p.manifests {
		if i > 0 {
			sb.WriteString(", ")
		}
		if m.Incremental {
			sb.WriteString("incremental:")
		} else {
			sb.WriteString("full:")
		}
		sb.WriteString(p.manifestHandleMap.Handle(m).Name())
	}
	sb.WriteString("]")
	return sb.String()
}

// findLatestSuccessfulBackup returns the handle and manifest for the last good backup,
// which can be either full or increment
func findLatestSuccessfulBackup(ctx context.Context, logger logutil.Logger, bhs []backupstorage.BackupHandle, excludeBackupName string) (backupstorage.BackupHandle, *BackupManifest, error) {
	for _, bh := range slices.Backward(bhs) {
		if bh.Name() == excludeBackupName {
			// skip this bh. Use case: in an incremental backup, as we look for previous successful backups,
			// the new incremental backup handle is partial: the directory exists, it will show in ListBackups, but
			// the MANIFEST file does nto exist yet. So we avoid the errors/warnings associated with reading this partial backup,
			// and just skip it.
			continue
		}
		// Check that the backup MANIFEST exists and can be successfully decoded.
		bm, err := GetBackupManifest(ctx, bh)
		if err != nil {
			logger.Warn("Possibly incomplete backup on BackupStorage: can't read MANIFEST",
				slog.String("backup_name", bh.Name()),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()))
			continue
		}
		return bh, bm, nil
	}
	return nil, nil, ErrNoCompleteBackup
}

// findLatestSuccessfulBackupPosition returns the position of the last known successful backup
func findLatestSuccessfulBackupPosition(ctx context.Context, params BackupParams, excludeBackupName string) (backupName string, pos replication.Position, err error) {
	bs, err := backupstorage.GetBackupStorage()
	if err != nil {
		return "", pos, err
	}
	defer bs.Close()

	// Backups are stored in a directory structure that starts with
	// <keyspace>/<shard>
	backupDir := GetBackupDir(params.Keyspace, params.Shard)
	bhs, err := bs.ListBackups(ctx, backupDir)
	if err != nil {
		return "", pos, vterrors.Wrap(err, "ListBackups failed")
	}
	bh, manifest, err := findLatestSuccessfulBackup(ctx, params.Logger, bhs, excludeBackupName)
	if err != nil {
		return "", pos, vterrors.Wrap(err, "FindLatestSuccessfulBackup failed")
	}
	pos = manifest.Position
	return bh.Name(), pos, nil
}

// findBackupPosition returns the position of a given backup, assuming the backup exists.
func findBackupPosition(ctx context.Context, params BackupParams, backupName string) (pos replication.Position, err error) {
	bs, err := backupstorage.GetBackupStorage()
	if err != nil {
		return pos, err
	}
	defer bs.Close()

	backupDir := GetBackupDir(params.Keyspace, params.Shard)
	bhs, err := bs.ListBackups(ctx, backupDir)
	if err != nil {
		return pos, vterrors.Wrap(err, "ListBackups failed")
	}
	for _, bh := range bhs {
		if bh.Name() != backupName {
			continue
		}
		manifest, err := GetBackupManifest(ctx, bh)
		if err != nil {
			return pos, vterrors.Wrapf(err, "GetBackupManifest failed for backup: %v", backupName)
		}
		return manifest.Position, nil
	}
	return pos, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "could not find backup %q for %s/%s", backupName, params.Keyspace, params.Shard)
}

// FindBackupToRestore returns a path, a sequence of backup handles, to be restored.
// The returned handles stand for valid backups with complete manifests.
func FindBackupToRestore(ctx context.Context, params RestoreParams, bhs []backupstorage.BackupHandle) (restorePath *RestorePath, err error) {
	// if a StartTime is provided in params, then find a backup that was taken at or before that time
	checkBackupTime := !params.StartTime.IsZero()
	backupDir := GetBackupDir(params.Keyspace, params.Shard)

	manifests := make([]*BackupManifest, len(bhs))
	manifestHandleMap := NewManifestHandleMap()

	mysqlVersion, err := params.Mysqld.GetVersionString(ctx)
	if err != nil {
		return nil, err
	}

	// Let's first populate the manifests
	for i, bh := range bhs {
		// Check that the backup MANIFEST exists and can be successfully decoded.
		bm, err := GetBackupManifest(ctx, bh)
		if err != nil {
			params.Logger.Warn("Possibly incomplete backup on BackupStorage: can't read MANIFEST",
				slog.String("backup_name", bh.Name()),
				slog.String("dir", backupDir),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()))
			continue
		}

		// if allowed backup engine is not empty, we only try to restore from backups taken with the specified backup engines
		if len(params.AllowedBackupEngines) > 0 && !slices.Contains(params.AllowedBackupEngines, bm.BackupMethod) {
			params.Logger.Warn("Ignoring backup because it is using a backup engine that is not allowed",
				slog.String("backup_name", bh.Name()),
				slog.String("backup_engine", bm.BackupMethod))
			continue
		}

		// the manifest is valid
		manifests[i] = bm // manifests's order is insignificant, it will be sorted later on
		manifestHandleMap.Map(bm, bh)
	}
	restorePath = &RestorePath{
		manifestHandleMap: manifestHandleMap,
	}
	if !params.IsIncrementalRecovery() {
		// incremental recovery has its own logic for searching the best full backup. Here we only deal with full backup recovery.
		fullBackupIndex := func() int {
			for index, bm := range slices.Backward(manifests) {
				if bm == nil {
					continue
				}
				if bm.Incremental {
					// We're looking for a full backup
					continue
				}
				bh := manifestHandleMap.Handle(bm)

				// Skip backups that a previous restore attempt already failed on, so we fall back
				// to the next-older complete backup instead of retrying one that is corrupt.
				if params.excludeBackupNames[bh.Name()] {
					params.Logger.Info("Skipping backup excluded after a failed restore attempt",
						slog.String("dir", backupDir),
						slog.String("backup_name", bh.Name()))
					continue
				}

				engineName := bm.BackupMethod
				if engineName == "" {
					// The builtin engine is the only one that ever left BackupMethod unset.
					engineName = builtinBackupEngineName
				}

				// A failed restore with an engine that stops mysqld may have left it stopped, and
				// an engine that restores into a running mysqld cannot restore then.
				if engine, ok := BackupRestoreEngineMap[engineName]; ok && params.skipBackupsNeedingRunningMysqld && !engine.ShouldStartMySQLAfterRestore() {
					params.Logger.Info("Skipping backup whose engine needs a running mysqld after a failed restore",
						slog.String("dir", backupDir),
						slog.String("backup_name", bh.Name()),
						slog.String("backup_engine", engineName))
					continue
				}

				// check if the backup can be used with this MySQL version, unless
				// the engine that created the backup opts out of the version check.
				skipVersionCheck := false
				if skipper, ok := BackupRestoreEngineMap[engineName].(versionCheckSkipper); ok {
					skipVersionCheck = skipper.ShouldSkipVersionCheck()
				}
				if bm.MySQLVersion != "" && !skipVersionCheck {
					if err := validateMySQLVersionUpgradeCompatible(mysqlVersion, bm.MySQLVersion, bm.UpgradeSafe); err != nil {
						params.Logger.Warn("Skipping backup with incompatible MySQL version",
							slog.String("dir", backupDir),
							slog.String("backup_name", bh.Name()),
							slog.String("backup_mysql_version", bm.MySQLVersion),
							slog.Bool("upgrade_safe", bm.UpgradeSafe),
							slog.Any("error", err))
						continue
					}
				}

				switch {
				case checkBackupTime:
					backupTime, err := ParseRFC3339(bm.BackupTime)
					if err != nil {
						params.Logger.Warn("Restore: skipping backup with invalid time",
							slog.String("dir", backupDir),
							slog.String("backup_name", bh.Name()),
							slog.String("manifest_backup_time", bm.BackupTime),
							slog.Any("error", err))
						continue
					}
					// restore to specific time
					if backupTime.Equal(params.StartTime) || backupTime.Before(params.StartTime) {
						params.Logger.Info("Restore: found backup to restore using the specified timestamp",
							slog.String("dir", bh.Directory()),
							slog.String("backup_name", bh.Name()),
							slog.String("backup_timestamp", params.StartTime.Format(BackupTimestampFormat)))
						return index
					}
				default:
					// restore latest full backup
					params.Logger.Info("Restore: found latest backup to restore", slog.String("dir", bh.Directory()), slog.String("backup_name", bh.Name()))
					return index
				}
			}
			return -1
		}()
		if fullBackupIndex < 0 {
			if checkBackupTime {
				params.Logger.Error("No valid backup found before time", slog.String("backup_timestamp", params.StartTime.Format(BackupTimestampFormat)))
			}
			// There is at least one attempted backup, but none could be read.
			// This implies there is data we ought to have, so it's not safe to start
			// up empty.
			return nil, ErrNoCompleteBackup
		}
		// restoring from a single full backup:
		restorePath.Add(manifests[fullBackupIndex])
		return restorePath, nil
	}
	// restore to a position/timestamp (using incremental backups):
	// we calculate a possible restore path based on the manifests. The resulting manifests are
	// a sorted subsequence, with the full backup first, and zero or more incremental backups to follow.
	switch {
	case !params.RestoreToPos.IsZero():
		manifests, err = FindPITRPath(params.RestoreToPos.GTIDSet, manifests)
	case !params.RestoreToTimestamp.IsZero():
		manifests, err = FindPITRToTimePath(params.RestoreToTimestamp, manifests)
	}
	restorePath.manifests = manifests
	if err != nil {
		return nil, err
	}
	return restorePath, nil
}

// See https://github.com/mysql/mysql-server/commit/9a940abe085fc75e1ffe7b72286927fdc9f11207 for the
// importance of this specific version and why downgrades within patches are allowed since that version.
var (
	mysql8035   = ServerVersion{Major: 8, Minor: 0, Patch: 35}
	ltsVersions = []ServerVersion{
		{Major: 5, Minor: 7, Patch: 0},
		{Major: 8, Minor: 0, Patch: 0},
		{Major: 8, Minor: 4, Patch: 0},
	}
)

func validateMySQLVersionUpgradeCompatible(to string, from string, upgradeSafe bool) error {
	// It's always safe to use the same version.
	if to == from {
		return nil
	}

	flavorTo, parsedTo, err := ParseVersionString(to)
	if err != nil {
		return err
	}

	flavorFrom, parsedFrom, err := ParseVersionString(from)
	if err != nil {
		return err
	}

	if flavorTo != flavorFrom {
		return fmt.Errorf("cannot use backup between different flavors: %q vs. %q", from, to)
	}

	if parsedTo == parsedFrom {
		return nil
	}

	// If we're not on the same LTS stream, we have to do additional checks to see if it's safe to
	// to upgrade. It can only be one newer LTS version for the destination and the backup
	// has to be marked as upgrade safe.

	// If something is across different LTS streams and not upgrade safe, we can't use it.
	if !parsedFrom.isSameRelease(parsedTo) {
		if !upgradeSafe {
			if parsedTo.atLeast(parsedFrom) {
				return fmt.Errorf("running MySQL version %q is newer than backup MySQL version %q which is not safe to upgrade", to, from)
			}
			return fmt.Errorf("running MySQL version %q is older than backup MySQL version %q", to, from)
		}

		// Alright, we're across different LTS streams and the backup is upgrade safe.
		// We can only upgrade to the next LTS version.
		for i, ltsVersion := range ltsVersions {
			if parsedFrom.isSameRelease(ltsVersion) {
				if i < len(ltsVersions)-1 && parsedTo.isSameRelease(ltsVersions[i+1]) {
					return nil
				}
				if parsedTo.atLeast(parsedFrom) {
					return fmt.Errorf("running MySQL version %q is too new for backup MySQL version %q", to, from)
				}
				return fmt.Errorf("running MySQL version %q is older than backup MySQL version %q", to, from)
			}
		}
		if parsedTo.atLeast(parsedFrom) {
			return fmt.Errorf("running MySQL version %q is newer than backup MySQL version %q which is not safe to upgrade", to, from)
		}
		return fmt.Errorf("running MySQL version %q is older than backup MySQL version %q", to, from)
	}

	// At this point we know the versions are not the same, but we're withing the same version stream
	// and only the patch version number mismatches.

	// Starting with MySQL 8.0.35, the data dictionary format is stable for 8.0.x, so we can upgrade
	// from 8.0.35 or later here, also if the backup was taken with innodb_fast_shutdown=0.
	// This also applies for any version newer like 8.4.x.
	if parsedFrom.atLeast(mysql8035) && parsedTo.atLeast(mysql8035) {
		return nil
	}

	if !parsedTo.atLeast(parsedFrom) {
		return fmt.Errorf("running MySQL version %q is older than backup MySQL version %q", to, from)
	}

	if upgradeSafe {
		return nil
	}

	return fmt.Errorf("running MySQL version %q is newer than backup MySQL version %q which is not safe to upgrade", to, from)
}

func prepareToRestore(ctx context.Context, params RestoreParams) error {
	// shutdown mysqld if it is running
	params.Logger.Info("Restore: shutdown mysqld")
	if err := params.Mysqld.Shutdown(ctx, params.Cnf, true, params.MysqlShutdownTimeout); err != nil {
		return err
	}

	params.markExistingDataRemovalStarted()
	params.Logger.Info("Restore: deleting existing files")
	if err := removeExistingFiles(params.Cnf); err != nil {
		return err
	}

	params.Logger.Info("Restore: reinit config file")
	if err := params.Mysqld.ReinitConfig(ctx, params.Cnf); err != nil {
		return err
	}
	return nil
}

// create restore state file
func createStateFile(cnf *Mycnf) error {
	// if we start writing content to this file:
	// change RD_ONLY to RDWR
	// change Create to Open
	// rename func to openStateFile
	// change to return a *File
	fname := filepath.Join(cnf.TabletDir(), RestoreState)
	fd, err := os2.Create(fname)
	if err != nil {
		return fmt.Errorf("unable to create file: %v", err)
	}
	if err = fd.Close(); err != nil {
		return fmt.Errorf("unable to close file: %v", err)
	}
	return nil
}

// delete restore state file
func removeStateFile(cnf *Mycnf) error {
	fname := filepath.Join(cnf.TabletDir(), RestoreState)
	if err := os.Remove(fname); err != nil {
		return fmt.Errorf("unable to delete file: %v", err)
	}
	return nil
}

// RestoreWasInterrupted tells us whether a previous restore
// was interrupted and we are now retrying it
func RestoreWasInterrupted(cnf *Mycnf) bool {
	name := filepath.Join(cnf.TabletDir(), RestoreState)
	_, err := os.Stat(name)
	return err == nil
}

// GetBackupDir returns the directory where backups for the
// given keyspace/shard are (or will be) stored
func GetBackupDir(keyspace, shard string) string {
	return fmt.Sprintf("%v/%v", keyspace, shard)
}

// isDbDir returns true if the given directory contains a DB
func isDbDir(p string) bool {
	// db.opt is there
	if _, err := os.Stat(path.Join(p, "db.opt")); err == nil {
		return true
	}

	// Look for at least one database file
	fis, err := os.ReadDir(p)
	if err != nil {
		return false
	}
	for _, fi := range fis {
		if strings.HasSuffix(fi.Name(), ".frm") {
			return true
		}

		// the MyRocks engine stores data in RocksDB .sst files
		// https://github.com/facebook/rocksdb/wiki/Rocksdb-BlockBasedTable-Format
		if strings.HasSuffix(fi.Name(), ".sst") {
			return true
		}

		// .frm files were removed in MySQL 8, so we need to check for two other file types
		// https://dev.mysql.com/doc/refman/8.0/en/data-dictionary-file-removal.html
		if strings.HasSuffix(fi.Name(), ".ibd") {
			return true
		}
		// https://dev.mysql.com/doc/refman/8.0/en/serialized-dictionary-information.html
		if strings.HasSuffix(fi.Name(), ".sdi") {
			return true
		}
	}

	return false
}

func addDirectory(fes []FileEntry, base string, baseDir string, subDir string) ([]FileEntry, int64, error) {
	p := path.Join(baseDir, subDir)
	var size int64

	entries, err := os.ReadDir(p)
	if err != nil {
		return nil, 0, err
	}
	for _, entry := range entries {
		fi, err := entry.Info()
		if err != nil {
			return nil, 0, err
		}

		fes = append(fes, FileEntry{
			Base: base,
			Name: path.Join(subDir, fi.Name()),
		})
		size = size + fi.Size()
	}
	return fes, size, nil
}

// addMySQL8DataDictionary checks to see if the new data dictionary introduced in MySQL 8 exists
// and adds it to the backup manifest if it does
// https://dev.mysql.com/doc/refman/8.0/en/data-dictionary-transactional-storage.html
func addMySQL8DataDictionary(fes []FileEntry, base string, baseDir string) ([]FileEntry, int64, error) {
	filePath := path.Join(baseDir, dataDictionaryFile)

	// no-op if this file doesn't exist
	fi, err := os.Stat(filePath)
	if os.IsNotExist(err) {
		return fes, 0, nil
	}

	fes = append(fes, FileEntry{
		Base: base,
		Name: dataDictionaryFile,
	})

	return fes, fi.Size(), nil
}

func hasDynamicRedoLog(cnf *Mycnf) bool {
	dynamicRedoLogPath := path.Join(cnf.InnodbLogGroupHomeDir, mysql.DynamicRedoLogSubdir)
	info, err := os.Stat(dynamicRedoLogPath)
	return !os.IsNotExist(err) && info.IsDir()
}

func findFilesToBackup(cnf *Mycnf) ([]FileEntry, int64, error) {
	var err error
	var result []FileEntry
	var size, totalSize int64

	// first add innodb files
	result, totalSize, err = addDirectory(result, backupInnodbDataHomeDir, cnf.InnodbDataHomeDir, "")
	if err != nil {
		return nil, 0, err
	}

	if hasDynamicRedoLog(cnf) {
		result, size, err = addDirectory(result, backupInnodbLogGroupHomeDir, cnf.InnodbLogGroupHomeDir, mysql.DynamicRedoLogSubdir)
	} else {
		result, size, err = addDirectory(result, backupInnodbLogGroupHomeDir, cnf.InnodbLogGroupHomeDir, "")
	}
	if err != nil {
		return nil, 0, err
	}
	totalSize = totalSize + size
	// then add the transactional data dictionary if it exists
	result, size, err = addMySQL8DataDictionary(result, backupData, cnf.DataDir)
	if err != nil {
		return nil, 0, err
	}
	totalSize = totalSize + size

	// then add DB directories
	fis, err := os.ReadDir(cnf.DataDir)
	if err != nil {
		return nil, 0, err
	}

	for _, fi := range fis {
		p := path.Join(cnf.DataDir, fi.Name())
		if isDbDir(p) {
			result, size, err = addDirectory(result, backupData, cnf.DataDir, fi.Name())
			if err != nil {
				return nil, 0, err
			}
			totalSize = totalSize + size
		}
	}

	return result, totalSize, nil
}

// binlogFilesToBackup returns the file entries for given binlog files (identified by file name, no path)
func binlogFilesToBackup(cnf *Mycnf, binlogFiles []string) (result []FileEntry, totalSize int64, err error) {
	binlogsDirectory := filepath.Dir(cnf.BinLogPath)
	entries, err := os.ReadDir(binlogsDirectory)
	if err != nil {
		return nil, 0, err
	}
	binlogFilesMap := map[string]bool{}
	for _, b := range binlogFiles {
		binlogFilesMap[b] = true
	}
	for _, entry := range entries {
		if !binlogFilesMap[entry.Name()] {
			// not a file we're looking for
			continue
		}
		fi, err := entry.Info()
		if err != nil {
			return nil, 0, err
		}

		result = append(result, FileEntry{
			Base: backupBinlogDir,
			Name: fi.Name(),
		})
		totalSize = totalSize + fi.Size()
	}
	return result, totalSize, nil
}
