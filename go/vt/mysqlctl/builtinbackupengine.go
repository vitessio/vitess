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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"log/slog"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/spf13/pflag"
	"golang.org/x/sync/errgroup"

	"vitess.io/vitess/go/fileutil"
	"vitess.io/vitess/go/flagutil"
	"vitess.io/vitess/go/ioutil"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/netutil"
	"vitess.io/vitess/go/os2"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	stats "vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	mysqlctlpb "vitess.io/vitess/go/vt/proto/mysqlctl"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const (
	builtinBackupEngineName = "builtin"
	AutoIncrementalFromPos  = "auto"
	dataDictionaryFile      = "mysql.ibd"

	// How many times we will retry file operations. Note that a file operation that
	// returns a vtrpc.Code_FAILED_PRECONDITION error is considered fatal and we will
	// not retry.
	maxRetriesPerFile = 1

	// Values of --builtinbackup-restore-write-mode.
	restoreWriteModeBuffered = "buffered"
	restoreWriteModeDirect   = "direct"
)

var (
	// How many times we will retry file close operations. Note that a file operation that
	// returns a vtrpc.Code_FAILED_PRECONDITION error is considered fatal and we will
	// not retry.
	maxFileCloseRetries = 20
	openFile            = os.OpenFile
	fallocate           = fallocateFile
	// probeWriteAt writes the block that checkDirectIO writes with O_DIRECT.
	probeWriteAt = (*os.File).WriteAt

	// BuiltinBackupMysqldTimeout is how long ExecuteBackup should wait for response from mysqld.Shutdown.
	// It can later be extended for other calls to mysqld during backup functions.
	// Exported for testing.
	BuiltinBackupMysqldTimeout = 10 * time.Minute

	builtinBackupProgress = 5 * time.Second

	// Controls the size of the IO buffer used when reading files during backups.
	builtinBackupFileReadBufferSize uint

	// Controls the size of the IO buffer used when writing files during restores.
	builtinBackupFileWriteBufferSize uint = 2 * 1024 * 1024 /* 2 MiB */

	// Controls the size of the IO buffer used when writing to backupstorage
	// engines during backups.  The backupstorage may be a physical file,
	// network, or something else.
	builtinBackupStorageWriteBufferSize = 2 * 1024 * 1024 /* 2 MiB */

	// The directory where incremental restore files, namely binlog files, are extracted to.
	// In k8s environments, this should be set to a directory that is shared between the vttablet and mysqld pods.
	// The path should exist.
	// When empty, the default OS temp dir is assumed.
	builtinIncrementalRestorePath = ""

	// Controls how chunks of chunked files are written to disk during restores.
	builtinBackupRestoreWriteMode = flagutil.NewStringEnum("builtinbackup-restore-write-mode", restoreWriteModeBuffered, []string{restoreWriteModeBuffered, restoreWriteModeDirect})

	backupFileChunkThreshold uint64                          // 0 means chunking is disabled
	backupFileChunkSize      uint64 = 1 * 1024 * 1024 * 1024 // 1 GiB
	minBackupFileChunkSize   uint64 = 4 * 1024 * 1024        // 4 MiB minimum to prevent the accidental allocation of a huge amount of files

	// backupFileChunkSizeMultiple is what chunk sizes must be a multiple of, so that chunks start at
	// offsets that restores can write with O_DIRECT. It is larger than directIOAlignment so that the
	// last bytes of a file, which are written through the page cache, never share a memory page with
	// the previous chunk, which another worker writes with O_DIRECT, whatever the page size is.
	backupFileChunkSizeMultiple uint64 = 1024 * 1024

	errRestoreFatal = errors.New("fatal restore error")
)

func hasErrorCode(err error, code vtrpcpb.Code) bool {
	if vterrors.Code(err) == code {
		return true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range joined.Unwrap() {
			if hasErrorCode(e, code) {
				return true
			}
		}
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		if hasErrorCode(single.Unwrap(), code) {
			return true
		}
	} else if causer, ok := err.(interface{ Cause() error }); ok {
		if hasErrorCode(causer.Cause(), code) {
			return true
		}
	}
	return false
}

// BuiltinBackupEngine encapsulates the logic of the builtin engine
// it implements the BackupEngine interface and contains all the logic
// required to implement a backup/restore by copying files from and to
// the correct location / storage bucket
type BuiltinBackupEngine struct{}

// builtinBackupManifest represents the backup. It lists all the files, the
// Position that the backup was taken at, the compression engine used, etc.
type builtinBackupManifest struct {
	// BackupManifest is an anonymous embedding of the base manifest struct.
	BackupManifest

	// CompressionEngine stores which compression engine was originally provided
	// to compress the files. Please note that if user has provided externalCompressorCmd
	// then it will contain value 'external'. This field is used during restore routine to
	// get a hint about what kind of compression was used.
	CompressionEngine string `json:",omitempty"`

	// FileEntries contains all the files in the backup
	FileEntries []FileEntry

	// BinlogFileEntries contains the source's binlogs, when the backup includes them.
	// They are kept out of FileEntries so that older versions, which fail on an
	// unknown Base, restore the data and ignore them. Their storage names continue
	// FileEntries' indices.
	BinlogFileEntries []FileEntry `json:",omitempty"`

	// SkipCompress is true if the backup files were NOT run through gzip.
	// The field is expressed as a negative because it will come through as
	// false for backups that were created before the field existed, and those
	// backups all had compression enabled.
	SkipCompress bool

	// When CompressionEngine is "external", ExternalDecompressor may be
	// consulted for the external decompressor command.
	//
	// When taking a backup with --compression-engine=external,
	// ExternalDecompressor will be set to the value of
	// --manifest-external-decompressor, if set, or else left as an empty
	// string.
	//
	// When restoring from a backup with CompressionEngine "external",
	// --external-decompressor will be consulted first and, if that is not set,
	// ExternalDecompressor will be used. If neither are set, the restore will
	// abort.
	ExternalDecompressor string
}

// FileEntry is one file to backup
type FileEntry struct {
	// Base is one of:
	// - backupInnodbDataHomeDir for files that go into Mycnf.InnodbDataHomeDir
	// - backupInnodbLogGroupHomeDir for files that go into Mycnf.InnodbLogGroupHomeDir
	// - binLogDir for files that go in the binlog dir (base path of Mycnf.BinLogPath)
	// - backupData for files that go into Mycnf.DataDir
	Base string

	// Name is the file name, relative to Base
	Name string

	// Hash is the hash of the final data (transformed and
	// compressed if specified) stored in the BackupStorage.
	Hash string

	// ParentPath is an optional prefix to the Base path. If empty, it is ignored. Useful
	// for writing files in a temporary directory
	ParentPath string

	// Chunks, when non-empty, indicates this file was split into chunks for
	// parallel backup/restore. Each chunk is independently compressed and hashed.
	Chunks []FileChunk `json:",omitempty"`

	// ModTime is the source file's modification time. It is only set for binlogs,
	// which mysqld expires by mtime (binlog_expire_logs_seconds).
	ModTime time.Time `json:",omitzero"`

	// RetryCount specifies how many times we retried restoring/backing up this FileEntry.
	// If we fail to restore/backup this FileEntry, we will retry up to maxRetriesPerFile times.
	// Every time the builtin backup engine retries this file, we increment this field by 1.
	// We don't care about adding this information to the MANIFEST and also to not cause any compatibility issue
	// we are adding the - json tag to let Go know it can ignore the field.
	RetryCount int `json:"-"`
}

// FileChunk describes one chunk of a large file that has been split for parallel backup/restore.
type FileChunk struct {
	// StorageName is the name used to store this chunk in the backup storage.
	// Format is "fileIndex-chunkIndex" (e.g. "5-0", "5-1").
	StorageName string

	// Offset is the byte offset within the original file where this chunk starts.
	Offset int64

	// Size is the number of bytes in this chunk.
	Size int64

	// Hash is the CRC32 hash of the stored data (after compression, if any).
	Hash string
}

// computeFileChunks splits a file of the given size into chunks of chunkSize bytes.
// The fileIndex is used to generate storage names in "fileIndex-chunkIndex" format.
func computeFileChunks(fileIndex int, fileSize, chunkSize int64) []FileChunk {
	numChunks := fileSize / chunkSize
	if fileSize%chunkSize != 0 {
		numChunks++
	}
	chunks := make([]FileChunk, numChunks)
	for j := range numChunks {
		offset := j * chunkSize
		size := chunkSize
		if offset+size > fileSize {
			size = fileSize - offset
		}
		chunks[j] = FileChunk{
			StorageName: fmt.Sprintf("%d-%d", fileIndex, j),
			Offset:      offset,
			Size:        size,
		}
	}
	return chunks
}

func init() {
	for _, cmd := range []string{"vtbackup", "vtcombo", "vttablet", "vttestserver", "vtctld", "vtctldclient"} {
		servenv.OnParseFor(cmd, registerBuiltinBackupEngineFlags)
	}
}

func registerBuiltinBackupEngineFlags(fs *pflag.FlagSet) {
	utils.SetFlagDurationVar(fs, &BuiltinBackupMysqldTimeout, "builtinbackup-mysqld-timeout", BuiltinBackupMysqldTimeout, "how long to wait for mysqld to shutdown at the start of the backup. Raised to the mysqld shutdown timeout of the backup request plus a grace period when that is larger.")
	utils.SetFlagDurationVar(fs, &builtinBackupProgress, "builtinbackup-progress", builtinBackupProgress, "how often to send progress updates when backing up large files.")
	fs.UintVar(&builtinBackupFileReadBufferSize, "builtinbackup-file-read-buffer-size", builtinBackupFileReadBufferSize, "read files using an IO buffer of this many bytes. Golang defaults are used when set to 0.")
	fs.UintVar(&builtinBackupFileWriteBufferSize, "builtinbackup-file-write-buffer-size", builtinBackupFileWriteBufferSize, "write files using an IO buffer of this many bytes. Golang defaults are used when set to 0.")
	fs.StringVar(&builtinIncrementalRestorePath, "builtinbackup-incremental-restore-path", builtinIncrementalRestorePath, "the directory where incremental restore files, namely binlog files, are extracted to. In k8s environments, this should be set to a directory that is shared between the vttablet and mysqld pods. The path should exist. When empty, the default OS temp dir is assumed.")
	fs.Uint64Var(&backupFileChunkThreshold, "builtinbackup-file-chunk-threshold", backupFileChunkThreshold, "Files larger than this size (in bytes) are split into chunks for parallel backup/restore. 0 disables chunking.")
	fs.Uint64Var(&backupFileChunkSize, "builtinbackup-file-chunk-size", backupFileChunkSize, "Size of each chunk (in bytes) when splitting large files for parallel backup/restore. Must be a multiple of 1MiB (1048576), so that every chunk can be restored with --builtinbackup-restore-write-mode=direct.")
	fs.Var(builtinBackupRestoreWriteMode, "builtinbackup-restore-write-mode", "How chunks of chunked files are written to disk during restores: 'buffered' writes through the page cache, 'direct' uses O_DIRECT to bypass it. Direct mode requires Linux, a filesystem that supports O_DIRECT and fallocate, and a backup taken with a --builtinbackup-file-chunk-size that is a multiple of 1MiB (1048576); otherwise the restore fails before the existing data is removed. Incremental backups are always restored buffered.")
}

// errInvalidBinlogEntry is returned for a stripped binlog whose name is not binlog.<seq>.
var errInvalidBinlogEntry = vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid binlog entry name")

// fullPath returns the full path of the entry, based on its type.
// It validates that the resolved path does not escape the base directory
// via path traversal (e.g. "../../" sequences in fe.Name).
func (fe *FileEntry) fullPath(cnf *Mycnf) (string, error) {
	if fe.Base == backupBinlogStripped {
		seq, ok := strings.CutPrefix(fe.Name, "binlog.")
		if !ok || !binlogSeqRE.MatchString(seq) {
			return "", errInvalidBinlogEntry
		}
		basename, _, err := binlogLocation(cnf)
		if err != nil {
			return "", err
		}
		return path.Join(fe.ParentPath, basename+"."+seq), nil
	}

	root, err := fe.rootDir(cnf)
	if err != nil {
		return "", err
	}
	return fileutil.SafePathJoin(path.Join(fe.ParentPath, root), fe.Name)
}

// rootDir returns the directory that the entry is restored under, before fe.ParentPath is applied.
func (fe *FileEntry) rootDir(cnf *Mycnf) (string, error) {
	switch fe.Base {
	case backupInnodbDataHomeDir:
		return cnf.InnodbDataHomeDir, nil
	case backupInnodbLogGroupHomeDir:
		return cnf.InnodbLogGroupHomeDir, nil
	case backupData:
		return cnf.DataDir, nil
	case backupBinlogDir:
		return filepath.Dir(cnf.BinLogPath), nil
	case backupBinlogStripped:
		basename, _, err := binlogLocation(cnf)
		if err != nil {
			return "", err
		}
		return filepath.Dir(basename), nil
	default:
		return "", vterrors.Errorf(vtrpcpb.Code_UNKNOWN, "unknown base: %v", fe.Base)
	}
}

// open attempts to open the file
func (fe *FileEntry) open(cnf *Mycnf, readOnly bool) (*os.File, error) {
	name, err := fe.fullPath(cnf)
	if err != nil {
		return nil, vterrors.Wrapf(err, "cannot evaluate full name for %v", fe.Name)
	}
	var fd *os.File
	if readOnly {
		if fd, err = openForSequential(name); err != nil {
			return nil, vterrors.Wrapf(err, "cannot open source file %v", name)
		}
	} else {
		dir := path.Dir(name)
		if err := os2.MkdirAll(dir); err != nil {
			return nil, vterrors.Wrapf(err, "cannot create destination directory %v", dir)
		}
		if fd, err = os2.Create(name); err != nil {
			return nil, vterrors.Wrapf(err, "cannot create destination file %v", name)
		}
	}
	return fd, nil
}

// ExecuteBackup runs a backup based on given params. This could be a full or incremental backup.
// The function returns a BackupResult that indicates the usability of the backup, and an overall error.
func (be *BuiltinBackupEngine) ExecuteBackup(ctx context.Context, params BackupParams, bh backupstorage.BackupHandle) (BackupResult, error) {
	attrs := []slog.Attr{
		slog.Time("backup_time", params.BackupTime),
		slog.String("keyspace", params.Keyspace),
		slog.String("shard", params.Shard),
		slog.String("tablet", params.TabletAlias),
		slog.Int("concurrency", params.Concurrency),
		slog.Bool("compress", backupStorageCompress),
	}
	if params.IncrementalFromPos != "" {
		attrs = append(attrs, slog.String("incremental_from_pos", params.IncrementalFromPos))
	}
	params.Logger.Info("Executing Backup", attrs...)

	if backupFileChunkThreshold > 0 && backupFileChunkSize < minBackupFileChunkSize {
		return BackupUnusable, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "builtinbackup-file-chunk-size must be >= %d", minBackupFileChunkSize)
	}
	// Chunks start at multiples of the chunk size, see backupFileChunkSizeMultiple.
	if backupFileChunkThreshold > 0 && backupFileChunkSize%backupFileChunkSizeMultiple != 0 {
		return BackupUnusable, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "builtinbackup-file-chunk-size must be a multiple of %d", backupFileChunkSizeMultiple)
	}
	if backupFileChunkThreshold > 0 && backupFileChunkSize > math.MaxInt64 {
		return BackupUnusable, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "builtinbackup-file-chunk-size exceeds maximum allowed value of %d", int64(math.MaxInt64))
	}
	if backupFileChunkThreshold > 0 && backupFileChunkThreshold < backupFileChunkSize {
		return BackupUnusable, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "builtinbackup-file-chunk-threshold (%d) must be >= builtinbackup-file-chunk-size (%d)", backupFileChunkThreshold, backupFileChunkSize)
	}
	// backupFiles limits its errgroup to params.Concurrency; a limit of zero
	// makes errgroup.Go block forever, while a negative limit means no limit.
	if params.Concurrency == 0 {
		return BackupUnusable, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "backup concurrency must not be 0")
	}

	if isIncrementalBackup(params) {
		return be.executeIncrementalBackup(ctx, params, bh)
	}
	return be.executeFullBackup(ctx, params, bh)
}

// getIncrementalFromPosGTIDSet turns the given string into a valid Mysql56GTIDSet
func getIncrementalFromPosGTIDSet(incrementalFromPos string) (replication.Mysql56GTIDSet, error) {
	_, gtidSet, err := replication.DecodePositionMySQL56(incrementalFromPos)
	if err != nil {
		return nil, vterrors.Wrapf(err, "cannot decode position in incremental backup: %v", incrementalFromPos)
	}
	return gtidSet, nil
}

// executeIncrementalBackup runs an incremental backup, based on given 'incremental_from_pos', which can be:
// - A valid position
// - "auto", indicating the incremental backup should begin with last successful backup end position.
// The function returns a BackupResult that indicates the usability of the backup, and an overall error.
func (be *BuiltinBackupEngine) executeIncrementalBackup(ctx context.Context, params BackupParams, bh backupstorage.BackupHandle) (BackupResult, error) {
	// Collect MySQL status:
	// UUID
	serverUUID, err := params.Mysqld.GetServerUUID(ctx)
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "can't get server uuid")
	}
	mysqlVersion, err := params.Mysqld.GetVersionString(ctx)
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "can't get MySQL version")
	}

	// We now need to figure out the GTIDSet from which we want to take the incremental backup. The user may have
	// specified a position, or they may have specified "auto", or they may have specified a backup name, in which
	// case we need to find the position of that backup.
	var fromBackupName string
	if params.IncrementalFromPos == AutoIncrementalFromPos {
		// User has supplied "auto".
		params.Logger.Info("auto evaluating incremental_from_pos")
		backupName, pos, err := findLatestSuccessfulBackupPosition(ctx, params, bh.Name())
		if err != nil {
			return BackupUnusable, err
		}
		fromBackupName = backupName
		params.IncrementalFromPos = replication.EncodePosition(pos)
		params.Logger.Info("auto evaluated incremental_from_pos", slog.String("incremental_from_pos", params.IncrementalFromPos))
	}

	if _, _, err := replication.DecodePositionMySQL56(params.IncrementalFromPos); err != nil {
		// This does not seem to be a valid position. Maybe it's a backup name?
		backupName := params.IncrementalFromPos
		pos, err := findBackupPosition(ctx, params, backupName)
		if err != nil {
			return BackupUnusable, err
		}
		fromBackupName = backupName
		params.IncrementalFromPos = replication.EncodePosition(pos)
		params.Logger.Info("evaluated incremental_from_pos using backup name", slog.String("backup_name", backupName), slog.String("incremental_from_pos", params.IncrementalFromPos))
	}

	// params.IncrementalFromPos is a string. We want to turn that into a MySQL GTID
	backupFromGTIDSet, err := getIncrementalFromPosGTIDSet(params.IncrementalFromPos)
	if err != nil {
		return BackupUnusable, err
	}
	// OK, we now have the formal MySQL GTID from which we want to take the incremental backup.

	// binlogs may not contain information about purged GTIDs. e.g. some binlog.000003 may have
	// previous GTIDs like 00021324-1111-1111-1111-111111111111:30-60, ie 1-29 range is missing. This can happen
	// when a server is restored from backup and set with gtid_purged != "".
	// This is fine!
	// Shortly we will compare a binlog's "Previous GTIDs" with the backup's position. For the purpose of comparison, we
	// ignore the purged GTIDs:

	if err := params.Mysqld.FlushBinaryLogs(ctx); err != nil {
		return BackupUnusable, vterrors.Wrapf(err, "cannot flush binary logs in incremental backup")
	}
	binaryLogs, err := params.Mysqld.GetBinaryLogs(ctx)
	if err != nil {
		return BackupUnusable, vterrors.Wrapf(err, "cannot get binary logs in incremental backup")
	}

	getPurgedGTIDSet := func() (replication.Position, replication.Mysql56GTIDSet, error) {
		gtidPurged, err := params.Mysqld.GetGTIDPurged(ctx)
		if err != nil {
			return gtidPurged, nil, vterrors.Wrap(err, "can't get @@gtid_purged")
		}
		purgedGTIDSet, ok := gtidPurged.GTIDSet.(replication.Mysql56GTIDSet)
		if !ok {
			return gtidPurged, nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "failed to parse a valid MySQL GTID set from value: %v", gtidPurged)
		}
		return gtidPurged, purgedGTIDSet, nil
	}
	// gtid_purged is important information. The restore flow uses this info to to complement binary logs' Previous-GTIDs.
	// It is important to only get gtid_purged _after_ we've rotated into the new binary log, because the `FLUSH BINARY LOGS`
	// command may also purge old logs, hence affecting the value of gtid_purged.
	gtidPurged, purgedGTIDSet, err := getPurgedGTIDSet()
	if err != nil {
		return BackupUnusable, err
	}
	previousGTIDs := map[string]string{}
	getBinlogPreviousGTIDs := func(ctx context.Context, binlog string) (gtids string, err error) {
		gtids, ok := previousGTIDs[binlog]
		if ok {
			// Found a cached entry! No need to query again
			return gtids, nil
		}
		gtids, err = params.Mysqld.GetPreviousGTIDs(ctx, binlog)
		if err != nil {
			return gtids, err
		}
		previousGTIDs[binlog] = gtids
		return gtids, nil
	}
	binaryLogsToBackup, incrementalBackupFromGTID, incrementalBackupToGTID, err := ChooseBinlogsForIncrementalBackup(ctx, backupFromGTIDSet, purgedGTIDSet, binaryLogs, getBinlogPreviousGTIDs)
	if err != nil {
		return BackupUnusable, vterrors.Wrapf(err, "cannot get binary logs to backup in incremental backup")
	}
	if len(binaryLogsToBackup) == 0 {
		// Empty backup.
		return BackupEmpty, nil
	}
	incrementalBackupFromPosition, err := replication.ParsePosition(replication.Mysql56FlavorID, incrementalBackupFromGTID)
	if err != nil {
		return BackupUnusable, vterrors.Wrapf(err, "cannot parse position %v", incrementalBackupFromGTID)
	}
	incrementalBackupToPosition, err := replication.ParsePosition(replication.Mysql56FlavorID, incrementalBackupToGTID)
	if err != nil {
		return BackupUnusable, vterrors.Wrapf(err, "cannot parse position %v", incrementalBackupToGTID)
	}
	// The backup position is the GTISset of the last binary log (taken from Previous-GTIDs of the one-next binary log), and we
	// also include gtid_purged ; this complies with the "standard" way MySQL "thinks" about GTIDs: there's gtid_executed, which includes
	// everything that's ever been applied, and a subset of that is gtid_purged, which are the event no longer available in binary logs.
	// When we consider Vitess incremental backups, what's important for us is "what's the GTIDSet that's true when this backup was taken,
	// and which will be true when we restore this backup". The answer to this is the GTIDSet that includes the purged GTIDs.
	// It's also nice for incremental backups that are taken on _other_ tablets, so that they don't need to understand what exactly was purged
	// on _this_ tablet. They don't care, all they want to know is "what GTIDSet can we get from this".
	incrementalBackupToPosition.GTIDSet = incrementalBackupToPosition.GTIDSet.Union(gtidPurged.GTIDSet)
	req := &mysqlctlpb.ReadBinlogFilesTimestampsRequest{}
	for _, binlogFile := range binaryLogsToBackup {
		fe := FileEntry{Base: backupBinlogDir, Name: binlogFile}
		fullPath, err := fe.fullPath(params.Cnf)
		if err != nil {
			return BackupUnusable, err
		}
		req.BinlogFileNames = append(req.BinlogFileNames, fullPath)
	}
	resp, err := params.Mysqld.ReadBinlogFilesTimestamps(ctx, req)
	if err != nil {
		return BackupUnusable, vterrors.Wrapf(err, "reading timestamps from binlog files %v", binaryLogsToBackup)
	}
	if resp.FirstTimestampBinlog == "" || resp.LastTimestampBinlog == "" {
		return BackupUnusable, vterrors.Errorf(vtrpcpb.Code_ABORTED, "empty binlog name in response. Request=%v, Response=%v", req, resp)
	}
	log.Info("ReadBinlogFilesTimestampsResponse", slog.String("response", resp.String()))
	incrDetails := &IncrementalBackupDetails{
		FirstTimestamp:       FormatRFC3339(protoutil.TimeFromProto(resp.FirstTimestamp).UTC()),
		FirstTimestampBinlog: filepath.Base(resp.FirstTimestampBinlog),
		LastTimestamp:        FormatRFC3339(protoutil.TimeFromProto(resp.LastTimestamp).UTC()),
		LastTimestampBinlog:  filepath.Base(resp.LastTimestampBinlog),
	}
	// It's worthwhile we explain the difference between params.IncrementalFromPos and incrementalBackupFromPosition.
	// params.IncrementalFromPos is supplied by the user. They want an incremental backup that covers that position.
	// However, we implement incremental backups by copying complete binlog files. That position could potentially
	// be somewhere in the middle of some binlog. So we look at the earliest binlog file that covers the user's position.
	// The backup we take either starts exactly at the user's position or at some prior position, depending where in the
	// binlog file the user's requested position is found.
	// incrementalBackupFromGTID is the "previous GTIDs" of the first binlog file we back up.
	// It is a fact that incrementalBackupFromGTID is earlier or equal to params.IncrementalFromPos.
	// In the backup manifest file, we document incrementalBackupFromGTID, not the user's requested position.
	fes, _, err := binlogFilesToBackup(params.Cnf, binaryLogsToBackup)
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "can't find files to backup")
	}
	if err := be.backupFiles(ctx, params, bh, incrementalBackupToPosition, gtidPurged, incrementalBackupFromPosition, fromBackupName, fes, serverUUID, mysqlVersion, incrDetails); err != nil {
		return BackupUnusable, err
	}
	return BackupUsable, nil
}

// executeFullBackup returns a BackupResult that indicates the usability of the backup,
// and an overall error.
func (be *BuiltinBackupEngine) executeFullBackup(ctx context.Context, params BackupParams, bh backupstorage.BackupHandle) (BackupResult, error) {
	if params.IncrementalFromPos != "" {
		return be.executeIncrementalBackup(ctx, params, bh)
	}

	// Save initial state so we can restore.
	replicaStartRequired := false
	shutdownStarted := false
	sourceIsPrimary := false
	superReadOnly := true
	var replicationPosition replication.Position
	semiSyncSource, semiSyncReplica := params.Mysqld.SemiSyncEnabled(ctx)

	// See if we need to restart replication after backup.
	params.Logger.Info("getting current replication status")
	replicaStatus, err := params.Mysqld.ReplicationStatus(ctx)
	switch err {
	case nil:
		replicaStartRequired = replicaStatus.Healthy() && !DisableActiveReparents
	case mysql.ErrNotReplica:
		// keep going if we're the primary, might be a degenerate case
		sourceIsPrimary = true
	default:
		return BackupUnusable, vterrors.Wrap(err, "can't get replica status")
	}

	if params.IncludeBinlogs {
		if err := checkBinlogsBackupable(ctx, params.Mysqld, params.Cnf); err != nil {
			return BackupUnusable, err
		}
	}

	// get the read-only flag
	readOnly, err := params.Mysqld.IsReadOnly(ctx)
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "failed to get read_only status")
	}
	superReadOnly, err = params.Mysqld.IsSuperReadOnly(ctx)
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "can't get super_read_only status")
	}
	log.Info("Flag values during full backup", slog.Bool("read_only", readOnly), slog.Bool("super_read_only", superReadOnly))

	// get the replication position
	if sourceIsPrimary {
		// No need to set read_only because super_read_only will implicitly set read_only to true as well.
		if !superReadOnly {
			params.Logger.Info("Enabling super_read_only on primary prior to backup")
			if _, err = params.Mysqld.SetSuperReadOnly(ctx, true); err != nil {
				return BackupUnusable, vterrors.Wrap(err, "failed to enable super_read_only")
			}
			defer func() {
				// Resetting super_read_only back to its original value
				params.Logger.Info("resetting mysqld super_read_only", slog.Bool("super_read_only", superReadOnly))
				if _, err := params.Mysqld.SetSuperReadOnly(ctx, false); err != nil {
					log.Error("Failed to set super_read_only back to its original value")
				}
			}()
		}
		replicationPosition, err = params.Mysqld.PrimaryPosition(ctx)
		if err != nil {
			return BackupUnusable, vterrors.Wrap(err, "can't get position on primary")
		}
	} else {
		// This is a replica
		if err := params.Mysqld.StopReplication(ctx, params.HookExtraEnv); err != nil {
			return BackupUnusable, vterrors.Wrapf(err, "can't stop replica")
		}
		defer func() {
			if shutdownStarted || !replicaStartRequired {
				return
			}
			params.Logger.Info("restarting mysql replication after the backup failed")
			startCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), topo.RemoteOperationTimeout)
			defer cancel()
			if err := params.Mysqld.StartReplication(startCtx, params.HookExtraEnv); err != nil {
				params.Logger.Error("failed to restart replication after the backup failed", slog.Any("error", err))
			}
		}()
		replicaStatus, err := params.Mysqld.ReplicationStatus(ctx)
		if err != nil {
			return BackupUnusable, vterrors.Wrap(err, "can't get replica status")
		}
		replicationPosition = replicaStatus.Position
	}
	params.Logger.Info("using replication position", slog.String("position", replication.EncodePosition(replicationPosition)))

	gtidPurgedPosition, err := params.Mysqld.GetGTIDPurged(ctx)
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "can't get gtid_purged")
	}

	serverUUID, err := params.Mysqld.GetServerUUID(ctx)
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "can't get server uuid")
	}

	mysqlVersion, err := params.Mysqld.GetVersionString(ctx)
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "can't get MySQL version")
	}

	undoFiles, err := fetchUndoFiles(ctx, params.Mysqld)
	if err != nil {
		return BackupUnusable, err
	}

	// check if we need to set innodb_fast_shutdown=0 for a backup safe for upgrades
	if params.UpgradeSafe {
		if _, err := params.Mysqld.FetchSuperQuery(ctx, "SET GLOBAL innodb_fast_shutdown=0"); err != nil {
			return BackupUnusable, vterrors.Wrapf(err, "failed to disable fast shutdown")
		}
	}

	// shutdown mysqld
	// The engine timeout must not undercut the shutdown timeout the caller
	// asked for, otherwise this context expires while mysqld is still
	// shutting down cleanly and the backup is aborted for no reason.
	shutdownCtx, cancel := context.WithTimeout(ctx, max(BuiltinBackupMysqldTimeout, params.MysqlShutdownTimeout+MysqldShutdownGracePeriod))
	shutdownStarted = true
	err = params.Mysqld.Shutdown(shutdownCtx, params.Cnf, true, params.MysqlShutdownTimeout)
	defer cancel()
	if err != nil {
		return BackupUnusable, vterrors.Wrap(err, "can't shutdown mysqld")
	}

	// Backup everything, capture the error.
	fes, backupErr := findFullBackupFiles(params, undoFiles)
	if backupErr == nil {
		backupErr = be.backupFiles(ctx, params, bh, replicationPosition, gtidPurgedPosition, replication.Position{}, "", fes, serverUUID, mysqlVersion, nil)
	}
	backupResult := BackupUnusable
	if backupErr == nil {
		backupResult = BackupUsable
	}

	// alsoFailed returns a new error with the backup's code that reports the
	// backup's error and then a failure to restore mysqld's state, so that the
	// backup's error doesn't read as the restore failure's cause.
	alsoFailed := func(err error) error {
		return vterrors.Errorf(vterrors.Code(backupErr), "%s; restoring mysqld's state afterwards also failed: %s", backupErr, err)
	}

	// restoreErr reports a failure to restore mysqld's state after the backup.
	// If the backup failed too, the restore's failure is reported with its
	// error, except when ctx is done: the steps below that use it then fail
	// because of that, so only the backup's error, usually the reason ctx is
	// done, is returned, and the restore's is logged.
	restoreErr := func(err error) error {
		switch {
		case backupErr == nil:
			return err
		case ctx.Err() != nil:
			params.Logger.Error("failed to restore mysqld's state after the backup failed", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			return backupErr
		default:
			return alsoFailed(err)
		}
	}

	// Try to restart mysqld, use background context in case we timed out the original context
	err = params.Mysqld.Start(context.Background(), params.Cnf)
	if err != nil {
		err = vterrors.Wrap(err, "can't restart mysqld")
		// The restart doesn't use ctx, so its failure is always reported.
		if backupErr != nil {
			return backupResult, alsoFailed(err)
		}
		return backupResult, err
	}

	// Resetting super_read_only back to its original value
	params.Logger.Info("resetting mysqld super_read_only", slog.Bool("super_read_only", superReadOnly))
	if _, err := params.Mysqld.SetSuperReadOnly(ctx, superReadOnly); err != nil {
		return backupResult, restoreErr(err)
	}

	// Restore original mysqld state that we saved above.
	if semiSyncSource || semiSyncReplica {
		// Only do this if one of them was on, since both being off could mean
		// the plugin isn't even loaded, and the server variables don't exist.
		params.Logger.Info("restoring semi-sync settings from before backup",
			slog.Bool("semi_sync_primary", semiSyncSource),
			slog.Bool("semi_sync_replica", semiSyncReplica))
		err := params.Mysqld.SetSemiSyncEnabled(ctx, semiSyncSource, semiSyncReplica)
		if err != nil {
			return backupResult, restoreErr(err)
		}
	}
	if replicaStartRequired {
		params.Logger.Info("restarting mysql replication")
		if err := params.Mysqld.StartReplication(ctx, params.HookExtraEnv); err != nil {
			return backupResult, restoreErr(vterrors.Wrap(err, "cannot restart replica"))
		}

		// this should be quick, but we might as well just wait
		if err := WaitForReplicationStart(ctx, params.Mysqld, replicationStartDeadline); err != nil {
			return backupResult, restoreErr(vterrors.Wrap(err, "replica is not restarting"))
		}

		// Wait for a reliable value for ReplicationLagSeconds from ReplicationStatus()

		// We know that we stopped at replicationPosition.
		// If PrimaryPosition is the same, that means no writes
		// have happened to primary, so we are up-to-date.
		// Otherwise, we wait for replica's Position to change from
		// the saved replicationPosition before proceeding
		tmc := tmclient.NewTabletManagerClient()
		defer tmc.Close()
		remoteCtx, remoteCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
		defer remoteCancel()

		pos, err := getPrimaryPosition(remoteCtx, tmc, params.TopoServer, params.Keyspace, params.Shard)
		// If we are unable to get the primary's position, return error.
		if err != nil {
			return backupResult, restoreErr(err)
		}
		if !replicationPosition.Equal(pos) {
			for {
				if err := ctx.Err(); err != nil {
					return backupResult, restoreErr(err)
				}
				status, err := params.Mysqld.ReplicationStatus(ctx)
				if err != nil {
					return backupResult, restoreErr(err)
				}
				newPos := status.Position
				if !newPos.Equal(replicationPosition) {
					break
				}
				time.Sleep(1 * time.Second)
			}
		}
	}

	return backupResult, backupErr
}

// findFullBackupFiles returns the entries for all of the files in a full backup, with any binlogs last. The given undo
// files are the ones that mysqld reported before it was shut down.
func findFullBackupFiles(params BackupParams, undoFiles []string) ([]FileEntry, error) {
	fes, _, err := findFilesToBackup(params.Cnf)
	if err != nil {
		return nil, vterrors.Wrap(err, "can't find files to backup")
	}
	fes, unsupported, err := addUndoFiles(fes, params.Cnf, undoFiles)
	if err != nil {
		return nil, vterrors.Wrap(err, "can't find undo tablespace files to backup")
	}
	if len(unsupported) > 0 {
		params.Logger.Warn("Backing up without any InnoDB undo tablespaces, because some are outside of the data directories. "+
			"Rows that are not purged yet will permanently use space after a restore, and unfinished transactions will be restored as committed. "+
			"Empty the undo directory before restoring this backup on a tablet that already has data.", slog.Any("files", unsupported))
	}
	if !params.IncludeBinlogs {
		return fes, nil
	}
	binlogs, err := binlogFilesForFullBackup(params.Cnf)
	if err != nil {
		return nil, vterrors.Wrap(err, "can't find binlogs to backup")
	}
	return append(fes, binlogs...), nil
}

// backupFiles creates a backup of the given files.
func (be *BuiltinBackupEngine) backupFiles(
	ctx context.Context,
	params BackupParams,
	bh backupstorage.BackupHandle,
	backupPosition replication.Position,
	purgedPosition replication.Position,
	fromPosition replication.Position,
	fromBackupName string,
	fes []FileEntry,
	serverUUID string,
	mysqlVersion string,
	incrDetails *IncrementalBackupDetails,
) (finalErr error) {
	// backupFiles always wait for AddFiles to finish its work before returning, unless there has been a
	// non-recoverable error in the process, in both cases we can cancel the context safely.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	params.Logger.Info("found files to backup", slog.Int("file_count", len(fes)))

	// Build a flat work list. For large files that exceed the chunk threshold,
	// we split them into chunks that participate as individual work items in the
	// shared concurrency pool.
	var workItems []backupWorkItem
	for i := range fes {
		fe := &fes[i]

		// Only fetch file size and calculate chunks if the threshold is enabled.
		if backupFileChunkThreshold > 0 {
			fullPath, pathErr := fe.fullPath(params.Cnf)
			if pathErr != nil {
				return vterrors.Wrapf(pathErr, "cannot get full path for %v", fe.Name)
			}
			fi, statErr := os.Stat(fullPath)
			if statErr != nil {
				return vterrors.Wrapf(statErr, "cannot stat file %v", fullPath)
			}
			fileSize := fi.Size()

			// Files larger than the threshold are split into chunks for parallel backup/restore.
			if uint64(fileSize) > backupFileChunkThreshold {
				fe.Chunks = computeFileChunks(i, fileSize, int64(backupFileChunkSize))
				for j, chunk := range fe.Chunks {
					workItems = append(workItems, backupWorkItem{feIndex: i, chunkIndex: j, name: chunk.StorageName})
				}
				continue
			}
		}

		workItems = append(workItems, backupWorkItem{feIndex: i, chunkIndex: -1, name: strconv.Itoa(i)})
	}

	// Backup all work items concurrently.
	backupErr := be.backupWorkItems(ctx, workItems, fes, bh, params)
	if hasErrorCode(backupErr, vtrpcpb.Code_FAILED_PRECONDITION) {
		return backupErr
	}

	// BackupHandle supports the BackupErrorRecorder interface for tracking errors
	// across any goroutines that fan out to take the backup. This means that we
	// don't need a local error recorder and can put everything through the bh.
	//
	// This handles the scenario where bh.AddFile() encounters an error asynchronously,
	// which ordinarily would be lost in the context of `be.backupFile`, i.e. if an
	// error were encountered
	// [here](https://github.com/vitessio/vitess/blob/d26b6c7975b12a87364e471e2e2dfa4e253c2a5b/go/vt/mysqlctl/s3backupstorage/s3.go#L139-L142).
	//
	// All the errors are grouped per file (or chunk), if one or more failed, we retry
	// them once more concurrently. If any of the retries fail, we fail-fast by canceling
	// the context and return an error.
	if files := bh.GetFailedFiles(); len(files) > 0 {
		var retryItems []backupWorkItem
		for _, file := range files {
			feIdx, chunkIdx, err := parseBackupName(file)
			if err != nil {
				return err
			}
			fes[feIdx].RetryCount = 1
			bh.ResetErrorForFile(file)
			retryItems = append(retryItems, backupWorkItem{feIndex: feIdx, chunkIndex: chunkIdx, name: file})
		}
		if err := be.backupWorkItems(ctx, retryItems, fes, bh, params); err != nil {
			return err
		}
	} else if backupErr != nil {
		// Wait surfaced an error not represented in per-file failures.
		// Bail before MANIFEST upload to avoid reporting a successful backup.
		return backupErr
	}

	// Backup the MANIFEST file and apply retry logic.
	var manifestErr error
	for currentRetry := 0; currentRetry <= maxRetriesPerFile; currentRetry++ {
		// Verify the position before each attempt makes the backup complete, since a
		// reparent during a failed attempt can lose GTIDs that the backup holds. A
		// failed check is not retried.
		if err := params.verifyPosition(ctx, backupPosition); err != nil {
			return err
		}
		manifestErr = be.backupManifest(ctx, params, bh, backupPosition, purgedPosition, fromPosition, fromBackupName, serverUUID, mysqlVersion, incrDetails, fes, currentRetry)
		if manifestErr == nil || hasErrorCode(manifestErr, vtrpcpb.Code_FAILED_PRECONDITION) {
			break
		}
		bh.ResetErrorForFile(backupManifestFileName)
	}
	if manifestErr != nil {
		return manifestErr
	}
	return nil
}

// parseBackupName parses a storage name back into a file index and chunk index.
// Names are either "5" (whole file) or "5-2" (file 5, chunk 2).
// Returns (fileIndex, chunkIndex) where chunkIndex is -1 for whole files.
func parseBackupName(name string) (int, int, error) {
	if strings.Contains(name, "-") {
		parts := strings.SplitN(name, "-", 2)
		feIdx, err := strconv.Atoi(parts[0])
		if err != nil {
			return 0, 0, vterrors.Wrapf(err, "failed to parse backup name '%s'", name)
		}
		chunkIdx, err := strconv.Atoi(parts[1])
		if err != nil {
			return 0, 0, vterrors.Wrapf(err, "failed to parse backup name '%s'", name)
		}
		return feIdx, chunkIdx, nil
	}
	feIdx, err := strconv.Atoi(name)
	if err != nil {
		return 0, 0, vterrors.Wrapf(err, "failed to parse backup name '%s'", name)
	}
	return feIdx, -1, nil
}

type backupWorkItem struct {
	feIndex    int
	chunkIndex int    // -1 means whole-file (non-chunked)
	name       string // storage name: "5" or "5-0"
}

// backupWorkItems dispatches backup work items concurrently up to the defined concurrency limit.
// Each work item is either a whole file or a single chunk of a large file.
func (be *BuiltinBackupEngine) backupWorkItems(ctx context.Context, workItems []backupWorkItem, fes []FileEntry, bh backupstorage.BackupHandle, params BackupParams) error {
	ctxCancel, cancel := context.WithCancel(ctx)
	defer func() {
		// If we reached this defer in all cases we can cancel the context.
		// The only ways to get here are: a panic, an error when waiting for pending uploads, a successful backup.
		// For all three options, it is safe to cancel the context, there should be no pending operations
		// that 1) haven't completed, 2) we care about anymore.
		cancel()
	}()

	g := errgroup.Group{}
	g.SetLimit(params.Concurrency)
	for _, wi := range workItems {
		if ctxCancel.Err() != nil {
			break
		}
		g.Go(func() error {
			fe := &fes[wi.feIndex]

			select {
			// Skip work if the context has been cancelled (e.g. another goroutine failed).
			case <-ctxCancel.Done():
				params.Logger.Error("Context canceled or timed out during backup", slog.String("file", fe.Name))
				bh.RecordError(wi.name, vterrors.Errorf(vtrpcpb.Code_CANCELED, "context canceled"))
				return nil
			default:
			}

			if errBackupFile := be.backupFile(ctxCancel, params, bh, fe, wi.name, wi.chunkIndex); errBackupFile != nil {
				bh.RecordError(wi.name, vterrors.Wrapf(errBackupFile, "failed to backup '%s'", wi.name))
				if hasErrorCode(errBackupFile, vtrpcpb.Code_FAILED_PRECONDITION) {
					cancel()
					return errBackupFile
				}
				if fe.RetryCount >= maxRetriesPerFile {
					cancel()
				}
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		bh.Wait()
		return err
	}

	bh.Wait()
	return errors.Join(bh.Error(), ctxCancel.Err())
}

type backupPipe struct {
	filename string
	maxSize  int64

	r io.Reader
	w *bufio.Writer

	crc32  hash.Hash32
	nn     int64
	done   chan struct{}
	failed chan struct{}
	closed int32
}

func newBackupWriter(filename string, writerBufferSize int, maxSize int64, w io.Writer) *backupPipe {
	return &backupPipe{
		crc32:    crc32.NewIEEE(),
		w:        bufio.NewWriterSize(w, writerBufferSize),
		filename: filename,
		maxSize:  maxSize,
		done:     make(chan struct{}),
		failed:   make(chan struct{}),
	}
}

func newBackupReader(filename string, maxSize int64, r io.Reader) *backupPipe {
	return &backupPipe{
		crc32:    crc32.NewIEEE(),
		r:        r,
		filename: filename,
		done:     make(chan struct{}),
		failed:   make(chan struct{}),
		maxSize:  maxSize,
	}
}

func retryToString(retry int) string {
	// We convert the retry number to an attempt number, increasing retry by one, so it looks more human friendly
	return fmt.Sprintf("(attempt %d/%d)", retry+1, maxRetriesPerFile+1)
}

func (bp *backupPipe) Read(p []byte) (int, error) {
	nn, err := bp.r.Read(p)
	_, _ = bp.crc32.Write(p[:nn])
	atomic.AddInt64(&bp.nn, int64(nn))
	return nn, err
}

func (bp *backupPipe) Write(p []byte) (int, error) {
	nn, err := bp.w.Write(p)
	_, _ = bp.crc32.Write(p[:nn])
	atomic.AddInt64(&bp.nn, int64(nn))
	return nn, err
}

func (bp *backupPipe) Close(isDone bool) (err error) {
	if atomic.CompareAndSwapInt32(&bp.closed, 0, 1) {
		// If we fail to Flush the writer we must report this backup as a failure.
		defer func() {
			if isDone && err == nil {
				close(bp.done)
				return
			}
			close(bp.failed)
		}()

		if bp.w != nil {
			if err := bp.w.Flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (bp *backupPipe) HashString() string {
	return hex.EncodeToString(bp.crc32.Sum(nil))
}

// attemptAttrs returns the attempt number, counting from 1, and the maximum
// number of attempts, for a file that has been retried retry times.
func attemptAttrs(retry int) []slog.Attr {
	return []slog.Attr{slog.Int("attempt", retry+1), slog.Int("max_attempts", maxRetriesPerFile+1)}
}

// fileAttrs returns file, then attrs, then the attempt attributes for retry.
func fileAttrs(file string, retry int, attrs ...slog.Attr) []slog.Attr {
	all := make([]slog.Attr, 0, len(attrs)+3)
	all = append(all, slog.String("file", file))
	all = append(all, attrs...)
	return append(all, attemptAttrs(retry)...)
}

// ReportProgress logs the progress of the copy every period, and its outcome
// when it ends. attempt holds the attempt attributes, if the copy has any.
func (bp *backupPipe) ReportProgress(ctx context.Context, period time.Duration, logger logutil.Logger, restore bool, attempt []slog.Attr) {
	attrs := func(more ...slog.Attr) []slog.Attr {
		all := make([]slog.Attr, 0, 1+len(attempt)+len(more))
		all = append(all, slog.String("file", bp.filename))
		all = append(all, attempt...)
		return append(all, more...)
	}
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			if restore {
				logger.Info("Canceled restoring file", attrs()...)
			} else {
				logger.Info("Canceled backing up file", attrs()...)
			}
			return
		case <-bp.done:
			if restore {
				logger.Info("Completed restoring file", attrs()...)
			} else {
				logger.Info("Completed backing up file", attrs()...)
			}
			return
		case <-bp.failed:
			if restore {
				logger.Info("Failed restoring file", attrs()...)
			} else {
				logger.Info("Failed backing up file", attrs()...)
			}
			return
		case <-tick.C:
			written := atomic.LoadInt64(&bp.nn)
			progress := []slog.Attr{slog.Int64("written_bytes", written)}
			if bp.maxSize != 0 {
				progress = append(progress,
					slog.Int64("total_bytes", bp.maxSize),
					slog.Float64("percent", 100.0*float64(written)/float64(bp.maxSize)))
			}
			if restore {
				logger.Info("restoring file progress", attrs(progress...)...)
			} else {
				logger.Info("backing up file progress", attrs(progress...)...)
			}
		}
	}
}

// backupFile backs up an individual file or a single chunk of a large file.
// When chunkIndex is -1, the entire file is backed up as a single unit.
// When chunkIndex >= 0, only the specified chunk (from fe.Chunks) is backed up.
func (be *BuiltinBackupEngine) backupFile(ctx context.Context, params BackupParams, bh backupstorage.BackupHandle, fe *FileEntry, name string, chunkIndex int) (finalErr error) {
	// We need another context that does not live outside of this function.
	// Reporting progress, compressing and writing are operations that will be
	// over by the time we exit this function, they can use this cancelable context.
	// However, AddFile is something that may continue in the background even after
	// this function exits. In this case, we give it the parent context so the caller
	// has more control over when to cancel AddFile.
	cancelableCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Open the source file for reading.
	openSourceAt := time.Now()
	source, err := fe.open(params.Cnf, true)
	if err != nil {
		return err
	}
	params.Stats.Scope(stats.Operation("Source:Open")).TimedIncrement(time.Since(openSourceAt))

	defer func() {
		closeSourceAt := time.Now()
		if err := closeWithRetry(ctx, params.Logger, source, fe.Name); err != nil {
			params.Logger.Info("Failed to close source file during backup",
				slog.String("file", fe.Name),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()))
			return
		}
		params.Stats.Scope(stats.Operation("Source:Close")).TimedIncrement(time.Since(closeSourceAt))
	}()

	readStats := params.Stats.Scope(stats.Operation("Source:Read"))

	var sourceReader io.Reader
	var dataSize int64
	var label string

	if chunkIndex >= 0 {
		// Chunked backup: seek to the chunk's offset and read only chunk.Size bytes.
		// Each chunk is stored independently with its own name in the backup storage.
		chunk := &fe.Chunks[chunkIndex]
		name = chunk.StorageName
		label = fmt.Sprintf("%s[%d]", fe.Name, chunkIndex)

		if _, err := source.Seek(chunk.Offset, io.SeekStart); err != nil {
			return vterrors.Wrapf(err, "cannot seek to offset %d in %v", chunk.Offset, fe.Name)
		}
		sourceReader = ioutil.NewMeteredReader(io.LimitReader(source, chunk.Size), readStats.TimedIncrementBytes)
		dataSize = chunk.Size
	} else {
		// Whole-file backup: read the entire file.
		label = fe.Name
		fi, err := source.Stat()
		if err != nil {
			return err
		}
		sourceReader = ioutil.NewMeteredReadCloser(source, readStats.TimedIncrementBytes)
		dataSize = fi.Size()
	}

	br := newBackupReader(label, dataSize, sourceReader)
	go br.ReportProgress(cancelableCtx, builtinBackupProgress, params.Logger, false /*restore*/, attemptAttrs(fe.RetryCount))

	// Open the destination file for writing, and a buffer.
	if chunkIndex >= 0 {
		params.Logger.Info("Backing up chunk of file", fileAttrs(fe.Name, fe.RetryCount,
			slog.Int("chunk", chunkIndex),
			slog.Int64("offset", fe.Chunks[chunkIndex].Offset),
			slog.Int64("size", fe.Chunks[chunkIndex].Size))...)
	} else {
		params.Logger.Info("Backing up file", fileAttrs(fe.Name, fe.RetryCount)...)
	}
	openDestAt := time.Now()
	dest, err := bh.AddFile(ctx, name, dataSize)
	if err != nil {
		return vterrors.Wrapf(err, "cannot add file: %v,%v", name, fe.Name)
	}
	params.Stats.Scope(stats.Operation("Destination:Open")).TimedIncrement(time.Since(openDestAt))

	defer func(name, fileName string) {
		closeDestAt := time.Now()
		if rerr := closeWithRetry(ctx, params.Logger, dest, fe.Name); rerr != nil {
			rerr = vterrors.Wrapf(rerr, "failed to close destination file (%v) %v", name, fe.Name)
			params.Logger.Error("failed to close destination file",
				slog.String("file_name", name),
				slog.String("file", fe.Name),
				slog.Any("error", rerr),
				slog.String("error_code", vterrors.Code(rerr).String()))
			finalErr = errors.Join(finalErr, rerr)
			return
		}
		params.Stats.Scope(stats.Operation("Destination:Close")).TimedIncrement(time.Since(closeDestAt))
	}(name, fe.Name)

	destStats := params.Stats.Scope(stats.Operation("Destination:Write"))
	timedDest := ioutil.NewMeteredWriteCloser(dest, destStats.TimedIncrementBytes)

	bw := newBackupWriter(label, builtinBackupStorageWriteBufferSize, dataSize, timedDest)

	createAndCopy := func() (createAndCopyErr error) {
		var reader io.Reader = br
		var writer io.Writer = bw

		defer func() {
			if err := bw.Close(createAndCopyErr == nil); err != nil {
				createAndCopyErr = errors.Join(createAndCopyErr, vterrors.Wrapf(err, "cannot flush destination: %v", name))
			}

			if err := br.Close(createAndCopyErr == nil); err != nil {
				createAndCopyErr = errors.Join(createAndCopyErr, vterrors.Wrap(err, "failed to close the source reader"))
			}
		}()

		if backupStorageCompress {
			var compressor io.WriteCloser
			if ExternalCompressorCmd != "" {
				compressor, err = newExternalCompressor(cancelableCtx, ExternalCompressorCmd, writer, params.Logger)
			} else {
				compressor, err = newBuiltinCompressor(CompressionEngineName, writer, params.Logger)
			}
			if err != nil {
				return vterrors.Wrap(err, "can't create compressor")
			}

			compressStats := params.Stats.Scope(stats.Operation("Compressor:Write"))
			writer = ioutil.NewMeteredWriter(compressor, compressStats.TimedIncrementBytes)

			closer := ioutil.NewTimeoutCloser(cancelableCtx, compressor, closeTimeout)
			defer func() {
				params.Logger.Info("Closing compressor for file", fileAttrs(label, fe.RetryCount)...)
				closeCompressorAt := time.Now()
				if cerr := closeWithRetry(ctx, params.Logger, closer, "compressor"); cerr != nil {
					cerr = vterrors.Wrapf(cerr, "failed to close compressor %v", label)
					params.Logger.Error("failed to close compressor",
						slog.String("file", label),
						slog.Any("error", cerr),
						slog.String("error_code", vterrors.Code(cerr).String()))
					createAndCopyErr = errors.Join(createAndCopyErr, cerr)
					return
				}
				params.Stats.Scope(stats.Operation("Compressor:Close")).TimedIncrement(time.Since(closeCompressorAt))
			}()
		}

		if builtinBackupFileReadBufferSize > 0 {
			reader = bufio.NewReaderSize(br, int(builtinBackupFileReadBufferSize))
		}

		_, err = io.Copy(writer, reader)
		if err != nil {
			return vterrors.Wrap(err, "cannot copy data")
		}
		return nil
	}

	if err := createAndCopy(); err != nil {
		return errors.Join(finalErr, err)
	}

	// Save the hash — each chunk goroutine writes a distinct index, no race.
	if chunkIndex >= 0 {
		fe.Chunks[chunkIndex].Hash = bw.HashString()
	} else {
		fe.Hash = bw.HashString()
	}
	return nil
}

func (be *BuiltinBackupEngine) backupManifest(
	ctx context.Context,
	params BackupParams,
	bh backupstorage.BackupHandle,
	backupPosition replication.Position,
	purgedPosition replication.Position,
	fromPosition replication.Position,
	fromBackupName string,
	serverUUID string,
	mysqlVersion string,
	incrDetails *IncrementalBackupDetails,
	fes []FileEntry,
	currentAttempt int,
) (finalErr error) {
	retryStr := retryToString(currentAttempt)
	params.Logger.Info("Backing up file", fileAttrs(backupManifestFileName, currentAttempt)...)
	defer func() {
		if finalErr != nil {
			params.Logger.Info("Failed backing up file", fileAttrs(backupManifestFileName, currentAttempt)...)
		} else {
			params.Logger.Info("Completed backing up file", fileAttrs(backupManifestFileName, currentAttempt)...)
		}
	}()

	// Creating this function allows us to ensure we always close the writer no matter what,
	// and in case of success that we close it before calling bh.Wait.
	addAndWrite := func() (addAndWriteError error) {
		// open the MANIFEST
		wc, err := bh.AddFile(ctx, backupManifestFileName, backupstorage.FileSizeUnknown)
		if err != nil {
			return vterrors.Wrapf(err, "cannot add %v to backup %s", backupManifestFileName, retryStr)
		}
		defer func() {
			if err := closeWithRetry(ctx, params.Logger, wc, backupManifestFileName); err != nil {
				addAndWriteError = errors.Join(addAndWriteError, vterrors.Wrapf(err, "cannot close backup: %v", backupManifestFileName))
			}
		}()

		// Get the hostname
		hostname, err := netutil.FullyQualifiedHostname()
		if err != nil {
			hostname = ""
		}

		// Binlog entries were appended after the data files; keep them out of
		// FileEntries so that older versions can still restore the data.
		n := len(fes)
		for n > 0 && fes[n-1].Base == backupBinlogStripped {
			n--
		}

		// JSON-encode and write the MANIFEST
		bm := &builtinBackupManifest{
			// Common base fields
			BackupName:         bh.Name(),
			BackupMethod:       builtinBackupEngineName,
			Position:           backupPosition,
			PurgedPosition:     purgedPosition,
			FromPosition:       fromPosition,
			FromBackup:         fromBackupName,
			Incremental:        !fromPosition.IsZero(),
			ServerUUID:         serverUUID,
			TabletAlias:        params.TabletAlias,
			Hostname:           hostname,
			Keyspace:           params.Keyspace,
			Shard:              params.Shard,
			BackupTime:         params.BackupTime.UTC().Format(time.RFC3339),
			FinishedTime:       time.Now().UTC().Format(time.RFC3339),
			MySQLVersion:       mysqlVersion,
			UpgradeSafe:        params.UpgradeSafe,
			IncrementalDetails: incrDetails,
			IncludesBinlogs:    n < len(fes),

			// Builtin-specific fields
			FileEntries:          fes[:n],
			BinlogFileEntries:    fes[n:],
			SkipCompress:         !backupStorageCompress,
			CompressionEngine:    CompressionEngineName,
			ExternalDecompressor: ManifestExternalDecompressorCmd,
		}
		data, err := json.MarshalIndent(bm, "", "  ")
		if err != nil {
			return vterrors.Wrapf(err, "cannot JSON encode %v %s", backupManifestFileName, retryStr)
		}
		if _, err := wc.Write(data); err != nil {
			return vterrors.Wrapf(err, "cannot write %v %s", backupManifestFileName, retryStr)
		}
		return nil
	}

	err := addAndWrite()
	if err != nil {
		return err
	}

	bh.Wait()
	return bh.Error()
}

// executeRestoreFullBackup restores the files from a full backup. The underlying mysql database service is expected to be stopped.
func (be *BuiltinBackupEngine) executeRestoreFullBackup(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle, bm builtinBackupManifest) error {
	if err := prepareToRestore(ctx, params.Cnf, params.Mysqld, params.Logger, params.MysqlShutdownTimeout); err != nil {
		return err
	}

	params.Logger.Info("Restore: copying files", slog.Int("file_count", len(bm.FileEntries)))

	if _, err := be.restoreFiles(ctx, params, bh, bm); err != nil {
		// don't delete the file here because that is how we detect an interrupted restore
		return vterrors.Wrap(err, "failed to restore files")
	}
	return nil
}

// executeRestoreIncrementalBackup executes a restore of an incremental backup, and expect to run on top of a full backup's restore.
// It restores any (zero or more) binary log files and applies them onto the underlying database one at a time, but only applies those transactions
// that fall within params.RestoreToPos.GTIDSet. The rest (typically a suffix of the last binary log) are discarded.
// The underlying mysql database is expected to be up and running.
func (be *BuiltinBackupEngine) executeRestoreIncrementalBackup(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle, bm builtinBackupManifest) error {
	params.Logger.Info("Restoring incremental backup to position", slog.String("position", replication.EncodePosition(bm.Position)))
	createdDir, err := be.restoreFiles(ctx, params, bh, bm)
	defer os.RemoveAll(createdDir)
	mysqld, ok := params.Mysqld.(*Mysqld)
	if !ok {
		return vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "expected: Mysqld")
	}
	for _, fe := range bm.FileEntries {
		fe.ParentPath = createdDir
		binlogFile, err := fe.fullPath(params.Cnf)
		if err != nil {
			return vterrors.Wrap(err, "failed to restore file")
		}
		req := &mysqlctlpb.ApplyBinlogFileRequest{
			BinlogFileName:        binlogFile,
			BinlogRestoreDatetime: protoutil.TimeToProto(params.RestoreToTimestamp),
		}
		if params.RestoreToPos.GTIDSet != nil {
			req.BinlogRestorePosition = params.RestoreToPos.GTIDSet.String()
		}
		if err := mysqld.ApplyBinlogFile(ctx, req); err != nil {
			return vterrors.Wrapf(err, "failed to apply binlog file %v", binlogFile)
		}
		defer os.Remove(binlogFile)
		params.Logger.Info("Applied binlog file", slog.String("path", binlogFile))
	}
	if err != nil {
		// don't delete the file here because that is how we detect an interrupted restore
		return vterrors.Wrap(err, "failed to restore files")
	}
	params.Logger.Info("Restored incremental backup files", slog.String("dir", createdDir))

	return nil
}

// ExecuteRestore restores from a backup. If the restore is successful
// we return the position from which replication should start
// otherwise an error is returned
func (be *BuiltinBackupEngine) ExecuteRestore(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle) (*BackupManifest, error) {
	// restoreFiles limits its errgroup to params.Concurrency; a limit of zero
	// makes errgroup.Go block forever, while a negative limit means no limit.
	if params.Concurrency == 0 {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "restore concurrency must not be 0")
	}

	bm, err := be.restoreManifest(ctx, params, bh)
	if err != nil {
		return nil, err
	}
	// Copying the binlogs follows BinlogFileEntries, while what the restore does after
	// mysqld starts follows IncludesBinlogs, and only a full backup includes binlogs.
	// Refuse a corrupt or hand-edited manifest that disagrees, rather than install
	// binlogs that the restore then removes, or points mysqld's index at.
	if bm.IncludesBinlogs != (len(bm.BinlogFileEntries) > 0) || (bm.Incremental && bm.IncludesBinlogs) {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "invalid %s: IncludesBinlogs is %t with %d binlog entries, in an incremental backup: %t",
			backupManifestFileName, bm.IncludesBinlogs, len(bm.BinlogFileEntries), bm.Incremental)
	}

	// A restore that can't be done in direct write mode fails here, while mysqld and its data
	// are still in place.
	if restoreWithDirectIO(bm) {
		fes := append(slices.Clip(bm.FileEntries), bm.BinlogFileEntries...)
		if err := checkDirectRestore(params.Cnf, fes); err != nil {
			return nil, err
		}
		logDirectRestore(params.Logger, fes)
	}

	if !bm.Incremental {
		if err := checkUndoDirectory(ctx, params, bm.FileEntries); err != nil {
			return nil, err
		}
	}

	// mark restore as in progress
	if err := createStateFile(params.Cnf); err != nil {
		return nil, err
	}

	if bm.Incremental {
		err = be.executeRestoreIncrementalBackup(ctx, params, bh, bm)
	} else {
		err = be.executeRestoreFullBackup(ctx, params, bh, bm)
	}
	if err != nil {
		return nil, err
	}
	params.Logger.Info("Restore: returning replication position", slog.String("position", replication.EncodePosition(bm.Position)))
	return &bm.BackupManifest, nil
}

func (be *BuiltinBackupEngine) restoreManifest(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle) (bm builtinBackupManifest, finalErr error) {
	var retryCount int
	defer func() {
		if finalErr != nil {
			params.Logger.Info("Failed restoring file", fileAttrs(backupManifestFileName, retryCount)...)
		} else {
			params.Logger.Info("Completed restoring file", fileAttrs(backupManifestFileName, retryCount)...)
		}
	}()

	for ; retryCount <= maxRetriesPerFile; retryCount++ {
		params.Logger.Info("Restoring file", fileAttrs(backupManifestFileName, retryCount)...)
		if finalErr = getBackupManifestInto(ctx, bh, &bm); finalErr == nil || vterrors.Code(finalErr) == vtrpcpb.Code_FAILED_PRECONDITION {
			break
		}
		params.Logger.Info("Failed restoring file", fileAttrs(backupManifestFileName, retryCount)...)
	}
	return
}

// restoreFiles will copy all the files from the BackupStorage to the
// right place.
func (be *BuiltinBackupEngine) restoreFiles(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle, bm builtinBackupManifest) (createdDir string, err error) {
	// For optimization, we are replacing pargzip with pgzip, so newBuiltinDecompressor doesn't have to compare and print warning for every file
	// since newBuiltinDecompressor is helper method and does not hold any state, it was hard to do it in that method itself.
	if bm.CompressionEngine == PargzipCompressor {
		params.Logger.Warn(`engine "pargzip" doesn't support decompression, using "pgzip" instead`)
		bm.CompressionEngine = PgzipCompressor
		defer func() {
			bm.CompressionEngine = PargzipCompressor
		}()
	}

	if bm.Incremental {
		createdDir, err = os.MkdirTemp(builtinIncrementalRestorePath, "restore-incremental-*")
		if err != nil {
			return "", err
		}
	}
	fes := bm.FileEntries
	if len(bm.BinlogFileEntries) > 0 {
		// Binlog entries were stored after the data files, so their storage names
		// continue FileEntries' indices; restore them in the same pass.
		fes = append(slices.Clip(bm.FileEntries), bm.BinlogFileEntries...)
	}

	// For chunked files, we pre-create the files at the right size, each chunk then only writes to the right offset.
	// This is done to prevent them from being truncated when retries happen.
	if err := createChunkedDestinations(ctx, fes, params.Cnf, createdDir, restoreWithDirectIO(bm), params.Logger); err != nil {
		return "", err
	}

	restoreErr := be.restoreFileEntries(ctx, fes, bh, bm, params, createdDir)
	if errors.Is(restoreErr, errRestoreFatal) {
		return "", restoreErr
	}
	files := bh.GetFailedFiles()
	if restoreErr != nil && len(files) == 0 {
		return "", restoreErr
	}
	if len(files) > 0 {
		newFEs := make([]FileEntry, len(fes))
		for _, file := range files {
			feIdx, chunkIdx, parseErr := parseBackupName(file)
			if parseErr != nil {
				return "", parseErr
			}
			oldFe := fes[feIdx]
			if newFEs[feIdx].Name == "" {
				newFEs[feIdx] = FileEntry{
					Base:       oldFe.Base,
					Name:       oldFe.Name,
					ParentPath: oldFe.ParentPath,
					Hash:       oldFe.Hash,
					RetryCount: 1,
				}
			}
			if chunkIdx >= 0 {
				newFEs[feIdx].Chunks = append(newFEs[feIdx].Chunks, oldFe.Chunks[chunkIdx])
			}
			bh.ResetErrorForFile(file)
		}
		err = be.restoreFileEntries(ctx, newFEs, bh, bm, params, createdDir)
		if err != nil {
			return "", err
		}
	}
	if len(bm.BinlogFileEntries) > 0 {
		if err := finishBinlogRestore(params.Cnf, fes[len(bm.FileEntries):]); err != nil {
			return "", err
		}
	}
	return createdDir, nil
}

// validateChunkMetadata checks that a file's chunk list is well-formed: no negative
// offsets, no non-positive sizes, no int64 overflow, correct StorageName format, and
// contiguous coverage with no gaps or overlaps. Sorts chunks by offset in place.
// Returns the total file size on success.
func validateChunkMetadata(fe *FileEntry, fileIndex int) (int64, error) {
	sort.Slice(fe.Chunks, func(a, b int) bool {
		return fe.Chunks[a].Offset < fe.Chunks[b].Offset
	})

	var expectedOffset int64
	for j, c := range fe.Chunks {
		if c.Offset < 0 || c.Size <= 0 {
			return 0, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "invalid chunk metadata for file %v chunk %d: offset=%d, size=%d", fe.Name, j, c.Offset, c.Size)
		}
		if c.Offset > math.MaxInt64-c.Size {
			return 0, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "chunk metadata for file %v chunk %d overflows int64: offset=%d, size=%d", fe.Name, j, c.Offset, c.Size)
		}
		expectedName := fmt.Sprintf("%d-%d", fileIndex, j)
		if c.StorageName != expectedName {
			return 0, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "unexpected storage name for file %v chunk %d: got %q, expected %q", fe.Name, j, c.StorageName, expectedName)
		}
		if c.Offset != expectedOffset {
			return 0, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "chunk metadata for file %v chunk %d has gap/overlap: expected offset %d, got %d", fe.Name, j, expectedOffset, c.Offset)
		}
		expectedOffset = c.Offset + c.Size
	}

	return expectedOffset, nil
}

// restoreWithDirectIO reports whether the chunks of bm are restored with O_DIRECT. Incremental
// backups are always restored buffered: their binlogs are written to a temporary directory and
// read back once, so O_DIRECT gains nothing there, and that directory may not support it.
func restoreWithDirectIO(bm builtinBackupManifest) bool {
	return builtinBackupRestoreWriteMode.String() == restoreWriteModeDirect && !bm.Incremental
}

// createChunkedDestinations pre-creates and pre-sizes destination files for chunked
// entries. This is called once before any restore pass so that restoreFileEntries can
// always open them with O_WRONLY (no truncation), making retries safe. When direct is
// set, the files are preallocated for O_DIRECT writes; checkDirectRestore already
// checked that they can be.
func createChunkedDestinations(ctx context.Context, fes []FileEntry, cnf *Mycnf, createdDir string, direct bool, logger logutil.Logger) error {
	for i := range fes {
		fe := &fes[i]
		if len(fe.Chunks) == 0 {
			// Non-chunked files are not pre-created. this is handled by the restoreFileEntries function.
			continue
		}
		fe.ParentPath = createdDir

		totalSize, err := validateChunkMetadata(fe, i)
		if err != nil {
			return err
		}

		dest, err := fe.open(cnf, false)
		if err != nil {
			return vterrors.Wrapf(err, "can't create destination for chunked file %v", fe.Name)
		}
		if err := sizeChunkedDestination(dest, totalSize, direct); err != nil {
			closeWithRetry(ctx, logger, dest, fe.Name)
			return vterrors.Wrapf(err, "can't pre-size chunked file %v", fe.Name)
		}
		if err := closeWithRetry(ctx, logger, dest, fe.Name); err != nil {
			return vterrors.Wrapf(err, "can't close pre-sized chunked file %v", fe.Name)
		}
	}
	return nil
}

// logDirectRestore logs how many of the files in fes are restored with O_DIRECT. Only chunked files
// are, so direct write mode has no effect on a backup without them, which it warns about.
func logDirectRestore(logger logutil.Logger, fes []FileEntry) {
	var files, chunks int
	for _, fe := range fes {
		if len(fe.Chunks) > 0 {
			files++
			chunks += len(fe.Chunks)
		}
	}
	if files == 0 {
		logger.Warningf("--builtinbackup-restore-write-mode=direct has no effect: none of the %d files of the backup is chunked, so they are all written buffered", len(fes))
		return
	}
	logger.Infof("Restoring %d of %d files with O_DIRECT, in %d chunks; the other files are written buffered", files, len(fes), chunks)
}

// checkDirectRestore checks that the chunked files in fes can be restored in direct write mode,
// before the restore changes anything: that their chunks are aligned, and that the directories
// they are restored under support O_DIRECT and fallocate. Each of those root directories is
// probed once, with a scratch file.
func checkDirectRestore(cnf *Mycnf, fes []FileEntry) error {
	var roots []string
	for i := range fes {
		fe := &fes[i]
		if len(fe.Chunks) == 0 {
			continue
		}
		if err := checkChunksAligned(fe); err != nil {
			return err
		}
		root, err := fe.rootDir(cnf)
		if err != nil {
			return vterrors.Wrapf(err, "can't get the directory of chunked file %v", fe.Name)
		}
		if !slices.Contains(roots, root) {
			roots = append(roots, root)
		}
	}
	for _, root := range roots {
		if err := probeDirectIO(root); err != nil {
			return vterrors.Wrapf(err, "can't restore chunked files under %v with O_DIRECT", root)
		}
	}
	return nil
}

// probeDirectIO checks that files in dir, which it creates if needed, can be opened with O_DIRECT
// and preallocated, using a scratch file that it removes.
func probeDirectIO(dir string) (err error) {
	if err := os2.MkdirAll(dir); err != nil {
		return vterrors.Wrapf(err, "can't create directory %v", dir)
	}
	f, err := os.CreateTemp(dir, ".direct-io-probe-*")
	if err != nil {
		return vterrors.Wrapf(err, "can't create a scratch file in %v", dir)
	}
	defer func() {
		if cleanupErr := errors.Join(f.Close(), os.Remove(f.Name())); cleanupErr != nil && err == nil {
			err = vterrors.Wrapf(cleanupErr, "can't remove scratch file %v", f.Name())
		}
	}()
	if err := checkDirectIO(f.Name()); err != nil {
		return err
	}
	return sizeChunkedDestination(f, directIOAlignment, true)
}

// directModeErrorf returns the error of a restore that can't be done in direct write mode. It is
// a FAILED_PRECONDITION, so that the restore is not retried.
func directModeErrorf(format string, args ...any) error {
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "can't restore with --builtinbackup-restore-write-mode=direct, use --builtinbackup-restore-write-mode=buffered instead: %s", fmt.Sprintf(format, args...))
}

// checkChunksAligned checks that every chunk of fe starts at a multiple of backupFileChunkSizeMultiple,
// as in backups taken with a chunk size that is a multiple of it, so that the chunks can be restored
// with O_DIRECT whatever the page size is.
func checkChunksAligned(fe *FileEntry) error {
	multiple := int64(backupFileChunkSizeMultiple)
	for _, c := range fe.Chunks {
		if c.Offset%multiple != 0 {
			return directModeErrorf("chunk %v of %v starts at offset %d, which is not a multiple of %d", c.StorageName, fe.Name, c.Offset, multiple)
		}
	}
	return nil
}

// checkDirectIO checks that the file at path can be opened with O_DIRECT, and written with it in
// blocks of directIOAlignment, by writing one block at its start.
func checkDirectIO(path string) (err error) {
	f, err := openForDirectWrite(path)
	if vterrors.Code(err) == vtrpcpb.Code_UNIMPLEMENTED {
		return directModeErrorf("%v", err)
	}
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	// A device whose logical blocks are larger than directIOAlignment rejects the write with EINVAL.
	if _, err := probeWriteAt(f, alignedBuffer(directIOAlignment), 0); err != nil {
		if errors.Is(err, syscall.EINVAL) {
			return directModeErrorf("O_DIRECT writes of %d bytes are not supported: %v", directIOAlignment, err)
		}
		return err
	}
	return nil
}

// sizeChunkedDestination extends the destination of a chunked file to its final size. In direct
// write mode the blocks are preallocated, because ext4 only lets O_DIRECT writes to the same file
// run concurrently when they land on allocated blocks; writes into holes serialize on the inode
// lock.
func sizeChunkedDestination(dest *os.File, size int64, direct bool) error {
	if !direct {
		return dest.Truncate(size)
	}
	err := fallocate(dest, size)
	if vterrors.Code(err) == vtrpcpb.Code_UNIMPLEMENTED {
		return directModeErrorf("%v", err)
	}
	return err
}

// restoreWorkItem represents a single unit of restore work: either a chunk of a
// chunked file, or a whole non-chunked file.
type restoreWorkItem struct {
	fe       *FileEntry
	chunk    *FileChunk // nil for non-chunked files
	destPath string     // full path for chunked files, empty for non-chunked
	name     string     // storage name for error recording
}

func (be *BuiltinBackupEngine) restoreFileEntries(ctx context.Context, fes []FileEntry, bh backupstorage.BackupHandle, bm builtinBackupManifest, params RestoreParams, createdDir string) error {
	parentCtx := ctx
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(params.Concurrency)

	// Build work items. Chunked files resolve their destination path here;
	// each chunk opens/closes the fd independently during execution.
	var workItems []restoreWorkItem
	var setupErr error
	for i := range fes {
		if fes[i].Name == "" {
			continue
		}
		fe := &fes[i]
		fe.ParentPath = createdDir

		if len(fe.Chunks) > 0 {
			fullPath, pathErr := fe.fullPath(params.Cnf)
			if pathErr != nil {
				setupErr = vterrors.Wrapf(pathErr, "can't get path for chunked file %v", fe.Name)
				break
			}

			for j := range fe.Chunks {
				workItems = append(workItems, restoreWorkItem{
					fe:       fe,
					chunk:    &fe.Chunks[j],
					destPath: fullPath,
					name:     fe.Chunks[j].StorageName,
				})
			}
		} else {
			workItems = append(workItems, restoreWorkItem{
				fe:   fe,
				name: strconv.Itoa(i),
			})
		}
	}

	if setupErr != nil {
		return fmt.Errorf("%w: %w", errRestoreFatal, setupErr)
	}

	// Phase 2: Dispatch all work items concurrently.
	for _, wi := range workItems {
		if ctx.Err() != nil {
			break
		}
		g.Go(func() error {
			select {
			case <-ctx.Done():
				params.Logger.Error("Context canceled or timed out during restore", slog.String("file", wi.fe.Name))
				bh.RecordError(wi.name, vterrors.Errorf(vtrpcpb.Code_CANCELED, "context canceled"))
				return nil
			default:
			}

			var err error
			if wi.chunk != nil {
				params.Logger.Info("Restoring chunk of file",
					slog.String("file_name", wi.name),
					slog.String("file", wi.fe.Name),
					slog.Int64("offset", wi.chunk.Offset),
					slog.Int64("size", wi.chunk.Size))
				err = be.restoreFileChunk(ctx, params, bh, wi.chunk, bm, wi.destPath)
			} else {
				params.Logger.Info("Copying file", fileAttrs(wi.fe.Name, wi.fe.RetryCount, slog.String("file_name", wi.name))...)
				err = be.restoreFile(ctx, params, bh, wi.fe, bm, wi.name)
			}

			if err != nil {
				wrappedErr := vterrors.Wrapf(err, "failed to restore %v", wi.name)
				bh.RecordError(wi.name, wrappedErr)
				if wi.fe.RetryCount >= maxRetriesPerFile || hasErrorCode(err, vtrpcpb.Code_FAILED_PRECONDITION) {
					// This is the last attempt, and we have an error, we can return an error,
					// which will let errgroup know it can cancel the context.
					return wrappedErr
				}
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		if hasErrorCode(err, vtrpcpb.Code_FAILED_PRECONDITION) {
			return fmt.Errorf("%w: %w", errRestoreFatal, err)
		}
		return err
	}
	return errors.Join(bh.Error(), parentCtx.Err())
}

// createDecompressor sets up decompression based on the backup manifest settings.
// Returns the wrapped reader, a cleanup function (must be deferred), and error.
func createDecompressor(ctx context.Context, bm builtinBackupManifest, reader io.Reader, params RestoreParams, name string) (io.Reader, func() error, error) {
	deCompressionEngine := bm.CompressionEngine
	if deCompressionEngine == "" {
		deCompressionEngine = PgzipCompressor
	}

	externalDecompressorCmd := resolveExternalDecompressor(bm.ExternalDecompressor)

	var decompressor io.ReadCloser
	var err error
	if externalDecompressorCmd != "" {
		if deCompressionEngine == ExternalCompressor {
			deCompressionEngine = externalDecompressorCmd
			decompressor, err = newExternalDecompressor(ctx, deCompressionEngine, reader, params.Logger)
		} else {
			decompressor, err = newBuiltinDecompressor(deCompressionEngine, reader, params.Logger)
		}
	} else {
		if deCompressionEngine == ExternalCompressor {
			return nil, nil, fmt.Errorf("%w value: %q", errUnsupportedDeCompressionEngine, ExternalCompressor)
		}
		decompressor, err = newBuiltinDecompressor(deCompressionEngine, reader, params.Logger)
	}
	if err != nil {
		return nil, nil, vterrors.Wrap(err, "can't create decompressor")
	}

	closer := ioutil.NewTimeoutCloser(ctx, decompressor, closeTimeout)
	decompressStats := params.Stats.Scope(stats.Operation("Decompressor:Read"))
	wrappedReader := ioutil.NewMeteredReader(decompressor, decompressStats.TimedIncrementBytes)

	cleanup := func() error {
		params.Logger.Info("closing decompressor", slog.String("file_name", name))
		closeAt := time.Now()
		cerr := closeWithRetry(ctx, params.Logger, closer, "decompressor")
		if cerr != nil {
			cerr = vterrors.Wrapf(cerr, "failed to close decompressor %v", name)
			params.Logger.Error("failed to close decompressor",
				slog.String("file_name", name),
				slog.Any("error", cerr),
				slog.String("error_code", vterrors.Code(cerr).String()))
		}
		params.Stats.Scope(stats.Operation("Decompressor:Close")).TimedIncrement(time.Since(closeAt))
		return cerr
	}
	return wrappedReader, cleanup, nil
}

// restoreFile restores an individual non-chunked file.
func (be *BuiltinBackupEngine) restoreFile(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle, fe *FileEntry, bm builtinBackupManifest, name string) (finalErr error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Open the source file for reading.
	openSourceAt := time.Now()
	source, err := bh.ReadFile(ctx, name)
	if err != nil {
		return vterrors.Wrap(err, "can't open source file for reading")
	}
	params.Stats.Scope(stats.Operation("Source:Open")).TimedIncrement(time.Since(openSourceAt))

	readStats := params.Stats.Scope(stats.Operation("Source:Read"))
	timedSource := ioutil.NewMeteredReader(source, readStats.TimedIncrementBytes)

	defer func() {
		closeSourceAt := time.Now()
		if err := closeWithRetry(ctx, params.Logger, source, fe.Name); err != nil {
			params.Logger.Error("Failed to close source file during restore",
				slog.String("file_name", name),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()))
			return
		}
		params.Stats.Scope(stats.Operation("Source:Close")).TimedIncrement(time.Since(closeSourceAt))
	}()

	br := newBackupReader(fe.Name, 0, timedSource)
	go br.ReportProgress(ctx, builtinBackupProgress, params.Logger, true, attemptAttrs(fe.RetryCount))
	defer func() {
		if err := br.Close(finalErr == nil); err != nil {
			finalErr = vterrors.Wrap(finalErr, "failed to close the source reader")
		}
	}()
	var reader io.Reader = br

	// Open the destination file for writing.
	openDestAt := time.Now()
	dest, err := fe.open(params.Cnf, false)
	if err != nil {
		return vterrors.Wrap(err, "can't open destination file for writing")
	}
	params.Stats.Scope(stats.Operation("Destination:Open")).TimedIncrement(time.Since(openDestAt))

	defer func() {
		closeDestAt := time.Now()
		if cerr := closeWithRetry(ctx, params.Logger, dest, fe.Name); cerr != nil {
			finalErr = errors.Join(finalErr, vterrors.Wrap(cerr, "failed to close destination file"))
			params.Logger.Error("Failed to close destination file during restore",
				slog.String("path", dest.Name()),
				slog.Any("error", cerr),
				slog.String("error_code", vterrors.Code(cerr).String()))
			return
		}
		params.Stats.Scope(stats.Operation("Destination:Close")).TimedIncrement(time.Since(closeDestAt))
	}()

	writeStats := params.Stats.Scope(stats.Operation("Destination:Write"))
	timedDest := ioutil.NewMeteredWriter(dest, writeStats.TimedIncrementBytes)
	bufferedDest := bufio.NewWriterSize(timedDest, int(builtinBackupFileWriteBufferSize))

	if !bm.SkipCompress {
		var decompressCleanup func() error
		reader, decompressCleanup, err = createDecompressor(ctx, bm, reader, params, name)
		if err != nil {
			return err
		}
		defer func() {
			if cerr := decompressCleanup(); cerr != nil {
				finalErr = errors.Join(finalErr, cerr)
			}
		}()
	}

	if _, err := io.Copy(bufferedDest, reader); err != nil {
		return vterrors.Wrap(err, "failed to copy file contents")
	}

	hash := br.HashString()
	if hash != fe.Hash {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "hash mismatch for %v, got %v expected %v", fe.Name, hash, fe.Hash)
	}

	if err := bufferedDest.Flush(); err != nil {
		return vterrors.Wrap(err, "failed to flush destination buffer")
	}

	return nil
}

// offsetWriter writes to a file at a specific offset using pwrite semantics.
// Multiple offsetWriters can write to the same file concurrently at different offsets.
type offsetWriter struct {
	f      *os.File
	offset int64
}

func (w *offsetWriter) Write(p []byte) (int, error) {
	n, err := w.f.WriteAt(p, w.offset)
	w.offset += int64(n)
	return n, err
}

// flushWriter is a buffered writer, either a bufio.Writer or a directIOWriter.
type flushWriter interface {
	io.Writer
	Flush() error
}

// openChunkDestination opens the pre-sized destination file of a chunk for writing, with O_DIRECT
// when direct is set.
func openChunkDestination(destPath string, direct bool) (*os.File, error) {
	if direct {
		return openForDirectWrite(destPath)
	}
	return openFile(destPath, os.O_WRONLY, 0o644)
}

// restoreFileChunk restores a single chunk of a large file. The destination
// file has been pre-created and pre-sized by createChunkedDestinations; this
// function opens it for pwrite and closes it when done.
func (be *BuiltinBackupEngine) restoreFileChunk(ctx context.Context, params RestoreParams, bh backupstorage.BackupHandle, chunk *FileChunk, bm builtinBackupManifest, destPath string) (finalErr error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// checkDirectRestore already checked that direct write mode can be used.
	direct := restoreWithDirectIO(bm)
	openDestAt := time.Now()
	dest, err := openChunkDestination(destPath, direct)
	if err != nil {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "can't open destination for chunk %v: %v", chunk.StorageName, err)
	}
	params.Stats.Scope(stats.Operation("Destination:Open")).TimedIncrement(time.Since(openDestAt))
	defer func() {
		closeDestAt := time.Now()
		if cerr := closeWithRetry(ctx, params.Logger, dest, chunk.StorageName); cerr != nil {
			if finalErr != nil {
				params.Logger.Error("Chunk had prior error before close failure",
					slog.String("file_name", chunk.StorageName),
					slog.Any("error", finalErr),
					slog.String("error_code", vterrors.Code(finalErr).String()))
			}
			// Overwrite (not join) so that closeWithRetry's FAILED_PRECONDITION code
			// propagates through the dispatch's vterrors.Code() check, ensuring the
			// error is treated as fatal and not retried.
			finalErr = cerr
			return
		}
		params.Stats.Scope(stats.Operation("Destination:Close")).TimedIncrement(time.Since(closeDestAt))
	}()

	openSourceAt := time.Now()
	source, err := bh.ReadFile(ctx, chunk.StorageName)
	if err != nil {
		return vterrors.Wrapf(err, "can't open source chunk %v for reading", chunk.StorageName)
	}
	params.Stats.Scope(stats.Operation("Source:Open")).TimedIncrement(time.Since(openSourceAt))

	readStats := params.Stats.Scope(stats.Operation("Source:Read"))
	timedSource := ioutil.NewMeteredReader(source, readStats.TimedIncrementBytes)

	defer func() {
		closeSourceAt := time.Now()
		if err := closeWithRetry(ctx, params.Logger, source, chunk.StorageName); err != nil {
			params.Logger.Error("Failed to close source chunk during restore",
				slog.String("file_name", chunk.StorageName),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()))
			return
		}
		params.Stats.Scope(stats.Operation("Source:Close")).TimedIncrement(time.Since(closeSourceAt))
	}()

	br := newBackupReader(chunk.StorageName, 0, timedSource)
	go br.ReportProgress(ctx, builtinBackupProgress, params.Logger, true, nil)
	defer func() {
		if err := br.Close(finalErr == nil); err != nil {
			finalErr = errors.Join(finalErr, vterrors.Wrap(err, "failed to close source reader"))
		}
	}()
	var reader io.Reader = br

	if !bm.SkipCompress {
		var decompressCleanup func() error
		reader, decompressCleanup, err = createDecompressor(ctx, bm, reader, params, chunk.StorageName)
		if err != nil {
			return err
		}
		defer func() {
			if cerr := decompressCleanup(); cerr != nil {
				finalErr = errors.Join(finalErr, cerr)
			}
		}()
	}

	ow := &offsetWriter{f: dest, offset: chunk.Offset}
	writeStats := params.Stats.Scope(stats.Operation("Destination:Write"))
	timedDest := ioutil.NewMeteredWriter(ow, writeStats.TimedIncrementBytes)
	var bufferedDest flushWriter
	if direct {
		bufferedDest = newDirectIOWriter(dest, timedDest, int(builtinBackupFileWriteBufferSize))
	} else {
		bufferedDest = bufio.NewWriterSize(timedDest, int(builtinBackupFileWriteBufferSize))
	}

	if _, err := io.Copy(bufferedDest, reader); err != nil {
		return vterrors.Wrapf(err, "failed to copy chunk %v", chunk.StorageName)
	}

	if err := bufferedDest.Flush(); err != nil {
		return vterrors.Wrapf(err, "failed to flush chunk %v", chunk.StorageName)
	}

	// Hash check first: a truncated read fails with INTERNAL (retryable).
	// Size check second: if the hash passes but the size is wrong, the MANIFEST metadata is corrupt (fatal).
	hash := br.HashString()
	if hash != chunk.Hash {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "hash mismatch for chunk %v, got %v expected %v", chunk.StorageName, hash, chunk.Hash)
	}

	// ow.offset holds initial offset + bytes written, so we can obtain how much we wrote by subtracting the initial offset.
	written := ow.offset - chunk.Offset
	if written != chunk.Size {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "chunk %v: decompressed size mismatch: wrote %d bytes, expected %d", chunk.StorageName, written, chunk.Size)
	}

	return nil
}

// ShouldDrainForBackup satisfies the BackupEngine interface
// backup requires query service to be stopped, hence true
func (be *BuiltinBackupEngine) ShouldDrainForBackup(req *tabletmanagerdatapb.BackupRequest) bool {
	if req != nil && req.IncrementalFromPos != "" {
		// Incremental backup: we do not drain the tablet.
		return false
	}
	return true
}

// ShouldStartMySQLAfterRestore signifies if this backup engine needs to restart MySQL once the restore is completed.
func (be *BuiltinBackupEngine) ShouldStartMySQLAfterRestore() bool {
	return true
}

func (be *BuiltinBackupEngine) Name() string { return builtinBackupEngineName }

func getPrimaryPosition(ctx context.Context, tmc tmclient.TabletManagerClient, ts *topo.Server, keyspace, shard string) (replication.Position, error) {
	si, err := ts.GetShard(ctx, keyspace, shard)
	if err != nil {
		return replication.Position{}, vterrors.Wrap(err, "can't read shard")
	}
	if topoproto.TabletAliasIsZero(si.PrimaryAlias) {
		return replication.Position{}, fmt.Errorf("shard %v/%v has no primary", keyspace, shard)
	}
	ti, err := ts.GetTablet(ctx, si.PrimaryAlias)
	if err != nil {
		return replication.Position{}, fmt.Errorf("can't get primary tablet record %v: %v", topoproto.TabletAliasString(si.PrimaryAlias), err)
	}
	posStr, err := tmc.PrimaryPosition(ctx, ti.Tablet)
	if err != nil {
		return replication.Position{}, fmt.Errorf("can't get primary replication position: %v", err)
	}
	pos, err := replication.DecodePosition(posStr)
	if err != nil {
		return replication.Position{}, fmt.Errorf("can't decode primary replication position %q: %v", posStr, err)
	}
	return pos, nil
}

func init() {
	BackupRestoreEngineMap[builtinBackupEngineName] = &BuiltinBackupEngine{}
}

// closeWithRetry does just what it says. Retrying a close operation is important as
// an error is most likely transient/ephemeral and leaving around open file descriptors
// can lead to later problems as the file may be in a sort-of uploaded state where it
// exists but has not yet been finalized (this is true for GCS). This can cause
// unexpected behavior if you retry the file while the original request is still in this
// state. Most implementations such as GCS will automatically retry operations, but close
// is one that may be left to the caller (this is true for GCS).
// We model this retry after the GCS retry implementation described here:
// https://cloud.google.com/storage/docs/retry-strategy#go
func closeWithRetry(ctx context.Context, logger logutil.Logger, file io.Closer, name string) error {
	backoff := 1 * time.Second
	backoffLimit := backoff * 30
	var err error
	retries := 0
	fileType := "source"
	if _, ok := file.(io.Writer); ok {
		fileType = "destination"
	}
	for {
		if err = file.Close(); err == nil {
			return nil
		}
		if retries == maxFileCloseRetries {
			// Let's give up as this does not appear to be transient. We cannot know
			// the full list of all transient/ephemeral errors across all backup engine
			// providers so we consider it permanent at this point. We return a
			// FAILED_PRECONDITION code which tells the upper layers not to retry as we
			// now cannot be sure that this backup would be usable when it finishes.
			logger.Error("Failed to close file after the maximum number of attempts, giving up",
				slog.String("file_type", fileType),
				slog.String("file", name),
				slog.Int("max_retries", maxFileCloseRetries),
				slog.Any("error", err))
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "failed to close the %s file after %d attempts, giving up", fileType, maxFileCloseRetries)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			// Exponential backoff with 2 as a factor.
			if backoff != backoffLimit {
				updatedBackoff := time.Duration(float64(backoff) * 2)
				backoff = min(updatedBackoff, backoffLimit)
			}
		}
		retries++
		logger.Error("Failed to close file, will retry",
			slog.String("file_type", fileType),
			slog.String("file", name),
			slog.Int("retry", retries),
			slog.Int("max_retries", maxFileCloseRetries),
			slog.Duration("retry_delay", backoff),
			slog.Any("error", err))
	}
}
