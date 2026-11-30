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

package mysqlctl

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/filebackupstorage"
	"vitess.io/vitess/go/vt/vterrors"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

func TestDirectIOWriter(t *testing.T) {
	const bufSize = 64 * 1024

	tests := []struct {
		name   string
		offset int64
		size   int
	}{
		{name: "multiple of the buffer", offset: 0, size: 3 * bufSize},
		{name: "unaligned tail", offset: 0, size: 2*bufSize + 3*directIOAlignment + 123},
		{name: "smaller than the alignment", offset: 0, size: 100},
		{name: "aligned non-zero offset with unaligned tail", offset: 1024 * 1024, size: bufSize + 4567},
	}
	for _, tt := range tests {
		for _, viaReadFrom := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/readFrom=%v", tt.name, viaReadFrom), func(t *testing.T) {
				data := make([]byte, tt.size)
				_, err := rand.Read(data)
				require.NoError(t, err)

				dir := t.TempDir()
				requireDirectIO(t, dir)
				p := path.Join(dir, "file")
				require.NoError(t, os.WriteFile(p, nil, 0o644))
				require.NoError(t, os.Truncate(p, tt.offset+int64(tt.size)))

				f, err := openForDirectWrite(p)
				require.NoError(t, err)
				require.True(t, directIOEnabled(t, f))

				w := newDirectIOWriter(f, &offsetWriter{f: f, offset: tt.offset}, bufSize)
				if viaReadFrom {
					n, err := w.ReadFrom(bytes.NewReader(data))
					require.NoError(t, err)
					require.EqualValues(t, tt.size, n)
				} else {
					// Odd-sized writes so the buffer fills up mid-write.
					for rest := data; len(rest) > 0; {
						n := min(len(rest), 10000)
						written, err := w.Write(rest[:n])
						require.NoError(t, err)
						require.Equal(t, n, written)
						rest = rest[n:]
					}
				}
				require.NoError(t, w.Flush())
				require.NoError(t, f.Close())

				got, err := os.ReadFile(p)
				require.NoError(t, err)
				assert.Equal(t, make([]byte, tt.offset), got[:tt.offset], "bytes before the offset must be untouched")
				assert.True(t, bytes.Equal(data, got[tt.offset:]), "written data does not match")
			})
		}
	}
}

func TestDirectIOWriterDisablesDirectIOOnlyForUnalignedTail(t *testing.T) {
	dir := t.TempDir()
	requireDirectIO(t, dir)
	p := path.Join(dir, "file")
	require.NoError(t, os.WriteFile(p, nil, 0o644))
	require.NoError(t, os.Truncate(p, 2*directIOAlignment))

	f, err := openForDirectWrite(p)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, f.Close()) })

	w := newDirectIOWriter(f, &offsetWriter{f: f}, directIOAlignment)
	_, err = w.Write(make([]byte, directIOAlignment))
	require.NoError(t, err)
	require.NoError(t, w.Flush())
	assert.True(t, directIOEnabled(t, f), "aligned data should not disable O_DIRECT")

	_, err = w.Write(make([]byte, 10))
	require.NoError(t, err)
	require.NoError(t, w.Flush())
	assert.False(t, directIOEnabled(t, f), "an unaligned tail must be written with O_DIRECT disabled")
}

// TestDirectIOWriterBufferSizes checks that buffer sizes that aren't a multiple of the alignment,
// which --builtinbackup-file-write-buffer-size allows, are rounded up to one that O_DIRECT accepts.
func TestDirectIOWriterBufferSizes(t *testing.T) {
	for _, size := range []int{0, 1, 5000} {
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			data := make([]byte, 3*directIOAlignment+123)
			_, err := rand.Read(data)
			require.NoError(t, err)

			dir := t.TempDir()
			requireDirectIO(t, dir)
			p := path.Join(dir, "file")
			require.NoError(t, os.WriteFile(p, nil, 0o644))
			require.NoError(t, os.Truncate(p, int64(len(data))))
			f, err := openForDirectWrite(p)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, f.Close()) })

			w := newDirectIOWriter(f, &offsetWriter{f: f}, size)
			n, err := w.ReadFrom(bytes.NewReader(data))
			require.NoError(t, err)
			require.EqualValues(t, len(data), n)
			require.NoError(t, w.Flush())

			got, err := os.ReadFile(p)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(data, got), "written data does not match")
		})
	}
}

// shortWriter writes all but the last byte it is given, without an error.
type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) {
	return len(p) - 1, nil
}

// TestDirectIOWriterShortWrite checks that a write that writes less than it was given, without an
// error, fails with io.ErrShortWrite.
func TestDirectIOWriterShortWrite(t *testing.T) {
	w := newDirectIOWriter(nil, shortWriter{}, directIOAlignment)
	_, err := w.Write(make([]byte, directIOAlignment))
	require.NoError(t, err)
	assert.ErrorIs(t, w.Flush(), io.ErrShortWrite)
}

// emptyReader returns neither data nor an error.
type emptyReader struct{}

func (emptyReader) Read([]byte) (int, error) {
	return 0, nil
}

// TestDirectIOWriterReadFromNoProgress checks that ReadFrom gives up on a reader that keeps
// returning neither data nor an error, like bufio.Writer does, instead of looping forever.
func TestDirectIOWriterReadFromNoProgress(t *testing.T) {
	w := newDirectIOWriter(nil, io.Discard, directIOAlignment)
	_, err := w.ReadFrom(emptyReader{})
	assert.ErrorIs(t, err, io.ErrNoProgress)
}

func TestRestoreChunksWriteMode(t *testing.T) {
	const fileSize = 4*64*1024 + 1000

	tests := []struct {
		name        string
		mode        string
		chunkSize   int64
		concurrency int
		compress    bool
		// expectDirect is whether the chunks should be written with O_DIRECT.
		expectDirect bool
	}{
		{
			name:        "buffered",
			mode:        restoreWriteModeBuffered,
			chunkSize:   64 * 1024,
			concurrency: 1,
		},
		{
			name:         "direct",
			mode:         restoreWriteModeDirect,
			chunkSize:    64 * 1024,
			concurrency:  1,
			expectDirect: true,
		},
		{
			name:         "direct with zstd compressed chunks",
			mode:         restoreWriteModeDirect,
			chunkSize:    64 * 1024,
			concurrency:  1,
			compress:     true,
			expectDirect: true,
		},
		{
			name:         "direct with chunks of the same file restored concurrently",
			mode:         restoreWriteModeDirect,
			chunkSize:    64 * 1024,
			concurrency:  4,
			expectDirect: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cnf := &Mycnf{DataDir: t.TempDir()}
			if tt.mode == restoreWriteModeDirect {
				requireDirectIO(t, cnf.DataDir)
				requireFallocate(t, cnf.DataDir)
			}
			setRestoreWriteMode(t, tt.mode)

			data := make([]byte, fileSize)
			_, err := rand.Read(data)
			require.NoError(t, err)

			stored := map[string][]byte{}
			fe := FileEntry{Base: backupData, Name: "vt_test/t1.ibd"}
			for _, c := range computeFileChunks(0, fileSize, tt.chunkSize) {
				chunkData := data[c.Offset : c.Offset+c.Size]
				if tt.compress {
					chunkData = compressForTest(t, ZstdCompressor, chunkData)
				}
				c.Hash = crc32Hash(chunkData)
				stored[c.StorageName] = chunkData
				fe.Chunks = append(fe.Chunks, c)
			}
			fes := []FileEntry{fe}
			bm := builtinBackupManifest{SkipCompress: !tt.compress}
			if tt.compress {
				bm.CompressionEngine = ZstdCompressor
			}

			// Records, for every destination opened for writing, whether O_DIRECT was used.
			var mu sync.Mutex
			var directOpens []bool
			oldOpenFile := openFile
			t.Cleanup(func() { openFile = oldOpenFile })
			openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
				f, err := os.OpenFile(name, flag, perm)
				if err == nil {
					mu.Lock()
					directOpens = append(directOpens, flag&unix.O_DIRECT != 0)
					mu.Unlock()
				}
				return f, err
			}

			bh := &FakeBackupHandle{
				ReadFileReturnF: func(_ context.Context, filename string) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(stored[filename])), nil
				},
			}
			params := RestoreParams{
				Cnf:         cnf,
				Logger:      logutil.NewMemoryLogger(),
				Stats:       backupstats.NoStats(),
				Concurrency: tt.concurrency,
			}

			require.NoError(t, createChunkedDestinations(t.Context(), fes, cnf, "", tt.mode == restoreWriteModeDirect, params.Logger))
			// Only count the opens made to restore the chunks.
			directOpens = nil
			be := &BuiltinBackupEngine{}
			require.NoError(t, be.restoreFileEntries(t.Context(), fes, bh, bm, params, ""))

			got, err := os.ReadFile(path.Join(cnf.DataDir, fe.Name))
			require.NoError(t, err)
			assert.True(t, bytes.Equal(data, got), "restored file does not match")

			var directOpenCount int
			for _, direct := range directOpens {
				if direct {
					directOpenCount++
				}
			}
			assert.Len(t, directOpens, len(fes[0].Chunks), "every chunk opens its destination once")
			if tt.expectDirect {
				assert.Equal(t, len(fes[0].Chunks), directOpenCount, "every chunk must be opened with O_DIRECT")
			} else {
				assert.Zero(t, directOpenCount, "no chunk may be opened with O_DIRECT")
			}
		})
	}
}

func TestCreateChunkedDestinationsSizing(t *testing.T) {
	const fileSize = 3*1024*1024 + 123

	tests := []struct {
		name            string
		mode            string
		fallocateErr    error
		expectAllocated bool
		expectErr       string
		// expectFailedPrecondition is whether the error must not be retried.
		expectFailedPrecondition bool
	}{
		{
			name: "buffered mode does not preallocate the file",
			mode: restoreWriteModeBuffered,
		},
		{
			name:            "direct mode preallocates the file",
			mode:            restoreWriteModeDirect,
			expectAllocated: true,
		},
		{
			name:                     "direct mode fails when fallocate is unsupported",
			mode:                     restoreWriteModeDirect,
			fallocateErr:             vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "fallocate is not supported"),
			expectErr:                "fallocate is not supported",
			expectFailedPrecondition: true,
		},
		{
			name:         "direct mode fails on other fallocate errors",
			mode:         restoreWriteModeDirect,
			fallocateErr: syscall.ENOSPC,
			expectErr:    "no space left on device",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cnf := &Mycnf{DataDir: t.TempDir()}
			if tt.expectAllocated {
				requireFallocate(t, cnf.DataDir)
			}
			setRestoreWriteMode(t, tt.mode)
			// Counts the preallocations, and fails them with fallocateErr when it is set.
			var fallocateCalls int
			oldFallocate := fallocate
			t.Cleanup(func() { fallocate = oldFallocate })
			fallocate = func(f *os.File, size int64) error {
				fallocateCalls++
				if tt.fallocateErr != nil {
					return tt.fallocateErr
				}
				return oldFallocate(f, size)
			}

			fes := []FileEntry{{Base: backupData, Name: "vt_test/t1.ibd", Chunks: computeFileChunks(0, fileSize, 1024*1024)}}
			err := createChunkedDestinations(t.Context(), fes, cnf, "", tt.mode == restoreWriteModeDirect, logutil.NewMemoryLogger())
			if tt.expectErr != "" {
				require.ErrorContains(t, err, tt.expectErr)
				if tt.expectFailedPrecondition {
					require.ErrorContains(t, err, "--builtinbackup-restore-write-mode=buffered", "the error must say how to restore the backup")
					assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err), "the restore must not be retried")
				}
				return
			}
			require.NoError(t, err)

			fi, err := os.Stat(path.Join(cnf.DataDir, fes[0].Name))
			require.NoError(t, err)
			assert.EqualValues(t, fileSize, fi.Size())
			if !tt.expectAllocated {
				// Whether a truncated file takes up blocks depends on the filesystem, so this only
				// checks that the file wasn't preallocated.
				assert.Zero(t, fallocateCalls, "the file must not be preallocated")
				return
			}
			assert.Equal(t, 1, fallocateCalls, "the file must be preallocated once")
			allocated := fi.Sys().(*syscall.Stat_t).Blocks * 512
			assert.GreaterOrEqual(t, allocated, int64(fileSize), "file should be preallocated")
		})
	}
}

// TestCheckDirectRestore checks the requirements of direct write mode that a restore checks
// before it changes anything, and that each root directory of the chunked files is probed once,
// with a scratch file that is removed.
func TestCheckDirectRestore(t *testing.T) {
	const fileSize = 3*1024*1024 + 123

	tests := []struct {
		name          string
		chunkSize     int64
		rejectODirect bool
		// deviceBlockSize, when set, makes writes with O_DIRECT fail with EINVAL unless their length
		// and offset are multiples of it, as on a device with logical blocks of that size.
		deviceBlockSize int
		fallocateErr    error
		expectErr       string
	}{
		{
			name:      "aligned chunks on a filesystem that supports O_DIRECT and fallocate",
			chunkSize: 1024 * 1024,
		},
		{
			name:      "unaligned chunk offsets",
			chunkSize: 6000,
			expectErr: "starts at offset 6000, which is not a multiple of 1048576",
		},
		{
			// As in a backup taken before chunk sizes had to be a multiple of 1MiB. On a kernel with
			// 64KiB pages, the last bytes of a file could share a page with the previous chunk.
			name:      "chunk offsets aligned for O_DIRECT but not to 1MiB",
			chunkSize: 64 * 1024,
			expectErr: "starts at offset 65536, which is not a multiple of 1048576",
		},
		{
			name:          "O_DIRECT is rejected",
			chunkSize:     1024 * 1024,
			rejectODirect: true,
			expectErr:     "O_DIRECT is not supported",
		},
		{
			name:            "O_DIRECT writes are rejected by a device with 8KiB logical blocks",
			chunkSize:       1024 * 1024,
			deviceBlockSize: 8192,
			expectErr:       "O_DIRECT writes of 4096 bytes are not supported",
		},
		{
			name:         "fallocate is unsupported",
			chunkSize:    1024 * 1024,
			fallocateErr: vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "fallocate is not supported"),
			expectErr:    "fallocate is not supported",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			if tt.expectErr == "" || tt.deviceBlockSize > 0 || tt.fallocateErr != nil {
				requireDirectIO(t, root)
			}
			if tt.expectErr == "" {
				requireFallocate(t, root)
			}
			// The directories don't exist yet, as on a tablet that is restored for the first time.
			cnf := &Mycnf{
				DataDir:           path.Join(root, "data"),
				InnodbDataHomeDir: path.Join(root, "innodb"),
				BinLogPath:        path.Join(root, "binlogs", "vt-bin"),
			}
			binlogDir := path.Join(root, "binlogs")

			var directOpens, probeWrites atomic.Int32
			oldOpenFile, oldFallocate, oldProbeWriteAt := openFile, fallocate, probeWriteAt
			t.Cleanup(func() { openFile, fallocate, probeWriteAt = oldOpenFile, oldFallocate, oldProbeWriteAt })
			openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
				if flag&unix.O_DIRECT != 0 {
					directOpens.Add(1)
					if tt.rejectODirect {
						return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EINVAL}
					}
				}
				return oldOpenFile(name, flag, perm)
			}
			probeWriteAt = func(f *os.File, b []byte, off int64) (int, error) {
				probeWrites.Add(1)
				if bs := tt.deviceBlockSize; bs > 0 && (len(b)%bs != 0 || off%int64(bs) != 0) {
					return 0, &os.PathError{Op: "write", Path: f.Name(), Err: syscall.EINVAL}
				}
				return oldProbeWriteAt(f, b, off)
			}
			if tt.fallocateErr != nil {
				fallocate = func(*os.File, int64) error { return tt.fallocateErr }
			}

			// Two chunked files under the data directory, one under the InnoDB data directory, a file
			// that isn't chunked, so isn't restored with O_DIRECT, and a chunked binlog, which a full
			// backup that includes binlogs stores after the data files.
			fes := []FileEntry{
				{Base: backupData, Name: "vt_test/t1.ibd", Chunks: computeFileChunks(0, fileSize, tt.chunkSize)},
				{Base: backupData, Name: "vt_test/t2.ibd", Chunks: computeFileChunks(1, fileSize, tt.chunkSize)},
				{Base: backupInnodbDataHomeDir, Name: "ibdata1", Chunks: computeFileChunks(2, fileSize, tt.chunkSize)},
				{Base: backupInnodbLogGroupHomeDir, Name: "ib_logfile0"},
				{Base: backupBinlogStripped, Name: "binlog.000001", Chunks: computeFileChunks(4, fileSize, tt.chunkSize)},
			}
			err := checkDirectRestore(cnf, fes)

			for _, dir := range []string{cnf.DataDir, cnf.InnodbDataHomeDir, binlogDir} {
				entries, _ := os.ReadDir(dir)
				assert.Empty(t, entries, "no scratch file may be left in %v", dir)
			}
			if tt.expectErr != "" {
				require.ErrorContains(t, err, tt.expectErr)
				require.ErrorContains(t, err, "--builtinbackup-restore-write-mode=buffered", "the error must say how to restore the backup")
				assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err), "the restore must not be retried")
				return
			}
			require.NoError(t, err)
			assert.EqualValues(t, 3, directOpens.Load(), "each root directory must be probed once")
			assert.EqualValues(t, 3, probeWrites.Load(), "each probe must write a block with O_DIRECT")
			assert.DirExists(t, cnf.DataDir)
			assert.DirExists(t, cnf.InnodbDataHomeDir)
			assert.DirExists(t, binlogDir)
			assert.NoDirExists(t, path.Join(cnf.DataDir, "vt_test"), "only the root directories may be created")
		})
	}
}

// TestBackupRestoreWithManyChunksDirect runs the backup and restore of TestBackupRestoreWithManyChunks
// through ExecuteBackup and ExecuteRestore with --builtinbackup-restore-write-mode=direct, and checks
// that every chunk is written with O_DIRECT, into a file preallocated to its full size.
func TestBackupRestoreWithManyChunksDirect(t *testing.T) {
	backupRoot := t.TempDir()
	requireDirectIO(t, backupRoot)
	requireFallocate(t, backupRoot)
	setRestoreWriteMode(t, restoreWriteModeDirect)

	// Only the restore opens files through openFile in this test: the destinations of the chunks.
	var directOpens, bufferedOpens atomic.Int32
	oldOpenFile, oldFallocate := openFile, fallocate
	t.Cleanup(func() { openFile, fallocate = oldOpenFile, oldFallocate })
	openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		if flag&unix.O_DIRECT != 0 {
			directOpens.Add(1)
		} else if flag&(os.O_WRONLY|os.O_RDWR) != 0 {
			bufferedOpens.Add(1)
		}
		return oldOpenFile(name, flag, perm)
	}
	// Records the sizes that files are preallocated to.
	var preallocatedSizes []int64
	fallocate = func(f *os.File, size int64) error {
		preallocatedSizes = append(preallocatedSizes, size)
		return oldFallocate(f, size)
	}

	logger := logutil.NewMemoryLogger()
	backupRestoreWithManyChunks(t, backupRoot, logger)

	assert.Zero(t, bufferedOpens.Load(), "no chunk may be written without O_DIRECT")
	assert.GreaterOrEqual(t, directOpens.Load(), int32(256), "each of the 256 chunks must be written with O_DIRECT")
	assert.Contains(t, preallocatedSizes, int64(16*1024*1024), "the 16MiB chunked file must be preallocated to its full size")
	assert.Contains(t, logger.String(), "Restoring 1 of 1 files with O_DIRECT, in 256 chunks", "the restore must log what it writes with O_DIRECT")
}

// TestBackupRestoreWithBinlogsDirect backs up a source with a binlog large enough to be chunked, and
// restores it with --builtinbackup-restore-write-mode=direct. In practice, binlogs are the only chunked
// files whose size isn't a multiple of directIOAlignment, so this covers a chunked file of a full backup
// that is restored with O_DIRECT, into the binlog directory, and ends with bytes written buffered.
func TestBackupRestoreWithBinlogsDirect(t *testing.T) {
	const (
		chunkSize = 64 * 1024
		// The last chunk is one aligned block and a partial one.
		binlogSize = 3*chunkSize + directIOAlignment + 904
	)
	backupRoot := t.TempDir()
	requireDirectIO(t, backupRoot)
	requireFallocate(t, backupRoot)

	// Override the minimum chunk size and the multiple of chunk sizes so we can use 64KiB chunks.
	oldThreshold, oldSize, oldMin, oldMultiple := backupFileChunkThreshold, backupFileChunkSize, minBackupFileChunkSize, backupFileChunkSizeMultiple
	t.Cleanup(func() {
		backupFileChunkThreshold, backupFileChunkSize, minBackupFileChunkSize, backupFileChunkSizeMultiple = oldThreshold, oldSize, oldMin, oldMultiple
	})
	backupFileChunkThreshold, backupFileChunkSize, minBackupFileChunkSize, backupFileChunkSizeMultiple = chunkSize, chunkSize, chunkSize, chunkSize

	filebackupstorage.FileBackupStorageRoot = backupRoot
	require.NoError(t, os.MkdirAll(path.Join(backupRoot, "innodb"), 0o755))
	require.NoError(t, os.MkdirAll(path.Join(backupRoot, "log"), 0o755))
	dataDir := path.Join(backupRoot, "datadir")
	require.NoError(t, os.MkdirAll(path.Join(dataDir, "test1"), 0o755))
	require.NoError(t, os.WriteFile(path.Join(dataDir, "test1", "0.ibd"), []byte("data"), 0o644))

	srcDir := path.Join(backupRoot, "src")
	require.NoError(t, os.MkdirAll(srcDir, 0o755))
	srcBase := path.Join(srcDir, "src-bin")
	binlog := make([]byte, binlogSize)
	_, err := rand.Read(binlog)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(srcBase+".000001", binlog, 0o644))
	require.NoError(t, os.WriteFile(srcBase+".index", []byte(srcBase+".000001\n"), 0o644))

	ts, keyspace, shard := newBackupTestTopo(t)
	mysqld := newBackupTestMysqld(t)
	mysqld.FetchSuperQueryMap = map[string]*sqltypes.Result{
		binlogBackupVarsQuery: sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("Variable_name|Value", "varchar|varchar"),
			"log_bin|ON", "log_replica_updates|ON"),
		binlogLocationQuery: sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("log_bin_basename|log_bin_index", "varchar|varchar"),
			srcBase+"|"+srcBase+".index"),
	}
	be := &BuiltinBackupEngine{}
	backupResult, err := be.ExecuteBackup(t.Context(), BackupParams{
		Logger: logutil.NewMemoryLogger(),
		Mysqld: mysqld,
		Cnf: &Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               dataDir,
			BinLogPath:            srcBase,
		},
		Stats:                backupstats.NoStats(),
		Concurrency:          4,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: time.Minute,
		IncludeBinlogs:       true,
	}, filebackupstorage.NewBackupHandle(nil, "", "", false))
	require.NoError(t, err)
	require.Equal(t, BackupUsable, backupResult)

	// The file handle has no dir or name, so the MANIFEST is directly under the root.
	manifest, err := os.ReadFile(path.Join(backupRoot, backupManifestFileName))
	require.NoError(t, err)
	var bm builtinBackupManifest
	require.NoError(t, json.Unmarshal(manifest, &bm))
	require.Len(t, bm.BinlogFileEntries, 1)
	require.Len(t, bm.BinlogFileEntries[0].Chunks, 4, "the binlog must be chunked")

	setRestoreWriteMode(t, restoreWriteModeDirect)
	var directOpens, bufferedOpens atomic.Int32
	oldOpenFile := openFile
	t.Cleanup(func() { openFile = oldOpenFile })
	openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		if flag&unix.O_DIRECT != 0 {
			directOpens.Add(1)
		} else if flag&(os.O_WRONLY|os.O_RDWR) != 0 {
			bufferedOpens.Add(1)
		}
		return oldOpenFile(name, flag, perm)
	}

	// Restore into a target with another binlog basename.
	dstDir := path.Join(backupRoot, "dst")
	require.NoError(t, os.MkdirAll(dstDir, 0o755))
	dstBase := path.Join(dstDir, "dst-bin")
	_, err = be.ExecuteRestore(t.Context(), RestoreParams{
		Cnf: &Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               dataDir,
			BinLogPath:            dstBase,
			RelayLogPath:          path.Join(backupRoot, "relaylog"),
			RelayLogIndexPath:     path.Join(backupRoot, "relaylogindex"),
			RelayLogInfoPath:      path.Join(backupRoot, "relayloginfo"),
		},
		Logger:               logutil.NewMemoryLogger(),
		Mysqld:               newBackupTestMysqld(t),
		Concurrency:          4,
		HookExtraEnv:         map[string]string{},
		DbName:               "test",
		Keyspace:             "test",
		Shard:                "-",
		StartTime:            time.Now(),
		Stats:                backupstats.NoStats(),
		MysqlShutdownTimeout: time.Minute,
	}, filebackupstorage.NewBackupHandle(nil, "", "", true))
	require.NoError(t, err)

	got, err := os.ReadFile(dstBase + ".000001")
	require.NoError(t, err)
	assert.True(t, bytes.Equal(binlog, got), "restored binlog does not match")
	assert.Zero(t, bufferedOpens.Load(), "no chunk of the binlog may be written without O_DIRECT")
	assert.GreaterOrEqual(t, directOpens.Load(), int32(4), "each of the 4 chunks of the binlog must be written with O_DIRECT")
}

// TestExecuteRestoreDirectChecksBeforeRemovingData checks that a restore that can't be done in
// direct write mode fails before it marks the restore as in progress, shuts down mysqld and
// removes the existing data.
func TestExecuteRestoreDirectChecksBeforeRemovingData(t *testing.T) {
	backupRoot := t.TempDir()
	filePath, originalChecksum := backupWithManyChunks(t, backupRoot)

	setRestoreWriteMode(t, restoreWriteModeDirect)
	oldOpenFile := openFile
	t.Cleanup(func() { openFile = oldOpenFile })
	openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		if flag&unix.O_DIRECT != 0 {
			return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EINVAL}
		}
		return oldOpenFile(name, flag, perm)
	}

	_, err := restoreWithManyChunks(t, backupRoot, logutil.NewMemoryLogger())
	require.ErrorContains(t, err, "O_DIRECT is not supported")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err), "the restore must not be retried")

	data, err := os.ReadFile(filePath)
	require.NoError(t, err, "the existing data must not be removed")
	assert.Equal(t, originalChecksum, crc32.ChecksumIEEE(data), "the existing data must not be changed")
	assert.NoFileExists(t, path.Join(backupRoot, RestoreState), "the restore must not be marked as in progress")
}

// TestRestoreIncrementalBackupBuffered checks that the chunks of an incremental backup are written
// buffered even with --builtinbackup-restore-write-mode=direct. Its binlogs are written to a temporary
// directory and read back once, so O_DIRECT gains nothing there, and that directory may not support it.
func TestRestoreIncrementalBackupBuffered(t *testing.T) {
	const fileSize = 4*64*1024 + 1000
	setRestoreWriteMode(t, restoreWriteModeDirect)
	oldRestorePath := builtinIncrementalRestorePath
	t.Cleanup(func() { builtinIncrementalRestorePath = oldRestorePath })
	builtinIncrementalRestorePath = t.TempDir()

	// O_DIRECT is rejected, so that the restore fails if it tries to use it.
	var directOpens, fallocateCalls atomic.Int32
	oldOpenFile, oldFallocate := openFile, fallocate
	t.Cleanup(func() { openFile, fallocate = oldOpenFile, oldFallocate })
	openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		if flag&unix.O_DIRECT != 0 {
			directOpens.Add(1)
			return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EINVAL}
		}
		return oldOpenFile(name, flag, perm)
	}
	fallocate = func(f *os.File, size int64) error {
		fallocateCalls.Add(1)
		return oldFallocate(f, size)
	}

	data := make([]byte, fileSize)
	_, err := rand.Read(data)
	require.NoError(t, err)
	stored := map[string][]byte{}
	fe := FileEntry{Base: backupBinlogDir, Name: "vt-bin.000002"}
	for _, c := range computeFileChunks(0, fileSize, 64*1024) {
		chunkData := data[c.Offset : c.Offset+c.Size]
		c.Hash = crc32Hash(chunkData)
		stored[c.StorageName] = chunkData
		fe.Chunks = append(fe.Chunks, c)
	}
	bm := builtinBackupManifest{
		Incremental:  true,
		FileEntries:  []FileEntry{fe},
		SkipCompress: true,
	}
	bh := &FakeBackupHandle{
		ReadFileReturnF: func(_ context.Context, filename string) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(stored[filename])), nil
		},
	}
	cnf := &Mycnf{BinLogPath: path.Join(t.TempDir(), "binlogs", "vt-bin")}
	params := RestoreParams{
		Cnf:         cnf,
		Logger:      logutil.NewMemoryLogger(),
		Stats:       backupstats.NoStats(),
		Concurrency: 2,
	}

	be := &BuiltinBackupEngine{}
	createdDir := t.TempDir()
	err = be.restoreFiles(t.Context(), params, bh, bm, createdDir)
	require.NoError(t, err)

	fe.ParentPath = createdDir
	restoredPath, err := fe.fullPath(cnf)
	require.NoError(t, err)
	got, err := os.ReadFile(restoredPath)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(data, got), "restored file does not match")
	assert.Zero(t, directOpens.Load(), "an incremental backup must not be restored with O_DIRECT")
	assert.Zero(t, fallocateCalls.Load(), "an incremental backup must not be preallocated")
}

func directIOEnabled(t *testing.T, f *os.File) bool {
	t.Helper()
	flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
	require.NoError(t, err)
	return flags&unix.O_DIRECT != 0
}

// requireDirectIO skips the test when the filesystem of dir does not support O_DIRECT.
func requireDirectIO(t *testing.T, dir string) {
	t.Helper()
	p := path.Join(dir, "direct-io-probe")
	require.NoError(t, os.WriteFile(p, nil, 0o644))
	t.Cleanup(func() { assert.NoError(t, os.Remove(p)) })

	f, err := openForDirectWrite(p)
	if vterrors.Code(err) == vtrpcpb.Code_UNIMPLEMENTED {
		t.Skipf("O_DIRECT is not supported in %s: %v", dir, err)
	}
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

// requireFallocate skips the test when the filesystem of dir does not support fallocate.
func requireFallocate(t *testing.T, dir string) {
	t.Helper()
	f, err := os.CreateTemp(dir, "fallocate-probe")
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, f.Close())
		assert.NoError(t, os.Remove(f.Name()))
	})

	err = fallocateFile(f, directIOAlignment)
	if vterrors.Code(err) == vtrpcpb.Code_UNIMPLEMENTED {
		t.Skipf("fallocate is not supported in %s: %v", dir, err)
	}
	require.NoError(t, err)
}

func compressForTest(t *testing.T, engine string, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	c, err := newBuiltinCompressor(engine, &buf, logutil.NewMemoryLogger())
	require.NoError(t, err)
	_, err = c.Write(data)
	require.NoError(t, err)
	require.NoError(t, c.Close())
	return buf.Bytes()
}
