/*
Copyright 2023 The Vitess Authors.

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

// Package mysqlctl_test is the blackbox tests for package mysqlctl.
package mysqlctl

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/fileutil"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/os2"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/filebackupstorage"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"

	logutilpb "vitess.io/vitess/go/vt/proto/logutil"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

func TestGetIncrementalFromPosGTIDSet(t *testing.T) {
	tcases := []struct {
		incrementalFromPos string
		gtidSet            string
		expctError         bool
	}{
		{
			"MySQL56/16b1039f-22b6-11ed-b765-0a43f95f28a3:1-615",
			"16b1039f-22b6-11ed-b765-0a43f95f28a3:1-615",
			false,
		},
		{
			"16b1039f-22b6-11ed-b765-0a43f95f28a3:1-615",
			"16b1039f-22b6-11ed-b765-0a43f95f28a3:1-615",
			false,
		},
		{
			"MySQL56/16b1039f-22b6-11ed-b765-0a43f95f28a3",
			"",
			true,
		},
		{
			"MySQL56/invalid",
			"",
			true,
		},
		{
			"16b1039f-22b6-11ed-b765-0a43f95f28a3",
			"",
			true,
		},
	}
	for _, tcase := range tcases {
		t.Run(tcase.incrementalFromPos, func(t *testing.T) {
			gtidSet, err := getIncrementalFromPosGTIDSet(tcase.incrementalFromPos)
			if tcase.expctError {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tcase.gtidSet, gtidSet.String())
			}
		})
	}
}

func TestFileEntryFullPath(t *testing.T) {
	cnf := &Mycnf{
		DataDir:               "/vt/data",
		InnodbDataHomeDir:     "/vt/innodb-data",
		InnodbLogGroupHomeDir: "/vt/innodb-log",
		BinLogPath:            "/vt/binlogs/mysql-bin",
	}

	tests := []struct {
		name      string
		entry     FileEntry
		wantPath  string
		wantError error
	}{
		{
			name:     "valid relative path in DataDir",
			entry:    FileEntry{Base: backupData, Name: "mydb/table1.ibd"},
			wantPath: "/vt/data/mydb/table1.ibd",
		},
		{
			name:     "valid relative path in InnodbDataHomeDir",
			entry:    FileEntry{Base: backupInnodbDataHomeDir, Name: "ibdata1"},
			wantPath: "/vt/innodb-data/ibdata1",
		},
		{
			name:     "valid relative path in InnodbLogGroupHomeDir",
			entry:    FileEntry{Base: backupInnodbLogGroupHomeDir, Name: "ib_logfile0"},
			wantPath: "/vt/innodb-log/ib_logfile0",
		},
		{
			name:     "valid relative path in BinlogDir",
			entry:    FileEntry{Base: backupBinlogDir, Name: "mysql-bin.000001"},
			wantPath: "/vt/binlogs/mysql-bin.000001",
		},
		{
			name:     "valid path with ParentPath",
			entry:    FileEntry{Base: backupData, Name: "mydb/table1.ibd", ParentPath: "/tmp/restore"},
			wantPath: "/tmp/restore/vt/data/mydb/table1.ibd",
		},
		{
			name:      "path traversal escapes base directory",
			entry:     FileEntry{Base: backupData, Name: "../../etc/passwd"},
			wantError: fileutil.ErrInvalidJoinedPath,
		},
		{
			name:      "path traversal with deeper nesting",
			entry:     FileEntry{Base: backupData, Name: "mydb/../../../etc/shadow"},
			wantError: fileutil.ErrInvalidJoinedPath,
		},
		{
			name:      "path traversal to root",
			entry:     FileEntry{Base: backupData, Name: "../../../../../etc/crontab"},
			wantError: fileutil.ErrInvalidJoinedPath,
		},
		{
			name:      "path traversal escapes ParentPath",
			entry:     FileEntry{Base: backupData, Name: "../../../../etc/passwd", ParentPath: "/tmp/restore"},
			wantError: fileutil.ErrInvalidJoinedPath,
		},
		{
			name:     "relative path with dot-dot that stays within base",
			entry:    FileEntry{Base: backupData, Name: "mydb/../mydb/table1.ibd"},
			wantPath: "/vt/data/mydb/table1.ibd",
		},
		{
			name:     "stripped binlog resolves to the target basename",
			entry:    FileEntry{Base: backupBinlogStripped, Name: "binlog.000123"},
			wantPath: "/vt/binlogs/mysql-bin.000123",
		},
		{
			name:      "stripped binlog with traversal is rejected",
			entry:     FileEntry{Base: backupBinlogStripped, Name: "binlog.000123/../../x"},
			wantError: errInvalidBinlogEntry,
		},
		{
			name:      "stripped binlog with short sequence is rejected",
			entry:     FileEntry{Base: backupBinlogStripped, Name: "binlog.12"},
			wantError: errInvalidBinlogEntry,
		},
		{
			name:      "stripped binlog with another prefix is rejected",
			entry:     FileEntry{Base: backupBinlogStripped, Name: "foo.000001"},
			wantError: errInvalidBinlogEntry,
		},
	}

	// Test unknown base separately since it returns a different error type.
	t.Run("unknown base", func(t *testing.T) {
		entry := FileEntry{Base: "unknown", Name: "file"}
		_, err := entry.fullPath(cnf)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown base")
	})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.entry.fullPath(cnf)
			if tt.wantError != nil {
				require.ErrorIs(t, err, tt.wantError)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.wantPath, got)
			}
		})
	}
}

// TestManifestWithBinlogsDecodesInOlderShape proves that an N-1 restore, which
// knows nothing of BinlogFileEntries, decodes the manifest and sees only data files.
func TestManifestWithBinlogsDecodesInOlderShape(t *testing.T) {
	base := BackupManifest{BackupMethod: builtinBackupEngineName, IncludesBinlogs: true}
	bm := builtinBackupManifest{
		BackupManifest:    base,
		FileEntries:       []FileEntry{{Base: backupData, Name: "ks/t.ibd"}},
		BinlogFileEntries: []FileEntry{{Base: backupBinlogStripped, Name: "binlog.000001", ModTime: time.Unix(1700000000, 0).UTC()}},
	}
	data, err := json.Marshal(bm)
	require.NoError(t, err)

	var roundTrip builtinBackupManifest
	require.NoError(t, json.Unmarshal(data, &roundTrip))
	assert.Equal(t, bm.BinlogFileEntries, roundTrip.BinlogFileEntries)
	assert.True(t, roundTrip.IncludesBinlogs)

	// The shape of builtinBackupManifest before this change.
	var older struct {
		BackupManifest
		FileEntries []struct {
			Base, Name, Hash, ParentPath string
		}
	}
	require.NoError(t, json.Unmarshal(data, &older))
	require.Len(t, older.FileEntries, 1)
	assert.Equal(t, backupData, older.FileEntries[0].Base)
}

func TestParseBackupStorageName(t *testing.T) {
	tests := []struct {
		name       string
		input      string
		wantFeIdx  int
		wantChkIdx int
		wantErr    bool
	}{
		{name: "whole file", input: "5", wantFeIdx: 5, wantChkIdx: -1},
		{name: "chunk", input: "5-2", wantFeIdx: 5, wantChkIdx: 2},
		{name: "zero index", input: "0-0", wantFeIdx: 0, wantChkIdx: 0},
		{name: "large indices", input: "123-456", wantFeIdx: 123, wantChkIdx: 456},
		{name: "invalid file index", input: "abc", wantErr: true},
		{name: "invalid chunk index", input: "5-abc", wantErr: true},
		{name: "invalid file index with chunk", input: "abc-2", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			feIdx, chkIdx, err := parseBackupName(tt.input)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantFeIdx, feIdx)
			assert.Equal(t, tt.wantChkIdx, chkIdx)
		})
	}
}

func TestComputeFileChunks(t *testing.T) {
	tests := []struct {
		name       string
		fileIndex  int
		fileSize   int64
		chunkSize  int64
		wantChunks []FileChunk
	}{
		{
			name:      "exact multiple",
			fileIndex: 3,
			fileSize:  100,
			chunkSize: 50,
			wantChunks: []FileChunk{
				{StorageName: "3-0", Offset: 0, Size: 50},
				{StorageName: "3-1", Offset: 50, Size: 50},
			},
		},
		{
			name:      "last chunk is smaller",
			fileIndex: 0,
			fileSize:  70,
			chunkSize: 30,
			wantChunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 30},
				{StorageName: "0-1", Offset: 30, Size: 30},
				{StorageName: "0-2", Offset: 60, Size: 10},
			},
		},
		{
			name:      "file smaller than chunk size",
			fileIndex: 5,
			fileSize:  10,
			chunkSize: 100,
			wantChunks: []FileChunk{
				{StorageName: "5-0", Offset: 0, Size: 10},
			},
		},
		{
			name:      "single byte file",
			fileIndex: 0,
			fileSize:  1,
			chunkSize: 1024,
			wantChunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 1},
			},
		},
		{
			name:      "max int64 chunk size",
			fileIndex: 0,
			fileSize:  100,
			chunkSize: math.MaxInt64,
			wantChunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 100},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := computeFileChunks(tt.fileIndex, tt.fileSize, tt.chunkSize)
			require.Len(t, got, len(tt.wantChunks))
			for i, want := range tt.wantChunks {
				assert.Equal(t, want.StorageName, got[i].StorageName)
				assert.Equal(t, want.Offset, got[i].Offset)
				assert.Equal(t, want.Size, got[i].Size)
			}
		})
	}
}

func TestOffsetWriter(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "offsetwriter")
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })

	// Pre-size the file.
	require.NoError(t, f.Truncate(100))

	// Write "hello" at offset 10.
	ow := &offsetWriter{f: f, offset: 10}
	n, err := ow.Write([]byte("hello"))
	require.NoError(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, int64(15), ow.offset)

	// Write "world" at offset 50.
	ow2 := &offsetWriter{f: f, offset: 50}
	n, err = ow2.Write([]byte("world"))
	require.NoError(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, int64(55), ow2.offset)

	// Verify contents.
	buf := make([]byte, 100)
	_, err = f.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, []byte("hello"), buf[10:15])
	assert.Equal(t, []byte("world"), buf[50:55])
	// Gaps should be zero-filled.
	assert.Equal(t, make([]byte, 10), buf[0:10])
	assert.Equal(t, make([]byte, 35), buf[15:50])
}

// crc32Hash computes the CRC32 IEEE hash of data, matching what backupPipe.HashString() produces.
func crc32Hash(data []byte) string {
	h := crc32.NewIEEE()
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

// TestRestoreChunkedRetryPreservesData verifies that when a chunk fails during
// restore and is retried, the previously-restored chunks are not destroyed.
// This guards against the bug where os2.Create (which truncates) is used on retry,
// wiping the already-restored data.
func TestRestoreChunkedRetryPreservesData(t *testing.T) {
	tmpDir := t.TempDir()
	cnf := &Mycnf{DataDir: tmpDir}

	// Simulate a file split into 3 chunks of 10 bytes each.
	chunk0Data := []byte("AAAAAAAAAA")
	chunk1Data := []byte("BBBBBBBBBB")
	chunk2Data := []byte("CCCCCCCCCC")

	fes := []FileEntry{
		{
			Base: backupData,
			Name: "testfile.ibd",
			Chunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 10, Hash: crc32Hash(chunk0Data)},
				{StorageName: "0-1", Offset: 10, Size: 10, Hash: crc32Hash(chunk1Data)},
				{StorageName: "0-2", Offset: 20, Size: 10, Hash: crc32Hash(chunk2Data)},
			},
		},
	}

	// Chunk "0-1" fails on first attempt.
	var attempted sync.Map
	bh := &FakeBackupHandle{
		ReadFileReturnF: func(_ context.Context, filename string) (io.ReadCloser, error) {
			count := 0
			if v, ok := attempted.Load(filename); ok {
				count = v.(int)
			}
			count++
			attempted.Store(filename, count)

			if filename == "0-1" && count == 1 {
				return nil, errors.New("simulated read failure")
			}
			files := map[string][]byte{
				"0-0": chunk0Data,
				"0-1": chunk1Data,
				"0-2": chunk2Data,
			}
			data, ok := files[filename]
			if !ok {
				return nil, fmt.Errorf("file %s not found", filename)
			}
			return io.NopCloser(bytes.NewReader(data)), nil
		},
	}

	bm := builtinBackupManifest{SkipCompress: true}
	params := RestoreParams{
		Cnf:         cnf,
		Logger:      logutil.NewMemoryLogger(),
		Stats:       backupstats.NoStats(),
		Concurrency: 1,
	}

	be := &BuiltinBackupEngine{}

	// Pre-create and pre-size destination files, as restoreFiles() would.
	require.NoError(t, createChunkedDestinations(t.Context(), fes, cnf, "", false, logutil.NewConsoleLogger()))

	// First pass: chunk 0-1 will fail.
	err := be.restoreFileEntries(t.Context(), fes, bh, bm, params, "")
	require.Error(t, err)
	require.Len(t, bh.GetFailedFiles(), 1)

	// Verify chunks 0 and 2 were written correctly.
	filePath := tmpDir + "/testfile.ibd"
	content, err := os.ReadFile(filePath)
	require.NoError(t, err)
	assert.Equal(t, chunk0Data, content[0:10], "chunk 0 should be intact after first pass")
	assert.Equal(t, chunk2Data, content[20:30], "chunk 2 should be intact after first pass")

	// Retry: build newFEs with only the failed chunk, as restoreFiles would.
	failedFiles := bh.GetFailedFiles()
	require.Len(t, failedFiles, 1)

	newFEs := make([]FileEntry, len(fes))
	for _, file := range failedFiles {
		feIdx, chunkIdx, parseErr := parseBackupName(file)
		require.NoError(t, parseErr)
		oldFe := fes[feIdx]
		if newFEs[feIdx].Name == "" {
			newFEs[feIdx] = FileEntry{
				Base:       oldFe.Base,
				Name:       oldFe.Name,
				ParentPath: oldFe.ParentPath,
				RetryCount: 1,
			}
		}
		newFEs[feIdx].Chunks = append(newFEs[feIdx].Chunks, oldFe.Chunks[chunkIdx])
		bh.ResetErrorForFile(file)
	}

	// Second pass: retry the failed chunk.
	err = be.restoreFileEntries(t.Context(), newFEs, bh, bm, params, "")
	require.NoError(t, err)

	// Verify ALL chunks are correct after retry.
	content, err = os.ReadFile(filePath)
	require.NoError(t, err)
	assert.Equal(t, chunk0Data, content[0:10], "chunk 0 should still be intact after retry")
	assert.Equal(t, chunk1Data, content[10:20], "chunk 1 should be restored after retry")
	assert.Equal(t, chunk2Data, content[20:30], "chunk 2 should still be intact after retry")
}

func TestRestoreFileEntriesSetupErrIsFatal(t *testing.T) {
	tmpDir := t.TempDir()
	cnf := &Mycnf{DataDir: tmpDir}

	fes := []FileEntry{
		{
			Base: backupData,
			Name: "good.ibd",
		},
		{
			Base: "invalid-base",
			Name: "bad.ibd",
			Chunks: []FileChunk{
				{StorageName: "1-0", Offset: 0, Size: 10},
			},
		},
	}

	bh := &FakeBackupHandle{
		ReadFileReturnF: func(_ context.Context, filename string) (io.ReadCloser, error) {
			return nil, errors.New("simulated read failure")
		},
	}

	bm := builtinBackupManifest{SkipCompress: true}
	params := RestoreParams{
		Cnf:         cnf,
		Logger:      logutil.NewMemoryLogger(),
		Stats:       backupstats.NoStats(),
		Concurrency: 1,
	}

	be := &BuiltinBackupEngine{}
	err := be.restoreFileEntries(t.Context(), fes, bh, bm, params, "")

	require.Error(t, err)
	assert.ErrorIs(t, err, errRestoreFatal)
}

func TestRestoreCloseErrorIsFatal(t *testing.T) {
	tmpDir := t.TempDir()
	cnf := &Mycnf{DataDir: tmpDir}

	chunk0Data := []byte("AAAAAAAAAA")
	chunk1Data := []byte("BBBBBBBBBB")

	fes := []FileEntry{
		{
			Base: backupData,
			Name: "testfile.ibd",
			Chunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 10, Hash: crc32Hash(chunk0Data)},
				{StorageName: "0-1", Offset: 10, Size: 10, Hash: crc32Hash(chunk1Data)},
			},
		},
	}

	bh := &FakeBackupHandle{
		ReadFileReturnF: func(_ context.Context, filename string) (io.ReadCloser, error) {
			if filename == "0-1" {
				return nil, errors.New("simulated read failure")
			}
			files := map[string][]byte{
				"0-0": chunk0Data,
				"0-1": chunk1Data,
			}
			return io.NopCloser(bytes.NewReader(files[filename])), nil
		},
	}

	oldMaxRetries := maxFileCloseRetries
	oldOpenFile := openFile
	t.Cleanup(func() {
		maxFileCloseRetries = oldMaxRetries
		openFile = oldOpenFile
	})

	maxFileCloseRetries = 0
	openFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		f, err := os.OpenFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		f.Close()
		return f, nil
	}

	bm := builtinBackupManifest{SkipCompress: true}
	params := RestoreParams{
		Cnf:         cnf,
		Logger:      logutil.NewMemoryLogger(),
		Stats:       backupstats.NoStats(),
		Concurrency: 1,
	}

	be := &BuiltinBackupEngine{}
	require.NoError(t, createChunkedDestinations(t.Context(), fes, cnf, "", false, logutil.NewConsoleLogger()))

	err := be.restoreFileEntries(t.Context(), fes, bh, bm, params, "")
	require.Error(t, err)
	assert.ErrorIs(t, err, errRestoreFatal)
}

func TestExecuteBackupRejectsOversizedChunkSize(t *testing.T) {
	oldThreshold := backupFileChunkThreshold
	oldSize := backupFileChunkSize
	t.Cleanup(func() {
		backupFileChunkThreshold = oldThreshold
		backupFileChunkSize = oldSize
	})

	backupFileChunkThreshold = 1024
	backupFileChunkSize = math.MaxInt64 + 1

	be := &BuiltinBackupEngine{}
	_, err := be.ExecuteBackup(t.Context(), BackupParams{Logger: logutil.NewMemoryLogger()}, nil)
	require.ErrorContains(t, err, "exceeds maximum allowed value")
}

// TestExecuteBackupRejectsUnalignedChunkSize checks that chunk sizes above the minimum must be a
// multiple of 1MiB, including ones that are a multiple of the O_DIRECT alignment.
func TestExecuteBackupRejectsUnalignedChunkSize(t *testing.T) {
	for _, size := range []uint64{1_000_000_000, 5*1024*1024 + directIOAlignment} {
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			oldThreshold := backupFileChunkThreshold
			oldSize := backupFileChunkSize
			t.Cleanup(func() {
				backupFileChunkThreshold = oldThreshold
				backupFileChunkSize = oldSize
			})
			backupFileChunkThreshold = 2_000_000_000
			backupFileChunkSize = size

			be := &BuiltinBackupEngine{}
			_, err := be.ExecuteBackup(t.Context(), BackupParams{Logger: logutil.NewMemoryLogger()}, nil)
			require.ErrorContains(t, err, "must be a multiple of 1048576")
		})
	}
}

func TestShouldDrainForBackupBuiltIn(t *testing.T) {
	be := &BuiltinBackupEngine{}

	assert.True(t, be.ShouldDrainForBackup(&tabletmanagerdatapb.BackupRequest{}))
	assert.False(t, be.ShouldDrainForBackup(&tabletmanagerdatapb.BackupRequest{IncrementalFromPos: "auto"}))
	assert.False(t, be.ShouldDrainForBackup(&tabletmanagerdatapb.BackupRequest{IncrementalFromPos: "99ca8ed4-399c-11ee-861b-0a43f95f28a3:1-197"}))
	assert.False(t, be.ShouldDrainForBackup(&tabletmanagerdatapb.BackupRequest{IncrementalFromPos: "MySQL56/99ca8ed4-399c-11ee-861b-0a43f95f28a3:1-197"}))
}

type nopWriteCloser struct{}

func (nopWriteCloser) Write(p []byte) (int, error) { return len(p), nil }
func (nopWriteCloser) Close() error                { return nil }

// TestBackupFilesFinish tests how backupFiles finishes a backup. It verifies the
// backup position before writing the MANIFEST, writes no MANIFEST and does not
// retry when that check fails, and never calls EndBackup, which only the
// top-level Backup() caller should.
func TestBackupFilesFinish(t *testing.T) {
	tmpDir := t.TempDir()
	dataDir := path.Join(tmpDir, "datadir", "test1")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.MkdirAll(path.Join(tmpDir, "innodb"), 0o755))
	require.NoError(t, os.MkdirAll(path.Join(tmpDir, "log"), 0o755))

	for _, name := range []string{"0.ibd", "1.ibd"} {
		f, err := os2.Create(path.Join(dataDir, name))
		require.NoError(t, err)
		_, err = f.WriteString("test data for backup")
		require.NoError(t, err)
		require.NoError(t, f.Close())
	}

	var verified []replication.Position
	var verifyErr error
	var failManifestOnce bool
	var addFileCalls sync.Map
	bh := &FakeBackupHandle{
		AddFileReturnF: func(filename string) FakeBackupHandleAddFileReturn {
			count := 0
			if v, ok := addFileCalls.Load(filename); ok {
				count = v.(int)
			}
			count++
			addFileCalls.Store(filename, count)

			// Fail file "0" on first attempt to trigger a retry.
			if filename == "0" && count == 1 {
				return FakeBackupHandleAddFileReturn{WriteCloser: nil, Err: errors.New("simulated transient error")}
			}
			if filename == backupManifestFileName && failManifestOnce {
				// A reparent during this attempt loses GTIDs that the backup holds.
				failManifestOnce = false
				verifyErr = vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "errant GTIDs")
				return FakeBackupHandleAddFileReturn{WriteCloser: nil, Err: errors.New("simulated transient error")}
			}
			return FakeBackupHandleAddFileReturn{WriteCloser: nopWriteCloser{}}
		},
	}

	pos, err := replication.DecodePosition("MySQL56/16b1039f-22b6-11ed-b765-0a43f95f28a3:1-10")
	require.NoError(t, err)
	params := BackupParams{
		Cnf: &Mycnf{
			InnodbDataHomeDir:     path.Join(tmpDir, "innodb"),
			InnodbLogGroupHomeDir: path.Join(tmpDir, "log"),
			DataDir:               path.Join(tmpDir, "datadir"),
		},
		Logger:      logutil.NewMemoryLogger(),
		Stats:       backupstats.NoStats(),
		Concurrency: 1,
		VerifyPosition: func(ctx context.Context, p replication.Position) error {
			verified = append(verified, p)
			return verifyErr
		},
	}
	manifestAdds := func() int {
		v, ok := addFileCalls.Load(backupManifestFileName)
		if !ok {
			return 0
		}
		return v.(int)
	}

	be := &BuiltinBackupEngine{}
	err = be.backupFiles(t.Context(), params, bh, pos, replication.Position{}, replication.Position{}, "", nil, "", "", nil)
	require.NoError(t, err)

	assert.Empty(t, bh.EndBackupCalls, "backupFiles must not call EndBackup; only the top-level Backup() caller should")
	assert.Positive(t, bh.WaitCalls, "backupFiles must call Wait() to flush pending async operations")
	require.Len(t, verified, 1)
	assert.True(t, pos.Equal(verified[0]), "verified %v, want %v", verified[0], pos)
	assert.Equal(t, 1, manifestAdds())

	// A failed check fails the backup before its MANIFEST, and is not retried.
	verified = nil
	verifyErr = vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "errant GTIDs")
	err = be.backupFiles(t.Context(), params, bh, pos, replication.Position{}, replication.Position{}, "", nil, "", "", nil)
	require.ErrorContains(t, err, "errant GTIDs")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	assert.Len(t, verified, 1)
	assert.Equal(t, 1, manifestAdds(), "a failed check must not write the MANIFEST")

	// A failed MANIFEST attempt is retried only after the position passes the check again.
	verified = nil
	verifyErr = nil
	failManifestOnce = true
	err = be.backupFiles(t.Context(), params, bh, pos, replication.Position{}, replication.Position{}, "", nil, "", "", nil)
	require.ErrorContains(t, err, "errant GTIDs")
	assert.Len(t, verified, 2)
	assert.Equal(t, 2, manifestAdds(), "a failed check must not retry the MANIFEST")
}

// TestExecuteFullBackupReportsBackupError checks that a full backup that fails
// reports its own error, with its code, and adds a failure to restore mysqld's
// state afterwards unless that failure comes from the backup's context being
// done.
func TestExecuteFullBackupReportsBackupError(t *testing.T) {
	// runBackup runs a full builtin backup whose position check calls
	// beforeFailing and then fails with "errant GTIDs", where restoring
	// super_read_only afterwards fails with setSuperReadOnlyErr.
	runBackup := func(t *testing.T, ctx context.Context, setSuperReadOnlyErr error, beforeFailing func(mysqld *FakeMysqlDaemon)) (BackupResult, error) {
		backupRoot := t.TempDir()
		filebackupstorage.FileBackupStorageRoot = backupRoot
		require.NoError(t, os.MkdirAll(path.Join(backupRoot, "innodb"), 0o755))
		require.NoError(t, os.MkdirAll(path.Join(backupRoot, "log"), 0o755))
		dataDir := path.Join(backupRoot, "datadir", "test1")
		require.NoError(t, os.MkdirAll(dataDir, 0o755))
		require.NoError(t, os.WriteFile(path.Join(dataDir, "0.ibd"), []byte("test data for backup"), 0o644))

		ts, keyspace, shard := newBackupTestTopo(t)
		mysqld := newBackupTestMysqld(t)
		// super_read_only is already on, so the backup sets it only when
		// restoring mysqld's state afterwards.
		mysqld.SuperReadOnly.Store(true)
		mysqld.SetSuperReadOnlyError = setSuperReadOnlyErr

		be := &BuiltinBackupEngine{}
		return be.ExecuteBackup(ctx, BackupParams{
			Logger: logutil.NewMemoryLogger(),
			Mysqld: mysqld,
			Cnf: &Mycnf{
				InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
				InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
				DataDir:               path.Join(backupRoot, "datadir"),
			},
			Stats:                backupstats.NoStats(),
			Concurrency:          1,
			HookExtraEnv:         map[string]string{},
			TopoServer:           ts,
			Keyspace:             keyspace,
			Shard:                shard,
			MysqlShutdownTimeout: time.Minute,
			VerifyPosition: func(context.Context, replication.Position) error {
				if beforeFailing != nil {
					beforeFailing(mysqld)
				}
				return vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "errant GTIDs")
			},
		}, filebackupstorage.NewBackupHandle(nil, "", "", false))
	}

	t.Run("a done context reports only the backup's error", func(t *testing.T) {
		// The run is cancelled while the position is checked, so restoring
		// super_read_only with the backup's context fails too.
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		backupResult, err := runBackup(t, ctx, errors.New("connection pool context already expired"), func(*FakeMysqlDaemon) { cancel() })
		require.ErrorContains(t, err, "errant GTIDs")
		assert.NotContains(t, err.Error(), "connection pool context already expired")
		assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
		assert.Equal(t, BackupUnusable, backupResult)
	})

	t.Run("a failed restore of mysqld's state is reported with the backup's error", func(t *testing.T) {
		backupResult, err := runBackup(t, t.Context(), errors.New("super_read_only is stuck"), nil)
		require.EqualError(t, err, "not writing the backup MANIFEST: errant GTIDs; restoring mysqld's state afterwards also failed: super_read_only is stuck")
		assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
		assert.Equal(t, BackupUnusable, backupResult)
	})

	t.Run("a failed mysqld restart is reported even after the context is done", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		// Marking the stopped fake mysqld as running makes its restart fail.
		backupResult, err := runBackup(t, ctx, nil, func(mysqld *FakeMysqlDaemon) {
			mysqld.Running = true
			cancel()
		})
		require.EqualError(t, err, "not writing the backup MANIFEST: errant GTIDs; restoring mysqld's state afterwards also failed: can't restart mysqld: fake mysql daemon already running")
		assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
		assert.Equal(t, BackupUnusable, backupResult)
	})
}

// TestExecuteFullBackupRestoresReadOnly verifies that a full builtin backup
// restores both super_read_only and read_only to their pre-backup values,
// including on a primary (--allow-primary) where turning super_read_only back
// off leaves read_only enabled unless read_only is also explicitly restored.
func TestExecuteFullBackupRestoresReadOnly(t *testing.T) {
	setupBackup := func(t *testing.T, configureMysqld func(*FakeMysqlDaemon)) (*FakeMysqlDaemon, BackupResult, error) {
		backupRoot := t.TempDir()
		filebackupstorage.FileBackupStorageRoot = backupRoot
		require.NoError(t, os.MkdirAll(path.Join(backupRoot, "innodb"), 0o755))
		require.NoError(t, os.MkdirAll(path.Join(backupRoot, "log"), 0o755))
		dataDir := path.Join(backupRoot, "datadir", "test1")
		require.NoError(t, os.MkdirAll(dataDir, 0o755))
		require.NoError(t, os.WriteFile(path.Join(dataDir, "0.ibd"), []byte("test data for backup"), 0o644))

		ts, keyspace, shard := newBackupTestTopo(t)
		mysqld := newBackupTestMysqld(t)
		configureMysqld(mysqld)

		be := &BuiltinBackupEngine{}
		bh := filebackupstorage.NewBackupHandle(nil, "", "", false)
		res, err := be.ExecuteBackup(t.Context(), BackupParams{
			Logger: logutil.NewMemoryLogger(),
			Mysqld: mysqld,
			Cnf: &Mycnf{
				InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
				InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
				DataDir:               path.Join(backupRoot, "datadir"),
			},
			Stats:                backupstats.NoStats(),
			Concurrency:          1,
			HookExtraEnv:         map[string]string{},
			TopoServer:           ts,
			Keyspace:             keyspace,
			Shard:                shard,
			MysqlShutdownTimeout: time.Minute,
		}, bh)
		return mysqld, res, err
	}

	t.Run("primary restores read_only and super_read_only to false", func(t *testing.T) {
		mysqld, res, err := setupBackup(t, func(m *FakeMysqlDaemon) {
			m.ReplicationStatusError = mysql.ErrNotReplica
			m.ExpectedExecuteSuperQueryList = nil
			m.ReadOnly = false
			m.SuperReadOnly.Store(false)
		})
		require.NoError(t, err)
		assert.Equal(t, BackupUsable, res)
		assert.False(t, mysqld.SuperReadOnly.Load(), "super_read_only should be restored to false")
		assert.False(t, mysqld.ReadOnly, "read_only should be restored to false")
	})

	t.Run("primary restores read_only and super_read_only on early failure", func(t *testing.T) {
		mysqld, res, err := setupBackup(t, func(m *FakeMysqlDaemon) {
			m.ReplicationStatusError = mysql.ErrNotReplica
			m.ExpectedExecuteSuperQueryList = nil
			m.PrimaryPositionError = errors.New("primary position failed")
			m.ReadOnly = false
			m.SuperReadOnly.Store(false)
		})
		require.ErrorContains(t, err, "primary position failed")
		assert.Equal(t, BackupUnusable, res)
		assert.False(t, mysqld.SuperReadOnly.Load(), "super_read_only should be restored to false")
		assert.False(t, mysqld.ReadOnly, "read_only should be restored to false")
	})

	t.Run("replica with read_only=true and super_read_only=false preserves both", func(t *testing.T) {
		mysqld, res, err := setupBackup(t, func(m *FakeMysqlDaemon) {
			m.ReadOnly = true
			m.SuperReadOnly.Store(false)
		})
		require.NoError(t, err)
		assert.Equal(t, BackupUsable, res)
		assert.False(t, mysqld.SuperReadOnly.Load(), "super_read_only should remain false")
		assert.True(t, mysqld.ReadOnly, "read_only should remain true")
	})

	t.Run("replica with read_only=true and super_read_only=true preserves both", func(t *testing.T) {
		mysqld, res, err := setupBackup(t, func(m *FakeMysqlDaemon) {
			m.ReadOnly = true
			m.SuperReadOnly.Store(true)
		})
		require.NoError(t, err)
		assert.Equal(t, BackupUsable, res)
		assert.True(t, mysqld.SuperReadOnly.Load(), "super_read_only should remain true")
		assert.True(t, mysqld.ReadOnly, "read_only should remain true")
	})
}

// superReadOnlyRestartMysqld is a fake mysqld whose restart comes up with
// super_read_only, and so read_only, on, as the default my.cnf files start it.
type superReadOnlyRestartMysqld struct {
	*FakeMysqlDaemon
}

func (m superReadOnlyRestartMysqld) Start(ctx context.Context, cnf *Mycnf, mysqldArgs ...string) error {
	if err := m.FakeMysqlDaemon.Start(ctx, cnf, mysqldArgs...); err != nil {
		return err
	}
	m.SuperReadOnly.Store(true)
	m.ReadOnly = true
	return nil
}

// SetSuperReadOnly returns a reset function that, like the real one, restores
// only super_read_only.
func (m superReadOnlyRestartMysqld) SetSuperReadOnly(ctx context.Context, on bool, opts ...SetSuperReadOnlyOption) (ResetSuperReadOnlyFunc, error) {
	prev := m.SuperReadOnly.Load()
	reset, err := m.FakeMysqlDaemon.SetSuperReadOnly(ctx, on, opts...)
	if reset == nil {
		return nil, err
	}
	return func() error {
		m.SuperReadOnly.Store(prev)
		return nil
	}, err
}

// TestExecuteFullBackupOnPrimaryRestoresReadOnly checks that a full builtin
// backup of a writable primary leaves it writable: mysqld restarts with
// super_read_only on, which also turns read_only on, so turning
// super_read_only back off afterwards is not enough.
func TestExecuteFullBackupOnPrimaryRestoresReadOnly(t *testing.T) {
	backupRoot := t.TempDir()
	filebackupstorage.FileBackupStorageRoot = backupRoot
	require.NoError(t, os.MkdirAll(path.Join(backupRoot, "innodb"), 0o755))
	require.NoError(t, os.MkdirAll(path.Join(backupRoot, "log"), 0o755))
	dataDir := path.Join(backupRoot, "datadir", "test1")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(path.Join(dataDir, "0.ibd"), []byte("test data for backup"), 0o644))

	ts, keyspace, shard := newBackupTestTopo(t)
	mysqld := newBackupTestMysqld(t)
	// A primary: no replication to stop or start, and writable.
	mysqld.ExpectedExecuteSuperQueryList = nil
	mysqld.ReplicationStatusError = mysql.ErrNotReplica
	mysqld.ReadOnly = false
	mysqld.SuperReadOnly.Store(false)

	stopped := false
	be := &BuiltinBackupEngine{}
	backupResult, err := be.ExecuteBackup(t.Context(), BackupParams{
		Logger: logutil.NewMemoryLogger(),
		Mysqld: superReadOnlyRestartMysqld{mysqld},
		Cnf: &Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NoStats(),
		Concurrency:          1,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: time.Minute,
		// The shutdown discards the runtime read_only that the backup set, so
		// only the restart can turn it on.
		VerifyPosition: func(context.Context, replication.Position) error {
			require.False(t, mysqld.Running, "mysqld during the backup")
			mysqld.SuperReadOnly.Store(false)
			mysqld.ReadOnly = false
			stopped = true
			return nil
		},
	}, filebackupstorage.NewBackupHandle(nil, "", "", false))
	require.NoError(t, err)
	require.Equal(t, BackupUsable, backupResult)
	require.True(t, stopped, "the backup checked its position while mysqld was stopped")

	superReadOnly, err := mysqld.IsSuperReadOnly(t.Context())
	require.NoError(t, err)
	assert.False(t, superReadOnly, "super_read_only after the backup")

	readOnly, err := mysqld.IsReadOnly(t.Context())
	require.NoError(t, err)
	assert.False(t, readOnly, "read_only after the backup")
}

// newBackupTestTopo sets up the topo that ExecuteBackup needs for the MANIFEST
// metadata, and shortens the mysqld shutdown timeout for the test.
func newBackupTestTopo(t *testing.T) (ts *topo.Server, keyspace, shard string) {
	ctx := t.Context()
	keyspace, shard = "mykeyspace", "-"
	ts = memorytopo.NewServer(ctx, "cell1")
	t.Cleanup(ts.Close)

	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodata.Keyspace{}))
	require.NoError(t, ts.CreateShard(ctx, keyspace, shard))
	tablet := topo.NewTablet(100, "cell1", "mykeyspace-00-80-0100")
	tablet.Keyspace = keyspace
	tablet.Shard = shard
	require.NoError(t, ts.CreateTablet(ctx, tablet))
	_, err := ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
		si.PrimaryAlias = &topodata.TabletAlias{Uid: 100, Cell: "cell1"}
		now := time.Now()
		si.PrimaryTermStartTime = &vttime.Time{Seconds: now.Unix(), Nanoseconds: int32(now.Nanosecond())}
		return nil
	})
	require.NoError(t, err)

	oldDeadline := BuiltinBackupMysqldTimeout
	BuiltinBackupMysqldTimeout = time.Second
	t.Cleanup(func() { BuiltinBackupMysqldTimeout = oldDeadline })
	return ts, keyspace, shard
}

// newBackupTestMysqld returns a fake mysqld that expects a replica to be stopped and started.
func newBackupTestMysqld(t *testing.T) *FakeMysqlDaemon {
	fakedb := fakesqldb.New(t)
	t.Cleanup(fakedb.Close)
	mysqld := NewFakeMysqlDaemon(fakedb)
	t.Cleanup(mysqld.Close)
	mysqld.ExpectedExecuteSuperQueryList = []string{"STOP REPLICA", "START REPLICA"}
	return mysqld
}

// TestBackupRestoreWithManyChunks exercises backup and restore with a high
// chunk count (256 chunks) by overriding minBackupFileChunkSize below the
// production floor. This validates that chunking works correctly under heavy
// fan-out without requiring the large file sizes that the 4MiB minimum would
// impose.
func TestBackupRestoreWithManyChunks(t *testing.T) {
	backupRoot := t.TempDir()
	bm := backupRestoreWithManyChunks(t, backupRoot, logutil.NewMemoryLogger())

	// A backup without binlogs restores none and writes no binlog index.
	assert.False(t, bm.IncludesBinlogs)
	assert.NoFileExists(t, path.Join(backupRoot, "binlog.index"))
}

// backupRestoreWithManyChunks backs up a 16MiB file in 256 chunks to file backup storage under
// backupRoot, restores it logging to logger, checks that the restored file matches and returns
// the manifest.
func backupRestoreWithManyChunks(t *testing.T, backupRoot string, logger logutil.Logger) *BackupManifest {
	filePath, originalChecksum := backupWithManyChunks(t, backupRoot)

	bm, err := restoreWithManyChunks(t, backupRoot, logger)
	require.NoError(t, err)
	require.NotNil(t, bm)

	// Verify restored file matches the original.
	restoredData, err := os.ReadFile(filePath)
	require.NoError(t, err)
	assert.Equal(t, originalChecksum, crc32.ChecksumIEEE(restoredData))
	return bm
}

// backupWithManyChunks backs up a 16MiB file of random data in 256 chunks to file backup storage
// under backupRoot, and returns the path and checksum of the file.
func backupWithManyChunks(t *testing.T, backupRoot string) (string, uint32) {
	ctx := context.Background()

	const (
		fileSize  = 16 * 1024 * 1024 // 16MiB
		chunkSize = 64 * 1024        // 64KiB → 256 chunks
	)

	// Override the minimum chunk size and the multiple of chunk sizes so we can use 64KiB chunks
	// without hitting the 4MiB production floor and the 1MiB multiple validation in ExecuteBackup.
	oldThreshold := backupFileChunkThreshold
	oldSize := backupFileChunkSize
	oldMin := minBackupFileChunkSize
	oldMultiple := backupFileChunkSizeMultiple
	t.Cleanup(func() {
		backupFileChunkThreshold = oldThreshold
		backupFileChunkSize = oldSize
		minBackupFileChunkSize = oldMin
		backupFileChunkSizeMultiple = oldMultiple
	})
	backupFileChunkThreshold = chunkSize
	backupFileChunkSize = chunkSize
	minBackupFileChunkSize = chunkSize
	backupFileChunkSizeMultiple = chunkSize

	// Create a single 16MiB file filled with random (incompressible) data.
	filebackupstorage.FileBackupStorageRoot = backupRoot
	require.NoError(t, os.MkdirAll(path.Join(backupRoot, "innodb"), 0o755))
	require.NoError(t, os.MkdirAll(path.Join(backupRoot, "log"), 0o755))
	dataDir := path.Join(backupRoot, "datadir", "test1")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))

	filePath := path.Join(dataDir, "0.ibd")
	f, err := os2.Create(filePath)
	require.NoError(t, err)
	_, err = io.CopyN(f, rand.Reader, fileSize)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Checksum the original file before backup.
	originalData, err := os.ReadFile(filePath)
	require.NoError(t, err)
	originalChecksum := crc32.ChecksumIEEE(originalData)

	ts, keyspace, shard := newBackupTestTopo(t)

	// Backup: should split the 16MiB file into 256 chunks of 64KiB each.
	be := &BuiltinBackupEngine{}
	bh := filebackupstorage.NewBackupHandle(nil, "", "", false)

	mysqld := newBackupTestMysqld(t)

	backupResult, err := be.ExecuteBackup(ctx, BackupParams{
		Logger: logutil.NewMemoryLogger(),
		Mysqld: mysqld,
		Cnf: &Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
		},
		Stats:                backupstats.NoStats(),
		Concurrency:          4,
		HookExtraEnv:         map[string]string{},
		TopoServer:           ts,
		Keyspace:             keyspace,
		Shard:                shard,
		MysqlShutdownTimeout: time.Minute,
	}, bh)

	require.NoError(t, err)
	require.Equal(t, BackupUsable, backupResult)
	return filePath, originalChecksum
}

// restoreWithManyChunks restores the backup taken by backupWithManyChunks, logging to logger.
func restoreWithManyChunks(t *testing.T, backupRoot string, logger logutil.Logger) (*BackupManifest, error) {
	// Restore: read back all 256 chunks and reassemble into the original file.
	restoreBh := filebackupstorage.NewBackupHandle(nil, "", "", true)
	mysqld2 := newBackupTestMysqld(t)

	be := &BuiltinBackupEngine{}
	return be.ExecuteRestore(context.Background(), RestoreParams{
		Cnf: &Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               path.Join(backupRoot, "datadir"),
			BinLogPath:            path.Join(backupRoot, "binlog"),
			RelayLogPath:          path.Join(backupRoot, "relaylog"),
			RelayLogIndexPath:     path.Join(backupRoot, "relaylogindex"),
			RelayLogInfoPath:      path.Join(backupRoot, "relayloginfo"),
		},
		Logger:               logger,
		Mysqld:               mysqld2,
		Concurrency:          4,
		HookExtraEnv:         map[string]string{},
		DeleteBeforeRestore:  false,
		DbName:               "test",
		Keyspace:             "test",
		Shard:                "-",
		StartTime:            time.Now(),
		RestoreToPos:         replication.Position{},
		RestoreToTimestamp:   time.Time{},
		DryRun:               false,
		Stats:                backupstats.NoStats(),
		MysqlShutdownTimeout: time.Minute,
	}, restoreBh)
}

// TestBackupRestoreWithBinlogs backs up a source with binlogs and checks that
// the binlogs land in the manifest's BinlogFileEntries, apart from the data files.
func TestBackupRestoreWithBinlogs(t *testing.T) {
	ctx := t.Context()
	backupRoot := t.TempDir()
	filebackupstorage.FileBackupStorageRoot = backupRoot
	require.NoError(t, os.MkdirAll(path.Join(backupRoot, "innodb"), 0o755))
	require.NoError(t, os.MkdirAll(path.Join(backupRoot, "log"), 0o755))
	dataDir := path.Join(backupRoot, "datadir")
	require.NoError(t, os.MkdirAll(path.Join(dataDir, "test1"), 0o755))
	require.NoError(t, os.WriteFile(path.Join(dataDir, "test1", "0.ibd"), []byte("data"), 0o644))

	// The source's binlogs, with distinct content and mtimes.
	srcDir := path.Join(backupRoot, "src")
	require.NoError(t, os.MkdirAll(srcDir, 0o755))
	srcBase := path.Join(srcDir, "src-bin")
	mtimes := map[string]time.Time{
		"000001": time.Unix(1700000000, 0).UTC(),
		"000002": time.Unix(1700000100, 0).UTC(),
	}
	var index strings.Builder
	for _, seq := range []string{"000001", "000002"} {
		p := srcBase + "." + seq
		require.NoError(t, os.WriteFile(p, []byte("binlog "+seq), 0o644))
		require.NoError(t, os.Chtimes(p, mtimes[seq], mtimes[seq]))
		index.WriteString(p + "\n")
	}
	require.NoError(t, os.WriteFile(srcBase+".index", []byte(index.String()), 0o644))

	ts, keyspace, shard := newBackupTestTopo(t)
	mysqld := newBackupTestMysqld(t)
	binlogVars := func(logBin string) map[string]*sqltypes.Result {
		return map[string]*sqltypes.Result{
			binlogBackupVarsQuery: sqltypes.MakeTestResult(
				sqltypes.MakeTestFields("Variable_name|Value", "varchar|varchar"),
				"log_bin|"+logBin, "log_replica_updates|ON"),
			binlogLocationQuery: sqltypes.MakeTestResult(
				sqltypes.MakeTestFields("log_bin_basename|log_bin_index", "varchar|varchar"),
				srcBase+"|"+srcBase+".index"),
		}
	}
	params := BackupParams{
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
	}

	be := &BuiltinBackupEngine{}
	bh := filebackupstorage.NewBackupHandle(nil, "", "", false)

	// A source with the binlog off is refused before anything is backed up.
	mysqld.FetchSuperQueryMap = binlogVars("OFF")
	backupResult, err := be.ExecuteBackup(ctx, params, bh)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	assert.Equal(t, BackupUnusable, backupResult)

	mysqld.FetchSuperQueryMap = binlogVars("ON")
	backupResult, err = be.ExecuteBackup(ctx, params, bh)
	require.NoError(t, err)
	require.Equal(t, BackupUsable, backupResult)

	// The file handle has no dir or name, so the MANIFEST is directly under the root.
	data, err := os.ReadFile(path.Join(backupRoot, backupManifestFileName))
	require.NoError(t, err)
	var bm builtinBackupManifest
	require.NoError(t, json.Unmarshal(data, &bm))
	assert.True(t, bm.IncludesBinlogs)
	require.Len(t, bm.BinlogFileEntries, 2)
	for i, seq := range []string{"000001", "000002"} {
		fe := bm.BinlogFileEntries[i]
		assert.Equal(t, backupBinlogStripped, fe.Base)
		assert.Equal(t, "binlog."+seq, fe.Name)
		assert.True(t, mtimes[seq].Equal(fe.ModTime), "mtime of %s: %v", fe.Name, fe.ModTime)
	}
	require.NotEmpty(t, bm.FileEntries)
	for _, fe := range bm.FileEntries {
		assert.NotEqual(t, backupBinlogStripped, fe.Base, "data entries must not include binlogs: %v", fe)
	}

	// Restore into a target with another binlog basename, and an index in a
	// directory of its own that doesn't exist yet.
	dstDir := path.Join(backupRoot, "dst")
	require.NoError(t, os.MkdirAll(dstDir, 0o755))
	dstBase := path.Join(dstDir, "dst-bin")
	restoreParams := RestoreParams{
		Cnf: &Mycnf{
			InnodbDataHomeDir:     path.Join(backupRoot, "innodb"),
			InnodbLogGroupHomeDir: path.Join(backupRoot, "log"),
			DataDir:               dataDir,
			BinLogPath:            dstBase,
			BinLogIndexPath:       "indexes/dst-bin.index",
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
	}

	// A manifest whose binlog fields disagree is refused before anything is restored.
	for name, corrupt := range map[string]func(*builtinBackupManifest){
		"entries without IncludesBinlogs":  func(m *builtinBackupManifest) { m.IncludesBinlogs = false },
		"IncludesBinlogs without entries":  func(m *builtinBackupManifest) { m.BinlogFileEntries = nil },
		"binlogs in an incremental backup": func(m *builtinBackupManifest) { m.Incremental = true },
	} {
		t.Run(name, func(t *testing.T) {
			m := bm
			corrupt(&m)
			corruptData, err := json.Marshal(m)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path.Join(backupRoot, backupManifestFileName), corruptData, 0o644))
			_, err = be.ExecuteRestore(ctx, restoreParams, filebackupstorage.NewBackupHandle(nil, "", "", true))
			require.ErrorContains(t, err, "invalid MANIFEST")
			assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
			assert.NoFileExists(t, dstBase+".000001")
		})
	}
	require.NoError(t, os.WriteFile(path.Join(backupRoot, backupManifestFileName), data, 0o644))

	restored, err := be.ExecuteRestore(ctx, restoreParams, filebackupstorage.NewBackupHandle(nil, "", "", true))
	require.NoError(t, err)
	assert.True(t, restored.IncludesBinlogs)

	var dstIndex strings.Builder
	for _, seq := range []string{"000001", "000002"} {
		p := dstBase + "." + seq
		got, err := os.ReadFile(p)
		require.NoError(t, err)
		assert.Equal(t, "binlog "+seq, string(got))
		st, err := os.Stat(p)
		require.NoError(t, err)
		assert.True(t, mtimes[seq].Equal(st.ModTime()), "mtime of %s: %v", p, st.ModTime())
		dstIndex.WriteString(p + "\n")
	}
	gotIndex, err := os.ReadFile(path.Join(dataDir, "indexes", "dst-bin.index"))
	require.NoError(t, err)
	assert.Equal(t, dstIndex.String(), string(gotIndex))
}

func TestCreateChunkedDestinationsRejectsBadStorageName(t *testing.T) {
	tmpDir := t.TempDir()
	cnf := &Mycnf{DataDir: tmpDir}

	fes := []FileEntry{
		{
			Base: backupData,
			Name: "testfile.ibd",
			Chunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 10},
				{StorageName: "wrong-name", Offset: 10, Size: 10},
			},
		},
	}

	err := createChunkedDestinations(t.Context(), fes, cnf, "", false, logutil.NewConsoleLogger())
	require.ErrorContains(t, err, "unexpected storage name")
	require.ErrorContains(t, err, `got "wrong-name"`)
	require.ErrorContains(t, err, `expected "0-1"`)
}

func TestRestoreFileChunkRejectsDecompressedSizeMismatch(t *testing.T) {
	tmpDir := t.TempDir()
	cnf := &Mycnf{DataDir: tmpDir}

	chunkData := []byte("AAAAAAAAAA")

	fes := []FileEntry{
		{
			Base: backupData,
			Name: "testfile.ibd",
			Chunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 20, Hash: crc32Hash(chunkData)},
			},
		},
	}

	bh := &FakeBackupHandle{
		ReadFileReturnF: func(_ context.Context, filename string) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(chunkData)), nil
		},
	}

	bm := builtinBackupManifest{SkipCompress: true}
	params := RestoreParams{
		Cnf:         cnf,
		Logger:      logutil.NewMemoryLogger(),
		Stats:       backupstats.NoStats(),
		Concurrency: 1,
	}

	be := &BuiltinBackupEngine{}
	require.NoError(t, createChunkedDestinations(t.Context(), fes, cnf, "", false, logutil.NewConsoleLogger()))

	err := be.restoreFileEntries(t.Context(), fes, bh, bm, params, "")
	require.ErrorContains(t, err, "decompressed size mismatch")
	require.ErrorContains(t, err, "wrote 10 bytes, expected 20")
}

func TestCreateChunkedDestinationsRejectsGap(t *testing.T) {
	tmpDir := t.TempDir()
	cnf := &Mycnf{DataDir: tmpDir}

	fes := []FileEntry{
		{
			Base: backupData,
			Name: "testfile.ibd",
			Chunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 10},
				{StorageName: "0-1", Offset: 20, Size: 10},
			},
		},
	}

	err := createChunkedDestinations(t.Context(), fes, cnf, "", false, logutil.NewConsoleLogger())
	require.ErrorContains(t, err, "gap/overlap")
	require.ErrorContains(t, err, "expected offset 10, got 20")
}

func TestCreateChunkedDestinationsRejectsOverlap(t *testing.T) {
	tmpDir := t.TempDir()
	cnf := &Mycnf{DataDir: tmpDir}

	fes := []FileEntry{
		{
			Base: backupData,
			Name: "testfile.ibd",
			Chunks: []FileChunk{
				{StorageName: "0-0", Offset: 0, Size: 15},
				{StorageName: "0-1", Offset: 10, Size: 10},
			},
		},
	}

	err := createChunkedDestinations(t.Context(), fes, cnf, "", false, logutil.NewConsoleLogger())
	require.ErrorContains(t, err, "gap/overlap")
	require.ErrorContains(t, err, "expected offset 15, got 10")
}

// TestCreateChunkedDestinationsAcceptsOutOfOrderChunks verifies that chunks listed
// out of offset order in the MANIFEST are accepted as long as the file is complete
// (contiguous coverage with no gaps or overlaps and correct StorageNames).
func TestCreateChunkedDestinationsAcceptsOutOfOrderChunks(t *testing.T) {
	tmpDir := t.TempDir()
	cnf := &Mycnf{DataDir: tmpDir}

	fes := []FileEntry{
		{
			Base: backupData,
			Name: "testfile.ibd",
			Chunks: []FileChunk{
				{StorageName: "0-1", Offset: 10, Size: 10},
				{StorageName: "0-0", Offset: 0, Size: 10},
			},
		},
	}

	err := createChunkedDestinations(t.Context(), fes, cnf, "", false, logutil.NewConsoleLogger())
	require.NoError(t, err)
}

func TestHasErrorCode(t *testing.T) {
	precondition := vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "fatal error")
	internal := vterrors.Errorf(vtrpcpb.Code_INTERNAL, "transient error")

	tests := []struct {
		name     string
		err      error
		code     vtrpcpb.Code
		expected bool
	}{
		{
			name:     "nil error",
			err:      nil,
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: false,
		},
		{
			name:     "single error with matching code",
			err:      precondition,
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: true,
		},
		{
			name:     "single error with non-matching code",
			err:      internal,
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: false,
		},
		{
			name:     "joined error with matching code in second position",
			err:      errors.Join(internal, precondition),
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: true,
		},
		{
			name:     "joined error with no matching code",
			err:      errors.Join(internal, errors.New("plain error")),
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: false,
		},
		{
			name:     "nested join with matching code",
			err:      errors.Join(errors.New("outer"), errors.Join(internal, precondition)),
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: true,
		},
		{
			name:     "wrapped error with matching code",
			err:      vterrors.Wrapf(precondition, "context"),
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: true,
		},
		{
			name:     "wrapped joined error with matching code",
			err:      vterrors.Wrapf(errors.Join(internal, precondition), "context"),
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: true,
		},
		{
			name:     "fmt wrapped joined error with matching code",
			err:      fmt.Errorf("outer: %w", errors.Join(internal, precondition)),
			code:     vtrpcpb.Code_FAILED_PRECONDITION,
			expected: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, hasErrorCode(tc.err, tc.code))
		})
	}
}

func TestRestoreWriteModeDefaultsToBuffered(t *testing.T) {
	assert.Equal(t, restoreWriteModeBuffered, builtinBackupRestoreWriteMode.String())
}

// TestLogDirectRestore checks that a restore in direct write mode logs how many files it restores
// with O_DIRECT, and warns when the backup has no chunked files, so that direct write mode has no
// effect.
func TestLogDirectRestore(t *testing.T) {
	chunked := func(n int) []FileChunk { return make([]FileChunk, n) }
	tests := []struct {
		name          string
		fes           []FileEntry
		expectInfo    string
		expectWarning string
	}{
		{
			name: "some files are chunked",
			fes: []FileEntry{
				{Name: "vt_test/t1.ibd", Chunks: chunked(3)},
				{Name: "vt_test/t2.ibd"},
				{Name: "ibdata1", Chunks: chunked(2)},
			},
			expectInfo: "Restoring 2 of 3 files with O_DIRECT, in 5 chunks",
		},
		{
			name: "no file is chunked",
			fes: []FileEntry{
				{Name: "vt_test/t1.ibd"},
				{Name: "ibdata1"},
			},
			expectWarning: "--builtinbackup-restore-write-mode=direct has no effect: none of the 2 files of the backup is chunked",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := logutil.NewMemoryLogger()
			logDirectRestore(logger, tt.fes)

			infos, warnings := loggedAt(logger, logutilpb.Level_INFO), loggedAt(logger, logutilpb.Level_WARNING)
			if tt.expectWarning != "" {
				require.Len(t, warnings, 1)
				assert.Contains(t, warnings[0], tt.expectWarning)
				assert.Empty(t, infos)
				return
			}
			assert.Empty(t, warnings)
			require.Len(t, infos, 1)
			assert.Contains(t, infos[0], tt.expectInfo)
		})
	}
}

// loggedAt returns the messages that were logged to logger at level.
func loggedAt(logger *logutil.MemoryLogger, level logutilpb.Level) []string {
	var messages []string
	for _, e := range logger.LogEvents() {
		if e.Level == level {
			messages = append(messages, e.Value)
		}
	}
	return messages
}

// setRestoreWriteMode sets --builtinbackup-restore-write-mode for the duration of the test.
func setRestoreWriteMode(t *testing.T, mode string) {
	t.Helper()
	old := builtinBackupRestoreWriteMode.String()
	t.Cleanup(func() { require.NoError(t, builtinBackupRestoreWriteMode.Set(old)) })
	require.NoError(t, builtinBackupRestoreWriteMode.Set(mode))
}
