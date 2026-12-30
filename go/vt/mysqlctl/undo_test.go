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
	"errors"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/filebackupstorage"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

func TestAddUndoFiles(t *testing.T) {
	tableEntry := FileEntry{Base: backupData, Name: "vt_db/t.ibd"}
	systemEntry := FileEntry{Base: backupInnodbDataHomeDir, Name: "ibdata1"}

	testCases := []struct {
		name string
		// files are created relative to the root directory.
		files []string

		// undoFiles are reported by mysqld, with ROOT standing for the root directory.
		undoFiles []string

		wantUndo        []FileEntry
		wantUnsupported []string
		wantErr         bool
	}{
		{
			name:      "relative paths, including user-created undo tablespaces",
			files:     []string{"data/undo_001", "data/undo_002", "data/custom.ibu"},
			undoFiles: []string{"./undo_001", "./undo_002", "./custom.ibu"},
			wantUndo: []FileEntry{
				{Base: backupData, Name: "undo_001"},
				{Base: backupData, Name: "undo_002"},
				{Base: backupData, Name: "custom.ibu"},
			},
		},
		{
			name:      "symlinked data directory",
			files:     []string{"data/undo_001"},
			undoFiles: []string{"ROOT/data_symlink/undo_001"},
			wantUndo:  []FileEntry{{Base: backupData, Name: "undo_001"}},
		},
		{
			name:      "InnoDB data home directory files are not duplicated",
			files:     []string{"innodb/undo_001", "innodb/undo_002"},
			undoFiles: []string{"ROOT/innodb/undo_001", "ROOT/innodb/undo_002"},
			wantUndo: []FileEntry{
				{Base: backupInnodbDataHomeDir, Name: "undo_001"},
				{Base: backupInnodbDataHomeDir, Name: "undo_002"},
			},
		},
		{
			name:      "database directory files are not duplicated",
			files:     []string{"data/undo_001", "data/vt_db/custom.ibu"},
			undoFiles: []string{"./undo_001", "ROOT/data/vt_db/custom.ibu"},
			wantUndo: []FileEntry{
				{Base: backupData, Name: "undo_001"},
				{Base: backupData, Name: "vt_db/custom.ibu"},
			},
		},
		{
			name:            "none are included if one is outside of the data directories",
			files:           []string{"data/undo_001", "innodb/undo_002", "data/vt_db/custom.ibu", "external/other.ibu"},
			undoFiles:       []string{"./undo_001", "ROOT/innodb/undo_002", "ROOT/data/vt_db/custom.ibu", "ROOT/external/other.ibu"},
			wantUnsupported: []string{"ROOT/external/other.ibu"},
		},
		{
			name:            "sibling directory with the data directory as its prefix",
			files:           []string{"data_other/undo_001"},
			undoFiles:       []string{"ROOT/data_other/undo_001"},
			wantUnsupported: []string{"ROOT/data_other/undo_001"},
		},
		{
			name:      "missing file",
			files:     []string{"data/undo_001"},
			undoFiles: []string{"./undo_001", "./undo_002"},
			wantErr:   true,
		},
		{
			name:      "InnoDB log directory",
			files:     []string{"log/undo_001", "log/undo_002"},
			undoFiles: []string{"ROOT/log/undo_001", "ROOT/log/undo_002"},
			wantUndo: []FileEntry{
				{Base: backupInnodbLogGroupHomeDir, Name: "undo_001"},
				{Base: backupInnodbLogGroupHomeDir, Name: "undo_002"},
			},
		},
		{
			name:            "directory that only mysqld can see",
			files:           []string{"data/undo_001"},
			undoFiles:       []string{"./undo_001", "/not-mounted/undo_002"},
			wantUnsupported: []string{"/not-mounted/undo_002"},
		},
		{
			name:            "symlinked database directory with another file outside",
			files:           []string{"data/undo_001", "vt_link_target/t.ibd", "vt_link_target/custom.ibu", "external/other.ibu"},
			undoFiles:       []string{"./undo_001", "ROOT/data/vt_link/custom.ibu", "ROOT/external/other.ibu"},
			wantUndo:        []FileEntry{{Base: backupData, Name: "vt_link/t.ibd"}},
			wantUnsupported: []string{"ROOT/external/other.ibu"},
		},
		{
			name:      "symlinked undo tablespace in the data directory",
			files:     []string{"external/linked.ibu"},
			undoFiles: []string{"ROOT/data/linked.ibu"},
			wantUndo:  []FileEntry{{Base: backupData, Name: "linked.ibu"}},
		},
		{
			name: "no undo tablespaces",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for _, dir := range []string{"data/vt_db", "data_other", "innodb", "log", "external", "vt_link_target"} {
				require.NoError(t, os.MkdirAll(path.Join(root, dir), os.ModePerm))
			}
			require.NoError(t, os.Symlink(path.Join(root, "data"), path.Join(root, "data_symlink")))
			require.NoError(t, os.Symlink(path.Join(root, "vt_link_target"), path.Join(root, "data", "vt_link")))
			require.NoError(t, os.Symlink(path.Join(root, "external", "linked.ibu"), path.Join(root, "data", "linked.ibu")))
			for _, file := range append([]string{"data/vt_db/t.ibd", "innodb/ibdata1"}, tc.files...) {
				require.NoError(t, os.WriteFile(path.Join(root, file), []byte(file), os.ModePerm))
			}
			expandRoot := func(files []string) (expanded []string) {
				for _, file := range files {
					expanded = append(expanded, strings.ReplaceAll(file, "ROOT", root))
				}
				return expanded
			}

			cnf := &Mycnf{
				DataDir:               path.Join(root, "data"),
				InnodbDataHomeDir:     path.Join(root, "innodb"),
				InnodbLogGroupHomeDir: path.Join(root, "log"),
			}
			fes, _, err := findFilesToBackup(cnf)
			require.NoError(t, err)

			result, unsupported, err := addUndoFiles(fes, cnf, expandRoot(tc.undoFiles))
			if tc.wantErr {
				require.ErrorIs(t, err, os.ErrNotExist)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, expandRoot(tc.wantUnsupported), unsupported)
			assert.ElementsMatch(t, append([]FileEntry{tableEntry, systemEntry}, tc.wantUndo...), result)
		})
	}
}

func TestRestoreChecksUndoDirectory(t *testing.T) {
	testCases := []struct {
		name string

		// undoDirectory is reported by mysqld, with ROOT standing for the root directory.
		undoDirectory string

		queryErr error
		wantErr  string
	}{
		{
			name:          "data directory",
			undoDirectory: "./",
		},
		{
			name:          "symlink to the data directory",
			undoDirectory: "ROOT/data_symlink",
		},
		{
			name:          "different directory",
			undoDirectory: "ROOT/undo",
			wantErr:       "innodb_undo_directory is ROOT/undo",
		},
		{
			name:     "mysqld is not running",
			queryErr: errors.New("connection refused"),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			filebackupstorage.FileBackupStorageRoot = root
			for _, dir := range []string{"data/vt_db", "innodb", "log", "undo"} {
				require.NoError(t, os.MkdirAll(path.Join(root, dir), 0o755))
			}
			require.NoError(t, os.Symlink(path.Join(root, "data"), path.Join(root, "data_symlink")))
			for _, file := range []string{"data/vt_db/t.ibd", "data/undo_001"} {
				require.NoError(t, os.WriteFile(path.Join(root, file), []byte(file), 0o644))
			}
			cnf := &Mycnf{
				DataDir:               path.Join(root, "data"),
				InnodbDataHomeDir:     path.Join(root, "innodb"),
				InnodbLogGroupHomeDir: path.Join(root, "log"),
				BinLogPath:            path.Join(root, "binlog"),
				RelayLogPath:          path.Join(root, "relaylog"),
				RelayLogIndexPath:     path.Join(root, "relaylogindex"),
				RelayLogInfoPath:      path.Join(root, "relayloginfo"),
			}
			mysqld := newBackupTestMysqld(t)
			mysqld.FetchSuperQueryCallback = func(query string) (*sqltypes.Result, error) {
				if query == undoFilesQuery {
					return sqltypes.MakeTestResult(sqltypes.MakeTestFields("FILE_NAME", "varchar"), "./undo_001"), nil
				}
				assert.Equal(t, undoDirectoryQuery, query)
				undoDirectory := strings.ReplaceAll(tc.undoDirectory, "ROOT", root)
				return sqltypes.MakeTestResult(sqltypes.MakeTestFields("dir", "varchar"), undoDirectory), tc.queryErr
			}
			ts, keyspace, shard := newBackupTestTopo(t)
			be := &BuiltinBackupEngine{}
			_, err := be.ExecuteBackup(t.Context(), BackupParams{
				Logger:               logutil.NewMemoryLogger(),
				Mysqld:               mysqld,
				Cnf:                  cnf,
				Stats:                backupstats.NoStats(),
				Concurrency:          1,
				HookExtraEnv:         map[string]string{},
				TopoServer:           ts,
				Keyspace:             keyspace,
				Shard:                shard,
				MysqlShutdownTimeout: time.Minute,
			}, filebackupstorage.NewBackupHandle(nil, "", "", false))
			require.NoError(t, err)

			existing := path.Join(root, "data", "vt_db", "existing.ibd")
			require.NoError(t, os.WriteFile(existing, []byte("existing"), 0o644))

			_, err = be.ExecuteRestore(t.Context(), RestoreParams{
				Logger:               logutil.NewMemoryLogger(),
				Mysqld:               mysqld,
				Cnf:                  cnf,
				Stats:                backupstats.NoStats(),
				Concurrency:          1,
				HookExtraEnv:         map[string]string{},
				MysqlShutdownTimeout: time.Minute,
			}, filebackupstorage.NewBackupHandle(nil, "", "", true))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, strings.ReplaceAll(tc.wantErr, "ROOT", root))
				assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
				assert.FileExists(t, existing)
				return
			}
			require.NoError(t, err)
			assert.NoFileExists(t, existing)
			assert.FileExists(t, path.Join(root, "data", "undo_001"))
		})
	}
}
