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
	"path/filepath"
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

// TestFindFullBackupFiles checks which files a full backup reads, and where they are restored to, for the tablespace
// locations that mysqld can report.
func TestFindFullBackupFiles(t *testing.T) {
	testCases := []struct {
		name string

		// files are created relative to the root directory.
		files []string

		// undoDirectory and tablespaces are reported by mysqld, with ROOT standing for the root directory. A tablespace is
		// its path and its name, separated by a pipe.
		undoDirectory string
		tablespaces   []string

		// want has the location that each file is restored to, in addition to the ones that every case has.
		want    map[string]string
		wantErr string
	}{
		{
			name:          "tablespaces in the data directory",
			files:         []string{"data/undo_001", "data/custom.ibu", "data/general.ibd"},
			undoDirectory: "./",
			tablespaces:   []string{"./undo_001|innodb_undo_001", "./custom.ibu|custom", "./general.ibd|general"},
			want: map[string]string{
				"data/undo_001":    "Data/undo_001",
				"data/custom.ibu":  "Data/custom.ibu",
				"data/general.ibd": "Data/general.ibd",
			},
		},
		{
			name:          "tablespaces outside of the data directories",
			files:         []string{"external/undo_001", "external/custom.ibu", "data_other/general.ibd", "external/vt_db/dd.ibd"},
			undoDirectory: "ROOT/external",
			tablespaces: []string{
				"ROOT/external/undo_001|innodb_undo_001",
				"./custom.ibu|custom",
				"ROOT/data_other/general.ibd|general",
				"ROOT/external/vt_db/dd.ibd|vt_db/dd",
			},
			want: map[string]string{
				"external/undo_001":      "Data/undo_001",
				"external/custom.ibu":    "Data/custom.ibu",
				"data_other/general.ibd": "Data/general.ibd",
				"external/vt_db/dd.ibd":  "Data/vt_db/dd.ibd",
			},
		},
		{
			name:          "symlinked data directory",
			files:         []string{"data/undo_001"},
			undoDirectory: "ROOT/data_symlink",
			tablespaces:   []string{"ROOT/data_symlink/undo_001|innodb_undo_001"},
			want:          map[string]string{"data/undo_001": "Data/undo_001"},
		},
		{
			name:          "InnoDB directories",
			files:         []string{"innodb/undo_001", "log/undo_002"},
			undoDirectory: "ROOT/innodb",
			tablespaces:   []string{"ROOT/innodb/undo_001|innodb_undo_001", "ROOT/log/undo_002|innodb_undo_002"},
			want: map[string]string{
				"innodb/undo_001": "InnoDBData/undo_001",
				"log/undo_002":    "InnoDBLog/undo_002",
			},
		},
		{
			name:          "symlinked database directory that mysqld reports by its target",
			files:         []string{"link_target/t.ibd"},
			undoDirectory: "./",
			tablespaces:   []string{"ROOT/link_target/t.ibd|vt_link/t"},
			want:          map[string]string{"data/vt_link/t.ibd": "Data/vt_link/t.ibd"},
		},
		{
			name:          "symlinked tablespace file",
			files:         []string{"external/linked.ibu"},
			undoDirectory: "./",
			tablespaces:   []string{"./linked.ibu|linked"},
			want:          map[string]string{"data/linked.ibu": "Data/linked.ibu"},
		},
		{
			name:          "unused file where a tablespace is restored to",
			files:         []string{"data/vt_db/dd.ibd", "external/vt_db/dd.ibd"},
			undoDirectory: "./",
			tablespaces:   []string{"ROOT/external/vt_db/dd.ibd|vt_db/dd"},
			want:          map[string]string{"external/vt_db/dd.ibd": "Data/vt_db/dd.ibd"},
		},
		{
			name:          "two tablespaces that would be restored to the same file",
			files:         []string{"data/general.ibd", "external/general.ibd"},
			undoDirectory: "./",
			tablespaces:   []string{"./general.ibd|a", "ROOT/external/general.ibd|b"},
			wantErr:       "they would be restored to the same file",
		},
		{
			name:          "relative path that matches two files",
			files:         []string{"data/custom.ibu", "external/custom.ibu"},
			undoDirectory: "ROOT/external",
			tablespaces:   []string{"./custom.ibu|custom"},
			wantErr:       "remove the unused file, or restart mysqld",
		},
		{
			name:          "directory that only mysqld can see",
			undoDirectory: "/not-mounted",
			tablespaces:   []string{"/not-mounted/undo_001|innodb_undo_001"},
			wantErr:       "can't find /not-mounted/undo_001",
		},
		{
			name:          "system tablespace outside of the data directories",
			files:         []string{"external/ibdata2"},
			undoDirectory: "./",
			tablespaces:   []string{"ROOT/external/ibdata2|innodb_system"},
			wantErr:       "can't back up the system tablespace",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for _, dir := range []string{"data/vt_db", "data_other", "innodb", "log/#innodb_redo", "external/vt_db", "link_target"} {
				require.NoError(t, os.MkdirAll(path.Join(root, dir), 0o755))
			}
			require.NoError(t, os.Symlink(path.Join(root, "data"), path.Join(root, "data_symlink")))
			require.NoError(t, os.Symlink(path.Join(root, "link_target"), path.Join(root, "data", "vt_link")))
			require.NoError(t, os.Symlink(path.Join(root, "external", "linked.ibu"), path.Join(root, "data", "linked.ibu")))
			for _, file := range append([]string{"data/vt_db/t.ibd", "innodb/ibdata1", "log/#innodb_redo/#ib_redo1"}, tc.files...) {
				require.NoError(t, os.WriteFile(path.Join(root, file), nil, 0o644))
			}
			cnf := &Mycnf{
				DataDir:               path.Join(root, "data"),
				InnodbDataHomeDir:     path.Join(root, "innodb"),
				InnodbLogGroupHomeDir: path.Join(root, "log"),
			}
			mysqld := newBackupTestMysqld(t)
			mysqld.FetchSuperQueryCallback = fakeTablespaces(t, root, tc.undoDirectory, tc.tablespaces)

			tablespaces, err := findTablespacesToBackup(t.Context(), mysqld, cnf)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			fes, err := findFullBackupFiles(BackupParams{Cnf: cnf}, tablespaces)
			require.NoError(t, err)

			got := map[string]string{}
			for _, fe := range fes {
				source, err := fe.fullPath(cnf)
				require.NoError(t, err)
				source, err = filepath.Rel(root, source)
				require.NoError(t, err)
				got[source] = path.Join(fe.Base, fe.Name)
			}
			tc.want["data/vt_db/t.ibd"] = "Data/vt_db/t.ibd"
			tc.want["innodb/ibdata1"] = "InnoDBData/ibdata1"
			tc.want["log/#innodb_redo/#ib_redo1"] = "InnoDBLog/#innodb_redo/#ib_redo1"
			assert.Equal(t, tc.want, got)
			assert.Len(t, fes, len(tc.want), "a file must not be backed up twice")
		})
	}
}

// fakeTablespaces returns a FetchSuperQueryCallback for a mysqld with the given undo directory and tablespaces. Each
// tablespace is its path and its name, separated by a pipe. ROOT stands for the given root directory.
func fakeTablespaces(t *testing.T, root, undoDirectory string, tablespaces []string) func(string) (*sqltypes.Result, error) {
	return func(query string) (*sqltypes.Result, error) {
		if query == undoDirectoryQuery {
			return sqltypes.MakeTestResult(sqltypes.MakeTestFields("innodb_undo_directory", "varchar"), strings.ReplaceAll(undoDirectory, "ROOT", root)), nil
		}
		assert.Equal(t, tablespacesQuery, query)
		rows := make([]string, 0, len(tablespaces))
		for _, tablespace := range tablespaces {
			rows = append(rows, strings.ReplaceAll(tablespace, "ROOT", root))
		}
		return sqltypes.MakeTestResult(sqltypes.MakeTestFields("FILE_NAME|TABLESPACE_NAME", "varchar|varchar"), rows...), nil
	}
}

// TestRestoreChecksTarget checks that a restore fails before it changes anything if mysqld would not start afterwards.
func TestRestoreChecksTarget(t *testing.T) {
	testCases := []struct {
		name string

		// undoDirectory and tablespaces are reported by the target's mysqld, with ROOT standing for the root directory.
		undoDirectory string
		tablespaces   []string

		queryErr error
		wantErr  string
	}{
		{
			name:          "same layout as the backup",
			undoDirectory: "./",
			tablespaces:   []string{"./undo_001|innodb_undo_001"},
		},
		{
			name:          "symlink to the data directory",
			undoDirectory: "ROOT/data_symlink",
			tablespaces:   []string{"ROOT/data_symlink/undo_001|innodb_undo_001"},
		},
		{
			name:          "tablespace whose file is missing",
			undoDirectory: "./",
			tablespaces:   []string{"./undo_001|innodb_undo_001", "./vt_db/missing.ibd|vt_db/missing"},
		},
		{
			name:          "undo directory outside of the data directories",
			undoDirectory: "ROOT/external",
			tablespaces:   []string{"ROOT/external/undo_001|innodb_undo_001"},
			wantErr:       "move or drop ROOT/external/undo_001",
		},
		{
			name:          "table outside of the data directories",
			undoDirectory: "./",
			tablespaces:   []string{"./undo_001|innodb_undo_001", "ROOT/external/vt_db/dd.ibd|vt_db/dd"},
			wantErr:       "move or drop ROOT/external/vt_db/dd.ibd",
		},
		{
			name:          "different undo directory in the data directory",
			undoDirectory: "./undo",
			tablespaces:   []string{"./undo/undo_001|innodb_undo_001"},
			wantErr:       "innodb_undo_directory is ROOT/data/undo",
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
			for _, dir := range []string{"data/vt_db", "data/undo", "innodb", "log", "external/vt_db"} {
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
			mysqld.FetchSuperQueryCallback = fakeTablespaces(t, root, "./", []string{"./undo_001|innodb_undo_001"})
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
			mysqld.FetchSuperQueryCallback = fakeTablespaces(t, root, tc.undoDirectory, tc.tablespaces)
			if tc.queryErr != nil {
				mysqld.FetchSuperQueryCallback = func(string) (*sqltypes.Result, error) { return nil, tc.queryErr }
			}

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
				assert.False(t, RestoreWasInterrupted(cnf))
				return
			}
			require.NoError(t, err)
			assert.NoFileExists(t, existing)
			assert.FileExists(t, path.Join(root, "data", "undo_001"))
		})
	}
}
