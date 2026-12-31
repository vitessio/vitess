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
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/filebackupstorage"
)

// TestFindFullBackupFiles checks which files a full backup has for the tablespace locations that mysqld can report.
func TestFindFullBackupFiles(t *testing.T) {
	testCases := []struct {
		name string

		// files are created relative to the root directory.
		files []string

		// tablespaces are reported by mysqld. Each one is its path, name, and type, separated by pipes. ROOT stands for
		// the root directory.
		tablespaces []string

		// want has the entries in addition to the ones that every case has.
		want []string

		wantWarning string
		wantErr     string
	}{
		{
			name:        "data directory",
			files:       []string{"data/undo_001", "data/custom.ibu", "data/general.ibd"},
			tablespaces: []string{"./undo_001|undo_001|UNDO LOG", "./custom.ibu|custom|UNDO LOG", "./general.ibd|general|TABLESPACE"},
			want:        []string{"Data/undo_001", "Data/custom.ibu", "Data/general.ibd"},
		},
		{
			name:        "tablespace that mysqld has not opened",
			files:       []string{"data/general.ibd"},
			tablespaces: []string{"./general.ibd|general|null"},
			want:        []string{"Data/general.ibd"},
		},
		{
			name:        "symlink to the data directory",
			files:       []string{"data/undo_001"},
			tablespaces: []string{"ROOT/data_symlink/undo_001|undo_001|UNDO LOG"},
			want:        []string{"Data/undo_001"},
		},
		{
			name:        "InnoDB data directory",
			files:       []string{"innodb/undo_001", "innodb/general.ibd"},
			tablespaces: []string{"ROOT/innodb/undo_001|undo_001|UNDO LOG", "ROOT/innodb/general.ibd|general|TABLESPACE"},
			want:        []string{"InnoDBData/undo_001", "InnoDBData/general.ibd"},
		},
		{
			name:        "undo tablespace outside of the data directory",
			files:       []string{"data/undo_001", "data/general.ibd", "external/custom.ibu"},
			tablespaces: []string{"./undo_001|undo_001|UNDO LOG", "ROOT/external/custom.ibu|custom|UNDO LOG", "./general.ibd|general|TABLESPACE"},
			want:        []string{"Data/general.ibd"},
			wantWarning: "Backing up without InnoDB undo tablespaces",
		},
		{
			name:        "general tablespace outside of the data directory",
			files:       []string{"data_other/general.ibd"},
			tablespaces: []string{"ROOT/data_other/general.ibd|general|TABLESPACE"},
			wantErr:     "can't back up tablespace general: ROOT/data_other/general.ibd is not in the data directory",
		},
		{
			name:        "table in a subdirectory of the InnoDB data directory",
			files:       []string{"innodb/vt_db/t.ibd"},
			tablespaces: []string{"ROOT/innodb/vt_db/t.ibd|vt_db/t|TABLESPACE"},
			wantErr:     "can't back up tablespace vt_db/t: ROOT/innodb/vt_db/t.ibd is not in the data directory",
		},
		{
			name:        "missing file",
			tablespaces: []string{"./general.ibd|general|null"},
			wantErr:     "can't back up tablespace file general.ibd",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for _, file := range append([]string{"data/vt_db/t.ibd", "data/mysql.ibd", "innodb/ibdata1", "log/#innodb_redo/#ib_redo1"}, tc.files...) {
				require.NoError(t, os.MkdirAll(path.Dir(path.Join(root, file)), 0o755))
				require.NoError(t, os.WriteFile(path.Join(root, file), nil, 0o644))
			}
			require.NoError(t, os.Symlink(path.Join(root, "data"), path.Join(root, "data_symlink")))
			mysqld := newBackupTestMysqld(t)
			mysqld.FetchSuperQueryMap = map[string]*sqltypes.Result{tablespacesQuery: fakeTablespaces(root, tc.tablespaces...)}
			logger := logutil.NewMemoryLogger()
			params := BackupParams{
				Logger: logger,
				Mysqld: mysqld,
				Cnf: &Mycnf{
					DataDir:               path.Join(root, "data"),
					InnodbDataHomeDir:     path.Join(root, "innodb"),
					InnodbLogGroupHomeDir: path.Join(root, "log"),
				},
			}

			tablespaces, err := findTablespacesToBackup(t.Context(), params)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, strings.ReplaceAll(tc.wantErr, "ROOT", root))
				return
			}
			require.NoError(t, err)
			fes, err := findFullBackupFiles(params, tablespaces)
			require.NoError(t, err)

			got := make([]string, 0, len(fes))
			for _, fe := range fes {
				got = append(got, path.Join(fe.Base, fe.Name))
			}
			assert.ElementsMatch(t, append([]string{"Data/vt_db/t.ibd", "Data/mysql.ibd", "InnoDBData/ibdata1", "InnoDBLog/#innodb_redo/#ib_redo1"}, tc.want...), got)
			if tc.wantWarning == "" {
				assert.Empty(t, logger.String())
			}
			assert.Contains(t, logger.String(), tc.wantWarning)
		})
	}
}

// fakeTablespaces returns the result of tablespacesQuery for the given tablespaces. Each one is its path, name, and type,
// separated by pipes. ROOT stands for the given root directory.
func fakeTablespaces(root string, tablespaces ...string) *sqltypes.Result {
	rows := make([]string, 0, len(tablespaces))
	for _, tablespace := range tablespaces {
		rows = append(rows, strings.ReplaceAll(tablespace, "ROOT", root))
	}
	return sqltypes.MakeTestResult(sqltypes.MakeTestFields("FILE_NAME|TABLESPACE_NAME|FILE_TYPE", "varchar|varchar|varchar"), rows...)
}

// TestRestoreChecksTarget checks that a restore fails before it changes anything if mysqld would not start afterwards.
func TestRestoreChecksTarget(t *testing.T) {
	testCases := []struct {
		name string

		// tablespaces are reported by the source's mysqld, and undoDirectory by the target's. ROOT stands for the root
		// directory.
		tablespaces   []string
		undoDirectory string

		queryErr error
		wantErr  string
	}{
		{
			name:          "undo in the data directory",
			tablespaces:   []string{"./undo_001|undo_001|UNDO LOG"},
			undoDirectory: "./",
		},
		{
			name:          "symlink to the data directory",
			tablespaces:   []string{"./undo_001|undo_001|UNDO LOG"},
			undoDirectory: "ROOT/data_symlink",
		},
		{
			name:          "undo outside of the data directory",
			tablespaces:   []string{"./undo_001|undo_001|UNDO LOG"},
			undoDirectory: "ROOT/external",
			wantErr:       "innodb_undo_directory is ROOT/external",
		},
		{
			name:          "undo outside of the data directory and a backup without undo",
			undoDirectory: "ROOT/external",
		},
		{
			name:        "mysqld is not running",
			tablespaces: []string{"./undo_001|undo_001|UNDO LOG"},
			queryErr:    sqlerror.NewSQLError(sqlerror.CRConnectionError, sqlerror.SSUnknownSQLState, "connection refused"),
		},
		{
			name:        "failed query while mysqld is running",
			tablespaces: []string{"./undo_001|undo_001|UNDO LOG"},
			queryErr:    sqlerror.NewSQLError(sqlerror.ERConCount, sqlerror.SSUnknownSQLState, "too many connections"),
			wantErr:     "too many connections",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			filebackupstorage.FileBackupStorageRoot = root
			for _, dir := range []string{"data/vt_db", "innodb", "log", "external"} {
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
			mysqld.FetchSuperQueryMap = map[string]*sqltypes.Result{tablespacesQuery: fakeTablespaces(root, tc.tablespaces...)}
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
			mysqld.FetchSuperQueryCallback = func(string) (*sqltypes.Result, error) {
				return sqltypes.MakeTestResult(sqltypes.MakeTestFields("innodb_undo_directory", "varchar"), strings.ReplaceAll(tc.undoDirectory, "ROOT", root)), tc.queryErr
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
				assert.FileExists(t, existing)
				assert.False(t, RestoreWasInterrupted(cnf))
				return
			}
			require.NoError(t, err)
			assert.NoFileExists(t, existing)
			if len(tc.tablespaces) > 0 {
				assert.FileExists(t, path.Join(root, "data", "undo_001"))
			}
		})
	}
}
