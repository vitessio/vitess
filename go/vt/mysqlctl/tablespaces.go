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
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"

	"vitess.io/vitess/go/mysql/sqlerror"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

const (
	// tablespacesQuery returns the InnoDB tablespaces that findFilesToBackup can miss. It leaves out the system tablespace,
	// the data dictionary, and tables in a database directory. FILE_TYPE is NULL if mysqld has not opened a tablespace.
	tablespacesQuery = "SELECT FILE_NAME, TABLESPACE_NAME, FILE_TYPE FROM information_schema.FILES" +
		" WHERE ENGINE = 'InnoDB' AND NOT FILE_TYPE <=> 'TEMPORARY' AND TABLESPACE_NAME NOT IN ('innodb_system', 'mysql')" +
		" AND (FILE_TYPE = 'UNDO LOG' OR FILE_NAME NOT LIKE './%/%')"

	// undoDirectoryQuery returns the directory of the default undo tablespaces.
	undoDirectoryQuery = "SELECT @@global.innodb_undo_directory"

	// firstUndoTablespace is the file name of the first default undo tablespace, which every mysqld has.
	firstUndoTablespace = "undo_001"
)

// findTablespacesToBackup returns the entries of the undo and general tablespaces in the data directory. It leaves out the
// ones in innodb_data_home_dir, because findFilesToBackup returns every file there.
//
// A table or general tablespace anywhere else is an error, because the backup would lose its data. If an undo tablespace
// is anywhere else, it logs a warning and leaves out all undo tablespaces, because mysqld can crash with only some of
// them. The result is empty if mysqld does not report tablespaces.
func findTablespacesToBackup(ctx context.Context, params BackupParams) ([]FileEntry, error) {
	qr, err := params.Mysqld.FetchSuperQuery(ctx, tablespacesQuery)
	if err != nil {
		return nil, vterrors.Wrap(err, "can't list InnoDB tablespaces")
	}
	var general, undo []FileEntry
	var undoOutside string
	for _, row := range qr.Rows {
		file, tablespace, isUndo := absUnderDataDir(params.Cnf, row[0].ToString()), row[1].ToString(), row[2].ToString() == "UNDO LOG"
		inDataDir := isSameDir(filepath.Dir(file), params.Cnf.DataDir)
		inInnodbDir := isSameDir(filepath.Dir(file), params.Cnf.InnodbDataHomeDir)
		fe := FileEntry{Base: backupData, Name: filepath.Base(file)}
		switch {
		case inDataDir && isUndo:
			undo = append(undo, fe)
		case inDataDir:
			general = append(general, fe)
		case !inInnodbDir && isUndo:
			undoOutside = file
		case !inInnodbDir:
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "can't back up tablespace %s: %s is not in the data directory", tablespace, file)
		}
	}
	if undoOutside != "" {
		params.Logger.Warn("Backing up without InnoDB undo tablespaces, because they are not in the data directory. Unfinished transactions will be restored as committed.", slog.String("file", undoOutside))
		undo = nil
	}
	fes := append(general, undo...)
	for _, fe := range fes {
		if _, err := os.Stat(filepath.Join(params.Cnf.DataDir, fe.Name)); err != nil {
			return nil, vterrors.Wrapf(err, "can't back up tablespace file %s", fe.Name)
		}
	}
	return fes, nil
}

// checkRestoreTarget returns an error if the given entries have undo tablespaces, and mysqld uses another directory for
// them than the data directory, because it would not start. It only logs a warning if mysqld is not running.
func checkRestoreTarget(ctx context.Context, params RestoreParams, fes []FileEntry) error {
	if !slices.ContainsFunc(fes, func(fe FileEntry) bool { return fe.Base == backupData && fe.Name == firstUndoTablespace }) {
		return nil
	}
	qr, err := params.Mysqld.FetchSuperQuery(ctx, undoDirectoryQuery)
	if sqlErr, ok := errors.AsType[*sqlerror.SQLError](err); ok && (sqlErr.Number() == sqlerror.CRConnectionError || sqlErr.Number() == sqlerror.CRConnHostError) {
		params.Logger.Warn("Restore: can't check innodb_undo_directory", slog.Any("error", err))
		return nil
	}
	if err != nil {
		return vterrors.Wrap(err, "can't check innodb_undo_directory, retry or stop mysqld to restore without this check")
	}
	if len(qr.Rows) != 1 {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "can't check innodb_undo_directory: got %d rows", len(qr.Rows))
	}
	undoDir := absUnderDataDir(params.Cnf, qr.Rows[0][0].ToString())
	if isSameDir(undoDir, params.Cnf.DataDir) {
		return nil
	}
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
		"can't restore undo tablespaces: innodb_undo_directory is %s, but this backup needs it to be the data directory, %s", undoDir, params.Cnf.DataDir)
}

// isSameDir returns whether both paths are the same existing directory. It follows symlinks.
func isSameDir(a, b string) bool {
	aInfo, aErr := os.Stat(a)
	bInfo, bErr := os.Stat(b)
	return aErr == nil && bErr == nil && os.SameFile(aInfo, bInfo)
}
