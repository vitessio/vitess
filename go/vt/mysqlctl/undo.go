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
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

const (
	// undoFilesQuery returns the file path of every InnoDB undo tablespace.
	undoFilesQuery = "SELECT FILE_NAME FROM information_schema.FILES WHERE FILE_TYPE = 'UNDO LOG'"

	// undoDirectoryQuery returns the directory of the default undo tablespaces.
	undoDirectoryQuery = "SELECT @@global.innodb_undo_directory"
)

// fetchUndoFiles returns the paths of all InnoDB undo tablespace files that mysqld reports. Relative paths are
// relative to the data directory. The result is empty if mysqld does not report undo tablespaces.
func fetchUndoFiles(ctx context.Context, mysqld MysqlDaemon) ([]string, error) {
	qr, err := mysqld.FetchSuperQuery(ctx, undoFilesQuery)
	if err != nil {
		return nil, vterrors.Wrap(err, "can't get undo tablespace files")
	}
	undoFiles := make([]string, 0, len(qr.Rows))
	for _, row := range qr.Rows {
		undoFiles = append(undoFiles, row[0].ToString())
	}
	return undoFiles, nil
}

// addUndoFiles returns the given entries with all of the undo files, or with none of them and the paths of the ones
// that can't be restored. With only some of them, mysqld can crash if a table has an index on a virtual column.
func addUndoFiles(fes []FileEntry, cnf *Mycnf, undoFiles []string) (result []FileEntry, unsupported []string, err error) {
	infos := make([]os.FileInfo, len(fes))
	for i := range fes {
		fullPath, err := fes[i].fullPath(cnf)
		if err != nil {
			return nil, nil, err
		}
		if infos[i], err = os.Stat(fullPath); err != nil {
			return nil, nil, err
		}
	}

	var undoInfos []os.FileInfo
	var missing []FileEntry
	for _, undoFile := range undoFiles {
		undoFile = absUnderDataDir(cnf, undoFile)
		info, statErr := os.Stat(undoFile)
		if statErr == nil && slices.ContainsFunc(infos, func(fi os.FileInfo) bool { return os.SameFile(fi, info) }) {
			undoInfos = append(undoInfos, info)
			continue
		}
		fe, ok := fileEntryFor(cnf, undoFile)
		if !ok {
			unsupported = append(unsupported, undoFile)
			continue
		}
		if statErr != nil {
			return nil, nil, statErr
		}
		missing = append(missing, fe)
	}
	if len(unsupported) == 0 {
		return append(slices.Clip(fes), missing...), nil, nil
	}

	for i, fe := range fes {
		if !slices.ContainsFunc(undoInfos, func(fi os.FileInfo) bool { return os.SameFile(fi, infos[i]) }) {
			result = append(result, fe)
		}
	}
	return result, unsupported, nil
}

// checkUndoDirectory returns an error if the undo tablespaces in the given entries would be restored to a different
// directory than the one that mysqld uses. It does nothing if mysqld can't be queried.
func checkUndoDirectory(ctx context.Context, params RestoreParams, fes []FileEntry) error {
	i := slices.IndexFunc(fes, func(fe FileEntry) bool { return path.Base(fe.Name) == "undo_001" })
	if i < 0 {
		return nil
	}
	undoFile, err := fes[i].fullPath(params.Cnf)
	if err != nil {
		return err
	}
	qr, err := params.Mysqld.FetchSuperQuery(ctx, undoDirectoryQuery)
	if err != nil || len(qr.Rows) == 0 {
		params.Logger.Warn("Restore: can't check innodb_undo_directory", slog.Any("error", err))
		return nil
	}
	restoreDir := filepath.Dir(undoFile)
	undoDir := absUnderDataDir(params.Cnf, qr.Rows[0][0].ToString())
	if undoDir == restoreDir || resolveDir(undoDir) == resolveDir(restoreDir) {
		return nil
	}
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
		"the backup has undo tablespaces in %s, but innodb_undo_directory is %s: set it to the same location to restore this backup",
		restoreDir, undoDir)
}

// fileEntryFor returns the entry that restores the given file to its location, and whether there is one.
func fileEntryFor(cnf *Mycnf, file string) (FileEntry, bool) {
	file = filepath.Join(resolveDir(filepath.Dir(file)), filepath.Base(file))
	for _, root := range []struct{ base, dir string }{
		{backupInnodbDataHomeDir, cnf.InnodbDataHomeDir},
		{backupInnodbLogGroupHomeDir, cnf.InnodbLogGroupHomeDir},
		{backupData, cnf.DataDir},
	} {
		name, err := filepath.Rel(resolveDir(root.dir), file)
		if err == nil && filepath.IsLocal(name) {
			return FileEntry{Base: root.base, Name: name}, true
		}
	}
	return FileEntry{}, false
}

// resolveDir returns the given directory without any symlinks, or as it is if it can't be resolved.
func resolveDir(dir string) string {
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return dir
	}
	return resolved
}
