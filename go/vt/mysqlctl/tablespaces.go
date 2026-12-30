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
	"strings"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

const (
	// tablespacesQuery returns the file path and name of every persistent InnoDB tablespace that has a file.
	tablespacesQuery = "SELECT FILE_NAME, TABLESPACE_NAME FROM information_schema.FILES WHERE ENGINE = 'InnoDB' AND FILE_TYPE IN ('TABLESPACE', 'UNDO LOG')"

	// undoDirectoryQuery returns the directory of the default undo tablespaces.
	undoDirectoryQuery = "SELECT @@global.innodb_undo_directory"

	// systemTablespace is InnoDB's name for the system tablespace.
	systemTablespace = "innodb_system"
)

// dataLocation is a directory that a backup entry can describe files in.
type dataLocation struct {
	// dir is the directory without any symlinks.
	dir string

	// base is the FileEntry.Base of files in the directory.
	base string

	// prefix is the directory's path relative to base.
	prefix string
}

// findTablespacesToBackup returns the entry of every InnoDB tablespace that mysqld reports, or an error if one can't be
// backed up. One that is outside of the data directories is restored into the data directory, where InnoDB finds it by
// its ID, and a table's own tablespace is restored into its database's directory, as InnoDB requires. The result is empty if mysqld does not report tablespaces.
func findTablespacesToBackup(ctx context.Context, mysqld MysqlDaemon, cnf *Mycnf) ([]FileEntry, error) {
	qr, err := mysqld.FetchSuperQuery(ctx, tablespacesQuery)
	if err != nil {
		return nil, vterrors.Wrap(err, "can't list InnoDB tablespaces")
	}
	if len(qr.Rows) == 0 {
		return nil, nil
	}
	undoDir, err := fetchUndoDirectory(ctx, mysqld, cnf)
	if err != nil {
		return nil, err
	}
	locations, err := dataLocations(cnf)
	if err != nil {
		return nil, err
	}

	fes := make([]FileEntry, 0, len(qr.Rows))
	sources := make(map[string]string, len(qr.Rows))
	for _, row := range qr.Rows {
		reported, tablespace := row[0].ToString(), row[1].ToString()
		file, err := locateTablespace(cnf, undoDir, reported)
		if err != nil {
			return nil, vterrors.Wrapf(err, "can't back up tablespace %s", tablespace)
		}
		fe, ok := fileEntryFor(locations, file)
		if !ok {
			if tablespace == systemTablespace {
				return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "can't back up the system tablespace: %s is outside of the data directories", file)
			}
			fe = FileEntry{Base: backupData, Name: filepath.Base(file), sourcePath: file}
			if strings.Contains(tablespace, "/") {
				fe.Name = path.Join(filepath.Base(filepath.Dir(file)), fe.Name)
			}
		}
		key := path.Join(fe.Base, fe.Name)
		if other, ok := sources[key]; ok {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "can't back up both %s and %s: they would be restored to the same file", other, file)
		}
		sources[key] = file
		fes = append(fes, fe)
	}
	return fes, nil
}

// addTablespaces returns the given entries with all of the tablespaces. A tablespace replaces an entry that would be
// restored to the same file.
func addTablespaces(fes []FileEntry, tablespaces []FileEntry) []FileEntry {
	names := make(map[string]bool, len(tablespaces))
	for _, ts := range tablespaces {
		names[path.Join(ts.Base, ts.Name)] = true
	}
	fes = slices.DeleteFunc(fes, func(fe FileEntry) bool { return names[path.Join(fe.Base, fe.Name)] })
	return append(fes, tablespaces...)
}

// checkRestoreTarget returns an error if mysqld would not start with the given entries, because it uses tablespaces that
// a restore does not replace, or a different undo directory. It only logs a warning if mysqld can't be queried.
func checkRestoreTarget(ctx context.Context, params RestoreParams, fes []FileEntry) error {
	qr, err := params.Mysqld.FetchSuperQuery(ctx, tablespacesQuery)
	if err != nil {
		params.Logger.Warn("Restore: can't check for tablespaces outside of the data directories", slog.Any("error", err))
		return nil
	}
	locations, err := dataLocations(params.Cnf)
	if err != nil {
		params.Logger.Warn("Restore: can't check for tablespaces outside of the data directories", slog.Any("error", err))
		return nil
	}
	var outside []string
	for _, row := range qr.Rows {
		file := absUnderDataDir(params.Cnf, row[0].ToString())
		if _, ok := fileEntryFor(locations, file); !ok {
			outside = append(outside, file)
		}
	}
	if len(outside) > 0 {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"can't restore onto a tablet with InnoDB tablespaces outside of its data directories: move or drop %s", strings.Join(outside, ", "))
	}

	i := slices.IndexFunc(fes, func(fe FileEntry) bool { return path.Base(fe.Name) == "undo_001" })
	if i < 0 {
		return nil
	}
	undoFile, err := fes[i].fullPath(params.Cnf)
	if err != nil {
		return err
	}
	undoDir, err := fetchUndoDirectory(ctx, params.Mysqld, params.Cnf)
	if err != nil {
		params.Logger.Warn("Restore: can't check innodb_undo_directory", slog.Any("error", err))
		return nil
	}
	restoreDir := filepath.Dir(undoFile)
	if undoDir == restoreDir || resolveDir(undoDir) == resolveDir(restoreDir) {
		return nil
	}
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
		"the backup has undo tablespaces in %s, but innodb_undo_directory is %s: set it to the same location to restore this backup",
		restoreDir, undoDir)
}

// fetchUndoDirectory returns the absolute path of the directory that mysqld opens its default undo tablespaces from.
func fetchUndoDirectory(ctx context.Context, mysqld MysqlDaemon, cnf *Mycnf) (string, error) {
	qr, err := mysqld.FetchSuperQuery(ctx, undoDirectoryQuery)
	if err != nil {
		return "", vterrors.Wrap(err, "can't get innodb_undo_directory")
	}
	if len(qr.Rows) != 1 {
		return "", vterrors.Errorf(vtrpcpb.Code_INTERNAL, "can't get innodb_undo_directory: got %d rows", len(qr.Rows))
	}
	return absUnderDataDir(cnf, qr.Rows[0][0].ToString()), nil
}

// locateTablespace returns the absolute path of a tablespace file that mysqld reported. A relative path is relative to
// the data directory, or to the directory that the file was created in if mysqld has not restarted since.
func locateTablespace(cnf *Mycnf, undoDir, reported string) (string, error) {
	candidates := []string{reported}
	if !filepath.IsAbs(reported) {
		candidates = []string{
			filepath.Join(cnf.DataDir, reported),
			filepath.Join(cnf.InnodbDataHomeDir, reported),
			filepath.Join(undoDir, reported),
		}
	}
	var file string
	var info os.FileInfo
	for _, candidate := range candidates {
		fi, err := os.Stat(candidate)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return "", err
		}
		if info != nil && !os.SameFile(info, fi) {
			return "", vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "mysqld reports it as %s, which can be %s or %s: remove the unused file, or restart mysqld", reported, file, candidate)
		}
		if info == nil {
			file, info = candidate, fi
		}
	}
	if info == nil {
		return "", vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "can't find %s", strings.Join(candidates, " or "))
	}
	return file, nil
}

// dataLocations returns the directories that a backup restores files to, including symlinked database directories.
func dataLocations(cnf *Mycnf) ([]dataLocation, error) {
	entries, err := os.ReadDir(cnf.DataDir)
	if err != nil {
		return nil, err
	}
	var locations []dataLocation
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 {
			locations = append(locations, dataLocation{dir: resolveDir(filepath.Join(cnf.DataDir, entry.Name())), base: backupData, prefix: entry.Name()})
		}
	}
	return append(locations,
		dataLocation{dir: resolveDir(cnf.InnodbDataHomeDir), base: backupInnodbDataHomeDir},
		dataLocation{dir: resolveDir(cnf.InnodbLogGroupHomeDir), base: backupInnodbLogGroupHomeDir},
		dataLocation{dir: resolveDir(cnf.DataDir), base: backupData},
	), nil
}

// fileEntryFor returns the entry that restores the given file to its location, and whether there is one.
func fileEntryFor(locations []dataLocation, file string) (FileEntry, bool) {
	file = filepath.Join(resolveDir(filepath.Dir(file)), filepath.Base(file))
	for _, location := range locations {
		name, err := filepath.Rel(location.dir, file)
		if err == nil && name != "." && filepath.IsLocal(name) {
			return FileEntry{Base: location.base, Name: path.Join(location.prefix, name)}, true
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
