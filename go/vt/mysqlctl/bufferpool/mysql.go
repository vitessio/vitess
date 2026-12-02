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

package bufferpool

import (
	"context"
	"strconv"
	"time"

	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

const (
	dumpStatusQuery = "select variable_value from performance_schema.global_status " +
		"where variable_name = 'Innodb_buffer_pool_dump_status'"
	loadStatusQuery = "select variable_value from performance_schema.global_status " +
		"where variable_name = 'Innodb_buffer_pool_load_status'"
	dumpPctQuery        = "select @@global.innodb_buffer_pool_dump_pct"
	dumpAtShutdownQuery = "select @@global.innodb_buffer_pool_dump_at_shutdown"
	pathQuery           = "select @@global.innodb_data_home_dir, @@global.datadir, " +
		"@@global.innodb_buffer_pool_filename"
	poolPagesQuery = "select @@global.innodb_buffer_pool_size div @@global.innodb_page_size"

	// tablespacesPageRows is the most tablespaces one query reads:
	// FetchSuperQuery fails a result of more than 10,000 rows.
	tablespacesPageRows = 5000

	// restoreTimeout bounds the restore of dump_pct, which must run even when
	// the caller's context has ended.
	restoreTimeout = 30 * time.Second
	// sameSecondWait outlasts the one-second resolution of dump timestamps.
	sameSecondWait = time.Second
)

// tablespacesPagesMax bounds the pages of tablespaces that ReadTablespaces
// reads. Each full page starts past the IDs of the one before, and IDs are
// 32-bit, so a MySQL that orders the pages needs fewer. It is a variable so
// that tests can lower it.
var tablespacesPagesMax = 1 << 20

// DBA is the part of mysqlctl.MysqlDaemon that this package needs.
type DBA interface {
	ExecuteSuperQuery(ctx context.Context, query string) error
	FetchSuperQuery(ctx context.Context, query string) (*sqltypes.Result, error)
}

func setDumpPctQuery(pct uint64) string {
	return "set global innodb_buffer_pool_dump_pct = " + strconv.FormatUint(pct, 10)
}

// fetchRow runs query and returns its only row, which must have cols columns.
func fetchRow(ctx context.Context, db DBA, query string, cols int) ([]sqltypes.Value, error) {
	res, err := db.FetchSuperQuery(ctx, query)
	if err != nil {
		return nil, vterrors.Wrapf(err, "running %q", query)
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != cols {
		return nil, vterrors.VT13001("unexpected result shape for " + query)
	}
	return res.Rows[0], nil
}

// ReadPath returns the path of the buffer pool dump file on this MySQL.
func ReadPath(ctx context.Context, db DBA) (string, error) {
	row, err := fetchRow(ctx, db, pathQuery, 3)
	if err != nil {
		return "", err
	}
	return FilePath(row[0].ToString(), row[1].ToString(), row[2].ToString()), nil
}

// tablespacesQuery reads, in ID order, the page of tablespaces whose IDs are
// from on.
func tablespacesQuery(from uint64) string {
	return "select space, name from information_schema.innodb_tablespaces where space >= " +
		strconv.FormatUint(from, 10) + " order by space limit " +
		strconv.Itoa(tablespacesPageRows)
}

// ReadTablespaces returns the tablespace names by ID of this MySQL. It reads
// them in pages, since a single result could exceed the rows that
// FetchSuperQuery allows.
func ReadTablespaces(ctx context.Context, db DBA) (map[uint32]string, error) {
	spaces := make(map[uint32]string)
	// from is the smallest ID that the next page can hold.
	var from uint64
	for range tablespacesPagesMax {
		query := tablespacesQuery(from)
		res, err := db.FetchSuperQuery(ctx, query)
		if err != nil {
			return nil, vterrors.Wrapf(err, "running %q", query)
		}
		for _, row := range res.Rows {
			if len(row) != 2 {
				return nil, vterrors.VT13001("unexpected result shape for " + query)
			}
			id, err := strconv.ParseUint(row[0].ToString(), 10, 32)
			if err != nil {
				return nil, vterrors.Wrapf(err, "parsing tablespace ID %q", row[0].ToString())
			}
			// The order makes every page start past the one before.
			if id < from {
				return nil, vterrors.VT13001("tablespace ID " + row[0].ToString() +
					" is out of order in " + query)
			}
			spaces[uint32(id)] = row[1].ToString()
			from = id + 1
		}
		if len(res.Rows) < tablespacesPageRows {
			return spaces, nil
		}
	}
	return nil, vterrors.VT13001("more than " + strconv.Itoa(tablespacesPagesMax) +
		" pages of tablespaces")
}

// ReadPoolPages returns the number of pages the buffer pool holds when full.
func ReadPoolPages(ctx context.Context, db DBA) (uint64, error) {
	row, err := fetchRow(ctx, db, poolPagesQuery, 1)
	if err != nil {
		return 0, err
	}
	pages, err := strconv.ParseUint(row[0].ToString(), 10, 64)
	if err != nil {
		return 0, vterrors.Wrapf(err, "parsing buffer pool pages %q", row[0].ToString())
	}
	if pages == 0 {
		return 0, vterrors.VT13001("buffer pool has zero pages")
	}
	return pages, nil
}

// ReadDumpStatus returns the status of the latest buffer pool dump.
func ReadDumpStatus(ctx context.Context, db DBA) (Status, error) {
	row, err := fetchRow(ctx, db, dumpStatusQuery, 1)
	if err != nil {
		return Status{}, err
	}
	return ParseDumpStatus(row[0].ToString()), nil
}

// ReadLoadStatus returns the status of the latest buffer pool load.
func ReadLoadStatus(ctx context.Context, db DBA) (Status, error) {
	row, err := fetchRow(ctx, db, loadStatusQuery, 1)
	if err != nil {
		return Status{}, err
	}
	return ParseLoadStatus(row[0].ToString()), nil
}

// readDumpPct returns innodb_buffer_pool_dump_pct, which is from 1 to 100.
func readDumpPct(ctx context.Context, db DBA) (uint64, error) {
	row, err := fetchRow(ctx, db, dumpPctQuery, 1)
	if err != nil {
		return 0, err
	}
	pct, err := strconv.ParseUint(row[0].ToString(), 10, 64)
	if err != nil || pct < 1 || pct > 100 {
		return 0, vterrors.VT13001("innodb_buffer_pool_dump_pct is " + row[0].ToString())
	}
	return pct, nil
}

func setDumpAtShutdownQuery(on bool) string {
	if on {
		return "set global innodb_buffer_pool_dump_at_shutdown = on"
	}
	return "set global innodb_buffer_pool_dump_at_shutdown = off"
}

// readDumpAtShutdown returns innodb_buffer_pool_dump_at_shutdown.
func readDumpAtShutdown(ctx context.Context, db DBA) (bool, error) {
	row, err := fetchRow(ctx, db, dumpAtShutdownQuery, 1)
	if err != nil {
		return false, err
	}
	on, err := row[0].ToBool()
	if err != nil {
		return false, vterrors.Wrapf(err, "parsing innodb_buffer_pool_dump_at_shutdown %q",
			row[0].ToString())
	}
	return on, nil
}

// PrepareFullDumpAtShutdown makes the next shutdown of MySQL dump every page of
// the buffer pool: it sets dump_pct to 100 and dump_at_shutdown on. The undo sets
// both back to the values it read. On an error, the function has set back
// itself each variable that it tried to set, and returns no undo.
func PrepareFullDumpAtShutdown(
	ctx context.Context, db DBA,
) (undo func(ctx context.Context) error, err error) {
	pct, err := readDumpPct(ctx, db)
	if err != nil {
		return nil, err
	}
	atShutdown, err := readDumpAtShutdown(ctx, db)
	if err != nil {
		return nil, err
	}
	// Restoring is idempotent, so a set that fails after MySQL applied it is
	// undone too.
	if err := db.ExecuteSuperQuery(ctx, setDumpPctQuery(100)); err != nil {
		err = vterrors.Wrap(err, "setting innodb_buffer_pool_dump_pct to 100")
		restoreDumpPct(ctx, db, pct, &err)
		return nil, err
	}
	if err := db.ExecuteSuperQuery(ctx, setDumpAtShutdownQuery(true)); err != nil {
		err = vterrors.Wrap(err, "turning on innodb_buffer_pool_dump_at_shutdown")
		restoreVariable(ctx, db, setDumpAtShutdownQuery(atShutdown),
			"innodb_buffer_pool_dump_at_shutdown", &err)
		restoreDumpPct(ctx, db, pct, &err)
		return nil, err
	}
	undo = func(ctx context.Context) error {
		var errs []error
		err := db.ExecuteSuperQuery(ctx, setDumpPctQuery(pct))
		if err != nil {
			errs = append(errs,
				vterrors.Wrapf(err, "restoring innodb_buffer_pool_dump_pct to %d", pct))
		}
		err = db.ExecuteSuperQuery(ctx, setDumpAtShutdownQuery(atShutdown))
		if err != nil {
			errs = append(errs, vterrors.Wrap(err, "restoring innodb_buffer_pool_dump_at_shutdown"))
		}
		return vterrors.Aggregate(errs)
	}
	return undo, nil
}

// Dump writes every page of the buffer pool to the dump file, whatever
// innodb_buffer_pool_dump_pct is, and waits until MySQL is done. It sets
// dump_pct to 100 for the dump and restores it on every path.
func Dump(ctx context.Context, db DBA, poll time.Duration) (err error) {
	if poll <= 0 {
		return vterrors.VT13001("buffer pool dump poll interval must be positive")
	}
	pct, err := readDumpPct(ctx, db)
	if err != nil {
		return err
	}
	before, err := ReadDumpStatus(ctx, db)
	if err != nil {
		return err
	}
	if before.State == StateCompleted {
		// The status has one-second resolution, so a completion in the same
		// second as the earlier one would look the same.
		select {
		case <-time.After(sameSecondWait):
		case <-ctx.Done():
			return vterrors.Wrap(ctx.Err(), "waiting to start the buffer pool dump")
		}
	}
	// Restoring is idempotent, so register it before the set: a set that
	// fails after MySQL applied it must not leave dump_pct at 100.
	defer restoreDumpPct(ctx, db, pct, &err)
	if err = db.ExecuteSuperQuery(ctx, setDumpPctQuery(100)); err != nil {
		return vterrors.Wrap(err, "setting innodb_buffer_pool_dump_pct to 100")
	}
	err = db.ExecuteSuperQuery(ctx, "set global innodb_buffer_pool_dump_now = on")
	if err != nil {
		return vterrors.Wrap(err, "starting the buffer pool dump")
	}
	return waitForDump(ctx, db, before, poll)
}

// restoreDumpPct restores dump_pct on a context that outlives cancellation. A
// failure is joined to *errp, which is nil only when the dump succeeded.
func restoreDumpPct(ctx context.Context, db DBA, pct uint64, errp *error) {
	restoreVariable(ctx, db, setDumpPctQuery(pct),
		"innodb_buffer_pool_dump_pct to "+strconv.FormatUint(pct, 10), errp)
}

// restoreVariable runs set, which sets back the variable that what names, on
// a context that outlives cancellation. A failure is joined to *errp, which is
// nil only when the caller's work succeeded.
func restoreVariable(ctx context.Context, db DBA, set, what string, errp *error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreTimeout)
	defer cancel()
	if err := db.ExecuteSuperQuery(ctx, set); err != nil {
		if *errp == nil {
			*errp = vterrors.Wrapf(err, "restoring %s", what)
			return
		}
		*errp = vterrors.Wrapf(*errp, "restoring %s also failed: %v", what, err)
	}
}

// waitForDump polls until the dump status is a completion other than before,
// or a failure of this dump, or ctx ends. A failure with the same text as
// before, with no in-progress status seen since the trigger, is treated as the
// earlier dump's, so it is kept polling.
func waitForDump(ctx context.Context, db DBA, before Status, poll time.Duration) error {
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	last := before
	sawInProgress := false
	for {
		select {
		case <-ctx.Done():
			return vterrors.Wrapf(ctx.Err(),
				"waiting for the buffer pool dump, last status %q", last.Raw)
		case <-ticker.C:
		}
		status, err := ReadDumpStatus(ctx, db)
		if err != nil {
			return err
		}
		last = status
		switch {
		case status.State == StateInProgress:
			sawInProgress = true
		case status.State == StateCompleted && status.Raw != before.Raw:
			return nil
		case status.State == StateFailed && (sawInProgress || status.Raw != before.Raw):
			return vterrors.Errorf(vtrpcpb.Code_INTERNAL,
				"buffer pool dump failed: %s", status.Raw)
		}
	}
}
