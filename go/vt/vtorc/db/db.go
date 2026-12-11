/*
   Copyright 2014 Outbrain Inc.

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

package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"log/slog"
	"os"

	"modernc.org/sqlite"

	"vitess.io/vitess/go/vt/external/golib/sqlutils"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vtorc/config"
)

// vtorcSQLiteDriverName is the database/sql driver registered for VTOrc's
// SQLite connections with an in-memory temporary storage default.
const vtorcSQLiteDriverName = "vtorc-sqlite"

func init() {
	drv := &sqlite.Driver{}
	drv.RegisterConnectionHook(setDefaultTempStoreMemory)
	sql.Register(vtorcSQLiteDriverName, drv)
}

var Db DB = (*vtorcDB)(nil)

type DB interface {
	QueryVTOrc(query string, argsArray []any, onRow func(sqlutils.RowMap) error) error
}

type vtorcDB struct{}

var _ DB = (*vtorcDB)(nil)

func (m *vtorcDB) QueryVTOrc(query string, argsArray []any, onRow func(sqlutils.RowMap) error) error {
	return QueryVTOrc(query, argsArray, onRow)
}

// OpenTopology returns the DB instance for the vtorc backed database
func OpenVTOrc() (db *sql.DB, err error) {
	db, _, err = OpenVTOrcWithCache()
	return db, err
}

// OpenVTOrcWithCache returns the DB instance and whether it came from cache.
func OpenVTOrcWithCache() (db *sql.DB, fromCache bool, err error) {
	dataFile := config.GetSQLiteDataFile()
	db, fromCache, err = openSQLiteDB(dataFile)
	if err == nil && !fromCache {
		log.Info("Connected to vtorc backend: sqlite", slog.String("path", dataFile))
		if err := initVTOrcDB(db); err != nil {
			log.Error("Cannot initiate vtorc", slog.Any("error", err))
			os.Exit(1)
		}
	}
	return db, fromCache, err
}

// setDefaultTempStoreMemory sets PRAGMA temp_store = MEMORY when the DSN has
// not already configured a non-default temp_store value.
func setDefaultTempStoreMemory(conn sqlite.ExecQuerierContext, _ string) error {
	rows, err := conn.QueryContext(context.Background(), "PRAGMA temp_store", nil)
	if err != nil {
		return err
	}
	var vals [1]driver.Value
	err = rows.Next(vals[:])
	closeErr := rows.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if tempStore, ok := vals[0].(int64); ok && tempStore == 0 {
		_, err = conn.ExecContext(context.Background(), "PRAGMA temp_store = MEMORY", nil)
		return err
	}
	return nil
}

// openSQLiteDB returns the cached single-connection SQLite pool for dataFile.
func openSQLiteDB(dataFile string) (*sql.DB, bool, error) {
	db, fromCache, err := sqlutils.GetSQLiteDBWithDriver(vtorcSQLiteDriverName, dataFile)
	if db != nil {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
	}
	return db, fromCache, err
}

// registerVTOrcDeployment updates the vtorc_db_deployments table upon successful deployment
func registerVTOrcDeployment(db *sql.DB) error {
	query := `REPLACE INTO vtorc_db_deployments (
		deployed_version,
		deployed_timestamp
	) VALUES (
		?,
		DATETIME('now')
	)`
	if _, err := execInternal(db, query, ""); err != nil {
		log.Error("Unable to write to vtorc_db_deployments", slog.Any("error", err))
		os.Exit(1)
	}
	return nil
}

// deployStatements will issue given sql queries that are not already known to be deployed.
// This iterates both lists (to-run and already-deployed) and also verifies no contradictions.
func deployStatements(db *sql.DB, queries []string) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	for _, query := range queries {
		if _, err := tx.Exec(query); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ClearVTOrcDatabase is used to clear the VTOrc database. This function is meant to be used by tests to clear the
// database to get a clean slate without starting a new one.
func ClearVTOrcDatabase() {
	db, _, _ := openSQLiteDB(config.GetSQLiteDataFile())
	if db != nil {
		if err := initVTOrcDB(db); err != nil {
			log.Error("Cannot re-initiate vtorc", slog.Any("error", err))
			os.Exit(1)
		}
	}
}

// initVTOrcDB attempts to create/upgrade the vtorc backend database. It is created once in the
// application's lifetime.
func initVTOrcDB(db *sql.DB) error {
	log.Info("Initializing vtorc")
	log.Info("Migrating database schema")
	if err := deployStatements(db, vtorcBackend); err != nil {
		return err
	}
	if err := registerVTOrcDeployment(db); err != nil {
		return err
	}
	if _, err := execInternal(db, `PRAGMA journal_mode = WAL`); err != nil {
		return err
	}
	if _, err := execInternal(db, `PRAGMA synchronous = NORMAL`); err != nil {
		return err
	}
	return nil
}

// execInternal
func execInternal(db *sql.DB, query string, args ...any) (sql.Result, error) {
	return sqlutils.ExecNoPrepare(db, query, args...)
}

// ExecVTOrc will execute given query on the vtorc backend database.
func ExecVTOrc(query string, args ...any) (sql.Result, error) {
	db, err := OpenVTOrc()
	if err != nil {
		return nil, err
	}
	return execInternal(db, query, args...)
}

// QueryVTOrcRowsMap
func QueryVTOrcRowsMap(query string, onRow func(sqlutils.RowMap) error) error {
	db, err := OpenVTOrc()
	if err != nil {
		return err
	}

	return sqlutils.QueryRowsMap(db, query, onRow)
}

// QueryVTOrc
func QueryVTOrc(query string, argsArray []any, onRow func(sqlutils.RowMap) error) error {
	db, err := OpenVTOrc()
	if err != nil {
		return err
	}

	if err = sqlutils.QueryRowsMap(db, query, onRow, argsArray...); err != nil {
		log.Warn("Failed to query vtorc backend", slog.Any("error", err))
	}

	return err
}
