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
	"database/sql"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"unicode"

	"vitess.io/vitess/go/vt/external/golib/sqlutils"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vtorc/config"
)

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

// openSQLiteDB returns the cached single-connection SQLite pool for dataFile.
func openSQLiteDB(dataFile string) (*sql.DB, bool, error) {
	db, fromCache, err := sqlutils.GetSQLiteDB(sqliteDSN(dataFile))
	if db != nil {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
	}
	return db, fromCache, err
}

// sqliteDSN appends _pragma=temp_store(MEMORY) to a SQLite DSN unless
// temp_store is already set, keeping temporary tables and query sorters in
// memory across all pool connections.
func sqliteDSN(dataFile string) string {
	if dataFile == "" || dataFile[0] == '?' {
		return dataFile
	}
	if _, query, hasQuery := strings.Cut(dataFile, "?"); hasQuery {
		values, err := url.ParseQuery(query)
		if err != nil || hasTempStorePragma(values["_pragma"]) {
			return dataFile
		}
		if strings.HasSuffix(dataFile, "?") || strings.HasSuffix(dataFile, "&") {
			return dataFile + "_pragma=temp_store(MEMORY)"
		}
		return dataFile + "&_pragma=temp_store(MEMORY)"
	}
	return dataFile + "?_pragma=temp_store(MEMORY)"
}

// hasTempStorePragma reports whether any _pragma value sets temp_store.
func hasTempStorePragma(pragmas []string) bool {
	for _, pragma := range pragmas {
		trimmed := strings.ToLower(strings.TrimSpace(pragma))
		if after, ok := strings.CutPrefix(trimmed, "main."); ok {
			trimmed = strings.TrimLeftFunc(after, unicode.IsSpace)
		} else if after, ok := strings.CutPrefix(trimmed, "temp."); ok {
			trimmed = strings.TrimLeftFunc(after, unicode.IsSpace)
		}
		rest, ok := strings.CutPrefix(trimmed, "temp_store")
		if !ok {
			continue
		}
		rest = strings.TrimLeftFunc(rest, unicode.IsSpace)
		if len(rest) > 0 && (rest[0] == '(' || rest[0] == '=') {
			return true
		}
	}
	return false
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
