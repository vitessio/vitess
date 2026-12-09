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

package db

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/external/golib/sqlutils"
	"vitess.io/vitess/go/vt/vtorc/config"
)

// TestOpenVTOrcTempStoreMemory checks that OpenVTOrc sets temp_store = MEMORY
// and sorts past SQLite's 2 MiB cache without spilling to disk.
func TestOpenVTOrcTempStoreMemory(t *testing.T) {
	ctx := t.Context()

	orcDB, err := OpenVTOrc()
	require.NoError(t, err)

	var tempStore int
	err = orcDB.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&tempStore)
	require.NoError(t, err)
	assert.Equal(t, 2, tempStore, "expected PRAGMA temp_store to be MEMORY (2)")

	tmpDir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	escapedTmpDir := strings.ReplaceAll(tmpDir, "'", "''")
	_, err = orcDB.ExecContext(ctx, fmt.Sprintf("PRAGMA temp_store_directory = '%s'", escapedTmpDir))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := orcDB.Exec("PRAGMA temp_store_directory = ''")
		require.NoError(t, err)
	})

	past := time.Unix(1_000_000_000, 0).UTC()
	if runtime.GOOS != "linux" {
		require.NoError(t, os.Chtimes(tmpDir, past, past))
	}

	const rowCount = 10000
	rows, err := orcDB.QueryContext(ctx, `
		WITH RECURSIVE cnt(x) AS (
			SELECT 1
			UNION ALL
			SELECT x + 1 FROM cnt WHERE x < ?
		)
		SELECT x, hex(zeroblob(250)) || printf('%010d', x) AS pad
		FROM cnt
		ORDER BY pad DESC
	`, rowCount)
	require.NoError(t, err)
	defer rows.Close()

	seen := 0
	var prev string
	for rows.Next() {
		var x int
		var pad string
		require.NoError(t, rows.Scan(&x, &pad))
		if seen == 0 && runtime.GOOS == "linux" {
			assert.Empty(t, openFDsInDir(t, tmpDir), "expected no temporary spill file descriptors in %s", tmpDir)
		}
		if seen > 0 {
			require.Greater(t, prev, pad)
		}
		prev = pad
		seen++
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	assert.Equal(t, rowCount, seen)

	if runtime.GOOS != "linux" {
		info, err := os.Stat(tmpDir)
		require.NoError(t, err)
		assert.Equal(t, past, info.ModTime().UTC(),
			"expected temp directory mtime to remain unchanged (no spill files created)")
	}
}

// openFDsInDir returns open file descriptor targets under dir.
func openFDsInDir(t *testing.T, dir string) []string {
	t.Helper()

	entries, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)

	prefix := dir + string(os.PathSeparator)
	var matches []string
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil {
			continue
		}
		if target == dir || strings.HasPrefix(target, prefix) {
			matches = append(matches, target)
		}
	}
	return matches
}

// setTestSQLiteDataFile overrides the configured SQLite data file for a test
// and restores the previous value on cleanup.
func setTestSQLiteDataFile(t *testing.T, dataFile string) {
	t.Helper()

	prev := config.GetSQLiteDataFile()
	config.SetSQLiteDataFile(dataFile)
	t.Cleanup(func() {
		config.SetSQLiteDataFile(prev)
	})
}

// TestSQLiteTempStoreSurvivesConnectionReopen checks that temp_store = MEMORY
// persists across connection reopens through OpenVTOrcWithCache, that explicit
// FILE overrides in any SQLite pragma spelling are preserved, and that the
// VTOrc driver hook does not affect the default sqlite driver.
func TestSQLiteTempStoreSurvivesConnectionReopen(t *testing.T) {
	ctx := t.Context()

	cases := []struct {
		name      string
		query     string
		wantStore int
	}{
		{
			name:      "default MEMORY survives reopen",
			wantStore: 2,
		},
		{
			name:      "explicit DEFAULT resolves to MEMORY",
			query:     "?_pragma=temp_store(DEFAULT)",
			wantStore: 2,
		},
		{
			name:      "explicit FILE override survives reopen",
			query:     "?_pragma=temp_store(FILE)",
			wantStore: 1,
		},
		{
			name:      "double-quoted FILE override survives reopen",
			query:     `?_pragma="temp_store"(FILE)`,
			wantStore: 1,
		},
		{
			name:      "bracket-quoted FILE override survives reopen",
			query:     "?_pragma=[temp_store](FILE)",
			wantStore: 1,
		},
		{
			name:      "comment-prefixed FILE override survives reopen",
			query:     "?_pragma=/*c*/temp_store(FILE)",
			wantStore: 1,
		},
		{
			name:      "schema-qualified numeric FILE override survives reopen",
			query:     "?_pragma=main.temp_store=1",
			wantStore: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setTestSQLiteDataFile(t, filepath.Join(t.TempDir(), "vtorc.db")+tc.query)
			orcDB, fromCache, err := OpenVTOrcWithCache()
			require.NoError(t, err)
			require.False(t, fromCache)
			t.Cleanup(func() {
				require.NoError(t, orcDB.Close())
			})

			var tempStore int
			require.NoError(t, orcDB.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&tempStore))
			assert.Equal(t, tc.wantStore, tempStore)

			orcDB.SetMaxIdleConns(0)
			require.GreaterOrEqual(t, orcDB.Stats().MaxIdleClosed, int64(1))
			orcDB.SetMaxIdleConns(1)

			tempStore = -1
			require.NoError(t, orcDB.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&tempStore))
			assert.Equal(t, tc.wantStore, tempStore, "expected PRAGMA temp_store = %d on reopened connection", tc.wantStore)
		})
	}

	t.Run("default sqlite driver stays isolated from VTOrc hook", func(t *testing.T) {
		dsn := filepath.Join(t.TempDir(), "shared.db")
		setTestSQLiteDataFile(t, dsn)

		orcDB, fromCache, err := OpenVTOrcWithCache()
		require.NoError(t, err)
		require.False(t, fromCache)
		t.Cleanup(func() {
			require.NoError(t, orcDB.Close())
		})

		defaultDB, defaultFromCache, err := sqlutils.GetSQLiteDB(dsn)
		require.NoError(t, err)
		require.False(t, defaultFromCache)
		require.NotSame(t, orcDB, defaultDB)
		t.Cleanup(func() {
			require.NoError(t, defaultDB.Close())
		})

		var orcTempStore, defaultTempStore int
		require.NoError(t, orcDB.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&orcTempStore))
		require.NoError(t, defaultDB.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&defaultTempStore))
		assert.Equal(t, 2, orcTempStore)
		assert.Equal(t, 0, defaultTempStore)
	})
}

// TestClearVTOrcDatabase checks that ClearVTOrcDatabase reuses the same cached
// pool as OpenVTOrcWithCache and initializes pool limits and pragmas.
func TestClearVTOrcDatabase(t *testing.T) {
	ctx := t.Context()

	t.Run("clears the same pool opened by OpenVTOrcWithCache", func(t *testing.T) {
		setTestSQLiteDataFile(t, fmt.Sprintf("file:%s?mode=memory", filepath.Join(t.TempDir(), "vtorc-mem.db")))
		orcDB, fromCache, err := OpenVTOrcWithCache()
		require.NoError(t, err)
		require.False(t, fromCache)
		t.Cleanup(func() {
			require.NoError(t, orcDB.Close())
		})

		_, err = orcDB.ExecContext(ctx,
			`INSERT INTO vitess_keyspace (keyspace, keyspace_type, durability_policy, disable_emergency_reparent) VALUES ('ks', 0, 'none', 0)`)
		require.NoError(t, err)

		ClearVTOrcDatabase()

		var count int
		require.NoError(t, orcDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM vitess_keyspace`).Scan(&count))
		assert.Zero(t, count)
	})

	t.Run("initializes shared pool limits and pragmas on file-backed DB", func(t *testing.T) {
		setTestSQLiteDataFile(t, filepath.Join(t.TempDir(), "vtorc-clear.db"))
		ClearVTOrcDatabase()

		orcDB, fromCache, err := OpenVTOrcWithCache()
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, orcDB.Close())
		})

		assert.True(t, fromCache)
		assert.Equal(t, 1, orcDB.Stats().MaxOpenConnections)

		var tempStore int
		require.NoError(t, orcDB.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&tempStore))
		assert.Equal(t, 2, tempStore)

		var journalMode string
		require.NoError(t, orcDB.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode))
		assert.Equal(t, "wal", strings.ToLower(journalMode))

		var synchronous int
		require.NoError(t, orcDB.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous))
		assert.Equal(t, 1, synchronous)
	})
}
