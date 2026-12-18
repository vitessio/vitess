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

package maintained

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

func (scanSumMaintainer) Encode(_ Spec, v Value) ([]byte, error) {
	return []byte(strconv.FormatInt(v.(*keySum).sum, 10)), nil
}

func (scanSumMaintainer) Decode(_ Spec, data []byte) (Value, error) {
	n, err := strconv.ParseInt(string(data), 10, 64)
	return &keySum{sum: n}, err
}

func newCheckpointEngine(t *testing.T, name, dir string) *Engine {
	t.Helper()
	cfg := testConfig()
	cfg.CheckpointDir, cfg.CheckpointInterval = dir, time.Hour
	cfg.SeedChunkDuration = 0
	return newStatsEngine(t, name, cfg, vse, scanSumMaintainer{})
}

func checkpoints(e *Engine, result string) int64 {
	return e.stats.checkpoints.Counts()[result]
}

// TestCheckpointResume: an engine that closes writes checkpoints, and one
// that opens continues from them, with the transactions in between, rather
// than seeding: when the same engine opens again, and in a new engine, as
// after a restart.
func TestCheckpointResume(t *testing.T) {
	exec(t, "create table mtc (id bigint primary key)",
		"insert into mtc with recursive s(n) as (select 1 union all select n + 1 from s where n < 100) select n from s")
	t.Cleanup(func() { exec(t, "drop table if exists mtc") })
	firstColumn["mtc"] = "id"
	dir := t.TempDir()
	key := rowCountSpec{table: "mtc"}.Key()

	e := newCheckpointEngine(t, "MaintainedCheckpointTest1", dir)
	require.NoError(t, e.Add(rowCountSpec{table: "mtc"}))
	waitServing(t, e, key)
	exec(t, "insert into mtc values (1000)")
	checkSum(t, e, key, "mtc", "id")
	seeds := e.stats.seeds.Get()

	// Closed and opened again, as across a reparent and back.
	e.Close()
	e.Open(topodatapb.TabletType_PRIMARY)
	waitServing(t, e, key)
	assert.EqualValues(t, 1, checkpoints(e, checkpointWritten))
	assert.EqualValues(t, 1, checkpoints(e, checkpointResumed))
	exec(t, "insert into mtc values (2000)")
	checkSum(t, e, key, "mtc", "id")

	// A restart: the engine closes, writes happen, and a new one opens.
	e.Close()
	exec(t, "insert into mtc values (3000)", "delete from mtc where id = 5")
	e2 := newCheckpointEngine(t, "MaintainedCheckpointTest2", dir)
	require.NoError(t, e2.Add(rowCountSpec{table: "mtc"}))
	waitServing(t, e2, key)
	assert.EqualValues(t, 1, checkpoints(e2, checkpointResumed))
	assert.Equal(t, seeds, e.stats.seeds.Get()+e2.stats.seeds.Get()-2, "the two resumes count as installs, not scans")
	checkSum(t, e2, key, "mtc", "id")

	// Remove takes the checkpoint with it.
	e2.Close()
	require.FileExists(t, e2.checkpointPath(key))
	e2.Remove(key)
	assert.NoFileExists(t, e2.checkpointPath(key))
}

// TestCheckpointRejected: a checkpoint that is damaged, of a position MySQL
// hasn't executed, or of another database, isn't used: the instance is
// seeded.
func TestCheckpointRejected(t *testing.T) {
	exec(t, "create table mtcr (id bigint primary key)", "insert into mtcr values (1), (2), (3)")
	t.Cleanup(func() { exec(t, "drop table if exists mtcr") })
	firstColumn["mtcr"] = "id"
	key := rowCountSpec{table: "mtcr"}.Key()

	for _, tc := range []struct {
		name   string
		damage func(f *checkpointFile)
	}{
		{"crc", func(f *checkpointFile) { f.Value = []byte("99") }},
		{"position", func(f *checkpointFile) {
			f.Position = "MySQL56/00000000-0000-0000-0000-00000000abcd:1-5"
		}},
		{"database", func(f *checkpointFile) { f.Database = "other" }},
		{"server_uuid", func(f *checkpointFile) {
			// As after a restore replaced MySQL's data directory.
			f.ServerUUID = "00000000-0000-0000-0000-00000000abcd"
		}},
		{"purged", func(f *checkpointFile) {
			// A write after the checkpoint, then a purge of every binlog
			// but the newest: the binlog from the checkpoint on is gone.
			// MySQL doesn't purge a file a binlog dump thread still reads,
			// as one of an engine the test just closed can for a moment:
			// purge until only the newest file is left.
			exec(t, "insert into mtcr values (4)", "flush binary logs")
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				qr, err := env.Mysqld.FetchSuperQuery(t.Context(), "show binary logs")
				require.NoError(t, err)
				if len(qr.Rows) == 1 {
					break
				}
				require.True(t, time.Now().Before(deadline), "binlogs not purged: %v", qr.Rows)
				exec(t, fmt.Sprintf("purge binary logs to '%s'", qr.Rows[len(qr.Rows)-1][0].ToString()))
			}
			exec(t, "delete from mtcr where id = 4")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			e := newCheckpointEngine(t, "MaintainedCheckpointRejectTest_"+tc.name, dir)
			require.NoError(t, e.Add(rowCountSpec{table: "mtcr"}))
			waitServing(t, e, key)
			e.Close()
			path := e.checkpointPath(key)
			b, err := os.ReadFile(path)
			require.NoError(t, err)
			var f checkpointFile
			require.NoError(t, json.Unmarshal(b, &f))
			tc.damage(&f)
			b, err = json.Marshal(f)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, b, 0o600))

			e.Open(topodatapb.TabletType_PRIMARY)
			st := waitServingStatus(t, e, key)
			assert.EqualValues(t, 6, st.Value)
			assert.EqualValues(t, 1, checkpoints(e, checkpointRejected))
			assert.Zero(t, checkpoints(e, checkpointResumed))
		})
	}
}

// TestRemoveCheckpoints: RemoveCheckpoints removes checkpoints and
// half-written files, leaves other files, and accepts a directory that
// doesn't exist.
func TestRemoveCheckpoints(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"db.checksum.t1.checkpoint", "db.checksum.t2.checkpoint.123.tmp", "README"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o600))
	}
	require.NoError(t, RemoveCheckpoints(dir))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "README", entries[0].Name())
	require.NoError(t, RemoveCheckpoints(filepath.Join(dir, "missing")))
	require.NoError(t, RemoveCheckpoints(""))
}
