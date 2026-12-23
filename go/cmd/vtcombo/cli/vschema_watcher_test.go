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

package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

func TestPersistKeyspace_WritesFile(t *testing.T) {
	dir := t.TempDir()
	ks := &vschemapb.Keyspace{Sharded: true}

	require.NoError(t, persistKeyspace(dir, "ks1", ks))

	final := filepath.Join(dir, "ks1.json")
	data, err := os.ReadFile(final)
	require.NoError(t, err)

	var got vschemapb.Keyspace
	require.NoError(t, json.Unmarshal(data, &got))
	assert.True(t, got.Sharded)

	// A newly persisted file should carry the same mode os.WriteFile would have
	// given it, rather than os.CreateTemp's 0o600 or a mode that ignores the
	// umask. Comparing against a reference file keeps this independent of
	// whatever umask the test runs under.
	reference := filepath.Join(dir, "reference")
	require.NoError(t, os.WriteFile(reference, []byte("{}"), 0o644))
	referenceInfo, err := os.Stat(reference)
	require.NoError(t, err)

	info, err := os.Stat(final)
	require.NoError(t, err)
	assert.Equal(t, referenceInfo.Mode().Perm(), info.Mode().Perm())
}

// TestPersistKeyspace_PreservesExistingFileMode covers replacing a file whose
// mode an operator has tightened. The rename swaps in a new inode, so without
// carrying the mode over, each vschema update would widen the file back up.
func TestPersistKeyspace_PreservesExistingFileMode(t *testing.T) {
	dir := t.TempDir()
	final := filepath.Join(dir, "ks1.json")

	require.NoError(t, os.WriteFile(final, []byte(`{"sharded": false}`), 0o600))
	require.NoError(t, os.Chmod(final, 0o600))

	require.NoError(t, persistKeyspace(dir, "ks1", &vschemapb.Keyspace{Sharded: true}))

	info, err := os.Stat(final)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	assert.True(t, readPersistedKeyspace(t, dir, "ks1").Sharded, "the new content should still have been written")
}

// TestPersistKeyspace_NewFileRespectsUmask pins the create path to the umask,
// so a restrictive umask is not overridden by a hardcoded mode.
func TestPersistKeyspace_NewFileRespectsUmask(t *testing.T) {
	previous := syscall.Umask(0o077)
	t.Cleanup(func() { syscall.Umask(previous) })

	dir := t.TempDir()
	require.NoError(t, persistKeyspace(dir, "ks1", &vschemapb.Keyspace{Sharded: true}))

	info, err := os.Stat(filepath.Join(dir, "ks1.json"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestPersistKeyspace_ReplacesExistingFile(t *testing.T) {
	dir := t.TempDir()
	final := filepath.Join(dir, "ks1.json")

	require.NoError(t, os.WriteFile(final, []byte(`{"sharded": false}`), 0o644))
	before, err := os.Stat(final)
	require.NoError(t, err)

	require.NoError(t, persistKeyspace(dir, "ks1", &vschemapb.Keyspace{Sharded: true}))

	// A write in place would leave a truncated file behind if the process is
	// killed halfway through, so the file has to be a different one.
	after, err := os.Stat(final)
	require.NoError(t, err)
	assert.False(t, os.SameFile(before, after), "the file should have been replaced, not written in place")

	data, err := os.ReadFile(final)
	require.NoError(t, err)

	var got vschemapb.Keyspace
	require.NoError(t, json.Unmarshal(data, &got))
	assert.True(t, got.Sharded, "existing file should have been replaced with the new content")
}

// TestPersistKeyspace_NoTempLeftover guards the cleanup path: after a
// successful write, only the final file is present in the directory — the
// temp file the content was staged in is gone.
func TestPersistKeyspace_NoTempLeftover(t *testing.T) {
	dir := t.TempDir()

	for range 5 {
		require.NoError(t, persistKeyspace(dir, "ks1", &vschemapb.Keyspace{Sharded: true}))
	}

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	assert.Equal(t, []string{"ks1.json"}, names, "only the final file should remain")
}

// TestPersistKeyspace_ReplacesStaleTempLeftover covers a leftover temp file
// from a kill between create and rename. The temp name is deterministic, so
// the next write of the same keyspace has to replace the leftover — including
// its mode, which may have been chmodded over for a destination that no longer
// exists and would otherwise stick, since O_CREATE leaves the mode of an
// existing file alone.
func TestPersistKeyspace_ReplacesStaleTempLeftover(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".ks1.json.tmp"), []byte("garbage"), 0o600))

	require.NoError(t, persistKeyspace(dir, "ks1", &vschemapb.Keyspace{Sharded: true}))

	assert.True(t, readPersistedKeyspace(t, dir, "ks1").Sharded)

	// The mode must come from the create (0o644 under the test's umask, same
	// as a reference os.WriteFile), not from the leftover's 0o600.
	reference := filepath.Join(dir, "reference")
	require.NoError(t, os.WriteFile(reference, []byte("{}"), 0o644))
	referenceInfo, err := os.Stat(reference)
	require.NoError(t, err)

	info, err := os.Stat(filepath.Join(dir, "ks1.json"))
	require.NoError(t, err)
	assert.Equal(t, referenceInfo.Mode().Perm(), info.Mode().Perm())

	_, err = os.Stat(filepath.Join(dir, ".ks1.json.tmp"))
	assert.True(t, os.IsNotExist(err), "the leftover temp file should be gone")
}

// TestStartVschemaWatcher_FlushesOnShutdown checks that a vschema change that the
// watcher never persisted is written to disk when the process shuts down. The
// watcher is stopped before the change is made, so only the hook that
// startVschemaWatcher registers with servenv can write it.
//
// servenv.Run works only once per process and waits for a signal, so the test
// runs its body in a child process.
func TestStartVschemaWatcher_FlushesOnShutdown(t *testing.T) {
	const dirEnv = "VTCOMBO_TEST_VSCHEMA_PERSISTENCE_DIR"

	if dir := os.Getenv(dirEnv); dir != "" {
		runVschemaWatcherUntilShutdown(t, dir)
		return
	}

	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), dirEnv+"="+dir)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)

	assert.True(t, readPersistedKeyspace(t, dir, "ks1").Sharded, "the change should have been written at shutdown")
}

func runVschemaWatcherUntilShutdown(t *testing.T, dir string) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "cell1")
	tpb.Cells = []string{"cell1"}
	require.NoError(t, ts.CreateKeyspace(ctx, "ks1", &topodatapb.Keyspace{}))

	startVschemaWatcher(ctx, dir, ts)
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(dir, "ks1.json"))
		return err == nil
	}, 30*time.Second, time.Millisecond)

	// An error ends the watch, and with it the watcher.
	factory.SetError(errors.New("stop the watcher"))
	factory.SetError(nil)
	saveVSchema(t, ctx, ts, "cell1", "ks1", true)
	require.False(t, readPersistedKeyspace(t, dir, "ks1").Sharded, "the watcher should not have written the change")

	// Handle SIGTERM here too, so that a signal sent before servenv.Run listens
	// for it does not kill the process.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	go func() {
		for ctx.Err() == nil {
			_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
			time.Sleep(10 * time.Millisecond)
		}
	}()
	servenv.Run("127.0.0.1", 0)
}

// TestPersistSrvVSchemaChanges_FlushAfterPendingUpdates checks that flush leaves
// the latest vschema on disk while the watcher still has older updates to write.
func TestPersistSrvVSchemaChanges_FlushAfterPendingUpdates(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "cell1")
	t.Cleanup(ts.Close)
	saveVSchema(t, ctx, ts, "cell1", "ks1", false)

	dir := t.TempDir()
	flush := persistSrvVSchemaChanges(ctx, dir, ts, "cell1")
	for range 100 {
		saveVSchema(t, ctx, ts, "cell1", "ks1", false)
	}
	saveVSchema(t, ctx, ts, "cell1", "ks1", true)

	flush()

	assert.True(t, readPersistedKeyspace(t, dir, "ks1").Sharded)
}

// TestPersistSrvVSchemaChanges_FlushLeavesFileOnTopoError checks that a flush that
// cannot read the topo leaves the previously persisted vschema alone.
func TestPersistSrvVSchemaChanges_FlushLeavesFileOnTopoError(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "cell1")
	t.Cleanup(ts.Close)
	saveVSchema(t, ctx, ts, "cell1", "ks1", true)

	dir := t.TempDir()
	flush := persistSrvVSchemaChanges(ctx, dir, ts, "cell1")
	factory.AddOperationError(memorytopo.Get, topo.SrvVSchemaFile, errors.New("topo is unavailable"))

	flush()

	assert.True(t, readPersistedKeyspace(t, dir, "ks1").Sharded)
}

func saveVSchema(t *testing.T, ctx context.Context, ts *topo.Server, cell, ksName string, sharded bool) {
	t.Helper()
	require.NoError(t, ts.UpdateSrvVSchema(ctx, cell, &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{ksName: {Sharded: sharded}},
	}))
}

func readPersistedKeyspace(t *testing.T, dir, ksName string) *vschemapb.Keyspace {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, ksName+".json"))
	require.NoError(t, err)

	ks := &vschemapb.Keyspace{}
	require.NoError(t, json.Unmarshal(data, ks))
	return ks
}

// TestPersistKeyspace_ExistingFilePreservedOnFailure checks that the previous
// file content is still intact if the temp file cannot be created.
//
// We force a failure by making the directory non-writable so creating the
// temp file fails. Skipped when running as root since root ignores 0o555.
func TestPersistKeyspace_ExistingFilePreservedOnFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory write permissions")
	}

	dir := t.TempDir()
	final := filepath.Join(dir, "ks1.json")
	original := []byte(`{"sharded": false}`)
	require.NoError(t, os.WriteFile(final, original, 0o644))

	require.NoError(t, os.Chmod(dir, 0o555))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	err := persistKeyspace(dir, "ks1", &vschemapb.Keyspace{Sharded: true})
	require.ErrorContains(t, err, "creating temp file")

	got, err := os.ReadFile(final)
	require.NoError(t, err)
	assert.Equal(t, original, got, "original file content should be preserved when write fails")
}
