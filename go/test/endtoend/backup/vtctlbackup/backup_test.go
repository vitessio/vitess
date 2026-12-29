/*
Copyright 2019 The Vitess Authors.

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

package vtctlbackup

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo/topoproto"
)

// TestBuiltinBackup - main tests backup using vtctl commands
func TestBuiltinBackup(t *testing.T) {
	TestBackup(t, BuiltinBackup, "xbstream", 0, nil, nil)
}

// compressionVariantTests are the tests that the compression variants below
// run. TestReplicaBackup takes a backup through the variant's compressor and
// restores replica2 from it, and vtctlBackup checks the restore stats to
// confirm that a decompressor processed the data. What TestPrimaryBackup adds
// on top (allow-primary gating, restoring to a backup timestamp, init SQL
// queries, PRS, tablet deletion) does not depend on compression and stays
// covered by TestBuiltinBackup under the default engine.
var compressionVariantTests = []string{"TestReplicaBackup"}

func TestBuiltinBackupWithZstdCompression(t *testing.T) {
	defer setDefaultCompressionFlag()
	defer setDefaultCommonArgs()
	cDetails := &CompressionDetails{
		CompressorEngineName:    "zstd",
		ExternalCompressorCmd:   "zstd",
		ExternalCompressorExt:   ".zst",
		ExternalDecompressorCmd: "zstd -d",
	}

	TestBackup(t, BuiltinBackup, "xbstream", 0, cDetails, compressionVariantTests)
}

func TestBuiltinBackupWithExternalZstdCompression(t *testing.T) {
	defer setDefaultCompressionFlag()
	defer setDefaultCommonArgs()
	cDetails := &CompressionDetails{
		CompressorEngineName:    "external",
		ExternalCompressorCmd:   "zstd",
		ExternalCompressorExt:   ".zst",
		ExternalDecompressorCmd: "zstd -d",
	}

	TestBackup(t, BuiltinBackup, "xbstream", 0, cDetails, compressionVariantTests)
}

func TestBuiltinBackupWithExternalZstdCompressionAndManifestedDecompressor(t *testing.T) {
	defer setDefaultCompressionFlag()
	defer setDefaultCommonArgs()
	cDetails := &CompressionDetails{
		CompressorEngineName:            "external",
		ExternalCompressorCmd:           "zstd",
		ExternalCompressorExt:           ".zst",
		ExternalDecompressorUseManifest: true,
		ManifestExternalDecompressorCmd: "zstd -d",
	}

	TestBackup(t, BuiltinBackup, "xbstream", 0, cDetails, compressionVariantTests)
}

// TestBuiltinBackupChunked uses a low chunk threshold and chunk size (4MiB each) to force
// InnoDB files (ibdata1, undo tablespaces) to be split into multiple chunks during backup.
// This verifies that MySQL can start successfully and read back rows after a chunked restore.
func TestBuiltinBackupChunked(t *testing.T) {
	defer setDefaultCommonArgs()
	const chunkSizeBytes = 4194304 // 4MiB
	commonTabletArg = append(
		getDefaultCommonArgs(),
		"--builtinbackup-file-chunk-threshold", strconv.Itoa(chunkSizeBytes),
		"--builtinbackup-file-chunk-size", strconv.Itoa(chunkSizeBytes),
	)

	code, err := LaunchCluster(BuiltinBackup, "xbstream", 0, nil)
	require.NoErrorf(t, err, "setup failed with status code %d", code)
	defer TearDownCluster()

	t.Run("TestChunkedBackup", chunkedBackup)
}

// TestBuiltinBackupChunkedDirect is TestBuiltinBackupChunked with the chunks restored with
// --builtinbackup-restore-write-mode=direct. This verifies that MySQL can start successfully and
// read back rows from files written with O_DIRECT.
func TestBuiltinBackupChunkedDirect(t *testing.T) {
	defer setDefaultCommonArgs()
	const chunkSizeBytes = 4194304 // 4MiB
	commonTabletArg = append(
		getDefaultCommonArgs(),
		"--builtinbackup-file-chunk-threshold", strconv.Itoa(chunkSizeBytes),
		"--builtinbackup-file-chunk-size", strconv.Itoa(chunkSizeBytes),
		"--builtinbackup-restore-write-mode", "direct",
	)

	code, err := LaunchCluster(BuiltinBackup, "xbstream", 0, nil)
	require.NoErrorf(t, err, "setup failed with status code %d", code)
	defer TearDownCluster()

	t.Run("TestChunkedBackup", chunkedBackup)
}

// TestBuiltinBackupNonChunked verifies that with the default threshold of 0, no chunking
// occurs and the MANIFEST remains compatible with older Vitess versions.
func TestBuiltinBackupNonChunked(t *testing.T) {
	defer setDefaultCommonArgs()
	code, err := LaunchCluster(BuiltinBackup, "xbstream", 0, nil)
	require.NoErrorf(t, err, "setup failed with status code %d", code)
	defer TearDownCluster()

	t.Run("TestNonChunkedBackup", nonChunkedBackup)
}

// TestBuiltinBackupChunkedRestoreNonChunked verifies that a tablet configured with
// chunking can restore a non-chunked backup (forward compatibility).
func TestBuiltinBackupChunkedRestoreNonChunked(t *testing.T) {
	defer setDefaultCommonArgs()
	code, err := LaunchCluster(BuiltinBackup, "xbstream", 0, nil)
	require.NoErrorf(t, err, "setup failed with status code %d", code)
	defer TearDownCluster()

	t.Run("TestChunkedRestoreNonChunked", chunkedRestoreNonChunkedBackup)
}

// TestBuiltinBackupPrimaryReplacedDuringBackup promotes a replica while the primary runs a
// backup that drains it. The new primary must keep the shard and the rows that it accepted, and
// the old one must come back as a read-only replica that replicates from it.
func TestBuiltinBackupPrimaryReplacedDuringBackup(t *testing.T) {
	defer setDefaultCommonArgs()
	// The compressor waits while this file exists, so that the backup can't end before the
	// new primary has accepted writes.
	holdBackup := filepath.Join(t.TempDir(), "hold-backup")
	require.NoError(t, os.WriteFile(holdBackup, nil, 0o600))
	code, err := LaunchCluster(BuiltinBackup, "xbstream", 0, &CompressionDetails{
		CompressorEngineName:  "external",
		ExternalCompressorCmd: fmt.Sprintf(`sh -c "while [ -e '%s' ]; do sleep 0.1; done; exec gzip -c"`, holdBackup),
		ExternalCompressorExt: ".gz",
	})
	require.NoErrorf(t, err, "setup failed with status code %d", code)
	defer TearDownCluster()
	defer os.Remove(holdBackup)

	// The test promotes the new primary itself.
	localCluster.DisableVTOrcRecoveries(t)
	// The new primary needs another REPLICA to acknowledge its writes.
	require.NoError(t, localCluster.VtctldClientProcess.ChangeTabletType(replica2, topodata.TabletType_REPLICA))
	verifyInitialReplication(t)
	cluster.VerifyRowsInTablet(t, replica2, keyspaceName, 1)

	backupErr := make(chan error, 1)
	go func() {
		backupErr <- localCluster.VtctldClientProcess.ExecuteCommand("Backup", "--allow-primary", primary.Alias)
	}()
	require.NoError(t, checkTabletType(primary.Alias, topodata.TabletType_BACKUP))

	// Without --ignore-replicas, the reparent also repoints the old primary. That call waits for
	// the backup to end, and could then demote a primary that took the shard back.
	err = localCluster.VtctldClientProcess.ExecuteCommand("EmergencyReparentShard",
		"--new-primary", replica1.Alias, "--ignore-replicas", primary.Alias, shardKsName)
	require.NoError(t, err)
	requireShardPrimary := func() {
		t.Helper()
		// Longer than vttablet's --shard-sync-retry-delay (30s), in case an update of the shard
		// record has to be retried.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			shard, err := localCluster.VtctldClientProcess.GetShard(keyspaceName, shardName)
			require.NoError(c, err)
			assert.Equal(c, replica1.Alias, topoproto.TabletAliasString(shard.Shard.PrimaryAlias))
		}, time.Minute, 100*time.Millisecond)
	}
	requireShardPrimary()
	insertOnNewPrimary := func(msg string) {
		t.Helper()
		_, err := replica1.VttabletProcess.QueryTablet(fmt.Sprintf("insert into vt_insert_test (msg) values ('%s')", msg), keyspaceName, true)
		require.NoError(t, err)
	}
	insertOnNewPrimary("during-backup1")
	insertOnNewPrimary("during-backup2")

	require.NoError(t, os.Remove(holdBackup))
	select {
	case err := <-backupErr:
		require.NoError(t, err)
	case <-time.After(5 * time.Minute):
		require.FailNow(t, "the backup did not end")
	}

	require.NoError(t, checkTabletType(primary.Alias, topodata.TabletType_REPLICA))
	require.NoError(t, checkTabletType(replica1.Alias, topodata.TabletType_PRIMARY))
	requireShardPrimary()
	superReadOnly, err := primary.VttabletProcess.GetDBVar("super_read_only", keyspaceName)
	require.NoError(t, err)
	assert.Equal(t, "ON", superReadOnly)

	// The old primary replicates the rows from during the backup, and new ones.
	insertOnNewPrimary("after-backup")
	cluster.VerifyRowsInTablet(t, primary, keyspaceName, 4)
	assert.ElementsMatch(t, ReadRowsFromTablet(t, replica1), ReadRowsFromTablet(t, primary))
}

func setDefaultCompressionFlag() {
	mysqlctl.CompressionEngineName = "pgzip"
	mysqlctl.ExternalCompressorCmd = ""
	mysqlctl.ExternalCompressorExt = ""
	mysqlctl.ExternalDecompressorCmd = ""
	mysqlctl.ManifestExternalDecompressorCmd = ""
}
