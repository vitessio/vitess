/*
Copyright 2023 The Vitess Authors.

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
	"fmt"
<<<<<<< HEAD
||||||| parent of 28f8ceca5a (vtcombo: stop losing persisted vschema changes on shutdown (#19994))
	"log/slog"
=======
	"log/slog"
>>>>>>> 28f8ceca5a (vtcombo: stop losing persisted vschema changes on shutdown (#19994))
	"os"
	"path"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtgate/vindexes"

	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

func startVschemaWatcher(ctx context.Context, vschemaPersistenceDir string, ts *topo.Server) {
	// Create the directory if it doesn't exist.
	if err := createDirectoryIfNotExists(vschemaPersistenceDir); err != nil {
		log.Error(fmt.Sprintf("Unable to create vschema persistence directory %v: %v", vschemaPersistenceDir, err))
		os.Exit(1)
	}

	// If there are keyspace files, load them.
	loadKeyspacesFromDir(ctx, vschemaPersistenceDir, ts)

	// Rebuild the SrvVSchema object in case we loaded vschema from file
	if err := ts.RebuildSrvVSchema(ctx, tpb.Cells); err != nil {
		log.Error(fmt.Sprintf("RebuildSrvVSchema failed: %v", err))
		os.Exit(1)
	}

	// Watch for changes in the SrvVSchema object and persist them to disk. This
	// happens asynchronously: an `alter vschema` statement returns as soon as the
	// change is in the topo, so without a flush at shutdown, a change made shortly
	// before the process exits is lost, and the next startup silently comes back
	// with a stale vschema.
	//
	// OnClose runs after the OnTermSync hooks that stop the gRPC and MySQL
	// servers. servenv proceeds even if those time out, so a change that arrives
	// during the flush can still be lost.
	servenv.OnClose(persistSrvVSchemaChanges(ctx, vschemaPersistenceDir, ts, tpb.Cells[0]))
}

func loadKeyspacesFromDir(ctx context.Context, dir string, ts *topo.Server) {
	for _, ks := range tpb.Keyspaces {
		ksFile := path.Join(dir, ks.Name+".json")
		if _, err := os.Stat(ksFile); err == nil {
			jsonData, err := os.ReadFile(ksFile)
			if err != nil {
				log.Error(fmt.Sprintf("Unable to read keyspace file %v: %v", ksFile, err))
				os.Exit(1)
			}

			ksvs := &topo.KeyspaceVSchemaInfo{
				Name:     ks.Name,
				Keyspace: &vschemapb.Keyspace{},
			}
			err = json.Unmarshal(jsonData, ksvs.Keyspace)
			if err != nil {
				log.Error(fmt.Sprintf("Unable to parse keyspace file %v: %v", ksFile, err))
				os.Exit(1)
			}

			_, err = vindexes.BuildKeyspace(ksvs.Keyspace, env.Parser())
			if err != nil {
				log.Error(fmt.Sprintf("Invalid keyspace definition: %v", err))
				os.Exit(1)
			}
			ts.SaveVSchema(ctx, ksvs)
			log.Info(fmt.Sprintf("Loaded keyspace %v from %v\n", ks.Name, ksFile))
		}
	}
}

// persistSrvVSchemaChanges writes the vschema to dir, now and after each change,
// until the returned flush function is called. flush stops the watcher and then
// writes the vschema that is in the topo at that point.
func persistSrvVSchemaChanges(ctx context.Context, dir string, ts *topo.Server, cell string) (flush func()) {
	watchCtx, stopWatching := context.WithCancel(ctx)

	// Set up the watch before returning, so that flush cannot cancel the setup.
	data, updates, err := ts.WatchSrvVSchema(watchCtx, cell)
	if err != nil {
		log.Error(fmt.Sprintf("WatchSrvVSchema failed: %v", err))
		os.Exit(1)
	}

	if data.Err != nil {
		log.Error(fmt.Sprintf("WatchSrvVSchema could not retrieve initial vschema: %v", data.Err))
		os.Exit(1)
	}

<<<<<<< HEAD
	for update := range ch {
		if update.Err != nil {
			log.Error(fmt.Sprintf("WatchSrvVSchema returned an error: %v", update.Err))
		} else {
			persistNewSrvVSchema(update.Value)
||||||| parent of 28f8ceca5a (vtcombo: stop losing persisted vschema changes on shutdown (#19994))
	for update := range ch {
		if update.Err != nil {
			log.Error("WatchSrvVSchema returned an error", slog.Any("error", update.Err))
		} else {
			persistNewSrvVSchema(update.Value)
=======
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)

		persistSrvVSchema(dir, data.Value)
		for update := range updates {
			switch {
			case update.Err == nil:
				persistSrvVSchema(dir, update.Value)
			case watchCtx.Err() == nil:
				// Once flush has cancelled the watch, an error is expected.
				log.Error("WatchSrvVSchema returned an error", slog.Any("error", update.Err))
			}
>>>>>>> 28f8ceca5a (vtcombo: stop losing persisted vschema changes on shutdown (#19994))
		}
	}()

	return func() {
		// Read the topo only after the watcher has finished. That way, there is
		// only ever one writer, and what the watcher wrote is never newer than
		// what is written here.
		stopWatching()
		<-watcherDone

		srvVSchema, err := ts.GetSrvVSchema(ctx, cell)
		if err != nil {
			log.Error("Unable to read SrvVSchema to persist it on shutdown", slog.String("cell", cell), slog.Any("error", err))
			return
		}
		persistSrvVSchema(dir, srvVSchema)
	}
}

func persistSrvVSchema(dir string, srvVSchema *vschemapb.SrvVSchema) {
	for ksName, ks := range srvVSchema.Keyspaces {
<<<<<<< HEAD
		jsonBytes, err := json.MarshalIndent(ks, "", "  ")
		if err != nil {
			log.Error(fmt.Sprintf("Error marshaling keyspace: %v", err))
||||||| parent of 28f8ceca5a (vtcombo: stop losing persisted vschema changes on shutdown (#19994))
		jsonBytes, err := json.MarshalIndent(ks, "", "  ")
		if err != nil {
			log.Error("Error marshaling keyspace", slog.String("keyspace", ksName), slog.Any("error", err))
=======
		if err := persistKeyspace(dir, ksName, ks); err != nil {
			log.Error("Unable to persist keyspace", slog.String("keyspace", ksName), slog.Any("error", err))
>>>>>>> 28f8ceca5a (vtcombo: stop losing persisted vschema changes on shutdown (#19994))
			continue
		}
<<<<<<< HEAD

		err = os.WriteFile(path.Join(vschemaPersistenceDir, ksName+".json"), jsonBytes, 0o644)
		if err != nil {
			log.Error(fmt.Sprintf("Error writing keyspace file: %v", err))
		}
		log.Info(fmt.Sprintf("Persisted keyspace %v to %v", ksName, vschemaPersistenceDir))
||||||| parent of 28f8ceca5a (vtcombo: stop losing persisted vschema changes on shutdown (#19994))

		ksFile := path.Join(vschemaPersistenceDir, ksName+".json")
		err = os.WriteFile(ksFile, jsonBytes, 0o644)
		if err != nil {
			log.Error("Error writing keyspace file", slog.String("keyspace", ksName), slog.String("path", ksFile), slog.Any("error", err))
		}
		log.Info("Persisted keyspace to dir", slog.String("keyspace", ksName), slog.String("dir", vschemaPersistenceDir))
=======
		log.Info("Persisted keyspace to dir", slog.String("keyspace", ksName), slog.String("dir", dir))
>>>>>>> 28f8ceca5a (vtcombo: stop losing persisted vschema changes on shutdown (#19994))
	}
}

// persistKeyspace writes a keyspace's vschema to <dir>/<ksName>.json atomically.
// Why: the previous implementation used os.WriteFile, which truncates the
// destination before writing. A process kill between the truncate and the write
// leaves an empty file on disk, and the next vtcombo startup then fails to
// parse the file with "unexpected end of JSON input". Writing to a sibling
// temp file and renaming over the destination keeps the existing file intact
// until the new contents are fully on disk.
//
// The temp name is deterministic rather than random: there is only one writer at
// a time (see persistSrvVSchemaChanges), so there is nothing to collide with, and
// a leftover from a kill between create and rename is simply replaced by the
// next write instead of accumulating.
//
// There is no fsync: the failure this guards against is process death, and
// rename(2) alone guarantees the destination is either the old file or the
// complete new one. Machine-crash durability would also need the parent
// directory synced, and vtcombo's persistence dir doesn't warrant that.
func persistKeyspace(dir, ksName string, ks *vschemapb.Keyspace) error {
	jsonBytes, err := json.MarshalIndent(ks, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling keyspace: %w", err)
	}

	finalPath := path.Join(dir, ksName+".json")
	tmpName := path.Join(dir, "."+ksName+".json.tmp")

	// Remove a leftover temp file from a previous kill before creating, so the
	// create below always applies its mode: O_CREATE leaves the mode of an
	// existing file alone, and a leftover may carry a mode chmodded over for a
	// destination that no longer exists.
	if err := os.Remove(tmpName); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("removing stale temp file %s: %w", tmpName, err)
	}

	// 0o644 with the umask applied matches what the os.WriteFile call this
	// replaced gave new files (os.CreateTemp would instead hardcode 0o600).
	tmp, err := os.OpenFile(tmpName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("creating temp file %s: %w", tmpName, err)
	}
	// Best-effort cleanup if we don't reach the rename. Harmless after a
	// successful rename (the temp name no longer exists).
	defer os.Remove(tmpName)

	// Renaming over the destination replaces its inode, and with it its
	// permissions, so carry over the mode of the file being replaced. Operators
	// who tightened a persisted file keep their mode, matching os.WriteFile,
	// which leaves the mode of an existing file alone.
	if info, err := os.Stat(finalPath); err == nil {
		if err := tmp.Chmod(info.Mode().Perm()); err != nil {
			tmp.Close()
			return fmt.Errorf("chmod temp file %s: %w", tmpName, err)
		}
	}
	if _, err := tmp.Write(jsonBytes); err != nil {
		tmp.Close()
		return fmt.Errorf("writing temp file %s: %w", tmpName, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing temp file %s: %w", tmpName, err)
	}
	if err := os.Rename(tmpName, finalPath); err != nil {
		return fmt.Errorf("renaming %s to %s: %w", tmpName, finalPath, err)
	}
	return nil
}

func createDirectoryIfNotExists(dir string) error {
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return os.Mkdir(dir, 0o755)
	}
	return nil
}
