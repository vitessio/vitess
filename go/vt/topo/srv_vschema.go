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

package topo

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vterrors"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

// This file contains the utility methods to manage SrvVSchema objects.

// WatchSrvVSchemaData is returned / streamed by WatchSrvVSchema.
// The WatchSrvVSchema API guarantees exactly one of Value or Err will be set.
type WatchSrvVSchemaData struct {
	Value *vschemapb.SrvVSchema
	Err   error
}

// WatchSrvVSchema will set a watch on the SrvVSchema object.
// It has the same contract as Conn.Watch, but it also unpacks the
// contents into a SrvVSchema object.
func (ts *Server) WatchSrvVSchema(ctx context.Context, cell string) (*WatchSrvVSchemaData, <-chan *WatchSrvVSchemaData, error) {
	conn, err := ts.ConnForCell(ctx, cell)
	if err != nil {
		return nil, nil, err
	}

	ctx, cancel := context.WithCancel(ctx)
	current, wdChannel, err := conn.Watch(ctx, SrvVSchemaFile)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	value := &vschemapb.SrvVSchema{}
	if err := value.UnmarshalVT(current.Contents); err != nil {
		// Cancel the watch, drain channel.
		cancel()
		for range wdChannel {
		}
		return nil, nil, vterrors.Wrapf(err, "error unpacking initial SrvVSchema object")
	}

	changes := make(chan *WatchSrvVSchemaData, 10)

	// The background routine reads any event from the watch channel,
	// translates it, and sends it to the caller.
	// If cancel() is called, the underlying Watch() code will
	// send an ErrInterrupted and then close the channel. We'll
	// just propagate that back to our caller.
	go func() {
		defer cancel()
		defer close(changes)

		for wd := range wdChannel {
			if wd.Err != nil {
				// Last error value, we're done.
				// wdChannel will be closed right after
				// this, no need to do anything.
				changes <- &WatchSrvVSchemaData{Err: wd.Err}
				return
			}

			value := &vschemapb.SrvVSchema{}
			if err := value.UnmarshalVT(wd.Contents); err != nil {
				cancel()
				for range wdChannel {
				}
				changes <- &WatchSrvVSchemaData{Err: vterrors.Wrapf(err, "error unpacking SrvVSchema object")}
				return
			}
			changes <- &WatchSrvVSchemaData{Value: value}
		}
	}()

	return &WatchSrvVSchemaData{Value: value}, changes, nil
}

// UpdateSrvVSchema updates the SrvVSchema file for a cell.
func (ts *Server) UpdateSrvVSchema(ctx context.Context, cell string, srvVSchema *vschemapb.SrvVSchema) error {
	conn, err := ts.ConnForCell(ctx, cell)
	if err != nil {
		return err
	}

	nodePath := SrvVSchemaFile
	data, err := srvVSchema.MarshalVT()
	if err != nil {
		return err
	}
	_, err = conn.Update(ctx, nodePath, data, nil)
	return err
}

// GetSrvVSchema returns the SrvVSchema for a cell.
func (ts *Server) GetSrvVSchema(ctx context.Context, cell string) (*vschemapb.SrvVSchema, error) {
	conn, err := ts.ConnForCell(ctx, cell)
	if err != nil {
		return nil, err
	}

	nodePath := SrvVSchemaFile
	data, _, err := conn.Get(ctx, nodePath)
	if err != nil {
		return nil, err
	}
	srvVSchema := &vschemapb.SrvVSchema{}
	if err := srvVSchema.UnmarshalVT(data); err != nil {
		return nil, vterrors.Wrapf(err, "SrvVSchema unmarshal failed: %v", data)
	}
	return srvVSchema, nil
}

// DeleteSrvVSchema deletes the SrvVSchema file for a cell.
func (ts *Server) DeleteSrvVSchema(ctx context.Context, cell string) error {
	conn, err := ts.ConnForCell(ctx, cell)
	if err != nil {
		return err
	}

	nodePath := SrvVSchemaFile
	return conn.Delete(ctx, nodePath, nil)
}

// RebuildSrvVSchema rebuilds the SrvVSchema for the provided cell list
// (or all cells if cell list is empty). It uses per-cell compare-and-swap so
// a slow or stale rebuild never overwrites a newer SrvVSchema with outdated
// routing rules or keyspace VSchemas.
func (ts *Server) RebuildSrvVSchema(ctx context.Context, cells []string) error {
	// get the actual list of cells
	if len(cells) == 0 {
		var err error
		cells, err = ts.GetKnownCells(ctx)
		if err != nil {
			return fmt.Errorf("GetKnownCells failed: %v", err)
		}
	}

	const maxCASRetries = 5
	for attempt := range maxCASRetries {
		if err := ctx.Err(); err != nil {
			return err
		}
		err, conflict := ts.rebuildSrvVSchemaOnce(ctx, cells)
		if err == nil {
			return nil
		}
		if !conflict || attempt == maxCASRetries-1 {
			return err
		}
	}
	return nil
}

func (ts *Server) rebuildSrvVSchemaOnce(ctx context.Context, cells []string) (error, bool) {
	// Snapshot each cell's current SrvVSchema version BEFORE reading global
	// VSchema and routing rules so any concurrent update that commits while
	// we build is detected by CAS (BadVersion / NodeExists) instead of being
	// silently clobbered.
	cellVersions := make(map[string]Version, len(cells))
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		finalErr error
	)
	for _, cell := range cells {
		wg.Add(1)
		go func(cell string) {
			defer wg.Done()
			conn, err := ts.ConnForCell(ctx, cell)
			if err != nil {
				mu.Lock()
				finalErr = err
				mu.Unlock()
				return
			}
			_, ver, err := conn.Get(ctx, SrvVSchemaFile)
			if err != nil && !IsErrType(err, NoNode) {
				mu.Lock()
				finalErr = err
				mu.Unlock()
				return
			}
			mu.Lock()
			if err == nil {
				cellVersions[cell] = ver
			}
			mu.Unlock()
		}(cell)
	}
	wg.Wait()
	if finalErr != nil {
		return finalErr, false
	}

	// get the keyspaces
	keyspaces, err := ts.GetKeyspaces(ctx)
	if err != nil {
		return fmt.Errorf("GetKeyspaces failed: %v", err), false
	}

	// build the SrvVSchema in parallel, protected by mu
	srvVSchema := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{},
	}
	for _, keyspace := range keyspaces {
		wg.Add(1)
		go func(keyspace string) {
			defer wg.Done()

			ksvs, err := ts.GetVSchema(ctx, keyspace)
			if IsErrType(err, NoNode) {
				err = nil
				ksvs = &KeyspaceVSchemaInfo{
					Name:     keyspace,
					Keyspace: &vschemapb.Keyspace{},
				}
			}

			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				log.Error("GetVSchema failed", slog.String("keyspace", keyspace), slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
				finalErr = err
				return
			}
			srvVSchema.Keyspaces[keyspace] = ksvs.Keyspace
		}(keyspace)
	}
	wg.Wait()
	if finalErr != nil {
		return finalErr, false
	}

	rr, err := ts.GetRoutingRules(ctx)
	if err != nil {
		return fmt.Errorf("GetRoutingRules failed: %v", err), false
	}
	srvVSchema.RoutingRules = rr

	srr, err := ts.GetShardRoutingRules(ctx)
	if err != nil {
		return fmt.Errorf("GetShardRoutingRules failed: %v", err), false
	}
	srvVSchema.ShardRoutingRules = srr

	krr, err := ts.GetKeyspaceRoutingRules(ctx)
	if err != nil {
		return fmt.Errorf("GetKeyspaceRoutingRules failed: %v", err), false
	}
	srvVSchema.KeyspaceRoutingRules = krr

	mr, err := ts.GetMirrorRules(ctx)
	if err != nil {
		return fmt.Errorf("GetMirrorRules failed: %v", err), false
	}
	srvVSchema.MirrorRules = mr

	if err := ts.populateExternalClustersSrvVSchema(ctx, srvVSchema); err != nil {
		return fmt.Errorf("populateExternalClustersSrvVSchema failed: %v", err), false
	}

	data, err := srvVSchema.MarshalVT()
	if err != nil {
		return err, false
	}

	// Save the SrvVSchema in all cells in parallel using CAS against the
	// pre-read cell version so stale snapshots never clobber newer builds.
	var (
		conflictErr    error
		nonConflictErr error
	)
	for _, cell := range cells {
		wg.Add(1)
		go func(cell string) {
			defer wg.Done()
			conn, err := ts.ConnForCell(ctx, cell)
			if err != nil {
				log.Error("UpdateSrvVSchema failed", slog.String("cell", cell), slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
				mu.Lock()
				if nonConflictErr == nil {
					nonConflictErr = err
				}
				mu.Unlock()
				return
			}
			ver := cellVersions[cell]
			if ver == nil {
				_, err = conn.Create(ctx, SrvVSchemaFile, data)
			} else {
				_, err = conn.Update(ctx, SrvVSchemaFile, data, ver)
			}
			if err != nil {
				if IsErrType(err, BadVersion) || IsErrType(err, NodeExists) {
					mu.Lock()
					if conflictErr == nil {
						conflictErr = err
					}
					mu.Unlock()
					return
				}
				log.Error("UpdateSrvVSchema failed", slog.String("cell", cell), slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
				mu.Lock()
				if nonConflictErr == nil {
					nonConflictErr = err
				}
				mu.Unlock()
			}
		}(cell)
	}
	wg.Wait()

	if nonConflictErr != nil {
		return nonConflictErr, false
	}
	if conflictErr != nil {
		return conflictErr, true
	}
	return nil, false
}

func referencedExternalClusters(krr *vschemapb.KeyspaceRoutingRules) map[string]bool {
	referenced := make(map[string]bool)
	for _, rule := range krr.GetRules() {
		if cluster := rule.GetToExternalCluster(); cluster != "" {
			referenced[cluster] = true
		}
	}
	return referenced
}

// populateExternalClustersSrvVSchema embeds ONLY external Vitess clusters that
// are actively referenced by KeyspaceRoutingRules (or registered for pre-warming
// with a ClusterMigrate metadata entry). It never dials peer topos during
// RebuildSrvVSchema and never embeds peer keyspace VSchemas into
// SrvVSchema.Keyspaces; vtgates watch live peer VSchemas directly from each
// peer's ResilientServer.
func (ts *Server) populateExternalClustersSrvVSchema(ctx context.Context, srvVSchema *vschemapb.SrvVSchema) error {
	referenced := referencedExternalClusters(srvVSchema.KeyspaceRoutingRules)

	// Also include external clusters registered for active ClusterMigrate
	// workflows so source-side vtgates pre-warm peer gateways before the first
	// routing rule flips to the target cluster.
	names, err := ts.GetExternalVitessClusters(ctx)
	if err != nil && !IsErrType(err, NoNode) {
		return fmt.Errorf("GetExternalVitessClusters failed: %w", err)
	}
	if len(names) > 0 {
		// Fetch peer pre-warm markers once and match exact prefix in Go to
		// avoid SQL LIKE wildcard collisions on underscores and O(N) scans.
		meta, mErr := ts.GetMetadata(ctx, "cluster_migrate_peer:%")
		if mErr != nil && !IsErrType(mErr, NoNode) {
			return fmt.Errorf("GetMetadata(cluster_migrate_peer) failed: %w", mErr)
		}
		for _, name := range names {
			if referenced[name] {
				continue
			}
			prefix := "cluster_migrate_peer:" + name + ":"
			for key := range meta {
				if strings.HasPrefix(key, prefix) {
					referenced[name] = true
					break
				}
			}
		}
	}

	if len(referenced) == 0 {
		return nil
	}

	srvVSchema.ExternalClusters = make(map[string]*topodatapb.ExternalVitessCluster, len(referenced))
	for name := range referenced {
		vc, err := ts.GetExternalVitessCluster(ctx, name)
		if err != nil {
			if IsErrType(err, NoNode) {
				continue
			}
			return fmt.Errorf("GetExternalVitessCluster(%s) failed: %v", name, err)
		}
		if vc == nil || vc.TopoConfig == nil {
			continue
		}
		srvVSchema.ExternalClusters[name] = vc.CloneVT()
	}
	return nil
}
