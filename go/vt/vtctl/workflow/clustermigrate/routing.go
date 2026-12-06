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

package clustermigrate

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	"google.golang.org/protobuf/proto"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vterrors"
)

func parseTabletTypes(types []topodatapb.TabletType) (switchPrimary, switchReplica, switchRdonly bool, err error) {
	if len(types) == 0 {
		return true, true, true, nil
	}
	for _, tt := range types {
		switch tt {
		case topodatapb.TabletType_PRIMARY:
			switchPrimary = true
		case topodatapb.TabletType_REPLICA:
			switchReplica = true
		case topodatapb.TabletType_RDONLY:
			switchRdonly = true
		default:
			return false, false, false, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unsupported tablet type for ClusterMigrate: %v", tt)
		}
	}
	return switchPrimary, switchReplica, switchRdonly, nil
}

func buildInitialRoutes(meta *clusterMigrateMeta) (sourceRoutes, targetRoutes map[string]topo.KeyspaceRoute) {
	srcLocal := topo.KeyspaceRoute{Keyspace: meta.SourceKeyspace}
	srcFromTarget := topo.KeyspaceRoute{ExternalCluster: meta.SourceCluster, Keyspace: meta.SourceKeyspace}
	sourceRoutes = map[string]topo.KeyspaceRoute{
		meta.SourceKeyspace:                       srcLocal,
		meta.SourceKeyspace + replicaTabletSuffix: srcLocal,
		meta.SourceKeyspace + rdonlyTabletSuffix:  srcLocal,
	}
	targetRoutes = map[string]topo.KeyspaceRoute{
		meta.TargetKeyspace:                       srcFromTarget,
		meta.TargetKeyspace + replicaTabletSuffix: srcFromTarget,
		meta.TargetKeyspace + rdonlyTabletSuffix:  srcFromTarget,
	}
	return sourceRoutes, targetRoutes
}

func buildReadRoutes(meta *clusterMigrateMeta, switchReplica, switchRdonly bool, direction Direction) (sourceRoutes, targetRoutes map[string]topo.KeyspaceRoute) {
	sourceRoutes = make(map[string]topo.KeyspaceRoute)
	targetRoutes = make(map[string]topo.KeyspaceRoute)

	var suffixes []string
	if switchReplica {
		suffixes = append(suffixes, replicaTabletSuffix)
	}
	if switchRdonly {
		suffixes = append(suffixes, rdonlyTabletSuffix)
	}

	srcLocal := topo.KeyspaceRoute{Keyspace: meta.SourceKeyspace}
	dstLocal := topo.KeyspaceRoute{Keyspace: meta.TargetKeyspace}
	srcToDst := topo.KeyspaceRoute{ExternalCluster: meta.TargetCluster, Keyspace: meta.TargetKeyspace}
	dstToSrc := topo.KeyspaceRoute{ExternalCluster: meta.SourceCluster, Keyspace: meta.SourceKeyspace}

	for _, suffix := range suffixes {
		if direction == DirectionForward {
			sourceRoutes[meta.SourceKeyspace+suffix] = srcToDst
			targetRoutes[meta.TargetKeyspace+suffix] = dstLocal
		} else {
			sourceRoutes[meta.SourceKeyspace+suffix] = srcLocal
			targetRoutes[meta.TargetKeyspace+suffix] = dstToSrc
		}
	}
	return sourceRoutes, targetRoutes
}

// ensureExternalClusterRegistered registers name if absent, or verifies the
// existing TopoConfig matches without tearing down concurrent migrations.
func ensureExternalClusterRegistered(ctx context.Context, ts *topo.Server, name string, cfg *topodatapb.TopoConfig) error {
	existing, err := ts.GetExternalVitessCluster(ctx, name)
	if err != nil {
		return err
	}
	if existing == nil {
		return ts.CreateExternalVitessCluster(ctx, name, &topodatapb.ExternalVitessCluster{
			TopoConfig: cfg.CloneVT(),
		})
	}
	if !proto.Equal(existing.TopoConfig, cfg) {
		return vterrors.Errorf(vtrpcpb.Code_ALREADY_EXISTS,
			"external cluster %q is already registered with a different TopoConfig", name)
	}
	return nil
}

// cleanupPeerIfUnreferenced removes this workflow's peer marker and deletes
// the external cluster registration only when no remaining workflow marker,
// metadata record, or keyspace routing rule still references peerName.
func (s *Service) cleanupPeerIfUnreferenced(ctx context.Context, ts *topo.Server, peerName, targetKeyspace, workflow string) error {
	if err := ts.DeleteMetadata(ctx, peerMarkerKey(peerName, targetKeyspace, workflow)); err != nil && !topo.IsErrType(err, topo.NoNode) {
		return err
	}

	routes, err := topotools.GetKeyspaceRouteTargets(ctx, ts)
	if err != nil {
		return err
	}
	for _, r := range routes {
		if r.ExternalCluster == peerName {
			return nil
		}
	}

	// Match exact prefix in Go so underscores in peerName do not act as SQL LIKE wildcards.
	allMarkers, err := ts.GetMetadata(ctx, peerMarkerPrefix+":%")
	if err != nil && !topo.IsErrType(err, topo.NoNode) {
		return err
	}
	markerPrefix := peerMarkerPrefix + ":" + peerName + ":"
	for k := range allMarkers {
		if strings.HasPrefix(k, markerPrefix) {
			return nil
		}
	}

	allMeta, err := s.ts.GetMetadata(ctx, metaKeyPrefix+":%")
	if err != nil && !topo.IsErrType(err, topo.NoNode) {
		return err
	}
	thisKey := metaKey(targetKeyspace, workflow)
	for k, raw := range allMeta {
		if k == thisKey {
			continue
		}
		var m clusterMigrateMeta
		if json.Unmarshal([]byte(raw), &m) == nil {
			if m.SourceCluster == peerName || m.TargetCluster == peerName {
				return nil
			}
		}
	}

	existing, err := ts.GetExternalVitessCluster(ctx, peerName)
	if err != nil {
		if topo.IsErrType(err, topo.NoNode) {
			return nil
		}
		return err
	}
	if existing == nil {
		return nil
	}
	return ts.DeleteExternalVitessCluster(ctx, peerName)
}

func (s *Service) updateKeyspaceRouteTargets(ctx context.Context, ts *topo.Server, reason string, updates map[string]topo.KeyspaceRoute, checkLocks func() error) error {
	if s.buggify != nil && s.buggify.SkipLeaseFencingCheck {
		// Buggify Bug #21: blind read-modify-write without CAS version or lease check.
		rules, err := topotools.GetKeyspaceRouteTargets(ctx, ts)
		if err != nil {
			return err
		}
		maps.Copy(rules, updates)
		krr := &vschemapb.KeyspaceRoutingRules{}
		for from, target := range rules {
			krr.Rules = append(krr.Rules, &vschemapb.KeyspaceRoutingRule{
				FromKeyspace:      from,
				ToKeyspace:        target.Keyspace,
				ToExternalCluster: target.ExternalCluster,
			})
		}
		return ts.SaveKeyspaceRoutingRules(ctx, krr)
	}
	return updateKeyspaceRouteTargets(ctx, ts, reason, updates, checkLocks)
}

func updateKeyspaceRouteTargets(ctx context.Context, ts *topo.Server, reason string, updates map[string]topo.KeyspaceRoute, checkLocks func() error) error {
	run := func() error {
		return topotools.UpdateKeyspaceRouteTargets(ctx, ts, reason, func(ctx context.Context, rules *map[string]topo.KeyspaceRoute) error {
			if checkLocks != nil {
				if err := checkLocks(); err != nil {
					return err
				}
			}
			maps.Copy((*rules), updates)
			return nil
		})
	}
	err := run()
	if err == nil || !topo.IsErrType(err, topo.NodeExists) {
		return err
	}
	return run()
}

func deleteKeyspaceRouteTargets(ctx context.Context, ts *topo.Server, reason, keyspace string, checkLocks func() error) error {
	return topotools.UpdateKeyspaceRouteTargets(ctx, ts, reason, func(ctx context.Context, rules *map[string]topo.KeyspaceRoute) error {
		if checkLocks != nil {
			if err := checkLocks(); err != nil {
				return err
			}
		}
		delete(*rules, keyspace)
		delete(*rules, keyspace+replicaTabletSuffix)
		delete(*rules, keyspace+rdonlyTabletSuffix)
		return nil
	})
}

// checkNoConflictingRoutes rejects pre-existing keyspace, table, shard, or
// mirror routing rules on source or target that would be hijacked or corrupted
// by a new ClusterMigrate workflow.
func checkNoConflictingRoutes(ctx context.Context, sourceTs, targetTs *topo.Server, sourceKs, targetKs string) error {
	checkKeyspaceRules := func(ts *topo.Server, ks, side string) error {
		rules, err := topotools.GetKeyspaceRouteTargets(ctx, ts)
		if err != nil {
			return err
		}
		for _, suffix := range []string{"", replicaTabletSuffix, rdonlyTabletSuffix} {
			if r, ok := rules[ks+suffix]; ok {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"%s keyspace %s%s already has a keyspace routing rule (-> %s)",
					side, ks, suffix, r.String())
			}
		}
		rr, err := topotools.GetRoutingRules(ctx, ts)
		if err != nil {
			return err
		}
		for from, tos := range rr {
			if routeMatchesKeyspace(from, ks) {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"%s keyspace %s has conflicting table routing rule %q -> %v", side, ks, from, tos)
			}
			for _, to := range tos {
				if routeMatchesKeyspace(to, ks) {
					return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
						"%s keyspace %s has conflicting table routing rule %q -> %q", side, ks, from, to)
				}
			}
		}
		srr, err := topotools.GetShardRoutingRules(ctx, ts)
		if err != nil {
			return err
		}
		for from, to := range srr {
			fromKs, _ := topotools.ParseShardRoutingRuleKey(from)
			if fromKs == ks || to == ks {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"%s keyspace %s has conflicting shard routing rule %q -> %q", side, ks, from, to)
			}
		}
		mr, err := ts.GetMirrorRules(ctx)
		if err != nil {
			return err
		}
		for _, rule := range mr.GetRules() {
			if routeMatchesKeyspace(rule.GetFromTable(), ks) || routeMatchesKeyspace(rule.GetToTable(), ks) {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"%s keyspace %s has conflicting mirror rule %q -> %q", side, ks, rule.GetFromTable(), rule.GetToTable())
			}
		}
		return nil
	}
	if err := checkKeyspaceRules(targetTs, targetKs, "target"); err != nil {
		return err
	}
	return checkKeyspaceRules(sourceTs, sourceKs, "source")
}

func routeMatchesKeyspace(tableSpec, keyspace string) bool {
	if tableSpec == "" {
		return false
	}
	ksPart, _, hasDot := strings.Cut(tableSpec, ".")
	if !hasDot {
		return false
	}
	ksPart, _, _ = strings.Cut(ksPart, "@")
	return ksPart == keyspace
}

func describeRoutingState(ctx context.Context, sourceTs, targetTs *topo.Server, meta *clusterMigrateMeta) (string, error) {
	sourceRules, err := topotools.GetKeyspaceRouteTargets(ctx, sourceTs)
	if err != nil {
		return "", err
	}
	targetRules, err := topotools.GetKeyspaceRouteTargets(ctx, targetTs)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("source(%s->%s, @replica->%s, @rdonly->%s) target(%s->%s, @replica->%s, @rdonly->%s)",
		meta.SourceKeyspace, sourceRules[meta.SourceKeyspace].String(),
		sourceRules[meta.SourceKeyspace+replicaTabletSuffix].String(),
		sourceRules[meta.SourceKeyspace+rdonlyTabletSuffix].String(),
		meta.TargetKeyspace, targetRules[meta.TargetKeyspace].String(),
		targetRules[meta.TargetKeyspace+replicaTabletSuffix].String(),
		targetRules[meta.TargetKeyspace+rdonlyTabletSuffix].String(),
	), nil
}
