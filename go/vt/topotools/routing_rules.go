/*
Copyright 2021 The Vitess Authors.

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

package topotools

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/topo"

	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

// region routing rules

func GetRoutingRulesMap(rules *vschemapb.RoutingRules) map[string][]string {
	if rules == nil {
		return nil
	}
	rulesMap := make(map[string][]string, len(rules.Rules))
	for _, rr := range rules.Rules {
		rulesMap[rr.FromTable] = rr.ToTables
	}
	return rulesMap
}

// GetRoutingRules fetches routing rules from the topology server and returns a
// mapping of fromTable=>[]toTables.
func GetRoutingRules(ctx context.Context, ts *topo.Server) (map[string][]string, error) {
	rrs, err := ts.GetRoutingRules(ctx)
	if err != nil {
		return nil, err
	}

	rules := GetRoutingRulesMap(rrs)

	return rules, nil
}

// SaveRoutingRules converts a mapping of fromTable=>[]toTables into a
// vschemapb.RoutingRules protobuf message and saves it in the topology.
func SaveRoutingRules(ctx context.Context, ts *topo.Server, rules map[string][]string) error {
	if rules == nil {
		rules = map[string][]string{} // log {} rather than null
	}
	log.Info("Saving routing rules", slog.Any("routing_rules", rules))

	rrs := &vschemapb.RoutingRules{Rules: make([]*vschemapb.RoutingRule, 0, len(rules))}
	for from, to := range rules {
		rrs.Rules = append(rrs.Rules, &vschemapb.RoutingRule{
			FromTable: from,
			ToTables:  to,
		})
	}

	return ts.SaveRoutingRules(ctx, rrs)
}

// endregion

// region shard routing rules

func GetShardRoutingRuleKey(fromKeyspace, shard string) string {
	return fmt.Sprintf("%s.%s", fromKeyspace, shard)
}

func ParseShardRoutingRuleKey(key string) (string, string) {
	arr := strings.Split(key, ".")
	return arr[0], arr[1]
}

func GetShardRoutingRulesMap(rules *vschemapb.ShardRoutingRules) map[string]string {
	if rules == nil {
		return nil
	}
	rulesMap := make(map[string]string, len(rules.Rules))
	for _, rr := range rules.Rules {
		rulesMap[GetShardRoutingRuleKey(rr.FromKeyspace, rr.Shard)] = rr.ToKeyspace
	}
	return rulesMap
}

// GetShardRoutingRules fetches shard routing rules from the topology server and returns a
// mapping of fromKeyspace.Shard=>toKeyspace.
func GetShardRoutingRules(ctx context.Context, ts *topo.Server) (map[string]string, error) {
	rrs, err := ts.GetShardRoutingRules(ctx)
	if err != nil {
		return nil, err
	}

	rules := GetShardRoutingRulesMap(rrs)

	return rules, nil
}

// SaveShardRoutingRules converts a mapping of fromKeyspace.Shard=>toKeyspace into a
// vschemapb.ShardRoutingRules protobuf message and saves it in the topology.
func SaveShardRoutingRules(ctx context.Context, ts *topo.Server, srr map[string]string) error {
	if srr == nil {
		srr = map[string]string{} // log {} rather than null
	}
	log.Info("Saving shard routing rules", slog.Any("shard_routing_rules", srr))

	srs := &vschemapb.ShardRoutingRules{Rules: make([]*vschemapb.ShardRoutingRule, 0, len(srr))}
	for from, to := range srr {
		fromKeyspace, shard := ParseShardRoutingRuleKey(from)
		srs.Rules = append(srs.Rules, &vschemapb.ShardRoutingRule{
			FromKeyspace: fromKeyspace,
			ToKeyspace:   to,
			Shard:        shard,
		})
	}

	return ts.SaveShardRoutingRules(ctx, srs)
}

// endregion

// region keyspace routing rules

// GetKeyspaceRoutingRulesMap returns a map of fromKeyspace=>toKeyspace from a vschemapb.KeyspaceRoutingRules
func GetKeyspaceRoutingRulesMap(rules *vschemapb.KeyspaceRoutingRules) map[string]string {
	if rules == nil {
		return make(map[string]string)
	}
	rulesMap := make(map[string]string, len(rules.Rules))
	for _, rr := range rules.Rules {
		rulesMap[rr.FromKeyspace] = rr.ToKeyspace
	}
	return rulesMap
}

// GetKeyspaceRoutingRules fetches keyspace routing rules from the topology server and returns a
// map of fromKeyspace=>toKeyspace.
func GetKeyspaceRoutingRules(ctx context.Context, ts *topo.Server) (map[string]string, error) {
	keyspaceRoutingRules, err := ts.GetKeyspaceRoutingRules(ctx)
	if err != nil {
		return nil, err
	}
	rules := GetKeyspaceRoutingRulesMap(keyspaceRoutingRules)
	return rules, nil
}

// buildKeyspaceRoutingRules builds a vschemapb.KeyspaceRoutingRules struct from a map of
// fromKeyspace=>toKeyspace values.
func buildKeyspaceRoutingRules(rules *map[string]string) *vschemapb.KeyspaceRoutingRules {
	keyspaceRoutingRules := &vschemapb.KeyspaceRoutingRules{Rules: make([]*vschemapb.KeyspaceRoutingRule, 0, len(*rules))}
	for from, to := range *rules {
		keyspaceRoutingRules.Rules = append(keyspaceRoutingRules.Rules, &vschemapb.KeyspaceRoutingRule{
			FromKeyspace: from,
			ToKeyspace:   to,
		})
	}
	return keyspaceRoutingRules
}

// saveKeyspaceRoutingRulesLocked saves the keyspace routing rules in the topo server. It expects the caller to
// have acquired a RoutingRulesLock.
func saveKeyspaceRoutingRulesLocked(ctx context.Context, ts *topo.Server, rules map[string]string) error {
	if err := topo.CheckRoutingRulesLocked(ctx); err != nil {
		return err
	}
	return ts.SaveKeyspaceRoutingRules(ctx, buildKeyspaceRoutingRules(&rules))
}

// UpdateKeyspaceRoutingRules updates the keyspace routing rules in the topo server.
// If the keyspace routing rules do not yet exist, it will create them. If multiple callers
// are racing to create the initial keyspace routing rules then the first writer will win
// and the other callers can immediately retry when getting the resulting topo.NodeExists
// error. When the routing rules already exist, it will acquire a RoutingRulesLock and
// then modify the keyspace routing rules in-place using compare-and-swap while preserving
// any ToExternalCluster annotations on untouched cross-cluster routes.
func UpdateKeyspaceRoutingRules(ctx context.Context, ts *topo.Server, reason string,
	update func(ctx context.Context, rules *map[string]string) error,
) (err error) {
	lockCtx, unlock, lockErr := ts.LockRoutingRules(ctx, reason)
	if lockErr != nil {
		// If the key does not yet exist then let's create it.
		if !topo.IsErrType(lockErr, topo.NoNode) {
			return lockErr
		}
		rules := make(map[string]string)
		if err := update(ctx, &rules); err != nil {
			return err
		}
		// This will fail if the key already exists and thus avoids any races here. The first
		// writer will win and the others will have to retry. This situation should be very
		// rare as we are typically only updating the rules from here on out.
		if err := ts.CreateKeyspaceRoutingRules(ctx, buildKeyspaceRoutingRules(&rules)); err != nil {
			return err
		}
		return nil
	}
	defer unlock(&err)
	krr, version, err := ts.GetKeyspaceRoutingRulesWithVersion(lockCtx)
	if err != nil {
		return err
	}
	existingTargets := GetKeyspaceRouteTargetsMap(krr)
	rules := GetKeyspaceRoutingRulesMap(krr)
	if err := update(lockCtx, &rules); err != nil {
		return err
	}
	if err := topo.CheckRoutingRulesLocked(lockCtx); err != nil {
		return err
	}
	merged := make(map[string]topo.KeyspaceRoute, len(rules))
	for from, to := range rules {
		route := topo.KeyspaceRoute{Keyspace: to}
		if prev, ok := existingTargets[from]; ok && prev.ExternalCluster != "" && prev.Keyspace == to {
			route.ExternalCluster = prev.ExternalCluster
		}
		merged[from] = route
	}
	protoRules := buildKeyspaceRouteTargetsProto(merged)
	if version == nil {
		return ts.CreateKeyspaceRoutingRules(lockCtx, protoRules)
	}
	return ts.SaveKeyspaceRoutingRulesWithVersion(lockCtx, protoRules, version)
}

// GetKeyspaceRouteTargetsMap converts a KeyspaceRoutingRules proto into a map
// of fromKeyspace -> topo.KeyspaceRoute preserving ToExternalCluster.
func GetKeyspaceRouteTargetsMap(rules *vschemapb.KeyspaceRoutingRules) map[string]topo.KeyspaceRoute {
	out := make(map[string]topo.KeyspaceRoute)
	if rules == nil {
		return out
	}
	for _, rr := range rules.Rules {
		out[rr.FromKeyspace] = topo.KeyspaceRoute{
			Keyspace:        rr.ToKeyspace,
			ExternalCluster: rr.ToExternalCluster,
		}
	}
	return out
}

// GetKeyspaceRouteTargets fetches structured keyspace routing rules (including
// external cluster targets) from the topology server.
func GetKeyspaceRouteTargets(ctx context.Context, ts *topo.Server) (map[string]topo.KeyspaceRoute, error) {
	krr, err := ts.GetKeyspaceRoutingRules(ctx)
	if err != nil {
		return nil, err
	}
	return GetKeyspaceRouteTargetsMap(krr), nil
}

func buildKeyspaceRouteTargetsProto(routes map[string]topo.KeyspaceRoute) *vschemapb.KeyspaceRoutingRules {
	krr := &vschemapb.KeyspaceRoutingRules{
		Rules: make([]*vschemapb.KeyspaceRoutingRule, 0, len(routes)),
	}
	for from, target := range routes {
		krr.Rules = append(krr.Rules, &vschemapb.KeyspaceRoutingRule{
			FromKeyspace:      from,
			ToKeyspace:        target.Keyspace,
			ToExternalCluster: target.ExternalCluster,
		})
	}
	return krr
}

// UpdateKeyspaceRouteTargets atomically updates structured keyspace routing
// rules (including ToExternalCluster) under the topology RoutingRulesLock using
// versioned compare-and-swap so an expired lock holder cannot clobber newer rules.
func UpdateKeyspaceRouteTargets(ctx context.Context, ts *topo.Server, reason string,
	update func(ctx context.Context, rules *map[string]topo.KeyspaceRoute) error,
) (err error) {
	lockCtx, unlock, lockErr := ts.LockRoutingRules(ctx, reason)
	if lockErr != nil {
		if !topo.IsErrType(lockErr, topo.NoNode) {
			return lockErr
		}
		rules := make(map[string]topo.KeyspaceRoute)
		if err := update(ctx, &rules); err != nil {
			return err
		}
		return ts.CreateKeyspaceRoutingRules(ctx, buildKeyspaceRouteTargetsProto(rules))
	}
	defer unlock(&err)
	krr, version, err := ts.GetKeyspaceRoutingRulesWithVersion(lockCtx)
	if err != nil {
		return err
	}
	rules := GetKeyspaceRouteTargetsMap(krr)
	if err := update(lockCtx, &rules); err != nil {
		return err
	}
	if err := topo.CheckRoutingRulesLocked(lockCtx); err != nil {
		return err
	}
	if version == nil {
		return ts.CreateKeyspaceRoutingRules(lockCtx, buildKeyspaceRouteTargetsProto(rules))
	}
	return ts.SaveKeyspaceRoutingRulesWithVersion(lockCtx, buildKeyspaceRouteTargetsProto(rules), version)
}

// endregion
