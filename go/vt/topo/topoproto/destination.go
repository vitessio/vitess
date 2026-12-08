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

package topoproto

import (
	"encoding/hex"
	"slices"
	"strings"

	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/vterrors"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// ParseDestination parses the string representation of a ShardDestination
// of the form keyspace:shard@tablet_type. You can use a / instead of a :.
// It also supports tablet-specific routing with keyspace:shard@tablet_type|tablet-alias
// where tablet-alias is in the format cell-uid (e.g., zone1-0000000100).
// The tablet_type|tablet-alias syntax explicitly specifies both the expected tablet type
// and the specific tablet to route to (e.g., @replica|zone1-0000000100).
func ParseDestination(targetString string, defaultTabletType topodatapb.TabletType) (string, topodatapb.TabletType, key.ShardDestination, *topodatapb.TabletAlias, error) {
	keyspace, tabletTypes, dest, tabletAlias, err := ParseDestinationTabletTypes(targetString, defaultTabletType)
	return keyspace, tabletTypes[0], dest, tabletAlias, err
}

// ParseDestinationTabletTypes is like ParseDestination, but also accepts a
// pool of tablet types, such as keyspace@replica,rdonly. It returns every
// tablet type in the order given. For a single tablet type, the slice has
// one element. The slice is never empty.
//
// A pool lets vtgate serve a query from the healthy tablets of any of its
// types. The first type is the one vtgate uses for routing rules and shard
// partitions. Only replica and rdonly can be pooled for now.
func ParseDestinationTabletTypes(targetString string, defaultTabletType topodatapb.TabletType) (string, []topodatapb.TabletType, key.ShardDestination, *topodatapb.TabletAlias, error) {
	var dest key.ShardDestination
	var keyspace string
	var tabletAlias *topodatapb.TabletAlias
	tabletType := defaultTabletType
	var tabletTypes []topodatapb.TabletType
	defaultTabletTypes := []topodatapb.TabletType{defaultTabletType}

	last := strings.LastIndexAny(targetString, "@")
	if last != -1 {
		afterAt := targetString[last+1:]
		if afterAt == "" {
			return "", defaultTabletTypes, nil, nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "empty tablet type after @")
		}
		// Check for explicit tablet_type|tablet_alias syntax (e.g., "replica|zone1-0000000100")
		if before, after, ok := strings.Cut(afterAt, "|"); ok {
			typeStr := before
			aliasStr := after

			if strings.Contains(typeStr, ",") {
				return "", defaultTabletTypes, nil, nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "a tablet type pool cannot be used with a tablet alias: %s", afterAt)
			}

			// Parse the tablet type
			parsedTabletType, err := ParseTabletType(typeStr)
			if err != nil || parsedTabletType == topodatapb.TabletType_UNKNOWN {
				return "", defaultTabletTypes, nil, nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid tablet type in target: %s", typeStr)
			}
			tabletType = parsedTabletType

			// Parse the tablet alias
			alias, err := ParseTabletAlias(aliasStr)
			if err != nil {
				return "", defaultTabletTypes, nil, nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid tablet alias in target: %s", aliasStr)
			}
			tabletAlias = alias
		} else if strings.Contains(afterAt, ",") {
			pool, err := parseTabletTypePool(afterAt)
			if err != nil {
				return "", defaultTabletTypes, nil, nil, err
			}
			tabletType = pool[0]
			tabletTypes = pool
		} else {
			// No pipe: just a tablet type (backward compatible - allow UNKNOWN)
			tabletType, _ = ParseTabletType(afterAt)
		}
		targetString = targetString[:last]
	}
	last = strings.LastIndexAny(targetString, "/:")
	if last != -1 {
		dest = key.DestinationShard(targetString[last+1:])
		targetString = targetString[:last]
	}
	// Try to parse it as a keyspace id or range
	last = strings.LastIndexAny(targetString, "[")
	if last != -1 {
		rangeEnd := strings.LastIndexAny(targetString, "]")
		if rangeEnd == -1 {
			return keyspace, tabletTypesOrDefault(tabletTypes, tabletType), dest, nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid key range provided. Couldn't find range end ']'")
		}
		rangeString := targetString[last+1 : rangeEnd]
		if strings.Contains(rangeString, "-") {
			// Parse as range
			keyRange, err := key.ParseShardingSpec(rangeString)
			if err != nil {
				return keyspace, tabletTypesOrDefault(tabletTypes, tabletType), dest, nil, err
			}
			if len(keyRange) != 1 {
				return keyspace, tabletTypesOrDefault(tabletTypes, tabletType), dest, nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "single keyrange expected in %s", rangeString)
			}
			dest = key.DestinationExactKeyRange{KeyRange: keyRange[0]}
		} else {
			// Parse as keyspace id
			destBytes, err := hex.DecodeString(rangeString)
			if err != nil {
				return keyspace, tabletTypesOrDefault(tabletTypes, tabletType), dest, nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "expected valid hex in keyspace id %s", rangeString)
			}
			dest = key.DestinationKeyspaceID(destBytes)
		}
		targetString = targetString[:last]
	}
	keyspace = targetString
	if tabletAlias != nil && dest == nil {
		return "", defaultTabletTypes, nil, nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "tablet alias must be used with a shard")
	}
	return keyspace, tabletTypesOrDefault(tabletTypes, tabletType), dest, tabletAlias, nil
}

// tabletTypesOrDefault returns pool if it is set, and otherwise a slice
// holding only tabletType.
func tabletTypesOrDefault(pool []topodatapb.TabletType, tabletType topodatapb.TabletType) []topodatapb.TabletType {
	if len(pool) > 0 {
		return pool
	}
	return []topodatapb.TabletType{tabletType}
}

// parseTabletTypePool parses a comma-separated pool of tablet types, such as
// replica,rdonly. Only a pool of exactly replica and rdonly, in either order,
// is supported for now.
func parseTabletTypePool(s string) ([]topodatapb.TabletType, error) {
	pool, err := ParseTabletTypes(s)
	if err != nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid tablet type pool %s: %v", s, err)
	}
	if !IsSupportedTabletTypePool(pool) {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unsupported tablet type pool %s: only replica,rdonly is supported", s)
	}
	return pool, nil
}

// IsSupportedTabletTypePool reports whether pool is a supported pool of
// tablet types: exactly replica and rdonly, in either order.
func IsSupportedTabletTypePool(pool []topodatapb.TabletType) bool {
	return len(pool) == 2 &&
		slices.Contains(pool, topodatapb.TabletType_REPLICA) &&
		slices.Contains(pool, topodatapb.TabletType_RDONLY)
}
