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

package dst

import (
	"fmt"
	"sync"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigratesim"
)

type rowKey struct {
	table string
	rowID int64
}

type rowHistory struct {
	// validValues records every payload ever committed for this key (including
	// initial seed rows), catching phantom or torn reads on any tablet type.
	validValues map[string]int64

	// latestVersion is the monotonic write sequence for this key.
	latestVersion int64

	// latestFound is true if the key currently exists in the oracle.
	latestFound bool

	// latestValue is the current oracle payload when latestFound is true.
	latestValue string

	// maxObservedPrimaryVersion tracks the newest version observed by a PRIMARY
	// read on the active owner to enforce monotonic reads (no time travel).
	maxObservedPrimaryVersion int64
}

// HistoryChecker verifies strict serializability, read-your-writes, monotonic
// PRIMARY reads, and no-phantom values across multi-cell SimVTGates for
// PRIMARY, REPLICA, and RDONLY queries.
type HistoryChecker struct {
	mu   sync.Mutex
	rows map[rowKey]*rowHistory
}

// NewHistoryChecker initializes a HistoryChecker seeded with the initial rows
// already present in env.
func NewHistoryChecker(env *clustermigratesim.SimEnv) *HistoryChecker {
	hc := &HistoryChecker{
		rows: make(map[rowKey]*rowHistory),
	}
	for _, shard := range env.Source.Shards {
		for _, tbl := range env.Cfg.Tables {
			snap := env.Source.Tablets[shard].SnapshotRows(tbl)
			for id, val := range snap {
				hc.RecordWrite(shard, tbl, id, clustermigratesim.RowOpInsert, val)
			}
		}
	}
	return hc
}

// RecordWrite records an acknowledged INSERT, UPDATE, or DELETE for (table, rowID).
func (h *HistoryChecker) RecordWrite(_ string, table string, rowID int64, op clustermigratesim.RowOp, payload string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	k := rowKey{table: table, rowID: rowID}
	rh, ok := h.rows[k]
	if !ok {
		rh = &rowHistory{
			validValues: make(map[string]int64),
		}
		h.rows[k] = rh
	}
	rh.latestVersion++
	switch op {
	case clustermigratesim.RowOpDelete:
		rh.latestFound = false
		rh.latestValue = ""
	default:
		rh.latestFound = true
		rh.latestValue = payload
		rh.validValues[payload] = rh.latestVersion
	}
}

// SyncFromOracle refreshes latestVersion/latestFound/latestValue for any writes
// committed out-of-band (such as drained in-flight transactions).
func (h *HistoryChecker) SyncFromOracle(env *clustermigratesim.SimEnv, shard, table string, rowID int64) {
	wantVal, wantExists := env.ExpectedRowSnapshot(shard, table, rowID)
	h.mu.Lock()
	defer h.mu.Unlock()
	k := rowKey{table: table, rowID: rowID}
	rh, ok := h.rows[k]
	if !ok {
		if !wantExists {
			return
		}
		rh = &rowHistory{validValues: make(map[string]int64)}
		h.rows[k] = rh
	}
	if rh.latestFound != wantExists || rh.latestValue != wantVal {
		rh.latestVersion++
		rh.latestFound = wantExists
		rh.latestValue = wantVal
		if wantExists {
			rh.validValues[wantVal] = rh.latestVersion
		}
	}
}

// VerifyRead checks a client read outcome against strict serializability,
// monotonic PRIMARY reads, and no-phantom-value invariants.
func (h *HistoryChecker) VerifyRead(
	env *clustermigratesim.SimEnv,
	gate *clustermigratesim.SimVTGate,
	shard, table string,
	out clustermigratesim.ReadOutcome,
) error {
	if out.Err != nil {
		return nil
	}
	h.SyncFromOracle(env, shard, table, out.RowID)

	wantVal, wantExists := env.ExpectedRowSnapshot(shard, table, out.RowID)

	// Check whether the routed cluster is currently the live writable owner for
	// this table (a stale vtgate pointing at a fenced/non-owning cluster may
	// lag behind until its SrvVSchema refreshes, which is expected).
	routedShard := env.ShardForRowID(out.RoutedCluster, out.RowID)
	var routedTablet *clustermigratesim.SimTablet
	if out.RoutedCluster == "source" {
		routedTablet = env.Source.Tablets[routedShard]
	} else {
		routedTablet = env.Target.Tablets[routedShard]
	}
	routedWritable := routedTablet != nil && routedTablet.HasTable(table) && !routedTablet.IsDenied(table)

	h.mu.Lock()
	defer h.mu.Unlock()
	k := rowKey{table: table, rowID: out.RowID}
	rh := h.rows[k]

	if out.Found {
		if rh == nil {
			return fmt.Errorf("INVARIANT NoPhantomReads VIOLATED: %s read via %s/%s on %s/%s/%s row=%d returned phantom value %q (key never written)",
				out.TabletType, gate.Cluster, gate.Cell, out.RoutedCluster, shard, table, out.RowID, out.Value)
		}
		if _, known := rh.validValues[out.Value]; !known {
			return fmt.Errorf("INVARIANT NoPhantomReads VIOLATED: %s read via %s/%s on %s/%s/%s row=%d returned never-committed value %q",
				out.TabletType, gate.Cluster, gate.Cell, out.RoutedCluster, shard, table, out.RowID, out.Value)
		}
	}

	// Because ReadRow enforces demoted and tabletDenied on PRIMARY tablets,
	// ANY successful PRIMARY read MUST be strictly serializable and monotonic.
	if out.TabletType == topodatapb.TabletType_PRIMARY {
		if !routedWritable {
			return fmt.Errorf("INVARIANT NoStalePrimaryRead VIOLATED: PRIMARY read via %s/%s succeeded on non-writable %s/%s/%s row=%d",
				gate.Cluster, gate.Cell, out.RoutedCluster, shard, table, out.RowID)
		}
		if out.Found != wantExists || (out.Found && out.Value != wantVal) {
			return fmt.Errorf("INVARIANT StrictSerializability VIOLATED: PRIMARY read via %s/%s on %s/%s/%s row=%d got (found=%v val=%q), want (found=%v val=%q)",
				gate.Cluster, gate.Cell, out.RoutedCluster, shard, table, out.RowID, out.Found, out.Value, wantExists, wantVal)
		}
		if rh != nil && out.Found {
			ver := rh.validValues[out.Value]
			if ver < rh.maxObservedPrimaryVersion {
				return fmt.Errorf("INVARIANT MonotonicPrimaryReads VIOLATED: PRIMARY read on %s/%s row=%d went backwards (ver=%d < max=%d)",
					shard, table, out.RowID, ver, rh.maxObservedPrimaryVersion)
			}
			rh.maxObservedPrimaryVersion = ver
		}
	}

	return nil
}
