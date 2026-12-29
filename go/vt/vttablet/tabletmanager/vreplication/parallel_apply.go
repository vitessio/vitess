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

package vreplication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/constants/sidecar"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// recoverParallelApply is a defer helper used by every goroutine the parallel
// applier spawns for vr. A panic in a worker, commitLoop, or scheduleLoop must
// not crash the entire vttablet process; it must turn into a normal error that
// propagates through the usual shutdown machinery. The callback receives the
// converted error and is expected to (a) push the error onto the orchestrator's
// error channel and (b) cancel the shared context so sibling goroutines
// unwind promptly. Passing nil for cb is allowed when the caller already
// returns an error it will examine itself.
func recoverParallelApply(vr *vreplicator, name string, cb func(err error)) {
	r := recover()
	if r == nil {
		return
	}
	stack := debug.Stack()
	log.Error("parallel apply goroutine panicked", vr.logAttrs(
		slog.String("goroutine", name),
		slog.Any("panic", r),
		slog.String("stack", string(stack)),
	)...)
	err := vterrors.Errorf(vtrpcpb.Code_INTERNAL, "parallel apply: %s panicked: %v", name, r)
	if cb != nil {
		cb(err)
	}
}

type applyTxnPayload struct {
	// pos is the GTID position to record when committing this transaction.
	pos replication.Position
	// timestamp is the source binlog timestamp, used for lag calculation
	// and the time_updated column in _vt.vreplication.
	timestamp int64
	// mustSave forces an immediate position save (e.g., stop position reached
	// or time-based flush bound exceeded).
	mustSave bool
	// events holds the VEvents that make up this transaction's data.
	// For row transactions these are ROW/FIELD events; for commitOnly
	// transactions this is typically a single DDL, OTHER, or COMMIT event.
	events []*binlogdatapb.VEvent
	// rowOnly is true when the transaction contains only ROW and FIELD events
	// (no DDL, OTHER, or JOURNAL). Row-only transactions can have writesets
	// computed for parallel conflict detection, unless they have a FIELD
	// event, which replaces a table's plan: then they run alone.
	rowOnly bool
	// commitOnly is true for transactions that are applied by the commitLoop
	// on the main connection rather than by a worker (DDL, OTHER, JOURNAL,
	// position-only saves). Workers forward these directly to commitCh
	// without applying events or waiting on txn.done.
	commitOnly bool
	// applyGen is the abort generation (see applyScheduler.abortGen) at which
	// the worker began applying this transaction, so the commitLoop can tell
	// whether an abort covers it.
	applyGen int64
	// aborted is set by the commitLoop when it rolled this worker
	// transaction back, for a commit-order deadlock abort or because its
	// commit waited too long for a lock; it is applied again when its turn to
	// commit comes.
	aborted bool
	// updatePosOnly is true for position-only saves (idle timeout flush).
	// The commitLoop calls updatePos without applying any events.
	updatePosOnly bool
	// query/commit/client are the DB connection functions for this transaction.
	// For worker transactions, these are set by the worker after applying events.
	// For commitOnly transactions, these point to the main vplayer connection.
	query  func(ctx context.Context, sql string) (*sqltypes.Result, error)
	commit func() error
	client *vdbClient
	// Pre-computed during scheduling so commitLoop doesn't need to scan
	// all events to find the last qualifying timestamp for lag calculation.
	// Zero means no qualifying event was found.
	lastEventTimestamp   int64
	lastEventCurrentTime int64
}

var (
	applyTxnPool = sync.Pool{
		New: func() any { return new(applyTxn) },
	}
	applyTxnPayloadPool = sync.Pool{
		New: func() any { return new(applyTxnPayload) },
	}
)

// acquireApplyTxn gets an applyTxn from the pool with a fresh done channel.
// A fresh channel is allocated each time (not reused from the pool) because
// the worker captures a reference to the done channel via pendingDone before
// the txn is returned to the pool. If the channel were reused, the worker's
// pendingDone and the new txn's done would alias the same channel, and the
// drain here would steal the signal intended for the worker.
func acquireApplyTxn() *applyTxn {
	txn := applyTxnPool.Get().(*applyTxn)
	txn.done = make(chan struct{}, 1)
	return txn
}

// acquireApplyTxnPayload gets an applyTxnPayload from the pool.
func acquireApplyTxnPayload() *applyTxnPayload {
	return applyTxnPayloadPool.Get().(*applyTxnPayload)
}

// releaseApplyTxn returns an applyTxn and its payload to their pools.
// Must only be called after commitLoop has fully processed the txn.
func releaseApplyTxn(txn *applyTxn) {
	if txn.payload != nil {
		p := txn.payload
		*p = applyTxnPayload{}
		applyTxnPayloadPool.Put(p)
	}
	// Zero out the txn completely (including done channel). acquireApplyTxn
	// always creates a fresh done channel, so there's nothing to preserve.
	*txn = applyTxn{}
	applyTxnPool.Put(txn)
}

type postDDLStalePlan struct {
	stalePlan      *TablePlan
	refreshedPlans map[string]*TablePlan
	allowDisappear bool
}

// clonePostDDLStalePlan deep-copies the refreshed-name set so scheduler and
// commitLoop state can evolve independently without sharing inner maps.
func clonePostDDLStalePlan(stale postDDLStalePlan) postDDLStalePlan {
	clone := stale
	if len(stale.refreshedPlans) == 0 {
		return clone
	}
	clone.refreshedPlans = make(map[string]*TablePlan, len(stale.refreshedPlans))
	maps.Copy(clone.refreshedPlans, stale.refreshedPlans)
	return clone
}

// clonePostDDLStalePlans returns a detached copy of the current barrier state.
func clonePostDDLStalePlans(src map[string]postDDLStalePlan) map[string]postDDLStalePlan {
	if len(src) == 0 {
		return nil
	}
	cloned := make(map[string]postDDLStalePlan, len(src))
	for name, stale := range src {
		cloned[name] = clonePostDDLStalePlan(stale)
	}
	return cloned
}

// cloneDroppedTables mirrors clonePostDDLStalePlans for the dropped-table set:
// scheduler and commitLoop evolve independent copies so a resync between them
// does not alias their inner maps.
func cloneDroppedTables(src map[string]struct{}) map[string]struct{} {
	if len(src) == 0 {
		return nil
	}
	cloned := make(map[string]struct{}, len(src))
	for name := range src {
		cloned[name] = struct{}{}
	}
	return cloned
}

// canonicalPostDDLTableKey resolves the exact map key that corresponds to a
// DDL-parsed table name. MySQL identifiers can arrive in inconsistent casing
// between binlog events, the parser, and cached plans; without this
// reconciliation, barrier bookkeeping would silently miss entries because of
// a case mismatch.
func canonicalPostDDLTableKey[T any](entries map[string]T, name string) string {
	if name == "" {
		return ""
	}
	if _, ok := entries[name]; ok {
		return name
	}
	for candidate := range entries {
		if strings.EqualFold(candidate, name) {
			return candidate
		}
	}
	return name
}

// postDDLTableKeyMatches compares two table names case-insensitively so that
// binlog-event names and tracked barrier names line up regardless of the DDL's
// original casing.
func postDDLTableKeyMatches(a, b string) bool {
	return a != "" && b != "" && strings.EqualFold(a, b)
}

// snapshotPostDDLStalePlans widens an unknown-DDL barrier to all currently
// live plans except names already known to have been dropped.
func snapshotPostDDLStalePlans(tablePlans map[string]*TablePlan, droppedTables map[string]struct{}) map[string]postDDLStalePlan {
	if len(tablePlans) == 0 {
		return nil
	}
	tracked := make(map[string]postDDLStalePlan, len(tablePlans))
	for name, plan := range tablePlans {
		if _, dropped := droppedTables[canonicalPostDDLTableKey(droppedTables, name)]; dropped {
			continue
		}
		tracked[name] = postDDLStalePlan{
			stalePlan:      plan,
			refreshedPlans: map[string]*TablePlan{name: plan},
		}
	}
	if len(tracked) == 0 {
		return nil
	}
	return tracked
}

// addPostDDLStalePlan registers a stale plan along with the refreshed table
// names whose FIELD event will satisfy the barrier. Centralizes the
// canonical-key, dropped-table, and missing-plan checks so
// extractDDLAffectedTables can emit consistent entries across CREATE / RENAME /
// ALTER / DROP without duplicating those rules per case.
func addPostDDLStalePlan(tracked map[string]postDDLStalePlan, tablePlans map[string]*TablePlan, droppedTables map[string]struct{}, allowDroppedRefreshedNames bool, staleName string, refreshedNames ...string) {
	staleName = canonicalPostDDLTableKey(tablePlans, staleName)
	if _, dropped := droppedTables[canonicalPostDDLTableKey(droppedTables, staleName)]; dropped {
		return
	}
	plan, ok := tablePlans[staleName]
	if !ok {
		return
	}
	entry := postDDLStalePlan{
		stalePlan:      plan,
		refreshedPlans: make(map[string]*TablePlan, len(refreshedNames)),
	}
	for _, refreshedName := range refreshedNames {
		if refreshedName == "" {
			continue
		}
		refreshedName = canonicalPostDDLTableKey(tablePlans, refreshedName)
		if !allowDroppedRefreshedNames && refreshedName != staleName {
			if _, dropped := droppedTables[canonicalPostDDLTableKey(droppedTables, refreshedName)]; dropped {
				continue
			}
		}
		if tablePlans == nil {
			continue
		}
		entry.refreshedPlans[refreshedName] = tablePlans[refreshedName]
	}
	if len(entry.refreshedPlans) == 0 {
		return
	}
	tracked[staleName] = entry
}

// extractDDLAffectedTables parses a DDL statement and returns the tracked stale
// plans plus the table names whose future FIELD refresh can satisfy each entry.
// The caller uses this to keep the stale-plan barrier scoped to the plans that
// actually matter for the DDL, including rename operations where the refreshed
// FIELD arrives under a different table name.
func extractDDLAffectedTables(sql string, parser *sqlparser.Parser, tablePlans map[string]*TablePlan, droppedTables map[string]struct{}) (map[string]postDDLStalePlan, bool) {
	stmt, err := parser.ParseStrictDDL(sql)
	if err != nil {
		tracked := snapshotPostDDLStalePlans(tablePlans, droppedTables)
		return tracked, len(tracked) != 0
	}
	ddlStmt, ok := stmt.(sqlparser.DDLStatement)
	if !ok {
		tracked := snapshotPostDDLStalePlans(tablePlans, droppedTables)
		return tracked, len(tracked) != 0
	}
	tracked := make(map[string]postDDLStalePlan)
	switch stmt := ddlStmt.(type) {
	case *sqlparser.CreateTable:
		// A same-name recreate can arrive before FIELD refreshes the live plan.
		// Keep the stale pre-drop plan tracked until the new FIELD replaces it.
		addPostDDLStalePlan(tracked, tablePlans, nil, true, stmt.Table.Name.String(), stmt.Table.Name.String())
	case *sqlparser.RenameTable:
		for _, pair := range stmt.TablePairs {
			addPostDDLStalePlan(tracked, tablePlans, droppedTables, true, pair.FromTable.Name.String(), pair.ToTable.Name.String())
		}
	case *sqlparser.AlterTable:
		refreshedNames := []string{stmt.Table.Name.String()}
		allowDroppedRefreshedNames := false
		for _, option := range stmt.AlterOptions {
			if rename, ok := option.(*sqlparser.RenameTableName); ok {
				refreshedNames = []string{rename.Table.Name.String()}
				allowDroppedRefreshedNames = true
			}
		}
		addPostDDLStalePlan(tracked, tablePlans, droppedTables, allowDroppedRefreshedNames, stmt.Table.Name.String(), refreshedNames...)
	case *sqlparser.DropTable:
		for _, table := range stmt.FromTables {
			if table.IsEmpty() {
				continue
			}
			name := canonicalPostDDLTableKey(tablePlans, table.Name.String())
			addPostDDLStalePlan(tracked, tablePlans, nil, true, name, name)
			entry := tracked[name]
			entry.allowDisappear = true
			tracked[name] = entry
		}
	default:
		for _, table := range ddlStmt.AffectedTables() {
			if table.IsEmpty() {
				continue
			}
			name := table.Name.String()
			addPostDDLStalePlan(tracked, tablePlans, droppedTables, false, name, name)
		}
	}
	if len(tracked) == 0 {
		return nil, false
	}
	return tracked, false
}

// extractDroppedTables pulls the set of DROP TABLE names out of a DDL. A stale
// plan for a dropped table will never be satisfied by a future FIELD refresh,
// so the barrier has to allow those plans to simply disappear rather than
// stall the pipeline waiting for a refresh that will never arrive.
func extractDroppedTables(sql string, parser *sqlparser.Parser) map[string]struct{} {
	stmt, err := parser.ParseStrictDDL(sql)
	if err != nil {
		return nil
	}
	dropped := map[string]struct{}{}
	switch stmt := stmt.(type) {
	case *sqlparser.DropTable:
		for _, table := range stmt.FromTables {
			if table.IsEmpty() {
				continue
			}
			dropped[strings.ToLower(table.Name.String())] = struct{}{}
		}
	}
	if len(dropped) == 0 {
		return nil
	}
	return dropped
}

// retireResolvedPostDDLTablePlans removes stale rename-source plans once the
// rename barrier is fully satisfied. This keeps later unknown-DDL snapshots
// from tracking names that no longer exist, while preserving fail-closed
// behavior until the rename target actually refreshes.
func retireResolvedPostDDLTablePlans(tablePlans map[string]*TablePlan, stalePlans map[string]postDDLStalePlan) bool {
	retired := false
	for staleName, stale := range stalePlans {
		if stale.stalePlan == nil {
			continue
		}
		if _, recreated := stale.refreshedPlans[staleName]; recreated {
			continue
		}
		if tablePlans[staleName] != stale.stalePlan {
			continue
		}
		delete(tablePlans, staleName)
		retired = true
	}
	return retired
}

// resolvedPostDDLStalePlans returns the subset of barrier entries whose
// refreshed plans have already arrived (or, for DROP entries, whose name now
// appears in droppedTables). Callers use this to retire resolved entries from
// shared state while still-unresolved ones remain active.
func resolvedPostDDLStalePlans(tablePlans map[string]*TablePlan, droppedTables map[string]struct{}, stalePlans map[string]postDDLStalePlan) map[string]postDDLStalePlan {
	if len(stalePlans) == 0 {
		return nil
	}
	resolved := make(map[string]postDDLStalePlan, len(stalePlans))
	for name, stale := range stalePlans {
		if stale.allowDisappear {
			if _, ok := droppedTables[canonicalPostDDLTableKey(droppedTables, name)]; ok {
				resolved[name] = clonePostDDLStalePlan(stale)
				continue
			}
		}
		allRefreshed := true
		for refreshedName, priorPlan := range stale.refreshedPlans {
			refreshedPlan, ok := tablePlans[canonicalPostDDLTableKey(tablePlans, refreshedName)]
			if !ok || refreshedPlan == priorPlan {
				allRefreshed = false
				break
			}
		}
		if allRefreshed {
			resolved[name] = clonePostDDLStalePlan(stale)
		}
	}
	if len(resolved) == 0 {
		return nil
	}
	return resolved
}

// mergePostDDLStalePlans union-merges two barrier maps so a resync between
// scheduler and commitLoop preserves every refreshed name that either side
// observed. Losing an entry here would leave a rename or same-name recreate's
// barrier unsatisfiable.
func mergePostDDLStalePlans(dst, src map[string]postDDLStalePlan) map[string]postDDLStalePlan {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(map[string]postDDLStalePlan, len(src))
	}
	for name, stale := range src {
		existing, ok := dst[name]
		if !ok {
			dst[name] = clonePostDDLStalePlan(stale)
			continue
		}
		merged := existing
		if merged.stalePlan == nil {
			merged.stalePlan = stale.stalePlan
		}
		if len(stale.refreshedPlans) != 0 {
			if merged.refreshedPlans == nil {
				merged.refreshedPlans = make(map[string]*TablePlan, len(existing.refreshedPlans)+len(stale.refreshedPlans))
				maps.Copy(merged.refreshedPlans, existing.refreshedPlans)
			}
			for refreshedName, refreshedPlan := range stale.refreshedPlans {
				if _, ok := merged.refreshedPlans[refreshedName]; !ok {
					merged.refreshedPlans[refreshedName] = refreshedPlan
				}
			}
		}
		merged.allowDisappear = merged.allowDisappear || stale.allowDisappear
		dst[name] = merged
	}
	return dst
}

// extractDDLRenameTargets pulls the from→to pairs out of a RENAME TABLE or
// ALTER TABLE ... RENAME so barrier entries can be retargeted: the FIELD event
// that satisfies the stale plan will now arrive under the destination table
// name, and the watched refreshed-name has to follow.
func extractDDLRenameTargets(sql string, parser *sqlparser.Parser) map[string]string {
	stmt, err := parser.ParseStrictDDL(sql)
	if err != nil {
		return nil
	}
	renames := map[string]string{}
	switch stmt := stmt.(type) {
	case *sqlparser.RenameTable:
		for _, pair := range stmt.TablePairs {
			fromName := strings.ToLower(pair.FromTable.Name.String())
			toName := strings.ToLower(pair.ToTable.Name.String())
			if fromName == "" || toName == "" {
				continue
			}
			renames[fromName] = toName
		}
	case *sqlparser.AlterTable:
		for _, option := range stmt.AlterOptions {
			rename, ok := option.(*sqlparser.RenameTableName)
			if !ok {
				continue
			}
			fromName := strings.ToLower(stmt.Table.Name.String())
			toName := strings.ToLower(rename.Table.Name.String())
			if fromName == "" || toName == "" {
				continue
			}
			renames[fromName] = toName
		}
	}
	if len(renames) == 0 {
		return nil
	}
	return renames
}

// uniqueKeyColumnsEqual reports whether two per-index unique-key column lists
// are identical (same number of indexes, each with the same ordered columns).
func uniqueKeyColumnsEqual(a, b [][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !slices.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// shouldPublishExecIgnoreDDLBarrier decides whether an ALTER that adds or
// drops a unique secondary index has actually changed the cached plan's
// writeset state — either its force-serialize (HasExtraUniqueSecondary) flag
// or its hashable unique-key column lists. When the state changes, an
// ExecIgnore barrier must be published so rows planned under the old state do
// not leak into execution under the new one. Returning false means the ALTER
// does not touch correctness-relevant plan state and the barrier can be
// skipped.
func shouldPublishExecIgnoreDDLBarrier(ctx context.Context, vp *vplayer, statement string) (bool, error) {
	if vp == nil || vp.vr == nil || vp.vr.vre == nil || vp.vr.vre.env == nil {
		return false, nil
	}
	parser := vp.vr.vre.env.Parser()
	stmt, err := parser.ParseStrictDDL(statement)
	if err != nil {
		return false, nil
	}
	alter, ok := stmt.(*sqlparser.AlterTable)
	if !ok || alter.Table.IsEmpty() {
		return false, nil
	}
	tableName := alter.Table.Name.String()
	vp.tablePlansMu.RLock()
	cachedPlan := vp.tablePlans[canonicalPostDDLTableKey(vp.tablePlans, tableName)]
	vp.tablePlansMu.RUnlock()
	if cachedPlan == nil {
		return false, nil
	}
	for _, option := range alter.AlterOptions {
		switch option := option.(type) {
		case *sqlparser.AddIndexDefinition:
			if option.IndexDefinition == nil || option.IndexDefinition.Info == nil || !option.IndexDefinition.Info.IsUnique() {
				continue
			}
			uniqueKeys, serializeReason, err := vp.vr.writesetUniqueKeys(
				ctx, cachedPlan.TargetName, cachedPlan)
			if err != nil {
				return false, err
			}
			return (serializeReason != "") != cachedPlan.HasExtraUniqueSecondary ||
				!uniqueKeyColumnsEqual(uniqueKeys, cachedPlan.UniqueKeyColumns), nil
		case *sqlparser.DropKey:
			if option.Type != sqlparser.NormalKeyType && option.Type != sqlparser.ConstraintType {
				continue
			}
			uniqueKeys, serializeReason, err := vp.vr.writesetUniqueKeys(
				ctx, cachedPlan.TargetName, cachedPlan)
			if err != nil {
				return false, err
			}
			return (serializeReason != "") != cachedPlan.HasExtraUniqueSecondary ||
				!uniqueKeyColumnsEqual(uniqueKeys, cachedPlan.UniqueKeyColumns), nil
		}
	}
	return false, nil
}

// rebuildPostDDLTablePlans lifts the post-DDL barrier when the DDL commits, for
// each table that the DDL changed in place, instead of waiting for the table's
// next FIELD event, which comes only with its next row event and so can take a
// long time for a table that is rarely written.
//
// The target's live schema enters a table plan only through the unique-key
// analysis. The rest of the plan comes from the source's fields and from the
// plan and column info built when the stream started, which the DDL does not
// change. If the
// DDL changed the source table's fields, the source sends a FIELD event with
// its next row event for the table, and that event rebuilds the plan from the
// new fields. So the current plan with its unique-key analysis redone is the
// plan that a FIELD event with unchanged fields would build.
//
// These tables keep the barrier until their FIELD event arrives:
//   - a renamed table, as only the source's fields can build the plan for its
//     new name, unless a later DDL renames it back;
//   - every table after an unparsed DDL, which may have renamed or recreated
//     any of them;
//   - a dropped table, and one recreated after a drop: its name counts as
//     dropped until its FIELD event, so a later DDL on it is not tracked, and
//     only this barrier makes that FIELD event redo the unique-key analysis;
//   - a table whose target schema cannot be read.
//
// Callers hold serialMu.
func (vp *vplayer) rebuildPostDDLTablePlans(ctx context.Context) {
	if vp.postDDLConservative {
		return
	}
	for name, stale := range vp.postDDLStalePlans {
		if _, inPlace := stale.refreshedPlans[name]; !inPlace || len(stale.refreshedPlans) != 1 {
			continue
		}
		if _, dropped := vp.postDDLDroppedTables[canonicalPostDDLTableKey(vp.postDDLDroppedTables, name)]; dropped {
			continue
		}
		vp.tablePlansMu.RLock()
		plan := vp.tablePlans[name]
		vp.tablePlansMu.RUnlock()
		if plan == nil {
			continue
		}
		rebuilt := *plan
		uniqueKeys, serializeReason, err := vp.vr.writesetUniqueKeys(
			ctx, rebuilt.TargetName, &rebuilt)
		if err != nil {
			log.Warn("Parallel apply could not rebuild a table plan after a DDL, so it waits for the table's next FIELD event",
				vp.vr.logAttrs(slog.String("table", name), slog.Any("error", err))...)
			continue
		}
		rebuilt.UniqueKeyColumns = uniqueKeys
		rebuilt.HasExtraUniqueSecondary = serializeReason != ""
		rebuilt.ExtraUniqueSecondaryReason = serializeReason
		vp.tablePlansMu.Lock()
		replaced := vp.tablePlans[name] == plan
		if replaced {
			vp.tablePlans[name] = &rebuilt
			vp.tablePlansVersion.Add(1)
		}
		vp.tablePlansMu.Unlock()
		if replaced {
			delete(vp.postDDLStalePlans, name)
		}
	}
}

// retargetPostDDLStalePlans rewrites in-flight barrier entries after a RENAME
// has landed: the FIELD refresh that satisfies each stale plan will now
// arrive under the destination name, so the watched refreshed-name must
// follow. Only the entries originally watched are retargeted, so overlapping
// rename sets do not cascade based on map iteration order.
func retargetPostDDLStalePlans(stalePlans map[string]postDDLStalePlan, renameTargets map[string]string, tablePlans map[string]*TablePlan) {
	if len(stalePlans) == 0 || len(renameTargets) == 0 {
		return
	}
	for staleName, stale := range stalePlans {
		if len(stale.refreshedPlans) == 0 {
			continue
		}
		refreshedPlans := make(map[string]*TablePlan, len(stale.refreshedPlans))
		changed := false
		for refreshedName, priorPlan := range stale.refreshedPlans {
			if toName, ok := renameTargets[canonicalPostDDLTableKey(renameTargets, refreshedName)]; ok {
				// Retarget from the original watched names only so overlapping
				// rename sets do not cascade based on map iteration order.
				toName = canonicalPostDDLTableKey(tablePlans, toName)
				refreshedPlans[toName] = tablePlans[toName]
				changed = true
				continue
			}
			refreshedPlans[refreshedName] = priorPlan
		}
		if !changed {
			continue
		}
		stale.refreshedPlans = refreshedPlans
		stalePlans[staleName] = stale
	}
}

// unresolvedPostDDLStalePlans drops entries whose replacement FIELD has already
// arrived, so only still-stale table plans participate in later scheduling.
func unresolvedPostDDLStalePlans(tablePlans map[string]*TablePlan, droppedTables map[string]struct{}, stalePlans map[string]postDDLStalePlan) map[string]postDDLStalePlan {
	if len(stalePlans) == 0 {
		return nil
	}
	unresolved := make(map[string]postDDLStalePlan, len(stalePlans))
	for name, stale := range stalePlans {
		if stale.allowDisappear {
			if _, ok := droppedTables[canonicalPostDDLTableKey(droppedTables, name)]; ok {
				continue
			}
		}
		allRefreshed := true
		for refreshedName, priorPlan := range stale.refreshedPlans {
			refreshedPlan, ok := tablePlans[canonicalPostDDLTableKey(tablePlans, refreshedName)]
			if !ok {
				allRefreshed = false
				break
			}
			if refreshedPlan == priorPlan {
				allRefreshed = false
				break
			}
		}
		if allRefreshed {
			continue
		}
		unresolved[name] = clonePostDDLStalePlan(stale)
	}
	if len(unresolved) == 0 {
		return nil
	}
	return unresolved
}

// txnTouchesPostDDLBarrier keeps known DDL barriers table-scoped while still
// letting unknown DDLs remain conservative until every tracked plan refreshes.
func txnTouchesPostDDLBarrier(events []*binlogdatapb.VEvent, stalePlans map[string]postDDLStalePlan, conservative bool) bool {
	if len(stalePlans) == 0 {
		return false
	}
	for _, event := range events {
		var tableName string
		switch event.Type {
		case binlogdatapb.VEventType_FIELD:
			if event.FieldEvent != nil {
				tableName = event.FieldEvent.TableName
			}
		case binlogdatapb.VEventType_ROW:
			if event.RowEvent != nil {
				tableName = event.RowEvent.TableName
			}
		}
		if tableName == "" {
			continue
		}
		if conservative {
			return true
		}
		for staleName, stale := range stalePlans {
			if postDDLTableKeyMatches(tableName, staleName) {
				return true
			}
			for refreshedName := range stale.refreshedPlans {
				if postDDLTableKeyMatches(tableName, refreshedName) {
					return true
				}
			}
		}
	}
	return false
}

// postDDLRefreshTargetMatchesCachedPlan reports whether the currently-cached
// plan for refreshedName is still the stale one tracked by a barrier entry.
// Callers use this to distinguish a genuine replacement (progress) from a
// no-op refresh that would not advance the barrier.
func postDDLRefreshTargetMatchesCachedPlan(stalePlans map[string]postDDLStalePlan, refreshedName string, cachedPlan *TablePlan) bool {
	for _, stale := range stalePlans {
		for trackedName, priorPlan := range stale.refreshedPlans {
			if !postDDLTableKeyMatches(trackedName, refreshedName) {
				continue
			}
			if priorPlan == cachedPlan {
				return true
			}
		}
	}
	return false
}

// mergeDroppedTables is the dropped-table counterpart to
// mergePostDDLStalePlans: a resync between scheduler and commitLoop has to
// preserve the allow-disappear bookkeeping from both sides, or a DROP
// observed by only one side could leave a barrier stuck.
func mergeDroppedTables(dst, src map[string]struct{}) map[string]struct{} {
	if len(src) == 0 {
		return dst
	}
	merged := make(map[string]struct{}, len(dst)+len(src))
	for name := range dst {
		merged[name] = struct{}{}
	}
	for name := range src {
		merged[name] = struct{}{}
	}
	return merged
}

// extractFieldRefreshTables collects the table names refreshed by FIELD
// events in a txn. Used to track the tables whose refresh has not committed
// yet (see txnTouchesPendingFieldRefresh), and the dropped ones that are live
// again.
func extractFieldRefreshTables(events []*binlogdatapb.VEvent) map[string]struct{} {
	var refreshed map[string]struct{}
	for _, event := range events {
		if event.Type != binlogdatapb.VEventType_FIELD || event.FieldEvent == nil || event.FieldEvent.TableName == "" {
			continue
		}
		if refreshed == nil {
			refreshed = make(map[string]struct{})
		}
		refreshed[event.FieldEvent.TableName] = struct{}{}
	}
	return refreshed
}

// txnTouchesPendingFieldRefresh reports whether any ROW event in the txn
// targets a table whose FIELD refresh is still queued ahead of it. Such txns
// must serialize behind the pending refresh; otherwise the worker would apply
// rows against a plan that is about to be replaced.
func txnTouchesPendingFieldRefresh(events []*binlogdatapb.VEvent, pending map[string]int) bool {
	if len(pending) == 0 {
		return false
	}
	for _, event := range events {
		if event.Type != binlogdatapb.VEventType_ROW || event.RowEvent == nil {
			continue
		}
		for tableName, count := range pending {
			if count <= 0 {
				continue
			}
			if postDDLTableKeyMatches(event.RowEvent.TableName, tableName) {
				return true
			}
		}
	}
	return false
}

// workerLocalVPlayer builds a worker-scoped shadow of the orchestrator's
// vplayer that exposes only the fields workers are allowed to share
// (tablePlans, replicatorPlan, serialMu, etc). Keeps worker code from
// reaching into main-goroutine-owned vplayer state by accident.
func workerLocalVPlayer(vp *vplayer) vplayer {
	return vplayer{
		vr:                  vp.vr,
		copyState:           vp.copyState,
		replicatorPlan:      vp.replicatorPlan,
		canAcceptStmtEvents: vp.canAcceptStmtEvents,
		tablePlansMu:        vp.tablePlansMu,
		tablePlans:          vp.tablePlans,
		tablePlansVersion:   vp.tablePlansVersion,
		batchMode:           vp.batchMode,
		phase:               vp.phase,
		serialMu:            vp.serialMu,
	}
}

// writesetErrorForcesSerialization flags the specific writeset-build errors
// (partial row image, missing streamed fields, hasher limitations like an
// unknown streamed collation) that mean we cannot prove absence of conflict
// for the txn, so it must take the serial path — which needs no writeset at
// all. Other writeset errors propagate as real failures.
func writesetErrorForcesSerialization(err error) bool {
	if vterrors.Code(err) != vtrpcpb.Code_FAILED_PRECONDITION {
		return false
	}
	return strings.Contains(err.Error(), "partial row image on table ") ||
		strings.Contains(err.Error(), "not in streamed fields") ||
		strings.Contains(err.Error(), "no usable writeset identity") ||
		strings.Contains(err.Error(), "streamed field metadata mismatch") ||
		strings.Contains(err.Error(), "unknown collation ") ||
		strings.Contains(err.Error(), "has no space weight") ||
		strings.Contains(err.Error(), "hashes under a streamed collation") ||
		strings.Contains(err.Error(), "differs from the streamed type")
}

// computeLastEventTimestamp scans events in reverse to find the last event
// with a non-zero timestamp that isn't a throttled heartbeat. Returns the
// timestamp and currentTime from that event, or (0, 0) if none qualifies.
func computeLastEventTimestamp(events []*binlogdatapb.VEvent) (timestamp, currentTime int64) {
	for _, ev := range slices.Backward(events) {
		if ev.Timestamp == 0 {
			continue
		}
		if ev.Type == binlogdatapb.VEventType_HEARTBEAT && ev.Throttled {
			continue
		}
		return ev.Timestamp, ev.CurrentTime
	}
	return 0, 0
}

// txnNeedsWorker reports whether a transaction has work for a worker connection.
func txnNeedsWorker(events []*binlogdatapb.VEvent) bool {
	for _, ev := range events {
		if ev.Type != binlogdatapb.VEventType_ROWS_QUERY {
			return true
		}
	}
	return false
}

// txnHasRows reports whether a transaction has a row change to apply. One whose
// rows the filter dropped can still have a FIELD event, because the source sends
// that before it filters the rows. Statements don't count: the applier skips some
// of them without changing any rows, and the others run alone anyway.
func txnHasRows(events []*binlogdatapb.VEvent) bool {
	return slices.ContainsFunc(events, func(event *binlogdatapb.VEvent) bool {
		return event.Type == binlogdatapb.VEventType_ROW
	})
}

// applyEventsParallel is the top-level orchestrator for the parallel applier.
// It creates N worker goroutines and a commitLoop goroutine, then runs
// scheduleLoop on the calling goroutine. On exit, it tears down the pipeline
// in order: close scheduler → wait workers → close commitCh → wait commitLoop.
func (vp *vplayer) applyEventsParallel(ctx context.Context, relay *relayLog) error {
	workerCount := vp.vr.workflowConfig.ParallelReplicationWorkers
	if workerCount <= 1 {
		return vp.applyEvents(ctx, relay)
	}

	// Mirror the serial applier: reset lag stats to MaxInt64 when we exit,
	// signalling that replication is no longer running.
	defer vp.vr.stats.ReplicationLagSeconds.Store(math.MaxInt64)
	defer vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, math.MaxInt64)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}

	// The workers save the positions of their transactions themselves, so the
	// stream's main connection can be idle for as long as the stream is busy.
	if err := setParallelWaitTimeout(vp.vr.dbClient); err != nil {
		return err
	}

	scheduler := newApplyScheduler(ctx)
	// Buffer 4x worker count to decouple worker throughput from commit
	// latency. Workers block when commitCh is full, stalling the pipeline.
	commitCh := make(chan *applyTxn, workerCount*4)
	// Cap total ordered work in the parallel pipeline to approximately one
	// applying transaction per worker plus the commit buffer. This provides
	// end-to-end backpressure when commitLoop is stalled on an early order.
	scheduler.maxOutstandingOrders = int64(workerCount + cap(commitCh))
	// Bound the same window by size too, so large transactions cannot hold
	// many times the relay log's size in memory.
	scheduler.maxOutstandingBytes = maxOutstandingTxnBytes
	applyErr := make(chan error, 2)
	commitLoopErr := make(chan error, 1)
	workerErr := make(chan error, workerCount)

	workers := make([]*applyWorker, 0, workerCount)
	// Register the defer BEFORE the creation loop so that if creating
	// worker N fails, workers 0..N-1 are still closed. Without this,
	// a partial creation failure would leak DB connections.
	defer func() {
		for _, worker := range workers {
			worker.close()
		}
	}()
	for range workerCount {
		worker, err := newApplyWorker(ctx, vp.vr)
		if err != nil {
			return err
		}
		workers = append(workers, worker)
	}

	// Query FK constraints from the target database so that we can
	// generate writeset keys that create conflicts between child and
	// parent table transactions, preventing FK constraint violations
	// during parallel apply. Query its triggers too, to serialize the
	// transactions that fire them.
	//
	// Fail closed: if we can't read this metadata we cannot know whether
	// the schema has FK constraints or triggers that require cross-table
	// ordering. Continuing with fkRefs=nil would silently degrade to
	// PK-only writeset scheduling and could reorder parent/child
	// transactions. Return the error so the workflow retries via the normal
	// retry path.
	if err := vp.loadCrossTableDependencies(ctx); err != nil {
		if ctx.Err() != nil {
			// The stream stopped, which is not an error (see below).
			return nil
		}
		return vterrors.Wrapf(err, "parallel apply: failed to query FK and trigger metadata from %q", vp.vr.dbClient.DBName())
	}
	if len(vp.fkRefs) > 0 {
		for table, refs := range vp.fkRefs {
			for _, ref := range refs {
				log.Info("Parallel apply: FK ref", vp.vr.logAttrs(slog.String("child", table), slog.String("parent", ref.ParentTable), slog.Any("childCols", ref.ChildColumnNames), slog.Any("referencedCols", ref.ReferencedColumnNames))...)
				if ref.HashIncompatible {
					log.Warn("Parallel apply: FK column definitions differ in a way writeset hashing cannot match; transactions on both tables will serialize", vp.vr.logAttrs(
						slog.String("child", table), slog.String("parent", ref.ParentTable),
						slog.Any("childCols", ref.ChildColumnNames), slog.Any("referencedCols", ref.ReferencedColumnNames))...)
				}
			}
		}
	} else {
		log.Info("Parallel apply: no FK refs found", vp.vr.logAttrs(slog.String("db", vp.vr.dbClient.DBName()))...)
	}

	log.Info("Parallel applier started", vp.vr.logAttrs(slog.Int("workers", workerCount))...)

	// sendWorkerErr is a non-blocking send to workerErr. The channel is
	// buffered to workerCount, so in normal operation this always succeeds;
	// the non-blocking form is defensive against test hooks or double-send
	// scenarios and mirrors the convention used elsewhere in this package.
	sendWorkerErr := func(err error) {
		select {
		case workerErr <- err:
		default:
		}
		cancel()
	}
	sendCommitLoopErr := func(err error) {
		select {
		case commitLoopErr <- err:
		default:
		}
		cancel()
	}

	var wg sync.WaitGroup
	for i := range workerCount {
		worker := workers[i]
		workerIdx := i
		wg.Go(func() {
			// Recover from panics so a buggy event or driver crash does not
			// tear down the entire vttablet process. The recovered error is
			// routed through the same path as a normal worker error.
			defer recoverParallelApply(vp.vr, fmt.Sprintf("worker %d", workerIdx), sendWorkerErr)
			err := vp.workerLoop(ctx, scheduler, commitCh, worker)
			if err != nil && err != io.EOF {
				sendWorkerErr(err)
			}
		})
	}

	commitDone := make(chan struct{})
	go func() {
		defer close(commitDone)
		// Recover from panics so a buggy commit path does not tear down the
		// entire vttablet process. The recovered error is routed through the
		// same path as a normal commitLoop error.
		defer recoverParallelApply(vp.vr, "commitLoop", sendCommitLoopErr)
		if err := vp.commitLoop(ctx, scheduler, commitCh); err != nil {
			commitLoopErr <- err
			// Always cancel context when commitLoop exits with an error,
			// including io.EOF (stop position reached). This ensures
			// scheduleLoop and workers shut down promptly instead of
			// blocking on a commitCh that has no reader.
			cancel()
		}
	}()

	// Recover from panics in scheduleLoop so they become a normal applyErr
	// rather than crashing the process. Routed to applyErr via the closure.
	var schedulePanicErr error
	func() {
		defer recoverParallelApply(vp.vr, "scheduleLoop", func(err error) {
			schedulePanicErr = err
			cancel()
		})
		schedulePanicErr = vp.scheduleLoop(ctx, relay, scheduler)
	}()
	schedErr := schedulePanicErr
	if schedErr != nil {
		applyErr <- schedErr
	}

	scheduler.close()
	wg.Wait()
	close(commitCh)
	<-commitDone
	select {
	case err := <-commitLoopErr:
		if err == io.EOF {
			return nil
		}
		applyErr <- err
	default:
	}

	// Now that commitLoop is done, it's safe to rollback any leftover
	// transaction on the main connection. This must happen after commitDone
	// because commitOnlyTxn in the commitLoop also uses the main connection.
	vp.vr.dbClient.Rollback()

	// Drain all errors and prioritize real failures over io.EOF/context.Canceled.
	// We must always inspect workerErr too: teardown after a worker failure makes
	// scheduleLoop/commitLoop commonly return io.EOF/context.Canceled, and those
	// benign shutdown signals must not mask the original worker error.
	var realErrs []error
	var hasEOF bool
	var hasCanceled bool
	classifyErr := func(err error) {
		if err == nil {
			return
		}
		if err == io.EOF {
			hasEOF = true
			return
		}
		if errors.Is(err, context.Canceled) {
			hasCanceled = true
			return
		}
		realErrs = append(realErrs, err)
	}
	// Drain the worker errors first: a worker's failure is the root cause of
	// the errors its teardown then raises in the commitLoop.
drainWorkerErrs:
	for {
		select {
		case err := <-workerErr:
			classifyErr(err)
		default:
			break drainWorkerErrs
		}
	}
drainApplyErrs:
	for {
		select {
		case err := <-applyErr:
			classifyErr(err)
		default:
			break drainApplyErrs
		}
	}
	switch len(realErrs) {
	case 0:
	case 1:
		return realErrs[0]
	default:
		// Keep the first error's code: the controller decides from it
		// whether the error is terminal, and errors.Join hides it.
		return vterrors.Errorf(vterrors.Code(realErrs[0]), "%v", errors.Join(realErrs...))
	}
	// Convert io.EOF (stop position reached) and context.Canceled (shutdown)
	// to nil. fetchAndApply's caller treats nil from applyEventsParallel
	// the same as io.EOF from the serial path — it stops the controller
	// without retrying.
	if hasEOF || hasCanceled {
		return nil
	}
	return nil
}

// maxBatchedCommitsPerWorker times the number of workers is how many source
// transactions the parallel applier merges, at most, into one transaction on
// the target. A batch also ends with the relay log fetch, which often holds
// fewer transactions than the limit when their rows are large.
//
// The commitLoop commits one transaction at a time, so each commit costs the
// whole stream its latency (a binlog sync, a semi-sync acknowledgement). With
// a low limit the stream is then much slower than the serial applier, which
// merges every transaction in a fetch. The price is parallelism: the larger
// the batches, the likelier they conflict, above all on tables with foreign
// keys, which makes the workers wait for each other. That can cost some speed
// when rows are expensive to apply, but far less than many slow commits do.
//
// A batch also runs alone as a whole when one of its transactions has to, so a
// small share of those can cost most of the parallelism. Ending the batch
// around them would keep the other transactions parallel, but it adds up to two
// commits for each of them, which costs more than it saves when they are
// frequent, above all when commits are slow.
const maxBatchedCommitsPerWorker = 64

// openTxnRelayLogs times the relay log's size is how much of a source
// transaction that is still arriving the parallel applier keeps, at most, after
// a fetch. Past that, it applies the transaction as it arrives, on the main
// connection, like the serial applier (see applyEventsOnMainConn).
//
// A worker applies a transaction only once all of it has arrived, and rolls it
// back when the stream fails. While it applies a large one, the transactions
// that follow fill the scheduler and then the relay log. If that lasts longer
// than vplayerProgressDeadline, the stream fails, and the next run starts the
// same transaction again, so it might never commit. Applying a transaction as
// it arrives keeps draining the relay log instead. In batch mode, the rows that
// fit in one packet are only sent with the COMMIT, which can still stall the
// stream, but the transaction then commits, as with the serial applier.
//
// The price is parallelism: such a transaction doesn't overlap with any other.
// So the limit isn't lower than this. With the default relay log and packet
// sizes, a worker gets up to about 1MB of one transaction, because the fetch
// that completes it adds to the limit. It then has to apply about 4KB of row
// data a second to stay within the deadline.
const openTxnRelayLogs = 2

// maxOpenTxnBytes returns the limit that openTxnRelayLogs describes, in bytes.
// A very large relay log doesn't raise it past what the scheduler may hold, and
// a size of 0, which lets the relay log hold one packet at a time, doesn't turn
// it off.
func maxOpenTxnBytes(relayLogMaxSize int) int64 {
	return max(1, min(openTxnRelayLogs*int64(relayLogMaxSize), maxOutstandingTxnBytes))
}

// scheduleLoop reads event batches from the relay log and dispatches them
// through scheduleItems. It also handles idle-timeout position saves and
// throttle-lag estimation. Runs on the main goroutine of applyEventsParallel.
func (vp *vplayer) scheduleLoop(ctx context.Context, relay *relayLog, scheduler *applyScheduler) error {
	// Note: do NOT defer vp.vr.dbClient.Rollback() here. The main connection
	// is shared with commitLoop (via commitOnlyTxn), which may still be running
	// when scheduleLoop returns. The rollback is deferred in applyEventsParallel
	// after commitLoop has finished.
	workerCount := vp.vr.workflowConfig.ParallelReplicationWorkers
	state := &parallelScheduleState{
		// Like the serial applier, start from the stream's position. The
		// first transactions can commit before any GTID event arrives: one
		// that ends in a Query COMMIT, as on a MyISAM table, has none.
		// Saving an empty position would restart the copy phase.
		curPos:            vp.startPos,
		maxBatchedCommits: workerCount * maxBatchedCommitsPerWorker,
		maxOpenTxnBytes:   maxOpenTxnBytes(vp.vr.workflowConfig.RelayLogMaxSize),
	}
	lastTriggerRefresh := time.Now()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Don't schedule a save while a transaction is applied as it arrives:
		// the commitLoop would write it on the main connection, which this
		// goroutine is using without serialMu. The transaction's own COMMIT
		// saves a later position.
		vp.serialMu.Lock()
		if !state.streaming && vp.unsavedEvent != nil &&
			time.Since(vp.timeLastSaved) >= idleTimeout {
			event := vp.unsavedEvent
			vp.unsavedEvent = nil
			vp.timeLastSaved = time.Now()
			vp.serialMu.Unlock()
			if err := vp.enqueueCommitOnly(ctx, scheduler, event, true, true, 0, 0, false); err != nil {
				return err
			}
		} else {
			vp.serialMu.Unlock()
		}
		if checkResult, ok := vp.vr.vre.throttlerClient.ThrottleCheckOKOrWaitAppName(ctx, throttlerapp.Name(vp.throttlerAppName)); !ok {
			// While denied we are deliberately not draining the relay log,
			// so this time must not count toward the relay log's stall
			// deadline.
			vp.lastThrottledNano.Store(int64(time.Since(vplayerThrottleEpoch)))
			// Must hold serialMu when calling updateTimeThrottled because
			// it uses vr.dbClient, which may also be in use by the
			// commitLoop for commitOnly transactions on the main connection.
			vp.serialMu.Lock()
			_ = vp.vr.updateTimeThrottled(throttlerapp.VPlayerName, checkResult.Summary())
			vp.serialMu.Unlock()
			snap := vp.loadLagSnapshot()
			// Estimate lag while throttled, same as the serial applier.
			if snap.timestampNs > 0 {
				behind := time.Now().UnixNano() - snap.timestampNs - snap.offsetNs
				if behind >= 0 {
					behindSecs := behind / 1e9
					vp.vr.stats.ReplicationLagSeconds.Store(behindSecs)
					vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, behindSecs)
				}
			}
			continue
		}
		// No DDL can be refreshing the triggers too: this goroutine waits for
		// the ones that the stream executes, below.
		if time.Since(lastTriggerRefresh) >= triggerRefreshInterval {
			vp.refreshTriggers(ctx)
			lastTriggerRefresh = time.Now()
		}
		items, err := relay.Fetch()
		if err != nil {
			return err
		}
		if err := vp.scheduleItems(ctx, scheduler, state, items); err != nil {
			return err
		}
		// If a DDL was in this fetch, wait for the commitLoop to process it
		// (including the FK and trigger metadata refresh) before starting the
		// next fetch. Without this barrier, the next fetch would snapshot
		// stale metadata.
		//
		// Also drain when the post-DDL stale-plan guard is active. This
		// ensures that all serialized work (including FIELD events for the
		// DDL-affected table) has been applied by workers before the next
		// fetch's scheduleItems re-evaluates the guard by comparing plan
		// pointers.
		if state.ddlSeen || state.postDDLStalePlans != nil {
			if err := scheduler.waitForIdle(ctx); err != nil {
				return err
			}
		}
	}
}

type parallelScheduleState struct {
	// curEvents accumulates VEvents for the current transaction being built.
	// Reset after each flush (COMMIT or DDL boundary).
	curEvents []*binlogdatapb.VEvent
	// curBytes is the row data of curEvents, as eventsSize measures it, plus
	// the text of its statement events (INSERT, UPDATE and so on).
	curBytes int64
	// maxOpenTxnBytes is the most that curBytes may be after a fetch, when
	// curEvents is a transaction that is still arriving (see
	// openTxnRelayLogs). Zero means no limit.
	maxOpenTxnBytes int64
	// openTxnLoggedAt is when a transaction past maxOpenTxnBytes was last
	// logged.
	openTxnLoggedAt time.Time
	// streaming is set while the open transaction is applied as it arrives,
	// on the main connection, because it passed maxOpenTxnBytes, or while a
	// transaction that fires triggers is applied there (see
	// applyEventsOnMainConn). It is cleared when it commits.
	streaming bool
	// streamedRows is whether the transaction applied while streaming is set has
	// had row changes so far (see txnHasRows). It is cleared with streaming.
	streamedRows bool
	// curRowOnly tracks whether the current transaction contains only ROW
	// events. Set to true on the first ROW event, false on FIELD/DDL/OTHER/
	// JOURNAL events. Only meaningful when curRowOnlySet is true.
	curRowOnly bool
	// curRowOnlySet indicates whether curRowOnly has been determined for the
	// current transaction. False at the start of each transaction; set to
	// true on the first event that classifies it. This distinguishes
	// "not yet classified" from "classified as not row-only".
	curRowOnlySet bool
	// curTimestamp is the most recent non-zero event timestamp seen in the
	// current transaction, used for the time_updated column on flush.
	curTimestamp int64
	// curMustSave forces the next flush to save the position immediately
	// (set when stop position is reached, the time-based batch bound fires,
	// or a heartbeat arrives while events are accumulated).
	curMustSave bool
	// curPos is the GTID position from the most recent GTID event, or the
	// stream's start position before the first one, recorded in
	// _vt.vreplication when the transaction is committed.
	curPos replication.Position
	// curPosKnown is whether curPos is the position of the transaction being
	// built. vstreamer sends a transaction's GTID event after its rows, so
	// until it arrives, curPos is the position of an earlier transaction.
	curPosKnown bool
	// curCommitParent is the source MySQL commit parent from the GTID event.
	curCommitParent int64
	// curSequence is the source MySQL sequence number from the GTID event.
	curSequence int64
	// curHasCommitMeta is true when the current transaction's GTID event
	// carried non-zero sequenceNumber or commitParent metadata.
	curHasCommitMeta bool
	// batchMissingCommitMeta is sticky across batched source transactions.
	// Once a merged batch contains any txn without commit metadata, the
	// flushed mega-transaction must stay in the no-metadata scheduler mode.
	batchMissingCommitMeta bool
	// lastFlushTime tracks when the last transaction was flushed, used to
	// enforce the 500ms time-based batch bound during catch-up replay.
	lastFlushTime time.Time
	// lastHeartbeatRefresh tracks when time_updated was last refreshed via
	// SQL for empty transaction streams, independent of lastFlushTime so
	// that the idle timeout position save still fires normally.
	lastHeartbeatRefresh time.Time
	// cachedPlanSnapshot is a copy-on-write snapshot of vplayer.tablePlans,
	// refreshed only when tablePlansVersion changes (new FIELD events).
	cachedPlanSnapshot map[string]*TablePlan
	// cachedPlanVersion tracks which tablePlansVersion the snapshot
	// corresponds to, so we know when to re-snapshot.
	cachedPlanVersion int64
	// fieldIdxCache caches the field-name→index map per table to avoid
	// rebuilding it on every transaction. Most transactions touch the same
	// tables so this eliminates redundant map construction. Invalidated
	// when tablePlansVersion changes (new FIELD events arrive).
	fieldIdxCache        map[string]map[string]int
	fieldIdxCacheVersion int64
	// planFlagsVersion, planHasExtraUniqueSecondary, and
	// planHasUnsupportedWritesetMapping cache aggregate flags for the
	// cached plan snapshot. Avoids a per-txn scan of every plan when the
	// workflow's tables carry none of these properties (the common case).
	// Recomputed lazily when the plan version changes.
	planFlagsVersion                  int64
	planHasExtraUniqueSecondary       bool
	planHasUnsupportedWritesetMapping bool
	// curHasFieldEvent is true when the current transaction has
	// accumulated at least one FIELD event, which makes it run alone:
	// applying it replaces the plan of the event's table.
	curHasFieldEvent bool
	// batchedCommitCount tracks how many source transactions have been
	// merged into the current mega-transaction via commit batching.
	batchedCommitCount int
	// maxBatchedCommits is the maximum number of source transactions to merge
	// into one mega-transaction, which is flushed when it reaches it even if
	// more commits follow (see maxBatchedCommitsPerWorker). Zero means no
	// limit.
	maxBatchedCommits int
	// ddlSeen is set to true when a DDL event is seen in the current fetch.
	// The scheduleLoop checks this after scheduleItems returns and waits
	// for the commitLoop to drain (so FK refs are refreshed) before
	// starting the next fetch. Reset at the start of each scheduleItems call.
	ddlSeen bool
	// postDDLStalePlans records a snapshot of the tablePlans entries at the
	// time an executed DDL was observed. Parallel scheduling is force-
	// serialized as long as any plan in this snapshot is still the same
	// object in the live tablePlans map. When a FIELD event for the DDL-
	// affected table arrives, vplayer.applyEvent builds a new *TablePlan
	// and stores it in tablePlans, replacing the stale pointer. At that
	// point the guard clears for that table. For a table that the DDL
	// changed in place, the commitLoop instead rebuilds the plan when the
	// DDL commits (see rebuildPostDDLTablePlans).
	//
	// This is per-table rather than global-version-based because vstreamer
	// only emits FIELD on first-seen or remapped table ids. An unrelated
	// table's FIELD would bump the global tablePlansVersion but not replace
	// the DDL-affected table's plan pointer.
	//
	// Each scheduleItems call starts from a copy of the commitLoop's entries
	// (vplayer.postDDLStalePlans) and drops the resolved ones.
	//
	// nil means no DDL barrier is active.
	postDDLStalePlans map[string]postDDLStalePlan
	// postDDLDroppedTables records dropped tables that have been explicitly
	// satisfied for the current DDL barrier.
	postDDLDroppedTables map[string]struct{}
	// postDDLConservative marks barriers from unparsed DDL, where we must keep
	// serializing tracked-table transactions until every captured plan refreshes.
	postDDLConservative bool
	// postDDLBarrierLogged is whether the entry into the post-DDL barrier
	// was logged, so entering and leaving it are each logged once.
	postDDLBarrierLogged bool
	// serializedTables records, per table, what logSerializedTables last
	// saw, and serializedTablesVersion and serializedTablesCascade the
	// tablePlansVersion and the cascade-unsafe tables it saw them with.
	serializedTables        map[string]serializedTableLog
	serializedTablesVersion int64
	serializedTablesCascade map[string]string
	// writesetErrorsLoggedAt records when each writeset error that
	// serializes transactions was last logged, by its text.
	writesetErrorsLoggedAt map[string]time.Time
}

// serializedTableLogInterval is how often, at most, a stream run logs that a
// table's transactions serialize for a reason it already logged, or that it
// applies a large transaction as it arrives. The state that enforces it lives
// as long as the vplayer, so a restart logs again.
const serializedTableLogInterval = time.Hour

// serializedTableLog is what logSerializedTables last saw for a table.
type serializedTableLog struct {
	// plan is the table's plan when last checked: a new one, built from a
	// FIELD event or after a DDL, is checked again.
	plan *TablePlan
	// reason is why the plan serializes the table's transactions, or "".
	reason string
	// loggedAt is when the table was last logged.
	loggedAt time.Time
}

// logSerializedTables logs each table whose transactions the parallel
// applier serializes, with the reason, when the table's plan is built: else
// the only symptom would be that the extra workers don't help. A table is
// logged again for a new plan, or after a DDL changes which foreign keys
// cascade or which triggers exist, only once its reason changes or
// serializedTableLogInterval has passed.
func (vp *vplayer) logSerializedTables(
	state *parallelScheduleState, cascadeUnsafeTables map[string]string,
) {
	planSnapshot := snapshotTablePlans(vp.tablePlansMu, vp.tablePlans, vp.tablePlansVersion,
		&state.cachedPlanVersion, state.cachedPlanSnapshot)
	state.cachedPlanSnapshot = planSnapshot
	// A DDL can make a table cascade-unsafe without a new plan for it, as
	// adding a cascading foreign key to a child does to its parent.
	cascadeChanged := !maps.Equal(state.serializedTablesCascade, cascadeUnsafeTables)
	if state.serializedTables != nil && !cascadeChanged &&
		state.serializedTablesVersion == state.cachedPlanVersion {
		return
	}
	if state.serializedTables == nil {
		state.serializedTables = make(map[string]serializedTableLog, len(planSnapshot))
	}
	state.serializedTablesVersion = state.cachedPlanVersion
	state.serializedTablesCascade = cascadeUnsafeTables
	cascadeUnsafe := resolveCascadeUnsafeTables(cascadeUnsafeTables, planSnapshot)
	now := time.Now()
	for table, plan := range planSnapshot {
		seen := state.serializedTables[table]
		if plan == nil || (seen.plan == plan && !cascadeChanged) {
			continue
		}
		reason := tablePlanSerializeReason(plan, cascadeUnsafe)
		intervalPassed := now.Sub(seen.loggedAt) >= serializedTableLogInterval
		if reason != "" && (reason != seen.reason || intervalPassed) {
			log.Info("Parallel apply: transactions on this table will serialize",
				vp.vr.logAttrs(slog.String("table", plan.TargetName),
					slog.String("reason", reason))...)
			seen.loggedAt = now
		}
		seen.plan = plan
		seen.reason = reason
		state.serializedTables[table] = seen
	}
	// Let go of the plans of dropped and renamed tables, but keep when they
	// were logged, for a table that is created again.
	for table, seen := range state.serializedTables {
		if _, ok := planSnapshot[table]; !ok && seen.plan != nil {
			seen.plan = nil
			state.serializedTables[table] = seen
		}
	}
}

// writesetReasonCascadeUnsafe is why a table whose foreign keys are beyond
// writeset conflict detection (see buildCascadeUnsafeTables) serializes.
const writesetReasonCascadeUnsafe = "a foreign key on or referencing the table cascades, " +
	"or its columns cannot hash alike on both tables"

// writesetReasonTriggers, followed by the triggers' names, is why a table with
// triggers (see buildCascadeUnsafeTables) serializes.
const writesetReasonTriggers = "the table has triggers, which can change other rows: "

// logSerializingWritesetError logs a writeset error that serializes a
// transaction, at most once per serializedTableLogInterval for each error
// text. Most such errors, such as a partial row image or a foreign key column
// whose type differs on the target, recur for every transaction on the table,
// and their texts name only tables and columns, so the map stays small.
func (vp *vplayer) logSerializingWritesetError(state *parallelScheduleState, err error) {
	reason := err.Error()
	now := time.Now()
	if loggedAt, ok := state.writesetErrorsLoggedAt[reason]; ok &&
		now.Sub(loggedAt) < serializedTableLogInterval {
		return
	}
	if state.writesetErrorsLoggedAt == nil {
		state.writesetErrorsLoggedAt = make(map[string]time.Time)
	}
	state.writesetErrorsLoggedAt[reason] = now
	log.Info("Parallel apply: transactions will serialize, their writeset cannot be built",
		vp.vr.logAttrs(slog.String("reason", reason))...)
}

// tablePlanSerializeReason says why the parallel applier serializes the
// transactions on the plan's table, or returns "" when it doesn't.
// cascadeUnsafe holds the reasons of the tables whose foreign keys or triggers
// are beyond writeset conflict detection (see buildCascadeUnsafeTables), by
// target name.
func tablePlanSerializeReason(plan *TablePlan, cascadeUnsafe map[string]string) string {
	var reasons []string
	if plan.UnsupportedWritesetMappingReason != "" {
		reasons = append(reasons, plan.UnsupportedWritesetMappingReason)
	}
	if plan.ExtraUniqueSecondaryReason != "" {
		reasons = append(reasons, plan.ExtraUniqueSecondaryReason)
	}
	if reason, ok := cascadeUnsafe[plan.TargetName]; ok {
		reasons = append(reasons, reason)
	}
	return strings.Join(reasons, "; ")
}

// resetTxn starts the next transaction after the current one was scheduled
// or committed.
func (state *parallelScheduleState) resetTxn() {
	// Pre-allocate with capacity 16 to avoid the nil→1→2→4→8 growth
	// pattern on the hot path. We can't reuse the old slice via [:0]
	// because the payload still references the backing array.
	state.curEvents = make([]*binlogdatapb.VEvent, 0, 16)
	state.curBytes = 0
	state.curRowOnly = false
	state.curRowOnlySet = false
	state.curMustSave = false
	state.curTimestamp = 0
	state.curCommitParent = 0
	state.curSequence = 0
	state.curHasCommitMeta = false
	state.curHasFieldEvent = false
	state.batchMissingCommitMeta = false
	state.batchedCommitCount = 0
	state.lastFlushTime = time.Now()
}

// logPostDDLBarrierChange logs when the stream enters or leaves the post-DDL
// barrier. While it is active, the scheduleLoop waits for the pipeline to
// drain after every fetch, which lasts until a FIELD event refreshes the plan
// of each table whose plan was not rebuilt when the DDL committed (see
// rebuildPostDDLTablePlans), and can be long for a table that is rarely
// written.
func (vp *vplayer) logPostDDLBarrierChange(state *parallelScheduleState) {
	active := state.postDDLStalePlans != nil
	if active == state.postDDLBarrierLogged {
		return
	}
	state.postDDLBarrierLogged = active
	if active {
		log.Info("Parallel apply is draining the pipeline after every fetch until DDL-affected table plans are refreshed",
			vp.vr.logAttrs(slog.Int("tables", len(state.postDDLStalePlans)), slog.Bool("conservative", state.postDDLConservative))...)
		return
	}
	log.Info("Parallel apply post-DDL barrier cleared", vp.vr.logAttrs()...)
}

// scheduleItems processes one relay log fetch worth of event batches. It tracks
// transaction boundaries (GTID → events → COMMIT), classifies transactions,
// builds writesets, handles batching of consecutive commits, and enqueues
// applyTxn structs into the scheduler. Empty transactions bypass the scheduler
// and are saved via unsavedEvent / idle timeout.
func (vp *vplayer) scheduleItems(ctx context.Context, scheduler *applyScheduler, state *parallelScheduleState, items [][]*binlogdatapb.VEvent) error {
	defer vp.logPostDDLBarrierChange(state)
	stopPosReached := func(pos replication.Position) bool {
		return !vp.stopPos.IsZero() && !pos.IsZero() && pos.AtLeast(vp.stopPos)
	}
	journalTerminates := func(event *binlogdatapb.VEvent) bool {
		if event.Type != binlogdatapb.VEventType_JOURNAL || event.Journal == nil {
			return false
		}
		if event.Journal.MigrationType != binlogdatapb.MigrationType_TABLES {
			return true
		}
		// Mirror the serial applier's TABLES-journal gate (see applyEvent's
		// VEventType_JOURNAL handling): a lookup vindex backfill stream never
		// follows a TABLES journal -- the commit path ignores it -- so it
		// must not terminate scheduling either. Terminating would shut the
		// applier down at a journal the commit path then refuses to act on,
		// restarting the workflow at the same position forever.
		if binlogdatapb.VReplicationWorkflowType(vp.vr.WorkflowType) == binlogdatapb.VReplicationWorkflowType_CreateLookupIndex {
			return false
		}
		jtables := make(map[string]struct{}, len(event.Journal.Tables))
		for _, table := range event.Journal.Tables {
			jtables[table] = struct{}{}
		}
		found := false
		notFound := false
		for tableName := range vp.replicatorPlan.TablePlans {
			if _, ok := jtables[tableName]; ok {
				found = true
			} else {
				notFound = true
			}
		}
		switch {
		case found && notFound:
			return true
		case notFound:
			return false
		default:
			return true
		}
	}
	ddlTerminates := func(event *binlogdatapb.VEvent) bool {
		return event.Type == binlogdatapb.VEventType_DDL && vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_STOP
	}

	// Snapshot FK refs under serialMu so we have a consistent view for this
	// relay fetch. The commitLoop may update these after DDL events.
	// pendingFieldRefreshTables is needed for FIELD events during normal
	// replication (initial table plan setup), so we always clone it.
	// postDDLDroppedTables and postDDLStalePlans can only be populated when
	// OnDdl is EXEC or EXEC_IGNORE, so we skip that work otherwise.
	ddlExecEnabled := vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC ||
		vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC_IGNORE
	vp.serialMu.Lock()
	fkRefs := vp.fkRefs
	parentFKRefs := vp.parentFKRefs
	cascadeUnsafeTables := vp.cascadeUnsafeTables
	targetHasTriggers := vp.targetHasTriggers
	pendingFieldRefreshTables := maps.Clone(vp.pendingFieldRefreshTables)
	if ddlExecEnabled {
		state.postDDLDroppedTables = cloneDroppedTables(vp.postDDLDroppedTables)
		// Replace the last fetch's entries rather than add to them: the
		// commitLoop deletes an entry when it rebuilds the table's plan. For a
		// table that was renamed away and back, the old entry would wait for a
		// FIELD event under the other name, which never comes.
		state.postDDLStalePlans = clonePostDDLStalePlans(vp.postDDLStalePlans)
		state.postDDLConservative = vp.postDDLConservative
	}
	vp.serialMu.Unlock()

	// After DDL events that may change schema, FK topology or triggers,
	// force all remaining transactions in this relay fetch to serialize. The
	// commitLoop will refresh FK and trigger metadata when the DDL commits,
	// so the next relay fetch will have updated snapshots.
	//
	// If a previous DDL that was executed on the target changed the schema,
	// force-serialize until the DDL-affected table's plan pointer has been
	// replaced by a new FIELD event. We check by comparing the live
	// tablePlans pointers to the snapshot taken at DDL time. When the
	// affected table's plan is replaced (new *TablePlan from FIELD), the
	// stale pointer no longer matches and the guard clears.
	forceSerialize := false
	if state.postDDLStalePlans != nil {
		// Keep serializing until every affected table plan captured at DDL time
		// has been replaced. Unrelated FIELD events must not clear the barrier.
		vp.tablePlansMu.Lock()
		resolvedStalePlans := resolvedPostDDLStalePlans(vp.tablePlans, state.postDDLDroppedTables, state.postDDLStalePlans)
		if retireResolvedPostDDLTablePlans(vp.tablePlans, resolvedStalePlans) {
			vp.tablePlansVersion.Add(1)
		}
		state.postDDLStalePlans = unresolvedPostDDLStalePlans(vp.tablePlans, state.postDDLDroppedTables, state.postDDLStalePlans)
		vp.tablePlansMu.Unlock()
		if state.postDDLStalePlans == nil {
			state.postDDLStalePlans = nil
			state.postDDLDroppedTables = nil
			state.postDDLConservative = false
			vp.serialMu.Lock()
			vp.postDDLStalePlans = nil
			vp.postDDLConservative = false
			vp.serialMu.Unlock()
		}
	}
	state.ddlSeen = false
	vp.logSerializedTables(state, cascadeUnsafeTables)
	var cascadeUnsafeResolved map[string]string
	cascadeUnsafeResolvedVersion := int64(-1)
	writesetCache := &txnWritesetCache{fieldIdxCache: state.fieldIdxCache}

	// flush enqueues the accumulated events as one transaction. commit is the
	// COMMIT event that ends it, if any: like the serial applier, the
	// transaction then saves the COMMIT's timestamp, and its lag is computed
	// from the COMMIT.
	flush := func(commitOnly bool, commit *binlogdatapb.VEvent) error {
		if len(state.curEvents) == 0 && !commitOnly {
			return nil
		}
		timestamp := state.curTimestamp
		lastTs, lastCT := computeLastEventTimestamp(state.curEvents)
		if commit != nil && commit.Timestamp != 0 {
			timestamp = commit.Timestamp
			lastTs, lastCT = commit.Timestamp, commit.CurrentTime
		}
		payload := acquireApplyTxnPayload()
		payload.pos = state.curPos
		payload.timestamp = timestamp
		payload.mustSave = state.curMustSave
		payload.events = state.curEvents
		payload.rowOnly = state.curRowOnly
		payload.commitOnly = commitOnly
		payload.updatePosOnly = false
		payload.lastEventTimestamp = lastTs
		payload.lastEventCurrentTime = lastCT
		// query/commit/client are left nil here; the worker will
		// set them to its own connection before sending to commitCh.
		txn := acquireApplyTxn()
		txn.bytes = state.curBytes
		if !state.batchMissingCommitMeta {
			txn.sequenceNumber = state.curSequence
			txn.commitParent = state.curCommitParent
			txn.hasCommitMeta = state.curHasCommitMeta
		}
		txn.payload = payload
		postDDLSerialize := state.postDDLStalePlans != nil && txnTouchesPostDDLBarrier(state.curEvents, state.postDDLStalePlans, state.postDDLConservative)
		if forceSerialize {
			txn.forceGlobal = true
		} else if postDDLSerialize {
			txn.forceGlobal = true
		} else if state.curRowOnlySet && !state.curRowOnly {
			txn.forceGlobal = true
		} else if len(vp.copyState) != 0 {
			txn.forceGlobal = true
		} else if state.curHasFieldEvent {
			// The worker replaces the table's plan when it applies the FIELD
			// event, so no earlier transaction may still be applying rows with
			// the old one, and no other transaction may replace it at the same
			// time. The transaction may have no row for the table: vstreamer
			// sends the FIELD event when it reads the table map, before it
			// filters the rows.
			txn.forceGlobal = true
		} else if txnTouchesPendingFieldRefresh(state.curEvents, pendingFieldRefreshTables) {
			txn.forceGlobal = true
		} else {
			planSnapshot := snapshotTablePlans(vp.tablePlansMu, vp.tablePlans, vp.tablePlansVersion, &state.cachedPlanVersion, state.cachedPlanSnapshot)
			state.cachedPlanSnapshot = planSnapshot
			if state.planFlagsVersion != state.cachedPlanVersion {
				state.planHasExtraUniqueSecondary = false
				state.planHasUnsupportedWritesetMapping = false
				for _, plan := range planSnapshot {
					if plan == nil {
						continue
					}
					if plan.HasExtraUniqueSecondary {
						state.planHasExtraUniqueSecondary = true
					}
					if plan.HasUnsupportedWritesetMapping {
						state.planHasUnsupportedWritesetMapping = true
					}
				}
				state.planFlagsVersion = state.cachedPlanVersion
			}
			if len(cascadeUnsafeTables) > 0 && cascadeUnsafeResolvedVersion != state.cachedPlanVersion {
				cascadeUnsafeResolved = resolveCascadeUnsafeTables(cascadeUnsafeTables, planSnapshot)
				cascadeUnsafeResolvedVersion = state.cachedPlanVersion
			}
			extraUniqueTouched := state.planHasExtraUniqueSecondary && txnTouchesExtraUniqueSecondary(state.curEvents, planSnapshot)
			unsupportedTouched := state.planHasUnsupportedWritesetMapping && txnTouchesUnsupportedWritesetMapping(state.curEvents, planSnapshot)
			cascadeTouched := txnTouchesCascadeUnsafeTables(state.curEvents, planSnapshot, cascadeUnsafeResolved)
			if extraUniqueTouched || unsupportedTouched || cascadeTouched {
				txn.forceGlobal = true
			} else {
				// Invalidate fieldIdxCache when table plans change (new FIELD events).
				if state.fieldIdxCacheVersion != state.cachedPlanVersion {
					state.fieldIdxCache = make(map[string]map[string]int)
					state.fieldIdxCacheVersion = state.cachedPlanVersion
					writesetCache = &txnWritesetCache{fieldIdxCache: state.fieldIdxCache}
				} else if writesetCache == nil {
					writesetCache = &txnWritesetCache{fieldIdxCache: state.fieldIdxCache}
				}
				writeset, err := buildTxnWritesetWithCache(planSnapshot, fkRefs, parentFKRefs, state.curEvents, writesetCache)
				if err != nil {
					if writesetErrorForcesSerialization(err) {
						txn.forceGlobal = true
						vp.logSerializingWritesetError(state, err)
					} else {
						releaseApplyTxn(txn)
						return err
					}
				} else {
					txn.writeset = writeset
				}
			}
		}
		// A transaction that may fire a trigger runs alone, so run it on the
		// stream's main connection, as the serial applier does: a trigger that
		// keeps state in its session, such as a counter in a user variable, then
		// sees the same session every time. That includes the transactions that
		// run alone for another reason, because the triggers of a table that has
		// no plan yet are not known here, nor is what a DDL earlier in this fetch
		// did to any table's triggers (forceSerialize): a DDL can add, move or
		// drop triggers. Only a COMMIT ends a transaction that has rows, so the
		// check for one is just a safeguard.
		if txn.forceGlobal && (targetHasTriggers || forceSerialize) && commit != nil {
			releaseApplyTxn(txn)
			if err := vp.applyEventsOnMainConn(ctx, scheduler, state); err != nil {
				return err
			}
			return vp.commitStreamedTxn(ctx, state, commit)
		}
		txn.order = vp.parallelOrder.Add(1)
		// Increment pendingFieldRefreshTables BEFORE scheduler.enqueue so the
		// counter is visible to commitLoop's matching decrement (parallel_apply.go
		// ~L2148-2160). Otherwise a worker could pick up this txn and commitLoop
		// could observe an empty map (no-op decrement) before this increment
		// runs, leaving the counter permanently stuck at 1 — every future ROW
		// txn touching this table would then be force-serialized for the
		// lifetime of the workflow.
		// Skip the full event scan in the common rowOnly case; curHasFieldEvent
		// already tracks whether any FIELD event was accumulated (the
		// commitLoop side has the analogous map-emptiness guard).
		var refreshedTables map[string]struct{}
		if state.curHasFieldEvent {
			refreshedTables = extractFieldRefreshTables(payload.events)
		}
		if len(refreshedTables) != 0 {
			if pendingFieldRefreshTables == nil {
				pendingFieldRefreshTables = make(map[string]int, len(refreshedTables))
			}
			vp.serialMu.Lock()
			if vp.pendingFieldRefreshTables == nil {
				vp.pendingFieldRefreshTables = make(map[string]int, len(refreshedTables))
			}
			for tableName := range refreshedTables {
				pendingFieldRefreshTables[tableName]++
				vp.pendingFieldRefreshTables[tableName]++
			}
			vp.serialMu.Unlock()
		}
		if err := scheduler.enqueue(txn); err != nil {
			// Roll back the increment so a transient enqueue error
			// (scheduler closed during teardown, ctx cancellation) does not
			// leave the table permanently force-serialized after restart.
			if len(refreshedTables) != 0 {
				vp.serialMu.Lock()
				for tableName := range refreshedTables {
					pendingFieldRefreshTables[tableName]--
					if pendingFieldRefreshTables[tableName] <= 0 {
						delete(pendingFieldRefreshTables, tableName)
					}
					if remaining := vp.pendingFieldRefreshTables[tableName] - 1; remaining > 0 {
						vp.pendingFieldRefreshTables[tableName] = remaining
					} else {
						delete(vp.pendingFieldRefreshTables, tableName)
					}
				}
				vp.serialMu.Unlock()
			}
			// Return the unsent txn to the pool, matching the DDL/OTHER/JOURNAL
			// and enqueueCommitOnly paths: a retry storm must not defeat the
			// pool by leaking one applyTxn + payload per failed enqueue.
			releaseApplyTxn(txn)
			return err
		}
		state.resetTxn()
		return nil
	}

	for i := range items {
		for j := 0; j < len(items[i]); j++ {
			event := items[i][j]
			switch event.Type {
			case binlogdatapb.VEventType_GTID:
				pos, err := binlogplayer.DecodePosition(event.Gtid)
				if err != nil {
					return err
				}
				state.curPos = pos
				state.curPosKnown = true
				state.curCommitParent = event.CommitParent
				state.curSequence = event.SequenceNumber
				state.curHasCommitMeta = event.SequenceNumber != 0 || event.CommitParent != 0
				if !state.curHasCommitMeta {
					state.batchMissingCommitMeta = true
				}
				vp.serialMu.Lock()
				vp.pos = pos
				vp.unsavedEvent = nil
				vp.serialMu.Unlock()
			case binlogdatapb.VEventType_ROW:
				state.curEvents = append(state.curEvents, event)
				state.curBytes += int64(eventsSize(state.curEvents[len(state.curEvents)-1:]))
				if !state.curRowOnlySet {
					state.curRowOnly = true
					state.curRowOnlySet = true
				}
			case binlogdatapb.VEventType_COMMIT:
				posReached := stopPosReached(state.curPos)
				// Keep a save that a heartbeat forced (see HEARTBEAT below).
				state.curMustSave = state.curMustSave || posReached
				if state.streaming {
					if err := vp.commitStreamedTxn(ctx, state, event); err != nil {
						return err
					}
					continue
				}
				if !txnNeedsWorker(state.curEvents) {
					if posReached {
						eventCopy := event
						if err := vp.enqueueCommitOnly(ctx, scheduler, eventCopy, true, true, state.curSequence, state.curCommitParent, state.curHasCommitMeta); err != nil {
							return err
						}
						return io.EOF
					}

					now := time.Now()
					queuePositionSave := false
					vp.serialMu.Lock()
					if time.Since(vp.timeLastSaved) >= idleTimeout {
						vp.timeLastSaved = now
						queuePositionSave = true
					}
					vp.serialMu.Unlock()
					if queuePositionSave {
						state.lastHeartbeatRefresh = now
						eventCopy := event
						if err := vp.enqueueCommitOnly(ctx, scheduler, eventCopy, true, true, state.curSequence, state.curCommitParent, state.curHasCommitMeta); err != nil {
							return err
						}
					} else {
						// During catch-up, a stream may continuously process
						// empty transactions (from other shards' data) that
						// keep the scheduleLoop busy, so the idle timeout at
						// the top of the loop never fires. Periodically refresh
						// time_updated directly via SQL to keep
						// max_v_replication_lag fresh until the next ordered
						// position save is queued.
						//
						// Only refresh while the scheduler is idle: the write
						// sets time_updated==time_heartbeat, which
						// getVReplicationTrxLag reads as "fully caught up".
						// With ordered transactions still uncommitted that
						// would hide the pending work from
						// max_v_replication_lag — a stalled pipeline would
						// keep reporting zero lag. While busy, lag stays
						// honest via the committed transactions' own position
						// updates (or their absence).
						if time.Since(state.lastHeartbeatRefresh) >= idleTimeout {
							// Advance the refresh timer even when the busy
							// check below skips the write: this rate-limits
							// the scheduler.idle() probe (which takes the
							// scheduler mutex the worker dispatch path is
							// hot on) to once per idleTimeout instead of
							// once per empty transaction while busy.
							state.lastHeartbeatRefresh = now
							if scheduler.idle() {
								vp.serialMu.Lock()
								err := vp.vr.updateHeartbeatTime(now.Unix())
								vp.serialMu.Unlock()
								if err != nil {
									return err
								}
							}
						}
						vp.serialMu.Lock()
						vp.unsavedEvent = event
						vp.serialMu.Unlock()
					}
					state.curEvents = make([]*binlogdatapb.VEvent, 0, 16)
					state.curBytes = 0
					state.curRowOnly = false
					state.curRowOnlySet = false
					state.curHasFieldEvent = false
					state.curMustSave = false
					state.curTimestamp = 0
					state.curCommitParent = 0
					state.curSequence = 0
					state.curHasCommitMeta = false
					state.batchMissingCommitMeta = false
					continue
				}
				// Group multiple consecutive transactions into a single batch
				// to reduce the number of MySQL COMMITs. This mirrors the serial
				// applier's hasAnotherCommit lookahead. If another COMMIT is
				// ahead in this relay batch and we don't need to force-save,
				// skip the flush and let events accumulate. The next GTID will
				// update curPos/curSequence/curCommitParent and the accumulated
				// events will be flushed as one larger transaction.
				//
				// Time-based bound: during heavy catch-up, heartbeats don't
				// arrive to set curMustSave. Without a time bound, a single
				// batch can grow for 30+ seconds, keeping time_updated stale
				// and max_v_replication_lag stuck at 1+. Force a flush every
				// 500ms to keep lag fresh.
				if !state.lastFlushTime.IsZero() && time.Since(state.lastFlushTime) > 500*time.Millisecond {
					state.curMustSave = true
				}
				// Bound the batch (see maxBatchedCommitsPerWorker).
				if state.maxBatchedCommits > 0 {
					state.batchedCommitCount++
					if state.batchedCommitCount >= state.maxBatchedCommits {
						state.curMustSave = true
					}
				}
				if !state.curMustSave && hasAnotherCommit(items, i, j+1) {
					// Reset only metadata — keep accumulated events and
					// rowOnly state. The next GTID will set new metadata.
					state.curCommitParent = 0
					state.curSequence = 0
					state.curHasCommitMeta = false
					state.curMustSave = false
					continue
				}
				if err := flush(false, event); err != nil {
					return err
				}
				if posReached {
					return io.EOF
				}
			case binlogdatapb.VEventType_BEGIN:
				// No-op: BEGIN is handled on-demand by workers when they encounter
				// ROW/FIELD events (via activeDBClient().Begin()). We intentionally
				// do NOT add BEGIN to curEvents so that empty transactions
				// (GTID→BEGIN→COMMIT) have curEvents=0 and take the fast path
				// (unsavedEvent) instead of being enqueued through the scheduler.
				state.curPosKnown = false
			case binlogdatapb.VEventType_FIELD:
				// FIELD events carry table metadata (column definitions) and
				// must be applied before the ROW events that follow them, so
				// they stay in the same applyTxn, which then runs alone (see
				// curHasFieldEvent). vstreamer sends one only for a first-seen
				// or remapped table id.
				state.curEvents = append(state.curEvents, event)
				state.curHasFieldEvent = true
			case binlogdatapb.VEventType_INSERT,
				binlogdatapb.VEventType_DELETE,
				binlogdatapb.VEventType_UPDATE,
				binlogdatapb.VEventType_REPLACE,
				binlogdatapb.VEventType_SAVEPOINT:
				// Statement-based DML events are supported for external MySQL
				// streams. Keep them in the transaction payload, but classify the
				// transaction as non-row-only so it serializes like the serial
				// applier's statement path.
				state.curEvents = append(state.curEvents, event)
				state.curBytes += int64(len(event.Statement) + len(event.Dml))
				state.curRowOnly = false
				state.curRowOnlySet = true
			case binlogdatapb.VEventType_DDL, binlogdatapb.VEventType_OTHER, binlogdatapb.VEventType_JOURNAL:
				// The commitLoop applies these on the main connection, which
				// a streamed transaction holds open until its COMMIT.
				if state.streaming {
					return vterrors.Errorf(vtrpcpb.Code_INTERNAL,
						"parallel apply: %v event inside a transaction applied as it arrives",
						event.Type)
				}
				// A ROWS_QUERY alone needs no worker. A journal follows one when
				// the source has binlog_rows_query_log_events enabled.
				if txnNeedsWorker(state.curEvents) {
					if err := flush(false, nil); err != nil {
						return err
					}
				}
				posReached := stopPosReached(state.curPos)
				order := vp.parallelOrder.Add(1)
				vp.serialMu.Lock()
				query := vp.query
				commit := vp.commit
				client := vp.dbClient
				vp.serialMu.Unlock()
				payload := acquireApplyTxnPayload()
				payload.pos = state.curPos
				payload.timestamp = event.Timestamp
				payload.mustSave = true
				payload.events = []*binlogdatapb.VEvent{event}
				payload.rowOnly = false
				payload.commitOnly = true
				payload.updatePosOnly = false
				payload.query = query
				payload.commit = commit
				payload.client = client
				payload.lastEventTimestamp = event.Timestamp
				payload.lastEventCurrentTime = event.CurrentTime
				txn := acquireApplyTxn()
				txn.order = order
				txn.sequenceNumber = state.curSequence
				txn.commitParent = state.curCommitParent
				txn.hasCommitMeta = state.curHasCommitMeta
				txn.forceGlobal = true
				// OTHER events and DDL events with OnDdl=IGNORE only update the
				// replication position — they never touch user table data. Marking
				// them noConflict lets workers pick them up immediately without
				// waiting for all inflight row transactions to drain first. The
				// commitLoop still enforces strict ordering, so the position write
				// happens after all prior commits. This eliminates the forceGlobal
				// serialization stall that occurs during Online DDL cutover when the
				// RENAME TABLE DDL event arrives while workers are still applying rows.
				txn.noConflict = event.Type == binlogdatapb.VEventType_OTHER ||
					(event.Type == binlogdatapb.VEventType_DDL && vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_IGNORE)
				txn.payload = payload
				if err := scheduler.enqueue(txn); err != nil {
					// Return the unsent txn to the pool so a retry storm
					// (scheduler close + workflow restart in a tight loop)
					// does not defeat the pool by leaking one applyTxn +
					// payload per failed enqueue.
					releaseApplyTxn(txn)
					return err
				}
				// DDL that is actually executed on the target (EXEC, EXEC_IGNORE)
				// may change schema, FK topology or triggers. Force all
				// remaining transactions in this relay fetch to serialize so
				// they don't use stale FK refs, triggers or table plans for
				// conflict detection. Also set state.ddlSeen so the
				// scheduleLoop waits for the commitLoop to refresh FK and
				// trigger metadata before the next fetch.
				// Record the current tablePlansVersion so that force-
				// serialization persists until workers apply new FIELD events
				// that bump the version past this snapshot.
				//
				// IGNORE and STOP DDLs do not modify the target schema, so
				// they don't need the barrier. STOP terminates the workflow
				// entirely. IGNORE just advances the position.
				if event.Type == binlogdatapb.VEventType_DDL &&
					(vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC ||
						vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC_IGNORE) {
					forceSerialize = true
					state.ddlSeen = true
				}
				if posReached || journalTerminates(event) || ddlTerminates(event) {
					return io.EOF
				}
			case binlogdatapb.VEventType_HEARTBEAT:
				// Handle heartbeats inline without enqueuing through the scheduler.
				// Heartbeats are very frequent (~250/sec) and enqueuing them as
				// forceGlobal transactions serializes the entire pipeline, making
				// VDiff sync cycles extremely slow.
				//
				// If we have accumulated events, force the next COMMIT to flush
				// instead of continuing to batch. Without this, commit batching
				// can create unbounded super-transactions during catch-up replay,
				// starving time_updated refreshes and causing max_v_replication_lag
				// to stay high indefinitely. Heartbeats arrive regularly from the
				// source (~1/sec), providing a natural bound on batch size.
				// A streamed transaction has applied its events, but holds
				// them uncommitted on the main connection.
				txnOpen := len(state.curEvents) > 0 || state.streaming
				if txnOpen {
					state.curMustSave = true
				}
				//
				// Must hold serialMu for DB writes (updateTimeThrottled,
				// recordHeartbeat) because they use vr.dbClient, which may
				// also be in use by the commitLoop for commitOnly transactions.
				if event.Throttled {
					vp.serialMu.Lock()
					err := vp.vr.updateTimeThrottled(throttlerapp.VStreamerName, event.ThrottledReason)
					vp.serialMu.Unlock()
					if err != nil {
						return err
					}
				}
				// Only write the heartbeat (time_updated==time_heartbeat) when
				// nothing is uncommitted — neither scheduled work in the
				// pipeline nor row events accumulated locally awaiting their
				// COMMIT. getVReplicationTrxLag reads that write as "fully
				// caught up", so writing it with work outstanding would hide
				// the pending transactions from max_v_replication_lag. The
				// serial applier gets this guarantee implicitly (it only
				// processes heartbeats between fully committed transactions);
				// here it must be checked. The accumulated-heartbeats counter
				// still advances so the write happens promptly once idle.
				//
				// Probe scheduler.idle() (which takes the scheduler mutex the
				// worker dispatch path is hot on) only when a write is due
				// anyway per mustUpdateHeartbeat, or while a retry keeps the
				// previous run's error, keeping this branch's cost
				// off the hot path: throttled heartbeats can arrive hundreds
				// of times per second. Taking the scheduler mutex while
				// holding serialMu follows the lock order the commitLoop's
				// commitOnlyTxn already established.
				vp.serialMu.Lock()
				vp.numAccumulatedHeartbeats++
				var err error
				if !txnOpen {
					// As in the serial applier, an idle source shows that a
					// retry has recovered: clear the error kept from the failed
					// run once every event sent so far has committed.
					keepsError := vp.phase == replicatePhase && vp.vr.preserveMessage.Load()
					if keepsError && scheduler.idle() {
						vp.vr.clearPreservedMessageOnIdle()
					}
					if vp.mustUpdateHeartbeat() && scheduler.idle() {
						err = vp.recordHeartbeat()
					} else {
						// Still record that the heartbeat arrived, as the
						// serial applier does between transactions.
						vp.vr.stats.RecordHeartbeat(time.Now().Unix())
					}
				}
				vp.serialMu.Unlock()
				if err != nil {
					return err
				}
				// Update lag from the heartbeat's timestamp only when nothing
				// is uncommitted, as for the heartbeat write above. With an
				// older transaction still accumulating or scheduled, the
				// heartbeat would report about zero lag until that
				// transaction's commit reported its own, older timestamp.
				// Only unthrottled heartbeats, about one a second, probe
				// scheduler.idle().
				if event.Timestamp != 0 && !event.Throttled &&
					!txnOpen && scheduler.idle() {
					tsNs := event.Timestamp * 1e9
					now := time.Now().UnixNano()
					offset := now - event.CurrentTime
					vp.storeLagSnapshot(tsNs, offset)
					lag := now - tsNs - offset
					if lag >= 0 {
						lagSecs := lag / 1e9
						vp.vr.stats.ReplicationLagSeconds.Store(lagSecs)
						vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, lagSecs)
					}
				} else if event.Throttled {
					// When the vstreamer is throttled, we can't determine the
					// actual lag from the event. Estimate it from the last known
					// timestamp, matching the serial applier's estimateLag().
					snap := vp.loadLagSnapshot()
					if snap.timestampNs > 0 {
						behind := time.Now().UnixNano() - snap.timestampNs - snap.offsetNs
						if behind >= 0 {
							behindSecs := behind / 1e9
							vp.vr.stats.ReplicationLagSeconds.Store(behindSecs)
							vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, behindSecs)
						}
					}
				}
			case binlogdatapb.VEventType_ROWS_QUERY:
				// Informational only; keep it with the surrounding txn if present.
				// vstreamer emits ROWS_QUERY ahead of the ROW events it describes,
				// so this metadata must not force serialization on its own.
				state.curEvents = append(state.curEvents, event)
			case binlogdatapb.VEventType_VERSION:
				// VERSION is informational only for the applier. Preserve the
				// old serial behavior by ignoring it instead of failing the stream.
			default:
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "unsupported vevent type: %v", event.Type)
			}
			if event.Timestamp != 0 {
				state.curTimestamp = event.Timestamp
			}
			if state.streaming {
				if err := vp.applyEventsOnMainConn(ctx, scheduler, state); err != nil {
					return err
				}
			}
		}
	}
	// What is left is a transaction that is still arriving. Checking it only
	// here leaves a large transaction that arrived whole to a worker.
	if !state.streaming && state.maxOpenTxnBytes > 0 && state.curBytes > state.maxOpenTxnBytes {
		if now := time.Now(); now.Sub(state.openTxnLoggedAt) >= serializedTableLogInterval {
			state.openTxnLoggedAt = now
			log.Info("Parallel apply: applying a large transaction as it arrives, on one connection",
				vp.vr.logAttrs(slog.Int64("bytes", state.curBytes),
					slog.Int64("limit", state.maxOpenTxnBytes))...)
		}
		if err := vp.applyEventsOnMainConn(ctx, scheduler, state); err != nil {
			return err
		}
	}
	vp.updateLagBetweenCommits(scheduler, items)
	return nil
}

// applyEventsOnMainConn applies the events received so far of the open
// transaction on the main connection, as the serial applier does, once the
// earlier transactions have committed. The caller applies the transaction's
// later events, if any, the same way, and commits it with commitStreamedTxn.
func (vp *vplayer) applyEventsOnMainConn(
	ctx context.Context, scheduler *applyScheduler, state *parallelScheduleState,
) error {
	if !state.streaming {
		// Nothing else uses the main connection while the scheduler is idle:
		// the commitLoop only uses it for scheduled transactions, and only
		// this goroutine schedules them, which it doesn't do while streaming
		// is set.
		if err := scheduler.waitForIdle(ctx); err != nil {
			return err
		}
		// commitOnlyTxn marks its transaction committed while it still holds
		// serialMu: wait for it to let go of the main connection.
		vp.serialMu.Lock()
		inTransaction := vp.vr.dbClient.InTransaction
		vp.serialMu.Unlock()
		if inTransaction {
			return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "parallel apply: main connection "+
				"in a transaction before applying a transaction on it")
		}
		state.streaming = true
	}
	for _, event := range state.curEvents {
		if err := vp.applyEvent(ctx, event, false); err != nil {
			// The stream stopped, which is not an error. A wrapped
			// cancellation would not be recognized as one, so return the
			// context's own error.
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err == io.EOF {
				return err
			}
			return vp.applyEventError(err, event, state.curPos, state.curPosKnown)
		}
	}
	state.streamedRows = state.streamedRows || txnHasRows(state.curEvents)
	clear(state.curEvents)
	state.curEvents = state.curEvents[:0]
	state.curBytes = 0
	return nil
}

// commitStreamedTxn commits a transaction that applyEventsOnMainConn applied:
// like the serial applier, it saves the position with the transaction and
// commits it on the main connection, at the transaction's COMMIT. It returns
// io.EOF when the stream reached its stop position.
func (vp *vplayer) commitStreamedTxn(
	ctx context.Context, state *parallelScheduleState, commit *binlogdatapb.VEvent,
) error {
	if len(state.curEvents) != 0 {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "parallel apply: %d events of a "+
			"transaction applied on the main connection were not applied", len(state.curEvents))
	}
	// The COMMIT saves the position (vp.pos, set by the transaction's GTID)
	// and refreshes the idle timer, which the commitLoop reads under
	// serialMu.
	vp.serialMu.Lock()
	err := vp.applyEvent(ctx, commit, state.curMustSave)
	if (err == nil || err == io.EOF) && state.streamedRows {
		vp.committed = true
	}
	vp.serialMu.Unlock()
	pos, posKnown := state.curPos, state.curPosKnown
	state.streaming = false
	state.streamedRows = false
	state.resetTxn()
	if err == io.EOF {
		return err
	}
	if err != nil {
		return vp.applyEventError(err, commit, pos, posKnown)
	}
	if commit.Timestamp != 0 {
		tsNs := commit.Timestamp * 1e9
		now := time.Now().UnixNano()
		offset := now - commit.CurrentTime
		vp.storeLagSnapshot(tsNs, offset)
		if lag := now - tsNs - offset; lag >= 0 {
			lagSecs := lag / 1e9
			vp.vr.stats.ReplicationLagSeconds.Store(lagSecs)
			vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, lagSecs)
		}
	}
	return nil
}

// updateLagBetweenCommits updates the lag after a fetch, as the serial
// applier does after each fetch, for the cases that commits and heartbeats
// don't cover. When nothing is scheduled or in flight, the lag comes from the
// fetch's last event, such as a row of a transaction that is still arriving,
// which can be much older than the last commit. Heartbeats are left out: they
// update the lag themselves, and only when nothing is uncommitted, including
// a transaction still arriving. A fetch with no such event, such as an empty
// one, which likely means a network problem, or one with only heartbeats,
// estimates the lag from the last known timestamp, so it keeps growing while
// the source is silent or throttled.
func (vp *vplayer) updateLagBetweenCommits(
	scheduler *applyScheduler, items [][]*binlogdatapb.VEvent,
) {
	timestamp, currentTime := lastNonHeartbeatTimestamp(items)
	if timestamp != 0 {
		if !scheduler.idle() {
			// The commits of the older transactions report the lag.
			return
		}
		tsNs := timestamp * 1e9
		now := time.Now().UnixNano()
		offset := now - currentTime
		vp.storeLagSnapshot(tsNs, offset)
		if lag := now - tsNs - offset; lag >= 0 {
			lagSecs := lag / 1e9
			vp.vr.stats.ReplicationLagSeconds.Store(lagSecs)
			vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, lagSecs)
		}
		return
	}
	snap := vp.loadLagSnapshot()
	if snap.timestampNs == 0 {
		return
	}
	if behind := time.Now().UnixNano() - snap.timestampNs - snap.offsetNs; behind >= 0 {
		behindSecs := behind / 1e9
		vp.vr.stats.ReplicationLagSeconds.Store(behindSecs)
		vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, behindSecs)
	}
}

// lastNonHeartbeatTimestamp returns the timestamp and current time of the
// last event in items that has a timestamp and isn't a heartbeat, or zeros.
func lastNonHeartbeatTimestamp(items [][]*binlogdatapb.VEvent) (timestamp, currentTime int64) {
	for _, events := range slices.Backward(items) {
		for _, event := range slices.Backward(events) {
			if event.Timestamp != 0 && event.Type != binlogdatapb.VEventType_HEARTBEAT {
				return event.Timestamp, event.CurrentTime
			}
		}
	}
	return 0, 0
}

// enqueueCommitOnly creates a commitOnly transaction and enqueues it into the
// scheduler. Used for DDL, OTHER, JOURNAL events, and position-only saves
// (idle timeout). These transactions are applied by the commitLoop on the main
// connection, not by workers.
func (vp *vplayer) enqueueCommitOnly(ctx context.Context, scheduler *applyScheduler, event *binlogdatapb.VEvent, mustSave bool, updatePosOnly bool, sequenceNumber int64, commitParent int64, hasCommitMeta bool) error {
	var order int64
	var pos replication.Position
	var query func(ctx context.Context, sql string) (*sqltypes.Result, error)
	var commit func() error
	var client *vdbClient
	order = vp.parallelOrder.Add(1)
	vp.serialMu.Lock()
	pos = vp.pos
	query = vp.query
	commit = vp.commit
	client = vp.dbClient
	vp.serialMu.Unlock()
	payload := acquireApplyTxnPayload()
	payload.pos = pos
	payload.timestamp = event.Timestamp
	payload.mustSave = mustSave
	payload.events = []*binlogdatapb.VEvent{event}
	payload.rowOnly = false
	payload.commitOnly = true
	payload.updatePosOnly = updatePosOnly
	payload.query = query
	payload.commit = commit
	payload.client = client
	payload.lastEventTimestamp = event.Timestamp
	payload.lastEventCurrentTime = event.CurrentTime
	txn := acquireApplyTxn()
	txn.order = order
	txn.sequenceNumber = sequenceNumber
	txn.commitParent = commitParent
	txn.hasCommitMeta = hasCommitMeta
	txn.forceGlobal = true
	txn.noConflict = updatePosOnly
	txn.payload = payload
	// commitOnly transactions carry a pooled done channel like any other
	// txn, but it is unused: workers forward them directly to commitCh
	// without waiting for completion.
	if err := scheduler.enqueue(txn); err != nil {
		// Match the DDL/OTHER/JOURNAL branch above: return the unsent txn
		// to the pool so retry storms don't leak per-call.
		releaseApplyTxn(txn)
		return err
	}
	return nil
}

// workerLoop runs on each of the N worker goroutines. It blocks on
// scheduler.nextReady() until a transaction is dispatched, applies the row
// events using the worker's private MySQL connection, then sends the txn
// to commitCh. Each worker has double-buffered connections: after sending
// a transaction, the worker rotates to its spare connection and immediately
// starts the next transaction, overlapping apply with the commitLoop's commit.
func (vp *vplayer) workerLoop(ctx context.Context, scheduler *applyScheduler, commitCh chan<- *applyTxn, worker *applyWorker) error {
	// Workers only apply ROW/FIELD/ROWS_QUERY events. Build a narrow local
	// vplayer view once and refresh the DDL barrier snapshots per transaction
	// under serialMu, instead of racing on a whole-struct shallow copy.
	workerVP := workerLocalVPlayer(vp)

	// pendingDone holds the done channel of the most recently sent worker
	// transaction that the commitLoop may still be committing. We capture
	// only the channel (not the *applyTxn) because the commitLoop returns
	// the applyTxn to the pool after signaling done — if the scheduleLoop
	// reacquires it, it drains the channel, which would cause waitPending
	// to block forever if we were still dereferencing through the txn.
	var pendingDone chan struct{}

	waitPending := func() error {
		if pendingDone == nil {
			return nil
		}
		select {
		case <-pendingDone:
			pendingDone = nil
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Register a single ctx.AfterFunc for the lifetime of this worker.
	// On ctx cancellation, close whichever client is currently executing
	// MySQL calls — published via activeApplyClient. Registering per-txn
	// allocates a new closure + runtime bookkeeping on every transaction;
	// this hoists both to once per worker.
	var activeApplyClient atomic.Pointer[vdbClient]
	stopInterrupt := context.AfterFunc(ctx, func() {
		if c := activeApplyClient.Load(); c != nil {
			c.Close()
		}
	})
	defer stopInterrupt()

	// Hoist the OnDdl check: the source's OnDdl action is fixed for the
	// lifetime of the workflow, so we compute once rather than per-txn.
	// When DDL execution is disabled, the worker can skip the per-txn
	// serialMu acquisition that clones postDDL bookkeeping (since those
	// maps stay empty in that mode).
	ddlExecEnabled := vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC ||
		vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC_IGNORE

	// applyOnce applies the transaction's events on the worker's active
	// connection, flushing them in batch mode, and rolls back on error. It
	// returns the event that failed, if any (none when the flush fails).
	applyOnce := func(payload *applyTxnPayload) (*binlogdatapb.VEvent, error) {
		// Publish the current worker client so the worker-scoped
		// context.AfterFunc can close it if ctx is cancelled.
		activeApplyClient.Store(worker.client)
		defer activeApplyClient.Store(nil)
		// Recheck after publishing: this hook has the same missed-cancellation
		// window as the commitLoop's (see commitWorkerTxn) — the one-shot
		// AfterFunc may have fired between nextReady's ctx check and the
		// Store above with a nil client, leaving the apply's blocking calls
		// with no closer.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// DDL bookkeeping (postDDLStalePlans, postDDLDroppedTables) is only
		// populated when OnDdl is EXEC or EXEC_IGNORE. In the default IGNORE
		// mode, these maps stay empty for the workflow's lifetime, so we can
		// skip the serialMu acquisition and per-txn clone entirely. Taking
		// serialMu here on every worker txn was the dominant contention point
		// under parallel apply on OnDdl=IGNORE workflows.
		if ddlExecEnabled {
			vp.serialMu.Lock()
			workerVP.postDDLStalePlans = clonePostDDLStalePlans(vp.postDDLStalePlans)
			workerVP.postDDLDroppedTables = cloneDroppedTables(vp.postDDLDroppedTables)
			vp.serialMu.Unlock()
		}
		for _, event := range payload.events {
			if err := worker.applyEvent(ctx, event, payload.mustSave, &workerVP); err != nil {
				worker.rollback()
				return event, err
			}
		}
		// In batch mode, flush all buffered SQL statements to MySQL in
		// one multi-statement call. This is the key parallelism point:
		// all workers execute their batches concurrently here, while the
		// commitLoop only needs to do a cheap COMMIT + position update.
		if err := worker.flushWorkerBatch(); err != nil {
			worker.rollback()
			return nil, err
		}
		return nil, nil
	}

	// applyWithRetry applies the transaction, and applies it again after a
	// lock wait timeout or deadlock, which a commit-order deadlock surfaces
	// as (see resolveCommitOrderLockWait). It returns the abort generation
	// the successful attempt began at. Other errors are counted, logged and
	// wrapped as the serial applier does.
	applyWithRetry := func(txn *applyTxn) (int64, error) {
		for attempt := 0; ; attempt++ {
			applyGen, _ := scheduler.abortState()
			event, err := applyOnce(txn.payload)
			if err == nil {
				return applyGen, nil
			}
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			if !isLockWaitError(err) {
				if err != io.EOF {
					err = vp.applyEventError(err, event, txn.payload.pos, !txn.payload.pos.IsZero())
				}
				return 0, err
			}
			if err := vp.resolveCommitOrderLockWait(ctx, scheduler, txn, attempt, err); err != nil {
				return 0, err
			}
		}
	}

	// waitPendingOrAbort waits for the previous transaction's commit, like
	// waitPending, unless an abort covers the transaction with the given
	// order, which began applying at abort generation applyGen; it reports
	// whether one did.
	waitPendingOrAbort := func(applyGen, order int64) (bool, error) {
		for {
			aborted, notify := scheduler.abortedSince(applyGen, order)
			if aborted {
				return true, nil
			}
			if pendingDone == nil {
				return false, nil
			}
			select {
			case <-pendingDone:
				pendingDone = nil
			case <-notify:
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		txn, err := scheduler.nextReady(ctx)
		if err != nil {
			return err
		}
		payload := txn.payload
		if payload.commitOnly {
			// Forward commitOnly txns (DDL, OTHER, JOURNAL, position saves)
			// to the commitLoop immediately without waiting for any pending
			// worker commit. commitOnly work runs on the main connection, not
			// the worker's connection, so it has no dependency on the prior
			// row txn's commit. The commitLoop enforces strict ordering via
			// nextOrder regardless of when the txn arrives in commitCh.
			select {
			case commitCh <- txn:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}

		// Apply events on the current active connection. This runs
		// concurrently with the commitLoop committing the previous
		// transaction on the other connection (double-buffering).
		applyGen, err := applyWithRetry(txn)
		if err != nil {
			return err
		}

		// Wait for the previous transaction's commit to complete. Because
		// we waited AFTER applying the current transaction, the apply and
		// commit phases overlapped — this is the key pipelining benefit.
		// If the commit finished during our apply phase, this returns
		// immediately. We must wait here because rotate() switches to the
		// connection that the commitLoop was using for the previous txn.
		//
		// Meanwhile this transaction holds its locks, so a commit-order
		// deadlock abort can cover it: then roll it back, wait for its turn
		// to commit and apply it again, alone.
		for {
			aborted, err := waitPendingOrAbort(applyGen, txn.order)
			if err != nil {
				worker.rollback()
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return err
			}
			if !aborted {
				break
			}
			worker.rollback()
			if err := waitPending(); err != nil {
				return err
			}
			if err := scheduler.waitForTurn(ctx, txn.order); err != nil {
				return err
			}
			if applyGen, err = applyWithRetry(txn); err != nil {
				return err
			}
		}
		payload.applyGen = applyGen

		// Capture the current connection for the payload before rotating.
		// The commitLoop will use these to commit this transaction while
		// the worker moves on to the next transaction on the spare connection.
		//
		// In batch mode we leave payload.query/commit nil and let commitLoop
		// dispatch directly off payload.client via AddQueryToTrxBatch +
		// CommitTrxQueryBatch. The commit still sends "UPDATE …;commit" in
		// one multi-statement round-trip (the combine-commit win), but we
		// avoid allocating two closures per mega-txn just to hold a reference
		// to the worker's active connection.
		payload.client = worker.client
		if !worker.batchMode {
			payload.query = worker.query
			payload.commit = worker.commit
		}

		done := txn.done
		select {
		case commitCh <- txn:
		case <-ctx.Done():
			worker.rollback()
			return ctx.Err()
		}

		// Capture the done channel BEFORE rotating. The commitLoop may
		// return the txn to the pool after signaling done, and
		// acquireApplyTxn drains the channel on reuse. By holding our
		// own reference, we are immune to that race.
		pendingDone = done

		// Rotate to the spare connection for the next transaction.
		// The commitLoop will commit the current txn on the old connection
		// and signal txn.done when it's safe to reuse.
		worker.rotate()
	}
}

// interruptedCommitWaitTimeout bounds how long the commitLoop waits on exit
// for the transaction of a connection it closed mid-commit to land or roll
// back.
var interruptedCommitWaitTimeout = 10 * time.Second

// waitForInterruptedCommit waits, for at most interruptedCommitWaitTimeout,
// until no transaction holds the lock on this stream's row in
// _vt.vreplication. A transaction that updated the position holds it until
// it lands or rolls back, so this waits for the commit of a connection the
// commitLoop closed. It gives up at once if mysqld cannot be reached. A commit
// can take longer, for example while it waits for a semi-sync acknowledgement:
// the stream's next run then waits for it before it reads the position (see
// vreplicator.waitForPreviousRun).
func (vp *vplayer) waitForInterruptedCommit(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), interruptedCommitWaitTimeout)
	defer cancel()
	err := func() error {
		conn, err := vp.vr.mysqld.GetDbaConnection(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		// The context bounds the connect; close the connection at its
		// deadline in case mysqld does not answer the queries either.
		defer context.AfterFunc(ctx, conn.Close)()
		// Don't let the server's lock wait timeouts end the wait first.
		timeout := int64(interruptedCommitWaitTimeout / time.Second)
		if _, err := conn.ExecuteFetch(fmt.Sprintf("set @@session.innodb_lock_wait_timeout = %d, @@session.lock_wait_timeout = %d", timeout, timeout), 1, false); err != nil {
			return err
		}
		_, err = conn.ExecuteFetch(fmt.Sprintf("select pos from %s.vreplication where id = %d for update", sidecar.GetIdentifier(), vp.vr.id), 1, false)
		return err
	}()
	if err != nil {
		log.Warn("Parallel apply: could not wait for an interrupted commit to land or roll back; a restarted stream waits for it before it reads its position",
			vp.vr.logAttrs(slog.Any("error", err))...)
	}
}

// commitLoop receives completed transactions from workers via commitCh and
// commits them in strict order (by the order field). For worker transactions,
// it executes the position update and commit on the worker's connection
// WITHOUT holding serialMu, then briefly locks to update vp state.
// For commitOnly transactions, it applies events on the main connection
// under serialMu.
func (vp *vplayer) commitLoop(ctx context.Context, scheduler *applyScheduler, commitCh <-chan *applyTxn) error {
	// A commit's wire calls (CommitTrxQueryBatch / Commit / ExecuteFetch)
	// block without a context, and the worker's apply-phase cancellation
	// hook does not cover them: activeApplyClient is cleared before the txn
	// is handed to the commitLoop, and worker.close() only runs after the
	// commitLoop returns. A commit stalled on a dead MySQL connection would
	// therefore hang applyEventsParallel's commitDone wait — and with it
	// the controller's shutdown — indefinitely. Publish the worker connection
	// each commit uses so ctx cancellation closes it, erroring the blocked
	// call. (commitOnlyTxn lets the work on the main connection finish.)
	// The position update commits in the same transaction as the row data,
	// but mysqld finishes a COMMIT it has received after its client has gone
	// away, so the commit can land after the call has returned: a restart
	// that read the position before then would apply the transaction again.
	// So once a connection has been closed here, wait for its transaction to
	// land or roll back before returning. That wait is bounded, so a restart
	// waits for the transaction again before it reads the position.
	var activeCommitClient atomic.Pointer[vdbClient]
	var closedMidCommit atomic.Bool
	stopInterrupt := context.AfterFunc(ctx, func() {
		if c := activeCommitClient.Load(); c != nil {
			closedMidCommit.Store(true)
			c.Close()
		}
	})
	defer func() {
		stopInterrupt()
		if closedMidCommit.Load() {
			vp.waitForInterruptedCommit(ctx)
		}
	}()

	updateLag := func(payload *applyTxnPayload) {
		if payload.lastEventTimestamp != 0 {
			tsNs := payload.lastEventTimestamp * 1e9
			now := time.Now().UnixNano()
			offset := now - payload.lastEventCurrentTime
			vp.storeLagSnapshot(tsNs, offset)
			lag := now - tsNs - offset
			if lag >= 0 {
				lagSecs := lag / 1e9
				vp.vr.stats.ReplicationLagSeconds.Store(lagSecs)
				vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, lagSecs)
				return
			}
		}
		snap := vp.loadLagSnapshot()
		behind := time.Now().UnixNano() - snap.timestampNs - snap.offsetNs
		behindSecs := behind / 1e9
		vp.vr.stats.ReplicationLagSeconds.Store(behindSecs)
		vp.vr.stats.VReplicationLagGauges.Set(vp.idStr, behindSecs)
	}

	// commitWorkerTxn handles a worker's row transaction. It executes the
	// position update SQL, optional stop-state update, and commit on the
	// worker's private MySQL connection WITHOUT holding serialMu. This avoids
	// blocking the scheduleLoop during slow MySQL commits.
	commitWorkerTxn := func(txn *applyTxn) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		payload := txn.payload
		dbClient := payload.client
		if dbClient == nil {
			dbClient = vp.activeDBClient()
		}
		activeCommitClient.Store(dbClient)
		defer activeCommitClient.Store(nil)
		// Recheck after publishing: the one-shot AfterFunc may have fired
		// between the entry ctx check and the Store above, found a nil
		// pointer, and exited permanently — leaving a blocking call below
		// with no closer. Err() and cancellation are serialized by the
		// context's internal lock, so either this read observes the
		// cancellation or the callback observes the Store; the window
		// cannot fall between.
		if err := ctx.Err(); err != nil {
			return err
		}

		// Worker batch-mode fast path: the worker set payload.client but left
		// payload.query/commit nil so we wouldn't allocate a closure per
		// mega-txn just to hold a reference to its connection. Use the client
		// directly here. The AddQueryToTrxBatch + CommitTrxQueryBatch pair
		// still sends "UPDATE _vt.vreplication …;commit" in a single
		// multi-statement round-trip.
		var posReached bool
		if payload.client != nil && payload.query == nil && payload.commit == nil {
			// A worker whose events were all skipped (e.g. statement DML on
			// mysql.rds_* tables) never began a transaction; its position is
			// still saved, in a transaction of its own.
			if !payload.client.InTransaction {
				if err := payload.client.Begin(); err != nil {
					return err
				}
			}
			if err := payload.client.AddQueryToTrxBatch(vp.generateUpdatePosQuery(payload.pos, payload.timestamp)); err != nil {
				return err
			}
			posReached = !vp.stopPos.IsZero() && payload.pos.AtLeast(vp.stopPos)
			if posReached {
				if err := vp.setStopPositionStateImmediate(dbClient); err != nil {
					return err
				}
			}
			if err := payload.client.CommitTrxQueryBatch(); err != nil {
				return err
			}
		} else {
			queryFn := payload.query
			if queryFn == nil {
				queryFn = vp.query
			}
			commitFn := payload.commit
			if commitFn == nil {
				commitFn = vp.commit
			}
			var err error
			posReached, err = vp.updatePosWithoutStop(ctx, payload.pos, payload.timestamp, queryFn)
			if err != nil {
				return err
			}
			if posReached {
				if err := vp.setStopPositionStateImmediate(dbClient); err != nil {
					return err
				}
			}
			if err := commitFn(); err != nil {
				return err
			}
		}

		// Briefly lock to update vp state that scheduleLoop reads.
		// Do NOT clear vp.unsavedEvent here: a later empty transaction
		// may have recorded a higher position that hasn't been flushed yet.
		// The idle-timeout saver at the top of scheduleLoop will handle it.
		vp.serialMu.Lock()
		vp.committed = vp.committed || txnHasRows(payload.events)
		vp.recordPositionSave(payload.pos, false)
		// Skip the per-commit FIELD refresh scan when neither map has entries.
		// The common ROW-only steady state has no FIELD events to process,
		// and extractFieldRefreshTables otherwise does a full payload scan
		// that returns nil on every call.
		if len(vp.pendingFieldRefreshTables) != 0 || len(vp.postDDLDroppedTables) != 0 {
			for refreshedName := range extractFieldRefreshTables(payload.events) {
				if vp.pendingFieldRefreshTables != nil {
					key := canonicalPostDDLTableKey(vp.pendingFieldRefreshTables, refreshedName)
					if remaining := vp.pendingFieldRefreshTables[key] - 1; remaining > 0 {
						vp.pendingFieldRefreshTables[key] = remaining
					} else {
						delete(vp.pendingFieldRefreshTables, key)
					}
				}
				delete(vp.postDDLDroppedTables, canonicalPostDDLTableKey(vp.postDDLDroppedTables, refreshedName))
			}
		}
		vp.serialMu.Unlock()

		updateLag(payload)

		// Release scheduler inflight state BEFORE signaling the worker. If
		// markCommitted errors (scheduler closed during teardown), we want
		// the commitLoop to observe the error and unwind rather than letting
		// the worker race ahead to its next txn.
		if err := scheduler.markCommitted(txn); err != nil {
			return err
		}

		// Signal the worker that commit is done so it can reuse its
		// DB connection for the next transaction.
		txn.done <- struct{}{}

		if posReached {
			return io.EOF
		}
		return nil
	}

	// commitOnlyTxn handles commitOnly transactions (DDL, OTHER, JOURNAL,
	// position-only saves). These run on the main connection under serialMu.
	commitOnlyTxn := func(txn *applyTxn) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		payload := txn.payload
		dbClient := payload.client
		if dbClient == nil {
			dbClient = vp.activeDBClient()
		}
		// Like the serial vplayer, let the work on the main connection
		// finish rather than publish it to the cancellation hook. The stream
		// writes its error on this connection once the pipeline stops, and
		// the cancellation can come from a worker failure. And a DDL cannot
		// commit atomically with its position, and mysqld finishes a
		// statement whose client has gone away, so closing the connection
		// mid-DDL would leave the DDL applied without its position and the
		// restarted workflow would fail replaying it.
		vp.serialMu.Lock()
		defer vp.serialMu.Unlock()

		if payload.updatePosOnly {
			savePos := payload.pos
			if savePos.IsZero() {
				savePos = vp.pos
			}
			posReached := !savePos.IsZero() && !vp.stopPos.IsZero() && savePos.AtLeast(vp.stopPos)
			if posReached && vp.saveStop {
				if err := dbClient.BeginImmediate(); err != nil {
					return err
				}
				if _, err := dbClient.ExecuteFetch(vp.generateUpdatePosQuery(savePos, payload.timestamp), 1); err != nil {
					return fmt.Errorf("error %v updating position", err)
				}
				if err := vp.setStopPositionStateImmediate(dbClient); err != nil {
					return err
				}
				if err := dbClient.Commit(); err != nil {
					return err
				}
				vp.recordPositionSave(savePos, false)
				updateLag(payload)
				if err := scheduler.markCommitted(txn); err != nil {
					return err
				}
				return io.EOF
			}

			queryFn := payload.query
			if queryFn == nil {
				queryFn = vp.query
			}

			posReached, err := vp.updatePosWithoutStop(ctx, savePos, payload.timestamp, queryFn)
			if err != nil {
				return err
			}
			if payload.timestamp == 0 {
				if err := vp.vr.updateHeartbeatTime(time.Now().Unix()); err != nil {
					return err
				}
			}
			vp.recordPositionSave(savePos, false)
			if posReached {
				if err := vp.setStopPositionState(dbClient); err != nil {
					return err
				}
			}
			updateLag(payload)
			if err := scheduler.markCommitted(txn); err != nil {
				return err
			}
			if posReached {
				return io.EOF
			}
			return nil
		}

		// The event's position save (updatePos) clears vp.unsavedEvent and
		// refreshes the idle timer, but by now the scheduleLoop may have
		// recorded a later empty transaction as the unsaved event. Keep it,
		// and the timer, as commitWorkerTxn does, or an idle stream keeps
		// its saved position at this earlier event.
		if laterUnsaved, lastSaved := vp.unsavedEvent, vp.timeLastSaved; laterUnsaved != nil {
			defer func() {
				vp.unsavedEvent = laterUnsaved
				vp.timeLastSaved = lastSaved
			}()
		}

		// Temporarily swap pos for the main connection's updatePos call.
		prevPos := vp.pos
		if !payload.pos.IsZero() {
			vp.pos = payload.pos
		}
		defer func() { vp.pos = prevPos }()

		// applyEvent handles position updates internally for DDL, OTHER,
		// and JOURNAL events, and returns io.EOF when the stop position
		// is reached or when a JOURNAL forces termination. We therefore
		// do NOT call updatePos again below — doing so would produce a
		// redundant _vt.vreplication write and create an awkward
		// partial-failure window where applyEvent succeeded but a second
		// position write could fail.
		event := payload.events[0]
		ddlExecuted := false
		publishExecIgnoreDDLBarrier := false
		var terminalErr error
		if event.Type == binlogdatapb.VEventType_DDL {
			var err error
			ddlExecuted, err = vp.applyDDLEvent(ctx, event)
			if err != nil {
				if !errors.Is(err, io.EOF) {
					return err
				}
				terminalErr = err
			}
			// The DDL can have taken long enough to stall the stream, even if
			// EXEC_IGNORE then ignored its error. Its position is saved, so the
			// next run goes on after it.
			if ddlExecuted || vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC_IGNORE {
				vp.committed = true
			}
			if !ddlExecuted && vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC_IGNORE {
				publishExecIgnoreDDLBarrier, err = shouldPublishExecIgnoreDDLBarrier(ctx, vp, event.Statement)
				if err != nil {
					return vterrors.Wrapf(err, "failed to inspect EXEC_IGNORE DDL target schema")
				}
			}
		} else if err := vp.applyEvent(ctx, event, payload.mustSave); err != nil {
			if !errors.Is(err, io.EOF) {
				return err
			}
			terminalErr = err
		}
		// After EXEC DDLs and all EXEC_IGNORE DDLs, refresh FK and trigger
		// metadata so that ADD/DROP FOREIGN KEY and changes to triggers, which
		// a DDL can add, move or drop, are reflected in subsequent conflict
		// detection. EXEC_IGNORE still advances the stream position after a
		// statement error, and that error can mean the target is already in the
		// post-DDL state (for example, dropping a foreign key that's already
		// gone). Continuing with the old metadata would silently miss conflicts.
		//
		// We hold serialMu for the DB round-trip here. DDL is rare, and
		// the main connection must not be used concurrently by scheduleLoop.
		// Fail fast on refresh errors: stale metadata after a schema change
		// would silently compromise conflict detection.
		if event.Type == binlogdatapb.VEventType_DDL && (ddlExecuted || vp.vr.source.OnDdl == binlogdatapb.OnDDLAction_EXEC_IGNORE) {
			if err := vp.loadCrossTableDependencies(ctx); err != nil {
				if ctx.Err() != nil {
					// The applier stopped after it saved the DDL's position.
					return ctx.Err()
				}
				return vterrors.Wrapf(err, "failed to refresh FK and trigger metadata after DDL")
			}
		}
		if event.Type == binlogdatapb.VEventType_DDL && (ddlExecuted || publishExecIgnoreDDLBarrier) {
			vp.tablePlansMu.RLock()
			ddlStalePlans, conservative := extractDDLAffectedTables(event.Statement, vp.vr.vre.env.Parser(), vp.tablePlans, vp.postDDLDroppedTables)
			// An entry stays recorded after it resolves, until every entry has.
			// Drop the resolved one for a table this DDL affects again, before
			// a rename can retarget it, or the merge keeps its stale plan and
			// this DDL's entry resolves at once. This DDL's own entries merge
			// even when resolved, which only a DROP of a name already dropped
			// is, so that an entry recorded for the name since then, such as a
			// recreate's, can clear through the drop.
			for name := range resolvedPostDDLStalePlans(vp.tablePlans, vp.postDDLDroppedTables, vp.postDDLStalePlans) {
				if _, ok := ddlStalePlans[name]; ok {
					delete(vp.postDDLStalePlans, name)
				}
			}
			renameTargets := extractDDLRenameTargets(event.Statement, vp.vr.vre.env.Parser())
			retargetPostDDLStalePlans(vp.postDDLStalePlans, renameTargets, vp.tablePlans)
			vp.tablePlansMu.RUnlock()
			vp.postDDLStalePlans = mergePostDDLStalePlans(vp.postDDLStalePlans, ddlStalePlans)
			vp.postDDLConservative = vp.postDDLConservative || conservative
			vp.postDDLDroppedTables = mergeDroppedTables(vp.postDDLDroppedTables, extractDroppedTables(event.Statement, vp.vr.vre.env.Parser()))
			vp.rebuildPostDDLTablePlans(ctx)
		}
		updateLag(payload)
		if err := scheduler.markCommitted(txn); err != nil {
			return err
		}
		return terminalErr
	}

	commitTxn := func(txn *applyTxn) error {
		if txn.payload.commitOnly {
			return commitOnlyTxn(txn)
		}
		return commitWorkerTxn(txn)
	}

	pending := make(map[int64]*applyTxn)
	nextOrder := int64(1)

	// On error exit, release all remaining pending entries to return pool
	// objects that would otherwise be leaked. We intentionally do NOT
	// signal txn.done here: workers unblock via ctx.Done() instead (the
	// caller cancels the context on commitLoop error). Signaling done
	// would tell the worker its old connection is safe to reuse, but
	// the commit may have failed leaving the connection in a dirty state.
	defer func() {
		for _, txn := range pending {
			releaseApplyTxn(txn)
		}
	}()

	// abortCovered rolls back each buffered worker transaction that a
	// commit-order deadlock abort covers (see applyScheduler.abortGen): it
	// holds its locks while it waits for its turn to commit, and the
	// transaction that requested the abort may be waiting on them.
	abortCovered := func(txns ...*applyTxn) error {
		for _, txn := range txns {
			payload := txn.payload
			// A transaction that never began a MySQL transaction (its events
			// were all skipped statement DML) holds no locks, so it cannot be
			// what the requester waits on, and has nothing to replay: the
			// commit saves its position in a transaction of its own.
			if payload.commitOnly || payload.aborted || payload.client == nil || !payload.client.InTransaction {
				continue
			}
			if aborted, _ := scheduler.abortedSince(payload.applyGen, txn.order); !aborted {
				continue
			}
			if err := payload.client.Rollback(); err != nil {
				return vterrors.Wrapf(err, "failed to roll back transaction %d for a commit-order deadlock abort", txn.order)
			}
			payload.aborted = true
		}
		return nil
	}
	abortCoveredPending := func() error {
		for _, txn := range pending {
			if err := abortCovered(txn); err != nil {
				return err
			}
		}
		return nil
	}

	// receiveQueued moves the transactions already waiting in commitCh into
	// pending, without blocking. While the commitLoop replays a transaction it
	// does not read commitCh, and a later transaction waiting there, or in a
	// worker blocked on sending to it, may hold the lock the replay waits on.
	commitChClosed := false
	receiveQueued := func() error {
		for !commitChClosed {
			select {
			case txn, ok := <-commitCh:
				if !ok {
					commitChClosed = true
					return nil
				}
				if txn.order == 0 {
					return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "parallel apply commit txn missing order: payload=%+v", txn.payload)
				}
				pending[txn.order] = txn
			default:
				return nil
			}
		}
		return nil
	}

	// reapply applies an aborted transaction again, now that it is its turn
	// to commit, by replaying its recorded statements on its connection. It
	// is the earliest uncommitted transaction, so a lock wait means that a later
	// one holds the lock, or something outside the stream does: abort the later
	// ones, including the buffered ones and the ones waiting in commitCh, and
	// replay again.
	reapply := func(txn *applyTxn) error {
		payload := txn.payload
		for attempt := 0; ; attempt++ {
			applyGen, _ := scheduler.abortState()
			activeCommitClient.Store(payload.client)
			err := ctx.Err()
			if err == nil {
				err = payload.client.replayTrx()
			}
			activeCommitClient.Store(nil)
			if err == nil {
				payload.aborted = false
				payload.applyGen = applyGen
				return nil
			}
			_ = payload.client.Rollback()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !isLockWaitError(err) {
				return vterrors.Wrapf(err, "failed to apply transaction %d again after a lock wait rolled it back", txn.order)
			}
			if err := vp.resolveCommitOrderLockWait(ctx, scheduler, txn, attempt, err); err != nil {
				return err
			}
			if err := receiveQueued(); err != nil {
				return err
			}
			if err := abortCoveredPending(); err != nil {
				return err
			}
		}
	}

	// commitWithRetry commits the transaction whose turn it is, after applying
	// it again if it was rolled back. When a worker transaction's position
	// update or COMMIT times out waiting for a lock, it rolls the transaction
	// back and applies and commits all of it again: after a COMMIT that timed
	// out, behind a global read lock, MySQL has already rolled the rows back,
	// so sending only the position update again would save it without them. No
	// other transaction of the stream holds the lock, as only the one whose
	// turn it is updates the position. The stream's main connection can, when it
	// saves time_throttled, and so can something outside the stream. Like the
	// serial applier's, the retries go on until the lock is released or the
	// stream stops.
	commitWithRetry := func(txn *applyTxn) error {
		payload := txn.payload
		client := payload.client
		if payload.commitOnly || client == nil {
			return commitTxn(txn)
		}
		for {
			if payload.aborted {
				if err := reapply(txn); err != nil {
					return err
				}
			}
			// A transaction whose events were all skipped never began, so it
			// has nothing to apply again.
			began := client.InTransaction
			recorded := 0
			if began {
				recorded = len(client.queries)
			}
			workflowState := vp.vr.getState()
			err := commitTxn(txn)
			if err == nil || !isLockWaitError(err) {
				return err
			}
			vp.logCommitLockWait(txn, err)
			activeCommitClient.Store(client)
			err = ctx.Err()
			if err == nil {
				err = client.Rollback()
			}
			activeCommitClient.Store(nil)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				return vterrors.Wrapf(err, "failed to roll back transaction %d after its commit waited for a lock", txn.order)
			}
			// Leave the position update and the COMMIT out of the replay.
			client.queries = client.queries[:recorded]
			payload.aborted = began
			// Reaching the stop position sets the state in the same
			// transaction. Undo that too, or the retry would not log it, and the
			// stream would look stopped meanwhile.
			vp.vr.storeState(workflowState)
			vp.vr.stats.State.Store(workflowState.String())
			select {
			case <-time.After(dbLockRetryDelay):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	// applyError counts, logs and wraps an error from applying or committing
	// a transaction, as the serial applier does for the events it applies,
	// unless the error ends the stream or comes from cancellation.
	applyError := func(err error, payload *applyTxnPayload) error {
		if errors.Is(err, io.EOF) || ctx.Err() != nil {
			return err
		}
		var event *binlogdatapb.VEvent
		if payload.commitOnly && len(payload.events) > 0 {
			event = payload.events[0]
		}
		return vp.applyEventError(err, event, payload.pos, !payload.pos.IsZero())
	}

	drainPending := func() error {
		for {
			next := pending[nextOrder]
			if next == nil {
				break
			}
			delete(pending, nextOrder)
			if err := commitWithRetry(next); err != nil {
				// Re-add the failed txn so the defer cleanup can
				// signal its done channel and release it to the pool.
				pending[nextOrder] = next
				return applyError(err, next.payload)
			}
			releaseApplyTxn(next)
			nextOrder++
		}
		return nil
	}

	var scannedAbortGen int64
	for {
		// Scan whenever an abort happened since the last scan, not only when
		// one is noticed while waiting here: one can happen while draining.
		abortGen, abortNotify := scheduler.abortState()
		if abortGen != scannedAbortGen {
			if err := abortCoveredPending(); err != nil {
				return err
			}
			scannedAbortGen = abortGen
		}
		select {
		case <-abortNotify:
			// Scanned at the top of the loop.
		case txn, ok := <-commitCh:
			if !ok {
				// The commit channel has been closed so we cannot add anything else.
				// We only need to drain any already pending transactions.
				if err := drainPending(); err != nil {
					return err
				}
				if len(pending) > 0 {
					return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "parallel apply commit missing order: pending=%d next=%d", len(pending), nextOrder)
				}
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if txn.order == 0 {
				// All production enqueue paths assign order via
				// vp.parallelOrder.Add(1), which is monotonic and starts at 1.
				// Reaching here means a regression introduced an unordered
				// txn — silently committing it would bypass strict ordering
				// and break the monotonic position invariant on
				// _vt.vreplication.pos. Fail fast so the workflow restarts
				// cleanly from the last durable position.
				return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "parallel apply commit txn missing order: payload=%+v", txn.payload)
			}
			// Add the new transaction to be committed and then drain all pending ones.
			pending[txn.order] = txn
			// An abort may have covered it on its way here, after its worker
			// last checked.
			if err := abortCovered(txn); err != nil {
				return err
			}
			if err := drainPending(); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
