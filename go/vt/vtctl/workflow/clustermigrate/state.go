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
	"log/slog"
	"strconv"
	"strings"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
)

const (
	// metaKeyPrefix namespaces durable ClusterMigrate metadata in topo.
	metaKeyPrefix = "cluster_migrate"

	// journalKeyPrefix namespaces durable transition journals in topo.
	journalKeyPrefix = "cluster_migrate_journal"

	// peerMarkerPrefix marks peer clusters referenced by active ClusterMigrate
	// workflows so RebuildSrvVSchema pre-warms them without exposing plain Mounts.
	peerMarkerPrefix = "cluster_migrate_peer"

	// fenceKeyPrefix namespaces persistent per-keyspace monotonic fencing epochs
	// in topo metadata so tablets reject delayed zombie RPCs across lock handoffs.
	fenceKeyPrefix = "cluster_migrate_fence"
)

// clusterMigrateMeta stores durable cross-cluster migration configuration on
// the target cluster's global topo.
type clusterMigrateMeta struct {
	// Workflow is the forward VReplication workflow name on the target cluster.
	Workflow string `json:"workflow"`

	// SourceKeyspace is the keyspace name on the source cluster.
	SourceKeyspace string `json:"source_keyspace"`

	// TargetKeyspace is the keyspace name on the target cluster.
	TargetKeyspace string `json:"target_keyspace"`

	// SourceCluster is the peer name registered on target topo pointing to source.
	SourceCluster string `json:"source_cluster"`

	// TargetCluster is the peer name registered on source topo pointing to target.
	TargetCluster string `json:"target_cluster"`

	// Tables is the list of user tables migrated by this workflow.
	Tables []string `json:"tables"`

	// CreatedTables records tables created by Create on target so Cancel never
	// drops pre-existing tables.
	CreatedTables []string `json:"created_tables,omitempty"`

	// SourceCells lists cells on the source cluster used by forward VReplication.
	SourceCells []string `json:"source_cells,omitempty"`

	// TargetCells lists cells on the target cluster used by reverse VReplication.
	TargetCells []string `json:"target_cells,omitempty"`

	// TabletTypes is the comma-separated tablet types for VReplication tablet picking.
	TabletTypes string `json:"tablet_types,omitempty"`

	// OnDdl records the VReplication OnDDL policy preserved across reverse/forward switches.
	OnDdl string `json:"on_ddl,omitempty"`

	// TabletSelectionPreference records the tablet selection preference for VReplication.
	TabletSelectionPreference tabletmanagerdatapb.TabletSelectionPreference `json:"tablet_selection_preference,omitempty"`

	// SkipSchemaCopy records whether Create skipped schema copy so Cancel clears DeniedTables properly.
	SkipSchemaCopy bool `json:"skip_schema_copy,omitempty"`

	// SourceTopoKey is the canonical source topo identity (server/root) used for deadlock-free lock ordering.
	SourceTopoKey string `json:"source_topo_key,omitempty"`

	// TargetTopoKey is the canonical target topo identity (server/root) used for deadlock-free lock ordering.
	TargetTopoKey string `json:"target_topo_key,omitempty"`

	// Creating is true while Create is still executing (before routes, SrvVSchema,
	// and initial streams are committed). Storing this flag atomically inside the
	// metadata object guarantees a delayed in-flight Create(meta) from a zombie
	// operator can never appear as a committed workflow without routes.
	Creating bool `json:"creating,omitempty"`
}

// switchJournalPhase represents the durable phase of a cross-cluster transition.
type switchJournalPhase string

const (
	journalPhasePrePoNR        switchJournalPhase = "pre_ponr"
	journalPhasePoNR           switchJournalPhase = "ponr_reached"
	journalPhaseSwitchingReads switchJournalPhase = "switching_reads"
	journalPhaseCompleting     switchJournalPhase = "completing"
	journalPhaseCancelling     switchJournalPhase = "cancelling"
)

// clusterMigrateJournal persists the exact transition state in target topo so
// retries never guess Point of No Return or finalization state from streams.
type clusterMigrateJournal struct {
	// AttemptID uniquely identifies this transition attempt.
	AttemptID int64 `json:"attempt_id"`

	// Direction is "forward", "backward", "complete", or "cancel".
	Direction string `json:"direction"`

	// Phase records the durable stage of the transition.
	Phase switchJournalPhase `json:"phase"`

	// FromPositions stores each from-shard's frozen GTID position.
	FromPositions map[string]string `json:"from_positions,omitempty"`

	// ToPositions stores each to-shard's GTID position recorded after catch-up.
	ToPositions map[string]string `json:"to_positions,omitempty"`

	// ReadReplica records whether an in-progress switching_reads journal includes REPLICA.
	ReadReplica bool `json:"read_replica,omitempty"`

	// ReadRdonly records whether an in-progress switching_reads journal includes RDONLY.
	ReadRdonly bool `json:"read_rdonly,omitempty"`

	// IgnoredSource records whether a completing/cancelling attempt ran with --ignore-source-keyspace.
	IgnoredSource bool `json:"ignored_source,omitempty"`
}

func metaKey(targetKeyspace, workflow string) string {
	return fmt.Sprintf("%s:%s:%s", metaKeyPrefix, targetKeyspace, workflow)
}

func journalKey(targetKeyspace, workflow string) string {
	return fmt.Sprintf("%s:%s:%s", journalKeyPrefix, targetKeyspace, workflow)
}

func peerMarkerKey(peerName, targetKeyspace, workflow string) string {
	return fmt.Sprintf("%s:%s:%s:%s", peerMarkerPrefix, peerName, targetKeyspace, workflow)
}

// FenceKey returns the persistent topo metadata key storing the monotonic
// server-side fencing epoch for keyspace.
func FenceKey(keyspace string) string {
	return fmt.Sprintf("%s:%s", fenceKeyPrefix, keyspace)
}

// bumpFenceEpoch atomically allocates and persists the next monotonic fencing
// epoch for keyspace in ts using versioned metadata CAS. Epochs are never
// deleted on workflow completion so delayed zombie RPCs can never beat a future
// workflow's epoch.
func bumpFenceEpoch(ctx context.Context, ts *topo.Server, keyspace string) (uint64, error) {
	key := FenceKey(keyspace)
	const maxAttempts = 10
	for range maxAttempts {
		raw, ver, err := ts.GetMetadataWithVersion(ctx, key)
		var next uint64
		switch {
		case err == nil:
			cur, parseErr := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
			if parseErr != nil {
				return 0, vterrors.Wrapf(parseErr, "invalid fencing epoch %q in topo for %s", raw, key)
			}
			next = cur + 1
		case topo.IsErrType(err, topo.NoNode):
			ver = nil
			next = 1
		default:
			return 0, vterrors.Wrapf(err, "failed to read fencing epoch for %s", keyspace)
		}

		if _, saveErr := ts.SaveMetadataWithVersion(ctx, key, strconv.FormatUint(next, 10), ver); saveErr != nil {
			if topo.IsErrType(saveErr, topo.BadVersion) || topo.IsErrType(saveErr, topo.NodeExists) {
				continue
			}
			return 0, vterrors.Wrapf(saveErr, "failed to advance fencing epoch for %s to %d", keyspace, next)
		}
		return next, nil
	}
	return 0, vterrors.Errorf(vtrpcpb.Code_ABORTED, "fencing epoch CAS contention on %s after %d attempts", keyspace, maxAttempts)
}

func directionString(d Direction) string {
	if d == DirectionForward {
		return "forward"
	}
	return "backward"
}

// clearPhantomCancellingJournal checks whether a cancelling journal is a
// phantom artifact left by a delayed in-flight Create(journal=cancelling) from
// a lease-expired zombie Cancel that arrived AFTER a competing SwitchTraffic
// already switched writes to target. A live Cancel never starts when writes
// are on target, and SwitchTraffic cannot start while cancelling exists, so
// (journal.Phase == cancelling && writesOnTarget) is exclusively a zombie
// artifact. Clearing it via CAS breaks any 3-way deadlock between Cancel,
// ReverseTraffic, and Complete.
func (s *Service) clearPhantomCancellingJournal(
	ctx context.Context,
	meta *clusterMigrateMeta,
	journal *clusterMigrateJournal,
	journalVer topo.Version,
	targetRules map[string]topo.KeyspaceRoute,
	checkLocks func() error,
) (cleared bool, err error) {
	if journal == nil || journal.Phase != journalPhaseCancelling {
		return false, nil
	}
	wantTargetLocal := topo.KeyspaceRoute{Keyspace: meta.TargetKeyspace}
	if targetRules[meta.TargetKeyspace] != wantTargetLocal {
		return false, nil
	}
	if err := checkLocks(); err != nil {
		return false, err
	}
	s.logger.Warn("clearing phantom cancelling journal left by delayed zombie Cancel while writes are live on target",
		slog.String("target_keyspace", meta.TargetKeyspace),
		slog.String("workflow", meta.Workflow),
		slog.Int64("attempt_id", journal.AttemptID),
	)
	if err := s.deleteJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journalVer); err != nil {
		return false, vterrors.Wrapf(err, "failed to clear phantom cancelling journal")
	}
	return true, nil
}

// shouldResumePostPoNR reports whether a write-switch retry should skip Steps 1
// to 3 and resume directly from Step 4. It requires a durable PoNR journal for
// the same direction and confirmation that every from-shard is still fenced.
func shouldResumePostPoNR(journal *clusterMigrateJournal, direction Direction, allFromDenied bool) bool {
	if journal == nil {
		return false
	}
	return journal.Phase == journalPhasePoNR &&
		journal.Direction == directionString(direction) &&
		allFromDenied
}

// shouldRecoverPrePoNR reports whether a write-switch retry is recovering from
// a pre-PoNR crash and must clean up partial reverse streams and restart target
// streams before ready-to-switch validation.
func shouldRecoverPrePoNR(journal *clusterMigrateJournal, direction Direction) bool {
	if journal == nil {
		return false
	}
	return journal.Phase == journalPhasePrePoNR &&
		journal.Direction == directionString(direction)
}

func (s *Service) saveMetaCAS(ctx context.Context, meta *clusterMigrateMeta, version topo.Version) (topo.Version, error) {
	raw, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	return s.ts.SaveMetadataWithVersion(ctx, metaKey(meta.TargetKeyspace, meta.Workflow), string(raw), version)
}

func (s *Service) deleteMetaCAS(ctx context.Context, targetKeyspace, workflow string, version topo.Version) error {
	if s.buggify != nil && s.buggify.SkipLeaseFencingCheck {
		version = nil
	} else if version == nil {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "refusing non-CAS metadata delete for %s.%s", targetKeyspace, workflow)
	}
	err := s.ts.DeleteMetadataWithVersion(ctx, metaKey(targetKeyspace, workflow), version)
	if topo.IsErrType(err, topo.NoNode) {
		return nil
	}
	return err
}

func (s *Service) loadMeta(ctx context.Context, targetKeyspace, workflow string) (*clusterMigrateMeta, error) {
	meta, _, err := s.loadMetaWithVersion(ctx, targetKeyspace, workflow)
	return meta, err
}

func (s *Service) loadMetaWithVersion(ctx context.Context, targetKeyspace, workflow string) (*clusterMigrateMeta, topo.Version, error) {
	key := metaKey(targetKeyspace, workflow)
	raw, ver, err := s.ts.GetMetadataWithVersion(ctx, key)
	if err != nil {
		if topo.IsErrType(err, topo.NoNode) {
			return nil, nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "ClusterMigrate workflow %s.%s not found", targetKeyspace, workflow)
		}
		return nil, nil, err
	}
	var meta clusterMigrateMeta
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		return nil, nil, vterrors.Wrapf(err, "failed to decode ClusterMigrate metadata for %s.%s", targetKeyspace, workflow)
	}
	return &meta, ver, nil
}

func (s *Service) saveJournalCAS(ctx context.Context, targetKeyspace, workflow string, journal *clusterMigrateJournal, version topo.Version) (topo.Version, error) {
	raw, err := json.Marshal(journal)
	if err != nil {
		return nil, err
	}
	if s.buggify != nil && s.buggify.SkipLeaseFencingCheck {
		return nil, s.ts.UpsertMetadata(ctx, journalKey(targetKeyspace, workflow), string(raw))
	}
	return s.ts.SaveMetadataWithVersion(ctx, journalKey(targetKeyspace, workflow), string(raw), version)
}

func (s *Service) loadJournal(ctx context.Context, targetKeyspace, workflow string) (*clusterMigrateJournal, error) {
	j, _, err := s.loadJournalWithVersion(ctx, targetKeyspace, workflow)
	return j, err
}

func (s *Service) loadJournalWithVersion(ctx context.Context, targetKeyspace, workflow string) (*clusterMigrateJournal, topo.Version, error) {
	key := journalKey(targetKeyspace, workflow)
	raw, ver, err := s.ts.GetMetadataWithVersion(ctx, key)
	if err != nil {
		if topo.IsErrType(err, topo.NoNode) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	var journal clusterMigrateJournal
	if err := json.Unmarshal([]byte(raw), &journal); err != nil {
		return nil, nil, vterrors.Wrapf(err, "failed to decode ClusterMigrate journal for %s.%s", targetKeyspace, workflow)
	}
	return &journal, ver, nil
}

// deleteOrphanJournal deletes a trailing journal left behind by an earlier
// already-completed/cancelled run of the same workflow name (whose metadata no
// longer exists). It loads the journal's current version and deletes using CAS.
func (s *Service) deleteOrphanJournal(ctx context.Context, targetKeyspace, workflow string) error {
	_, ver, err := s.loadJournalWithVersion(ctx, targetKeyspace, workflow)
	if err != nil || ver == nil {
		return err
	}
	return s.deleteJournalCAS(ctx, targetKeyspace, workflow, ver)
}

func (s *Service) deleteJournalCAS(ctx context.Context, targetKeyspace, workflow string, version topo.Version) error {
	if s.buggify != nil && s.buggify.SkipLeaseFencingCheck {
		version = nil
	} else if version == nil {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "refusing non-CAS journal delete for %s.%s", targetKeyspace, workflow)
	}
	err := s.ts.DeleteMetadataWithVersion(ctx, journalKey(targetKeyspace, workflow), version)
	if topo.IsErrType(err, topo.NoNode) {
		return nil
	}
	return err
}
