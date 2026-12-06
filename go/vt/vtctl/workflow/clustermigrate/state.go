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

func directionString(d Direction) string {
	if d == DirectionForward {
		return "forward"
	}
	return "backward"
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

func (s *Service) saveMeta(ctx context.Context, meta *clusterMigrateMeta) error {
	raw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return s.ts.UpsertMetadata(ctx, metaKey(meta.TargetKeyspace, meta.Workflow), string(raw))
}

func (s *Service) loadMeta(ctx context.Context, targetKeyspace, workflow string) (*clusterMigrateMeta, error) {
	key := metaKey(targetKeyspace, workflow)
	entries, err := s.ts.GetMetadata(ctx, key)
	if err != nil {
		return nil, err
	}
	raw, ok := entries[key]
	if !ok {
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "ClusterMigrate workflow %s.%s not found", targetKeyspace, workflow)
	}
	var meta clusterMigrateMeta
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		return nil, vterrors.Wrapf(err, "failed to decode ClusterMigrate metadata for %s.%s", targetKeyspace, workflow)
	}
	return &meta, nil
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

func (s *Service) deleteJournal(ctx context.Context, targetKeyspace, workflow string) error {
	return s.deleteJournalCAS(ctx, targetKeyspace, workflow, nil)
}

func (s *Service) deleteJournalCAS(ctx context.Context, targetKeyspace, workflow string, version topo.Version) error {
	if s.buggify != nil && s.buggify.SkipLeaseFencingCheck {
		version = nil
	}
	err := s.ts.DeleteMetadataWithVersion(ctx, journalKey(targetKeyspace, workflow), version)
	if topo.IsErrType(err, topo.NoNode) {
		return nil
	}
	return err
}
