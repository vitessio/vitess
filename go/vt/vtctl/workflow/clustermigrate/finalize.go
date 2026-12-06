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
	"fmt"
	"log/slog"
	"strings"
	"time"

	"vitess.io/vitess/go/sqlescape"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vterrors"
)

func isMissingExternalClusterErr(err error) bool {
	if err == nil {
		return false
	}
	return topo.IsErrType(err, topo.NoNode) || strings.Contains(err.Error(), "no vitess cluster found")
}

// openSourceForFinalize opens the source cluster topo server for Complete or
// Cancel. If a prior attempt already entered expectedPhase (completing or
// cancelling) and cleaned up the source peer registration before crashing, it
// returns (nil, nil) so the retry converges cleanly.
func (s *Service) openSourceForFinalize(
	ctx context.Context,
	meta *clusterMigrateMeta,
	ignoreSource bool,
	requireSourceCleanup bool,
	expectedPhase switchJournalPhase,
) (*topo.Server, error) {
	if ignoreSource {
		return nil, nil
	}
	sourceTs, err := s.ts.OpenExternalVitessClusterServer(ctx, meta.SourceCluster)
	if err == nil {
		return sourceTs, nil
	}
	if isMissingExternalClusterErr(err) {
		if expectedPhase == journalPhaseCancelling && meta.Creating {
			s.logger.Warn("source peer registration absent for incomplete Create; continuing Cancel cleanup on target",
				slog.String("target_keyspace", meta.TargetKeyspace),
				slog.String("workflow", meta.Workflow),
				slog.String("source_cluster", meta.SourceCluster),
			)
			return nil, nil
		}
		if j, jErr := s.loadJournal(ctx, meta.TargetKeyspace, meta.Workflow); jErr == nil && j != nil && j.Phase == expectedPhase {
			if requireSourceCleanup && j.IgnoredSource {
				return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"source peer %q was already removed by an earlier --ignore-source-keyspace attempt; pass --ignore-source-keyspace or clean up source manually",
					meta.SourceCluster)
			}
			s.logger.Warn("source peer registration already cleaned up by earlier finalization attempt; continuing retry",
				slog.String("target_keyspace", meta.TargetKeyspace),
				slog.String("workflow", meta.Workflow),
				slog.String("source_cluster", meta.SourceCluster),
				slog.String("phase", string(expectedPhase)),
			)
			return nil, nil
		}
	}
	return nil, vterrors.Wrapf(err, "failed to open source cluster %q (pass --ignore-source-keyspace if source is unavailable)", meta.SourceCluster)
}

func (s *Service) runTabletCleanupHooks(ctx context.Context, ts *topo.Server, primaries []shardPrimary, workflow string) {
	fencedCtx := s.fenceCtx(ctx, ts)
	for _, sp := range primaries {
		if s.cleanup.DeleteVDiff != nil {
			s.cleanup.DeleteVDiff(fencedCtx, s.tmc, sp.primary.Tablet, workflow)
		}
		if s.cleanup.OptimizeCopyState != nil {
			s.cleanup.OptimizeCopyState(s.tmc, sp.primary.Tablet)
		}
	}
}

// Complete finalizes a switched cross-cluster migration under deterministic
// locks, cleaning up streams, routing rules, and unreferenced peers.
func (s *Service) Complete(ctx context.Context, req *vtctldatapb.ClusterMigrateCompleteRequest) (resp *vtctldatapb.ClusterMigrateCompleteResponse, err error) {
	meta, err := s.loadMeta(ctx, req.TargetKeyspace, req.Workflow)
	if err != nil {
		return nil, err
	}

	sourceTs, err := s.openSourceForFinalize(ctx, meta, req.IgnoreSourceKeyspace, req.CleanupSource, journalPhaseCompleting)
	if err != nil {
		return nil, err
	}
	if sourceTs != nil {
		defer sourceTs.Close()
	}

	var sourceLockCtx, targetLockCtx context.Context
	if sourceTs != nil {
		var unlock func(*error)
		var lockErr error
		sourceLockCtx, targetLockCtx, unlock, lockErr = lockBothClusterKeyspaces(
			ctx,
			sourceTs, lockOrderKey(meta.SourceTopoKey, meta.SourceCluster, meta.SourceKeyspace), meta.SourceKeyspace,
			s.ts, lockOrderKey(meta.TargetTopoKey, meta.TargetCluster, meta.TargetKeyspace), meta.TargetKeyspace,
			"ClusterMigrateComplete",
			defaultTimeout+60*time.Second,
		)
		if lockErr != nil {
			return nil, lockErr
		}
		defer unlock(&err)
	} else {
		var targetUnlock func(*error)
		var lockErr error
		targetLockCtx, targetUnlock, lockErr = s.ts.LockKeyspace(ctx, meta.TargetKeyspace, "ClusterMigrateComplete", topo.WithTTL(defaultTimeout+60*time.Second))
		if lockErr != nil {
			return nil, lockErr
		}
		defer targetUnlock(&err)
	}
	checkLocks := s.newLockChecker(sourceLockCtx, meta.SourceKeyspace, targetLockCtx, meta.TargetKeyspace)
	s, err = s.withFencedClusterTMC(ctx, checkLocks, sourceTs, meta.SourceKeyspace, s.ts, meta.TargetKeyspace)
	if err != nil {
		return nil, err
	}

	// Re-load metadata UNDER the lock to prevent a TOCTOU race with concurrent Cancel/Complete.
	meta, metaVer, err := s.loadMetaWithVersion(ctx, req.TargetKeyspace, req.Workflow)
	if err != nil {
		return nil, err
	}
	if meta.Creating {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"cannot complete ClusterMigrate %s.%s: Create did not finish (run ClusterMigrateCancel to clean up)",
			meta.TargetKeyspace, meta.Workflow)
	}

	journal, journalVer, jErr := s.loadJournalWithVersion(ctx, meta.TargetKeyspace, meta.Workflow)
	if jErr != nil {
		return nil, jErr
	}
	if journal != nil && (journal.Phase == journalPhaseCancelling || (journal.Phase == journalPhasePrePoNR && journal.Direction == "forward")) {
		targetRules, rErr := topotools.GetKeyspaceRouteTargets(ctx, s.ts)
		if rErr != nil {
			return nil, rErr
		}
		if journal.Phase == journalPhaseCancelling {
			cleared, cErr := s.clearPhantomCancellingJournal(ctx, meta, journal, journalVer, targetRules, checkLocks)
			if cErr != nil {
				return nil, cErr
			}
			if cleared {
				journal = nil
				journalVer = nil
			}
		} else if targetRules[meta.TargetKeyspace] == (topo.KeyspaceRoute{Keyspace: meta.TargetKeyspace}) {
			targetPrimaries, pErr := loadServingShardPrimaries(ctx, s.ts, meta.TargetKeyspace)
			if pErr != nil {
				return nil, pErr
			}
			dstDenied, dErr := allPrimariesDenied(ctx, s.ts, meta.TargetKeyspace, targetPrimaries)
			if dErr != nil {
				return nil, dErr
			}
			if !dstDenied {
				if err := checkLocks(); err != nil {
					return nil, err
				}
				s.logger.Warn("clearing phantom pre_ponr(forward) journal left by delayed zombie switch while target is live",
					slog.String("target_keyspace", meta.TargetKeyspace),
					slog.String("workflow", meta.Workflow),
				)
				if err := s.deleteJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journalVer); err != nil {
					return nil, err
				}
				journal = nil
				journalVer = nil
			}
		}
	}
	resumingComplete := journal != nil && journal.Phase == journalPhaseCompleting
	disasterFinalizeReads := req.IgnoreSourceKeyspace && journal != nil && journal.Phase == journalPhaseSwitchingReads
	if journal != nil && !resumingComplete && !disasterFinalizeReads {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"cannot complete ClusterMigrate %s.%s while an incomplete %s switch (phase=%s) is pending; retry the switch first",
			meta.TargetKeyspace, meta.Workflow, journal.Direction, journal.Phase)
	}

	targetPrimaries, err := loadServingShardPrimaries(ctx, s.ts, meta.TargetKeyspace)
	if err != nil {
		return nil, err
	}

	if !resumingComplete {
		targetRules, err := topotools.GetKeyspaceRouteTargets(ctx, s.ts)
		if err != nil {
			return nil, err
		}
		wantLocal := topo.KeyspaceRoute{Keyspace: meta.TargetKeyspace}
		if targetRules[meta.TargetKeyspace] != wantLocal {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot complete ClusterMigrate %s.%s: writes are not switched to target", meta.TargetKeyspace, meta.Workflow)
		}
		if !disasterFinalizeReads {
			if targetRules[meta.TargetKeyspace+replicaTabletSuffix] != wantLocal {
				return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot complete ClusterMigrate %s.%s: replica reads are not switched to target", meta.TargetKeyspace, meta.Workflow)
			}
			if targetRules[meta.TargetKeyspace+rdonlyTabletSuffix] != wantLocal {
				return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot complete ClusterMigrate %s.%s: rdonly reads are not switched to target", meta.TargetKeyspace, meta.Workflow)
			}
		}

		_, _, anyForwardRunning, _, err := s.inspectWorkflowStreams(ctx, targetPrimaries, meta.Workflow)
		if err != nil {
			return nil, err
		}
		if anyForwardRunning {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot complete ClusterMigrate %s.%s: forward VReplication streams are still running", meta.TargetKeyspace, meta.Workflow)
		}

		// Record completing journal using CAS BEFORE deleting streams or routing
		// rules so any crash mid-Complete can be retried idempotently and no
		// concurrent zombie operator can overwrite it.
		if err := checkLocks(); err != nil {
			return nil, err
		}
		journalVer, err = s.saveJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, &clusterMigrateJournal{
			Direction:     "complete",
			Phase:         journalPhaseCompleting,
			AttemptID:     s.now().UnixNano(),
			IgnoredSource: req.IgnoreSourceKeyspace,
		}, journalVer)
		if err != nil {
			return nil, vterrors.Wrapf(err, "failed to persist completing journal")
		}
	}

	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.deleteWorkflow(ctx, s.ts, targetPrimaries, meta.Workflow); err != nil {
		return nil, vterrors.Wrapf(err, "failed to delete forward VReplication workflow %s", meta.Workflow)
	}
	s.runTabletCleanupHooks(ctx, s.ts, targetPrimaries, meta.Workflow)

	// Clean up source cluster BEFORE removing the source peer registration on
	// target so any retry while source cleanup is unfinished can still open sourceTs.
	if sourceTs != nil {
		sourcePrimaries, err := loadServingShardPrimaries(ctx, sourceTs, meta.SourceKeyspace)
		if err != nil {
			return nil, err
		}
		if err := checkLocks(); err != nil {
			return nil, err
		}
		revWf := ReverseWorkflowName(meta.Workflow)
		if err := s.deleteWorkflow(ctx, sourceTs, sourcePrimaries, revWf); err != nil {
			return nil, vterrors.Wrapf(err, "failed to delete reverse VReplication workflow %s", revWf)
		}
		s.runTabletCleanupHooks(ctx, sourceTs, sourcePrimaries, revWf)
		if req.CleanupSource {
			// Retain DeniedTables on the retired source keyspace so stray clients
			// cannot split-brain into a zombie un-replicated copy after routes are removed.
			if err := deleteKeyspaceRouteTargets(ctx, sourceTs, "ClusterMigrateComplete", meta.SourceKeyspace, checkLocks); err != nil {
				return nil, err
			}
			if err := checkLocks(); err != nil {
				return nil, err
			}
			if err := s.cleanupPeerIfUnreferenced(ctx, sourceTs, meta.TargetCluster, meta.TargetKeyspace, meta.Workflow); err != nil {
				return nil, err
			}
			if err := checkLocks(); err != nil {
				return nil, err
			}
			if err := sourceTs.RebuildSrvVSchema(ctx, nil); err != nil {
				return nil, vterrors.Wrapf(err, "failed to rebuild source SrvVSchema")
			}
		}
	}

	if err := deleteKeyspaceRouteTargets(ctx, s.ts, "ClusterMigrateComplete", meta.TargetKeyspace, checkLocks); err != nil {
		return nil, err
	}
	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.cleanupPeerIfUnreferenced(ctx, s.ts, meta.SourceCluster, meta.TargetKeyspace, meta.Workflow); err != nil {
		return nil, err
	}
	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.ts.RebuildSrvVSchema(ctx, nil); err != nil {
		return nil, vterrors.Wrapf(err, "failed to rebuild target SrvVSchema")
	}

	// Delete metadata BEFORE deleting the completing journal so a crash on
	// DeleteMetadata keeps the completing journal alive for an idempotent retry.
	// Once metadata is deleted, Complete is durably committed.
	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.deleteMetaCAS(ctx, meta.TargetKeyspace, meta.Workflow, metaVer); err != nil {
		return nil, err
	}
	if checkLocks() == nil {
		if jErr := s.deleteJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journalVer); jErr != nil {
			s.logger.Warn("complete committed but failed to clear trailing journal",
				slog.String("target_keyspace", meta.TargetKeyspace),
				slog.String("workflow", meta.Workflow),
				slog.Any("error", jErr),
			)
		}
	}

	s.logger.Info("completed workflow",
		slog.String("target_keyspace", meta.TargetKeyspace),
		slog.String("workflow", meta.Workflow),
		slog.Bool("cleanup_source", req.CleanupSource),
		slog.Bool("ignore_source", req.IgnoreSourceKeyspace),
	)
	return &vtctldatapb.ClusterMigrateCompleteResponse{
		Summary: fmt.Sprintf("Completed ClusterMigrate workflow %s.%s", meta.TargetKeyspace, meta.Workflow),
	}, nil
}

// Cancel cancels an unswitched cross-cluster migration under both keyspace
// locks so it can never race with SwitchTraffic and drop live tables.
func (s *Service) Cancel(ctx context.Context, req *vtctldatapb.ClusterMigrateCancelRequest) (resp *vtctldatapb.ClusterMigrateCancelResponse, err error) {
	meta, err := s.loadMeta(ctx, req.TargetKeyspace, req.Workflow)
	if err != nil {
		return nil, err
	}

	sourceTs, err := s.openSourceForFinalize(ctx, meta, req.IgnoreSourceKeyspace, false, journalPhaseCancelling)
	if err != nil {
		return nil, err
	}
	if sourceTs != nil {
		defer sourceTs.Close()
	}

	var sourceLockCtx, targetLockCtx context.Context
	if sourceTs != nil {
		var unlock func(*error)
		sourceLockCtx, targetLockCtx, unlock, err = lockBothClusterKeyspaces(
			ctx,
			sourceTs, lockOrderKey(meta.SourceTopoKey, meta.SourceCluster, meta.SourceKeyspace), meta.SourceKeyspace,
			s.ts, lockOrderKey(meta.TargetTopoKey, meta.TargetCluster, meta.TargetKeyspace), meta.TargetKeyspace,
			"ClusterMigrateCancel",
			defaultTimeout+60*time.Second,
		)
		if err != nil {
			return nil, err
		}
		defer unlock(&err)
	} else {
		var targetUnlock func(*error)
		targetLockCtx, targetUnlock, err = s.ts.LockKeyspace(ctx, meta.TargetKeyspace, "ClusterMigrateCancel", topo.WithTTL(defaultTimeout+60*time.Second))
		if err != nil {
			return nil, err
		}
		defer targetUnlock(&err)
	}
	checkLocks := s.newLockChecker(sourceLockCtx, meta.SourceKeyspace, targetLockCtx, meta.TargetKeyspace)
	s, err = s.withFencedClusterTMC(ctx, checkLocks, sourceTs, meta.SourceKeyspace, s.ts, meta.TargetKeyspace)
	if err != nil {
		return nil, err
	}

	// Re-load metadata UNDER the lock to prevent a TOCTOU race with concurrent Complete/Cancel.
	meta, metaVer, err := s.loadMetaWithVersion(ctx, req.TargetKeyspace, req.Workflow)
	if err != nil {
		return nil, err
	}

	targetRules, err := topotools.GetKeyspaceRouteTargets(ctx, s.ts)
	if err != nil {
		return nil, err
	}
	journal, journalVer, err := s.loadJournalWithVersion(ctx, meta.TargetKeyspace, meta.Workflow)
	if err != nil {
		return nil, err
	}
	wantTargetLocal := topo.KeyspaceRoute{Keyspace: meta.TargetKeyspace}
	if targetRules[meta.TargetKeyspace] == wantTargetLocal {
		// If a zombie Cancel's delayed Create(journal=cancelling) landed after
		// writes switched to target, clear the phantom cancelling journal so
		// ReverseTraffic and Complete are not deadlocked.
		if _, cErr := s.clearPhantomCancellingJournal(ctx, meta, journal, journalVer, targetRules, checkLocks); cErr != nil {
			return nil, cErr
		}
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot cancel ClusterMigrate %s.%s: writes are switched to target (reverse traffic first)", meta.TargetKeyspace, meta.Workflow)
	}
	if sourceTs == nil && !req.KeepData && (targetRules[meta.TargetKeyspace+replicaTabletSuffix] == wantTargetLocal || targetRules[meta.TargetKeyspace+rdonlyTabletSuffix] == wantTargetLocal) {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot cancel ClusterMigrate %s.%s with --ignore-source-keyspace while replica or rdonly reads are routed to target (reverse reads first or pass --keep-data)", meta.TargetKeyspace, meta.Workflow)
	}
	resumingCancel := journal != nil && journal.Phase == journalPhaseCancelling
	if !resumingCancel {
		if journal != nil && journal.Phase == journalPhaseCompleting {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot cancel ClusterMigrate %s.%s: ClusterMigrateComplete is already in progress", meta.TargetKeyspace, meta.Workflow)
		}
		if journal != nil && journal.Phase == journalPhasePoNR && journal.Direction == "forward" {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot cancel ClusterMigrate %s.%s: forward switch is past Point of No Return (complete switch and reverse instead)", meta.TargetKeyspace, meta.Workflow)
		}
		// Persist cancelling journal using CAS BEFORE deleting streams/tables/routes
		// so any crash mid-Cancel blocks switches/Complete and lets retry Cancel converge.
		if err := checkLocks(); err != nil {
			return nil, err
		}
		journalVer, err = s.saveJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, &clusterMigrateJournal{
			Direction:     "cancel",
			Phase:         journalPhaseCancelling,
			AttemptID:     s.now().UnixNano(),
			IgnoredSource: req.IgnoreSourceKeyspace,
		}, journalVer)
		if err != nil {
			return nil, vterrors.Wrapf(err, "failed to persist cancelling journal")
		}
	}

	targetPrimaries, err := loadServingShardPrimaries(ctx, s.ts, meta.TargetKeyspace)
	if err != nil {
		return nil, err
	}
	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.deleteWorkflow(ctx, s.ts, targetPrimaries, meta.Workflow); err != nil {
		return nil, err
	}
	s.runTabletCleanupHooks(ctx, s.ts, targetPrimaries, meta.Workflow)

	// Remove routing rules and rebuild SrvVSchema on BOTH clusters BEFORE
	// dropping target tables so active @replica/@rdonly reads are never routed
	// to dropped target tables. Target tables remain DeniedTables-fenced during
	// this window until DROP TABLE completes.
	if sourceTs != nil {
		sourcePrimaries, err := loadServingShardPrimaries(ctx, sourceTs, meta.SourceKeyspace)
		if err != nil {
			return nil, err
		}
		if err := checkLocks(); err != nil {
			return nil, err
		}
		if err := s.deleteWorkflow(ctx, sourceTs, sourcePrimaries, ReverseWorkflowName(meta.Workflow)); err != nil {
			return nil, err
		}
		if err := checkLocks(); err != nil {
			return nil, err
		}
		if err := s.setDeniedTables(sourceLockCtx, sourceTs, meta.SourceKeyspace, sourcePrimaries, meta.Tables, true, false, checkLocks); err != nil {
			return nil, err
		}
		if err := deleteKeyspaceRouteTargets(ctx, sourceTs, "ClusterMigrateCancel", meta.SourceKeyspace, checkLocks); err != nil {
			return nil, err
		}
		if err := checkLocks(); err != nil {
			return nil, err
		}
		if err := sourceTs.RebuildSrvVSchema(ctx, nil); err != nil {
			return nil, err
		}
	}

	if err := deleteKeyspaceRouteTargets(ctx, s.ts, "ClusterMigrateCancel", meta.TargetKeyspace, checkLocks); err != nil {
		return nil, err
	}
	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.ts.RebuildSrvVSchema(ctx, nil); err != nil {
		return nil, err
	}

	// Drop tables BEFORE clearing DeniedTables so a failed DROP TABLE never
	// leaves target tables both present and writable. When KeepData is true,
	// keep DeniedTables set on target so stray clients cannot write there.
	if !req.KeepData {
		fencedTargetCtx := s.fenceCtx(ctx, s.ts)
		for _, sp := range targetPrimaries {
			for _, tbl := range meta.CreatedTables {
				if err := checkLocks(); err != nil {
					return nil, err
				}
				q := fmt.Sprintf("DROP TABLE IF EXISTS %s.%s", sqlescape.EscapeID(sp.primary.DbName()), sqlescape.EscapeID(tbl))
				if _, dropErr := s.tmc.ExecuteFetchAsDba(fencedTargetCtx, sp.primary.Tablet, true, &tabletmanagerdatapb.ExecuteFetchAsDbaRequest{
					Query:                   []byte(q),
					MaxRows:                 1,
					DisableForeignKeyChecks: true,
					ReloadSchema:            true,
				}); dropErr != nil {
					return nil, vterrors.Wrapf(dropErr, "failed to drop created table %s on %s", tbl, topoproto.TabletAliasString(sp.primary.Alias))
				}
			}
		}
		tablesToUnfence := meta.CreatedTables
		if meta.SkipSchemaCopy {
			tablesToUnfence = meta.Tables
		}
		if len(tablesToUnfence) > 0 {
			if err := checkLocks(); err != nil {
				return nil, err
			}
			if err := s.setDeniedTables(targetLockCtx, s.ts, meta.TargetKeyspace, targetPrimaries, tablesToUnfence, true, true, checkLocks); err != nil {
				return nil, err
			}
		}
		if len(meta.CreatedTables) > 0 {
			if err := checkLocks(); err != nil {
				return nil, err
			}
			targetVS, vsErr := s.ts.GetVSchema(ctx, meta.TargetKeyspace)
			if vsErr != nil && !topo.IsErrType(vsErr, topo.NoNode) {
				return nil, vterrors.Wrapf(vsErr, "failed to load target vschema during cancel")
			}
			if targetVS != nil && !targetVS.Sharded {
				for _, tbl := range meta.CreatedTables {
					delete(targetVS.Tables, tbl)
				}
				if err := s.ts.SaveVSchema(ctx, targetVS); err != nil {
					return nil, err
				}
			}
		}
	}

	// Clean up source peer registration BEFORE target peer registration so any
	// retry while source cleanup is unfinished can still open sourceTs.
	if sourceTs != nil {
		if err := checkLocks(); err != nil {
			return nil, err
		}
		if err := s.cleanupPeerIfUnreferenced(ctx, sourceTs, meta.TargetCluster, meta.TargetKeyspace, meta.Workflow); err != nil {
			return nil, err
		}
		if err := checkLocks(); err != nil {
			return nil, err
		}
		if err := sourceTs.RebuildSrvVSchema(ctx, nil); err != nil {
			return nil, err
		}
	}
	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.cleanupPeerIfUnreferenced(ctx, s.ts, meta.SourceCluster, meta.TargetKeyspace, meta.Workflow); err != nil {
		return nil, err
	}
	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.ts.RebuildSrvVSchema(ctx, nil); err != nil {
		return nil, err
	}

	// Delete metadata BEFORE deleting the cancelling journal so a crash on
	// DeleteMetadata keeps the cancelling journal alive for an idempotent retry.
	// Once metadata is deleted, Cancel is durably committed.
	if err := checkLocks(); err != nil {
		return nil, err
	}
	if err := s.deleteMetaCAS(ctx, meta.TargetKeyspace, meta.Workflow, metaVer); err != nil {
		return nil, err
	}
	if checkLocks() == nil {
		if jErr := s.deleteJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journalVer); jErr != nil {
			s.logger.Warn("cancel committed but failed to clear trailing journal",
				slog.String("target_keyspace", meta.TargetKeyspace),
				slog.String("workflow", meta.Workflow),
				slog.Any("error", jErr),
			)
		}
	}

	s.logger.Info("cancelled workflow",
		slog.String("target_keyspace", meta.TargetKeyspace),
		slog.String("workflow", meta.Workflow),
		slog.Bool("keep_data", req.KeepData),
		slog.Bool("ignore_source", req.IgnoreSourceKeyspace),
	)
	return &vtctldatapb.ClusterMigrateCancelResponse{
		Summary: fmt.Sprintf("Cancelled ClusterMigrate workflow %s.%s", meta.TargetKeyspace, meta.Workflow),
	}, nil
}

// Status returns the current routing and VReplication status of a cross-cluster
// migration without leaking external topo clients.
func (s *Service) Status(ctx context.Context, req *vtctldatapb.ClusterMigrateStatusRequest) (*vtctldatapb.ClusterMigrateStatusResponse, error) {
	meta, err := s.loadMeta(ctx, req.TargetKeyspace, req.Workflow)
	if err != nil {
		return nil, err
	}

	targetRules, err := topotools.GetKeyspaceRouteTargets(ctx, s.ts)
	if err != nil {
		return nil, err
	}
	wantLocal := topo.KeyspaceRoute{Keyspace: meta.TargetKeyspace}

	resp := &vtctldatapb.ClusterMigrateStatusResponse{
		Workflow:             meta.Workflow,
		SourceCluster:        meta.SourceCluster,
		TargetCluster:        meta.TargetCluster,
		SourceKeyspace:       meta.SourceKeyspace,
		TargetKeyspace:       meta.TargetKeyspace,
		WritesSwitched:       targetRules[meta.TargetKeyspace] == wantLocal,
		ReplicaReadsSwitched: targetRules[meta.TargetKeyspace+replicaTabletSuffix] == wantLocal,
		RdonlyReadsSwitched:  targetRules[meta.TargetKeyspace+rdonlyTabletSuffix] == wantLocal,
	}

	targetPrimaries, err := loadServingShardPrimaries(ctx, s.ts, meta.TargetKeyspace)
	if err != nil {
		return nil, err
	}
	fwdStatus, err := s.readWorkflowStatus(ctx, targetPrimaries, meta.Workflow)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to read forward workflow status")
	}
	resp.ForwardStatus = fwdStatus

	sourceTs, err := s.ts.OpenExternalVitessClusterServer(ctx, meta.SourceCluster)
	if err != nil {
		s.logger.Warn("failed to open source cluster while reading status",
			slog.String("target_keyspace", meta.TargetKeyspace),
			slog.String("workflow", meta.Workflow),
			slog.String("source_cluster", meta.SourceCluster),
			slog.Any("error", err),
		)
	} else {
		defer sourceTs.Close()
		sourcePrimaries, spErr := loadServingShardPrimaries(ctx, sourceTs, meta.SourceKeyspace)
		if spErr != nil {
			s.logger.Warn("failed to load source shard primaries while reading status",
				slog.String("source_cluster", meta.SourceCluster),
				slog.String("source_keyspace", meta.SourceKeyspace),
				slog.Any("error", spErr),
			)
		} else {
			revStatus, revErr := s.readWorkflowStatus(ctx, sourcePrimaries, ReverseWorkflowName(meta.Workflow))
			if revErr != nil {
				s.logger.Warn("failed to read reverse workflow status",
					slog.String("source_cluster", meta.SourceCluster),
					slog.String("source_keyspace", meta.SourceKeyspace),
					slog.Any("error", revErr),
				)
			} else {
				resp.ReverseStatus = revStatus
			}
		}
	}

	return resp, nil
}

func (s *Service) readWorkflowStatus(ctx context.Context, primaries []shardPrimary, workflow string) (*vtctldatapb.WorkflowStatusResponse, error) {
	resp := &vtctldatapb.WorkflowStatusResponse{
		ShardStreams: make(map[string]*vtctldatapb.WorkflowStatusResponse_ShardStreams, len(primaries)),
	}
	for _, sp := range primaries {
		wfResp, err := s.tmc.ReadVReplicationWorkflow(ctx, sp.primary.Tablet, &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
			Workflow: workflow,
		})
		if err != nil {
			return nil, err
		}
		if wfResp == nil || len(wfResp.Streams) == 0 {
			continue
		}
		ksShard := fmt.Sprintf("%s/%s", sp.shard.Keyspace(), sp.shard.ShardName())
		streams := make([]*vtctldatapb.WorkflowStatusResponse_ShardStreamState, 0, len(wfResp.Streams))
		for _, st := range wfResp.Streams {
			status := st.State.String()
			if strings.Contains(strings.ToLower(st.Message), "error") {
				status = binlogdatapb.VReplicationWorkflowState_Error.String()
			}
			streams = append(streams, &vtctldatapb.WorkflowStatusResponse_ShardStreamState{
				Id:          st.Id,
				Tablet:      sp.primary.Alias,
				SourceShard: fmt.Sprintf("%s/%s", st.Bls.GetKeyspace(), st.Bls.GetShard()),
				Position:    st.Pos,
				Status:      status,
				Info:        st.Message,
			})
		}
		resp.ShardStreams[ksShard] = &vtctldatapb.WorkflowStatusResponse_ShardStreams{Streams: streams}
	}
	return resp, nil
}
