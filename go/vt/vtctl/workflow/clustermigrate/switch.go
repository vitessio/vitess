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
	"strconv"
	"strings"
	"time"

	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vterrors"
)

// SwitchTraffic switches read and/or write traffic forward from the source
// cluster to the target cluster.
func (s *Service) SwitchTraffic(ctx context.Context, req *vtctldatapb.ClusterMigrateSwitchTrafficRequest) (*vtctldatapb.ClusterMigrateSwitchTrafficResponse, error) {
	return s.switchTraffic(ctx, req, DirectionForward)
}

// ReverseTraffic switches read and/or write traffic backward from the target
// cluster to the source cluster.
func (s *Service) ReverseTraffic(ctx context.Context, req *vtctldatapb.ClusterMigrateSwitchTrafficRequest) (*vtctldatapb.ClusterMigrateSwitchTrafficResponse, error) {
	return s.switchTraffic(ctx, req, DirectionBackward)
}

func (s *Service) switchTraffic(ctx context.Context, req *vtctldatapb.ClusterMigrateSwitchTrafficRequest, direction Direction) (resp *vtctldatapb.ClusterMigrateSwitchTrafficResponse, err error) {
	switchPrimary, switchReplica, switchRdonly, err := parseTabletTypes(req.TabletTypes)
	if err != nil {
		return nil, err
	}

	meta, err := s.loadMeta(ctx, req.TargetKeyspace, req.Workflow)
	if err != nil {
		return nil, err
	}

	sourceTs, err := s.ts.OpenExternalVitessClusterServer(ctx, meta.SourceCluster)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to open source cluster %q", meta.SourceCluster)
	}
	defer sourceTs.Close()

	timeout := defaultTimeout
	if req.Timeout != nil {
		d, set, err := protoutil.DurationFromProto(req.Timeout)
		if err != nil {
			return nil, vterrors.Wrapf(err, "invalid timeout")
		}
		if set {
			if d < time.Second {
				return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "timeout must be at least 1s, got %s", d)
			}
			timeout = d
		}
	}

	maxLagSecs := int64(defaultMaxLag.Seconds())
	if req.MaxReplicationLagAllowed != nil {
		d, set, err := protoutil.DurationFromProto(req.MaxReplicationLagAllowed)
		if err != nil {
			return nil, vterrors.Wrapf(err, "invalid max_replication_lag_allowed")
		}
		if set {
			maxLagSecs = int64(d.Seconds())
		}
	}

	// Hold keyspace locks longer than the operation timeout so pre-PoNR rollback
	// can always clear DeniedTables cleanly if catch-up times out.
	lockTTL := timeout + 60*time.Second
	sourceLockCtx, targetLockCtx, unlock, err := lockBothClusterKeyspaces(
		ctx,
		sourceTs, lockOrderKey(meta.SourceTopoKey, meta.SourceCluster, meta.SourceKeyspace), meta.SourceKeyspace,
		s.ts, lockOrderKey(meta.TargetTopoKey, meta.TargetCluster, meta.TargetKeyspace), meta.TargetKeyspace,
		"ClusterMigrateSwitchTraffic",
		lockTTL,
	)
	if err != nil {
		return nil, err
	}
	defer unlock(&err)
	checkLocks := s.newLockChecker(sourceLockCtx, meta.SourceKeyspace, targetLockCtx, meta.TargetKeyspace)
	s, err = s.withFencedClusterTMC(ctx, checkLocks, sourceTs, meta.SourceKeyspace, s.ts, meta.TargetKeyspace)
	if err != nil {
		return nil, err
	}

	// Re-load metadata UNDER the dual-topo lock to prevent a TOCTOU race with a
	// concurrent Complete or Cancel that finished while we were waiting on locks.
	meta, err = s.loadMeta(ctx, req.TargetKeyspace, req.Workflow)
	if err != nil {
		return nil, err
	}
	if meta.Creating {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"ClusterMigrate %s.%s did not finish creating; run ClusterMigrateCancel to clean up",
			meta.TargetKeyspace, meta.Workflow)
	}

	if journal, journalVer, jErr := s.loadJournalWithVersion(ctx, meta.TargetKeyspace, meta.Workflow); jErr != nil {
		return nil, jErr
	} else if journal != nil && journal.Phase == journalPhaseCompleting {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"ClusterMigrate %s.%s is already %s; retry that operation to finish cleanup",
			meta.TargetKeyspace, meta.Workflow, journal.Phase)
	} else if journal != nil && journal.Phase == journalPhaseCancelling {
		targetRules, rErr := topotools.GetKeyspaceRouteTargets(ctx, s.ts)
		if rErr != nil {
			return nil, rErr
		}
		cleared, cErr := s.clearPhantomCancellingJournal(ctx, meta, journal, journalVer, targetRules, checkLocks)
		if cErr != nil {
			return nil, cErr
		}
		if !cleared {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"ClusterMigrate %s.%s is already %s; retry that operation to finish cleanup",
				meta.TargetKeyspace, meta.Workflow, journal.Phase)
		}
	}

	startState, _ := describeRoutingState(ctx, sourceTs, s.ts, meta)

	// When both writes and reads are requested, switch writes FIRST so a write
	// rollback never leaks unpublished read routing rules into topo.
	if switchPrimary {
		if err := s.switchWrites(ctx, sourceLockCtx, targetLockCtx, checkLocks, meta, sourceTs, direction, timeout, maxLagSecs, req.Force); err != nil {
			return nil, err
		}
	}

	if switchReplica || switchRdonly {
		// If writes just succeeded post-PoNR while the caller disconnected,
		// finish switching the requested read types under a bounded detached
		// context so reads are not stranded on the old cluster.
		readCtx := ctx
		var readCancel context.CancelFunc
		if switchPrimary && ctx.Err() != nil {
			readCtx, readCancel = context.WithTimeout(context.WithoutCancel(ctx), timeout+30*time.Second)
			defer readCancel()
		}
		if err := s.switchReads(readCtx, checkLocks, meta, sourceTs, switchReplica, switchRdonly, direction, maxLagSecs); err != nil {
			return nil, err
		}
	}

	currentState, _ := describeRoutingState(ctx, sourceTs, s.ts, meta)
	s.logger.Info("switched traffic",
		slog.String("target_keyspace", meta.TargetKeyspace),
		slog.String("workflow", meta.Workflow),
		slog.String("direction", directionString(direction)),
		slog.Bool("primary", switchPrimary),
		slog.Bool("replica", switchReplica),
		slog.Bool("rdonly", switchRdonly),
	)
	return &vtctldatapb.ClusterMigrateSwitchTrafficResponse{
		Summary:      fmt.Sprintf("SwitchTraffic (%s) succeeded for %s.%s", directionString(direction), meta.TargetKeyspace, meta.Workflow),
		StartState:   startState,
		CurrentState: currentState,
	}, nil
}

func (s *Service) switchReads(
	ctx context.Context,
	checkLocks func() error,
	meta *clusterMigrateMeta,
	sourceTs *topo.Server,
	switchReplica bool,
	switchRdonly bool,
	direction Direction,
	maxLagSecs int64,
) error {
	j, journalVer, jErr := s.loadJournalWithVersion(ctx, meta.TargetKeyspace, meta.Workflow)
	if jErr != nil {
		return jErr
	}
	if j != nil {
		if j.Phase != journalPhaseSwitchingReads {
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"cannot switch reads while an incomplete %s switch (phase=%s) is pending; retry that operation first",
				j.Direction, j.Phase)
		}
		if (j.ReadReplica && !switchReplica) || (j.ReadRdonly && !switchRdonly) {
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"cannot switch reads while an incomplete %s switching_reads (replica=%v, rdonly=%v) is pending; include those tablet types to finish or roll back",
				j.Direction, j.ReadReplica, j.ReadRdonly)
		}
	}

	targetRules, err := topotools.GetKeyspaceRouteTargets(ctx, s.ts)
	if err != nil {
		return err
	}
	writesOnTarget := targetRules[meta.TargetKeyspace] == (topo.KeyspaceRoute{Keyspace: meta.TargetKeyspace})
	if direction == DirectionForward && !writesOnTarget {
		targetPrimaries, err := loadServingShardPrimaries(ctx, s.ts, meta.TargetKeyspace)
		if err != nil {
			return err
		}
		if err := s.validateWorkflowReadyToSwitch(ctx, targetPrimaries, meta.Workflow, maxLagSecs); err != nil {
			return err
		}
	} else if direction == DirectionBackward && writesOnTarget {
		sourcePrimaries, err := loadServingShardPrimaries(ctx, sourceTs, meta.SourceKeyspace)
		if err != nil {
			return err
		}
		if err := s.validateWorkflowReadyToSwitch(ctx, sourcePrimaries, ReverseWorkflowName(meta.Workflow), maxLagSecs); err != nil {
			return err
		}
	}

	// Persist switching_reads journal using CAS (Create when absent, versioned
	// Update when retrying) so a delayed zombie switch can never overwrite a
	// completing/cancelling journal written by another operator.
	if err := checkLocks(); err != nil {
		return err
	}
	journalVer, err = s.saveJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, &clusterMigrateJournal{
		Direction:   directionString(direction),
		Phase:       journalPhaseSwitchingReads,
		AttemptID:   s.now().UnixNano(),
		ReadReplica: switchReplica,
		ReadRdonly:  switchRdonly,
	}, journalVer)
	if err != nil {
		return vterrors.Wrapf(err, "failed to persist read-switch journal")
	}

	sourceRoutes, targetRoutes := buildReadRoutes(meta, switchReplica, switchRdonly, direction)
	if err := s.updateKeyspaceRouteTargets(ctx, s.ts, "ClusterMigrateSwitchReads", targetRoutes, checkLocks); err != nil {
		return vterrors.Wrapf(err, "failed to update target read routing rules")
	}
	if err := s.updateKeyspaceRouteTargets(ctx, sourceTs, "ClusterMigrateSwitchReads", sourceRoutes, checkLocks); err != nil {
		return vterrors.Wrapf(err, "failed to update source read routing rules")
	}
	if err := checkLocks(); err != nil {
		return err
	}
	if err := s.ts.RebuildSrvVSchema(ctx, nil); err != nil {
		return vterrors.Wrapf(err, "failed to rebuild target SrvVSchema")
	}
	if err := checkLocks(); err != nil {
		return err
	}
	if err := sourceTs.RebuildSrvVSchema(ctx, nil); err != nil {
		return vterrors.Wrapf(err, "failed to rebuild source SrvVSchema")
	}
	if err := checkLocks(); err != nil {
		return err
	}
	if err := s.deleteJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journalVer); err != nil {
		return vterrors.Wrapf(err, "failed to clear read-switch journal")
	}
	return nil
}

func (s *Service) validateWorkflowReadyToSwitch(
	ctx context.Context,
	primaries []shardPrimary,
	workflow string,
	maxLagSecs int64,
) error {
	now := s.now().Unix()
	for _, sp := range primaries {
		resp, err := s.tmc.ReadVReplicationWorkflow(ctx, sp.primary.Tablet, &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
			Workflow: workflow,
		})
		if err != nil {
			return vterrors.Wrapf(err, "failed to read VReplication workflow %s on shard %s", workflow, sp.shard.ShardName())
		}
		if resp == nil || len(resp.Streams) == 0 {
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot switch traffic: workflow %s has no streams on shard %s", workflow, sp.shard.ShardName())
		}

		streamIDs := make([]string, 0, len(resp.Streams))
		for _, st := range resp.Streams {
			if st.State != binlogdatapb.VReplicationWorkflowState_Running {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"cannot switch traffic: workflow %s stream %d on shard %s is %s (must be Running, message: %s)",
					workflow, st.Id, sp.shard.ShardName(), st.State.String(), st.Message)
			}
			if strings.Contains(strings.ToLower(st.Message), "error") {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"cannot switch traffic: workflow %s stream %d on shard %s has error message: %s",
					workflow, st.Id, sp.shard.ShardName(), st.Message)
			}
			if st.Pos == "" {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"cannot switch traffic: workflow %s stream %d on shard %s has not initialized a replication position yet",
					workflow, st.Id, sp.shard.ShardName())
			}
			if maxLagSecs > 0 {
				if st.TimeUpdated == nil || st.TimeUpdated.Seconds == 0 {
					return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
						"cannot switch traffic: workflow %s stream %d on shard %s has unknown replication lag (time_updated=0)",
						workflow, st.Id, sp.shard.ShardName())
				}
				lastUpdated := st.TimeUpdated.Seconds
				var lastTx, lastHeartbeat int64
				if st.TransactionTimestamp != nil {
					lastTx = st.TransactionTimestamp.Seconds
				}
				if st.TimeHeartbeat != nil {
					lastHeartbeat = st.TimeHeartbeat.Seconds
				}
				// Match Vitess getVReplicationTrxLag: when idle at the tip,
				// heartbeats set time_updated == time_heartbeat > transaction_timestamp.
				// When replaying old binlogs or throttled, time_updated advances
				// without matching time_heartbeat so lag reflects transaction_timestamp.
				if lastTx == 0 || (lastUpdated == lastHeartbeat && lastUpdated > lastTx) {
					lastTx = lastUpdated
				}
				lag := now - lastTx
				if lag > maxLagSecs {
					return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
						"cannot switch traffic: workflow %s stream %d on shard %s lag is %ds (max allowed %ds)",
						workflow, st.Id, sp.shard.ShardName(), lag, maxLagSecs)
				}
			}
			streamIDs = append(streamIDs, strconv.Itoa(int(st.Id)))
		}

		copyCheckQuery := fmt.Sprintf("select count(*) from _vt.copy_state where vrepl_id in (%s)", strings.Join(streamIDs, ","))
		p3qr, err := s.tmc.ExecuteFetchAsDba(ctx, sp.primary.Tablet, true, &tabletmanagerdatapb.ExecuteFetchAsDbaRequest{
			Query:   []byte(copyCheckQuery),
			MaxRows: 1,
		})
		if err != nil {
			return vterrors.Wrapf(err, "failed to check copy_state for workflow %s on shard %s", workflow, sp.shard.ShardName())
		}
		qr := sqltypes.Proto3ToResult(p3qr)
		if len(qr.Rows) > 0 {
			remaining, err := qr.Rows[0][0].ToInt64()
			if err != nil {
				return err
			}
			if remaining > 0 {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"cannot switch traffic: workflow %s on shard %s still has %d table(s) in copy phase",
					workflow, sp.shard.ShardName(), remaining)
			}
		}
	}
	return nil
}

func (s *Service) checkNoUntrackedTables(ctx context.Context, ts *topo.Server, keyspace, peerName string, trackedTables []string) error {
	liveTablesRaw, err := s.getTablesInKeyspace(ctx, ts, keyspace)
	if err != nil {
		return vterrors.Wrapf(err, "failed to check live tables on %s.%s", peerName, keyspace)
	}
	liveTables := filterUserTables(liveTablesRaw)
	tracked := make(map[string]bool, len(trackedTables))
	for _, t := range trackedTables {
		tracked[t] = true
	}
	var untracked []string
	for _, t := range liveTables {
		if !tracked[t] {
			untracked = append(untracked, t)
		}
	}
	if len(untracked) > 0 {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"cannot switch traffic: untracked table(s) created on %s.%s after ClusterMigrateCreate: %s",
			peerName, keyspace, strings.Join(untracked, ", "))
	}
	return nil
}

func (s *Service) switchWrites(
	ctx context.Context,
	sourceLockCtx context.Context,
	targetLockCtx context.Context,
	checkLocks func() error,
	meta *clusterMigrateMeta,
	sourceTs *topo.Server,
	direction Direction,
	timeout time.Duration,
	maxLagSecs int64,
	force bool,
) error {
	var from, to clusterSide
	var fromLockCtx, toLockCtx context.Context
	if direction == DirectionForward {
		from = clusterSide{ts: sourceTs, keyspace: meta.SourceKeyspace, peerName: meta.SourceCluster, workflow: ReverseWorkflowName(meta.Workflow), cells: meta.SourceCells}
		to = clusterSide{ts: s.ts, keyspace: meta.TargetKeyspace, peerName: meta.TargetCluster, workflow: meta.Workflow, cells: meta.TargetCells}
		fromLockCtx, toLockCtx = sourceLockCtx, targetLockCtx
	} else {
		from = clusterSide{ts: s.ts, keyspace: meta.TargetKeyspace, peerName: meta.TargetCluster, workflow: meta.Workflow, cells: meta.TargetCells}
		to = clusterSide{ts: sourceTs, keyspace: meta.SourceKeyspace, peerName: meta.SourceCluster, workflow: ReverseWorkflowName(meta.Workflow), cells: meta.SourceCells}
		fromLockCtx, toLockCtx = targetLockCtx, sourceLockCtx
	}

	fromRules, err := topotools.GetKeyspaceRouteTargets(ctx, from.ts)
	if err != nil {
		return err
	}
	toRules, err := topotools.GetKeyspaceRouteTargets(ctx, to.ts)
	if err != nil {
		return err
	}
	desiredFromRoute := topo.KeyspaceRoute{ExternalCluster: to.peerName, Keyspace: to.keyspace}
	desiredToRoute := topo.KeyspaceRoute{Keyspace: to.keyspace}

	fromPrimaries, err := loadServingShardPrimaries(ctx, from.ts, from.keyspace)
	if err != nil {
		return err
	}
	toPrimaries, err := loadServingShardPrimaries(ctx, to.ts, to.keyspace)
	if err != nil {
		return err
	}

	journal, journalVer, err := s.loadJournalWithVersion(ctx, meta.TargetKeyspace, meta.Workflow)
	if err != nil {
		return err
	}

	_, _, _, fromRevRunning, err := s.inspectWorkflowStreams(ctx, fromPrimaries, from.workflow)
	if err != nil {
		return err
	}

	fromDenied, err := allPrimariesDenied(ctx, from.ts, from.keyspace, fromPrimaries)
	if err != nil {
		return err
	}
	toDenied, err := allPrimariesDenied(ctx, to.ts, to.keyspace, toPrimaries)
	if err != nil {
		return err
	}

	writesAlreadySwitched := fromRules[from.keyspace] == desiredFromRoute && toRules[to.keyspace] == desiredToRoute && fromRevRunning
	if journal == nil && writesAlreadySwitched {
		return nil
	}
	// If a prior all-tablet-types SwitchTraffic already finished switching writes
	// and crashed mid-switchReads, allow retrying the same SwitchTraffic call to
	// skip switchWrites and resume switchReads cleanly.
	if journal != nil && journal.Phase == journalPhaseSwitchingReads && writesAlreadySwitched {
		return nil
	}
	// Disambiguate a phantom pre_ponr journal left by a delayed in-flight
	// Create(journal=pre_ponr) from a lease-expired zombie SwitchTraffic that
	// landed AFTER a competing switch already finished and deleted its journal.
	// A real pre_ponr switch ALWAYS has its destination side write-denied.
	if journal != nil && journal.Phase == journalPhasePrePoNR {
		if journal.Direction == directionString(direction) && writesAlreadySwitched && !toDenied {
			if err := checkLocks(); err != nil {
				return err
			}
			s.logger.Warn("clearing phantom pre_ponr journal left by delayed zombie switch after writes already switched",
				slog.String("target_keyspace", meta.TargetKeyspace),
				slog.String("workflow", meta.Workflow),
				slog.String("direction", journal.Direction),
			)
			if err := s.deleteJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journalVer); err != nil {
				return vterrors.Wrapf(err, "failed to clear phantom pre_ponr journal")
			}
			return nil
		}
		// Opposite-direction phantom pre_ponr: e.g., zombie forward switch wrote
		// pre_ponr(forward) after forward switch already completed, and caller
		// is now running ReverseTraffic (where from=target is live & unfenced
		// and to=source is denied).
		fromCurrentlyLive := fromRules[from.keyspace] == (topo.KeyspaceRoute{Keyspace: from.keyspace}) && !fromDenied && toDenied
		if journal.Direction != directionString(direction) && fromCurrentlyLive {
			if err := checkLocks(); err != nil {
				return err
			}
			s.logger.Warn("clearing phantom opposite-direction pre_ponr journal left by delayed zombie switch",
				slog.String("target_keyspace", meta.TargetKeyspace),
				slog.String("workflow", meta.Workflow),
				slog.String("journal_direction", journal.Direction),
				slog.String("requested_direction", directionString(direction)),
			)
			if err := s.deleteJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journalVer); err != nil {
				return vterrors.Wrapf(err, "failed to clear phantom pre_ponr journal")
			}
			journal = nil
			journalVer = nil
		}
	}
	if journal != nil && (journal.Phase == journalPhaseSwitchingReads || journal.Direction != directionString(direction)) {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"cannot start %s write switch while an incomplete %s switch (phase=%s) is pending; retry that operation first",
			directionString(direction), journal.Direction, journal.Phase)
	}

	resumePostPoNR := shouldResumePostPoNR(journal, direction, fromDenied)
	if !resumePostPoNR && journal != nil && journal.Phase == journalPhasePoNR && journal.Direction == directionString(direction) {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"inconsistent post-PoNR journal for %s.%s: journal is ponr_reached (%s) but source shards are no longer denied",
			meta.TargetKeyspace, meta.Workflow, journal.Direction)
	}

	if !resumePostPoNR {
		if shouldRecoverPrePoNR(journal, direction) {
			// Hard SingleWriter guard: NEVER unfence fromPrimaries during pre-PoNR
			// recovery unless every destination shard primary is confirmed denied.
			if !toDenied {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"refusing pre-PoNR recovery for %s.%s: destination %s.%s is not write-denied",
					meta.TargetKeyspace, meta.Workflow, to.peerName, to.keyspace)
			}
			s.logger.Warn("recovering from pre-PoNR switch crash",
				slog.String("target_keyspace", meta.TargetKeyspace),
				slog.String("workflow", meta.Workflow),
				slog.String("direction", directionString(direction)),
			)
			if direction == DirectionForward {
				if err := s.deleteWorkflow(ctx, from.ts, fromPrimaries, from.workflow); err != nil {
					return vterrors.Wrapf(err, "failed clearing partial reverse streams during pre-PoNR recovery")
				}
			}
			// Clear any leftover DeniedTables on fromPrimaries left behind if a
			// previous rollbackPrePoNR failed mid-way. Safe because toPrimaries
			// are still write-denied pre-PoNR. Respect force so a failed primary
			// RefreshState is never silently swallowed.
			if err := s.setDeniedTables(fromLockCtx, from.ts, from.keyspace, fromPrimaries, meta.Tables, true, force, checkLocks); err != nil {
				return vterrors.Wrapf(err, "failed clearing leftover DeniedTables during pre-PoNR recovery")
			}
			if err := s.startWorkflow(ctx, to.ts, toPrimaries, to.workflow); err != nil {
				return vterrors.Wrapf(err, "failed restarting target streams during pre-PoNR recovery")
			}
			// Pre-PoNR recovery has fully restored normal pre-switch state
			// (from writable, to streams Running). Clear the pre_ponr journal
			// now so a transient lag check below does not leave a stale
			// pre_ponr journal behind while restarted streams catch up.
			if err := checkLocks(); err != nil {
				return err
			}
			if err := s.deleteJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journalVer); err != nil {
				return vterrors.Wrapf(err, "failed clearing recovered pre-PoNR journal")
			}
			journal = nil
			journalVer = nil
		}

		// Guard against newly created tables on from not covered by VReplication.
		if err := s.checkNoUntrackedTables(ctx, from.ts, from.keyspace, from.peerName, meta.Tables); err != nil {
			return err
		}

		if err := s.validateWorkflowReadyToSwitch(ctx, toPrimaries, to.workflow, maxLagSecs); err != nil {
			return err
		}

		if err := s.verifyShardsRefreshable(ctx, from.ts, fromPrimaries, force); err != nil {
			return vterrors.Wrapf(err, "pre-flight refresh failed on %s.%s", from.peerName, from.keyspace)
		}
		if err := s.verifyShardsRefreshable(ctx, to.ts, toPrimaries, force); err != nil {
			return vterrors.Wrapf(err, "pre-flight refresh failed on %s.%s", to.peerName, to.keyspace)
		}

		if err := checkLocks(); err != nil {
			return err
		}
		journal = &clusterMigrateJournal{
			AttemptID: s.now().UnixNano(),
			Direction: directionString(direction),
			Phase:     journalPhasePrePoNR,
		}
		journalVer, err = s.saveJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journal, journalVer)
		if err != nil {
			return vterrors.Wrapf(err, "failed to persist pre-PoNR switch journal")
		}

		reverseSetupAttempted := false
		rollbackPrePoNR := func() {
			if lockErr := checkLocks(); lockErr != nil {
				s.logger.Warn("aborting pre-PoNR rollback because keyspace lock lease was lost",
					slog.String("target_keyspace", meta.TargetKeyspace),
					slog.String("workflow", meta.Workflow),
					slog.Any("error", lockErr),
				)
				return
			}
			rbCtx, cancel := context.WithTimeout(context.WithoutCancel(fromLockCtx), 30*time.Second)
			defer cancel()
			rollbackOK := true
			if reverseSetupAttempted && direction == DirectionForward {
				if err := s.deleteWorkflow(rbCtx, from.ts, fromPrimaries, from.workflow); err != nil {
					rollbackOK = false
					s.logger.Error("rollback failed to delete reverse workflow",
						slog.String("workflow", from.workflow),
						slog.Any("error", err),
					)
				}
			}
			if lockErr := checkLocks(); lockErr != nil {
				return
			}
			if err := s.setDeniedTables(rbCtx, from.ts, from.keyspace, fromPrimaries, meta.Tables, true, force, checkLocks); err != nil {
				rollbackOK = false
				s.logger.Error("rollback failed to clear DeniedTables",
					slog.String("cluster", from.peerName),
					slog.String("keyspace", from.keyspace),
					slog.Any("error", err),
				)
			}
			if lockErr := checkLocks(); lockErr != nil {
				return
			}
			if err := s.startWorkflow(rbCtx, to.ts, toPrimaries, to.workflow); err != nil {
				rollbackOK = false
				s.logger.Error("rollback failed to restart workflow",
					slog.String("cluster", to.peerName),
					slog.String("keyspace", to.keyspace),
					slog.String("workflow", to.workflow),
					slog.Any("error", err),
				)
			}
			// Only clear the pre-PoNR journal if EVERY rollback step succeeded.
			// Keeping the journal alive on partial rollback failure blocks Complete
			// and opposite-direction switches until retry heals DeniedTables/streams.
			if rollbackOK || (s.buggify != nil && s.buggify.AlwaysDeletePrePoNRJournal) {
				if lockErr := checkLocks(); lockErr != nil {
					return
				}
				if err := s.deleteJournalCAS(rbCtx, meta.TargetKeyspace, meta.Workflow, journalVer); err != nil {
					s.logger.Error("rollback failed to delete pre-PoNR journal",
						slog.String("target_keyspace", meta.TargetKeyspace),
						slog.String("workflow", meta.Workflow),
						slog.Any("error", err),
					)
				}
			} else {
				s.logger.Warn("retaining pre-PoNR journal because rollback was incomplete",
					slog.String("target_keyspace", meta.TargetKeyspace),
					slog.String("workflow", meta.Workflow),
					slog.String("direction", directionString(direction)),
				)
			}
		}

		// Step 1a: Freeze writes on from primaries.
		if err := checkLocks(); err != nil {
			rollbackPrePoNR()
			return err
		}
		if err := s.setDeniedTables(fromLockCtx, from.ts, from.keyspace, fromPrimaries, meta.Tables, false, force, checkLocks); err != nil {
			rollbackPrePoNR()
			return vterrors.Wrapf(err, "failed to stop writes on %s.%s", from.peerName, from.keyspace)
		}

		// Step 1b: 2-cycle LOCK TABLES READ drain with bounded timeout.
		if err := checkLocks(); err != nil {
			rollbackPrePoNR()
			return err
		}
		if s.buggify == nil || !s.buggify.SkipDrainInFlightTx {
			if err := s.drainInFlightTransactions(ctx, from.ts, from.keyspace, fromPrimaries, meta.Tables); err != nil {
				rollbackPrePoNR()
				return vterrors.Wrapf(err, "failed to drain in-flight transactions on %s.%s", from.peerName, from.keyspace)
			}
		}

		// Re-check for untracked tables AFTER writes are frozen so a CREATE TABLE
		// that raced between pre-flight validation and Step 1a is never stranded.
		if err := s.checkNoUntrackedTables(ctx, from.ts, from.keyspace, from.peerName, meta.Tables); err != nil {
			rollbackPrePoNR()
			return err
		}

		fromPositions, err := s.collectPrimaryPositions(ctx, from.ts, from.keyspace, fromPrimaries)
		if err != nil {
			rollbackPrePoNR()
			return vterrors.Wrapf(err, "failed to read primary positions on %s.%s", from.peerName, from.keyspace)
		}

		// Step 2: Wait for exact GTID catch-up on to, then freeze to streams.
		if err := checkLocks(); err != nil {
			rollbackPrePoNR()
			return err
		}
		if err := s.waitForCatchupAndFreeze(ctx, to.ts, toPrimaries, to.workflow, fromPositions, timeout); err != nil {
			rollbackPrePoNR()
			return vterrors.Wrapf(err, "failed waiting for catchup on %s.%s", to.peerName, to.keyspace)
		}

		toPositions, err := s.collectPrimaryPositions(ctx, to.ts, to.keyspace, toPrimaries)
		if err != nil {
			rollbackPrePoNR()
			return vterrors.Wrapf(err, "failed to read primary positions on %s.%s", to.peerName, to.keyspace)
		}

		// Step 3: Create stopped reverse VReplication streams on from reading from to.
		if err := checkLocks(); err != nil {
			rollbackPrePoNR()
			return err
		}
		reverseSetupAttempted = true
		if err := s.setupReverseVReplication(ctx, meta, from, to, fromPrimaries, toPrimaries, toPositions); err != nil {
			rollbackPrePoNR()
			return vterrors.Wrapf(err, "failed to create reverse VReplication on %s.%s", from.peerName, from.keyspace)
		}

		// Durable Point of No Return: verify leases and persist journal BEFORE clearing DeniedTables on to.
		if err := checkLocks(); err != nil {
			rollbackPrePoNR()
			return err
		}
		journal.Phase = journalPhasePoNR
		journal.FromPositions = fromPositions
		journal.ToPositions = toPositions
		newVer, saveErr := s.saveJournalCAS(ctx, meta.TargetKeyspace, meta.Workflow, journal, journalVer)
		if saveErr != nil {
			if s.buggify != nil && s.buggify.SkipPoNRReRead {
				journalVer = nil
				rollbackPrePoNR()
				return vterrors.Wrapf(saveErr, "failed to persist PoNR switch journal")
			}
			// Re-read the journal to disambiguate an after-commit reply drop:
			// if ponr_reached already committed in topo, we MUST proceed post-PoNR
			// and MUST NEVER run rollbackPrePoNR (which would delete reverse streams
			// while ponr_reached remains committed).
			curJ, curVer, readErr := s.loadJournalWithVersion(ctx, meta.TargetKeyspace, meta.Workflow)
			if readErr == nil && curJ != nil && curJ.Phase == journalPhasePoNR && curJ.AttemptID == journal.AttemptID {
				journalVer = curVer
			} else {
				if readErr == nil && curJ != nil && curJ.Phase == journalPhasePrePoNR && curJ.AttemptID == journal.AttemptID {
					journalVer = curVer
					rollbackPrePoNR()
				}
				return vterrors.Wrapf(saveErr, "failed to persist PoNR switch journal")
			}
		} else {
			journalVer = newVer
		}
	} else {
		s.logger.Info("resuming post-PoNR write switch",
			slog.String("target_keyspace", meta.TargetKeyspace),
			slog.String("workflow", meta.Workflow),
			slog.String("direction", directionString(direction)),
		)
	}

	// Detach from caller cancellation once past PoNR so a client disconnect
	// never leaves to writable while routes still point to from.
	postCtx, postCancel := context.WithTimeout(context.WithoutCancel(ctx), timeout+30*time.Second)
	defer postCancel()
	postToLockCtx, postToLockCancel := context.WithTimeout(context.WithoutCancel(toLockCtx), timeout+30*time.Second)
	defer postToLockCancel()

	// Step 4 (Post-PoNR): Allow writes on to primaries (only while lock leases remain valid).
	if err := checkLocks(); err != nil {
		return err
	}
	if err := s.setDeniedTables(postToLockCtx, to.ts, to.keyspace, toPrimaries, meta.Tables, true, force, checkLocks); err != nil {
		return vterrors.Wrapf(err, "failed to allow writes on %s.%s", to.peerName, to.keyspace)
	}

	// Step 5 (Post-PoNR): Flip primary routing rules (to first, then from) and rebuild SrvVSchema.
	if err := s.updateKeyspaceRouteTargets(postCtx, to.ts, "ClusterMigrateSwitchWrites", map[string]topo.KeyspaceRoute{
		to.keyspace: desiredToRoute,
	}, checkLocks); err != nil {
		return vterrors.Wrapf(err, "failed to update primary routing on %s", to.peerName)
	}
	if err := checkLocks(); err != nil {
		return err
	}
	if err := to.ts.RebuildSrvVSchema(postCtx, nil); err != nil {
		return vterrors.Wrapf(err, "failed to rebuild SrvVSchema on %s", to.peerName)
	}

	if err := s.updateKeyspaceRouteTargets(postCtx, from.ts, "ClusterMigrateSwitchWrites", map[string]topo.KeyspaceRoute{
		from.keyspace: desiredFromRoute,
	}, checkLocks); err != nil {
		return vterrors.Wrapf(err, "failed to update primary routing on %s", from.peerName)
	}
	if err := checkLocks(); err != nil {
		return err
	}
	if err := from.ts.RebuildSrvVSchema(postCtx, nil); err != nil {
		return vterrors.Wrapf(err, "failed to rebuild SrvVSchema on %s", from.peerName)
	}

	// Step 6 (Post-PoNR): Start reverse VReplication on from.
	if err := checkLocks(); err != nil {
		return err
	}
	if err := s.startWorkflow(postCtx, from.ts, fromPrimaries, from.workflow); err != nil {
		return vterrors.Wrapf(err, "failed to start reverse VReplication on %s.%s", from.peerName, from.keyspace)
	}

	if err := checkLocks(); err != nil {
		return err
	}
	if err := s.deleteJournalCAS(postCtx, meta.TargetKeyspace, meta.Workflow, journalVer); err != nil {
		return vterrors.Wrapf(err, "failed to clear switch journal")
	}

	return nil
}
