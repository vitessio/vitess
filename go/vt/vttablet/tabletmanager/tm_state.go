/*
Copyright 2020 The Vitess Authors.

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

package tabletmanager

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/pflag"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/trace"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/planbuilder"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/rules"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

var publishRetryInterval = 30 * time.Second

func registerStateFlags(fs *pflag.FlagSet) {
	utils.SetFlagDurationVar(fs, &publishRetryInterval, "publish-retry-interval", publishRetryInterval, "how long vttablet waits to retry publishing the tablet record")
}

func init() {
	servenv.OnParseFor("vtcombo", registerStateFlags)
	servenv.OnParseFor("vttablet", registerStateFlags)
}

// tmState manages the state of the TabletManager.
type tmState struct {
	tm     *TabletManager
	ctx    context.Context
	cancel context.CancelFunc
	// watchers counts the running deferred replication initialization
	// watchers, which Close waits for.
	watchers sync.WaitGroup

	// mu must be held while accessing the following members and
	// while changing the state of the system to match these values.
	// This can be held for many seconds while tmState connects to
	// external components to change their state.
	// Obtaining tm.actionSema before calling a tmState function is
	// not required.
	// Because mu can be held for long, we publish the current state
	// of these variables into displayState, which can be accessed
	// more freely even while tmState is busy transitioning.
	mu              sync.Mutex
	isOpen          bool
	isOpening       bool
	isResharding    bool
	isInSrvKeyspace bool
	isShardServing  map[topodatapb.TabletType]bool
	tabletControls  map[topodatapb.TabletType]bool
	deniedTables    map[topodatapb.TabletType][]string
	tablet          *topodatapb.Tablet
	isPublishing    bool
	// pendingReplicationInit identifies the deferred replication
	// initialization that has not completed, or is zero if there is none.
	pendingReplicationInit uint64
	lastReplicationInit    uint64
	// replicationInitError is why the pending deferred replication
	// initialization has not completed yet.
	replicationInitError string
	// replicationInitRestored is the position a restore restored before it
	// deferred replication initialization, or nil.
	replicationInitRestored *replication.Position
	isPrimaryDemoted        bool

	// displayState contains the current snapshot of the internal state
	// and has its own mutex.
	displayState displayState

	// allowReadsFromDeniedTables allows readonly operations to execute against
	// denied tables.
	allowReadsFromDeniedTables map[topodatapb.TabletType]bool
}

func newTMState(tm *TabletManager, tablet *topodatapb.Tablet) *tmState {
	ctx, cancel := context.WithCancel(tm.BatchCtx)
	return &tmState{
		tm: tm,
		displayState: displayState{
			tablet: tablet.CloneVT(),
		},
		tablet: tablet,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (ts *tmState) Open() {
	log.Info("In tmState.Open()")
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.isOpen {
		return
	}

	ts.isOpen = true
	ts.isOpening = true
	_ = ts.updateLocked(ts.ctx)
	ts.isOpening = false
	ts.publishStateLocked(ts.ctx)
}

// Close cancels the state's context and waits for the watchers, which use the
// topo server and MySQL.
func (ts *tmState) Close() {
	log.Info("In tmState.Close()")
	ts.mu.Lock()
	ts.isOpen = false
	ts.cancel()
	ts.mu.Unlock()
	// Watchers take ts.mu to finish.
	ts.watchers.Wait()
}

// goWatch runs watch with the state's context unless Close has canceled it.
func (ts *tmState) goWatch(watch func(context.Context)) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.ctx.Err() != nil {
		return
	}
	ts.watchers.Go(func() { watch(ts.ctx) })
}

func (ts *tmState) RefreshFromTopo(ctx context.Context) error {
	span, ctx := trace.NewSpan(ctx, "tmState.refreshFromTopo")
	defer span.Finish()
	log.Info("Refreshing from Topo")

	shardInfo, err := ts.tm.TopoServer.GetShard(ctx, ts.Keyspace(), ts.Shard())
	if err != nil {
		return err
	}

	srvKeyspace, err := ts.tm.TopoServer.GetSrvKeyspace(ctx, ts.tm.tabletAlias.Cell, ts.Keyspace())
	if err != nil {
		return err
	}
	return ts.RefreshFromTopoInfo(ctx, shardInfo, srvKeyspace)
}

func (ts *tmState) RefreshFromTopoInfo(ctx context.Context, shardInfo *topo.ShardInfo, srvKeyspace *topodatapb.SrvKeyspace) error {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	if shardInfo != nil {
		ts.isResharding = len(shardInfo.SourceShards) > 0

		ts.deniedTables = make(map[topodatapb.TabletType][]string)
		ts.allowReadsFromDeniedTables = make(map[topodatapb.TabletType]bool)
		for _, tc := range shardInfo.TabletControls {
			if topo.InCellList(ts.tm.tabletAlias.Cell, tc.Cells) {
				ts.deniedTables[tc.TabletType] = tc.DeniedTables
				ts.allowReadsFromDeniedTables[tc.TabletType] = tc.AllowReads
			}
		}
	}

	if srvKeyspace != nil {
		ts.isShardServing = make(map[topodatapb.TabletType]bool)
		ts.tabletControls = make(map[topodatapb.TabletType]bool)
		ts.tm.QueryServiceControl.SetTwoPCAllowed(tabletserver.TwoPCAllowed_TabletControls, true)

		for _, partition := range srvKeyspace.GetPartitions() {
			for _, shard := range partition.GetShardReferences() {
				if key.KeyRangeEqual(shard.GetKeyRange(), ts.tablet.KeyRange) {
					ts.isShardServing[partition.GetServedType()] = true
				}
			}

			for _, tabletControl := range partition.GetShardTabletControls() {
				if key.KeyRangeEqual(tabletControl.GetKeyRange(), ts.KeyRange()) {
					if tabletControl.QueryServiceDisabled {
						err := ts.prepareForDisableQueryService(ctx, partition.GetServedType())
						if err != nil {
							return err
						}
					}
					break
				}
			}
		}
	}

	return ts.updateLocked(ctx)
}

// prepareForDisableQueryService prepares the tablet for disabling query service.
func (ts *tmState) prepareForDisableQueryService(ctx context.Context, servType topodatapb.TabletType) error {
	if servType == topodatapb.TabletType_PRIMARY {
		ts.tm.QueryServiceControl.SetTwoPCAllowed(tabletserver.TwoPCAllowed_TabletControls, false)
		err := ts.tm.QueryServiceControl.WaitForPreparedTwoPCTransactions(ctx)
		if err != nil {
			return err
		}
	}
	ts.tabletControls[servType] = true
	return nil
}

func (ts *tmState) ChangeTabletType(ctx context.Context, tabletType topodatapb.TabletType, action DBAction) error {
	return ts.changeTabletType(ctx, ctx, tabletType, action)
}

// changeTabletType is ChangeTabletType with a separate context, topoCtx, for a
// primary's topo write and its confirmation.
func (ts *tmState) changeTabletType(ctx, topoCtx context.Context, tabletType topodatapb.TabletType, action DBAction) error {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	log.Info("Changing Tablet Type", slog.String("tablet_type", tabletType.String()), slog.String("tablet", topoproto.TabletAliasString(ts.tablet.Alias)))

	var primaryTermStartTime *vttime.Time
	if tabletType == topodatapb.TabletType_PRIMARY {
		primaryTermStartTime = protoutil.TimeToProto(time.Now())

		// Update the tablet record first.
		_, err := topotools.ChangeType(topoCtx, ts.tm.TopoServer, ts.tm.tabletAlias, tabletType, primaryTermStartTime)
		if err != nil {
			log.Error("Error changing type in topo record for tablet. Will keep trying to read from the toposerver",
				slog.String("tablet", topoproto.TabletAliasString(ts.tm.tabletAlias)),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)
			// In case of a topo error, we aren't sure if the data has been written or not.
			// We must read the data again and verify whether the previous write succeeded or not.
			// The only way to guarantee safety is to keep retrying read until we succeed
			for {
				if topoCtx.Err() != nil {
					return vterrors.Wrapf(topoCtx.Err(), "cannot confirm updating tablet_type for %s in the topo, which may have been committed; please retry", ts.tm.tabletAlias)
				}
				ti, errInReading := ts.tm.TopoServer.GetTablet(topoCtx, ts.tm.tabletAlias)
				if errInReading != nil {
					<-time.After(100 * time.Millisecond)
					continue
				}
				if ti.Type == tabletType && proto.Equal(ti.PrimaryTermStartTime, primaryTermStartTime) {
					log.Info("Tablet record in toposerver matches, continuing operation")
					break
				}
				log.Error("Tablet record read from toposerver does not match what we attempted to write, canceling operation")
				return err
			}
		}
	}

	err := ts.updateTypeAndPublishLocked(ctx, tabletType, primaryTermStartTime, action)
	return err
}

// updateTypeAndPublish acquires ts.mu, updates the tablet type in the internal
// state, and publishes the changes.
func (ts *tmState) updateTypeAndPublish(ctx context.Context, tabletType topodatapb.TabletType, primaryTermStartTime *vttime.Time, action DBAction) error {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.updateTypeAndPublishLocked(ctx, tabletType, primaryTermStartTime, action)
}

// updateTypeAndPublishLocked updates the tablet type in the internal state, and
// publishes the changes. The caller must hold ts.mu.
func (ts *tmState) updateTypeAndPublishLocked(ctx context.Context, tabletType topodatapb.TabletType, primaryTermStartTime *vttime.Time, action DBAction) error {
	if tabletType == topodatapb.TabletType_PRIMARY {
		if action == DBActionSetReadWrite {
			// We need to redo the prepared transactions in read only mode using the dba user to ensure we don't lose them.
			// We call SetReadOnly only after the topo has been updated to avoid
			// situations where two tablets are primary at the DB level but not at the vitess level
			if err := ts.tm.redoPreparedTransactionsAndSetReadWrite(ctx); err != nil {
				return err
			}
		}

		ts.tablet.Type = tabletType
		ts.tablet.PrimaryTermStartTime = primaryTermStartTime
		ts.isPrimaryDemoted = false
	} else {
		ts.tablet.Type = tabletType
		ts.tablet.PrimaryTermStartTime = nil
		ts.isPrimaryDemoted = false
	}

	s := topoproto.TabletTypeLString(tabletType)
	statsTabletType.Set(s)
	statsTabletTypeCount.Add(s, 1)

	err := ts.updateLocked(ctx)
	// No need to short circuit. Apply all steps and return error in the end.
	ts.publishStateLocked(ctx)
	ts.tm.notifyShardSync()
	return err
}

func (ts *tmState) ChangeTabletTags(ctx context.Context, tabletTags map[string]string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	log.Info("Changing Tablet Tags", slog.Any("tablet_tags", tabletTags), slog.String("tablet", topoproto.TabletAliasString(ts.tablet.Alias)))

	ts.tablet.Tags = tabletTags
	ts.publishStateLocked(ctx)
	ts.publishForDisplay()
	setTabletTagsStats(ts.tablet)
}

// deferReplicationInit records a new deferred replication initialization,
// deferred because of cause, and returns its ID. It supersedes any earlier one.
// Non-primary tablet types do not serve queries until it ends. restored is the
// position a restore restored, or nil.
func (ts *tmState) deferReplicationInit(ctx context.Context, cause error, restored *replication.Position) uint64 {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.lastReplicationInit++
	ts.replicationInitRestored = restored
	ts.setPendingReplicationInitLocked(ctx, ts.lastReplicationInit, cause)
	return ts.lastReplicationInit
}

// replicationInitRestoredPosition returns the position that the restore of the
// deferred replication initialization id restored, or nil.
func (ts *tmState) replicationInitRestoredPosition(id uint64) *replication.Position {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.pendingReplicationInit != id {
		return nil
	}
	return ts.replicationInitRestored
}

// setReplicationInitError records why the deferred replication initialization
// id has not completed, if it is still pending, in the reason for not serving.
func (ts *tmState) setReplicationInitError(ctx context.Context, id uint64, err error) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.pendingReplicationInit == id {
		ts.setPendingReplicationInitLocked(ctx, id, err)
	}
}

// isPendingReplicationInit reports whether id is the pending deferred
// replication initialization.
func (ts *tmState) isPendingReplicationInit(id uint64) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.pendingReplicationInit == id
}

// endReplicationInit ends the deferred replication initialization id, and
// reports whether it did. It does not end it once a later deferral superseded
// it, or while a restore or a backup runs, whose outcome decides replication.
// If primary is set, it ends it only if the tablet is the primary, checked
// together with the deferral so that a demotion in between is not missed.
func (ts *tmState) endReplicationInit(ctx context.Context, id uint64, primary bool) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.pendingReplicationInit != id {
		return false
	}
	switch ts.tablet.Type {
	case topodatapb.TabletType_RESTORE, topodatapb.TabletType_BACKUP:
		return false
	}
	if primary && ts.tablet.Type != topodatapb.TabletType_PRIMARY {
		return false
	}
	ts.setPendingReplicationInitLocked(ctx, 0, nil)
	return true
}

// replicationInitPending reports whether a deferred replication
// initialization is pending.
func (ts *tmState) replicationInitPending() bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.pendingReplicationInit != 0
}

// cancelReplicationInit ends any pending deferred replication initialization.
func (ts *tmState) cancelReplicationInit(ctx context.Context) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.pendingReplicationInit != 0 {
		ts.setPendingReplicationInitLocked(ctx, 0, nil)
	}
}

// setPendingReplicationInitLocked updates query service only when the reason
// for not serving changes. A primary is not gated, so its query service, which
// promotion and demotion manage, is left alone.
func (ts *tmState) setPendingReplicationInitLocked(ctx context.Context, id uint64, err error) {
	reason := ts.canServe(ts.tablet.Type)
	ts.pendingReplicationInit = id
	deferred := int64(0)
	if id != 0 {
		deferred = 1
	}
	statsReplicationInitDeferred.Set(deferred)
	ts.replicationInitError = ""
	if id != 0 && err != nil {
		ts.replicationInitError = err.Error()
	}
	// Once Close has canceled the state, the query service is stopping, and
	// changing it could restart it: a transition after StopService reconnects.
	// An update that already checked the context can still overlap the stop.
	if ts.isOpen && ts.ctx.Err() == nil && reason != ts.canServe(ts.tablet.Type) {
		if err := ts.updateLocked(ctx); err != nil {
			log.Error("Cannot update query service after replication initialization state change", slog.Any("error", err))
		}
	}
}

func (ts *tmState) SetMysqlPort(mport int32) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	ts.tablet.MysqlPort = mport
	ts.publishStateLocked(ts.ctx)
}

// UpdateTablet must be called during initialization only.
func (ts *tmState) UpdateTablet(update func(tablet *topodatapb.Tablet)) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	update(ts.tablet)
	ts.publishForDisplay()
}

func (ts *tmState) updateLocked(ctx context.Context) error {
	span, ctx := trace.NewSpan(ctx, "tmState.update")
	defer span.Finish()
	ts.publishForDisplay()
	var returnErr error
	if !ts.isOpen {
		return nil
	}

	ptsTime := protoutil.TimeFromProto(ts.tablet.PrimaryTermStartTime).UTC()

	// Disable TabletServer first so the nonserving state gets advertised
	// before other services are shutdown.
	reason := ts.canServe(ts.tablet.Type)
	if reason != "" {
		log.Info("Disabling query service", slog.String("reason", reason))
		// SetServingType can result in error. Although we have forever retries to fix these transient errors
		// but, under certain conditions these errors are non-transient (see https://github.com/vitessio/vitess/issues/10145).
		// There is no way to distinguish between retry (transient) and non-retryable errors, therefore we will
		// always return error from 'SetServingType' and 'applyDenyList' to our client. It is up to them to handle it accordingly.
		// UpdateLock is called from 'ChangeTabletType', 'Open' and 'RefreshFromTopoInfo'. For 'Open' and 'RefreshFromTopoInfo' we don't need
		// to propagate error to client hence no changes there but we will propagate error from 'ChangeTabletType' to client.
		if err := ts.tm.QueryServiceControl.SetServingType(ts.tablet.Type, ptsTime, false, reason); err != nil {
			errStr := fmt.Sprintf("SetServingType(serving=false) failed: %v", err)
			log.Error("SetServingType(serving=false) failed", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			// No need to short circuit. Apply all steps and return error in the end.
			returnErr = vterrors.Wrap(err, errStr)
		}
	}

	if err := ts.applyDenyList(ctx); err != nil {
		errStr := fmt.Sprintf("Cannot update denied tables rule: %v", err)
		log.Error("Cannot update denied tables rule", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		// No need to short circuit. Apply all steps and return error in the end.
		returnErr = vterrors.Wrap(err, errStr)
	}

	if ts.tm.UpdateStream != nil {
		if topo.IsRunningUpdateStream(ts.tablet.Type) {
			ts.tm.UpdateStream.Enable()
		} else {
			ts.tm.UpdateStream.Disable()
		}
	}

	if ts.tm.VREngine != nil {
		if ts.tablet.Type == topodatapb.TabletType_PRIMARY {
			ts.tm.VREngine.Open(ts.tm.BatchCtx)
		} else {
			ts.tm.VREngine.Close()
		}
	}

	if ts.tm.VDiffEngine != nil {
		if ts.tablet.Type == topodatapb.TabletType_PRIMARY {
			ts.tm.VDiffEngine.Open(ts.tm.BatchCtx, ts.tm.VREngine)
		} else {
			ts.tm.VDiffEngine.Close()
		}
	}

	if ts.isShardServing[ts.tablet.Type] {
		ts.isInSrvKeyspace = true
		statsIsInSrvKeyspace.Set(1)
	} else {
		ts.isInSrvKeyspace = false
		statsIsInSrvKeyspace.Set(0)
	}

	// Open TabletServer last so that it advertises serving after all other services are up.
	if reason == "" {
		if err := ts.tm.QueryServiceControl.SetServingType(ts.tablet.Type, ptsTime, true, ""); err != nil {
			errStr := fmt.Sprintf("Cannot start query service: %v", err)
			log.Error("Cannot start query service", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			returnErr = vterrors.Wrap(err, errStr)
		}
	}

	return returnErr
}

func (ts *tmState) canServe(tabletType topodatapb.TabletType) string {
	if !topo.IsRunningQueryService(tabletType) {
		return fmt.Sprintf("not a serving tablet type(%v)", tabletType)
	}
	if ts.pendingReplicationInit != 0 && tabletType != topodatapb.TabletType_PRIMARY {
		if ts.replicationInitError != "" {
			return "replication is not initialized: " + ts.replicationInitError
		}
		return "replication is not initialized"
	}
	if ts.tabletControls[tabletType] {
		return "TabletControl.DisableQueryService set"
	}
	if tabletType == topodatapb.TabletType_PRIMARY && ts.isResharding {
		return "primary tablet with filtered replication on"
	}
	if tabletType == topodatapb.TabletType_PRIMARY && ts.isPrimaryDemoted {
		return "primary demoted"
	}
	return ""
}

func (ts *tmState) applyDenyList(ctx context.Context) (err error) {
	denyListRules := rules.New()
	deniedTables := ts.deniedTables[ts.tablet.Type]
	if len(deniedTables) > 0 {
		tables, err := mysqlctl.ResolveTables(ctx, ts.tm.MysqlDaemon, topoproto.TabletDbName(ts.tablet), deniedTables)
		if err != nil {
			return err
		}

		// Verify that at least one table matches the wildcards, so
		// that we don't add a rule to deny all tables
		if len(tables) > 0 {
			log.Info("Denying tables", slog.Any("tables", tables))
			qr := rules.NewQueryRule("enforce denied tables", "denied_table", rules.QRFailRetry)
			for _, t := range tables {
				qr.AddTableCond(t)
			}
			// This pathway allows SELECT-family queries to bypass
			// denied-table rules on the target of a MoveTables workflow
			// when MirrorTraffic is active. Non-SELECT plans remain
			// blocked by adding them as plan conditions on the deny rule.
			if ts.allowReadsFromDeniedTables[ts.tablet.Type] {
				for plan := range planbuilder.NumPlans {
					if strings.HasPrefix(plan.String(), "Select") {
						continue
					}
					qr.AddPlanCond(plan)
				}
			}
			denyListRules.Add(qr)
		}
	}

	loadRuleErr := ts.tm.QueryServiceControl.SetQueryRules(denyListQueryList, denyListRules)
	if loadRuleErr != nil {
		log.Warn("Fail to load query rule set", slog.String("query_rule_set", denyListQueryList), slog.Any("error", loadRuleErr))
	}
	return nil
}

func (ts *tmState) publishStateLocked(ctx context.Context) {
	log.Info("Publishing state",
		slog.String("tablet", topoproto.TabletAliasString(ts.tablet.Alias)),
		slog.String("tablet_record", fmt.Sprintf("%v", ts.tablet)),
	)
	// If retry is in progress, there's nothing to do.
	if ts.isPublishing {
		return
	}
	// Fast path: publish immediately.
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	_, err := ts.tm.TopoServer.UpdateTabletFields(ctx, ts.tm.tabletAlias, func(tablet *topodatapb.Tablet) error {
		if err := topotools.CheckOwnership(tablet, ts.tablet); err != nil {
			log.Error("Tablet record ownership check failed", slog.Any("error", err))
			return topo.NewError(topo.NoUpdateNeeded, "")
		}
		proto.Reset(tablet)
		proto.Merge(tablet, ts.tablet)
		return nil
	})
	if err != nil {
		if topo.IsErrType(err, topo.NoNode) { // Someone deleted the tablet record under us. Shut down gracefully.
			log.Error("Tablet record has disappeared, shutting down")
			servenv.ExitChan <- syscall.SIGTERM
			return
		}
		log.Error("Unable to publish state to topo, will keep retrying", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		ts.isPublishing = true
		// Keep retrying until success.
		go ts.retryPublish()
	}
}

func (ts *tmState) retryPublish() {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	defer func() { ts.isPublishing = false }()

	for {
		// Retry immediately the first time because the previous failure might have been
		// due to an expired context.
		ctx, cancel := context.WithTimeout(ts.ctx, topo.RemoteOperationTimeout)
		_, err := ts.tm.TopoServer.UpdateTabletFields(ctx, ts.tm.tabletAlias, func(tablet *topodatapb.Tablet) error {
			if err := topotools.CheckOwnership(tablet, ts.tablet); err != nil {
				log.Error("Tablet record ownership check failed", slog.Any("error", err))
				return topo.NewError(topo.NoUpdateNeeded, "")
			}
			proto.Reset(tablet)
			proto.Merge(tablet, ts.tablet)
			return nil
		})
		cancel()
		if err != nil {
			if topo.IsErrType(err, topo.NoNode) { // Someone deleted the tablet record under us. Shut down gracefully.
				log.Error("Tablet record has disappeared, shutting down")
				servenv.ExitChan <- syscall.SIGTERM
				return
			}
			log.Error("Unable to publish state to topo, will keep retrying", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			ts.mu.Unlock()
			time.Sleep(publishRetryInterval)
			ts.mu.Lock()
			continue
		}
		log.Info("Published state",
			slog.String("tablet", topoproto.TabletAliasString(ts.tablet.Alias)),
			slog.String("tablet_record", fmt.Sprintf("%v", ts.tablet)),
		)
		return
	}
}

// displayState is the externalized version of tmState
// that can be used for observability. The internal version
// of tmState may not be accessible due to longer mutex holds.
// tmState uses publishForDisplay to keep these values uptodate.
type displayState struct {
	mu           sync.Mutex
	tablet       *topodatapb.Tablet
	deniedTables []string
}

// Note that the methods for displayState are all in tmState.
func (ts *tmState) publishForDisplay() {
	ts.displayState.mu.Lock()
	defer ts.displayState.mu.Unlock()
	ts.displayState.tablet = ts.tablet.CloneVT()
	ts.displayState.deniedTables = ts.deniedTables[ts.tablet.Type]
}

func (ts *tmState) Tablet() *topodatapb.Tablet {
	ts.displayState.mu.Lock()
	defer ts.displayState.mu.Unlock()
	return ts.displayState.tablet.CloneVT()
}

func (ts *tmState) DeniedTables() []string {
	ts.displayState.mu.Lock()
	defer ts.displayState.mu.Unlock()
	return ts.displayState.deniedTables
}

func (ts *tmState) Keyspace() string {
	ts.displayState.mu.Lock()
	defer ts.displayState.mu.Unlock()
	return ts.displayState.tablet.Keyspace
}

func (ts *tmState) Shard() string {
	ts.displayState.mu.Lock()
	defer ts.displayState.mu.Unlock()
	return ts.displayState.tablet.Shard
}

func (ts *tmState) KeyRange() *topodatapb.KeyRange {
	ts.displayState.mu.Lock()
	defer ts.displayState.mu.Unlock()
	return ts.displayState.tablet.KeyRange
}

func (ts *tmState) SetPrimaryDemoted(demoted bool) {
	if ts == nil {
		return
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.isPrimaryDemoted = demoted
}

func (ts *tmState) IsPrimaryDemoted() bool {
	if ts == nil {
		return false
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.isPrimaryDemoted
}

// markPrimaryDemoted records the primary as demoted while holding ts.mu and
// returns the previous flag value. It checks ctx.Err() after acquiring ts.mu so
// a caller blocked behind another holder (such as retryPublish) returns without
// setting the flag after its context expires.
func (ts *tmState) markPrimaryDemoted(ctx context.Context) (bool, error) {
	if ts == nil {
		return false, ctx.Err()
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	wasDemoted := ts.isPrimaryDemoted
	ts.isPrimaryDemoted = true
	return wasDemoted, nil
}

// clearPrimaryDemoted clears isPrimaryDemoted under ts.mu and, if it was set,
// reconciles query service against the current tablet state without calling
// updateLocked (which can block on VREngine/VDiffEngine locks or MySQL).
func (ts *tmState) clearPrimaryDemoted() error {
	if ts == nil {
		return nil
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if !ts.isPrimaryDemoted {
		return nil
	}
	ts.isPrimaryDemoted = false
	if !ts.isOpen || ts.ctx.Err() != nil {
		return nil
	}
	return ts.reconcileServingLocked()
}

// restorePrimaryDemoted restores isPrimaryDemoted to demoted under ts.mu and
// reconciles query service against the current tablet state without calling
// updateLocked (which can block on VREngine/VDiffEngine locks or MySQL).
func (ts *tmState) restorePrimaryDemoted(demoted bool) error {
	if ts == nil {
		return nil
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.isPrimaryDemoted = demoted
	if !ts.isOpen || ts.ctx.Err() != nil {
		return nil
	}
	return ts.reconcileServingLocked()
}

// reconcileServing updates query service against the current tablet state under
// ts.mu when the tablet state is open and has not been closed.
func (ts *tmState) reconcileServing() error {
	if ts == nil {
		return nil
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if !ts.isOpen || ts.ctx.Err() != nil {
		return nil
	}
	return ts.reconcileServingLocked()
}

func (ts *tmState) reconcileServingLocked() error {
	reason := ts.canServe(ts.tablet.Type)
	ptsTime := protoutil.TimeFromProto(ts.tablet.PrimaryTermStartTime).UTC()
	return ts.tm.QueryServiceControl.SetServingType(ts.tablet.Type, ptsTime, reason == "", reason)
}
