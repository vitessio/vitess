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

package tabletserver

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"

	"vitess.io/vitess/go/timer"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

type servingState int64

const (
	// StateNotConnected is the state where tabletserver is not
	// connected to an underlying mysql instance. In this state we close
	// query engine since MySQL is probably unavailable
	StateNotConnected = servingState(iota)
	// StateNotServing is the state where tabletserver is connected
	// to an underlying mysql instance, but is not serving queries.
	// We do not close the query engine to not close the pool. We keep
	// the query engine open but prevent queries from running by blocking them
	// in StartRequest.
	StateNotServing
	// StateServing is where queries are allowed.
	StateServing
)

func (state servingState) String() string {
	switch state {
	case StateServing:
		return "Serving"
	case StateNotServing:
		return "Not Serving"
	}
	return "Not connected to mysql"
}

// transitionRetryInterval is for tests.
var (
	transitionRetryInterval = 1 * time.Second
	logInitTime             sync.Once
)

var ErrNoTarget = vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "No target")

// stateManager manages state transition for all the TabletServer
// subcomponents.
type stateManager struct {
	// transitioning is a semaphore that must to be obtained
	// before attempting a state transition. To prevent deadlocks,
	// this must be acquired before the mu lock. We use a semaphore
	// because we need TryAcquire, which is not supported by sync.Mutex.
	// If an acquire is successful, we must either Release explicitly
	// or invoke execTransition, which will release once it's done.
	// There are no ordering restrictions on using TryAcquire.
	transitioning *semaphore.Weighted

	// mu should be held to access the group of variables under it.
	// It is required in spite of the transitioning semaphore.
	// This is because other goroutines will still want
	// read the values while a transition is in progress.
	//
	// If a transition fails, we set retrying to true and launch
	// retryTransition which loops until the state converges.
	mu                   sync.Mutex
	wantState            servingState
	wantTabletType       topodatapb.TabletType
	state                servingState
	target               *querypb.Target
	ptsTimestamp         time.Time
	retrying             bool
	replHealthy          bool
	demotePrimaryStalled bool
	lameduck             bool
	diskHealthMonitor    DiskHealthMonitor
	alsoAllow            []topodatapb.TabletType
	reason               string
	transitionErr        error

	rw *requestsWaiter

	// QueryList does not have an Open or Close.
	statelessql *QueryList
	statefulql  *QueryList
	olapql      *QueryList

	// Open must be done in forward order.
	// Close must be done in reverse order.
	// All Close functions must be called before Open.
	hs           *healthStreamer
	se           schemaEngine
	rt           replTracker
	vstreamer    subComponent
	binlogDumper subComponent
	tracker      subComponent
	qe           queryEngine
	txThrottler  txThrottler
	te           txEngine
	messager     subComponent
	ddle         onlineDDLExecutor
	throttler    lagThrottler
	qThrottler   queryThrottler
	tableGC      tableGarbageCollector
	// maintained is nil unless the maintained-state engine is enabled.
	maintained maintainedEngine

	// hcticks starts on initialization and runs forever.
	hcticks *timer.Timer

	// checkMySQLThrottler ensures that CheckMysql
	// doesn't get spammed.
	checkMySQLThrottler *semaphore.Weighted
	checkMySQLRunning   atomic.Bool

	timebombDuration      time.Duration
	unhealthyThreshold    atomic.Int64
	shutdownGracePeriod   time.Duration
	transitionGracePeriod time.Duration
}

type (
	schemaEngine interface {
		EnsureConnectionAndDB(topodatapb.TabletType, bool) error
		Open() error
		MakeNonPrimary()
		MakePrimary(bool)
		Close()
	}

	replTracker interface {
		MakePrimary()
		MakeNonPrimary()
		Close()
		Status() (time.Duration, error)
	}

	queryEngine interface {
		Open() error
		IsMySQLReachable() error
		Close()
	}

	txEngine interface {
		AcceptReadWrite()
		AcceptReadOnly()
		Close()
		RollbackPrepared()
	}

	subComponent interface {
		Open()
		Close()
	}

	txThrottler interface {
		Open() error
		Close()
	}

	onlineDDLExecutor interface {
		Open() error
		Close()
	}

	lagThrottler interface {
		Open() error
		Close()
	}

	tableGarbageCollector interface {
		Open() error
		Close()
	}

	queryThrottler interface {
		Open() error
		Close()
	}
)

// Init performs the second phase of initialization.
func (sm *stateManager) Init(env tabletenv.Env, target *querypb.Target) {
	sm.target = target.CloneVT()
	sm.transitioning = semaphore.NewWeighted(1)
	sm.checkMySQLThrottler = semaphore.NewWeighted(1)
	sm.timebombDuration = env.Config().OltpReadPool.Timeout * 10
	sm.hcticks = timer.NewTimer(env.Config().Healthcheck.Interval)
	sm.unhealthyThreshold.Store(env.Config().Healthcheck.UnhealthyThreshold.Nanoseconds())
	sm.shutdownGracePeriod = env.Config().GracePeriods.Shutdown
	sm.transitionGracePeriod = env.Config().GracePeriods.Transition
}

// SetServingType changes the state to the specified settings.
// If a transition is in progress, it waits and then executes the
// new request. If the transition fails, it returns an error, and
// launches retryTransition to ensure that the request will eventually
// be honored.
// If sm is already in the requested state, it returns stateChanged as
// false.
func (sm *stateManager) SetServingType(tabletType topodatapb.TabletType, ptsTimestamp time.Time, state servingState, reason string) error {
	defer sm.ExitLameduck()

	sm.hs.Open()
	sm.hcticks.Start(sm.Broadcast)

	if tabletType == topodatapb.TabletType_RESTORE || tabletType == topodatapb.TabletType_BACKUP {
		state = StateNotConnected
	}

	log.Info("Starting transition",
		slog.String("tablet_type", tabletType.String()),
		slog.String("state", state.String()),
		slog.Time("primary_term_start_time", ptsTimestamp),
	)
	if sm.mustTransition(tabletType, ptsTimestamp, state, reason) {
		return sm.execTransition(tabletType, state)
	}
	return nil
}

// mustTransition returns true if the requested state does not match the current
// state. If so, it acquires the semaphore and returns true. If a transition is
// already in progress, it waits. If the desired state is already reached, it
// returns false without acquiring the semaphore.
func (sm *stateManager) mustTransition(tabletType topodatapb.TabletType, ptsTimestamp time.Time, state servingState, reason string) bool {
	if sm.transitioning.Acquire(context.Background(), 1) != nil {
		return false
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sm.wantTabletType = tabletType
	sm.wantState = state
	sm.ptsTimestamp = ptsTimestamp
	sm.reason = reason
	if sm.target.TabletType == tabletType && sm.state == state {
		sm.transitioning.Release(1)
		return false
	}
	return true
}

func (sm *stateManager) execTransition(tabletType topodatapb.TabletType, state servingState) error {
	defer sm.transitioning.Release(1)

	var err error
	switch state {
	case StateServing:
		if tabletType == topodatapb.TabletType_PRIMARY {
			err = sm.servePrimary()
		} else {
			err = sm.serveNonPrimary(tabletType)
		}
	case StateNotServing:
		if tabletType == topodatapb.TabletType_PRIMARY {
			err = sm.unservePrimary()
		} else {
			err = sm.unserveNonPrimary(tabletType)
		}
	case StateNotConnected:
		sm.closeAll()
	}
	sm.mu.Lock()
	sm.transitionErr = err
	sm.mu.Unlock()
	if err != nil {
		sm.retryTransition(func() {
			log.Error("Error transitioning to the desired state, will keep retrying",
				slog.String("tablet_type", tabletType.String()),
				slog.String("state", state.String()),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)
		})
	}
	return err
}

// retryTransition starts retrying the transition unless it's already being
// retried. logFailure is called only when a retry starts.
func (sm *stateManager) retryTransition(logFailure func()) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.retrying {
		return
	}
	sm.retrying = true

	logFailure()
	go func() {
		for {
			time.Sleep(transitionRetryInterval)
			if sm.recheckState() {
				return
			}
		}
	}()
}

func (sm *stateManager) recheckState() bool {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if sm.wantState == sm.state && sm.wantTabletType == sm.target.TabletType {
		sm.retrying = false
		return true
	}
	if !sm.transitioning.TryAcquire(1) {
		return false
	}
	go sm.execTransition(sm.wantTabletType, sm.wantState)
	return false
}

// checkMySQL verifies that we can connect to mysql.
// If it fails, then we shutdown the service and initiate
// the retry loop.
func (sm *stateManager) checkMySQL() {
	if !sm.checkMySQLThrottler.TryAcquire(1) {
		return
	}
	log.Info("CheckMySQL started")
	sm.checkMySQLRunning.Store(true)
	go func() {
		defer func() {
			time.Sleep(1 * time.Second)
			sm.checkMySQLRunning.Store(false)
			sm.checkMySQLThrottler.Release(1)
			log.Info("CheckMySQL finished")
		}()

		err := sm.qe.IsMySQLReachable()
		if err == nil {
			return
		}

		if !sm.transitioning.TryAcquire(1) {
			// If we're already transitioning, don't interfere.
			return
		}
		defer sm.transitioning.Release(1)

		// This is required to prevent new queries from running in StartRequest
		// unless they are part of a running transaction.
		sm.setWantState(StateNotConnected)
		sm.closeAll()

		// Now that we reached the NotConnected state, we want to go back to the
		// Serving state. The retry will only succeed once MySQL is reachable again
		// Until then EnsureConnectionAndDB will error out.
		sm.setWantState(StateServing)
		sm.retryTransition(func() {
			log.Error("Cannot connect to MySQL, shutting down query service", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		})
	}()
}

func (sm *stateManager) setWantState(stateWanted servingState) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.wantState = stateWanted
}

// isCheckMySQLRunning returns 1 if CheckMySQL function is in progress
func (sm *stateManager) isCheckMySQLRunning() int64 {
	if sm.checkMySQLRunning.Load() {
		return 1
	}
	return 0
}

// StopService shuts down sm. If the shutdown doesn't complete
// within timeBombDuration, it crashes the process.
func (sm *stateManager) StopService() {
	defer close(sm.setTimeBomb())

	log.Info("Stopping TabletServer")
	sm.SetServingType(sm.Target().TabletType, time.Time{}, StateNotConnected, "service stopped")
	sm.hcticks.Stop()
	sm.hs.Close()
}

// StartRequest validates the current state and target and registers
// the request (a waitgroup) as started. Every StartRequest must be
// ended with an EndRequest.
func (sm *stateManager) StartRequest(ctx context.Context, target *querypb.Target, allowOnShutdown bool) (err error) {
	return sm.startRequest(ctx, target, allowOnShutdown, false)
}

// StartRequestIgnoringTargetType is like StartRequest, but it does not verify
// the tablet type of the target. Release uses this so that a reserved
// connection or transaction created for the previous tablet type can still be
// released after the tablet's type changed; the keyspace and shard are still
// verified.
func (sm *stateManager) StartRequestIgnoringTargetType(ctx context.Context, target *querypb.Target, allowOnShutdown bool) (err error) {
	return sm.startRequest(ctx, target, allowOnShutdown, true)
}

func (sm *stateManager) startRequest(ctx context.Context, target *querypb.Target, allowOnShutdown, ignoreTargetType bool) (err error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if sm.state != StateServing || !sm.replHealthy || sm.demotePrimaryStalled {
		// This specific error string needs to be returned for vtgate buffering to work.
		return vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, vterrors.NotServing)
	}

	shuttingDown := sm.wantState != StateServing
	// If wait counter for the requests is not zero, then there are go-routines blocked on waiting for requests to be empty.
	// We cannot allow adding to the requests to prevent any panics from happening.
	if (shuttingDown && !allowOnShutdown) || sm.rw.GetWaiterCount() > 0 {
		// This specific error string needs to be returned for vtgate buffering to work.
		return vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, vterrors.ShuttingDown)
	}

	err = sm.verifyTargetLocked(ctx, target, ignoreTargetType)
	if err != nil {
		return err
	}
	sm.rw.Add(1)
	return nil
}

// EndRequest unregisters the current request (a waitgroup) as done.
func (sm *stateManager) EndRequest() {
	sm.rw.Done()
}

// VerifyTarget allows requests to be executed even in non-serving state.
// Such requests will get terminated without wait on shutdown.
func (sm *stateManager) VerifyTarget(ctx context.Context, target *querypb.Target) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.verifyTargetLocked(ctx, target, false)
}

func (sm *stateManager) verifyTargetLocked(ctx context.Context, target *querypb.Target, ignoreTargetType bool) error {
	if target != nil {
		switch {
		case target.Keyspace != sm.target.Keyspace:
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongKeyspaceShard, "keyspace", target.Keyspace, sm.target.Keyspace)
		case target.Shard != sm.target.Shard:
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, vterrors.WrongKeyspaceShard, "shard", target.Shard, sm.target.Shard)
		case !ignoreTargetType && target.TabletType != sm.target.TabletType:
			if slices.Contains(sm.alsoAllow, target.TabletType) {
				return nil
			}
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "%s: %v, want: %v or %v", vterrors.WrongTablet, target.TabletType, sm.target.TabletType, sm.alsoAllow)
		}
	} else {
		if !tabletenv.IsLocalContext(ctx) {
			return ErrNoTarget
		}
	}
	return nil
}

func (sm *stateManager) servePrimary() error {
	if err := sm.connect(topodatapb.TabletType_PRIMARY, true); err != nil {
		return err
	}

	// We have to make the health streamer read to process updates from schema engine
	// before we mark schema engine capable of running queries against the database. This is required
	// to ensure that we don't miss any updates from the schema engine.
	sm.hs.MakePrimary(true)
	sm.se.MakePrimary(true)
	sm.rt.MakePrimary()
	sm.tracker.Open()
	// We instantly kill all stateful queries to allow for
	// te to quickly transition into RW, but olap and stateless
	// queries can continue serving.
	sm.statefulql.TerminateAll()
	sm.te.AcceptReadWrite()
	sm.messager.Open()
	sm.throttler.Open()
	sm.qThrottler.Open()
	sm.tableGC.Open()
	sm.ddle.Open()
	sm.openMaintained(topodatapb.TabletType_PRIMARY)
	sm.setState(topodatapb.TabletType_PRIMARY, StateServing)
	return nil
}

func (sm *stateManager) unservePrimary() error {
	sm.unserveCommon()

	if err := sm.connect(topodatapb.TabletType_PRIMARY, false); err != nil {
		return err
	}

	sm.se.MakePrimary(false)
	sm.hs.MakePrimary(false)
	sm.rt.MakePrimary()
	sm.setState(topodatapb.TabletType_PRIMARY, StateNotServing)
	return nil
}

func (sm *stateManager) serveNonPrimary(wantTabletType topodatapb.TabletType) error {
	// We are likely transitioning from primary. We have to honor
	// the shutdown grace period.
	cancel := sm.terminateAllQueries(nil)
	defer cancel()

	sm.ddle.Close()
	sm.tableGC.Close()
	sm.messager.Close()
	sm.tracker.Close()
	sm.se.MakeNonPrimary()
	sm.hs.MakeNonPrimary()

	if err := sm.connect(wantTabletType, true); err != nil {
		return err
	}

	sm.te.AcceptReadOnly()
	sm.rt.MakeNonPrimary()
	sm.throttler.Open()
	sm.qThrottler.Open()
	sm.openMaintained(wantTabletType)
	sm.setState(wantTabletType, StateServing)
	return nil
}

func (sm *stateManager) unserveNonPrimary(wantTabletType topodatapb.TabletType) error {
	sm.unserveCommon()

	sm.se.MakeNonPrimary()
	sm.hs.MakeNonPrimary()

	if err := sm.connect(wantTabletType, false); err != nil {
		return err
	}

	sm.rt.MakeNonPrimary()
	sm.setState(wantTabletType, StateNotServing)
	return nil
}

func (sm *stateManager) connect(tabletType topodatapb.TabletType, serving bool) error {
	if err := sm.se.EnsureConnectionAndDB(tabletType, serving); err != nil {
		return err
	}
	if err := sm.se.Open(); err != nil {
		return err
	}
	sm.vstreamer.Open()
	sm.binlogDumper.Open()
	if err := sm.qe.Open(); err != nil {
		return err
	}
	return sm.txThrottler.Open()
}

func (sm *stateManager) unserveCommon() {
	sm.markClusterAction(ClusterActionInProgress)
	defer sm.markClusterAction(ClusterActionNotInProgress)
	// We create a wait group that tracks whether all the queries have been terminated or not.
	wg := sync.WaitGroup{}
	wg.Add(1)
	log.Info("Started execution of unserveCommon")
	cancel := sm.terminateAllQueries(&wg)
	log.Info("Finished execution of terminateAllQueries")
	defer cancel()

	sm.closeMaintained()
	log.Info("Started online ddl executor close")
	sm.ddle.Close()
	log.Info("Finished online ddl executor close. Started table garbage collector close")
	sm.tableGC.Close()
	log.Info("Finished table garbage collector close. Started lag throttler close")
	sm.throttler.Close()
	log.Info("Finished lag throttler close. Started query throttler close")
	sm.qThrottler.Close()
	log.Info("Finished query throttler close. Started messager close")
	sm.messager.Close()
	log.Info("Finished messager close. Started txEngine close")
	sm.te.Close()
	log.Info("Finished txEngine close. Killing all OLAP queries")
	sm.olapql.TerminateAll()
	log.Info("Finished Killing all OLAP queries. Started tracker close")
	sm.tracker.Close()
	log.Info("Finished tracker close. Started wait for requests")
	sm.handleShutdownGracePeriod(&wg)
	log.Info("Finished handling grace period. Finished execution of unserveCommon")
}

// handleShutdownGracePeriod checks if we have shutdwonGracePeriod specified.
// If its not, then we have to wait for all the requests to be empty.
// Otherwise, we only wait for all the queries against MySQL to be terminated.
func (sm *stateManager) handleShutdownGracePeriod(wg *sync.WaitGroup) {
	// If there is no shutdown grace period specified, then we should wait for all the requests to be empty.
	if sm.shutdownGracePeriod == 0 {
		sm.rw.WaitToBeEmpty()
	} else {
		// We quickly check if the requests are empty or not.
		// If they are, then we don't need to wait for the shutdown to complete.
		count := sm.rw.GetOutstandingRequestsCount()
		if count == 0 {
			return
		}
		// Otherwise, we should wait for all olap queries to be killed.
		// We don't need to wait for requests to be empty since we have ensured all the queries against MySQL have been killed.
		wg.Wait()
	}
}

func (sm *stateManager) terminateAllQueries(wg *sync.WaitGroup) (cancel func()) {
	if sm.shutdownGracePeriod == 0 {
		return func() {}
	}
	ctx, cancel := context.WithCancel(context.TODO())
	go func() {
		if wg != nil {
			defer wg.Done()
		}
		if err := timer.SleepContext(ctx, sm.shutdownGracePeriod); err != nil {
			return
		}
		// Prevent any new queries from being added before we kill all the queries in the list.
		sm.markClusterAction(ClusterActionNoQueries)
		log.Info("Grace Period exceeded. Killing all OLTP queries.", slog.Duration("shutdown_grace_period", sm.shutdownGracePeriod))
		sm.statelessql.TerminateAll()
		log.Info("Killed all stateless OLTP queries.")
		sm.statefulql.TerminateAll()
		log.Info("Killed all OLTP queries.")
		// We can rollback prepared transactions only after we have killed all the write queries in progress.
		// This is essential because when we rollback a prepared transaction, it lets go of the locks it was holding.
		// If there were some other conflicting write in progress that hadn't been killed, then it could potentially go through
		// and cause data corruption since we won't be able to prepare the transaction again.
		sm.te.RollbackPrepared()
		log.Info("Rollbacked all prepared transactions")
	}()
	return cancel
}

// openMaintained opens the maintained-state engine, if there is one, for
// tabletType. Opening it for a new tablet type reseeds every instance.
func (sm *stateManager) openMaintained(tabletType topodatapb.TabletType) {
	if sm.maintained != nil {
		sm.maintained.Open(tabletType)
	}
}

// closeMaintained closes the maintained-state engine, if there is one. It
// must close before the vstreamer it streams from.
func (sm *stateManager) closeMaintained() {
	if sm.maintained != nil {
		sm.maintained.Close()
	}
}

func (sm *stateManager) closeAll() {
	defer close(sm.setTimeBomb())

	sm.unserveCommon()
	sm.txThrottler.Close()
	sm.qe.Close()
	sm.binlogDumper.Close()
	sm.vstreamer.Close()
	sm.rt.Close()
	sm.se.Close()
	sm.setState(topodatapb.TabletType_UNKNOWN, StateNotConnected)
}

func (sm *stateManager) setTimeBomb() chan struct{} {
	done := make(chan struct{})
	go func() {
		if sm.timebombDuration == 0 {
			return
		}
		tmr := time.NewTimer(sm.timebombDuration)
		defer tmr.Stop()
		select {
		case <-tmr.C:
			log.Error("Shutdown took too long. Crashing")
			os.Exit(1)
		case <-done:
		}
	}()
	return done
}

// setState changes the state and logs the event.
func (sm *stateManager) setState(tabletType topodatapb.TabletType, state servingState) {
	defer logInitTime.Do(func() {
		log.Info("Tablet Init finished", slog.Duration("duration", time.Since(servenv.GetInitStartTime())))
	})
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if tabletType == topodatapb.TabletType_UNKNOWN {
		tabletType = sm.wantTabletType
	}
	log.Info("TabletServer transition",
		slog.String("from_state", sm.stateStringLocked(sm.target.TabletType, sm.state)),
		slog.String("to_state", sm.stateStringLocked(tabletType, state)),
		slog.String("cell", sm.target.Cell),
		slog.String("keyspace", sm.target.Keyspace),
		slog.String("shard", sm.target.Shard),
	)
	sm.handleTransitionGracePeriod(tabletType)
	sm.target.TabletType = tabletType
	if sm.state == StateNotConnected {
		// If we're transitioning out of StateNotConnected, we have
		// to also ensure replication status is healthy.
		_, _ = sm.refreshReplHealthLocked()
	}
	sm.state = state
	// Broadcast also obtains a lock. Trigger in a goroutine to avoid a deadlock.
	go sm.hcticks.Trigger()
}

func (sm *stateManager) stateStringLocked(tabletType topodatapb.TabletType, state servingState) string {
	if tabletType != topodatapb.TabletType_PRIMARY {
		return fmt.Sprintf("%v: %v", tabletType, state)
	}
	return fmt.Sprintf("%v: %v, %v", tabletType, state, sm.ptsTimestamp.Local().Format("Jan 2, 2006 at 15:04:05 (MST)"))
}

func (sm *stateManager) handleTransitionGracePeriod(tabletType topodatapb.TabletType) {
	if tabletType != topodatapb.TabletType_PRIMARY {
		// We allow serving of previous type only for a primary transition.
		sm.alsoAllow = nil
		return
	}

	if tabletType == topodatapb.TabletType_PRIMARY &&
		sm.target.TabletType != topodatapb.TabletType_PRIMARY &&
		sm.transitionGracePeriod != 0 {
		sm.alsoAllow = []topodatapb.TabletType{sm.target.TabletType}
		// This is not a perfect solution because multiple back and forth
		// transitions will launch multiple of these goroutines. But the
		// system will eventually converge.
		go func() {
			time.Sleep(sm.transitionGracePeriod)

			sm.mu.Lock()
			defer sm.mu.Unlock()
			sm.alsoAllow = nil
		}()
	}
}

// Broadcast fetches the replication status and broadcasts
// the state to all subscribed.
func (sm *stateManager) Broadcast() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	lag, err := sm.refreshReplHealthLocked()
	if sm.demotePrimaryStalled {
		// If we are stalled while demoting primary, we should send an error for it.
		err = vterrors.VT09031()
	}
	sm.hs.ChangeState(sm.target.TabletType, sm.ptsTimestamp, lag, err, sm.isServingLocked())
}

func (sm *stateManager) refreshReplHealthLocked() (time.Duration, error) {
	if sm.target.TabletType == topodatapb.TabletType_PRIMARY {
		sm.replHealthy = true
		return 0, nil
	}
	lag, err := sm.rt.Status()
	if err != nil {
		if sm.replHealthy {
			log.Info("Going unhealthy due to replication error", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		}
		sm.replHealthy = false
	} else {
		if lag > time.Duration(sm.unhealthyThreshold.Load()) {
			if sm.replHealthy {
				log.Info("Going unhealthy due to high replication lag", slog.Duration("replication_lag", lag))
			}
			sm.replHealthy = false
		} else {
			if !sm.replHealthy {
				log.Info("Replication is healthy")
			}
			sm.replHealthy = true
		}
	}
	return lag, err
}

// EnterLameduck causes tabletserver to enter the lameduck state. This
// state causes health checks to fail, but the behavior of tabletserver
// otherwise remains the same. Any subsequent calls to SetServingType will
// cause the tabletserver to exit this mode.
func (sm *stateManager) EnterLameduck() {
	log.Info("State: entering lameduck")
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.lameduck = true
}

// ExitLameduck causes the tabletserver to exit the lameduck mode.
func (sm *stateManager) ExitLameduck() {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.lameduck = false
	log.Info("State: exiting lameduck")
}

// IsServing returns true if TabletServer is in SERVING state.
func (sm *stateManager) IsServing() bool {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.isServingLocked()
}

func (sm *stateManager) isServingLocked() bool {
	return sm.state == StateServing && sm.wantState == StateServing && sm.replHealthy && !sm.demotePrimaryStalled && !sm.lameduck && !sm.diskHealthMonitor.IsDiskStalled()
}

func (sm *stateManager) AppendDetails(details []*kv) []*kv {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	stateClass := func(state servingState) string {
		switch state {
		case StateServing:
			return healthyClass
		case StateNotServing:
			return unhappyClass
		}
		return unhealthyClass
	}

	details = append(details, &kv{
		Key:   "Current State",
		Class: stateClass(sm.state),
		Value: sm.stateStringLocked(sm.target.TabletType, sm.state),
	})
	if sm.target.TabletType != sm.wantTabletType && sm.state != sm.wantState {
		details = append(details, &kv{
			Key:   "Desired State",
			Class: stateClass(sm.wantState),
			Value: sm.stateStringLocked(sm.wantTabletType, sm.wantState),
		})
	}
	if sm.reason != "" {
		details = append(details, &kv{
			Key:   "Reason",
			Class: unhappyClass,
			Value: sm.reason,
		})
	}
	if sm.transitionErr != nil {
		details = append(details, &kv{
			Key:   "Transition Error",
			Class: unhealthyClass,
			Value: sm.transitionErr.Error(),
		})
	}
	if sm.lameduck {
		details = append(details, &kv{
			Key:   "Lameduck",
			Class: unhealthyClass,
			Value: "ON",
		})
	}
	if len(sm.alsoAllow) != 0 {
		details = append(details, &kv{
			Key:   "Also Serving",
			Class: healthyClass,
			Value: sm.alsoAllow[0].String(),
		})
	}
	return details
}

func (sm *stateManager) State() servingState {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	// We should not change these state numbers without
	// an announcement. Even though this is not perfect,
	// this behavior keeps things backward compatible.
	if !sm.replHealthy {
		return StateNotConnected
	}
	return sm.state
}

func (sm *stateManager) Target() *querypb.Target {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.target.CloneVT()
}

// IsServingString returns the name of the current TabletServer state.
func (sm *stateManager) IsServingString() string {
	if sm.IsServing() {
		return "SERVING"
	}
	return "NOT_SERVING"
}

func (sm *stateManager) SetUnhealthyThreshold(v time.Duration) {
	sm.unhealthyThreshold.Store(v.Nanoseconds())
}

// markClusterAction marks whether a cluster action is in progress or not for all the query details.
func (sm *stateManager) markClusterAction(ca ClusterActionState) {
	sm.statefulql.SetClusterAction(ca)
	sm.statelessql.SetClusterAction(ca)
	sm.olapql.SetClusterAction(ca)
}
