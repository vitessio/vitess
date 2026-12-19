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

package vtgate

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/balancer"
	"vitess.io/vitess/go/vt/vtgate/buffer"
	"vitess.io/vitess/go/vt/vttablet/queryservice"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	_ discovery.HealthCheck = (*discovery.HealthCheckImpl)(nil)
	// CellsToWatch is the list of cells the healthcheck operates over. If it is empty, only the local cell is watched
	CellsToWatch string

	initialTabletTimeout = 30 * time.Second
	// retryCount is the number of times a query will be retried on error
	retryCount = 2

	// configuration flags for the tablet balancer
	balancerEnabled     bool // deprecated: use balancerMode instead
	balancerModeFlag    string
	balancerVtgateCells []string
	balancerKeyspaces   []string

	logCollations = logutil.NewThrottledLogger("CollationInconsistent", 1*time.Minute)
)

func registerTabletGatewayFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &CellsToWatch, "cells-to-watch", "", "comma-separated list of cells for watching tablets")
	utils.SetFlagDurationVar(fs, &initialTabletTimeout, "gateway-initial-tablet-timeout", 30*time.Second, "At startup, the tabletGateway will wait up to this duration to get at least one tablet per keyspace/shard/tablet type")
	fs.IntVar(&retryCount, "retry-count", 2, "retry count")
	fs.BoolVar(&balancerEnabled, "enable-balancer", false, "(DEPRECATED: use --vtgate-balancer-mode instead) Enable the tablet balancer to evenly spread query load for a given tablet type")
	fs.StringVar(&balancerModeFlag, "vtgate-balancer-mode", "", fmt.Sprintf("Tablet balancer mode (options: %s). Defaults to 'cell' which shuffles tablets in the local cell.", strings.Join(balancer.GetAvailableModeNames(), ", ")))
	fs.StringSliceVar(&balancerVtgateCells, "balancer-vtgate-cells", []string{}, "Comma-separated list of cells that contain vttablets. For 'prefer-cell' mode, this is required. For 'random' mode, this is optional and filters tablets to those cells.")
	fs.StringSliceVar(&balancerKeyspaces, "balancer-keyspaces", []string{}, "Comma-separated list of keyspaces for which to use the balancer (optional). If empty, applies to all keyspaces.")
}

func registerVtcomboTabletGatewayFlags(fs *pflag.FlagSet) {
	utils.SetFlagDurationVar(fs, &initialTabletTimeout, "gateway-initial-tablet-timeout", 30*time.Second, "At startup, the tabletGateway will wait up to this duration to get at least one tablet per keyspace/shard/tablet type")
}

func init() {
	servenv.OnParseFor("vtgate", registerTabletGatewayFlags)
	servenv.OnParseFor("vtcombo", registerVtcomboTabletGatewayFlags)
}

type statsAggregatorKey struct {
	keyspace   string
	shard      string
	tabletType topodatapb.TabletType
}

// TabletGateway implements the Gateway interface.
// This implementation uses the new healthcheck module.
type TabletGateway struct {
	queryservice.QueryService
	hc                   discovery.HealthCheck
	kev                  *discovery.KeyspaceEventWatcher
	srvTopoServer        srvtopo.Server
	localCell            string
	retryCount           int
	defaultConnCollation atomic.Uint32

	// mu serializes creation of new statusAggregators entries, since
	// NewTabletStatusAggregator registers the aggregator globally.
	mu sync.Mutex
	// statusAggregators maps statsAggregatorKey to *TabletStatusAggregator.
	statusAggregators sync.Map

	// buffer, if enabled, buffers requests during a detected PRIMARY failover.
	buffer *buffer.Buffer

	// balancer used for routing to tablets
	balancer balancer.TabletBalancer

	// balancerMode is the current tablet balancer mode.
	balancerMode balancer.Mode
}

func createHealthCheck(ctx context.Context, retryDelay, timeout time.Duration, ts *topo.Server, cell, cellsToWatch string) discovery.HealthCheck {
	filters, err := discovery.NewVTGateHealthCheckFilters()
	if err != nil {
		log.Error("Unable to create health check filters", slog.Any("error", err))
		os.Exit(1)
	}
	return discovery.NewHealthCheck(ctx, retryDelay, timeout, ts, cell, cellsToWatch, filters)
}

// NewTabletGateway creates and returns a new TabletGateway
func NewTabletGateway(ctx context.Context, hc discovery.HealthCheck, serv srvtopo.Server, localCell string) *TabletGateway {
	// hack to accommodate various users of gateway + tests
	if hc == nil {
		var topoServer *topo.Server
		if serv != nil {
			var err error
			topoServer, err = serv.GetTopoServer()
			if err != nil {
				log.Error("Unable to create new TabletGateway", slog.Any("error", err))
				os.Exit(1)
			}
		}
		hc = createHealthCheck(ctx, healthCheckRetryDelay, healthCheckTimeout, topoServer, localCell, CellsToWatch)
	}
	gw := &TabletGateway{
		hc:            hc,
		srvTopoServer: serv,
		localCell:     localCell,
		retryCount:    retryCount,
	}
	gw.setupBuffering(ctx)
	gw.setupBalancer()
	gw.QueryService = queryservice.Wrap(nil, gw.withRetry)
	return gw
}

func (gw *TabletGateway) setupBuffering(ctx context.Context) {
	cfg := buffer.NewConfigFromFlags()
	if !cfg.Enabled {
		log.Info("Query buffering is disabled")
		return
	}
	gw.buffer = buffer.New(cfg)

	gw.kev = discovery.NewKeyspaceEventWatcher(
		ctx, gw.srvTopoServer, gw.hc, gw.localCell, enableShardRouting,
	)
	ksChan := gw.kev.Subscribe()
	bufferCtx, bufferCancel := context.WithCancel(ctx)

	go func(ctx context.Context, c chan *discovery.KeyspaceEvent, buffer *buffer.Buffer) {
		defer bufferCancel()

		for {
			select {
			case <-ctx.Done():
				return
			case result := <-ksChan:
				if result == nil {
					return
				}
				buffer.HandleKeyspaceEvent(result)
			}
		}
	}(bufferCtx, ksChan, gw.buffer)
}

func (gw *TabletGateway) setupBalancer() {
	// Check for conflicting flags
	if balancerEnabled && balancerModeFlag != "" {
		log.Error("Cannot use both --enable-balancer and --vtgate-balancer-mode flags. Please use --vtgate-balancer-mode only.")
		os.Exit(1)
	}

	// Determine the effective mode: new flag takes precedence, then deprecated flag, then default
	if balancerModeFlag != "" {
		// Explicit new flag
		gw.balancerMode = balancer.ParseMode(balancerModeFlag)
	} else if balancerEnabled {
		// Deprecated flag for backwards compatibility
		log.Warn("Flag --enable-balancer is deprecated. Please use --vtgate-balancer-mode=prefer-cell instead.")
		gw.balancerMode = balancer.ModePreferCell
	} else {
		// Default: no flags set
		gw.balancerMode = balancer.ModeCell
	}

	// Cell mode uses the default shuffleTablets behavior, no balancer needed
	if gw.balancerMode == balancer.ModeCell {
		log.Info("Tablet balancer using 'cell' mode (shuffle tablets in local cell)")
		return
	}

	// Validate mode-specific requirements
	if gw.balancerMode == balancer.ModePreferCell && len(balancerVtgateCells) == 0 {
		log.Error("--balancer-vtgate-cells is required when using --vtgate-balancer-mode=prefer-cell")
		os.Exit(1)
	}

	// Create the balancer for prefer-cell or random modes
	var err error
	gw.balancer, err = balancer.NewTabletBalancer(gw.balancerMode, gw.localCell, balancerVtgateCells)
	if err != nil {
		log.Error("Failed to create tablet balancer", slog.Any("error", err))
		os.Exit(1)
	}

	log.Info("Tablet balancer enabled", slog.String("balancer_mode", gw.balancerMode.String()))
}

// QueryServiceByAlias satisfies the Gateway interface
func (gw *TabletGateway) QueryServiceByAlias(ctx context.Context, alias *topodatapb.TabletAlias, target *querypb.Target) (queryservice.QueryService, error) {
	qs, err := gw.hc.TabletConnection(ctx, alias, target)
	return queryservice.Wrap(qs, gw.withShardError), NewShardError(err, target)
}

// TabletSeemsServing reports whether the healthcheck currently believes the
// tablet with the given alias is serving. It is a hint, not a guarantee: the
// healthcheck can lag reality in both directions. Callers use it to bias
// scheduling (e.g. the temp-table keepalive skips its bounded failing lane for
// a tablet the healthcheck already sees serving again), never for correctness.
func (gw *TabletGateway) TabletSeemsServing(alias *topodatapb.TabletAlias) bool {
	th, err := gw.hc.GetTabletHealthByAlias(alias)
	return err == nil && th.Serving
}

// GetServingKeyspaces returns list of serving keyspaces.
func (gw *TabletGateway) GetServingKeyspaces() []string {
	if gw.kev == nil {
		return nil
	}
	return gw.kev.GetServingKeyspaces()
}

// RegisterStats registers the stats to export the lag since the last refresh
// and the checksum of the topology
func (gw *TabletGateway) RegisterStats() {
	gw.hc.RegisterStats()
}

// WaitForTablets is part of the Gateway interface.
func (gw *TabletGateway) WaitForTablets(ctx context.Context, tabletTypesToWait []topodatapb.TabletType) (err error) {
	log.Info("Gateway waiting for serving tablets...", slog.Any("tablet_types", topoproto.MakeStringTypeUnsortedList(tabletTypesToWait)))
	ctx, cancel := context.WithTimeout(ctx, initialTabletTimeout)
	defer cancel()

	defer func() {
		switch err {
		case nil:
			// Log so we know everything is fine.
			log.Info("Waiting for tablets completed")
		case context.DeadlineExceeded:
			// In this scenario, we were able to reach the
			// topology service, but some tablets may not be
			// ready. We just warn and keep going.
			log.Warn("Timeout waiting for all keyspaces / shards to have healthy tablets, may be in degraded mode", slog.Any("tablet_types", topoproto.MakeStringTypeUnsortedList(tabletTypesToWait)))
			err = nil
		}
	}()

	// Skip waiting for tablets if we are not told to do so.
	if len(tabletTypesToWait) == 0 {
		return nil
	}

	// Finds the targets to look for.
	targets, keyspaces, err := srvtopo.FindAllTargetsAndKeyspaces(ctx, gw.srvTopoServer, gw.localCell, discovery.KeyspacesToWatch, tabletTypesToWait)
	if err != nil {
		return err
	}
	err = gw.hc.WaitForAllServingTablets(ctx, targets)
	if err != nil {
		return err
	}
	// After having waited for all serving tablets. We should also wait for the keyspace event watcher to have seen
	// the updates and marked all the keyspaces as consistent (if we want to wait for primary tablets).
	// Otherwise, we could be in a situation where even though the healthchecks have arrived, the keyspace event watcher hasn't finished processing them.
	// So, if a primary tablet goes non-serving (because of a PRS or some other reason), we won't be able to start buffering.
	// Waiting for the keyspaces to become consistent ensures that all the primary tablets for all the shards should be serving as seen by the keyspace event watcher
	// and any disruption from now on, will make sure we start buffering properly.
	if topoproto.IsTypeInList(topodatapb.TabletType_PRIMARY, tabletTypesToWait) && gw.kev != nil {
		return gw.kev.WaitForConsistentKeyspaces(ctx, keyspaces)
	}
	return nil
}

// Close shuts down underlying connections.
// This function hides the inner implementation.
func (gw *TabletGateway) Close(_ context.Context) error {
	if gw.buffer != nil {
		gw.buffer.Shutdown()
	}
	return gw.hc.Close()
}

// CacheStatus returns a list of TabletCacheStatus per
// keyspace/shard/tablet_type.
func (gw *TabletGateway) CacheStatus() TabletCacheStatusList {
	var res TabletCacheStatusList
	gw.statusAggregators.Range(func(_, v any) bool {
		res = append(res, v.(*TabletStatusAggregator).GetCacheStatus())
		return true
	})
	sort.Sort(res)
	return res
}

func (gw *TabletGateway) DebugBalancerHandler(w http.ResponseWriter, r *http.Request) {
	if gw.balancer != nil {
		gw.balancer.DebugHandler(w, r)
	} else {
		w.Header().Set("Content-Type", "text/plain")
		w.Write([]byte("Balancer mode: cell (default shuffle, no balancer instance)"))
	}
}

// withRetry gets available connections and executes the action. If there are retryable errors,
// it retries retryCount times before failing. It does not retry if the connection is in
// the middle of a transaction. While returning the error check if it maybe a result of
// a resharding event, and set the re-resolve bit and let the upper layers
// re-resolve and retry.
//
// withRetry also adds shard information to errors returned from the inner QueryService, so
// withShardError should not be combined with withRetry.
func (gw *TabletGateway) withRetry(ctx context.Context, target *querypb.Target, _ queryservice.QueryService,
	_ string, opts queryservice.WrapOpts, inner func(ctx context.Context, target *querypb.Target, conn queryservice.QueryService) (bool, error),
) error {
	// for transactions, we connect to a specific tablet instead of letting gateway choose one
	if opts.InTransaction && target.TabletType != topodatapb.TabletType_PRIMARY {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "tabletGateway's query service can only be used for non-transactional queries on replicas")
	}
	var tabletLastUsed *topodatapb.Tablet
	var err error
	invalidTablets := make(map[string]bool)

	// The target-string parser accepts only a supported pool, but a target can
	// reach the gateway by other paths. Refuse any other list here, before the
	// balancer keys an allocation by it.
	if len(target.TabletTypes) > 0 && !topoproto.IsSupportedTabletTypePool(target.TabletTypes) {
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unsupported tablet type pool %s: only replica,rdonly is supported", topoproto.MakeStringTypeCSV(target.TabletTypes))
	}
	tabletTypes := allowedTabletTypes(target)
	if len(tabletTypes) == 0 {
		requested := target.TabletType.String()
		if len(target.TabletTypes) > 0 {
			requested = topoproto.MakeStringTypeCSV(target.TabletTypes)
		}
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "requested tablet type %v is not part of the allowed tablet types for this vtgate: %+v", requested, discovery.AllowedTabletTypes)
	}

	// errTarget is the target errors report: the target sent to the last
	// tablet tried, which names that tablet's own type for a pool.
	errTarget := target
	bufferedOnce := false
	for i := 0; i < gw.retryCount+1; i++ {
		// Check if we should buffer PRIMARY queries which failed due to an ongoing failover.
		// Note: We only buffer once and only "!inTransaction" queries i.e.
		// a) no transaction is necessary (e.g. critical reads) or
		// b) no transaction was created yet.
		if gw.buffer != nil && !bufferedOnce && !opts.InTransaction && target.TabletType == topodatapb.TabletType_PRIMARY {
			// The next call blocks if we should buffer during a failover.
			retryDone, bufferErr := gw.buffer.WaitForFailoverEnd(ctx, target.Keyspace, target.Shard, gw.kev, err)

			// Request may have been buffered.
			if retryDone != nil {
				// We're going to retry this request as part of a buffer drain.
				// Notify the buffer after we retried.
				defer retryDone()
				bufferedOnce = true
			}

			if bufferErr != nil {
				err = vterrors.Wrapf(bufferErr,
					"failed to automatically buffer and retry failed request during failover. original err (type=%T): %v",
					err, err)
				break
			}
		}

		tablets := gw.healthyTablets(target, tabletTypes)
		if len(tablets) == 0 {
			// if we have a keyspace event watcher, check if the reason why our primary is not available is that it's currently being resharded
			// or if a reparent operation is in progress.
			// We only check for whether reshard is ongoing or primary is serving or not, only if the target is primary. We don't want to buffer
			// replica queries, so it doesn't make any sense to check for resharding or reparenting in that case.
			if kev := gw.kev; kev != nil && target.TabletType == topodatapb.TabletType_PRIMARY {
				if kev.TargetIsBeingResharded(ctx, target) {
					log.Debug("current keyspace is being resharded, retrying", slog.String("keyspace", target.Keyspace), slog.String("stack", string(debug.Stack())))
					err = vterrors.Errorf(vtrpcpb.Code_CLUSTER_EVENT, buffer.ClusterEventReshardingInProgress)
					continue
				}
				primary, shouldBuffer := kev.ShouldStartBufferingForTarget(ctx, target)
				if shouldBuffer {
					err = vterrors.Errorf(vtrpcpb.Code_CLUSTER_EVENT, buffer.ClusterEventReparentInProgress)
					continue
				}
				// if the keyspace event manager doesn't think we should buffer queries, and also sees a primary tablet,
				// but we initially found no tablet, we're in an inconsistent state
				// we then retry the entire loop
				if primary != nil {
					err = vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "inconsistent state detected, primary is serving but initially found no available tablet")
					continue
				}
			}

			err = vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "no healthy tablet available for '%s'", target.String())
			// A pool's tablet types are read one at a time, so a tablet that
			// changes type between the reads can be in neither list. Read
			// them again while the retries last.
			if len(target.TabletTypes) > 0 {
				continue
			}
			// fail fast if there is no tablet
			break
		}

		th := gw.getBalancerTablet(target, tablets, invalidTablets, opts)
		if th == nil {
			// do not override error from last attempt.
			if err == nil {
				err = vterrors.VT14002()
			}
			break
		}

		tabletLastUsed = th.Tablet
		// execute
		if th.Conn == nil {
			err = vterrors.VT14003(tabletLastUsed)
			invalidTablets[invalidTabletKey(th)] = true
			continue
		}

		gw.updateDefaultConnCollation(tabletLastUsed)

		tabletTarget := targetForTabletType(target, th.Target.TabletType)
		errTarget = tabletTarget
		startTime := time.Now()
		var canRetry bool
		canRetry, err = inner(ctx, tabletTarget, th.Conn)
		gw.updateStats(tabletTarget, startTime, err)
		if canRetry {
			invalidTablets[invalidTabletKey(th)] = true
			continue
		}
		break
	}
	return NewShardError(err, errTarget)
}

// getBalancerTablet selects a tablet for the given query target, using the configured balancer if enabled. Otherwise, it will
// select a random tablet, with preference to the local cell.
func (gw *TabletGateway) getBalancerTablet(target *querypb.Target, tablets []*discovery.TabletHealth, invalidTablets map[string]bool, opts queryservice.WrapOpts) *discovery.TabletHealth {
	// Return early if no tablets are available
	if len(tablets) == 0 {
		return nil
	}

	// Filter out the tablets that we've tried before (if any)
	if len(invalidTablets) > 0 {
		tablets = slices.DeleteFunc(tablets, func(t *discovery.TabletHealth) bool {
			_, isInvalid := invalidTablets[invalidTabletKey(t)]
			return isInvalid
		})

		// If all tablets are invalid, let's return early
		if len(tablets) == 0 {
			return nil
		}
	}

	// Determine if we should use the balancer for this target
	useBalancer := gw.balancer != nil
	if useBalancer && len(balancerKeyspaces) > 0 {
		useBalancer = slices.Contains(balancerKeyspaces, target.Keyspace)
	}

	// Get the tablet from the balancer if enabled
	if useBalancer {
		var pickOpts []balancer.PickOption

		// Add the session UUID to the options if the session balancer is enabled and a session is present.
		if gw.balancerMode == balancer.ModeSession && opts.Session != nil {
			pickOpts = append(pickOpts, balancer.WithSessionUUID(opts.Session.GetSessionUUID()))
		}

		tablet := gw.balancer.Pick(target, tablets, pickOpts...)
		if tablet != nil {
			return tablet
		}
	}

	// If the balancer isn't enabled, or it didn't return a tablet, shuffle the tablets
	// and return the first one. (This will always contain at least one tablet due to the
	// check above).
	gw.shuffleTablets(gw.localCell, tablets)
	return tablets[0]
}

// allowedTabletTypes returns the tablet types target may be served from: its
// pool if it names one, and otherwise its tablet type, less any type this
// vtgate's --allowed-tablet-types excludes.
func allowedTabletTypes(target *querypb.Target) []topodatapb.TabletType {
	tabletTypes := []topodatapb.TabletType{target.TabletType}
	if len(target.TabletTypes) > 0 {
		tabletTypes = target.TabletTypes
	}
	if len(discovery.AllowedTabletTypes) == 0 {
		return tabletTypes
	}
	var allowed []topodatapb.TabletType
	for _, tabletType := range tabletTypes {
		if slices.Contains(discovery.AllowedTabletTypes, tabletType) {
			allowed = append(allowed, tabletType)
		}
	}
	return allowed
}

// healthyTablets returns the healthy tablets for target's keyspace and shard
// whose type is in tabletTypes. For a target that names a pool, the tablets
// of every type form one list, so the balancer picks across all of them.
//
// The healthcheck filters each tablet type by replication lag on its own, and
// keeps the --min-number-serving-vttablets least lagged tablets of a type even
// past --discovery-low-replication-lag. So if more than one type has healthy
// tablets, the merged list is filtered again as a whole: otherwise lagging
// tablets of one type would serve the pool alongside fresh tablets of the
// other. Each type's list already holds every tablet the filter over the
// merged list keeps.
func (gw *TabletGateway) healthyTablets(target *querypb.Target, tabletTypes []topodatapb.TabletType) []*discovery.TabletHealth {
	if len(target.TabletTypes) == 0 {
		return gw.hc.GetHealthyTabletStats(target)
	}
	var tablets []*discovery.TabletHealth
	typesWithTablets := 0
	for _, tabletType := range tabletTypes {
		healthy := gw.hc.GetHealthyTabletStats(targetForTabletType(target, tabletType))
		if len(healthy) == 0 {
			continue
		}
		typesWithTablets++
		tablets = append(tablets, healthy...)
	}
	if typesWithTablets < 2 {
		return tablets
	}
	// A tablet that changes type while the lists above are read can be
	// listed under both types: the healthcheck adds it to the new type's
	// list before it removes it from the old type's, and the lists are read
	// without its lock. Keep it once, so the lag filter and the balancer
	// don't count it twice, with the type of its current health.
	position := make(map[tabletUID]int, len(tablets))
	deduped := tablets[:0]
	for _, th := range tablets {
		uid := tabletUID{cell: th.Tablet.Alias.Cell, uid: th.Tablet.Alias.Uid}
		if i, ok := position[uid]; ok {
			deduped[i] = gw.currentEntry(deduped[i], th)
			continue
		}
		position[uid] = len(deduped)
		deduped = append(deduped, th)
	}
	return discovery.FilterStatsByReplicationLag(deduped)
}

// currentEntry returns whichever of a tablet's two entries, earlier and
// later, has the type of the tablet's current health. If the healthcheck no
// longer has the tablet, it returns the later entry.
func (gw *TabletGateway) currentEntry(earlier, later *discovery.TabletHealth) *discovery.TabletHealth {
	current, err := gw.hc.GetTabletHealthByAlias(earlier.Tablet.Alias)
	if err == nil && earlier.Target.GetTabletType() == current.Target.GetTabletType() {
		return earlier
	}
	return later
}

// invalidTabletKey is the key withRetry excludes a tablet by after a failed
// try: its alias and the type it was tried under. A pool can list a tablet
// under its old type, after it changed type and before the healthcheck moved
// it, and the tablet then rejects that type. Under its new type, the tablet
// can still serve the pool, so a retry can pick it again.
func invalidTabletKey(th *discovery.TabletHealth) string {
	return topoproto.TabletAliasString(th.Tablet.Alias) + "/" + th.Target.GetTabletType().String()
}

// tabletUID identifies a tablet by its alias.
type tabletUID struct {
	cell string
	uid  uint32
}

// targetForTabletType returns the target to send to a tablet of type
// tabletType. vttablet only accepts its own tablet type, so for a target that
// names a pool, it returns a copy that names tabletType and no pool. Other
// targets are returned as they are.
func targetForTabletType(target *querypb.Target, tabletType topodatapb.TabletType) *querypb.Target {
	if len(target.GetTabletTypes()) == 0 {
		return target
	}
	return &querypb.Target{
		Keyspace:   target.Keyspace,
		Shard:      target.Shard,
		TabletType: tabletType,
		Cell:       target.Cell,
	}
}

// withShardError adds shard information to errors returned from the inner QueryService.
func (gw *TabletGateway) withShardError(ctx context.Context, target *querypb.Target, conn queryservice.QueryService,
	_ string, _ queryservice.WrapOpts, inner func(ctx context.Context, target *querypb.Target, conn queryservice.QueryService) (bool, error),
) error {
	_, err := inner(ctx, target, conn)
	return NewShardError(err, target)
}

func (gw *TabletGateway) updateStats(target *querypb.Target, startTime time.Time, err error) {
	elapsed := time.Since(startTime)
	aggr := gw.getStatsAggregator(target)
	aggr.UpdateQueryInfo("", target.TabletType, elapsed, err != nil)
}

func (gw *TabletGateway) getStatsAggregator(target *querypb.Target) *TabletStatusAggregator {
	key := statsAggregatorKey{keyspace: target.Keyspace, shard: target.Shard, tabletType: target.TabletType}
	if aggr, ok := gw.statusAggregators.Load(key); ok {
		return aggr.(*TabletStatusAggregator)
	}

	gw.mu.Lock()
	defer gw.mu.Unlock()
	if aggr, ok := gw.statusAggregators.Load(key); ok {
		return aggr.(*TabletStatusAggregator)
	}
	name := target.Keyspace + "/" + target.Shard + "/" + target.TabletType.String()
	aggr := NewTabletStatusAggregator(target.Keyspace, target.Shard, target.TabletType, name)
	gw.statusAggregators.Store(key, aggr)
	return aggr
}

func (gw *TabletGateway) shuffleTablets(cell string, tablets []*discovery.TabletHealth) {
	// Randomly shuffle the list of tablets, putting the same-cell hosts at the front
	// of the list and the other-cell hosts at the back
	//
	// Only need to do n-1 swaps since the last tablet is always in the right place.
	n := len(tablets)
	head := 0
	tail := n - 1
	for i := 0; i < n-1; i++ {
		j := head + rand.IntN(tail-head+1)

		if tablets[j].Tablet.Alias.Cell == cell {
			tablets[head], tablets[j] = tablets[j], tablets[head]
			head++
		} else {
			tablets[tail], tablets[j] = tablets[j], tablets[tail]
			tail--
		}
	}
}

// TabletsCacheStatus returns a displayable version of the health check cache.
func (gw *TabletGateway) TabletsCacheStatus() discovery.TabletsCacheStatusList {
	return gw.hc.CacheStatus()
}

// TabletsHealthyStatus returns a displayable version of the health check healthy list.
func (gw *TabletGateway) TabletsHealthyStatus() discovery.TabletsCacheStatusList {
	return gw.hc.HealthyStatus()
}

func (gw *TabletGateway) updateDefaultConnCollation(tablet *topodatapb.Tablet) {
	if gw.defaultConnCollation.CompareAndSwap(0, tablet.DefaultConnCollation) {
		return
	}
	if gw.defaultConnCollation.Load() != tablet.DefaultConnCollation {
		logCollations.Warn("this Vitess cluster has tablets with different default connection collations")
	}
}

// DefaultConnCollation returns the default connection collation of this TabletGateway
func (gw *TabletGateway) DefaultConnCollation() collations.ID {
	return collations.ID(gw.defaultConnCollation.Load())
}

// NewShardError returns a new error with the shard info amended.
func NewShardError(in error, target *querypb.Target) error {
	if in == nil {
		return nil
	}
	if target != nil {
		tabletType := topoproto.TabletTypeLString(target.TabletType)
		if len(target.TabletTypes) > 0 {
			tabletType = topoproto.MakeStringTypeCSV(target.TabletTypes)
		}
		return vterrors.Wrapf(in, "target: %s.%s.%s", target.Keyspace, target.Shard, tabletType)
	}
	return in
}
