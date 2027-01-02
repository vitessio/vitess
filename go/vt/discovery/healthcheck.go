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

// Package discovery provides a way to discover all tablets e.g. within a
// specific shard and monitor their current health.
//
// Use the HealthCheck object to query for tablets and their health.
//
// For an example how to use the HealthCheck object, see vtgate/tabletgateway.go
//
// Tablets have to be manually added to the HealthCheck using AddTablet().
// Alternatively, use a Watcher implementation which will constantly watch
// a source (e.g. the topology) and add and remove tablets as they are
// added or removed from the source.
// For a Watcher example have a look at NewTopologyWatcher().
//
// Internally, the HealthCheck module is connected to each tablet and has a
// streaming RPC (StreamHealth) open to receive periodic health infos.
package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/safehtml/template"
	"github.com/google/safehtml/template/uncheckedconversions"
	"github.com/spf13/pflag"

	"vitess.io/vitess/go/flagutil"
	"vitess.io/vitess/go/netutil"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
)

var (
	hcErrorCounters = stats.NewCountersWithMultiLabels("HealthcheckErrors", "Healthcheck Errors", []string{"Keyspace", "ShardName", "TabletType"})

	hcPrimaryPromotedCounters = stats.NewCountersWithMultiLabels("HealthcheckPrimaryPromoted", "Primary promoted in keyspace/shard name because of health check errors", []string{"Keyspace", "ShardName"})
	healthcheckOnce           sync.Once

	// counter that tells us how many healthcheck messages have been dropped
	hcChannelFullCounter = stats.NewCounter("HealthCheckChannelFullErrors", "Number of times the healthcheck broadcast channel was full")

	// TabletURLTemplateString is a flag to generate URLs for the tablets that vtgate discovers.
	TabletURLTemplateString = "http://{{.GetTabletHostPort}}"
	tabletURLTemplate       *template.Template

	// AllowedTabletTypes is the list of allowed tablet types. e.g. {PRIMARY, REPLICA}.
	AllowedTabletTypes []topodata.TabletType

	// KeyspacesToWatch - if provided this specifies which keyspaces should be
	// visible to the healthcheck. By default the healthcheck will watch all keyspaces.
	KeyspacesToWatch []string

	// tabletFilters are the keyspace|shard or keyrange filters to apply to the full set of tablets.
	tabletFilters []string

	// tabletFilterTags are the tablet tag filters (as key:value pairs) to apply to the full set of tablets.
	tabletFilterTags flagutil.StringMapValue

	// refreshInterval is the interval at which healthcheck refreshes its list of tablets from topo.
	refreshInterval = 1 * time.Minute

	// refreshKnownTablets tells us whether to process all tablets or only new tablets.
	refreshKnownTablets = true

	// How much to sleep between each check.
	waitAvailableTabletInterval = 100 * time.Millisecond

	// HealthCheckCacheTemplate uses healthCheckTemplate with the `HealthCheck Tablet - Cache` title to create the
	// HTML code required to render the cache of the HealthCheck.
	HealthCheckCacheTemplate = fmt.Sprintf(healthCheckTemplate, "HealthCheck - Cache")

	// HealthCheckHealthyTemplate uses healthCheckTemplate with the `HealthCheck Tablet - Healthy Tablets` title to
	// create the HTML code required to render the list of healthy tablets from the HealthCheck.
	HealthCheckHealthyTemplate = fmt.Sprintf(healthCheckTemplate, "HealthCheck - Healthy Tablets")

	// errKeyspacesToWatchAndTabletFilters is an error for cases where incompatible filters are defined.
	errKeyspacesToWatchAndTabletFilters = errors.New("only one of --keyspaces-to-watch and --tablet-filters may be specified at a time")
)

// See the documentation for NewHealthCheck below for an explanation of these parameters.
const (
	DefaultHealthCheckRetryDelay = 5 * time.Second
	DefaultHealthCheckTimeout    = 1 * time.Minute

	// healthCheckTemplate is the HTML code to display a TabletsCacheStatusList, it takes a parameter for the title
	// as the template can be used for both HealthCheck's cache and healthy tablets list.
	healthCheckTemplate = `
<style>
  table {
    border-collapse: collapse;
  }
  td, th {
    border: 1px solid #999;
    padding: 0.2rem;
  }
</style>
<table class="refreshRequired">
  <tr>
    <th colspan="5">%s</th>
  </tr>
  <tr>
    <th>Cell</th>
    <th>Keyspace</th>
    <th>Shard</th>
    <th>TabletType</th>
    <th>TabletHealth</th>
  </tr>
  {{range $i, $ts := .}}
  <tr>
    <td>{{$ts.Cell}}</td>
    <td>{{$ts.Target.Keyspace}}</td>
    <td>{{$ts.Target.Shard}}</td>
    <td>{{$ts.Target.TabletType}}</td>
    <td>{{$ts.StatusAsHTML}}</td>
  </tr>
  {{end}}
</table>
`
)

// ParseTabletURLTemplateFromFlag loads or reloads the URL template.
func ParseTabletURLTemplateFromFlag() {
	tabletURLTemplate = template.New("")
	_, err := tabletURLTemplate.ParseFromTrustedTemplate(uncheckedconversions.TrustedTemplateFromStringKnownToSatisfyTypeContract(TabletURLTemplateString))
	if err != nil {
		log.Error("error parsing template", slog.Any("error", err))
		os.Exit(1)
	}
}

func init() {
	for _, cmd := range []string{"vtgate", "vtcombo"} {
		servenv.OnParseFor(cmd, registerDiscoveryFlags)
		servenv.OnParseFor(cmd, registerWebUIFlags)
	}

	servenv.OnParseFor("vtctld", registerWebUIFlags)
}

func registerDiscoveryFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringSliceVar(fs, &tabletFilters, "tablet-filters", []string{}, "Specifies a comma-separated list of 'keyspace|shard_name or keyrange' values to filter the tablets to watch.")
	fs.Var(&tabletFilterTags, "tablet-filter-tags", "Specifies a comma-separated list of tablet tags (as key:value pairs) to filter the tablets to watch.")
	utils.SetFlagVar(fs, (*topoproto.TabletTypeListFlag)(&AllowedTabletTypes), "allowed-tablet-types", "Specifies the tablet types this vtgate is allowed to route queries to. Should be provided as a comma-separated set of tablet types.")
	utils.SetFlagStringSliceVar(fs, &KeyspacesToWatch, "keyspaces-to-watch", []string{}, "Specifies which keyspaces this vtgate should have access to while routing queries or accessing the vschema.")
}

func registerWebUIFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &TabletURLTemplateString, "tablet-url-template", "http://{{.GetTabletHostPort}}", "Format string describing debug tablet url formatting. See getTabletDebugURL() for how to customize this.")
	utils.SetFlagDurationVar(fs, &refreshInterval, "tablet-refresh-interval", 1*time.Minute, "Tablet refresh interval.")
	utils.SetFlagBoolVar(fs, &refreshKnownTablets, "tablet-refresh-known-tablets", true, "Whether to reload the tablet's address/port map from topo in case they change.")

	ParseTabletURLTemplateFromFlag()
}

// FilteringKeyspaces returns true if any keyspaces have been configured to be filtered.
func FilteringKeyspaces() bool {
	return len(KeyspacesToWatch) > 0
}

type (
	KeyspaceShardTabletType string
	tabletAliasString       string
)

// HealthCheck declares what the TabletGateway needs from the HealthCheck
type HealthCheck interface {
	// AddTablet adds the tablet.
	AddTablet(tablet *topodata.Tablet)

	// RemoveTablet removes the tablet.
	RemoveTablet(tablet *topodata.Tablet)

	// ReplaceTablet does an AddTablet and RemoveTablet in one call, effectively replacing the old tablet with the new.
	ReplaceTablet(old, new *topodata.Tablet)

	// CacheStatus returns a displayable version of the health check cache.
	CacheStatus() TabletsCacheStatusList

	// HealthyStatus returns a displayable version of the health check healthy list.
	HealthyStatus() TabletsCacheStatusList

	// CacheStatusMap returns a map of the health check cache.
	CacheStatusMap() map[string]*TabletsCacheStatus

	// Close stops the healthcheck.
	Close() error

	// WaitForAllServingTablets waits for at least one healthy serving tablet in
	// each given target before returning.
	// It will return ctx.Err() if the context is canceled.
	// It will return an error if it can't read the necessary topology records.
	WaitForAllServingTablets(ctx context.Context, targets []*query.Target) error

	// TabletConnection returns the TabletConn of the given tablet.
	TabletConnection(ctx context.Context, alias *topodata.TabletAlias, target *query.Target) (queryservice.QueryService, error)

	// RegisterStats registers the connection counts stats
	RegisterStats()

	// GetHealthyTabletStats returns only the healthy tablets.
	// The returned array is owned by the caller.
	// For TabletType_PRIMARY, this will only return at most one entry,
	// the most recent tablet of type primary.
	// This returns a copy of the data so that callers can access without
	// synchronization
	GetHealthyTabletStats(target *query.Target) []*TabletHealth

	// GetTabletHealth results the TabletHealth of the tablet that matches the given alias
	GetTabletHealth(kst KeyspaceShardTabletType, alias *topodata.TabletAlias) (*TabletHealth, error)

	// GetTabletHealthByAlias results the TabletHealth of the tablet that matches the given alias
	GetTabletHealthByAlias(alias *topodata.TabletAlias) (*TabletHealth, error)

	// Subscribe adds a listener. Used by vtgate buffer to learn about primary changes.
	Subscribe(name string) chan *TabletHealth

	// Unsubscribe removes a listener.
	Unsubscribe(c chan *TabletHealth)

	// GetLoadTabletsTrigger returns a channel that is used to inform when to load tablets.
	GetLoadTabletsTrigger() chan topo.KeyspaceShard
}

var _ HealthCheck = (*HealthCheckImpl)(nil)

// KeyFromTarget includes cell which we ignore here
// because tabletStatsCache is intended to be per-cell
func KeyFromTarget(target *query.Target) KeyspaceShardTabletType {
	return healthyKeyFromTarget(target).kst()
}

type healthyKey struct {
	keyspace   string
	shard      string
	tabletType topodata.TabletType
}

func healthyKeyFromTarget(target *query.Target) healthyKey {
	return healthyKey{keyspace: target.Keyspace, shard: target.Shard, tabletType: target.TabletType}
}

func (k healthyKey) kst() KeyspaceShardTabletType {
	return KeyspaceShardTabletType(k.keyspace + "." + k.shard + "." + topoproto.TabletTypeLString(k.tabletType))
}

// HealthCheckImpl performs health checking and stores the results.
// The goal of this object is to maintain a StreamHealth RPC
// to a lot of tablets. Tablets are added / removed by calling the
// AddTablet / RemoveTablet methods (other discovery module objects
// can for instance watch the topology and call these).
// It contains a map of tabletHealthCheck objects by Alias.
// Each tabletHealthCheck object stores the health information for one tablet.
// A checkConn goroutine is spawned for each tabletHealthCheck, which is responsible for
// keeping that tabletHealthCheck up-to-date.
// If checkConn terminates for any reason, then the corresponding tabletHealthCheck object
// is removed from the map. When a tabletHealthCheck
// gets removed from the map, its cancelFunc gets called, which ensures that the associated
// checkConn goroutine eventually terminates.
type HealthCheckImpl struct {
	// Immutable fields set at construction time.
	retryDelay         time.Duration
	healthCheckTimeout time.Duration
	ts                 *topo.Server
	cell               string
	// mu protects all the following fields.
	mu sync.Mutex
	// authoritative map of tabletHealth by alias
	healthByAlias map[tabletAliasString]*tabletHealthCheck
	// a map keyed by keyspace.shard.tabletType
	// contains a map of TabletHealth keyed by tablet alias for each tablet relevant to the keyspace.shard.tabletType
	// has to be kept in sync with healthByAlias
	healthData map[KeyspaceShardTabletType]map[tabletAliasString]*TabletHealth
	// healthy maps each healthyKey to its sorted, immutable []*TabletHealth. It is
	// read without hc.mu by GetHealthyTabletStats; writers must hold hc.mu and
	// publish a new slice through setHealthyLocked instead of mutating one.
	healthy sync.Map
	// connsWG keeps track of all launched Go routines that monitor tablet connections.
	connsWG sync.WaitGroup
	// topology watchers that inform healthcheck of tablets being added and deleted
	topoWatchers []*TopologyWatcher
	// cellAliases is a cache of cell aliases
	cellAliases map[string]string
	// mutex to protect subscribers
	subMu sync.Mutex
	// subscribers
	subscribers map[chan *TabletHealth]string
	// loadTabletsTrigger is used to immediately load information about tablets of a specific shard.
	loadTabletsTrigger chan topo.KeyspaceShard
	// options contains optional settings used to modify HealthCheckImpl
	// behavior.
	options Options
}

// NewVTGateHealthCheckFilters returns healthcheck filters for vtgate.
func NewVTGateHealthCheckFilters() (filters TabletFilters, err error) {
	if len(tabletFilters) > 0 {
		if len(KeyspacesToWatch) > 0 {
			return nil, errKeyspacesToWatchAndTabletFilters
		}

		fbs, err := NewFilterByShard(tabletFilters)
		if err != nil {
			return nil, fmt.Errorf("failed to parse tablet-filters value %q: %v", strings.Join(tabletFilters, ","), err)
		}
		filters = append(filters, fbs)
	} else if len(KeyspacesToWatch) > 0 {
		filters = append(filters, NewFilterByKeyspace(KeyspacesToWatch))
	}
	if len(tabletFilterTags) > 0 {
		filters = append(filters, NewFilterByTabletTags(tabletFilterTags))
	}
	return filters, nil
}

// NewHealthCheck creates a new HealthCheck object.
// Parameters:
// retryDelay.
//
//	The duration to wait before retrying to connect (e.g. after a failed connection
//	attempt).
//
// healthCheckTimeout.
//
//	The duration for which we consider a health check response to be 'fresh'. If we don't get
//	a health check response from a tablet for more than this duration, we consider the tablet
//	not healthy.
//
// topoServer.
//
//	The topology server that this healthcheck object can use to retrieve cell or tablet information
//
// localCell.
//
//	The localCell for this healthcheck
//
// cellsToWatch.
//
//	Is a list of cells to watch for tablets.
//
// filters.
//
//	Is an optional filter (implementing the TabletFilter interface) to apply when determining
//	what tablets we want to stream healthchecks from. If nil, no filtering is performed.
func NewHealthCheck(
	ctx context.Context, retryDelay, healthCheckTimeout time.Duration, topoServer *topo.Server, localCell, cellsToWatch string, filter TabletFilter, opts ...Option,
) *HealthCheckImpl {
	hc := &HealthCheckImpl{
		ts:                 topoServer,
		cell:               localCell,
		retryDelay:         retryDelay,
		healthCheckTimeout: healthCheckTimeout,
		healthByAlias:      make(map[tabletAliasString]*tabletHealthCheck),
		healthData:         make(map[KeyspaceShardTabletType]map[tabletAliasString]*TabletHealth),
		subscribers:        make(map[chan *TabletHealth]string),
		cellAliases:        make(map[string]string),
		loadTabletsTrigger: make(chan topo.KeyspaceShard, 1024),
		options:            withOptions(opts...),
	}

	hc.logger().Info("loading tablets for cells", slog.String("cells_to_watch", cellsToWatch))

	var topoWatchers []*TopologyWatcher
	cells := strings.Split(cellsToWatch, ",")
	if cellsToWatch == "" {
		cells = append(cells, localCell)
	}

	for _, c := range cells {
		hc.logger().Info("Setting up healthcheck for cell", slog.String("cell", c))
		if c == "" {
			continue
		}
		topoWatchers = append(topoWatchers, NewTopologyWatcher(ctx, topoServer, hc, filter, c, refreshInterval, refreshKnownTablets, opts...))
	}

	hc.topoWatchers = topoWatchers
	healthcheckOnce.Do(func() {
		servenv.HTTPHandle("/debug/gateway", hc)
	})

	// start the topo watches here
	for _, tw := range hc.topoWatchers {
		tw.Start()
	}

	return hc
}

// AddTablet adds the tablet, and starts health check.
// It does not block on making connection.
// name is an optional tag for the tablet, e.g. an alternative address.
func (hc *HealthCheckImpl) AddTablet(tablet *topodata.Tablet) {
	if !hasGRPCPort(tablet) {
		return
	}

	hc.logger().Info("Adding tablet to healthcheck",
		slog.String("tablet", topoproto.TabletAliasString(tablet.GetAlias())),
		slog.String("tablet_record", fmt.Sprintf("%v", tablet)))
	hc.mu.Lock()
	defer hc.mu.Unlock()
	if hc.healthByAlias == nil {
		// already closed.
		return
	}
	ctx, cancelFunc := context.WithCancel(context.Background())
	target := &query.Target{
		Keyspace:   tablet.Keyspace,
		Shard:      tablet.Shard,
		TabletType: tablet.Type,
	}
	thc := &tabletHealthCheck{
		ctx:        ctx,
		cancelFunc: cancelFunc,
		Tablet:     tablet,
		Target:     target,
		logger:     hc.logger(),
	}

	// add to our datastore
	key := KeyFromTarget(target)
	tabletAlias := topoproto.TabletAliasString(tablet.Alias)
	if _, ok := hc.healthByAlias[tabletAliasString(tabletAlias)]; ok {
		// We should not add a tablet that we already have
		hc.logger().Error("Program bug: tried to add existing tablet to healthcheck", slog.String("tablet", tabletAlias))
		return
	}
	hc.healthByAlias[tabletAliasString(tabletAlias)] = thc
	res := thc.SimpleCopy()
	if _, ok := hc.healthData[key]; !ok {
		hc.healthData[key] = make(map[tabletAliasString]*TabletHealth)
	}
	hc.healthData[key][tabletAliasString(tabletAlias)] = res

	hc.broadcast(res)
	hc.connsWG.Add(1)
	go thc.checkConn(hc)
}

// hasGRPCPort returns whether the tablet record has a grpc port, which is required to health check it.
func hasGRPCPort(tablet *topodata.Tablet) bool {
	return tablet.PortMap["grpc"] != 0
}

// RemoveTablet removes the tablet, and stops the health check.
// It does not block.
func (hc *HealthCheckImpl) RemoveTablet(tablet *topodata.Tablet) {
	hc.deleteTablet(tablet)
}

// ReplaceTablet removes the old tablet and adds the new tablet.
func (hc *HealthCheckImpl) ReplaceTablet(old, new *topodata.Tablet) {
	hc.RemoveTablet(old)
	hc.AddTablet(new)
}

func (hc *HealthCheckImpl) deleteTablet(tablet *topodata.Tablet) {
	hc.logger().Info("Removing tablet from healthcheck",
		slog.String("tablet", topoproto.TabletAliasString(tablet.GetAlias())),
		slog.String("tablet_record", fmt.Sprintf("%v", tablet)))
	hc.mu.Lock()
	defer hc.mu.Unlock()

	hc.deleteTabletLocked(tablet)
}

// Stale stream errors must not remove a replacement.
// Log outside hc.mu so synchronous logger callbacks can read healthcheck state.
func (hc *HealthCheckImpl) deleteTabletHealthCheck(thc *tabletHealthCheck) {
	tabletAlias := tabletAliasString(topoproto.TabletAliasString(thc.Tablet.Alias))
	hc.mu.Lock()
	if !hc.isRegisteredHealthCheckLocked(tabletAlias, thc) {
		hc.mu.Unlock()
		hc.logger().Info("Tablet has been deleted or replaced, skipping deletion", slog.String("tablet", string(tabletAlias)))
		return
	}
	hc.deleteTabletLocked(thc.Tablet)
	hc.mu.Unlock()
	hc.logger().Warn("Removed tablet from healthcheck due to health stats mismatch",
		slog.String("tablet", string(tabletAlias)),
		slog.String("tablet_record", fmt.Sprintf("%v", thc.Tablet)))
}

// deleteTabletLocked requires hc.mu to be held.
func (hc *HealthCheckImpl) deleteTabletLocked(tablet *topodata.Tablet) {
	tabletAlias := tabletAliasString(topoproto.TabletAliasString(tablet.Alias))
	defer func() {
		// We want to be sure the tablet is gone from the secondary
		// maps even if it's already gone from the authoritative map.
		// The tablet's type also may have recently changed as well,
		// so ensure that the tablet we're removing is removed from
		// any possible secondary map keys:
		// key: keyspace.shard.tabletType -> val: map[tabletAlias]tabletHealth
		for _, tabletType := range topoproto.AllTabletTypes {
			hk := healthyKey{keyspace: tablet.Keyspace, shard: tablet.Shard, tabletType: tabletType}
			key := hk.kst()
			// delete from map by keyspace.shard.tabletType
			ths, ok := hc.healthData[key]
			if !ok {
				continue
			}
			delete(ths, tabletAlias)
			// delete from healthy list
			healthy := hc.loadHealthy(hk)
			if len(healthy) > 0 {
				if tabletType == topodata.TabletType_PRIMARY {
					// If the deleted tablet was a primary,
					// and it matches what we think is the current active primary,
					// clear the healthy list for the primary.
					//
					// See the logic in `updateHealth` for more details.
					alias := tabletAliasString(topoproto.TabletAliasString(healthy[0].Tablet.Alias))
					if alias == tabletAlias {
						hc.setHealthyLocked(hk, []*TabletHealth{})
					}
				} else {
					// Simply recompute the list of healthy tablets for all other tablet types.
					hc.recomputeHealthy(hk, key)
				}
			}
		}
	}()
	// delete from authoritative map
	th, ok := hc.healthByAlias[tabletAlias]
	if !ok {
		hc.logger().Info("We have no health data for tablet, it might have been deleted already",
			slog.String("tablet", topoproto.TabletAliasString(tablet.GetAlias())),
			slog.String("tablet_record", fmt.Sprintf("%v", tablet)))
		return
	}
	// Calling this will end the context associated with th.checkConn,
	// which will call finalizeConn, which will close the connection.
	th.cancelFunc()
	delete(hc.healthByAlias, tabletAlias)
}

func (hc *HealthCheckImpl) updateHealth(thc *tabletHealthCheck, prevTarget *query.Target, trivialUpdate bool, up bool) {
	tabletAlias := tabletAliasString(topoproto.TabletAliasString(thc.Tablet.Alias))
	th := thc.SimpleCopy()

	hc.mu.Lock()
	defer hc.mu.Unlock()
	// Verify that this update came from the tabletHealthCheck currently registered for this alias.
	if !hc.isRegisteredHealthCheckLocked(tabletAlias, thc) {
		hc.logger().Info("Tablet has been deleted or replaced, skipping health update", slog.String("tablet", string(tabletAlias)))
		return
	}

	targetKey := KeyFromTarget(th.Target)
	targetChanged := prevTarget.TabletType != th.Target.TabletType || prevTarget.Keyspace != th.Target.Keyspace || prevTarget.Shard != th.Target.Shard
	var oldTargetKey KeyspaceShardTabletType
	if targetChanged {
		// Error counter has to be set here in case we get a new tablet type for the first time in a stream response
		hcErrorCounters.Add([]string{th.Target.Keyspace, th.Target.Shard, topoproto.TabletTypeLString(th.Target.TabletType)}, 0)
		// keyspace and shard are not expected to change, but just in case ...
		// move this tabletHealthCheck to the correct map
		oldTargetKey = KeyFromTarget(prevTarget)
		delete(hc.healthData[oldTargetKey], tabletAlias)
		_, ok := hc.healthData[targetKey]
		if !ok {
			hc.healthData[targetKey] = make(map[tabletAliasString]*TabletHealth)
		}

		// If the previous tablet type was primary, we need to check if the next new primary has already been assigned.
		// If no new primary has been assigned, we will trigger loading of tablets for this keyspace shard to immediately redirect traffic to the new primary.
		//
		// This is to avoid a situation where a newly primary tablet for a shard has just been started and the tableRefreshInterval has not yet passed,
		// causing an interruption where no primary is assigned to the shard.
		if prevTarget.TabletType == topodata.TabletType_PRIMARY {
			if primaries := hc.healthData[oldTargetKey]; len(primaries) == 0 {
				hc.logger().Info("We will have no health data for the next new primary tablet after demoting the tablet, so start loading tablets now", tabletIdentAttrs(th.Tablet)...)
				// We want to trigger a call to load tablets for this keyspace-shard,
				// but we want this to be non-blocking to prevent the code from deadlocking as described in https://github.com/vitessio/vitess/issues/16994.
				// If the buffer is exhausted, then we'll just receive the update when all the tablets are loaded on the ticker.
				select {
				case hc.loadTabletsTrigger <- topo.KeyspaceShard{
					Keyspace: prevTarget.Keyspace,
					Shard:    prevTarget.Shard,
				}:
				default:
				}
			}
		}
	}
	// add it to the map by target and create the map record if needed
	if _, ok := hc.healthData[targetKey]; !ok {
		hc.healthData[targetKey] = make(map[tabletAliasString]*TabletHealth)
	}
	hc.healthData[targetKey][tabletAlias] = th

	targetHealthyKey := healthyKeyFromTarget(th.Target)
	isPrimary := th.Target.TabletType == topodata.TabletType_PRIMARY
	switch {
	case isPrimary && up:
		// If we already have one up server, only replace it with a newer primary.
		healthy := hc.loadHealthy(targetHealthyKey)
		if len(healthy) > 0 && th.PrimaryTermStartTime < healthy[0].PrimaryTermStartTime {
			hc.logger().Warn("not marking healthy primary as Up because its PrimaryTermStartTime is smaller than the highest known timestamp from previous PRIMARYs",
				slog.String("tablet", topoproto.TabletAliasString(th.Tablet.Alias)),
				slog.String("keyspace", th.Target.Keyspace),
				slog.String("shard", th.Target.Shard),
				slog.String("primary_tablet", topoproto.TabletAliasString(healthy[0].Tablet.Alias)),
				slog.Time("primary_term_start_time", time.Unix(th.PrimaryTermStartTime, 0).UTC()),
				slog.Time("highest_primary_term_start_time", time.Unix(healthy[0].PrimaryTermStartTime, 0).UTC()))
		} else {
			hc.setHealthyLocked(targetHealthyKey, []*TabletHealth{th})
		}
	case isPrimary && !up:
		if healthy := hc.loadHealthy(targetHealthyKey); len(healthy) > 0 {
			// isPrimary is true here therefore we should only have 1 tablet in healthy
			alias := tabletAliasString(topoproto.TabletAliasString(healthy[0].Tablet.Alias))
			// Clear healthy list for primary if the existing tablet is down
			if alias == tabletAlias {
				hc.setHealthyLocked(targetHealthyKey, []*TabletHealth{})
			}
		}
	}

	if !trivialUpdate {
		// We re-sort the healthy tablet list whenever we get a health update for tablets we can route to.
		// Tablets from other cells for non-primary targets should not trigger a re-sort;
		// they should also be excluded from healthy list.
		if th.Target.TabletType != topodata.TabletType_PRIMARY && hc.isIncluded(th.Target.TabletType, th.Tablet.Alias) {
			hc.recomputeHealthy(targetHealthyKey, targetKey)
		}
		if targetChanged && prevTarget.TabletType != topodata.TabletType_PRIMARY && hc.isIncluded(th.Target.TabletType, th.Tablet.Alias) { // also recompute old target's healthy list
			hc.recomputeHealthy(healthyKeyFromTarget(prevTarget), oldTargetKey)
		}
	}

	isNewPrimary := isPrimary && prevTarget.TabletType != topodata.TabletType_PRIMARY
	if isNewPrimary {
		hc.logger().Error("Adding 1 to PrimaryPromoted counter",
			slog.String("keyspace", prevTarget.GetKeyspace()),
			slog.String("shard", prevTarget.GetShard()),
			slog.String("previous_tablet_type", prevTarget.GetTabletType().String()),
			slog.String("cell", prevTarget.GetCell()),
			slog.String("tablet", topoproto.TabletAliasString(th.Tablet.Alias)),
			slog.String("tablet_type", th.Target.TabletType.String()))
		hcPrimaryPromotedCounters.Add([]string{th.Target.Keyspace, th.Target.Shard}, 1)
	}

	// broadcast to subscribers
	hc.broadcast(th)
}

// recomputeHealthy recomputes the healthy tablets for the given key.
//
// This filters out tablets that might be healthy, but are not part of the current
// cell or cell alias. It also performs filtering of tablets based on replication lag,
// if configured to do so.
//
// This should not be called for primary tablets.
func (hc *HealthCheckImpl) recomputeHealthy(hk healthyKey, key KeyspaceShardTabletType) {
	all := hc.healthData[key]
	allArray := make([]*TabletHealth, 0, len(all))
	for _, s := range all {
		// Only tablets in same cell / cellAlias are included in healthy list.
		if hc.isIncluded(s.Tablet.Type, s.Tablet.Alias) {
			allArray = append(allArray, s)
		}
	}
	hc.setHealthyLocked(hk, FilterStatsByReplicationLag(allArray))
}

// loadHealthy returns the published healthy list for key. The result must not
// be modified.
func (hc *HealthCheckImpl) loadHealthy(key healthyKey) []*TabletHealth {
	v, _ := hc.healthy.Load(key)
	ths, _ := v.([]*TabletHealth)
	return ths
}

// setHealthyLocked publishes ths as the healthy list for key. ths must not be
// modified afterwards. hc.mu must be held.
func (hc *HealthCheckImpl) setHealthyLocked(key healthyKey, ths []*TabletHealth) {
	hc.healthy.Store(key, ths)
}

// Subscribe adds a listener. Used by vtgate buffer to learn about primary changes.
func (hc *HealthCheckImpl) Subscribe(subscriber string) chan *TabletHealth {
	hc.subMu.Lock()
	defer hc.subMu.Unlock()
	c := make(chan *TabletHealth, 2048)
	hc.subscribers[c] = subscriber
	return c
}

// Unsubscribe removes a listener.
func (hc *HealthCheckImpl) Unsubscribe(c chan *TabletHealth) {
	hc.subMu.Lock()
	defer hc.subMu.Unlock()
	delete(hc.subscribers, c)
}

// tabletIdentAttrs returns what topotools.TabletIdent prints for tablet, its
// alias, hostname and tags, as attributes, followed by attrs.
func tabletIdentAttrs(tablet *topodata.Tablet, attrs ...slog.Attr) []slog.Attr {
	all := make([]slog.Attr, 0, len(attrs)+3)
	all = append(all,
		slog.String("tablet", topoproto.TabletAliasString(tablet.GetAlias())),
		slog.String("hostname", tablet.GetHostname()))
	if len(tablet.GetTags()) > 0 {
		all = append(all, slog.Any("tablet_tags", maps.Clone(tablet.GetTags())))
	}
	return append(all, attrs...)
}

var printStack = sync.OnceFunc(func() {
	fmt.Printf("All Goroutines Stack Trace:\n")
	_ = pprof.Lookup("goroutine").WriteTo(os.Stdout, 1)
})

func (hc *HealthCheckImpl) broadcast(th *TabletHealth) {
	hc.subMu.Lock()
	defer hc.subMu.Unlock()
	for c, subscriber := range hc.subscribers {
		select {
		case c <- th:
		default:
			// If the channel is full, we drop the message.
			hcChannelFullCounter.Add(1)
			hc.logger().Warn("HealthCheck broadcast channel is full, dropping message",
				tabletIdentAttrs(th.Tablet, slog.String("subscriber", subscriber))...)
			// Print the stack trace only once.
			printStack()
		}
	}
}

// GetLoadTabletsTrigger returns a channel that is used to inform when to load tablets.
func (hc *HealthCheckImpl) GetLoadTabletsTrigger() chan topo.KeyspaceShard {
	return hc.loadTabletsTrigger
}

// CacheStatus returns a displayable version of the cache.
func (hc *HealthCheckImpl) CacheStatus() TabletsCacheStatusList {
	tcsMap := hc.CacheStatusMap()
	tcsl := make(TabletsCacheStatusList, 0, len(tcsMap))
	for _, tcs := range tcsMap {
		tcsl = append(tcsl, tcs)
	}
	sort.Sort(tcsl)
	return tcsl
}

// HealthyStatus returns a displayable version of the cache.
func (hc *HealthCheckImpl) HealthyStatus() TabletsCacheStatusList {
	tcsMap := hc.HealthyStatusMap()
	tcsl := make(TabletsCacheStatusList, 0, len(tcsMap))
	for _, tcs := range tcsMap {
		tcsl = append(tcsl, tcs)
	}
	sort.Sort(tcsl)
	return tcsl
}

func (hc *HealthCheckImpl) CacheStatusMap() map[string]*TabletsCacheStatus {
	tcsMap := make(map[string]*TabletsCacheStatus)
	hc.mu.Lock()
	defer hc.mu.Unlock()
	for _, ths := range hc.healthData {
		for _, th := range ths {
			tabletHealthToTabletCacheStatus(th, tcsMap)
		}
	}
	return tcsMap
}

func (hc *HealthCheckImpl) HealthyStatusMap() map[string]*TabletsCacheStatus {
	tcsMap := make(map[string]*TabletsCacheStatus)
	hc.healthy.Range(func(_, v any) bool {
		for _, th := range v.([]*TabletHealth) {
			tabletHealthToTabletCacheStatus(th, tcsMap)
		}
		return true
	})
	return tcsMap
}

func tabletHealthToTabletCacheStatus(th *TabletHealth, tcsMap map[string]*TabletsCacheStatus) {
	key := fmt.Sprintf("%v.%v.%v.%v", th.Tablet.Alias.Cell, th.Target.Keyspace, th.Target.Shard, th.Target.TabletType.String())
	var tcs *TabletsCacheStatus
	var ok bool
	if tcs, ok = tcsMap[key]; !ok {
		tcs = &TabletsCacheStatus{
			Cell:   th.Tablet.Alias.Cell,
			Target: th.Target,
		}
		tcsMap[key] = tcs
	}
	tcs.TabletsStats = append(tcs.TabletsStats, th)
}

// Close stops the healthcheck.
func (hc *HealthCheckImpl) Close() error {
	hc.mu.Lock()
	for _, th := range hc.healthByAlias {
		th.cancelFunc()
	}
	hc.healthByAlias = nil
	hc.healthData = nil
	hc.mu.Unlock()

	// Stop waits for the watcher goroutine, which may need hc.mu to finish a callback,
	// so it must not be called with hc.mu held. healthByAlias is nil by now, so such a
	// callback does nothing.
	for _, tw := range hc.topoWatchers {
		tw.Stop()
	}

	hc.mu.Lock()
	for s := range hc.subscribers {
		close(s)
	}
	hc.subscribers = nil
	// Release the lock early or a pending checkHealthCheckTimeout
	// cannot get a read lock on it.
	hc.mu.Unlock()

	// Wait for the checkHealthCheckTimeout Go routine and each Go
	// routine per tablet.
	hc.connsWG.Wait()

	return nil
}

// GetHealthyTabletStats returns only the healthy tablets.
// The returned array is owned by the caller.
// For TabletType_PRIMARY, this will only return at most one entry,
// the most recent tablet of type primary.
// This returns a copy of the data so that callers can access without
// synchronization
func (hc *HealthCheckImpl) GetHealthyTabletStats(target *query.Target) []*TabletHealth {
	ths := hc.loadHealthy(healthyKeyFromTarget(target))
	result := make([]*TabletHealth, 0, len(ths))
	return append(result, ths...)
}

// GetTabletStats returns all tablets for the given target.
// The returned array is owned by the caller.
// For TabletType_PRIMARY, this will only return at most one entry,
// the most recent tablet of type primary.
func (hc *HealthCheckImpl) GetTabletStats(target *query.Target) []*TabletHealth {
	key := KeyFromTarget(target)
	hc.mu.Lock()
	defer hc.mu.Unlock()
	ths := hc.healthData[key]
	result := make([]*TabletHealth, 0, len(ths))
	for _, th := range ths {
		result = append(result, th)
	}
	return result
}

// WaitForTablets waits for at least one tablet in the given
// keyspace / shard / tablet type before returning. The tablets do not
// have to be healthy.  It will return ctx.Err() if the context is canceled.
func (hc *HealthCheckImpl) WaitForTablets(ctx context.Context, keyspace, shard string, tabletType topodata.TabletType) error {
	targets := []*query.Target{
		{
			Keyspace:   keyspace,
			Shard:      shard,
			TabletType: tabletType,
		},
	}
	return hc.waitForTablets(ctx, targets, false)
}

// WaitForAllServingTablets waits for at least one healthy serving tablet in
// each given target before returning.
// It will return ctx.Err() if the context is canceled.
// It will return an error if it can't read the necessary topology records.
func (hc *HealthCheckImpl) WaitForAllServingTablets(ctx context.Context, targets []*query.Target) error {
	return hc.waitForTablets(ctx, targets, true)
}

// waitForTablets is the internal method that polls for tablets.
func (hc *HealthCheckImpl) waitForTablets(ctx context.Context, targets []*query.Target, requireServing bool) error {
	for {
		// We nil targets as we find them.
		allPresent := true
		for i, target := range targets {
			if target == nil {
				continue
			}

			var tabletHealths []*TabletHealth
			if requireServing {
				tabletHealths = hc.GetHealthyTabletStats(target)
			} else {
				tabletHealths = hc.GetTabletStats(target)
			}
			if len(tabletHealths) == 0 {
				allPresent = false
			} else {
				targets[i] = nil
			}
		}

		if allPresent {
			// we found everything we needed
			return nil
		}

		// Unblock after the sleep or when the context has expired.
		timer := time.NewTimer(waitAvailableTabletInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			for _, target := range targets {
				if target != nil {
					hc.logger().Info("couldn't find tablets for target",
						slog.String("keyspace", target.GetKeyspace()),
						slog.String("shard", target.GetShard()),
						slog.String("tablet_type", target.GetTabletType().String()),
						slog.String("cell", target.GetCell()))
				}
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// GetTabletHealthByAlias results the TabletHealth of the tablet that matches the given alias
func (hc *HealthCheckImpl) GetTabletHealthByAlias(alias *topodata.TabletAlias) (*TabletHealth, error) {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	if hd, ok := hc.healthByAlias[tabletAliasString(topoproto.TabletAliasString(alias))]; ok {
		return hd.SimpleCopy(), nil
	}
	return nil, fmt.Errorf("could not find tablet: %s", alias.String())
}

// GetTabletHealth results the TabletHealth of the tablet that matches the given alias and KeyspaceShardTabletType
// The data is retrieved from the healthData map.
func (hc *HealthCheckImpl) GetTabletHealth(kst KeyspaceShardTabletType, alias *topodata.TabletAlias) (*TabletHealth, error) {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	if hd, ok := hc.healthData[kst]; ok {
		if th, ok := hd[tabletAliasString(topoproto.TabletAliasString(alias))]; ok {
			return th, nil
		}
	}
	return nil, fmt.Errorf("could not find tablet: %s", alias.String())
}

// isRegisteredHealthCheckLocked reports whether thc is the current healthcheck for tabletAlias.
// hc.mu must be locked before calling it.
func (hc *HealthCheckImpl) isRegisteredHealthCheckLocked(tabletAlias tabletAliasString, thc *tabletHealthCheck) bool {
	registered, ok := hc.healthByAlias[tabletAlias]
	return ok && registered == thc
}

// registeredHealthCheck returns the tabletHealthCheck currently registered
// for the given alias, or nil if there is none.
func (hc *HealthCheckImpl) registeredHealthCheck(alias *topodata.TabletAlias) *tabletHealthCheck {
	key := tabletAliasString(topoproto.TabletAliasString(alias))
	hc.mu.Lock()
	defer hc.mu.Unlock()
	return hc.healthByAlias[key]
}

// TabletConnection returns the Connection to a given tablet.
func (hc *HealthCheckImpl) TabletConnection(ctx context.Context, alias *topodata.TabletAlias, target *query.Target) (queryservice.QueryService, error) {
	thc := hc.registeredHealthCheck(alias)
	if thc == nil {
		return nil, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "tablet: %v is either down or nonexistent", alias)
	}
	conn := thc.currentConnection()
	if conn == nil {
		return nil, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "tablet: %v is either down or nonexistent (no health check connection)", alias)
	}
	return conn, nil
}

// getAliasByCell should only be called while holding hc.mu
func (hc *HealthCheckImpl) getAliasByCell(cell string) string {
	if alias, ok := hc.cellAliases[cell]; ok {
		return alias
	}

	alias := topo.GetAliasByCell(context.Background(), hc.ts, cell)
	// Currently cell aliases have to be non-overlapping.
	// If that changes, this will need to change to account for overlaps.
	hc.cellAliases[cell] = alias

	return alias
}

func (hc *HealthCheckImpl) isIncluded(tabletType topodata.TabletType, tabletAlias *topodata.TabletAlias) bool {
	if tabletType == topodata.TabletType_PRIMARY {
		return true
	}
	if tabletAlias.Cell == hc.cell {
		return true
	}
	if hc.getAliasByCell(tabletAlias.Cell) == hc.getAliasByCell(hc.cell) {
		return true
	}
	return false
}

// topologyWatcherMaxRefreshLag returns the maximum lag since the watched
// cells were refreshed from the topo server
func (hc *HealthCheckImpl) topologyWatcherMaxRefreshLag() time.Duration {
	var lag time.Duration
	for _, tw := range hc.topoWatchers {
		cellLag := tw.RefreshLag()
		if cellLag > lag {
			lag = cellLag
		}
	}
	return lag
}

// topologyWatcherChecksum returns a checksum of the topology watcher state
func (hc *HealthCheckImpl) topologyWatcherChecksum() int64 {
	var checksum int64
	for _, tw := range hc.topoWatchers {
		checksum = checksum ^ int64(tw.TopoChecksum())
	}
	return checksum
}

// RegisterStats registers the connection counts stats
func (hc *HealthCheckImpl) RegisterStats() {
	stats.NewGaugeDurationFunc(
		"TopologyWatcherMaxRefreshLag",
		"maximum time since the topology watcher refreshed a cell",
		hc.topologyWatcherMaxRefreshLag,
	)

	stats.NewGaugeFunc(
		"TopologyWatcherChecksum",
		"crc32 checksum of the topology watcher state",
		hc.topologyWatcherChecksum,
	)

	stats.NewGaugesFuncWithMultiLabels(
		"HealthcheckConnections",
		"the number of healthcheck connections registered",
		[]string{"Keyspace", "ShardName", "TabletType"},
		hc.servingConnStats)

	stats.NewGaugeFunc(
		"HealthcheckChecksum",
		"crc32 checksum of the current healthcheck state",
		hc.stateChecksum)
}

// ServeHTTP is part of the http.Handler interface. It renders the current state of the discovery gateway tablet cache into json.
func (hc *HealthCheckImpl) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	status := hc.CacheStatus()
	b, err := json.MarshalIndent(status, "", " ")
	if err != nil {
		// Error logged
		if _, err := w.Write([]byte(err.Error())); err != nil {
			hc.logger().Error("write to buffer error failed", slog.Any("error", err))
		}

		return
	}

	buf := bytes.NewBuffer(nil)
	json.HTMLEscape(buf, b)

	// Error logged
	if _, err := w.Write(buf.Bytes()); err != nil {
		hc.logger().Error("write to buffer bytes failed", slog.Any("error", err))
	}
}

// servingConnStats returns the number of serving tablets per keyspace/shard/tablet type.
func (hc *HealthCheckImpl) servingConnStats() map[string]int64 {
	res := make(map[string]int64)
	hc.mu.Lock()
	defer hc.mu.Unlock()
	for key, ths := range hc.healthData {
		for _, th := range ths {
			if th.Serving && th.LastError == nil {
				res[string(key)]++
			}
		}
	}
	return res
}

// stateChecksum returns a crc32 checksum of the healthcheck state
func (hc *HealthCheckImpl) stateChecksum() int64 {
	// CacheStatus is sorted so this should be stable across vtgates
	cacheStatus := hc.CacheStatus()
	var buf bytes.Buffer
	for _, st := range cacheStatus {
		fmt.Fprintf(&buf,
			"%v%v%v%v\n",
			st.Cell,
			st.Target.Keyspace,
			st.Target.Shard,
			st.Target.TabletType.String(),
		)
		sort.Sort(st.TabletsStats)
		for _, ts := range st.TabletsStats {
			fmt.Fprintf(&buf, "%v%v\n", ts.Serving, ts.PrimaryTermStartTime)
		}
	}

	return int64(crc32.ChecksumIEEE(buf.Bytes()))
}

// logger returns the logutil.Logger used by the healthcheck.
func (hc *HealthCheckImpl) logger() logutil.Logger {
	return hc.options.logger
}

// TabletToMapKey creates a key to the map from tablet's host and ports.
// It should only be used in discovery and related module.
func TabletToMapKey(tablet *topodata.Tablet) string {
	parts := make([]string, 0, 1)
	for name, port := range tablet.PortMap {
		parts = append(parts, netutil.JoinHostPort(name, port))
	}
	sort.Strings(parts)
	parts = append([]string{tablet.Hostname}, parts...)
	return strings.Join(parts, ",")
}
