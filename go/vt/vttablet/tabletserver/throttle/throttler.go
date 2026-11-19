/*
Copyright 2023 The Vitess Authors.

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

// This codebase originates from https://github.com/github/freno, See https://github.com/github/freno/blob/master/LICENSE
/*
	MIT License

	Copyright (c) 2017 GitHub

	Permission is hereby granted, free of charge, to any person obtaining a copy
	of this software and associated documentation files (the "Software"), to deal
	in the Software without restriction, including without limitation the rights
	to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
	copies of the Software, and to permit persons to whom the Software is
	furnished to do so, subject to the following conditions:

	The above copyright notice and this permission notice shall be included in all
	copies or substantial portions of the Software.

	THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
	IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
	FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
	AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
	LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
	OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
	SOFTWARE.
*/

package throttle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/patrickmn/go-cache"
	"github.com/spf13/pflag"

	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/stats"

	"vitess.io/vitess/go/textutil"
	"vitess.io/vitess/go/timer"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/connpool"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/heartbeat"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/config"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const (
	leaderCheckInterval      = 5 * time.Second
	activeCollectInterval    = 250 * time.Millisecond // PRIMARY polls replicas
	dormantCollectInterval   = 5 * time.Second        // PRIMARY polls replicas when dormant (no recent checks)
	inventoryRefreshInterval = 10 * time.Second       // Refreshing tablet inventory
	// dormantInventoryRefreshInterval paces the inventory refresh while the throttler is dormant (no recent checks).
	// Nobody reads the aggregates then, so the topo reads that feed them slow down with the probes; the first
	// check after a quiet period forces a refresh (see Operate). Only checks that request heartbeats end
	// dormancy, so a check that skips them (CheckThrottler without --request-heartbeats, /throttler/check?s=true,
	// the "vitess" app) may read a shard inventory up to this old on a dormant primary. Operate evaluates the
	// pace on inventoryRefreshInterval ticks with half a tick of slack, so the pace holds at this interval.
	dormantInventoryRefreshInterval = time.Minute
	metricsAggregateInterval        = 125 * time.Millisecond
	throttledAppsSnapshotInterval   = 5 * time.Second
	recentCheckRateLimiterInterval  = 1 * time.Second // Ticker assisting in determining when the throttler was last checked
	// cachedPrimaryTTL is how long a non-primary reuses the primary tablet record it stimulates, before reading it
	// from the topo again. A primary restarted on another host or port fails the check, which drops the record at
	// once. A demoted primary still answers it, so after a reparent this bounds how long the tablet keeps
	// stimulating the old primary.
	cachedPrimaryTTL = 15 * time.Second
	// queryThrottlerHeartbeatLeaseInterval is how often the dedicated query throttler renews the heartbeat lease:
	// half of the shortest lease, as for the tablets that the primary does not probe.
	queryThrottlerHeartbeatLeaseInterval = heartbeat.MinimalOnDemandDuration / 2
	// queryThrottlerLeaderCheckInterval is how often the dedicated query throttler checks whether its tablet is the
	// primary. A promoted tablet's throttler is already open, so it learns of the promotion from this check alone, and
	// only then renews the heartbeat lease. With the default heartbeat flags, the primary writes heartbeats only while a
	// throttler renews the lease, so until then the lag that every tablet in the shard reads can keep growing.
	queryThrottlerLeaderCheckInterval = time.Second

	aggregatedMetricsExpiration = 5 * time.Second
	recentAppsExpiration        = time.Hour

	dormantPeriod              = time.Minute // How long since last check to be considered dormant
	DefaultAppThrottleDuration = time.Hour
	DefaultThrottleRatio       = 1.0

	defaultReplicationLagQuery = "select unix_timestamp(now(6))-max(ts/1000000000) as replication_lag from %s.heartbeat"

	inventoryPrefix       = "inventory/"
	throttlerConfigPrefix = "config/"
)

var throttleTabletTypes = "replica"

const (
	// lagThrottlerMetricsPrefix prefixes the lag throttler's metrics.
	lagThrottlerMetricsPrefix = "Throttler"
	// queryThrottlerMetricsPrefix prefixes the dedicated query throttler's metrics, so its
	// probes and checks don't mix into the lag throttler's.
	queryThrottlerMetricsPrefix = "QueryThrottlerDedicated"
)

var (
	statsThrottlerHeartbeatRequests    = stats.NewCounter(lagThrottlerMetricsPrefix+"HeartbeatRequests", "heartbeat requests")
	statsThrottlerProbeRecentlyChecked = stats.NewCounter(lagThrottlerMetricsPrefix+"ProbeRecentlyChecked", "probe recently checked")
	statsThrottlerInventoryRefreshes   = stats.NewCounter(lagThrottlerMetricsPrefix+"InventoryRefreshes", "tablet inventory refreshes (topo reads)")

	// stimulationErrorLogger logs failed stimulations of the primary at most once a minute: a tablet that the primary
	// does not probe stimulates it every few seconds, including while the primary is unreachable.
	stimulationErrorLogger = logutil.NewThrottledLogger("ThrottlerStimulation", time.Minute)
)

func init() {
	servenv.OnParseFor("vtcombo", registerThrottlerFlags)
	servenv.OnParseFor("vttablet", registerThrottlerFlags)
}

func registerThrottlerFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &throttleTabletTypes, "throttle-tablet-types", throttleTabletTypes, "Comma separated VTTablet types to be considered by the throttler. default: 'replica'. example: 'replica,rdonly'. 'replica' always implicitly included")
}

var ErrThrottlerNotOpen = errors.New("throttler not open")

// throttlerTopoService represents the functionality we expect from a TopoServer, abstracted so that
// it can be mocked in unit tests
type throttlerTopoService interface {
	GetTablet(ctx context.Context, alias *topodatapb.TabletAlias) (*topo.TabletInfo, error)
	GetShard(ctx context.Context, keyspace, shard string) (*topo.ShardInfo, error)
	GetTabletsByShard(ctx context.Context, keyspace, shard string) ([]*topo.TabletInfo, error)
	GetSrvKeyspace(ctx context.Context, cell, keyspace string) (*topodatapb.SrvKeyspace, error)
}

// Throttler is the main entity in the throttling mechanism. This service runs, probes, collects data,
// aggregates, reads inventory, provides information, etc.
type Throttler struct {
	keyspace      string
	shard         string
	tabletAlias   *topodatapb.TabletAlias
	throttlerType ThrottlerType
	configLoader  configLoader
	tabletInfo    atomic.Pointer[topo.TabletInfo]

	check     *ThrottlerCheck
	isEnabled atomic.Bool
	isLeader  atomic.Bool
	isOpen    atomic.Bool

	leaderCheckInterval             time.Duration
	activeCollectInterval           time.Duration
	dormantCollectInterval          time.Duration
	inventoryRefreshInterval        time.Duration
	dormantInventoryRefreshInterval time.Duration
	metricsAggregateInterval        time.Duration
	throttledAppsSnapshotInterval   time.Duration
	dormantPeriod                   time.Duration

	// inventoryRefreshes counts the inventory refreshes that read the topo (leader only); tests use it to observe the pacing.
	inventoryRefreshes atomic.Int64

	configSettings   *config.ConfigurationSettings
	env              tabletenv.Env
	pool             *connpool.Pool
	tabletTypeFunc   func() topodatapb.TabletType
	ts               throttlerTopoService
	srvTopoServer    srvtopo.Server
	heartbeatWriter  heartbeat.HeartbeatWriter
	overrideTmClient tmclient.TabletManagerClient

	// recentCheckRateLimiter is nil until the first Operate. Enable marks the throttler enabled before Operate
	// creates it, so a check can run while it is nil.
	recentCheckRateLimiter atomic.Pointer[timer.RateLimiter]
	// operateDone is closed once the last Operate started has exited. Disable doesn't wait for Operate to exit, so a
	// Disable and an Enable in quick succession start an Operate while the previous one still runs. The new one waits
	// for this before it starts its loop: the loops share the throttler's channels and inventory, and the previous
	// one's cleanup clears inventory.TabletMetrics, a plain map, which the new one writes to.
	operateDone            atomic.Pointer[chan struct{}]
	recentCheckDormantDiff int64
	recentCheckDiff        int64

	// cachedPrimary is the primary tablet that this non-primary stimulates, and stimulating is true while a
	// stimulation is in flight.
	cachedPrimary atomic.Pointer[cachedPrimaryTablet]
	stimulating   atomic.Bool

	throttleTabletTypesMap map[topodatapb.TabletType]bool

	throttleMetricChan  chan base.ThrottleMetrics // one tablet's metrics per message, kept or dropped together
	clusterProbesChan   chan *base.ClusterProbes
	throttlerConfigChan chan throttlerConfigChange
	serialFuncChan      chan func() // Used by unit tests to inject non-racy behavior

	inventory *base.Inventory

	customMetricsQuery     atomic.Value
	MetricsThreshold       atomic.Uint64
	metricShardPercentiles atomic.Pointer[map[string]float64]

	metricThresholds  *cache.Cache
	aggregatedMetrics *cache.Cache
	throttledApps     *cache.Cache
	recentApps        *cache.Cache
	metricsHealth     *cache.Cache
	appCheckedMetrics *cache.Cache

	initMutex           sync.Mutex
	enableMutex         sync.Mutex
	cancelOpenContext   context.CancelFunc
	cancelEnableContext context.CancelFunc
	throttledAppsMutex  sync.Mutex

	readSelfThrottleMetrics func(context.Context, tmclient.TabletManagerClient) base.ThrottleMetrics // overwritten by unit test
}

// ThrottlerStatus published some status values from the throttler
type ThrottlerStatus struct {
	Keyspace string
	Shard    string

	IsLeader        bool
	IsOpen          bool
	IsEnabled       bool
	IsDormant       bool
	RecentlyChecked bool

	Query                   string
	CustomQuery             string
	Threshold               float64
	MetricNameUsedAsDefault string

	AggregatedMetrics map[string]base.MetricResult
	MetricsThresholds map[string]float64
	MetricsHealth     base.MetricHealthMap

	MetricShardPercentiles map[string]float64
	ThrottledApps          []base.AppThrottle
	AppCheckedMetrics      map[string]string
	RecentApps             map[string](*base.RecentApp)
}

// NewThrottler creates a Throttler
func NewThrottler(env tabletenv.Env, srvTopoServer srvtopo.Server, ts *topo.Server, tabletAlias *topodatapb.TabletAlias, heartbeatWriter heartbeat.HeartbeatWriter, tabletTypeFunc func() topodatapb.TabletType, throttlerType ThrottlerType) *Throttler {
	var poolName string
	var cfgLoader configLoader
	switch throttlerType {
	case QueryTabletThrottler:
		poolName = "QueryThrottlerPool"
		cfgLoader = &queryConfigLoader{}
	default:
		poolName = "ThrottlerPool"
		cfgLoader = &defaultConfigLoader{}
	}

	throttler := &Throttler{
		tabletAlias:     tabletAlias,
		throttlerType:   throttlerType,
		configLoader:    cfgLoader,
		env:             env,
		tabletTypeFunc:  tabletTypeFunc,
		srvTopoServer:   srvTopoServer,
		ts:              ts,
		heartbeatWriter: heartbeatWriter,
		pool: connpool.NewPool(env, poolName, tabletenv.ConnPoolConfig{
			Size:        2,
			IdleTimeout: env.Config().OltpReadPool.IdleTimeout,
		}),
	}

	throttler.throttleMetricChan = make(chan base.ThrottleMetrics)
	throttler.clusterProbesChan = make(chan *base.ClusterProbes)
	throttler.throttlerConfigChan = make(chan throttlerConfigChange)
	throttler.serialFuncChan = make(chan func())
	throttler.inventory = base.NewInventory()

	throttler.throttledApps = cache.New(cache.NoExpiration, 0)
	throttler.metricThresholds = cache.New(cache.NoExpiration, 0)
	throttler.aggregatedMetrics = cache.New(aggregatedMetricsExpiration, 0)
	throttler.recentApps = cache.New(recentAppsExpiration, recentAppsExpiration)
	throttler.metricsHealth = cache.New(cache.NoExpiration, 0)
	throttler.appCheckedMetrics = cache.New(cache.NoExpiration, 0)

	throttler.initThrottleTabletTypes()
	throttler.check = NewThrottlerCheck(throttler)

	throttler.leaderCheckInterval = leaderCheckInterval
	if throttlerType == QueryTabletThrottler {
		throttler.leaderCheckInterval = queryThrottlerLeaderCheckInterval
	}
	throttler.activeCollectInterval = activeCollectInterval
	throttler.dormantCollectInterval = dormantCollectInterval
	throttler.inventoryRefreshInterval = inventoryRefreshInterval
	throttler.dormantInventoryRefreshInterval = dormantInventoryRefreshInterval
	throttler.metricsAggregateInterval = metricsAggregateInterval
	throttler.throttledAppsSnapshotInterval = throttledAppsSnapshotInterval
	throttler.dormantPeriod = dormantPeriod
	throttler.recentCheckDormantDiff = int64(throttler.dormantPeriod / recentCheckRateLimiterInterval)
	throttler.recentCheckDiff = max(int64(1*time.Second/recentCheckRateLimiterInterval), 1)

	throttler.StoreMetricsThreshold(base.RegisteredSelfMetrics[base.LagMetricName].DefaultThreshold())
	throttler.readSelfThrottleMetrics = func(ctx context.Context, tmClient tmclient.TabletManagerClient) base.ThrottleMetrics {
		return throttler.readSelfThrottleMetricsInternal(ctx, tmClient)
	}
	return throttler
}

// tabletAliasString returns tablet alias as string
func (throttler *Throttler) tabletAliasString() string {
	if throttler.tabletAlias == nil {
		return ""
	}
	return topoproto.TabletAliasString(throttler.tabletAlias)
}

func (throttler *Throttler) StoreMetricsThreshold(threshold float64) {
	throttler.MetricsThreshold.Store(math.Float64bits(threshold))
}

// initThrottleTabletTypes reads the user supplied throttle-tablet-types and sets these
// for the duration of this tablet's lifetime
func (throttler *Throttler) initThrottleTabletTypes() {
	throttler.throttleTabletTypesMap = make(map[topodatapb.TabletType]bool)

	tokens := textutil.SplitDelimitedList(throttleTabletTypes)
	for _, token := range tokens {
		token = strings.ToUpper(token)
		if value, ok := topodatapb.TabletType_value[token]; ok {
			throttler.throttleTabletTypesMap[topodatapb.TabletType(value)] = true
		}
	}
	// always on:
	throttler.throttleTabletTypesMap[topodatapb.TabletType_REPLICA] = true
}

// cachedPrimaryTablet is a primary tablet record and the time it was read from the topo.
type cachedPrimaryTablet struct {
	tablet *topodatapb.Tablet
	readAt time.Time
}

// primaryStimulationInterval returns how often this tablet, while it is being checked, stimulates the primary to renew
// its on-demand heartbeat lease. The primary renews the lease by itself for the tablet types it probes, so for those
// an occasional stimulation, once per dormantPeriod, is enough. It does not probe other types, RDONLY by default, so
// a tablet of such a type stimulates it every half of the shortest lease, or else its heartbeats, and therefore its
// lag, go stale. The lease and whether heartbeats always run are set by the primary's flags, not this tablet's, so
// the interval does not depend on them. Whether the primary probes this tablet's type is also the primary's
// decision: --throttle-tablet-types must be the same on the primary and on this tablet.
func (throttler *Throttler) primaryStimulationInterval() time.Duration {
	tabletType := throttler.tabletTypeFunc()
	if tabletType == topodatapb.TabletType_PRIMARY || throttler.throttleTabletTypesMap[tabletType] {
		return throttler.dormantPeriod
	}
	return heartbeat.MinimalOnDemandDuration / 2
}

// InitDBConfig initializes keyspace and shard
func (throttler *Throttler) InitDBConfig(keyspace, shard string) {
	throttler.keyspace = keyspace
	throttler.shard = shard
}

// getConfigLoader returns the configLoader, defaulting to defaultConfigLoader if not set.
func (throttler *Throttler) getConfigLoader() configLoader {
	if throttler.configLoader != nil {
		return throttler.configLoader
	}
	return &defaultConfigLoader{}
}

func (throttler *Throttler) GetMetricsQuery() string {
	if customQuery := throttler.GetCustomMetricsQuery(); customQuery != "" {
		return customQuery
	}
	lagSelfMetric, ok := base.RegisteredSelfMetrics[base.LagMetricName].(*base.LagSelfMetric)
	if !ok {
		return ""
	}
	return lagSelfMetric.GetQuery()
}

func (throttler *Throttler) GetCustomMetricsQuery() string {
	val := throttler.customMetricsQuery.Load()
	if val == nil {
		return ""
	}
	return val.(string)
}

func (throttler *Throttler) GetMetricsThreshold() float64 {
	return math.Float64frombits(throttler.MetricsThreshold.Load())
}

// initThrottler initializes config
func (throttler *Throttler) initConfig() {
	log.Info("Throttler: initializing config")

	throttler.configSettings = &config.ConfigurationSettings{
		MySQLStore: config.MySQLConfigurationSettings{
			IgnoreTabletRPCErrors: true,
		},
	}
}

// readThrottlerConfig proactively reads the throttler's config from SrvKeyspace in local topo
func (throttler *Throttler) readThrottlerConfig(ctx context.Context) (*topodatapb.ThrottlerConfig, error) {
	// since we're reading from topo, let's seize this opportunity to read table info as well
	if throttler.tabletInfo.Load() == nil {
		if ti, err := throttler.ts.GetTablet(ctx, throttler.tabletAlias); err == nil {
			throttler.tabletInfo.Store(ti)
		} else {
			log.Error("Throttler: error reading tablet info",
				slog.String("tablet", topoproto.TabletAliasString(throttler.tabletAlias)),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)
		}
	}

	srvks, err := throttler.ts.GetSrvKeyspace(ctx, throttler.tabletAlias.Cell, throttler.keyspace)
	if err != nil {
		return nil, err
	}
	return throttler.normalizeThrottlerConfig(throttler.getConfigLoader().loadConfig(srvks)), nil
}

// normalizeThrottlerConfig normalizes missing throttler config information, as needed.
func (throttler *Throttler) normalizeThrottlerConfig(throttlerConfig *topodatapb.ThrottlerConfig) *topodatapb.ThrottlerConfig {
	if throttlerConfig == nil {
		throttlerConfig = &topodatapb.ThrottlerConfig{}
	}
	if throttlerConfig.ThrottledApps == nil {
		throttlerConfig.ThrottledApps = make(map[string]*topodatapb.ThrottledAppRule)
	}
	if throttlerConfig.AppCheckedMetrics == nil {
		throttlerConfig.AppCheckedMetrics = make(map[string]*topodatapb.ThrottlerConfig_MetricNames)
	}
	if throttlerConfig.MetricThresholds == nil {
		throttlerConfig.MetricThresholds = make(map[string]float64)
	}
	if throttlerConfig.CustomQuery == "" {
		// no custom query; we check replication lag
		if throttlerConfig.Threshold == 0 {
			throttlerConfig.Threshold = base.RegisteredSelfMetrics[base.LagMetricName].DefaultThreshold()
		}
	}
	return throttlerConfig
}

// throttlerConfigChange is a config change that the SrvKeyspace listener of an enabled throttler passes on to the
// Operate loop. ctx is the context of the Open that started the listener.
type throttlerConfigChange struct {
	ctx    context.Context
	config *topodatapb.ThrottlerConfig
}

// WatchSrvKeyspaceCallback applies a SrvKeyspace change. ctx is the context of the Open that started the listener,
// which Close cancels. Once it is cancelled, the callback returns false without applying the change, and the Operate
// loop doesn't apply a change that the callback passed on to it.
func (throttler *Throttler) WatchSrvKeyspaceCallback(ctx context.Context, srvks *topodatapb.SrvKeyspace, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if err != nil {
		if !topo.IsErrType(err, topo.Interrupted) && !errors.Is(err, context.Canceled) {
			log.Error("WatchSrvKeyspaceCallback error",
				slog.String("keyspace", throttler.keyspace),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)
		}
		return true
	}
	throttlerConfig := throttler.normalizeThrottlerConfig(throttler.getConfigLoader().loadConfig(srvks))

	if throttler.IsEnabled() {
		// Throttler is enabled and we should apply the config change
		// through Operate() or else we get into race conditions.
		go func() {
			select {
			case throttler.throttlerConfigChan <- throttlerConfigChange{ctx: ctx, config: throttlerConfig}:
			case <-ctx.Done():
				// The throttler was closed. Only the Operate loop of a later Enable could receive the change, and
				// it wouldn't apply it.
			}
		}()
	} else {
		// Throttler is not enabled, we should apply directly.
		return throttler.applyListenerThrottlerConfig(ctx, throttlerConfig)
	}

	return true
}

// applyListenerThrottlerConfig applies a config change that the SrvKeyspace listener of an Open received, unless
// Close cancelled ctx, the context of that Open. It returns false if it didn't apply the change. It checks ctx under
// initMutex, under which Close cancels it, so that a closed throttler doesn't apply the change, and the next Open
// applies the config after it.
func (throttler *Throttler) applyListenerThrottlerConfig(ctx context.Context, throttlerConfig *topodatapb.ThrottlerConfig) bool {
	throttler.initMutex.Lock()
	defer throttler.initMutex.Unlock()
	if ctx.Err() != nil {
		return false
	}
	throttler.applyThrottlerConfig(ctx, throttlerConfig)
	return true
}

// applyInventoryThresholds derives the inventory default threshold of every metric, including the legacy
// single threshold and custom query, and converges them with the throttler config. It runs on every inventory
// refresh and whenever a config is applied, so a threshold change takes effect at once rather than at the next
// refresh, which a dormant throttler paces at dormantInventoryRefreshInterval.
func (throttler *Throttler) applyInventoryThresholds() {
	metricNameUsedAsDefault := throttler.metricNameUsedAsDefault()
	metricsThreshold := throttler.GetMetricsThreshold()
	for metricName, selfMetric := range base.RegisteredSelfMetrics {
		threshold := selfMetric.DefaultThreshold()
		if (metricName == metricNameUsedAsDefault || metricName == base.DefaultMetricName) && metricsThreshold != 0 {
			// backwards compatibility to v20:
			threshold = metricsThreshold
		}
		throttler.metricThresholds.Set(inventoryPrefix+metricName.String(), threshold, cache.DefaultExpiration)
	}
	throttler.convergeMetricThresholds()
}

// convergeMetricThresholds looks at metric thresholds as defined by:
//   - inventory (also includes changes to throttler.MetricsThreshold). This always includes all known metrics
//     ie lag, threads_running, etc...
//   - throttler config. This can be a list of zero or more entries. These metrics override the inventory.
func (throttler *Throttler) convergeMetricThresholds() {
	for _, metricName := range base.KnownMetricNames {
		if val, ok := throttler.metricThresholds.Get(throttlerConfigPrefix + metricName.String()); ok {
			// Value supplied by throttler config takes precedence
			throttler.metricThresholds.Set(metricName.String(), val, cache.DefaultExpiration)
			continue
		}
		// metric not indicated in the throttler config, therefore we should use the default threshold for that metric
		if val, ok := throttler.metricThresholds.Get(inventoryPrefix + metricName.String()); ok {
			throttler.metricThresholds.Set(metricName.String(), val, cache.DefaultExpiration)
		}
	}
}

// applyThrottlerConfig receives a Throttlerconfig as read from SrvKeyspace, and applies the configuration.
// This may cause the throttler to be enabled/disabled, and of course it affects the throttling query/threshold.
// Note: you should be holding the initMutex when calling this function.
func (throttler *Throttler) applyThrottlerConfig(ctx context.Context, throttlerConfig *topodatapb.ThrottlerConfig) {
	log.Info("Throttler: applying topo config", slog.String("throttler_config", fmt.Sprintf("%+v", throttlerConfig)))
	throttler.customMetricsQuery.Store(throttlerConfig.CustomQuery)
	metricShardPercentiles := maps.Clone(throttlerConfig.MetricShardPercentiles)
	throttler.metricShardPercentiles.Store(&metricShardPercentiles)
	if throttlerConfig.Threshold > 0 || throttlerConfig.CustomQuery != "" {
		// We do not allow Threshold=0, unless there is a custom query.
		// Without a custom query, the theshold applies to replication lag,
		// which does not make sense to have as zero.
		// This is already validated in VtctldServer.UpdateThrottlerConfig() in grpcvtctldserver/server.go,
		// but worth validating again.
		// Once transition to multi-metrics is complete (1 or 2 versions after first shipping it),
		// this legacy behavior can be removed. We won't be using `Threadhold` anymore, and we will
		// require per-metric threshold.
		throttler.StoreMetricsThreshold(throttlerConfig.Threshold)
	}
	{
		// Throttled apps/rules
		for _, appRule := range throttlerConfig.ThrottledApps {
			throttler.ThrottleApp(appRule.Name, protoutil.TimeFromProto(appRule.ExpiresAt).UTC(), appRule.Ratio, appRule.Exempt)
		}
		for app := range throttler.throttledAppsSnapshot() {
			if app == throttlerapp.TestingAlwaysThrottledName.String() {
				// Never remove this app
				continue
			}
			if _, ok := throttlerConfig.ThrottledApps[app]; !ok {
				// app not indicated in the throttler config, therefore should be removed from the map
				throttler.UnthrottleApp(app)
			}
		}
	}
	{
		// throttler.appCheckedMetrics needs to reflect throttlerConfig.AppCheckedMetrics
		for app, metrics := range throttlerConfig.AppCheckedMetrics {
			metricNames := base.MetricNames{}
			if len(metrics.Names) > 0 {
				for _, name := range metrics.Names {
					metricName := base.MetricName(name)
					metricNames = append(metricNames, metricName)
				}
				throttler.appCheckedMetrics.Set(app, metricNames, cache.DefaultExpiration)
			} else {
				// Empty list of metrics means we should use the default metrics
				throttler.appCheckedMetrics.Delete(app)
			}
		}
		for app := range throttler.appCheckedMetricsSnapshot() {
			if _, ok := throttlerConfig.AppCheckedMetrics[app]; !ok {
				// app not indicated in the throttler config, therefore should be removed from the map
				throttler.appCheckedMetrics.Delete(app)
			}
		}
	}
	{
		// Metric thresholds
		for metricName, threshold := range throttlerConfig.MetricThresholds {
			throttler.metricThresholds.Set(throttlerConfigPrefix+metricName, threshold, cache.DefaultExpiration)
		}
		for _, metricName := range base.KnownMetricNames {
			if _, ok := throttlerConfig.MetricThresholds[metricName.String()]; !ok {
				// metric not indicated in the throttler config, therefore should be removed from the map
				// so that we know to apply the inventory default threshold
				throttler.metricThresholds.Delete(throttlerConfigPrefix + metricName.String())
			}
		}
		// Also re-derive the inventory defaults from the legacy threshold and custom query stored above, so the
		// change is effective now and does not wait for the next inventory refresh.
		throttler.applyInventoryThresholds()
	}
	if throttlerConfig.Enabled {
		go throttler.Enable()
	} else {
		go throttler.Disable()
	}
}

func (throttler *Throttler) IsEnabled() bool {
	return throttler.isEnabled.Load()
}

func (throttler *Throttler) IsOpen() bool {
	return throttler.isOpen.Load()
}

// CheckIsOpen checks if this throttler is ready to serve. If not, it
// returns an error.
func (throttler *Throttler) CheckIsOpen() error {
	if throttler.IsOpen() {
		// all good
		return nil
	}
	return ErrThrottlerNotOpen
}

func (throttler *Throttler) IsRunning() bool {
	return throttler.IsOpen() && throttler.IsEnabled()
}

// Enable activates the throttler probes; when enabled, the throttler responds to check queries based on
// the collected metrics.
// The function returns a WaitGroup that can be used to wait for the throttler to be fully disabled, ie when
// the Operate() goroutine function terminates and caches are invalidated. It returns nil if the throttler is
// closed or already enabled.
func (throttler *Throttler) Enable() *sync.WaitGroup {
	throttler.enableMutex.Lock()
	defer throttler.enableMutex.Unlock()

	// This check must stay under enableMutex: Close marks the throttler closed before it takes enableMutex to
	// disable it, so either we see the throttler closed here, or that Disable undoes what we do.
	if !throttler.IsOpen() {
		// Close disables the throttler, which applies the config again on the next Open.
		log.Info("Throttler: not enabling, since the throttler is closed")
		return nil
	}
	if wasEnabled := throttler.isEnabled.Swap(true); wasEnabled {
		log.Info("Throttler: already enabled")
		return nil
	}
	log.Info("Throttler: enabling")

	wg := &sync.WaitGroup{}
	var ctx context.Context
	ctx, throttler.cancelEnableContext = context.WithCancel(context.Background())
	throttler.check.SelfChecks(ctx)
	throttler.Operate(ctx, wg)

	// Make a one-time request for a lease of heartbeats
	throttler.requestHeartbeats()

	return wg
}

// Disable deactivates the probes and associated operations. When disabled, the throttler responds to check
// queries with "200 OK" irrespective of lag or any other metrics.
func (throttler *Throttler) Disable() bool {
	throttler.enableMutex.Lock()
	defer throttler.enableMutex.Unlock()

	if wasEnabled := throttler.isEnabled.Swap(false); !wasEnabled {
		log.Info("Throttler: already disabled")
		return false
	}
	log.Info("Throttler: disabling")

	throttler.cancelEnableContext()
	return true
}

// retryReadAndApplyThrottlerConfig() is called by Open(), read throttler config from topo, applies it, and starts watching
// for topo changes.
// But also, we're in an Open() function, which blocks state manager's operation, and affects
// opening of all other components. We thus read the throttler config in the background.
// However, we want to handle a situation where the read errors out.
// So we kick a loop that keeps retrying reading the config, for as long as this throttler is open.
func (throttler *Throttler) retryReadAndApplyThrottlerConfig(ctx context.Context) {
	var watchSrvKeyspaceOnce sync.Once
	retryInterval := 10 * time.Second
	retryTicker := time.NewTicker(retryInterval)
	defer retryTicker.Stop()
	for {
		if !throttler.IsOpen() {
			// Throttler is not open so no need to keep retrying.
			log.Warn("Throttler.retryReadAndApplyThrottlerConfig(): throttler no longer seems to be open, exiting")
			return
		}

		requestCtx, requestCancel := context.WithTimeout(ctx, 5*time.Second)
		defer requestCancel()
		throttlerConfig, err := throttler.readThrottlerConfig(requestCtx)
		if err == nil {
			log.Info("Throttler.retryReadAndApplyThrottlerConfig(): success reading throttler config", slog.String("throttler_config", fmt.Sprintf("%+v", throttlerConfig)))
			// It's possible that during a retry-sleep, the throttler is closed and opened again, leading
			// to two (or more) instances of this goroutine. That's not a big problem; it's fine if all
			// attempt to read the throttler config; but we just want to ensure they don't step on each other
			// while applying the changes.
			throttler.initMutex.Lock()
			defer throttler.initMutex.Unlock()
			if ctx.Err() != nil {
				// The throttler was closed while we read the config. The next Open reads it again.
				log.Info("Throttler.retryReadAndApplyThrottlerConfig(): throttler was closed, not applying the config")
				return
			}
			throttler.applyThrottlerConfig(ctx, throttlerConfig) // may issue an Enable
			go watchSrvKeyspaceOnce.Do(func() {
				// We start watching SrvKeyspace only after we know it's been created. Now is that time!
				// We watch using the given ctx, which is cancelled when the throttler is Close()d. srvtopo
				// drops a listener that returns false for a change, so this one stops at the first change
				// after ctx is cancelled, without applying it; the next Open starts its own.
				throttler.srvTopoServer.WatchSrvKeyspace(ctx, throttler.tabletAlias.Cell, throttler.keyspace, func(srvks *topodatapb.SrvKeyspace, err error) bool {
					return throttler.WatchSrvKeyspaceCallback(ctx, srvks, err)
				})
			})
			return
		}
		log.Error("Throttler.retryReadAndApplyThrottlerConfig(): error reading throttler config. Will retry",
			slog.Duration("retry_delay", retryInterval),
			slog.Any("error", err),
			slog.String("error_code", vterrors.Code(err).String()),
		)
		select {
		case <-ctx.Done():
			// Throttler is not open so no need to keep retrying.
			log.Info("Throttler.retryReadAndApplyThrottlerConfig(): throttler no longer seems to be open, exiting")
			return
		case <-retryTicker.C:
		}
	}
}

// Open opens database pool and initializes the schema
func (throttler *Throttler) Open() error {
	log.Info("Throttler: started execution of Open. Acquiring initMutex lock")
	throttler.initMutex.Lock()
	defer throttler.initMutex.Unlock()

	isOpen := throttler.isOpen.Swap(true)
	if isOpen {
		// already open
		log.Info("Throttler: throttler is already open")
		return nil
	}
	log.Info("Throttler: opening")
	var ctx context.Context
	ctx, throttler.cancelOpenContext = context.WithCancel(context.Background())
	throttler.customMetricsQuery.Store("")
	throttler.initConfig()
	throttler.pool.Open(throttler.env.Config().DB.AppWithDB(), throttler.env.Config().DB.DbaWithDB(), throttler.env.Config().DB.AppDebugWithDB())

	throttler.ThrottleApp(throttlerapp.TestingAlwaysThrottledName.String(), time.Now().Add(time.Hour*24*365*10), DefaultThrottleRatio, false)

	go throttler.retryReadAndApplyThrottlerConfig(ctx)

	return nil
}

// Close frees resources
func (throttler *Throttler) Close() {
	log.Info("Throttler: started execution of Close. Acquiring initMutex lock")
	throttler.initMutex.Lock()
	log.Info("Throttler: acquired initMutex lock")
	defer throttler.initMutex.Unlock()
	isOpen := throttler.isOpen.Swap(false)
	if !isOpen {
		log.Info("Throttler: throttler is not open")
		return
	}
	throttler.Disable()
	throttler.isLeader.Store(false)

	// The below " != nil " checks are relevant to unit tests, where perhaps not all
	// fields are supplied.
	if throttler.pool != nil {
		log.Info("Throttler: closing pool")
		throttler.pool.Close()
	}
	if throttler.cancelOpenContext != nil {
		throttler.cancelOpenContext()
	}
	log.Info("Throttler: finished execution of Close")
}

// requestHeartbeats sends a heartbeat lease request to the heartbeat writer.
// This action is recorded in stats.
func (throttler *Throttler) requestHeartbeats() {
	if !throttler.isLeader.Load() {
		return
	}
	go throttler.heartbeatWriter.RequestHeartbeats()
	throttler.counter(statsThrottlerHeartbeatRequests, "HeartbeatRequests", "heartbeat requests").Add(1)
}

// metricsPrefix returns the prefix of this throttler's metrics.
func (throttler *Throttler) metricsPrefix() string {
	if throttler.throttlerType == QueryTabletThrottler {
		return queryThrottlerMetricsPrefix
	}
	return lagThrottlerMetricsPrefix
}

// counter returns this throttler's counter for name, which excludes the prefix. The lag
// throttler uses lagCounter, registered at init, so its metrics are unchanged. The
// dedicated query throttler registers its own on first use, so a tablet that never
// enables the query throttler exports none of them.
func (throttler *Throttler) counter(lagCounter *stats.Counter, name, help string) *stats.Counter {
	if throttler.throttlerType != QueryTabletThrottler {
		return lagCounter
	}
	return stats.GetOrNewCounter(queryThrottlerMetricsPrefix+name, help)
}

// stimulatePrimaryThrottler sends a check request to the primary tablet in the shard, to stimulate
// it to request for heartbeats.
func (throttler *Throttler) stimulatePrimaryThrottler(ctx context.Context, tmClient tmclient.TabletManagerClient) error {
	// Some reasonable timeout, to ensure we release connections even if they're hanging (otherwise grpc-go keeps polling those connections forever)
	ctx, cancel := context.WithTimeout(ctx, throttler.primaryStimulationInterval())
	defer cancel()

	primary, err := throttler.primaryTablet(ctx)
	if err != nil {
		stimulationErrorLogger.Error("stimulatePrimaryThrottler failed to find the primary", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		return err
	}
	if primary == nil {
		return nil
	}
	req := &tabletmanagerdatapb.CheckThrottlerRequest{
		AppName:       throttlerapp.ThrottlerStimulatorName.String(),
		ThrottlerType: throttler.throttlerType.ToProto(),
	}
	_, err = tmClient.CheckThrottler(ctx, primary, req)
	if err != nil {
		// The primary may have moved: read it from the topo on the next stimulation.
		throttler.cachedPrimary.Store(nil)
		stimulationErrorLogger.Error("stimulatePrimaryThrottler failed to check the primary",
			slog.String("primary_tablet", topoproto.TabletAliasString(primary.Alias)),
			slog.Any("error", err),
			slog.String("error_code", vterrors.Code(err).String()),
		)
	}
	return err
}

// primaryTablet returns the shard's primary tablet, or nil if the shard has none right now. A tablet that
// stimulates the primary every few seconds would otherwise read the shard and tablet records from the topo
// just as often, so it reuses them for cachedPrimaryTTL.
func (throttler *Throttler) primaryTablet(ctx context.Context) (*topodatapb.Tablet, error) {
	if cached := throttler.cachedPrimary.Load(); cached != nil && time.Since(cached.readAt) < cachedPrimaryTTL {
		return cached.tablet, nil
	}
	// The shard record names the primary, so there is no need to list and read every tablet in the
	// shard: that costs a topo read per cell and per tablet, on every replica that gets checked.
	si, err := throttler.ts.GetShard(ctx, throttler.keyspace, throttler.shard)
	if err != nil {
		return nil, err
	}
	if !si.HasPrimary() {
		return nil, nil
	}
	tablet, err := throttler.ts.GetTablet(ctx, si.PrimaryAlias)
	if err != nil {
		return nil, err
	}
	if tablet.Type != topodatapb.TabletType_PRIMARY {
		// The shard record and the tablet record disagree, e.g. mid-reparent. We will try again
		// on the next stimulation.
		return nil, nil
	}
	throttler.cachedPrimary.Store(&cachedPrimaryTablet{tablet: tablet.Tablet, readAt: time.Now()})
	return tablet.Tablet, nil
}

// throttledAppsSnapshot returns a snapshot (a copy) of current throttled apps
func (throttler *Throttler) throttledAppsSnapshot() map[string]cache.Item {
	return throttler.throttledApps.Items()
}

// ThrottledAppsSnapshot returns a snapshot (a copy) of current throttled apps
func (throttler *Throttler) ThrottledApps() (result []base.AppThrottle) {
	for _, item := range throttler.throttledAppsSnapshot() {
		appThrottle, _ := item.Object.(*base.AppThrottle)
		result = append(result, *appThrottle)
	}
	return result
}

// isDormant returns true when the last check was more than dormantPeriod ago.
// Instead of measuring actual time, we use the fact recentCheckRateLimiter ticks every second, and take
// a logical diff, counting the number of ticks since the last check. This is a good enough approximation.
func (throttler *Throttler) isDormant() bool {
	rateLimiter := throttler.recentCheckRateLimiter.Load()
	if rateLimiter == nil {
		return false
	}
	return rateLimiter.Diff() > throttler.recentCheckDormantDiff
}

// recentlyChecked returns true when this throttler was checked "just now" (whereabouts of once second or two)
func (throttler *Throttler) recentlyChecked() bool {
	rateLimiter := throttler.recentCheckRateLimiter.Load()
	if rateLimiter == nil {
		return false
	}
	return rateLimiter.Diff() <= throttler.recentCheckDiff
}

// Operate is the main entry point for the throttler operation and logic. It will
// run the probes, collect metrics, refresh inventory, etc.
func (throttler *Throttler) Operate(ctx context.Context, wg *sync.WaitGroup) {
	tickers := [](*timer.SuspendableTicker){}
	addTicker := func(d time.Duration) *timer.SuspendableTicker {
		t := timer.NewSuspendableTicker(d, false)
		tickers = append(tickers, t)
		return t
	}
	leaderCheckTicker := addTicker(throttler.leaderCheckInterval)
	activeCollectTicker := addTicker(throttler.activeCollectInterval)
	dormantCollectTicker := addTicker(throttler.dormantCollectInterval)
	inventoryRefreshTicker := addTicker(throttler.inventoryRefreshInterval)
	metricsAggregateTicker := addTicker(throttler.metricsAggregateInterval)
	throttledAppsTicker := addTicker(throttler.throttledAppsSnapshotInterval)
	// The query throttler's strategy checks the dedicated query throttler only once per
	// --query-throttler-cache-update-interval, which can outlast an on-demand heartbeat lease. The lag it read would
	// then include the time that heartbeats were paused, so the dedicated query throttler keeps the lease for as long
	// as it runs, whatever metrics the rules use: a lag rule added later would otherwise read the age of the last
	// heartbeat as lag. requestHeartbeats does nothing unless this tablet is the primary. Other throttlers leave the
	// channel nil, so this case never fires for them.
	var heartbeatLeaseC <-chan time.Time
	if throttler.throttlerType == QueryTabletThrottler {
		heartbeatLeaseC = addTicker(queryThrottlerHeartbeatLeaseInterval).C
	}
	var lastPrimaryStimulation time.Time
	recentCheckRateLimiter := timer.NewRateLimiter(recentCheckRateLimiterInterval)
	throttler.recentCheckRateLimiter.Store(recentCheckRateLimiter)
	done := make(chan struct{})
	previousDone := throttler.operateDone.Swap(&done)

	wg.Go(func() {
		defer close(done)
		if previousDone != nil {
			// Whoever starts an Operate cancels the previous one first, so it exits promptly. This goroutine holds no
			// lock, so the previous Operate can still take initMutex on its way out. The wait ignores ctx: if this
			// Operate stopped waiting once cancelled, the next one would run its loop while the previous one still runs.
			<-*previousDone
		}
		defer func() {
			// Stop this Operate's rate limiter, not the field's, which a later Enable may have replaced.
			recentCheckRateLimiter.Stop()
			throttler.aggregatedMetrics.Flush()
			throttler.recentApps.Flush()
			clear(throttler.inventory.TabletMetrics)
		}()
		// we do not flush throttler.throttledApps because this is data submitted by the user; the user expects the data to survive a disable+enable

		defer log.Info("Throttler: Operate terminated, tickers stopped")
		for _, t := range tickers {
			defer t.Stop()
			// since we just started the tickers now, speed up the ticks by forcing an immediate tick
			go t.TickNow()
		}

		tmClient := throttler.overrideTmClient
		if tmClient == nil {
			// This is the normal production behavior.
			// throttler.overrideTmClient != nil only in unit testing
			tmClient = tmclient.NewTabletManagerClient()
			defer tmClient.Close()
		}
		// Background stimulations use tmClient, so they finish before it is closed.
		var stimulations sync.WaitGroup
		defer stimulations.Wait()

		// The inventory refresh follows dormancy like metric collection does: every inventoryRefreshInterval while
		// checks arrive, every dormantInventoryRefreshInterval while dormant. lastInventoryRefresh paces the dormant
		// case; a zero value forces the next tick to refresh, which the transitions below use.
		var lastInventoryRefresh time.Time
		wasDormant := false

		for {
			select {
			case <-ctx.Done():
				return
			case <-leaderCheckTicker.C:
				func() {
					throttler.initMutex.Lock()
					defer throttler.initMutex.Unlock()

					// sparse
					shouldBeLeader := throttler.IsOpen() && throttler.tabletTypeFunc() == topodatapb.TabletType_PRIMARY

					isLeader := throttler.isLeader.Swap(shouldBeLeader)
					transitionedIntoLeader := false
					if shouldBeLeader && !isLeader {
						log.Info("Throttler: transition into leadership")
						transitionedIntoLeader = true
					}
					if !shouldBeLeader && isLeader {
						log.Info("Throttler: transition out of leadership")
						// Drop the shard probes now rather than at the next dormant-paced refresh: a demoted dormant
						// primary would otherwise keep probing its former replicas for up to dormantInventoryRefreshInterval.
						lastInventoryRefresh = time.Time{}
						go inventoryRefreshTicker.TickNow()
					}

					if transitionedIntoLeader {
						// transitioned into leadership, let's speed up the next 'refresh' tick; the shard is read as
						// soon as the refreshed probes are applied (see clusterProbesChan below).
						// A new leader is usually dormant; the zero timestamp makes the forced tick refresh anyway.
						lastInventoryRefresh = time.Time{}
						go inventoryRefreshTicker.TickNow()
						throttler.requestHeartbeats()
					}
				}()
			case <-activeCollectTicker.C:
				if throttler.IsOpen() {
					// frequent
					// Always collect self metrics:
					throttler.collectSelfMetrics(ctx, tmClient)
					dormant := throttler.isDormant()
					if !dormant {
						throttler.collectShardMetrics(ctx, tmClient)
					}
					if wasDormant && !dormant {
						// Checks resumed after a quiet period: refresh the inventory now, not at the dormant pace.
						go inventoryRefreshTicker.TickNow()
					}
					wasDormant = dormant
					//
					if throttler.recentlyChecked() {
						if !throttler.isLeader.Load() {
							// This is a replica, and has just recently been checked.
							// We want to proactively "stimulate" the primary throttler to renew the heartbeat lease.
							// The intent is to "wake up" an on-demand heartbeat lease. We don't need to poke the
							// primary for every single time this replica was checked, so we rate limit. The idea is that
							// once heartbeats update, more checks will be successful, this replica will be "recently checked"
							// more than not, and the primary throttler will pick that up, extending the on-demand lease
							// even further.
							// Another outcome is that the primary will go out of "dormant" mode, and start collecting
							// replica metrics more frequently.
							// The stimulation reads the topo and calls the primary, so it runs in the background, one at
							// a time, rather than holding up this loop.
							if time.Since(lastPrimaryStimulation) >= throttler.primaryStimulationInterval() && throttler.stimulating.CompareAndSwap(false, true) {
								lastPrimaryStimulation = time.Now()
								stimulations.Go(func() {
									defer throttler.stimulating.Store(false)
									_ = throttler.stimulatePrimaryThrottler(ctx, tmClient)
								})
							}
						}
					}
				}
			case <-dormantCollectTicker.C:
				if throttler.IsOpen() {
					// infrequent
					if throttler.isDormant() {
						throttler.collectShardMetrics(ctx, tmClient)
					}
				}
			case metrics := <-throttler.throttleMetricChan:
				// incoming metrics of one tablet, frequent, as result of collectMetrics()
				throttler.storeTabletMetrics(metrics)
			case <-inventoryRefreshTicker.C:
				// sparse
				if throttler.IsOpen() {
					// The dormant gate is evaluated on inventoryRefreshInterval ticks, which keep their own schedule,
					// so the elapsed time at the tick a dormantInventoryRefreshInterval after the last refresh can
					// fall a hair short of it and the refresh would slip a whole tick. Half a tick of slack keeps
					// the dormant pace at the interval rather than at the interval plus one tick.
					dormantPaceDue := time.Since(lastInventoryRefresh) >= throttler.dormantInventoryRefreshInterval-throttler.inventoryRefreshInterval/2
					if !throttler.isDormant() || dormantPaceDue {
						lastInventoryRefresh = time.Now()
						throttler.refreshInventory(ctx)
					}
				}
			case probes := <-throttler.clusterProbesChan:
				// incoming structural update, sparse, as result of refreshInventory()
				if err := throttler.updateClusterProbes(probes); err == nil && throttler.IsOpen() && throttler.isLeader.Load() && throttler.hasUnreadTablet() {
					// Read the shard now rather than at the next collect tick, when a probed tablet has no metrics yet.
					// A new leader is usually dormant, so that tick is up to dormantCollectInterval away, and until then
					// shard/* aggregates the tablet's own metrics only. A leader whose throttler was closed and reopened
					// (an undone demotion) starts its first collection against the previous Operate's probes, and an
					// earlier self-only refresh can drop those reads; this read fills the gap. A refresh that probes the
					// same tablets, already read, reads nothing. The refresh's probes are new, so a read still in flight
					// on the replaced ones can overlap this read: at most one extra RPC per such tablet.
					throttler.collectShardMetrics(ctx, tmClient)
				}
			case <-metricsAggregateTicker.C:
				if throttler.IsOpen() {
					throttler.aggregateMetrics()
				}
			case <-throttledAppsTicker.C:
				if throttler.IsOpen() {
					go throttler.expireThrottledApps()
				}
			case <-heartbeatLeaseC:
				if throttler.IsOpen() {
					throttler.requestHeartbeats()
				}
			case change := <-throttler.throttlerConfigChan:
				// This may be the Operate loop of a later Enable, and the throttler may have been closed and opened
				// again since the listener passed the change on. Then the change isn't applied.
				throttler.applyListenerThrottlerConfig(change.ctx, change.config)
			case f := <-throttler.serialFuncChan:
				// Used in unit testing to serialize operations and avoid race conditions
				f()
			}
		}
	})
}

func (throttler *Throttler) generateTabletProbeFunction(scope base.Scope, probe *base.Probe) (probeFunc func(context.Context, tmclient.TabletManagerClient) base.ThrottleMetrics) {
	metricsWithError := func(err error) base.ThrottleMetrics {
		metrics := base.ThrottleMetrics{}
		for _, metricName := range base.KnownMetricNames {
			metrics[metricName] = &base.ThrottleMetric{
				Name:  metricName,
				Scope: scope,
				Alias: probe.Alias,
				Err:   err,
			}
		}
		return metrics
	}
	return func(ctx context.Context, tmClient tmclient.TabletManagerClient) base.ThrottleMetrics {
		// Some reasonable timeout, to ensure we release connections even if they're hanging (otherwise grpc-go keeps polling those connections forever)
		ctx, cancel := context.WithTimeout(ctx, 4*activeCollectInterval)
		defer cancel()

		// Hit a tablet's `check-self` via HTTP, and convert its CheckResult JSON output into a ThrottleMetric
		throttleMetric := base.NewThrottleMetric()
		throttleMetric.Name = base.DefaultMetricName
		throttleMetric.Scope = scope
		throttleMetric.Alias = probe.Alias

		if probe.Tablet == nil {
			return metricsWithError(fmt.Errorf("found nil tablet reference for alias '%v'", probe.Alias))
		}
		metrics := make(base.ThrottleMetrics)

		req := &tabletmanagerdatapb.CheckThrottlerRequest{
			ThrottlerType: throttler.throttlerType.ToProto(),
		} // We leave AppName empty; it will default to VitessName anyway, and we can save some proto space
		resp, err := tmClient.CheckThrottler(ctx, probe.Tablet, req)
		if err != nil {
			err = vterrors.Wrapf(err, "gRPC error accessing tablet %v", probe.Alias)
			return metricsWithError(err)
		}
		throttleMetric.Value = resp.Value
		if resp.ResponseCode == tabletmanagerdatapb.CheckThrottlerResponseCode_INTERNAL_ERROR {
			throttleMetric.Err = fmt.Errorf("response code: %d", resp.ResponseCode)
		}
		if resp.RecentlyChecked {
			// We have just probed a tablet, and it reported back that someone just recently "check"ed it.
			// We therefore renew the heartbeats lease.
			throttler.requestHeartbeats()
			throttler.counter(statsThrottlerProbeRecentlyChecked, "ProbeRecentlyChecked", "probe recently checked").Add(1)
		}
		for name, metric := range resp.Metrics {
			metricName := base.MetricName(name)
			metrics[metricName] = &base.ThrottleMetric{
				Name:  metricName,
				Scope: scope,
				Alias: probe.Alias,
				Value: metric.Value,
			}
			// The highest value is the same with or without an unread metric, so only a percentile leaves it out.
			if throttler.usesShardPercentile(metricName) && (metric.Error != "" || !hasReading(metric.ResponseCode)) {
				metrics[metricName].Err = vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "tablet %v has no reading of %v (response code %v, error %q)", probe.Alias, metricName, metric.ResponseCode, metric.Error)
			}
		}
		if len(resp.Metrics) == 0 {
			// Backwards compatibility to v20. v20 does not report multi metrics.
			throttleMetric.Name = throttler.metricNameUsedAsDefault()
			metrics[throttleMetric.Name] = throttleMetric
		}
		// The "vitess" app checks every known metric, so a tablet leaves metrics out when its throttler isn't
		// running, for example while the tablet isn't serving: it then answers OK with only the "default" metric.
		// Unset, they would make every shard metric read as not collected yet, which the query throttler can't
		// throttle on, or keep the tablet's last value, which a percentile would rank as a current one. As errors,
		// they leave the tablet out, like a tablet that can't be probed.
		for _, metricName := range base.KnownMetricNames {
			if _, ok := metrics[metricName]; ok {
				continue
			}
			if throttler.throttlerType == QueryTabletThrottler || throttler.usesShardPercentile(metricName) {
				metrics[metricName] = &base.ThrottleMetric{
					Name:  metricName,
					Scope: scope,
					Alias: probe.Alias,
					Err:   vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "tablet %v did not report %v", probe.Alias, metricName),
				}
			}
		}

		return metrics
	}
}

// usesShardPercentile reports whether the metric's shard scope on the primary uses a percentile below the highest value.
func (throttler *Throttler) usesShardPercentile(metricName base.MetricName) bool {
	percentiles := throttler.metricShardPercentiles.Load()
	return percentiles != nil && base.IsPercentileBelowWorst((*percentiles)[metricName.String()])
}

// hasReading reports whether a metric with the given response code carries a value that the tablet read.
func hasReading(responseCode tabletmanagerdatapb.CheckThrottlerResponseCode) bool {
	switch responseCode {
	case tabletmanagerdatapb.CheckThrottlerResponseCode_INTERNAL_ERROR,
		tabletmanagerdatapb.CheckThrottlerResponseCode_UNKNOWN_METRIC,
		tabletmanagerdatapb.CheckThrottlerResponseCode_APP_DENIED:
		return false
	default:
		return true
	}
}

// readSelfThrottleMetricsInternal rreads all registsred self metrics on this tablet (or backend MySQL server).
// This is the actual place where metrics are read, to be later aggregated and/or propagated to other tablets.
func (throttler *Throttler) readSelfThrottleMetricsInternal(ctx context.Context, tmClient tmclient.TabletManagerClient) base.ThrottleMetrics {
	result := make(base.ThrottleMetrics, len(base.RegisteredSelfMetrics))
	writeMetrics := func(metrics base.ThrottleMetrics) {
		select {
		case <-ctx.Done():
			return
		case throttler.throttleMetricChan <- metrics:
		}
	}
	readMetric := func(selfMetric base.SelfMetric) *base.ThrottleMetric {
		params := &base.SelfMetricReadParams{
			Throttler:  throttler,
			TmClient:   tmClient,
			TabletInfo: throttler.tabletInfo.Load(),
		}
		if selfMetric.RequiresConn() {
			conn, err := throttler.pool.Get(ctx, nil)
			if err != nil {
				return &base.ThrottleMetric{Err: err}
			}
			defer conn.Recycle()
			params.Conn = conn.Conn
		}
		return selfMetric.Read(ctx, params)
	}
	for metricName, selfMetric := range base.RegisteredSelfMetrics {
		if metricName == base.DefaultMetricName {
			continue
		}
		metric := readMetric(selfMetric)
		metric.Name = metricName
		metric.Alias = throttler.tabletAliasString()
		// Each of the tablet's own metrics goes out as it is read. The tablet is always in its own probes, so
		// storeTabletMetrics never drops part of a self read, and one message per read would hold every metric
		// back to the slowest one (a custom query, the mysqld RPC) and leave the tablet without a self row until
		// its first read completes. Only a probe's response travels as one message (collectShardMetrics).
		go writeMetrics(base.ThrottleMetrics{metricName: metric})
		result[metricName] = metric
	}

	return result
}

func (throttler *Throttler) collectSelfMetrics(ctx context.Context, tmClient tmclient.TabletManagerClient) {
	probe := throttler.inventory.ClustersProbes[throttler.tabletAliasString()]
	if probe == nil {
		// probe not created yet
		return
	}
	go func() {
		// Avoid querying the same server twice at the same time. If previous read is still there,
		// we avoid re-reading it.
		if !atomic.CompareAndSwapInt64(&probe.QueryInProgress, 0, 1) {
			return
		}
		defer atomic.StoreInt64(&probe.QueryInProgress, 0)

		// Throttler is probing its own tablet's metrics:
		_ = base.ReadThrottleMetrics(ctx, throttler.metricsPrefix(), probe, tmClient, throttler.readSelfThrottleMetrics)
	}()
}

func (throttler *Throttler) collectShardMetrics(ctx context.Context, tmClient tmclient.TabletManagerClient) {
	// probes is known not to change. It can be *replaced*, but not changed.
	// so it's safe to iterate it
	for _, probe := range throttler.inventory.ClustersProbes {
		if probe.Alias == throttler.tabletAliasString() {
			// We skip collecting our own metrics
			continue
		}
		go func(probe *base.Probe) {
			// Avoid querying the same server twice at the same time. If previous read is still there,
			// we avoid re-reading it.
			if !atomic.CompareAndSwapInt64(&probe.QueryInProgress, 0, 1) {
				return
			}
			defer atomic.StoreInt64(&probe.QueryInProgress, 0)

			// Throttler probing other tablets:
			throttleMetricFunc := throttler.generateTabletProbeFunction(base.ShardScope, probe)

			throttleMetrics := base.ReadThrottleMetrics(ctx, throttler.metricsPrefix(), probe, tmClient, throttleMetricFunc)
			// One message for the tablet's metrics, so Operate keeps or drops them together: a probe update
			// applied between two metrics of one response would otherwise leave the tablet a partial row.
			select {
			case <-ctx.Done():
				return
			case throttler.throttleMetricChan <- throttleMetrics:
			}
		}(probe)
	}
}

// hasUnreadTablet reports whether a probed shard tablet has no metrics yet. Like collectShardMetrics, it skips the
// tablet's own probe, which collectSelfMetrics reads. It runs on the Operate goroutine, which owns the inventory.
func (throttler *Throttler) hasUnreadTablet() bool {
	self := throttler.tabletAliasString()
	for alias := range throttler.inventory.ClustersProbes {
		if alias == self {
			continue
		}
		if _, read := throttler.inventory.TabletMetrics[alias]; !read {
			return true
		}
	}
	return false
}

// refreshInventory will re-structure the inventory based on reading config settings
func (throttler *Throttler) refreshInventory(ctx context.Context) error {
	// distribute the query/threshold from the throttler down to the cluster settings and from there to the probes
	addProbe := func(alias string, tablet *topodatapb.Tablet, scope base.Scope, mysqlSettings *config.MySQLConfigurationSettings, probes base.Probes) bool {
		for _, ignore := range mysqlSettings.IgnoreHosts {
			if strings.Contains(alias, ignore) {
				log.Info("Throttler: tablet ignored", slog.String("probe_tablet", alias))
				return false
			}
		}
		if scope != base.SelfScope {
			if alias == "" {
				log.Error("Throttler: got empty alias for scope", slog.String("scope", scope.String()))
				return false
			}
			if tablet == nil {
				log.Error("Throttler: got nil tablet for alias in scope", slog.String("probe_tablet", alias), slog.String("scope", scope.String()))
				return false
			}
		}

		probe := &base.Probe{
			Alias:       alias,
			Tablet:      tablet,
			CacheMillis: mysqlSettings.CacheMillis,
		}
		probes[alias] = probe
		return true
	}

	attemptWriteProbes := func(clusterProbes *base.ClusterProbes) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case throttler.clusterProbesChan <- clusterProbes:
			return nil
		}
	}

	throttler.applyInventoryThresholds()

	clusterSettingsCopy := throttler.configSettings.MySQLStore
	// config may dynamically change, but internal structure (config.Settings().MySQLStore.Clusters in our case)
	// is immutable and can only be _replaced_. Hence, it's safe to read in a goroutine:
	collect := func() error {
		clusterProbes := &base.ClusterProbes{
			IgnoreHostsCount: clusterSettingsCopy.IgnoreHostsCount,
			TabletProbes:     base.NewProbes(),
		}
		// self tablet
		addProbe(throttler.tabletAliasString(), nil, base.SelfScope, &clusterSettingsCopy, clusterProbes.TabletProbes)
		if !throttler.isLeader.Load() {
			// This tablet may have used to be the primary, but it isn't now. It may have a recollection
			// of previous clusters it used to probe. It may have recollection of specific probes for such clusters.
			// This now ensures any existing cluster probes are overridden with an empty list of probes.
			// `clusterProbes` was created above as empty, and identifiable via `scope`. This will in turn
			// be used to overwrite throttler.inventory.ClustersProbes[clusterProbes.scope] in
			// updateClusterProbes().
			return attemptWriteProbes(clusterProbes)
			// not the leader (primary tablet)? Then no more work for us.
		}
		// Only the leader reads the topo below; a replica's refresh is just the self probe, so it is not counted.
		throttler.inventoryRefreshes.Add(1)
		throttler.counter(statsThrottlerInventoryRefreshes, "InventoryRefreshes", "tablet inventory refreshes (topo reads)").Add(1)
		// The primary tablet is also in charge of collecting the shard's metrics
		ctx, cancel := context.WithTimeout(ctx, inventoryRefreshInterval)
		defer cancel()

		// One read of the shard's tablets: it reads each cell's CellInfo
		// once, rather than once per tablet record as GetTablet does.
		tablets, err := throttler.ts.GetTabletsByShard(ctx, throttler.keyspace, throttler.shard)
		if err != nil {
			return err
		}
		for _, tablet := range tablets {
			if throttler.throttleTabletTypesMap[tablet.Type] {
				addProbe(topoproto.TabletAliasString(tablet.Alias), tablet.Tablet, base.ShardScope, &clusterSettingsCopy, clusterProbes.TabletProbes)
			}
		}

		return attemptWriteProbes(clusterProbes)
	}
	go func() {
		if err := collect(); err != nil {
			log.Error("refreshInventory failed", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		}
	}()
	return nil
}

// storeTabletMetrics keeps one tablet's collected metrics in the inventory, for a tablet the inventory probes.
// Metrics are collected in the background (collectShardMetrics, with a timeout), so a read can land after
// updateClusterProbes has dropped its tablet, on a demotion say. Keeping it would put the tablet back into the
// shard aggregation, which reads the metrics rather than the probes, until the next refresh dropped it again.
// A probe's read is kept or dropped as a whole: its metrics arrive in one message, so a probe update can't fall
// between two of them and leave the tablet a partial row, which the aggregation reads as a missing metric. The
// tablet's own metrics arrive one at a time, as each is read; the tablet is always probed, so none is dropped.
func (throttler *Throttler) storeTabletMetrics(metrics base.ThrottleMetrics) {
	if len(metrics) == 0 {
		return
	}
	alias := ""
	for _, metric := range metrics {
		alias = metric.GetTabletAlias()
		break
	}
	if _, probed := throttler.inventory.ClustersProbes[alias]; !probed {
		log.Info("Throttler: dropping the metrics of a tablet no longer probed",
			slog.String("probe_tablet", alias), slog.Int("metrics", len(metrics)))
		return
	}
	metricResultsMap, ok := throttler.inventory.TabletMetrics[alias]
	if !ok {
		metricResultsMap = base.NewMetricResultMap()
		throttler.inventory.TabletMetrics[alias] = metricResultsMap
	}
	for _, metric := range metrics {
		metricResultsMap[metric.Name] = metric
	}
}

// synchronous update of inventory
func (throttler *Throttler) updateClusterProbes(clusterProbes *base.ClusterProbes) error {
	throttler.inventory.ClustersProbes = clusterProbes.TabletProbes
	throttler.inventory.IgnoreHostsCount = clusterProbes.IgnoreHostsCount
	throttler.inventory.IgnoreHostsThreshold = clusterProbes.IgnoreHostsThreshold

	for alias := range throttler.inventory.TabletMetrics {
		if alias == "" {
			// *this* tablet uses the empty alias to identify itself.
			continue
		}
		if _, found := clusterProbes.TabletProbes[alias]; !found {
			// There seems to be a metric stored for some alias, say zone1-0000000102,
			// but there is no alias for this probe in the new clusterProbes. This
			// suggests that the corresponding tablet has been removed, or its type was changed
			// (e.g. from REPLICA to RDONLY). We should therefore remove this cached metric.
			delete(throttler.inventory.TabletMetrics, alias)
		}
	}

	return nil
}

func (throttler *Throttler) metricNameUsedAsDefault() base.MetricName {
	if throttler.GetCustomMetricsQuery() == "" {
		return base.LagMetricName
	}
	return base.CustomMetricName
}

// synchronous aggregation of collected data
func (throttler *Throttler) aggregateMetrics() error {
	metricNameUsedAsDefault := throttler.metricNameUsedAsDefault()
	var metricShardPercentiles map[string]float64
	if p := throttler.metricShardPercentiles.Load(); p != nil {
		metricShardPercentiles = *p
	}

	ignoreHostsCount := throttler.inventory.IgnoreHostsCount
	ignoreHostsThreshold := throttler.inventory.IgnoreHostsThreshold
	ignoreTabletRPCErrors := (throttler.configSettings.MySQLStore.IgnoreTabletRPCErrors || throttler.configSettings.MySQLStore.IgnoreDialTCPErrors)
	storeAggregatedMetric := func(scope base.Scope, metricName base.MetricName, aggregatedMetric base.MetricResult) {
		aggregatedMetricName := metricName.AggregatedName(scope)
		throttler.aggregatedMetrics.Set(aggregatedMetricName, aggregatedMetric, cache.DefaultExpiration)
		if metricName == metricNameUsedAsDefault {
			throttler.aggregatedMetrics.Set(base.DefaultMetricName.AggregatedName(scope), aggregatedMetric, cache.DefaultExpiration)
		}
	}

	selfResultsMap, shardResultsMap := throttler.inventory.TabletMetrics.Split(throttler.tabletAliasString())
	isLeader := throttler.isLeader.Load()
	var othersResultsMap base.TabletResultMap
	if isLeader && len(metricShardPercentiles) > 0 {
		othersResultsMap = shardResultsMap.Without(throttler.tabletAliasString())
	}

	for _, metricName := range base.KnownMetricNames {
		if metricName == base.DefaultMetricName {
			// "default metric" is for backwards compatibility with v20, which does not support multi-metrics.
			// We do not measure "default metric". Instead, we aggregate _actual_ metrics, and decide which one
			// is to be stored as "default"
			continue
		}
		selfMetric := base.AggregateTabletMetricResults(metricName, selfResultsMap, ignoreHostsCount, ignoreTabletRPCErrors, ignoreHostsThreshold, base.WorstValuePercentile)
		storeAggregatedMetric(base.SelfScope, metricName, selfMetric)
		if percentile := metricShardPercentiles[metricName.String()]; isLeader && base.IsPercentileBelowWorst(percentile) {
			// The PRIMARY's own value is a floor, so that the percentile does not hide a busy PRIMARY.
			storeAggregatedMetric(base.ShardScope, metricName, base.FloorMetricResult(selfMetric, base.AggregateTabletMetricResults(metricName, othersResultsMap, ignoreHostsCount, ignoreTabletRPCErrors, ignoreHostsThreshold, percentile)))
		} else {
			storeAggregatedMetric(base.ShardScope, metricName, base.AggregateTabletMetricResults(metricName, shardResultsMap, ignoreHostsCount, ignoreTabletRPCErrors, ignoreHostsThreshold, base.WorstValuePercentile))
		}
	}
	return nil
}

func (throttler *Throttler) getAggregatedMetric(aggregatedName string) base.MetricResult {
	if metricResultVal, found := throttler.aggregatedMetrics.Get(aggregatedName); found {
		return metricResultVal.(base.MetricResult)
	}
	return base.NoSuchMetric
}

func (throttler *Throttler) getScopedMetric(scope base.Scope, metricName base.MetricName) (base.MetricResult, float64) {
	thresholdVal, found := throttler.metricThresholds.Get(metricName.String())
	if !found {
		return base.NoSuchMetric, 0
	}
	threshold, _ := thresholdVal.(float64)
	aggregatedName := metricName.AggregatedName(scope)
	return throttler.getAggregatedMetric(aggregatedName), threshold
}

func (throttler *Throttler) metricThresholdsSnapshot() map[string]float64 {
	snapshot := make(map[string]float64)
	for key, value := range throttler.metricThresholds.Items() {
		threshold, _ := value.Object.(float64)
		snapshot[key] = threshold
	}
	return snapshot
}

func (throttler *Throttler) appCheckedMetricsSnapshot() map[string]string {
	snapshot := make(map[string]string)
	for key, item := range throttler.appCheckedMetrics.Items() {
		var metricNames base.MetricNames
		switch val := item.Object.(type) {
		case base.MetricNames:
			metricNames = val
		case []base.MetricName:
			metricNames = val
		}
		snapshot[key] = metricNames.String()
	}
	return snapshot
}

func (throttler *Throttler) aggregatedMetricsSnapshot() map[string]base.MetricResult {
	snapshot := make(map[string]base.MetricResult)
	for key, value := range throttler.aggregatedMetrics.Items() {
		metricResult, _ := value.Object.(base.MetricResult)
		snapshot[key] = metricResult
	}
	return snapshot
}

func (throttler *Throttler) expireThrottledApps() {
	now := time.Now()
	for appName, item := range throttler.throttledApps.Items() {
		appThrottle := item.Object.(*base.AppThrottle)
		if !appThrottle.ExpireAt.After(now) {
			throttler.UnthrottleApp(appName)
		}
	}
}

// ThrottleApp instructs the throttler to begin throttling an app, to some period and with some ratio.
func (throttler *Throttler) ThrottleApp(appName string, expireAt time.Time, ratio float64, exempt bool) (appThrottle *base.AppThrottle) {
	throttler.throttledAppsMutex.Lock()
	defer throttler.throttledAppsMutex.Unlock()

	now := time.Now()
	if object, found := throttler.throttledApps.Get(appName); found {
		appThrottle = object.(*base.AppThrottle)
		if !expireAt.IsZero() {
			appThrottle.ExpireAt = expireAt
		}
		if ratio >= 0 {
			appThrottle.Ratio = ratio
		}
		appThrottle.Exempt = exempt
	} else {
		if expireAt.IsZero() {
			expireAt = now.Add(DefaultAppThrottleDuration)
		}
		if ratio < 0 {
			ratio = DefaultThrottleRatio
		}
		appThrottle = base.NewAppThrottle(appName, expireAt, ratio, exempt)
	}
	if appThrottle.ExpireAt.After(now) {
		throttler.throttledApps.Set(appName, appThrottle, cache.DefaultExpiration)
	} else {
		throttler.UnthrottleApp(appName)
	}
	return appThrottle
}

// UnthrottleApp cancels any throttling, if any, for a given app
func (throttler *Throttler) UnthrottleApp(appName string) (appThrottle *base.AppThrottle) {
	throttler.throttledApps.Delete(appName)
	// the app is likely to check
	throttler.requestHeartbeats()
	return base.NewAppThrottle(appName, time.Now(), 0, false)
}

// IsAppThrottled tells whether some app should be throttled.
// Assuming an app is throttled to some extend, it will randomize the result based
// on the throttle ratio
func (throttler *Throttler) IsAppThrottled(appName string) (bool, string) {
	appFound := ""
	isSingleAppNameThrottled := func(singleAppName string) bool {
		object, found := throttler.throttledApps.Get(singleAppName)
		if !found {
			return false
		}
		appThrottle := object.(*base.AppThrottle)
		if !appThrottle.ExpireAt.After(time.Now()) {
			// throttling cleanup hasn't purged yet, but it is expired.
			return false
		}
		// From this point on, we consider that this app has some throttling configuration
		// of any sort.
		appFound = singleAppName
		if appThrottle.Exempt {
			return false
		}
		// handle ratio
		if rand.Float64() < appThrottle.Ratio {
			return true
		}
		return false
	}
	if isSingleAppNameThrottled(appName) {
		return true, appName
	}
	for _, singleAppName := range throttlerapp.Name(appName).SplitStrings() {
		if singleAppName == "" {
			continue
		}
		if isSingleAppNameThrottled(singleAppName) {
			return true, singleAppName
		}
	}
	// If app was found then there was some explicit throttle instruction for the app, and the app
	// passed the test.
	if appFound != "" {
		return false, appFound
	}
	// If the app was not found, ie no specific throttle instruction was found for the app, then
	// the app should also consider the case where the "all" app is throttled.
	if isSingleAppNameThrottled(throttlerapp.AllName.String()) {
		// Means the "all" app is throttled. This is a special case, and it means "all apps are throttled"
		return true, throttlerapp.AllName.String()
	}
	return false, appName
}

// IsAppExempt
func (throttler *Throttler) IsAppExempted(appName string) (bool, string) {
	isSingleAppNameExempted := func(singleAppName string) bool {
		if throttlerapp.ExemptFromChecks(appName) { // well known statically exempted apps
			return true
		}
		object, found := throttler.throttledApps.Get(singleAppName)
		if !found {
			return false
		}
		appThrottle := object.(*base.AppThrottle)
		if !appThrottle.ExpireAt.After(time.Now()) {
			// throttling cleanup hasn't purged yet, but it is expired
			return false
		}
		if appThrottle.Exempt {
			return true
		}
		return false
	}
	if isSingleAppNameExempted(appName) {
		return true, appName
	}
	for _, singleAppName := range throttlerapp.Name(appName).SplitStrings() {
		if singleAppName == "" {
			continue
		}
		if isSingleAppNameExempted(singleAppName) {
			return true, singleAppName
		}
	}

	if isSingleAppNameExempted(throttlerapp.AllName.String()) {
		if throttled, _ := throttler.IsAppThrottled(appName); !throttled {
			return true, throttlerapp.AllName.String()
		}
	}

	return false, appName
}

// ThrottledAppsMap returns a (copy) map of currently throttled apps
func (throttler *Throttler) ThrottledAppsMap() (result map[string](*base.AppThrottle)) {
	result = make(map[string](*base.AppThrottle))

	for appName, item := range throttler.throttledApps.Items() {
		appThrottle := item.Object.(*base.AppThrottle)
		result[appName] = appThrottle
	}
	return result
}

// markRecentApp takes note that an app has just asked about throttling, making it "recent"
func (throttler *Throttler) markRecentApp(appName string, responseCode tabletmanagerdatapb.CheckThrottlerResponseCode) {
	recentApp := base.NewRecentApp(appName, responseCode)
	throttler.recentApps.Set(appName, recentApp, cache.DefaultExpiration)
}

// recentAppsSnapshot returns a (copy) map of apps which checked for throttling recently
func (throttler *Throttler) recentAppsSnapshot() (result map[string](*base.RecentApp)) {
	result = make(map[string](*base.RecentApp))

	for recentAppKey, item := range throttler.recentApps.Items() {
		recentApp := item.Object.(*base.RecentApp)
		result[recentAppKey] = recentApp
	}
	return result
}

// markMetricHealthy will mark the time "now" as the last time a given metric was checked to be "OK"
func (throttler *Throttler) markMetricHealthy(metricName string) {
	throttler.metricsHealth.Set(metricName, time.Now(), cache.DefaultExpiration)
}

// timeSinceMetricHealthy returns time elapsed since the last time a metric checked "OK"
func (throttler *Throttler) timeSinceMetricHealthy(metricName string) (timeSinceHealthy time.Duration, found bool) {
	if lastOKTime, found := throttler.metricsHealth.Get(metricName); found {
		return time.Since(lastOKTime.(time.Time)), true
	}
	return 0, false
}

func (throttler *Throttler) metricsHealthSnapshot() base.MetricHealthMap {
	snapshot := make(base.MetricHealthMap)
	for key, value := range throttler.metricsHealth.Items() {
		lastHealthyAt, _ := value.Object.(time.Time)
		snapshot[key] = base.NewMetricHealth(lastHealthyAt)
	}
	return snapshot
}

// AppRequestMetricResult gets a metric result in the context of a specific app
func (throttler *Throttler) AppRequestMetricResult(ctx context.Context, appName string, metricResultFunc base.MetricResultFunc, denyApp bool) (metricResult base.MetricResult, threshold float64, matchedApp string) {
	if denyApp {
		return base.AppDeniedMetric, 0, appName
	}
	throttled, matchedApp := throttler.IsAppThrottled(appName)
	if throttled {
		return base.AppDeniedMetric, 0, matchedApp
	}
	metricResult, threshold = metricResultFunc()
	return metricResult, threshold, matchedApp
}

// checkScope checks the aggregated value of given store
func (throttler *Throttler) checkScope(ctx context.Context, appName string, scope base.Scope, metricNames base.MetricNames, flags *CheckFlags) (checkResult *CheckResult) {
	if !throttler.IsRunning() {
		return okMetricCheckResult
	}
	if exempted, matchedApp := throttler.IsAppExempted(appName); exempted {
		// Some apps are exempt from checks. They are always responded with OK. This is because those apps are
		// continuous and do not generate a substantial load.
		result := okMetricCheckResult
		result.AppName = matchedApp
		return result
	}

	matchedApp := appName
	if len(metricNames) == 0 {
		// No explicit metrics requested.
		// Get the metric names mappd to the given app
		for _, appToken := range throttlerapp.Name(appName).SplitStrings() {
			if val, found := throttler.appCheckedMetrics.Get(appToken); found {
				// Due to golang type system, it's possible that we put in a base.MetricNames and get back a []base.MetricName.
				// We allow both forms, which are technically the same type.
				switch val := val.(type) {
				case base.MetricNames:
					metricNames = append(metricNames, val...)
				case []base.MetricName:
					metricNames = append(metricNames, val...)
				}
				matchedApp = appToken
			}
		}
	}
	if len(metricNames) == 0 && !throttlerapp.AllName.Equals(appName) {
		// No specific metrics mapped to this app. Are there specific metrics
		// mapped to the "all" app?
		if val, found := throttler.appCheckedMetrics.Get(throttlerapp.AllName.String()); found {
			switch val := val.(type) {
			case base.MetricNames:
				metricNames = val
			case []base.MetricName:
				metricNames = val
			}
			matchedApp = throttlerapp.AllName.String()
		}
	}
	if throttlerapp.VitessName.Equals(appName) {
		// "vitess" always checks all metrics, irrespective of what is mapped.
		metricNames = base.KnownMetricNames
		matchedApp = appName
	}
	if len(metricNames) == 0 {
		// Nothing mapped? For backwards compatibility and as default, we use the "default" metric.
		metricNames = base.MetricNames{throttler.metricNameUsedAsDefault()}
	}
	checkResult = throttler.check.Check(ctx, appName, scope, metricNames, flags)
	checkResult.AppName = matchedApp

	shouldRequestHeartbeats := !flags.SkipRequestHeartbeats
	if throttlerapp.VitessName.Equals(appName) {
		// Override: "vitess" app never requests heartbeats.
		shouldRequestHeartbeats = false
	}
	if throttlerapp.ThrottlerStimulatorName.Equals(appName) {
		// Ovreride: "throttler-stimulator" app always requests heartbeats.
		shouldRequestHeartbeats = true
	}

	if shouldRequestHeartbeats {
		throttler.requestHeartbeats()
		if rateLimiter := throttler.recentCheckRateLimiter.Load(); rateLimiter != nil {
			rateLimiter.DoEmpty()
		}
		// This check was made by someone other than the throttler itself, i.e. this came from online-ddl or vreplication or other.
		// We mark the fact that someone just made a check. If this is a REPLICA or RDONLY tables, this will be reported back
		// to the PRIMARY so that it knows it must renew the heartbeat lease.
		checkResult.RecentlyChecked = true
	}
	if !checkResult.RecentlyChecked {
		checkResult.RecentlyChecked = throttler.recentlyChecked()
	}

	return checkResult
}

// Check runs a check by requested check type
func (throttler *Throttler) Check(ctx context.Context, appName string, metricNames base.MetricNames, flags *CheckFlags) (checkResult *CheckResult) {
	scope := base.UndefinedScope
	if flags != nil {
		scope = flags.Scope
	}
	return throttler.checkScope(ctx, appName, scope, metricNames, flags)
}

func (throttler *Throttler) MetricName(s string) base.MetricName {
	if s == "" {
		return base.DefaultMetricName
	}
	return base.MetricName(s)
}

func (throttler *Throttler) MetricNames(s []string) base.MetricNames {
	result := make(base.MetricNames, len(s))
	for i, metricName := range s {
		result[i] = throttler.MetricName(metricName)
	}
	if len(s) == 0 {
		result = append(result, base.DefaultMetricName)
	}
	return result
}

// Status exports a status breakdown
func (throttler *Throttler) Status() *ThrottlerStatus {
	return &ThrottlerStatus{
		Keyspace: throttler.keyspace,
		Shard:    throttler.shard,

		IsLeader:        throttler.isLeader.Load(),
		IsOpen:          throttler.isOpen.Load(),
		IsEnabled:       throttler.isEnabled.Load(),
		IsDormant:       throttler.isDormant(),
		RecentlyChecked: throttler.recentlyChecked(),

		Query:                   throttler.GetMetricsQuery(),
		CustomQuery:             throttler.GetCustomMetricsQuery(),
		Threshold:               throttler.GetMetricsThreshold(),
		MetricNameUsedAsDefault: throttler.metricNameUsedAsDefault().String(),

		AggregatedMetrics:      throttler.aggregatedMetricsSnapshot(),
		MetricsThresholds:      throttler.metricThresholdsSnapshot(),
		MetricsHealth:          throttler.metricsHealthSnapshot(),
		ThrottledApps:          throttler.ThrottledApps(),
		AppCheckedMetrics:      throttler.appCheckedMetricsSnapshot(),
		RecentApps:             throttler.recentAppsSnapshot(),
		MetricShardPercentiles: throttler.metricShardPercentilesSnapshot(),
	}
}

// metricShardPercentilesSnapshot returns a snapshot of the metric shard percentiles, or nil when the throttler is not the leader, which does not apply them.
func (throttler *Throttler) metricShardPercentilesSnapshot() map[string]float64 {
	if !throttler.isLeader.Load() {
		return nil
	}
	if p := throttler.metricShardPercentiles.Load(); p != nil {
		return maps.Clone(*p)
	}
	return nil
}
